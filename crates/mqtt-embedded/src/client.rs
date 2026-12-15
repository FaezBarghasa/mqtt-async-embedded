//! # Embedded Asynchronous MQTT Client State Machine
//!
//! Provides zero-allocation publishing, subscribing, multi-packet batching, and keep-alive heartbeats.

use embassy_time::{Duration, Instant};
use heapless::Vec;
use mqtt_core::inflight::{InboundQos2, InflightQueue};
use mqtt_core::{RxFrameBuffer, V5SessionState};
use mqtt_packet::{
    Connect, Disconnect, EncodePacket, MqttPacket, MqttVersion, PingReq, Property, PubAck, PubComp,
    PubRec, PubRel, Publish, QoS, SubAck, Subscribe, UnsubAck, Unsubscribe, Will, decode,
    encode_publish_header,
};

use crate::error::{ConnectReasonCode, MqttError, ProtocolError};
use crate::stream_writer::MqttStreamWriter;
use crate::transport::{MqttQuicTransport, MqttTransport, TransportError};

/// Streaming mode for real-time sensor loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum StreamMode {
    #[default]
    Standard,
    RealTimeStreaming,
}

/// Incoming MQTT event yielded by `poll()` or `poll_batch()`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum MqttEvent<'a> {
    Publish(Publish<'a>),
    PubAck(PubAck<'a>),
    PubRec(PubRec<'a>),
    PubRel(PubRel<'a>),
    PubComp(PubComp<'a>),
    SubAck(SubAck<'a>),
    UnsubAck(UnsubAck<'a>),
    PingResp,
    Disconnect,
}

/// Outgoing publish message for batch publishing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishMessage<'a> {
    pub topic: &'a str,
    pub payload: &'a [u8],
    pub qos: QoS,
    pub retain: bool,
}

impl<'a> PublishMessage<'a> {
    pub fn new(topic: &'a str, payload: &'a [u8], qos: QoS) -> Self {
        Self {
            topic,
            payload,
            qos,
            retain: false,
        }
    }
}

/// Connection options and credentials for the embedded client.
#[derive(Debug, Clone)]
pub struct MqttOptions<'a> {
    pub client_id: &'a str,
    pub host: &'a str,
    pub port: u16,
    pub keep_alive: Duration,
    pub clean_session: bool,
    pub username: Option<&'a str>,
    pub password: Option<&'a str>,
    pub will: Option<Will<'a>>,
    pub properties: Vec<Property<'a>, 8>,
    pub version: MqttVersion,
    pub stream_mode: StreamMode,
}

impl<'a> MqttOptions<'a> {
    pub fn new(client_id: &'a str, host: &'a str, port: u16) -> Self {
        Self {
            client_id,
            host,
            port,
            keep_alive: Duration::from_secs(30),
            clean_session: true,
            username: None,
            password: None,
            will: None,
            properties: Vec::new(),
            version: MqttVersion::V3_1_1,
            stream_mode: StreamMode::Standard,
        }
    }

    pub fn with_keep_alive(mut self, keep_alive: Duration) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    pub fn with_clean_session(mut self, clean_session: bool) -> Self {
        self.clean_session = clean_session;
        self
    }

    pub fn with_credentials(mut self, username: &'a str, password: &'a str) -> Self {
        self.username = Some(username);
        self.password = Some(password);
        self
    }

    pub fn with_will(mut self, will: Will<'a>) -> Self {
        self.will = Some(will);
        self
    }

    pub fn with_version(mut self, version: MqttVersion) -> Self {
        self.version = version;
        self
    }

    pub fn with_stream_mode(mut self, stream_mode: StreamMode) -> Self {
        self.stream_mode = stream_mode;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Connected,
}

/// Asynchronous zero-allocation embedded MQTT client.
pub struct MqttClient<
    'a,
    T,
    const MAX_TOPICS: usize = 8,
    const BUF_SIZE: usize = 1024,
    const MAX_INFLIGHT: usize = 8,
> where
    T: MqttTransport,
{
    transport: T,
    options: MqttOptions<'a>,
    state: ConnectionState,
    next_packet_id: u16,
    last_tx_time: Instant,
    last_rx_time: Instant,
    tx_buffer: [u8; BUF_SIZE],
    rx_frame: RxFrameBuffer<BUF_SIZE>,
    pending_consume: usize,
    inflight: InflightQueue<MAX_INFLIGHT>,
    inbound_qos2: InboundQos2<MAX_INFLIGHT>,
    pub v5: V5SessionState,
}

impl<'a, T, const MAX_TOPICS: usize, const BUF_SIZE: usize, const MAX_INFLIGHT: usize>
    MqttClient<'a, T, MAX_TOPICS, BUF_SIZE, MAX_INFLIGHT>
where
    T: MqttTransport,
{
    pub fn new(transport: T, options: MqttOptions<'a>) -> Self {
        Self {
            transport,
            options,
            state: ConnectionState::Disconnected,
            next_packet_id: 1,
            last_tx_time: Instant::now(),
            last_rx_time: Instant::now(),
            tx_buffer: [0u8; BUF_SIZE],
            rx_frame: RxFrameBuffer::new(),
            pending_consume: 0,
            inflight: InflightQueue::new(),
            inbound_qos2: InboundQos2::new(),
            v5: V5SessionState::new(),
        }
    }

    pub fn state(&self) -> ConnectionState {
        self.state
    }

    pub fn is_connected(&self) -> bool {
        self.state == ConnectionState::Connected
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }

    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    fn get_next_packet_id(&mut self) -> u16 {
        let id = self.next_packet_id;
        self.next_packet_id = self.next_packet_id.wrapping_add(1);
        if self.next_packet_id == 0 {
            self.next_packet_id = 1;
        }
        id
    }

    /// Establishes the MQTT session handshake with the broker.
    pub async fn connect(&mut self) -> Result<(), MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        self.state = ConnectionState::Connecting;
        let keep_alive_secs = self.options.keep_alive.as_secs().min(u16::MAX as u64) as u16;
        let mut connect_packet = Connect::new(
            self.options.client_id,
            keep_alive_secs,
            self.options.clean_session,
        );
        connect_packet.username = self.options.username;
        connect_packet.password = self.options.password;
        connect_packet.will = self.options.will.clone();
        connect_packet.properties = self.options.properties.clone();

        let len = connect_packet
            .encode(&mut self.tx_buffer, self.options.version)
            .map_err(MqttError::from)?;

        self.transport.send(&self.tx_buffer[..len]).await?;
        self.last_tx_time = Instant::now();
        self.rx_frame.clear();
        self.pending_consume = 0;

        let frame_len = loop {
            if let Some(flen) = self.rx_frame.next_frame_len()? {
                break flen;
            }
            if self.rx_frame.is_full() {
                self.state = ConnectionState::Disconnected;
                return Err(MqttError::BufferTooSmall);
            }
            let read_len = self.transport.recv(self.rx_frame.spare_mut()).await?;
            if read_len == 0 {
                self.state = ConnectionState::Disconnected;
                return Err(MqttError::NotConnected);
            }
            self.rx_frame.commit(read_len);
        };

        self.last_rx_time = Instant::now();

        let res = match decode(&self.rx_frame.as_slice()[..frame_len], self.options.version)? {
            Some(MqttPacket::ConnAck(connack)) => {
                if connack.reason_code == 0 {
                    self.state = ConnectionState::Connected;
                    self.inflight.clear();
                    self.inbound_qos2.clear();
                    self.v5.reset();
                    if self.options.version == MqttVersion::V5 {
                        self.v5.apply_connack_properties(&connack.properties);
                    }
                    Ok(())
                } else {
                    self.state = ConnectionState::Disconnected;
                    Err(MqttError::ConnectionRefused(ConnectReasonCode::from(
                        connack.reason_code,
                    )))
                }
            }
            _ => {
                self.state = ConnectionState::Disconnected;
                Err(MqttError::Protocol(ProtocolError::InvalidResponse))
            }
        };
        self.rx_frame.consume(frame_len);
        res
    }

    /// Publishes a message over the connected transport.
    pub async fn publish(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
    ) -> Result<(), MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        let packet_id = if qos != QoS::AtMostOnce {
            Some(self.get_next_packet_id())
        } else {
            None
        };

        let mut publish_packet = Publish::new(topic, payload, qos);
        publish_packet.packet_id = packet_id;

        let len = publish_packet
            .encode(&mut self.tx_buffer, self.options.version)
            .map_err(MqttError::from)?;

        if self.options.version == MqttVersion::V5 {
            self.v5
                .check_outbound_packet_size(len)
                .map_err(|_| MqttError::Protocol(ProtocolError::MalformedPacket))?;
        }
        if let Some(pid) = packet_id {
            if self.options.version == MqttVersion::V5 {
                self.v5
                    .acquire_inflight_slot()
                    .map_err(|_| MqttError::InflightQueueFull)?;
            }
            self.inflight
                .push(pid, qos)
                .map_err(|_| MqttError::InflightQueueFull)?;
        }

        self.transport.send(&self.tx_buffer[..len]).await?;
        self.last_tx_time = Instant::now();
        Ok(())
    }

    /// Zero-copy vectored publish: encodes only the MQTT header into a 64B stack buffer
    /// and transmits `[header, payload]` directly via `send_vectored`.
    pub async fn publish_vectored(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
        retain: bool,
    ) -> Result<(), MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        let packet_id = if qos != QoS::AtMostOnce {
            Some(self.get_next_packet_id())
        } else {
            None
        };

        let mut hdr = [0u8; 256];
        let hdr_len = encode_publish_header(
            &mut hdr,
            topic,
            qos,
            false,
            retain,
            packet_id,
            &[],
            payload.len(),
            self.options.version,
        )
        .map_err(MqttError::from)?;

        if let Some(pid) = packet_id {
            self.inflight
                .push(pid, qos)
                .map_err(|_| MqttError::InflightQueueFull)?;
        }

        self.transport
            .send_vectored(&[&hdr[..hdr_len], payload])
            .await?;
        self.last_tx_time = Instant::now();
        Ok(())
    }

    /// Multi-packet burst publish in a single network pass.
    pub async fn publish_batch(
        &mut self,
        messages: &[PublishMessage<'_>],
    ) -> Result<usize, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        let mut cursor = 0;
        let mut sent_count = 0;

        for msg in messages {
            let packet_id = if msg.qos != QoS::AtMostOnce {
                let pid = self.get_next_packet_id();
                self.inflight
                    .push(pid, msg.qos)
                    .map_err(|_| MqttError::InflightQueueFull)?;
                Some(pid)
            } else {
                None
            };

            let mut publish_packet = Publish::new(msg.topic, msg.payload, msg.qos);
            publish_packet.packet_id = packet_id;
            publish_packet.retain = msg.retain;

            match publish_packet.encode(&mut self.tx_buffer[cursor..], self.options.version) {
                Ok(len) => {
                    cursor += len;
                    sent_count += 1;
                }
                Err(mqtt_packet::PacketError::BufferTooSmall) => {
                    if cursor > 0 {
                        self.transport.send(&self.tx_buffer[..cursor]).await?;
                        cursor = 0;
                        let len = publish_packet
                            .encode(&mut self.tx_buffer, self.options.version)
                            .map_err(MqttError::from)?;
                        cursor += len;
                        sent_count += 1;
                    } else {
                        return Err(MqttError::BufferTooSmall);
                    }
                }
                Err(e) => return Err(MqttError::from(e)),
            }
        }

        if cursor > 0 {
            self.transport.send(&self.tx_buffer[..cursor]).await?;
            self.last_tx_time = Instant::now();
        }

        Ok(sent_count)
    }

    /// Begins streaming an arbitrary-length payload directly over the transport.
    pub async fn begin_stream_publish<'c>(
        &'c mut self,
        topic: &str,
        total_payload_len: usize,
        qos: QoS,
    ) -> Result<MqttStreamWriter<'c, T>, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        let packet_id = if qos != QoS::AtMostOnce {
            Some(self.get_next_packet_id())
        } else {
            None
        };

        let mut hdr = [0u8; 272];
        let hdr_len = encode_publish_header(
            &mut hdr,
            topic,
            qos,
            false,
            false,
            packet_id,
            &[],
            total_payload_len,
            self.options.version,
        )
        .map_err(MqttError::from)?;

        if let Some(pid) = packet_id {
            self.inflight
                .push(pid, qos)
                .map_err(|_| MqttError::InflightQueueFull)?;
        }

        self.transport.send(&hdr[..hdr_len]).await?;
        self.last_tx_time = Instant::now();

        Ok(MqttStreamWriter::new(
            &mut self.transport,
            &mut self.state,
            total_payload_len,
        ))
    }

    /// Subscribes to one or more topic filters.
    pub async fn subscribe(&mut self, topics: &[(&str, QoS)]) -> Result<u16, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        let packet_id = self.get_next_packet_id();
        let mut sub = Subscribe::new(packet_id);
        for &(t, q) in topics {
            sub.add_topic(t, q).map_err(MqttError::from)?;
        }

        let len = sub
            .encode(&mut self.tx_buffer, self.options.version)
            .map_err(MqttError::from)?;

        self.transport.send(&self.tx_buffer[..len]).await?;
        self.last_tx_time = Instant::now();
        Ok(packet_id)
    }

    /// Unsubscribes from one or more topic filters.
    pub async fn unsubscribe(&mut self, topics: &[&str]) -> Result<u16, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        let packet_id = self.get_next_packet_id();
        let mut unsub = Unsubscribe::new(packet_id);
        for &t in topics {
            unsub.add_topic(t).map_err(MqttError::from)?;
        }

        let len = unsub
            .encode(&mut self.tx_buffer, self.options.version)
            .map_err(MqttError::from)?;

        self.transport.send(&self.tx_buffer[..len]).await?;
        self.last_tx_time = Instant::now();
        Ok(packet_id)
    }

    /// Performs keep-alive ping and parses next incoming event from the socket.
    pub async fn poll<'p>(&'p mut self) -> Result<Option<MqttEvent<'p>>, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        if self.pending_consume > 0 {
            self.rx_frame.consume(self.pending_consume);
            self.pending_consume = 0;
        }

        // Send PINGREQ if keepalive interval elapsed
        let now = Instant::now();
        if self.options.keep_alive > Duration::from_secs(0)
            && now.duration_since(self.last_tx_time) >= self.options.keep_alive / 2
        {
            let ping = PingReq;
            let len = ping
                .encode(&mut self.tx_buffer, self.options.version)
                .map_err(MqttError::from)?;
            self.transport.send(&self.tx_buffer[..len]).await?;
            self.last_tx_time = now;
        }

        // Only read from transport if no complete frame is already buffered
        if self.rx_frame.next_frame_len()?.is_none() {
            if self.rx_frame.is_full() {
                return Err(MqttError::BufferTooSmall);
            }
            let n = self.transport.recv(self.rx_frame.spare_mut()).await?;
            if n == 0 {
                if self.options.keep_alive > Duration::from_secs(0)
                    && now.duration_since(self.last_rx_time) > self.options.keep_alive * 2
                {
                    self.state = ConnectionState::Disconnected;
                    return Err(MqttError::Timeout);
                }
                return Ok(None);
            }
            self.rx_frame.commit(n);
            self.last_rx_time = Instant::now();
        }

        let Some(frame_len) = self.rx_frame.next_frame_len()? else {
            return Ok(None);
        };
        self.pending_consume = frame_len;

        let parsed = decode(&self.rx_frame.as_slice()[..frame_len], self.options.version)?;
        match parsed {
            Some(packet) => {
                Self::process_decoded_packet(
                    &mut self.transport,
                    &mut self.tx_buffer,
                    &mut self.inflight,
                    &mut self.inbound_qos2,
                    &mut self.state,
                    self.options.version,
                    packet,
                )
                .await
            }
            None => Ok(None),
        }
    }

    async fn process_decoded_packet<'p>(
        transport: &mut T,
        tx_buffer: &mut [u8; BUF_SIZE],
        inflight: &mut InflightQueue<MAX_INFLIGHT>,
        inbound_qos2: &mut InboundQos2<MAX_INFLIGHT>,
        state: &mut ConnectionState,
        version: MqttVersion,
        packet: MqttPacket<'p>,
    ) -> Result<Option<MqttEvent<'p>>, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        match packet {
            MqttPacket::Publish(p) => {
                match (p.qos, p.packet_id) {
                    (QoS::AtLeastOnce, Some(pid)) => {
                        let len = PubAck::new(pid)
                            .encode(tx_buffer, version)
                            .map_err(MqttError::from)?;
                        transport.send(&tx_buffer[..len]).await?;
                    }
                    (QoS::ExactlyOnce, Some(pid)) => {
                        inbound_qos2
                            .track(pid)
                            .map_err(|_| MqttError::InflightQueueFull)?;
                        let len = PubRec::new(pid)
                            .encode(tx_buffer, version)
                            .map_err(MqttError::from)?;
                        transport.send(&tx_buffer[..len]).await?;
                    }
                    _ => {}
                }
                Ok(Some(MqttEvent::Publish(p)))
            }
            MqttPacket::PubAck(ack) => {
                inflight.acknowledge(ack.packet_id);
                Ok(Some(MqttEvent::PubAck(ack)))
            }
            MqttPacket::PubRec(rec) => {
                if inflight.mark_pubrel_sent(rec.packet_id) {
                    let len = PubRel::new(rec.packet_id)
                        .encode(tx_buffer, version)
                        .map_err(MqttError::from)?;
                    transport.send(&tx_buffer[..len]).await?;
                }
                Ok(Some(MqttEvent::PubRec(rec)))
            }
            MqttPacket::PubRel(rel) => {
                if inbound_qos2.handle_pubrel(rel.packet_id) {
                    let len = PubComp::new(rel.packet_id)
                        .encode(tx_buffer, version)
                        .map_err(MqttError::from)?;
                    transport.send(&tx_buffer[..len]).await?;
                }
                Ok(Some(MqttEvent::PubRel(rel)))
            }
            MqttPacket::PubComp(comp) => {
                inflight.acknowledge(comp.packet_id);
                Ok(Some(MqttEvent::PubComp(comp)))
            }
            MqttPacket::SubAck(suback) => Ok(Some(MqttEvent::SubAck(suback))),
            MqttPacket::UnsubAck(unsuback) => Ok(Some(MqttEvent::UnsubAck(unsuback))),
            MqttPacket::PingResp => Ok(Some(MqttEvent::PingResp)),
            MqttPacket::Disconnect(_) => {
                *state = ConnectionState::Disconnected;
                Ok(Some(MqttEvent::Disconnect))
            }
            _ => Ok(None),
        }
    }

    /// Fast-path multi-packet event polling.
    pub async fn poll_batch<'p, const MAX_EVENTS: usize>(
        &'p mut self,
    ) -> Result<Vec<MqttEvent<'p>, MAX_EVENTS>, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Err(MqttError::NotConnected);
        }

        if self.pending_consume > 0 {
            self.rx_frame.consume(self.pending_consume);
            self.pending_consume = 0;
        }

        let now = Instant::now();
        if now.duration_since(self.last_tx_time) >= self.options.keep_alive / 2 {
            let ping = PingReq;
            let len = ping
                .encode(&mut self.tx_buffer, self.options.version)
                .map_err(MqttError::from)?;
            self.transport.send(&self.tx_buffer[..len]).await?;
            self.last_tx_time = now;
        }

        if self.rx_frame.next_frame_len()?.is_none() {
            if self.rx_frame.is_full() {
                return Err(MqttError::BufferTooSmall);
            }
            let n = self.transport.recv(self.rx_frame.spare_mut()).await?;
            if n == 0 {
                if self.options.keep_alive > Duration::from_secs(0)
                    && now.duration_since(self.last_rx_time) > self.options.keep_alive * 2
                {
                    self.state = ConnectionState::Disconnected;
                    return Err(MqttError::Timeout);
                }
                return Ok(Vec::new());
            }
            self.rx_frame.commit(n);
            self.last_rx_time = Instant::now();
        }

        let mut events = Vec::new();
        let mut offset = 0;
        let buf = self.rx_frame.as_slice();

        while !events.is_full() && offset < buf.len() {
            let slice = &buf[offset..];
            let frame_len = match mqtt_packet::FixedHeader::decode(slice) {
                Ok((hdr, hdr_len)) => {
                    let total = hdr_len
                        .checked_add(hdr.remaining_length)
                        .ok_or(MqttError::Protocol(ProtocolError::MalformedPacket))?;
                    if slice.len() < total {
                        break;
                    }
                    total
                }
                Err(mqtt_packet::PacketError::IncompletePacket) => break,
                Err(e) => return Err(MqttError::from(e)),
            };

            let frame = &slice[..frame_len];
            offset += frame_len;
            self.pending_consume = offset;

            if let Some(packet) = decode(frame, self.options.version)?
                && let Some(ev) = Self::process_decoded_packet(
                    &mut self.transport,
                    &mut self.tx_buffer,
                    &mut self.inflight,
                    &mut self.inbound_qos2,
                    &mut self.state,
                    self.options.version,
                    packet,
                )
                .await?
            {
                let _ = events.push(ev);
            }
        }

        Ok(events)
    }

    /// Gracefully disconnects the client session.
    pub async fn disconnect(&mut self) -> Result<(), MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.state != ConnectionState::Connected {
            return Ok(());
        }

        let disconnect = Disconnect::new();
        let len = disconnect
            .encode(&mut self.tx_buffer, self.options.version)
            .map_err(MqttError::from)?;

        self.transport.send(&self.tx_buffer[..len]).await?;
        self.state = ConnectionState::Disconnected;
        Ok(())
    }
}

/// QUIC MQTT Client wrapper.
pub struct QuicMqttClient<'a, Q: MqttQuicTransport, const BUF_SIZE: usize = 1024> {
    pub transport: Q,
    pub options: MqttOptions<'a>,
    rx_buf: [u8; BUF_SIZE],
}

impl<'a, Q: MqttQuicTransport, const BUF_SIZE: usize> QuicMqttClient<'a, Q, BUF_SIZE> {
    pub fn new(transport: Q, options: MqttOptions<'a>) -> Self {
        Self {
            transport,
            options,
            rx_buf: [0u8; BUF_SIZE],
        }
    }

    pub async fn publish_datagram(
        &mut self,
        topic: &str,
        payload: &[u8],
    ) -> Result<(), MqttError<Q::Error>>
    where
        Q::Error: TransportError,
    {
        let pkt = Publish::new(topic, payload, QoS::AtMostOnce);
        let len = pkt
            .encode(&mut self.rx_buf, self.options.version)
            .map_err(|_| MqttError::QuicError(crate::error::QuicErrorKind::DatagramTooLarge))?;
        self.transport.send_datagram(&self.rx_buf[..len]).await?;
        Ok(())
    }

    pub async fn recv_datagram<'p>(
        &'p mut self,
    ) -> Result<Option<MqttEvent<'p>>, MqttError<Q::Error>>
    where
        Q::Error: TransportError,
    {
        let n = self.transport.recv_datagram(&mut self.rx_buf).await?;
        if n == 0 {
            return Ok(None);
        }
        if let Some(MqttPacket::Publish(p)) = decode(&self.rx_buf[..n], self.options.version)? {
            Ok(Some(MqttEvent::Publish(p)))
        } else {
            Ok(None)
        }
    }

    /// Opens a bidirectional QUIC stream and performs an MQTT `CONNECT` -> `CONNACK` handshake,
    /// returning the authenticated `(SendStream, RecvStream)` pair.
    pub async fn connect_bi_stream(
        &mut self,
    ) -> Result<(Q::SendStream, Q::RecvStream), MqttError<Q::Error>>
    where
        Q::Error: TransportError,
    {
        use crate::transport::{MqttQuicRecvStream, MqttQuicSendStream};

        let (mut send, mut recv) = self.transport.open_bi_stream().await?;
        let keep_alive_secs = self.options.keep_alive.as_secs().min(u16::MAX as u64) as u16;
        let mut connect = Connect::new(
            self.options.client_id,
            keep_alive_secs,
            self.options.clean_session,
        );
        connect.username = self.options.username;
        connect.password = self.options.password;
        let len = connect
            .encode(&mut self.rx_buf, self.options.version)
            .map_err(MqttError::from)?;
        send.write(&self.rx_buf[..len]).await?;

        let mut rx_frame: RxFrameBuffer<BUF_SIZE> = RxFrameBuffer::new();
        let frame_len = loop {
            if let Some(flen) = rx_frame.next_frame_len()? {
                break flen;
            }
            if rx_frame.is_full() {
                return Err(MqttError::BufferTooSmall);
            }
            let n = recv.read(rx_frame.spare_mut()).await?;
            if n == 0 {
                return Err(MqttError::NotConnected);
            }
            rx_frame.commit(n);
        };
        let res = match decode(&rx_frame.as_slice()[..frame_len], self.options.version)? {
            Some(MqttPacket::ConnAck(ack)) if ack.reason_code == 0 => Ok(()),
            Some(MqttPacket::ConnAck(ack)) => Err(MqttError::ConnectionRefused(
                ConnectReasonCode::from(ack.reason_code),
            )),
            _ => Err(MqttError::Protocol(ProtocolError::InvalidResponse)),
        };
        res?;
        rx_frame.consume(frame_len);
        Ok((send, recv))
    }
}
