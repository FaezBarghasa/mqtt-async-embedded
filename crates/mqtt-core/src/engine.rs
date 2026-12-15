//! # Sans-I/O Non-Blocking MQTT Engine
//!
//! Pure synchronous, zero-`.await`, zero-allocation protocol engine that drives
//! framing, keep-alive, QoS 1/2 state tracking, and watchdog heartbeats.

use crate::error::ProtocolError;
use crate::framing::RxFrameBuffer;
use crate::inflight::{InboundQos2, InflightQueue, InflightStatus};
use crate::state::ConnState;
use crate::traits::Watchdog;
use crate::v5_session::V5SessionState;
use mqtt_packet::{
    EncodePacket, MqttPacket, MqttVersion, PingReq, PubAck, PubComp, PubRec, PubRel, QoS,
    TypedProperty, decode,
};

/// Pure sans-I/O MQTT protocol engine with bounded RX/TX buffers and disjoint QoS 1/2 tracking.
pub struct MqttEngine<
    const RX_CAP: usize = 1024,
    const TX_CAP: usize = 1024,
    const MAX_INFLIGHT: usize = 8,
> {
    pub state: ConnState,
    pub version: MqttVersion,
    pub next_packet_id: u16,
    pub keep_alive_ms: u32,
    pub last_tx_ms: u32,
    pub last_rx_ms: u32,
    rx_frame: RxFrameBuffer<RX_CAP>,
    pending_consume: usize,
    tx_buf: [u8; TX_CAP],
    tx_start: usize,
    tx_end: usize,
    pub outbound: InflightQueue<MAX_INFLIGHT>,
    pub inbound_qos2: InboundQos2<MAX_INFLIGHT>,
    pub v5: V5SessionState,
}

impl<const RX_CAP: usize, const TX_CAP: usize, const MAX_INFLIGHT: usize>
    MqttEngine<RX_CAP, TX_CAP, MAX_INFLIGHT>
{
    /// Creates a new disconnected sans-I/O MQTT engine.
    pub const fn new(version: MqttVersion, keep_alive_secs: u16) -> Self {
        Self {
            state: ConnState::Disconnected,
            version,
            next_packet_id: 1,
            keep_alive_ms: (keep_alive_secs as u32) * 1000,
            last_tx_ms: 0,
            last_rx_ms: 0,
            rx_frame: RxFrameBuffer::new(),
            pending_consume: 0,
            tx_buf: [0u8; TX_CAP],
            tx_start: 0,
            tx_end: 0,
            outbound: InflightQueue::new(),
            inbound_qos2: InboundQos2::new(),
            v5: V5SessionState::new(),
        }
    }

    /// Allocates the next non-zero 16-bit packet identifier.
    pub fn next_packet_id(&mut self) -> u16 {
        let id = self.next_packet_id;
        self.next_packet_id = self.next_packet_id.wrapping_add(1);
        if self.next_packet_id == 0 {
            self.next_packet_id = 1;
        }
        id
    }

    /// Writable slice for incoming transport reads or DMA.
    #[inline]
    pub fn rx_spare_mut(&mut self) -> &mut [u8] {
        if self.pending_consume > 0 {
            self.rx_frame.consume(self.pending_consume);
            self.pending_consume = 0;
        }
        self.rx_frame.spare_mut()
    }

    /// Commits `n` bytes read from the transport into the RX frame buffer.
    #[inline]
    pub fn rx_commit(&mut self, n: usize, now_ms: u32) {
        self.rx_frame.commit(n);
        if n > 0 {
            self.last_rx_ms = now_ms;
        }
    }

    /// Returns true if the RX buffer is full without a complete frame.
    #[inline]
    pub fn is_rx_full(&self) -> bool {
        self.rx_frame.is_full()
    }

    /// Pending encoded bytes waiting to be written to the transport.
    #[inline]
    pub fn tx_pending(&self) -> &[u8] {
        &self.tx_buf[self.tx_start..self.tx_end]
    }

    /// Advances the TX buffer after `n` bytes were written to the transport (O(1), zero memmove).
    #[inline]
    pub fn tx_advance(&mut self, n: usize, now_ms: u32) {
        let avail = self.tx_end - self.tx_start;
        let count = n.min(avail);
        if count > 0 {
            self.tx_start += count;
            if self.tx_start == self.tx_end {
                self.tx_start = 0;
                self.tx_end = 0;
            }
            self.last_tx_ms = now_ms;
        }
    }

    /// Appends encoded bytes to the TX queue.
    pub fn queue_tx(&mut self, data: &[u8]) -> Result<(), ProtocolError> {
        if self.tx_end + data.len() > TX_CAP && self.tx_start > 0 {
            let len = self.tx_end - self.tx_start;
            self.tx_buf.copy_within(self.tx_start..self.tx_end, 0);
            self.tx_start = 0;
            self.tx_end = len;
        }
        let end = self
            .tx_end
            .checked_add(data.len())
            .ok_or(ProtocolError::MalformedPacket)?;
        if end > TX_CAP {
            return Err(ProtocolError::MalformedPacket);
        }
        self.tx_buf[self.tx_end..end].copy_from_slice(data);
        self.tx_end = end;
        Ok(())
    }

    fn queue_packet_into<P: EncodePacket>(
        tx_buf: &mut [u8; TX_CAP],
        tx_start: &mut usize,
        tx_end: &mut usize,
        version: MqttVersion,
        pkt: &P,
    ) -> Result<(), ProtocolError> {
        match pkt.encode(&mut tx_buf[*tx_end..], version) {
            Ok(len) => {
                *tx_end += len;
                Ok(())
            }
            Err(_) if *tx_start > 0 => {
                let pending = *tx_end - *tx_start;
                tx_buf.copy_within(*tx_start..*tx_end, 0);
                *tx_start = 0;
                *tx_end = pending;
                let len = pkt
                    .encode(&mut tx_buf[*tx_end..], version)
                    .map_err(|_| ProtocolError::MalformedPacket)?;
                *tx_end += len;
                Ok(())
            }
            Err(_) => Err(ProtocolError::MalformedPacket),
        }
    }

    fn queue_packet<P: EncodePacket>(&mut self, pkt: &P) -> Result<(), ProtocolError> {
        Self::queue_packet_into(
            &mut self.tx_buf,
            &mut self.tx_start,
            &mut self.tx_end,
            self.version,
            pkt,
        )
    }

    /// Periodic timer tick: pets the hardware watchdog and queues `PINGREQ` if keep-alive/2 elapsed.
    pub fn tick(
        &mut self,
        now_ms: u32,
        watchdog: &mut impl Watchdog,
    ) -> Result<bool, ProtocolError> {
        watchdog.pet();
        if self.state != ConnState::Connected || self.keep_alive_ms == 0 {
            return Ok(false);
        }
        if now_ms.wrapping_sub(self.last_tx_ms) >= self.keep_alive_ms / 2 {
            self.queue_packet(&PingReq)?;
            self.last_tx_ms = now_ms;
            return Ok(true);
        }
        Ok(false)
    }

    /// Validates `encoded_len` against `MaximumPacketSize`, acquires a `ReceiveMaximum`
    /// slot for QoS 1/2, allocates a `packet_id`, and records it in `outbound`.
    pub fn reserve_outbound_publish(
        &mut self,
        qos: QoS,
        encoded_len: usize,
        now_ms: u32,
    ) -> Result<Option<u16>, ProtocolError> {
        if self.version == MqttVersion::V5 {
            self.v5.check_outbound_packet_size(encoded_len)?;
        }
        if qos == QoS::AtMostOnce {
            return Ok(None);
        }
        if self.version == MqttVersion::V5 {
            self.v5.acquire_inflight_slot()?;
        }
        let pid = self.next_packet_id();
        if self.outbound.push_at(pid, qos, now_ms).is_err() {
            if self.version == MqttVersion::V5 {
                self.v5.release_inflight_slot();
            }
            return Err(ProtocolError::StateMismatch);
        }
        Ok(Some(pid))
    }

    /// Checks for an expired unacknowledged entry; auto-queues `PUBREL` for `PubRelSent`
    /// and returns `Some((packet_id, qos, status))` so callers can resend `PUBLISH (DUP=1)`.
    pub fn poll_retransmit(
        &mut self,
        now_ms: u32,
        retry_interval_ms: u32,
        max_retries: u8,
    ) -> Result<Option<(u16, QoS, InflightStatus)>, ProtocolError> {
        let Some((pid, qos, status)) =
            self.outbound
                .next_retransmit(now_ms, retry_interval_ms, max_retries)
        else {
            return Ok(None);
        };
        if status == InflightStatus::PubRelSent {
            self.queue_packet(&PubRel::new(pid))?;
        }
        Ok(Some((pid, qos, status)))
    }

    /// Processes the next complete MQTT frame in a single decode pass and returns
    /// both the decoded packet and the pending outbound TX slice.
    pub fn step_rx_with_tx<'a>(
        &'a mut self,
    ) -> Result<(Option<MqttPacket<'a>>, &'a [u8]), ProtocolError> {
        if self.pending_consume > 0 {
            self.rx_frame.consume(self.pending_consume);
            self.pending_consume = 0;
        }

        let Some(frame_len) = self
            .rx_frame
            .next_frame_len()
            .map_err(|_| ProtocolError::MalformedPacket)?
        else {
            return Ok((None, &self.tx_buf[self.tx_start..self.tx_end]));
        };

        self.pending_consume = frame_len;
        // Split-borrow `rx_frame` (immutable) and `tx_buf`/`state` (mutable)
        let slice = &self.rx_frame.as_slice()[..frame_len];
        let parsed = decode(slice, self.version).map_err(|_| ProtocolError::MalformedPacket)?;

        let mut ack_to_send: Option<AckReply> = None;
        match &parsed {
            Some(MqttPacket::ConnAck(ack)) => {
                if ack.reason_code == 0 {
                    self.state = ConnState::Connected;
                    self.outbound.clear();
                    self.inbound_qos2.clear();
                    self.v5.reset();
                    if self.version == MqttVersion::V5 {
                        self.v5.apply_connack_properties(&ack.properties);
                        if let Some(secs) = self.v5.server_keep_alive {
                            self.keep_alive_ms = (secs as u32) * 1000;
                        }
                    }
                } else {
                    self.state = ConnState::Disconnected;
                }
            }
            Some(MqttPacket::Publish(p)) => {
                if self.version == MqttVersion::V5 && !p.topic.is_empty() {
                    for &raw in &p.properties {
                        if let Some(TypedProperty::TopicAlias(alias)) = TypedProperty::from_raw(raw)
                            && alias > 0
                        {
                            self.v5.register_inbound_alias(alias, p.topic)?;
                        }
                    }
                }
                match (p.qos, p.packet_id) {
                    (QoS::AtLeastOnce, Some(pid)) => {
                        ack_to_send = Some(AckReply::Ack(pid));
                    }
                    (QoS::ExactlyOnce, Some(pid)) => {
                        self.inbound_qos2
                            .track(pid)
                            .map_err(|_| ProtocolError::StateMismatch)?;
                        ack_to_send = Some(AckReply::Rec(pid));
                    }
                    _ => {}
                }
            }
            Some(MqttPacket::PubAck(ack)) => {
                if self.outbound.acknowledge(ack.packet_id) {
                    self.v5.release_inflight_slot();
                }
            }
            Some(MqttPacket::PubRec(rec)) => {
                if self.outbound.mark_pubrel_sent(rec.packet_id) {
                    ack_to_send = Some(AckReply::Rel(rec.packet_id));
                }
            }
            Some(MqttPacket::PubRel(rel)) => {
                if self.inbound_qos2.handle_pubrel(rel.packet_id) {
                    ack_to_send = Some(AckReply::Comp(rel.packet_id));
                }
            }
            Some(MqttPacket::PubComp(comp)) => {
                if self.outbound.acknowledge(comp.packet_id) {
                    self.v5.release_inflight_slot();
                }
            }
            Some(MqttPacket::Disconnect(_)) => {
                self.state = ConnState::Disconnected;
            }
            _ => {}
        }

        match ack_to_send {
            Some(AckReply::Ack(pid)) => {
                Self::queue_packet_into(
                    &mut self.tx_buf,
                    &mut self.tx_start,
                    &mut self.tx_end,
                    self.version,
                    &PubAck::new(pid),
                )?;
            }
            Some(AckReply::Rec(pid)) => {
                Self::queue_packet_into(
                    &mut self.tx_buf,
                    &mut self.tx_start,
                    &mut self.tx_end,
                    self.version,
                    &PubRec::new(pid),
                )?;
            }
            Some(AckReply::Rel(pid)) => {
                Self::queue_packet_into(
                    &mut self.tx_buf,
                    &mut self.tx_start,
                    &mut self.tx_end,
                    self.version,
                    &PubRel::new(pid),
                )?;
            }
            Some(AckReply::Comp(pid)) => {
                Self::queue_packet_into(
                    &mut self.tx_buf,
                    &mut self.tx_start,
                    &mut self.tx_end,
                    self.version,
                    &PubComp::new(pid),
                )?;
            }
            None => {}
        }

        Ok((parsed, &self.tx_buf[self.tx_start..self.tx_end]))
    }

    /// Processes the next complete MQTT frame in `rx_frame` (if any),
    /// updating QoS 1/2 state and queuing any automatic protocol ACKs into `tx_buf`.
    pub fn step_rx<'a>(&'a mut self) -> Result<Option<MqttPacket<'a>>, ProtocolError> {
        self.step_rx_with_tx().map(|(pkt, _)| pkt)
    }
}

enum AckReply {
    Ack(u16),
    Rec(u16),
    Rel(u16),
    Comp(u16),
}
