//! # Cancellation-Safe Split RX/TX Driver (Embassy Multi-Task Ready)
//!
//! Splits an `embedded_io_async::{Read, Write}` pair into independent `MqttSplitReader`
//! and `MqttSplitWriter` halves sharing protocol state via `critical_section::Mutex`
//! (held only for pure in-memory transitions, never across `.await`).

use core::cell::RefCell;
use critical_section::Mutex;
use embedded_io_async::{Read, Write};
use mqtt_core::RxFrameBuffer;
use mqtt_core::inflight::{InboundQos2, InflightQueue};
use mqtt_packet::{
    EncodePacket, MqttPacket, MqttVersion, PubAck, PubComp, PubRec, PubRel, Publish, QoS, decode,
    encode_publish_header,
};

use crate::client::MqttEvent;
use crate::error::{MqttError, ProtocolError};
use crate::transport::EmbeddedIoError;

/// Pending protocol ACK queued by `MqttSplitReader` for `MqttSplitWriter` to transmit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitAck {
    Ack(u16),
    Rec(u16),
    Rel(u16),
    Comp(u16),
}

/// Convenience alias for the shared critical-section-protected split protocol state.
pub type SplitState<const MAX_INFLIGHT: usize = 8> =
    Mutex<RefCell<SplitProtocolState<MAX_INFLIGHT>>>;

/// Creates a new `SplitState` without requiring callers to depend on `critical-section` directly.
pub const fn new_split_state<const MAX_INFLIGHT: usize>(
    version: MqttVersion,
) -> SplitState<MAX_INFLIGHT> {
    Mutex::new(RefCell::new(SplitProtocolState::new(version)))
}

/// Shared protocol state synchronized without holding locks across `.await`.
pub struct SplitProtocolState<const MAX_INFLIGHT: usize = 8> {
    pub version: MqttVersion,
    pub next_packet_id: u16,
    pub outbound: InflightQueue<MAX_INFLIGHT>,
    pub inbound_qos2: InboundQos2<MAX_INFLIGHT>,
    pub pending_acks: heapless::Vec<SplitAck, MAX_INFLIGHT>,
}

impl<const MAX_INFLIGHT: usize> SplitProtocolState<MAX_INFLIGHT> {
    pub const fn new(version: MqttVersion) -> Self {
        Self {
            version,
            next_packet_id: 1,
            outbound: InflightQueue::new(),
            inbound_qos2: InboundQos2::new(),
            pending_acks: heapless::Vec::new(),
        }
    }

    fn alloc_packet_id(&mut self) -> u16 {
        let id = self.next_packet_id;
        self.next_packet_id = self.next_packet_id.wrapping_add(1);
        if self.next_packet_id == 0 {
            self.next_packet_id = 1;
        }
        id
    }
}

/// Independent TX half for publishing from any Embassy task while `MqttSplitReader` awaits RX.
pub struct MqttSplitWriter<'s, W, const BUF_SIZE: usize = 1024, const MAX_INFLIGHT: usize = 8> {
    writer: W,
    state: &'s Mutex<RefCell<SplitProtocolState<MAX_INFLIGHT>>>,
    tx_buf: [u8; BUF_SIZE],
}

impl<'s, W: Write, const BUF_SIZE: usize, const MAX_INFLIGHT: usize>
    MqttSplitWriter<'s, W, BUF_SIZE, MAX_INFLIGHT>
{
    pub fn new(writer: W, state: &'s Mutex<RefCell<SplitProtocolState<MAX_INFLIGHT>>>) -> Self {
        Self {
            writer,
            state,
            tx_buf: [0u8; BUF_SIZE],
        }
    }

    /// Flushes any pending protocol ACKs (`PUBACK`, `PUBREC`, `PUBREL`, `PUBCOMP`)
    /// queued by `MqttSplitReader`.
    pub async fn flush_acks(&mut self) -> Result<(), MqttError<EmbeddedIoError<W::Error>>>
    where
        W::Error: core::fmt::Debug,
    {
        loop {
            let next = critical_section::with(|cs| {
                let mut st = self.state.borrow_ref_mut(cs);
                let version = st.version;
                if st.pending_acks.is_empty() {
                    None
                } else {
                    Some((st.pending_acks.remove(0), version))
                }
            });
            let Some((ack, version)) = next else {
                break;
            };
            let len = match ack {
                SplitAck::Ack(pid) => PubAck::new(pid).encode(&mut self.tx_buf, version),
                SplitAck::Rec(pid) => PubRec::new(pid).encode(&mut self.tx_buf, version),
                SplitAck::Rel(pid) => PubRel::new(pid).encode(&mut self.tx_buf, version),
                SplitAck::Comp(pid) => PubComp::new(pid).encode(&mut self.tx_buf, version),
            }
            .map_err(MqttError::from)?;
            self.writer
                .write_all(&self.tx_buf[..len])
                .await
                .map_err(EmbeddedIoError::Io)?;
        }
        Ok(())
    }

    /// Publishes a message concurrently with `MqttSplitReader::recv_next()`.
    pub async fn publish(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
        retain: bool,
    ) -> Result<(), MqttError<EmbeddedIoError<W::Error>>>
    where
        W::Error: core::fmt::Debug,
    {
        self.flush_acks().await?;
        let (version, packet_id) = critical_section::with(|cs| {
            let mut st = self.state.borrow_ref_mut(cs);
            let pid = if qos != QoS::AtMostOnce {
                Some(st.alloc_packet_id())
            } else {
                None
            };
            (st.version, pid)
        });

        let mut pkt = Publish::new(topic, payload, qos);
        pkt.packet_id = packet_id;
        pkt.retain = retain;
        let len = pkt
            .encode(&mut self.tx_buf, version)
            .map_err(MqttError::from)?;

        if let Some(pid) = packet_id {
            critical_section::with(|cs| {
                self.state
                    .borrow_ref_mut(cs)
                    .outbound
                    .push(pid, qos)
                    .map_err(|_| MqttError::<EmbeddedIoError<W::Error>>::InflightQueueFull)
            })?;
        }

        self.writer
            .write_all(&self.tx_buf[..len])
            .await
            .map_err(EmbeddedIoError::Io)?;
        Ok(())
    }

    /// Zero-copy vectored publish (header in stack buffer + direct payload slice).
    pub async fn publish_vectored(
        &mut self,
        topic: &str,
        payload: &[u8],
        qos: QoS,
        retain: bool,
    ) -> Result<(), MqttError<EmbeddedIoError<W::Error>>>
    where
        W::Error: core::fmt::Debug,
    {
        self.flush_acks().await?;
        let (version, packet_id) = critical_section::with(|cs| {
            let mut st = self.state.borrow_ref_mut(cs);
            let pid = if qos != QoS::AtMostOnce {
                Some(st.alloc_packet_id())
            } else {
                None
            };
            (st.version, pid)
        });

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
            version,
        )
        .map_err(MqttError::from)?;

        if let Some(pid) = packet_id {
            critical_section::with(|cs| {
                self.state
                    .borrow_ref_mut(cs)
                    .outbound
                    .push(pid, qos)
                    .map_err(|_| MqttError::<EmbeddedIoError<W::Error>>::InflightQueueFull)
            })?;
        }

        self.writer
            .write_all(&hdr[..hdr_len])
            .await
            .map_err(EmbeddedIoError::Io)?;
        self.writer
            .write_all(payload)
            .await
            .map_err(EmbeddedIoError::Io)?;
        Ok(())
    }
}

/// Independent RX half for receiving packets concurrently with `MqttSplitWriter`.
pub struct MqttSplitReader<'s, R, const BUF_SIZE: usize = 1024, const MAX_INFLIGHT: usize = 8> {
    reader: R,
    state: &'s Mutex<RefCell<SplitProtocolState<MAX_INFLIGHT>>>,
    rx_frame: RxFrameBuffer<BUF_SIZE>,
    pending_consume: usize,
}

impl<'s, R: Read, const BUF_SIZE: usize, const MAX_INFLIGHT: usize>
    MqttSplitReader<'s, R, BUF_SIZE, MAX_INFLIGHT>
{
    pub fn new(reader: R, state: &'s Mutex<RefCell<SplitProtocolState<MAX_INFLIGHT>>>) -> Self {
        Self {
            reader,
            state,
            rx_frame: RxFrameBuffer::new(),
            pending_consume: 0,
        }
    }

    /// Reads and decodes the next complete packet; safe to cancel in `select!`.
    pub async fn recv_next<'p>(
        &'p mut self,
    ) -> Result<Option<MqttEvent<'p>>, MqttError<EmbeddedIoError<R::Error>>>
    where
        R::Error: core::fmt::Debug,
    {
        if self.pending_consume > 0 {
            self.rx_frame.consume(self.pending_consume);
            self.pending_consume = 0;
        }

        while self.rx_frame.next_frame_len()?.is_none() {
            if self.rx_frame.is_full() {
                return Err(MqttError::BufferTooSmall);
            }
            let n = self
                .reader
                .read(self.rx_frame.spare_mut())
                .await
                .map_err(EmbeddedIoError::Io)?;
            if n == 0 {
                return Err(MqttError::NotConnected);
            }
            self.rx_frame.commit(n);
        }

        let frame_len = self
            .rx_frame
            .next_frame_len()?
            .ok_or(MqttError::Protocol(ProtocolError::IncompletePacket))?;
        self.pending_consume = frame_len;

        let version = critical_section::with(|cs| self.state.borrow_ref(cs).version);
        let parsed = decode(&self.rx_frame.as_slice()[..frame_len], version)?;

        let ev = match parsed {
            Some(MqttPacket::Publish(p)) => {
                match (p.qos, p.packet_id) {
                    (QoS::AtLeastOnce, Some(pid)) => {
                        critical_section::with(|cs| {
                            self.state
                                .borrow_ref_mut(cs)
                                .pending_acks
                                .push(SplitAck::Ack(pid))
                                .map_err(|_| {
                                    MqttError::<EmbeddedIoError<R::Error>>::InflightQueueFull
                                })
                        })?;
                    }
                    (QoS::ExactlyOnce, Some(pid)) => {
                        critical_section::with(|cs| {
                            let mut st = self.state.borrow_ref_mut(cs);
                            st.inbound_qos2
                                .track(pid)
                                .map_err(|_| MqttError::InflightQueueFull)?;
                            st.pending_acks
                                .push(SplitAck::Rec(pid))
                                .map_err(|_| MqttError::InflightQueueFull)?;
                            Ok::<(), MqttError<EmbeddedIoError<R::Error>>>(())
                        })?;
                    }
                    _ => {}
                }
                Some(MqttEvent::Publish(p))
            }
            Some(MqttPacket::PubAck(ack)) => {
                critical_section::with(|cs| {
                    self.state
                        .borrow_ref_mut(cs)
                        .outbound
                        .acknowledge(ack.packet_id);
                });
                Some(MqttEvent::PubAck(ack))
            }
            Some(MqttPacket::PubRec(rec)) => {
                critical_section::with(|cs| {
                    let mut st = self.state.borrow_ref_mut(cs);
                    if st.outbound.mark_pubrel_sent(rec.packet_id) {
                        st.pending_acks
                            .push(SplitAck::Rel(rec.packet_id))
                            .map_err(|_| {
                                MqttError::<EmbeddedIoError<R::Error>>::InflightQueueFull
                            })?;
                    }
                    Ok::<(), MqttError<EmbeddedIoError<R::Error>>>(())
                })?;
                Some(MqttEvent::PubRec(rec))
            }
            Some(MqttPacket::PubRel(rel)) => {
                critical_section::with(|cs| {
                    let mut st = self.state.borrow_ref_mut(cs);
                    if st.inbound_qos2.handle_pubrel(rel.packet_id) {
                        st.pending_acks
                            .push(SplitAck::Comp(rel.packet_id))
                            .map_err(|_| {
                                MqttError::<EmbeddedIoError<R::Error>>::InflightQueueFull
                            })?;
                    }
                    Ok::<(), MqttError<EmbeddedIoError<R::Error>>>(())
                })?;
                Some(MqttEvent::PubRel(rel))
            }
            Some(MqttPacket::PubComp(comp)) => {
                critical_section::with(|cs| {
                    self.state
                        .borrow_ref_mut(cs)
                        .outbound
                        .acknowledge(comp.packet_id);
                });
                Some(MqttEvent::PubComp(comp))
            }
            Some(MqttPacket::SubAck(sub)) => Some(MqttEvent::SubAck(sub)),
            Some(MqttPacket::UnsubAck(unsub)) => Some(MqttEvent::UnsubAck(unsub)),
            Some(MqttPacket::PingResp) => Some(MqttEvent::PingResp),
            Some(MqttPacket::Disconnect(_)) => Some(MqttEvent::Disconnect),
            _ => None,
        };
        Ok(ev)
    }
}
