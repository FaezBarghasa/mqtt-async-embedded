//! # Non-Blocking Polled MQTT Client (RTIC v2 & Bare-Metal Superloop Ready)
//!
//! Provides a zero-`.await`, non-blocking `step()` driver for environments where
//! async executors are not used or where deterministic WCET polling is required.

use crate::error::MqttError;
use crate::transport::TransportError;
use mqtt_core::RxFrameBuffer;
use mqtt_packet::{MqttPacket, MqttVersion, decode};

/// Non-blocking byte-stream transport for bare-metal superloops and RTIC tasks.
///
/// `Ok(None)` indicates `WouldBlock` (no data available / TX ring full).
pub trait NonBlockingTransport {
    type Error: TransportError;

    /// Attempts to write `buf` without blocking. Returns `Ok(None)` on `WouldBlock`.
    fn try_write(&mut self, buf: &[u8]) -> Result<Option<usize>, Self::Error>;

    /// Attempts to read into `buf` without blocking. Returns `Ok(None)` on `WouldBlock`, `Ok(Some(0))` on EOF.
    fn try_read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, Self::Error>;
}

/// Non-blocking polled MQTT frame reader for RTIC / superloop integration.
pub struct NbFrameReader<T: NonBlockingTransport, const BUF_SIZE: usize = 1024> {
    transport: T,
    rx_frame: RxFrameBuffer<BUF_SIZE>,
    pending_consume: usize,
    version: MqttVersion,
}

impl<T: NonBlockingTransport, const BUF_SIZE: usize> NbFrameReader<T, BUF_SIZE> {
    pub const fn new(transport: T, version: MqttVersion) -> Self {
        Self {
            transport,
            rx_frame: RxFrameBuffer::new(),
            pending_consume: 0,
            version,
        }
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }

    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    /// Non-blocking poll step: reads available bytes and decodes the next complete MQTT packet if ready.
    /// Returns `Ok(None)` if no complete packet is available yet (`WouldBlock`).
    pub fn poll_packet<'a>(
        &'a mut self,
    ) -> Result<Option<MqttPacket<'a>>, MqttError<T::Error>>
    where
        T::Error: TransportError,
    {
        if self.pending_consume > 0 {
            self.rx_frame.consume(self.pending_consume);
            self.pending_consume = 0;
        }

        if self.rx_frame.next_frame_len()?.is_none() && !self.rx_frame.is_full() {
            match self.transport.try_read(self.rx_frame.spare_mut())? {
                Some(0) => return Err(MqttError::NotConnected),
                Some(n) => self.rx_frame.commit(n),
                None => {}
            }
        }

        if let Some(frame_len) = self.rx_frame.next_frame_len()? {
            self.pending_consume = frame_len;
            let pkt = decode(&self.rx_frame.as_slice()[..frame_len], self.version)?;
            Ok(pkt)
        } else {
            Ok(None)
        }
    }
}
