//! # Zero-Allocation Stream Frame Reassembly Buffer
//!
//! Handles arbitrary TCP/UART fragmentation (down to 1-byte reads) and
//! multi-packet coalesced bursts without heap allocation or data loss.

use crate::error::ProtocolError;
use mqtt_packet::{FixedHeader, PacketError};

/// Fixed-capacity receive buffer for incremental MQTT packet framing.
#[derive(Debug, Clone)]
pub struct RxFrameBuffer<const CAP: usize> {
    buf: [u8; CAP],
    len: usize,
}

impl<const CAP: usize> Default for RxFrameBuffer<CAP> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const CAP: usize> RxFrameBuffer<CAP> {
    /// Creates an empty receive frame buffer.
    pub const fn new() -> Self {
        Self {
            buf: [0u8; CAP],
            len: 0,
        }
    }

    /// Number of buffered unconsumed bytes.
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns true if no unconsumed bytes are buffered.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns true if the buffer has no spare capacity.
    #[inline]
    pub const fn is_full(&self) -> bool {
        self.len >= CAP
    }

    /// Clears all buffered bytes.
    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
    }

    /// Returns the writable spare slice for `transport.recv()` or DMA.
    #[inline]
    pub fn spare_mut(&mut self) -> &mut [u8] {
        &mut self.buf[self.len..]
    }

    /// Commits `n` newly received bytes into the buffer.
    #[inline]
    pub fn commit(&mut self, n: usize) {
        self.len = self.len.saturating_add(n).min(CAP);
    }

    /// Returns the currently buffered bytes.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    /// Inspects the next complete MQTT frame length if available.
    ///
    /// - `Ok(Some(frame_len))`: a complete frame of `frame_len` bytes is ready at `&as_slice()[..frame_len]`.
    /// - `Ok(None)`: incomplete frame; caller should read more bytes.
    /// - `Err(ProtocolError::BufferTooSmall)`: frame exceeds `CAP` and can never fit.
    /// - `Err(ProtocolError::MalformedPacket)`: invalid fixed header or varint.
    pub fn next_frame_len(&self) -> Result<Option<usize>, ProtocolError> {
        if self.len == 0 {
            return Ok(None);
        }

        match FixedHeader::decode(&self.buf[..self.len]) {
            Ok((hdr, hdr_len)) => {
                let total_len = hdr_len
                    .checked_add(hdr.remaining_length)
                    .ok_or(ProtocolError::MalformedPacket)?;
                if total_len > CAP {
                    return Err(ProtocolError::BufferTooSmall);
                }
                if self.len < total_len {
                    Ok(None)
                } else {
                    Ok(Some(total_len))
                }
            }
            Err(PacketError::IncompletePacket) => Ok(None),
            Err(e) => Err(ProtocolError::from(e)),
        }
    }

    /// Consumes `n` bytes from the front of the buffer, shifting any remaining bytes.
    #[inline]
    pub fn consume(&mut self, n: usize) {
        let count = n.min(self.len);
        if count == 0 {
            return;
        }
        if count < self.len {
            self.buf.copy_within(count..self.len, 0);
        }
        self.len -= count;
    }
}
