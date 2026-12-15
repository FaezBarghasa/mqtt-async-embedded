//! # Zero-Allocation BipBuffer Stream Frame Reassembly
//!
//! Provides O(1) zero-`memmove` consume on steady-state and coalesced-burst reads
//! in `#![forbid(unsafe_code)]`, compacting only on the rare wrap-around straddle.

use mqtt_packet::{FixedHeader, PacketError};

/// Fixed-capacity BipBuffer for incremental MQTT packet framing.
#[derive(Debug, Clone)]
pub struct RxFrameBuffer<const CAP: usize> {
    buf: [u8; CAP],
    read: usize,
    a_end: usize,
    b_end: usize,
    in_b: bool,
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
            read: 0,
            a_end: 0,
            b_end: 0,
            in_b: false,
        }
    }

    /// Number of buffered unconsumed bytes.
    #[inline]
    pub const fn len(&self) -> usize {
        (self.a_end - self.read) + self.b_end
    }

    /// Returns true if no unconsumed bytes are buffered.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns true if no contiguous spare space is available without compaction.
    #[inline]
    pub const fn is_full(&self) -> bool {
        self.len() >= CAP
    }

    /// Clears all buffered bytes in O(1).
    #[inline]
    pub fn clear(&mut self) {
        self.read = 0;
        self.a_end = 0;
        self.b_end = 0;
        self.in_b = false;
    }

    /// Returns the largest contiguous writable spare slice for `transport.recv()` or DMA.
    #[inline]
    pub fn spare_mut(&mut self) -> &mut [u8] {
        if !self.in_b {
            let tail_free = CAP - self.a_end;
            if tail_free > 0 {
                return &mut self.buf[self.a_end..CAP];
            }
            // Tail reached CAP; wrap writes into region B [0..self.read]
            if self.read > 0 {
                self.in_b = true;
                return &mut self.buf[0..self.read];
            }
            &mut []
        } else {
            &mut self.buf[self.b_end..self.read]
        }
    }

    /// Commits `n` newly received bytes into the active write region in O(1).
    #[inline]
    pub fn commit(&mut self, n: usize) {
        if !self.in_b {
            self.a_end = self.a_end.saturating_add(n).min(CAP);
        } else {
            self.b_end = self.b_end.saturating_add(n).min(self.read);
        }
    }

    /// Returns the contiguous readable slice starting at `read`.
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[self.read..self.a_end]
    }

    /// Linearizes region A + region B only when a single MQTT frame straddles the wrap boundary.
    fn linearize_if_needed(&mut self) {
        if self.b_end == 0 {
            return;
        }
        let a_len = self.a_end - self.read;
        if a_len == 0 {
            self.read = 0;
            self.a_end = self.b_end;
            self.b_end = 0;
            self.in_b = false;
            return;
        }
        self.buf[..self.a_end].rotate_left(self.read);
        self.read = 0;
        self.a_end = a_len + self.b_end;
        self.b_end = 0;
        self.in_b = false;
    }

    /// Inspects the next complete MQTT frame length if available.
    pub fn next_frame_len(&mut self) -> Result<Option<usize>, PacketError> {
        if self.is_empty() {
            return Ok(None);
        }

        // If region A doesn't have a complete frame and region B has bytes, linearize the straddle.
        if self.b_end > 0 {
            let a_slice = &self.buf[self.read..self.a_end];
            let need_linearize = match FixedHeader::decode(a_slice) {
                Ok((hdr, hdr_len)) => match hdr_len.checked_add(hdr.remaining_length) {
                    Some(total) => a_slice.len() < total,
                    None => return Err(PacketError::PayloadTooLarge),
                },
                Err(PacketError::IncompletePacket) => true,
                Err(e) => return Err(e),
            };
            if need_linearize {
                self.linearize_if_needed();
            }
        }

        let slice = &self.buf[self.read..self.a_end];
        match FixedHeader::decode(slice) {
            Ok((hdr, hdr_len)) => {
                let total_len = hdr_len
                    .checked_add(hdr.remaining_length)
                    .ok_or(PacketError::PayloadTooLarge)?;
                if total_len > CAP {
                    return Err(PacketError::BufferTooSmall);
                }
                if slice.len() < total_len {
                    Ok(None)
                } else {
                    Ok(Some(total_len))
                }
            }
            Err(PacketError::IncompletePacket) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Consumes `n` bytes from region A in O(1) with ZERO `memmove`.
    #[inline]
    pub fn consume(&mut self, n: usize) {
        let a_len = self.a_end - self.read;
        let count = n.min(a_len);
        self.read += count;
        if self.read == self.a_end {
            self.read = 0;
            self.a_end = self.b_end;
            self.b_end = 0;
            self.in_b = false;
        }
    }
}
