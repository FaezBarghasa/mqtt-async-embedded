//! # Strongly typed MQTT domain primitives

use core::num::NonZeroU16;

/// A strictly valid MQTT Packet Identifier.
/// MQTT 5.0 Section 2.2.1: Packet Identifier MUST be non-zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub struct PacketId(pub NonZeroU16);

impl PacketId {
    /// Creates a new `PacketId` if the value is non-zero.
    #[inline]
    pub const fn new(id: u16) -> Option<Self> {
        match NonZeroU16::new(id) {
            Some(nz) => Some(Self(nz)),
            None => None,
        }
    }

    /// Returns the primitive `u16` value.
    #[inline]
    pub const fn get(self) -> u16 {
        self.0.get()
    }
}

impl From<PacketId> for u16 {
    #[inline]
    fn from(pid: PacketId) -> Self {
        pid.get()
    }
}

impl core::fmt::Display for PacketId {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.0.get())
    }
}
