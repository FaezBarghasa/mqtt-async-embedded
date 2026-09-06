//! # Storage Traits for Non-Volatile Memory and RTC Retentive State
//!
//! Provides zero-allocation, `no_std` traits for persistent flash storage
//! and ultra-fast RTC/backup SRAM memory for low-power deep-sleep cycles.

use core::fmt::Debug;

/// Storage errors encountered during flash or RTC operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum StorageError {
    KeyNotFound,
    BufferTooSmall,
    CapacityFull,
    CorruptedData,
    IoFailure,
}

impl core::fmt::Display for StorageError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::KeyNotFound => write!(f, "Key not found in persistent store"),
            Self::BufferTooSmall => write!(f, "Destination buffer too small"),
            Self::CapacityFull => write!(f, "Flash/RTC storage capacity exceeded"),
            Self::CorruptedData => write!(f, "CRC/Checksum mismatch on stored block"),
            Self::IoFailure => write!(f, "Hardware flash read/write error"),
        }
    }
}

impl core::error::Error for StorageError {}

/// Abstract Flash/NVM key-blob persistence trait for persisting inflight queues.
pub trait FlashStorage {
    /// Stores binary data associated with a numeric key.
    fn store(&mut self, key: u32, data: &[u8]) -> Result<(), StorageError>;

    /// Loads binary data associated with a numeric key into `out_buf`.
    /// Returns the number of bytes read.
    fn load(&self, key: u32, out_buf: &mut [u8]) -> Result<usize, StorageError>;

    /// Erases the record with the specified key.
    fn remove(&mut self, key: u32) -> Result<(), StorageError>;
}

/// Abstract RTC/Backup SRAM storage for ultra-low-power deep sleep retention.
///
/// Typically maps to STM32 RTC backup registers (e.g. `BKP0R..BKP31R`)
/// or ESP32 RTC slow memory.
pub trait RtcStorage {
    /// Saves a 32-bit word to an RTC backup register index.
    fn backup_u32(&mut self, reg_idx: u8, val: u32) -> Result<(), StorageError>;

    /// Restores a 32-bit word from an RTC backup register index.
    fn restore_u32(&self, reg_idx: u8) -> Result<u32, StorageError>;
}
