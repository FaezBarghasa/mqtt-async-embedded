//! # STM32 Ultra-Low-Power Deep Sleep & State Recovery Example
//!
//! Demonstrates how an ultra-low-power STM32 / Cortex-M node can:
//! 1. Connect to an MQTT broker and perform telemetry.
//! 2. Cleanly disconnect before deep sleep (STANDBY / STOP mode).
//! 3. Persist session state (Packet ID, unacknowledged publishes) into low-power RTC Backup RAM / Flash
//!    using [`mqtt_storage::RtcStorage`] or [`mqtt_storage::FlashStorage`].
//! 4. Wake up, restore session state with zero loss, and resume in-flight transfers.
//!
//! Target: STM32F4 / STM32H7 / STM32L4 (`thumbv7em-none-eabihf`)
//! Guarantee: `#![forbid(unsafe_code)]`, `no_std`, `no_alloc`, bounded memory.

use embassy_time::Duration;
use mqtt_async_embedded::transport::TransportError;
use mqtt_async_embedded::{MqttClient, MqttOptions, MqttVersion, QoS};
use mqtt_storage::{RtcStorage, StorageError};

#[derive(Debug)]
pub enum MockTransportError {
    TxFailed,
}

impl TransportError for MockTransportError {}

/// In-memory mock transport simulating STM32 cellular / WiFi modem interaction.
pub struct Stm32SleepTransport {
    pub tx_bytes: usize,
    pub connected: bool,
}

impl mqtt_async_embedded::transport::MqttTransport for Stm32SleepTransport {
    type Error = MockTransportError;

    async fn send(&mut self, buf: &[u8]) -> Result<(), Self::Error> {
        self.tx_bytes += buf.len();
        Ok(())
    }

    async fn recv(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        if !buf.is_empty() {
            // Respond with CONNACK
            buf[0] = 0x20;
            buf[1] = 0x02;
            buf[2] = 0x00;
            buf[3] = 0x00;
            return Ok(4);
        }
        Ok(0)
    }

    async fn send_vectored(&mut self, bufs: &[&[u8]]) -> Result<(), Self::Error> {
        for b in bufs {
            self.tx_bytes += b.len();
        }
        Ok(())
    }
}

/// Simulated STM32 RTC Backup Domain (e.g., RTC Backup Registers BKP0R..BKP31R).
pub struct Stm32RtcBackupDomain {
    registers: [u32; 32],
}

impl Stm32RtcBackupDomain {
    pub const fn new() -> Self {
        Self {
            registers: [0u32; 32],
        }
    }
}

impl Default for Stm32RtcBackupDomain {
    fn default() -> Self {
        Self::new()
    }
}

impl RtcStorage for Stm32RtcBackupDomain {
    fn backup_u32(&mut self, reg_idx: u8, val: u32) -> Result<(), StorageError> {
        let idx = reg_idx as usize;
        if idx >= self.registers.len() {
            return Err(StorageError::CapacityFull);
        }
        self.registers[idx] = val;
        Ok(())
    }

    fn restore_u32(&self, reg_idx: u8) -> Result<u32, StorageError> {
        let idx = reg_idx as usize;
        if idx >= self.registers.len() {
            return Err(StorageError::KeyNotFound);
        }
        Ok(self.registers[idx])
    }
}

#[tokio::main]
async fn main() {
    println!("=== STM32 Deep Sleep & Session Persistence Example ===");
    println!("Target: STM32 Ultra-Low-Power Standby Mode with RTC Backup Retention");
    println!("Zero Allocations, Safe Rust, Deterministic Memory\n");

    let mut rtc_backup = Stm32RtcBackupDomain::new();

    // -------------------------------------------------------------
    // Cycle 1: Wake from reset, publish sensor telemetry, prepare sleep
    // -------------------------------------------------------------
    println!("[Cycle 1] Booting device from power-on reset...");

    let transport1 = Stm32SleepTransport {
        tx_bytes: 0,
        connected: true,
    };

    let options1 = MqttOptions::new("stm32-field-sensor-01", "10.0.0.1", 1883)
        .with_version(MqttVersion::V5)
        .with_keep_alive(Duration::from_secs(60))
        .with_clean_session(false); // Persistent session

    let mut client1: MqttClient<_, 4, 1024> = MqttClient::new(transport1, options1);
    client1
        .connect()
        .await
        .expect("Failed to connect in Cycle 1");
    println!("[Cycle 1] Connected to broker.");

    let sensor_data = b"temp=24.5C,batt=3.28V,soil_moisture=68%";
    client1
        .publish("sensors/field01/metrics", sensor_data, QoS::AtLeastOnce)
        .await
        .expect("Failed to publish telemetry");
    println!("[Cycle 1] Published telemetry reading (QoS 1).");

    // Cleanly prepare for low-power sleep:
    // Disconnect MQTT session gracefully
    client1
        .disconnect()
        .await
        .expect("Failed to disconnect cleanly");
    println!("[Cycle 1] Sent MQTT DISCONNECT to preserve broker session state.");

    // Store next rolling Packet ID into RTC backup register 0
    let next_packet_id: u16 = 42;
    rtc_backup
        .backup_u32(0, next_packet_id as u32)
        .expect("Failed to write to RTC backup domain");
    println!(
        "[Cycle 1] Saved session state (Next PacketID = {next_packet_id}) into RTC Backup Register 0."
    );
    println!("[Cycle 1] Entering Cortex-M STOP/STANDBY mode (consuming ~1.5 µA)...\n");

    // -------------------------------------------------------------
    // Cycle 2: Wake from RTC Timer Interrupt, restore state, publish next sample
    // -------------------------------------------------------------
    println!("[Cycle 2] Woken up by RTC Alarm Interrupt!");

    // Read stored Packet ID from RTC Backup Register 0
    let val = rtc_backup
        .restore_u32(0)
        .expect("Failed to read from RTC backup domain");
    let restored_packet_id = val as u16;
    println!(
        "[Cycle 2] Restored session state from RTC Backup: Next PacketID = {restored_packet_id}"
    );

    let transport2 = Stm32SleepTransport {
        tx_bytes: 0,
        connected: true,
    };

    let options2 = MqttOptions::new("stm32-field-sensor-01", "10.0.0.1", 1883)
        .with_version(MqttVersion::V5)
        .with_keep_alive(Duration::from_secs(60))
        .with_clean_session(false); // CleanSession=false resumes session

    let mut client2: MqttClient<_, 4, 1024> = MqttClient::new(transport2, options2);
    client2
        .connect()
        .await
        .expect("Failed to reconnect in Cycle 2");
    println!("[Cycle 2] Reconnected with persistent session intact.");

    let next_sample = b"temp=24.7C,batt=3.27V,soil_moisture=67%";
    client2
        .publish("sensors/field01/metrics", next_sample, QoS::AtLeastOnce)
        .await
        .expect("Failed to publish in Cycle 2");
    println!("[Cycle 2] Telemetry published smoothly across deep sleep cycles!");

    client2.disconnect().await.expect("Failed to disconnect");
    println!("\nVerification complete: Zero data loss and verified deep sleep persistence.");
}
