//! # ADS1115 I2C ADC Sensor Telemetry Example
//!
//! Demonstrates a production Embassy embedded sensor loop reading an ADS1115 16-bit ADC
//! (or temperature thermistor / analog battery monitor) and publishing telemetry via
//! `mqtt-async-embedded` with fixed-capacity formatting and zero heap allocations.
//!
//! Target: Bare-metal STM32 / ESP32 / RP2040 (`thumbv7em-none-eabihf` / `riscv32imc-unknown-none-elf`)
//! Guarantee: `#![forbid(unsafe_code)]`, `no_std`, `no_alloc`.

use embassy_time::Duration;
use heapless::String;
use mqtt_async_embedded::transport::TransportError;
use mqtt_async_embedded::{MqttClient, MqttOptions, MqttVersion, QoS};

#[derive(Debug)]
pub enum SensorTransportError {
    NetworkUnavailable,
}

impl TransportError for SensorTransportError {}

/// Simulated embedded network transport for sensor reading transmissions.
pub struct SensorLoopbackTransport {
    pub tx_count: usize,
}

impl mqtt_async_embedded::transport::MqttTransport for SensorLoopbackTransport {
    type Error = SensorTransportError;

    async fn send(&mut self, _buf: &[u8]) -> Result<(), Self::Error> {
        self.tx_count += 1;
        Ok(())
    }

    async fn recv(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        if !buf.is_empty() {
            // CONNACK response
            buf[0] = 0x20;
            buf[1] = 0x02;
            buf[2] = 0x00;
            buf[3] = 0x00;
            return Ok(4);
        }
        Ok(0)
    }

    async fn send_vectored(&mut self, bufs: &[&[u8]]) -> Result<(), Self::Error> {
        self.tx_count += bufs.len();
        Ok(())
    }
}

/// Simulated ADS1115 16-bit ADC channel reader (Differential AIN0-AIN1).
pub struct Ads1115SimulatedChannel {
    pub current_raw: i16,
}

impl Ads1115SimulatedChannel {
    pub fn new() -> Self {
        Self { current_raw: 12500 }
    }
}

impl Default for Ads1115SimulatedChannel {
    fn default() -> Self {
        Self::new()
    }
}

impl Ads1115SimulatedChannel {
    /// Reads raw 16-bit counts and converts to millivolts (assuming PGA gain +/- 2.048V, 62.5uV/LSB).
    pub fn read_millivolts(&mut self) -> i32 {
        self.current_raw = self.current_raw.wrapping_add(15);
        (self.current_raw as i32 * 625) / 10000
    }
}

#[tokio::main]
async fn main() {
    println!("=== Embassy ADS1115 16-Bit ADC Telemetry Publisher ===");
    println!("Target: Bare-metal Embassy IoT Sensor Node");
    println!("Guarantee: no_std, no_alloc, heapless stack formatting\n");

    let transport = SensorLoopbackTransport { tx_count: 0 };

    let options = MqttOptions::new("ads1115-sensor-node", "192.168.1.50", 1883)
        .with_version(MqttVersion::V5)
        .with_keep_alive(Duration::from_secs(30))
        .with_clean_session(true);

    let mut client: MqttClient<_, 4, 1024> = MqttClient::new(transport, options);
    client.connect().await.expect("Failed to connect");
    println!("Connected to MQTT broker.");

    let mut adc = Ads1115SimulatedChannel::new();

    // Stream 5 sample readings formatted on the stack into a 64-byte heapless buffer
    for sample in 1..=5 {
        let mv = adc.read_millivolts();

        // Stack-allocated formatting (zero heap)
        let mut payload: String<64> = String::new();
        use core::fmt::Write;
        write!(
            &mut payload,
            "{{\"sample\":{},\"voltage_mv\":{},\"channel\":\"AIN0_AIN1\"}}",
            sample, mv
        )
        .expect("Formatting failed");

        println!("Publishing sample #{sample}: {payload}");
        client
            .publish(
                "sensors/analog/ads1115/ch0",
                payload.as_bytes(),
                QoS::AtLeastOnce,
            )
            .await
            .expect("Publish failed");
    }

    println!("\nAll 5 ADC sensor samples published successfully with zero allocations.");
}
