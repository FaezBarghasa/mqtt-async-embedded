#![no_main]

use libfuzzer_sys::fuzz_target;
use mqtt_core::{MqttEngine, NoopWatchdog};
use mqtt_packet::MqttVersion;

fuzz_target!(|data: &[u8]| {
    let mut engine: MqttEngine<256, 256, 4> = MqttEngine::new(MqttVersion::V5, 10);
    let mut wdt = NoopWatchdog;
    let mut offset = 0;
    let mut now_ms = 0u32;

    while offset < data.len() {
        let chunk_len = ((data[offset] as usize) & 0x0F).max(1);
        let end = (offset + chunk_len).min(data.len());
        let spare = engine.rx_spare_mut();
        let copy_len = spare.len().min(end - offset);
        if copy_len > 0 {
            spare[..copy_len].copy_from_slice(&data[offset..offset + copy_len]);
            engine.rx_commit(copy_len, now_ms);
        }
        offset += copy_len.max(1);
        now_ms = now_ms.wrapping_add(100);

        while let Ok((Some(_), tx)) = engine.step_rx_with_tx() {
            let tx_len = tx.len();
            engine.tx_advance(tx_len, now_ms);
        }
        let _ = engine.tick(now_ms, &mut wdt);
        let _ = engine.poll_retransmit(now_ms, 500, 3);
    }
});
