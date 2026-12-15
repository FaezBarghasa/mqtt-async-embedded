#![no_std]
#![no_main]

use cortex_m_rt::entry;
use cortex_m_semihosting::{debug, hprintln};
use mqtt_core::{ConnState, MqttEngine, NoopWatchdog};
use mqtt_packet::{EncodePacket, MqttPacket, MqttVersion, Publish, QoS};
use panic_halt as _;

#[entry]
fn main() -> ! {
    let mut engine: MqttEngine<512, 256, 4> = MqttEngine::new(MqttVersion::V5, 30);
    let mut wdt = NoopWatchdog;

    // 1. Feed MQTT 5.0 CONNACK (1 byte at a time)
    for &b in &[0x20u8, 0x03, 0x00, 0x00, 0x00] {
        engine.rx_spare_mut()[0] = b;
        engine.rx_commit(1, 10);
    }
    assert!(matches!(
        engine.step_rx().unwrap(),
        Some(MqttPacket::ConnAck(_))
    ));
    assert_eq!(engine.state, ConnState::Connected);

    // 2. Feed QoS 1 PUBLISH and verify single-pass PUBACK generation
    let mut pub_buf = [0u8; 64];
    let mut p = Publish::new("qemu/m3/hil", b"ok", QoS::AtLeastOnce);
    p.packet_id = Some(42);
    let plen = p.encode(&mut pub_buf, MqttVersion::V5).unwrap();
    engine.rx_spare_mut()[..plen].copy_from_slice(&pub_buf[..plen]);
    engine.rx_commit(plen, 20);

    {
        let (pkt, tx) = engine.step_rx_with_tx().unwrap();
        assert!(matches!(pkt, Some(MqttPacket::Publish(_))));
        assert_eq!(tx, &[0x40, 0x02, 0x00, 0x2A]);
    }
    engine.tx_advance(4, 20);

    // 3. Verify keep-alive tick
    assert!(engine.tick(16_000, &mut wdt).unwrap());
    assert_eq!(engine.tx_pending(), &[0xC0, 0x00]);

    let _ = hprintln!("QEMU Cortex-M3 no_std HIL: PASS");
    debug::exit(debug::EXIT_SUCCESS);
    loop {}
}
