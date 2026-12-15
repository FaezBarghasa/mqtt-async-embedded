//! # State Machine & Inflight Tests
//!
//! Tests the deterministic pure protocol state machine and collision detection logic in mqtt-core.

use mqtt_core::error::ProtocolError;
use mqtt_core::inflight::InflightQueue;
use mqtt_core::state::{ConnState, StateAction, StateEvent, transition};

use mqtt_packet::QoS;

#[test]
fn test_state_machine_connection_lifecycle() {
    let mut state = ConnState::Disconnected;

    // Connect requested
    let (next, action) = transition(state, StateEvent::ConnectRequested).unwrap();
    assert_eq!(next, ConnState::Connecting);
    assert_eq!(action, StateAction::None);
    state = next;

    // Transport connected -> sends CONNECT
    let (next, action) = transition(state, StateEvent::TransportConnected).unwrap();
    assert_eq!(next, ConnState::WaitingForConnAck);
    assert_eq!(action, StateAction::SendConnect);
    state = next;

    // CONNACK received -> Connected
    let (next, action) = transition(
        state,
        StateEvent::ConnAckReceived {
            session_present: false,
        },
    )
    .unwrap();
    assert_eq!(next, ConnState::Connected);
    assert_eq!(
        action,
        StateAction::NotifyConnected {
            session_present: false
        }
    );
    state = next;

    // Keepalive ping
    let (next, action) = transition(state, StateEvent::KeepAliveExpired).unwrap();
    assert_eq!(next, ConnState::Connected);
    assert_eq!(action, StateAction::SendPing);
    state = next;

    // Disconnect requested
    let (next, action) = transition(state, StateEvent::DisconnectRequested).unwrap();
    assert_eq!(next, ConnState::Disconnecting);
    assert_eq!(action, StateAction::SendDisconnect);
    state = next;

    // Transport closed
    let (next, action) = transition(state, StateEvent::TransportClosed).unwrap();
    assert_eq!(next, ConnState::Disconnected);
    assert_eq!(action, StateAction::NotifyDisconnected);
}

#[test]
fn test_state_machine_reconnect_on_unexpected_drop() {
    let state = ConnState::Connected;
    let (next, action) = transition(state, StateEvent::TransportClosed).unwrap();
    assert_eq!(next, ConnState::Reconnecting { attempt: 1 });
    assert_eq!(action, StateAction::ScheduleReconnect { attempt: 1 });

    // Repeated drop during reconnect increases attempt
    let (next, action) = transition(next, StateEvent::TransportClosed).unwrap();
    assert_eq!(next, ConnState::Reconnecting { attempt: 2 });
    assert_eq!(action, StateAction::ScheduleReconnect { attempt: 2 });
}

#[test]
fn test_state_machine_invalid_transition() {
    let state = ConnState::Disconnected;
    let err = transition(state, StateEvent::KeepAliveExpired).unwrap_err();
    assert_eq!(err, ProtocolError::StateMismatch);
}

#[test]
fn test_state_machine_disconnect_from_connecting_and_reconnecting() {
    // Abort while connecting
    let (next, action) =
        transition(ConnState::Connecting, StateEvent::DisconnectRequested).unwrap();
    assert_eq!(next, ConnState::Disconnected);
    assert_eq!(action, StateAction::NotifyDisconnected);

    // Abort while waiting for connack
    let (next, action) = transition(
        ConnState::WaitingForConnAck,
        StateEvent::DisconnectRequested,
    )
    .unwrap();
    assert_eq!(next, ConnState::Disconnecting);
    assert_eq!(action, StateAction::SendDisconnect);

    // Abort while reconnecting
    let (next, action) = transition(
        ConnState::Reconnecting { attempt: 3 },
        StateEvent::DisconnectRequested,
    )
    .unwrap();
    assert_eq!(next, ConnState::Disconnected);
    assert_eq!(action, StateAction::NotifyDisconnected);

    // KeepAlive tick while waiting for connack is harmless
    let (next, action) =
        transition(ConnState::WaitingForConnAck, StateEvent::KeepAliveExpired).unwrap();
    assert_eq!(next, ConnState::WaitingForConnAck);
    assert_eq!(action, StateAction::None);
}

#[test]
fn test_inflight_queue_and_collision_detection() {
    let mut queue: InflightQueue<8> = InflightQueue::new();
    assert!(queue.is_empty());

    // Push packet 1
    assert!(queue.push(1, QoS::AtLeastOnce).is_ok());
    assert_eq!(queue.len(), 1);

    // Collision detection: pushing packet 1 again fails
    assert_eq!(queue.push(1, QoS::AtLeastOnce), Err(1));

    // Push packet 2
    assert!(queue.push(2, QoS::ExactlyOnce).is_ok());
    assert_eq!(queue.len(), 2);

    // Advance packet 2 to PubRelSent
    assert!(queue.mark_pubrel_sent(2));

    // Acknowledge packet 1
    assert!(queue.acknowledge(1));
    assert_eq!(queue.len(), 1);
    assert_eq!(queue.last_acked_id(), Some(1));

    // Now packet 1 can be pushed again without collision
    assert!(queue.push(1, QoS::AtLeastOnce).is_ok());
}

#[test]
fn test_sans_io_engine_qos2_disjoint_ids_and_watchdog() {
    use mqtt_core::{MqttEngine, Watchdog};
    use mqtt_packet::{EncodePacket, MqttPacket, MqttVersion, Publish};

    struct TestWdt(u32);
    impl Watchdog for TestWdt {
        fn pet(&mut self) {
            self.0 += 1;
        }
    }

    let mut engine: MqttEngine<256, 256, 4> = MqttEngine::new(MqttVersion::V3_1_1, 10);
    let mut wdt = TestWdt(0);

    // Connect via CONNACK fed 1 byte at a time
    for &b in &[0x20u8, 0x02, 0x00, 0x00] {
        engine.rx_spare_mut()[0] = b;
        engine.rx_commit(1, 100);
    }
    assert!(matches!(
        engine.step_rx().unwrap(),
        Some(MqttPacket::ConnAck(_))
    ));
    assert_eq!(engine.state, ConnState::Connected);

    // Track outbound QoS 1 with packet_id = 1
    engine.outbound.push(1, QoS::AtLeastOnce).unwrap();

    // Receive inbound QoS 2 PUBLISH also with packet_id = 1
    let mut pub_buf = [0u8; 64];
    let mut p = Publish::new("in/qos2", b"hi", QoS::ExactlyOnce);
    p.packet_id = Some(1);
    let plen = p.encode(&mut pub_buf, MqttVersion::V3_1_1).unwrap();
    engine.rx_spare_mut()[..plen].copy_from_slice(&pub_buf[..plen]);
    engine.rx_commit(plen, 200);

    assert!(matches!(
        engine.step_rx().unwrap(),
        Some(MqttPacket::Publish(_))
    ));
    // PUBREC queued, and outbound packet_id = 1 is untouched!
    assert_eq!(engine.tx_pending(), &[0x50, 0x02, 0x00, 0x01]);
    assert_eq!(engine.outbound.len(), 1);
    engine.tx_advance(4, 200);

    // Tick at 6000ms (> keep_alive/2 = 5000ms) pets watchdog and queues PINGREQ
    assert!(engine.tick(6000, &mut wdt).unwrap());
    assert_eq!(wdt.0, 1);
    assert_eq!(engine.tx_pending(), &[0xC0, 0x00]);
}

#[test]
fn test_bipbuffer_wrap_and_straddle_linearization() {
    use mqtt_core::RxFrameBuffer;

    let mut rx: RxFrameBuffer<16> = RxFrameBuffer::new();
    // Fill 14 bytes (e.g. 7 PINGRESPs), consume 12 bytes (leaving 2 bytes at [12..14])
    for i in 0..7 {
        let spare = rx.spare_mut();
        spare[0] = 0xD0;
        spare[1] = 0x00;
        rx.commit(2);
        let _ = i;
    }
    assert_eq!(rx.next_frame_len().unwrap(), Some(2));
    rx.consume(12); // read = 12, a_end = 14

    // Write 2 more bytes at tail [14..16], then wrap into region B [0..2]
    let s1 = rx.spare_mut();
    assert_eq!(s1.len(), 2);
    s1[0] = 0xD0;
    s1[1] = 0x00;
    rx.commit(2); // a_end = 16

    // Now spare_mut() wraps to region B [0..12]
    let s2 = rx.spare_mut();
    assert_eq!(s2.len(), 12);
    // Write a 4-byte CONNACK straddling or in B
    s2[..4].copy_from_slice(&[0x20, 0x02, 0x00, 0x00]);
    rx.commit(4);

    // Consume the 2 PINGRESPs in region A -> O(1) wrap to region B
    assert_eq!(rx.next_frame_len().unwrap(), Some(2));
    rx.consume(2);
    assert_eq!(rx.next_frame_len().unwrap(), Some(2));
    rx.consume(2);
    // Now reading directly from linearized/wrapped CONNACK
    assert_eq!(rx.next_frame_len().unwrap(), Some(4));
    assert_eq!(rx.as_slice(), &[0x20, 0x02, 0x00, 0x00]);
}

#[test]
fn test_v5_session_state_and_retransmit_end_to_end() {
    use mqtt_core::{InflightStatus, MqttEngine, V5SessionState};
    use mqtt_packet::{ConnAck, EncodePacket, MqttVersion, RawProperty};

    let mut engine: MqttEngine<256, 256, 4> = MqttEngine::new(MqttVersion::V5, 30);

    // Feed V5 CONNACK with ReceiveMaximum=1, ServerKeepAlive=12, MaximumPacketSize=128
    let b_rm = 1u16.to_be_bytes();
    let b_ka = 12u16.to_be_bytes();
    let b_mps = 128u32.to_be_bytes();
    let mut ack = ConnAck {
        session_present: false,
        reason_code: 0,
        properties: heapless::Vec::new(),
    };
    let _ = ack.properties.push(RawProperty {
        id: 0x21,
        data: &b_rm,
    });
    let _ = ack.properties.push(RawProperty {
        id: 0x13,
        data: &b_ka,
    });
    let _ = ack.properties.push(RawProperty {
        id: 0x27,
        data: &b_mps,
    });
    let len = ack.encode(engine.rx_spare_mut(), MqttVersion::V5).unwrap();
    engine.rx_commit(len, 100);
    assert!(engine.step_rx().unwrap().is_some());
    assert_eq!(engine.keep_alive_ms, 12_000);

    // MaximumPacketSize=128 rejects 200-byte publish
    assert!(
        engine
            .reserve_outbound_publish(QoS::AtLeastOnce, 200, 100)
            .is_err()
    );

    // ReceiveMaximum=1 allows 1st QoS 2 publish, blocks 2nd
    let pid1 = engine
        .reserve_outbound_publish(QoS::ExactlyOnce, 64, 100)
        .unwrap()
        .unwrap();
    assert!(
        engine
            .reserve_outbound_publish(QoS::AtLeastOnce, 64, 100)
            .is_err()
    );

    // Advance pid1 to PubRelSent and test poll_retransmit() auto-queuing PUBREL
    assert!(engine.outbound.mark_pubrel_sent(pid1));
    let ret = engine.poll_retransmit(6000, 5000, 3).unwrap();
    assert_eq!(
        ret,
        Some((pid1, QoS::ExactlyOnce, InflightStatus::PubRelSent))
    );
    assert_eq!(engine.tx_pending(), &[0x62, 0x02, 0x00, 0x01]);

    // TopicAlias LRU registration & resolution
    let mut v5: V5SessionState<2, 32> = V5SessionState::new();
    v5.peer_topic_alias_max = 2;
    v5.register_inbound_alias(1, "a/1").unwrap();
    v5.register_inbound_alias(2, "a/2").unwrap();
    v5.register_inbound_alias(3, "a/3").unwrap(); // evicts 1
    assert_eq!(v5.resolve_inbound_alias(1), None);
    assert_eq!(v5.resolve_inbound_alias(3), Some("a/3"));
    assert_eq!(v5.get_or_assign_outbound_alias("out/x"), Some((1, true)));
    assert_eq!(v5.get_or_assign_outbound_alias("out/x"), Some((1, false)));
}
