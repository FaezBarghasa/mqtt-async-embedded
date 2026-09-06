#![no_main]

use libfuzzer_sys::fuzz_target;
use mqtt_core::state::{ConnState, StateEvent, transition};

fuzz_target!(|data: &[u8]| {
    let mut state = ConnState::Disconnected;

    for &byte in data {
        let event = match byte % 7 {
            0 => StateEvent::ConnectRequested,
            1 => StateEvent::TransportConnected,
            2 => StateEvent::ConnAckReceived {
                session_present: (byte & 0x08) != 0,
            },
            3 => StateEvent::ConnAckRejected,
            4 => StateEvent::DisconnectRequested,
            5 => StateEvent::TransportClosed,
            6 => StateEvent::KeepAliveExpired,
            _ => unreachable!(),
        };

        // Transition should deterministically succeed or return ProtocolError::StateMismatch, NEVER panic.
        if let Ok((next_state, _action)) = transition(state, event) {
            state = next_state;
        }
    }
});
