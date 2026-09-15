//! # Pure Broker/Server Connection State Machine
//!
//! Provides deterministic, `no_std`, I/O-free state transitions for MQTT broker
//! client connections (supporting both MQTT v3.1.1 and v5.0).

use crate::error::{ProtocolError, ReasonCode};
use mqtt_packet::QoS;

/// Connection state for an active client connection on the broker side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "defmt", derive(defmt::Format))]
pub enum ServerConnState {
    /// Transport accepted; waiting for initial `CONNECT` packet.
    AwaitingConnect,
    /// Successfully authenticated & handshaked.
    Connected {
        clean_start: bool,
        keep_alive: u16,
    },
    /// Connection terminated or disconnected.
    Disconnected,
}

/// Incoming protocol event received from client or transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerEvent {
    /// Client sent a `CONNECT` packet.
    ConnectReceived {
        clean_start: bool,
        keep_alive: u16,
        assigned_client_id: bool,
    },
    /// Client sent a `PUBLISH` packet.
    PublishReceived {
        packet_id: Option<u16>,
        qos: QoS,
        dup: bool,
        retain: bool,
    },
    /// Client sent `PUBACK` acknowledging a broker QoS 1 publish.
    PubAckReceived { packet_id: u16 },
    /// Client sent `PUBREC` acknowledging a broker QoS 2 publish.
    PubRecReceived { packet_id: u16 },
    /// Client sent `PUBREL` releasing a QoS 2 publish.
    PubRelReceived { packet_id: u16 },
    /// Client sent `PUBCOMP` completing a QoS 2 exchange.
    PubCompReceived { packet_id: u16 },
    /// Client sent a `SUBSCRIBE` packet.
    SubscribeReceived { packet_id: u16 },
    /// Client sent an `UNSUBSCRIBE` packet.
    UnsubscribeReceived { packet_id: u16 },
    /// Client sent a `PINGREQ` packet.
    PingReqReceived,
    /// Client sent a graceful `DISCONNECT` packet.
    DisconnectReceived,
    /// Inactivity exceeded 1.5 * keep_alive interval.
    KeepAliveTimeout,
    /// Transport socket abruptly closed or encountered I/O error.
    TransportClosed,
}

/// Action to be taken by the broker I/O driver following a state transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAction {
    /// No outbound action required.
    None,
    /// Transmit `CONNACK` packet to the client.
    SendConnAck {
        session_present: bool,
        reason_code: ReasonCode,
    },
    /// Forward received QoS 0/1/2 publish to matching subscribers.
    RoutePublish,
    /// Send `PUBACK` acknowledging QoS 1 message from client.
    SendPubAck { packet_id: u16 },
    /// Send `PUBREC` acknowledging QoS 2 message from client.
    SendPubRec { packet_id: u16 },
    /// Send `PUBREL` to client for QoS 2 broker outbound publish.
    SendPubRel { packet_id: u16 },
    /// Send `PUBCOMP` completing QoS 2 client publish.
    SendPubComp { packet_id: u16 },
    /// Release acknowledged packet ID in outbound inflight table.
    ReleaseInflight { packet_id: u16 },
    /// Register subscriptions and transmit `SUBACK`.
    ProcessSubscribe { packet_id: u16 },
    /// Unregister subscriptions and transmit `UNSUBACK`.
    ProcessUnsubscribe { packet_id: u16 },
    /// Transmit `PINGRESP` packet.
    SendPingResp,
    /// Terminate transport connection and cleanup/persist session state.
    CloseSession { graceful: bool },
}

/// Deterministic, pure state transition function for broker connection handling.
pub fn server_transition(
    state: &mut ServerConnState,
    event: ServerEvent,
) -> Result<ServerAction, ProtocolError> {
    match (*state, event) {
        // --- 1. Initial Connection Handshake ---
        (
            ServerConnState::AwaitingConnect,
            ServerEvent::ConnectReceived {
                clean_start,
                keep_alive,
                assigned_client_id: _,
            },
        ) => {
            *state = ServerConnState::Connected {
                clean_start,
                keep_alive,
            };
            Ok(ServerAction::SendConnAck {
                session_present: !clean_start,
                reason_code: ReasonCode::Success,
            })
        }

        // Protocol violation: Duplicate CONNECT on an already connected session
        (ServerConnState::Connected { .. }, ServerEvent::ConnectReceived { .. }) => {
            *state = ServerConnState::Disconnected;
            Err(ProtocolError::UnexpectedPacket)
        }

        // Any packet received before CONNECT is a protocol violation
        (ServerConnState::AwaitingConnect, ServerEvent::PublishReceived { .. })
        | (ServerConnState::AwaitingConnect, ServerEvent::SubscribeReceived { .. })
        | (ServerConnState::AwaitingConnect, ServerEvent::UnsubscribeReceived { .. })
        | (ServerConnState::AwaitingConnect, ServerEvent::PingReqReceived)
        | (ServerConnState::AwaitingConnect, ServerEvent::PubAckReceived { .. })
        | (ServerConnState::AwaitingConnect, ServerEvent::PubRecReceived { .. })
        | (ServerConnState::AwaitingConnect, ServerEvent::PubRelReceived { .. })
        | (ServerConnState::AwaitingConnect, ServerEvent::PubCompReceived { .. }) => {
            *state = ServerConnState::Disconnected;
            Err(ProtocolError::StateMismatch)
        }

        // --- 2. Normal Connected State Operations ---

        // Inbound Publish
        (
            ServerConnState::Connected { .. },
            ServerEvent::PublishReceived {
                packet_id,
                qos,
                dup: _,
                retain: _,
            },
        ) => match qos {
            QoS::AtMostOnce => Ok(ServerAction::RoutePublish),
            QoS::AtLeastOnce => {
                let id = packet_id.ok_or(ProtocolError::MalformedPacket)?;
                Ok(ServerAction::SendPubAck { packet_id: id })
            }
            QoS::ExactlyOnce => {
                let id = packet_id.ok_or(ProtocolError::MalformedPacket)?;
                Ok(ServerAction::SendPubRec { packet_id: id })
            }
        },

        // Inbound PubAck (Client acknowledged broker's QoS 1 publish)
        (ServerConnState::Connected { .. }, ServerEvent::PubAckReceived { packet_id }) => {
            Ok(ServerAction::ReleaseInflight { packet_id })
        }

        // Inbound PubRec (Client received broker's QoS 2 publish)
        (ServerConnState::Connected { .. }, ServerEvent::PubRecReceived { packet_id }) => {
            Ok(ServerAction::SendPubRel { packet_id })
        }

        // Inbound PubRel (Client released QoS 2 publish)
        (ServerConnState::Connected { .. }, ServerEvent::PubRelReceived { packet_id }) => {
            Ok(ServerAction::SendPubComp { packet_id })
        }

        // Inbound PubComp (Client completed QoS 2 exchange)
        (ServerConnState::Connected { .. }, ServerEvent::PubCompReceived { packet_id }) => {
            Ok(ServerAction::ReleaseInflight { packet_id })
        }

        // Subscriptions
        (ServerConnState::Connected { .. }, ServerEvent::SubscribeReceived { packet_id }) => {
            Ok(ServerAction::ProcessSubscribe { packet_id })
        }

        (ServerConnState::Connected { .. }, ServerEvent::UnsubscribeReceived { packet_id }) => {
            Ok(ServerAction::ProcessUnsubscribe { packet_id })
        }

        // Keep-Alive Ping
        (ServerConnState::Connected { .. }, ServerEvent::PingReqReceived) => {
            Ok(ServerAction::SendPingResp)
        }

        // --- 3. Disconnection & Lifecycle ---
        (ServerConnState::Connected { .. }, ServerEvent::DisconnectReceived) => {
            *state = ServerConnState::Disconnected;
            Ok(ServerAction::CloseSession { graceful: true })
        }

        (ServerConnState::Connected { .. }, ServerEvent::KeepAliveTimeout) => {
            *state = ServerConnState::Disconnected;
            Ok(ServerAction::CloseSession { graceful: false })
        }

        (ServerConnState::Connected { .. }, ServerEvent::TransportClosed)
        | (ServerConnState::AwaitingConnect, ServerEvent::TransportClosed) => {
            *state = ServerConnState::Disconnected;
            Ok(ServerAction::CloseSession { graceful: false })
        }

        (ServerConnState::AwaitingConnect, ServerEvent::DisconnectReceived) => {
            *state = ServerConnState::Disconnected;
            Ok(ServerAction::CloseSession { graceful: true })
        }

        (ServerConnState::AwaitingConnect, ServerEvent::KeepAliveTimeout) => {
            *state = ServerConnState::Disconnected;
            Ok(ServerAction::CloseSession { graceful: false })
        }

        // Operations when already disconnected
        (ServerConnState::Disconnected, _) => Ok(ServerAction::None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_successful_connect_and_ping() {
        let mut state = ServerConnState::AwaitingConnect;
        let action = server_transition(
            &mut state,
            ServerEvent::ConnectReceived {
                clean_start: true,
                keep_alive: 60,
                assigned_client_id: false,
            },
        )
        .expect("Connect should succeed");

        assert_eq!(
            action,
            ServerAction::SendConnAck {
                session_present: false,
                reason_code: ReasonCode::Success,
            }
        );
        assert_eq!(
            state,
            ServerConnState::Connected {
                clean_start: true,
                keep_alive: 60
            }
        );

        let ping_action =
            server_transition(&mut state, ServerEvent::PingReqReceived).expect("Ping should work");
        assert_eq!(ping_action, ServerAction::SendPingResp);
    }

    #[test]
    fn test_duplicate_connect_triggers_error() {
        let mut state = ServerConnState::Connected {
            clean_start: false,
            keep_alive: 30,
        };
        let res = server_transition(
            &mut state,
            ServerEvent::ConnectReceived {
                clean_start: true,
                keep_alive: 10,
                assigned_client_id: false,
            },
        );
        assert!(res.is_err());
        assert_eq!(state, ServerConnState::Disconnected);
    }

    #[test]
    fn test_publish_before_connect_rejected() {
        let mut state = ServerConnState::AwaitingConnect;
        let res = server_transition(
            &mut state,
            ServerEvent::PublishReceived {
                packet_id: None,
                qos: QoS::AtMostOnce,
                dup: false,
                retain: false,
            },
        );
        assert!(res.is_err());
        assert_eq!(state, ServerConnState::Disconnected);
    }

    #[test]
    fn test_qos1_qos2_publish_transition() {
        let mut state = ServerConnState::Connected {
            clean_start: true,
            keep_alive: 60,
        };

        // QoS 1 publish receives PUBACK
        let act1 = server_transition(
            &mut state,
            ServerEvent::PublishReceived {
                packet_id: Some(42),
                qos: QoS::AtLeastOnce,
                dup: false,
                retain: false,
            },
        )
        .expect("QoS 1 publish succeeds");
        assert_eq!(act1, ServerAction::SendPubAck { packet_id: 42 });

        // QoS 2 publish receives PUBREC
        let act2 = server_transition(
            &mut state,
            ServerEvent::PublishReceived {
                packet_id: Some(100),
                qos: QoS::ExactlyOnce,
                dup: false,
                retain: false,
            },
        )
        .expect("QoS 2 publish succeeds");
        assert_eq!(act2, ServerAction::SendPubRec { packet_id: 100 });
    }
}
