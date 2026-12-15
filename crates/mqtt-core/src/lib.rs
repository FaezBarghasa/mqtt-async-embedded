//! # `mqtt-core`
//!
//! Pure `no_std`, `no_alloc` protocol state machine, foundational traits,
//! error hierarchy, and collision management for MQTT.

#![no_std]
#![forbid(unsafe_code)]
#![allow(async_fn_in_trait)]

#[cfg(feature = "std")]
extern crate std;

pub mod engine;
pub mod error;
pub mod framing;
pub mod inflight;
pub mod server_state;
pub mod state;
pub mod traits;
pub mod v5_session;

pub use engine::MqttEngine;
pub use error::{
    CodecError, CryptoErrorKind, MqttError, ProtocolError, ReasonCode, StorageErrorKind,
};
pub use framing::RxFrameBuffer;
pub use inflight::{InboundQos2, InflightEntry, InflightQueue, InflightStatus};
pub use server_state::{ServerAction, ServerConnState, ServerEvent, server_transition};
pub use state::{ConnState, StateAction, StateEvent, transition};
pub use traits::{
    Clock, NoopWatchdog, Storage, Transport, TransportError, VectoredTransport, Watchdog,
    ZeroCopyTransport,
};
pub use v5_session::V5SessionState;
