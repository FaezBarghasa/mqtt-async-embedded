//! # `mqtt-broker`
//!
//! High-concurrency, memory-safe, pure-Rust MQTT v3.1.1 / v5.0 broker engine.

#![forbid(unsafe_code)]

pub mod auth;
pub mod broker;
pub mod connection;
pub mod persistence;
pub mod server;
pub mod session;
pub mod transport;
pub mod trie;

pub use auth::{AllowAllAuth, BrokerAuth};
pub use broker::{Broker, BrokerError};
pub use connection::handle_connection;
pub use persistence::{PersistenceError, PersistenceStore, StoredRetainedMessage, StoredSession};
pub use server::BrokerServer;
pub use session::{OutboundMessage, SessionRegistry, SessionState};
pub use transport::WsStreamAdapter;
pub use trie::{MatchedSubscriber, TopicTrie, TrieError};
