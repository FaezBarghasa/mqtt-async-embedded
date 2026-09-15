//! # Persistence Engine for MQTT Broker
//!
//! Provides traits and pure-Rust `redb` ACID storage backend for retained messages
//! and persistent client sessions surviving broker restarts.

pub mod redb_store;

use bytes::Bytes;
use mqtt_packet::QoS;
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PersistenceError {
    #[error("Storage I/O or database error: {0}")]
    Database(String),
    #[error("Serialization / Deserialization error: {0}")]
    Codec(String),
}

/// A stored retained MQTT message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRetainedMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
}

/// A stored persistent client session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSession {
    pub client_id: String,
    pub subscriptions: HashMap<String, QoS>,
}

/// Abstract storage trait for broker persistence.
pub trait PersistenceStore: Send + Sync {
    /// Saves or updates a retained message on a topic.
    fn save_retained(&self, msg: &StoredRetainedMessage) -> Result<(), PersistenceError>;

    /// Deletes a retained message from a topic (when empty payload is published).
    fn delete_retained(&self, topic: &str) -> Result<(), PersistenceError>;

    /// Loads all retained messages from database upon broker startup.
    fn load_all_retained(&self) -> Result<Vec<StoredRetainedMessage>, PersistenceError>;

    /// Saves or updates a persistent client session.
    fn save_session(&self, session: &StoredSession) -> Result<(), PersistenceError>;

    /// Deletes a client session.
    fn delete_session(&self, client_id: &str) -> Result<(), PersistenceError>;

    /// Loads all stored sessions upon broker startup.
    fn load_all_sessions(&self) -> Result<Vec<StoredSession>, PersistenceError>;
}
