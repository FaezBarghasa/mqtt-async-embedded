//! # `mqtt-broker`
//!
//! High-concurrency, memory-safe, pure-Rust MQTT v3.1.1 / v5.0 broker engine.

#![forbid(unsafe_code)]

pub mod trie;

pub use trie::{MatchedSubscriber, TopicTrie, TrieError};
