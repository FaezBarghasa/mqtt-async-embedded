//! # MQTT 5.0 Bare-Metal Runtime Session State
//!
//! Enforces `ReceiveMaximum` flow control, `ServerKeepAlive` negotiation,
//! `MaximumPacketSize` clamping, and zero-allocation `TopicAlias` mapping.

use crate::error::ProtocolError;
use heapless::{String, Vec};
use mqtt_packet::{RawProperty, TypedProperty};

#[derive(Debug, Clone, PartialEq, Eq)]
struct TopicAliasEntry<const MAX_TOPIC_LEN: usize> {
    alias: u16,
    topic: String<MAX_TOPIC_LEN>,
}

/// Zero-allocation MQTT 5.0 runtime session state.
#[derive(Debug, Clone)]
pub struct V5SessionState<const MAX_ALIASES: usize = 8, const MAX_TOPIC_LEN: usize = 64> {
    pub server_keep_alive: Option<u16>,
    pub peer_receive_max: u16,
    pub inflight_used: u16,
    pub peer_max_packet_size: Option<u32>,
    pub peer_topic_alias_max: u16,
    inbound_aliases: Vec<TopicAliasEntry<MAX_TOPIC_LEN>, MAX_ALIASES>,
    outbound_aliases: Vec<TopicAliasEntry<MAX_TOPIC_LEN>, MAX_ALIASES>,
}

impl<const MAX_ALIASES: usize, const MAX_TOPIC_LEN: usize> Default
    for V5SessionState<MAX_ALIASES, MAX_TOPIC_LEN>
{
    fn default() -> Self {
        Self::new()
    }
}

impl<const MAX_ALIASES: usize, const MAX_TOPIC_LEN: usize>
    V5SessionState<MAX_ALIASES, MAX_TOPIC_LEN>
{
    /// Creates a new MQTT 5.0 session state with spec defaults.
    pub const fn new() -> Self {
        Self {
            server_keep_alive: None,
            peer_receive_max: u16::MAX,
            inflight_used: 0,
            peer_max_packet_size: None,
            peer_topic_alias_max: 0,
            inbound_aliases: Vec::new(),
            outbound_aliases: Vec::new(),
        }
    }

    /// Resets session state on a clean reconnect.
    pub fn reset(&mut self) {
        self.server_keep_alive = None;
        self.peer_receive_max = u16::MAX;
        self.inflight_used = 0;
        self.peer_max_packet_size = None;
        self.peer_topic_alias_max = 0;
        self.inbound_aliases.clear();
        self.outbound_aliases.clear();
    }

    /// Applies broker-negotiated `CONNACK` properties.
    pub fn apply_connack_properties(&mut self, props: &[RawProperty<'_>]) {
        for &raw in props {
            if let Some(typed) = TypedProperty::from_raw(raw) {
                match typed {
                    TypedProperty::ServerKeepAlive(secs) => {
                        self.server_keep_alive = Some(secs);
                    }
                    TypedProperty::ReceiveMaximum(max) if max > 0 => {
                        self.peer_receive_max = max;
                    }
                    TypedProperty::MaximumPacketSize(max) if max > 0 => {
                        self.peer_max_packet_size = Some(max);
                    }
                    TypedProperty::TopicAliasMaximum(max) => {
                        self.peer_topic_alias_max = max;
                    }
                    _ => {}
                }
            }
        }
    }

    /// Checks and reserves one `ReceiveMaximum` slot for an outbound QoS 1/2 publish.
    pub fn acquire_inflight_slot(&mut self) -> Result<(), ProtocolError> {
        if self.inflight_used >= self.peer_receive_max {
            return Err(ProtocolError::StateMismatch);
        }
        self.inflight_used += 1;
        Ok(())
    }

    /// Releases one `ReceiveMaximum` slot upon receiving `PUBACK` or `PUBCOMP`.
    pub fn release_inflight_slot(&mut self) {
        self.inflight_used = self.inflight_used.saturating_sub(1);
    }

    /// Validates an outbound packet length against the broker's `MaximumPacketSize`.
    pub fn check_outbound_packet_size(&self, encoded_len: usize) -> Result<(), ProtocolError> {
        if let Some(max) = self.peer_max_packet_size
            && encoded_len > max as usize
        {
            return Err(ProtocolError::MalformedPacket);
        }
        Ok(())
    }

    /// Registers or updates an inbound `TopicAlias -> topic` mapping.
    pub fn register_inbound_alias(&mut self, alias: u16, topic: &str) -> Result<(), ProtocolError> {
        if alias == 0 || topic.is_empty() {
            return Err(ProtocolError::MalformedPacket);
        }
        let mut s = String::new();
        s.push_str(topic)
            .map_err(|_| ProtocolError::MalformedPacket)?;
        if let Some(existing) = self.inbound_aliases.iter_mut().find(|e| e.alias == alias) {
            existing.topic = s;
            return Ok(());
        }
        if self.inbound_aliases.is_full() {
            self.inbound_aliases.remove(0);
        }
        let _ = self
            .inbound_aliases
            .push(TopicAliasEntry { alias, topic: s });
        Ok(())
    }

    /// Resolves an inbound `TopicAlias` to its registered topic name.
    pub fn resolve_inbound_alias(&self, alias: u16) -> Option<&str> {
        self.inbound_aliases
            .iter()
            .find(|e| e.alias == alias)
            .map(|e| e.topic.as_str())
    }

    /// Looks up or allocates an outbound `TopicAlias` for `topic` if supported by broker.
    pub fn get_or_assign_outbound_alias(&mut self, topic: &str) -> Option<(u16, bool)> {
        if self.peer_topic_alias_max == 0 || topic.is_empty() {
            return None;
        }
        if let Some(existing) = self
            .outbound_aliases
            .iter()
            .find(|e| e.topic.as_str() == topic)
        {
            return Some((existing.alias, false));
        }
        let next_alias = (self.outbound_aliases.len() as u16) + 1;
        if next_alias > self.peer_topic_alias_max || self.outbound_aliases.is_full() {
            return None;
        }
        let mut s = String::new();
        if s.push_str(topic).is_err() {
            return None;
        }
        if self
            .outbound_aliases
            .push(TopicAliasEntry {
                alias: next_alias,
                topic: s,
            })
            .is_ok()
        {
            Some((next_alias, true))
        } else {
            None
        }
    }
}
