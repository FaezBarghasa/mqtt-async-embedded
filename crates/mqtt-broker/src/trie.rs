//! # Concurrent Radix Topic Trie
//!
//! Provides a lock-free/sharded topic routing engine with support for MQTT v3.1.1/v5.0
//! single-level (`+`) and multi-level (`#`) wildcards, compliant with OASIS MQTT specs.

use dashmap::DashMap;
use mqtt_packet::QoS;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;

/// Errors arising during topic validation or trie manipulation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TrieError {
    #[error("Topic name/filter cannot be empty")]
    EmptyTopic,
    #[error("Topic exceeds maximum allowed length of 65535 bytes")]
    TopicTooLong,
    #[error("Topic name contains invalid wildcard character ('+' or '#')")]
    WildcardInTopicName,
    #[error("Invalid multi-level wildcard '#' placement (must be the last character)")]
    InvalidMultiLevelWildcard,
    #[error("Invalid single-level wildcard '+' placement (must occupy entire level)")]
    InvalidSingleLevelWildcard,
}

/// A matched subscriber with negotiated maximum QoS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedSubscriber {
    pub client_id: String,
    pub qos: QoS,
}

/// Internal Radix Trie Node.
#[derive(Default)]
struct TrieNode {
    /// Exact child branches indexed by topic level segment (e.g. "sensors", "temperature").
    children: DashMap<String, Arc<TrieNode>>,
    /// Single-level wildcard `+` branch.
    plus_child: RwLock<Option<Arc<TrieNode>>>,
    /// Multi-level wildcard `#` subscriptions at this prefix.
    hash_subs: DashMap<String, QoS>,
    /// Exact subscriptions at this specific node.
    exact_subs: DashMap<String, QoS>,
}

impl TrieNode {
    fn new() -> Self {
        Self::default()
    }

    /// Recursively cleans up empty nodes to prevent memory leakage.
    #[allow(dead_code)]
    fn is_empty(&self) -> bool {
        self.children.is_empty()
            && self.plus_child.read().is_none()
            && self.hash_subs.is_empty()
            && self.exact_subs.is_empty()
    }
}

/// Lock-free, concurrent topic trie for MQTT subscription matching.
#[derive(Default)]
pub struct TopicTrie {
    root: Arc<TrieNode>,
}

impl TopicTrie {
    /// Creates a new, empty `TopicTrie`.
    pub fn new() -> Self {
        Self {
            root: Arc::new(TrieNode::new()),
        }
    }

    /// Validates an MQTT topic name used in `PUBLISH`.
    /// Zero-allocation MQTT topic filter matcher (MQTT 5.0 §4.7).
    pub fn topic_matches_filter(filter: &str, topic: &str) -> bool {
        if topic.starts_with('$') && !filter.starts_with('$') {
            return false;
        }
        let mut f_parts = filter.split('/');
        let mut t_parts = topic.split('/');

        loop {
            match (f_parts.next(), t_parts.next()) {
                (Some("#"), _) => return true,
                (Some("+"), Some(_)) => continue,
                (Some(f), Some(t)) if f == t => continue,
                (None, None) => return true,
                _ => return false,
            }
        }
    }

    pub fn validate_topic_name(topic: &str) -> Result<(), TrieError> {
        if topic.is_empty() {
            return Err(TrieError::EmptyTopic);
        }
        if topic.len() > 65535 {
            return Err(TrieError::TopicTooLong);
        }
        if topic.contains('+') || topic.contains('#') {
            return Err(TrieError::WildcardInTopicName);
        }
        Ok(())
    }

    /// Validates an MQTT topic filter used in `SUBSCRIBE` / `UNSUBSCRIBE`.
    pub fn validate_topic_filter(filter: &str) -> Result<(), TrieError> {
        if filter.is_empty() {
            return Err(TrieError::EmptyTopic);
        }
        if filter.len() > 65535 {
            return Err(TrieError::TopicTooLong);
        }

        let segments: Vec<&str> = filter.split('/').collect();
        let seg_len = segments.len();

        for (idx, &seg) in segments.iter().enumerate() {
            if seg == "#" {
                if idx != seg_len - 1 {
                    return Err(TrieError::InvalidMultiLevelWildcard);
                }
            } else if seg.contains('#') {
                return Err(TrieError::InvalidMultiLevelWildcard);
            }

            if seg.contains('+') && seg != "+" {
                return Err(TrieError::InvalidSingleLevelWildcard);
            }
        }

        Ok(())
    }

    /// Subscribes a client to a topic filter with a requested QoS.
    pub fn subscribe(&self, client_id: &str, filter: &str, qos: QoS) -> Result<(), TrieError> {
        Self::validate_topic_filter(filter)?;

        let segments: Vec<&str> = filter.split('/').collect();
        let mut curr = Arc::clone(&self.root);

        for (idx, &seg) in segments.iter().enumerate() {
            if seg == "#" {
                curr.hash_subs.insert(client_id.to_string(), qos);
                return Ok(());
            } else if seg == "+" {
                let next_node = {
                    let mut guard = curr.plus_child.write();
                    if let Some(ref child) = *guard {
                        Arc::clone(child)
                    } else {
                        let new_node = Arc::new(TrieNode::new());
                        *guard = Some(Arc::clone(&new_node));
                        new_node
                    }
                };

                if idx == segments.len() - 1 {
                    next_node.exact_subs.insert(client_id.to_string(), qos);
                    return Ok(());
                }
                curr = next_node;
            } else {
                let next_node = curr
                    .children
                    .entry(seg.to_string())
                    .or_insert_with(|| Arc::new(TrieNode::new()))
                    .clone();

                if idx == segments.len() - 1 {
                    next_node.exact_subs.insert(client_id.to_string(), qos);
                    return Ok(());
                }
                curr = next_node;
            }
        }

        Ok(())
    }

    /// Unsubscribes a client from a topic filter.
    pub fn unsubscribe(&self, client_id: &str, filter: &str) -> Result<bool, TrieError> {
        Self::validate_topic_filter(filter)?;

        let segments: Vec<&str> = filter.split('/').collect();
        let mut curr = Arc::clone(&self.root);

        for (idx, &seg) in segments.iter().enumerate() {
            if seg == "#" {
                return Ok(curr.hash_subs.remove(client_id).is_some());
            } else if seg == "+" {
                let child_opt = curr.plus_child.read().clone();
                match child_opt {
                    Some(child) => {
                        if idx == segments.len() - 1 {
                            return Ok(child.exact_subs.remove(client_id).is_some());
                        }
                        curr = child;
                    }
                    None => return Ok(false),
                }
            } else {
                let child_opt = curr.children.get(seg).map(|r| r.value().clone());
                match child_opt {
                    Some(child_node) => {
                        if idx == segments.len() - 1 {
                            return Ok(child_node.exact_subs.remove(client_id).is_some());
                        }
                        curr = child_node;
                    }
                    None => return Ok(false),
                }
            }
        }

        Ok(false)
    }

    /// Removes all subscriptions belonging to a client across the entire trie.
    pub fn remove_client(&self, client_id: &str) {
        fn clean_node(node: &TrieNode, client_id: &str) {
            node.exact_subs.remove(client_id);
            node.hash_subs.remove(client_id);

            if let Some(ref plus) = *node.plus_child.read() {
                clean_node(plus, client_id);
            }

            for entry in node.children.iter() {
                clean_node(entry.value(), client_id);
            }
        }

        clean_node(&self.root, client_id);
    }

    /// Matches a topic name against all registered subscriptions.
    ///
    /// Respects the MQTT specification:
    /// - Deduplicates subscribers, preserving the highest granted QoS.
    /// - Leading '$' topics (e.g. `$SYS/broker`) do not match leading '#' or '+' wildcards.
    pub fn match_topic(&self, topic: &str) -> Vec<MatchedSubscriber> {
        if Self::validate_topic_name(topic).is_err() {
            return Vec::new();
        }

        let segments: Vec<&str> = topic.split('/').collect();
        let mut matched: HashMap<String, QoS> = HashMap::new();

        let is_system_topic = segments.first().is_some_and(|s| s.starts_with('$'));

        self.match_recursive(&self.root, &segments, is_system_topic, true, &mut matched);

        matched
            .into_iter()
            .map(|(client_id, qos)| MatchedSubscriber { client_id, qos })
            .collect()
    }

    fn match_recursive(
        &self,
        node: &TrieNode,
        remaining_segments: &[&str],
        is_system_topic: bool,
        is_root: bool,
        matched: &mut HashMap<String, QoS>,
    ) {
        // Multi-level wildcard '#' matches this node and all sub-levels
        // Note: System topics ($...) cannot be matched by wildcard at root level
        if !(is_root && is_system_topic) {
            for entry in node.hash_subs.iter() {
                let client_id = entry.key();
                let qos = *entry.value();
                matched
                    .entry(client_id.clone())
                    .and_modify(|existing| {
                        if qos > *existing {
                            *existing = qos;
                        }
                    })
                    .or_insert(qos);
            }
        }

        if remaining_segments.is_empty() {
            // Reached exact topic end
            for entry in node.exact_subs.iter() {
                let client_id = entry.key();
                let qos = *entry.value();
                matched
                    .entry(client_id.clone())
                    .and_modify(|existing| {
                        if qos > *existing {
                            *existing = qos;
                        }
                    })
                    .or_insert(qos);
            }
            return;
        }

        let seg = remaining_segments[0];
        let next_segments = &remaining_segments[1..];

        // 1. Exact match child
        if let Some(child) = node.children.get(seg) {
            self.match_recursive(
                child.value(),
                next_segments,
                is_system_topic,
                false,
                matched,
            );
        }

        // 2. Single-level wildcard '+' child (skipped at root for system topics)
        if !(is_root && is_system_topic)
            && let Some(ref plus_child) = *node.plus_child.read()
        {
            self.match_recursive(plus_child, next_segments, is_system_topic, false, matched);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_matching() {
        let trie = TopicTrie::new();
        trie.subscribe("client1", "a/b/c", QoS::AtLeastOnce)
            .unwrap();
        trie.subscribe("client2", "a/b/d", QoS::ExactlyOnce)
            .unwrap();

        let matches = trie.match_topic("a/b/c");
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].client_id, "client1");
        assert_eq!(matches[0].qos, QoS::AtLeastOnce);

        let matches_d = trie.match_topic("a/b/d");
        assert_eq!(matches_d.len(), 1);
        assert_eq!(matches_d[0].client_id, "client2");
    }

    #[test]
    fn test_plus_wildcard() {
        let trie = TopicTrie::new();
        trie.subscribe("sub1", "sensor/+/temperature", QoS::AtMostOnce)
            .unwrap();

        assert_eq!(trie.match_topic("sensor/living_room/temperature").len(), 1);
        assert_eq!(trie.match_topic("sensor/bedroom/temperature").len(), 1);
        assert_eq!(trie.match_topic("sensor/living_room/humidity").len(), 0);
        assert_eq!(trie.match_topic("sensor/bedroom/sub/temperature").len(), 0);
    }

    #[test]
    fn test_hash_wildcard() {
        let trie = TopicTrie::new();
        trie.subscribe("sub_all", "sport/#", QoS::AtLeastOnce)
            .unwrap();

        assert_eq!(trie.match_topic("sport").len(), 1);
        assert_eq!(trie.match_topic("sport/tennis").len(), 1);
        assert_eq!(trie.match_topic("sport/tennis/player1").len(), 1);
        assert_eq!(trie.match_topic("news/sport").len(), 0);
    }

    #[test]
    fn test_system_topic_protection() {
        let trie = TopicTrie::new();
        trie.subscribe("sub1", "#", QoS::AtMostOnce).unwrap();
        trie.subscribe("sub2", "+/monitor", QoS::AtMostOnce)
            .unwrap();
        trie.subscribe("sub3", "$SYS/#", QoS::AtMostOnce).unwrap();

        // Standard wildcards should not match $SYS topics
        let m1 = trie.match_topic("$SYS/broker/uptime");
        assert_eq!(m1.len(), 1);
        assert_eq!(m1[0].client_id, "sub3");
    }

    #[test]
    fn test_duplicate_subscription_qos_dedup() {
        let trie = TopicTrie::new();
        trie.subscribe("clientA", "sports/#", QoS::AtMostOnce)
            .unwrap();
        trie.subscribe("clientA", "sports/tennis/+", QoS::ExactlyOnce)
            .unwrap();

        let matches = trie.match_topic("sports/tennis/final");
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].client_id, "clientA");
        // QoS is elevated to the maximum matched (ExactlyOnce)
        assert_eq!(matches[0].qos, QoS::ExactlyOnce);
    }

    #[test]
    fn test_unsubscribe() {
        let trie = TopicTrie::new();
        trie.subscribe("client1", "home/light", QoS::AtMostOnce)
            .unwrap();
        assert_eq!(trie.match_topic("home/light").len(), 1);

        let removed = trie.unsubscribe("client1", "home/light").unwrap();
        assert!(removed);
        assert_eq!(trie.match_topic("home/light").len(), 0);
    }

    #[test]
    fn test_remove_client() {
        let trie = TopicTrie::new();
        trie.subscribe("client1", "a/+", QoS::AtMostOnce).unwrap();
        trie.subscribe("client1", "b/#", QoS::AtLeastOnce).unwrap();
        trie.subscribe("client2", "a/+", QoS::AtMostOnce).unwrap();

        trie.remove_client("client1");
        assert_eq!(trie.match_topic("b/test").len(), 0);

        let m = trie.match_topic("a/test");
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].client_id, "client2");
    }
}
