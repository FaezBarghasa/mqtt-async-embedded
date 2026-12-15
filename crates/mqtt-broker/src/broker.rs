//! # Broker Core Engine
//!
//! Orchestrates the TopicTrie, SessionRegistry, and PersistenceStore to route
//! MQTT messages across connected clients.

use crate::auth::{AllowAllAuth, BrokerAuth};
use crate::persistence::{PersistenceStore, StoredRetainedMessage, StoredSession};
use crate::session::{OutboundMessage, SessionRegistry, SessionState};
use crate::trie::{TopicTrie, TrieError};
use bytes::Bytes;
use dashmap::DashMap;
use mqtt_packet::QoS;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BrokerError {
    #[error("Topic trie error: {0}")]
    Trie(#[from] TrieError),
    #[error("Persistence error: {0}")]
    Persistence(#[from] crate::persistence::PersistenceError),
    #[error("Client session error: {0}")]
    Session(String),
}

/// Central broker engine routing messages between subscribers and publishers.
pub struct Broker {
    trie: Arc<TopicTrie>,
    sessions: Arc<SessionRegistry>,
    retained: Arc<DashMap<String, StoredRetainedMessage>>,
    persistence: Option<Arc<dyn PersistenceStore>>,
    auth: Arc<dyn BrokerAuth>,
    messages_published: AtomicU64,
}

impl Default for Broker {
    fn default() -> Self {
        Self::new(None)
    }
}

impl Broker {
    /// Creates a new `Broker`, optionally backed by a persistence engine.
    pub fn new(persistence: Option<Arc<dyn PersistenceStore>>) -> Self {
        Self::with_auth(persistence, Arc::new(AllowAllAuth))
    }

    /// Creates a new `Broker` with a custom `BrokerAuth` policy.
    pub fn with_auth(
        persistence: Option<Arc<dyn PersistenceStore>>,
        auth: Arc<dyn BrokerAuth>,
    ) -> Self {
        let trie = Arc::new(TopicTrie::new());
        let sessions = Arc::new(SessionRegistry::default());
        let retained = Arc::new(DashMap::new());

        // Restore persisted state if available
        if let Some(ref store) = persistence {
            if let Ok(stored_retained) = store.load_all_retained() {
                for msg in stored_retained {
                    retained.insert(msg.topic.clone(), msg);
                }
            }
            if let Ok(stored_sessions) = store.load_all_sessions() {
                for sess in stored_sessions {
                    let (session_arc, _) = sessions.get_or_create(&sess.client_id, false);
                    let mut guard = session_arc.lock();
                    guard.subscriptions = sess.subscriptions.clone();
                    for (topic, qos) in sess.subscriptions {
                        let _ = trie.subscribe(&sess.client_id, &topic, qos);
                    }
                }
            }
        }

        Self {
            trie,
            sessions,
            retained,
            persistence,
            auth,
            messages_published: AtomicU64::new(0),
        }
    }

    /// Access the configured authentication/ACL policy.
    pub fn auth(&self) -> &Arc<dyn BrokerAuth> {
        &self.auth
    }

    /// Spawns a periodic `$SYS` telemetry publisher (`$SYS/broker/messages/published`).
    pub fn spawn_sys_publisher(
        self: &Arc<Self>,
        interval: std::time::Duration,
    ) -> tokio::task::JoinHandle<()> {
        let broker = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                let count = broker.messages_published().to_string();
                let _ = broker.publish(
                    "$SYS/broker/messages/published",
                    Bytes::from(count),
                    QoS::AtMostOnce,
                    true,
                );
            }
        })
    }

    /// Total messages published through this broker (`$SYS/broker/messages/published`).
    pub fn messages_published(&self) -> u64 {
        self.messages_published.load(Ordering::Relaxed)
    }

    /// Access the topic trie.
    pub fn trie(&self) -> &Arc<TopicTrie> {
        &self.trie
    }

    /// Access the session registry.
    pub fn sessions(&self) -> &Arc<SessionRegistry> {
        &self.sessions
    }

    /// Publishes a message to all matching subscribers.
    pub fn publish(
        &self,
        topic: &str,
        payload: Bytes,
        qos: QoS,
        retain: bool,
    ) -> Result<usize, BrokerError> {
        TopicTrie::validate_topic_name(topic)?;
        self.messages_published.fetch_add(1, Ordering::Relaxed);

        // Handle retained messages
        if retain {
            if payload.is_empty() {
                self.retained.remove(topic);
                if let Some(ref store) = self.persistence {
                    let _ = store.delete_retained(topic);
                }
            } else {
                let retained_msg = StoredRetainedMessage {
                    topic: topic.to_string(),
                    payload: payload.clone(),
                    qos,
                };
                self.retained
                    .insert(topic.to_string(), retained_msg.clone());
                if let Some(ref store) = self.persistence {
                    let _ = store.save_retained(&retained_msg);
                }
            }
        }

        // Match subscribers in trie
        let matches = self.trie.match_topic(topic);
        let mut delivered_count = 0;

        for target in matches {
            let (session_arc, _) = self.sessions.get_or_create(&target.client_id, false);
            let mut session = session_arc.lock();

            // Granted QoS is the minimum of publication QoS and subscription QoS
            let effective_qos = if qos < target.qos { qos } else { target.qos };

            let outbound = OutboundMessage {
                topic: topic.to_string(),
                payload: payload.clone(),
                qos: effective_qos,
                retain: false,
                dup: false,
                packet_id: None,
            };

            if session.deliver(outbound) {
                delivered_count += 1;
            }
        }

        Ok(delivered_count)
    }

    /// Registers a subscription and immediately delivers matching retained messages.
    pub fn subscribe(
        &self,
        client_id: &str,
        filter: &str,
        qos: QoS,
    ) -> Result<Arc<Mutex<SessionState>>, BrokerError> {
        self.trie.subscribe(client_id, filter, qos)?;

        let (session_arc, _) = self.sessions.get_or_create(client_id, false);
        {
            let mut session = session_arc.lock();
            session.subscriptions.insert(filter.to_string(), qos);

            // Persist session if not clean session
            if !session.clean_session
                && let Some(ref store) = self.persistence
            {
                let stored = StoredSession {
                    client_id: client_id.to_string(),
                    subscriptions: session.subscriptions.clone(),
                };
                let _ = store.save_session(&stored);
            }

            // Deliver any retained messages matching the newly subscribed filter
            for entry in self.retained.iter() {
                let topic = entry.key();
                let retained_msg = entry.value();

                if TopicTrie::topic_matches_filter(filter, topic) {
                    let effective_qos = if retained_msg.qos < qos {
                        retained_msg.qos
                    } else {
                        qos
                    };
                    let outbound = OutboundMessage {
                        topic: topic.clone(),
                        payload: retained_msg.payload.clone(),
                        qos: effective_qos,
                        retain: true,
                        dup: false,
                        packet_id: None,
                    };
                    session.deliver(outbound);
                }
            }
        }

        Ok(session_arc)
    }

    /// Unsubscribes a client from a topic filter.
    pub fn unsubscribe(&self, client_id: &str, filter: &str) -> Result<bool, BrokerError> {
        let removed = self.trie.unsubscribe(client_id, filter)?;
        let (session_arc, _) = self.sessions.get_or_create(client_id, false);
        let mut session = session_arc.lock();
        session.subscriptions.remove(filter);

        if !session.clean_session
            && let Some(ref store) = self.persistence
        {
            let stored = StoredSession {
                client_id: client_id.to_string(),
                subscriptions: session.subscriptions.clone(),
            };
            let _ = store.save_session(&stored);
        }

        Ok(removed)
    }

    /// Removes a client session when explicitly disconnected or cleaned up.
    pub fn disconnect_client(&self, client_id: &str, clean_session: bool) {
        self.sessions.detach_sender(client_id);
        if clean_session {
            self.trie.remove_client(client_id);
            self.sessions.remove_session(client_id);
            if let Some(ref store) = self.persistence {
                let _ = store.delete_session(client_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_broker_pub_sub_routing() {
        let broker = Broker::new(None);
        let (rx_tx, mut rx) = tokio::sync::mpsc::channel(16);

        let (sess, _) = broker.sessions().get_or_create("sub1", false);
        sess.lock().sender = Some(rx_tx);

        broker
            .subscribe("sub1", "sensors/temperature", QoS::AtLeastOnce)
            .unwrap();

        let delivered = broker
            .publish(
                "sensors/temperature",
                Bytes::from_static(b"24.5"),
                QoS::AtLeastOnce,
                false,
            )
            .unwrap();

        assert_eq!(delivered, 1);
        let msg = rx.try_recv().unwrap();
        assert_eq!(msg.topic, "sensors/temperature");
        assert_eq!(msg.payload.as_ref(), b"24.5");
        assert_eq!(msg.qos, QoS::AtLeastOnce);
    }

    #[test]
    fn test_broker_retained_message_on_subscribe() {
        let broker = Broker::new(None);

        // 1. Publish retained message before subscriber exists
        broker
            .publish(
                "room1/light",
                Bytes::from_static(b"ON"),
                QoS::AtMostOnce,
                true,
            )
            .unwrap();

        // 2. Subscriber joins
        let (rx_tx, mut rx) = tokio::sync::mpsc::channel(16);
        let (sess, _) = broker.sessions().get_or_create("sub_light", false);
        sess.lock().sender = Some(rx_tx);

        broker
            .subscribe("sub_light", "room1/+", QoS::AtMostOnce)
            .unwrap();

        // 3. Immediately receives retained message
        let msg = rx.try_recv().unwrap();
        assert_eq!(msg.topic, "room1/light");
        assert_eq!(msg.payload.as_ref(), b"ON");
        assert!(msg.retain);
    }
}
