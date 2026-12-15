//! # Client Session Management
//!
//! Tracks client connection state, active subscriptions, QoS 1/2 inflight
//! messages, and offline queues for persistent sessions.

use bytes::Bytes;
use dashmap::DashMap;
use mqtt_core::inflight::InboundQos2;
use mqtt_packet::QoS;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// Stored Last Will and Testament message for a client session.
#[derive(Debug, Clone)]
pub struct StoredWill {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
}

/// Outbound message queued for transmission to a client.
#[derive(Debug, Clone)]
pub struct OutboundMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    pub dup: bool,
    pub packet_id: Option<u16>,
}

/// In-memory state of an individual MQTT client session.
pub struct SessionState {
    pub client_id: String,
    pub clean_session: bool,
    pub subscriptions: HashMap<String, QoS>,
    pub sender: Option<mpsc::Sender<OutboundMessage>>,
    pub offline_queue: VecDeque<OutboundMessage>,
    pub inflight_outbound: HashMap<u16, OutboundMessage>,
    pub inbound_qos2: InboundQos2<256>,
    pub next_packet_id: u16,
    pub max_offline_queue: usize,
    pub will: Option<StoredWill>,
    pub conn_gen: u64,
    pub shutdown_tx: Option<oneshot::Sender<()>>,
}

impl SessionState {
    pub fn new(client_id: String, clean_session: bool, max_offline_queue: usize) -> Self {
        Self {
            client_id,
            clean_session,
            subscriptions: HashMap::new(),
            sender: None,
            offline_queue: VecDeque::new(),
            inflight_outbound: HashMap::new(),
            inbound_qos2: InboundQos2::new(),
            next_packet_id: 1,
            max_offline_queue,
            will: None,
            conn_gen: 0,
            shutdown_tx: None,
        }
    }

    /// Allocates the next non-zero 16-bit packet ID for outbound QoS 1/2 messages.
    pub fn allocate_packet_id(&mut self) -> u16 {
        let id = self.next_packet_id;
        self.next_packet_id = if self.next_packet_id == u16::MAX {
            1
        } else {
            self.next_packet_id + 1
        };
        id
    }

    /// Delivers an outbound message to the connected client or buffers it if offline.
    pub fn deliver(&mut self, mut msg: OutboundMessage) -> bool {
        if msg.qos != QoS::AtMostOnce && msg.packet_id.is_none() {
            msg.packet_id = Some(self.allocate_packet_id());
        }

        if let Some(ref sender) = self.sender {
            match sender.try_send(msg.clone()) {
                Ok(()) => {
                    if msg.qos != QoS::AtMostOnce
                        && let Some(pid) = msg.packet_id
                    {
                        self.inflight_outbound.insert(pid, msg);
                    }
                    true
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    tracing::warn!(client_id = %self.client_id, "Client outbound buffer full, buffering to offline queue");
                    self.enqueue_offline(msg);
                    false
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.sender = None;
                    if !self.clean_session {
                        self.enqueue_offline(msg);
                    }
                    false
                }
            }
        } else if !self.clean_session {
            self.enqueue_offline(msg);
            true
        } else {
            // Clean session and disconnected: discard
            false
        }
    }

    fn enqueue_offline(&mut self, msg: OutboundMessage) {
        if self.offline_queue.len() >= self.max_offline_queue {
            // Drop oldest to make room
            self.offline_queue.pop_front();
        }
        self.offline_queue.push_back(msg);
    }

    /// Flushes offline queued messages to newly connected channel.
    pub fn flush_offline_queue(&mut self) {
        if let Some(ref sender) = self.sender {
            // Re-deliver any unacknowledged QoS 1/2 inflight messages with DUP=true on reconnect
            let inflight: std::vec::Vec<OutboundMessage> = self
                .inflight_outbound
                .values()
                .cloned()
                .map(|mut m| {
                    m.dup = true;
                    m
                })
                .collect();
            for msg in inflight {
                let _ = sender.try_send(msg);
            }

            while let Some(msg) = self.offline_queue.pop_front() {
                if sender.try_send(msg.clone()).is_err() {
                    self.offline_queue.push_front(msg);
                    break;
                }
                if msg.qos != QoS::AtMostOnce
                    && let Some(pid) = msg.packet_id
                {
                    self.inflight_outbound.insert(pid, msg);
                }
            }
        }
    }
}

/// Registry mapping client identifiers to their active or persistent session states.
pub struct SessionRegistry {
    sessions: DashMap<String, Arc<Mutex<SessionState>>>,
    max_offline_queue: usize,
}

impl Default for SessionRegistry {
    fn default() -> Self {
        Self::new(1000)
    }
}

impl SessionRegistry {
    pub fn get(&self, client_id: &str) -> Option<Arc<Mutex<SessionState>>> {
        self.sessions.get(client_id).map(|r| Arc::clone(&*r))
    }

    pub fn new(max_offline_queue: usize) -> Self {
        Self {
            sessions: DashMap::new(),
            max_offline_queue,
        }
    }

    /// Retrieves an existing session or creates a new one.
    /// Returns `(session, session_present)`.
    pub fn get_or_create(
        &self,
        client_id: &str,
        clean_start: bool,
    ) -> (Arc<Mutex<SessionState>>, bool) {
        if clean_start {
            let session = Arc::new(Mutex::new(SessionState::new(
                client_id.to_string(),
                true,
                self.max_offline_queue,
            )));
            self.sessions
                .insert(client_id.to_string(), Arc::clone(&session));
            (session, false)
        } else if let Some(existing) = self.sessions.get(client_id) {
            let session = Arc::clone(existing.value());
            (session, true)
        } else {
            let session = Arc::new(Mutex::new(SessionState::new(
                client_id.to_string(),
                false,
                self.max_offline_queue,
            )));
            self.sessions
                .insert(client_id.to_string(), Arc::clone(&session));
            (session, false)
        }
    }

    /// Attaches an active channel sender to a session.
    pub fn attach_sender(
        &self,
        client_id: &str,
        sender: mpsc::Sender<OutboundMessage>,
    ) -> Option<Arc<Mutex<SessionState>>> {
        if let Some(entry) = self.sessions.get(client_id) {
            let session = Arc::clone(entry.value());
            {
                let mut guard = session.lock();
                guard.sender = Some(sender);
                guard.flush_offline_queue();
            }
            Some(session)
        } else {
            None
        }
    }

    /// Detaches the active channel sender when a client disconnects.
    pub fn detach_sender(&self, client_id: &str) {
        if let Some(entry) = self.sessions.get(client_id) {
            let mut guard = entry.value().lock();
            guard.sender = None;
            if guard.clean_session {
                drop(guard);
                self.sessions.remove(client_id);
            }
        }
    }

    /// Removes a session entirely.
    pub fn remove_session(&self, client_id: &str) {
        self.sessions.remove(client_id);
    }
}
