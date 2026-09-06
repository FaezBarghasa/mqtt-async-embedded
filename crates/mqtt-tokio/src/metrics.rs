//! # Client Metrics & Observability
//!
//! Provides thread-safe, lock-free operational telemetry counters for `mqtt-tokio`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Snapshot of operational metrics collected by the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MetricsSnapshot {
    /// Total number of MQTT packets sent to the transport.
    pub packets_sent: u64,
    /// Total number of MQTT packets received from the transport.
    pub packets_received: u64,
    /// Total number of reconnect attempts made.
    pub reconnect_attempts: u64,
    /// Current number of unacknowledged QoS 1/2 messages in flight.
    pub inflight_publishes: usize,
    /// Current number of messages waiting in the offline queue.
    pub offline_queue_depth: usize,
}

/// Internal lock-free counters shared between client handles and the event loop.
#[derive(Debug, Default)]
pub struct ClientMetrics {
    pub(crate) packets_sent: AtomicU64,
    pub(crate) packets_received: AtomicU64,
    pub(crate) reconnect_attempts: AtomicU64,
    pub(crate) inflight_publishes: AtomicUsize,
    pub(crate) offline_queue_depth: AtomicUsize,
}

impl ClientMetrics {
    /// Creates a new, zeroed metrics tracker wrapped in an [`Arc`].
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Increments packets sent counter by 1.
    #[inline]
    pub fn inc_packets_sent(&self) {
        self.packets_sent.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds count to packets sent counter.
    #[inline]
    pub fn add_packets_sent(&self, count: u64) {
        self.packets_sent.fetch_add(count, Ordering::Relaxed);
    }

    /// Increments packets received counter by 1.
    #[inline]
    pub fn inc_packets_received(&self) {
        self.packets_received.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments reconnect attempts counter by 1.
    #[inline]
    pub fn inc_reconnect_attempts(&self) {
        self.reconnect_attempts.fetch_add(1, Ordering::Relaxed);
    }

    /// Sets the current number of in-flight QoS 1/2 publishes.
    #[inline]
    pub fn set_inflight_publishes(&self, count: usize) {
        self.inflight_publishes.store(count, Ordering::Relaxed);
    }

    /// Sets the current offline queue depth.
    #[inline]
    pub fn set_offline_queue_depth(&self, count: usize) {
        self.offline_queue_depth.store(count, Ordering::Relaxed);
    }

    /// Captures a point-in-time [`MetricsSnapshot`].
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            packets_sent: self.packets_sent.load(Ordering::Relaxed),
            packets_received: self.packets_received.load(Ordering::Relaxed),
            reconnect_attempts: self.reconnect_attempts.load(Ordering::Relaxed),
            inflight_publishes: self.inflight_publishes.load(Ordering::Relaxed),
            offline_queue_depth: self.offline_queue_depth.load(Ordering::Relaxed),
        }
    }
}
