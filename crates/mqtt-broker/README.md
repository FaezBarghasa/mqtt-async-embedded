# `mqtt-broker`

[![Crates.io](https://img.shields.io/crates/v/mqtt-broker.svg)](https://crates.io/crates/mqtt-broker)
[![Documentation](https://docs.rs/mqtt-broker/badge.svg)](https://docs.rs/mqtt-broker)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT%20OR%20Apache--2.0-blue.svg)](../../LICENSE-MIT)
[![Safety: forbid(unsafe_code)](https://img.shields.io/badge/unsafe_code-forbidden-brightgreen.svg)](#)

**`mqtt-broker`** is a high-concurrency, memory-safe, pure-Rust MQTT v3.1.1 and v5.0 broker engine designed as a modern, memory-safe alternative to Eclipse Mosquitto.

---

## 🏆 Key Advantages Over Mosquitto

1. **Memory Safety:** `#![forbid(unsafe_code)]` eliminates buffer overflows, double-frees, and use-after-free CVEs.
2. **Lock-Free / Sharded Routing:** Concurrent Radix Topic Trie using `DashMap` and `parking_lot` for $O(\log N)$ wildcard (`+`, `#`) matching without global lock contention.
3. **Pure-Rust ACID Persistence:** Embedded `redb` key-value store persisting retained messages and client sessions without external C dependencies (e.g. SQLite / BerkeleyDB).
4. **Native WebSocket Support:** Zero-copy binary framing adapter (`tokio-tungstenite`) allowing web dashboards and Slint/Web UIs to connect directly over `ws://` without external bridges.
5. **Low Idle Footprint:** Optimized Tokio runtime with `< 2 MB` idle memory usage.

---

## Features

- **Concurrent Topic Trie:** Single-level (`+`) and multi-level (`#`) wildcard matching, `$SYS` system topic protection, and QoS-preserving subscriber deduplication.
- **Session State Manager:** Tracks active channel senders, QoS 1/2 in-flight messages, and bounded offline queues with configurable drop strategies.
- **ACID Storage Backend:** Pluggable `PersistenceStore` trait with built-in `RedbPersistenceStore`.
- **Multi-Protocol Listeners:** Concurrent TCP (port `1883`) and WebSocket (port `9001`) listeners out of the box.
- **Graceful Lifecycle:** Clean disconnect and session detachment upon `SIGINT`/`SIGTERM`.

---

## Quickstart

### Running the Broker Daemon

```bash
# Run with default TCP (1883) and WebSocket (9001) ports:
cargo run -p mqtt-broker

# Custom ports & persistence file:
MQTT_TCP_PORT=1883 MQTT_WS_PORT=9001 MQTT_BROKER_DATA_DIR=data.redb cargo run -p mqtt-broker
```

### Embedding in Rust Applications

```rust,no_run
use mqtt_broker::{Broker, BrokerServer, RedbPersistenceStore};
use std::net::SocketAddr;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Initialize ACID persistence (optional)
    let persistence = RedbPersistenceStore::open("broker.redb")
        .map(|s| Arc::new(s) as Arc<dyn mqtt_broker::PersistenceStore>)
        .ok();

    // 2. Instantiate Broker Engine
    let broker = Arc::new(Broker::new(persistence));
    let server = BrokerServer::new(Arc::clone(&broker));

    // 3. Start TCP and WebSocket Listeners
    server.listen_tcp("0.0.0.0:1883".parse()?).await?;
    server.listen_websocket("0.0.0.0:9001".parse()?).await?;

    println!("mqtt-broker running on TCP 1883 and WS 9001");
    tokio::signal::ctrl_c().await?;
    Ok(())
}
```

---

## Testing

```bash
# Unit, proptest & integration tests:
cargo test -p mqtt-broker

# Clippy lint check:
cargo clippy -p mqtt-broker -- -D warnings
```

---

## License

Dual-licensed under either of:
- MIT License ([LICENSE-MIT](../../LICENSE-MIT))
- Apache License, Version 2.0 ([LICENSE-APACHE](../../LICENSE-APACHE))
