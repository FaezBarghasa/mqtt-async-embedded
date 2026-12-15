# Changelog

All notable changes to this project are documented here.
Format based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Sans-I/O `MqttEngine` & `RxFrameBuffer` BipBuffer (`crates/mqtt-core`)**:
  - Added $O(1)$ zero-`memmove` BipBuffer (`RxFrameBuffer`), disjoint `InboundQos2` tracker (`contains()`), `Watchdog` trait, `V5SessionState` (`ReceiveMaximum`, `ServerKeepAlive`, `MaximumPacketSize`, `TopicAlias` LRU), and `poll_retransmit()`.
- **Non-Blocking & Split Embassy Drivers (`crates/mqtt-embedded`)**:
  - Added `NbFrameReader` / `NonBlockingTransport` for RTIC v2 and bare-metal superloops, `MqttSplitReader` / `MqttSplitWriter` for concurrent Embassy tasks, `publish_vectored` zero-payload-copy DMA TX, and `QuicMqttClient::connect_bi_stream()` with `RxFrameBuffer` framing.
- **Broker Hardening (`crates/mqtt-broker`)**:
  - Added `BrokerAuth` / `AllowAllAuth` ACL hooks, Last Will and Testament (`StoredWill`) delivery on ungraceful disconnect, generation-tagged (`conn_gen`) Client-ID takeover, QoS 2 inbound deduplication, reconnect `DUP=1` inflight redelivery, and `spawn_sys_publisher()` (`$SYS/broker/messages/published`).
- **QEMU Cortex-M3 Bare-Metal HIL (`examples/qemu-cortex-m3`)**:
  - Added `#![no_std]` + `#![no_main]` `thumbv7m-none-eabi` semihosting verification binary.

### Fixed
- **Zero-`memmove` `mqtt-packet` Codec**: Eliminated all `copy_within` shifts in `EncodePacket`, added `varint_len()`, `encode_publish_header()`, `checked_add` overflow guards, and `\0` (U+0000) UTF-8 rejection.
- **Stream Framing & Safety**: Fixed `MqttClient` fragmented/coalesced TCP reads, `MqttStreamWriter` drop-safety, `WsStreamAdapter` empty-Binary-frame false EOF and `poll_shutdown` flush, `mqtt-tokio` `webpki_roots` QUIC verification + TLS-only fallback + `DUP=1` timer retry.

## [1.7.0] - 2026-09-15

### Added
- **Pure-Rust Async MQTT Broker Engine (`crates/mqtt-broker`)**:
  - Introduced `mqtt-broker` (`std`, Tokio runtime): High-concurrency, memory-safe, `#![forbid(unsafe_code)]` broker engine outperforming legacy C brokers like Eclipse Mosquitto.
  - **Concurrent Radix Topic Trie (`trie.rs`)**: Lock-free/sharded topic routing engine using `DashMap` and `RwLock` supporting MQTT single-level (`+`) and multi-level (`#`) wildcards, `$SYS` system topic isolation, and QoS-preserving subscriber deduplication. Verified with property-based testing (`proptest`).
  - **Session & In-Flight Management (`session.rs`)**: Client session registry managing active channel senders, QoS 1/2 in-flight tracking, and bounded offline message queues.
  - **Embedded ACID Persistence with `redb` (`persistence/`)**: Pure-Rust transactional key-value store persisting retained messages and non-clean client sessions across broker restarts with zero C dependencies.
  - **Multi-Protocol Listeners (`server.rs`, `transport/websocket.rs`)**:
    - High-throughput TCP listener on port 1883.
    - Native WebSocket listener on port 9001 (`tokio-tungstenite`) with zero-copy binary framing adapter (`WsStreamAdapter`) for direct browser dashboard and Slint UI connectivity.
  - **Broker Executable Daemon (`main.rs`)**: Standalone daemon supporting environment configuration (`MQTT_TCP_PORT`, `MQTT_WS_PORT`, `MQTT_BROKER_DATA_DIR`) and graceful shutdown.
- **Server Protocol State Machine (`crates/mqtt-core`)**:
  - Added `server_state.rs` defining pure `no_std`, zero-allocation transitions (`ServerConnState`, `ServerEvent`, `ServerAction`, `server_transition`) for broker-side connection handling and strict protocol validation.

---

## [1.6.1] - 2026-09-06

### Added
- **Core Hardening & Strict MQTT 5.0 Specification Compliance**:
  - Strongly typed `PacketId(NonZeroU16)` type with `new()`, `get()`, and `defmt::Format`.
  - Wire-level validation of MQTT 5.0 §2.1.3 reserved flags on `FixedHeader::decode()` rejecting malformed packets.
  - Strict QoS validation (`TryFrom<u8> for QoS`) rejecting wire QoS > 2.
  - Enforced packet ID constraints (QoS 0 prohibits packet ID, QoS 1 & 2 require packet ID).
  - Two-level property system (`RawProperty` + rich `TypedProperty` enum).
  - Deterministic state machine transitions for disconnect requests from non-connected states and keep-alive expiry while awaiting CONNACK.
  - Dedicated state-machine fuzzing harness (`fuzz_state_machine.rs`) in `fuzz/`.
  - MSRV policy explicitly enforced at Rust 1.85.0 (Rust 2024 edition) with automated CI check.
  - Eclipse Mosquitto v2 containerized broker-in-the-loop integration test in GitHub Actions.
- **Hardware & Embedded Readiness**:
  - Pluggable 100% safe Rust `SoftwareCryptoBackend` implementing `CryptoBackend` (SHA-256 + AES-128/256-CBC) under `software-crypto` feature gate.
  - Deep sleep and RTC retention RAM state persistence traits (`RtcStorage`, `FlashStorage`) in `mqtt-storage`.
  - Added reference example `examples/stm32_deep_sleep_mqtt.rs` demonstrating low-power STOP/STANDBY mode session persistence.
  - Added reference example `examples/ads1115_telemetry.rs` demonstrating Embassy bare-metal 16-bit ADC sampling and zero-alloc publishing.
- **Server & Gateway Production Hardening**:
  - Graceful shutdown (`AsyncClient::shutdown`) with inflight QoS 1/2 draining and DISCONNECT transmission.
  - Lock-free operational metrics (`ClientMetrics`, `MetricsSnapshot`) tracking sent/received packets, reconnects, inflight messages, and queue depth.
  - Throughput and batch publish benchmarks (`benches/benches/throughput_benchmarks.rs`).
- **Ecosystem Maturity & Documentation**:
  - Added `CONTRIBUTING.md` and `CODE_OF_CONDUCT.md`.
  - Added production engineering guides in `docs/guides/` (`buffer-sizing.md`, `deep-sleep-patterns.md`, `keep-alive-tuning.md`).
  - Updated `README.md` with MSRV badge and documentation index.

---

## [1.6.0] - 2026-09-01

### Added
- **Universal MQTT Engine Layered Workspace**:
  - Introduced `mqtt-core` (`no_std`, `no_alloc`): Pure protocol state machine (`transition`), abstract asynchronous traits (`Transport`, `VectoredTransport`, `ZeroCopyTransport`, `Clock`, `Storage`), collision detection, and unified `MqttError<E>`.
  - Introduced `mqtt-crypto` (`no_std`): Hardware crypto offload interface (`CryptoBackend`) and `TlsSession` traits.
  - Introduced `mqtt-storage` (`no_std`): Compile-time bounded static in-memory store (`StaticMemStore`) and durability interfaces.
- **Protocol Compliance & Mock Broker Test Harness**:
  - In-process mock broker test harness simulating full MQTT v3.1.1 and MQTT v5.0 handshake, QoS 0/1 pub/sub, burst batching, and keep-alive ping cycles (`crates/mqtt-async-embedded/tests/protocol_compliance_tests.rs`).
  - Pure state machine unit test suite verifying deterministic transitions, reconnect backoff cycles, and packet ID collision detection (`crates/mqtt-core/tests/state_machine_tests.rs`).
- **Cargo Workspace Modularization**:
  - Strict layered dependency hierarchy: `codec / crypto / storage ← core ← transport ← client / facade`.

- **Dual Licensing**:
  - Re-licensed all crates and documentation under standard dual licensing: `MIT OR Apache-2.0`.
- **Security & Correctness**:
  - Enforced `#![forbid(unsafe_code)]` across all 5 workspace crates.
  - Implemented `libfuzzer-sys` fuzzing harness in `fuzz/` testing all MQTT 3.1.1 and 5.0 decoders.
  - Expanded `proptest` test suite covering QoS 1 (`PubAck`), QoS 2 (`PubRec`, `PubRel`, `PubComp`), variable-byte integers, and UTF-8 strings.
- **Embedded & Bare-Metal Enhancements**:
  - Zero-copy DMA stream publishing via `begin_stream_publish` and `MqttStreamWriter::write_dma_slice`.
  - Added `TlsTransport` trait for pluggable MCU TLS backends (`embedded-tls`, `mbedtls-sys`).
  - Strict compile-time bounded inflight queues via `heapless::spsc::Queue` and const generics.
- **Redox OS Support & CI Matrix**:
  - Added `x86_64-unknown-redox` to the automated CI target matrix and verified cross-compilation.
- **Curated Example Gallery**:
  - `examples/stm32h7_embassy_mqtt.rs`: Bare-metal STM32H7 DMA ADC stream publishing.
  - `examples/esp32c3_uart_mqtt.rs`: ESP32-C3 / RISC-V UART modem serial transport.
  - `examples/redox_daemon.rs`: Redox OS microkernel gateway background daemon.
  - `examples/slint_dashboard.rs`: Slint UI property and live camera stream bindings.
- **Architecture Decision Records (ADRs)**:
  - Documented ADRs 0001 through 0005 in `docs/adr/`.
- **Performance Benchmarks**:
  - Criterion benchmark suite for packet encoding, decoding, and variable-byte integer codec in `benches/`.

---

## [1.5.1] - 2026-08-31

### Added
- **Standard Tokio Client (`--features tokio-client`)**:
  - Cloneable `AsyncClient` handle and background `EventLoop` driver via `Client::connect(options)`.
  - Fast-path multi-packet batch bursting (`client.publish_batch`).
  - Zero-copy payload buffer integration using `bytes::Bytes`.
- **Cross-Platform OS Drivers**:
  - **Linux**: TCP (`TCP_NODELAY`), pure-Rust TLS (`tokio-rustls`), QUIC (`quinn`), and Unix Domain Sockets (`tokio::net::UnixStream`).
  - **Windows**: TCP, TLS, QUIC, and **Windows Named Pipes** (`pipe://\\.\pipe\mqtt_ipc`).
  - **Android**: TCP, TLS, QUIC, and **Android Abstract Namespace Sockets** (`unix://@android_mqtt_ipc`).
- **Multi-Threaded Data Streams**:
  - `DataStreamProducer`: Concurrent ingestion with atomic sequence IDs and microsecond timestamps.
  - `DataStreamConsumer`: In-order reassembly window (`BTreeMap`), duplicate suppression, and gap detection.
- **Session Data Recovery Engine**:
  - In-flight QoS 1 & 2 retransmission with `DUP = true` upon reconnection.
  - Automatic active subscription restoration on reconnect.
  - Offline queue buffering (`DropOldest`, `ErrorOnFull`, `Block`) during network loss.
  - Sliding recovery journal (`replay_recovery_journal`) for zero data loss.
- **Topic-Filtered Stream Routing**:
  - Trie-based routing engine with wildcard support (`+`, `#`).
  - `client.subscribe_stream(topic, qos)` returning dedicated async `TopicSubscription` streams.
- **MQTT over QUIC & Datagrams**:
  - Stream multiplexing eliminating TCP Head-of-Line blocking.
  - Unreliable zero-handshake datagram telemetry (`client.publish_datagram()`).
- **Web Server Streaming Bridge (Axum & Actix-web)**:
  - `MqttBroadcastHub`: Multi-client fanout hub distributing a single MQTT topic feed to thousands of concurrent HTTP / WebSocket / SSE connections.
  - `CameraMjpegBridge`: Standard `multipart/x-mixed-replace` formatter for direct browser video streaming (`<img>` tags).
  - `TelemetrySseBridge`: Server-Sent Events (SSE) stream bridge for web dashboards.
  - Example: `examples/server_camera_web_bridge.rs`.
- **Slint GUI Client Application Integration (`std` & `no_std`)**:
  - `SlintStreamBinding`: Thread-safe cross-thread UI stream bindings via `bind_slint_property` and `bind_slint_camera`.
  - Seamless zero-allocation `no_std` embedded MCU integration inside Slint display tick loops.
  - Example: `examples/slint_dashboard_app.rs`.
- **Examples & Test Suite**:
  - `examples/tokio_basic_pubsub.rs`, `examples/tokio_reconnect_resilience.rs`, `examples/server_camera_web_bridge.rs`, and `examples/slint_dashboard_app.rs`.
  - Integration test suite in `tests/tokio_client_tests.rs`.

---

## [1.2.0] - 2026-08-18

### Added
- **Real-Time Chunk Streaming**:
  - `StreamMode::RealTimeStreaming` and `MqttOptions::with_stream_mode()`.
  - `begin_stream_publish()` and `MqttStreamWriter` for zero-RAM chunked publishing.
  - Dedicated QUIC telemetry streams (`QuicMqttClient::open_telemetry_stream`).
- **Universal Adapters**: `EmbeddedIoTransport` and `EmbeddedIoSplitTransport` for `embedded-io-async`.
- **ESP32 Support**: ESP32-S series (S2, S3) and ESP32-C series (C2, C3, C6, H2).
- **Transport Accessors**: `transport()`, `transport_mut()`, and `into_transport()`.
- **Microcontroller Logging**: `defmt` derivations across all packets, events, and errors.
- **Protocol Features**:
  - Last Will and Testament (LWT) in `MqttOptions` and `Connect`.
  - `UNSUBSCRIBE` and `UNSUBACK` codecs and `MqttClient::unsubscribe()` API.
  - Packet decoders for `PUBREC`, `PUBREL`, `PUBCOMP`, and `PINGRESP`.

### Fixed
- Fixed bounds check panics on corrupted/truncated MQTT v5 User Properties (`0x26`).
- Fixed bounds check panics when encoding packets into undersized buffers.
- Return explicit `ProtocolError::UnsupportedQoS` on `QoS::ExactlyOnce` in embedded mode.
- Fixed `get_next_packet_id()` initialization sequence.
