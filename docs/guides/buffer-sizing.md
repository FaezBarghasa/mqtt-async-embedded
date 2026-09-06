# Sizing Static Packet & Queue Buffers on Embedded Targets

In `mqtt-async-embedded` and `mqtt-embedded`, clients operate with zero dynamic heap allocations. Memory is sized statically at compile time using const generics:

```rust
let mut client: MqttClient<Transport, INFLIGHT_COUNT, BUFFER_SIZE> = MqttClient::new(transport, options);
```

## Choosing `BUFFER_SIZE`

`BUFFER_SIZE` defines the single contiguous byte buffer used for both encoding outgoing packets and receiving incoming packets.

### Formula:
$$\text{BUFFER\_SIZE} \ge \text{Max Topic Length} + \text{Max Payload Size} + \text{MQTT Header Overhead}$$

- **MQTT Fixed & Variable Header Overhead**:
  - QoS 0: ~5 to 10 bytes.
  - QoS 1 / QoS 2: ~7 to 15 bytes.
  - MQTT 5.0 with User Properties: Add the sum of all property keys and values.
- **Recommendations by Node Type**:
  - **Ultra-low power telemetry sensor** (e.g. temperature, battery voltage):
    - Topic: `sensors/node1/telemetry` (22 bytes)
    - Payload: JSON or Postcard/CBOR (32–64 bytes)
    - **Recommended `BUFFER_SIZE`**: `256` to `512` bytes.
  - **Medium edge node** (e.g. batch status, GPS coordinates, diagnostics):
    - Topic: `fleet/truck4/telemetry/full` (28 bytes)
    - Payload: 256–512 bytes
    - **Recommended `BUFFER_SIZE`**: `1024` bytes.
  - **High-frequency DMA streaming node** (e.g. STM32 ADC raw sampling, audio/vibration):
    - Using `begin_stream_publish`: Header is sent first, and payload is streamed in slices.
    - **Recommended `BUFFER_SIZE`**: `1024` or `2048` bytes.

---

## Choosing `INFLIGHT_COUNT`

`INFLIGHT_COUNT` sets the size of the static array used to track unacknowledged QoS 1 (`PUBACK`) and QoS 2 (`PUBREC`/`PUBCOMP`) packets.

- **QoS 0 Only**: `INFLIGHT_COUNT = 0` (or `1`) is sufficient as QoS 0 messages require no tracking.
- **QoS 1 Telemetry**: Sized to match your expected publishing burst rate divided by network round-trip time (RTT).
  - For cellular (LTE-M / NB-IoT) with 500ms RTT: `INFLIGHT_COUNT = 2` to `4`.
  - For local Ethernet or fast WiFi: `INFLIGHT_COUNT = 4` to `8`.
- **Memory Footprint**: Each in-flight entry takes approximately 16 bytes in RAM. Sizing `INFLIGHT_COUNT = 4` consumes only ~64 bytes of static RAM.
