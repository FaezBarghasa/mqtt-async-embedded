# Tuning MQTT Keep-Alive & Ping Schedules for IoT & Servers

The MQTT Keep-Alive mechanism ensures that the network connection between client and broker remains active and detects half-open or silent TCP/QUIC socket drops.

---

## How Keep-Alive Works

1. During connection initiation, the client sends a `KeepAlive` interval (in seconds) in the `CONNECT` packet.
2. If no packets are sent by the client during this interval, the client must transmit a `PINGREQ` packet.
3. The broker responds with a `PINGRESP`.
4. If neither data nor a `PINGREQ` is received within $1.5 \times \text{KeepAlive}$, the broker terminates the connection and issues the Last Will and Testament (if configured).

---

## Recommended Keep-Alive Settings

| Target Environment | Recommended Interval | Rationale |
| :--- | :--- | :--- |
| **Cellular LTE-M / NB-IoT** | 120s – 300s | Minimizes modem wakeups and cellular radio power draw while staying below carrier NAT gateway timeouts (typically 120s–300s). |
| **Local Industrial Ethernet / Wi-Fi** | 30s – 60s | Fast detection of unplugged cables or router reboots without significant bandwidth overhead. |
| **High-Throughput Host / Server Gateways** | 15s – 30s | Rapid failover and automated reconnect triggering in cloud / microservice deployments. |
| **Battery Deep-Sleep Nodes** | 0s (Disabled) or N/A | Nodes wake up, publish, cleanly `DISCONNECT`, and sleep. Keep-alive is not applicable during sleep cycles. |

---

## Configuration in `mqtt-tokio`

```rust
use std::time::Duration;
use mqtt_tokio::ClientOptions;

let options = ClientOptions::new("edge-gateway-01", "broker.hivemq.com", 1883)
    .with_keep_alive(Duration::from_secs(30));
```

## Configuration in `mqtt-embedded`

```rust
use embassy_time::Duration;
use mqtt_embedded::client::MqttOptions;

let options = MqttOptions::new("stm32-node", "192.168.1.10", 1883)
    .with_keep_alive(Duration::from_secs(60));
```
