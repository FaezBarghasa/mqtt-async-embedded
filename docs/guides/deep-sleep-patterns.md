# Deep Sleep & Low-Power Retention Patterns on Embedded Targets

Many IoT sensor nodes run on batteries or energy harvesting (solar/thermal), spending 99% of their lifetime in deep sleep (e.g. STM32 STANDBY mode or ESP32 Deep Sleep) consuming < 2 µA.

Maintaining persistent MQTT sessions across deep sleep cycles requires saving and restoring session state without draining power.

---

## The Low-Power MQTT Lifecycle

```
[ Power-On Reset ]
        │
        ▼
[ Read Sensors & Battery ]
        │
        ▼
[ Restore Session State from RTC Backup RAM / Flash ] (Next Packet ID, Inflight)
        │
        ▼
[ Connect Transport & Handshake (CleanSession = false) ]
        │
        ▼
[ Publish Telemetry (QoS 1) & Wait for PUBACK ]
        │
        ▼
[ Send MQTT DISCONNECT to preserve broker state ]
        │
        ▼
[ Save Updated Next Packet ID to RTC Backup RAM ]
        │
        ▼
[ Enter Low-Power Deep Sleep (STANDBY / STOP mode) ]
        │ (Timer / GPIO Interrupt)
        └──────────────► [ WAKE UP ]
```

---

## 1. Preserving Packet IDs Across Sleep

According to the MQTT specification, Packet IDs for QoS 1/2 must not be duplicated within an active session. When waking from deep sleep, RAM is wiped, but RTC backup registers or retention SRAM remain powered by `VBAT`.

Use `mqtt-storage::RtcStorage` to backup and restore the next packet ID:

```rust
use mqtt_storage::RtcStorage;

// On cycle start:
let next_pid = rtc_backup.restore_u32(0)? as u16;

// After publishing:
rtc_backup.backup_u32(0, (next_pid + 1) as u32)?;
```

---

## 2. Using `CleanSession = false` (CleanStart = false)

By connecting with `clean_session(false)`, the MQTT broker retains:
- Existing topic subscriptions.
- Unacknowledged QoS 1/2 messages.
- Any messages published to the client while it was asleep.

This eliminates the need to resend `SUBSCRIBE` packets on every single wake-up, saving valuable cellular/radio energy and reducing RF transmission time by over 60%.

---

## 3. Disconnect Cleanly Before Sleeping

Always call `client.disconnect().await` before cutting power to the modem or entering sleep mode.
- If you cut power abruptly without sending `DISCONNECT`, the broker will assume a network failure, wait for the keep-alive timeout to elapse, and potentially publish your Last Will and Testament (LWT) message to other subscribers.
- A clean `DISCONNECT` tells the broker that the disconnection was intentional, keeping the persistent session alive without triggering the Will message.
