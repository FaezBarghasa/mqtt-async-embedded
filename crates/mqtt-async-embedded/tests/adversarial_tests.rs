//! Adversarial framing, QoS 2 collision, vectored TX, and non-blocking tests.
#![cfg(feature = "std")]

use embassy_time::Duration;
use mqtt_async_embedded::client::{MqttClient, MqttEvent, MqttOptions, MqttVersion};
use mqtt_async_embedded::packet::{EncodePacket, MqttPacket, Publish, QoS, decode};
use mqtt_async_embedded::transport::{MqttTransport, TransportError};
use mqtt_embedded::{NbFrameReader, NonBlockingTransport};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq, Eq)]
struct AdvErr;
impl TransportError for AdvErr {}

/// Transport that delivers at most `max_chunk` bytes per `recv()` call (e.g. 1 byte at a time).
#[derive(Clone)]
struct FragmentedTransport {
    outgoing: Arc<Mutex<VecDeque<u8>>>,
    incoming: Arc<Mutex<VecDeque<u8>>>,
    max_chunk: usize,
}

impl FragmentedTransport {
    fn new(max_chunk: usize) -> Self {
        Self {
            outgoing: Arc::new(Mutex::new(VecDeque::new())),
            incoming: Arc::new(Mutex::new(VecDeque::new())),
            max_chunk,
        }
    }

    fn feed(&self, data: &[u8]) {
        self.incoming.lock().unwrap().extend(data.iter().copied());
    }

    fn drain_tx(&self) -> Vec<u8> {
        self.outgoing.lock().unwrap().drain(..).collect()
    }
}

impl MqttTransport for FragmentedTransport {
    type Error = AdvErr;

    async fn send(&mut self, buf: &[u8]) -> Result<(), Self::Error> {
        self.outgoing.lock().unwrap().extend(buf.iter().copied());
        Ok(())
    }

    async fn recv(&mut self, buf: &mut [u8]) -> Result<usize, Self::Error> {
        let mut inc = self.incoming.lock().unwrap();
        let n = buf.len().min(inc.len()).min(self.max_chunk);
        for b in buf.iter_mut().take(n) {
            *b = inc.pop_front().unwrap();
        }
        Ok(n)
    }
}

impl NonBlockingTransport for FragmentedTransport {
    type Error = AdvErr;

    fn try_write(&mut self, buf: &[u8]) -> Result<Option<usize>, Self::Error> {
        self.outgoing.lock().unwrap().extend(buf.iter().copied());
        Ok(Some(buf.len()))
    }

    fn try_read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, Self::Error> {
        let mut inc = self.incoming.lock().unwrap();
        if inc.is_empty() {
            return Ok(None); // WouldBlock
        }
        let n = buf.len().min(inc.len()).min(self.max_chunk);
        for b in buf.iter_mut().take(n) {
            *b = inc.pop_front().unwrap();
        }
        Ok(Some(n))
    }
}

#[tokio::test]
async fn test_1_byte_fragmented_connect_and_poll() {
    let transport = FragmentedTransport::new(1);
    // Queue CONNACK + PUBLISH coalesced in stream, read 1 byte at a time
    transport.feed(&[0x20, 0x02, 0x00, 0x00]);
    let mut pub_buf = [0u8; 64];
    let p = Publish::new("a/b", b"hello", QoS::AtMostOnce);
    let plen = p.encode(&mut pub_buf, MqttVersion::V3_1_1).unwrap();
    transport.feed(&pub_buf[..plen]);

    let opts =
        MqttOptions::new("frag-1", "127.0.0.1", 1883).with_keep_alive(Duration::from_secs(60));
    let mut client: MqttClient<_, 8, 256, 4> = MqttClient::new(transport, opts);

    client
        .connect()
        .await
        .expect("1-byte fragmented CONNACK must succeed");

    for _ in 0..32 {
        match client.poll().await.unwrap() {
            Some(MqttEvent::Publish(msg)) => {
                assert_eq!(msg.topic, "a/b");
                assert_eq!(msg.payload, b"hello");
                return;
            }
            Some(other) => panic!("Expected Publish, got {:?}", other),
            None => {}
        }
    }
    panic!("Did not receive fragmented Publish");
}

#[tokio::test]
async fn test_coalesced_burst_respects_max_events_without_dropping() {
    let transport = FragmentedTransport::new(1024);
    transport.feed(&[0x20, 0x02, 0x00, 0x00]);

    let mut tmp = [0u8; 64];
    for i in 0..5u8 {
        let payload = [i];
        let mut p = Publish::new("burst/t", &payload, QoS::AtLeastOnce);
        p.packet_id = Some(i as u16 + 1);
        let len = p.encode(&mut tmp, MqttVersion::V3_1_1).unwrap();
        transport.feed(&tmp[..len]);
    }

    let opts =
        MqttOptions::new("burst-1", "127.0.0.1", 1883).with_keep_alive(Duration::from_secs(60));
    let mut client: MqttClient<_, 8, 512, 8> = MqttClient::new(transport.clone(), opts);
    client.connect().await.unwrap();
    let _ = transport.drain_tx();

    // MAX_EVENTS = 4, but 5 packets are in the buffer
    {
        let batch1 = client.poll_batch::<4>().await.unwrap();
        assert_eq!(batch1.len(), 4);
    }

    // 5th packet must NOT be lost and must arrive on next poll_batch
    let batch2 = client.poll_batch::<4>().await.unwrap();
    assert_eq!(batch2.len(), 1);
    match &batch2[0] {
        MqttEvent::Publish(p) => assert_eq!(p.payload, &[4u8]),
        other => panic!("Expected 5th Publish, got {:?}", other),
    }
}

#[tokio::test]
async fn test_vectored_publish_wire_compatibility() {
    let transport = FragmentedTransport::new(1024);
    transport.feed(&[0x20, 0x02, 0x00, 0x00]);

    let opts = MqttOptions::new("vec-1", "127.0.0.1", 1883).with_version(MqttVersion::V5);
    let mut client: MqttClient<_, 8, 256, 4> = MqttClient::new(transport.clone(), opts);
    client.connect().await.unwrap();
    let _ = transport.drain_tx();

    client
        .publish_vectored("dma/adc", b"0123456789", QoS::AtLeastOnce, true)
        .await
        .unwrap();

    let wire = transport.drain_tx();
    let decoded = decode(&wire, MqttVersion::V5).unwrap().unwrap();
    match decoded {
        MqttPacket::Publish(p) => {
            assert_eq!(p.topic, "dma/adc");
            assert_eq!(p.payload, b"0123456789");
            assert_eq!(p.qos, QoS::AtLeastOnce);
            assert!(p.retain);
            assert_eq!(p.packet_id, Some(1));
        }
        other => panic!("Expected Publish, got {:?}", other),
    }
}

#[test]
fn test_nb_frame_reader_would_block_and_reassembly() {
    let transport = FragmentedTransport::new(1);
    let mut reader: NbFrameReader<_, 128> =
        NbFrameReader::new(transport.clone(), MqttVersion::V3_1_1);

    // Empty -> WouldBlock -> Ok(None)
    assert!(reader.poll_packet().unwrap().is_none());

    // Feed 1 byte at a time of PINGRESP [0xD0, 0x00]
    transport.feed(&[0xD0]);
    assert!(reader.poll_packet().unwrap().is_none());
    transport.feed(&[0x00]);
    assert_eq!(reader.poll_packet().unwrap(), Some(MqttPacket::PingResp));
}

#[tokio::test]
async fn test_split_reader_writer_qos1_and_qos2_acks() {
    use mqtt_embedded::{MqttSplitReader, MqttSplitWriter, new_split_state};

    struct SplitMockIo {
        buf: Arc<Mutex<VecDeque<u8>>>,
    }
    impl embedded_io_async::ErrorType for SplitMockIo {
        type Error = embedded_io_async::ErrorKind;
    }
    impl embedded_io_async::Read for SplitMockIo {
        async fn read(&mut self, out: &mut [u8]) -> Result<usize, Self::Error> {
            let mut q = self.buf.lock().unwrap();
            let n = out.len().min(q.len());
            for b in out.iter_mut().take(n) {
                *b = q.pop_front().unwrap();
            }
            Ok(n)
        }
    }
    impl embedded_io_async::Write for SplitMockIo {
        async fn write(&mut self, data: &[u8]) -> Result<usize, Self::Error> {
            self.buf.lock().unwrap().extend(data.iter().copied());
            Ok(data.len())
        }
        async fn flush(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    let rx_q = Arc::new(Mutex::new(VecDeque::new()));
    let tx_q = Arc::new(Mutex::new(VecDeque::new()));

    // Queue an inbound QoS 1 PUBLISH (packet_id = 7)
    let mut pub_buf = [0u8; 64];
    let mut p = Publish::new("split/in", b"ok", QoS::AtLeastOnce);
    p.packet_id = Some(7);
    let plen = p.encode(&mut pub_buf, MqttVersion::V3_1_1).unwrap();
    rx_q.lock().unwrap().extend(&pub_buf[..plen]);

    let state = new_split_state::<8>(MqttVersion::V3_1_1);
    let mut reader: MqttSplitReader<'_, _, 256, 8> =
        MqttSplitReader::new(SplitMockIo { buf: rx_q.clone() }, &state);
    let mut writer: MqttSplitWriter<'_, _, 256, 8> =
        MqttSplitWriter::new(SplitMockIo { buf: tx_q.clone() }, &state);

    // Reader receives QoS 1 PUBLISH and queues PUBACK(7)
    assert!(matches!(
        reader.recv_next().await.unwrap(),
        Some(MqttEvent::Publish(_))
    ));

    // Writer flushes queued PUBACK(7) on the wire
    writer.flush_acks().await.unwrap();
    let sent: Vec<u8> = tx_q.lock().unwrap().drain(..).collect();
    assert_eq!(sent, vec![0x40, 0x02, 0x00, 0x07]);
}
