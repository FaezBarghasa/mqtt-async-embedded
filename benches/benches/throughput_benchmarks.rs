use criterion::{Criterion, black_box, criterion_group, criterion_main};
use mqtt_packet::{EncodePacket, MqttVersion, Publish, QoS};

fn bench_batch_publish_throughput(c: &mut Criterion) {
    let payload = [0x55u8; 128];
    let mut out_buffer = [0u8; 64 * 1024];

    c.bench_function("encode_burst_100_publishes", |b| {
        b.iter(|| {
            let mut cursor = 0;
            for i in 0..100 {
                let mut pkt = Publish::new("devices/sensor/batch", &payload, QoS::AtMostOnce);
                pkt.packet_id = None;
                let len = pkt
                    .encode(&mut out_buffer[cursor..], MqttVersion::V5)
                    .unwrap();
                cursor += len;
                black_box(i);
            }
            black_box(cursor);
        })
    });
}

fn bench_qos1_publish_encoding(c: &mut Criterion) {
    let payload = [0xAAu8; 256];
    let mut out_buffer = [0u8; 1024];

    c.bench_function("encode_single_qos1_publish", |b| {
        b.iter(|| {
            let mut pkt = Publish::new("devices/sensor/qos1", &payload, QoS::AtLeastOnce);
            pkt.packet_id = Some(42);
            let len = pkt
                .encode(&mut out_buffer, MqttVersion::V5)
                .unwrap();
            black_box(len);
        })
    });
}

criterion_group!(
    throughput_benches,
    bench_batch_publish_throughput,
    bench_qos1_publish_encoding
);
criterion_main!(throughput_benches);
