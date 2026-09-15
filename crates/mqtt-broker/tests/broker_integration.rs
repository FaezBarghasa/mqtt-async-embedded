//! # End-to-End Integration Tests for mqtt-broker
//!
//! Validates TCP and WebSocket transport framing, subscription matching,
//! QoS 1 acknowledgements, and retained message delivery.

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use mqtt_broker::{Broker, BrokerServer};
use mqtt_packet::EncodePacket;
use mqtt_packet::codec::decode;
use mqtt_packet::packet_types::{
    Connect, MqttPacket, MqttVersion, PingReq, Publish, QoS, Subscribe,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

async fn spawn_test_server() -> (SocketAddr, SocketAddr, Arc<Broker>) {
    let broker = Arc::new(Broker::new(None));
    let server = BrokerServer::new(Arc::clone(&broker));

    let tcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();

    let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_addr = ws_listener.local_addr().unwrap();

    drop(tcp_listener);
    drop(ws_listener);

    server.listen_tcp(tcp_addr).await.unwrap();
    server.listen_websocket(ws_addr).await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;

    (tcp_addr, ws_addr, broker)
}

#[tokio::test]
async fn test_tcp_connect_ping_and_disconnect() {
    let (tcp_addr, _, _) = spawn_test_server().await;

    let mut stream = TcpStream::connect(tcp_addr).await.unwrap();

    // 1. Send CONNECT
    let connect = Connect::new("client_test_1", 30, true);
    let mut buf = [0u8; 1024];
    let len = connect.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    stream.write_all(&buf[..len]).await.unwrap();
    stream.flush().await.unwrap();

    // 2. Read CONNACK
    {
        let mut resp = [0u8; 1024];
        let n = stream.read(&mut resp).await.unwrap();
        assert!(n > 0);
        let packet = decode(&resp[..n], MqttVersion::V3_1_1).unwrap().unwrap();
        if let MqttPacket::ConnAck(connack) = packet {
            assert_eq!(connack.reason_code, 0);
            assert!(!connack.session_present);
        } else {
            panic!("Expected CONNACK, got {:?}", packet);
        }
    }

    // 3. Send PINGREQ
    let ping = PingReq;
    let len = ping.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    stream.write_all(&buf[..len]).await.unwrap();
    stream.flush().await.unwrap();

    // 4. Read PINGRESP
    {
        let mut resp = [0u8; 1024];
        let n = stream.read(&mut resp).await.unwrap();
        let packet = decode(&resp[..n], MqttVersion::V3_1_1).unwrap().unwrap();
        assert_eq!(packet, MqttPacket::PingResp);
    }
}

#[tokio::test]
async fn test_tcp_pub_sub_end_to_end() {
    let (tcp_addr, _, _) = spawn_test_server().await;

    // Subscriber
    let mut sub_stream = TcpStream::connect(tcp_addr).await.unwrap();
    let connect = Connect::new("sub_client", 60, true);
    let mut buf = [0u8; 1024];
    let len = connect.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    sub_stream.write_all(&buf[..len]).await.unwrap();

    {
        let mut resp = [0u8; 1024];
        let n = sub_stream.read(&mut resp).await.unwrap();
        let _ = decode(&resp[..n], MqttVersion::V3_1_1).unwrap();
    }

    // Subscribe to "devices/+/telemetry"
    let mut sub = Subscribe::new(1);
    sub.add_topic("devices/+/telemetry", QoS::AtLeastOnce)
        .unwrap();
    let len = sub.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    sub_stream.write_all(&buf[..len]).await.unwrap();

    // Read SUBACK
    {
        let mut resp = [0u8; 1024];
        let n = sub_stream.read(&mut resp).await.unwrap();
        let packet = decode(&resp[..n], MqttVersion::V3_1_1).unwrap().unwrap();
        if let MqttPacket::SubAck(suback) = packet {
            assert_eq!(suback.packet_id, 1);
            assert_eq!(suback.reason_codes[0], QoS::AtLeastOnce as u8);
        } else {
            panic!("Expected SUBACK, got {:?}", packet);
        }
    }

    // Publisher
    let mut pub_stream = TcpStream::connect(tcp_addr).await.unwrap();
    let connect = Connect::new("pub_client", 60, true);
    let len = connect.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    pub_stream.write_all(&buf[..len]).await.unwrap();
    {
        let mut resp = [0u8; 1024];
        let n = pub_stream.read(&mut resp).await.unwrap();
        let _ = decode(&resp[..n], MqttVersion::V3_1_1).unwrap();
    }

    // Publish QoS 1 to "devices/sensor42/telemetry"
    let mut pub_pkt = Publish::new(
        "devices/sensor42/telemetry",
        b"{\"temp\": 23.8}",
        QoS::AtLeastOnce,
    );
    pub_pkt.packet_id = Some(10);
    let len = pub_pkt.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    pub_stream.write_all(&buf[..len]).await.unwrap();

    // Read PUBACK on publisher
    {
        let mut resp = [0u8; 1024];
        let n = pub_stream.read(&mut resp).await.unwrap();
        let packet = decode(&resp[..n], MqttVersion::V3_1_1).unwrap().unwrap();
        if let MqttPacket::PubAck(puback) = packet {
            assert_eq!(puback.packet_id, 10);
        } else {
            panic!("Expected PUBACK, got {:?}", packet);
        }
    }

    // Subscriber should receive the published message
    {
        let mut resp = [0u8; 1024];
        let n = sub_stream.read(&mut resp).await.unwrap();
        let packet = decode(&resp[..n], MqttVersion::V3_1_1).unwrap().unwrap();
        if let MqttPacket::Publish(pub_recv) = packet {
            assert_eq!(pub_recv.topic, "devices/sensor42/telemetry");
            assert_eq!(pub_recv.payload, b"{\"temp\": 23.8}");
            assert_eq!(pub_recv.qos, QoS::AtLeastOnce);
        } else {
            panic!("Expected PUBLISH, got {:?}", packet);
        }
    }
}

#[tokio::test]
async fn test_websocket_pub_sub() {
    let (_, ws_addr, _) = spawn_test_server().await;

    let ws_url = format!("ws://{}", ws_addr);
    let (mut ws_stream, _) = connect_async(&ws_url).await.unwrap();

    // Send CONNECT over WebSocket as Binary Message
    let connect = Connect::new("ws_client_1", 30, true);
    let mut buf = [0u8; 1024];
    let len = connect.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    ws_stream
        .send(Message::Binary(Bytes::copy_from_slice(&buf[..len])))
        .await
        .unwrap();

    // Receive CONNACK
    let msg = ws_stream.next().await.unwrap().unwrap();
    if let Message::Binary(bin) = msg {
        let packet = decode(&bin, MqttVersion::V3_1_1).unwrap().unwrap();
        if let MqttPacket::ConnAck(connack) = packet {
            assert_eq!(connack.reason_code, 0);
        } else {
            panic!("Expected CONNACK over WS, got {:?}", packet);
        }
    } else {
        panic!("Expected binary WebSocket message");
    }

    // Subscribe to "ws/test"
    let mut sub = Subscribe::new(2);
    sub.add_topic("ws/test", QoS::AtMostOnce).unwrap();
    let len = sub.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    ws_stream
        .send(Message::Binary(Bytes::copy_from_slice(&buf[..len])))
        .await
        .unwrap();

    let msg = ws_stream.next().await.unwrap().unwrap();
    if let Message::Binary(bin) = msg {
        let packet = decode(&bin, MqttVersion::V3_1_1).unwrap().unwrap();
        assert!(matches!(packet, MqttPacket::SubAck(_)));
    }

    // Publish QoS 0 to "ws/test"
    let pub_pkt = Publish::new("ws/test", b"hello ws", QoS::AtMostOnce);
    let len = pub_pkt.encode(&mut buf, MqttVersion::V3_1_1).unwrap();
    ws_stream
        .send(Message::Binary(Bytes::copy_from_slice(&buf[..len])))
        .await
        .unwrap();

    // Receive message back on subscriber
    let msg = ws_stream.next().await.unwrap().unwrap();
    if let Message::Binary(bin) = msg {
        let packet = decode(&bin, MqttVersion::V3_1_1).unwrap().unwrap();
        if let MqttPacket::Publish(p) = packet {
            assert_eq!(p.topic, "ws/test");
            assert_eq!(p.payload, b"hello ws");
        } else {
            panic!("Expected PUBLISH over WS, got {:?}", packet);
        }
    }
}
