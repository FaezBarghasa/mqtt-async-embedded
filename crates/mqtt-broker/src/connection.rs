//! # Client Connection Handler
//!
//! Manages full-duplex framing, keep-alive timers, and packet dispatch for an
//! individual MQTT client transport stream.

use crate::broker::Broker;
use crate::session::{OutboundMessage, StoredWill};
use bytes::{Bytes, BytesMut};
use heapless::Vec as HeaplessVec;
use mqtt_core::server_state::{ServerAction, ServerConnState, ServerEvent, server_transition};
use mqtt_packet::EncodePacket;
use mqtt_packet::codec::{RawPacketFrameIter, decode};
use mqtt_packet::packet_types::{
    ConnAck, MqttPacket, MqttVersion, PingResp, PubAck, PubComp, PubRec, PubRel, Publish, SubAck,
    UnsubAck,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

const READ_BUFFER_SIZE: usize = 65536;
const OUTBOUND_QUEUE_SIZE: usize = 128;

struct ConnectionContext<'a> {
    broker: &'a Arc<Broker>,
    conn_state: &'a mut ServerConnState,
    client_id: &'a mut Option<String>,
    clean_session: &'a mut bool,
    version: &'a mut MqttVersion,
    keep_alive_dur: &'a mut Duration,
    outbound_tx: &'a mpsc::Sender<OutboundMessage>,
    encode_buf: &'a mut [u8],
    conn_gen: &'a mut u64,
    shutdown_rx: &'a mut Option<oneshot::Receiver<()>>,
    graceful_disconnect: &'a mut bool,
}

/// Runs the connection actor for a connected client stream.
pub async fn handle_connection<S>(mut stream: S, broker: Arc<Broker>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut conn_state = ServerConnState::AwaitingConnect;
    let mut client_id: Option<String> = None;
    let mut clean_session = true;
    let mut version = MqttVersion::V3_1_1;
    let mut keep_alive_dur = Duration::from_secs(60);

    let (outbound_tx, mut outbound_rx) = mpsc::channel::<OutboundMessage>(OUTBOUND_QUEUE_SIZE);
    let mut read_buf = BytesMut::with_capacity(READ_BUFFER_SIZE);
    let mut encode_buf = [0u8; READ_BUFFER_SIZE];
    let mut conn_gen: u64 = 0;
    let mut shutdown_rx: Option<oneshot::Receiver<()>> = None;
    let mut graceful_disconnect = false;

    let mut last_activity = Instant::now();

    loop {
        let keep_alive_timeout = tokio::time::sleep_until(last_activity + keep_alive_dur);
        tokio::pin!(keep_alive_timeout);

        tokio::select! {
            biased;

            // 0. Abort if a newer connection took over this client_id
            _ = async {
                if let Some(rx) = shutdown_rx.as_mut() {
                    let _ = rx.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                break;
            }

            // 1. Send queued outbound messages to client
            Some(msg) = outbound_rx.recv() => {
                let packet_pub = Publish {
                    dup: msg.dup,
                    qos: msg.qos,
                    retain: msg.retain,
                    topic: &msg.topic,
                    packet_id: msg.packet_id,
                    payload: &msg.payload,
                    properties: HeaplessVec::new(),
                };

                if let Ok(len) = packet_pub.encode(&mut encode_buf, version) {
                    if stream.write_all(&encode_buf[..len]).await.is_err() {
                        break;
                    }
                    let _ = stream.flush().await;
                }
            }

            // 2. Read incoming bytes from client
            read_res = stream.read_buf(&mut read_buf) => {
                match read_res {
                    Ok(0) => {
                        // EOF
                        break;
                    }
                    Ok(_) => {
                        last_activity = Instant::now();

                        // Process complete packet frames in read buffer
                        let mut cursor = 0;
                        while cursor < read_buf.len() {
                            let slice = &read_buf[cursor..];
                            if slice.len() < 2 {
                                break;
                            }

                            let frame_res = RawPacketFrameIter::new(slice).next();
                            match frame_res {
                                Some(Ok(frame)) => {
                                    let frame_len = frame.len();
                                    cursor += frame_len;

                                    if let Ok(Some(packet)) = decode(frame, version) {
                                        let mut ctx = ConnectionContext {
                                            broker: &broker,
                                            conn_state: &mut conn_state,
                                            client_id: &mut client_id,
                                            clean_session: &mut clean_session,
                                            version: &mut version,
                                            keep_alive_dur: &mut keep_alive_dur,
                                            outbound_tx: &outbound_tx,
                                            encode_buf: &mut encode_buf,
                                            conn_gen: &mut conn_gen,
                                            shutdown_rx: &mut shutdown_rx,
                                            graceful_disconnect: &mut graceful_disconnect,
                                        };
                                        if let Err(true) = process_incoming_packet(
                                            packet,
                                            &mut stream,
                                            &mut ctx,
                                        ).await {
                                            cleanup_connection(&broker, client_id.as_deref(), clean_session, conn_gen, graceful_disconnect);
                                            return;
                                        }
                                    }
                                }
                                Some(Err(_)) => {
                                    // Malformed frame: close connection
                                    cleanup_connection(&broker, client_id.as_deref(), clean_session, conn_gen, graceful_disconnect);
                                    return;
                                }
                                None => {
                                    // Frame incomplete, wait for more bytes
                                    break;
                                }
                            }
                        }

                        // Shift unconsumed bytes to buffer front
                        if cursor > 0 {
                            let _ = read_buf.split_to(cursor);
                        }
                    }
                    Err(_) => {
                        break;
                    }
                }
            }

            // 3. Keep-alive inactivity timeout (1.5x keep_alive)
            _ = &mut keep_alive_timeout, if conn_state != ServerConnState::AwaitingConnect && keep_alive_dur > Duration::ZERO => {
                tracing::warn!(client_id = ?client_id, "Keep-alive timeout expired, disconnecting");
                break;
            }
        }
    }

    cleanup_connection(
        &broker,
        client_id.as_deref(),
        clean_session,
        conn_gen,
        graceful_disconnect,
    );
}

fn cleanup_connection(
    broker: &Arc<Broker>,
    client_id: Option<&str>,
    clean_session: bool,
    conn_gen: u64,
    graceful: bool,
) {
    let Some(cid) = client_id else {
        return;
    };
    let mut will_to_publish: Option<StoredWill> = None;
    if let Some(sess_arc) = broker.sessions().get(cid) {
        let mut sess = sess_arc.lock();
        if sess.conn_gen != conn_gen {
            // A newer connection took over this client_id; do NOT touch session or fire LWT.
            return;
        }
        if !graceful {
            will_to_publish = sess.will.take();
        } else {
            sess.will = None;
        }
    }
    if let Some(will) = will_to_publish {
        let _ = broker.publish(&will.topic, will.payload, will.qos, will.retain);
    }
    broker.disconnect_client(cid, clean_session);
}

async fn process_incoming_packet<S>(
    packet: MqttPacket<'_>,
    stream: &mut S,
    ctx: &mut ConnectionContext<'_>,
) -> Result<(), bool>
where
    S: AsyncWrite + Unpin,
{
    match packet {
        MqttPacket::Connect(connect) => {
            let cid = if connect.client_id.is_empty() {
                format!("anon_{}", fastrand_u64())
            } else {
                connect.client_id.to_string()
            };

            *ctx.client_id = Some(cid.clone());
            *ctx.clean_session = connect.clean_session;
            *ctx.version = connect.version;

            let keep_alive_secs = if connect.keep_alive > 0 {
                connect.keep_alive
            } else {
                0
            };
            *ctx.keep_alive_dur = if keep_alive_secs > 0 {
                Duration::from_secs((keep_alive_secs as u64 * 3) / 2)
            } else {
                Duration::ZERO
            };

            let event = ServerEvent::ConnectReceived {
                clean_start: connect.clean_session,
                keep_alive: connect.keep_alive,
                assigned_client_id: connect.client_id.is_empty(),
            };

            let action = server_transition(ctx.conn_state, event).map_err(|_| true)?;

            if !ctx
                .broker
                .auth()
                .authenticate(&cid, connect.username, connect.password)
            {
                let connack = ConnAck {
                    session_present: false,
                    reason_code: 0x05, // Not authorized
                    properties: HeaplessVec::new(),
                };
                if let Ok(len) = connack.encode(ctx.encode_buf, *ctx.version) {
                    let _ = stream.write_all(&ctx.encode_buf[..len]).await;
                    let _ = stream.flush().await;
                }
                return Err(true);
            }

            if let ServerAction::SendConnAck {
                session_present,
                reason_code,
            } = action
            {
                let (sess_arc, is_present) = ctx
                    .broker
                    .sessions()
                    .get_or_create(&cid, connect.clean_session);
                {
                    let mut sess = sess_arc.lock();
                    sess.conn_gen = sess.conn_gen.wrapping_add(1);
                    *ctx.conn_gen = sess.conn_gen;
                    if let Some(old_tx) = sess.shutdown_tx.take() {
                        let _ = old_tx.send(());
                    }
                    let (tx, rx) = oneshot::channel();
                    sess.shutdown_tx = Some(tx);
                    *ctx.shutdown_rx = Some(rx);
                    sess.will = connect.will.map(|w| StoredWill {
                        topic: w.topic.to_string(),
                        payload: Bytes::copy_from_slice(w.payload),
                        qos: w.qos,
                        retain: w.retain,
                    });
                }
                let _ = ctx
                    .broker
                    .sessions()
                    .attach_sender(&cid, ctx.outbound_tx.clone());

                let connack = ConnAck {
                    session_present: if connect.clean_session {
                        false
                    } else {
                        is_present || session_present
                    },
                    reason_code: u8::from(reason_code),
                    properties: HeaplessVec::new(),
                };

                if let Ok(len) = connack.encode(ctx.encode_buf, *ctx.version) {
                    stream
                        .write_all(&ctx.encode_buf[..len])
                        .await
                        .map_err(|_| true)?;
                    let _ = stream.flush().await;
                }
            }
        }

        MqttPacket::Publish(publish) => {
            let event = ServerEvent::PublishReceived {
                packet_id: publish.packet_id,
                qos: publish.qos,
                dup: publish.dup,
                retain: publish.retain,
            };

            let action = server_transition(ctx.conn_state, event).map_err(|_| true)?;

            let mut should_deliver = true;
            if publish.qos == mqtt_packet::QoS::ExactlyOnce
                && let Some(pid) = publish.packet_id
                && let Some(ref cid) = *ctx.client_id
                && let Some(sess_arc) = ctx.broker.sessions().get(cid)
            {
                let mut sess = sess_arc.lock();
                if sess.inbound_qos2.contains(pid) {
                    should_deliver = false;
                } else {
                    let _ = sess.inbound_qos2.track(pid);
                }
            }

            if should_deliver {
                let payload_bytes = Bytes::copy_from_slice(publish.payload);
                let _ =
                    ctx.broker
                        .publish(publish.topic, payload_bytes, publish.qos, publish.retain);
            }

            match action {
                ServerAction::SendPubAck { packet_id } => {
                    let puback = PubAck {
                        packet_id,
                        reason_code: 0,
                        properties: HeaplessVec::new(),
                    };
                    if let Ok(len) = puback.encode(ctx.encode_buf, *ctx.version) {
                        stream
                            .write_all(&ctx.encode_buf[..len])
                            .await
                            .map_err(|_| true)?;
                        let _ = stream.flush().await;
                    }
                }
                ServerAction::SendPubRec { packet_id } => {
                    let pubrec = PubRec {
                        packet_id,
                        reason_code: 0,
                        properties: HeaplessVec::new(),
                    };
                    if let Ok(len) = pubrec.encode(ctx.encode_buf, *ctx.version) {
                        stream
                            .write_all(&ctx.encode_buf[..len])
                            .await
                            .map_err(|_| true)?;
                        let _ = stream.flush().await;
                    }
                }
                _ => {}
            }
        }

        MqttPacket::PubRel(pubrel) => {
            if let Some(ref cid) = *ctx.client_id
                && let Some(sess_arc) = ctx.broker.sessions().get(cid)
            {
                sess_arc.lock().inbound_qos2.handle_pubrel(pubrel.packet_id);
            }
            let event = ServerEvent::PubRelReceived {
                packet_id: pubrel.packet_id,
            };
            let action = server_transition(ctx.conn_state, event).map_err(|_| true)?;

            if let ServerAction::SendPubComp { packet_id } = action {
                let pubcomp = PubComp {
                    packet_id,
                    reason_code: 0,
                    properties: HeaplessVec::new(),
                };
                if let Ok(len) = pubcomp.encode(ctx.encode_buf, *ctx.version) {
                    stream
                        .write_all(&ctx.encode_buf[..len])
                        .await
                        .map_err(|_| true)?;
                    let _ = stream.flush().await;
                }
            }
        }

        MqttPacket::Subscribe(sub) => {
            let event = ServerEvent::SubscribeReceived {
                packet_id: sub.packet_id,
            };
            let action = server_transition(ctx.conn_state, event).map_err(|_| true)?;

            if let ServerAction::ProcessSubscribe { packet_id } = action {
                let cid = ctx.client_id.as_deref().unwrap_or("anonymous");
                let mut reason_codes: HeaplessVec<u8, 8> = HeaplessVec::new();

                for (topic, qos) in sub.topics {
                    let _ = ctx.broker.subscribe(cid, topic, qos);
                    let _ = reason_codes.push(qos as u8);
                }

                let suback = SubAck {
                    packet_id,
                    reason_codes,
                    properties: HeaplessVec::new(),
                };

                if let Ok(len) = suback.encode(ctx.encode_buf, *ctx.version) {
                    stream
                        .write_all(&ctx.encode_buf[..len])
                        .await
                        .map_err(|_| true)?;
                    let _ = stream.flush().await;
                }
            }
        }

        MqttPacket::Unsubscribe(unsub) => {
            let event = ServerEvent::UnsubscribeReceived {
                packet_id: unsub.packet_id,
            };
            let action = server_transition(ctx.conn_state, event).map_err(|_| true)?;

            if let ServerAction::ProcessUnsubscribe { packet_id } = action {
                let cid = ctx.client_id.as_deref().unwrap_or("anonymous");
                let mut reason_codes: HeaplessVec<u8, 8> = HeaplessVec::new();

                for topic in unsub.topics {
                    let _ = ctx.broker.unsubscribe(cid, topic);
                    let _ = reason_codes.push(0x00);
                }

                let unsuback = UnsubAck {
                    packet_id,
                    reason_codes,
                    properties: HeaplessVec::new(),
                };

                if let Ok(len) = unsuback.encode(ctx.encode_buf, *ctx.version) {
                    stream
                        .write_all(&ctx.encode_buf[..len])
                        .await
                        .map_err(|_| true)?;
                    let _ = stream.flush().await;
                }
            }
        }

        MqttPacket::PingReq => {
            let event = ServerEvent::PingReqReceived;
            let action = server_transition(ctx.conn_state, event).map_err(|_| true)?;

            if let ServerAction::SendPingResp = action {
                let pingresp = PingResp;
                if let Ok(len) = pingresp.encode(ctx.encode_buf, *ctx.version) {
                    stream
                        .write_all(&ctx.encode_buf[..len])
                        .await
                        .map_err(|_| true)?;
                    let _ = stream.flush().await;
                }
            }
        }

        MqttPacket::PubAck(puback) => {
            if let Some(ref cid) = *ctx.client_id
                && let Some(sess_arc) = ctx.broker.sessions().get(cid)
            {
                sess_arc.lock().inflight_outbound.remove(&puback.packet_id);
            }
        }

        MqttPacket::PubRec(pubrec) => {
            let pubrel = PubRel::new(pubrec.packet_id);
            if let Ok(len) = pubrel.encode(ctx.encode_buf, *ctx.version) {
                stream
                    .write_all(&ctx.encode_buf[..len])
                    .await
                    .map_err(|_| true)?;
                let _ = stream.flush().await;
            }
        }

        MqttPacket::PubComp(pubcomp) => {
            if let Some(ref cid) = *ctx.client_id
                && let Some(sess_arc) = ctx.broker.sessions().get(cid)
            {
                sess_arc.lock().inflight_outbound.remove(&pubcomp.packet_id);
            }
        }

        MqttPacket::Disconnect(_) => {
            *ctx.graceful_disconnect = true;
            let event = ServerEvent::DisconnectReceived;
            let _ = server_transition(ctx.conn_state, event);
            return Err(true); // Terminate connection loop gracefully
        }

        _ => {}
    }

    Ok(())
}

fn fastrand_u64() -> u64 {
    use std::time::SystemTime;
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    now.as_nanos() as u64
}
