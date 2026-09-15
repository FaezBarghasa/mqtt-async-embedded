//! # Broker Server & Network Listeners
//!
//! Spawns concurrent TCP and WebSocket listeners for the broker engine.

use crate::broker::Broker;
use crate::connection::handle_connection;
use crate::transport::WsStreamAdapter;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;

/// High-level server orchestrator managing network listeners.
pub struct BrokerServer {
    broker: Arc<Broker>,
}

impl BrokerServer {
    pub fn new(broker: Arc<Broker>) -> Self {
        Self { broker }
    }

    /// Spawns a standard TCP listener on the specified socket address.
    pub async fn listen_tcp(&self, addr: SocketAddr) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        tracing::info!(%addr, "MQTT TCP Listener active");

        let broker = Arc::clone(&self.broker);
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, peer_addr)) => {
                        tracing::debug!(%peer_addr, "Accepted incoming MQTT TCP connection");
                        let broker_clone = Arc::clone(&broker);
                        tokio::spawn(async move {
                            handle_connection(stream, broker_clone).await;
                        });
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "Error accepting TCP connection");
                    }
                }
            }
        });

        Ok(())
    }

    /// Spawns a WebSocket listener on the specified socket address.
    pub async fn listen_websocket(&self, addr: SocketAddr) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        tracing::info!(%addr, "MQTT WebSocket Listener active");

        let broker = Arc::clone(&self.broker);
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, peer_addr)) => {
                        tracing::debug!(%peer_addr, "Accepted incoming MQTT WebSocket connection");
                        let broker_clone = Arc::clone(&broker);
                        tokio::spawn(async move {
                            match tokio_tungstenite::accept_async(stream).await {
                                Ok(ws_stream) => {
                                    let adapter = WsStreamAdapter::new(ws_stream);
                                    handle_connection(adapter, broker_clone).await;
                                }
                                Err(e) => {
                                    tracing::warn!(error = %e, "WebSocket handshake failed");
                                }
                            }
                        });
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "Error accepting WebSocket TCP connection");
                    }
                }
            }
        });

        Ok(())
    }
}
