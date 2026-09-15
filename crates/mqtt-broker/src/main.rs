//! # `mqtt-broker` Executable Daemon
//!
//! Launches high-performance MQTT TCP and WebSocket listeners with optional redb persistence.

use mqtt_broker::persistence::redb_store::RedbPersistenceStore;
use mqtt_broker::{Broker, BrokerServer};
use std::net::SocketAddr;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,mqtt_broker=debug".into()),
        )
        .init();

    tracing::info!("Starting mqtt-broker daemon...");

    // Persistence initialization (default ./mqtt_broker.redb)
    let persistence_path = std::env::var("MQTT_BROKER_DATA_DIR")
        .unwrap_or_else(|_| "mqtt_broker.redb".to_string());
    let persistence = match RedbPersistenceStore::open(&persistence_path) {
        Ok(store) => {
            tracing::info!(path = %persistence_path, "ACID persistence active (redb)");
            Some(Arc::new(store) as Arc<dyn mqtt_broker::PersistenceStore>)
        }
        Err(e) => {
            tracing::warn!(error = %e, "Failed to open persistent storage, running purely in-memory");
            None
        }
    };

    let broker = Arc::new(Broker::new(persistence));
    let server = BrokerServer::new(Arc::clone(&broker));

    let tcp_port: u16 = std::env::var("MQTT_TCP_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(1883);
    let ws_port: u16 = std::env::var("MQTT_WS_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(9001);

    let tcp_addr: SocketAddr = format!("0.0.0.0:{tcp_port}").parse()?;
    let ws_addr: SocketAddr = format!("0.0.0.0:{ws_port}").parse()?;

    server.listen_tcp(tcp_addr).await?;
    server.listen_websocket(ws_addr).await?;

    tracing::info!(
        tcp = %tcp_addr,
        ws = %ws_addr,
        "mqtt-broker running. Press Ctrl+C to terminate."
    );

    tokio::signal::ctrl_c().await?;
    tracing::info!("Shutting down mqtt-broker cleanly.");

    Ok(())
}
