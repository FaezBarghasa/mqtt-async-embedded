//! # Transport Adapters
//!
//! Provides network listener adapters for TCP, TLS, and WebSockets.

pub mod websocket;

pub use websocket::WsStreamAdapter;
