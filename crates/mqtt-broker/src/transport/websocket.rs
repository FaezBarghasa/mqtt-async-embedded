//! # WebSocket Stream Adapter for MQTT
//!
//! Bridges raw binary MQTT packets over WebSocket streams (`tokio-tungstenite`)
//! into standard Tokio `AsyncRead + AsyncWrite` byte streams for the broker connection actor.

use bytes::{Buf, BytesMut};
use futures_util::{Sink, Stream};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

/// Bridges a `WebSocketStream<S>` into an `AsyncRead + AsyncWrite` byte stream.
pub struct WsStreamAdapter<S> {
    ws: WebSocketStream<S>,
    read_buf: BytesMut,
    write_buf: BytesMut,
}

impl<S> WsStreamAdapter<S> {
    pub fn new(ws: WebSocketStream<S>) -> Self {
        Self {
            ws,
            read_buf: BytesMut::with_capacity(8192),
            write_buf: BytesMut::with_capacity(8192),
        }
    }
}

impl<S> AsyncRead for WsStreamAdapter<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();

        // If buffer already has data, drain to caller
        if !this.read_buf.is_empty() {
            let to_read = usize::min(buf.remaining(), this.read_buf.len());
            buf.put_slice(&this.read_buf[..to_read]);
            this.read_buf.advance(to_read);
            return Poll::Ready(Ok(()));
        }

        // Poll next WebSocket message
        match Pin::new(&mut this.ws).poll_next(cx) {
            Poll::Ready(Some(Ok(msg))) => match msg {
                Message::Binary(bin) => {
                    if bin.is_empty() {
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    let to_read = usize::min(buf.remaining(), bin.len());
                    buf.put_slice(&bin[..to_read]);
                    if to_read < bin.len() {
                        this.read_buf.extend_from_slice(&bin[to_read..]);
                    }
                    Poll::Ready(Ok(()))
                }
                Message::Ping(payload) => {
                    // Automatically respond with Pong
                    let _ = Pin::new(&mut this.ws).start_send(Message::Pong(payload));
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                Message::Close(_) => Poll::Ready(Ok(())), // EOF
                _ => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            },
            Poll::Ready(Some(Err(e))) => {
                Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionReset, e)))
            }
            Poll::Ready(None) => Poll::Ready(Ok(())), // EOF
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> AsyncWrite for WsStreamAdapter<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        this.write_buf.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();

        if !this.write_buf.is_empty() {
            // Ensure sink is ready to accept item
            match Pin::new(&mut this.ws).poll_ready(cx) {
                Poll::Ready(Ok(())) => {
                    let data = this.write_buf.split().freeze();
                    if let Err(e) = Pin::new(&mut this.ws).start_send(Message::Binary(data)) {
                        return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, e)));
                    }
                }
                Poll::Ready(Err(e)) => {
                    return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, e)));
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        // Flush underlying WebSocket
        Pin::new(&mut this.ws)
            .poll_flush(cx)
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.write_buf.is_empty() {
            match self.as_mut().poll_flush(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        Pin::new(&mut self.as_mut().get_mut().ws)
            .poll_close(cx)
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e))
    }
}
