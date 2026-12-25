//! Default WebSocket transport.

use futures_util::stream::SplitSink;
use futures_util::stream::SplitStream;
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::error::{Error, Result};
use crate::transport::{BoxFuture, Connection, Frame, FrameReader, FrameWriter, Transport};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// WebSocket transport backed by `tokio-tungstenite` with rustls.
#[derive(Clone, Copy, Debug, Default)]
pub struct WebSocketTransport;

impl Transport for WebSocketTransport {
    fn connect(&self, url: &str) -> BoxFuture<'static, Result<Connection>> {
        let url = url.to_owned();
        async move {
            let (socket, _) = connect_async(&url)
                .await
                .map_err(|error| Error::Connection(error.to_string()))?;
            let (writer, reader) = socket.split();
            let connection: Connection = (
                Box::new(WebSocketWriter(writer)),
                Box::new(WebSocketReader(reader)),
            );
            Ok(connection)
        }
        .boxed()
    }
}

struct WebSocketWriter(SplitSink<Socket, Message>);

impl FrameWriter for WebSocketWriter {
    fn send(&mut self, frame: Frame) -> BoxFuture<'_, Result<()>> {
        async move {
            let message = match frame {
                Frame::Text(text) => Message::Text(text.into()),
                Frame::Binary(bytes) => Message::Binary(bytes.into()),
            };
            self.0
                .send(message)
                .await
                .map_err(|error| Error::Connection(error.to_string()))
        }
        .boxed()
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        async move {
            let _ = self.0.send(Message::Close(None)).await;
        }
        .boxed()
    }
}

struct WebSocketReader(SplitStream<Socket>);

impl FrameReader for WebSocketReader {
    /// Control frames are consumed here. A close frame ends the stream.
    fn next_frame(&mut self) -> BoxFuture<'_, Result<Option<Frame>>> {
        async move {
            loop {
                match self.0.next().await {
                    Some(Ok(Message::Text(text))) => {
                        return Ok(Some(Frame::Text(text.to_string())));
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        return Ok(Some(Frame::Binary(bytes.to_vec())));
                    }
                    Some(Ok(Message::Close(_))) | None => return Ok(None),
                    Some(Ok(_)) => continue,
                    Some(Err(error)) => return Err(Error::Connection(error.to_string())),
                }
            }
        }
        .boxed()
    }
}
