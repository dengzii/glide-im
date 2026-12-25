use futures_util::FutureExt;
use std::future::Future;
use std::pin::Pin;

use crate::error::Result;

/// One WebSocket data frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    Text(String),
    Binary(Vec<u8>),
}

/// An owned, sendable future, used so that transport traits can be used as
/// trait objects.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// An established connection, split into its two halves.
pub type Connection = (Box<dyn FrameWriter>, Box<dyn FrameReader>);

/// Outbound half of an established connection.
pub trait FrameWriter: Send + Unpin {
    /// Sends one frame. Errors mean the connection is unusable.
    fn send(&mut self, frame: Frame) -> BoxFuture<'_, Result<()>>;

    /// Closes the connection gracefully. Failure is not reported.
    fn close(&mut self) -> BoxFuture<'_, ()>;
}

/// Inbound half of an established connection.
pub trait FrameReader: Send + Unpin {
    /// Receives the next data frame. `Ok(None)` means the peer closed the
    /// connection.
    fn next_frame(&mut self) -> BoxFuture<'_, Result<Option<Frame>>>;
}

/// Establishes a connection to `url` and splits it into a writer and a reader.
///
/// Implement this trait to supply your own transport, for example a platform
/// native socket or a different TLS stack. The default implementation is
/// [`crate::ws::WebSocketTransport`].
pub trait Transport: Send + Sync + 'static {
    fn connect(&self, url: &str) -> BoxFuture<'static, Result<Connection>>;
}

/// Blanket implementation so a plain async function can be used as a transport.
impl<F, Fut> Transport for F
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Connection>> + Send + 'static,
{
    fn connect(&self, url: &str) -> BoxFuture<'static, Result<Connection>> {
        self(url.to_owned()).boxed()
    }
}
