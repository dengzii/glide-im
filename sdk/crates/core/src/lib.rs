//! Glide IM connection core.
//!
//! This crate owns a single authenticated WebSocket connection: transport,
//! server hello and authentication handshake, heartbeats, outbound sequencing,
//! request/ACK correlation and inbound event dispatch.
//!
//! It deliberately does not reconnect, renew credentials or persist messages.
//! Those live in the `glide-im-connection` and `glide-im-sdk` crates, which
//! depend on this one.

pub mod error;
pub mod transport;

#[cfg(feature = "ws")]
pub mod ws;

mod client;

pub use client::{
    ClientConfig, CloseCause, ConnectionClosed, Event, GlideClient, OutgoingMessage, ProtocolError,
    ServerError,
};
pub use error::{Error, Result};
pub use glide_im_proto as protocol;
pub use transport::{Connection, Frame, FrameReader, FrameWriter, Transport};
