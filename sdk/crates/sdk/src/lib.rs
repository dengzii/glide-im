//! Glide IM client SDK for Rust.
//!
//! This crate is the full client. It combines the connection core
//! (`glide-im-core`) with optional automatic reconnection (`glide-im-connection`,
//! feature `reconnect`) and local message storage (`glide-im-store`), and adds
//! the behaviour a messaging application needs on top of a connection:
//!
//! - a lossless inbound stream that is persisted and de-duplicated before it is
//!   broadcast to subscribers,
//! - automatic acknowledgement of received direct messages,
//! - delivery state for outgoing messages, with bounded automatic resend of
//!   direct messages whose outcome is unknown,
//! - local history and conversation queries when a store is configured.
//!
//! ```no_run
//! use glide_sdk::{ClientConfig, GlideClient};
//!
//! # async fn run() -> glide_sdk::Result<()> {
//! let mut config = ClientConfig::new("wss://im.example.com/ws", "credential");
//! config = config
//!     .with_store(std::sync::Arc::new(glide_sdk::store::MemoryStore::new()))
//!     .with_auto_acknowledge(true);
//! let client = GlideClient::connect(config).await?;
//! let mut events = client.subscribe();
//! while let Some(event) = client.next_event().await {
//!     println!("{event:?}");
//! }
//! # Ok(()) }
//! ```
//!
//! Credentials and tickets are always issued by the business backend. The SDK
//! never generates them and never stores them.

pub use glide_im_core::protocol;
pub use glide_im_core::{
    ConnectionClosed, Error, Event, OutgoingMessage, ProtocolError, Result, ServerError,
};
pub use glide_im_store::{self as store, MessageStore};

#[cfg(feature = "reconnect")]
pub use glide_im_connection::{
    self as connection, ConnectionState, CredentialProvider, ReconnectPolicy,
};

mod client;

pub use client::{ClientConfig, GlideClient};
