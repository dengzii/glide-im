//! Glide IM cross-platform client SDK.
//!
//! The crate provides an asynchronous Rust client and a blocking C ABI. Its wire
//! protocol matches `docs/服务接口文档.md` in the parent repository.

pub mod client;
pub mod error;
mod ffi;
pub mod protocol;

pub use client::{
    ClientConfig, ConnectionClosed, Event, GlideClient, OutgoingMessage, ProtocolError, ServerError,
};
pub use error::{Error, Result};
