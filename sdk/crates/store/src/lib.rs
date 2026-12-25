//! Local message storage for Glide IM clients.
//!
//! [`MessageStore`] is the contract the full client (`glide-im-sdk`) uses for
//! persistence and de-duplication. Implement it to use your own database.
//! [`MemoryStore`] keeps messages for the lifetime of the process, and the
//! `sqlite` feature adds [`sqlite::SqliteStore`].
//!
//! The store only holds direct messages and their delivery state. Login
//! credentials and message tickets are never stored.

use futures_util::future::BoxFuture;
use serde::Serialize;
use std::sync::{Arc, Mutex};
use thiserror::Error;

#[cfg(feature = "sqlite")]
pub mod sqlite;

mod memory;

pub use memory::MemoryStore;

#[derive(Debug, Error)]
#[error("storage error: {0}")]
pub struct Error(pub String);

impl Error {
    /// Whether the error reports that no stored message matched, which is
    /// expected for messages sent without a store.
    pub fn is_unknown_message(&self) -> bool {
        self.0.starts_with("unknown outgoing message")
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Which side of the conversation sent a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Incoming,
    Outgoing,
}

#[cfg(feature = "sqlite")]
impl Direction {
    fn code(self) -> i64 {
        match self {
            Self::Incoming => 1,
            Self::Outgoing => 2,
        }
    }

    fn from_code(code: i64) -> Option<Self> {
        match code {
            1 => Some(Self::Incoming),
            2 => Some(Self::Outgoing),
            _ => None,
        }
    }
}

/// Delivery state of a stored message.
///
/// Incoming messages are [`MessageState::Received`]. Outgoing messages move
/// from [`MessageState::Queued`] towards [`MessageState::Delivered`], or end in
/// [`MessageState::Failed`]. `Delivered` means the peer confirmed receipt; it
/// is not a read receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageState {
    Queued,
    Sending,
    Sent,
    Delivered,
    Failed,
    Received,
}

#[cfg(feature = "sqlite")]
impl MessageState {
    fn code(self) -> i64 {
        match self {
            Self::Queued => 1,
            Self::Sending => 2,
            Self::Sent => 3,
            Self::Delivered => 4,
            Self::Failed => 5,
            Self::Received => 6,
        }
    }

    fn from_code(code: i64) -> Option<Self> {
        match code {
            1 => Some(Self::Queued),
            2 => Some(Self::Sending),
            3 => Some(Self::Sent),
            4 => Some(Self::Delivered),
            5 => Some(Self::Failed),
            6 => Some(Self::Received),
            _ => None,
        }
    }
}

/// A message about to be stored.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NewMessage {
    /// The sender's `cliMid`. Incoming messages without one are stored but
    /// cannot be de-duplicated.
    pub client_message_id: Option<String>,
    pub direction: Direction,
    /// Peer for direct messages.
    pub conversation_id: String,
    pub from: String,
    pub to: String,
    pub mid: i64,
    pub seq: i64,
    pub message_type: i32,
    pub content: String,
    pub send_at: i64,
    pub state: MessageState,
}

/// A stored message.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StoredMessage {
    /// Store-local identifier, stable for the lifetime of the store.
    pub id: i64,
    /// Empty for incoming messages that carried no `cliMid`.
    pub client_message_id: String,
    pub direction: Direction,
    pub conversation_id: String,
    /// Empty for outgoing messages: the client does not know its own user ID.
    pub from: String,
    pub to: String,
    pub mid: i64,
    pub seq: i64,
    pub message_type: i32,
    pub content: String,
    pub send_at: i64,
    pub state: MessageState,
}

/// Outcome of storing an incoming message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InsertResult {
    /// The message was new; the value is its store-local ID.
    Inserted(i64),
    /// A message with the same sender and `cliMid` was already stored.
    Duplicate,
}

/// The newest message of a conversation.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Conversation {
    pub conversation_id: String,
    pub last_message: StoredMessage,
}

/// Local persistence for direct messages.
///
/// All methods may be called concurrently. De-duplication of incoming messages
/// is keyed on the pair of sender and `cliMid`.
pub trait MessageStore: Send + Sync + 'static {
    /// Stores a received message, or reports it as a duplicate.
    fn insert_incoming(&self, message: NewMessage) -> BoxFuture<'_, Result<InsertResult>>;

    /// Stores an outgoing message, or replaces the one with the same
    /// `client_message_id`. Returns its store-local ID.
    fn insert_outgoing(&self, message: NewMessage) -> BoxFuture<'_, Result<i64>>;

    /// Updates the state, and the server message ID when `mid` is non-zero, of
    /// the outgoing message with the given `client_message_id`.
    fn set_state(
        &self,
        client_message_id: &str,
        state: MessageState,
        mid: i64,
    ) -> BoxFuture<'_, Result<()>>;

    /// Marks outgoing messages that were queued or in flight when the process
    /// stopped as [`MessageState::Failed`], because their outcome is unknown.
    /// Returns them.
    fn fail_interrupted(&self) -> BoxFuture<'_, Result<Vec<StoredMessage>>>;

    fn message(&self, id: i64) -> BoxFuture<'_, Result<Option<StoredMessage>>>;

    /// Returns up to `limit` messages of a conversation in ascending order,
    /// ending just before `before_id`. Pass `None` to start at the newest.
    fn messages(
        &self,
        conversation_id: &str,
        before_id: Option<i64>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<StoredMessage>>>;

    /// Returns conversations ordered by their newest message.
    fn conversations(&self) -> BoxFuture<'_, Result<Vec<Conversation>>>;
}

fn validate(message: &NewMessage) -> Result<()> {
    if message.conversation_id.is_empty() {
        return Err(Error("conversation_id is empty".into()));
    }
    match message.direction {
        Direction::Outgoing
            if message
                .client_message_id
                .as_deref()
                .unwrap_or_default()
                .is_empty() =>
        {
            return Err(Error(
                "an outgoing message requires client_message_id".into(),
            ));
        }
        _ => {}
    }
    Ok(())
}

/// Shared state for implementations that keep everything in memory behind a
/// standard mutex.
pub(crate) type Shared<T> = Arc<Mutex<T>>;

pub(crate) fn lock<T>(state: &Shared<T>) -> std::sync::MutexGuard<'_, T> {
    state.lock().unwrap_or_else(|error| error.into_inner())
}
