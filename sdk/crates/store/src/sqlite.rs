//! SQLite-backed [`MessageStore`].

use super::{
    Conversation, Direction, Error, InsertResult, MessageState, MessageStore, NewMessage, Result,
    StoredMessage,
};
use futures_util::future::BoxFuture;
use rusqlite::{Connection, params};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SELECT: &str = "SELECT id, client_message_id, direction, conversation_id, from_uid, to_uid, mid, seq, message_type, content, send_at, state FROM messages";

const COLUMNS: &str = "m.id, m.client_message_id, m.direction, m.conversation_id, m.from_uid, m.to_uid, m.mid, m.seq, m.message_type, m.content, m.send_at, m.state";

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_message_id TEXT,
    direction INTEGER NOT NULL,
    conversation_id TEXT NOT NULL,
    from_uid TEXT NOT NULL,
    to_uid TEXT NOT NULL,
    mid INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL DEFAULT 0,
    message_type INTEGER NOT NULL,
    content TEXT NOT NULL,
    send_at INTEGER NOT NULL,
    state INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS messages_incoming_dedup
    ON messages(from_uid, client_message_id)
    WHERE direction = 1 AND client_message_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS messages_outgoing_id
    ON messages(client_message_id)
    WHERE direction = 2;
CREATE INDEX IF NOT EXISTS messages_conversation
    ON messages(conversation_id, id);
";

/// Stores messages in a SQLite database file.
///
/// Each call runs on a Tokio blocking thread, so a Tokio runtime must be
/// available. A single connection is shared and serialized.
#[derive(Clone, Debug)]
pub struct SqliteStore {
    connection: Arc<Mutex<Connection>>,
}

impl SqliteStore {
    /// Opens or creates the database at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::initialize(Connection::open(path).map_err(sql)?)
    }

    /// Opens a private in-memory database, mainly for tests.
    pub fn open_in_memory() -> Result<Self> {
        Self::initialize(Connection::open_in_memory().map_err(sql)?)
    }

    fn initialize(connection: Connection) -> Result<Self> {
        connection
            .execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")
            .map_err(sql)?;
        connection.execute_batch(SCHEMA).map_err(sql)?;
        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(sql)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    fn run<T, F>(&self, operation: F) -> BoxFuture<'_, Result<T>>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        let connection = Arc::clone(&self.connection);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut connection = connection.lock().unwrap_or_else(|error| error.into_inner());
                operation(&mut connection)
            })
            .await
            .map_err(|error| Error(format!("storage task failed: {error}")))?
        })
    }
}

impl MessageStore for SqliteStore {
    fn insert_incoming(&self, message: NewMessage) -> BoxFuture<'_, Result<InsertResult>> {
        self.run(move |connection| {
            super::validate(&message)?;
            let inserted = connection
                .execute(
                    "INSERT INTO messages (client_message_id, direction, conversation_id, from_uid,
                        to_uid, mid, seq, message_type, content, send_at, state)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                     ON CONFLICT DO NOTHING",
                    params![
                        nullable_id(&message),
                        message.direction.code(),
                        message.conversation_id,
                        message.from,
                        message.to,
                        message.mid,
                        message.seq,
                        message.message_type,
                        message.content,
                        message.send_at,
                        message.state.code(),
                    ],
                )
                .map_err(sql)?;
            if inserted == 0 {
                return Ok(InsertResult::Duplicate);
            }
            Ok(InsertResult::Inserted(connection.last_insert_rowid()))
        })
    }

    fn insert_outgoing(&self, message: NewMessage) -> BoxFuture<'_, Result<i64>> {
        self.run(move |connection| {
            super::validate(&message)?;
            let id = message.client_message_id.clone().unwrap_or_default();
            connection
                .execute(
                    "INSERT INTO messages (client_message_id, direction, conversation_id, from_uid,
                        to_uid, mid, seq, message_type, content, send_at, state)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                     ON CONFLICT(client_message_id) WHERE direction = 2 DO UPDATE SET
                        conversation_id = excluded.conversation_id,
                        to_uid = excluded.to_uid,
                        mid = excluded.mid,
                        message_type = excluded.message_type,
                        content = excluded.content,
                        send_at = excluded.send_at,
                        state = excluded.state",
                    params![
                        id,
                        message.direction.code(),
                        message.conversation_id,
                        message.from,
                        message.to,
                        message.mid,
                        message.seq,
                        message.message_type,
                        message.content,
                        message.send_at,
                        message.state.code(),
                    ],
                )
                .map_err(sql)?;
            let row_id = connection
                .query_row(
                    "SELECT id FROM messages WHERE direction = 2 AND client_message_id = ?1",
                    params![id],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(sql)?;
            Ok(row_id)
        })
    }

    fn set_state(
        &self,
        client_message_id: &str,
        state: MessageState,
        mid: i64,
    ) -> BoxFuture<'_, Result<()>> {
        let client_message_id = client_message_id.to_owned();
        self.run(move |connection| {
            let updated = if mid == 0 {
                connection
                    .execute(
                        "UPDATE messages SET state = ?1 WHERE direction = 2 AND client_message_id = ?2",
                        params![state.code(), client_message_id],
                    )
                    .map_err(sql)?
            } else {
                connection
                    .execute(
                        "UPDATE messages SET state = ?1, mid = ?2
                         WHERE direction = 2 AND client_message_id = ?3",
                        params![state.code(), mid, client_message_id],
                    )
                    .map_err(sql)?
            };
            if updated == 0 {
                return Err(Error(format!("unknown outgoing message {client_message_id}")));
            }
            Ok(())
        })
    }

    fn fail_interrupted(&self) -> BoxFuture<'_, Result<Vec<StoredMessage>>> {
        self.run(move |connection| {
            let transaction = connection.unchecked_transaction().map_err(sql)?;
            let mut interrupted = query(
                &transaction,
                &format!("{SELECT} WHERE direction = 2 AND state IN (?1, ?2) ORDER BY id"),
                params![MessageState::Queued.code(), MessageState::Sending.code()],
            )?;
            transaction
                .execute(
                    "UPDATE messages SET state = ?1 WHERE direction = 2 AND state IN (?2, ?3)",
                    params![
                        MessageState::Failed.code(),
                        MessageState::Queued.code(),
                        MessageState::Sending.code()
                    ],
                )
                .map_err(sql)?;
            transaction.commit().map_err(sql)?;
            // The rows were read before the update.
            for message in &mut interrupted {
                message.state = MessageState::Failed;
            }
            Ok(interrupted)
        })
    }

    fn message(&self, id: i64) -> BoxFuture<'_, Result<Option<StoredMessage>>> {
        self.run(move |connection| {
            let mut messages = query(connection, &format!("{SELECT} WHERE id = ?1"), params![id])?;
            Ok(messages.pop())
        })
    }

    fn messages(
        &self,
        conversation_id: &str,
        before_id: Option<i64>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<StoredMessage>>> {
        let conversation_id = conversation_id.to_owned();
        self.run(move |connection| {
            // Ascending order for the caller; the newest rows are selected first.
            let mut messages = query(
                connection,
                &format!("{SELECT} WHERE conversation_id = ?1 AND (?2 IS NULL OR id < ?2) ORDER BY id DESC LIMIT ?3"),
                params![conversation_id, before_id, limit as i64],
            )?;
            messages.reverse();
            Ok(messages)
        })
    }

    fn conversations(&self) -> BoxFuture<'_, Result<Vec<Conversation>>> {
        self.run(move |connection| {
            let mut statement = connection
                .prepare(&format!(
                    "SELECT {COLUMNS} FROM messages m
                     JOIN (SELECT conversation_id, MAX(id) AS id FROM messages GROUP BY conversation_id) newest
                       ON newest.id = m.id
                     ORDER BY m.id DESC"
                ))
                .map_err(sql)?;
            let mut rows = statement.query([]).map_err(sql)?;
            let mut conversations = Vec::new();
            while let Some(row) = rows.next().map_err(sql)? {
                let last_message = StoredMessage::from_row(row).map_err(sql)?;
                conversations.push(Conversation {
                    conversation_id: last_message.conversation_id.clone(),
                    last_message,
                });
            }
            Ok(conversations)
        })
    }
}

fn nullable_id(message: &NewMessage) -> Option<&str> {
    message
        .client_message_id
        .as_deref()
        .filter(|id| !id.is_empty())
}

fn query(
    connection: &Connection,
    sql_text: &str,
    parameters: impl rusqlite::Params,
) -> Result<Vec<StoredMessage>> {
    let mut statement = connection.prepare(sql_text).map_err(sql)?;
    let rows = statement
        .query_map(parameters, StoredMessage::from_row)
        .map_err(sql)?;
    let mut messages = Vec::new();
    for row in rows {
        messages.push(row.map_err(sql)?);
    }
    Ok(messages)
}

impl StoredMessage {
    /// Reads a message whose columns are in the order of [`SELECT`].
    pub(crate) fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let unknown = |column: usize, what: &str| {
            rusqlite::Error::FromSqlConversionFailure(
                column,
                rusqlite::types::Type::Integer,
                Box::new(Error(format!("unknown {what}"))),
            )
        };
        let direction =
            Direction::from_code(row.get::<_, i64>(2)?).ok_or_else(|| unknown(2, "direction"))?;
        let state = MessageState::from_code(row.get::<_, i64>(11)?)
            .ok_or_else(|| unknown(11, "message state"))?;
        Ok(Self {
            id: row.get(0)?,
            client_message_id: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
            direction,
            conversation_id: row.get(3)?,
            from: row.get(4)?,
            to: row.get(5)?,
            mid: row.get(6)?,
            seq: row.get(7)?,
            message_type: row.get(8)?,
            content: row.get(9)?,
            send_at: row.get(10)?,
            state,
        })
    }
}

fn sql(error: rusqlite::Error) -> Error {
    Error(error.to_string())
}
