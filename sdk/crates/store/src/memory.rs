use super::lock;
use super::{
    Conversation, Direction, Error, InsertResult, MessageState, MessageStore, NewMessage, Result,
    Shared, StoredMessage,
};
use futures_util::future::BoxFuture;

/// Keeps messages in process memory. Nothing survives a restart.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore {
    state: Shared<State>,
}

#[derive(Debug, Default)]
struct State {
    messages: Vec<StoredMessage>,
    next_id: i64,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn snapshot(&self) -> Vec<StoredMessage> {
        lock(&self.state).messages.clone()
    }
}

impl MessageStore for MemoryStore {
    fn insert_incoming(&self, message: NewMessage) -> BoxFuture<'_, Result<InsertResult>> {
        Box::pin(async move {
            super::validate(&message)?;
            let mut state = lock(&self.state);
            let duplicate = message
                .client_message_id
                .as_deref()
                .filter(|id| !id.is_empty())
                .is_some_and(|id| {
                    state.messages.iter().any(|stored| {
                        stored.direction == Direction::Incoming
                            && stored.from == message.from
                            && stored.client_message_id == id
                    })
                });
            if duplicate {
                return Ok(InsertResult::Duplicate);
            }
            Ok(InsertResult::Inserted(push(&mut state, message)))
        })
    }

    fn insert_outgoing(&self, message: NewMessage) -> BoxFuture<'_, Result<i64>> {
        Box::pin(async move {
            super::validate(&message)?;
            let mut state = lock(&self.state);
            let id = message.client_message_id.clone().unwrap_or_default();
            if let Some(existing) = state.messages.iter_mut().find(|stored| {
                stored.direction == Direction::Outgoing && stored.client_message_id == id
            }) {
                *existing = StoredMessage {
                    id: existing.id,
                    ..into_stored(0, message)
                };
                return Ok(existing.id);
            }
            Ok(push(&mut state, message))
        })
    }

    fn set_state(
        &self,
        client_message_id: &str,
        state: MessageState,
        mid: i64,
    ) -> BoxFuture<'_, Result<()>> {
        let client_message_id = client_message_id.to_owned();
        Box::pin(async move {
            let mut guard = lock(&self.state);
            let Some(message) = guard.messages.iter_mut().find(|stored| {
                stored.direction == Direction::Outgoing
                    && stored.client_message_id == client_message_id
            }) else {
                return Err(Error(format!(
                    "unknown outgoing message {client_message_id}"
                )));
            };
            message.state = state;
            if mid != 0 {
                message.mid = mid;
            }
            Ok(())
        })
    }

    fn fail_interrupted(&self) -> BoxFuture<'_, Result<Vec<StoredMessage>>> {
        Box::pin(async move {
            let mut interrupted = Vec::new();
            for message in lock(&self.state).messages.iter_mut() {
                if matches!(message.state, MessageState::Queued | MessageState::Sending) {
                    message.state = MessageState::Failed;
                    interrupted.push(message.clone());
                }
            }
            Ok(interrupted)
        })
    }

    fn message(&self, id: i64) -> BoxFuture<'_, Result<Option<StoredMessage>>> {
        Box::pin(async move { Ok(self.snapshot().into_iter().find(|message| message.id == id)) })
    }

    fn messages(
        &self,
        conversation_id: &str,
        before_id: Option<i64>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<StoredMessage>>> {
        let conversation_id = conversation_id.to_owned();
        Box::pin(async move {
            let mut messages: Vec<StoredMessage> = self
                .snapshot()
                .into_iter()
                .filter(|message| {
                    message.conversation_id == conversation_id
                        && before_id.is_none_or(|before| message.id < before)
                })
                .collect();
            let start = messages.len().saturating_sub(limit);
            Ok(messages.split_off(start))
        })
    }

    fn conversations(&self) -> BoxFuture<'_, Result<Vec<Conversation>>> {
        Box::pin(async move {
            // Messages are stored in ascending identifier order, so the last
            // message seen for a conversation is its newest.
            let mut conversations: Vec<Conversation> = Vec::new();
            for message in self.snapshot() {
                match conversations
                    .iter_mut()
                    .find(|conversation| conversation.conversation_id == message.conversation_id)
                {
                    Some(conversation) => conversation.last_message = message,
                    None => conversations.push(Conversation {
                        conversation_id: message.conversation_id.clone(),
                        last_message: message,
                    }),
                }
            }
            // Newest conversation first.
            conversations
                .sort_by_key(|conversation| std::cmp::Reverse(conversation.last_message.id));
            Ok(conversations)
        })
    }
}

fn push(state: &mut State, message: NewMessage) -> i64 {
    state.next_id += 1;
    let id = state.next_id;
    state.messages.push(into_stored(id, message));
    id
}

fn into_stored(id: i64, message: NewMessage) -> StoredMessage {
    StoredMessage {
        id,
        client_message_id: message.client_message_id.unwrap_or_default(),
        direction: message.direction,
        conversation_id: message.conversation_id,
        from: message.from,
        to: message.to,
        mid: message.mid,
        seq: message.seq,
        message_type: message.message_type,
        content: message.content,
        send_at: message.send_at,
        state: message.state,
    }
}
