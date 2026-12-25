use glide_im_store::{
    Conversation, Direction, InsertResult, MemoryStore, MessageState, MessageStore, NewMessage,
};
use std::sync::Arc;

fn outgoing(id: &str, to: &str, state: MessageState) -> NewMessage {
    NewMessage {
        client_message_id: Some(id.to_owned()),
        direction: Direction::Outgoing,
        conversation_id: to.to_owned(),
        from: String::new(),
        to: to.to_owned(),
        mid: 0,
        seq: 0,
        message_type: 1,
        content: format!("outgoing {id}"),
        send_at: 1,
        state,
    }
}

fn incoming(from: &str, id: Option<&str>, content: &str) -> NewMessage {
    NewMessage {
        client_message_id: id.map(str::to_owned),
        direction: Direction::Incoming,
        conversation_id: from.to_owned(),
        from: from.to_owned(),
        to: "10001".to_owned(),
        mid: 0,
        seq: 0,
        message_type: 1,
        content: content.to_owned(),
        send_at: 1,
        state: MessageState::Received,
    }
}

/// Runs the same checks against any store implementation.
async fn exercise(store: Arc<dyn MessageStore>) {
    // Outgoing messages are keyed by their client message ID.
    let sent_id = store
        .insert_outgoing(outgoing("out-1", "10002", MessageState::Queued))
        .await
        .expect("insert outgoing");
    let replaced = store
        .insert_outgoing(outgoing("out-1", "10002", MessageState::Sending))
        .await
        .expect("replace outgoing");
    assert_eq!(sent_id, replaced, "the same message is updated in place");
    assert!(
        store
            .insert_outgoing(NewMessage {
                client_message_id: None,
                ..outgoing("ignored", "10002", MessageState::Queued)
            })
            .await
            .is_err()
    );

    // Incoming messages are de-duplicated by sender and client message ID.
    // Row identifiers are stable but not necessarily contiguous.
    let first_incoming = match store
        .insert_incoming(incoming("10002", Some("in-1"), "hello"))
        .await
        .expect("insert incoming")
    {
        InsertResult::Inserted(id) => id,
        InsertResult::Duplicate => panic!("the first copy is new"),
    };
    assert_ne!(first_incoming, sent_id);
    assert_eq!(
        store
            .message(first_incoming)
            .await
            .expect("message")
            .expect("stored")
            .content,
        "hello"
    );
    assert_eq!(
        store
            .insert_incoming(incoming("10002", Some("in-1"), "hello"))
            .await
            .expect("duplicate"),
        InsertResult::Duplicate
    );
    // A different sender with the same client message ID is another message,
    // and so is each message without one.
    assert!(matches!(
        store
            .insert_incoming(incoming("10003", Some("in-1"), "hello"))
            .await
            .expect("other sender"),
        InsertResult::Inserted(_)
    ));
    for _ in 0..2 {
        assert!(matches!(
            store
                .insert_incoming(incoming("10003", None, "no id"))
                .await
                .expect("without id"),
            InsertResult::Inserted(_)
        ));
    }

    // Delivery state.
    store
        .set_state("out-1", MessageState::Delivered, 55)
        .await
        .expect("set state");
    let delivered = store
        .message(sent_id)
        .await
        .expect("message")
        .expect("stored");
    assert_eq!(delivered.state, MessageState::Delivered);
    assert_eq!(delivered.mid, 55);
    assert_eq!(delivered.client_message_id, "out-1");
    assert!(store.message(999_999).await.expect("message").is_none());
    assert!(
        store
            .set_state("missing", MessageState::Sent, 1)
            .await
            .expect_err("unknown message")
            .is_unknown_message()
    );

    // Messages interrupted by a restart fail, because their outcome is unknown.
    store
        .insert_outgoing(outgoing("out-2", "10002", MessageState::Queued))
        .await
        .expect("insert queued");
    store
        .insert_outgoing(outgoing("out-3", "10002", MessageState::Sending))
        .await
        .expect("insert sending");
    store
        .insert_outgoing(outgoing("out-4", "10002", MessageState::Sent))
        .await
        .expect("insert sent");
    let mut interrupted = store.fail_interrupted().await.expect("fail interrupted");
    interrupted.sort_by_key(|message| message.client_message_id.clone());
    let states: Vec<(&str, MessageState)> = interrupted
        .iter()
        .map(|message| (message.client_message_id.as_str(), message.state))
        .collect();
    assert_eq!(
        states,
        vec![
            ("out-2", MessageState::Failed),
            ("out-3", MessageState::Failed)
        ]
    );
    assert!(
        store
            .fail_interrupted()
            .await
            .expect("second run")
            .is_empty()
    );

    // History, newest last.
    for content in ["first", "second", "third"] {
        store
            .insert_incoming(incoming("10009", None, content))
            .await
            .expect("insert history");
    }
    let newest: Vec<String> = store
        .messages("10009", None, 2)
        .await
        .expect("newest two")
        .into_iter()
        .map(|message| message.content)
        .collect();
    assert_eq!(newest, vec!["second", "third"]);
    let all = store.messages("10009", None, 10).await.expect("all");
    assert_eq!(all.len(), 3);
    let before_second: Vec<String> = store
        .messages("10009", Some(all[1].id), 10)
        .await
        .expect("before the second message")
        .into_iter()
        .map(|message| message.content)
        .collect();
    assert_eq!(before_second, vec!["first"]);

    // Conversations, newest first. The last message of 10002 was stored after
    // those of 10003.
    let conversations: Vec<(String, String)> = store
        .conversations()
        .await
        .expect("conversations")
        .into_iter()
        .map(
            |Conversation {
                 conversation_id,
                 last_message,
             }| { (conversation_id, last_message.content) },
        )
        .collect();
    assert_eq!(
        conversations,
        vec![
            ("10009".to_owned(), "third".to_owned()),
            ("10002".to_owned(), "outgoing out-4".to_owned()),
            ("10003".to_owned(), "no id".to_owned()),
        ]
    );
}

#[tokio::test]
async fn memory_store_round_trip() {
    exercise(Arc::new(MemoryStore::new())).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_store_round_trip_and_reopen() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "glide-im-store-test-{}-{unique}.sqlite",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);

    exercise(Arc::new(
        glide_im_store::sqlite::SqliteStore::open(&path).expect("open store"),
    ))
    .await;

    // A new connection to the same file sees the stored messages.
    let reopened =
        Arc::new(glide_im_store::sqlite::SqliteStore::open(&path).expect("reopen store"));
    let messages = reopened
        .messages("10009", None, 10)
        .await
        .expect("history after reopen");
    assert_eq!(messages.len(), 3);
    assert_eq!(
        reopened
            .insert_incoming(incoming("10002", Some("in-1"), "hello"))
            .await
            .expect("duplicate after reopen"),
        InsertResult::Duplicate
    );

    glide_im_store::sqlite::SqliteStore::open_in_memory().expect("in-memory store");
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}
