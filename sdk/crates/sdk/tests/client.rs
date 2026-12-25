use futures_util::{SinkExt, StreamExt};
use glide_sdk::protocol::{AckMessage, AckNotify, WireMessage, action};
use glide_sdk::store::{Direction, MemoryStore, MessageState};
use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

type Socket = WebSocketStream<tokio::net::TcpStream>;

/// Binds a loopback listener and returns it with its WebSocket URL.
async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("ws://{}", listener.local_addr().expect("address"));
    (listener, url)
}

/// Accepts one client, sends the server hello and answers its authentication
/// with success.
async fn authenticate(listener: &TcpListener) -> Socket {
    let (stream, _) = listener.accept().await.expect("accept");
    let mut socket = tokio_tungstenite::accept_async(stream)
        .await
        .expect("WebSocket handshake");
    send(
        &mut socket,
        &WireMessage::new(0, action::HELLO, Some(json!({"heartbeat_interval": 1}))),
    )
    .await;
    let auth = next_json(&mut socket).await;
    assert_eq!(auth.action, action::AUTHENTICATE);
    send(
        &mut socket,
        &WireMessage::new(auth.seq, action::NOTIFY_SUCCESS, None),
    )
    .await;
    socket
}

async fn send(socket: &mut Socket, message: &WireMessage) {
    socket
        .send(Message::Text(
            serde_json::to_string(message).expect("message JSON").into(),
        ))
        .await
        .expect("send JSON");
}

async fn next_json(socket: &mut Socket) -> WireMessage {
    loop {
        match socket.next().await.expect("socket ended").expect("frame") {
            Message::Text(text) => return serde_json::from_str(&text).expect("decode JSON"),
            Message::Binary(bytes) => {
                return serde_json::from_slice(&bytes).expect("decode JSON");
            }
            _ => continue,
        }
    }
}

/// Asserts that nothing but a heartbeat arrives: either the next frame is a
/// heartbeat, or the client has already closed the connection.
async fn expect_only_heartbeat(socket: &mut Socket) {
    match socket.next().await {
        None | Some(Ok(Message::Close(_))) => {}
        Some(Ok(Message::Text(text))) => {
            let message: WireMessage = serde_json::from_str(&text).expect("decode JSON");
            assert_eq!(message.action, action::HEARTBEAT, "unexpected frame {text}");
        }
        other => panic!("unexpected frame {other:?}"),
    }
}

fn incoming(id: &str, content: &str) -> serde_json::Value {
    json!({
        "cliMid": id, "mid": 124, "seq": 2, "from": "10002", "to": "10001",
        "type": 1, "content": content
    })
}

fn ack(id: &str, mid: i64) -> serde_json::Value {
    serde_json::to_value(AckMessage {
        client_message_id: id.to_owned(),
        mid,
        seq: 1,
        from: "10002".to_owned(),
    })
    .expect("ACK JSON")
}

/// Returns the next event of the wanted kind, skipping the others.
async fn next_event(
    events: &mut tokio::sync::broadcast::Receiver<Event>,
    wanted: fn(&Event) -> bool,
) -> Event {
    timeout(Duration::from_secs(5), async {
        loop {
            let event = events.recv().await.expect("event stream");
            if wanted(&event) {
                return event;
            }
        }
    })
    .await
    .expect("event was not emitted")
}

fn is_chat(event: &Event) -> bool {
    matches!(event, Event::Chat(_))
}

#[tokio::test]
async fn stores_and_acknowledges_incoming_messages_once() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let mut socket = authenticate(&listener).await;

        let outgoing = next_json(&mut socket).await;
        assert_eq!(outgoing.action, action::CHAT);
        send(
            &mut socket,
            &WireMessage::new(0, action::ACK_MESSAGE, Some(ack("client-1", 123))),
        )
        .await;

        // The service delivers the same message twice.
        send(
            &mut socket,
            &WireMessage::new(0, action::CHAT, Some(incoming("in-1", "hello"))),
        )
        .await;
        let confirmation = next_json(&mut socket).await;
        assert_eq!(confirmation.action, action::ACK_REQUEST);
        assert_eq!(confirmation.data.expect("ack data")["cli_mid"], "in-1");

        send(
            &mut socket,
            &WireMessage::new(0, action::CHAT, Some(incoming("in-1", "hello"))),
        )
        .await;
        send(
            &mut socket,
            &WireMessage::new(
                0,
                action::ACK_NOTIFY,
                Some(
                    serde_json::to_value(AckNotify {
                        client_message_id: "client-1".to_owned(),
                        mid: 123,
                        seq: 1,
                        from: "10002".to_owned(),
                    })
                    .expect("notify JSON"),
                ),
            ),
        )
        .await;
        // The duplicate is not acknowledged again.
        expect_only_heartbeat(&mut socket).await;
    });

    let config = ClientConfig::new(url, "credential").with_store(Arc::new(MemoryStore::new()));
    let client = GlideClient::connect(config).await.expect("connect");
    let mut events = client.subscribe();

    let ack = client
        .send_chat(
            "10002",
            "a".repeat(40),
            OutgoingMessage::with_id("client-1", 1, "hello"),
        )
        .await
        .expect("send chat");
    assert_eq!(ack.mid, 123);

    let Event::Chat(chat) = next_event(&mut events, is_chat).await else {
        unreachable!("a chat event");
    };
    assert_eq!(chat.content, "hello");
    next_event(&mut events, |event| matches!(event, Event::Delivered(_))).await;

    // The stored state is updated after the event is emitted.
    let store = Arc::clone(client.store().expect("store"));
    let delivered = timeout(Duration::from_secs(5), async {
        loop {
            let message = store
                .message(1)
                .await
                .expect("message")
                .expect("stored outgoing");
            if message.state == MessageState::Delivered {
                return message;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("outgoing message is marked delivered");
    assert_eq!(delivered.mid, 123);

    let history: Vec<(Direction, String, MessageState)> = client
        .messages("10002", None, 10)
        .await
        .expect("history")
        .into_iter()
        .map(|message| (message.direction, message.content.clone(), message.state))
        .collect();
    assert_eq!(
        history,
        vec![
            (
                Direction::Outgoing,
                "hello".to_owned(),
                MessageState::Delivered
            ),
            (
                Direction::Incoming,
                "hello".to_owned(),
                MessageState::Received
            ),
        ],
    );
    let conversations = client.conversations().await.expect("conversations");
    assert_eq!(conversations.len(), 1);
    assert_eq!(conversations[0].conversation_id, "10002");

    client.disconnect();
    client.wait_closed().await;
}

#[tokio::test]
async fn resends_a_direct_message_whose_outcome_is_unknown() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let mut socket = authenticate(&listener).await;
        let first = next_json(&mut socket).await;
        assert_eq!(first.action, action::CHAT);
        // No ACK for the first attempt.
        let resend = next_json(&mut socket).await;
        assert_eq!(resend.action, action::CHAT_RESEND);
        let chat: glide_sdk::protocol::ChatMessage = resend.decode_data().expect("chat");
        assert_eq!(chat.client_message_id, "client-1");
        send(
            &mut socket,
            &WireMessage::new(0, action::ACK_MESSAGE, Some(ack("client-1", 5))),
        )
        .await;
    });

    let mut config = ClientConfig::new(url, "credential");
    config.request_timeout = Duration::from_millis(200);
    let client = GlideClient::connect(config).await.expect("connect");
    let ack = client
        .send_chat(
            "10002",
            "a".repeat(40),
            OutgoingMessage::with_id("client-1", 1, "hello"),
        )
        .await
        .expect("the resent message is acknowledged");
    assert_eq!(ack.mid, 5);
    client.disconnect();
    client.wait_closed().await;
}

#[tokio::test]
async fn sends_a_group_message_only_once() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let mut socket = authenticate(&listener).await;
        let group = next_json(&mut socket).await;
        assert_eq!(group.action, action::GROUP);
        expect_only_heartbeat(&mut socket).await;
    });

    let mut config = ClientConfig::new(url, "credential")
        .with_store(Arc::new(MemoryStore::new()))
        .with_auto_acknowledge(false);
    config.request_timeout = Duration::from_millis(200);
    let client = GlideClient::connect(config).await.expect("connect");
    let error = client
        .send_group(
            "channel-1",
            "a".repeat(40),
            OutgoingMessage::with_id("group-1", 1, "hello"),
        )
        .await
        .expect_err("the single attempt times out");
    assert!(matches!(error, glide_sdk::Error::Timeout(_)));
    let stored = client
        .store()
        .expect("store")
        .message(1)
        .await
        .expect("message")
        .expect("stored group message");
    assert_eq!(stored.state, MessageState::Failed);
    client.disconnect();
    client.wait_closed().await;
}

#[tokio::test]
async fn does_not_acknowledge_or_send_when_storage_fails() {
    /// A store that rejects every write.
    struct BrokenStore;
    impl glide_im_store::MessageStore for BrokenStore {
        fn insert_incoming(
            &self,
            _message: glide_im_store::NewMessage,
        ) -> futures_util::future::BoxFuture<'_, glide_im_store::Result<glide_im_store::InsertResult>>
        {
            Box::pin(async { Err(glide_im_store::Error("disk full".into())) })
        }
        fn insert_outgoing(
            &self,
            _message: glide_im_store::NewMessage,
        ) -> futures_util::future::BoxFuture<'_, glide_im_store::Result<i64>> {
            Box::pin(async { Err(glide_im_store::Error("disk full".into())) })
        }
        fn set_state(
            &self,
            _client_message_id: &str,
            _state: glide_im_store::MessageState,
            _mid: i64,
        ) -> futures_util::future::BoxFuture<'_, glide_im_store::Result<()>> {
            Box::pin(async { Err(glide_im_store::Error("disk full".into())) })
        }
        fn fail_interrupted(
            &self,
        ) -> futures_util::future::BoxFuture<
            '_,
            glide_im_store::Result<Vec<glide_im_store::StoredMessage>>,
        > {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn message(
            &self,
            _id: i64,
        ) -> futures_util::future::BoxFuture<
            '_,
            glide_im_store::Result<Option<glide_im_store::StoredMessage>>,
        > {
            Box::pin(async { Ok(None) })
        }
        fn messages(
            &self,
            _conversation_id: &str,
            _before_id: Option<i64>,
            _limit: usize,
        ) -> futures_util::future::BoxFuture<
            '_,
            glide_im_store::Result<Vec<glide_im_store::StoredMessage>>,
        > {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn conversations(
            &self,
        ) -> futures_util::future::BoxFuture<
            '_,
            glide_im_store::Result<Vec<glide_im_store::Conversation>>,
        > {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let mut socket = authenticate(&listener).await;
        send(
            &mut socket,
            &WireMessage::new(0, action::CHAT, Some(incoming("in-1", "hello"))),
        )
        .await;
        // Nothing is acknowledged and nothing is sent.
        expect_only_heartbeat(&mut socket).await;
    });

    let client = GlideClient::connect(
        ClientConfig::new(url, "credential").with_store(Arc::new(BrokenStore)),
    )
    .await
    .expect("connect");
    let mut events = client.subscribe();
    // The storage failure is reported before the message itself is emitted.
    let reported = next_event(&mut events, |event| {
        matches!(event, Event::ProtocolError(_))
    })
    .await;
    let Event::ProtocolError(error) = reported else {
        unreachable!("a protocol error event");
    };
    assert!(error.message.contains("disk full"), "{}", error.message);
    next_event(&mut events, is_chat).await;
    assert!(matches!(
        client
            .send_chat("10002", "a".repeat(40), OutgoingMessage::new(1, "x"))
            .await,
        Err(glide_sdk::Error::Storage(_))
    ));
    client.disconnect();
    client.wait_closed().await;
}

#[tokio::test]
async fn a_fixed_credential_keeps_a_single_connection() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let mut socket = authenticate(&listener).await;
        expect_only_heartbeat(&mut socket).await;
    });

    let client = GlideClient::connect(ClientConfig::new(url, "credential"))
        .await
        .expect("connect");
    #[cfg(feature = "reconnect")]
    assert_eq!(client.connection_state(), None, "no reconnecting manager");
    assert!(client.server_hello().is_some());
    assert!(
        client
            .messages("10002", None, 10)
            .await
            .is_err_and(|error| matches!(error, glide_sdk::Error::InvalidArgument(_)))
    );
    client.disconnect();
    client.wait_closed().await;
    assert!(!client.is_connected());
    assert!(matches!(
        client
            .send_chat("10002", "a".repeat(40), OutgoingMessage::new(1, "x"))
            .await,
        Err(glide_sdk::Error::ConnectionClosed)
    ));
}

#[cfg(feature = "reconnect")]
#[tokio::test]
async fn reconnects_and_delivers_messages_sent_while_offline() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        for index in 0..2 {
            let mut socket = authenticate(&listener).await;
            if index == 0 {
                // The network drops the first connection.
                continue;
            }
            // The message may arrive on either connection, as a send or as a resend.
            let chat = next_json(&mut socket).await;
            assert!(matches!(
                chat.action.as_str(),
                action::CHAT | action::CHAT_RESEND
            ));
            send(
                &mut socket,
                &WireMessage::new(0, action::ACK_MESSAGE, Some(ack("client-1", 8))),
            )
            .await;
            // Stay connected until the client disconnects.
            assert!(socket.next().await.is_some(), "client closes");
        }
    });

    let issued = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&issued);
    let config = ClientConfig::new(url, "ignored")
        .with_credential_provider(Arc::new(move || {
            let credential = format!("credential-{}", counter.fetch_add(1, Ordering::SeqCst));
            futures_util::future::ready(Ok(credential))
        }))
        .with_reconnect_policy(glide_sdk::ReconnectPolicy {
            initial_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(20),
            max_attempts: Some(5),
        });
    let client = GlideClient::connect(config).await.expect("connect");
    assert_eq!(
        client.connection_state(),
        Some(glide_sdk::ConnectionState::Connected)
    );
    assert_eq!(issued.load(Ordering::SeqCst), 1);

    let ack = timeout(
        Duration::from_secs(5),
        client.send_chat(
            "10002",
            "a".repeat(40),
            OutgoingMessage::with_id("client-1", 1, "hello"),
        ),
    )
    .await
    .expect("the send completes after reconnecting")
    .expect("send chat");
    assert_eq!(ack.mid, 8);
    assert_eq!(issued.load(Ordering::SeqCst), 2);
    assert_eq!(
        client.connection_state(),
        Some(glide_sdk::ConnectionState::Connected)
    );
    assert!(client.is_connected());

    client.disconnect();
    client.wait_closed().await;
}
