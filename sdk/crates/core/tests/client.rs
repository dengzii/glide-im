use futures_util::{SinkExt, StreamExt};
use glide_im_core::protocol::{AckMessage, ChatMessage, WireMessage, action};
use glide_im_core::{ClientConfig, CloseCause, Event, GlideClient, OutgoingMessage, Transport};
use serde_json::json;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn authenticates_sends_receives_and_acknowledges() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");

        send_json(
            &mut socket,
            &WireMessage::new(
                0,
                action::HELLO,
                Some(json!({"temp_id": "tmp@test", "heartbeat_interval": 60})),
            ),
        )
        .await;

        let auth = next_json(&mut socket).await;
        assert_eq!(auth.action, action::AUTHENTICATE);
        assert_eq!(auth.seq, 1);
        assert_eq!(auth.data.expect("auth data")["version"], 2);
        send_json(
            &mut socket,
            &WireMessage::new(auth.seq, action::NOTIFY_SUCCESS, None),
        )
        .await;

        let outgoing = next_json(&mut socket).await;
        assert_eq!(outgoing.action, action::CHAT);
        assert_eq!(outgoing.to, "10002");
        assert_eq!(outgoing.ticket, "a".repeat(40));
        let chat: ChatMessage = outgoing.decode_data().expect("outgoing chat");
        assert_eq!(chat.client_message_id, "client-1");
        assert_eq!(chat.content, "hello");

        send_json(
            &mut socket,
            &WireMessage::new(
                0,
                action::ACK_MESSAGE,
                Some(
                    serde_json::to_value(AckMessage {
                        client_message_id: "client-1".into(),
                        mid: 123,
                        seq: 1,
                        from: "10002".into(),
                    })
                    .expect("ACK JSON"),
                ),
            ),
        )
        .await;

        send_json(
            &mut socket,
            &WireMessage::new(
                0,
                action::CHAT,
                Some(json!({
                    "cliMid": "incoming-1",
                    "mid": 124,
                    "seq": 2,
                    "from": "10002",
                    "to": "10001",
                    "type": 1,
                    "content": "reply"
                })),
            ),
        )
        .await;

        let acknowledgement = next_json(&mut socket).await;
        assert_eq!(acknowledgement.action, action::ACK_REQUEST);
        assert_eq!(
            acknowledgement.data.expect("ack data"),
            json!({
                "cli_mid": "incoming-1",
                "mid": 124,
                "seq": 2,
                "from": "10001",
                "to": "10002"
            })
        );
    });

    let config = ClientConfig::new(format!("ws://{address}"), "new-credential");
    let (client, mut events) = GlideClient::connect(config).await.expect("connect");
    assert_eq!(client.server_hello().temp_id, "tmp@test");
    assert_eq!(client.close_cause(), None);

    let ack = client
        .send_chat(
            "10002",
            "a".repeat(40),
            OutgoingMessage::with_id("client-1", 1, "hello"),
        )
        .await
        .expect("send chat");
    assert_eq!(ack.mid, 123);
    assert!(matches!(
        events.recv().await,
        Some(Event::ServerAck(ack)) if ack.mid == 123
    ));

    let incoming = loop {
        match events.recv().await.expect("event") {
            Event::Chat(chat) => break chat,
            _ => continue,
        }
    };
    assert_eq!(incoming.content, "reply");
    client.acknowledge(&incoming).await.expect("acknowledge");

    server.await.expect("server task");
    client.disconnect();
    assert_eq!(client.close_cause(), Some(CloseCause::Client));
    client.wait_closed().await;
    assert!(!client.is_connected());
    let closed = events.recv().await.expect("closed event");
    assert!(matches!(closed, Event::ConnectionClosed(_)));
    // The queue is released only with the client.
    drop(client);
    assert!(events.recv().await.is_none());
}

#[tokio::test]
async fn uses_the_configured_transport() {
    /// Replaces the configured URL, proving that the caller's transport is the
    /// one that is used.
    #[derive(Clone)]
    struct RedirectingTransport(String);

    impl Transport for RedirectingTransport {
        fn connect(
            &self,
            url: &str,
        ) -> glide_im_core::transport::BoxFuture<
            'static,
            glide_im_core::Result<glide_im_core::Connection>,
        > {
            assert_eq!(url, "ws://ignored.invalid/ws");
            glide_im_core::ws::WebSocketTransport.connect(&self.0)
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        send_json(
            &mut socket,
            &WireMessage::new(0, action::HELLO, Some(json!({"heartbeat_interval": 60}))),
        )
        .await;
        let auth = next_json(&mut socket).await;
        assert_eq!(auth.action, action::AUTHENTICATE);
        send_json(
            &mut socket,
            &WireMessage::new(auth.seq, action::NOTIFY_SUCCESS, None),
        )
        .await;
    });

    let config = ClientConfig::with_transport(
        "ws://ignored.invalid/ws",
        "credential",
        Arc::new(RedirectingTransport(format!("ws://{address}"))),
    );
    let (client, _events) = GlideClient::connect(config).await.expect("connect");
    assert!(client.is_connected());
    client.disconnect();
    client.wait_closed().await;
    server.await.expect("server task");
}

#[tokio::test]
async fn reports_kickout_as_the_close_cause() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        send_json(
            &mut socket,
            &WireMessage::new(0, action::HELLO, Some(json!({"heartbeat_interval": 60}))),
        )
        .await;
        let auth = next_json(&mut socket).await;
        send_json(
            &mut socket,
            &WireMessage::new(auth.seq, action::NOTIFY_SUCCESS, None),
        )
        .await;
        send_json(
            &mut socket,
            &WireMessage::new(
                0,
                action::NOTIFY_KICKOUT,
                Some(json!({"device_id": "other", "device_name": "phone"})),
            ),
        )
        .await;
    });

    let config = ClientConfig::new(format!("ws://{address}"), "credential");
    let (client, mut events) = GlideClient::connect(config).await.expect("connect");
    client.closed().await;
    assert_eq!(client.close_cause(), Some(CloseCause::KickedOut));
    assert!(matches!(events.recv().await, Some(Event::KickedOut(_))));
    assert!(matches!(
        events.recv().await,
        Some(Event::ConnectionClosed(_))
    ));
    assert!(
        client
            .send_chat("10002", "a".repeat(40), OutgoingMessage::new(1, "x"))
            .await
            .is_err()
    );
}

async fn send_json<S>(socket: &mut tokio_tungstenite::WebSocketStream<S>, message: &WireMessage)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket
        .send(Message::Text(
            serde_json::to_string(message).expect("message JSON").into(),
        ))
        .await
        .expect("send JSON");
}

async fn next_json<S>(socket: &mut tokio_tungstenite::WebSocketStream<S>) -> WireMessage
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        match socket
            .next()
            .await
            .expect("socket ended")
            .expect("read frame")
        {
            Message::Text(text) => return serde_json::from_str(&text).expect("decode JSON"),
            Message::Binary(bytes) => {
                return serde_json::from_slice(&bytes).expect("decode JSON");
            }
            _ => continue,
        }
    }
}
