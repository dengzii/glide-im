use futures_util::{SinkExt, StreamExt};
use glide_sdk::protocol::{AckMessage, ChatMessage, WireMessage, action};
use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage};
use serde_json::json;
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
    let client = GlideClient::connect(config).await.expect("connect");
    assert_eq!(client.server_hello().temp_id, "tmp@test");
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
    client.wait_closed().await;
    assert!(!client.is_connected());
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
