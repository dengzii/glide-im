use futures_util::{SinkExt, StreamExt};
use glide_im_connection::{
    ConnectionManager, ConnectionState, CredentialProvider, ReconnectPolicy,
};
use glide_im_core::protocol::{WireMessage, action};
use glide_im_core::{ClientConfig, Event};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

/// Sends the server hello, reads the client's authentication and reports the
/// credential it carried.
async fn read_credential<S>(socket: &mut WebSocketStream<S>) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    send(
        socket,
        &WireMessage::new(0, action::HELLO, Some(json!({"heartbeat_interval": 60}))),
    )
    .await;
    let auth = next_json(socket).await;
    assert_eq!(auth.action, action::AUTHENTICATE);
    auth.data.expect("auth data")["credential"]
        .as_str()
        .expect("credential")
        .to_owned()
}

async fn accept_success<S>(socket: &mut WebSocketStream<S>, credential: &str)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    assert!(!credential.is_empty());
    send(socket, &WireMessage::new(1, action::NOTIFY_SUCCESS, None)).await;
}

async fn send<S>(socket: &mut WebSocketStream<S>, message: &WireMessage)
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

async fn next_json<S>(socket: &mut WebSocketStream<S>) -> WireMessage
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        match socket.next().await.expect("socket ended").expect("frame") {
            Message::Text(text) => return serde_json::from_str(&text).expect("decode JSON"),
            _ => continue,
        }
    }
}

async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("ws://{}", listener.local_addr().expect("address"));
    (listener, url)
}

fn fast_reconnect() -> ReconnectPolicy {
    ReconnectPolicy {
        initial_delay: Duration::from_millis(10),
        max_delay: Duration::from_millis(20),
        max_attempts: Some(5),
    }
}

async fn wait_for_state(
    states: &mut watch::Receiver<ConnectionState>,
    predicate: impl Fn(&ConnectionState) -> bool,
) -> ConnectionState {
    timeout(Duration::from_secs(5), async {
        loop {
            let state = states.borrow_and_update().clone();
            if predicate(&state) {
                return state;
            }
            states.changed().await.expect("state sender");
        }
    })
    .await
    .expect("state was not reached")
}

#[tokio::test]
async fn reconnects_with_a_new_credential_after_a_dropped_connection() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        for expected in ["credential-0", "credential-1"] {
            let (stream, _) = listener.accept().await.expect("accept");
            let mut socket = tokio_tungstenite::accept_async(stream)
                .await
                .expect("WebSocket handshake");
            let credential = read_credential(&mut socket).await;
            assert_eq!(credential, expected);
            accept_success(&mut socket, &credential).await;
            if expected == "credential-0" {
                // The network drops the first connection.
                continue;
            }
            send(
                &mut socket,
                &WireMessage::new(
                    0,
                    action::CHAT,
                    Some(json!({
                        "cliMid": "incoming-1", "mid": 7, "seq": 1, "from": "10002",
                        "to": "10001", "type": 1, "content": "after reconnect"
                    })),
                ),
            )
            .await;
            assert!(
                socket.next().await.is_some(),
                "client closes the second connection"
            );
        }
    });

    let issued = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&issued);
    let provider = move || {
        let credential = format!("credential-{}", counter.fetch_add(1, Ordering::SeqCst));
        futures_util::future::ready(Ok(credential))
    };
    let (manager, mut events) = ConnectionManager::connect(
        ClientConfig::new(url, "ignored"),
        Arc::new(provider),
        fast_reconnect(),
    )
    .await
    .expect("connect");
    let mut states = manager.subscribe_state();
    assert_eq!(manager.state(), ConnectionState::Connected);

    let chat = loop {
        match events.recv().await.expect("event stream") {
            Event::Chat(chat) => break chat,
            _ => continue,
        }
    };
    assert_eq!(chat.content, "after reconnect");
    assert_eq!(issued.load(Ordering::SeqCst), 2);
    assert_eq!(manager.client().expect("reconnected").close_cause(), None);

    manager.disconnect();
    let closed = wait_for_state(&mut states, ConnectionState::is_closed).await;
    assert_eq!(
        closed,
        ConnectionState::Closed {
            reason: "client disconnected".into()
        }
    );
    assert!(manager.client().is_none());
    assert!(
        manager
            .wait_connected()
            .await
            .is_err_and(|error| matches!(error, glide_im_core::Error::Connection(_)))
    );
    server.await.expect("server task");
}

#[tokio::test]
async fn observes_the_reconnecting_state() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        let credential = read_credential(&mut socket).await;
        accept_success(&mut socket, &credential).await;
    });

    let (manager, _events) = ConnectionManager::connect(
        ClientConfig::new(url, "ignored"),
        Arc::new(|| futures_util::future::ready(Ok("again".to_owned()))),
        ReconnectPolicy {
            initial_delay: Duration::from_millis(200),
            max_delay: Duration::from_millis(300),
            max_attempts: Some(5),
        },
    )
    .await
    .expect("connect");
    let mut states = manager.subscribe_state();
    let reconnecting = wait_for_state(&mut states, |state| {
        matches!(state, ConnectionState::Reconnecting { attempt, delay } if *attempt == 1 && *delay >= Duration::from_millis(160))
    })
    .await;
    assert_ne!(reconnecting, ConnectionState::Connected);
    manager.disconnect();
    manager.wait_closed().await;
    server.await.expect("server task");
}

#[tokio::test]
async fn stops_when_the_credential_is_rejected() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        read_credential(&mut socket).await;
        send(
            &mut socket,
            &WireMessage::new(1, action::NOTIFY_ERROR, Some(json!("credential expired"))),
        )
        .await;
    });

    let issued = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&issued);
    let provider: Arc<dyn CredentialProvider> = Arc::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        futures_util::future::ready(Ok("rejected".to_owned()))
    });
    let error = match ConnectionManager::connect(
        ClientConfig::new(url, "ignored"),
        provider,
        fast_reconnect(),
    )
    .await
    {
        Ok(_) => panic!("the first connection must fail"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("credential expired"));
    assert_eq!(issued.load(Ordering::SeqCst), 1);
    server.await.expect("server task");
}

#[tokio::test]
async fn does_not_reconnect_after_a_kickout() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        let credential = read_credential(&mut socket).await;
        accept_success(&mut socket, &credential).await;
        send(
            &mut socket,
            &WireMessage::new(
                0,
                action::NOTIFY_KICKOUT,
                Some(json!({"device_id": "other", "device_name": "phone"})),
            ),
        )
        .await;
        assert!(socket.next().await.is_some(), "client closes");
    });

    let issued = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&issued);
    let provider = move || {
        counter.fetch_add(1, Ordering::SeqCst);
        futures_util::future::ready(Ok("again".to_owned()))
    };
    let (manager, mut events) = ConnectionManager::connect(
        ClientConfig::new(url, "ignored"),
        Arc::new(provider),
        fast_reconnect(),
    )
    .await
    .expect("connect");
    let mut states = manager.subscribe_state();
    assert!(matches!(events.recv().await, Some(Event::KickedOut(_))));
    let closed = wait_for_state(&mut states, ConnectionState::is_closed).await;
    assert_eq!(
        closed,
        ConnectionState::Closed {
            reason: "kicked out by server".into()
        }
    );
    assert_eq!(
        issued.load(Ordering::SeqCst),
        1,
        "no credential is requested"
    );
    manager.wait_closed().await;
    server.await.expect("server task");
}

#[tokio::test]
async fn dropping_the_manager_closes_the_connection_without_reconnecting() {
    let (listener, url) = listen().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        let credential = read_credential(&mut socket).await;
        accept_success(&mut socket, &credential).await;
        let next = socket.next().await;
        assert!(
            matches!(next, Some(Ok(Message::Close(_))) | None),
            "the client closes when the manager is dropped, got {next:?}"
        );
        assert!(
            timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err(),
            "no reconnection is attempted"
        );
    });

    let issued = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&issued);
    let (manager, _events) = ConnectionManager::connect(
        ClientConfig::new(url, "ignored"),
        Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            futures_util::future::ready(Ok("again".to_owned()))
        }),
        fast_reconnect(),
    )
    .await
    .expect("connect");

    // No `disconnect`: dropping must be enough.
    drop(manager);
    server.await.expect("server task");
    assert_eq!(issued.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn static_credential_provider_authenticates_once() {
    let (listener, url) = listen().await;
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("WebSocket handshake");
        let credential = read_credential(&mut socket).await;
        accept_success(&mut socket, &credential).await;
        assert!(socket.next().await.is_some(), "client closes");
    });

    let provider = Arc::new(glide_im_connection::StaticCredentialProvider::new("once"));
    let (manager, _events) = ConnectionManager::connect(
        ClientConfig::new(url, "ignored"),
        provider.clone(),
        fast_reconnect(),
    )
    .await
    .expect("connect");
    assert!(
        provider
            .credential()
            .await
            .is_err_and(|error| matches!(error, glide_im_core::Error::InvalidArgument(_)))
    );
    manager.disconnect();
    manager.wait_closed().await;
}
