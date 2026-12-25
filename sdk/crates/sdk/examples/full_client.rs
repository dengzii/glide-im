//! Full client: automatic reconnection with credentials from your backend and
//! a local message history in SQLite.
//!
//! ```bash
//! GLIDE_CREDENTIAL='<后端新签发的密文>' \
//! GLIDE_TICKET='<目标对应的40位票据>' \
//! GLIDE_TO='10002' \
//! cargo run --features sqlite --example full_client
//! ```

use glide_sdk::store::Direction;
use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage, ReconnectPolicy};
use std::sync::Arc;

#[tokio::main]
async fn main() -> glide_sdk::Result<()> {
    let server_url =
        std::env::var("GLIDE_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:8083/ws".to_string());
    let target = std::env::var("GLIDE_TO").unwrap_or_else(|_| "10002".to_string());
    let ticket = std::env::var("GLIDE_TICKET")
        .map_err(|_| glide_sdk::Error::InvalidArgument("GLIDE_TICKET is required".into()))?;

    // Called for every connection. Ask your backend for a new credential each
    // time: a credential authenticates one connection only.
    let credential = Arc::new(|| async {
        std::env::var("GLIDE_CREDENTIAL")
            .map_err(|_| glide_sdk::Error::InvalidArgument("GLIDE_CREDENTIAL is required".into()))
    });
    let store = glide_sdk::store::sqlite::SqliteStore::open("glide-messages.sqlite")
        .map_err(|error| glide_sdk::Error::Storage(error.0))?;
    let config = ClientConfig::new(server_url, "unused")
        .with_credential_provider(credential)
        .with_reconnect_policy(ReconnectPolicy::default())
        .with_store(Arc::new(store));

    let client = GlideClient::connect(config).await?;
    if let Some(hello) = client.server_hello() {
        println!("connected to server {}", hello.server_version);
    }

    // Print the local history. Messages left unfinished by an earlier run are
    // stored as failed, because their outcome is unknown.
    for conversation in client.conversations().await? {
        for message in client
            .messages(&conversation.conversation_id, None, 100)
            .await?
        {
            let arrow = match message.direction {
                Direction::Incoming => "<-",
                Direction::Outgoing => "->",
            };
            println!(
                "{arrow} {} [{:?}] {}",
                conversation.conversation_id, message.state, message.content
            );
        }
    }

    let mut events = client.subscribe();
    let message = OutgoingMessage::new(1, "hello from the full client");
    println!("sending {}", message.client_message_id);
    // The call waits for a reconnection if the connection is lost on the way.
    let ack = client.send_chat(&target, ticket, message).await?;
    println!("server accepted message: {ack:?}");

    while let Ok(event) = events.recv().await {
        match event {
            Event::Chat(chat) => {
                println!("{}: {}", chat.from, chat.content);
                let stored = client.messages(&chat.from, None, 1).await?;
                if let Some(last) = stored.first() {
                    println!("stored as {} ({:?})", last.id, last.state);
                }
            }
            Event::Delivered(ack) => {
                println!("peer confirmed {}", ack.client_message_id);
            }
            Event::ConnectionClosed(closed) => {
                println!("connection closed: {}", closed.reason);
            }
            other => println!("event: {other:?}"),
        }
    }
    client.disconnect();
    Ok(())
}
