//! Minimal client: connect with a fixed credential, send one message and
//! print incoming events. Received direct messages are acknowledged by the
//! SDK after they are handled.
//!
//! ```bash
//! GLIDE_CREDENTIAL='<后端新签发的密文>' \
//! GLIDE_TICKET='<目标对应的40位票据>' \
//! GLIDE_TO='10002' \
//! cargo run --example basic
//! ```

use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage};
use std::time::Duration;

#[tokio::main]
async fn main() -> glide_sdk::Result<()> {
    let server_url =
        std::env::var("GLIDE_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:8083/ws".to_string());
    let credential = std::env::var("GLIDE_CREDENTIAL")
        .map_err(|_| glide_sdk::Error::InvalidArgument("GLIDE_CREDENTIAL is required".into()))?;
    let target = std::env::var("GLIDE_TO").unwrap_or_else(|_| "10002".to_string());
    let ticket = std::env::var("GLIDE_TICKET")
        .map_err(|_| glide_sdk::Error::InvalidArgument("GLIDE_TICKET is required".into()))?;

    let mut config = ClientConfig::new(server_url, credential);
    config.request_timeout = Duration::from_secs(5);
    let client = GlideClient::connect(config).await?;
    let mut events = client.subscribe();

    let message = OutgoingMessage::new(1, "hello from Rust");
    println!("sending {}", message.client_message_id);
    let ack = client.send_chat(&target, ticket, message).await?;
    println!("server accepted message: {ack:?}");

    while let Ok(event) = events.recv().await {
        match event {
            Event::Chat(chat) => {
                println!("received from {}: {}", chat.from, chat.content);
            }
            Event::Delivered(ack) => {
                println!(
                    "peer confirmed {} (not a read receipt)",
                    ack.client_message_id
                );
            }
            Event::ConnectionClosed(closed) => {
                println!("connection closed: {}", closed.reason);
                break;
            }
            other => println!("event: {other:?}"),
        }
    }
    client.disconnect();
    Ok(())
}
