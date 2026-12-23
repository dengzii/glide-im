//! Two-client smoke test against a live Glide IM server.
//! Credentials and tickets must be newly issued by a trusted backend helper.

use glide_sdk::{ClientConfig, Error, Event, GlideClient, OutgoingMessage, Result};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::main]
async fn main() -> Result<()> {
    let url =
        std::env::var("GLIDE_TEST_URL").unwrap_or_else(|_| "ws://192.168.0.45:8083/ws".into());
    let credential_a = required_env("GLIDE_TEST_CREDENTIAL_A")?;
    let credential_b = required_env("GLIDE_TEST_CREDENTIAL_B")?;
    let ticket_a = required_env("GLIDE_TEST_TICKET_A")?;
    let ticket_b = required_env("GLIDE_TEST_TICKET_B")?;

    let (client_a, client_b) = tokio::try_join!(
        GlideClient::connect(ClientConfig::new(&url, credential_a)),
        GlideClient::connect(ClientConfig::new(&url, credential_b)),
    )?;
    println!("PASS: both clients authenticated");
    let mut events_a = client_a.subscribe();
    let mut events_b = client_b.subscribe();

    let message_a = OutgoingMessage::new(1, "rust-sdk-smoke-a-to-b");
    let id_a = message_a.client_message_id.clone();
    let ack_a = client_a.send_chat("910002", ticket_a, message_a).await?;
    println!("PASS: A -> B server ACK, cliMid={id_a}, mid={}", ack_a.mid);

    let received_a = wait_for_chat(&mut events_b, &id_a).await?;
    assert_eq!(received_a.content, "rust-sdk-smoke-a-to-b");
    client_b.acknowledge(&received_a).await?;
    wait_for_delivered(&mut events_a, &id_a).await?;
    println!("PASS: B received A message and A received delivery notification");

    let message_b = OutgoingMessage::new(1, "rust-sdk-smoke-b-to-a");
    let id_b = message_b.client_message_id.clone();
    let ack_b = client_b.send_chat("910001", ticket_b, message_b).await?;
    println!("PASS: B -> A server ACK, cliMid={id_b}, mid={}", ack_b.mid);

    let received_b = wait_for_chat(&mut events_a, &id_b).await?;
    assert_eq!(received_b.content, "rust-sdk-smoke-b-to-a");
    client_a.acknowledge(&received_b).await?;
    wait_for_delivered(&mut events_b, &id_b).await?;
    println!("PASS: A received B message and B received delivery notification");

    client_a.disconnect();
    client_b.disconnect();
    tokio::join!(client_a.wait_closed(), client_b.wait_closed());
    println!("PASS: both clients disconnected cleanly");
    Ok(())
}

fn required_env(name: &str) -> Result<String> {
    std::env::var(name)
        .map_err(|_| Error::InvalidArgument(format!("missing environment variable {name}")))
}

async fn wait_for_chat(
    events: &mut tokio::sync::broadcast::Receiver<Event>,
    expected_id: &str,
) -> Result<glide_sdk::protocol::ChatMessage> {
    timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await {
                Ok(Event::Chat(chat)) if chat.client_message_id == expected_id => return Ok(chat),
                Ok(Event::ServerError(error) | Event::Forbidden(error)) => {
                    return Err(Error::Server {
                        action: error.action,
                        message: error.message,
                    });
                }
                Ok(Event::ConnectionClosed(closed)) => {
                    return Err(Error::Connection(closed.reason));
                }
                Ok(_) => continue,
                Err(error) => return Err(Error::Connection(error.to_string())),
            }
        }
    })
    .await
    .map_err(|_| Error::Timeout("waiting for live chat message"))?
}

async fn wait_for_delivered(
    events: &mut tokio::sync::broadcast::Receiver<Event>,
    expected_id: &str,
) -> Result<()> {
    timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await {
                Ok(Event::Delivered(ack)) if ack.client_message_id == expected_id => return Ok(()),
                Ok(Event::ServerError(error) | Event::Forbidden(error)) => {
                    return Err(Error::Server {
                        action: error.action,
                        message: error.message,
                    });
                }
                Ok(Event::ConnectionClosed(closed)) => {
                    return Err(Error::Connection(closed.reason));
                }
                Ok(_) => continue,
                Err(error) => return Err(Error::Connection(error.to_string())),
            }
        }
    })
    .await
    .map_err(|_| Error::Timeout("waiting for live delivery notification"))?
}
