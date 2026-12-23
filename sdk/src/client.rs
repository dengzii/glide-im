use crate::error::{Error, Result};
use crate::protocol::{
    AckMessage, AckNotify, AckRequest, AuthenticateRequest, ChatMessage, CustomMessage,
    KickOutNotify, ServerHello, WireMessage, action,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{Mutex as AsyncMutex, broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_HEARTBEAT_INTERVAL: u64 = 30;
const OUTBOUND_QUEUE_SIZE: usize = 256;
const EVENT_QUEUE_SIZE: usize = 1024;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type SocketReader = futures_util::stream::SplitStream<Socket>;
type PendingResult = oneshot::Sender<Result<AckMessage>>;

#[derive(Clone)]
pub struct ClientConfig {
    pub server_url: String,
    /// A new version 2 credential issued by the business backend. Credentials
    /// must not be generated in the client or reused after reconnecting.
    pub credential: String,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
}

impl ClientConfig {
    pub fn new(server_url: impl Into<String>, credential: impl Into<String>) -> Self {
        Self {
            server_url: server_url.into(),
            credential: credential.into(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.server_url.trim().is_empty() {
            return Err(Error::InvalidArgument("server_url is empty".into()));
        }
        if self.credential.is_empty() {
            return Err(Error::InvalidArgument("credential is empty".into()));
        }
        if self.connect_timeout.is_zero() || self.request_timeout.is_zero() {
            return Err(Error::InvalidArgument("timeouts must be positive".into()));
        }
        Ok(())
    }
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientConfig")
            .field("server_url", &self.server_url)
            .field("credential", &"<redacted>")
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct OutgoingMessage {
    pub client_message_id: String,
    pub message_type: i32,
    pub content: String,
}

impl OutgoingMessage {
    /// Creates a message with a random client ID. Persist this ID if the message
    /// may need to be resent after a timeout.
    pub fn new(message_type: i32, content: impl Into<String>) -> Self {
        Self {
            client_message_id: Uuid::new_v4().to_string(),
            message_type,
            content: content.into(),
        }
    }

    pub fn with_id(
        client_message_id: impl Into<String>,
        message_type: i32,
        content: impl Into<String>,
    ) -> Self {
        Self {
            client_message_id: client_message_id.into(),
            message_type,
            content: content.into(),
        }
    }

    fn into_chat(self) -> ChatMessage {
        ChatMessage {
            client_message_id: self.client_message_id,
            message_type: self.message_type,
            content: self.content,
            ..ChatMessage::default()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
pub enum Event {
    Chat(ChatMessage),
    Group(ChatMessage),
    GroupNotification(Value),
    Custom(CustomMessage),
    ServerAck(AckMessage),
    Delivered(AckNotify),
    ServerError(ServerError),
    Forbidden(ServerError),
    KickedOut(KickOutNotify),
    ProtocolError(ProtocolError),
    ConnectionClosed(ConnectionClosed),
    /// A valid message not otherwise interpreted by this version of the SDK.
    Raw(WireMessage),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServerError {
    pub action: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProtocolError {
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConnectionClosed {
    pub reason: String,
}

struct Pending {
    sender: PendingResult,
}

struct Shared {
    outbound: mpsc::Sender<String>,
    pending: Mutex<HashMap<String, Pending>>,
    events: broadcast::Sender<Event>,
    connected: AtomicBool,
    cancellation: CancellationToken,
    sequence: AtomicI64,
    request_timeout: Duration,
}

impl Shared {
    fn pending(&self) -> MutexGuard<'_, HashMap<String, Pending>> {
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn next_sequence(&self) -> i64 {
        self.sequence.fetch_add(1, Ordering::Relaxed)
    }

    fn ensure_connected(&self) -> Result<()> {
        if self.connected.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Error::ConnectionClosed)
        }
    }
}

/// An authenticated Glide IM WebSocket client.
///
/// The client owns its connection. Dropping it closes the connection and causes
/// pending send operations to finish with an error. Use [`GlideClient::subscribe`]
/// before sending if every event, including server ACK events, must be observed.
pub struct GlideClient {
    shared: Arc<Shared>,
    server_hello: ServerHello,
    event_receiver: AsyncMutex<broadcast::Receiver<Event>>,
    tasks: AsyncMutex<Vec<JoinHandle<()>>>,
}

impl GlideClient {
    /// Connects, waits for the server hello, and authenticates with a version 2
    /// credential before returning.
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        config.validate()?;

        let (socket, _) = timeout(config.connect_timeout, connect_async(&config.server_url))
            .await
            .map_err(|_| Error::Timeout("WebSocket connect"))?
            .map_err(|error| Error::Connection(error.to_string()))?;
        let (mut writer, mut reader) = socket.split();

        let server_hello = timeout(config.connect_timeout, wait_for_hello(&mut reader))
            .await
            .map_err(|_| Error::Timeout("waiting for server hello"))??;

        let auth_sequence = 1;
        let authenticate = WireMessage::new(
            auth_sequence,
            action::AUTHENTICATE,
            Some(serde_json::to_value(AuthenticateRequest {
                version: crate::protocol::CREDENTIAL_VERSION,
                credential: config.credential,
            })?),
        );
        writer
            .send(Message::Text(serde_json::to_string(&authenticate)?.into()))
            .await
            .map_err(|error| Error::Connection(error.to_string()))?;

        timeout(
            config.request_timeout,
            wait_for_auth(&mut reader, auth_sequence),
        )
        .await
        .map_err(|_| Error::Timeout("authentication"))??;

        let (outbound, outbound_receiver) = mpsc::channel(OUTBOUND_QUEUE_SIZE);
        let (events, event_receiver) = broadcast::channel(EVENT_QUEUE_SIZE);
        let shared = Arc::new(Shared {
            outbound,
            pending: Mutex::new(HashMap::new()),
            events,
            connected: AtomicBool::new(true),
            cancellation: CancellationToken::new(),
            // Authentication used sequence 1.
            sequence: AtomicI64::new(auth_sequence + 1),
            request_timeout: config.request_timeout,
        });

        let heartbeat_seconds = if server_hello.heartbeat_interval == 0 {
            DEFAULT_HEARTBEAT_INTERVAL
        } else {
            server_hello.heartbeat_interval
        };
        let writer_task = tokio::spawn(run_writer(
            writer,
            outbound_receiver,
            Arc::clone(&shared),
            Duration::from_secs(heartbeat_seconds),
        ));
        let reader_task = tokio::spawn(run_reader(reader, Arc::clone(&shared)));

        Ok(Self {
            shared,
            server_hello,
            event_receiver: AsyncMutex::new(event_receiver),
            tasks: AsyncMutex::new(vec![writer_task, reader_task]),
        })
    }

    pub fn server_hello(&self) -> &ServerHello {
        &self.server_hello
    }

    pub fn is_connected(&self) -> bool {
        self.shared.connected.load(Ordering::Acquire)
    }

    /// Returns another receiver for all subsequent events. Slow receivers may
    /// observe lag errors in `next_event`; use `subscribe` directly when custom
    /// overflow handling is required.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.shared.events.subscribe()
    }

    /// Receives the next event on the client's default receiver. Lagged events
    /// are skipped; a dedicated subscriber should be used for loss-sensitive
    /// message processing and durable persistence.
    pub async fn next_event(&self) -> Option<Event> {
        let mut receiver = self.event_receiver.lock().await;
        loop {
            match receiver.recv().await {
                Ok(event) => return Some(event),
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }

    /// Sends a direct message and waits for `ack.message`. This ACK means that
    /// the IM service accepted the message, not that the peer received or read it.
    pub async fn send_chat(
        &self,
        to: impl Into<String>,
        ticket: impl Into<String>,
        message: OutgoingMessage,
    ) -> Result<AckMessage> {
        self.send_and_wait(action::CHAT, to.into(), ticket.into(), message)
            .await
    }

    /// Sends a group/channel message and waits for the server ACK.
    pub async fn send_group(
        &self,
        channel_id: impl Into<String>,
        ticket: impl Into<String>,
        message: OutgoingMessage,
    ) -> Result<AckMessage> {
        self.send_and_wait(action::GROUP, channel_id.into(), ticket.into(), message)
            .await
    }

    /// Resends a direct message using the protocol's resend action. The caller
    /// must retain the original client message ID, target and content.
    pub async fn resend_chat(
        &self,
        to: impl Into<String>,
        ticket: impl Into<String>,
        message: OutgoingMessage,
    ) -> Result<AckMessage> {
        self.send_and_wait(action::CHAT_RESEND, to.into(), ticket.into(), message)
            .await
    }

    /// Sends a custom instant message. The server forwards it without storing it
    /// in chat history and does not return a message ACK.
    pub async fn send_custom(&self, to: impl Into<String>, message: CustomMessage) -> Result<()> {
        let to = to.into();
        validate_target(&to)?;
        let mut wire = WireMessage::new(
            self.shared.next_sequence(),
            action::CUSTOM,
            Some(serde_json::to_value(message)?),
        );
        wire.to = to;
        self.send_without_ack(wire).await
    }

    /// Confirms receipt of a direct message. This produces `ack.notify` for the
    /// original sender; it is not a read receipt.
    pub async fn acknowledge(&self, message: &ChatMessage) -> Result<()> {
        if message.client_message_id.is_empty() || message.from.is_empty() {
            return Err(Error::InvalidArgument(
                "received chat must contain client_message_id and from".into(),
            ));
        }
        let request = AckRequest {
            client_message_id: message.client_message_id.clone(),
            mid: message.mid,
            seq: message.seq,
            from: message.to.clone(),
            to: message.from.clone(),
        };
        self.send_without_ack(WireMessage::new(
            self.shared.next_sequence(),
            action::ACK_REQUEST,
            Some(serde_json::to_value(request)?),
        ))
        .await
    }

    pub fn disconnect(&self) {
        close_connection(&self.shared, "client disconnected".into());
    }

    /// Waits for connection tasks to finish after disconnecting. Dropping the
    /// client is also sufficient when an orderly join is not needed.
    pub async fn wait_closed(&self) {
        let mut tasks = self.tasks.lock().await;
        for task in tasks.drain(..) {
            let _ = task.await;
        }
    }

    async fn send_and_wait(
        &self,
        action_name: &str,
        to: String,
        ticket: String,
        message: OutgoingMessage,
    ) -> Result<AckMessage> {
        self.shared.ensure_connected()?;
        validate_target(&to)?;
        validate_ticket(&ticket)?;
        if message.client_message_id.is_empty() {
            return Err(Error::InvalidArgument("client_message_id is empty".into()));
        }

        let client_message_id = message.client_message_id.clone();
        let chat = message.into_chat();
        let mut wire = WireMessage::new(
            self.shared.next_sequence(),
            action_name,
            Some(serde_json::to_value(chat)?),
        );
        wire.to = to;
        wire.ticket = ticket;
        let encoded = serde_json::to_string(&wire)?;

        let (sender, receiver) = oneshot::channel();
        {
            let mut pending = self.shared.pending();
            if pending.contains_key(&client_message_id) {
                return Err(Error::DuplicateClientMessageId(client_message_id));
            }
            pending.insert(client_message_id.clone(), Pending { sender });
        }

        if self.shared.outbound.send(encoded).await.is_err() {
            self.shared.pending().remove(&client_message_id);
            return Err(Error::ConnectionClosed);
        }

        match timeout(self.shared.request_timeout, receiver).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Error::ConnectionClosed),
            Err(_) => {
                self.shared.pending().remove(&client_message_id);
                Err(Error::Timeout("waiting for message ACK"))
            }
        }
    }

    async fn send_without_ack(&self, wire: WireMessage) -> Result<()> {
        self.shared.ensure_connected()?;
        self.shared
            .outbound
            .send(serde_json::to_string(&wire)?)
            .await
            .map_err(|_| Error::ConnectionClosed)
    }
}

impl Drop for GlideClient {
    fn drop(&mut self) {
        self.disconnect();
    }
}

fn validate_target(target: &str) -> Result<()> {
    if target.is_empty() {
        Err(Error::InvalidArgument("message target is empty".into()))
    } else {
        Ok(())
    }
}

fn validate_ticket(ticket: &str) -> Result<()> {
    if ticket.len() == 40 && ticket.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(Error::InvalidArgument(
            "ticket must be a 40-character SHA1 hexadecimal string".into(),
        ))
    }
}

async fn wait_for_hello(reader: &mut SocketReader) -> Result<ServerHello> {
    loop {
        let Some(message) = next_wire(reader).await? else {
            return Err(Error::ConnectionClosed);
        };
        if message.action == action::HELLO {
            return message.decode_data();
        }
    }
}

async fn wait_for_auth(reader: &mut SocketReader, auth_sequence: i64) -> Result<()> {
    loop {
        let Some(message) = next_wire(reader).await? else {
            return Err(Error::ConnectionClosed);
        };
        match message.action.as_str() {
            action::NOTIFY_SUCCESS if message.seq == auth_sequence => return Ok(()),
            action::NOTIFY_ERROR => {
                return Err(Error::AuthenticationFailed(message.data_text()));
            }
            _ => {}
        }
    }
}

async fn next_wire(reader: &mut SocketReader) -> Result<Option<WireMessage>> {
    loop {
        match reader.next().await {
            Some(Ok(Message::Text(text))) => {
                return serde_json::from_str(&text).map(Some).map_err(Error::from);
            }
            Some(Ok(Message::Binary(bytes))) => {
                return serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(Error::from);
            }
            Some(Ok(Message::Close(_))) | None => return Ok(None),
            Some(Ok(_)) => continue,
            Some(Err(error)) => return Err(Error::Connection(error.to_string())),
        }
    }
}

async fn run_writer(
    mut writer: futures_util::stream::SplitSink<Socket, Message>,
    mut outbound: mpsc::Receiver<String>,
    shared: Arc<Shared>,
    heartbeat_interval: Duration,
) {
    let heartbeat_start = tokio::time::Instant::now() + heartbeat_interval;
    let mut heartbeat = tokio::time::interval_at(heartbeat_start, heartbeat_interval);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let heartbeat_message = match serde_json::to_string(&WireMessage::heartbeat()) {
        Ok(message) => message,
        Err(error) => {
            close_connection(&shared, error.to_string());
            return;
        }
    };

    let reason = loop {
        tokio::select! {
            biased;
            _ = shared.cancellation.cancelled() => {
                let _ = writer.send(Message::Close(None)).await;
                return;
            }
            _ = heartbeat.tick() => {
                if let Err(error) = writer.send(Message::Text(heartbeat_message.clone().into())).await {
                    break error.to_string();
                }
            }
            message = outbound.recv() => {
                let Some(message) = message else {
                    break "outbound queue closed".to_string();
                };
                if let Err(error) = writer.send(Message::Text(message.into())).await {
                    break error.to_string();
                }
            }
        }
    };
    close_connection(&shared, reason);
}

async fn run_reader(mut reader: SocketReader, shared: Arc<Shared>) {
    let reason = loop {
        tokio::select! {
            biased;
            _ = shared.cancellation.cancelled() => return,
            message = next_wire(&mut reader) => {
                match message {
                    Ok(Some(message)) => dispatch_message(&shared, message),
                    Ok(None) => break "server closed WebSocket".to_string(),
                    Err(Error::Json(error)) => {
                        emit(&shared, Event::ProtocolError(ProtocolError {
                            message: error.to_string(),
                        }));
                    }
                    Err(error) => break error.to_string(),
                }
            }
        }
    };
    close_connection(&shared, reason);
}

fn dispatch_message(shared: &Arc<Shared>, message: WireMessage) {
    match message.action.as_str() {
        action::CHAT => decode_and_emit(shared, &message, Event::Chat),
        action::GROUP => decode_and_emit(shared, &message, Event::Group),
        action::GROUP_NOTIFY => {
            emit(
                shared,
                Event::GroupNotification(message.data.unwrap_or(Value::Null)),
            );
        }
        action::CUSTOM => decode_and_emit(shared, &message, Event::Custom),
        action::ACK_MESSAGE => match message.decode_data::<AckMessage>() {
            Ok(ack) => {
                let pending = shared.pending().remove(&ack.client_message_id);
                if let Some(pending) = pending {
                    let _ = pending.sender.send(Ok(ack.clone()));
                }
                emit(shared, Event::ServerAck(ack));
            }
            Err(error) => protocol_error(shared, error),
        },
        action::ACK_NOTIFY => decode_and_emit(shared, &message, Event::Delivered),
        action::NOTIFY_ERROR | action::NOTIFY_FORBIDDEN => {
            let server_error = ServerError {
                action: message.action.clone(),
                message: message.data_text(),
            };
            reject_all_pending(shared, || Error::Server {
                action: server_error.action.clone(),
                message: server_error.message.clone(),
            });
            if message.action == action::NOTIFY_FORBIDDEN {
                emit(shared, Event::Forbidden(server_error));
            } else {
                emit(shared, Event::ServerError(server_error));
            }
        }
        action::NOTIFY_KICKOUT => {
            match message.decode_data::<KickOutNotify>() {
                Ok(notification) => emit(shared, Event::KickedOut(notification)),
                Err(error) => protocol_error(shared, error),
            }
            close_connection(shared, "kicked out by server".into());
        }
        // Heartbeats and successful operation notifications need no client reply.
        action::HEARTBEAT | action::NOTIFY_SUCCESS => {}
        _ => emit(shared, Event::Raw(message)),
    }
}

fn decode_and_emit<T>(shared: &Arc<Shared>, message: &WireMessage, event: impl FnOnce(T) -> Event)
where
    T: serde::de::DeserializeOwned,
{
    match message.decode_data::<T>() {
        Ok(data) => emit(shared, event(data)),
        Err(error) => protocol_error(shared, error),
    }
}

fn protocol_error(shared: &Arc<Shared>, error: Error) {
    emit(
        shared,
        Event::ProtocolError(ProtocolError {
            message: error.to_string(),
        }),
    );
}

fn emit(shared: &Arc<Shared>, event: Event) {
    let _ = shared.events.send(event);
}

fn close_connection(shared: &Arc<Shared>, reason: String) {
    if !shared.connected.swap(false, Ordering::AcqRel) {
        return;
    }
    shared.cancellation.cancel();
    reject_all_pending(shared, || Error::ConnectionClosed);
    emit(shared, Event::ConnectionClosed(ConnectionClosed { reason }));
}

fn reject_all_pending(shared: &Arc<Shared>, error: impl Fn() -> Error) {
    let pending = std::mem::take(&mut *shared.pending());
    for (_, pending) in pending {
        let _ = pending.sender.send(Err(error()));
    }
}
