use crate::error::{Error, Result};
use crate::protocol::{
    AckMessage, AckNotify, AckRequest, AuthenticateRequest, ChatMessage, CustomMessage,
    KickOutNotify, ServerHello, WireMessage, action,
};
use crate::transport::{Frame, FrameReader, FrameWriter, Transport};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval_at, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_HEARTBEAT_INTERVAL: u64 = 30;
const OUTBOUND_QUEUE_SIZE: usize = 256;

/// Why a connection ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseCause {
    /// [`GlideClient::disconnect`] was called or the client was dropped.
    Client,
    /// The server closed the WebSocket.
    Peer,
    /// The transport failed.
    Transport,
    /// The server sent `notify.kickout`.
    KickedOut,
}

#[derive(Clone)]
pub struct ClientConfig {
    pub server_url: String,
    /// A new version 2 credential issued by the business backend. Credentials
    /// must not be generated in the client or reused after reconnecting.
    pub credential: String,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    /// Transport used to reach `server_url`.
    pub transport: Arc<dyn Transport>,
}

impl ClientConfig {
    /// Uses the default WebSocket transport.
    #[cfg(feature = "ws")]
    pub fn new(server_url: impl Into<String>, credential: impl Into<String>) -> Self {
        Self::with_transport(
            server_url,
            credential,
            Arc::new(crate::ws::WebSocketTransport),
        )
    }

    /// Uses a caller-supplied transport.
    pub fn with_transport(
        server_url: impl Into<String>,
        credential: impl Into<String>,
        transport: Arc<dyn Transport>,
    ) -> Self {
        Self {
            server_url: server_url.into(),
            credential: credential.into(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            transport,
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
            .finish_non_exhaustive()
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
    sender: oneshot::Sender<Result<AckMessage>>,
}

struct Shared {
    outbound: mpsc::Sender<Frame>,
    pending: Mutex<HashMap<String, Pending>>,
    events: mpsc::UnboundedSender<Event>,
    connected: AtomicBool,
    cancellation: CancellationToken,
    sequence: AtomicI64,
    request_timeout: Duration,
    close_cause: OnceLock<CloseCause>,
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

/// One authenticated Glide IM WebSocket connection.
///
/// The client owns its connection. Dropping it closes the connection and causes
/// pending send operations to finish with an error.
///
/// Inbound events are delivered through the single receiver returned by
/// [`GlideClient::connect`]. Every event is delivered in order for as long as
/// the receiver is alive; a receiver that is not read grows an in-memory queue
/// rather than losing events. Fan out from that receiver if several consumers
/// are needed.
pub struct GlideClient {
    shared: Arc<Shared>,
    server_hello: ServerHello,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl GlideClient {
    /// Connects, waits for the server hello, authenticates with the version 2
    /// credential in `config`, and returns the client with its event receiver.
    ///
    /// The credential must be freshly issued. This function can be called again
    /// with a new credential to open a new connection.
    pub async fn connect(config: ClientConfig) -> Result<(Self, mpsc::UnboundedReceiver<Event>)> {
        config.validate()?;

        let (mut writer, mut reader) = timeout(
            config.connect_timeout,
            config.transport.connect(&config.server_url),
        )
        .await
        .map_err(|_| Error::Timeout("WebSocket connect"))??;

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
            .send(Frame::Text(serde_json::to_string(&authenticate)?))
            .await?;

        timeout(
            config.request_timeout,
            wait_for_auth(&mut reader, auth_sequence),
        )
        .await
        .map_err(|_| Error::Timeout("authentication"))??;

        let (outbound, outbound_receiver) = mpsc::channel(OUTBOUND_QUEUE_SIZE);
        let (events, event_receiver) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            outbound,
            pending: Mutex::new(HashMap::new()),
            events,
            connected: AtomicBool::new(true),
            cancellation: CancellationToken::new(),
            // Authentication used sequence 1.
            sequence: AtomicI64::new(auth_sequence + 1),
            request_timeout: config.request_timeout,
            close_cause: OnceLock::new(),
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

        let client = Self {
            shared,
            server_hello,
            tasks: Mutex::new(vec![writer_task, reader_task]),
        };
        Ok((client, event_receiver))
    }

    pub fn server_hello(&self) -> &ServerHello {
        &self.server_hello
    }

    pub fn is_connected(&self) -> bool {
        self.shared.connected.load(Ordering::Acquire)
    }

    /// The cause of a finished connection, or `None` while it is still open.
    pub fn close_cause(&self) -> Option<CloseCause> {
        self.shared.close_cause.get().copied()
    }

    /// Resolves when the connection has closed, for any reason.
    pub fn closed(&self) -> impl Future<Output = ()> + Send + use<> {
        self.shared.cancellation.clone().cancelled_owned()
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
    /// must retain the original client message ID, target and content. The
    /// service acknowledges a resend but does not store it again.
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
        close_connection(
            &self.shared,
            CloseCause::Client,
            "client disconnected".into(),
        );
    }

    /// Waits for connection tasks to finish after disconnecting. Dropping the
    /// client is also sufficient when an orderly join is not needed.
    pub async fn wait_closed(&self) {
        let tasks = {
            let mut tasks = self.tasks.lock().unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut *tasks)
        };
        for task in tasks {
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

        if self
            .shared
            .outbound
            .send(Frame::Text(encoded))
            .await
            .is_err()
        {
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
            .send(Frame::Text(serde_json::to_string(&wire)?))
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

async fn wait_for_hello(reader: &mut Box<dyn FrameReader>) -> Result<ServerHello> {
    loop {
        let Some(message) = next_wire(reader).await? else {
            return Err(Error::ConnectionClosed);
        };
        if message.action == action::HELLO {
            return message.decode_data().map_err(Error::decode);
        }
    }
}

async fn wait_for_auth(reader: &mut Box<dyn FrameReader>, auth_sequence: i64) -> Result<()> {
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

async fn next_wire(reader: &mut Box<dyn FrameReader>) -> Result<Option<WireMessage>> {
    match reader.next_frame().await? {
        Some(Frame::Text(text)) => serde_json::from_str(&text).map(Some).map_err(Error::from),
        Some(Frame::Binary(bytes)) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(Error::from),
        None => Ok(None),
    }
}

async fn run_writer(
    mut writer: Box<dyn FrameWriter>,
    mut outbound: mpsc::Receiver<Frame>,
    shared: Arc<Shared>,
    heartbeat_interval: Duration,
) {
    let heartbeat_start = tokio::time::Instant::now() + heartbeat_interval;
    let mut heartbeat = interval_at(heartbeat_start, heartbeat_interval);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let heartbeat_message = match serde_json::to_string(&WireMessage::heartbeat()) {
        Ok(message) => Frame::Text(message),
        Err(error) => {
            close_connection(&shared, CloseCause::Transport, error.to_string());
            return;
        }
    };

    let reason = loop {
        tokio::select! {
            biased;
            _ = shared.cancellation.cancelled() => {
                writer.close().await;
                return;
            }
            _ = heartbeat.tick() => {
                if let Err(error) = writer.send(heartbeat_message.clone()).await {
                    break error.to_string();
                }
            }
            message = outbound.recv() => {
                let Some(message) = message else {
                    break "outbound queue closed".to_string();
                };
                if let Err(error) = writer.send(message).await {
                    break error.to_string();
                }
            }
        }
    };
    close_connection(&shared, CloseCause::Transport, reason);
}

async fn run_reader(mut reader: Box<dyn FrameReader>, shared: Arc<Shared>) {
    let outcome = loop {
        tokio::select! {
            biased;
            _ = shared.cancellation.cancelled() => return,
            message = next_wire(&mut reader) => {
                match message {
                    Ok(Some(message)) => dispatch_message(&shared, message),
                    Ok(None) => break (CloseCause::Peer, "server closed WebSocket".to_string()),
                    Err(Error::Json(error)) => {
                        emit(&shared, Event::ProtocolError(ProtocolError {
                            message: error.to_string(),
                        }));
                    }
                    Err(error) => break (CloseCause::Transport, error.to_string()),
                }
            }
        }
    };
    close_connection(&shared, outcome.0, outcome.1);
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
            Err(error) => protocol_error(shared, Error::decode(error)),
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
                Err(error) => protocol_error(shared, Error::decode(error)),
            }
            close_connection(shared, CloseCause::KickedOut, "kicked out by server".into());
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
        Err(error) => protocol_error(shared, Error::decode(error)),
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

/// Queues an event for the single event consumer. The queue is unbounded so
/// that events are never dropped; the consumer must keep reading. The channel
/// closes when the connection state is released, after which a send error is
/// expected and there is nothing left to deliver.
fn emit(shared: &Arc<Shared>, event: Event) {
    let _ = shared.events.send(event);
}

fn close_connection(shared: &Arc<Shared>, cause: CloseCause, reason: String) {
    if !shared.connected.swap(false, Ordering::AcqRel) {
        return;
    }
    let _ = shared.close_cause.set(cause);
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
