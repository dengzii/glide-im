use crate::protocol::ChatMessage;
use crate::store::{
    self, Conversation, Direction, InsertResult, MessageState, NewMessage, StoredMessage,
};
use crate::{Error, Event, MessageStore, OutgoingMessage, ProtocolError, Result};
use glide_im_core::GlideClient as CoreClient;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex as AsyncMutex, broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "reconnect")]
use glide_im_connection::{
    ConnectionManager, ConnectionState, CredentialProvider, ReconnectPolicy,
};

/// Default number of attempts to send a direct message.
const DEFAULT_MAX_SEND_ATTEMPTS: u32 = 3;
const SEND_QUEUE_SIZE: usize = 256;
/// Per-subscriber event buffer. Slow subscribers skip older events; the
/// client itself never skips events before they are persisted.
const EVENT_QUEUE_SIZE: usize = 1024;

/// Configuration for [`GlideClient::connect`].
#[derive(Clone)]
pub struct ClientConfig {
    pub server_url: String,
    /// A new version 2 credential issued by the business backend. Ignored when
    /// a credential provider is set.
    pub credential: String,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    store: Option<Arc<dyn MessageStore>>,
    auto_acknowledge: bool,
    max_send_attempts: u32,
    #[cfg(feature = "reconnect")]
    credential_provider: Option<Arc<dyn CredentialProvider>>,
    #[cfg(feature = "reconnect")]
    reconnect_policy: ReconnectPolicy,
}

impl ClientConfig {
    pub fn new(server_url: impl Into<String>, credential: impl Into<String>) -> Self {
        let core = glide_im_core::ClientConfig::new(server_url, credential);
        Self {
            server_url: core.server_url,
            credential: core.credential,
            connect_timeout: core.connect_timeout,
            request_timeout: core.request_timeout,
            store: None,
            auto_acknowledge: true,
            max_send_attempts: DEFAULT_MAX_SEND_ATTEMPTS,
            #[cfg(feature = "reconnect")]
            credential_provider: None,
            #[cfg(feature = "reconnect")]
            reconnect_policy: ReconnectPolicy::default(),
        }
    }

    /// Persists messages and de-duplicates incoming ones through `store`.
    pub fn with_store(mut self, store: Arc<dyn MessageStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// Acknowledges each newly stored direct message after it is persisted.
    /// Without a store, every received direct message is acknowledged.
    /// Default: on. Turn off to acknowledge manually with
    /// [`GlideClient::acknowledge`].
    pub fn with_auto_acknowledge(mut self, auto_acknowledge: bool) -> Self {
        self.auto_acknowledge = auto_acknowledge;
        self
    }

    /// Sets how many times a direct message is sent before it fails. Later
    /// attempts use the protocol's resend action with the same client message
    /// ID. Must be at least 1. Default: 3. Group messages are sent once.
    pub fn with_max_send_attempts(mut self, max_send_attempts: u32) -> Self {
        self.max_send_attempts = max_send_attempts;
        self
    }

    /// Reconnects automatically after a connection is lost, obtaining a new
    /// credential from `provider` for every connection. Requires the
    /// `reconnect` feature, which is enabled by default.
    #[cfg(feature = "reconnect")]
    pub fn with_credential_provider(mut self, provider: Arc<dyn CredentialProvider>) -> Self {
        self.credential_provider = Some(provider);
        self
    }

    /// Sets the reconnect schedule. Only applies with a credential provider.
    #[cfg(feature = "reconnect")]
    pub fn with_reconnect_policy(mut self, policy: ReconnectPolicy) -> Self {
        self.reconnect_policy = policy;
        self
    }

    fn validate(&self) -> Result<()> {
        if self.max_send_attempts == 0 {
            return Err(Error::InvalidArgument(
                "max_send_attempts must be at least 1".into(),
            ));
        }
        Ok(())
    }

    #[cfg(feature = "reconnect")]
    fn credential_provider(&self) -> Option<Arc<dyn CredentialProvider>> {
        self.credential_provider.clone()
    }

    fn core_config(&self, credential: String) -> glide_im_core::ClientConfig {
        glide_im_core::ClientConfig {
            server_url: self.server_url.clone(),
            credential,
            connect_timeout: self.connect_timeout,
            request_timeout: self.request_timeout,
            transport: Arc::new(glide_im_core::ws::WebSocketTransport),
        }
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
            .field("store", &self.store.is_some())
            .field("auto_acknowledge", &self.auto_acknowledge)
            .field("max_send_attempts", &self.max_send_attempts)
            .finish_non_exhaustive()
    }
}

/// How a connection is kept: a single connection, or a reconnecting manager.
#[derive(Clone)]
enum Link {
    #[cfg(feature = "reconnect")]
    Managed(Arc<ConnectionManager>),
    Single(Arc<CoreClient>),
}

impl Link {
    /// The connection to send on, waiting for a reconnection if necessary.
    async fn client(&self) -> Result<Arc<CoreClient>> {
        match self {
            #[cfg(feature = "reconnect")]
            Self::Managed(manager) => {
                manager.wait_connected().await?;
                manager.client().ok_or(Error::ConnectionClosed)
            }
            Self::Single(client) => {
                if client.is_connected() {
                    Ok(Arc::clone(client))
                } else {
                    Err(Error::ConnectionClosed)
                }
            }
        }
    }

    /// The connection to use right now, if one is authenticated.
    fn current(&self) -> Option<Arc<CoreClient>> {
        match self {
            #[cfg(feature = "reconnect")]
            Self::Managed(manager) => manager.client(),
            Self::Single(client) => Some(Arc::clone(client)),
        }
        .filter(|client| client.is_connected())
    }

    fn disconnect(&self) {
        match self {
            #[cfg(feature = "reconnect")]
            Self::Managed(manager) => manager.disconnect(),
            Self::Single(client) => client.disconnect(),
        }
    }

    async fn wait_closed(&self) {
        match self {
            #[cfg(feature = "reconnect")]
            Self::Managed(manager) => manager.wait_closed().await,
            Self::Single(client) => client.wait_closed().await,
        }
    }
}

#[derive(Clone, Copy)]
enum SendAction {
    Chat,
    Group,
}

struct Job {
    action: SendAction,
    to: String,
    ticket: String,
    message: OutgoingMessage,
    reply: oneshot::Sender<Result<glide_im_core::protocol::AckMessage>>,
}

struct Shared {
    link: Link,
    outbound: mpsc::Sender<Job>,
    events: broadcast::Sender<Event>,
    store: Option<Arc<dyn MessageStore>>,
    cancellation: CancellationToken,
    auto_acknowledge: bool,
    max_send_attempts: u32,
}

/// A full Glide IM client.
///
/// The client owns its connection. Dropping it closes the connection and
/// causes pending send operations to finish with an error.
///
/// Inbound events are processed once, in order: received direct messages are
/// persisted and acknowledged, and delivery notifications update stored
/// messages. Only then is each event broadcast to [`GlideClient::subscribe`]
/// receivers.
pub struct GlideClient {
    shared: Arc<Shared>,
    event_receiver: AsyncMutex<broadcast::Receiver<Event>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl GlideClient {
    /// Connects and authenticates before returning.
    ///
    /// With a store, outgoing messages that were queued or in flight when a
    /// previous run stopped are marked [`MessageState::Failed`], because
    /// whether the service accepted them is unknown.
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        config.validate()?;
        let (link, receiver) = open(&config).await?;
        if let Some(store) = &config.store {
            store.fail_interrupted().await.map_err(storage)?;
        }

        let (outbound, outbound_receiver) = mpsc::channel(SEND_QUEUE_SIZE);
        let (events, event_receiver) = broadcast::channel(EVENT_QUEUE_SIZE);
        let shared = Arc::new(Shared {
            link,
            outbound,
            events,
            store: config.store.clone(),
            cancellation: CancellationToken::new(),
            auto_acknowledge: config.auto_acknowledge,
            max_send_attempts: config.max_send_attempts,
        });
        let sender = tokio::spawn(run_sender(Arc::clone(&shared), outbound_receiver));
        let ingest = tokio::spawn(run_ingest(Arc::clone(&shared), receiver));

        Ok(Self {
            shared,
            event_receiver: AsyncMutex::new(event_receiver),
            tasks: Mutex::new(vec![sender, ingest]),
        })
    }

    /// Returns another receiver for all events emitted after this call. Slow
    /// receivers may observe lag errors in `recv`; use this directly when
    /// custom overflow handling is required.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.shared.events.subscribe()
    }

    /// Receives the next event on the client's default receiver. Lagged events
    /// are skipped. Events are only skipped here, after they have already been
    /// persisted.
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

    pub fn is_connected(&self) -> bool {
        self.shared.link.current().is_some()
    }

    /// The state of the reconnecting connection, or `None` for a client
    /// without a credential provider.
    #[cfg(feature = "reconnect")]
    pub fn connection_state(&self) -> Option<ConnectionState> {
        match &self.shared.link {
            Link::Managed(manager) => Some(manager.state()),
            Link::Single(_) => None,
        }
    }

    /// The server hello of the current connection.
    pub fn server_hello(&self) -> Option<glide_im_core::protocol::ServerHello> {
        self.shared
            .link
            .current()
            .map(|client| client.server_hello().clone())
    }

    /// The configured store.
    pub fn store(&self) -> Option<&Arc<dyn MessageStore>> {
        self.shared.store.as_ref()
    }

    /// Sends a direct message and waits for `ack.message`. This ACK means that
    /// the IM service accepted the message, not that the peer received or read it.
    ///
    /// If the outcome of an attempt is unknown, because the connection closed
    /// or no ACK arrived, the message is resent with the same client message
    /// ID up to the configured number of attempts. The service does not store
    /// a resent message again, so a resent message may be missing from the
    /// server-side history if its first attempt never arrived.
    pub async fn send_chat(
        &self,
        to: impl Into<String>,
        ticket: impl Into<String>,
        message: OutgoingMessage,
    ) -> Result<glide_im_core::protocol::AckMessage> {
        self.enqueue(SendAction::Chat, to.into(), ticket.into(), message)
            .await
    }

    /// Sends a group/channel message and waits for the server ACK. The message
    /// is sent once: the protocol has no resend action for groups, and the
    /// service would store a repeated send as a second message.
    pub async fn send_group(
        &self,
        channel_id: impl Into<String>,
        ticket: impl Into<String>,
        message: OutgoingMessage,
    ) -> Result<glide_im_core::protocol::AckMessage> {
        self.enqueue(SendAction::Group, channel_id.into(), ticket.into(), message)
            .await
    }

    /// Resends a stored direct message with the protocol's resend action and
    /// the original client message ID. Use it for messages that ended in
    /// [`MessageState::Failed`], for example after the application restarted.
    pub async fn resend_message(
        &self,
        message_id: i64,
        ticket: impl Into<String>,
    ) -> Result<glide_im_core::protocol::AckMessage> {
        let store = self.required_store()?;
        let message = store
            .message(message_id)
            .await
            .map_err(storage)?
            .ok_or_else(|| Error::InvalidArgument(format!("no stored message {message_id}")))?;
        if message.direction != Direction::Outgoing {
            return Err(Error::InvalidArgument(format!(
                "stored message {message_id} is not outgoing"
            )));
        }
        let client = self.shared.link.client().await?;
        let ack = client
            .resend_chat(
                message.conversation_id.clone(),
                ticket,
                OutgoingMessage::with_id(
                    message.client_message_id.clone(),
                    message.message_type,
                    message.content,
                ),
            )
            .await?;
        store
            .set_state(&message.client_message_id, MessageState::Sent, ack.mid)
            .await
            .map_err(storage)?;
        Ok(ack)
    }

    /// Sends a custom instant message. The server forwards it without storing
    /// it in chat history and does not return a message ACK.
    pub async fn send_custom(
        &self,
        to: impl Into<String>,
        message: glide_im_core::protocol::CustomMessage,
    ) -> Result<()> {
        let client = self.shared.link.client().await?;
        client.send_custom(to, message).await
    }

    /// Confirms receipt of a direct message. This produces `ack.notify` for the
    /// original sender; it is not a read receipt.
    ///
    /// Unnecessary with automatic acknowledgement, which is on by default.
    pub async fn acknowledge(&self, message: &ChatMessage) -> Result<()> {
        let client = self.shared.link.client().await?;
        client.acknowledge(message).await
    }

    /// Returns up to `limit` messages of a direct conversation in ascending
    /// order, ending just before `before`. Pass `None` to start at the newest.
    pub async fn messages(
        &self,
        conversation_id: &str,
        before: Option<i64>,
        limit: usize,
    ) -> Result<Vec<StoredMessage>> {
        self.required_store()?
            .messages(conversation_id, before, limit)
            .await
            .map_err(storage)
    }

    /// Returns conversations ordered by their newest message.
    pub async fn conversations(&self) -> Result<Vec<Conversation>> {
        self.required_store()?
            .conversations()
            .await
            .map_err(storage)
    }

    pub fn disconnect(&self) {
        self.shared.cancellation.cancel();
        self.shared.link.disconnect();
    }

    /// Waits for the client's background work to finish after disconnecting.
    /// Dropping the client is also sufficient when an orderly join is not
    /// needed. Events that were received but not yet processed are discarded.
    pub async fn wait_closed(&self) {
        // The ingest task owns the event stream and ends on cancellation. It
        // is joined first so that a connection still forwarding events to it
        // is not left waiting for a reader.
        let tasks = {
            let mut tasks = self.tasks.lock().unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut *tasks)
        };
        for task in tasks {
            let _ = task.await;
        }
        self.shared.link.wait_closed().await;
    }

    fn required_store(&self) -> Result<&Arc<dyn MessageStore>> {
        self.shared
            .store
            .as_ref()
            .ok_or_else(|| Error::InvalidArgument("no message store is configured".into()))
    }

    async fn enqueue(
        &self,
        action: SendAction,
        to: String,
        ticket: String,
        message: OutgoingMessage,
    ) -> Result<glide_im_core::protocol::AckMessage> {
        if to.is_empty() {
            return Err(Error::InvalidArgument("message target is empty".into()));
        }
        if message.client_message_id.is_empty() {
            return Err(Error::InvalidArgument("client_message_id is empty".into()));
        }
        if let Some(store) = &self.shared.store {
            store
                .insert_outgoing(NewMessage {
                    client_message_id: Some(message.client_message_id.clone()),
                    direction: Direction::Outgoing,
                    conversation_id: to.clone(),
                    from: String::new(),
                    to: to.clone(),
                    mid: 0,
                    seq: 0,
                    message_type: message.message_type,
                    content: message.content.clone(),
                    send_at: now_millis(),
                    state: MessageState::Queued,
                })
                .await
                .map_err(storage)?;
        }

        let (reply, receiver) = oneshot::channel();
        self.shared
            .outbound
            .send(Job {
                action,
                to,
                ticket,
                message,
                reply,
            })
            .await
            .map_err(|_| Error::ConnectionClosed)?;
        receiver.await.map_err(|_| Error::ConnectionClosed)?
    }
}

impl Drop for GlideClient {
    fn drop(&mut self) {
        self.disconnect();
    }
}

/// Inbound events from the connection. A single connection hands over its own
/// unbounded receiver; a reconnecting manager forwards into a bounded channel.
enum EventStream {
    Single(mpsc::UnboundedReceiver<Event>),
    #[cfg(feature = "reconnect")]
    Forwarded(mpsc::Receiver<Event>),
}

impl EventStream {
    async fn recv(&mut self) -> Option<Event> {
        match self {
            Self::Single(receiver) => receiver.recv().await,
            #[cfg(feature = "reconnect")]
            Self::Forwarded(receiver) => receiver.recv().await,
        }
    }
}

async fn open(config: &ClientConfig) -> Result<(Link, EventStream)> {
    #[cfg(feature = "reconnect")]
    if let Some(provider) = config.credential_provider() {
        let (manager, receiver) = ConnectionManager::connect(
            config.core_config(String::new()),
            provider,
            config.reconnect_policy.clone(),
        )
        .await?;
        return Ok((Link::Managed(manager), EventStream::Forwarded(receiver)));
    }

    let (client, receiver) =
        CoreClient::connect(config.core_config(config.credential.clone())).await?;
    Ok((
        Link::Single(Arc::new(client)),
        EventStream::Single(receiver),
    ))
}

async fn run_ingest(shared: Arc<Shared>, mut receiver: EventStream) {
    loop {
        let event = tokio::select! {
            biased;
            _ = shared.cancellation.cancelled() => break,
            event = receiver.recv() => match event {
                Some(event) => event,
                None => break,
            },
        };
        shared.absorb(&event).await;
        let _ = shared.events.send(event);
    }
}

async fn run_sender(shared: Arc<Shared>, mut jobs: mpsc::Receiver<Job>) {
    loop {
        let job = tokio::select! {
            biased;
            _ = shared.cancellation.cancelled() => break,
            job = jobs.recv() => match job { Some(job) => job, None => break },
        };
        let result = shared
            .deliver(job.action, &job.to, &job.ticket, job.message)
            .await;
        // A dropped receiver means the caller no longer waits for the reply.
        let _ = job.reply.send(result);
    }
}

impl Shared {
    /// Applies an incoming event to the store before it is broadcast.
    async fn absorb(&self, event: &Event) {
        let Some(store) = &self.store else {
            if let Event::Chat(chat) = event {
                self.acknowledge(chat).await;
            }
            return;
        };
        match event {
            Event::Chat(chat) => match store
                .insert_incoming(NewMessage {
                    client_message_id: Some(chat.client_message_id.clone()),
                    direction: Direction::Incoming,
                    conversation_id: chat.from.clone(),
                    from: chat.from.clone(),
                    to: chat.to.clone(),
                    mid: chat.mid,
                    seq: chat.seq,
                    message_type: chat.message_type,
                    content: chat.content.clone(),
                    send_at: chat.send_at,
                    state: MessageState::Received,
                })
                .await
            {
                // A duplicate was acknowledged when it was first stored.
                Ok(InsertResult::Inserted(_)) => self.acknowledge(chat).await,
                Ok(InsertResult::Duplicate) => {}
                Err(error) => {
                    // The message is still broadcast, but it is not
                    // acknowledged as received while it is not safely stored.
                    self.report(format!("storing a received message failed: {error}"));
                }
            },
            Event::Delivered(notification) => {
                let updated = store
                    .set_state(
                        &notification.client_message_id,
                        MessageState::Delivered,
                        notification.mid,
                    )
                    .await;
                // Notifications for messages sent without a store are expected.
                if let Err(error) = updated
                    && !error.is_unknown_message()
                {
                    self.report(format!("updating a sent message failed: {error}"));
                }
            }
            _ => {}
        }
    }

    async fn acknowledge(&self, chat: &ChatMessage) {
        if !self.auto_acknowledge {
            return;
        }
        // A failed acknowledgement leaves the sender's message in its "sent"
        // state; the message itself is already stored.
        if let Some(client) = self.link.current() {
            let _ = client.acknowledge(chat).await;
        }
    }

    fn report(&self, message: impl Into<String>) {
        let _ = self.events.send(Event::ProtocolError(ProtocolError {
            message: message.into(),
        }));
    }

    async fn deliver(
        &self,
        action: SendAction,
        to: &str,
        ticket: &str,
        message: OutgoingMessage,
    ) -> Result<glide_im_core::protocol::AckMessage> {
        let client_message_id = message.client_message_id.clone();
        if let Some(store) = &self.store {
            store
                .set_state(&client_message_id, MessageState::Sending, 0)
                .await
                .map_err(storage)?;
        }
        let result = self.attempt(action, to, ticket, message).await;
        if let Some(store) = &self.store {
            let (state, mid) = match &result {
                Ok(ack) => (MessageState::Sent, ack.mid),
                Err(_) => (MessageState::Failed, 0),
            };
            if let Err(error) = store.set_state(&client_message_id, state, mid).await {
                self.report(format!("updating a sent message failed: {error}"));
            }
        }
        result
    }

    async fn attempt(
        &self,
        action: SendAction,
        to: &str,
        ticket: &str,
        message: OutgoingMessage,
    ) -> Result<glide_im_core::protocol::AckMessage> {
        let mut attempts = 1;
        loop {
            let client = self.link.client().await?;
            let initial = attempts == 1;
            let outcome = match (action, initial) {
                (SendAction::Chat, true) => client.send_chat(to, ticket, message.clone()).await,
                (SendAction::Chat, false) => client.resend_chat(to, ticket, message.clone()).await,
                (SendAction::Group, _) => client.send_group(to, ticket, message.clone()).await,
            };
            match outcome {
                Ok(ack) => return Ok(ack),
                // The service may or may not have accepted the message.
                Err(error @ (Error::ConnectionClosed | Error::Timeout(_))) => {
                    attempts += 1;
                    if matches!(action, SendAction::Group) || attempts > self.max_send_attempts {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}

fn storage(error: store::Error) -> Error {
    Error::Storage(error.0)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            elapsed.as_millis().min(i64::MAX as u128) as i64
        })
}
