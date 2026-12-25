//! Connection management for Glide IM.
//!
//! [`ConnectionManager`] keeps exactly one [`GlideClient`] connection open,
//! reconnects it with exponential backoff after network failures, and obtains a
//! fresh credential for every connection through a [`CredentialProvider`].
//!
//! Authentication failures, including a rejected or replayed credential, end
//! the manager: only the business backend can issue a new credential, so
//! retrying the same one cannot succeed.

use futures_util::{FutureExt, future::BoxFuture};
use glide_im_core::{ClientConfig, CloseCause, Error, Event, GlideClient, Result};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

/// Queue for events of all connections, old and new. The consumer reads this
/// single stream in order.
const EVENT_QUEUE_SIZE: usize = 1024;

/// Supplies a fresh version 2 credential for each new connection.
///
/// Credentials come from the business backend and must never be generated in
/// the client or reused.
pub trait CredentialProvider: Send + Sync + 'static {
    fn credential(&self) -> BoxFuture<'_, Result<String>>;
}

/// Blanket implementation so an async closure can be used as a provider.
impl<F, Fut> CredentialProvider for F
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<String>> + Send + 'static,
{
    fn credential(&self) -> BoxFuture<'_, Result<String>> {
        self().boxed()
    }
}

/// A single fixed credential. It authenticates one connection only.
///
/// Requesting a second credential fails, because the service rejects a
/// replayed credential. Supply another [`CredentialProvider`] to reconnect.
pub struct StaticCredentialProvider {
    credential: String,
    used: AtomicBool,
}

impl StaticCredentialProvider {
    pub fn new(credential: impl Into<String>) -> Self {
        Self {
            credential: credential.into(),
            used: AtomicBool::new(false),
        }
    }
}

impl CredentialProvider for StaticCredentialProvider {
    fn credential(&self) -> BoxFuture<'_, Result<String>> {
        let result = if self.used.swap(true, Ordering::AcqRel) {
            Err(Error::InvalidArgument(
                "the static credential was already used; supply a CredentialProvider to reconnect"
                    .into(),
            ))
        } else {
            Ok(self.credential.clone())
        };
        Box::pin(async move { result })
    }
}

/// When and how often a dropped connection is retried.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconnectPolicy {
    /// Delay before the first retry.
    pub initial_delay: Duration,
    /// Upper bound for the exponentially growing delay.
    pub max_delay: Duration,
    /// Number of retries after a lost connection. `None` retries until the
    /// manager is disconnected; `Some(0)` disables reconnection.
    pub max_attempts: Option<u32>,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            max_attempts: None,
        }
    }
}

impl ReconnectPolicy {
    pub fn disabled() -> Self {
        Self {
            max_attempts: Some(0),
            ..Self::default()
        }
    }
}

/// Lifecycle of the managed connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    Connecting,
    Connected,
    /// A connection was lost and the next attempt is scheduled.
    Reconnecting {
        attempt: u32,
        delay: Duration,
    },
    /// No further connection attempts will be made.
    Closed {
        reason: String,
    },
}

impl ConnectionState {
    pub fn is_connected(&self) -> bool {
        matches!(self, Self::Connected)
    }

    pub fn is_closed(&self) -> bool {
        matches!(self, Self::Closed { .. })
    }
}

/// Owns one connection at a time and reconnects it after network failures.
///
/// Dropping the manager closes the connection and stops reconnection.
///
/// The handle and its background task share internal state, but only the handle
/// owns the task. That keeps the two from keeping each other alive, so dropping
/// the handle really does release the connection.
pub struct ConnectionManager {
    inner: Arc<Inner>,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

/// State shared between a [`ConnectionManager`] and its background task.
struct Inner {
    config: ClientConfig,
    credential: Arc<dyn CredentialProvider>,
    policy: ReconnectPolicy,
    current: watch::Sender<Option<Arc<GlideClient>>>,
    state: watch::Sender<ConnectionState>,
    events: mpsc::Sender<Event>,
    forwarder: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    stop: CancellationToken,
    jitter_seed: AtomicU64,
}

impl ConnectionManager {
    /// Opens the first connection and starts reconnecting it in the background.
    ///
    /// Unlike later attempts, a failure of this first connection is returned to
    /// the caller instead of being retried.
    pub async fn connect(
        config: ClientConfig,
        credential: Arc<dyn CredentialProvider>,
        policy: ReconnectPolicy,
    ) -> Result<(Arc<Self>, mpsc::Receiver<Event>)> {
        let first = credential.credential().await?;
        let (client, receiver) = GlideClient::connect(ClientConfig {
            credential: first,
            ..config.clone()
        })
        .await?;

        let (events, event_receiver) = mpsc::channel(EVENT_QUEUE_SIZE);
        let (current, _) = watch::channel(None);
        let (state, _) = watch::channel(ConnectionState::Connected);
        let inner = Arc::new(Inner {
            config,
            credential,
            policy,
            current,
            state,
            events,
            forwarder: tokio::sync::Mutex::new(None),
            stop: CancellationToken::new(),
            jitter_seed: AtomicU64::new(random_seed()),
        });
        inner.adopt(client, receiver).await;
        let runner = tokio::spawn(Arc::clone(&inner).run());
        let manager = Arc::new(Self {
            inner,
            task: tokio::sync::Mutex::new(Some(runner)),
        });
        Ok((manager, event_receiver))
    }

    /// The authenticated connection, or `None` while disconnected.
    pub fn client(&self) -> Option<Arc<GlideClient>> {
        self.inner.client()
    }

    pub fn state(&self) -> ConnectionState {
        self.inner.state.borrow().clone()
    }

    /// Observes connection state changes.
    pub fn subscribe_state(&self) -> watch::Receiver<ConnectionState> {
        self.inner.state.subscribe()
    }

    /// Resolves once a connection is authenticated, or fails with
    /// [`Error::Connection`] if the manager closes before that happens.
    pub async fn wait_connected(&self) -> Result<()> {
        self.inner.wait_connected().await
    }

    /// Closes the connection and stops reconnecting.
    pub fn disconnect(&self) {
        self.inner.stop.cancel();
        self.inner.disconnect_current();
        self.inner.finish("client disconnected");
    }

    /// Waits for the reconnect loop to stop. Call [`Self::disconnect`] first.
    pub async fn wait_closed(&self) {
        let task = self.task.lock().await.take();
        if let Some(task) = task {
            let _ = task.await;
        }
        if let Some(forwarder) = self.inner.forwarder.lock().await.take() {
            let _ = forwarder.await;
        }
    }
}

impl Drop for ConnectionManager {
    /// Closes the connection. The background task then finds the connection
    /// released and stops, which frees the shared state.
    fn drop(&mut self) {
        self.inner.stop.cancel();
        self.inner.disconnect_current();
        self.inner.current.send_replace(None);
    }
}

impl Inner {
    fn client(&self) -> Option<Arc<GlideClient>> {
        self.current.borrow().clone()
    }

    fn disconnect_current(&self) {
        // The reference is dropped before the connection can be released.
        if let Some(client) = self.client() {
            client.disconnect();
        }
    }

    async fn wait_connected(&self) -> Result<()> {
        let mut state = self.state.subscribe();
        loop {
            let current = state.borrow_and_update().clone();
            match current {
                ConnectionState::Connected => return Ok(()),
                ConnectionState::Closed { reason } => return Err(Error::Connection(reason)),
                _ => {}
            }
            if state.changed().await.is_err() {
                return Err(Error::ConnectionClosed);
            }
        }
    }

    /// Publishes a freshly authenticated connection.
    async fn adopt(&self, client: GlideClient, receiver: mpsc::UnboundedReceiver<Event>) {
        // Dropping the previous handle detaches its task; it ends once the
        // closed connection has released its event queue.
        *self.forwarder.lock().await = Some(tokio::spawn(forward(receiver, self.events.clone())));
        self.current.send_replace(Some(Arc::new(client)));
        self.publish(ConnectionState::Connected);
    }

    /// Publishes a state while the manager is open. Closed is final: once
    /// the manager is closed, a late observation from the background task
    /// must not make it look open or reconnecting again.
    fn publish(&self, state: ConnectionState) {
        if !self.state.borrow().is_closed() {
            self.state.send_replace(state);
        }
    }

    fn finish(&self, reason: impl Into<String>) {
        self.current.send_replace(None);
        self.state.send_replace(ConnectionState::Closed {
            reason: reason.into(),
        });
    }

    fn delay_for(&self, attempt: u32) -> Duration {
        let exponent = attempt.saturating_sub(1).min(16);
        let base = self
            .policy
            .initial_delay
            .saturating_mul(1_u32 << exponent)
            .min(self.policy.max_delay);
        jitter(base, &self.jitter_seed)
    }

    /// Supervises the connection opened by [`ConnectionManager::connect`], then
    /// replaces it whenever it is lost.
    async fn run(self: Arc<Self>) {
        let mut failures = 0_u32;
        let lost = match self.supervise().await {
            Outcome::Finished(reason) => {
                self.finish(reason);
                return;
            }
            Outcome::Lost => true,
        };
        while lost && !self.stop.is_cancelled() {
            self.publish(ConnectionState::Connecting);

            let failure = match self.open().await {
                Ok(()) => {
                    failures = 0;
                    // `disconnect` may have been called while connecting.
                    if self.stop.is_cancelled() {
                        self.disconnect_current();
                    }
                    match self.supervise().await {
                        // The caller asked to disconnect, or the server ended
                        // the session. Nothing is retried.
                        Outcome::Finished(reason) => {
                            self.finish(reason);
                            return;
                        }
                        Outcome::Lost => Error::ConnectionClosed,
                    }
                }
                Err(OpenFailure::Final(reason)) => {
                    self.finish(reason);
                    return;
                }
                Err(OpenFailure::Retry(error)) => error,
            };

            failures += 1;
            if self.policy.max_attempts.is_some_and(|max| failures > max) {
                self.finish(failure.to_string());
                return;
            }
            let delay = self.delay_for(failures);
            self.publish(ConnectionState::Reconnecting {
                attempt: failures,
                delay,
            });
            tokio::select! {
                _ = sleep(delay) => {}
                _ = self.stop.cancelled() => return,
            }
        }
    }

    async fn open(&self) -> std::result::Result<(), OpenFailure> {
        let credential = self.credential.credential().await.map_err(classify)?;
        let config = ClientConfig {
            credential,
            ..self.config.clone()
        };
        let (client, receiver) = GlideClient::connect(config).await.map_err(classify)?;
        self.adopt(client, receiver).await;
        Ok(())
    }

    /// Waits for the live connection to close.
    async fn supervise(&self) -> Outcome {
        // Only the notification is held, not the connection: the connection
        // must be released as soon as the handle or this method drops it.
        let closed = match self.client() {
            Some(client) => client.closed(),
            None => return Outcome::Finished("connection was released".into()),
        };
        closed.await;
        if self.stop.is_cancelled() {
            // disconnect released the connection before its cause was read.
            self.current.send_replace(None);
            return Outcome::Finished("client disconnected".into());
        }
        let cause = self.client().and_then(|client| client.close_cause());
        self.current.send_replace(None);
        match cause {
            Some(CloseCause::KickedOut) => Outcome::Finished("kicked out by server".into()),
            Some(CloseCause::Client) if self.stop.is_cancelled() => {
                Outcome::Finished("client disconnected".into())
            }
            _ => Outcome::Lost,
        }
    }
}

enum OpenFailure {
    /// Retrying cannot fix this error.
    Final(String),
    Retry(Error),
}

enum Outcome {
    Finished(String),
    Lost,
}

/// An invalid configuration or credential and a rejected authentication are
/// final. Connectivity problems and server timeouts are retried.
fn classify(error: Error) -> OpenFailure {
    match error {
        Error::InvalidArgument(_) | Error::AuthenticationFailed(_) => {
            OpenFailure::Final(error.to_string())
        }
        error => OpenFailure::Retry(error),
    }
}

async fn forward(mut events: mpsc::UnboundedReceiver<Event>, outgoing: mpsc::Sender<Event>) {
    while let Some(event) = events.recv().await {
        if outgoing.send(event).await.is_err() {
            break;
        }
    }
}

fn random_seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0x9E37_79B9_7F4A_7C15, |elapsed| elapsed.as_nanos() as u64)
}

/// Scales `base` by a pseudo-random factor between 80% and 120%, so that many
/// clients that lost a connection at the same time do not retry in lockstep.
fn jitter(base: Duration, seed: &AtomicU64) -> Duration {
    let mut state = seed.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed) | 1;
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    let percent = 80 + (state % 41);
    base.mul_f64(percent as f64 / 100.0)
}
