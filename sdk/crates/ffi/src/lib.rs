//! Blocking C ABI facade over the asynchronous Glide IM client SDK.
//!
//! These functions may block the calling thread while network operations are in
//! progress. Applications should call them from a worker thread, not a UI
//! thread. Events are polled; no Rust callback ever runs on the caller's stack.
//!
//! The matching declarations are in `include/glide_sdk_ffi.h`.

use glide_sdk::protocol::ChatMessage;
use glide_sdk::store::MessageStore;
use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::broadcast;
use tokio::time::timeout;

const STATUS_INTERNAL_ERROR: i32 = 7;

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

pub struct GlideClientHandle {
    client: GlideClient,
    events: Mutex<broadcast::Receiver<Event>>,
}

/// JSON configuration accepted by `glide_client_connect_with_config`.
#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ConnectOptions {
    server_url: Option<String>,
    credential: Option<String>,
    /// Database file for local message storage. Without it nothing is stored.
    /// Requires a library built with SQLite support.
    store_path: Option<String>,
    /// Acknowledge received direct messages automatically. Default `true`.
    auto_acknowledge: bool,
    /// Send attempts per direct message. Default `3`.
    max_send_attempts: u32,
    connect_timeout_ms: Option<u64>,
    request_timeout_ms: Option<u64>,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            server_url: None,
            credential: None,
            store_path: None,
            auto_acknowledge: true,
            max_send_attempts: 3,
            connect_timeout_ms: None,
            request_timeout_ms: None,
        }
    }
}

impl ConnectOptions {
    fn into_config(self) -> glide_sdk::Result<ClientConfig> {
        let server_url = required("server_url", self.server_url)?;
        let credential = required("credential", self.credential)?;
        let mut config = ClientConfig::new(server_url, credential)
            .with_auto_acknowledge(self.auto_acknowledge)
            .with_max_send_attempts(self.max_send_attempts);
        if let Some(path) = self.store_path {
            config = config.with_store(open_store(&path)?);
        }
        if let Some(millis) = self.connect_timeout_ms {
            config.connect_timeout = Duration::from_millis(millis);
        }
        if let Some(millis) = self.request_timeout_ms {
            config.request_timeout = Duration::from_millis(millis);
        }
        Ok(config)
    }
}

fn required(name: &str, value: Option<String>) -> glide_sdk::Result<String> {
    value.ok_or_else(|| glide_sdk::Error::InvalidArgument(format!("{name} is required")))
}

#[cfg(feature = "sqlite")]
fn open_store(path: &str) -> glide_sdk::Result<std::sync::Arc<dyn MessageStore>> {
    glide_sdk::store::sqlite::SqliteStore::open(path)
        .map(|store| std::sync::Arc::from(store) as std::sync::Arc<dyn MessageStore>)
        .map_err(|error| glide_sdk::Error::Storage(error.0))
}

#[cfg(not(feature = "sqlite"))]
fn open_store(_path: &str) -> glide_sdk::Result<std::sync::Arc<dyn MessageStore>> {
    Err(glide_sdk::Error::InvalidArgument(
        "store_path is not supported: this library was built without SQLite".into(),
    ))
}

impl GlideClientHandle {
    fn events(&self) -> MutexGuard<'_, broadcast::Receiver<Event>> {
        self.events
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
}

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME
        .get_or_init(|| Runtime::new().expect("failed to initialize the Glide SDK Tokio runtime"))
}

fn ffi_status(operation: impl FnOnce() -> glide_sdk::Result<()>) -> i32 {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => {
            clear_error();
            0
        }
        Ok(Err(error)) => {
            let code = error.code();
            set_error(error.to_string());
            code
        }
        Err(_) => {
            set_error("internal Rust panic".into());
            STATUS_INTERNAL_ERROR
        }
    }
}

fn clear_error() {
    LAST_ERROR.with(|slot| *slot.borrow_mut() = None);
}

fn set_error(message: String) {
    let sanitized = message.replace('\0', "\\0");
    let message = CString::new(sanitized)
        .unwrap_or_else(|_| CString::new("unknown SDK error").expect("static CString"));
    LAST_ERROR.with(|slot| *slot.borrow_mut() = Some(message));
}

/// # Safety
/// `value` must be null or point to a valid NUL-terminated UTF-8 string.
unsafe fn read_required_string(value: *const c_char, name: &str) -> glide_sdk::Result<String> {
    if value.is_null() {
        return Err(glide_sdk::Error::InvalidArgument(format!("{name} is null")));
    }
    // SAFETY: The caller upholds the function's pointer contract.
    let value = unsafe { CStr::from_ptr(value) };
    let value = value
        .to_str()
        .map_err(|_| glide_sdk::Error::InvalidArgument(format!("{name} is not valid UTF-8")))?;
    Ok(value.to_owned())
}

/// # Safety
/// `value` must be null or point to a valid NUL-terminated UTF-8 string.
unsafe fn read_optional_string(
    value: *const c_char,
    name: &str,
) -> glide_sdk::Result<Option<String>> {
    if value.is_null() {
        Ok(None)
    } else {
        // SAFETY: The caller upholds the function's pointer contract.
        unsafe { read_required_string(value, name) }.map(Some)
    }
}

/// # Safety
/// `output` must be a valid writable pointer. The returned string must be freed
/// with `glide_string_free`.
unsafe fn write_json<T: Serialize>(value: &T, output: *mut *mut c_char) -> glide_sdk::Result<()> {
    if output.is_null() {
        return Err(glide_sdk::Error::InvalidArgument(
            "output pointer is null".into(),
        ));
    }
    let json = serde_json::to_string(value)?;
    let json = CString::new(json)
        .map_err(|_| glide_sdk::Error::Protocol("serialized output contains a NUL byte".into()))?;
    // SAFETY: The caller provided a valid output pointer.
    unsafe { *output = json.into_raw() };
    Ok(())
}

/// Returns the last error on the current thread. The pointer remains valid until
/// the next SDK call on this thread and must not be freed by the caller.
#[unsafe(no_mangle)]
pub extern "C" fn glide_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| {
        let slot = slot.borrow();
        slot.as_ref()
            .map_or_else(|| c"".as_ptr(), |message| message.as_ptr())
    })
}

/// Connects and authenticates a client without local storage. The application
/// acknowledges received messages itself. This is a blocking operation.
///
/// # Safety
/// All string pointers must be valid UTF-8 C strings. `output` must be writable.
/// A successful output handle must eventually be passed to `glide_client_destroy`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_connect(
    server_url: *const c_char,
    credential: *const c_char,
    output: *mut *mut GlideClientHandle,
) -> i32 {
    ffi_status(|| {
        if output.is_null() {
            return Err(glide_sdk::Error::InvalidArgument(
                "output pointer is null".into(),
            ));
        }
        // SAFETY: `output` was checked and the caller guarantees it is writable.
        unsafe { *output = ptr::null_mut() };
        // SAFETY: The exported function's contract covers these pointers.
        let server_url = unsafe { read_required_string(server_url, "server_url")? };
        // SAFETY: The exported function's contract covers these pointers.
        let credential = unsafe { read_required_string(credential, "credential")? };
        let config = ClientConfig::new(server_url, credential).with_auto_acknowledge(false);
        let handle = connect_handle(config)?;
        // SAFETY: `output` is valid as established above.
        unsafe { *output = handle };
        Ok(())
    })
}

/// Connects with a JSON configuration and writes the handle to `output`.
///
/// `config_json` fields: `server_url` and `credential` (required),
/// `store_path` (optional SQLite database file), `auto_acknowledge` (default
/// `true`), `max_send_attempts` (default `3`), `connect_timeout_ms` and
/// `request_timeout_ms`. Unknown fields are rejected. This is a blocking
/// operation.
///
/// # Safety
/// `config_json` must be a valid UTF-8 C string and `output` must be writable.
/// A successful output handle must eventually be passed to `glide_client_destroy`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_connect_with_config(
    config_json: *const c_char,
    output: *mut *mut GlideClientHandle,
) -> i32 {
    ffi_status(|| {
        if output.is_null() {
            return Err(glide_sdk::Error::InvalidArgument(
                "output pointer is null".into(),
            ));
        }
        // SAFETY: `output` was checked and the caller guarantees it is writable.
        unsafe { *output = ptr::null_mut() };
        // SAFETY: The exported function's contract covers the pointer.
        let config_json = unsafe { read_required_string(config_json, "config_json")? };
        let options: ConnectOptions = serde_json::from_str(&config_json).map_err(|error| {
            glide_sdk::Error::InvalidArgument(format!("invalid config_json: {error}"))
        })?;
        let handle = connect_handle(options.into_config()?)?;
        // SAFETY: `output` is valid as established above.
        unsafe { *output = handle };
        Ok(())
    })
}

/// Builds a handle for an authenticated client, or a null pointer on failure.
fn connect_handle(config: ClientConfig) -> glide_sdk::Result<*mut GlideClientHandle> {
    let client = runtime().block_on(GlideClient::connect(config))?;
    let handle = Box::new(GlideClientHandle {
        events: Mutex::new(client.subscribe()),
        client,
    });
    Ok(Box::into_raw(handle))
}

/// # Safety
/// `handle` and all strings must be valid. `ack_json` must be writable and any
/// returned string must be released with `glide_string_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_send_chat(
    handle: *mut GlideClientHandle,
    to: *const c_char,
    ticket: *const c_char,
    client_message_id: *const c_char,
    message_type: i32,
    content: *const c_char,
    ack_json: *mut *mut c_char,
) -> i32 {
    // SAFETY: The exported function's contract is forwarded to the shared helper.
    unsafe {
        send_message(
            handle,
            to,
            ticket,
            client_message_id,
            message_type,
            content,
            ack_json,
            false,
        )
    }
}

/// # Safety
/// The same requirements as `glide_client_send_chat` apply. `to` is a channel ID.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_send_group(
    handle: *mut GlideClientHandle,
    to: *const c_char,
    ticket: *const c_char,
    client_message_id: *const c_char,
    message_type: i32,
    content: *const c_char,
    ack_json: *mut *mut c_char,
) -> i32 {
    // SAFETY: The exported function's contract is forwarded to the shared helper.
    unsafe {
        send_message(
            handle,
            to,
            ticket,
            client_message_id,
            message_type,
            content,
            ack_json,
            true,
        )
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn send_message(
    handle: *mut GlideClientHandle,
    to: *const c_char,
    ticket: *const c_char,
    client_message_id: *const c_char,
    message_type: i32,
    content: *const c_char,
    ack_json: *mut *mut c_char,
    group: bool,
) -> i32 {
    ffi_status(|| {
        let handle = handle_ref(handle)?;
        // SAFETY: The caller upholds all string pointer contracts.
        let to = unsafe { read_required_string(to, "to")? };
        // SAFETY: The caller upholds all string pointer contracts.
        let ticket = unsafe { read_required_string(ticket, "ticket")? };
        // SAFETY: The caller upholds all string pointer contracts.
        let content = unsafe { read_required_string(content, "content")? };
        // SAFETY: The caller upholds all string pointer contracts.
        let id = unsafe { read_optional_string(client_message_id, "client_message_id")? };
        let message = match id {
            Some(id) => OutgoingMessage::with_id(id, message_type, content),
            None => OutgoingMessage::new(message_type, content),
        };
        let ack = runtime().block_on(async {
            if group {
                handle.client.send_group(to, ticket, message).await
            } else {
                handle.client.send_chat(to, ticket, message).await
            }
        })?;
        // SAFETY: The caller provided a valid JSON output pointer.
        unsafe { write_json(&ack, ack_json)? };
        Ok(())
    })
}

/// # Safety
/// `handle` and `chat_json` must be valid. `chat_json` is a JSON representation
/// of `ChatMessage`, normally obtained from a `chat` event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_acknowledge(
    handle: *mut GlideClientHandle,
    chat_json: *const c_char,
) -> i32 {
    ffi_status(|| {
        let handle = handle_ref(handle)?;
        // SAFETY: The caller upholds the string pointer contract.
        let json = unsafe { read_required_string(chat_json, "chat_json")? };
        let message: ChatMessage = serde_json::from_str(&json)?;
        runtime().block_on(handle.client.acknowledge(&message))?;
        Ok(())
    })
}

/// Receives one event as JSON. `timeout_ms == 0` polls without waiting. A timeout
/// returns status 2 and writes a null event pointer.
///
/// # Safety
/// `handle` must be valid and `event_json` writable. A returned string must be
/// released with `glide_string_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_next_event(
    handle: *mut GlideClientHandle,
    timeout_ms: u64,
    event_json: *mut *mut c_char,
) -> i32 {
    ffi_status(|| {
        if event_json.is_null() {
            return Err(glide_sdk::Error::InvalidArgument(
                "event_json is null".into(),
            ));
        }
        // SAFETY: The pointer was checked and the caller guarantees it is writable.
        unsafe { *event_json = ptr::null_mut() };
        let handle = handle_ref(handle)?;
        let mut events = handle.events();
        let event = if timeout_ms == 0 {
            receive_now(&mut events)
        } else {
            runtime()
                .block_on(async {
                    // The timer must be created inside the runtime.
                    timeout(
                        Duration::from_millis(timeout_ms),
                        receive_later(&mut events),
                    )
                    .await
                })
                .map_err(|_| glide_sdk::Error::Timeout("waiting for event"))?
        }?;
        // SAFETY: The output pointer was validated above.
        unsafe { write_json(&event, event_json)? };
        Ok(())
    })
}

/// Returns up to `limit` stored messages of a direct conversation, oldest
/// first, as a JSON array. `before_id == 0` starts at the newest message.
/// Requires a client opened with `store_path`.
///
/// # Safety
/// `handle` and `conversation_id` must be valid and `messages_json` writable.
/// A returned string must be released with `glide_string_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_messages(
    handle: *mut GlideClientHandle,
    conversation_id: *const c_char,
    before_id: i64,
    limit: u32,
    messages_json: *mut *mut c_char,
) -> i32 {
    ffi_status(|| {
        let handle = handle_ref(handle)?;
        // SAFETY: The caller upholds the string pointer contract.
        let conversation_id = unsafe { read_required_string(conversation_id, "conversation_id")? };
        let messages = runtime().block_on(handle.client.messages(
            &conversation_id,
            (before_id != 0).then_some(before_id),
            limit.max(1) as usize,
        ))?;
        // SAFETY: The caller provided a valid JSON output pointer.
        unsafe { write_json(&messages, messages_json)? };
        Ok(())
    })
}

/// Returns stored conversations, newest first, as a JSON array. Requires a
/// client opened with `store_path`.
///
/// # Safety
/// `handle` must be valid and `conversations_json` writable. A returned string
/// must be released with `glide_string_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_conversations(
    handle: *mut GlideClientHandle,
    conversations_json: *mut *mut c_char,
) -> i32 {
    ffi_status(|| {
        let handle = handle_ref(handle)?;
        let conversations = runtime().block_on(handle.client.conversations())?;
        // SAFETY: The caller provided a valid JSON output pointer.
        unsafe { write_json(&conversations, conversations_json)? };
        Ok(())
    })
}

fn receive_now(events: &mut broadcast::Receiver<Event>) -> glide_sdk::Result<Event> {
    loop {
        match events.try_recv() {
            Ok(event) => return Ok(event),
            Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(broadcast::error::TryRecvError::Empty) => {
                return Err(glide_sdk::Error::Timeout("no event available"));
            }
            Err(broadcast::error::TryRecvError::Closed) => {
                return Err(glide_sdk::Error::ConnectionClosed);
            }
        }
    }
}

async fn receive_later(events: &mut broadcast::Receiver<Event>) -> glide_sdk::Result<Event> {
    loop {
        match events.recv().await {
            Ok(event) => return Ok(event),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => {
                return Err(glide_sdk::Error::ConnectionClosed);
            }
        }
    }
}

/// # Safety
/// `handle` must be null or a live handle returned by a connect function.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_disconnect(handle: *mut GlideClientHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if let Ok(handle) = handle_ref(handle) {
            handle.client.disconnect();
        }
    }));
}

/// # Safety
/// `handle` must be null or a live handle returned by a connect function, and
/// must not be used again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_destroy(handle: *mut GlideClientHandle) {
    if handle.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The caller transfers ownership of the live handle exactly once.
        let handle = unsafe { Box::from_raw(handle) };
        handle.client.disconnect();
        drop(handle);
    }));
}

/// # Safety
/// `value` must be null or a pointer returned by this SDK that has not been freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_string_free(value: *mut c_char) {
    if value.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: The caller returns ownership of a CString allocated by this SDK.
        drop(unsafe { CString::from_raw(value) });
    }));
}

fn handle_ref<'a>(handle: *mut GlideClientHandle) -> glide_sdk::Result<&'a GlideClientHandle> {
    if handle.is_null() {
        return Err(glide_sdk::Error::InvalidArgument(
            "client handle is null".into(),
        ));
    }
    // SAFETY: Every caller is required to pass a live SDK handle.
    Ok(unsafe { &*handle })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "sqlite")]
    use futures_util::{SinkExt, StreamExt};
    #[cfg(feature = "sqlite")]
    use tokio_tungstenite::tungstenite::Message;

    fn c(value: &str) -> CString {
        CString::new(value).expect("no NUL byte")
    }

    fn last_error() -> String {
        // SAFETY: `glide_last_error` returns a valid NUL-terminated string.
        unsafe { CStr::from_ptr(glide_last_error()) }
            .to_string_lossy()
            .into_owned()
    }

    #[cfg(feature = "sqlite")]
    async fn send(
        socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        action: &str,
        data: serde_json::Value,
    ) {
        let frame = serde_json::json!({"action": action, "data": data}).to_string();
        socket
            .send(Message::Text(frame.into()))
            .await
            .expect("send");
    }

    #[cfg(feature = "sqlite")]
    async fn receive(
        socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    ) -> serde_json::Value {
        let text = socket
            .next()
            .await
            .expect("frame")
            .expect("message")
            .to_text()
            .expect("text")
            .to_owned();
        serde_json::from_str(&text).expect("JSON")
    }

    /// Returns the WebSocket URL of a gateway that authenticates one client,
    /// acknowledges its chat message and delivers one chat message to it.
    #[cfg(feature = "sqlite")]
    fn spawn_gateway(runtime: &Runtime) -> String {
        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let url = format!("ws://{}", listener.local_addr().expect("address"));
            tokio::spawn(async move {
                let (stream, _) = listener.accept().await.expect("accept");
                let mut socket = tokio_tungstenite::accept_async(stream)
                    .await
                    .expect("WebSocket handshake");
                send(&mut socket, "hello", serde_json::json!({"heartbeat_interval": 60})).await;
                let auth = receive(&mut socket).await;
                assert_eq!(auth["action"], "authenticate");
                // The reply echoes the sequence number of the authentication.
                let success = serde_json::json!({"seq": 1, "action": "notify.success"}).to_string();
                socket
                    .send(Message::Text(success.into()))
                    .await
                    .expect("send");
                let chat = receive(&mut socket).await;
                assert_eq!(chat["action"], "message.chat");
                send(
                    &mut socket,
                    "ack.message",
                    serde_json::json!({"cli_mid": "client-1", "mid": 123, "seq": 1, "from": "10002"}),
                )
                .await;
                send(
                    &mut socket,
                    "message.chat",
                    serde_json::json!({
                        "cliMid": "incoming-1", "mid": 124, "seq": 2, "from": "10002",
                        "to": "10001", "type": 1, "content": "reply"
                    }),
                )
                .await;
                // The client acknowledges the stored message automatically.
                let confirmation = receive(&mut socket).await;
                assert_eq!(confirmation["action"], "ack.request");
            });
            url
        })
    }

    #[test]
    fn rejects_an_incomplete_config_json() {
        let config = c("{}");
        let mut handle: *mut GlideClientHandle = ptr::null_mut();
        // SAFETY: Valid pointers are passed and the output is writable.
        let status = unsafe { glide_client_connect_with_config(config.as_ptr(), &mut handle) };
        assert_eq!(
            status,
            glide_sdk::Error::InvalidArgument(String::new()).code()
        );
        assert!(handle.is_null());
        assert!(last_error().contains("server_url"), "{}", last_error());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn connects_stores_and_frees_through_the_c_abi() {
        let runtime = Runtime::new().expect("runtime");
        let url = spawn_gateway(&runtime);
        let path =
            std::env::temp_dir().join(format!("glide-im-ffi-test-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let config = c(&serde_json::json!({
            "server_url": url,
            "credential": "credential",
            "store_path": path,
            "request_timeout_ms": 2000
        })
        .to_string());

        let mut handle: *mut GlideClientHandle = ptr::null_mut();
        // SAFETY: Valid pointers are passed and the output is writable.
        let status = unsafe { glide_client_connect_with_config(config.as_ptr(), &mut handle) };
        assert_eq!(status, 0, "{}", last_error());
        assert!(!handle.is_null());

        let (to, ticket, id, content) = (c("10002"), c(&"a".repeat(40)), c("client-1"), c("hello"));
        let mut ack: *mut c_char = ptr::null_mut();
        // SAFETY: A live handle and valid strings are passed; outputs are writable.
        let status = unsafe {
            glide_client_send_chat(
                handle,
                to.as_ptr(),
                ticket.as_ptr(),
                id.as_ptr(),
                1,
                content.as_ptr(),
                &mut ack,
            )
        };
        assert_eq!(status, 0, "{}", last_error());
        // SAFETY: The SDK returned a valid JSON string.
        let ack_json = unsafe { CStr::from_ptr(ack) }
            .to_string_lossy()
            .into_owned();
        assert!(ack_json.contains("\"mid\":123"), "{ack_json}");
        // SAFETY: The string was allocated by the SDK exactly once.
        unsafe { glide_string_free(ack) };

        // The server ACK for our own message arrives first; read on until the
        // delivered chat message.
        let mut event_json = String::new();
        for _ in 0..5 {
            let mut event: *mut c_char = ptr::null_mut();
            // SAFETY: A live handle and a writable output are passed.
            let status = unsafe { glide_client_next_event(handle, 2000, &mut event) };
            assert_eq!(status, 0, "{}", last_error());
            // SAFETY: The SDK returned a valid JSON string.
            event_json = unsafe { CStr::from_ptr(event) }
                .to_string_lossy()
                .into_owned();
            // SAFETY: The string was allocated by the SDK exactly once.
            unsafe { glide_string_free(event) };
            if event_json.contains("\"event\":\"chat\"") {
                break;
            }
        }
        assert!(event_json.contains("\"event\":\"chat\""), "{event_json}");

        let mut messages_ptr: *mut c_char = ptr::null_mut();
        // SAFETY: A live handle, a valid string and a writable output are passed.
        let status =
            unsafe { glide_client_messages(handle, to.as_ptr(), 0, 10, &mut messages_ptr) };
        assert_eq!(status, 0, "{}", last_error());
        // SAFETY: The SDK returned a valid JSON string.
        let messages_json = unsafe { CStr::from_ptr(messages_ptr) }
            .to_string_lossy()
            .into_owned();
        let messages: serde_json::Value =
            serde_json::from_str(&messages_json).expect("messages JSON");
        let states: Vec<&str> = messages
            .as_array()
            .expect("array")
            .iter()
            .map(|message| message["state"].as_str().expect("state"))
            .collect();
        assert_eq!(states, vec!["sent", "received"], "{messages_json}");
        // SAFETY: The string was allocated by the SDK exactly once.
        unsafe { glide_string_free(messages_ptr) };

        // SAFETY: The handle is live and used for the last time.
        unsafe { glide_client_destroy(handle) };
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
