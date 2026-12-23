//! Blocking C ABI facade over the asynchronous Rust client.
//!
//! These functions may block the calling thread while network operations are in
//! progress. Applications should call them from a worker thread, not a UI thread.

use crate::client::{ClientConfig, Event, GlideClient, OutgoingMessage};
use crate::error::{Error, Result};
use crate::protocol::ChatMessage;
use serde::Serialize;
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

fn ffi_status(operation: impl FnOnce() -> Result<()>) -> i32 {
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
unsafe fn read_required_string(value: *const c_char, name: &str) -> Result<String> {
    if value.is_null() {
        return Err(Error::InvalidArgument(format!("{name} is null")));
    }
    // SAFETY: The caller upholds the function's pointer contract.
    let value = unsafe { CStr::from_ptr(value) };
    let value = value
        .to_str()
        .map_err(|_| Error::InvalidArgument(format!("{name} is not valid UTF-8")))?;
    Ok(value.to_owned())
}

/// # Safety
/// `value` must be null or point to a valid NUL-terminated UTF-8 string.
unsafe fn read_optional_string(value: *const c_char, name: &str) -> Result<Option<String>> {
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
unsafe fn write_json<T: Serialize>(value: &T, output: *mut *mut c_char) -> Result<()> {
    if output.is_null() {
        return Err(Error::InvalidArgument("output pointer is null".into()));
    }
    let json = serde_json::to_string(value)?;
    let json = CString::new(json)
        .map_err(|_| Error::Protocol("serialized output contains a NUL byte".into()))?;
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

/// Connects and authenticates a client. This is a blocking operation.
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
            return Err(Error::InvalidArgument("output pointer is null".into()));
        }
        // SAFETY: `output` was checked and the caller guarantees it is writable.
        unsafe { *output = ptr::null_mut() };
        // SAFETY: The exported function's contract covers these pointers.
        let server_url = unsafe { read_required_string(server_url, "server_url")? };
        // SAFETY: The exported function's contract covers these pointers.
        let credential = unsafe { read_required_string(credential, "credential")? };
        let client = runtime().block_on(GlideClient::connect(ClientConfig::new(
            server_url, credential,
        )))?;
        let handle = Box::new(GlideClientHandle {
            events: Mutex::new(client.subscribe()),
            client,
        });
        // SAFETY: `output` is valid as established above.
        unsafe { *output = Box::into_raw(handle) };
        Ok(())
    })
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
            return Err(Error::InvalidArgument("event_json is null".into()));
        }
        // SAFETY: The pointer was checked and the caller guarantees it is writable.
        unsafe { *event_json = ptr::null_mut() };
        let handle = handle_ref(handle)?;
        let mut events = handle.events();
        let event = if timeout_ms == 0 {
            receive_now(&mut events)
        } else {
            runtime()
                .block_on(timeout(
                    Duration::from_millis(timeout_ms),
                    receive_later(&mut events),
                ))
                .map_err(|_| Error::Timeout("waiting for event"))?
        }?;
        // SAFETY: The output pointer was validated above.
        unsafe { write_json(&event, event_json)? };
        Ok(())
    })
}

fn receive_now(events: &mut broadcast::Receiver<Event>) -> Result<Event> {
    loop {
        match events.try_recv() {
            Ok(event) => return Ok(event),
            Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(broadcast::error::TryRecvError::Empty) => {
                return Err(Error::Timeout("no event available"));
            }
            Err(broadcast::error::TryRecvError::Closed) => return Err(Error::ConnectionClosed),
        }
    }
}

async fn receive_later(events: &mut broadcast::Receiver<Event>) -> Result<Event> {
    loop {
        match events.recv().await {
            Ok(event) => return Ok(event),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return Err(Error::ConnectionClosed),
        }
    }
}

/// # Safety
/// `handle` must be null or a live handle returned by `glide_client_connect`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn glide_client_disconnect(handle: *mut GlideClientHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if let Ok(handle) = handle_ref(handle) {
            handle.client.disconnect();
        }
    }));
}

/// # Safety
/// `handle` must be null or a live handle returned by `glide_client_connect`, and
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

fn handle_ref<'a>(handle: *mut GlideClientHandle) -> Result<&'a GlideClientHandle> {
    if handle.is_null() {
        return Err(Error::InvalidArgument("client handle is null".into()));
    }
    // SAFETY: Every caller is required to pass a live SDK handle.
    Ok(unsafe { &*handle })
}
