//! Glide IM wire protocol: the JSON envelope, action names and payload types
//! exchanged with the WebSocket gateway.
//!
//! This crate has no runtime or networking dependency. Unknown JSON fields are
//! ignored so that newer servers remain compatible with older clients.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use thiserror::Error;

pub const PROTOCOL_VERSION: i64 = 1;
pub const CREDENTIAL_VERSION: u32 = 2;

/// Failure to decode the `data` field of a [`WireMessage`].
#[derive(Debug, Error)]
pub enum DecodeError {
    #[error("{0} has no data")]
    MissingData(String),
    #[error("invalid {action} data: {source}")]
    Invalid {
        action: String,
        #[source]
        source: serde_json::Error,
    },
}

pub mod action {
    pub const HELLO: &str = "hello";
    pub const HEARTBEAT: &str = "heartbeat";
    pub const AUTHENTICATE: &str = "authenticate";
    pub const CHAT: &str = "message.chat";
    pub const CHAT_RESEND: &str = "message.chat.resend";
    pub const GROUP: &str = "message.group";
    pub const GROUP_NOTIFY: &str = "message.group.notify";
    pub const CUSTOM: &str = "message.cli";
    pub const ACK_REQUEST: &str = "ack.request";
    pub const ACK_MESSAGE: &str = "ack.message";
    pub const ACK_NOTIFY: &str = "ack.notify";
    pub const NOTIFY_SUCCESS: &str = "notify.success";
    pub const NOTIFY_ERROR: &str = "notify.error";
    pub const NOTIFY_FORBIDDEN: &str = "notify.forbidden";
    pub const NOTIFY_KICKOUT: &str = "notify.kickout";
    pub const NOTIFY_UNKNOWN_ACTION: &str = "notify.unknown.action";
}

/// Common Glide IM WebSocket envelope. Unknown JSON fields are ignored so that
/// newer servers remain compatible with this SDK.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WireMessage {
    #[serde(default, skip_serializing_if = "i64_is_zero")]
    pub ver: i64,
    #[serde(default, skip_serializing_if = "i64_is_zero")]
    pub seq: i64,
    pub action: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub from: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub msg: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ticket: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sign: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra: Option<HashMap<String, String>>,
}

impl WireMessage {
    pub fn new(seq: i64, action: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            ver: PROTOCOL_VERSION,
            seq,
            action: action.into(),
            data,
            ..Self::default()
        }
    }

    pub fn heartbeat() -> Self {
        Self::new(0, action::HEARTBEAT, None)
    }

    /// Decodes the `data` field as `T`.
    pub fn decode_data<T: serde::de::DeserializeOwned>(&self) -> Result<T, DecodeError> {
        let value = self
            .data
            .clone()
            .ok_or_else(|| DecodeError::MissingData(self.action.clone()))?;
        serde_json::from_value(value).map_err(|source| DecodeError::Invalid {
            action: self.action.clone(),
            source,
        })
    }

    pub fn data_text(&self) -> String {
        match &self.data {
            Some(Value::String(text)) => text.clone(),
            Some(value) => value.to_string(),
            None => String::new(),
        }
    }
}

fn i64_is_zero(value: &i64) -> bool {
    *value == 0
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ServerHello {
    #[serde(default)]
    pub server_version: String,
    #[serde(default)]
    pub temp_id: String,
    #[serde(default)]
    pub heartbeat_interval: u64,
    #[serde(default)]
    pub protocols: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthenticateRequest {
    pub version: u32,
    pub credential: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ChatMessage {
    #[serde(rename = "cliMid", default, skip_serializing_if = "String::is_empty")]
    pub client_message_id: String,
    #[serde(default, skip_serializing_if = "i64_is_zero")]
    pub mid: i64,
    #[serde(default, skip_serializing_if = "i64_is_zero")]
    pub seq: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub from: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub to: String,
    #[serde(rename = "type", default)]
    pub message_type: i32,
    #[serde(default)]
    pub content: String,
    #[serde(rename = "sendAt", default, skip_serializing_if = "i64_is_zero")]
    pub send_at: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CustomMessage {
    #[serde(rename = "type")]
    pub message_type: String,
    pub content: Value,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AckMessage {
    #[serde(rename = "cli_mid", default)]
    pub client_message_id: String,
    #[serde(default)]
    pub mid: i64,
    #[serde(default)]
    pub from: String,
    #[serde(default)]
    pub seq: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AckNotify {
    #[serde(rename = "cli_mid", default)]
    pub client_message_id: String,
    #[serde(default)]
    pub mid: i64,
    #[serde(default)]
    pub seq: i64,
    #[serde(default)]
    pub from: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AckRequest {
    #[serde(rename = "cli_mid", default)]
    pub client_message_id: String,
    #[serde(default)]
    pub mid: i64,
    #[serde(default)]
    pub seq: i64,
    #[serde(default)]
    pub from: String,
    #[serde(default)]
    pub to: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct KickOutNotify {
    #[serde(default)]
    pub device_id: String,
    #[serde(default)]
    pub device_name: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn chat_uses_server_json_field_names() {
        let message = ChatMessage {
            client_message_id: "client-1".into(),
            message_type: 1,
            content: "hello".into(),
            send_at: 1_720_000_000_000,
            ..ChatMessage::default()
        };
        let value = serde_json::to_value(message).expect("serialize chat");
        assert_eq!(value["cliMid"], "client-1");
        assert_eq!(value["sendAt"], 1_720_000_000_000_i64);
        assert!(value.get("client_message_id").is_none());
    }

    #[test]
    fn envelope_ignores_unknown_fields_and_missing_optional_fields() {
        let message: WireMessage = serde_json::from_value(json!({
            "action": "heartbeat",
            "future_field": {"supported": true}
        }))
        .expect("decode envelope");
        assert_eq!(message.action, action::HEARTBEAT);
        assert_eq!(message.ver, 0);
        assert!(message.data.is_none());
    }

    #[test]
    fn auth_uses_credential_format_version_two() {
        let request = AuthenticateRequest {
            version: CREDENTIAL_VERSION,
            credential: "encrypted".into(),
        };
        assert_eq!(
            serde_json::to_value(request).expect("serialize auth"),
            json!({"version": 2, "credential": "encrypted"})
        );
    }

    #[test]
    fn ack_uses_snake_case_client_message_id() {
        let ack = AckMessage {
            client_message_id: "client-1".into(),
            mid: 42,
            ..AckMessage::default()
        };
        assert_eq!(
            serde_json::to_value(ack).expect("serialize ack"),
            json!({"cli_mid": "client-1", "mid": 42, "from": "", "seq": 0})
        );
    }
}
