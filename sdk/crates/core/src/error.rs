use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("connection error: {0}")]
    Connection(String),

    #[error("connection closed")]
    ConnectionClosed,

    #[error("authentication failed: {0}")]
    AuthenticationFailed(String),

    #[error("operation timed out: {0}")]
    Timeout(&'static str),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("server rejected {action}: {message}")]
    Server { action: String, message: String },

    #[error("client message id is already pending: {0}")]
    DuplicateClientMessageId(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

impl Error {
    /// Stable status code shared with the C ABI. See `GlideStatus` in
    /// `include/glide_sdk_ffi.h`.
    pub fn code(&self) -> i32 {
        match self {
            Self::InvalidArgument(_) => 1,
            Self::Timeout(_) => 2,
            Self::AuthenticationFailed(_) => 3,
            Self::Connection(_) | Self::ConnectionClosed => 4,
            Self::Protocol(_) | Self::Json(_) => 5,
            Self::Server { .. } | Self::DuplicateClientMessageId(_) => 6,
            Self::Storage(_) => 8,
        }
    }

    /// Converts a protocol decoding failure into a protocol error with the same
    /// message text.
    pub(crate) fn decode(error: glide_im_proto::DecodeError) -> Self {
        Self::Protocol(error.to_string())
    }
}
