use crate::api::StatusCode;

/// Result type used throughout this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Anything that can go wrong talking to a device.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The call itself failed: the device was unreachable, refused the call
    /// (for example `UNAUTHENTICATED` without a pairing token), or timed out.
    #[error("rpc failed: {}: {}", .0.code(), .0.message())]
    Rpc(Box<tonic::Status>),

    /// The call went through, and the device answered with a status other
    /// than `kOk`.
    #[error("device returned {}: {message}", .code.as_str_name())]
    Device {
        /// The device's status code.
        code: StatusCode,
        /// The device's explanation, possibly empty.
        message: String,
    },

    /// The device address could not be used.
    #[error("invalid device address {0:?}")]
    InvalidUri(String),

    /// A [`Config`](crate::Config) was put together incorrectly.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// The pairing handshake did not end with a token.
    #[error("not paired: {0}")]
    Pairing(String),

    /// A tap could not be found, connected to, or used.
    #[error("tap: {0}")]
    Tap(String),

    /// A local file or socket operation failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl Error {
    /// The gRPC status code, when the call itself failed.
    pub fn rpc_code(&self) -> Option<tonic::Code> {
        match self {
            Error::Rpc(status) => Some(status.code()),
            _ => None,
        }
    }
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        Error::Rpc(Box::new(status))
    }
}
