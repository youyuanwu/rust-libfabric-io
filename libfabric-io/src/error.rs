use libfabric_io_sys::*;
use std::ffi::CStr;
use std::time::Duration;

/// Result of a libfabric operation or a local validation failure.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors from provider discovery, endpoint setup, data transfer and retirement.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Registering or waiting on a provider file descriptor failed.
    #[cfg(feature = "tokio")]
    #[error("wait descriptor: {0}")]
    Wait(#[from] std::io::Error),
    /// Tokio could not join the blocking endpoint retirement task.
    #[cfg(feature = "tokio")]
    #[error("endpoint retirement task: {0}")]
    Retirement(#[from] tokio::task::JoinError),
    /// A native libfabric operation failed.
    #[error("{operation}: {message} (FI errno {code}, provider errno {provider_code})")]
    Fabric {
        /// Name of the failing operation.
        operation: &'static str,
        /// Libfabric error number passed to `fi_strerror`.
        code: i32,
        /// Additional provider error number, or zero when unavailable.
        provider_code: i32,
        /// Human-readable description returned by libfabric.
        message: String,
    },
    /// The named operation exceeded its wait deadline.
    #[error("{0} timed out")]
    Timeout(&'static str),
    /// A parameter failed local validation.
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    #[error(
        "insufficient provider queue capacity: requested {requested:?}, available {available:?}"
    )]
    /// The provider cannot accommodate the requested queue depths.
    QueueCapacity {
        /// Entries needed in each direction, including protocol headroom.
        requested: crate::QueueDepths,
        /// Entries offered by the provider.
        available: crate::QueueDepths,
    },
    /// The selected provider lacks a required capability or operating mode.
    #[error("unsupported provider requirements: {0}")]
    Unsupported(&'static str),
    /// A provider response or peer message violated an expected invariant.
    #[error("unexpected libfabric response: {0}")]
    Unexpected(&'static str),
    /// The endpoint or resource is no longer available.
    #[error("endpoint closed")]
    Closed,
    /// A remote WRITE consumed the posted receive; the value is its completion data.
    #[error("a remote write consumed the message receive (CQ data {0})")]
    RemoteWrite(u64),
    /// The bounded queue of unsolicited WRITE notifications is full.
    #[error("remote write notification queue full")]
    NotificationOverflow,
    /// The exported buffer cannot be reclaimed until the endpoint retires.
    #[error("remote access is still active; retire the endpoint before reclaiming")]
    StillPublished,
}

impl Error {
    pub(crate) fn fabric(operation: &'static str, code: i32, provider_code: i32) -> Self {
        let ptr = unsafe { fi_strerror(code) };
        if ptr.is_null() {
            return Self::Unexpected("null fi_strerror result");
        }
        let message = unsafe { CStr::from_ptr(ptr) };
        Self::Fabric {
            operation,
            code,
            provider_code,
            message: message.to_string_lossy().into_owned(),
        }
    }
}

pub(crate) fn check(operation: &'static str, status: i32) -> Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(Error::fabric(operation, -status, 0))
    }
}

pub(crate) fn milliseconds(timeout: Duration) -> Result<i32> {
    timeout
        .as_nanos()
        .div_ceil(1_000_000)
        .try_into()
        .map_err(|_| Error::InvalidArgument("timeout exceeds i32::MAX milliseconds"))
}
