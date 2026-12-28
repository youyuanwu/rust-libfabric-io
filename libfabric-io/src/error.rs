use libfabric_io_sys::*;
use std::ffi::CStr;
use std::time::Duration;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[cfg(feature = "tokio")]
    #[error("wait descriptor: {0}")]
    Wait(#[from] std::io::Error),
    #[cfg(feature = "tokio")]
    #[error("endpoint retirement task: {0}")]
    Retirement(#[from] tokio::task::JoinError),
    #[error("{operation}: {message} (FI errno {code}, provider errno {provider_code})")]
    Fabric {
        operation: &'static str,
        code: i32,
        provider_code: i32,
        message: String,
    },
    #[error("{0} timed out")]
    Timeout(&'static str),
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    #[error(
        "insufficient provider queue capacity: requested {requested:?}, available {available:?}"
    )]
    QueueCapacity {
        requested: crate::QueueDepths,
        available: crate::QueueDepths,
    },
    #[error("unsupported provider requirements: {0}")]
    Unsupported(&'static str),
    #[error("unexpected libfabric response: {0}")]
    Unexpected(&'static str),
    #[error("endpoint closed")]
    Closed,
    #[error("a remote write consumed the message receive (CQ data {0})")]
    RemoteWrite(u64),
    #[error("remote write notification queue full")]
    NotificationOverflow,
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
