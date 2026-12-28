//! Safe synchronous and completion-based async libfabric message and RMA endpoints.
//!
//! Discover a [`FabricInfo`] for a local or remote address, select a provider,
//! then open its [`Fabric`] and listen, connect or bind a reliable datagram
//! endpoint. Setup is thread-local.
//! Convert an [`Endpoint`] using [`Endpoint::into_local`] or [`Endpoint::into_shared`] and
//! drive its [`CompletionDriver`] alongside the application.
//! For ordered byte I/O, use [`Fabric::connect_stream`] and [`Listener::accept_stream`],
//! [`Endpoint::into_credit_ring`], or [`Fabric::connect_read_ring`] and
//! [`Listener::accept_read_ring`]. Drive the returned [`StreamDriver`] instead.

mod atomic;
mod completion;
mod endpoint;
mod error;
mod fabric;
mod queue;
mod rdm;
mod rma;
mod stream;
mod threading;

pub use completion::{AsyncEndpoint, CompletionDriver, Received, Submitted, TrySubmitError};
pub use endpoint::{Endpoint, Listener, QueueDepths};
pub use error::{Error, Result};
pub use fabric::{Domain, Fabric, FabricInfo};
pub use queue::{CqData, ReceiveInfo};
pub use rma::{ExportedRegion, RemoteAccess, RemoteRegion};
pub use stream::{
    ByteStream, PoolConfig, READ_RING_WINDOW, Role as StreamRole, SendRecvConfig, StreamDriver,
};
pub use stream::{ByteStream as SendRecvStream, StreamDriver as SendRecvDriver};
pub use threading::{Local, Shared, Threading};
