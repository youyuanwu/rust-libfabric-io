//! Safe, synchronous libfabric message endpoints.
//!
//! Discover a [`FabricInfo`] for a local or remote address, select a provider,
//! then open its [`Fabric`] and listen or connect. Handles are thread-local.

mod endpoint;
mod error;
mod fabric;
mod queue;

pub use endpoint::{Endpoint, Listener};
pub use error::{Error, Result};
pub use fabric::{Domain, Fabric, FabricInfo};
