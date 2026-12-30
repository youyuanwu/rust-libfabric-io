//! Tonic over libfabric. Use [`FabricStream::new`] with a thread-local
//! [`FabricDriver`] or [`FabricStream::new_shared`] with a movable driver.
//! Drive it independently of the server or channel until it finishes.
//! No tasks are spawned here.
//!
//! # Handle a client connection request
//!
//! For each request from [`FabricConnector::channel`], open a fresh stream
//! on the owner thread. Return the tonic side before driving the connection.
//! This example uses a local stream with waitable completion FDs.
//!
//! ```no_run
//! use libfabric_io::{ByteStream, StreamDriver};
//! use libfabric_io_tonic::{ConnectRequest, FabricStream};
//! use std::{io, net::SocketAddr};
//!
//! async fn serve_request(
//!     request: ConnectRequest,
//!     connect_fd: impl FnOnce(SocketAddr) -> libfabric_io::Result<(ByteStream, StreamDriver)>,
//! ) -> io::Result<()> {
//!     match connect_fd(request.address()).and_then(FabricStream::new) {
//!         Ok((stream, driver)) => {
//!             request.respond(Ok(stream))?;
//!             driver.run_tokio().await
//!         }
//!         Err(error) => request.respond(Err(error)),
//!     }
//! }
//! ```

#![forbid(unsafe_code)]

mod stream;

pub use stream::{FabricConnectInfo, FabricDriver, FabricStream};

use http::Uri;
use hyper_util::rt::TokioIo;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tower_service::Service;

/// A bounded handoff to `Server::serve_with_incoming`. Dropping the last
/// sender stops admission without cancelling previously accepted drivers.
pub fn incoming() -> (
    mpsc::Sender<io::Result<FabricStream>>,
    ReceiverStream<io::Result<FabricStream>>,
) {
    let (tx, rx) = mpsc::channel(1);
    (tx, ReceiverStream::new(rx))
}

/// A request from tonic for a new connection, including on reconnect.
#[derive(Debug)]
pub struct ConnectRequest {
    address: SocketAddr,
    reply: oneshot::Sender<libfabric_io::Result<FabricStream>>,
}

impl ConnectRequest {
    /// Destination IP address and port requested by the tonic channel.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Hand off the tonic side or forward the original setup error. A cancelled
    /// request returns `ConnectionAborted`; drop the unused driver in that case.
    pub fn respond(self, result: libfabric_io::Result<FabricStream>) -> io::Result<()> {
        self.reply.send(result).map_err(|_| {
            io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "tonic cancelled connection",
            )
        })
    }
}

/// Tower connector for `Endpoint::connect_with_connector`.
#[derive(Clone, Debug)]
pub struct FabricConnector(mpsc::Sender<ConnectRequest>);

impl FabricConnector {
    /// Service the bounded request queue on the libfabric owner thread.
    /// URIs must specify a numeric IP and port, including brackets for IPv6.
    pub fn channel() -> (Self, mpsc::Receiver<ConnectRequest>) {
        let (tx, rx) = mpsc::channel(1);
        (Self(tx), rx)
    }
}

impl Service<Uri> for FabricConnector {
    type Response = TokioIo<FabricStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.0.is_closed() {
            return Poll::Ready(Err(owner_closed()));
        }
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let requests = self.0.clone();
        Box::pin(async move {
            let address = uri
                .authority()
                .and_then(|a| a.as_str().parse().ok())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "expected an IP address and port",
                    )
                })?;
            let (reply, response) = oneshot::channel();
            requests
                .send(ConnectRequest { address, reply })
                .await
                .map_err(|_| owner_closed())?;
            let stream = response
                .await
                .map_err(|_| owner_closed())?
                .map_err(io::Error::other)?;
            Ok(TokioIo::new(stream))
        })
    }
}

fn owner_closed() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "libfabric connector owner stopped",
    )
}
