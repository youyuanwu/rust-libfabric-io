use libfabric_io::{ByteStream, Endpoint, Result, Shared, StreamDriver};
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::oneshot;
use tonic::transport::server::Connected;

/// Select the same byte protocol on both peers. Both rings require RMA discovery.
#[derive(Clone, Copy, Debug)]
pub enum Protocol {
    SendRecv,
    CreditRing,
    ReadRing,
}

/// Available in the extensions of an incoming tonic request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FabricConnectInfo {
    pub local_addr: SocketAddr,
    pub remote_addr: SocketAddr,
}

/// Sendable tonic I/O over either a local bridge or a shared byte stream.
pub struct FabricStream {
    info: FabricConnectInfo,
    transport: Transport,
}

enum Transport {
    Local {
        io: DuplexStream,
        peer_fin: Arc<AtomicBool>,
        shutdown: Shutdown,
    },
    Direct(ByteStream<Shared>),
}

impl std::fmt::Debug for FabricStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FabricStream")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum Shutdown {
    Open(oneshot::Receiver<()>),
    Done,
    Failed,
}

/// The thread-local end of one connection. Dropping it aborts the transport.
#[must_use = "drive run() or run_tokio() alongside tonic"]
pub struct FabricDriver {
    driver: StreamDriver,
    bridge: Bridge,
}

struct Bridge {
    stream: ByteStream,
    io: DuplexStream,
    peer_fin: Arc<AtomicBool>,
    fin_sent: oneshot::Sender<()>,
}

impl FabricStream {
    /// Dedicate a freshly connected endpoint to gRPC. Keep the returned driver
    /// local and pass only the stream to tonic. Flush covers admission to
    /// the bounded pipe. Shutdown waits for local protocol FIN.
    pub fn new(endpoint: Endpoint, protocol: Protocol) -> Result<(Self, FabricDriver)> {
        let info = FabricConnectInfo {
            local_addr: endpoint.local_addr()?,
            remote_addr: endpoint.peer_addr()?,
        };
        let (stream, driver) = match protocol {
            Protocol::SendRecv => endpoint.into_stream()?,
            Protocol::CreditRing => endpoint.into_credit_ring()?,
            Protocol::ReadRing => endpoint.into_read_ring()?,
        };
        let (io, local) = tokio::io::duplex(64 * 1024);
        let (fin_sent, done) = oneshot::channel();
        let peer_fin = Arc::new(AtomicBool::new(false));
        let bridge = Bridge {
            stream,
            io: local,
            peer_fin: peer_fin.clone(),
            fin_sent,
        };
        Ok((
            Self {
                info,
                transport: Transport::Local {
                    io,
                    peer_fin,
                    shutdown: Shutdown::Open(done),
                },
            },
            FabricDriver { driver, bridge },
        ))
    }

    /// Direct tonic I/O without the local pipe. Both halves can move to
    /// Tokio workers. Flush waits for the stream's local completions.
    pub fn new_shared(
        endpoint: Endpoint,
        protocol: Protocol,
    ) -> Result<(Self, StreamDriver<Shared>)> {
        let info = FabricConnectInfo {
            local_addr: endpoint.local_addr()?,
            remote_addr: endpoint.peer_addr()?,
        };
        let (stream, driver) = match protocol {
            Protocol::SendRecv => endpoint.into_shared_stream()?,
            Protocol::CreditRing => endpoint.into_shared_credit_ring()?,
            Protocol::ReadRing => endpoint.into_shared_read_ring()?,
        };
        Ok((
            Self {
                info,
                transport: Transport::Direct(stream),
            },
            driver,
        ))
    }
}

impl Connected for FabricStream {
    type ConnectInfo = FabricConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.info
    }
}

impl AsyncRead for FabricStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let (io, peer_fin) = match &mut self.transport {
            Transport::Direct(stream) => return Pin::new(stream).poll_read(cx, buf),
            Transport::Local { io, peer_fin, .. } => (io, peer_fin),
        };
        let before = buf.remaining();
        ready!(Pin::new(io).poll_read(cx, buf))?;
        if before != 0 && before == buf.remaining() && !peer_fin.load(Ordering::Acquire) {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for FabricStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.transport {
            Transport::Direct(stream) => Pin::new(stream).poll_write(cx, data),
            Transport::Local { io, .. } => Pin::new(io).poll_write(cx, data),
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match &mut self.transport {
            Transport::Direct(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Transport::Local { io, .. } => Pin::new(io).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match &self.transport {
            Transport::Direct(stream) => stream.is_write_vectored(),
            Transport::Local { io, .. } => io.is_write_vectored(),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let (io, shutdown) = match &mut self.transport {
            Transport::Direct(stream) => return Pin::new(stream).poll_flush(cx),
            Transport::Local { io, shutdown, .. } => (io, shutdown),
        };
        // The pipe's own flush is a no-op, including after its reader died.
        if let Shutdown::Open(done) = shutdown {
            match done.try_recv() {
                Ok(()) => *shutdown = Shutdown::Done,
                Err(oneshot::error::TryRecvError::Closed) => *shutdown = Shutdown::Failed,
                Err(oneshot::error::TryRecvError::Empty) => {}
            }
        }
        if matches!(shutdown, Shutdown::Failed) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let (io, shutdown) = match &mut self.transport {
            Transport::Direct(stream) => return Pin::new(stream).poll_shutdown(cx),
            Transport::Local { io, shutdown, .. } => (io, shutdown),
        };
        ready!(Pin::new(io).poll_shutdown(cx))?;
        if let Shutdown::Open(done) = shutdown {
            *shutdown = match ready!(Pin::new(done).poll(cx)) {
                Ok(()) => Shutdown::Done,
                Err(_) => Shutdown::Failed,
            };
        }
        if matches!(shutdown, Shutdown::Failed) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Poll::Ready(Ok(()))
    }
}

impl FabricDriver {
    /// Drive libfabric with busy polling.
    pub async fn run(self) -> io::Result<()> {
        self.bridge.run(self.driver.run()).await
    }

    /// Use provider wait FDs from `connect_fd` or `accept_fd`.
    pub async fn run_tokio(self) -> io::Result<()> {
        self.bridge.run(self.driver.run_tokio()).await
    }
}

impl Bridge {
    async fn run(self, progress: impl Future<Output = Result<()>>) -> io::Result<()> {
        let (mut reader, mut writer) = tokio::io::split(self.stream);
        let (mut outbound, mut inbound) = tokio::io::split(self.io);
        let send = async move {
            tokio::io::copy(&mut outbound, &mut writer).await?;
            writer.shutdown().await?;
            // Tonic may have dropped its stream rather than waited on shutdown.
            let _ = self.fin_sent.send(());
            io::Result::Ok(())
        };
        let receive = async move {
            let mut bytes = vec![0; 16 * 1024];
            loop {
                let n = reader.read(&mut bytes).await?;
                if n == 0 {
                    self.peer_fin.store(true, Ordering::Release);
                    return inbound.shutdown().await;
                }
                if let Err(error) = inbound.write_all(&bytes[..n]).await {
                    if error.kind() != io::ErrorKind::BrokenPipe {
                        return Err(error);
                    }
                    // Tonic released the handle. Drain the peer so its writes
                    // can finish even if it has filled the entire receive ring.
                    return tokio::io::copy(&mut reader, &mut tokio::io::sink())
                        .await
                        .map(|_| ());
                }
            }
        };
        tokio::try_join!(
            async { progress.await.map_err(io::Error::other) },
            send,
            receive
        )?;
        Ok(())
    }
}
