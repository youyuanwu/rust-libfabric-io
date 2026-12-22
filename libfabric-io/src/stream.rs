//! Ordered bytes over SEND/RECV messages and RMA rings.

#![forbid(unsafe_code)]

use crate::threading::Access;
use crate::{AsyncEndpoint, CompletionDriver, Endpoint, Error, Local, Received, Result, Threading};
use futures_io::{AsyncRead, AsyncWrite};
use futures_util::future::try_join;
use futures_util::task::AtomicWaker;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

mod credit;
mod read;

pub(crate) const FRAME_SIZE: usize = 64 * 1024;
pub(crate) const READ_WRITE_SIZE: usize = 4096;
const READ_AHEAD: usize = 8;
const DRAINED: u8 = 2;

#[derive(Clone, Copy)]
pub(crate) enum Role {
    Connector,
    Acceptor,
}

enum Frame {
    Message(Received),
    Slot { offset: usize, len: usize },
}

#[derive(Default)]
struct State {
    readable: VecDeque<Frame>,
    spare: Vec<Vec<u8>>,
    offset: usize,
    consumed: u32,
    read_tail: usize,
    // Empty means writable, nonempty means queued, None means posted.
    output: Option<Vec<u8>>,
    sealed: bool,
    fin_sent: bool,
    peer_fin: bool,
    released: bool,
    failure: Option<io::ErrorKind>,
    post_error: Option<Error>,
}

enum Transport<M: Threading> {
    Messages,
    Credit(credit::Ring),
    Read(Box<read::Ring<M>>),
}

struct Shared<M: Threading> {
    state: M::Lock<State>,
    transport: Transport<M>,
    reader: AtomicWaker,
    writer: AtomicWaker,
    progress: AtomicWaker,
}

impl<M: Threading> Shared<M> {
    fn fail(&self, kind: io::ErrorKind) {
        self.state.access().failure.get_or_insert(kind);
        self.reader.wake();
        self.writer.wake();
        self.progress.wake();
    }
}

/// A full-duplex byte stream. Drive its [`StreamDriver`] concurrently.
/// Dropping the stream seals writes and discards unread bytes; it does not abort.
pub struct ByteStream<M: Threading = Local>(M::Ptr<Shared<M>>);

/// Owns protocol progress and completion polling, including after the stream is dropped.
#[must_use = "drive run() or run_tokio() alongside stream I/O"]
pub struct StreamDriver<M: Threading = Local> {
    protocol: Protocol<M>,
    completions: CompletionDriver<M>,
}

struct Protocol<M: Threading> {
    shared: M::Ptr<Shared<M>>,
    endpoint: AsyncEndpoint<M>,
    role: Role,
    finished: bool,
}

async fn receive<M: Threading>(
    ep: &AsyncEndpoint<M>,
    len: usize,
) -> Result<crate::Submitted<Received, M>> {
    ep.admit(
        vec![0; len],
        crate::endpoint::Operation::Recv,
        std::convert::identity,
    )
    .await
}

impl Endpoint {
    /// Dedicate an ordered, connected message endpoint to byte I/O.
    /// Both peers must use this protocol from the start of the connection.
    pub fn into_stream(self) -> Result<(ByteStream, StreamDriver)> {
        self.stream(|_| Ok(Transport::Messages))
    }

    /// Dedicate a connected RMA endpoint to a credit-controlled byte ring.
    /// Both peers must select this transport and drive setup concurrently.
    pub fn into_credit_ring(self) -> Result<(ByteStream, StreamDriver)> {
        self.stream(|ep| credit::Ring::new(ep).map(Transport::Credit))
    }

    /// Pipeline WRITEs while sampling the peer's consumed head with one READ.
    /// Requires coherent RDMA CM InfiniBand RC, untorn aligned four-byte
    /// remote reads and matching native byte order. TCP is not supported.
    pub fn into_read_ring(self) -> Result<(ByteStream, StreamDriver)> {
        self.stream(|ep| Ok(Transport::Read(Box::new(read::Ring::new(ep)?))))
    }

    /// Like [`Self::into_stream`], with a movable stream and driver.
    pub fn into_shared_stream(
        self,
    ) -> Result<(ByteStream<crate::Shared>, StreamDriver<crate::Shared>)> {
        self.stream(|_| Ok(Transport::Messages))
    }

    /// Like [`Self::into_credit_ring`], with a movable stream and driver.
    pub fn into_shared_credit_ring(
        self,
    ) -> Result<(ByteStream<crate::Shared>, StreamDriver<crate::Shared>)> {
        self.stream(|ep| credit::Ring::new(ep).map(Transport::Credit))
    }

    /// Like [`Self::into_read_ring`], with a movable stream and driver.
    pub fn into_shared_read_ring(
        self,
    ) -> Result<(ByteStream<crate::Shared>, StreamDriver<crate::Shared>)> {
        self.stream(|ep| Ok(Transport::Read(Box::new(read::Ring::new(ep)?))))
    }

    fn stream<M: Threading>(
        mut self,
        prepare: impl FnOnce(&mut Self) -> Result<Transport<M>>,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let role = self.stream_role.ok_or(Error::Unsupported(
            "streams require an ordered FI_EP_MSG endpoint with 64 KiB messages",
        ))?;
        if !self.exports.is_empty() {
            return Err(Error::InvalidArgument(
                "stream endpoint has published regions",
            ));
        }
        let transport = prepare(&mut self)?;
        let depth = match transport {
            Transport::Messages => 1,
            Transport::Credit(_) => credit::DEPTH,
            Transport::Read(_) => read::DEPTH,
        };
        let (endpoint, completions) = self.into_mode::<M>(depth)?;
        let state = State {
            output: (!matches!(transport, Transport::Read(_)))
                .then(|| Vec::with_capacity(FRAME_SIZE)),
            ..State::default()
        };
        let shared = M::Ptr::from(Shared::<M> {
            transport,
            state: M::Lock::from(state),
            reader: AtomicWaker::new(),
            writer: AtomicWaker::new(),
            progress: AtomicWaker::new(),
        });
        let protocol = Protocol {
            shared: shared.clone(),
            endpoint,
            role,
            finished: false,
        };
        Ok((
            ByteStream(shared),
            StreamDriver {
                protocol,
                completions,
            },
        ))
    }
}

impl<M: Threading> StreamDriver<M> {
    /// Run with runtime-independent busy polling.
    pub async fn run(self) -> Result<()> {
        self.protocol.drive(self.completions.run()).await
    }

    /// Park on Tokio wait descriptors from `connect_fd` or `accept_fd`.
    #[cfg(feature = "tokio")]
    pub async fn run_tokio(self) -> Result<()> {
        self.protocol.drive(self.completions.run_tokio()).await
    }
}

impl<M: Threading> Protocol<M> {
    async fn drive(mut self, completions: impl Future<Output = Result<()>>) -> Result<()> {
        let result = {
            let mut work = pin!(try_join(completions, self.exchange()));
            poll_fn(|cx| {
                // The two protocol loops share this task; application I/O wakes it directly.
                self.shared.progress.register(cx.waker());
                if self.shared.state.access().failure.is_some() {
                    let error = self
                        .shared
                        .state
                        .access()
                        .post_error
                        .take()
                        .unwrap_or(Error::Closed);
                    return Poll::Ready(Err(error));
                }
                work.as_mut().poll(cx)
            })
            .await
        };
        self.finished = true;
        self.shared.progress.take();
        if let Err(error) = result {
            self.shared.fail(match error {
                Error::Unexpected(_) => io::ErrorKind::InvalidData,
                _ => io::ErrorKind::UnexpectedEof,
            });
            return Err(error);
        }
        Ok(())
    }

    async fn exchange(&self) -> Result<()> {
        match &self.shared.transport {
            Transport::Credit(ring) => return ring.exchange(self).await,
            Transport::Read(ring) => return ring.exchange(self).await,
            Transport::Messages => {}
        }
        try_join(self.receive(), self.send()).await?;
        // FIN is an empty SEND. Only after both FINs is the one-byte marker control data.
        match self.role {
            Role::Acceptor => {
                self.endpoint.send(vec![DRAINED]).await?;
                self.endpoint.watch_disconnect();
                Ok(())
            }
            Role::Connector => {
                let ack = self.endpoint.recv(vec![0; 1]).await?;
                if ack.len != 1
                    || ack.buffer[0] != DRAINED
                    || ack.cq_data.is_some()
                    || ack.tag.is_some()
                {
                    return Err(Error::Unexpected("missing stream DRAINED marker"));
                }
                self.endpoint.disconnect()
            }
        }
    }

    async fn receive(&self) -> Result<()> {
        loop {
            let buffer = poll_fn(|_| {
                let mut state = self.shared.state.access();
                if state.readable.len() == READ_AHEAD {
                    return Poll::Pending;
                }
                Poll::Ready(state.spare.pop().unwrap_or_else(|| vec![0; FRAME_SIZE]))
            })
            .await;
            let received = self.endpoint.recv(buffer).await?;
            if received.cq_data.is_some() || received.tag.is_some() {
                return Err(Error::Unexpected("non-plain stream message"));
            }
            let fin = received.len == 0;
            {
                let mut state = self.shared.state.access();
                if fin {
                    state.peer_fin = true;
                } else if state.released {
                    state.spare.push(received.buffer);
                } else {
                    state.readable.push_back(Frame::Message(received));
                }
            }
            self.shared.reader.wake();
            if fin {
                return Ok(());
            }
        }
    }

    async fn next_output(&self) -> Vec<u8> {
        poll_fn(|_| {
            let mut state = self.shared.state.access();
            if !state.sealed && state.output.as_ref().is_some_and(Vec::is_empty) {
                return Poll::Pending;
            }
            Poll::Ready(state.output.take().expect("no concurrent stream send"))
        })
        .await
    }

    fn sent(&self, mut buffer: Vec<u8>, fin: bool) {
        buffer.clear();
        {
            let mut state = self.shared.state.access();
            state.output = Some(buffer);
            state.fin_sent = fin;
        }
        self.shared.writer.wake();
    }

    async fn send(&self) -> Result<()> {
        loop {
            let buffer = self.next_output().await;
            let fin = buffer.is_empty();
            let buffer = self.endpoint.send(buffer).await?;
            self.sent(buffer, fin);
            if fin {
                return Ok(());
            }
        }
    }
}

impl<M: Threading> Drop for Protocol<M> {
    fn drop(&mut self) {
        if !self.finished {
            self.shared.fail(io::ErrorKind::ConnectionAborted);
        }
    }
}

impl<M: Threading> ByteStream<M> {
    /// Stop both directions without waiting for FIN. The driver performs teardown.
    pub fn abort(&self) {
        self.0.fail(io::ErrorKind::ConnectionAborted);
    }

    fn poll_bytes<'a>(
        &self,
        cx: &mut Context<'_>,
        capacity: usize,
        destination: impl FnOnce(usize) -> &'a mut [u8],
    ) -> Poll<io::Result<usize>> {
        if capacity == 0 {
            return Poll::Ready(Ok(0));
        }
        self.0.reader.register(cx.waker());
        let mut state = self.0.state.access();
        let Some(msg) = state.readable.front() else {
            return if state.peer_fin {
                Poll::Ready(Ok(0))
            } else if let Some(kind) = state.failure {
                Poll::Ready(Err(kind.into()))
            } else {
                Poll::Pending
            };
        };
        let len = match msg {
            Frame::Message(msg) => msg.len,
            Frame::Slot { len, .. } => *len,
        };
        let n = capacity.min(len - state.offset);
        let dst = destination(n);
        match msg {
            Frame::Message(msg) => dst.copy_from_slice(&msg.buffer[state.offset..state.offset + n]),
            Frame::Slot { offset, .. } => {
                let memory = match &self.0.transport {
                    Transport::Credit(ring) => &ring.memory,
                    Transport::Read(ring) => &ring.memory,
                    Transport::Messages => unreachable!("slot belongs to a ring"),
                };
                if let Err(error) = memory.copy_into(offset + state.offset, dst) {
                    drop(state);
                    self.0.fail(error.kind());
                    return Poll::Ready(Err(error));
                }
            }
        }
        state.offset += n;
        if state.offset == len {
            match state.readable.pop_front().unwrap() {
                Frame::Message(msg) => state.spare.push(msg.buffer),
                Frame::Slot { .. } => {
                    if let Transport::Read(ring) = &self.0.transport {
                        ring.release(&state);
                    } else {
                        state.consumed = state.consumed.wrapping_add(1);
                    }
                }
            }
            state.offset = 0;
            drop(state);
            self.0.progress.wake();
        }
        Poll::Ready(Ok(n))
    }

    fn poll_send(&self, cx: &mut Context<'_>, slices: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        if slices.iter().all(|slice| slice.is_empty()) {
            return Poll::Ready(Ok(0));
        }
        self.0.writer.register(cx.waker());
        let mut state = self.0.state.access();
        if state.sealed || state.failure.is_some() {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if let Transport::Read(ring) = &self.0.transport {
            drop(state);
            return ring.poll_write(&self.0, cx, slices);
        }
        let Some(buf) = state.output.as_mut().filter(|buf| buf.is_empty()) else {
            return Poll::Pending;
        };
        for slice in slices {
            let size = slice.len().min(FRAME_SIZE - buf.len());
            buf.extend_from_slice(&slice[..size]);
            if buf.len() == FRAME_SIZE {
                break;
            }
        }
        let n = buf.len();
        drop(state);
        self.0.progress.wake();
        Poll::Ready(Ok(n))
    }

    fn poll_drain(&self, cx: &mut Context<'_>, shutdown: bool) -> Poll<io::Result<()>> {
        self.0.writer.register(cx.waker());
        let mut state = self.0.state.access();
        if state.failure.is_some() {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        if shutdown && !state.sealed {
            state.sealed = true;
            drop(state);
            self.0.progress.wake();
            return Poll::Pending;
        }
        let flushed = match &self.0.transport {
            Transport::Read(ring) => ring.flushed(),
            _ => state.output.as_ref().is_some_and(Vec::is_empty),
        };
        if state.fin_sent || (!state.sealed && flushed) {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }
}

impl<M: Threading> Drop for ByteStream<M> {
    fn drop(&mut self) {
        {
            let mut state = self.0.state.access();
            state.released = true;
            state.sealed = true;
            state.consumed = state.consumed.wrapping_add(state.readable.len() as u32);
            state.readable.clear();
            if let Transport::Read(ring) = &self.0.transport {
                ring.release(&state);
            }
        }
        self.0.progress.wake();
    }
}

impl<M: Threading> AsyncRead for ByteStream<M> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_bytes(cx, buf.len(), |n| &mut buf[..n])
    }
}

impl<M: Threading> AsyncWrite for ByteStream<M> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_send(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_send(cx, bufs)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_drain(cx, false)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_drain(cx, true)
    }
}

#[cfg(feature = "tokio")]
impl<M: Threading> tokio::io::AsyncRead for ByteStream<M> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.poll_bytes(cx, buf.remaining(), |n| buf.initialize_unfilled_to(n))
            .map_ok(|n| buf.advance(n))
    }
}

#[cfg(feature = "tokio")]
impl<M: Threading> tokio::io::AsyncWrite for ByteStream<M> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        AsyncWrite::poll_write(self, cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_send(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_drain(cx, false)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_drain(cx, true)
    }
}
