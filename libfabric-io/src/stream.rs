//! Ordered bytes over SEND/RECV messages and RMA rings.

#![forbid(unsafe_code)]

use crate::completion::Slot;
use crate::endpoint::Operation;
use crate::threading::Access;
use crate::{AsyncEndpoint, CompletionDriver, Endpoint, Error, Local, Received, Result, Threading};
use futures_io::{AsyncRead, AsyncWrite};
use futures_util::future::try_join;
use futures_util::task::AtomicWaker;
use libfabric_io_sys::{FI_RECV, FI_SEND, FI_WRITE};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

mod credit;
mod read;
pub use read::READ_RING_WINDOW;

pub(crate) const FRAME_SIZE: usize = 64 * 1024;
pub(crate) const READ_WRITE_SIZE: usize = 4096;
const WINDOW: usize = 8;
const DRAINED: u8 = 2;

#[derive(Clone, Copy)]
pub(crate) enum Role {
    Connector,
    Acceptor,
}

enum Frame<M: Threading> {
    Message(Slot<M>),
    Slot { offset: usize, len: usize },
}

#[derive(Default)]
struct State<M: Threading> {
    readable: VecDeque<Frame<M>>,
    spare: Vec<Slot<M>>,
    offset: usize,
    consumed: u32,
    read_tail: usize,
    // Empty means writable, nonempty means queued, None means posted.
    output: Option<Slot<M>>,
    send_spares: Vec<Slot<M>>,
    sending: bool,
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
    state: M::Lock<State<M>>,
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

async fn prepost<M: Threading>(
    ep: &AsyncEndpoint<M>,
    count: usize,
    len: usize,
) -> Result<VecDeque<Slot<M>>> {
    let mut posted = VecDeque::with_capacity(count);
    for _ in 0..count {
        let mut slot = ep.slot(len, FI_RECV)?;
        slot.post(ep, Operation::Recv).await?;
        posted.push_back(slot);
    }
    Ok(posted)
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

    /// Pipeline WRITEs while sampling the peer's consumed head and reposts.
    /// Requires coherent RDMA CM InfiniBand RC, untorn aligned words within
    /// eight-byte remote reads and matching native byte order. TCP is not supported.
    /// Established endpoints advertise 43 LFR2 notification slots to fit their CQ.
    /// Prefer [`crate::Fabric::connect_read_ring`] and [`crate::Listener::accept_read_ring`]
    /// when possible: an already connected endpoint cannot prepost the setup receive.
    pub fn into_read_ring(self) -> Result<(ByteStream, StreamDriver)> {
        self.read_ring(read::ESTABLISHED_WINDOW)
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
        self.read_ring(read::ESTABLISHED_WINDOW)
    }

    fn read_ring<M: Threading>(self, window: u16) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.stream(|ep| Ok(Transport::Read(Box::new(read::Ring::new(ep, window)?))))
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
            Transport::Messages => WINDOW.min(self.max_async_depth()),
            Transport::Credit(_) => credit::DEPTH,
            Transport::Read(ref ring) => ring.depth(),
        };
        let (endpoint, completions) = self.into_mode::<M>(depth)?;
        let mut state = State::<M>::default();
        let direction = match transport {
            Transport::Messages => {
                for _ in 0..depth {
                    state.spare.push(endpoint.slot(FRAME_SIZE, FI_RECV)?);
                }
                Some(FI_SEND)
            }
            Transport::Credit(_) => Some(FI_WRITE),
            Transport::Read(_) => None,
        };
        if let Some(direction) = direction {
            for _ in 0..depth.min(WINDOW) {
                let mut slot = endpoint.slot(FRAME_SIZE, direction)?;
                slot.clear();
                state.send_spares.push(slot);
            }
            state.output = state.send_spares.pop();
        }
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
        let result = self.protocol.drive(self.completions.run()).await;
        self.protocol.finish(result)
    }

    /// Park on Tokio wait descriptors from `connect_fd` or `accept_fd`.
    /// Shared drivers await blocking retirement even on a protocol error.
    #[cfg(feature = "tokio")]
    pub async fn run_tokio(self) -> Result<()> {
        let result = self.protocol.drive(self.completions.progress_tokio()).await;
        self.protocol
            .finish(self.completions.finish_tokio(result).await)
    }
}

impl<M: Threading> Protocol<M> {
    async fn drive(&self, completions: impl Future<Output = Result<()>>) -> Result<()> {
        let mut completions = pin!(completions);
        let mut exchange = pin!(self.exchange());
        let mut exchanged = false;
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
            let progress = completions.as_mut().poll(cx)?;
            if !exchanged {
                exchanged = exchange.as_mut().poll(cx)?.is_ready();
            }
            // Collect the last CQ sweep before reporting premature disconnect.
            // Once polling stops, a pending exchange cannot wait for more I/O.
            match progress {
                Poll::Pending => Poll::Pending,
                Poll::Ready(()) if exchanged => Poll::Ready(Ok(())),
                Poll::Ready(()) => Poll::Ready(Err(Error::Closed)),
            }
        })
        .await
    }

    fn finish(mut self, result: Result<()>) -> Result<()> {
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
        let (ack, ()) = try_join(self.receive(), self.send()).await?;
        // FIN is an empty SEND. Only after both FINs is the one-byte marker control data.
        match self.role {
            Role::Acceptor => {
                // A peer may disconnect in the same CQ sweep as this send's
                // completion. Only unused preposted receives remain then.
                self.endpoint.watch_disconnect();
                self.endpoint.send(vec![DRAINED]).await?;
                Ok(())
            }
            Role::Connector => {
                let mut slot = ack.expect("connector reserved the next receive");
                let (ack, _) = slot.wait().await?;
                let mut marker = [0];
                if ack.len == 1 {
                    slot.copy_into(0, &mut marker);
                }
                if ack.len != 1
                    || marker[0] != DRAINED
                    || ack.cq_data.is_some()
                    || ack.tag.is_some()
                {
                    return Err(Error::Unexpected("missing stream DRAINED marker"));
                }
                self.endpoint.disconnect()
            }
        }
    }

    async fn receive(&self) -> Result<Option<Slot<M>>> {
        let mut posted = VecDeque::with_capacity(WINDOW);
        loop {
            let (mut slot, received) = poll_fn(|cx| {
                loop {
                    let spare = self.shared.state.access().spare.pop();
                    let Some(mut slot) = spare else { break };
                    if !slot.post_or_retry(&self.endpoint, Operation::Recv, cx)? {
                        self.shared.state.access().spare.push(slot);
                        break;
                    }
                    posted.push_back(slot);
                }
                let Some(first) = posted.front_mut() else {
                    return Poll::Pending;
                };
                let (info, _) = std::task::ready!(first.poll())?;
                Poll::Ready(Result::Ok((posted.pop_front().unwrap(), info)))
            })
            .await?;
            if received.cq_data.is_some() || received.tag.is_some() {
                return Err(Error::Unexpected("non-plain stream message"));
            }
            if received.len == 0 {
                self.shared.state.access().peer_fin = true;
                self.shared.reader.wake();
                // DRAINED may already have landed in the next posted receive.
                if matches!(self.role, Role::Connector) {
                    if let Some(ack) = posted.pop_front() {
                        return Ok(Some(ack));
                    }
                    slot.post(&self.endpoint, Operation::Recv).await?;
                    return Ok(Some(slot));
                }
                return Ok(None);
            }
            {
                let mut state = self.shared.state.access();
                if state.released {
                    state.spare.push(slot);
                } else {
                    state.readable.push_back(Frame::Message(slot));
                }
            }
            self.shared.reader.wake();
        }
    }

    // One application-facing slot; rotate it on admission, not completion.
    // A sealed stream only hands the FIN slot back after all payloads retire.
    async fn payloads(
        &self,
        mut post: impl FnMut(&mut Slot<M>, &mut Context<'_>) -> Result<bool>,
    ) -> Result<Slot<M>> {
        let mut posted = VecDeque::<Slot<M>>::with_capacity(WINDOW);
        poll_fn(|cx| {
            let mut state = self.shared.state.access();
            let mut wake = false;
            while let Some(first) = posted.front_mut() {
                let Poll::Ready(done) = first.poll() else {
                    break;
                };
                done?;
                let mut slot = posted.pop_front().unwrap();
                slot.clear();
                state.send_spares.push(slot);
                wake = true;
            }
            state.sending = !posted.is_empty();
            if state.output.is_none() {
                state.output = state.send_spares.pop();
            }
            let Some(mut slot) = state.output.take() else {
                return Poll::Pending;
            };
            if slot.len() == 0 {
                if state.sealed && posted.is_empty() {
                    return Poll::Ready(Ok(slot));
                }
                state.output = Some(slot);
                drop(state);
            } else {
                drop(state);
                let accepted = post(&mut slot, cx)?;
                let mut state = self.shared.state.access();
                if accepted {
                    posted.push_back(slot);
                    state.sending = true;
                    state.output = state.send_spares.pop();
                    wake = state.output.is_some();
                } else {
                    state.output = Some(slot);
                }
            }
            if wake {
                self.shared.writer.wake();
            }
            Poll::Pending
        })
        .await
    }

    fn sent_fin(&self) {
        self.shared.state.access().fin_sent = true;
        self.shared.writer.wake();
    }

    async fn send(&self) -> Result<()> {
        let mut fin = self
            .payloads(|slot, cx| slot.post_or_retry(&self.endpoint, Operation::Send(None), cx))
            .await?;
        fin.post(&self.endpoint, Operation::Send(None)).await?;
        fin.wait().await?;
        self.sent_fin();
        Ok(())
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
            Frame::Message(msg) => msg.len(),
            Frame::Slot { len, .. } => *len,
        };
        let n = capacity.min(len - state.offset);
        let dst = destination(n);
        match msg {
            Frame::Message(msg) => msg.copy_into(state.offset, dst),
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
                Frame::Message(msg) => state.spare.push(msg),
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
        let Some(buf) = state.output.as_mut().filter(|buf| buf.len() == 0) else {
            return Poll::Pending;
        };
        let n = slices
            .iter()
            .map(|s| s.len())
            .fold(0, usize::saturating_add)
            .min(FRAME_SIZE);
        buf.gather(slices, n);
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
            _ => !state.sending && state.output.as_ref().is_some_and(|slot| slot.len() == 0),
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
            while let Some(frame) = state.readable.pop_front() {
                if let Frame::Message(slot) = frame {
                    state.spare.push(slot);
                }
            }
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
