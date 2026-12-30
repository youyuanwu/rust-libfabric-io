use crate::endpoint::{Buffer, Operation, QueueDepths};
use crate::queue::{Batch, CqData, WriteQueue, receive_info};
use crate::threading::Access;
use crate::{Endpoint, Error, ExportedRegion, RemoteAccess, RemoteRegion, Result};
use crate::{Local, Shared, Threading};
use event_listener::Event;
use futures_channel::oneshot;
use futures_util::task::AtomicWaker;
use libfabric_io_sys::*;
use std::collections::HashMap;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::ops::Deref;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

mod slot;
#[cfg(feature = "tokio")]
mod tokio_fd;
pub(crate) use slot::Slot;

/// The original receive allocation and the length of the received message.
#[derive(Debug)]
pub struct Received {
    /// Allocation supplied when posting the receive, including any unused capacity.
    pub buffer: Vec<u8>,
    /// Number of bytes placed in `buffer`, zero for a remote WRITE notification.
    pub len: usize,
    /// `Write` means the receive was consumed without modifying its buffer.
    pub cq_data: Option<CqData>,
    /// Provider-reported RMA byte count for a receive consumed by a WRITE.
    pub remote_write_len: Option<usize>,
    /// The actual tag of a tagged receive, including bits ignored for matching.
    pub tag: Option<u64>,
    /// Known source peer for reliable datagrams.
    pub source: Option<SocketAddr>,
}

/// A posted operation. Dropping the ticket detaches the waiter, not the buffer.
#[must_use = "dropping the ticket detaches the operation"]
pub struct Submitted<T, M: Threading = Local> {
    result: oneshot::Receiver<Result<Received>>,
    output: fn(Received) -> T,
    _endpoint: AsyncEndpoint<M>,
}

impl<T, M: Threading> Future for Submitted<T, M> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = ready!(Pin::new(&mut self.result).poll(cx)).map_err(|_| Error::Closed)?;
        Poll::Ready(result.map(self.output))
    }
}

/// Failure to submit an operation without waiting for queue capacity.
#[derive(Debug, thiserror::Error)]
pub enum TrySubmitError<B = Vec<u8>> {
    /// No operation was posted. Returns the supplied buffer, or `()` for atomics.
    #[error("submission would block")]
    WouldBlock(B),
    /// Validation or submission failed rather than encountering temporary backpressure.
    #[error(transparent)]
    Failed(#[from] Error),
}

struct Pending<M: Threading> {
    work: Work<M>,
    direction: u32,
}

enum Work<M: Threading> {
    Owned(Buffer, oneshot::Sender<Result<Received>>),
    Slot(Slot<M>),
}

enum Payload<'a, M: Threading> {
    Owned(Vec<u8>),
    Slot(&'a mut Slot<M>),
}

impl<M: Threading> Payload<'_, M> {
    fn unposted(self) -> Vec<u8> {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Slot(_) => Vec::new(),
        }
    }
}

struct State<M: Threading> {
    pending: HashMap<usize, Pending<M>>,
    setup_recv: Option<oneshot::Receiver<Result<Received>>>,
    endpoint: Endpoint,
    next_id: usize,
    transmits: usize,
    depths: QueueDepths,
    retry: bool,
    watch_disconnect: bool,
    disconnect: bool,
    no_handles: bool,
}

// SAFETY: into_mode checks the actual domain before creating State<Shared>.
// All endpoint, queue, AV and MR handles belong to this FI_THREAD_SAFE
// domain. Only the fabric and export receipts have outside owners (Arc).
// The mutex serializes posts, CQ dispatch, key allocation and retirement.
// Neither raw handles nor references into State escape the guard.
unsafe impl Send for State<Shared> {}

struct Core<M: Threading> {
    state: M::Lock<Option<State<M>>>,
    writes: M::Lock<WriteQueue>,
    write_ready: Event,
    progress: AtomicWaker,
    capacity: Event,
}

// The driver owns the core but not a handle. Only the final handle/ticket
// runs this destructor, including when two workers drop clones concurrently.
struct Handles<M: Threading>(M::Ptr<Core<M>>);

impl<M: Threading> Deref for Handles<M> {
    type Target = Core<M>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<M: Threading> Drop for Handles<M> {
    fn drop(&mut self) {
        if let Some(state) = self.state.access().as_mut() {
            state.no_handles = true;
        }
        self.progress.wake();
    }
}

/// Cloneable direct submission handle. `AsyncEndpoint<Shared>` is `Send + Sync`.
#[derive(Clone)]
pub struct AsyncEndpoint<M: Threading = Local>(M::Ptr<Handles<M>>);

/// Drives a single endpoint's queues. Dropping it retires all outstanding work.
#[must_use = "drive run() alongside submission and completion futures"]
pub struct CompletionDriver<M: Threading = Local>(M::Ptr<Core<M>>);

impl Endpoint {
    /// Maximum per-direction depth supported by this endpoint and its shared CQ.
    pub fn max_async_depth(&self) -> usize {
        self.max_depths.send.min(self.max_depths.recv)
    }

    /// Use independent transmit (SEND, READ, WRITE, atomics) and receive budgets.
    pub fn into_async(self, depth: usize) -> Result<(AsyncEndpoint, CompletionDriver)> {
        self.into_local(depth)
    }

    /// Direct submission and progress on the current thread.
    pub fn into_local(self, depth: usize) -> Result<(AsyncEndpoint, CompletionDriver)> {
        self.into_mode(QueueDepths::symmetric(depth))
    }

    /// Share submissions across workers, with one movable completion driver.
    pub fn into_shared(
        self,
        depth: usize,
    ) -> Result<(AsyncEndpoint<Shared>, CompletionDriver<Shared>)> {
        self.into_mode(QueueDepths::symmetric(depth))
    }

    pub(crate) fn into_mode<M: Threading>(
        mut self,
        depths: QueueDepths,
    ) -> Result<(AsyncEndpoint<M>, CompletionDriver<M>)> {
        self.ep()?;
        if M::SHARED && !self.domain().supports_shared() {
            return Err(Error::Unsupported("shared mode requires FI_THREAD_SAFE"));
        }
        if depths.send == 0
            || depths.recv == 0
            || depths.send > self.max_depths.send
            || depths.recv > self.max_depths.recv
        {
            return Err(Error::InvalidArgument(
                "depth must be in 1..=max_async_depth",
            ));
        }
        // A peer's setup SEND may already be on the CQ. Preserve its context
        // and charge one receive until dispatch, even before the stream polls.
        let mut pending = HashMap::with_capacity(depths.send + depths.recv);
        let setup_recv = self.take_preposted_recv().map(|buffer| {
            let (done, result) = oneshot::channel();
            pending.insert(
                Endpoint::INITIAL_RECV_ID,
                Pending {
                    work: Work::Owned(buffer, done),
                    direction: FI_RECV,
                },
            );
            result
        });
        let shared = M::Ptr::from(Core::<M> {
            writes: M::Lock::from(std::mem::take(&mut self.writes)),
            write_ready: Event::new(),
            state: M::Lock::from(Some(State {
                next_id: Endpoint::INITIAL_RECV_ID + pending.len(),
                pending,
                setup_recv,
                endpoint: self,
                transmits: 0,
                depths,
                retry: false,
                watch_disconnect: false,
                disconnect: false,
                no_handles: false,
            })),
            progress: AtomicWaker::new(),
            capacity: Event::new(),
        });
        let handles = M::Ptr::from(Handles::<M>(shared.clone()));
        Ok((AsyncEndpoint(handles), CompletionDriver(shared)))
    }
}

impl<M: Threading> AsyncEndpoint<M> {
    pub(crate) fn with_endpoint<T>(&self, f: impl FnOnce(&Endpoint) -> Result<T>) -> Result<T> {
        let guard = self.0.state.access();
        f(&guard.as_ref().ok_or(Error::Closed)?.endpoint)
    }

    pub(crate) fn take_setup_recv(&self) -> Result<Option<Submitted<Received, M>>> {
        let mut guard = self.0.state.access();
        let state = guard.as_mut().ok_or(Error::Closed)?;
        Ok(state.setup_recv.take().map(|result| Submitted {
            result,
            output: std::convert::identity,
            _endpoint: self.clone(),
        }))
    }

    /// Insert a peer into the endpoint's address vector synchronously.
    pub fn add_peer(&self, peer: SocketAddr) -> Result<()> {
        self.0
            .state
            .access()
            .as_mut()
            .ok_or(Error::Closed)?
            .endpoint
            .add_peer(peer)
    }

    /// Try to post an untagged message to a peer in the datagram address vector.
    pub fn try_send_to(
        &self,
        peer: SocketAddr,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(data, Operation::SendTo(peer), |done| done.buffer)
    }

    /// Wait for admission and local completion of a datagram send, returning its allocation.
    pub async fn send_to(&self, peer: SocketAddr, data: Vec<u8>) -> Result<Vec<u8>> {
        self.submit(data, Operation::SendTo(peer), |done| done.buffer)
            .await
    }

    /// Try to post a tagged message on a connected endpoint.
    pub fn try_send_tagged(
        &self,
        tag: u64,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(data, Operation::TaggedSend { peer: None, tag }, |done| {
            done.buffer
        })
    }

    /// Send a tagged message and recover its buffer on local completion.
    pub async fn send_tagged(&self, tag: u64, data: Vec<u8>) -> Result<Vec<u8>> {
        self.submit(data, Operation::TaggedSend { peer: None, tag }, |done| {
            done.buffer
        })
        .await
    }

    /// Try to post a tagged datagram to a peer in the address vector.
    pub fn try_send_tagged_to(
        &self,
        peer: SocketAddr,
        tag: u64,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(
            data,
            Operation::TaggedSend {
                peer: Some(peer),
                tag,
            },
            |done| done.buffer,
        )
    }

    /// Send a tagged datagram and recover its buffer on local completion.
    pub async fn send_tagged_to(
        &self,
        peer: SocketAddr,
        tag: u64,
        data: Vec<u8>,
    ) -> Result<Vec<u8>> {
        self.submit(
            data,
            Operation::TaggedSend {
                peer: Some(peer),
                tag,
            },
            |done| done.buffer,
        )
        .await
    }

    /// Try to post a tagged receive, ignoring the tag bits selected by `ignore`.
    pub fn try_recv_tagged(
        &self,
        tag: u64,
        ignore: u64,
        buffer: Vec<u8>,
    ) -> std::result::Result<Submitted<Received, M>, TrySubmitError> {
        self.post(
            buffer,
            Operation::TaggedRecv { tag, ignore },
            std::convert::identity,
        )
    }

    /// Match a tagged message, ignoring bits set in `ignore`.
    pub async fn recv_tagged(&self, tag: u64, ignore: u64, buffer: Vec<u8>) -> Result<Received> {
        self.submit(
            buffer,
            Operation::TaggedRecv { tag, ignore },
            std::convert::identity,
        )
        .await
    }

    /// Post now, returning the send allocation through its completion ticket.
    pub fn try_send(
        &self,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(data, Operation::Send(None), |done| done.buffer)
    }

    /// Try to send a message with a data word for the peer's completion queue.
    pub fn try_send_with_data(
        &self,
        message: Vec<u8>,
        data: u64,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(message, Operation::Send(Some(data)), |done| done.buffer)
    }

    /// Post a receive for up to `buffer.len()` bytes.
    pub fn try_recv(
        &self,
        buffer: Vec<u8>,
    ) -> std::result::Result<Submitted<Received, M>, TrySubmitError> {
        self.post(buffer, Operation::Recv, std::convert::identity)
    }

    /// Wait for admission and local send completion.
    pub async fn send(&self, data: Vec<u8>) -> Result<Vec<u8>> {
        self.submit(data, Operation::Send(None), |done| done.buffer)
            .await
    }

    /// Send a message with remote completion data and recover its buffer on local completion.
    pub async fn send_with_data(&self, message: Vec<u8>, data: u64) -> Result<Vec<u8>> {
        self.submit(message, Operation::Send(Some(data)), |done| done.buffer)
            .await
    }

    /// Wait for admission and one complete message.
    pub async fn recv(&self, buffer: Vec<u8>) -> Result<Received> {
        self.submit(buffer, Operation::Recv, std::convert::identity)
            .await
    }

    /// On `FI_RX_CQ_DATA` this posts a zero-byte receive. Otherwise wait for
    /// an unsolicited notification, independent of posted message receives.
    pub async fn recv_write_data(&self) -> Result<u64> {
        loop {
            let ready = self.0.write_ready.listen();
            let consumes_recv = {
                let guard = self.0.state.access();
                if let Some(value) = self.0.writes.access().pop() {
                    return Ok(value);
                }
                let domain = guard.as_ref().ok_or(Error::Closed)?.endpoint.domain();
                if !domain.supports_rma() {
                    return Err(Error::Unsupported("RMA not negotiated"));
                }
                domain.check_data(0)?;
                domain.write_data_requires_recv()
            };
            if consumes_recv {
                return match self.recv(Vec::new()).await?.cq_data {
                    Some(CqData::Write(data)) => Ok(data),
                    _ => Err(Error::Unexpected("expected remote WRITE, got a message")),
                };
            }
            ready.await;
        }
    }

    /// Register a dedicated target buffer until the entire connection retires.
    pub fn export(&self, data: Vec<u8>, access: RemoteAccess) -> Result<ExportedRegion> {
        let grant = self
            .0
            .state
            .access()
            .as_mut()
            .ok_or(Error::Closed)?
            .endpoint
            .export(data, access)?;
        self.0.progress.wake();
        Ok(grant)
    }

    /// Try to read `buffer.len()` bytes from the remote byte offset into `buffer`.
    pub fn try_read(
        &self,
        remote: RemoteRegion,
        offset: usize,
        buffer: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        let op = Operation::read(remote, offset, buffer.len())?;
        self.post(buffer, op, |done| done.buffer)
    }

    /// Try to write `data` at the remote byte offset without notifying the peer's completion queue.
    pub fn try_write(
        &self,
        remote: RemoteRegion,
        offset: usize,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        let op = Operation::write(remote, offset, data.len(), None)?;
        self.post(data, op, |done| done.buffer)
    }

    /// Try to write `src` at the remote byte offset and deliver `data` to the peer's completion
    /// queue.
    pub fn try_write_with_data(
        &self,
        remote: RemoteRegion,
        offset: usize,
        src: Vec<u8>,
        data: u64,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        let op = Operation::write(remote, offset, src.len(), Some(data))?;
        self.post(src, op, |done| done.buffer)
    }

    /// Fill the entire buffer from a peer's published region.
    pub async fn read(
        &self,
        remote: RemoteRegion,
        offset: usize,
        buffer: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let op = Operation::read(remote, offset, buffer.len())?;
        self.submit(buffer, op, |done| done.buffer).await
    }

    /// Return the source buffer on local WRITE completion.
    pub async fn write(
        &self,
        remote: RemoteRegion,
        offset: usize,
        data: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let op = Operation::write(remote, offset, data.len(), None)?;
        self.submit(data, op, |done| done.buffer).await
    }

    /// Write `src` with remote completion data. Local completion does not imply peer consumption.
    pub async fn write_with_data(
        &self,
        remote: RemoteRegion,
        offset: usize,
        src: Vec<u8>,
        data: u64,
    ) -> Result<Vec<u8>> {
        let op = Operation::write(remote, offset, src.len(), Some(data))?;
        self.submit(src, op, |done| done.buffer).await
    }

    pub(crate) async fn submit<T>(
        &self,
        data: Vec<u8>,
        op: Operation,
        output: fn(Received) -> T,
    ) -> Result<T> {
        self.admit(data, op, output).await?.await
    }

    pub(crate) async fn admit<T>(
        &self,
        mut data: Vec<u8>,
        op: Operation,
        output: fn(Received) -> T,
    ) -> Result<Submitted<T, M>> {
        let mut blocked = false;
        loop {
            // Recheck after subscribing: another worker may have completed
            // or retired the endpoint since the previous admission attempt.
            let ready = blocked.then(|| self.0.capacity.listen());
            match self.post(data, op, output) {
                Ok(ticket) => return Ok(ticket),
                Err(TrySubmitError::Failed(error)) => return Err(error),
                Err(TrySubmitError::WouldBlock(buffer)) => {
                    data = buffer;
                    if let Some(ready) = ready {
                        ready.await;
                    }
                    blocked = true;
                }
            }
        }
    }

    pub(crate) fn post<T>(
        &self,
        data: Vec<u8>,
        op: Operation,
        output: fn(Received) -> T,
    ) -> std::result::Result<Submitted<T, M>, TrySubmitError> {
        let result = self
            .post_payload(Payload::Owned(data), op)?
            .expect("owned ticket");
        Ok(Submitted {
            result,
            output,
            _endpoint: self.clone(),
        })
    }

    fn post_payload(
        &self,
        payload: Payload<'_, M>,
        op: Operation,
    ) -> std::result::Result<Option<oneshot::Receiver<Result<Received>>>, TrySubmitError> {
        let mut guard = self.0.state.access();
        let state = guard.as_mut().ok_or(Error::Closed)?;
        let dest = op.validate(&state.endpoint)?;
        let direction = op.flag();
        let full = if direction == FI_RECV {
            state.pending.len() - state.transmits == state.depths.recv
        } else {
            state.transmits == state.depths.send
        };
        if full {
            return Err(TrySubmitError::WouldBlock(payload.unposted()));
        }
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or(Error::Unexpected("operation ID exhausted"))?;
        let ep = state.endpoint.ep()?.ptr();
        let domain = state.endpoint.domain();
        let (work, result) = match payload {
            Payload::Owned(data) => {
                let buffer = Buffer::new(domain, data, direction)?;
                let (done, result) = oneshot::channel();
                (Work::Owned(buffer, done), Some(result))
            }
            Payload::Slot(slot) => (Work::Slot(slot.pending(domain, direction)?), None),
        };
        state.pending.insert(id, Pending { work, direction });
        // FI_CONTEXT and FI_CONTEXT2 are excluded at domain creation. The provider
        // only echoes this opaque ID; the registry owns the allocation before post.
        let pending = state
            .pending
            .get_mut(&id)
            .expect("operation just registered");
        let context = std::ptr::without_provenance_mut(id);
        // SAFETY: the live endpoint owns the pending entry through CQ dispatch or retirement.
        let posted = unsafe {
            match &mut pending.work {
                Work::Owned(buffer, _) => buffer.post(ep, op, dest, context, None),
                Work::Slot(slot) => slot.submit(ep, op, dest, context),
            }
        };
        if let Err(error) = posted {
            let pending = state
                .pending
                .remove(&id)
                .expect("failed post still registered");
            if matches!(error, Error::Fabric { code, .. } if code == FI_EAGAIN as i32) {
                let data = match pending.work {
                    Work::Owned(buffer, _) => buffer.into_vec()?,
                    Work::Slot(_) => Vec::new(),
                };
                state.retry = true;
                drop(guard);
                self.0.progress.wake();
                return Err(TrySubmitError::WouldBlock(data));
            }
            return Err(error.into());
        }
        state.transmits += usize::from(direction != FI_RECV);
        drop(guard);
        self.0.progress.wake();
        Ok(result)
    }

    /// Abort outstanding work and stop the driver. All clones become closed.
    pub fn abort(&self) -> Result<()> {
        self.0.close()
    }

    pub(crate) fn watch_disconnect(&self) {
        if let Some(state) = self.0.state.access().as_mut() {
            state.watch_disconnect = true;
        }
        self.0.progress.wake();
    }

    pub(crate) fn disconnect(&self) -> Result<()> {
        // Only the private stream connector requests shutdown, after the
        // final protocol exchange. Let the driver own both shutdown and close.
        self.0
            .state
            .access()
            .as_mut()
            .ok_or(Error::Closed)?
            .disconnect = true;
        self.0.progress.wake();
        Ok(())
    }
}

impl<M: Threading> State<M> {
    fn retire(&mut self) -> Result<()> {
        if self.endpoint.ep().is_err() {
            return Ok(());
        }
        let result = self.endpoint.retire();
        for pending in self.pending.values_mut() {
            match &mut pending.work {
                Work::Owned(buffer, _) if result.is_err() => buffer.retain_storage(),
                Work::Owned(..) => {}
                Work::Slot(slot) => slot.retire(result.is_ok()),
            }
        }
        result
    }
}

impl<M: Threading> Drop for State<M> {
    fn drop(&mut self) {
        // Also guard unwinding before Core::close: the registry must never
        // drop an in-flight buffer before the native endpoint is retired.
        if let Err(error) = self.retire() {
            tracing::error!(%error, "async endpoint close failed; retaining pending storage");
        }
    }
}

impl<M: Threading> Core<M> {
    fn close(&self) -> Result<()> {
        let mut guard = self.state.access();
        let Some(mut state) = guard.take() else {
            return Ok(());
        };
        let shutdown = if state.disconnect {
            state.endpoint.ep().and_then(|ep| {
                crate::error::check("fi_shutdown", unsafe { fi_shutdown(ep.ptr(), 0) })
            })
        } else {
            Ok(())
        };
        let retired = state.retire();
        if let (Err(_), Err(error)) = (&shutdown, &retired) {
            tracing::error!(%error, "endpoint retirement failed after shutdown error");
        }
        drop(guard);
        drop(state);
        self.write_ready.notify(usize::MAX);
        self.capacity.notify(usize::MAX);
        self.progress.wake();
        shutdown.and(retired)
    }
}

impl<M: Threading> CompletionDriver<M> {
    pub(crate) fn close(self) -> Result<()> {
        self.0.close()
    }

    /// Runtime-independent busy polling. Each poll handles at most 32 completions.
    pub async fn run(self) -> Result<()> {
        self.drive(|_| Ok(false), |_| unreachable!("busy polling never parks"))
            .await?;
        self.close()
    }

    async fn drive(
        &self,
        can_park: impl Fn(&Endpoint) -> Result<bool>,
        ready: impl Fn(&mut Context<'_>) -> Result<(bool, bool)>,
    ) -> Result<()> {
        let mut check_events = true;
        poll_fn(|cx| {
            self.0.progress.register(cx.waker());
            let mut batch = Batch::default();
            for remaining in (1..=32).rev() {
                let mut guard = self.0.state.access();
                let Some(state) = guard.as_mut() else {
                    return Poll::Ready(Ok(()));
                };
                if state.no_handles || state.disconnect {
                    return Poll::Ready(Ok(()));
                }
                let Some(entry) = batch.read(&state.endpoint, remaining)? else {
                    // On verbs, even an empty EQ read enters the kernel. After
                    // a successful trywait, let EQ readiness request the next
                    // probe. A provider refusing to park still needs progress.
                    if (check_events || state.watch_disconnect || state.pending.is_empty())
                        && let Some(eq) = state.endpoint.events()
                    {
                        match eq.check_connection() {
                            // A peer can close immediately after the final transfer. Do not
                            // turn tickets already completed in this sweep into a driver error.
                            Err(Error::Closed)
                                if state.pending.is_empty()
                                    || (state.watch_disconnect && state.transmits == 0) =>
                            {
                                return Poll::Ready(Ok(()));
                            }
                            result => result?,
                        }
                    }
                    let retry = std::mem::take(&mut state.retry);
                    // Manual progress also drives incoming RMA and lazy RDM connections.
                    let active = !state.pending.is_empty()
                        || !state.endpoint.exports.is_empty()
                        || state.endpoint.addresses().is_some()
                        || state.watch_disconnect;
                    let park = active && can_park(&state.endpoint)?;
                    drop(guard);
                    if retry {
                        self.0.capacity.notify(usize::MAX);
                    }
                    // FD readiness may register or drop an application waker.
                    check_events = true;
                    if park {
                        let (cq, eq) = ready(cx)?;
                        check_events = eq;
                        if !cq && !eq {
                            return Poll::Pending;
                        }
                    }
                    if active {
                        cx.waker().wake_by_ref();
                    }
                    return Poll::Pending;
                };
                if let Some(data) = entry.unsolicited_write(state.endpoint.domain())? {
                    self.0.writes.access().push(data)?;
                    drop(guard);
                    self.0.write_ready.notify(usize::MAX);
                    continue;
                }
                let pending = state
                    .pending
                    .get(&entry.id)
                    .ok_or(Error::Unexpected("unknown operation ID"))?;
                entry.validate(pending.direction)?;
                let pending = state
                    .pending
                    .remove(&entry.id)
                    .expect("validated operation ID");
                state.transmits -= usize::from(pending.direction != FI_RECV);
                let (buffer, done) = match pending.work {
                    Work::Slot(slot) => {
                        slot.complete(
                            entry
                                .result
                                .map(|msg| (receive_info(&msg, entry.source), msg.len)),
                        );
                        continue;
                    }
                    Work::Owned(buffer, done) => (buffer, done),
                };
                let result = entry.result.and_then(|msg| {
                    let buffer = buffer.into_vec()?;
                    let info = receive_info(&msg, entry.source);
                    let len = if pending.direction == FI_RECV {
                        info.len
                    } else {
                        buffer.len()
                    };
                    if len > buffer.len() {
                        return Err(Error::Unexpected("oversized receive completion"));
                    }
                    Ok(Received {
                        buffer,
                        len,
                        cq_data: info.cq_data,
                        remote_write_len: matches!(info.cq_data, Some(CqData::Write(_)))
                            .then_some(msg.len),
                        tag: info.tag,
                        source: info.source,
                    })
                });
                drop(guard);
                let _ = done.send(result);
                self.0.capacity.notify(usize::MAX);
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await
    }
}

impl<M: Threading> Drop for CompletionDriver<M> {
    fn drop(&mut self) {
        if let Err(error) = self.0.close() {
            tracing::error!(%error, "async endpoint close failed; retaining pending storage");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FabricInfo;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(5);

    fn tcp(infos: Vec<FabricInfo>) -> FabricInfo {
        infos
            .into_iter()
            .find(|i| i.provider_name() == c"tcp")
            .expect("TCP loopback")
    }

    #[test]
    fn failed_preparation_retires_the_endpoint_with_a_posted_receive() -> Result<()> {
        let listener = tcp(FabricInfo::for_listen_rma(([127, 0, 0, 1], 0).into())?)
            .open()?
            .listen()?;
        let fabric = tcp(FabricInfo::for_connect_rma(listener.local_addr()?)?).open()?;
        let mut grant = None;
        let result = fabric.connect_with_wait(WAIT, FI_WAIT_UNSPEC, 1, |ep| {
            grant = Some(ep.export(vec![7], RemoteAccess::Write)?);
            ep.prepost_recv(1)?;
            ep.prepost_recv(1)
        });
        assert!(matches!(
            result,
            Err(Error::InvalidArgument("receive already posted"))
        ));
        assert_eq!(grant.unwrap().try_reclaim()?, [7]);
        Ok(())
    }

    type Pair<M> = (AsyncEndpoint<M>, CompletionDriver<M>);

    fn preposted_pair() -> Result<(Pair<Local>, Pair<Shared>)> {
        let mut listener = tcp(FabricInfo::for_listen(([127, 0, 0, 1], 0).into())?)
            .open()?
            .listen()?;
        let address = listener.local_addr()?;
        let client = std::thread::spawn(move || {
            tcp(FabricInfo::for_connect(address)?)
                .open()?
                .connect_with_wait(WAIT, FI_WAIT_UNSPEC, 1, |ep| ep.prepost_recv(1))?
                .into_shared(1)
        });
        let server = listener
            .accept_with_wait(WAIT, FI_WAIT_UNSPEC, 1, |ep| ep.prepost_recv(1))?
            .into_local(1)?;
        Ok((server, client.join().unwrap()?))
    }

    #[tokio::test]
    async fn dropping_driver_before_first_poll_closes_setup_ticket() -> Result<()> {
        let (_peer, (endpoint, driver)) = preposted_pair()?;
        let ticket = endpoint.take_setup_recv()?.expect("preposted ticket");
        drop(driver);
        assert!(matches!(ticket.await, Err(Error::Closed)));
        Ok(())
    }

    #[tokio::test]
    async fn initial_receive_keeps_its_depth_and_completion_until_claimed() -> Result<()> {
        let ((a, da), (b, db)) = preposted_pair()?;
        assert!(matches!(
            a.try_recv(vec![0]),
            Err(TrySubmitError::WouldBlock(_))
        ));
        assert!(matches!(
            b.try_recv(vec![0]),
            Err(TrySubmitError::WouldBlock(_))
        ));

        async fn exchange<M: Threading>(ep: AsyncEndpoint<M>) -> Result<()> {
            ep.send(vec![1]).await?;
            // At depth one the second receive cannot be admitted until the
            // initial completion has been dispatched, before we take its ticket.
            let (_, next) = tokio::try_join!(ep.send(vec![2]), ep.recv(vec![0]))?;
            assert_eq!(next.buffer, [2]);
            let initial = ep.take_setup_recv()?.expect("preposted ticket");
            assert!(ep.take_setup_recv()?.is_none());
            assert_eq!(initial.await?.buffer, [1]);
            Ok(())
        }
        tokio::time::timeout(WAIT, async {
            tokio::try_join!(da.run(), db.run(), exchange(a), exchange(b))
        })
        .await
        .expect("setup receive stalled")?;
        Ok(())
    }
}
