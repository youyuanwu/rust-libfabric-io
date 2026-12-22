use crate::endpoint::{Buffer, Operation};
use crate::queue::{CqData, WriteQueue, receive_info};
use crate::threading::Access;
use crate::{Endpoint, Error, ExportedRegion, RemoteAccess, RemoteRegion, Result};
use crate::{Local, Shared, Threading};
use event_listener::Event;
use futures_channel::oneshot;
use futures_util::task::AtomicWaker;
use libfabric_io_sys::*;
use std::collections::HashMap;
use std::future::poll_fn;
use std::io::IoSlice;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::ops::Deref;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

#[cfg(feature = "tokio")]
mod tokio_fd;

/// The original receive allocation and the length of the received message.
#[derive(Debug)]
pub struct Received {
    pub buffer: Vec<u8>,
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

#[derive(Debug, thiserror::Error)]
pub enum TrySubmitError<B = Vec<u8>> {
    /// No operation was posted. Returns the supplied buffer, or `()` for atomics.
    #[error("submission would block")]
    WouldBlock(B),
    #[error(transparent)]
    Failed(#[from] Error),
}

struct Pending {
    buffer: Buffer,
    direction: u32,
    pooled: bool,
    done: oneshot::Sender<Result<Received>>,
}

enum Payload<'a> {
    Owned(Vec<u8>),
    Gather(&'a [IoSlice<'a>], usize),
    Head,
}

impl Payload<'_> {
    fn unposted(self) -> Vec<u8> {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Gather(..) | Self::Head => Vec::new(),
        }
    }
}

struct State<M> {
    pending: HashMap<usize, Pending>,
    write_slots: Vec<Buffer>,
    head_slot: Option<Buffer>,
    endpoint: Endpoint,
    next_id: usize,
    transmits: usize,
    depth: usize,
    retry: bool,
    watch_disconnect: bool,
    no_handles: bool,
    mode: PhantomData<M>,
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
        self.max_depth
    }

    /// Use independent transmit (SEND, READ, WRITE, atomics) and receive budgets.
    pub fn into_async(self, depth: usize) -> Result<(AsyncEndpoint, CompletionDriver)> {
        self.into_local(depth)
    }

    /// Direct submission and progress on the current thread.
    pub fn into_local(self, depth: usize) -> Result<(AsyncEndpoint, CompletionDriver)> {
        self.into_mode(depth)
    }

    /// Share submissions across workers, with one movable completion driver.
    pub fn into_shared(
        self,
        depth: usize,
    ) -> Result<(AsyncEndpoint<Shared>, CompletionDriver<Shared>)> {
        self.into_mode(depth)
    }

    pub(crate) fn into_mode<M: Threading>(
        mut self,
        depth: usize,
    ) -> Result<(AsyncEndpoint<M>, CompletionDriver<M>)> {
        self.ep()?;
        if M::SHARED && !self.domain().supports_shared() {
            return Err(Error::Unsupported("shared mode requires FI_THREAD_SAFE"));
        }
        if depth == 0 || depth > self.max_depth {
            return Err(Error::InvalidArgument(
                "depth must be in 1..=max_async_depth",
            ));
        }
        let shared = M::Ptr::from(Core::<M> {
            writes: M::Lock::from(std::mem::take(&mut self.writes)),
            write_ready: Event::new(),
            state: M::Lock::from(Some(State {
                pending: HashMap::with_capacity(2 * depth),
                write_slots: Vec::new(),
                head_slot: None,
                endpoint: self,
                next_id: 1,
                transmits: 0,
                depth,
                retry: false,
                watch_disconnect: false,
                no_handles: false,
                mode: PhantomData,
            })),
            progress: AtomicWaker::new(),
            capacity: Event::new(),
        });
        let handles = M::Ptr::from(Handles::<M>(shared.clone()));
        Ok((AsyncEndpoint(handles), CompletionDriver(shared)))
    }
}

impl<M: Threading> AsyncEndpoint<M> {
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

    pub fn try_send_to(
        &self,
        peer: SocketAddr,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(data, Operation::SendTo(peer), |done| done.buffer)
    }

    pub async fn send_to(&self, peer: SocketAddr, data: Vec<u8>) -> Result<Vec<u8>> {
        self.submit(data, Operation::SendTo(peer), |done| done.buffer)
            .await
    }

    pub fn try_send_tagged(
        &self,
        tag: u64,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        self.post(data, Operation::TaggedSend { peer: None, tag }, |done| {
            done.buffer
        })
    }

    pub async fn send_tagged(&self, tag: u64, data: Vec<u8>) -> Result<Vec<u8>> {
        self.submit(data, Operation::TaggedSend { peer: None, tag }, |done| {
            done.buffer
        })
        .await
    }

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

    pub fn try_read(
        &self,
        remote: RemoteRegion,
        offset: usize,
        buffer: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        let op = Operation::read(remote, offset, buffer.len())?;
        self.post(buffer, op, |done| done.buffer)
    }

    pub fn try_write(
        &self,
        remote: RemoteRegion,
        offset: usize,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>, M>, TrySubmitError> {
        let op = Operation::write(remote, offset, data.len(), None)?;
        self.post(data, op, |done| done.buffer)
    }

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
        self.post_payload(Payload::Owned(data), op, output)
    }

    pub(crate) fn ring_write(
        &self,
        remote: RemoteRegion,
        offset: usize,
        slices: &[IoSlice<'_>],
        len: usize,
    ) -> std::result::Result<Submitted<(), M>, TrySubmitError> {
        let op = if len == 0 {
            Operation::padding(remote, offset)?
        } else {
            Operation::write(
                remote,
                offset,
                len,
                Some(((offset as u64) << 16) | len as u64),
            )?
        };
        self.post_payload(Payload::Gather(slices, len), op, |_| ())
    }

    pub(crate) fn ring_head(
        &self,
        remote: RemoteRegion,
    ) -> std::result::Result<Submitted<u32, M>, TrySubmitError> {
        self.post_payload(Payload::Head, Operation::read(remote, 0, 4)?, |done| {
            u32::from_ne_bytes(done.buffer.try_into().unwrap())
        })
    }

    fn post_payload<T>(
        &self,
        payload: Payload<'_>,
        op: Operation,
        output: fn(Received) -> T,
    ) -> std::result::Result<Submitted<T, M>, TrySubmitError> {
        let mut guard = self.0.state.access();
        let state = guard.as_mut().ok_or(Error::Closed)?;
        let dest = op.validate(&state.endpoint)?;
        let direction = op.flag();
        let count = if direction == FI_RECV {
            state.pending.len() - state.transmits
        } else {
            state.transmits
        };
        if count == state.depth {
            return Err(TrySubmitError::WouldBlock(payload.unposted()));
        }
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or(Error::Unexpected("operation ID exhausted"))?;
        let ep = state.endpoint.ep()?.ptr();
        let domain = state.endpoint.domain();
        let pooled = !matches!(payload, Payload::Owned(_));
        let (buffer, write_len) = match payload {
            Payload::Owned(data) => (Buffer::new(domain, data, direction)?, None),
            Payload::Gather(slices, len) => {
                let mut slot = match state.write_slots.pop() {
                    Some(slot) => slot,
                    None => Buffer::new(domain, vec![0; crate::stream::READ_WRITE_SIZE], FI_WRITE)?,
                };
                slot.gather(slices, len);
                (slot, Some(len))
            }
            Payload::Head => {
                let slot = match state.head_slot.take() {
                    Some(slot) => slot,
                    None => Buffer::new(domain, vec![0; 4], FI_READ)?,
                };
                (slot, None)
            }
        };
        let (done, result) = oneshot::channel();
        state.pending.insert(
            id,
            Pending {
                buffer,
                direction,
                pooled,
                done,
            },
        );
        // FI_CONTEXT and FI_CONTEXT2 are excluded at domain creation. The provider
        // only echoes this opaque ID; the registry owns the allocation before post.
        let pending = state
            .pending
            .get_mut(&id)
            .expect("operation just registered");
        let posted = unsafe {
            pending.buffer.post(
                ep,
                op,
                dest,
                std::ptr::without_provenance_mut(id),
                write_len,
            )
        };
        if let Err(error) = posted {
            let pending = state
                .pending
                .remove(&id)
                .expect("failed post still registered");
            if matches!(error, Error::Fabric { code, .. } if code == FI_EAGAIN as i32) {
                let data = state.release(pending.buffer, pending.direction, pending.pooled)?;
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
        Ok(Submitted {
            result,
            output,
            _endpoint: self.clone(),
        })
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
        {
            let guard = self.0.state.access();
            let state = guard.as_ref().ok_or(Error::Closed)?;
            let ep = state.endpoint.ep()?.ptr();
            crate::error::check("fi_shutdown", unsafe { fi_shutdown(ep, 0) })?;
        }
        self.0.close()
    }
}

impl<M> State<M> {
    fn retire(&mut self) -> Result<()> {
        let result = self.endpoint.retire();
        if result.is_err() {
            for pending in self.pending.values_mut() {
                pending.buffer.retain_storage();
            }
        }
        result
    }

    fn release(&mut self, buffer: Buffer, direction: u32, pooled: bool) -> Result<Vec<u8>> {
        if !pooled {
            return buffer.into_vec();
        }
        if direction == FI_WRITE {
            self.write_slots.push(buffer);
            Ok(Vec::new())
        } else {
            let sample = buffer.sample();
            self.head_slot = Some(buffer);
            Ok(sample)
        }
    }
}

impl<M> Drop for State<M> {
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
        let result = state.retire();
        drop(guard);
        drop(state);
        self.write_ready.notify(usize::MAX);
        self.capacity.notify(usize::MAX);
        self.progress.wake();
        result
    }
}

impl<M: Threading> CompletionDriver<M> {
    /// Runtime-independent busy polling. Each poll handles at most 32 completions.
    pub async fn run(self) -> Result<()> {
        self.drive(|_| Ok(false), |_| Ok(true)).await
    }

    async fn drive(
        &self,
        can_park: impl Fn(&Endpoint) -> Result<bool>,
        ready: impl Fn(&mut Context<'_>) -> Result<bool>,
    ) -> Result<()> {
        poll_fn(|cx| {
            self.0.progress.register(cx.waker());
            for _ in 0..32 {
                let mut guard = self.0.state.access();
                let Some(state) = guard.as_mut() else {
                    return Poll::Ready(Ok(()));
                };
                if state.no_handles {
                    drop(guard);
                    return Poll::Ready(self.0.close());
                }
                let Some(entry) = state
                    .endpoint
                    .completions
                    .read(state.endpoint.addresses())?
                else {
                    match state
                        .endpoint
                        .events()
                        .map_or(Ok(()), |eq| eq.check_connection())
                    {
                        // A peer can close immediately after the final transfer. Do not
                        // turn tickets already completed in this sweep into a driver error.
                        Err(Error::Closed)
                            if state.pending.is_empty()
                                || (state.watch_disconnect && state.transmits == 0) =>
                        {
                            drop(guard);
                            return Poll::Ready(self.0.close());
                        }
                        result => result?,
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
                    if active && (!park || ready(cx)?) {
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
                let result = entry.result.and_then(|msg| {
                    let buffer =
                        state.release(pending.buffer, pending.direction, pending.pooled)?;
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
                let _ = pending.done.send(result);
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
