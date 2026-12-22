use crate::endpoint::{Buffer, Operation};
use crate::queue::{CqData, WriteQueue, receive_info};
use crate::{Endpoint, Error, ExportedRegion, RemoteAccess, RemoteRegion, Result};
use event_listener::Event;
use futures_channel::oneshot;
use futures_util::task::AtomicWaker;
use libfabric_io_sys::*;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::io::IoSlice;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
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
pub struct Submitted<T> {
    result: oneshot::Receiver<Result<Received>>,
    output: fn(Received) -> T,
    _endpoint: AsyncEndpoint,
}

impl<T> Future for Submitted<T> {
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

struct State {
    pending: HashMap<usize, Pending>,
    write_slots: Vec<Buffer>,
    head_slot: Option<Buffer>,
    endpoint: Endpoint,
    next_id: usize,
    transmits: usize,
    depth: usize,
}

struct Shared {
    state: RefCell<Option<State>>,
    writes: RefCell<WriteQueue>,
    write_ready: Event,
    progress: AtomicWaker,
    capacity: Event,
    retry: Cell<bool>,
    watch_disconnect: Cell<bool>,
}

/// Cloneable, thread-local direct submission handle.
#[derive(Clone)]
pub struct AsyncEndpoint(Rc<Shared>);

/// Drives a single endpoint's queues. Dropping it retires all outstanding work.
#[must_use = "drive run() alongside submission and completion futures"]
pub struct CompletionDriver(Rc<Shared>);

impl Endpoint {
    /// Maximum per-direction depth supported by this endpoint and its shared CQ.
    pub fn max_async_depth(&self) -> usize {
        self.max_depth
    }

    /// Use independent transmit (SEND, READ, WRITE, atomics) and receive budgets.
    pub fn into_async(mut self, depth: usize) -> Result<(AsyncEndpoint, CompletionDriver)> {
        self.ep()?;
        if depth == 0 || depth > self.max_depth {
            return Err(Error::InvalidArgument(
                "depth must be in 1..=max_async_depth",
            ));
        }
        let shared = Rc::new(Shared {
            writes: RefCell::new(std::mem::take(&mut self.writes)),
            write_ready: Event::new(),
            state: RefCell::new(Some(State {
                pending: HashMap::with_capacity(2 * depth),
                write_slots: Vec::new(),
                head_slot: None,
                endpoint: self,
                next_id: 1,
                transmits: 0,
                depth,
            })),
            progress: AtomicWaker::new(),
            capacity: Event::new(),
            retry: Cell::new(false),
            watch_disconnect: Cell::new(false),
        });
        Ok((AsyncEndpoint(shared.clone()), CompletionDriver(shared)))
    }
}

impl AsyncEndpoint {
    /// Insert a peer into the endpoint's address vector synchronously.
    pub fn add_peer(&self, peer: SocketAddr) -> Result<()> {
        self.0
            .state
            .borrow_mut()
            .as_mut()
            .ok_or(Error::Closed)?
            .endpoint
            .add_peer(peer)
    }

    pub fn try_send_to(
        &self,
        peer: SocketAddr,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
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
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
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
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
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
    ) -> std::result::Result<Submitted<Received>, TrySubmitError> {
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
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
        self.post(data, Operation::Send(None), |done| done.buffer)
    }

    pub fn try_send_with_data(
        &self,
        message: Vec<u8>,
        data: u64,
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
        self.post(message, Operation::Send(Some(data)), |done| done.buffer)
    }

    /// Post a receive for up to `buffer.len()` bytes.
    pub fn try_recv(
        &self,
        buffer: Vec<u8>,
    ) -> std::result::Result<Submitted<Received>, TrySubmitError> {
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
        let consumes_recv = {
            if let Some(value) = self.0.writes.borrow_mut().pop() {
                return Ok(value);
            }
            let guard = self.0.state.borrow();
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
        loop {
            self.0.write_ready.listen().await;
            if let Some(value) = self.0.writes.borrow_mut().pop() {
                return Ok(value);
            }
            if self.0.state.borrow().is_none() {
                return Err(Error::Closed);
            }
        }
    }

    /// Register a dedicated target buffer until the entire connection retires.
    pub fn export(&self, data: Vec<u8>, access: RemoteAccess) -> Result<ExportedRegion> {
        let grant = self
            .0
            .state
            .borrow_mut()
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
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
        let op = Operation::read(remote, offset, buffer.len())?;
        self.post(buffer, op, |done| done.buffer)
    }

    pub fn try_write(
        &self,
        remote: RemoteRegion,
        offset: usize,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
        let op = Operation::write(remote, offset, data.len(), None)?;
        self.post(data, op, |done| done.buffer)
    }

    pub fn try_write_with_data(
        &self,
        remote: RemoteRegion,
        offset: usize,
        src: Vec<u8>,
        data: u64,
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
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
    ) -> Result<Submitted<T>> {
        loop {
            match self.post(data, op, output) {
                Ok(ticket) => return Ok(ticket),
                Err(TrySubmitError::Failed(error)) => return Err(error),
                Err(TrySubmitError::WouldBlock(buffer)) => {
                    data = buffer;
                    self.0.capacity.listen().await;
                }
            }
        }
    }

    pub(crate) fn post<T>(
        &self,
        data: Vec<u8>,
        op: Operation,
        output: fn(Received) -> T,
    ) -> std::result::Result<Submitted<T>, TrySubmitError> {
        self.post_payload(Payload::Owned(data), op, output)
    }

    pub(crate) fn ring_write(
        &self,
        remote: RemoteRegion,
        offset: usize,
        slices: &[IoSlice<'_>],
        len: usize,
    ) -> std::result::Result<Submitted<()>, TrySubmitError> {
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
    ) -> std::result::Result<Submitted<u32>, TrySubmitError> {
        self.post_payload(Payload::Head, Operation::read(remote, 0, 4)?, |done| {
            u32::from_ne_bytes(done.buffer.try_into().unwrap())
        })
    }

    fn post_payload<T>(
        &self,
        payload: Payload<'_>,
        op: Operation,
        output: fn(Received) -> T,
    ) -> std::result::Result<Submitted<T>, TrySubmitError> {
        let mut guard = self.0.state.borrow_mut();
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
                drop(guard);
                self.0.retry.set(true);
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
        self.0.watch_disconnect.set(true);
        self.0.progress.wake();
    }

    pub(crate) fn disconnect(&self) -> Result<()> {
        {
            let guard = self.0.state.borrow();
            let state = guard.as_ref().ok_or(Error::Closed)?;
            let ep = state.endpoint.ep()?.ptr();
            crate::error::check("fi_shutdown", unsafe { fi_shutdown(ep, 0) })?;
        }
        self.0.close()
    }
}

impl Drop for AsyncEndpoint {
    fn drop(&mut self) {
        if Rc::strong_count(&self.0) == 2 {
            self.0.progress.wake();
        }
    }
}

impl State {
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

impl Shared {
    fn close(&self) -> Result<()> {
        let Some(mut state) = self.state.borrow_mut().take() else {
            return Ok(());
        };
        let result = state.endpoint.retire();
        if result.is_err() {
            for (_, pending) in state.pending.drain() {
                std::mem::forget(pending.buffer);
            }
        }
        drop(state);
        self.write_ready.notify(usize::MAX);
        self.capacity.notify(usize::MAX);
        self.progress.wake();
        result
    }
}

impl CompletionDriver {
    /// Runtime-independent busy polling. Each poll handles at most 32 completions.
    pub async fn run(self) -> Result<()> {
        self.drive(|_, _| Ok(true)).await
    }

    async fn drive(
        &self,
        mut park: impl FnMut(&Endpoint, &mut Context<'_>) -> Result<bool>,
    ) -> Result<()> {
        poll_fn(|cx| {
            self.0.progress.register(cx.waker());
            if Rc::strong_count(&self.0) == 1 {
                return Poll::Ready(self.0.close());
            }
            for _ in 0..32 {
                let mut guard = self.0.state.borrow_mut();
                let Some(state) = guard.as_mut() else {
                    return Poll::Ready(Ok(()));
                };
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
                                || (self.0.watch_disconnect.get() && state.transmits == 0) =>
                        {
                            drop(guard);
                            return Poll::Ready(self.0.close());
                        }
                        result => result?,
                    }
                    let retry = self.0.retry.replace(false);
                    // Manual progress also drives incoming RMA and lazy RDM connections.
                    let active = !state.pending.is_empty()
                        || !state.endpoint.exports.is_empty()
                        || state.endpoint.addresses().is_some()
                        || self.0.watch_disconnect.get();
                    let again = active && park(&state.endpoint, cx)?;
                    drop(guard);
                    if retry {
                        self.0.capacity.notify(usize::MAX);
                    }
                    if again {
                        cx.waker().wake_by_ref();
                    }
                    return Poll::Pending;
                };
                if let Some(data) = entry.unsolicited_write(state.endpoint.domain())? {
                    drop(guard);
                    self.0.writes.borrow_mut().push(data)?;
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

impl Drop for CompletionDriver {
    fn drop(&mut self) {
        if let Err(error) = self.0.close() {
            tracing::error!(%error, "async endpoint close failed; retaining pending storage");
        }
    }
}
