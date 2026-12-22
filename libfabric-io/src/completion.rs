use crate::endpoint::Buffer;
use crate::{Endpoint, Error, Result};
use event_listener::Event;
use futures_channel::oneshot;
use futures_util::task::AtomicWaker;
use libfabric_io_sys::*;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::poll_fn;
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
pub enum TrySubmitError {
    /// No operation was posted. Retry with this allocation after progress.
    #[error("submission would block")]
    WouldBlock(Vec<u8>),
    #[error(transparent)]
    Failed(#[from] Error),
}

struct Pending {
    buffer: Buffer,
    direction: u32,
    done: oneshot::Sender<Result<Received>>,
}

struct State {
    pending: HashMap<usize, Pending>,
    endpoint: Endpoint,
    next_id: usize,
    sends: usize,
    depth: usize,
}

struct Shared {
    state: RefCell<Option<State>>,
    progress: AtomicWaker,
    capacity: Event,
    retry: Cell<bool>,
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

    /// Use independent send and receive budgets of `depth` operations each.
    pub fn into_async(self, depth: usize) -> Result<(AsyncEndpoint, CompletionDriver)> {
        self.ep()?;
        if depth == 0 || depth > self.max_depth {
            return Err(Error::InvalidArgument(
                "depth must be in 1..=max_async_depth",
            ));
        }
        let shared = Rc::new(Shared {
            state: RefCell::new(Some(State {
                pending: HashMap::with_capacity(2 * depth),
                endpoint: self,
                next_id: 1,
                sends: 0,
                depth,
            })),
            progress: AtomicWaker::new(),
            capacity: Event::new(),
            retry: Cell::new(false),
        });
        Ok((AsyncEndpoint(shared.clone()), CompletionDriver(shared)))
    }
}

impl AsyncEndpoint {
    /// Post now, returning the send allocation through its completion ticket.
    pub fn try_send(
        &self,
        data: Vec<u8>,
    ) -> std::result::Result<Submitted<Vec<u8>>, TrySubmitError> {
        self.post(data, FI_SEND, |done| done.buffer)
    }

    /// Post a receive for up to `buffer.len()` bytes.
    pub fn try_recv(
        &self,
        buffer: Vec<u8>,
    ) -> std::result::Result<Submitted<Received>, TrySubmitError> {
        self.post(buffer, FI_RECV, std::convert::identity)
    }

    /// Wait for admission and local send completion.
    pub async fn send(&self, data: Vec<u8>) -> Result<Vec<u8>> {
        self.submit(data, FI_SEND, |done| done.buffer).await
    }

    /// Wait for admission and one complete message.
    pub async fn recv(&self, buffer: Vec<u8>) -> Result<Received> {
        self.submit(buffer, FI_RECV, std::convert::identity).await
    }

    async fn submit<T>(
        &self,
        mut data: Vec<u8>,
        direction: u32,
        output: fn(Received) -> T,
    ) -> Result<T> {
        loop {
            match self.post(data, direction, output) {
                Ok(ticket) => return ticket.await,
                Err(TrySubmitError::Failed(error)) => return Err(error),
                Err(TrySubmitError::WouldBlock(buffer)) => {
                    data = buffer;
                    self.0.capacity.listen().await;
                }
            }
        }
    }

    fn post<T>(
        &self,
        data: Vec<u8>,
        direction: u32,
        output: fn(Received) -> T,
    ) -> std::result::Result<Submitted<T>, TrySubmitError> {
        let mut guard = self.0.state.borrow_mut();
        let state = guard.as_mut().ok_or(Error::Closed)?;
        let count = if direction == FI_SEND {
            state.sends
        } else {
            state.pending.len() - state.sends
        };
        if count == state.depth {
            return Err(TrySubmitError::WouldBlock(data));
        }
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or(Error::Unexpected("operation ID exhausted"))?;
        let ep = state.endpoint.ep()?.ptr();
        let buffer = Buffer::new(state.endpoint.domain(), data, direction, id as u64)?;
        let (done, result) = oneshot::channel();
        state.pending.insert(
            id,
            Pending {
                buffer,
                direction,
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
            pending
                .buffer
                .post(ep, direction, std::ptr::without_provenance_mut(id))
        };
        if let Err(error) = posted {
            let pending = state
                .pending
                .remove(&id)
                .expect("failed post still registered");
            drop(guard);
            if matches!(error, Error::Fabric { code, .. } if code == FI_EAGAIN as i32) {
                self.0.retry.set(true);
                self.0.progress.wake();
                return Err(TrySubmitError::WouldBlock(pending.buffer.into_vec()?));
            }
            return Err(error.into());
        }
        state.sends += usize::from(direction == FI_SEND);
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
}

impl Drop for AsyncEndpoint {
    fn drop(&mut self) {
        if Rc::strong_count(&self.0) == 2 {
            self.0.progress.wake();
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
                let Some(entry) = state.endpoint.completions.read()? else {
                    state.endpoint.events.check_connection()?;
                    let retry = self.0.retry.replace(false);
                    let again = !state.pending.is_empty() && park(&state.endpoint, cx)?;
                    drop(guard);
                    if retry {
                        self.0.capacity.notify(usize::MAX);
                    }
                    if again {
                        cx.waker().wake_by_ref();
                    }
                    return Poll::Pending;
                };
                let pending = state
                    .pending
                    .get(&entry.id)
                    .ok_or(Error::Unexpected("unknown operation ID"))?;
                if let Ok(msg) = &entry.result
                    && msg.flags & u64::from(pending.direction) == 0
                {
                    return Poll::Ready(Err(Error::Unexpected("wrong completion direction")));
                }
                let pending = state
                    .pending
                    .remove(&entry.id)
                    .expect("validated operation ID");
                state.sends -= usize::from(pending.direction == FI_SEND);
                drop(guard);
                let result = entry.result.and_then(|msg| {
                    let buffer = pending.buffer.into_vec()?;
                    let len = if pending.direction == FI_RECV {
                        msg.len
                    } else {
                        buffer.len()
                    };
                    if len > buffer.len() {
                        return Err(Error::Unexpected("oversized receive completion"));
                    }
                    Ok(Received { buffer, len })
                });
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
