//! Ordered bytes over SEND/RECV messages and RMA rings.

#![forbid(unsafe_code)]

use crate::completion::Slot;
use crate::threading::Access;
use crate::{Endpoint, Error, Local, Result, Threading};
use futures_io::{AsyncRead, AsyncWrite};
use futures_util::task::AtomicWaker;
use std::collections::VecDeque;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};

mod credit;
mod driver;
mod message;
mod read;
use driver::Protocol;
pub use driver::StreamDriver;
pub use read::READ_RING_WINDOW;

pub(crate) const FRAME_SIZE: usize = 64 * 1024;
const WINDOW: usize = 8;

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
