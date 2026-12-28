//! Endpoint conversion, completion polling and protocol lifetime for all streams.

use super::{ByteStream, FRAME_SIZE, Role, Shared, State, Transport, WINDOW, credit};
use crate::completion::Slot;
use crate::endpoint::Operation;
use crate::threading::Access;
use crate::{AsyncEndpoint, CompletionDriver, Endpoint, Error, Local, Received, Result, Threading};
use futures_util::task::AtomicWaker;
use libfabric_io_sys::{FI_RECV, FI_SEND, FI_WRITE};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::task::{Context, Poll};

/// Owns protocol progress and completion polling, including after the stream is dropped.
#[must_use = "drive run() or run_tokio() alongside stream I/O"]
pub struct StreamDriver<M: Threading = Local> {
    protocol: Protocol<M>,
    completions: CompletionDriver<M>,
}

pub(super) struct Protocol<M: Threading> {
    pub(super) shared: M::Ptr<Shared<M>>,
    pub(super) endpoint: AsyncEndpoint<M>,
    pub(super) role: Role,
    finished: bool,
}

impl Endpoint {
    pub(super) fn stream<M: Threading>(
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
            Transport::Credit(ring) => ring.exchange(self).await,
            Transport::Read(ring) => ring.exchange(self).await,
            Transport::Messages => self.exchange_messages().await,
        }
    }

    pub(super) async fn receive_token(&self, len: usize) -> Result<crate::Submitted<Received, M>> {
        self.endpoint
            .admit(vec![0; len], Operation::Recv, std::convert::identity)
            .await
    }

    // One application-facing slot; rotate it on admission, not completion.
    // A sealed stream only hands the FIN slot back after all payloads retire.
    pub(super) async fn payloads(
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

    pub(super) fn sent_fin(&self) {
        self.shared.state.access().fin_sent = true;
        self.shared.writer.wake();
    }
}

impl<M: Threading> Drop for Protocol<M> {
    fn drop(&mut self) {
        if !self.finished {
            self.shared.fail(io::ErrorKind::ConnectionAborted);
        }
    }
}
