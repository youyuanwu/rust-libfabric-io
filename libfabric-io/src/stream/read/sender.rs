//! Pipelined WRITE posting and collection with at most one feedback READ.

use super::window::Window;
use super::wire::{FIN, Feedback, Record, Token};
use super::{CAPACITY, PIPELINE, Ring, WRITE_SIZE};
use crate::completion::Slot;
use crate::endpoint::Operation;
use crate::stream::{Protocol, Shared};
use crate::threading::Access;
use crate::{AsyncEndpoint, RemoteRegion, Result, Threading};
use libfabric_io_sys::{FI_READ, FI_WRITE};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::task::{Context, Poll};

impl<M: Threading> Ring<M> {
    pub(in crate::stream) fn poll_write(
        &self,
        shared: &Shared<M>,
        cx: &mut Context<'_>,
        slices: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut guard = self.sender.access();
        let Some(sender) = guard.as_mut() else {
            return Poll::Pending;
        };
        let result = sender.write(cx, slices);
        // A failed proactive READ cannot undo an accepted WRITE.
        let (accepted, error) = match result {
            Ok(n) => (n, sender.refresh(cx).err()),
            Err(error) => (None, Some(error)),
        };
        let retry = sender.refresh == Refresh::Requested;
        drop(guard);
        if let Some(error) = error {
            let message = error.to_string();
            shared.state.access().post_error = Some(error);
            shared.fail(io::ErrorKind::BrokenPipe);
            return Poll::Ready(accepted.ok_or_else(|| io::Error::other(message)));
        }
        if retry {
            // A cancelled application write must not strand a rejected feedback READ.
            shared.progress.wake();
        }
        if let Some(n) = accepted {
            Poll::Ready(Ok(n))
        } else {
            Poll::Pending
        }
    }

    pub(in crate::stream) fn flushed(&self) -> bool {
        self.sender
            .access()
            .as_ref()
            .is_none_or(|sender| sender.writes.is_empty())
    }

    pub(super) async fn transmit(&self, protocol: &Protocol<M>) -> Result<()> {
        let shared = &protocol.shared;
        poll_fn(|cx| {
            let sealed = shared.state.access().sealed;
            let mut guard = self.sender.access();
            let tx = guard.as_mut().unwrap();
            let mut wake = false;
            while let Some(ticket) = tx.writes.front_mut() {
                let Poll::Ready(result) = ticket.poll() else {
                    break;
                };
                result?;
                let slot = tx.writes.pop_front().unwrap();
                tx.spare.push(slot);
                wake = true;
            }
            if tx.refresh == Refresh::InFlight
                && let Poll::Ready(result) = tx.sample.poll()
            {
                result?;
                let mut sample = [0; Feedback::SIZE];
                tx.sample.copy_into(0, &mut sample);
                let feedback = Feedback::decode(sample);
                tx.window.advance(feedback.head, feedback.reposted)?;
                tx.refresh = Refresh::Idle;
                wake = true;
            }
            if !sealed {
                tx.refresh(cx)?;
            }
            let done = sealed && tx.writes.is_empty() && tx.refresh != Refresh::InFlight;
            drop(guard);
            if wake {
                shared.writer.wake();
            }
            if done {
                Poll::Ready(Result::Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await?;
        protocol.endpoint.send(vec![FIN]).await?;
        protocol.shared.state.access().fin_sent = true;
        protocol.shared.writer.wake();
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
enum Refresh {
    Idle,
    Requested,
    InFlight,
}

pub(super) struct Sender<M: Threading> {
    ep: AsyncEndpoint<M>,
    data: RemoteRegion,
    control: RemoteRegion,
    window: Window,
    writes: VecDeque<Slot<M>>,
    spare: Vec<Slot<M>>,
    sample: Slot<M>,
    refresh: Refresh,
}

impl<M: Threading> Sender<M> {
    pub(super) fn new(ep: &AsyncEndpoint<M>, peer: Token) -> Result<Self> {
        Ok(Self {
            ep: ep.clone(),
            data: peer.data,
            control: peer.control,
            window: Window::new(peer.window),
            writes: VecDeque::with_capacity(PIPELINE),
            spare: Vec::with_capacity(PIPELINE),
            sample: ep.slot(Feedback::SIZE, FI_READ)?,
            refresh: Refresh::Idle,
        })
    }

    fn refresh(&mut self, cx: &Context<'_>) -> Result<()> {
        if self.refresh == Refresh::Requested
            && self.sample.post_or_retry(
                &self.ep,
                Operation::read(self.control, 0, Feedback::SIZE)?,
                cx,
            )?
        {
            self.refresh = Refresh::InFlight;
        }
        Ok(())
    }

    fn post(&mut self, cx: &Context<'_>, slices: &[IoSlice<'_>], len: usize) -> Result<bool> {
        let record = Record {
            offset: self.window.tail(),
            len,
        };
        // Check one addressable byte for padding; the slot still sends zero bytes.
        let op = Operation::write(self.data, record.offset, len.max(1), Some(record.cq_data()))?;
        let mut slot = match self.spare.pop() {
            Some(slot) => slot,
            None => self.ep.slot(WRITE_SIZE, FI_WRITE)?,
        };
        slot.gather(slices, len);
        if !slot.post_or_retry(&self.ep, op, cx)? {
            self.spare.push(slot);
            return Ok(false);
        }
        self.writes.push_back(slot);
        self.window.record(record.span());
        Ok(true)
    }

    fn write(&mut self, cx: &Context<'_>, slices: &[IoSlice<'_>]) -> Result<Option<usize>> {
        let len = slices
            .iter()
            .map(|s| s.len())
            .fold(0, usize::saturating_add)
            .min(WRITE_SIZE);
        let suffix = CAPACITY - self.window.tail();
        let padding = if len > suffix { suffix } else { 0 };
        // Leave room for padding, data and one heartbeat even on doorbell pressure.
        let sampling = self.refresh == Refresh::InFlight;
        if self.writes.len() + usize::from(sampling) + 3 > PIPELINE
            || !self.window.can_post(len, padding)
        {
            if !sampling {
                self.refresh = Refresh::Requested;
            }
            return Ok(None);
        }
        if padding != 0 && !self.post(cx, &[], 0)? {
            return Ok(None);
        }
        if !self.post(cx, slices, len)? {
            return Ok(None);
        }
        if !sampling && self.window.low(len) {
            self.refresh = Refresh::Requested;
        }
        Ok(Some(len))
    }
}
