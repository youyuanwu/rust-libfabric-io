//! One ordered WRITE-with-data lane for payloads and controls. Mixing SENDs
//! and WRITEs after setup would split events across two queues on TCP.

mod reorder;
mod wire;

use self::reorder::Reorder;
use self::wire::{COUNT_MASK, Notification, Version};
use super::{FRAME_SIZE, Frame, Protocol, Role};
use crate::Threading;
use crate::completion::Slot;
use crate::endpoint::{Operation, RingOrder};
use crate::rma::RingMemory;
use crate::threading::Access;
use crate::{AsyncEndpoint, CqData, Endpoint, Error, RemoteRegion, Result};
use futures_util::future::{try_join, try_join3};
use libfabric_io_sys::{FI_RECV, FI_WRITE};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::task::{Context, Poll};

pub(super) const SLOTS: usize = 8;
const CONTROL: usize = SLOTS * FRAME_SIZE;
const SIZE: usize = CONTROL + 1;
// The token, one window each of data and credits, FIN and DRAINED.
pub(super) const DEPTH: usize = 1 + 2 * SLOTS + 2;

pub(super) struct Ring {
    pub(super) memory: RingMemory,
    needs_receives: bool,
    version: Version,
}

impl Ring {
    pub(super) fn new(ep: &mut Endpoint) -> Result<Self> {
        if ep.ring_order == RingOrder::Unsupported
            || !ep.domain().supports_rma()
            || ep.domain().cq_data_size() < 4
        {
            return Err(Error::Unsupported(
                "ring requires ordered RMA and 32-bit ordered or 64-bit sequenced TCP notifications",
            ));
        }
        if ep.max_async_depth() < DEPTH {
            return Err(Error::Unsupported("insufficient ring queue depth"));
        }
        Ok(Self {
            needs_receives: ep.domain().write_data_requires_recv(),
            version: if ep.ring_order == RingOrder::Sequenced {
                Version::Lfc2
            } else {
                Version::Lfc1
            },
            memory: RingMemory::publish(ep, SIZE)?,
        })
    }

    async fn prepost_notifications<M: Threading>(
        &self,
        ep: &AsyncEndpoint<M>,
    ) -> Result<VecDeque<Slot<M>>> {
        let count = if self.needs_receives { DEPTH - 1 } else { 0 };
        let mut posted = VecDeque::with_capacity(count);
        for _ in 0..count {
            let mut slot = ep.slot(0, FI_RECV)?;
            slot.post(ep, Operation::Recv).await?;
            posted.push_back(slot);
        }
        Ok(posted)
    }

    pub(super) async fn exchange<M: Threading>(&self, protocol: &Protocol<M>) -> Result<()> {
        let ep = &protocol.endpoint;
        let token = protocol.receive_token(Version::TOKEN_SIZE).await?;
        let posted = self.prepost_notifications(ep).await?;
        let bytes = self.version.encode_token(self.memory.descriptor());
        let (_, token) = try_join(ep.send(bytes), token).await?;
        let peer = self.version.decode_token(token)?;
        let link = Link {
            protocol,
            peer,
            sequence: (self.version == Version::Lfc2).then(|| AtomicU32::new(0)),
            sent: AtomicU32::new(0),
            credited: AtomicU32::new(0),
            expect_drained: AtomicBool::new(false),
            peer_drained: AtomicBool::new(false),
        };
        try_join3(link.send(), link.credits(), link.notifications(posted)).await?;
        match protocol.role {
            Role::Connector => ep.disconnect(),
            Role::Acceptor => Ok(()),
        }
    }
}

// Only sibling futures polled by one driver access these counters. They
// need to move with the task, not synchronize independent tasks.
struct Link<'a, M: Threading> {
    protocol: &'a Protocol<M>,
    peer: RemoteRegion,
    sequence: Option<AtomicU32>,
    sent: AtomicU32,
    credited: AtomicU32,
    expect_drained: AtomicBool,
    peer_drained: AtomicBool,
}

impl<M: Threading> Link<'_, M> {
    fn outstanding(&self) -> u32 {
        self.sent
            .load(Relaxed)
            .wrapping_sub(self.credited.load(Relaxed))
            & COUNT_MASK
    }

    fn post_write(
        &self,
        slot: &mut Slot<M>,
        offset: usize,
        notification: Notification,
        cx: &Context<'_>,
    ) -> Result<bool> {
        // Payloads and controls share one sequence. A blocked post may be
        // overtaken by another future, so assign the number on admission.
        let seq = self.sequence.as_ref().map_or(0, |s| s.load(Relaxed));
        let data = notification.cq_data(seq);
        let op = Operation::write(self.peer, offset, slot.len(), Some(data))?;
        if !slot.post_or_retry(&self.protocol.endpoint, op, cx)? {
            return Ok(false);
        }
        if let Some(sequence) = &self.sequence {
            sequence.store(seq.wrapping_add(1), Relaxed);
        }
        Ok(true)
    }

    async fn control(&self, slot: &mut Slot<M>, notification: Notification) -> Result<()> {
        poll_fn(|cx| {
            if self.post_write(slot, CONTROL, notification, cx)? {
                Poll::Ready(Result::Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await?;
        if matches!(
            (self.protocol.role, notification),
            (Role::Acceptor, Notification::Fin) | (Role::Connector, Notification::Drained)
        ) {
            self.expect_drained.store(true, Relaxed);
        }
        slot.wait().await?;
        Ok(())
    }

    async fn send(&self) -> Result<()> {
        let mut fin = self
            .protocol
            .payloads(|buf, cx| {
                if self.outstanding() == SLOTS as u32 {
                    return Ok(false);
                }
                let slot = self.sent.load(Relaxed) as usize % SLOTS;
                if !self.post_write(buf, slot * FRAME_SIZE, Notification::Data(buf.len()), cx)? {
                    return Ok(false);
                }
                self.sent
                    .store((self.sent.load(Relaxed) + 1) & COUNT_MASK, Relaxed);
                Ok(true)
            })
            .await?;
        fin.gather(&[std::io::IoSlice::new(&[0])], 1);
        self.control(&mut fin, Notification::Fin).await?;
        self.protocol.sent_fin();
        Ok(())
    }

    async fn credits(&self) -> Result<()> {
        let shared = &self.protocol.shared;
        let mut control = self.protocol.endpoint.slot(1, FI_WRITE)?;
        let mut last = 0;
        while let Some(count) = poll_fn(|_| {
            let state = shared.state.access();
            if state.peer_fin {
                Poll::Ready(None)
            } else if state.consumed != last {
                Poll::Ready(Some(state.consumed))
            } else {
                Poll::Pending
            }
        })
        .await
        {
            self.control(&mut control, Notification::Credit(count))
                .await?;
            last = count;
        }
        // The connector drains first. The acceptor's reply acknowledges all
        // preceding controls, leaving only unused receive slots at disconnect.
        poll_fn(|_| {
            if shared.state.access().fin_sent
                && (matches!(self.protocol.role, Role::Connector)
                    || self.peer_drained.load(Relaxed))
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        if matches!(self.protocol.role, Role::Acceptor) {
            self.protocol.endpoint.watch_disconnect();
        }
        self.control(&mut control, Notification::Drained).await
    }

    async fn notifications(&self, mut posted: VecDeque<Slot<M>>) -> Result<()> {
        let ep = &self.protocol.endpoint;
        let shared = &self.protocol.shared;
        let mut slot = 0;
        let mut reorder = Reorder::default();
        loop {
            let word = if let Some(mut notification) = posted.pop_front() {
                let Some(CqData::Write(word)) = notification.wait().await?.0.cq_data else {
                    return Err(Error::Unexpected("expected credit ring WRITE"));
                };
                if word != Notification::Drained.cq_data(0) {
                    notification.post(ep, Operation::Recv).await?;
                    posted.push_back(notification);
                }
                word
            } else if self.sequence.is_some() {
                loop {
                    if let Some(word) = reorder.pop() {
                        break word;
                    }
                    reorder.push(ep.recv_write_data().await?)?;
                }
            } else {
                ep.recv_write_data().await?
            };
            let mut state = shared.state.access();
            let notification = Notification::decode(word)?;
            match notification {
                Notification::Fin if !state.peer_fin => state.peer_fin = true,
                Notification::Drained if state.peer_fin && self.expect_drained.load(Relaxed) => {
                    self.peer_drained.store(true, Relaxed);
                }

                Notification::Data(len) if !state.peer_fin => {
                    if state.readable.len() == SLOTS {
                        return Err(Error::Unexpected("credit ring overrun"));
                    }
                    if state.released {
                        state.consumed = state.consumed.wrapping_add(1);
                    } else {
                        state.readable.push_back(Frame::Slot {
                            offset: slot * FRAME_SIZE,
                            len,
                        });
                    }
                    slot = (slot + 1) % SLOTS;
                }
                Notification::Credit(count) => {
                    let delta = count.wrapping_sub(self.credited.load(Relaxed)) & COUNT_MASK;
                    if delta == 0 || delta > self.outstanding() {
                        return Err(Error::Unexpected("invalid credit advance"));
                    }
                    self.credited.store(count, Relaxed);
                }
                _ => return Err(Error::Unexpected("invalid credit ring notification")),
            }
            drop(state);
            shared.reader.wake();
            shared.progress.wake();
            if notification == Notification::Drained {
                return Ok(());
            }
        }
    }
}
