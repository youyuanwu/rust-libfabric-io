//! One ordered WRITE-with-data lane for payloads and controls. Mixing SENDs
//! and WRITEs after setup would split events across two queues on TCP.

use super::{FRAME_SIZE, Frame, Protocol, Role, prepost, receive};
use crate::Threading;
use crate::completion::Slot;
use crate::endpoint::{Operation, RingOrder};
use crate::rma::RingMemory;
use crate::threading::Access;
use crate::{CqData, Endpoint, Error, RemoteAccess, RemoteRegion, Result};
use futures_util::future::{try_join, try_join3};
use libfabric_io_sys::FI_WRITE;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::task::{Context, Poll};

const SLOTS: usize = 8;
const CONTROL: usize = SLOTS * FRAME_SIZE;
const SIZE: usize = CONTROL + 1;
// The token, one window each of data and credits, FIN and DRAINED.
pub(super) const DEPTH: usize = 1 + 2 * SLOTS + 2;
const MAGIC: &[u8; 4] = b"LFC1";
const SEQUENCED_MAGIC: &[u8; 4] = b"LFC2";
const TOKEN: usize = MAGIC.len() + 25;
const FIN: u64 = 0;
const DRAINED: u64 = FRAME_SIZE as u64 + 1;
const CREDIT: u32 = 1 << 31;
const MASK: u32 = CREDIT - 1;

pub(super) struct Ring {
    pub(super) memory: RingMemory,
    needs_receives: bool,
    sequenced: bool,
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
            sequenced: ep.ring_order == RingOrder::Sequenced,
            memory: RingMemory::publish(ep, SIZE)?,
        })
    }

    pub(super) async fn exchange<M: Threading>(&self, protocol: &Protocol<M>) -> Result<()> {
        let ep = &protocol.endpoint;
        let token = receive(ep, TOKEN).await?;
        let posted = prepost(ep, if self.needs_receives { DEPTH - 1 } else { 0 }, 0).await?;
        let magic = if self.sequenced {
            SEQUENCED_MAGIC
        } else {
            MAGIC
        };
        let mut bytes = magic.to_vec();
        bytes.extend(self.memory.descriptor().to_bytes());
        let (_, token) = try_join(ep.send(bytes), token).await?;
        if token.cq_data.is_some()
            || token.tag.is_some()
            || token.len != TOKEN
            || !token.buffer.starts_with(magic)
        {
            return Err(Error::Unexpected("invalid credit ring token"));
        }
        let peer = RemoteRegion::from_bytes(token.buffer[magic.len()..].try_into().unwrap())?;
        if peer.access() != RemoteAccess::Write || peer.capacity() != SIZE {
            return Err(Error::Unexpected("invalid credit ring grant"));
        }
        let link = Link {
            protocol,
            peer,
            sequence: self.sequenced.then(|| AtomicU32::new(0)),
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

// A missing notification stalls both windows: at most eight payloads, eight
// credit advances, FIN and DRAINED can be outstanding in one direction.
#[derive(Default)]
struct Reorder {
    next: u32,
    pending: VecDeque<Option<u32>>,
}

impl Reorder {
    fn push(&mut self, data: u64) -> Result<()> {
        let sequence = (data >> 32) as u32;
        let offset = sequence.wrapping_sub(self.next) as usize;
        if offset >= DEPTH - 1 {
            return Err(Error::Unexpected("credit ring sequence outside window"));
        }
        if offset >= self.pending.len() {
            self.pending.resize(offset + 1, None);
        }
        if self.pending[offset].is_some() {
            return Err(Error::Unexpected("duplicate credit ring sequence"));
        }
        self.pending[offset] = Some(data as u32);
        Ok(())
    }

    fn pop(&mut self) -> Option<u64> {
        let word = (*self.pending.front()?)?;
        self.pending.pop_front();
        self.next = self.next.wrapping_add(1);
        Some(u64::from(word))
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
            & MASK
    }

    fn post_write(
        &self,
        slot: &mut Slot<M>,
        offset: usize,
        word: u64,
        cx: &Context<'_>,
    ) -> Result<bool> {
        // Payloads and controls share one sequence. A blocked post may be
        // overtaken by another future, so assign the number on admission.
        let seq = self.sequence.as_ref().map_or(0, |s| s.load(Relaxed));
        let data = (u64::from(seq) << 32) | word;
        let op = Operation::write(self.peer, offset, slot.len(), Some(data))?;
        if !slot.post_or_retry(&self.protocol.endpoint, op, cx)? {
            return Ok(false);
        }
        if let Some(sequence) = &self.sequence {
            sequence.store(seq.wrapping_add(1), Relaxed);
        }
        Ok(true)
    }

    async fn control(&self, slot: &mut Slot<M>, word: u64) -> Result<()> {
        poll_fn(|cx| {
            if self.post_write(slot, CONTROL, word, cx)? {
                Poll::Ready(Result::Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await?;
        if matches!(
            (self.protocol.role, word),
            (Role::Acceptor, FIN) | (Role::Connector, DRAINED)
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
                if !self.post_write(buf, slot * FRAME_SIZE, buf.len() as u64, cx)? {
                    return Ok(false);
                }
                self.sent
                    .store((self.sent.load(Relaxed) + 1) & MASK, Relaxed);
                Ok(true)
            })
            .await?;
        fin.gather(&[std::io::IoSlice::new(&[0])], 1);
        self.control(&mut fin, FIN).await?;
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
            self.control(&mut control, u64::from(CREDIT | (count & MASK)))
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
        self.control(&mut control, DRAINED).await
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
                if word != DRAINED {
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
            match word {
                FIN if !state.peer_fin => state.peer_fin = true,
                DRAINED if state.peer_fin && self.expect_drained.load(Relaxed) => {
                    self.peer_drained.store(true, Relaxed);
                }

                n if (1..=FRAME_SIZE as u64).contains(&n) && !state.peer_fin => {
                    if state.readable.len() == SLOTS {
                        return Err(Error::Unexpected("credit ring overrun"));
                    }
                    if state.released {
                        state.consumed = state.consumed.wrapping_add(1);
                    } else {
                        state.readable.push_back(Frame::Slot {
                            offset: slot * FRAME_SIZE,
                            len: n as usize,
                        });
                    }
                    slot = (slot + 1) % SLOTS;
                }
                n if (u64::from(CREDIT)..=u64::from(u32::MAX)).contains(&n) => {
                    let count = n as u32 & MASK;
                    let delta = count.wrapping_sub(self.credited.load(Relaxed)) & MASK;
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
            if word == DRAINED {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notifications_restore_payload_and_control_order_across_wrap() {
        let mut queue = Reorder {
            next: u32::MAX - 1,
            ..Default::default()
        };
        queue.push((1 << 32) | DRAINED).unwrap();
        queue.push(FIN).unwrap();
        queue
            .push((u64::from(u32::MAX) << 32) | u64::from(CREDIT | 1))
            .unwrap();
        assert_eq!(queue.pop(), None);
        queue.push((u64::from(u32::MAX - 1) << 32) | 42).unwrap();
        assert_eq!(queue.pop(), Some(42));
        assert_eq!(queue.pop(), Some(u64::from(CREDIT | 1)));
        assert_eq!(queue.pop(), Some(FIN));
        assert_eq!(queue.pop(), Some(DRAINED));
        assert_eq!(queue.pop(), None);
    }

    #[test]
    fn notifications_reject_duplicates_stale_and_out_of_window_sequences() {
        let mut queue = Reorder::default();
        assert!(queue.push(((DEPTH - 1) as u64) << 32).is_err());
        queue.push(1 << 32).unwrap();
        assert!(queue.push((1 << 32) | 1).is_err());
        queue.push(15).unwrap();
        assert_eq!(queue.pop(), Some(15));
        assert!(queue.push(15).is_err());
        assert_eq!(queue.pop(), Some(FIN));
    }
}
