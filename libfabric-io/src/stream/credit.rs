//! One ordered WRITE-with-data lane for payloads and controls. Mixing SENDs
//! and WRITEs after setup would split events across two queues on TCP.

use super::{FRAME_SIZE, Frame, Protocol, Role, receive};
use crate::Threading;
use crate::endpoint::Operation;
use crate::rma::RingMemory;
use crate::threading::Access;
use crate::{CqData, Endpoint, Error, Received, RemoteAccess, RemoteRegion, Result, Submitted};
use futures_util::future::{try_join, try_join3};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::task::Poll;

const SLOTS: usize = 8;
const CONTROL: usize = SLOTS * FRAME_SIZE;
const SIZE: usize = CONTROL + 1;
// The token, one window each of data and credits, FIN and DRAINED.
pub(super) const DEPTH: usize = 1 + 2 * SLOTS + 2;
const MAGIC: &[u8; 4] = b"LFC1";
const TOKEN: usize = MAGIC.len() + 25;
const FIN: u64 = 0;
const DRAINED: u64 = FRAME_SIZE as u64 + 1;
const CREDIT: u32 = 1 << 31;
const MASK: u32 = CREDIT - 1;

pub(super) struct Ring {
    pub(super) memory: RingMemory,
    needs_receives: bool,
}

impl Ring {
    pub(super) fn new(ep: &mut Endpoint) -> Result<Self> {
        if !ep.ordered_writes || !ep.domain().supports_rma() || ep.domain().cq_data_size() < 4 {
            return Err(Error::Unsupported(
                "ring requires ordered RMA and 32-bit remote CQ data",
            ));
        }
        if ep.max_async_depth() < DEPTH {
            return Err(Error::Unsupported("insufficient ring queue depth"));
        }
        Ok(Self {
            needs_receives: ep.domain().write_data_requires_recv(),
            memory: RingMemory::publish(ep, SIZE)?,
        })
    }

    pub(super) async fn exchange<M: Threading>(&self, protocol: &Protocol<M>) -> Result<()> {
        let ep = &protocol.endpoint;
        let token = receive(ep, TOKEN).await?;
        let mut posted = VecDeque::new();
        if self.needs_receives {
            for _ in 1..DEPTH {
                posted.push_back(receive(ep, 0).await?);
            }
        }
        let mut bytes = MAGIC.to_vec();
        bytes.extend(self.memory.descriptor().to_bytes());
        let (_, token) = try_join(ep.send(bytes), token).await?;
        if token.cq_data.is_some()
            || token.tag.is_some()
            || token.len != TOKEN
            || !token.buffer.starts_with(MAGIC)
        {
            return Err(Error::Unexpected("invalid credit ring token"));
        }
        let peer = RemoteRegion::from_bytes(token.buffer[MAGIC.len()..].try_into().unwrap())?;
        if peer.access() != RemoteAccess::Write || peer.capacity() != SIZE {
            return Err(Error::Unexpected("invalid credit ring grant"));
        }
        let link = Link {
            protocol,
            peer,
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

    async fn control(&self, word: u64) -> Result<()> {
        let op = Operation::write(self.peer, CONTROL, 1, Some(word))?;
        let ticket = self.protocol.endpoint.admit(vec![0], op, |_| ()).await?;
        if matches!(
            (self.protocol.role, word),
            (Role::Acceptor, FIN) | (Role::Connector, DRAINED)
        ) {
            self.expect_drained.store(true, Relaxed);
        }
        ticket.await
    }

    async fn send(&self) -> Result<()> {
        loop {
            let buf = self.protocol.next_output().await;
            if buf.is_empty() {
                self.control(FIN).await?;
                self.protocol.sent(buf, true);
                return Ok(());
            }
            poll_fn(|_| {
                if self.outstanding() < SLOTS as u32 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            let slot = self.sent.load(Relaxed) as usize % SLOTS;
            let op = Operation::write(
                self.peer,
                slot * FRAME_SIZE,
                buf.len(),
                Some(buf.len() as u64),
            )?;
            let ticket = self
                .protocol
                .endpoint
                .admit(buf, op, |done| done.buffer)
                .await?;
            self.sent
                .store((self.sent.load(Relaxed) + 1) & MASK, Relaxed);
            self.protocol.sent(ticket.await?, false);
        }
    }

    async fn credits(&self) -> Result<()> {
        let shared = &self.protocol.shared;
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
            self.control(u64::from(CREDIT | (count & MASK))).await?;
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
        self.control(DRAINED).await
    }

    async fn notifications(&self, mut posted: VecDeque<Submitted<Received, M>>) -> Result<()> {
        let ep = &self.protocol.endpoint;
        let shared = &self.protocol.shared;
        let mut slot = 0;
        loop {
            let word = if let Some(ticket) = posted.pop_front() {
                let Some(CqData::Write(word)) = ticket.await?.cq_data else {
                    return Err(Error::Unexpected("expected credit ring WRITE"));
                };
                if word != DRAINED {
                    posted.push_back(receive(ep, 0).await?);
                }
                word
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
