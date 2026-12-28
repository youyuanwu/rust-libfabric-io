//! Pipelined WRITEs with independently sampled byte and notification budgets.

use super::{
    ByteStream, FRAME_SIZE, Frame, Protocol, READ_WRITE_SIZE, Role, Shared, State, StreamDriver,
    receive,
};
use crate::Threading;
use crate::completion::Slot;
use crate::endpoint::Operation;
use crate::rma::{RingControl, RingMemory};
use crate::threading::Access;
use crate::{
    AsyncEndpoint, CqData, Endpoint, Error, Fabric, Listener, Received, RemoteAccess, RemoteRegion,
    Result,
};
use futures_util::future::try_join;
use libfabric_io_sys::{FI_READ, FI_WAIT_FD, FI_WAIT_UNSPEC, FI_WRITE};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::task::{Context, Poll};
use std::time::Duration;

const CAPACITY: usize = FRAME_SIZE;
const RESERVE: usize = 128;
const LIMIT: usize = CAPACITY - 1 - RESERVE;
const PIPELINE: usize = 43;
pub(super) const ESTABLISHED_WINDOW: u16 = 43;
/// Notification slots advertised by dedicated LFR2 connect and accept methods.
pub const READ_RING_WINDOW: u16 = 256;
const DEPTH: usize = READ_RING_WINDOW as usize + 2;
const MAGIC: &[u8; 4] = b"LFR2";
const TOKEN: usize = 4 + 4 + 2 * 25;
const FIN: u8 = 1;

impl Fabric {
    /// Connect a read ring with its token receive posted before `fi_connect`.
    /// Select [`crate::Local`] or [`crate::Shared`] and drive the returned driver.
    pub fn connect_read_ring<M: Threading>(
        &self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.connect_with_wait(timeout, FI_WAIT_UNSPEC, DEPTH, Ring::<M>::prepost)?
            .read_ring(READ_RING_WINDOW)
    }

    /// Like [`Self::connect_read_ring`], with waitable completion and event FDs.
    pub fn connect_read_ring_fd<M: Threading>(
        &self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.connect_with_wait(timeout, FI_WAIT_FD, DEPTH, Ring::<M>::prepost)?
            .read_ring(READ_RING_WINDOW)
    }
}

impl Listener {
    /// Accept a read ring with its token receive posted before `fi_accept`.
    /// Select [`crate::Local`] or [`crate::Shared`] and drive the returned driver.
    pub fn accept_read_ring<M: Threading>(
        &mut self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.accept_with_wait(timeout, FI_WAIT_UNSPEC, DEPTH, Ring::<M>::prepost)?
            .read_ring(READ_RING_WINDOW)
    }

    /// Like [`Self::accept_read_ring`], with waitable completion and event FDs.
    pub fn accept_read_ring_fd<M: Threading>(
        &mut self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.accept_with_wait(timeout, FI_WAIT_FD, DEPTH, Ring::<M>::prepost)?
            .read_ring(READ_RING_WINDOW)
    }
}

pub(super) struct Ring<M: Threading> {
    pub(super) memory: RingMemory,
    control: RingControl,
    window: u16,
    sender: M::Lock<Option<Sender<M>>>,
}

impl<M: Threading> Ring<M> {
    fn validate(ep: &Endpoint, depth: usize) -> Result<()> {
        if ep.ring_order != crate::endpoint::RingOrder::Ordered
            || !ep.ordered_fin
            || !ep.domain().supports_rma()
            || !ep.domain().write_data_requires_recv()
            || ep.domain().cq_data_size() < 4
            || ep.max_async_depth() < depth
        {
            return Err(Error::Unsupported(
                "read ring requires ordered RC RMA, 32-bit receive notifications and sufficient queue depth",
            ));
        }
        Ok(())
    }

    fn prepost(ep: &mut Endpoint) -> Result<()> {
        Self::validate(ep, DEPTH)?;
        ep.prepost_recv(TOKEN)
    }

    pub(super) fn new(ep: &mut Endpoint, window: u16) -> Result<Self> {
        Self::validate(ep, usize::from(window) + 2)?;
        Ok(Self {
            window,
            control: RingControl::publish(ep)?,
            memory: RingMemory::publish(ep, CAPACITY)?,
            sender: M::Lock::from(None),
        })
    }

    pub(super) fn depth(&self) -> usize {
        usize::from(self.window) + 2
    }

    pub(super) async fn exchange(&self, protocol: &Protocol<M>) -> Result<()> {
        let ep = &protocol.endpoint;
        let token = match ep.take_setup_recv()? {
            Some(token) => token,
            None => receive(ep, TOKEN).await?,
        };
        let mut posted = ep.notification_slots(self.depth() - 1)?;
        for slot in &mut posted {
            slot.post(ep, Operation::Recv).await?;
        }
        let mut bytes = MAGIC.to_vec();
        bytes.extend(1u16.to_ne_bytes());
        bytes.extend(self.window.to_be_bytes());
        bytes.extend(self.memory.descriptor().to_bytes());
        bytes.extend(self.control.descriptor().to_bytes());
        let (_, token) = try_join(ep.send(bytes), token).await?;
        let (data, control, peer_window) = decode(token)?;
        *self.sender.access() = Some(Sender {
            ep: ep.clone(),
            data,
            control,
            window: Window::new(peer_window),
            writes: VecDeque::with_capacity(PIPELINE),
            spare: Vec::with_capacity(PIPELINE),
            sample: ep.slot(8, FI_READ)?,
            sampling: false,
            refresh: false,
        });
        protocol.shared.writer.wake();
        try_join(
            self.transmit(protocol),
            self.notifications(protocol, posted),
        )
        .await?;
        match protocol.role {
            Role::Acceptor => {
                ep.watch_disconnect();
                self.control.ready();
                Ok(())
            }
            Role::Connector => {
                let mut slot = ep.slot(4, FI_READ)?;
                let mut word = [0; 4];
                loop {
                    slot.post(ep, Operation::read(control, 8, 4)?).await?;
                    slot.wait().await?;
                    slot.copy_into(0, &mut word);
                    match u32::from_ne_bytes(word) {
                        0 => continue,
                        u32::MAX => return ep.disconnect(),
                        _ => return Err(Error::Unexpected("invalid read ring READY word")),
                    }
                }
            }
        }
    }

    pub(super) fn poll_write(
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
        let retry = sender.refresh;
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

    pub(super) fn flushed(&self) -> bool {
        self.sender
            .access()
            .as_ref()
            .is_none_or(|sender| sender.writes.is_empty())
    }

    async fn transmit(&self, protocol: &Protocol<M>) -> Result<()> {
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
            if tx.sampling
                && let Poll::Ready(result) = tx.sample.poll()
            {
                result?;
                let mut sample = [0; 8];
                tx.sample.copy_into(0, &mut sample);
                tx.window.advance(
                    u32::from_ne_bytes(sample[..4].try_into().unwrap()) as usize,
                    u32::from_ne_bytes(sample[4..].try_into().unwrap()),
                )?;
                tx.sampling = false;
                wake = true;
            }
            if !sealed {
                tx.refresh(cx)?;
            }
            let done = sealed && tx.writes.is_empty() && !tx.sampling;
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

    fn head(&self, state: &State<M>) -> usize {
        match state.readable.front() {
            Some(Frame::Slot { offset, .. }) => *offset,
            None => state.read_tail,
            _ => unreachable!("read ring contains only slots"),
        }
    }

    // The next unread offset includes any intervening wrap padding.
    pub(super) fn release(&self, state: &State<M>) {
        self.control.publish_head(self.head(state) as u32);
    }

    async fn notifications(
        &self,
        protocol: &Protocol<M>,
        mut posted: VecDeque<Slot<M>>,
    ) -> Result<()> {
        let shared = &protocol.shared;
        let mut reposted = 0u32;
        loop {
            let mut slot = posted.pop_front().unwrap();
            let (msg, write_len) = slot.wait().await?;
            let Some(CqData::Write(word)) = msg.cq_data else {
                let mut marker = [0];
                if msg.len == 1 {
                    slot.copy_into(0, &mut marker);
                }
                if msg.cq_data.is_some() || msg.tag.is_some() || marker[0] != FIN {
                    return Err(Error::Unexpected("invalid read ring FIN"));
                }
                shared.state.access().peer_fin = true;
                shared.reader.wake();
                return Ok(());
            };
            let offset = (word >> 16) as usize;
            let len = (word & 0xffff) as usize;
            let (tail, head) = {
                let state = shared.state.access();
                (state.read_tail, self.head(&state))
            };
            if offset != tail
                || len > READ_WRITE_SIZE
                || len > CAPACITY - offset
                || write_len != len
                || (len == 0 && offset == 0)
            {
                return Err(Error::Unexpected("invalid read ring WRITE"));
            }
            let used = (offset + CAPACITY - head) % CAPACITY;
            let span = if len == 0 { CAPACITY - offset } else { len };
            if used + span > LIMIT {
                return Err(Error::Unexpected("read ring overrun"));
            }
            slot.post(&protocol.endpoint, Operation::Recv).await?;
            posted.push_back(slot);
            let mut state = shared.state.access();
            state.read_tail = (offset + span) % CAPACITY;
            if len != 0 && !state.released {
                state.readable.push_back(Frame::Slot { offset, len });
            } else if state.readable.is_empty() {
                self.release(&state);
            }
            reposted = reposted.wrapping_add(1);
            self.control.publish_reposts(reposted);
            drop(state);
            shared.reader.wake();
        }
    }
}

fn decode(token: Received) -> Result<(RemoteRegion, RemoteRegion, u16)> {
    let b = token.buffer;
    if token.cq_data.is_some()
        || token.tag.is_some()
        || token.len != TOKEN
        || !b.starts_with(MAGIC)
        || b[4..6] != 1u16.to_ne_bytes()
    {
        return Err(Error::Unexpected("invalid read ring token or byte order"));
    }
    let window = u16::from_be_bytes(b[6..8].try_into().unwrap());
    if window < 3 {
        return Err(Error::Unexpected("invalid read ring notification window"));
    }
    let data = RemoteRegion::from_bytes(b[8..33].try_into().unwrap())?;
    let control = RemoteRegion::from_bytes(b[33..].try_into().unwrap())?;
    if data.access() != RemoteAccess::Write
        || data.capacity() != CAPACITY
        || control.access() != RemoteAccess::Read
        || control.capacity() != 12
        || !control.address().is_multiple_of(4)
        || data.key() == control.key()
        || (data.address() < control.address() + 12
            && control.address() < data.address() + CAPACITY as u64)
    {
        return Err(Error::Unexpected("invalid read ring grants"));
    }
    Ok((data, control, window))
}

struct Window {
    peer_window: u32,
    sent: u32,
    seen_reposted: u32,
    head: usize,
    tail: usize,
    spans: VecDeque<usize>,
}

impl Window {
    fn new(peer_window: u16) -> Self {
        Self {
            peer_window: peer_window.into(),
            sent: 0,
            seen_reposted: 0,
            head: 0,
            tail: 0,
            spans: VecDeque::with_capacity(PIPELINE),
        }
    }

    fn available(&self) -> u32 {
        self.peer_window - self.sent.wrapping_sub(self.seen_reposted)
    }

    fn free(&self) -> usize {
        LIMIT - (self.tail + CAPACITY - self.head) % CAPACITY
    }

    fn can_post(&self, len: usize, padding: usize) -> bool {
        let notifications = 1 + u32::from(padding != 0);
        notifications <= self.available() && padding + len <= self.free()
    }

    fn record(&mut self, span: usize) {
        self.sent = self.sent.wrapping_add(1);
        self.spans.push_back(span);
        self.tail = (self.tail + span) % CAPACITY;
    }

    fn advance(&mut self, head: usize, reposted: u32) -> Result<()> {
        if reposted.wrapping_sub(self.seen_reposted) > self.sent.wrapping_sub(self.seen_reposted) {
            return Err(Error::Unexpected("invalid read ring repost count"));
        }
        if head >= CAPACITY {
            return Err(Error::Unexpected("head outside read ring"));
        }
        let distance = (head + CAPACITY - self.head) % CAPACITY;
        let mut advanced = 0;
        let mut count = 0;
        for &span in &self.spans {
            if advanced >= distance {
                break;
            }
            advanced += span;
            count += 1;
        }
        if advanced != distance {
            return Err(Error::Unexpected("head not on a posted record boundary"));
        }
        self.spans.drain(..count);
        self.head = head;
        self.seen_reposted = reposted;
        Ok(())
    }
}

struct Sender<M: Threading> {
    ep: AsyncEndpoint<M>,
    data: RemoteRegion,
    control: RemoteRegion,
    window: Window,
    writes: VecDeque<Slot<M>>,
    spare: Vec<Slot<M>>,
    sample: Slot<M>,
    sampling: bool,
    refresh: bool,
}

impl<M: Threading> Sender<M> {
    fn refresh(&mut self, cx: &Context<'_>) -> Result<()> {
        if self.refresh
            && self
                .sample
                .post_or_retry(&self.ep, Operation::read(self.control, 0, 8)?, cx)?
        {
            self.sampling = true;
            self.refresh = false;
        }
        Ok(())
    }

    fn post(
        &mut self,
        cx: &Context<'_>,
        slices: &[IoSlice<'_>],
        len: usize,
        span: usize,
    ) -> Result<bool> {
        let offset = self.window.tail;
        let op = if len == 0 {
            Operation::padding(self.data, offset)?
        } else {
            Operation::write(
                self.data,
                offset,
                len,
                Some(((offset as u64) << 16) | len as u64),
            )?
        };
        let mut slot = match self.spare.pop() {
            Some(slot) => slot,
            None => self.ep.slot(READ_WRITE_SIZE, FI_WRITE)?,
        };
        slot.gather(slices, len);
        if !slot.post_or_retry(&self.ep, op, cx)? {
            self.spare.push(slot);
            return Ok(false);
        }
        self.writes.push_back(slot);
        self.window.record(span);
        Ok(true)
    }

    fn write(&mut self, cx: &Context<'_>, slices: &[IoSlice<'_>]) -> Result<Option<usize>> {
        let len = slices
            .iter()
            .map(|s| s.len())
            .fold(0, usize::saturating_add)
            .min(READ_WRITE_SIZE);
        let suffix = CAPACITY - self.window.tail;
        let padding = if len > suffix { suffix } else { 0 };
        // Leave room for padding, data and one heartbeat even on doorbell pressure.
        if self.writes.len() + usize::from(self.sampling) + 3 > PIPELINE
            || !self.window.can_post(len, padding)
        {
            self.refresh = !self.sampling;
            return Ok(None);
        }
        if padding != 0 && !self.post(cx, &[], 0, padding)? {
            return Ok(None);
        }
        if !self.post(cx, slices, len, len)? {
            return Ok(None);
        }
        if !self.sampling
            && (self.window.available() <= self.window.peer_window / 4
                || self.window.free() < 2 * len)
        {
            self.refresh = true;
        }
        Ok(Some(len))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_requires_lfr2_window_and_separate_three_word_control() {
        let data = RemoteRegion::new(0x2000, 1, CAPACITY, RemoteAccess::Write).unwrap();
        let token = |magic: &[u8; 4], window: u16, address, size| {
            let control = RemoteRegion::new(address, 2, size, RemoteAccess::Read).unwrap();
            let mut buffer = magic.to_vec();
            buffer.extend(1u16.to_ne_bytes());
            buffer.extend(window.to_be_bytes());
            buffer.extend(data.to_bytes());
            buffer.extend(control.to_bytes());
            Received {
                buffer,
                len: TOKEN,
                cq_data: None,
                remote_write_len: None,
                tag: None,
                source: None,
            }
        };
        assert_eq!(decode(token(b"LFR2", 256, 0x1000, 12)).unwrap().2, 256);
        assert!(decode(token(b"LFR1", 256, 0x1000, 12)).is_err());
        assert!(decode(token(b"LFR2", 2, 0x1000, 12)).is_err());
        assert!(decode(token(b"LFR2", 43, 0x1000, 8)).is_err());
        assert!(decode(token(b"LFR2", 43, 0x1ff8, 12)).is_err());
    }

    #[test]
    fn mixed_age_feedback_and_rollover_preserve_unread_bytes() {
        let mut window = Window::new(3);
        window.sent = u32::MAX - 1;
        window.seen_reposted = window.sent;
        for _ in 0..3 {
            window.record(2);
        }
        assert!(window.advance(6, 2).is_err());
        assert!(window.advance(1, 1).is_err());
        assert_eq!((window.free(), window.available()), (LIMIT - 6, 0));
        window.advance(0, 1).unwrap();
        assert_eq!((window.free(), window.available()), (LIMIT - 6, 3));
        assert!(window.advance(6, 0).is_err());
        window.record(2);
        window.advance(6, 1).unwrap();
        assert_eq!((window.free(), window.available()), (LIMIT - 2, 2));
    }

    #[test]
    fn notification_budget_counts_padding_until_reposted() {
        let start = CAPACITY - PIPELINE;
        let mut window = Window {
            head: start,
            tail: start,
            ..Window::new(ESTABLISHED_WINDOW)
        };
        for _ in 0..PIPELINE - 1 {
            window.record(1);
        }
        assert!(window.can_post(1, 0));
        assert!(!window.can_post(2, 1));
        window.advance(start + 1, 0).unwrap();
        assert!(!window.can_post(2, 1));
        window.advance(start + 1, 1).unwrap();
        assert!(window.can_post(2, 1));
        window.record(1);
        assert_eq!(window.tail, 0);
        assert!(window.can_post(2, 0));
        window.record(2);
        assert!(!window.can_post(1, 0));
        window.advance(0, 1).unwrap();
        assert!(!window.can_post(1, 0));
        window.advance(0, 2).unwrap();
        assert!(window.can_post(1, 0));
    }
}
