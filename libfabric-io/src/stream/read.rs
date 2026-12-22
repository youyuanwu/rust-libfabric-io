//! Pipelined WRITE notifications with a sampled, byte-granular remote head.

use super::{FRAME_SIZE, Frame, Protocol, READ_WRITE_SIZE, Role, Shared, State, receive};
use crate::Threading;
use crate::rma::{RingControl, RingMemory};
use crate::threading::Access;
use crate::{
    AsyncEndpoint, CqData, Endpoint, Error, Received, RemoteAccess, RemoteRegion, Result,
    Submitted, TrySubmitError,
};
use futures_util::future::try_join;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};

const CAPACITY: usize = FRAME_SIZE;
const RESERVE: usize = 128;
const LIMIT: usize = CAPACITY - 1 - RESERVE;
const PIPELINE: usize = 43;
pub(super) const DEPTH: usize = PIPELINE + 2;
const MAGIC: &[u8; 4] = b"LFR1";
const TOKEN: usize = 4 + 4 + 2 * 25;
const FIN: u8 = 1;

pub(super) struct Ring<M: Threading> {
    pub(super) memory: RingMemory,
    control: RingControl,
    sender: M::Lock<Option<Sender<M>>>,
}

impl<M: Threading> Ring<M> {
    pub(super) fn new(ep: &mut Endpoint) -> Result<Self> {
        if !ep.ordered_writes
            || !ep.ordered_fin
            || !ep.domain().supports_rma()
            || !ep.domain().write_data_requires_recv()
            || ep.domain().cq_data_size() < 4
            || ep.max_async_depth() < DEPTH
        {
            return Err(Error::Unsupported(
                "read ring requires ordered RC RMA, 32-bit receive notifications and depth 45",
            ));
        }
        Ok(Self {
            control: RingControl::publish(ep)?,
            memory: RingMemory::publish(ep, CAPACITY)?,
            sender: M::Lock::from(None),
        })
    }

    pub(super) async fn exchange(&self, protocol: &Protocol<M>) -> Result<()> {
        let ep = &protocol.endpoint;
        let token = receive(ep, TOKEN).await?;
        let mut posted = VecDeque::with_capacity(DEPTH - 1);
        for _ in 1..DEPTH {
            posted.push_back(receive(ep, 1).await?);
        }
        let mut bytes = MAGIC.to_vec();
        bytes.extend(1u32.to_ne_bytes());
        bytes.extend(self.memory.descriptor().to_bytes());
        bytes.extend(self.control.descriptor().to_bytes());
        let (_, token) = try_join(ep.send(bytes), token).await?;
        let (data, control) = decode(token)?;
        *self.sender.access() = Some(Sender {
            ep: ep.clone(),
            data,
            control,
            window: Window::default(),
            writes: VecDeque::with_capacity(PIPELINE),
            sample: None,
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
                let mut word = vec![0; 4];
                loop {
                    word = ep.read(control, 4, word).await?;
                    match u32::from_ne_bytes(word.as_slice().try_into().unwrap()) {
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
        drop(guard);
        if let Some(error) = error {
            let message = error.to_string();
            shared.state.access().post_error = Some(error);
            shared.fail(io::ErrorKind::BrokenPipe);
            return Poll::Ready(accepted.ok_or_else(|| io::Error::other(message)));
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
                let Poll::Ready(result) = Pin::new(ticket).poll(cx) else {
                    break;
                };
                result?;
                tx.writes.pop_front();
                wake = true;
            }
            if let Some(sample) = &mut tx.sample
                && let Poll::Ready(head) = Pin::new(sample).poll(cx)
            {
                tx.window.advance(head? as usize)?;
                tx.sample = None;
                wake = true;
            }
            if !sealed {
                tx.refresh(cx)?;
            }
            let done = sealed && tx.writes.is_empty() && tx.sample.is_none();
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

    fn head(&self, state: &State) -> usize {
        match state.readable.front() {
            Some(Frame::Slot { offset, .. }) => *offset,
            None => state.read_tail,
            _ => unreachable!("read ring contains only slots"),
        }
    }

    // The next unread offset includes any intervening wrap padding.
    pub(super) fn release(&self, state: &State) {
        self.control.publish_head(self.head(state) as u32);
    }

    async fn notifications(
        &self,
        protocol: &Protocol<M>,
        mut posted: VecDeque<Submitted<Received, M>>,
    ) -> Result<()> {
        let shared = &protocol.shared;
        loop {
            let msg = posted.pop_front().unwrap().await?;
            let Some(CqData::Write(word)) = msg.cq_data else {
                if msg.cq_data.is_some()
                    || msg.tag.is_some()
                    || msg.len != 1
                    || msg.buffer[0] != FIN
                {
                    return Err(Error::Unexpected("invalid read ring FIN"));
                }
                shared.state.access().peer_fin = true;
                shared.reader.wake();
                return Ok(());
            };
            let offset = (word >> 16) as usize;
            let len = (word & 0xffff) as usize;
            if offset != shared.state.access().read_tail
                || len > READ_WRITE_SIZE
                || len > CAPACITY - offset
                || msg.remote_write_len != Some(len)
                || (len == 0 && offset == 0)
            {
                return Err(Error::Unexpected("invalid read ring WRITE"));
            }
            posted.push_back(receive(&protocol.endpoint, 1).await?);
            let mut state = shared.state.access();
            let used = (offset + CAPACITY - self.head(&state)) % CAPACITY;
            let span = if len == 0 { CAPACITY - offset } else { len };
            if used + span > LIMIT {
                return Err(Error::Unexpected("read ring overrun"));
            }
            state.read_tail = (offset + span) % CAPACITY;
            if len != 0 && !state.released {
                state.readable.push_back(Frame::Slot { offset, len });
            } else if state.readable.is_empty() {
                self.release(&state);
            }
            drop(state);
            shared.reader.wake();
        }
    }
}

fn decode(token: Received) -> Result<(RemoteRegion, RemoteRegion)> {
    let b = token.buffer;
    if token.cq_data.is_some()
        || token.tag.is_some()
        || token.len != TOKEN
        || !b.starts_with(MAGIC)
        || b[4..8] != 1u32.to_ne_bytes()
    {
        return Err(Error::Unexpected("invalid read ring token or byte order"));
    }
    let data = RemoteRegion::from_bytes(b[8..33].try_into().unwrap())?;
    let control = RemoteRegion::from_bytes(b[33..].try_into().unwrap())?;
    if data.access() != RemoteAccess::Write
        || data.capacity() != CAPACITY
        || control.access() != RemoteAccess::Read
        || control.capacity() != 8
        || !control.address().is_multiple_of(4)
        || data.key() == control.key()
        || (data.address() < control.address() + 8
            && control.address() < data.address() + CAPACITY as u64)
    {
        return Err(Error::Unexpected("invalid read ring grants"));
    }
    Ok((data, control))
}

#[derive(Default)]
struct Window {
    head: usize,
    tail: usize,
    spans: VecDeque<usize>,
}

impl Window {
    fn free(&self) -> usize {
        LIMIT - (self.tail + CAPACITY - self.head) % CAPACITY
    }

    fn record(&mut self, span: usize) {
        self.spans.push_back(span);
        self.tail = (self.tail + span) % CAPACITY;
    }

    fn advance(&mut self, head: usize) -> Result<()> {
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
        Ok(())
    }
}

struct Sender<M: Threading> {
    ep: AsyncEndpoint<M>,
    data: RemoteRegion,
    control: RemoteRegion,
    window: Window,
    writes: VecDeque<Submitted<(), M>>,
    sample: Option<Submitted<u32, M>>,
    refresh: bool,
}

impl<M: Threading> Sender<M> {
    fn refresh(&mut self, cx: &Context<'_>) -> Result<()> {
        if self.refresh {
            match self.ep.ring_head(self.control) {
                Ok(ticket) => {
                    self.sample = Some(ticket);
                    self.refresh = false;
                }
                Err(TrySubmitError::WouldBlock(_)) => cx.waker().wake_by_ref(),
                Err(TrySubmitError::Failed(error)) => return Err(error),
            }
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
        match self.ep.ring_write(self.data, self.window.tail, slices, len) {
            Ok(ticket) => {
                self.writes.push_back(ticket);
                self.window.record(span);
                Ok(true)
            }
            Err(TrySubmitError::WouldBlock(_)) => {
                cx.waker().wake_by_ref();
                Ok(false)
            }
            Err(TrySubmitError::Failed(error)) => Err(error),
        }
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
        if self.writes.len() + usize::from(self.sample.is_some()) + 3 > PIPELINE
            || padding + len > self.window.free()
        {
            self.refresh = self.sample.is_none();
            return Ok(None);
        }
        if padding != 0 && !self.post(cx, &[], 0, padding)? {
            return Ok(None);
        }
        if !self.post(cx, slices, len, len)? {
            return Ok(None);
        }
        if self.sample.is_none() && self.window.free() < 2 * len {
            self.refresh = true;
        }
        Ok(Some(len))
    }
}
