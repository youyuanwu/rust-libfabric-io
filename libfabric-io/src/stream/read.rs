//! Pipelined WRITEs with independently sampled byte and notification budgets.

mod receive;
mod sender;
mod window;
mod wire;

use self::sender::Sender;
use self::wire::Token;
use super::{ByteStream, FRAME_SIZE, Protocol, Role, StreamDriver};
use crate::endpoint::Operation;
use crate::rma::{RingControl, RingMemory};
use crate::threading::Access;
use crate::{Endpoint, Error, Fabric, Listener, Result, Threading};
use futures_util::future::try_join;
use libfabric_io_sys::{FI_READ, FI_WAIT_FD, FI_WAIT_UNSPEC};
use std::time::Duration;

const CAPACITY: usize = FRAME_SIZE;
const WRITE_SIZE: usize = 4096;
const RESERVE: usize = 128;
const LIMIT: usize = CAPACITY - 1 - RESERVE;
const PIPELINE: usize = 43;
pub(super) const ESTABLISHED_WINDOW: u16 = 43;
/// Notification slots advertised by dedicated LFR2 connect and accept methods.
pub const READ_RING_WINDOW: u16 = 256;
const DEPTH: usize = READ_RING_WINDOW as usize + 2;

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
        ep.prepost_recv(Token::SIZE)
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
            None => protocol.receive_token(Token::SIZE).await?,
        };
        let mut posted = ep.notification_slots(self.depth() - 1)?;
        for slot in &mut posted {
            slot.post(ep, Operation::Recv).await?;
        }
        let local = Token {
            data: self.memory.descriptor(),
            control: self.control.descriptor(),
            window: self.window,
        };
        let (_, token) = try_join(ep.send(local.encode()), token).await?;
        let peer = Token::decode(token)?;
        *self.sender.access() = Some(Sender::new(ep, peer)?);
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
                    slot.post(
                        ep,
                        Operation::read(peer.control, RingControl::READY_OFFSET, word.len())?,
                    )
                    .await?;
                    slot.wait().await?;
                    slot.copy_into(0, &mut word);
                    match u32::from_ne_bytes(word) {
                        0 => continue,
                        RingControl::READY => return ep.disconnect(),
                        _ => return Err(Error::Unexpected("invalid read ring READY word")),
                    }
                }
            }
        }
    }
}
