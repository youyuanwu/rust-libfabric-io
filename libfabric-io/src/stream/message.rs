//! Plain SEND/RECV payloads, directional FIN and the acceptor's DRAINED reply.

use super::{ByteStream, Frame, Protocol, Role, StreamDriver};
use crate::completion::Slot;
use crate::endpoint::Operation;
use crate::threading::Access;
use crate::{Endpoint, Error, Fabric, Listener, Result, Threading};
use futures_util::future::try_join;
use libfabric_io_sys::{FI_WAIT_FD, FI_WAIT_UNSPEC};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

const DRAINED: u8 = 2;

impl Fabric {
    /// Connect a SEND/RECV stream with its receive window posted before `fi_connect`.
    pub fn connect_stream<M: Threading>(
        &self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let (ep, connect) =
            self.prepare_connect(timeout, FI_WAIT_UNSPEC, Endpoint::DEFAULT_DEPTH)?;
        ep.message_stream(connect)
    }

    /// Like [`Self::connect_stream`], with waitable completion and event FDs.
    pub fn connect_stream_fd<M: Threading>(
        &self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let (ep, connect) = self.prepare_connect(timeout, FI_WAIT_FD, Endpoint::DEFAULT_DEPTH)?;
        ep.message_stream(connect)
    }
}

impl Listener {
    /// Accept a SEND/RECV stream with its receive window posted before `fi_accept`.
    pub fn accept_stream<M: Threading>(
        &mut self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let (ep, accept) = self.prepare_accept(timeout, FI_WAIT_UNSPEC, Endpoint::DEFAULT_DEPTH)?;
        ep.message_stream(accept)
    }

    /// Like [`Self::accept_stream`], with waitable completion and event FDs.
    pub fn accept_stream_fd<M: Threading>(
        &mut self,
        timeout: Duration,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let (ep, accept) = self.prepare_accept(timeout, FI_WAIT_FD, Endpoint::DEFAULT_DEPTH)?;
        ep.message_stream(accept)
    }
}

impl<M: Threading> Protocol<M> {
    pub(super) async fn exchange_messages(&self, posted: VecDeque<Slot<M>>) -> Result<()> {
        let (ack, ()) = try_join(self.receive(posted), self.send()).await?;
        // FIN is an empty SEND. Only after both FINs is the one-byte marker control data.
        match self.role {
            Role::Acceptor => {
                // A peer may disconnect in the same CQ sweep as this send's
                // completion. Only unused preposted receives remain then.
                self.endpoint.watch_disconnect();
                self.endpoint.send(vec![DRAINED]).await?;
                Ok(())
            }
            Role::Connector => {
                let mut slot = ack.expect("connector reserved the next receive");
                let (ack, _) = slot.wait().await?;
                let mut marker = [0];
                if ack.len == 1 {
                    slot.copy_into(0, &mut marker);
                }
                if ack.len != 1
                    || marker[0] != DRAINED
                    || ack.cq_data.is_some()
                    || ack.tag.is_some()
                {
                    return Err(Error::Unexpected("missing stream DRAINED marker"));
                }
                self.endpoint.disconnect()
            }
        }
    }

    async fn receive(&self, mut posted: VecDeque<Slot<M>>) -> Result<Option<Slot<M>>> {
        loop {
            let (mut slot, received) = poll_fn(|cx| {
                loop {
                    let spare = self.shared.state.access().spare.pop();
                    let Some(mut slot) = spare else { break };
                    if !slot.post_or_retry(&self.endpoint, Operation::Recv, cx)? {
                        self.shared.state.access().spare.push(slot);
                        break;
                    }
                    posted.push_back(slot);
                }
                let Some(first) = posted.front_mut() else {
                    return Poll::Pending;
                };
                let (info, _) = std::task::ready!(first.poll())?;
                Poll::Ready(Result::Ok((posted.pop_front().unwrap(), info)))
            })
            .await?;
            if received.cq_data.is_some() || received.tag.is_some() {
                return Err(Error::Unexpected("non-plain stream message"));
            }
            if received.len == 0 {
                self.shared.state.access().peer_fin = true;
                self.shared.reader.wake();
                // DRAINED may already have landed in the next posted receive.
                if matches!(self.role, Role::Connector) {
                    if let Some(ack) = posted.pop_front() {
                        return Ok(Some(ack));
                    }
                    slot.post(&self.endpoint, Operation::Recv).await?;
                    return Ok(Some(slot));
                }
                return Ok(None);
            }
            {
                let mut state = self.shared.state.access();
                if state.released {
                    state.spare.push(slot);
                } else {
                    state.readable.push_back(Frame::Message(slot));
                }
            }
            self.shared.reader.wake();
        }
    }

    async fn send(&self) -> Result<()> {
        let mut fin = self
            .payloads(|slot, cx| slot.post_or_retry(&self.endpoint, Operation::Send(None), cx))
            .await?;
        fin.post(&self.endpoint, Operation::Send(None)).await?;
        fin.wait().await?;
        self.sent_fin();
        Ok(())
    }
}
