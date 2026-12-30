//! Plain SEND/RECV payloads, directional FIN and the acceptor's DRAINED reply.

use super::{ByteStream, FRAME_SIZE, Frame, Protocol, Role, StreamDriver};
use crate::completion::Slot;
use crate::endpoint::{Operation, QueueRequest};
use crate::threading::Access;
use crate::{Error, Fabric, Listener, QueueDepths, Result, Threading};
use futures_util::future::try_join;
use libfabric_io_sys::{FI_WAIT_FD, FI_WAIT_UNSPEC};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

const DRAINED: u8 = 2;

/// One direction of a SEND/RECV stream, excluding receive headroom.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolConfig {
    /// Bytes per slot (1 to 65,536). Each SEND must fit the peer's receive slot.
    pub buffer_size: usize,
    /// Number of slots in the pool before protocol headroom is added.
    pub buffer_count: usize,
}

/// Local SEND/RECV pools. Neither sizes nor counts are negotiated on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SendRecvConfig {
    /// Local buffers available for outstanding SEND operations.
    pub send: PoolConfig,
    /// Base receive window, excluding deferred repost and shutdown slots.
    pub recv: PoolConfig,
}

impl Default for SendRecvConfig {
    fn default() -> Self {
        Self {
            send: PoolConfig {
                buffer_size: FRAME_SIZE,
                buffer_count: 1,
            },
            recv: PoolConfig {
                buffer_size: FRAME_SIZE,
                buffer_count: 8,
            },
        }
    }
}

impl SendRecvConfig {
    /// Size for a request pipeline, with one spare send and two receive windows.
    pub fn for_depth(depth: usize) -> Result<Self> {
        if !(1..=(i32::MAX as usize - 3) / 2).contains(&depth) {
            return Err(Error::InvalidArgument("invalid stream pipeline depth"));
        }
        let mut config = Self::default();
        config.send.buffer_count = depth + 1;
        config.recv.buffer_count = (2 * depth).max(8);
        Ok(config)
    }

    /// Include one delayed repost, FIN and (on the connector) DRAINED.
    ///
    /// Budget both sides before opening a stream. The request depth is not
    /// the number of receive slots required by the provider.
    ///
    /// ```
    /// use libfabric_io::{QueueDepths, SendRecvConfig, StreamRole};
    ///
    /// # fn main() -> libfabric_io::Result<()> {
    /// let config = SendRecvConfig::for_depth(4)?;
    /// assert_eq!(config.queue_depths(StreamRole::Connector)?, QueueDepths { send: 5, recv: 11 });
    /// assert_eq!(config.queue_depths(StreamRole::Acceptor)?, QueueDepths { send: 5, recv: 10 });
    /// # Ok(())
    /// # }
    /// ```
    pub fn queue_depths(self, role: Role) -> Result<QueueDepths> {
        for pool in [self.send, self.recv] {
            if !(1..=FRAME_SIZE).contains(&pool.buffer_size)
                || !(1..=i32::MAX as usize).contains(&pool.buffer_count)
            {
                return Err(Error::InvalidArgument(
                    "invalid SEND/RECV buffer size or count",
                ));
            }
        }
        let extra = match role {
            Role::Connector => 3,
            Role::Acceptor => 2,
        };
        let recv = self.recv.buffer_count + extra;
        if recv > i32::MAX as usize {
            return Err(Error::InvalidArgument("stream receive depth overflow"));
        }
        Ok(QueueDepths {
            send: self.send.buffer_count,
            recv,
        })
    }
}

impl Fabric {
    /// Connect a SEND/RECV stream with its receive window posted before `fi_connect`.
    pub fn connect_stream<M: Threading>(
        &self,
        timeout: Duration,
        config: SendRecvConfig,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.connect_messages(timeout, config, FI_WAIT_UNSPEC)
    }

    /// Like [`Self::connect_stream`], with waitable completion and event FDs.
    pub fn connect_stream_fd<M: Threading>(
        &self,
        timeout: Duration,
        config: SendRecvConfig,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.connect_messages(timeout, config, FI_WAIT_FD)
    }

    fn connect_messages<M: Threading>(
        &self,
        timeout: Duration,
        config: SendRecvConfig,
        wait: libfabric_io_sys::fi_wait_obj,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let queues = QueueRequest::Exact(config.queue_depths(Role::Connector)?);
        let (ep, connect) = self.prepare_connect(timeout, wait, queues)?;
        ep.message_stream(config, connect)
    }
}

impl Listener {
    /// Accept a SEND/RECV stream with its receive window posted before `fi_accept`.
    pub fn accept_stream<M: Threading>(
        &mut self,
        timeout: Duration,
        config: SendRecvConfig,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.accept_messages(timeout, config, FI_WAIT_UNSPEC)
    }

    /// Like [`Self::accept_stream`], with waitable completion and event FDs.
    pub fn accept_stream_fd<M: Threading>(
        &mut self,
        timeout: Duration,
        config: SendRecvConfig,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        self.accept_messages(timeout, config, FI_WAIT_FD)
    }

    fn accept_messages<M: Threading>(
        &mut self,
        timeout: Duration,
        config: SendRecvConfig,
        wait: libfabric_io_sys::fi_wait_obj,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let queues = QueueRequest::Exact(config.queue_depths(Role::Acceptor)?);
        let (ep, accept) = self.prepare_accept(timeout, wait, queues)?;
        ep.message_stream(config, accept)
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
        let mut fin = self.payloads().await?;
        fin.post(&self.endpoint, Operation::Send(None)).await?;
        fin.wait().await?;
        self.sent_fin();
        Ok(())
    }
}
