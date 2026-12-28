//! Endpoint conversion, completion polling and protocol lifetime for all streams.

use super::{ByteStream, FRAME_SIZE, Role, SendRecvConfig, Shared, State, Transport, credit};
use crate::completion::Slot;
use crate::endpoint::{Operation, QueueDepths};
use crate::threading::Access;
use crate::{AsyncEndpoint, CompletionDriver, Endpoint, Error, Local, Received, Result, Threading};
use futures_util::task::AtomicWaker;
use libfabric_io_sys::{FI_RECV, FI_SEND, FI_WRITE};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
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
    initial_receives: VecDeque<Slot<M>>,
    finished: bool,
}

impl Endpoint {
    pub(super) fn message_stream<M: Threading>(
        self,
        config: SendRecvConfig,
        establish: impl FnOnce(&Endpoint) -> Result<()>,
    ) -> Result<(ByteStream<M>, StreamDriver<M>)> {
        let (stream, driver) = self.stream::<M>(|_| Ok(Transport::Messages(config)))?;
        driver.protocol.endpoint.with_endpoint(establish)?;
        Ok((stream, driver))
    }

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
        let depths = match transport {
            Transport::Messages(_) => self.max_depths,
            Transport::Credit(_) => QueueDepths::symmetric(credit::DEPTH),
            Transport::Read(ref ring) => QueueDepths::symmetric(ring.depth()),
        };
        let (endpoint, completions) = self.into_mode::<M>(depths)?;
        let mut state = State::<M>::default();
        let mut initial_receives = VecDeque::new();
        let send = match transport {
            Transport::Messages(config) => {
                initial_receives.reserve(depths.recv);
                state.spare.reserve(depths.recv);
                for _ in 0..depths.recv {
                    let mut slot = endpoint.slot(config.recv.buffer_size, FI_RECV)?;
                    slot.prepost_recv(&endpoint)?;
                    initial_receives.push_back(slot);
                }
                Some((FI_SEND, depths.send, config.send.buffer_size))
            }
            Transport::Credit(_) => Some((FI_WRITE, credit::SLOTS, FRAME_SIZE)),
            Transport::Read(_) => None,
        };
        if let Some((direction, count, size)) = send {
            state.send_spares.reserve(count);
            for _ in 0..count {
                let mut slot = endpoint.slot(size, direction)?;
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
            initial_receives,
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
    /// Return the local and peer addresses, rejecting a stream from another connection.
    pub fn connection_addrs(&self, stream: &ByteStream<M>) -> Result<(SocketAddr, SocketAddr)> {
        if !std::ptr::eq(&*stream.0, &*self.protocol.shared) {
            return Err(Error::InvalidArgument("stream and driver do not match"));
        }
        self.protocol
            .endpoint
            .with_endpoint(|ep| Ok((ep.local_addr()?, ep.peer_addr()?)))
    }

    /// Run with runtime-independent busy polling.
    pub async fn run(mut self) -> Result<()> {
        let result = self.protocol.drive(self.completions.run()).await;
        self.protocol.finish(result)
    }

    /// Park on Tokio wait descriptors from `connect_fd` or `accept_fd`.
    /// Shared drivers await blocking retirement even on a protocol error.
    #[cfg(feature = "tokio")]
    pub async fn run_tokio(mut self) -> Result<()> {
        let result = self.protocol.drive(self.completions.progress_tokio()).await;
        self.protocol
            .finish(self.completions.finish_tokio(result).await)
    }
}

impl<M: Threading> Protocol<M> {
    async fn drive(&mut self, completions: impl Future<Output = Result<()>>) -> Result<()> {
        let mut completions = pin!(completions);
        let posted = std::mem::take(&mut self.initial_receives);
        let mut exchange = pin!(self.exchange(posted));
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

    async fn exchange(&self, posted: VecDeque<Slot<M>>) -> Result<()> {
        match &self.shared.transport {
            Transport::Credit(ring) => ring.exchange(self).await,
            Transport::Read(ring) => ring.exchange(self).await,
            Transport::Messages(_) => self.exchange_messages(posted).await,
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
        let count = match &self.shared.transport {
            Transport::Messages(config) => config.send.buffer_count,
            Transport::Credit(_) => credit::SLOTS,
            Transport::Read(_) => unreachable!("read ring has its own sender"),
        };
        let mut posted = VecDeque::<Slot<M>>::with_capacity(count);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FabricInfo, TrySubmitError};
    use futures_util::io::{AsyncReadExt, AsyncWriteExt};
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(5);

    fn tcp(infos: Vec<FabricInfo>) -> FabricInfo {
        infos
            .into_iter()
            .find(|i| i.provider_name() == c"tcp")
            .expect("TCP loopback")
    }

    fn check_preposted<M: Threading>(driver: &StreamDriver<M>, send: usize, recv: usize) {
        let state = driver.protocol.shared.state.access();
        assert_eq!(
            state.send_spares.len() + usize::from(state.output.is_some()),
            send
        );
        assert_eq!(driver.protocol.initial_receives.len(), recv);
        assert!(matches!(
            driver.protocol.endpoint.try_recv(vec![0]),
            Err(TrySubmitError::WouldBlock(_))
        ));
    }

    #[test]
    fn invalid_pools_and_insufficient_provider_queues_fail_before_connect() -> Result<()> {
        let listener = tcp(FabricInfo::for_listen(([127, 0, 0, 1], 0).into())?)
            .open()?
            .listen()?;
        let fabric = tcp(FabricInfo::for_connect(listener.local_addr()?)?).open()?;
        for depth in [0, usize::MAX, (i32::MAX as usize - 3) / 2 + 1] {
            assert!(SendRecvConfig::for_depth(depth).is_err());
        }
        let mut config = SendRecvConfig::default();
        config.recv.buffer_count = i32::MAX as usize;
        assert!(matches!(
            fabric.connect_stream::<Local>(WAIT, config),
            Err(Error::InvalidArgument(_))
        ));
        config.recv.buffer_count = 8;
        config.send.buffer_size = 0;
        assert!(matches!(
            fabric.connect_stream::<Local>(WAIT, config),
            Err(Error::InvalidArgument(_))
        ));
        config.send.buffer_size = FRAME_SIZE;
        for send in [true, false] {
            let mut large = config;
            let pool = if send {
                &mut large.send
            } else {
                &mut large.recv
            };
            pool.buffer_count = 1_000_000;
            assert!(matches!(
                fabric.connect_stream::<Local>(WAIT, large),
                Err(Error::QueueCapacity { .. })
            ));
        }
        Ok(())
    }

    #[test]
    fn failed_establishment_releases_the_preposted_window() -> Result<()> {
        let listener = tcp(FabricInfo::for_listen(([127, 0, 0, 1], 0).into())?)
            .open()?
            .listen()?;
        let fabric = tcp(FabricInfo::for_connect(listener.local_addr()?)?).open()?;
        // Leave the request unaccepted so the provider times out waiting for FI_CONNECTED.
        let config = SendRecvConfig::default();
        let (ep, connect) = fabric.prepare_connect(
            Duration::from_millis(100),
            libfabric_io_sys::FI_WAIT_UNSPEC,
            crate::endpoint::QueueRequest::Exact(config.queue_depths(Role::Connector)?),
        )?;
        let domain = std::sync::Arc::downgrade(&ep.domain().resources);
        let result = ep.message_stream::<Local>(config, connect);
        assert!(matches!(result, Err(Error::Timeout("fi_eq_sread"))));
        // Every live slot retains the domain, including any pending CQ entries.
        assert!(domain.upgrade().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn message_window_is_charged_before_either_driver_runs() -> Result<()> {
        let mut listener = tcp(FabricInfo::for_listen(([127, 0, 0, 1], 0).into())?)
            .open()?
            .listen()?;
        let addr = listener.local_addr()?;
        let mut config = SendRecvConfig::for_depth(9)?;
        config.send.buffer_size = 3;
        let peer = std::thread::spawn(move || {
            tcp(FabricInfo::for_connect(addr)?)
                .open()?
                .connect_stream::<crate::Shared>(WAIT, config)
        });
        let mut server_config = SendRecvConfig::default();
        server_config.recv.buffer_size = 3;
        let (mut server, accept) = listener.accept_stream::<Local>(WAIT, server_config)?;
        let (mut client, connect) = peer.join().unwrap()?;
        check_preposted(&connect, 10, 21);
        check_preposted(&accept, 1, 10);

        let io = async {
            let bytes: Vec<u8> = (1..=100).collect();
            let n = client
                .write_vectored(&[io::IoSlice::new(&bytes[..1]), io::IoSlice::new(&bytes[1..])])
                .await
                .unwrap();
            assert_eq!(n, 3);
            client.write_all(&bytes[n..]).await.unwrap();
            client.close().await.unwrap();
            let mut reply = Vec::new();
            client.read_to_end(&mut reply).await.unwrap();
            assert_eq!(reply, b"ok");
        };
        let read = async {
            let mut bytes = Vec::new();
            server.read_to_end(&mut bytes).await.unwrap();
            assert_eq!(bytes, (1..=100).collect::<Vec<_>>());
            server.write_all(b"ok").await.unwrap();
            server.close().await.unwrap();
        };
        tokio::time::timeout(WAIT, async {
            let (a, b, (), ()) = tokio::join!(connect.run(), accept.run(), io, read);
            a.and(b)
        })
        .await
        .expect("preposted stream stalled")
    }
}
