//! Private stream operations are posted and collected by the same protocol
//! task. Keep the registration and completion together across reposts.

use super::{AsyncEndpoint, Payload, TrySubmitError};
use crate::endpoint::{Buffer, Operation};
use crate::fabric::DomainResources;
use crate::threading::Access;
use crate::{Domain, Error, ReceiveInfo, Result, Shared, Threading};
use libfabric_io_sys::*;
use std::collections::VecDeque;
use std::ffi::c_void;
use std::future::poll_fn;
use std::io::IoSlice;
use std::sync::Arc;
use std::task::Poll;

pub(crate) struct Slot<M: Threading> {
    inner: M::Ptr<M::Lock<Storage<M>>>,
    len: usize,
}

struct Storage<M: Threading> {
    buffer: SlotBuffer<M>,
    // Drop the MR before releasing its domain, even after stream shutdown.
    domain: Arc<DomainResources>,
    direction: u32,
    status: Status,
}

enum SlotBuffer<M: Threading> {
    Dedicated(Buffer),
    // Every posted receive owns a different byte. Never borrow the entire
    // allocation while any other slot may still be receiving DMA.
    Notification { pool: M::Ptr<Buffer>, byte: *mut u8 },
}

// SAFETY: only constructed for a checked AsyncEndpoint<Shared>. The mutex
// excludes local access while posting and Posted excludes it until CQ/close.
// Shared pool handles only access the immutable MR and disjoint slot bytes.
unsafe impl Send for Storage<Shared> {}

enum Status {
    Idle,
    Posted,
    Ready(Result<(ReceiveInfo, usize)>),
}

impl<M: Threading> AsyncEndpoint<M> {
    pub(crate) fn slot(&self, len: usize, direction: u32) -> Result<Slot<M>> {
        let guard = self.0.state.access();
        let domain = guard.as_ref().ok_or(Error::Closed)?.endpoint.domain();
        Slot::new(domain, len, direction)
    }

    pub(crate) fn notification_slots(&self, count: usize) -> Result<VecDeque<Slot<M>>> {
        let guard = self.0.state.access();
        let domain = guard.as_ref().ok_or(Error::Closed)?.endpoint.domain();
        Slot::notifications(domain, count)
    }
}

impl<M: Threading> Slot<M> {
    fn new(domain: &Domain, len: usize, direction: u32) -> Result<Self> {
        let buffer = Buffer::new(domain, vec![0; len], direction)?;
        Ok(Self::from_buffer(
            domain,
            SlotBuffer::Dedicated(buffer),
            len,
            direction,
        ))
    }

    fn notifications(domain: &Domain, count: usize) -> Result<VecDeque<Self>> {
        let mut buffer = Buffer::new(domain, vec![0; count], FI_RECV)?;
        let base = buffer.as_mut_ptr();
        let pool = M::Ptr::from(buffer);
        Ok((0..count)
            .map(|index| {
                let buffer = SlotBuffer::Notification {
                    pool: pool.clone(),
                    byte: base.wrapping_add(index),
                };
                Self::from_buffer(domain, buffer, 1, FI_RECV)
            })
            .collect())
    }

    fn from_buffer(domain: &Domain, buffer: SlotBuffer<M>, len: usize, direction: u32) -> Self {
        let storage = Storage {
            buffer,
            domain: domain.resources.clone(),
            direction,
            status: Status::Idle,
        };
        Self {
            inner: M::Ptr::from(M::Lock::from(storage)),
            len,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn clear(&mut self) {
        self.len = 0;
    }

    pub(crate) fn gather(&mut self, slices: &[IoSlice<'_>], len: usize) {
        let mut storage = self.inner.access();
        assert!(matches!(storage.status, Status::Idle));
        let SlotBuffer::Dedicated(buffer) = &mut storage.buffer else {
            unreachable!("notification slots are receive-only");
        };
        buffer.gather(slices, len);
        self.len = len;
    }

    pub(crate) fn copy_into(&self, offset: usize, dst: &mut [u8]) {
        let storage = self.inner.access();
        assert!(matches!(storage.status, Status::Idle));
        match &storage.buffer {
            SlotBuffer::Dedicated(buffer) => {
                dst.copy_from_slice(&buffer.bytes()[..self.len][offset..offset + dst.len()]);
            }
            SlotBuffer::Notification { byte, .. } => {
                assert_eq!((self.len, offset, dst.len()), (1, 0, 1));
                // SAFETY: this slot's completed FIN byte is pinned by pool,
                // and cannot be reposted while storage is locked.
                dst[0] = unsafe { byte.read() };
            }
        }
    }

    pub(crate) fn prepost_recv(&mut self, ep: &AsyncEndpoint<M>) -> Result<()> {
        // There is no CQ driver to wait on before connection establishment.
        match ep.post_payload(Payload::Slot(self), Operation::Recv) {
            Ok(_) => Ok(()),
            Err(TrySubmitError::WouldBlock(_)) => {
                Err(Error::fabric("fi_recv", FI_EAGAIN as i32, 0))
            }
            Err(TrySubmitError::Failed(error)) => Err(error),
        }
    }

    pub(crate) fn post_or_retry(
        &mut self,
        ep: &AsyncEndpoint<M>,
        op: Operation,
        cx: &std::task::Context<'_>,
    ) -> Result<bool> {
        match ep.post_payload(Payload::Slot(self), op) {
            Ok(_) => Ok(true),
            Err(TrySubmitError::WouldBlock(_)) => {
                cx.waker().wake_by_ref();
                Ok(false)
            }
            Err(TrySubmitError::Failed(error)) => Err(error),
        }
    }

    pub(crate) async fn post(&mut self, ep: &AsyncEndpoint<M>, op: Operation) -> Result<()> {
        poll_fn(|cx| {
            if self.post_or_retry(ep, op, cx)? {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await
    }

    // Only polled inside StreamDriver, immediately after the CQ driver in
    // the same task. No per-operation channel or second waker is needed.
    pub(crate) fn poll(&mut self) -> Poll<Result<(ReceiveInfo, usize)>> {
        let mut storage = self.inner.access();
        match storage.status {
            Status::Posted => Poll::Pending,
            Status::Idle => panic!("unposted stream slot"),
            Status::Ready(_) => {
                let Status::Ready(done) = std::mem::replace(&mut storage.status, Status::Idle)
                else {
                    unreachable!()
                };
                if storage.direction == FI_RECV
                    && let Ok((info, _)) = &done
                {
                    self.len = info.len;
                }
                Poll::Ready(done)
            }
        }
    }

    pub(crate) async fn wait(&mut self) -> Result<(ReceiveInfo, usize)> {
        poll_fn(|_| self.poll()).await
    }

    pub(super) fn pending(&self, domain: &Domain, direction: u32) -> Result<Self> {
        let storage = self.inner.access();
        if !Arc::ptr_eq(&storage.domain, &domain.resources)
            || storage.direction != direction
            || !matches!(storage.status, Status::Idle)
        {
            return Err(Error::Unexpected("invalid stream slot submission"));
        }
        Ok(Self {
            inner: self.inner.clone(),
            len: self.len,
        })
    }

    /// The endpoint and pending entry must stay live until completion or retirement.
    pub(super) unsafe fn submit(
        &mut self,
        ep: *mut fid_ep,
        op: Operation,
        dest: fi_addr_t,
        context: *mut c_void,
    ) -> Result<()> {
        let mut storage = self.inner.access();
        let len = (storage.direction != FI_RECV).then_some(self.len);
        match &mut storage.buffer {
            SlotBuffer::Dedicated(buffer) => unsafe { buffer.post(ep, op, dest, context, len)? },
            SlotBuffer::Notification { pool, byte } => {
                assert!(matches!(op, Operation::Recv));
                // SAFETY: the pending registry holds this slot and its pool
                // through completion or successful endpoint retirement.
                crate::error::check("fi_recv", unsafe {
                    fi_recv(
                        ep,
                        byte.cast(),
                        1,
                        pool.descriptor(),
                        FI_ADDR_UNSPEC,
                        context,
                    ) as i32
                })?;
            }
        }
        storage.status = Status::Posted;
        Ok(())
    }

    pub(super) fn complete(self, result: Result<(ReceiveInfo, usize)>) {
        let mut storage = self.inner.access();
        storage.status = Status::Ready(result.and_then(|(info, bytes)| {
            let capacity = match &storage.buffer {
                SlotBuffer::Dedicated(buffer) => buffer.bytes().len(),
                SlotBuffer::Notification { .. } => 1,
            };
            if storage.direction == FI_RECV && info.len > capacity {
                return Err(Error::Unexpected("oversized stream receive"));
            }
            Ok((info, bytes))
        }));
    }

    pub(super) fn retire(&self, closed: bool) {
        let mut storage = self.inner.access();
        if !closed {
            std::mem::forget(self.inner.clone());
        }
        storage.status = Status::Ready(Err(Error::Closed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CqData, FabricInfo, Local};
    use futures_util::FutureExt;

    #[tokio::test]
    async fn pooled_receives_keep_distinct_bytes_across_repost_and_retirement() -> Result<()> {
        use std::time::Duration;
        const WAIT: Duration = Duration::from_secs(5);
        let mut listener = FabricInfo::for_listen(([127, 0, 0, 1], 0).into())?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .expect("TCP loopback")
            .open()?
            .listen()?;
        let addr = listener.local_addr()?;
        let peer = std::thread::spawn(move || -> Result<()> {
            let mut ep = FabricInfo::for_connect(addr)?
                .into_iter()
                .find(|info| info.provider_name() == c"tcp")
                .expect("TCP loopback")
                .open()?
                .connect(WAIT)?;
            for byte in 1..=3 {
                ep.send(&[byte], WAIT)?;
            }
            let mut ack = [0];
            ep.recv(&mut ack, WAIT)?;
            Ok(())
        });
        let (ep, driver) = listener.accept(WAIT)?.into_shared(2)?;
        let mut slots = ep.notification_slots(2)?;
        let mut first = slots.pop_front().unwrap();
        let mut second = slots.pop_front().unwrap();
        let work = async move {
            first.post(&ep, Operation::Recv).await?;
            second.post(&ep, Operation::Recv).await?;
            first.wait().await?;
            let mut byte = [0];
            first.copy_into(0, &mut byte);
            assert_eq!(byte, [1]);
            first.post(&ep, Operation::Recv).await?;
            first.wait().await?;
            first.copy_into(0, &mut byte);
            assert_eq!(byte, [3]);
            second.wait().await?;
            ep.send(vec![0]).await?;
            Result::Ok(second)
        };
        // Like StreamDriver, poll the protocol immediately after CQ dispatch.
        let (_, second) =
            tokio::time::timeout(WAIT, futures_util::future::try_join(driver.run(), work))
                .await
                .expect("pooled receive stalled")?;
        peer.join().unwrap()?;
        let mut byte = [0];
        second.copy_into(0, &mut byte);
        assert_eq!(byte, [2]);
        Ok(())
    }

    #[test]
    fn reordered_write_completions_stay_with_their_posted_receives() -> Result<()> {
        let domain = FabricInfo::for_listen_rma(([127, 0, 0, 1], 0).into())?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .expect("TCP loopback")
            .open()?
            .open_domain()?;
        let notification = |word| ReceiveInfo {
            len: 0,
            cq_data: Some(CqData::Write(word)),
            tag: None,
            source: None,
        };
        // Credit-ring posts empty receives; read-ring reserves one byte for FIN.
        let empty = || Slot::<Local>::new(&domain, 0, FI_RECV);
        for mut slots in [
            VecDeque::from([empty()?, empty()?]),
            Slot::notifications(&domain, 2)?,
        ] {
            let mut first = slots.pop_front().unwrap();
            let mut second = slots.pop_front().unwrap();
            let a = first.pending(&domain, FI_RECV)?;
            let b = second.pending(&domain, FI_RECV)?;
            a.inner.access().status = Status::Posted;
            b.inner.access().status = Status::Posted;
            b.complete(Ok((notification(2), 2)));
            assert!(first.wait().now_or_never().is_none());
            a.complete(Ok((notification(1), 1)));
            assert_eq!(first.wait().now_or_never().unwrap()?, (notification(1), 1));
            assert_eq!(second.wait().now_or_never().unwrap()?, (notification(2), 2));
        }
        Ok(())
    }
}
