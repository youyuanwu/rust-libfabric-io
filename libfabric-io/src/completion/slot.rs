//! Private stream operations are posted and collected by the same protocol
//! task. Keep the registration and completion together across reposts.

use super::{AsyncEndpoint, Payload, TrySubmitError};
use crate::endpoint::{Buffer, Operation};
use crate::fabric::DomainResources;
use crate::threading::Access;
use crate::{Domain, Error, ReceiveInfo, Result, Shared, Threading};
use libfabric_io_sys::*;
use std::future::poll_fn;
use std::io::IoSlice;
use std::marker::PhantomData;
use std::sync::Arc;
use std::task::Poll;

pub(crate) struct Slot<M: Threading> {
    inner: M::Ptr<M::Lock<Storage<M>>>,
    len: usize,
}

struct Storage<M> {
    buffer: Buffer,
    // Drop the MR before releasing its domain, even after stream shutdown.
    domain: Arc<DomainResources>,
    direction: u32,
    status: Status,
    mode: PhantomData<M>,
}

// SAFETY: only constructed for a checked AsyncEndpoint<Shared>. The mutex
// excludes local access while posting and Posted excludes it until CQ/close.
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
}

impl<M: Threading> Slot<M> {
    fn new(domain: &Domain, len: usize, direction: u32) -> Result<Self> {
        let storage = Storage {
            buffer: Buffer::new(domain, vec![0; len], direction)?,
            domain: domain.resources.clone(),
            direction,
            status: Status::Idle,
            mode: PhantomData,
        };
        Ok(Self {
            inner: M::Ptr::from(M::Lock::from(storage)),
            len,
        })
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
        storage.buffer.gather(slices, len);
        self.len = len;
    }

    pub(crate) fn copy_into(&self, offset: usize, dst: &mut [u8]) {
        let storage = self.inner.access();
        assert!(matches!(storage.status, Status::Idle));
        dst.copy_from_slice(&storage.buffer.bytes()[..self.len][offset..offset + dst.len()]);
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

    pub(super) fn submit(
        &mut self,
        post: impl FnOnce(&mut Buffer, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        let mut storage = self.inner.access();
        let len = (storage.direction != FI_RECV).then_some(self.len);
        post(&mut storage.buffer, len)?;
        storage.status = Status::Posted;
        Ok(())
    }

    pub(super) fn complete(self, result: Result<(ReceiveInfo, usize)>) {
        let mut storage = self.inner.access();
        storage.status = Status::Ready(result.and_then(|(info, bytes)| {
            if storage.direction == FI_RECV && info.len > storage.buffer.bytes().len() {
                return Err(Error::Unexpected("oversized stream receive"));
            }
            Ok((info, bytes))
        }));
    }

    pub(super) fn retire(&self, closed: bool) {
        let mut storage = self.inner.access();
        if !closed {
            storage.buffer.retain_storage();
        }
        storage.status = Status::Ready(Err(Error::Closed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CqData, FabricInfo, Local};
    use futures_util::FutureExt;

    #[test]
    fn reordered_write_completions_stay_with_their_posted_receives() -> Result<()> {
        let domain = FabricInfo::for_listen_rma(([127, 0, 0, 1], 0).into())?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .expect("TCP loopback")
            .open()?
            .open_domain()?;
        let post = |len| -> Result<_> {
            let slot = Slot::<Local>::new(&domain, len, FI_RECV)?;
            let mut pending = slot.pending(&domain, FI_RECV)?;
            pending.submit(|_, _| Ok(()))?;
            Ok((slot, pending))
        };
        let notification = |word| ReceiveInfo {
            len: 0,
            cq_data: Some(CqData::Write(word)),
            tag: None,
            source: None,
        };
        // Credit-ring posts empty receives; read-ring reserves one byte for FIN.
        for len in [0, 1] {
            let (mut first, a) = post(len)?;
            let (mut second, b) = post(len)?;
            b.complete(Ok((notification(2), 2)));
            assert!(first.wait().now_or_never().is_none());
            a.complete(Ok((notification(1), 1)));
            assert_eq!(first.wait().now_or_never().unwrap()?, (notification(1), 1));
            assert_eq!(second.wait().now_or_never().unwrap()?, (notification(2), 2));
        }
        Ok(())
    }
}
