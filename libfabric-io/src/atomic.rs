use crate::endpoint::Operation;
use crate::error::check;
use crate::{
    AsyncEndpoint, Endpoint, Error, RemoteAccess, RemoteRegion, Result, Submitted, TrySubmitError,
};
use libfabric_io_sys::*;
use std::ffi::c_void;
use std::time::Duration;

pub(crate) fn supported_protocol(protocol: u32) -> bool {
    match protocol {
        FI_PROTO_SOCK_TCP => true,
        // Earlier verbs implementations use the pointer values as the operands.
        // Check the loaded library, not the headers used to build the bindings.
        FI_PROTO_RDMA_CM_IB_RC => unsafe { fi_version() >= FI_VERSION(2, 2) },
        _ => false,
    }
}

pub(crate) fn validate_endpoint(endpoint: &Endpoint) -> Result<()> {
    if !supported_protocol(endpoint.protocol) {
        return Err(Error::Unsupported("atomic transport or libfabric version"));
    }
    let ep = endpoint.ep()?.ptr();
    unsafe {
        let ops = (*ep).atomic;
        if ops.is_null()
            || (*ops).size < size_of::<fi_ops_atomic>()
            || (*ops).compwrite.is_none()
            || (*ops).compwritevalid.is_none()
            || (*ops).readwrite.is_none()
            || (*ops).readwritevalid.is_none()
        {
            return Err(Error::Unsupported("missing atomic operations"));
        }
        let mut count = 0;
        check(
            "fi_compare_atomicvalid",
            fi_compare_atomicvalid(ep, FI_UINT64, FI_CSWAP, &mut count),
        )?;
        if count == 0 {
            return Err(Error::Unsupported("64-bit compare-and-swap"));
        }
        count = 0;
        check(
            "fi_fetch_atomicvalid",
            fi_fetch_atomicvalid(ep, FI_UINT64, FI_SUM, &mut count),
        )?;
        if count == 0 {
            return Err(Error::Unsupported("64-bit fetch-and-add"));
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct Atomic {
    address: u64,
    key: u64,
    value: u64,
    compare: Option<u64>,
}

impl Atomic {
    fn new(remote: RemoteRegion, offset: usize, value: u64, compare: Option<u64>) -> Result<Self> {
        let address = remote.checked_addr(offset, 8, RemoteAccess::Atomic)?;
        if !address.is_multiple_of(8) {
            return Err(Error::InvalidArgument("unaligned atomic offset"));
        }
        Ok(Self {
            address,
            key: remote.key(),
            value,
            compare,
        })
    }

    // The existing in-flight buffer owns one MR for three disjoint native words:
    // result, input, and comparison. Vec<u8> itself guarantees only byte alignment.
    fn scratch(self) -> Vec<u8> {
        let mut bytes = vec![0u8; 3 * 8 + 7];
        let start = bytes.as_ptr().align_offset(8);
        bytes[start + 8..start + 16].copy_from_slice(&self.value.to_ne_bytes());
        if let Some(compare) = self.compare {
            bytes[start + 16..start + 24].copy_from_slice(&compare.to_ne_bytes());
        }
        bytes
    }

    fn previous(bytes: &[u8]) -> u64 {
        let start = bytes.as_ptr().align_offset(8);
        u64::from_ne_bytes(bytes[start..start + 8].try_into().unwrap())
    }

    /// The scratch allocation and registration must outlive the native request.
    pub(crate) unsafe fn post(
        self,
        ep: *mut fid_ep,
        bytes: &mut [u8],
        desc: *mut c_void,
        context: *mut c_void,
    ) -> Result<()> {
        let start = bytes.as_ptr().align_offset(8);
        let ptr = bytes[start..start + 24].as_mut_ptr();
        unsafe {
            let result = ptr.cast();
            let input = ptr.add(8).cast();
            if self.compare.is_some() {
                check(
                    "fi_compare_atomic",
                    fi_compare_atomic(
                        ep,
                        input,
                        1,
                        desc,
                        ptr.add(16).cast(),
                        desc,
                        result,
                        desc,
                        FI_ADDR_UNSPEC,
                        self.address,
                        self.key,
                        FI_UINT64,
                        FI_CSWAP,
                        context,
                    ) as i32,
                )
            } else {
                check(
                    "fi_fetch_atomic",
                    fi_fetch_atomic(
                        ep,
                        input,
                        1,
                        desc,
                        result,
                        desc,
                        FI_ADDR_UNSPEC,
                        self.address,
                        self.key,
                        FI_UINT64,
                        FI_SUM,
                        context,
                    ) as i32,
                )
            }
        }
    }
}

impl Endpoint {
    /// Replace the native u64 at the byte offset on equality. Return its previous value.
    pub fn compare_and_swap(
        &mut self,
        remote: RemoteRegion,
        offset: usize,
        compare: u64,
        swap: u64,
        timeout: Duration,
    ) -> Result<u64> {
        self.atomic(Atomic::new(remote, offset, swap, Some(compare))?, timeout)
    }

    /// Add modulo 2^64 at the byte offset. Return the previous value.
    pub fn fetch_and_add(
        &mut self,
        remote: RemoteRegion,
        offset: usize,
        add: u64,
        timeout: Duration,
    ) -> Result<u64> {
        self.atomic(Atomic::new(remote, offset, add, None)?, timeout)
    }

    fn atomic(&mut self, op: Atomic, timeout: Duration) -> Result<u64> {
        let (buffer, _) = self.transfer(op.scratch(), Operation::Atomic(op), timeout)?;
        Ok(Atomic::previous(&buffer.into_vec()?))
    }
}

impl<M: crate::Threading> AsyncEndpoint<M> {
    /// Wait for admission and return the value before the conditional swap.
    pub async fn compare_and_swap(
        &self,
        remote: RemoteRegion,
        offset: usize,
        compare: u64,
        swap: u64,
    ) -> Result<u64> {
        self.atomic(Atomic::new(remote, offset, swap, Some(compare))?)
            .await
    }

    /// Wait for admission and return the value before the wrapping addition.
    pub async fn fetch_and_add(
        &self,
        remote: RemoteRegion,
        offset: usize,
        add: u64,
    ) -> Result<u64> {
        self.atomic(Atomic::new(remote, offset, add, None)?).await
    }

    async fn atomic(&self, op: Atomic) -> Result<u64> {
        self.submit(op.scratch(), Operation::Atomic(op), |done| {
            Atomic::previous(&done.buffer)
        })
        .await
    }

    /// Try to post a compare-and-swap at the remote byte offset. The ticket yields the old word.
    pub fn try_compare_and_swap(
        &self,
        remote: RemoteRegion,
        offset: usize,
        compare: u64,
        swap: u64,
    ) -> std::result::Result<Submitted<u64, M>, TrySubmitError<()>> {
        self.try_atomic(Atomic::new(remote, offset, swap, Some(compare))?)
    }

    /// Try to add to the remote word at the byte offset. The ticket yields the value before
    /// addition.
    pub fn try_fetch_and_add(
        &self,
        remote: RemoteRegion,
        offset: usize,
        add: u64,
    ) -> std::result::Result<Submitted<u64, M>, TrySubmitError<()>> {
        self.try_atomic(Atomic::new(remote, offset, add, None)?)
    }

    fn try_atomic(&self, op: Atomic) -> std::result::Result<Submitted<u64, M>, TrySubmitError<()>> {
        self.post(op.scratch(), Operation::Atomic(op), |done| {
            Atomic::previous(&done.buffer)
        })
        .map_err(|error| match error {
            TrySubmitError::WouldBlock(_) => TrySubmitError::WouldBlock(()),
            TrySubmitError::Failed(error) => TrySubmitError::Failed(error),
        })
    }
}
