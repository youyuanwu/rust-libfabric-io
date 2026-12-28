use crate::endpoint::Buffer;
use crate::{Endpoint, Error, Result};
use libfabric_io_sys::*;
use std::io;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

/// Permissions granted to the other endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteAccess {
    Read,
    Write,
    ReadWrite,
    /// Dedicated native-endian u64 words for compare-and-swap and fetch-and-add.
    Atomic,
}

impl RemoteAccess {
    fn flags(self) -> u32 {
        match self {
            Self::Read => FI_REMOTE_READ,
            Self::Write => FI_REMOTE_WRITE,
            Self::ReadWrite | Self::Atomic => FI_REMOTE_READ | FI_REMOTE_WRITE,
        }
    }
}

/// Peer metadata, not a local pointer or a lifetime guarantee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteRegion {
    address: u64,
    key: u64,
    capacity: usize,
    access: RemoteAccess,
}

impl RemoteRegion {
    pub fn new(address: u64, key: u64, capacity: usize, access: RemoteAccess) -> Result<Self> {
        if capacity == 0 || address.checked_add(capacity as u64).is_none() {
            return Err(Error::InvalidArgument("invalid remote address range"));
        }
        if key == FI_KEY_NOTAVAIL {
            return Err(Error::InvalidArgument("unavailable remote key"));
        }
        if access == RemoteAccess::Atomic
            && (!address.is_multiple_of(8) || !capacity.is_multiple_of(8))
        {
            return Err(Error::InvalidArgument(
                "atomic region must contain aligned 64-bit words",
            ));
        }
        Ok(Self {
            address,
            key,
            capacity,
            access,
        })
    }

    pub fn address(self) -> u64 {
        self.address
    }
    pub fn key(self) -> u64 {
        self.key
    }
    pub fn capacity(self) -> usize {
        self.capacity
    }
    pub fn access(self) -> RemoteAccess {
        self.access
    }

    /// Big-endian address, key and byte capacity, then the access tag.
    pub fn to_bytes(self) -> [u8; 25] {
        let mut bytes = [0; 25];
        bytes[..8].copy_from_slice(&self.address.to_be_bytes());
        bytes[8..16].copy_from_slice(&self.key.to_be_bytes());
        bytes[16..24].copy_from_slice(&(self.capacity as u64).to_be_bytes());
        bytes[24] = match self.access {
            RemoteAccess::Read => 1,
            RemoteAccess::Write => 2,
            RemoteAccess::ReadWrite => 3,
            RemoteAccess::Atomic => 4,
        };
        bytes
    }

    pub fn from_bytes(bytes: [u8; 25]) -> Result<Self> {
        let access = match bytes[24] {
            1 => RemoteAccess::Read,
            2 => RemoteAccess::Write,
            3 => RemoteAccess::ReadWrite,
            4 => RemoteAccess::Atomic,
            _ => return Err(Error::InvalidArgument("invalid remote permissions")),
        };
        let capacity = u64::from_be_bytes(bytes[16..24].try_into().unwrap());
        Self::new(
            u64::from_be_bytes(bytes[..8].try_into().unwrap()),
            u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
            capacity
                .try_into()
                .map_err(|_| Error::InvalidArgument("remote region too large"))?,
            access,
        )
    }

    pub(crate) fn checked_addr(
        self,
        offset: usize,
        len: usize,
        access: RemoteAccess,
    ) -> Result<u64> {
        let permitted = self.access == access
            || (self.access == RemoteAccess::ReadWrite
                && matches!(access, RemoteAccess::Read | RemoteAccess::Write));
        if !permitted {
            return Err(Error::InvalidArgument("remote access not permitted"));
        }
        if len == 0 || offset > self.capacity || len > self.capacity - offset {
            return Err(Error::InvalidArgument("invalid remote transfer range"));
        }
        Ok(self.address + offset as u64)
    }
}

enum Reclaim {
    Published,
    Ready(Vec<u8>),
    Closed,
}

/// Dropping this receipt does not revoke the grant. The endpoint owns the MR.
pub struct ExportedRegion {
    descriptor: RemoteRegion,
    state: Arc<Mutex<Reclaim>>,
}

impl ExportedRegion {
    pub fn descriptor(&self) -> RemoteRegion {
        self.descriptor
    }

    /// Recover the allocation once, only after local endpoint close and MR deregistration.
    pub fn try_reclaim(&mut self) -> Result<Vec<u8>> {
        let mut state = self.state.lock().expect("export state poisoned");
        match &mut *state {
            Reclaim::Published => Err(Error::StillPublished),
            Reclaim::Ready(bytes) => {
                let bytes = std::mem::take(bytes);
                *state = Reclaim::Closed;
                Ok(bytes)
            }
            Reclaim::Closed => Err(Error::Closed),
        }
    }
}

/// Copy-only receipt. The endpoint holds the Vec until successful retirement
/// transfers it to this receipt. Neither owner can reallocate or reclaim it
/// during a copy, and failed retirement retains the allocation indefinitely.
pub(crate) struct RingMemory {
    grant: ExportedRegion,
    base: *const u8,
    protocol: u32,
}

// SAFETY: the private receipt never reclaims the Vec. Retirement moves its
// ownership into the receipt's Arc without touching or freeing its bytes.
// The only local access is checked copy-out, even after endpoint close.
unsafe impl Send for RingMemory {}
unsafe impl Sync for RingMemory {}

impl RingMemory {
    pub(crate) fn publish(ep: &mut Endpoint, size: usize) -> Result<Self> {
        if !cfg!(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )) {
            return Err(Error::Unsupported("live RMA ring storage on this platform"));
        }
        let mut bytes = vec![0; size];
        let base = bytes.as_mut_ptr();
        let grant = ep.export(bytes, RemoteAccess::Write)?;
        Ok(Self {
            grant,
            base,
            protocol: ep.protocol,
        })
    }

    pub(crate) fn descriptor(&self) -> RemoteRegion {
        self.grant.descriptor()
    }

    pub(crate) fn copy_into(&self, offset: usize, dst: &mut [u8]) -> io::Result<()> {
        let capacity = self.descriptor().capacity();
        if offset > capacity || dst.len() > capacity - offset {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // SAFETY: the private receipt pins initialized storage, disjoint from
        // dst. No reference to the externally writable bytes is ever formed.
        let mut src = unsafe { self.base.add(offset) };
        #[cfg(target_os = "linux")]
        if self.protocol == FI_PROTO_SOCK_TCP {
            // A software provider may write on a progress thread. Volatile
            // loads cannot synchronize with it. Ask Linux to copy instead.
            let local = libc::iovec {
                iov_base: dst.as_mut_ptr().cast(),
                iov_len: dst.len(),
            };
            let remote = libc::iovec {
                iov_base: src.cast_mut().cast(),
                iov_len: dst.len(),
            };
            let n = unsafe { libc::process_vm_readv(libc::getpid(), &local, 1, &remote, 1, 0) };
            if n < 0 {
                return Err(io::Error::last_os_error());
            }
            if n as usize != dst.len() {
                return Err(io::Error::other("short ring memory copy"));
            }
            return Ok(());
        }
        if self.protocol != FI_PROTO_RDMA_CM_IB_RC {
            return Err(io::ErrorKind::Unsupported.into());
        }
        // RC assumes coherent device/kernel writes. The checked loads have
        // byte alignment and may observe torn bytes, never an invalid value.
        let (blocks, tail) = dst.as_chunks_mut::<16>();
        unsafe {
            for block in blocks {
                *block = src.cast::<[u8; 16]>().read_volatile();
                src = src.add(16);
            }
            for byte in tail {
                *byte = src.read_volatile();
                src = src.add(1);
            }
        }
        Ok(())
    }
}

/// Three independently updated, native-endian words. Only external RC reads
/// are allowed; a userspace provider could race the stores with a memcpy.
pub(crate) struct RingControl {
    grant: ExportedRegion,
    base: *mut u32,
}

// SAFETY: same lifetime hold as RingMemory. Only aligned atomic stores access
// the words locally, and the remote grant is read-only.
unsafe impl Send for RingControl {}
unsafe impl Sync for RingControl {}

impl RingControl {
    pub(crate) const HEAD_WORD: usize = 0;
    pub(crate) const REPOST_WORD: usize = 1;
    const READY_WORD: usize = 2;
    pub(crate) const READY_OFFSET: usize = Self::READY_WORD * size_of::<u32>();
    pub(crate) const SIZE: usize = Self::READY_OFFSET + size_of::<u32>();
    pub(crate) const READY: u32 = u32::MAX;

    pub(crate) fn publish(ep: &mut Endpoint) -> Result<Self> {
        if ep.protocol != FI_PROTO_RDMA_CM_IB_RC || !ep.domain().virtual_addresses() {
            return Err(Error::Unsupported(
                "live control words require RDMA CM InfiniBand RC",
            ));
        }
        let mut bytes = vec![0u8; Self::SIZE];
        let base = bytes.as_mut_ptr().cast::<u32>();
        if !base.cast::<AtomicU32>().is_aligned() {
            return Err(Error::Unsupported("unaligned control words"));
        }
        let grant = ep.export(bytes, RemoteAccess::Read)?;
        Ok(Self { grant, base })
    }

    pub(crate) fn descriptor(&self) -> RemoteRegion {
        self.grant.descriptor()
    }

    pub(crate) fn publish_head(&self, head: u32) {
        self.store(Self::HEAD_WORD, head);
    }

    pub(crate) fn publish_reposts(&self, count: u32) {
        self.store(Self::REPOST_WORD, count);
    }

    pub(crate) fn ready(&self) {
        self.store(Self::READY_WORD, Self::READY);
    }

    fn store(&self, index: usize, value: u32) {
        assert!(index <= Self::READY_WORD);
        // SAFETY: as for RingMemory, the private grant pins the allocation
        // even after retirement. No local non-atomic access overlaps a store.
        unsafe { AtomicU32::from_ptr(self.base.add(index)) }.store(value, Ordering::Release);
    }
}

pub(crate) struct Export {
    buffer: Buffer,
    state: Arc<Mutex<Reclaim>>,
}

impl Export {
    pub(crate) fn retire(self, endpoint_closed: bool) -> Result<()> {
        let mut state = self.state.lock().expect("export state poisoned");
        *state = Reclaim::Closed;
        if endpoint_closed {
            *state = Reclaim::Ready(self.buffer.into_vec()?);
        } else {
            // Inbound accesses may still be active. Keep the registration and allocation.
            std::mem::forget(self.buffer);
        }
        Ok(())
    }
}

impl Endpoint {
    /// Register initialized bytes exclusively for the peer of this connection.
    /// The application is responsible for communicating the descriptor.
    pub fn export(&mut self, data: Vec<u8>, access: RemoteAccess) -> Result<ExportedRegion> {
        self.ep()?;
        if !self.domain().supports_rma() {
            return Err(Error::Unsupported("RMA not negotiated"));
        }
        if !matches!(self.protocol, FI_PROTO_SOCK_TCP | FI_PROTO_RDMA_CM_IB_RC) {
            return Err(Error::Unsupported(
                "remote registration retirement for this transport",
            ));
        }
        if data.is_empty() {
            return Err(Error::InvalidArgument("empty export"));
        }
        if access == RemoteAccess::Atomic {
            if !self.domain().supports_atomics() {
                return Err(Error::Unsupported("atomics not negotiated"));
            }
            if !data.as_ptr().addr().is_multiple_of(8) || !data.len().is_multiple_of(8) {
                return Err(Error::InvalidArgument(
                    "atomic storage must contain aligned 64-bit words",
                ));
            }
        }
        let address = if self.domain().virtual_addresses() {
            data.as_ptr().addr() as u64
        } else {
            0
        };
        let capacity = data.len();
        let buffer = Buffer::new(self.domain(), data, access.flags())?;
        let descriptor = RemoteRegion::new(address, buffer.key()?, capacity, access)?;
        let state = Arc::new(Mutex::new(Reclaim::Published));
        self.exports.push(Export {
            buffer,
            state: state.clone(),
        });
        Ok(ExportedRegion { descriptor, state })
    }
}
