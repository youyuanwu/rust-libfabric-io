use crate::error::check;
use crate::{Error, Result};
use libfabric_io_sys::*;
use socket2::{SockAddr, SockAddrStorage};
use std::cell::Cell;
use std::ffi::CStr;
use std::mem::ManuallyDrop;
use std::net::SocketAddr;
use std::ptr::{NonNull, null, null_mut};
use std::sync::Arc;

const RMA_CAPS: u64 = (FI_RMA | FI_READ | FI_WRITE | FI_REMOTE_READ | FI_REMOTE_WRITE) as u64;
const ATOMIC_CAPS: u64 = RMA_CAPS | FI_ATOMIC as u64;
const TAGGED_CAPS: u64 = FI_TAGGED as u64;
const RDM_CAPS: u64 = TAGGED_CAPS | FI_SOURCE;
// Alternating single-bit fields allow arbitrary 64-bit ignore masks.
const TAG_FORMAT: u64 = 0xaaaa_aaaa_aaaa_aaaa;
const MR_MODES: u32 = FI_MR_LOCAL | FI_MR_VIRT_ADDR | FI_MR_ALLOCATED | FI_MR_PROV_KEY;

pub(crate) struct Fid<T>(NonNull<T>);

impl<T> Fid<T> {
    /// The opener must return a newly owned libfabric descriptor with a leading `fid`.
    pub(crate) unsafe fn open(
        operation: &'static str,
        open: impl FnOnce(*mut *mut T) -> i32,
    ) -> Result<Self> {
        let mut ptr = null_mut();
        check(operation, open(&mut ptr))?;
        Ok(Self(NonNull::new(ptr).ok_or(Error::Unexpected(operation))?))
    }

    pub(crate) fn ptr(&self) -> *mut T {
        self.0.as_ptr()
    }

    pub(crate) fn fid(&self) -> *mut fid {
        self.ptr().cast()
    }

    pub(crate) fn close(self) -> Result<()> {
        let handle = ManuallyDrop::new(self);
        check("fi_close", unsafe { fi_close(handle.fid()) })
    }
}

impl<T> Drop for Fid<T> {
    fn drop(&mut self) {
        if let Err(error) = check("fi_close", unsafe { fi_close(self.fid()) }) {
            tracing::error!(%error, "failed to release libfabric descriptor");
        }
    }
}

pub(crate) struct Info(pub(crate) NonNull<fi_info>);

impl Drop for Info {
    fn drop(&mut self) {
        unsafe { fi_freeinfo(self.0.as_ptr()) }
    }
}

/// One provider's negotiated endpoint configuration for a socket address.
pub struct FabricInfo {
    pub(crate) raw: Info,
    pub(crate) source: bool,
    extra_caps: u64,
}

impl FabricInfo {
    /// Enumerate local IPv4 interfaces without requesting a specific bind address.
    pub fn local_ipv4() -> Result<Vec<Self>> {
        Self::discover(None, true, 0)
    }

    /// Discover message providers that can listen on the local address.
    pub fn for_listen(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), true, 0)
    }

    /// Discover message providers that can reach the destination address.
    pub fn for_connect(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), false, 0)
    }

    /// Find listener configurations supporting tagged messages at the local address.
    pub fn for_listen_tagged(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), true, TAGGED_CAPS)
    }

    /// Find connections supporting tagged messages to the destination.
    pub fn for_connect_tagged(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), false, TAGGED_CAPS)
    }

    /// Discover reliable datagram endpoints with tagged and untagged messaging.
    pub fn for_rdm(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), true, RDM_CAPS)
    }

    /// Enumerate local IPv4 reliable datagram providers with tagged and untagged messaging.
    pub fn local_ipv4_rdm() -> Result<Vec<Self>> {
        Self::discover(None, true, RDM_CAPS)
    }

    /// Whether this discovery result describes a reliable datagram endpoint.
    pub fn is_rdm(&self) -> bool {
        self.extra_caps == RDM_CAPS
    }

    /// Enumerate local message providers with bidirectional RMA.
    pub fn local_ipv4_rma() -> Result<Vec<Self>> {
        Self::discover(None, true, RMA_CAPS)
    }

    /// Require both message and RMA operations on the listener.
    pub fn for_listen_rma(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), true, RMA_CAPS)
    }

    /// Require both message and RMA operations on the connecting endpoint.
    pub fn for_connect_rma(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), false, RMA_CAPS)
    }

    /// Enumerate local message providers with RMA and native atomics.
    pub fn local_ipv4_atomic() -> Result<Vec<Self>> {
        Self::discover(None, true, ATOMIC_CAPS)
    }

    /// Find listener configurations supporting remote memory access and native atomics.
    pub fn for_listen_atomic(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), true, ATOMIC_CAPS)
    }

    /// Find connections supporting remote memory access and native atomics.
    pub fn for_connect_atomic(addr: SocketAddr) -> Result<Vec<Self>> {
        Self::discover(Some(addr), false, ATOMIC_CAPS)
    }

    fn discover(addr: Option<SocketAddr>, source: bool, extra_caps: u64) -> Result<Vec<Self>> {
        let rdm = extra_caps == RDM_CAPS;
        let tagged = extra_caps & TAGGED_CAPS != 0;
        let mut ep_attr = fi_ep_attr {
            type_: if rdm { FI_EP_RDM } else { FI_EP_MSG },
            mem_tag_format: if tagged { TAG_FORMAT } else { 0 },
            ..Default::default()
        };
        let mut domain_attr = fi_domain_attr {
            // Request maximum parallelism; check the actual result again on
            // FI_CONNREQ, which supplies its own domain attributes.
            threading: FI_THREAD_UNSPEC,
            mr_mode: MR_MODES as i32,
            av_type: if rdm { FI_AV_TABLE } else { FI_AV_UNSPEC },
            ..Default::default()
        };
        let mut tx_attr = fi_tx_attr::default();
        let mut hints = fi_info {
            caps: u64::from(FI_MSG | FI_SEND | FI_RECV) | extra_caps,
            mode: FI_RX_CQ_DATA,
            addr_format: if matches!(addr, Some(SocketAddr::V6(_))) {
                FI_SOCKADDR_IN6
            } else {
                FI_SOCKADDR_IN
            },
            ep_attr: &raw mut ep_attr,
            domain_attr: &raw mut domain_attr,
            // Omitted hints can leave FI_INJECT enabled even for large, registered sends.
            tx_attr: &raw mut tx_attr,
            ..Default::default()
        };
        let address = addr.map(SockAddr::from);
        if let Some(address) = &address {
            let ptr = address.as_ptr().cast_mut().cast();
            if source {
                hints.src_addr = ptr;
                hints.src_addrlen = address.len() as usize;
            } else {
                hints.dest_addr = ptr;
                hints.dest_addrlen = address.len() as usize;
            }
        }
        let mut list = null_mut();
        unsafe {
            check(
                "fi_getinfo",
                fi_getinfo(
                    FI_VERSION(FI_MAJOR_VERSION, FI_MINOR_VERSION),
                    null(),
                    null(),
                    0,
                    &hints,
                    &mut list,
                ),
            )?;
        }
        let mut results = Vec::new();
        let mut remaining = NonNull::new(list).map(Info);
        while let Some(mut raw) = remaining {
            // fi_freeinfo frees the whole tail, so give each selection its own node.
            let next = unsafe { std::mem::replace(&mut raw.0.as_mut().next, null_mut()) };
            remaining = NonNull::new(next).map(Info);
            let info = unsafe { raw.0.as_ref() };
            if info.addr_format != hints.addr_format && info.addr_format != FI_SOCKADDR {
                continue;
            }
            if unsafe {
                info.fabric_attr.is_null()
                    || (*info.fabric_attr).prov_name.is_null()
                    || info.domain_attr.is_null()
                    || (*info.domain_attr).name.is_null()
            } {
                return Err(Error::Unexpected("missing provider or domain name"));
            }
            if info.caps & extra_caps != extra_caps {
                continue;
            }
            let attr = unsafe { info.ep_attr.as_ref() }
                .ok_or(Error::Unexpected("missing endpoint attributes"))?;
            if attr.type_ != ep_attr.type_
                || (tagged && attr.mem_tag_format != TAG_FORMAT)
                || (extra_caps == ATOMIC_CAPS && !crate::atomic::supported_protocol(attr.protocol))
            {
                continue;
            }
            let selection = Self {
                raw,
                source,
                extra_caps,
            };
            // Some providers substitute a device address for a loopback request.
            if let Some(requested) = addr
                && selection.address()? != requested
            {
                continue;
            }
            results.push(selection);
        }
        Ok(results)
    }

    /// The provider's local bind address or remote connection address.
    pub fn address(&self) -> Result<SocketAddr> {
        let info = unsafe { self.raw.0.as_ref() };
        let (ptr, len) = if self.source {
            (info.src_addr, info.src_addrlen)
        } else {
            (info.dest_addr, info.dest_addrlen)
        };
        let mut storage = SockAddrStorage::zeroed();
        if ptr.is_null() || len > size_of_val(&storage) {
            return Err(Error::Unexpected("invalid endpoint address"));
        }
        unsafe {
            std::ptr::copy_nonoverlapping(ptr.cast::<u8>(), (&raw mut storage).cast(), len);
            SockAddr::new(storage, len as _)
                .as_socket()
                .ok_or(Error::Unexpected("non-IP endpoint address"))
        }
    }

    /// Return the provider name, including any utility provider layers.
    pub fn provider_name(&self) -> &CStr {
        unsafe { CStr::from_ptr((*(*self.raw.0.as_ptr()).fabric_attr).prov_name) }
    }

    /// Return the provider's resource domain name.
    pub fn domain_name(&self) -> &CStr {
        unsafe { CStr::from_ptr((*(*self.raw.0.as_ptr()).domain_attr).name) }
    }

    /// Open the selected fabric and retain its discovery information.
    pub fn open(self) -> Result<Fabric> {
        let raw = unsafe {
            Fid::open("fi_fabric", |out| {
                fi_fabric((*self.raw.0.as_ptr()).fabric_attr, out, null_mut())
            })?
        };
        // Endpoints may outlive their listener on other threads. The descriptor
        // itself stays private; only checked async state can cross threads.
        #[allow(clippy::arc_with_non_send_sync)]
        let raw = Arc::new(raw);
        Ok(Fabric { raw, info: self })
    }
}

/// A fabric with its selected address and provider.
pub struct Fabric {
    pub(crate) raw: Arc<Fid<fid_fabric>>,
    pub(crate) info: FabricInfo,
}

impl Fabric {
    /// Return the discovery result used to open this fabric.
    pub fn info(&self) -> &FabricInfo {
        &self.info
    }

    /// Open a resource domain using this fabric's selected attributes.
    pub fn open_domain(&self) -> Result<Domain> {
        self.domain_for(&self.info.raw)
    }

    pub(crate) fn domain_for(&self, info: &Info) -> Result<Domain> {
        unsafe {
            let ptr = info.0.as_ptr();
            let attr = (*ptr)
                .domain_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing domain attributes"))?;
            let mr_mode = attr.mr_mode as u32;
            let thread_safe = attr.threading == FI_THREAD_SAFE;
            let mode = (*ptr).mode
                | (*ptr).rx_attr.as_ref().map_or(0, |rx| rx.mode)
                | (*ptr).tx_attr.as_ref().map_or(0, |tx| tx.mode);
            let cq_data_size = attr.cq_data_size.min(size_of::<u64>());
            if mode & !(FI_RX_CQ_DATA | FI_LOCAL_MR) != 0 || mr_mode & FI_MR_ENDPOINT != 0 {
                return Err(Error::Unsupported("endpoint mode or endpoint-bound memory"));
            }
            let requested = self.info.extra_caps;
            let ep = (*ptr)
                .ep_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing endpoint attributes"))?;
            if self.info.is_rdm() != (ep.type_ == FI_EP_RDM)
                || (requested & TAGGED_CAPS != 0 && ep.mem_tag_format != TAG_FORMAT)
            {
                return Err(Error::Unsupported("endpoint type or tag format"));
            }
            if requested != 0 && ((*ptr).caps & requested != requested || mr_mode & !MR_MODES != 0)
            {
                return Err(Error::Unsupported(
                    "requested capabilities or registration mode",
                ));
            }
            let raw = Fid::open("fi_domain", |out| {
                fi_domain(self.raw.ptr(), ptr, out, null_mut())
            })?;
            // Completed stream slots can outlive the endpoint (unread data).
            #[allow(clippy::arc_with_non_send_sync)]
            let resources = Arc::new(DomainResources {
                raw,
                _fabric: Arc::clone(&self.raw),
            });
            Ok(Domain {
                resources,
                thread_safe,
                local_mr: mr_mode & FI_MR_LOCAL != 0 || mode & FI_LOCAL_MR != 0,
                cq_data_size,
                rx_cq_data: mode & FI_RX_CQ_DATA != 0,
                extra_caps: requested,
                mr_mode,
                next_key: Cell::new(1),
            })
        }
    }
}

pub(crate) struct DomainResources {
    pub(crate) raw: Fid<fid_domain>,
    _fabric: Arc<Fid<fid_fabric>>,
}

/// A resource domain that retains its fabric until closed.
pub struct Domain {
    pub(crate) resources: Arc<DomainResources>,
    thread_safe: bool,
    local_mr: bool,
    cq_data_size: usize,
    rx_cq_data: bool,
    extra_caps: u64,
    mr_mode: u32,
    next_key: Cell<u64>,
}

impl Domain {
    /// Whether this domain allows shared async endpoints and streams.
    pub fn supports_shared(&self) -> bool {
        self.thread_safe
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn fabric(&self) -> &Fid<fid_fabric> {
        &self.resources._fabric
    }

    /// Whether the provider requires local buffers to be registered before use.
    pub fn requires_local_registration(&self) -> bool {
        self.local_mr
    }

    /// Whether discovery negotiated remote memory access.
    pub fn supports_rma(&self) -> bool {
        self.extra_caps & u64::from(FI_RMA) != 0
    }

    /// Whether discovery negotiated tagged message operations.
    pub fn supports_tagged(&self) -> bool {
        self.extra_caps & TAGGED_CAPS != 0
    }

    /// Whether `FI_ATOMIC` was negotiated. Each endpoint also checks CAS and FAA.
    pub fn supports_atomics(&self) -> bool {
        self.extra_caps & u64::from(FI_ATOMIC) != 0
    }

    /// Number of host-order bytes available for remote CQ data, or zero if unsupported.
    pub fn cq_data_size(&self) -> usize {
        self.cq_data_size
    }

    /// Whether an incoming WRITE with CQ data consumes a posted receive.
    pub fn write_data_requires_recv(&self) -> bool {
        self.rx_cq_data
    }

    pub(crate) fn check_data(&self, value: u64) -> Result<()> {
        if self.cq_data_size == 0 {
            return Err(Error::Unsupported("remote CQ data"));
        }
        if self.cq_data_size < 8 && value >> (8 * self.cq_data_size) != 0 {
            return Err(Error::InvalidArgument("CQ data exceeds negotiated width"));
        }
        Ok(())
    }

    pub(crate) fn virtual_addresses(&self) -> bool {
        self.mr_mode & FI_MR_VIRT_ADDR != 0
    }

    pub(crate) fn registration_key(&self) -> Result<u64> {
        if self.mr_mode & FI_MR_PROV_KEY != 0 {
            return Ok(0);
        }
        // Local transfers and long-lived exports share the same domain key space.
        let key = self.next_key.get();
        self.next_key.set(
            key.checked_add(1)
                .ok_or(Error::Unexpected("MR key space exhausted"))?,
        );
        Ok(key)
    }
}
