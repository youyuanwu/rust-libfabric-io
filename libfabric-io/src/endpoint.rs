use crate::error::{check, milliseconds};
use crate::fabric::{Fid, Info};
use crate::queue::{CqData, ReceiveInfo, WriteQueue, receive_info};
use crate::rdm::AddressVector;
use crate::rma::Export;
use crate::stream::{FRAME_SIZE, Role};
use crate::{Domain, Error, Fabric, RemoteAccess, RemoteRegion, Result};
use libfabric_io_sys::*;
use socket2::{SockAddr, SockAddrStorage};
use std::ffi::c_void;
use std::net::SocketAddr;
use std::ptr::{NonNull, null, null_mut};
use std::time::{Duration, Instant};

/// A passive message endpoint. Each accepted connection owns separate queues.
pub struct Listener {
    pep: Fid<fid_pep>,
    events: Fid<fid_eq>,
    fabric: Fabric,
}

/// Per-endpoint operation limits, including protocol headroom.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueDepths {
    pub send: usize,
    pub recv: usize,
}

impl QueueDepths {
    pub(crate) fn symmetric(depth: usize) -> Self {
        Self {
            send: depth,
            recv: depth,
        }
    }
}

pub(crate) enum QueueRequest {
    UpTo(usize),
    Exact(QueueDepths),
}

impl QueueRequest {
    fn resolve(self, tx: usize, rx: usize) -> Result<QueueDepths> {
        match self {
            Self::UpTo(limit) => Ok(QueueDepths::symmetric(tx.min(rx).min(limit))),
            Self::Exact(depths) if depths.send > tx || depths.recv > rx => {
                Err(Error::QueueCapacity {
                    requested: depths,
                    available: QueueDepths { send: tx, recv: rx },
                })
            }
            Self::Exact(depths) => Ok(depths),
        }
    }
}

impl Fabric {
    /// Bind a connectionless reliable datagram endpoint. No listen or accept is needed.
    pub fn bind_rdm(&self) -> Result<Endpoint> {
        self.bind_with_wait(FI_WAIT_UNSPEC)
    }

    /// Bind a reliable datagram endpoint with a waitable completion FD.
    pub fn bind_rdm_fd(&self) -> Result<Endpoint> {
        self.bind_with_wait(FI_WAIT_FD)
    }

    fn bind_with_wait(&self, wait: fi_wait_obj) -> Result<Endpoint> {
        if !self.info.is_rdm() {
            return Err(Error::InvalidArgument("bind_rdm requires RDM discovery"));
        }
        let endpoint = Endpoint::open(
            self,
            &self.info.raw,
            wait,
            QueueRequest::UpTo(Endpoint::DEFAULT_DEPTH),
        )?;
        endpoint.enable()?;
        Ok(endpoint)
    }

    pub fn listen(self) -> Result<Listener> {
        if !self.info.source || self.info.is_rdm() {
            return Err(Error::InvalidArgument(
                "listen requires a local message endpoint",
            ));
        }
        let events = Fid::events(&self, FI_WAIT_UNSPEC)?;
        let pep = unsafe {
            let pep = Fid::open("fi_passive_ep", |out| {
                fi_passive_ep(self.raw.ptr(), self.info.raw.0.as_ptr(), out, null_mut())
            })?;
            check("fi_pep_bind", fi_pep_bind(pep.ptr(), events.fid(), 0))?;
            check("fi_listen", fi_listen(pep.ptr()))?;
            pep
        };
        Ok(Listener {
            pep,
            events,
            fabric: self,
        })
    }

    pub fn connect(&self, timeout: Duration) -> Result<Endpoint> {
        self.connect_with_wait(timeout, FI_WAIT_UNSPEC, Endpoint::DEFAULT_DEPTH, |_| Ok(()))
    }

    /// Request file-descriptor waits for both queues, for use with `run_tokio`.
    pub fn connect_fd(&self, timeout: Duration) -> Result<Endpoint> {
        self.connect_with_wait(timeout, FI_WAIT_FD, Endpoint::DEFAULT_DEPTH, |_| Ok(()))
    }

    pub(crate) fn connect_with_wait(
        &self,
        timeout: Duration,
        wait: fi_wait_obj,
        depth: usize,
        prepare: impl FnOnce(&mut Endpoint) -> Result<()>,
    ) -> Result<Endpoint> {
        let (mut endpoint, connect) =
            self.prepare_connect(timeout, wait, QueueRequest::UpTo(depth))?;
        prepare(&mut endpoint)?;
        connect(&endpoint)?;
        Ok(endpoint)
    }

    pub(crate) fn prepare_connect(
        &self,
        timeout: Duration,
        wait: fi_wait_obj,
        queues: QueueRequest,
    ) -> Result<(Endpoint, impl FnOnce(&Endpoint) -> Result<()> + '_)> {
        let timeout = milliseconds(timeout)?;
        let info = &self.info.raw;
        let dest = unsafe { (*info.0.as_ptr()).dest_addr };
        if self.info.source || dest.is_null() {
            return Err(Error::InvalidArgument("connect requires a remote address"));
        }
        let endpoint = Endpoint::open(self, info, wait, queues)?;
        endpoint.enable()?;
        Ok((endpoint, move |ep: &Endpoint| {
            unsafe { check("fi_connect", fi_connect(ep.ep()?.ptr(), dest, null(), 0))? };
            ep.wait_connected(timeout)
        }))
    }
}

fn local_addr<T>(handle: &Fid<T>) -> Result<SocketAddr> {
    socket_addr("fi_getname", |addr, len| unsafe {
        fi_getname(handle.fid(), addr, len)
    })
}

fn socket_addr(
    operation: &'static str,
    query: impl FnOnce(*mut c_void, *mut usize) -> i32,
) -> Result<SocketAddr> {
    let mut storage = SockAddrStorage::zeroed();
    let mut len = size_of_val(&storage);
    unsafe {
        check(operation, query((&raw mut storage).cast(), &mut len))?;
        if len > size_of_val(&storage) {
            return Err(Error::Unexpected("oversized socket address"));
        }
        SockAddr::new(storage, len as _)
            .as_socket()
            .ok_or(Error::Unexpected("non-IP address"))
    }
}

impl Listener {
    /// Returns the bound address, including the assigned port when binding port zero.
    pub fn local_addr(&self) -> Result<SocketAddr> {
        local_addr(&self.pep)
    }

    /// Wait for a request and then for connection establishment, each up to `timeout`.
    pub fn accept(&mut self, timeout: Duration) -> Result<Endpoint> {
        self.accept_with_wait(timeout, FI_WAIT_UNSPEC, Endpoint::DEFAULT_DEPTH, |_| Ok(()))
    }

    /// Accept with file-descriptor waits for both queues, for use with `run_tokio`.
    pub fn accept_fd(&mut self, timeout: Duration) -> Result<Endpoint> {
        self.accept_with_wait(timeout, FI_WAIT_FD, Endpoint::DEFAULT_DEPTH, |_| Ok(()))
    }

    pub(crate) fn accept_with_wait(
        &mut self,
        timeout: Duration,
        wait: fi_wait_obj,
        depth: usize,
        prepare: impl FnOnce(&mut Endpoint) -> Result<()>,
    ) -> Result<Endpoint> {
        let (mut endpoint, accept) =
            self.prepare_accept(timeout, wait, QueueRequest::UpTo(depth))?;
        prepare(&mut endpoint)?;
        accept(&endpoint)?;
        Ok(endpoint)
    }

    pub(crate) fn prepare_accept(
        &mut self,
        timeout: Duration,
        wait: fi_wait_obj,
        queues: QueueRequest,
    ) -> Result<(Endpoint, impl FnOnce(&Endpoint) -> Result<()>)> {
        let timeout = milliseconds(timeout)?;
        let event = self.events.wait_event(FI_CONNREQ, timeout)?;
        let info =
            Info(NonNull::new(event.info).ok_or(Error::Unexpected("missing connection info"))?);
        let endpoint = match Endpoint::open(&self.fabric, &info, wait, queues) {
            Ok(endpoint) => endpoint,
            Err(error) => {
                let ret = unsafe { fi_reject(self.pep.ptr(), (*event.info).handle, null(), 0) };
                if let Err(reject) = check("fi_reject", ret) {
                    tracing::error!(%reject, "failed to reject connection");
                }
                return Err(error);
            }
        };
        // fi_endpoint has consumed the request. Later failures close the endpoint
        // rather than passing the same request handle to fi_reject.
        endpoint.enable()?;
        Ok((endpoint, move |ep: &Endpoint| {
            let _info = info;
            unsafe { check("fi_accept", fi_accept(ep.ep()?.ptr(), null(), 0))? };
            ep.wait_connected(timeout)
        }))
    }
}

enum Binding {
    Connected(Fid<fid_eq>),
    Datagram(AddressVector),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RingOrder {
    Ordered,
    Sequenced,
    Unsupported,
}

fn ring_order(
    ep: &fi_ep_attr,
    tx: &fi_tx_attr,
    rx: &fi_rx_attr,
    write_data_requires_recv: bool,
    cq_data_size: usize,
) -> RingOrder {
    let order = u64::from(FI_ORDER_WAW | FI_ORDER_WAS);
    if tx.msg_order & rx.msg_order & order != order || ep.max_order_waw_size < FRAME_SIZE {
        return RingOrder::Unsupported;
    }
    // RC matches notifications to posted receives in order. Both rings wait on
    // those slots in posting order, even if libfabric delivers CQEs out of order.
    let posted_rc =
        ep.type_ == FI_EP_MSG && ep.protocol == FI_PROTO_RDMA_CM_IB_RC && write_data_requires_recv;
    let strict = u64::from(FI_ORDER_STRICT);
    if posted_rc || rx.comp_order & strict == strict {
        RingOrder::Ordered
    } else if ep.type_ == FI_EP_MSG
        && ep.protocol == FI_PROTO_SOCK_TCP
        && !write_data_requires_recv
        && cq_data_size >= 8
    {
        RingOrder::Sequenced
    } else {
        RingOrder::Unsupported
    }
}

/// An established `FI_EP_MSG` or bound `FI_EP_RDM` endpoint.
/// A failed completion wait retires the connection, including on timeout.
pub struct Endpoint {
    ep: Option<Fid<fid_ep>>,
    pending: Option<Buffer>,
    binding: Binding,
    pub(crate) completions: Fid<fid_cq>,
    pub(crate) max_depths: QueueDepths,
    pub(crate) protocol: u32,
    pub(crate) stream_role: Option<Role>,
    pub(crate) ring_order: RingOrder,
    pub(crate) ordered_fin: bool,
    pub(crate) exports: Vec<Export>,
    pub(crate) writes: WriteQueue,
    domain: Domain,
}

impl Endpoint {
    pub(crate) const DEFAULT_DEPTH: usize = 128;
    pub(crate) const INITIAL_RECV_ID: usize = 1;

    pub(crate) fn prepost_recv(&mut self, len: usize) -> Result<()> {
        if self.pending.is_some() {
            return Err(Error::InvalidArgument("receive already posted"));
        }
        let mut buffer = Buffer::new(&self.domain, vec![0; len], FI_RECV)?;
        // SAFETY: pending pins the buffer through CM failure/retirement.
        // On success the registry adopts it before the first CQ poll.
        unsafe {
            buffer.post(
                self.ep()?.ptr(),
                Operation::Recv,
                FI_ADDR_UNSPEC,
                std::ptr::without_provenance_mut(Self::INITIAL_RECV_ID),
                None,
            )?;
        }
        self.pending = Some(buffer);
        Ok(())
    }

    pub(crate) fn take_preposted_recv(&mut self) -> Option<Buffer> {
        self.pending.take()
    }

    fn open(fabric: &Fabric, info: &Info, wait: fi_wait_obj, queues: QueueRequest) -> Result<Self> {
        let domain = fabric.domain_for(info)?;
        let binding = if fabric.info.is_rdm() {
            Binding::Datagram(AddressVector::open(&domain, fabric.info.address()?)?)
        } else {
            Binding::Connected(Fid::events(fabric, wait)?)
        };
        let (max_depths, protocol, stream_role, ring_order, ordered_fin) = unsafe {
            let info = info.0.as_ref();
            let attr = info
                .ep_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing endpoint attributes"))?;
            let tx = info
                .tx_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing transmit attributes"))?;
            let rx = info
                .rx_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing receive attributes"))?;
            let stream_role = if attr.type_ == FI_EP_MSG
                && attr.max_msg_size >= FRAME_SIZE
                && tx.msg_order & rx.msg_order & u64::from(FI_ORDER_SAS) != 0
            {
                Some(if fabric.info.source {
                    Role::Acceptor
                } else {
                    Role::Connector
                })
            } else {
                None
            };
            // Reserve both directions on the combined CQ before enabling the endpoint.
            (
                queues.resolve(tx.size, rx.size)?,
                attr.protocol,
                stream_role,
                ring_order(
                    attr,
                    tx,
                    rx,
                    domain.write_data_requires_recv(),
                    domain.cq_data_size(),
                ),
                tx.msg_order & rx.msg_order & u64::from(FI_ORDER_SAW) != 0,
            )
        };
        let completions = Fid::completions(&domain, max_depths.send + max_depths.recv, wait)?;
        let ep = unsafe {
            Fid::open("fi_endpoint", |out| {
                fi_endpoint(domain.resources.raw.ptr(), info.0.as_ptr(), out, null_mut())
            })?
        };
        Ok(Self {
            ep: Some(ep),
            pending: None,
            binding,
            completions,
            max_depths,
            protocol,
            stream_role,
            ring_order,
            ordered_fin,
            exports: Vec::new(),
            writes: WriteQueue::default(),
            domain,
        })
    }

    pub(crate) fn ep(&self) -> Result<&Fid<fid_ep>> {
        self.ep.as_ref().ok_or(Error::Closed)
    }

    fn enable(&self) -> Result<()> {
        let ep = self.ep()?.ptr();
        unsafe {
            match &self.binding {
                Binding::Connected(eq) => check("fi_ep_bind(EQ)", fi_ep_bind(ep, eq.fid(), 0))?,
                Binding::Datagram(av) => check("fi_ep_bind(AV)", fi_ep_bind(ep, av.raw.fid(), 0))?,
            }
            check(
                "fi_ep_bind(CQ)",
                fi_ep_bind(ep, self.completions.fid(), u64::from(FI_TRANSMIT | FI_RECV)),
            )?;
            check("fi_enable", fi_enable(ep))?;
            if self.domain.supports_tagged() {
                let ops = (*ep).tagged;
                if ops.is_null()
                    || (*ops).size < size_of::<fi_ops_tagged>()
                    || (*ops).send.is_none()
                    || (*ops).recv.is_none()
                {
                    return Err(Error::Unsupported("missing tagged operations"));
                }
            }
        }
        if self.domain.supports_atomics() {
            crate::atomic::validate_endpoint(self)?;
        }
        Ok(())
    }

    pub(crate) fn events(&self) -> Option<&Fid<fid_eq>> {
        match &self.binding {
            Binding::Connected(eq) => Some(eq),
            Binding::Datagram(_) => None,
        }
    }

    pub(crate) fn addresses(&self) -> Option<&AddressVector> {
        match &self.binding {
            Binding::Connected(_) => None,
            Binding::Datagram(av) => Some(av),
        }
    }

    fn wait_connected(&self, timeout: i32) -> Result<()> {
        self.events()
            .ok_or(Error::Unexpected("missing connection queue"))?
            .wait_event(FI_CONNECTED, timeout)?;
        Ok(())
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        local_addr(self.ep()?)
    }

    /// Return the remote socket address of an established message endpoint.
    pub fn peer_addr(&self) -> Result<SocketAddr> {
        if self.addresses().is_some() {
            return Err(Error::InvalidArgument("datagrams have no connected peer"));
        }
        let ep = self.ep()?.ptr();
        socket_addr("fi_getpeer", |addr, len| unsafe {
            fi_getpeer(ep, addr, len)
        })
    }

    /// Insert a peer into this endpoint's address vector. Repeated inserts are idempotent.
    pub fn add_peer(&mut self, peer: SocketAddr) -> Result<()> {
        self.ep()?;
        match &mut self.binding {
            Binding::Datagram(av) => av.insert(peer),
            Binding::Connected(_) => {
                Err(Error::InvalidArgument("add_peer requires an RDM endpoint"))
            }
        }
    }

    pub fn domain(&self) -> &Domain {
        &self.domain
    }

    /// Wait for local send completion, not for the peer to consume the message.
    pub fn send(&mut self, message: &[u8], timeout: Duration) -> Result<()> {
        self.transfer(message.to_vec(), Operation::Send(None), timeout)?;
        Ok(())
    }

    pub fn send_to(&mut self, peer: SocketAddr, message: &[u8], timeout: Duration) -> Result<()> {
        self.transfer(message.to_vec(), Operation::SendTo(peer), timeout)?;
        Ok(())
    }

    pub fn send_tagged(&mut self, tag: u64, message: &[u8], timeout: Duration) -> Result<()> {
        self.transfer(
            message.to_vec(),
            Operation::TaggedSend { peer: None, tag },
            timeout,
        )?;
        Ok(())
    }

    pub fn send_tagged_to(
        &mut self,
        peer: SocketAddr,
        tag: u64,
        message: &[u8],
        timeout: Duration,
    ) -> Result<()> {
        self.transfer(
            message.to_vec(),
            Operation::TaggedSend {
                peer: Some(peer),
                tag,
            },
            timeout,
        )?;
        Ok(())
    }

    /// Send one message with remote completion data.
    pub fn send_with_data(&mut self, message: &[u8], data: u64, timeout: Duration) -> Result<()> {
        self.transfer(message.to_vec(), Operation::Send(Some(data)), timeout)?;
        Ok(())
    }

    /// Receive one message. The destination is unchanged on error.
    pub fn recv(&mut self, dest: &mut [u8], timeout: Duration) -> Result<usize> {
        match self.recv_with_data(dest, timeout)? {
            (_, Some(CqData::Write(data))) => Err(Error::RemoteWrite(data)),
            (len, _) => Ok(len),
        }
    }

    /// Post a receive. A WRITE notification consumes it only with `FI_RX_CQ_DATA`.
    pub fn recv_with_data(
        &mut self,
        dest: &mut [u8],
        timeout: Duration,
    ) -> Result<(usize, Option<CqData>)> {
        let info = self.recv_from(dest, timeout)?;
        Ok((info.len, info.cq_data))
    }

    pub fn recv_from(&mut self, dest: &mut [u8], timeout: Duration) -> Result<ReceiveInfo> {
        self.receive(dest, Operation::Recv, timeout)
    }

    /// Match a tagged message, ignoring bits set in `ignore`. Returns its actual tag.
    pub fn recv_tagged(
        &mut self,
        tag: u64,
        ignore: u64,
        dest: &mut [u8],
        timeout: Duration,
    ) -> Result<ReceiveInfo> {
        self.receive(dest, Operation::TaggedRecv { tag, ignore }, timeout)
    }

    fn receive(
        &mut self,
        dest: &mut [u8],
        op: Operation,
        timeout: Duration,
    ) -> Result<ReceiveInfo> {
        let (buf, info) = self.transfer(vec![0; dest.len()], op, timeout)?;
        if info.len > dest.len() {
            return Err(Error::Unexpected("oversized receive completion"));
        }
        dest[..info.len].copy_from_slice(&buf.data[..info.len]);
        Ok(info)
    }

    /// Wait for a WRITE notification. On receive-consuming transports the next
    /// incoming operation must be a WRITE with data, not a message.
    pub fn recv_write_data(&mut self, timeout: Duration) -> Result<u64> {
        self.ep()?;
        if !self.domain.supports_rma() {
            return Err(Error::Unsupported("RMA not negotiated"));
        }
        self.domain.check_data(0)?;
        if self.domain.write_data_requires_recv() {
            let (_, data) = self.recv_with_data(&mut [], timeout)?;
            return match data {
                Some(CqData::Write(value)) => Ok(value),
                _ => Err(Error::Unexpected("expected remote WRITE, got a message")),
            };
        }
        if let Some(data) = self.writes.pop() {
            return Ok(data);
        }
        self.completions
            .wait_completion(milliseconds(timeout)?, None)?
            .unsolicited_write(&self.domain)?
            .ok_or(Error::Unexpected("expected unsolicited WRITE notification"))
    }

    /// Read exactly `dest.len()` bytes without consuming a peer receive.
    pub fn read(
        &mut self,
        remote: RemoteRegion,
        offset: usize,
        dest: &mut [u8],
        timeout: Duration,
    ) -> Result<()> {
        let op = Operation::read(remote, offset, dest.len())?;
        let (buf, _) = self.transfer(vec![0; dest.len()], op, timeout)?;
        dest.copy_from_slice(&buf.data);
        Ok(())
    }

    /// Wait for local WRITE completion, not a notification or acknowledgment from the peer.
    pub fn write(
        &mut self,
        remote: RemoteRegion,
        offset: usize,
        src: &[u8],
        timeout: Duration,
    ) -> Result<()> {
        let op = Operation::write(remote, offset, src.len(), None)?;
        self.transfer(src.to_vec(), op, timeout)?;
        Ok(())
    }

    /// Write to a peer region and generate a remote CQ notification.
    pub fn write_with_data(
        &mut self,
        remote: RemoteRegion,
        offset: usize,
        src: &[u8],
        data: u64,
        timeout: Duration,
    ) -> Result<()> {
        let op = Operation::write(remote, offset, src.len(), Some(data))?;
        self.transfer(src.to_vec(), op, timeout)?;
        Ok(())
    }

    /// Retire the endpoint and deregister its exported regions.
    pub fn close(mut self) -> Result<()> {
        self.retire()
    }

    pub(crate) fn transfer(
        &mut self,
        data: Vec<u8>,
        op: Operation,
        timeout: Duration,
    ) -> Result<(Buffer, ReceiveInfo)> {
        if self.pending.is_some() {
            return Err(Error::InvalidArgument("unclaimed setup receive"));
        }
        milliseconds(timeout)?;
        let ep = self.ep()?.ptr();
        let dest = op.validate(self)?;
        let direction = op.flag();
        let mut buffer = Buffer::new(&self.domain, data, direction)?;
        let deadline = Instant::now() + timeout;
        loop {
            // Reserve null for unsolicited notifications, even with only one post.
            let posted =
                unsafe { buffer.post(ep, op, dest, std::ptr::without_provenance_mut(1), None) };
            match posted {
                Err(Error::Fabric { code, .. })
                    if self.addresses().is_some() && code == FI_EAGAIN as i32 =>
                {
                    // RxM establishes connections lazily and needs CQ progress before retry.
                    if crate::queue::Batch::default().read(self, 1)?.is_some() {
                        return Err(Error::Unexpected("completion before RDM admission"));
                    }
                    if Instant::now() >= deadline {
                        return Err(Error::Timeout("RDM admission"));
                    }
                    std::thread::yield_now();
                }
                other => {
                    other?;
                    break;
                }
            }
        }
        self.pending = Some(buffer);
        match self.wait_posted(direction, deadline) {
            Ok(entry) => Ok((self.pending.take().unwrap(), entry)),
            Err(error) => {
                if let Err(close) = self.retire() {
                    tracing::error!(%close, "endpoint close failed; retaining pending storage");
                }
                Err(error)
            }
        }
    }

    fn wait_posted(&mut self, direction: u32, deadline: Instant) -> Result<ReceiveInfo> {
        loop {
            let remaining = milliseconds(deadline.saturating_duration_since(Instant::now()))?;
            let entry = match self
                .completions
                .wait_completion(remaining, self.addresses())
            {
                // A rendezvous protocol may wake for internal progress before user completion.
                Err(Error::Timeout(_))
                    if self.addresses().is_some() && Instant::now() < deadline =>
                {
                    continue;
                }
                result => result?,
            };
            if let Some(data) = entry.unsolicited_write(&self.domain)? {
                self.writes.push(data)?;
                continue;
            }
            if entry.id != 1 {
                return Err(Error::Unexpected("unknown synchronous operation ID"));
            }
            entry.validate(direction)?;
            return Ok(receive_info(&entry.result?, entry.source));
        }
    }

    pub(crate) fn retire(&mut self) -> Result<()> {
        if let Some(ep) = self.ep.take() {
            let mut result = ep.close();
            let closed = result.is_ok();
            if !closed {
                // A failed close does not prove the provider stopped accessing memory.
                std::mem::forget(self.pending.take());
            }
            self.pending = None;
            for export in self.exports.drain(..) {
                result = result.and(export.retire(closed));
            }
            return result;
        }
        Ok(())
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Err(error) = self.retire() {
            tracing::error!(%error, "endpoint close failed; retaining pending storage");
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Atomic(crate::atomic::Atomic),
    Send(Option<u64>),
    SendTo(SocketAddr),
    TaggedSend {
        peer: Option<SocketAddr>,
        tag: u64,
    },
    Recv,
    TaggedRecv {
        tag: u64,
        ignore: u64,
    },
    Read {
        addr: u64,
        key: u64,
    },
    Write {
        addr: u64,
        key: u64,
        data: Option<u64>,
    },
}

impl Operation {
    pub(crate) fn read(remote: RemoteRegion, offset: usize, len: usize) -> Result<Self> {
        Ok(Self::Read {
            addr: remote.checked_addr(offset, len, RemoteAccess::Read)?,
            key: remote.key(),
        })
    }

    pub(crate) fn write(
        remote: RemoteRegion,
        offset: usize,
        len: usize,
        data: Option<u64>,
    ) -> Result<Self> {
        Ok(Self::Write {
            addr: remote.checked_addr(offset, len, RemoteAccess::Write)?,
            key: remote.key(),
            data,
        })
    }

    pub(crate) fn validate(self, endpoint: &Endpoint) -> Result<fi_addr_t> {
        let domain = endpoint.domain();
        match self {
            Self::Atomic(_) if !domain.supports_atomics() => {
                return Err(Error::Unsupported("atomics not negotiated"));
            }
            Self::TaggedSend { .. } | Self::TaggedRecv { .. } if !domain.supports_tagged() => {
                return Err(Error::Unsupported("tagged messaging not negotiated"));
            }
            Self::Send(Some(data))
            | Self::Write {
                data: Some(data), ..
            } => domain.check_data(data)?,
            _ => {}
        }
        match self {
            Self::SendTo(peer)
            | Self::TaggedSend {
                peer: Some(peer), ..
            } => endpoint
                .addresses()
                .ok_or(Error::InvalidArgument(
                    "destination requires an RDM endpoint",
                ))?
                .destination(peer),
            Self::Send(_) | Self::TaggedSend { .. } if endpoint.addresses().is_some() => {
                Err(Error::InvalidArgument("RDM send requires a destination"))
            }
            _ => Ok(FI_ADDR_UNSPEC),
        }
    }

    pub(crate) fn flag(self) -> u32 {
        match self {
            Self::Atomic(_) => FI_ATOMIC,
            Self::Send(_) | Self::SendTo(_) | Self::TaggedSend { .. } => FI_SEND,
            Self::Recv | Self::TaggedRecv { .. } => FI_RECV,
            Self::Read { .. } => FI_READ,
            Self::Write { .. } => FI_WRITE,
        }
    }
}

pub(crate) struct Buffer {
    data: Vec<u8>,
    mr: Option<Fid<fid_mr>>,
}

impl Buffer {
    pub(crate) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.data.as_mut_ptr()
    }

    pub(crate) fn descriptor(&self) -> *mut c_void {
        self.mr
            .as_ref()
            .map_or(null_mut(), |mr| unsafe { fi_mr_desc(mr.ptr()) })
    }

    pub(crate) fn retain_storage(&mut self) {
        std::mem::forget(self.mr.take());
        std::mem::forget(std::mem::take(&mut self.data));
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.data
    }

    pub(crate) fn gather(&mut self, slices: &[std::io::IoSlice<'_>], len: usize) {
        // Do not grow or move a registered allocation.
        assert!(len <= self.data.len());
        let mut filled = 0;
        for slice in slices {
            let n = slice.len().min(len - filled);
            self.data[filled..filled + n].copy_from_slice(&slice[..n]);
            filled += n;
            if filled == len {
                break;
            }
        }
        assert_eq!(filled, len);
    }

    pub(crate) fn new(domain: &Domain, mut data: Vec<u8>, access: u32) -> Result<Self> {
        let access = if access == FI_ATOMIC {
            FI_READ | FI_WRITE
        } else {
            access
        };
        let remote = access & (FI_REMOTE_READ | FI_REMOTE_WRITE) != 0;
        if (remote || matches!(access, FI_READ | FI_WRITE)) && !domain.supports_rma() {
            return Err(Error::Unsupported("RMA not negotiated"));
        }
        let mr = if remote || (domain.requires_local_registration() && !data.is_empty()) {
            let key = domain.registration_key()?;
            Some(unsafe {
                Fid::open("fi_mr_reg", |out| {
                    fi_mr_reg(
                        domain.resources.raw.ptr(),
                        data.as_mut_ptr().cast(),
                        data.len(),
                        u64::from(access),
                        0,
                        key,
                        0,
                        out,
                        null_mut(),
                    )
                })?
            })
        } else {
            None
        };
        Ok(Self { data, mr })
    }

    pub(crate) fn key(&self) -> Result<u64> {
        let mr = self
            .mr
            .as_ref()
            .ok_or(Error::Unexpected("missing remote registration"))?;
        Ok(unsafe { fi_mr_key(mr.ptr()) })
    }

    /// The endpoint, buffer and registration must remain live until completion or successful close.
    pub(crate) unsafe fn post(
        &mut self,
        ep: *mut fid_ep,
        op: Operation,
        dest: fi_addr_t,
        context: *mut c_void,
        write_len: Option<usize>,
    ) -> Result<()> {
        let ptr = self.data.as_mut_ptr().cast();
        let len = write_len.unwrap_or(self.data.len());
        assert!(len <= self.data.len());
        let desc = self.descriptor();
        unsafe {
            match op {
                Operation::Atomic(atomic) => atomic.post(ep, &mut self.data, desc, context),
                Operation::Send(None) | Operation::SendTo(_) => {
                    check("fi_send", fi_send(ep, ptr, len, desc, dest, context) as i32)
                }
                Operation::TaggedSend { tag, .. } => check(
                    "fi_tsend",
                    fi_tsend(ep, ptr, len, desc, dest, tag, context) as i32,
                ),
                Operation::TaggedRecv { tag, ignore } => check(
                    "fi_trecv",
                    fi_trecv(ep, ptr, len, desc, FI_ADDR_UNSPEC, tag, ignore, context) as i32,
                ),
                Operation::Send(Some(data)) => check(
                    "fi_senddata",
                    fi_senddata(ep, ptr, len, desc, data, FI_ADDR_UNSPEC, context) as i32,
                ),
                Operation::Recv => check(
                    "fi_recv",
                    fi_recv(ep, ptr, len, desc, FI_ADDR_UNSPEC, context) as i32,
                ),
                Operation::Read { addr, key } => check(
                    "fi_read",
                    fi_read(ep, ptr, len, desc, FI_ADDR_UNSPEC, addr, key, context) as i32,
                ),
                Operation::Write {
                    addr,
                    key,
                    data: None,
                } => check(
                    "fi_write",
                    fi_write(ep, ptr, len, desc, FI_ADDR_UNSPEC, addr, key, context) as i32,
                ),
                Operation::Write {
                    addr,
                    key,
                    data: Some(data),
                } => check(
                    "fi_writedata",
                    fi_writedata(ep, ptr, len, desc, data, FI_ADDR_UNSPEC, addr, key, context)
                        as i32,
                ),
            }
        }
    }

    fn deregister(&mut self) -> Result<()> {
        if let Some(mr) = self.mr.take()
            && let Err(error) = mr.close()
        {
            std::mem::forget(std::mem::take(&mut self.data));
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn into_vec(mut self) -> Result<Vec<u8>> {
        self.deregister()?;
        Ok(std::mem::take(&mut self.data))
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        if let Err(error) = self.deregister() {
            tracing::error!(%error, "deregistration failed; retaining buffer");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_order_requires_ordered_writes_and_recoverable_notification_order() {
        let mut ep = fi_ep_attr {
            type_: FI_EP_MSG,
            protocol: FI_PROTO_RDMA_CM_IB_RC,
            max_order_waw_size: FRAME_SIZE,
            ..Default::default()
        };
        let mut tx = fi_tx_attr {
            msg_order: u64::from(FI_ORDER_WAW | FI_ORDER_WAS),
            ..Default::default()
        };
        let mut rx = fi_rx_attr {
            msg_order: tx.msg_order,
            ..Default::default()
        };
        assert_eq!(ring_order(&ep, &tx, &rx, true, 4), RingOrder::Ordered);
        assert_eq!(ring_order(&ep, &tx, &rx, false, 8), RingOrder::Unsupported);

        tx.msg_order = u64::from(FI_ORDER_WAW);
        assert_eq!(ring_order(&ep, &tx, &rx, true, 4), RingOrder::Unsupported);
        tx.msg_order = rx.msg_order;
        ep.max_order_waw_size -= 1;
        assert_eq!(ring_order(&ep, &tx, &rx, true, 4), RingOrder::Unsupported);

        ep.max_order_waw_size = FRAME_SIZE;
        ep.protocol = FI_PROTO_SOCK_TCP;
        assert_eq!(ring_order(&ep, &tx, &rx, true, 8), RingOrder::Unsupported);
        assert_eq!(ring_order(&ep, &tx, &rx, false, 4), RingOrder::Unsupported);
        assert_eq!(ring_order(&ep, &tx, &rx, false, 8), RingOrder::Sequenced);
        rx.comp_order = u64::from(FI_ORDER_STRICT | FI_ORDER_DATA);
        assert_eq!(ring_order(&ep, &tx, &rx, false, 8), RingOrder::Ordered);
    }
}
