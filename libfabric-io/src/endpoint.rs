use crate::error::{check, milliseconds};
use crate::fabric::{Fid, Info};
use crate::{Domain, Error, Fabric, Result};
use libfabric_io_sys::*;
use socket2::{SockAddr, SockAddrStorage};
use std::ffi::c_void;
use std::net::SocketAddr;
use std::ptr::{NonNull, null, null_mut};
use std::time::Duration;

/// A passive message endpoint. Each accepted connection owns separate queues.
pub struct Listener {
    pep: Fid<fid_pep>,
    events: Fid<fid_eq>,
    fabric: Fabric,
}

impl Fabric {
    pub fn listen(self) -> Result<Listener> {
        if !self.info.source {
            return Err(Error::InvalidArgument("listen requires a local address"));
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
        self.connect_with_wait(timeout, FI_WAIT_UNSPEC)
    }

    /// Request file-descriptor waits for both queues, for use with `run_tokio`.
    pub fn connect_fd(&self, timeout: Duration) -> Result<Endpoint> {
        self.connect_with_wait(timeout, FI_WAIT_FD)
    }

    fn connect_with_wait(&self, timeout: Duration, wait: fi_wait_obj) -> Result<Endpoint> {
        let timeout = milliseconds(timeout)?;
        let info = &self.info.raw;
        let dest = unsafe { (*info.0.as_ptr()).dest_addr };
        if self.info.source || dest.is_null() {
            return Err(Error::InvalidArgument("connect requires a remote address"));
        }
        let endpoint = Endpoint::open(self, info, wait)?;
        endpoint.enable()?;
        unsafe {
            check(
                "fi_connect",
                fi_connect(endpoint.ep()?.ptr(), dest, null(), 0),
            )?
        };
        endpoint.events.wait_event(FI_CONNECTED, timeout)?;
        Ok(endpoint)
    }
}

impl Listener {
    /// Returns the bound address, including the assigned port when binding port zero.
    pub fn local_addr(&self) -> Result<SocketAddr> {
        let mut storage = SockAddrStorage::zeroed();
        let mut len = size_of_val(&storage);
        unsafe {
            check(
                "fi_getname",
                fi_getname(self.pep.fid(), (&raw mut storage).cast(), &mut len),
            )?;
            if len > size_of_val(&storage) {
                return Err(Error::Unexpected("oversized socket address"));
            }
            SockAddr::new(storage, len as _)
                .as_socket()
                .ok_or(Error::Unexpected("non-IP address"))
        }
    }

    /// Wait for a request and then for connection establishment, each up to `timeout`.
    pub fn accept(&mut self, timeout: Duration) -> Result<Endpoint> {
        self.accept_with_wait(timeout, FI_WAIT_UNSPEC)
    }

    /// Accept with file-descriptor waits for both queues, for use with `run_tokio`.
    pub fn accept_fd(&mut self, timeout: Duration) -> Result<Endpoint> {
        self.accept_with_wait(timeout, FI_WAIT_FD)
    }

    fn accept_with_wait(&mut self, timeout: Duration, wait: fi_wait_obj) -> Result<Endpoint> {
        let timeout = milliseconds(timeout)?;
        let event = self.events.wait_event(FI_CONNREQ, timeout)?;
        let info =
            Info(NonNull::new(event.info).ok_or(Error::Unexpected("missing connection info"))?);
        let endpoint = match Endpoint::open(&self.fabric, &info, wait) {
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
        unsafe { check("fi_accept", fi_accept(endpoint.ep()?.ptr(), null(), 0))? };
        endpoint.events.wait_event(FI_CONNECTED, timeout)?;
        Ok(endpoint)
    }
}

/// An established `FI_EP_MSG` connection with one operation at a time.
/// A failed completion wait retires the connection, including on timeout.
pub struct Endpoint {
    ep: Option<Fid<fid_ep>>,
    pending: Option<Buffer>,
    pub(crate) events: Fid<fid_eq>,
    pub(crate) completions: Fid<fid_cq>,
    pub(crate) max_depth: usize,
    domain: Domain,
}

impl Endpoint {
    fn open(fabric: &Fabric, info: &Info, wait: fi_wait_obj) -> Result<Self> {
        let domain = fabric.domain_for(info)?;
        let events = Fid::events(fabric, wait)?;
        let max_depth = unsafe {
            let info = info.0.as_ref();
            let tx = info
                .tx_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing transmit attributes"))?;
            let rx = info
                .rx_attr
                .as_ref()
                .ok_or(Error::Unexpected("missing receive attributes"))?;
            // Bound the shared CQ reservation to 128 sends plus 128 receives.
            tx.size.min(rx.size).min(128)
        };
        let completions = Fid::completions(&domain, 2 * max_depth, wait)?;
        let ep = unsafe {
            Fid::open("fi_endpoint", |out| {
                fi_endpoint(domain.raw.ptr(), info.0.as_ptr(), out, null_mut())
            })?
        };
        Ok(Self {
            ep: Some(ep),
            pending: None,
            events,
            completions,
            max_depth,
            domain,
        })
    }

    pub(crate) fn ep(&self) -> Result<&Fid<fid_ep>> {
        self.ep.as_ref().ok_or(Error::Closed)
    }

    fn enable(&self) -> Result<()> {
        let ep = self.ep()?.ptr();
        unsafe {
            check("fi_ep_bind(EQ)", fi_ep_bind(ep, self.events.fid(), 0))?;
            check(
                "fi_ep_bind(CQ)",
                fi_ep_bind(ep, self.completions.fid(), u64::from(FI_TRANSMIT | FI_RECV)),
            )?;
            check("fi_enable", fi_enable(ep))
        }
    }

    pub fn domain(&self) -> &Domain {
        &self.domain
    }

    /// Wait for local send completion, not for the peer to consume the message.
    pub fn send(&mut self, message: &[u8], timeout: Duration) -> Result<()> {
        self.transfer(message.to_vec(), FI_SEND, timeout)?;
        Ok(())
    }

    /// Receive one message. The destination is unchanged on error.
    pub fn recv(&mut self, dest: &mut [u8], timeout: Duration) -> Result<usize> {
        let (buf, len) = self.transfer(vec![0; dest.len()], FI_RECV, timeout)?;
        if len > dest.len() {
            return Err(Error::Unexpected("oversized receive completion"));
        }
        dest[..len].copy_from_slice(&buf.data[..len]);
        Ok(len)
    }

    fn transfer(
        &mut self,
        data: Vec<u8>,
        direction: u32,
        timeout: Duration,
    ) -> Result<(Buffer, usize)> {
        let timeout = milliseconds(timeout)?;
        let ep = self.ep()?.ptr();
        let mut buffer = Buffer::new(&self.domain, data, direction, 0)?;
        unsafe { buffer.post(ep, direction, null_mut())? };
        self.pending = Some(buffer);
        match self.completions.wait_completion(direction, timeout) {
            Ok(len) => Ok((self.pending.take().unwrap(), len)),
            Err(error) => {
                if let Err(close) = self.retire() {
                    tracing::error!(%close, "endpoint close failed; retaining pending storage");
                }
                Err(error)
            }
        }
    }

    pub(crate) fn retire(&mut self) -> Result<()> {
        if let Some(ep) = self.ep.take() {
            if let Err(error) = ep.close() {
                // A failed close does not prove the provider stopped accessing memory.
                std::mem::forget(self.pending.take());
                return Err(error);
            }
            self.pending = None;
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

pub(crate) struct Buffer {
    data: Vec<u8>,
    mr: Option<Fid<fid_mr>>,
}

impl Buffer {
    pub(crate) fn new(
        domain: &Domain,
        mut data: Vec<u8>,
        direction: u32,
        key: u64,
    ) -> Result<Self> {
        let mr = if domain.requires_local_registration() && !data.is_empty() {
            Some(unsafe {
                Fid::open("fi_mr_reg", |out| {
                    fi_mr_reg(
                        domain.raw.ptr(),
                        data.as_mut_ptr().cast(),
                        data.len(),
                        u64::from(direction),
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

    /// The endpoint, buffer and registration must remain live until completion or successful close.
    pub(crate) unsafe fn post(
        &mut self,
        ep: *mut fid_ep,
        direction: u32,
        context: *mut c_void,
    ) -> Result<()> {
        let ptr = self.data.as_mut_ptr().cast();
        let len = self.data.len();
        let desc = self
            .mr
            .as_ref()
            .map_or(null_mut(), |mr| unsafe { fi_mr_desc(mr.ptr()) });
        unsafe {
            if direction == FI_SEND {
                check(
                    "fi_send",
                    fi_send(ep, ptr, len, desc, FI_ADDR_UNSPEC, context) as i32,
                )
            } else {
                check(
                    "fi_recv",
                    fi_recv(ep, ptr, len, desc, FI_ADDR_UNSPEC, context) as i32,
                )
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
