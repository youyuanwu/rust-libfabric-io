use crate::fabric::Fid;
use crate::rdm::AddressVector;
use crate::{Domain, Endpoint, Error, Fabric, Result};
use libfabric_io_sys::*;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::ptr::{null, null_mut};

/// Remote data is in host byte order. Zero is a valid value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CqData {
    /// Completion data supplied by a SEND whose payload went to the receive buffer.
    Send(u64),
    /// The payload was placed in an exported region, not in the receive buffer.
    Write(u64),
}

/// Metadata for a single completed receive. Source addresses are available
/// when the RDM provider matches a peer in this endpoint's address vector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiveInfo {
    /// Bytes placed in the receive buffer, zero for a remote WRITE notification.
    pub len: usize,
    /// Remote completion data, if supplied by the sender.
    pub cq_data: Option<CqData>,
    /// Matched tag for a tagged receive, including bits ignored when matching.
    pub tag: Option<u64>,
    /// Registered datagram peer identified by the provider, if available.
    pub source: Option<SocketAddr>,
}

pub(crate) const WRITE_QUEUE_SIZE: usize = 128;

#[derive(Default)]
pub(crate) struct WriteQueue(VecDeque<u64>);

impl WriteQueue {
    pub(crate) fn push(&mut self, data: u64) -> Result<()> {
        if self.0.len() == WRITE_QUEUE_SIZE {
            return Err(Error::NotificationOverflow);
        }
        self.0.push_back(data);
        Ok(())
    }

    pub(crate) fn pop(&mut self) -> Option<u64> {
        self.0.pop_front()
    }
}

fn wait_error(operation: &'static str, status: isize) -> Error {
    if status >= 0 {
        return Error::Unexpected(operation);
    }
    match (-status) as u32 {
        FI_EAGAIN | FI_ETIMEDOUT => Error::Timeout(operation),
        code => Error::fabric(operation, code as i32, 0),
    }
}

impl Fid<fid_eq> {
    pub(crate) fn check_connection(&self) -> Result<()> {
        let mut event = 0;
        let mut entry = fi_eq_cm_entry::default();
        let n = unsafe {
            fi_eq_read(
                self.ptr(),
                &mut event,
                (&raw mut entry).cast(),
                size_of_val(&entry),
                0,
            )
        };
        if n == -(FI_EAGAIN as isize) {
            return Ok(());
        }
        self.check_event(n, event, FI_SHUTDOWN)
    }

    pub(crate) fn events(fabric: &Fabric, wait_obj: fi_wait_obj) -> Result<Self> {
        let mut attr = fi_eq_attr {
            wait_obj,
            ..Default::default()
        };
        unsafe {
            Self::open("fi_eq_open", |out| {
                fi_eq_open(fabric.raw.ptr(), &mut attr, out, null_mut())
            })
        }
    }

    pub(crate) fn wait_event(&self, expected: u32, timeout: i32) -> Result<fi_eq_cm_entry> {
        let mut event = 0;
        let mut entry = fi_eq_cm_entry::default();
        let n = unsafe {
            fi_eq_sread(
                self.ptr(),
                &mut event,
                (&raw mut entry).cast(),
                size_of_val(&entry),
                timeout,
                0,
            )
        };
        self.check_event(n, event, expected)?;
        Ok(entry)
    }

    fn check_event(&self, n: isize, event: u32, expected: u32) -> Result<()> {
        if n == -(FI_EAVAIL as isize) {
            let mut err = fi_eq_err_entry::default();
            let count = unsafe { fi_eq_readerr(self.ptr(), &mut err, 0) };
            if count <= 0 {
                return Err(wait_error("fi_eq_readerr", count));
            }
            return Err(Error::fabric("fi_eq_sread", err.err, err.prov_errno));
        }
        if n < 0 {
            return Err(wait_error("fi_eq_sread", n));
        }
        if event == FI_SHUTDOWN {
            return Err(Error::Closed);
        }
        if event != expected || (n as usize) < size_of::<fi_eq_cm_entry>() {
            return Err(Error::Unexpected("connection event"));
        }
        Ok(())
    }
}

impl Fid<fid_cq> {
    pub(crate) fn completions(domain: &Domain, size: usize, wait_obj: fi_wait_obj) -> Result<Self> {
        let mut attr = fi_cq_attr {
            size: if domain.supports_rma() && !domain.write_data_requires_recv() {
                size + WRITE_QUEUE_SIZE
            } else {
                size
            },
            format: if domain.supports_tagged() {
                FI_CQ_FORMAT_TAGGED
            } else {
                FI_CQ_FORMAT_DATA
            },
            wait_obj,
            ..Default::default()
        };
        unsafe {
            Self::open("fi_cq_open", |out| {
                fi_cq_open(domain.resources.raw.ptr(), &mut attr, out, null_mut())
            })
        }
    }

    pub(crate) fn wait_completion(
        &self,
        timeout: i32,
        av: Option<&AddressVector>,
    ) -> Result<Completion> {
        // FI_CQ_FORMAT_DATA fills the common prefix; only TAGGED also writes tag.
        let mut entry = fi_cq_tagged_entry::default();
        let mut source = FI_ADDR_NOTAVAIL;
        let operation = if av.is_some() {
            "fi_cq_sreadfrom"
        } else {
            "fi_cq_sread"
        };
        let n = unsafe {
            if av.is_some() {
                fi_cq_sreadfrom(
                    self.ptr(),
                    (&raw mut entry).cast(),
                    1,
                    &mut source,
                    null(),
                    timeout,
                )
            } else {
                fi_cq_sread(self.ptr(), (&raw mut entry).cast(), 1, null(), timeout)
            }
        };
        if n == -(FI_EAVAIL as isize) {
            let err = self.read_error()?;
            return Err(Error::fabric(operation, err.err, err.prov_errno));
        }
        if n != 1 {
            return Err(wait_error(operation, n));
        }
        Ok(Completion::new(entry, av, source))
    }

    fn read_error(&self) -> Result<fi_cq_err_entry> {
        let mut err = fi_cq_err_entry::default();
        let count = unsafe { fi_cq_readerr(self.ptr(), &mut err, 0) };
        if count != 1 {
            return Err(wait_error("fi_cq_readerr", count));
        }
        Ok(err)
    }
}

const BATCH: usize = 16;

// Unlike single-entry reads, batches need the exact stride negotiated at CQ
// creation. Keep the provider's native arrays on the polling thread's stack.
#[derive(Default)]
pub(crate) struct Batch {
    data: [fi_cq_data_entry; BATCH],
    tagged: [fi_cq_tagged_entry; BATCH],
    sources: [fi_addr_t; BATCH],
    next: usize,
    count: usize,
}

impl Batch {
    pub(crate) fn read(&mut self, ep: &Endpoint, remaining: usize) -> Result<Option<Completion>> {
        let av = ep.addresses();
        let tagged = ep.domain().supports_tagged();
        if self.next == self.count {
            let count = BATCH.min(remaining);
            let entries = if tagged {
                self.tagged.as_mut_ptr().cast()
            } else {
                self.data.as_mut_ptr().cast()
            };
            let cq = &ep.completions;
            let n = unsafe {
                if av.is_some() {
                    self.sources[..count].fill(FI_ADDR_NOTAVAIL);
                    fi_cq_readfrom(cq.ptr(), entries, count, self.sources.as_mut_ptr())
                } else {
                    fi_cq_read(cq.ptr(), entries, count)
                }
            };
            if n == -(FI_EAGAIN as isize) {
                return Ok(None);
            }
            if n == -(FI_EAVAIL as isize) {
                let err = cq.read_error()?;
                let operation = if av.is_some() {
                    "fi_cq_readfrom"
                } else {
                    "fi_cq_read"
                };
                return Ok(Some(Completion {
                    id: err.op_context.addr(),
                    source: None,
                    result: Err(Error::fabric(operation, err.err, err.prov_errno)),
                }));
            }
            if n <= 0 || n as usize > count {
                return Err(wait_error("fi_cq_read", n));
            }
            self.next = 0;
            self.count = n as usize;
        }
        let i = self.next;
        self.next += 1;
        let entry = if tagged {
            self.tagged[i]
        } else {
            let data = self.data[i];
            fi_cq_tagged_entry {
                op_context: data.op_context,
                flags: data.flags,
                len: data.len,
                buf: data.buf,
                data: data.data,
                tag: 0,
            }
        };
        Ok(Some(Completion::new(entry, av, self.sources[i])))
    }
}

pub(crate) struct Completion {
    pub(crate) id: usize,
    pub(crate) result: Result<fi_cq_tagged_entry>,
    pub(crate) source: Option<SocketAddr>,
}

impl Completion {
    fn new(entry: fi_cq_tagged_entry, av: Option<&AddressVector>, source: fi_addr_t) -> Self {
        Self {
            id: entry.op_context.addr(),
            source: av.and_then(|av| av.source(source)),
            result: Ok(entry),
        }
    }

    /// Without FI_RX_CQ_DATA a WRITE notification has no local operation.
    pub(crate) fn unsolicited_write(&self, domain: &Domain) -> Result<Option<u64>> {
        let Ok(entry) = &self.result else {
            return Ok(None);
        };
        if entry.flags & u64::from(FI_REMOTE_WRITE) == 0 {
            return Ok(None);
        }
        if entry.flags & u64::from(FI_REMOTE_CQ_DATA) == 0 || !domain.supports_rma() {
            return Err(Error::Unexpected("remote write without negotiated CQ data"));
        }
        if domain.write_data_requires_recv() {
            return Ok(None);
        }
        if self.id != 0 {
            return Err(Error::Unexpected(
                "unsolicited write with operation context",
            ));
        }
        Ok(Some(entry.data))
    }

    pub(crate) fn validate(&self, direction: u32) -> Result<()> {
        if let Ok(entry) = &self.result {
            let matches = if entry.flags & u64::from(FI_REMOTE_WRITE) != 0 {
                direction == FI_RECV
            } else {
                entry.flags & u64::from(direction) != 0
            };
            if !matches {
                return Err(Error::Unexpected("wrong completion direction"));
            }
        }
        Ok(())
    }
}

pub(crate) fn receive_info(entry: &fi_cq_tagged_entry, source: Option<SocketAddr>) -> ReceiveInfo {
    let (len, cq_data) = if entry.flags & u64::from(FI_REMOTE_WRITE) != 0 {
        // The provider may report the RMA payload length, not bytes in the receive.
        (0, Some(CqData::Write(entry.data)))
    } else {
        let data =
            (entry.flags & u64::from(FI_REMOTE_CQ_DATA) != 0).then_some(CqData::Send(entry.data));
        (entry.len, data)
    };
    let tag = (entry.flags & u64::from(FI_TAGGED) != 0).then_some(entry.tag);
    ReceiveInfo {
        len,
        cq_data,
        tag,
        source,
    }
}
