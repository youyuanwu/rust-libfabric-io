use crate::fabric::Fid;
use crate::{Domain, Error, Fabric, Result};
use libfabric_io_sys::*;
use std::collections::VecDeque;
use std::ptr::{null, null_mut};

/// Remote data is in host byte order. Zero is a valid value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CqData {
    Send(u64),
    /// The payload was placed in an exported region, not in the receive buffer.
    Write(u64),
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
            format: FI_CQ_FORMAT_DATA,
            wait_obj,
            ..Default::default()
        };
        unsafe {
            Self::open("fi_cq_open", |out| {
                fi_cq_open(domain.raw.ptr(), &mut attr, out, null_mut())
            })
        }
    }

    pub(crate) fn wait_completion(&self, timeout: i32) -> Result<Completion> {
        let mut entry = fi_cq_data_entry::default();
        let n = unsafe { fi_cq_sread(self.ptr(), (&raw mut entry).cast(), 1, null(), timeout) };
        if n == -(FI_EAVAIL as isize) {
            let err = self.read_error()?;
            return Err(Error::fabric("fi_cq_sread", err.err, err.prov_errno));
        }
        if n != 1 {
            return Err(wait_error("fi_cq_sread", n));
        }
        Ok(Completion::new(entry))
    }

    fn read_error(&self) -> Result<fi_cq_err_entry> {
        let mut err = fi_cq_err_entry::default();
        let count = unsafe { fi_cq_readerr(self.ptr(), &mut err, 0) };
        if count != 1 {
            return Err(wait_error("fi_cq_readerr", count));
        }
        Ok(err)
    }

    pub(crate) fn read(&self) -> Result<Option<Completion>> {
        let mut entry = fi_cq_data_entry::default();
        let n = unsafe { fi_cq_read(self.ptr(), (&raw mut entry).cast(), 1) };
        if n == -(FI_EAGAIN as isize) {
            return Ok(None);
        }
        if n == -(FI_EAVAIL as isize) {
            let err = self.read_error()?;
            return Ok(Some(Completion {
                id: err.op_context.addr(),
                result: Err(Error::fabric("fi_cq_read", err.err, err.prov_errno)),
            }));
        }
        if n != 1 {
            return Err(wait_error("fi_cq_read", n));
        }
        Ok(Some(Completion::new(entry)))
    }
}

pub(crate) struct Completion {
    pub(crate) id: usize,
    pub(crate) result: Result<fi_cq_data_entry>,
}

impl Completion {
    fn new(entry: fi_cq_data_entry) -> Self {
        Self {
            id: entry.op_context.addr(),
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

pub(crate) fn receive_info(entry: &fi_cq_data_entry) -> (usize, Option<CqData>) {
    if entry.flags & u64::from(FI_REMOTE_WRITE) != 0 {
        // The provider may report the RMA payload length, not bytes in the receive.
        (0, Some(CqData::Write(entry.data)))
    } else {
        let data =
            (entry.flags & u64::from(FI_REMOTE_CQ_DATA) != 0).then_some(CqData::Send(entry.data));
        (entry.len, data)
    }
}
