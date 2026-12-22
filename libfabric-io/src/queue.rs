use crate::fabric::Fid;
use crate::{Domain, Error, Fabric, Result};
use libfabric_io_sys::*;
use std::ptr::{null, null_mut};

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
            size,
            format: FI_CQ_FORMAT_MSG,
            wait_obj,
            ..Default::default()
        };
        unsafe {
            Self::open("fi_cq_open", |out| {
                fi_cq_open(domain.raw.ptr(), &mut attr, out, null_mut())
            })
        }
    }

    pub(crate) fn wait_completion(&self, direction: u32, timeout: i32) -> Result<usize> {
        let mut entry = fi_cq_msg_entry::default();
        let n = unsafe { fi_cq_sread(self.ptr(), (&raw mut entry).cast(), 1, null(), timeout) };
        if n == -(FI_EAVAIL as isize) {
            let err = self.read_error()?;
            return Err(Error::fabric("fi_cq_sread", err.err, err.prov_errno));
        }
        if n < 0 {
            return Err(wait_error("fi_cq_sread", n));
        }
        if n != 1 || entry.flags & u64::from(direction) == 0 {
            return Err(Error::Unexpected("message completion"));
        }
        Ok(entry.len)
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
        let mut entry = fi_cq_msg_entry::default();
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
        Ok(Some(Completion {
            id: entry.op_context.addr(),
            result: Ok(entry),
        }))
    }
}

pub(crate) struct Completion {
    pub(crate) id: usize,
    pub(crate) result: Result<fi_cq_msg_entry>,
}
