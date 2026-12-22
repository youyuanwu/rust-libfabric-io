use super::CompletionDriver;
use crate::error::check;
use crate::fabric::Fid;
use crate::threading::Access;
use crate::{Error, Result};
use libfabric_io_sys::*;
use std::os::fd::{BorrowedFd, OwnedFd};
use tokio::io::unix::AsyncFd;

fn register<T>(queue: &Fid<T>) -> Result<AsyncFd<OwnedFd>> {
    let mut kind = FI_WAIT_UNSPEC;
    let mut fd = -1i32;
    unsafe {
        check(
            "FI_GETWAITOBJ",
            fi_control(queue.fid(), FI_GETWAITOBJ as i32, (&raw mut kind).cast()),
        )?;
        if kind != FI_WAIT_FD {
            return Err(Error::Unsupported("provider does not expose a wait FD"));
        }
        check(
            "FI_GETWAIT",
            fi_control(queue.fid(), FI_GETWAIT as i32, (&raw mut fd).cast()),
        )?;
        if fd < 0 {
            return Err(Error::Unexpected("invalid wait FD"));
        }
        // Keep a stable duplicate for Tokio. Libfabric owns the original.
        let owned = BorrowedFd::borrow_raw(fd).try_clone_to_owned()?;
        Ok(AsyncFd::register(owned).map_err(std::io::Error::from)?)
    }
}

impl<M: crate::Threading> CompletionDriver<M> {
    /// Park on provider wait FDs in an I/O-enabled Tokio runtime.
    /// Returns an error if a required queue cannot expose an FD.
    pub async fn run_tokio(self) -> Result<()> {
        let (cq, eq) = {
            let guard = self.0.state.access();
            let Some(state) = guard.as_ref() else {
                return Ok(());
            };
            (
                register(&state.endpoint.completions)?,
                state.endpoint.events().map(register).transpose()?,
            )
        };
        self.drive(
            |ep| {
                let mut queues = [ep.completions.fid(), std::ptr::null_mut()];
                let count = if let Some(events) = ep.events() {
                    queues[1] = events.fid();
                    2
                } else {
                    1
                };
                let status =
                    unsafe { fi_trywait(ep.domain().fabric().ptr(), queues.as_mut_ptr(), count) };
                if status == -(FI_EAGAIN as i32) {
                    return Ok(false);
                }
                check("fi_trywait", status)?;
                Ok(true)
            },
            |cx| {
                let mut ready = |fd: &AsyncFd<OwnedFd>| -> Result<bool> {
                    if let std::task::Poll::Ready(mut ready) = fd.poll_read_ready(cx)? {
                        ready.clear_ready();
                        return Ok(true);
                    }
                    Ok(false)
                };
                Ok((ready(&cq)?, eq.as_ref().map_or(Ok(false), ready)?))
            },
        )
        .await
    }
}
