use libfabric_io_sys::*;
use std::ffi::CStr;
use std::ptr::{null, null_mut};

fn check(operation: &str, status: i32) -> Result<(), String> {
    if status == 0 {
        return Ok(());
    }
    let reason = unsafe { CStr::from_ptr(fi_strerror(-status)) };
    Err(format!(
        "{operation} failed ({status}): {}",
        reason.to_string_lossy()
    ))
}

unsafe fn open_and_close(info: *mut fi_info) -> Result<(), String> {
    let mut fabric = null_mut();
    let mut domain = null_mut();
    unsafe {
        check(
            "fi_fabric",
            fi_fabric((*info).fabric_attr, &mut fabric, null_mut()),
        )?;
        let result = check(
            "fi_domain",
            fi_domain(fabric, info, &mut domain, null_mut()),
        )
        .and_then(|()| check("fi_close(domain)", fi_close(&raw mut (*domain).fid)));
        // Close the fabric even if opening or closing the domain failed.
        result.and(check("fi_close(fabric)", fi_close(&raw mut (*fabric).fid)))
    }
}

#[test]
fn discover_and_open_tcp_domain() -> Result<(), String> {
    unsafe {
        let hints = fi_allocinfo();
        assert!(!hints.is_null(), "fi_allocinfo failed");
        (*hints).caps = u64::from(FI_MSG);
        (*(*hints).ep_attr).type_ = FI_EP_MSG;

        let mut list = null_mut();
        let status = fi_getinfo(
            FI_VERSION(FI_MAJOR_VERSION, FI_MINOR_VERSION),
            c"127.0.0.1".as_ptr(),
            null(),
            FI_SOURCE,
            hints,
            &mut list,
        );
        fi_freeinfo(hints);
        check("fi_getinfo", status)?;

        let mut tcp = None;
        let mut info = list;
        while !info.is_null() {
            let provider = CStr::from_ptr((*(*info).fabric_attr).prov_name);
            eprintln!("provider: {}", provider.to_string_lossy());
            if provider == c"tcp" {
                tcp.get_or_insert(info);
            }
            info = (*info).next;
        }
        let result = match tcp {
            Some(info) => {
                assert_eq!((*(*info).ep_attr).type_, FI_EP_MSG);
                assert_ne!((*info).caps & u64::from(FI_MSG), 0);
                open_and_close(info)
            }
            None => Err("no TCP message provider on loopback".into()),
        };
        fi_freeinfo(list);
        result
    }
}
