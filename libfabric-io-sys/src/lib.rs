//! Raw bindings to the system libfabric headers, including inline operations.
//! Callers must uphold the native lifetime and synchronization requirements.

#![allow(
    non_snake_case,
    non_upper_case_globals,
    non_camel_case_types,
    dead_code,
    clippy::all
)]

include!(concat!(env!("OUT_DIR"), "/bindings.rs"));

/// Pack the requested API version for `fi_getinfo`, like the C `FI_VERSION` macro.
pub const fn FI_VERSION(major: u32, minor: u32) -> u32 {
    (major << 16) | minor
}
