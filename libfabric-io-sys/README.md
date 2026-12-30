# libfabric-io-sys

Raw Rust bindings to the installed [libfabric](https://github.com/ofiwg/libfabric)
C API. For safe endpoints, registered buffers and async streams, use
[libfabric-io](../README.md) instead.

## Build

On Ubuntu, install `build-essential`, `pkg-config`, `libclang-dev` and
`libfabric-dev`. From the workspace root:

```sh
cargo build --locked -p libfabric-io-sys
FI_PROVIDER=tcp cargo test --locked -p libfabric-io-sys --test discovery
```

The build script discovers libfabric through `pkg-config`, generates
bindings with bindgen and compiles wrappers for inline functions. It links
the system library dynamically. The available symbols depend on the installed
headers. The discovery test uses the TCP provider on loopback, not RDMA hardware.

## Example

Use the header version to request the corresponding API from `fi_getinfo`:

```rust
use libfabric_io_sys::{FI_MAJOR_VERSION, FI_MINOR_VERSION, FI_VERSION};

let api_version = FI_VERSION(FI_MAJOR_VERSION, FI_MINOR_VERSION);
```

The [discovery test](tests/discovery.rs) shows how to allocate hints, select
a provider and close a domain. Callers must keep native objects and buffers
alive for outstanding operations, observe provider threading rules and release
resources in dependency order. The bindings do not enforce these contracts.
