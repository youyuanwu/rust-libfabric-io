# rust-libfabric-io

An independent Rust workspace for [libfabric](https://github.com/ofiwg/libfabric)
(OpenFabrics Interfaces). The first crate, [libfabric-io-sys](libfabric-io-sys/),
exposes the raw C API. There is no safe or asynchronous layer yet.

## Build and test

From this workspace's root, with Rust 2024 edition support and Ubuntu packages:

```sh
sudo apt install build-essential libclang-dev pkg-config libfabric-dev libfabric-bin
cargo build --locked
fi_info -p tcp -t FI_EP_MSG -c FI_MSG
cargo test --locked -- --nocapture
```

The [smoke test](libfabric-io-sys/tests/discovery.rs) lists matching message
providers on IPv4 loopback and opens and closes a TCP fabric and domain.
It requires the TCP provider, not an RDMA device. To isolate it from other
providers, run `FI_PROVIDER=tcp cargo test --locked`.

## Bindings

[build.rs](libfabric-io-sys/build.rs) locates the system library with
`pkg-config` and links it dynamically. Bindgen parses [wrapper.h](libfabric-io-sys/wrapper.h)
as one translation unit and generates both Rust declarations and C wrappers
for inline operations. `cc` compiles the wrappers. Both generated files stay
in Cargo's `OUT_DIR`; no separate generation step is required.

The `libfabric_io_sys` crate exports the C names directly, including
`fi_getinfo`, `fi_domain`, `fi_close` and the `FI_VERSION` helper. The caller
is responsible for resource lifetimes, operation completion and synchronization.

## License

The Rust project is [MIT-licensed](LICENSE). Libfabric is a separate dependency
used under its [BSD license option](https://github.com/ofiwg/libfabric/blob/main/COPYING).
When redistributing libfabric or compiled code from its inline headers, include
the applicable copyright notices, BSD conditions and disclaimer from the
version used to build the distribution.
