# rust-libfabric-io

An independent Rust workspace for [libfabric](https://github.com/ofiwg/libfabric)
(OpenFabrics Interfaces). [libfabric-io](libfabric-io/) provides safe synchronous
message endpoints over [libfabric-io-sys](libfabric-io-sys/), the raw C API.
There is no asynchronous layer yet.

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

## Synchronous messages

Select a provider from the `FI_EP_MSG` results for the requested address.
For example, this client sends one message to a listening TCP peer:

```rust
use libfabric_io::FabricInfo;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let timeout = Duration::from_secs(5);
    let info = FabricInfo::for_connect("127.0.0.1:9000".parse()?)?
        .into_iter()
        .find(|info| info.provider_name() == c"tcp")
        .ok_or("TCP provider unavailable")?;
    let mut endpoint = info.open()?.connect(timeout)?;
    endpoint.send(b"hello", timeout)?;
    Ok(())
}
```

For the server, select a result from `FabricInfo::for_listen`, call
`info.open()?.listen()?`, then `listener.accept(timeout)?`. The
[message tests](libfabric-io/tests/messages.rs) exercise both sides on TCP
and, when available, the local RXE verbs provider.

Handles are thread-local. Each endpoint processes one message at a time
using a private buffer and registers it when required by the domain.
`recv` returns the message length and changes the destination only on success.
An accept timeout leaves the listener usable. A completion timeout or error
retires the endpoint before releasing outstanding buffers. A send completion
does not guarantee the peer has consumed the message.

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
