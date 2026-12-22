# rust-libfabric-io

An independent Rust workspace for [libfabric](https://github.com/ofiwg/libfabric)
(OpenFabrics Interfaces). [libfabric-io](libfabric-io/) provides safe synchronous
and completion-based async message and RMA operations over
[libfabric-io-sys](libfabric-io-sys/), the raw C API.

## Build and test

From this workspace's root, with Rust 2024 edition support and Ubuntu packages:

```sh
sudo apt install build-essential libclang-dev pkg-config libfabric-dev libfabric-bin
cargo build --locked
fi_info -p tcp -t FI_EP_MSG -c FI_MSG
cargo test --locked -- --nocapture
cargo test --locked --features tokio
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

Handles are thread-local. Each synchronous endpoint processes one message at a time
using a private buffer and registers it when required by the domain.
`recv` returns the message length and changes the destination only on success.
An accept timeout leaves the listener usable. A completion timeout or error
retires the endpoint before releasing outstanding buffers. A send completion
does not guarantee the peer has consumed the message.

## Async messages

Connection setup is synchronous. Convert an established endpoint with
`into_async(depth)`, then drive the returned completion driver concurrently
with application I/O on the same thread. No worker thread is started. For
example, with the `tokio` feature and an endpoint from `connect_fd` or
`accept_fd`:

```rust
use libfabric_io::{Endpoint, Result};

async fn exchange(endpoint: Endpoint) -> Result<Vec<u8>> {
    let (ep, driver) = endpoint.into_async(2)?;
    let work = async move {
        let reply = ep.recv(vec![0; 1024]);
        let (_, received) = tokio::try_join!(ep.send(b"ping".to_vec()), reply)?;
        Ok(received.buffer[..received.len].to_vec())
    };
    let (_, message) = tokio::try_join!(driver.run_tokio(), work)?;
    Ok(message)
}
```

- `driver.run()` works without Tokio. It busy-polls in bounded turns while
  operations are pending. `driver.run_tokio()` uses `fi_trywait` and the
  provider's event and completion FDs. Use an I/O-enabled Tokio runtime;
  the example also needs Tokio's `macros` feature.
- `depth` is a separate budget for transmits (SEND, READ, WRITE) and receives, up to
  `endpoint.max_async_depth()`. `send` and `recv` wait for admission and
  completion. `try_send` and `try_recv` post immediately and return a
  `Submitted` ticket or `TrySubmitError::WouldBlock` with the unposted buffer.
- Posted operations own their buffers until completion. Dropping a ticket or
  timing out an already posted receive detaches the waiter; that receive can
  still consume a message. Use `abort()` to retire the entire connection.
- The driver stops after the last handle and ticket are dropped. Dropping the
  driver closes the endpoint and wakes outstanding waiters with `Error::Closed`.

## Remote memory access

Use `FabricInfo::for_listen_rma` and `FabricInfo::for_connect_rma` on the
two peers, or `local_ipv4_rma()` to enumerate local interfaces. These queries
require `FI_EP_MSG`, messaging and bidirectional RMA. Ordinary message
queries do not enable remote access.

1. The target calls `ep.export(bytes, RemoteAccess::ReadWrite)?` with a
   nonempty `Vec<u8>`. Use `Read` or `Write` to grant only one permission.
2. Send `grant.descriptor().to_bytes()` to the peer through the application
   protocol. The 25 bytes contain a big-endian address, key and byte length
   (eight bytes each), then a permission byte (read = 1, write = 2).
   Protect the descriptor like a capability; it is not authenticated.
3. The initiator calls `RemoteRegion::from_bytes` and supplies a byte offset
   to `read` or `write`. Both check the advertised bounds and permissions.
   A READ fills exactly the requested buffer; a WRITE completion releases
   the source buffer but is not an application acknowledgment. No peer
   receive is consumed. The async API also provides `try_read` and `try_write`.
4. Retire the connection with `Endpoint::close` or `AsyncEndpoint::abort`
   before calling `grant.try_reclaim()`. A peer acknowledgment alone cannot
   release the allocation. Dropping the receipt leaves the registration live
   until connection retirement.

Each endpoint has a dedicated domain. Export uses a zero-based offset or
the allocation's virtual address according to `FI_MR_VIRT_ADDR`, and obtains
the actual key from the registration. Export is limited to TCP and RDMA CM
InfiniBand RC protocols. It relies on successful endpoint close stopping
inbound operations and successful MR deregistration ending access to storage.
The library retains the allocation on either failure and exposes no Rust
payload references while it is published.

Keep driving progress on the target. For synchronous endpoints, a pending
receive for a protocol acknowledgment can do this. The async driver services
exports even without local operations. See the [TCP and RXE tests](libfabric-io/tests/rma.rs)
for complete exchanges.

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
