# rust-libfabric-io

An independent Rust workspace for [libfabric](https://github.com/ofiwg/libfabric)
(OpenFabrics Interfaces). [libfabric-io](libfabric-io/) provides safe synchronous
and completion-based async messaging, byte streams, tagged transfers,
reliable datagrams, RMA and 64-bit atomics over
[libfabric-io-sys](libfabric-io-sys/), the raw C API.
[libfabric-io-tonic](libfabric-io-tonic/) adapts the three byte streams
for [tonic gRPC](#tonic-grpc).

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

On Ubuntu 24.04 with libfabric 1.17, opening a verbs domain while another
thread exits can crash the process in the native memory monitor. The
[workspace Cargo configuration](.cargo/config.toml) defaults
`FI_MR_CACHE_MONITOR=disabled` for Cargo commands run here. This disables
registration caching, not memory registration. Downstream applications using
this libfabric version should set the variable before starting the process;
the library does not modify the environment.

The workspace also sets `FI_UNIVERSE_SIZE=8` for its small test groups.
RxM sizes an internal verbs completion queue using this estimate; its default
can exceed RXE's queue limit and cause `fi_enable` to fail with `FI_EINVAL`.
Applications should set this according to their own process count.

## Local RXE benchmarks

[libfabric-io-bench](libfabric-io-bench/) builds `libfabric-bench-client` and
`libfabric-bench-server` in this workspace. No `rdma-io` checkout is required.
The Python 3 runner needs `rdma`, `ip`, `taskset`, two available physical cores
and an active RXE link with a global IPv4 address. It does not configure devices.

```sh
python3 libfabric-io-bench/local.py --build device=rxe0 \
  transport=send-recv,read-ring,credit-ring completion_mode=fd,busy-poll \
  connections=1,4 in_flight=4 payload=64,8192
```

Omit `--build` to reuse release binaries. The default is one read-ring
connection, dedicated FD progress, four outstanding 64-byte requests, two
seconds of warmup and three five-second measurements. Override `warmup`,
`duration` and `repeats` with `key=value` arguments. By default the runner
pins each process to a separate core. Each uses one Tokio worker and drives
its thread-local streams on a `LocalSet`. Connection setup and a preflight echo
precede measurement. The server exits after the requested connections drain.
Find JSON samples, logs, CSV and Markdown under `target/bench/local-rxe/`.

Compare execution models at the same CPU budget, then measure shared scaling
separately:

```sh
python3 libfabric-io-bench/local.py device=rxe0 threading=local,shared threads=1
python3 libfabric-io-bench/local.py device=rxe0 threading=shared threads=1,2 connections=4
```

The binaries accept `--threading local|shared` and `--threads N`. Local
uses one owner per process; shared schedules both drivers and echo tasks
on the Tokio worker pool. The runner reserves disjoint sets of N physical
cores for client and server. It groups results by worker count and threading
model, comparing against native only at the same worker count. This measures
the scheduler as well as the ownership model, not just locking overhead.

For an optional native v3 comparison, supply a directory containing prebuilt
`rdma-bench-client` and `rdma-bench-server` binaries:

```sh
python3 libfabric-io-bench/local.py --native-bin /path/to/target/release \
  backend=native,libfabric transport=read-ring completion_mode=fd,busy-poll
```

Read-ring uses a 4096-byte WRITE limit and depth 43 on both backends.
SEND/RECV buffering differs, as does credit-ring capacity (eight 64 KiB
slots here versus a seven-record window with 4096-byte WRITEs on native).
Compare end-to-end behavior, not isolated provider cost. RXE counters include
all link traffic, including setup, warmup and other processes.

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

Setup and synchronous handles are thread-local. Each synchronous endpoint processes one message at a time
using a private buffer and registers it when required by the domain.
`recv` returns the message length and changes the destination only on success.
An accept timeout leaves the listener usable. A completion timeout or error
retires the endpoint before releasing outstanding buffers. A send completion
does not guarantee the peer has consumed the message.

## Async messages

Connection setup is synchronous. Choose the ownership model per connection;
both are available in the same build, even without Tokio:

| Conversion | Submission handle | Completion driver |
|---|---|---|
| `into_local(depth)` or `into_async(depth)` | `AsyncEndpoint<Local>` | Drive on the owner thread |
| `into_shared(depth)` | `AsyncEndpoint<Shared>` (`Send + Sync`) | One movable `CompletionDriver<Shared>` |

Local is the default type parameter. It uses `Rc` and `RefCell` for the
operation registry. For a thread-per-core application, establish and drive
independent local connections on each thread. Shared requires the actual
domain to advertise `FI_THREAD_SAFE` (`endpoint.domain().supports_shared()`).
Other domains return `Error::Unsupported` on conversion. Shared handles can
post from multiple threads; one mutex per endpoint serializes registration,
posting, completion dispatch and retirement. Each CQ still has one polling
owner. Tickets and drivers can move between workers, and the wire protocol
does not depend on either peer's choice.

No worker thread is started by the library. With Tokio, use
`tokio::task::spawn_local(driver.run())` on a `LocalSet` for local mode or
`tokio::spawn(driver.run())` for shared mode. Retain the join handle, drop
all submission handles and tickets when done, and check the driver result.
Use `run_tokio()` instead for FD waits. For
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

- `driver.run()` works without Tokio. Both drivers read up to 16 CQ entries
  per provider call and process at most 32 per poll. `run()` busy-polls while
  operations are pending. `driver.run_tokio()` uses `fi_trywait` and the
  provider's event and completion FDs. Once armed, it uses event readiness
  rather than probing the connection manager after every CQ drain. Use an I/O-enabled Tokio runtime;
  the example also needs Tokio's `macros` feature.
- `depth` is a separate budget for transmits (SEND, READ, WRITE, atomics) and receives, up to
  `endpoint.max_async_depth()`. `send` and `recv` wait for admission and
  completion. `try_send` and `try_recv` post immediately and return a
  `Submitted` ticket or `TrySubmitError::WouldBlock` with the unposted buffer.
- Posted operations own their buffers until completion. Dropping a ticket or
  timing out an already posted receive detaches the waiter; that receive can
  still consume a message. Use `abort()` to retire the entire connection.
- The driver stops after the last handle and ticket are dropped. Dropping the
  driver closes the endpoint and wakes outstanding waiters with `Error::Closed`.

## SEND/RECV byte streams

Call `into_stream()` on each newly connected `FI_EP_MSG` endpoint. It
requires ordered SENDs, support for 64 KiB messages and no published regions.
It returns a `ByteStream` and a `StreamDriver` (also available under the
original names `SendRecvStream` and `SendRecvDriver`). Drive them concurrently
on the same thread. For a `ByteStream<Shared>` and `StreamDriver<Shared>`
that can run on different workers, use `into_shared_stream()`,
`into_shared_credit_ring()` or `into_shared_read_ring()` instead of the
corresponding local constructor. The same transport requirements and
shutdown rules apply. The stream driver handles both the byte protocol and
native completion queues; do not create a separate completion driver.

All three stream transports reuse private buffers, their local memory
registrations when required, and their completion state. The protocol and
CQ run in the same driver task, so steady-state stream operations do not need
individual completion channels. Ordinary endpoint submissions still return
the caller's original allocation and retain their independent ticket semantics.

The stream implements `futures_io::AsyncRead` and `AsyncWrite`, including
vectored writes. The `tokio` feature adds Tokio's I/O traits and FD waits.
For example, with a connection from `connect_fd` and Tokio's `io-util`,
`macros` and `time` features:

```rust
use libfabric_io::Endpoint;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn request(endpoint: Endpoint) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let (mut stream, driver) = endpoint.into_stream()?;
    let io = async move {
        stream.write_all(b"hello").await?;
        stream.shutdown().await?;
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await?;
        std::io::Result::Ok(reply)
    };
    let (reply, progress) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(io, driver.run_tokio())
    }).await?;
    progress?;
    Ok(reply?)
}
```

The server can read until EOF before writing its reply. Use `driver.run()`
for runtime-independent busy polling. Both modes use up to eight 64 KiB
slots per direction (1 MiB total at full depth), capped by the endpoint's
queue depth. The driver preposts the receive window and reposts each slot
only after the application consumes or discards its last byte. It accepts
one queued message at a time and can pipeline sends in the remaining slots.
Writes may accept a prefix;
reads preserve unread bytes across calls. Keep reading while writing large
requests in both directions to avoid exhausting the receive windows.

- `flush()` waits for accepted data to complete locally, not for peer reads.
- Tokio `shutdown()` or futures `close()` seals writes on the first poll,
  drains accepted bytes and sends FIN. It does not wait for the peer's FIN.
- Dropping the stream requests graceful shutdown and discards unread data.
  Keep driving the connection. `stream.abort()` or dropping an unfinished
  driver stops the exchange instead. Bound the wait for an unresponsive peer.
- The wire uses plain SENDs, without a length prefix. An empty SEND is FIN;
  applications writing an empty slice send nothing. After both FINs the
  acceptor sends one byte `0x02` (DRAINED), then the connector disconnects.
  A disconnect without FIN is an error, not EOF.

See the [stream tests](libfabric-io/tests/stream.rs) for TCP and RXE examples.

## Credit-controlled RMA byte streams

Use `FabricInfo::for_listen_rma` and `FabricInfo::for_connect_rma`, then
replace `endpoint.into_stream()?` in the example above with
`endpoint.into_credit_ring()?` **on both peers**. The same stream traits,
driver modes, half-close and release semantics apply. Drive setup and I/O
concurrently with a caller-owned timeout. There is no protocol fallback.

Each endpoint publishes eight 64 KiB slots and one control byte. A nonempty
write uses one slot, even for a short prefix. Eight private 64 KiB send
slots allow the driver to pipeline WRITEs, recycling each source only on
local completion. It can fill all eight remote slots without a credit round
trip. Partial reads retain the slot. Consuming
or discarding the last byte returns credit; local WRITE completion does not.
Keep reads progressing during large full-duplex writes.

The `LFC1` wire protocol is specific to this library, not compatible with
verbs `rdma-io` rings:

- Each peer sends `LFC1` followed by a 25-byte write-only region descriptor.
  Subsequent events all use ordered `fi_writedata`, including controls.
  TCP delivers unsolicited events; `FI_RX_CQ_DATA` endpoints prepost and
  replenish notification receives before spending or returning credit.
- CQ data `1..=65536` gives the payload length in the next cyclic slot.
  Controls write one ignored byte outside the slots: bit 31 marks a
  cumulative credit count modulo 2^31, zero is FIN, and 65537 is DRAINED.
  After both FINs and outstanding credit sends complete, the connector
  sends DRAINED, the acceptor replies with DRAINED, and the connector
  disconnects. Unread slots remain available after successful retirement.

Requires Linux x86-64 or AArch64, ordered connected RMA, at least four
bytes of CQ data and queue depth 19. On RDMA CM InfiniBand RC with
`FI_RX_CQ_DATA`, both rings consume receive slots in posting order, even
when completions arrive out of order. This path does not require the
deprecated `FI_ORDER_STRICT` completion attribute. Other paths, including
unsolicited TCP notifications, still require strict receive completion order.

Both rings were tested on RXE and Azure MANA with libfabric 1.17 and 2.1.
On MANA, FD polling also needs the independent
[rdma-core idle CQ rearm fix](https://github.com/linux-rdma/rdma-core/commit/2e9811b6e7feaa33db8b65ca652a6cbccbe7ce11)
on both hosts. Busy polling does not use CQ notifications.

The library holds its own heap allocation through each checked copy into
the caller's buffer. TCP uses Linux `process_vm_readv` on the **current
process** because a provider thread may be writing concurrently. Restricting
that syscall can cause reads to fail. RDMA CM InfiniBand RC assumes coherent
device or kernel writes and uses volatile loads. Neither path borrows the
published payload or guarantees a snapshot if the peer overwrites it.
The [registration retirement assumptions](#remote-memory-access) still
apply.

## Pipelined read-ring streams

Use RMA discovery and `endpoint.into_read_ring()?` on both ends of a fresh
RDMA CM InfiniBand RC connection. Drive the returned `StreamDriver` as in
the SEND/RECV example. A write waits for setup, then gathers up to 4096
bytes directly into a reusable registered send slot and posts a WRITE with
CQ data. A pending write retains no caller bytes. `flush` waits for local
WRITE completions, not peer consumption.

This mode requires Linux x86-64 or AArch64, matching native byte order,
virtual-address MRs, ordered WRITEs and SEND-after-WRITE, 32-bit
`FI_RX_CQ_DATA` notifications on preposted receives and depth 45 or greater.
It assumes coherent, **untorn aligned four-byte remote READs** during CPU
updates. Libfabric has no capability bit for this property. The sender
rejects samples outside the ring or between record boundaries, but cannot
detect a torn value that looks like a valid boundary. TCP is rejected;
use the credit ring there instead.

- The `LFR1` token contains a native-endian `u32` value of 1 and two
  25-byte descriptors: a write-only 64 KiB payload ring and a separate
  read-only eight-byte control region. Each peer posts the token receive
  and 44 notification receives before sending its token. The driver reposts
  the same registered notification slots, including the one-byte FIN storage.
- The WRITE notification encodes `offset << 16 | length`. A zero-length
  WRITE skips the remaining suffix on wrap. The reader copies out of the
  registered ring as above and publishes the consumed head at control
  offset zero only across fully released records, including padding.
- The sender reserves a one-byte gap and 128 extra bytes. It pipelines
  WRITEs while one four-byte head READ is outstanding, refreshing on byte
  pressure or when fewer than two more equal-sized payloads would fit.
  The 43-entry pipeline reserves space for padding, data and a READ.
  When this guard blocks a write, a head READ also provides a wakeup even
  if the head hasn't moved. There are no credit messages or polling timers.
- Shutdown drains accepted WRITEs and the outstanding READ before sending
  a plain one-byte FIN (`0x01`). After both FINs the acceptor publishes
  `u32::MAX` at control offset four. The connector reads that READY word
  before disconnecting. EOF and local write shutdown do not wait for READY.

## Tonic gRPC

`libfabric-io-tonic` provides a Tower client connector and server incoming
stream for tonic 0.14. It enables Tokio in `libfabric-io`; the core crate
still builds without Tokio when used independently.

Call `FabricStream::new(endpoint, protocol)` on the thread that owns a
fresh connection. Use `Protocol::SendRecv`, `CreditRing` or `ReadRing` on
both peers, with the discovery and provider requirements described above.
Only the returned `FabricStream` can move between threads. Drive the
`FabricDriver` on its owner thread with `run()` (busy) or `run_tokio()`
(`connect_fd` / `accept_fd`). No adapter spawns a task or thread.

Alternatively, `FabricStream::new_shared(endpoint, protocol)` returns the
same tonic-facing type backed directly by a shared byte stream, plus a
movable `StreamDriver<Shared>`. This path needs `FI_THREAD_SAFE`, avoids
the duplex pipe and flushes through local transport completion. Both modes
use the same connector, incoming channel and connection metadata.

- **Client:** `let (connector, mut requests) = FabricConnector::channel();`
  Pass `connector` to tonic's `Endpoint::connect_with_connector` using a
  numeric IP and explicit port, e.g. `http://[::1]:50051`. Service
  `requests.recv().await` concurrently, including on reconnect. Each
  request needs a fresh connection. Forward setup errors with `respond`
  rather than dropping the request.
- **Server:** `let (accepted, streams) = libfabric_io_tonic::incoming();`
  Pass `streams` to `Server::serve_with_incoming` and hand off each stream
  with `accepted.send(Ok(stream)).await?`. Drop all senders to stop admission.
  Handlers can read `FabricConnectInfo` from request extensions for the
  local and remote socket addresses.

For example, this handles a single client request on a dedicated owner
thread with a caller-supplied function that selects and connects a provider:

```rust
use libfabric_io::Endpoint;
use libfabric_io_tonic::{ConnectRequest, FabricStream, Protocol};
use std::{io, net::SocketAddr};

async fn serve_request(
    request: ConnectRequest,
    connect_fd: impl FnOnce(SocketAddr) -> libfabric_io::Result<Endpoint>,
) -> io::Result<()> {
    let connection = connect_fd(request.address())
        .and_then(|ep| FabricStream::new(ep, Protocol::SendRecv));
    match connection {
        Ok((stream, driver)) => {
            request.respond(Ok(stream))?;
            driver.run_tokio().await
        }
        Err(error) => request.respond(Err(error)),
    }
}
```

Connection setup is synchronous. Do not block a thread driving active
connections in `accept` or `connect`. Keep each driver running through
shutdown, check its result and bound waits with an application deadline.
The local adapter copies bytes through a bounded in-memory pipe (64 KiB per
direction). Flush means admission to this pipe, not native completion;
shutdown waits for local FIN. Dropping the driver before peer FIN reports
an aborted read rather than clean EOF.

The [gRPC integration tests](libfabric-io-tonic/tests/grpc.rs) run concurrent
protobuf echoes on a multithreaded Tokio runtime over TCP and RXE.

## Tagged messages

Use `FabricInfo::for_listen_tagged` and `FabricInfo::for_connect_tagged` for
connected endpoints, or use the reliable datagram queries below. These
profiles request both `FI_MSG` and `FI_TAGGED` with 64 independently maskable
tag bits. Ordinary message discovery does not require tagged support.

`send_tagged` sends a message with a `u64` tag. `recv_tagged` matches when
`sent_tag & !ignore == requested_tag & !ignore`. Use `0` for exact matching
or `u64::MAX` to accept any tag. Tagged and ordinary receives match separate
message queues. `ReceiveInfo::tag` (synchronous) and `Received::tag` (async)
carry the actual matched tag, including ignored bits. `Some(0)` is distinct
from an untagged message.

## Reliable datagrams

`FI_EP_RDM` needs no listener or explicit connection. Use `for_rdm` to bind
a specific IP address or `local_ipv4_rdm()` to enumerate local interfaces.
Exchange the bound addresses out of band and register peers at each end:

```rust
use libfabric_io::{Endpoint, FabricInfo};
use std::net::SocketAddr;

fn bind(local: SocketAddr) -> Result<Endpoint, Box<dyn std::error::Error>> {
    let info = FabricInfo::for_rdm(local)?
        .into_iter()
        .find(|info| info.provider_name() == c"tcp;ofi_rxm")
        .ok_or("TCP/RxM provider unavailable")?;
    let endpoint = info.open()?.bind_rdm()?;
    println!("Bound to {}", endpoint.local_addr()?);
    Ok(endpoint)
}
```

- `add_peer(addr)` inserts a destination into this endpoint's address vector.
  Repeated insertion is idempotent. Peers remain registered until close.
- Use `send_to` or `send_tagged_to` with a registered address. `recv_from`
  (synchronous), `recv` (async) and `recv_tagged` receive from any peer;
  `source` is `Some(addr)` when the provider identifies a registered sender.
- `into_async` uses the same driver and ticket budgets as connected endpoints.
  Use `bind_rdm_fd` for Tokio FD waits. RxM establishes connections lazily;
  the driver must run on both sides. Immediate submissions can return
  `WouldBlock` during setup. Synchronous operations drive retries and
  completion within one timeout.

See the [tagged and datagram tests](libfabric-io/tests/tagged.rs) for
connected sockets, TCP/RxM and RXE/RxM exchanges.

## Remote memory access

Use `FabricInfo::for_listen_rma` and `FabricInfo::for_connect_rma` on the
two peers, or `local_ipv4_rma()` to enumerate local interfaces. These queries
require `FI_EP_MSG`, messaging and bidirectional RMA. Ordinary message
queries do not enable remote access.

1. The target calls `ep.export(bytes, RemoteAccess::ReadWrite)?` with a
   nonempty `Vec<u8>`. Use `Read` or `Write` to grant only one permission.
2. Send `grant.descriptor().to_bytes()` to the peer through the application
   protocol. The 25 bytes contain a big-endian address, key and byte length
   (eight bytes each), then an access tag (read = 1, write = 2, read/write = 3,
   atomic = 4).
   Protect the descriptor like a capability; it is not authenticated.
3. The initiator calls `RemoteRegion::from_bytes` and supplies a byte offset
   to `read` or `write`. Both check the advertised bounds and permissions.
   A READ fills exactly the requested buffer; a WRITE completion releases
   the source buffer but is not an application acknowledgment. No peer
   receive is consumed by plain READ or WRITE. The async API also provides
   `try_read` and `try_write`.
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

## Remote completion data

`send_with_data` and `write_with_data` attach a host-order `u64` to the
peer's completion. The async API also offers `try_send_with_data` and
`try_write_with_data`. Values that do not fit `domain().cq_data_size()` bytes
are rejected before posting. Zero is distinct from missing data.

- For SEND, use synchronous `recv_with_data` or async `recv` and inspect
  `Received::cq_data` for `Some(CqData::Send(value))`.
- For an expected WRITE notification, `recv_write_data` works on either
  transport. When `domain().write_data_requires_recv()` is true, it posts a
  zero-byte receive. The next transfer must be a WRITE with data, not a SEND.
- When mixing messages and writes on a receive-consuming transport (e.g. RXE),
  a posted receive can instead return `Some(CqData::Write(value))` with
  length zero. Only the exported region changes. A plain synchronous `recv`
  reports this as `Error::RemoteWrite(value)`.
- On transports without `FI_RX_CQ_DATA` (e.g. TCP), WRITE notifications do
  not consume receives. The driver queues up to 128 of them in order, even
  while waiting for other operations. Drain them with `recv_write_data`;
  overflow retires the endpoint with `Error::NotificationOverflow`.

The tested TCP provider supports eight data bytes and RXE supports four.
Notifications do not revoke remote access or permit early reclamation.

## Remote atomics

Use `FabricInfo::for_listen_atomic` and `FabricInfo::for_connect_atomic` on
the two peers, or `local_ipv4_atomic()` for local discovery. These queries
require messaging, RMA and `FI_ATOMIC`. Endpoint setup checks native support
for both `FI_UINT64` operations. There is no read/modify/write emulation.

The target exports one or more aligned, native-endian `u64` words with
`RemoteAccess::Atomic`, for example
`ep.export(10u64.to_ne_bytes().to_vec(), RemoteAccess::Atomic)?`.
Exchange the descriptor as for RMA. Offsets are **bytes**, must be multiples
of eight, and must leave room for a full word.

```rust
use libfabric_io::{AsyncEndpoint, RemoteRegion, Result};

async fn update(ep: &AsyncEndpoint, remote: RemoteRegion) -> Result<()> {
    let old = ep.compare_and_swap(remote, 0, 10, 42).await?;
    if old == 10 {
        let before_add = ep.fetch_and_add(remote, 0, 1).await?;
        println!("Value before increment: {before_add}");
    }
    Ok(())
}
```

Both operations return the previous value, including on a failed comparison.
Addition wraps modulo 2^64. Synchronous methods take a final timeout.
`try_compare_and_swap` and `try_fetch_and_add` return `Submitted<u64>` or
`TrySubmitError::WouldBlock(())` when full. The Rust API keeps atomic and
ordinary RMA grants distinct. The underlying MR needs remote read and write
access; the access tag is not a hardware-enforced atomic-only permission.

The `sockets` provider supports these operations on Ubuntu's libfabric 1.17;
the `tcp` provider does not. Verbs RC requires libfabric **2.2 or newer**:
[older versions](https://github.com/ofiwg/libfabric/blob/v2.1.0/prov/verbs/src/verbs_ep.c)
use the operand addresses as values even when capability checks succeed.
Discovery excludes that transport on affected runtimes. The
[2.2 implementation](https://github.com/ofiwg/libfabric/blob/v2.2.0/prov/verbs/src/verbs_ep.c)
reads the operand values. See the [atomic tests](libfabric-io/tests/atomic.rs)
for sockets and RXE exchanges.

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
