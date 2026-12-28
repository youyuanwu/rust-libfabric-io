# Libfabric byte-stream protocols

Choose the same protocol on both peers of a fresh connected `FI_EP_MSG`
endpoint. The wire contract here is expressed in **libfabric operations**,
not provider packet headers. These rings are not compatible with native
`rdma-io` rings or Linux rsocket. There is no automatic protocol detection
or fallback. A message stream can mistake a ring token for application data.

| Protocol | Setup SEND | Data transfer | Flow control | Finish barrier |
|---|---|---|---|---|
| [SEND/RECV](send-recv.md) | None | Plain SEND | Reuse receive buffers after consumption | Acceptor sends DRAINED |
| [Credit ring](credit-ring.md) | 29 bytes, `LFC1` or `LFC2` | WRITE with CQ data into cyclic slots | Cumulative slot credits | Connector sends DRAINED, acceptor replies |
| [Read ring](read-ring.md) | 58 bytes, `LFR2` | WRITE with CQ data into a byte ring | READ consumed head and receive repost count | Connector reads READY |

See the [API examples](../../README.md#sendrecv-byte-streams) and
[stream tests](../../libfabric-io/tests/stream.rs). The diagrams show
one possible ordering. **Connector** and **acceptor** refer to connection
setup, not to which side writes or closes first.

## Endpoint and driver contract

- All streams require ordered SENDs (`FI_ORDER_SAS`), support for 64 KiB
  messages and no existing published regions. `Local` versus `Shared`
  does not change the wire. `Shared` requires `FI_THREAD_SAFE`.
- Drive `StreamDriver::run()` for busy polling, or `run_tokio()` with
  waitable queues. The driver owns both completion and protocol progress.
  Bound setup, I/O and shutdown with caller deadlines. An established
  endpoint does not imply that the peer has completed stream setup.
- Application I/O is an ordered byte stream. Writes may accept prefixes.
  Empty writes post nothing. A partial read preserves the suffix.
  `flush` waits for local data completion, not peer consumption. Read
  concurrently during large duplex writes to avoid filling both windows.
- `close` or `shutdown` seals writes, drains accepted bytes and completes
  local FIN. Continue receiving in the other direction. EOF follows peer
  FIN and all earlier bytes. The connector initiates disconnect only
  after the protocol's finish barrier. Check the driver result even
  after EOF. These markers do not certify an application or TLS shutdown.
- Dropping the stream abandons unread data and requests graceful shutdown.
  Aborting or dropping an unfinished driver is not graceful. A malformed
  event, failed operation or disconnect before the barrier fails the
  exchange. After the last completion sweep an unfinished exchange cannot
  wait for more completions. Do not replay a possibly accepted transfer.

## Queue and memory rules

The endpoint reserves a combined completion queue (CQ) before enabling it.
Dedicated SEND/RECV streams request the sum of their independently checked
[send and receive depths](send-recv.md#setup-and-capacity). For other endpoints,
let `D` be the smaller of the provider's transmit and receive depths and
the constructor's cap (128 for generic endpoints, 258 for dedicated read
rings). Those endpoints request `2*D` entries. RMA endpoints using
unsolicited WRITE notifications add 128 entries. The **stream** can use smaller independent
transmit and receive budgets. Do not confuse these with application depth.

Both rings use RMA discovery on Linux x86-64 or AArch64. Require
`FI_ORDER_WAW`, `FI_ORDER_WAS`, ordered WRITEs up to at least 64 KiB and
at least four bytes of CQ data. The individual specifications add further
restrictions. CQ words are numeric API values, not serialized token bytes.

### Region descriptor

Each descriptor is exactly 25 bytes. Byte ranges are half-open.

| Bytes | Encoding |
|---|---|
| `0..8` | Big-endian `u64` base address, zero for offset-based registration |
| `8..16` | Big-endian `u64` remote key |
| `16..24` | Big-endian `u64` capacity in bytes |
| `24` | Remote access: `01` read, `02` write, `03` read/write, `04` atomic |

Reject an unavailable key, zero or unrepresentable capacity, address
overflow, unknown access or a grant differing from the required access
and capacity. The rings use only `01` and `02`. A descriptor cannot prove
that the peer registered the claimed range or will respect ownership.
The reader copies out of published storage; it never borrows mutable
peer-written bytes. A notification is not a snapshot.

Keep pending buffers and registrations alive until completion or safe
endpoint retirement. Neither FIN nor a returned credit revokes remote
access. If closing cannot establish safe retirement, retain the storage.
Shared Tokio drivers offload retirement to bounded blocking jobs; local
and busy drivers retire inline. This does not change the peer protocol.

[Byte stream](../../libfabric-io/src/stream.rs) |
[Stream driver](../../libfabric-io/src/stream/driver.rs) |
[Endpoint ordering](../../libfabric-io/src/endpoint.rs) |
[CQ allocation](../../libfabric-io/src/queue.rs) |
[Descriptor codec and storage](../../libfabric-io/src/rma.rs)
