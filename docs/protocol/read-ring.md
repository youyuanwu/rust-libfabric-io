# Libfabric read ring (LFR2)

[Protocol index](README.md) | [Setup and shutdown](../../libfabric-io/src/stream/read.rs) |
[Wire codec](../../libfabric-io/src/stream/read/wire.rs) |
[Sender](../../libfabric-io/src/stream/read/sender.rs) |
[Window accounting](../../libfabric-io/src/stream/read/window.rs) |
[Receiver](../../libfabric-io/src/stream/read/receive.rs) |
[Control memory](../../libfabric-io/src/rma.rs) |
[Peer tests](../../libfabric-io/tests/stream.rs)

Each direction WRITEs into a 64 KiB byte ring. The sender learns which
bytes it may reuse and how many notifications it may send from one
eight-byte READ. **Reposting a receive does not release payload bytes.**
There are no reverse credit messages or payload READs.

## Setup and capacity

Use RMA discovery. In addition to the [common requirements](README.md#queue-and-memory-rules),
require `FI_PROTO_RDMA_CM_IB_RC`, virtual-address memory regions,
`FI_RX_CQ_DATA`, SEND-after-WRITE ordering (`FI_ORDER_SAW`), matching
native byte order and coherent aligned control words. TCP is unsupported.

| Entry point on each peer | Advertised window `W_local` | Notification receives including FIN | Stream depth per direction |
|---|---:|---:|---:|
| `connect_read_ring` / `accept_read_ring` or their `_fd` variants | 256 | 257 | 258 |
| `into_read_ring` / `into_shared_read_ring` on an established endpoint | 43 | 44 | 45 |

Both paths speak LFR2 and can interoperate. The window excludes the
setup token and FIN. Dedicated endpoints require 516 combined CQ entries.
The conversion path uses the existing endpoint's CQ; it cannot enlarge it
or post a receive before establishment.

```text
Connector                                    Acceptor
fi_enable                                    fi_listen
post 58-byte RECV
fi_connect        -------------------------> FI_CONNREQ
                                             fi_enable
                                             post 58-byte RECV
                  <------------------------- fi_accept
FI_CONNECTED                                 FI_CONNECTED
    each publishes regions, adopts its original token receive
    and posts W_local + 1 notification receives
SEND LFR2 token   -------------------------> collect and validate
collect and validate <---------------------- SEND LFR2 token
```

The diagram shows the dedicated path. Each peer preposts before its
**own** CM call; the acceptor first needs a connection request. A token
can complete before the stream driver polls. Adopt the original receive
and its completion context exactly once. With an established endpoint,
post the token receive when the driver starts instead; an early peer SEND
can encounter an empty receive queue. In both paths post the notification
receives before sending the token, and finish the exchange before data I/O.

Each notification uses a distinct byte of one pool, registered once
when local registration is required. Preserve each slot's CQ identity.
Keep the pool alive while any receive may still reference it. The sender
reuses an eight-byte READ destination and allocates 4 KiB source slots
as needed for pipelined WRITEs.

## Token and control words

Exchange exactly one plain 58-byte SEND per direction. No tag or CQ data.
Descriptors use the [big-endian region format](README.md#region-descriptor).

| Bytes | Encoding |
|---|---|
| `0..4` | ASCII `LFR2` |
| `4..6` | Native-endian `u16` value 1, to detect a byte-order mismatch |
| `6..8` | Big-endian `u16` notification window, 3 to 65,535 |
| `8..33` | Remote-write-only payload descriptor, 65,536 bytes |
| `33..58` | Remote-read-only control descriptor, 12 bytes |

Reject `LFR1`, wrong byte order, malformed descriptors, equal keys,
overlapping ranges or a control base not aligned to four bytes. Example
on a little-endian host with 256 slots, payload at `0x100000` (key
`0x1234`) and control at `0x200000` (key `0x5678`):

```text
4c 46 52 32  01 00  01 00
00 00 00 00 00 10 00 00  00 00 00 00 00 00 12 34
00 00 00 00 00 01 00 00  02
00 00 00 00 00 20 00 00  00 00 00 00 00 00 56 78
00 00 00 00 00 00 00 0c  01
```

The control region contains three zero-initialized native-endian `u32`s:
consumed byte head at `0..4`, cumulative successful repost count at
`4..8`, and acceptor READY at `8..12`. Publish each independently with
aligned release stores. A feedback READ need not be an atomic snapshot,
but each word must be coherent and untorn. Libfabric does not advertise
this guarantee; range checks cannot detect every plausible torn value.

## Data notifications

Use `fi_writedata` with numeric CQ data `(offset << 16) | length`.
The high 16 bits of this 32-bit word are the byte offset, the low 16
bits the payload length. The provider-reported WRITE length must match.
Consume notifications in posted receive order.

| Example CQ data | Interpretation |
|---|---|
| `0xfff00000` | Zero-byte WRITE at offset 65,520: skip 16 bytes to wrap |
| `0x00000040` | Write 64 bytes at offset zero |

The example consumes two notifications and 80 ring bytes but delivers
only 64 bytes. An exact-end WRITE needs no padding. Reject unexpected
offsets, lengths above 4,096, a span crossing the end, zero-length at
offset zero or occupancy above 65,407 bytes.

**Receiver:** after validating the notification, successfully repost
its slot before committing the record and incrementing the repost count
modulo `2^32`. Do not count initial posts, FIN or failed reposts. Retain
unread payload. Publish the head only across whole consumed or discarded
records, skipping padding once all earlier records have been released.

## Sender and feedback

Start with an empty ledger and zero counters. Let `W` be the **peer's**
advertised window. Reserve a one-byte gap and 128 more bytes.

```text
free      = 65407 - ((tail + 65536 - head) % 65536)
debt      = (sent - seen_reposted) mod 2^32
available = W - debt
```

Require `outstanding_writes + outstanding_read + 3 <= 43`, a source
slot, enough bytes including padding and one notification per WRITE.
Reserve both notifications before a padded wrap. Append one span and
increment `sent` per accepted WRITE. If only padding posts, retain it
and retry the data at zero. Completion returns local storage only.

Request feedback on queue, byte or notification pressure. After a write,
also refresh if `available <= floor(W / 4)` (64 for a dedicated peer)
or `free < 2 * length`. Allow cached capacity to be used during the one
outstanding READ. Retry transient rejection through the driver. Wake the
writer on completion even when neither value changed.

READ eight bytes at offset zero. Before applying either word, require
the wrapping repost advance to be no larger than `debt`, and the head
to be in range and unchanged or exactly at a posted span boundary in
the current ledger. Retire only that byte prefix. For example, after
one 64-byte record, `(head=0, reposted=1)` returns a notification but
no bytes. A later `(64, 1)` releases 64 bytes without returning a second
notification. Invalid feedback is terminal.

## Shutdown

Seal writes, stop new refreshes, drain accepted WRITEs and the pending
READ, then send a **plain one-byte SEND `01`**. Do not wait for all peer
credits or consumed bytes. Continue receiving until peer FIN. After both
FINs and local FIN completion, the acceptor watches for disconnect and
stores `0xffffffff` at byte 8. The connector READs four bytes at **offset
8**, retries zero, disconnects on `0xffffffff` and rejects any other
value. Never interpret a wrapped repost count as READY. There is no
DRAINED exchange. A malformed FIN or premature disconnect is an error.
