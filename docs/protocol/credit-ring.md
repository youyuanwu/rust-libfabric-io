# Libfabric credit ring (LFC1 and LFC2)

[Protocol index](README.md) | [Runtime](../../libfabric-io/src/stream/credit.rs) |
[Wire codec](../../libfabric-io/src/stream/credit/wire.rs) |
[LFC2 reordering](../../libfabric-io/src/stream/credit/reorder.rs) |
[Peer tests](../../libfabric-io/tests/stream.rs)

Each direction circulates eight fixed payload slots. Unlike the native
verbs credit ring, **all messages after setup are `fi_writedata`**,
including credits, FIN and DRAINED. This keeps payloads and controls on
one ordered path even when a provider delivers WRITE notifications
separately from SEND completions.

## Setup and version selection

Use RMA discovery and `into_credit_ring()` or `into_shared_credit_ring()`
on both peers. In addition to the [common ordering requirements](README.md#queue-and-memory-rules),
select the version from the local provider before sending a token:

| Provider behavior | Version | Required CQ data |
|---|---|---:|
| RDMA CM InfiniBand RC with posted `FI_RX_CQ_DATA` receives, or strict receive completion order | `LFC1` | 4 bytes |
| `FI_PROTO_SOCK_TCP` with unsolicited WRITE notifications and no strict completion order | `LFC2` | 8 bytes |

Reject unsupported combinations. `LFC2` repairs **notification order**,
not unordered memory writes. There is no version negotiation.

1. Each endpoint publishes one remote-write-only region of `8 * 65536 + 1`
   bytes. Slots start at `i * 65536` for `i = 0..7`. Offset `524288` is
   a separate control byte. Each sender has eight private 64 KiB payload
   slots and a separate control slot for credit traffic.
2. Require stream depth 19 per direction: one setup receive, eight data
   notifications, eight possible credit advances, FIN and DRAINED.
   The driver posts the token receive first. With `FI_RX_CQ_DATA`, post
   18 zero-byte notification receives behind it. Otherwise collect
   unsolicited remote WRITE events from the endpoint.
3. Exchange one plain 29-byte SEND per peer: bytes `0..4` are ASCII
   `LFC1` or `LFC2`, `4..29` are the [25-byte descriptor](README.md#region-descriptor).
   Require matching magic, exact length, write-only access and size
   `524289`. Reject tags and CQ data on the token.

Example `LFC2` token with offset-based addressing and key `0x1234`:

```text
4c 46 43 32
00 00 00 00 00 00 00 00  00 00 00 00 00 00 12 34
00 00 00 00 00 08 00 01  02
```

## CQ words and ordering

| Low 32 bits | Meaning | Remote target and transfer |
|---|---|---|
| `1..=65536` | Data length | Next cyclic payload slot, that many bytes |
| `0x80000000 \| count` | Cumulative returned slots, low 31 bits | Control byte, one ignored byte |
| `0` | FIN | Control byte, one ignored byte |
| `65537` (`0x00010001`) | DRAINED | Control byte, one ignored byte |

Other words are invalid. Only data advances the cyclic slot index. Never
read the control byte to recover the event: the CQ word carries its meaning.

For `LFC1` use the low word directly. On posted RC, collect the receive
slots in posting order even if CQ entries arrive out of order. Repost each
ordinary notification before acting on it; DRAINED is final and is not
reposted.

For `LFC2`, set `cq_data = (sequence << 32) | word`. Start at zero per
direction and increment modulo `2^32` on each **accepted** WRITE, including
controls. A blocked submission does not reserve a sequence. The receiver
buffers `distance = (sequence - next) mod 2^32` only for `0..=17`.
Reject stale, duplicate pending or out-of-window entries. Apply only the
contiguous prefix. For example, if `next = 0`:

```text
arrival 1: 0x0000000100000000   sequence 1, FIN: hold
arrival 2: 0x0000000000000003   sequence 0, length 3: deliver slot 0, then FIN
```

## Flow control

**Sender:** begin with `sent = credited = 0`. Permit data only while
`(sent - credited) mod 2^31 < 8`. Each accepted data WRITE uses slot
`sent % 8` and increments `sent` modulo `2^31`. One short prefix still
consumes a whole slot. A local completion frees the source, not the
remote slot. No padding record is needed.

**Receiver:** retain each payload slot through its last byte. Consumption
or discard increments the returned count. While peer FIN has not arrived,
send changed counts cumulatively, coalescing multiple releases. On receipt
compute `delta = (count - credited) mod 2^31`; reject zero or more than
the outstanding data count. Reject a ninth unread slot or data after FIN.

## Shutdown

```text
Connector                                   Acceptor
WRITE FIN       --------------------------> stop new credit returns
stop new credits <------------------------- WRITE FIN
            finish in-progress credit WRITEs
WRITE DRAINED   --------------------------> observe connector DRAINED
                                             watch for disconnect
observe reply   <-------------------------- WRITE DRAINED
disconnect      --------------------------> retire
```

Seal writes, drain local payloads and complete FIN. Continue returning
credits for the opposite direction until peer FIN. Credits may follow
the sender's FIN. After both FINs and outstanding credit WRITEs, the
connector sends DRAINED first; the acceptor must wait for it before
replying. The connector waits for its own DRAINED completion and the reply
before disconnecting. There is no READY READ. Fail on premature DRAINED,
missing markers or disconnect before the exchange completes.
