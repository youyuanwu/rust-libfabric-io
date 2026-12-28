# Libfabric SEND/RECV

[Protocol index](README.md) | [SEND/RECV](../../libfabric-io/src/stream/message.rs) |
[Shared driver](../../libfabric-io/src/stream/driver.rs) |
[Peer tests](../../libfabric-io/tests/stream.rs)

Use `Fabric::connect_stream(timeout, config)` and `Listener::accept_stream(timeout, config)` or their
`_fd` variants. Select `Local` or `Shared` at construction time. An
already connected endpoint cannot be converted to a SEND/RECV stream.
This is the only stream that needs no RMA discovery. It uses plain
untagged messages without CQ data. There is no token, length prefix,
version field, remote key or byte-order conversion.

## Setup and capacity

The dedicated constructors enable the endpoint, register the receive
window with the completion driver and post every receive before `fi_connect`
or `fi_accept`. On the acceptor this follows `FI_CONNREQ`. The driver
collects those same slots in posting order, including any that completed
before its first poll. A failed setup retires the endpoint rather than
continuing with a partial window.

Drive both directions concurrently. No receive-window size is sent
to the peer. Preposting changes local readiness only; a plain message
peer following the same FIN and DRAINED rules remains wire-compatible.

`SendRecvConfig` has independent send and receive pools. Counts must be
positive. Each slot holds 1 to 65,536 bytes (default 65,536); configure
each sender to fit the opposite receive buffer. There is no size negotiation.

| Resource | Default | `SendRecvConfig::for_depth(n)` |
|---|---:|---:|
| Send slots | 1 | `n + 1` |
| Base receive count `D` | 8 | `max(8, 2*n)` |
| Connector posted receives | 11 | `D + 3` |
| Acceptor posted receives | 10 | `D + 2` |

The extra full-size slots allow for a delayed repost, FIN and, on the
connector, DRAINED. They share the data FIFO, not a separate control lane.
Each provider queue must support its requested count. The combined CQ
reserves their sum. Each slot reuses its own local registration when
required. Larger windows reduce exhaustion risk but are not peer credits.

## Sender and receiver

| Before peer FIN | Interpretation |
|---|---|
| Nonempty SEND fitting the receive slot | Application data, even a single `02` |
| SEND of zero bytes | FIN for this direction |

**Sender:** gather up to the configured send size into the empty output slot. Returning
`n` means the stream owns that prefix, not that the peer received it.
There is one queued output slot. On successful posting, the driver rotates
in a spare and can pipeline further SENDs. A transient admission failure
leaves the queued bytes intact. A posted slot becomes reusable only after
local completion. After sealing, drain the queue and all posted payloads,
then send one empty message.

**Receiver:** collect the oldest posted receive first. Retain its slot
while any data remains unread. Consuming or discarding the last byte
returns the slot for reposting. Peer FIN ends data reception. The
connector reserves the next posted receive for DRAINED, which may have
arrived already. If none remains, it reposts the FIN slot for that marker.

## Example: a literal `02` followed by a reply

```text
Connector                                  Acceptor
post receives                              wait for request
fi_connect        -----------------------> post receives; fi_accept
                  FI_CONNECTED
start driver                               start driver
fi_send [02]  ---------------------------> application byte 0x02
fi_send []    ---------------------------> FIN
reply "OK"    <--------------------------- fi_send [4f 4b]
FIN           <--------------------------- fi_send []
DRAINED       <--------------------------- fi_send [02]
fi_shutdown   ---------------------------> observe disconnect
```

The acceptor sends exactly one DRAINED byte (`02`) only after completing
its own FIN and receiving the connector's FIN. It watches for disconnect
before posting DRAINED. The connector must finish its FIN and receive the
marker before initiating disconnect. DRAINED does not require the
application to consume the queued reply.

## Failure cases

Reject tagged messages, CQ data and an absent or malformed DRAINED
marker. Disconnect without FIN is an error, not an empty message. A
sender has no count of posted peer receives; unread data can exhaust
the receiver even if outbound SENDs have completed. Keep both drivers
and readers progressing and bound the wait for an unresponsive peer.
