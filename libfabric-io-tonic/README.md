# libfabric-io-tonic

Run tonic gRPC over [libfabric-io](../README.md) SEND/RECV or read-ring
byte streams. Both peers must choose the same stream protocol. Use a
compatible RDMA provider for read-ring; the TCP provider supports SEND/RECV.

## Build

Install the [libfabric build dependencies](../README.md#build-and-test).
From the workspace root:

```sh
cargo build --locked -p libfabric-io-tonic
FI_PROVIDER=tcp cargo test --locked -p libfabric-io-tonic --test grpc
```

## Serve an accepted connection

Pass the receiver from `incoming()` to tonic's `Server::serve_with_incoming`.
For each accepted connection, hand the stream to tonic and run the driver
on its owner thread. This example takes a local stream created with a
waitable constructor such as `accept_stream_fd`.

```rust
use libfabric_io::{ByteStream, StreamDriver};
use libfabric_io_tonic::FabricStream;
use std::io;
use tokio::sync::mpsc::Sender;

async fn hand_off(
    accepted: &Sender<io::Result<FabricStream>>,
    pair: (ByteStream, StreamDriver),
) -> Result<(), Box<dyn std::error::Error>> {
    let (stream, driver) = FabricStream::new(pair)?;
    accepted.send(Ok(stream)).await?;
    driver.run_tokio().await?;
    Ok(())
}
```

`FabricStream::new` returns a movable stream and a thread-local `FabricDriver`.
Use `run_tokio()` on an I/O-enabled Tokio runtime or `run()` for busy polling. With an
`FI_THREAD_SAFE` domain, `FabricStream::new_shared` accepts a shared pair
and returns a movable stream driver without the local bridge.

## Connect a client

Pass the connector from `FabricConnector::channel()` to tonic's
`Endpoint::connect_with_connector`. Use a numeric IP and explicit port.
Service the request receiver concurrently, opening a fresh stream for each
request, including reconnects. Return the stream or setup error through
`ConnectRequest::respond`.

The adapters do not spawn tasks. Keep drivers running until the connections
retire and check their results. See the [client handoff](../README.md#tonic-grpc)
and [end-to-end gRPC tests](tests/grpc.rs).
