use futures_util::FutureExt;
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use libfabric_io::{Endpoint, FabricInfo};
use std::ffi::CStr;
use std::io::{ErrorKind, IoSlice};
use std::net::SocketAddr;
use std::time::Duration;

type Result = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;
const WAIT: Duration = Duration::from_secs(5);

fn run(work: impl Future<Output = Result>) -> Result {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(WAIT, work).await? })
}

fn pair(
    provider: &'static CStr,
    fd: bool,
    client: impl AsyncFnOnce(Endpoint) -> Result + Send,
    server: impl AsyncFnOnce(Endpoint) -> Result,
) -> Result {
    let info = if provider == c"verbs" {
        let Some(info) = FabricInfo::local_ipv4()?.into_iter().find(|info| {
            info.provider_name() == provider && info.domain_name().to_bytes().starts_with(b"rxe")
        }) else {
            tracing::warn!("SKIPPED: stream test requires a local RXE verbs provider");
            return Ok(());
        };
        info
    } else {
        FabricInfo::for_listen(SocketAddr::from(([127, 0, 0, 1], 0)))?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("TCP loopback")
    };
    let mut listener = info.open()?.listen()?;
    let addr = listener.local_addr()?;
    std::thread::scope(|scope| {
        let peer = scope.spawn(move || -> Result {
            let fabric = FabricInfo::for_connect(addr)?
                .into_iter()
                .find(|info| info.provider_name() == provider)
                .expect("matching provider")
                .open()?;
            let ep = if fd {
                fabric.connect_fd(WAIT)?
            } else {
                fabric.connect(WAIT)?
            };
            run(client(ep))
        });
        let ep = if fd {
            listener.accept_fd(WAIT)?
        } else {
            listener.accept(WAIT)?
        };
        let result = run(server(ep));
        let client_result = peer.join().unwrap();
        result?;
        client_result
    })
}

async fn request(ep: Endpoint) -> Result {
    let (mut stream, driver) = ep.into_stream()?;
    let io = async move {
        assert_eq!(stream.read(&mut []).await?, 0);
        assert_eq!(stream.write(&[]).await?, 0);
        stream.write_all(&[2]).await?;
        // The first write owns the only send slot until the driver runs.
        assert!(stream.write(b"cancelled").now_or_never().is_none());
        assert!(stream.flush().now_or_never().is_none());
        let parts = [
            IoSlice::new(b"hello"),
            IoSlice::new(b""),
            IoSlice::new(b" world"),
        ];
        assert_eq!(stream.write_vectored(&parts).await?, 11);
        stream.write_all(&vec![37; 150_000]).await?;
        stream.flush().await?;
        assert!(stream.close().now_or_never().is_none());
        assert_eq!(
            stream.write(b"sealed").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        stream.close().await?;
        stream.close().await?;
        assert_eq!(
            stream.write(b"late").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        let mut reply = [0; 2];
        stream.read_exact(&mut reply).await?;
        assert_eq!(&reply, b"re");
        let mut rest = Vec::new();
        stream.read_to_end(&mut rest).await?;
        assert_eq!(rest, b"ply");
        assert_eq!(stream.read(&mut reply).await?, 0);
        Result::Ok(())
    };
    let (io, progress) = tokio::join!(io, driver.run());
    progress?;
    io
}

async fn respond(ep: Endpoint) -> Result {
    let (mut stream, driver) = ep.into_stream()?;
    let io = async move {
        let mut data = Vec::new();
        stream.read_to_end(&mut data).await?;
        assert_eq!(&data[..12], b"\x02hello world");
        assert_eq!(data.len(), 150_012);
        assert!(data[12..].iter().all(|&byte| byte == 37));
        stream.write_all(b"reply").await?;
        // Releasing the handle still drains accepted bytes and completes the close.
        drop(stream);
        Result::Ok(())
    };
    let (io, progress) = tokio::join!(io, driver.run());
    progress?;
    io
}

#[test]
fn tcp_half_close_and_partial_reads() -> Result {
    pair(c"tcp", false, request, respond)
}

#[test]
fn verbs_half_close_and_partial_reads() -> Result {
    pair(c"verbs", false, request, respond)
}

#[test]
fn release_drains_unread_peer_data() -> Result {
    pair(
        c"tcp",
        false,
        async |ep| {
            let (stream, driver) = ep.into_stream()?;
            drop(stream);
            driver.run().await?;
            Ok(())
        },
        async |ep| {
            let (mut stream, driver) = ep.into_stream()?;
            let io = async move {
                for _ in 0..32 {
                    stream.write_all(b"discard").await?;
                }
                stream.close().await
            };
            let (io, progress) = tokio::join!(io, driver.run());
            progress?;
            io?;
            Ok(())
        },
    )
}

#[test]
fn disconnect_without_fin_is_not_eof() -> Result {
    pair(
        c"tcp",
        false,
        async |ep| {
            ep.close()?;
            Ok(())
        },
        async |ep| {
            let (mut stream, driver) = ep.into_stream()?;
            let mut buf = [0; 1];
            let (read, progress) = tokio::join!(stream.read(&mut buf), driver.run());
            assert!(progress.is_err());
            assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
            Ok(())
        },
    )
}

#[test]
fn cancellation_and_explicit_abort_fail_stream_io() -> Result {
    pair(
        c"tcp",
        false,
        async |ep| {
            let (mut stream, driver) = ep.into_stream()?;
            let mut buf = [0; 1];
            assert!(stream.read(&mut buf).now_or_never().is_none());
            drop(driver);
            assert_eq!(
                stream.read(&mut buf).await.unwrap_err().kind(),
                ErrorKind::ConnectionAborted
            );
            Ok(())
        },
        async |ep| {
            let (mut stream, driver) = ep.into_stream()?;
            stream.abort();
            assert!(driver.run().await.is_err());
            assert_eq!(
                stream.flush().await.unwrap_err().kind(),
                ErrorKind::BrokenPipe
            );
            Ok(())
        },
    )
}

#[cfg(feature = "tokio")]
async fn duplex(ep: Endpoint) -> Result {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (stream, driver) = ep.into_stream()?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    let send = async move {
        let payload = vec![0x5a; 80_000];
        let n = writer
            .write_vectored(&[IoSlice::new(&payload[..10]), IoSlice::new(&payload[10..])])
            .await?;
        assert_eq!(n, 64 * 1024);
        writer.write_all(&payload[n..]).await?;
        writer.shutdown().await
    };
    let recv = async move {
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await?;
        assert_eq!(data, vec![0x5a; 80_000]);
        std::io::Result::Ok(())
    };
    let (sent, received, progress) = tokio::join!(send, recv, driver.run_tokio());
    progress?;
    sent?;
    received?;
    Ok(())
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_full_duplex_fd() -> Result {
    pair(c"tcp", true, duplex, duplex)
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_verbs_full_duplex_fd() -> Result {
    pair(c"verbs", true, duplex, duplex)
}
