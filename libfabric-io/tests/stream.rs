use futures_util::FutureExt;
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use libfabric_io::{
    ByteStream, Endpoint, Error, Fabric, FabricInfo, Listener, Local, RemoteAccess, RemoteRegion,
    SendRecvConfig, Shared, StreamDriver, Threading,
};
use std::ffi::CStr;
use std::io::{ErrorKind, IoSlice};
use std::net::SocketAddr;
use std::time::Duration;

type Result = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;
type Connection<M = Local> = (ByteStream<M>, StreamDriver<M>);
const WAIT: Duration = Duration::from_secs(5);

fn run(work: impl Future<Output = Result>) -> Result {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(WAIT, work).await? })
}

fn message_pair<C: Threading, S: Threading>(
    provider: &'static CStr,
    fd: bool,
    client: impl AsyncFnOnce(Connection<C>) -> Result + Send,
    server: impl AsyncFnOnce(Connection<S>) -> Result,
) -> Result {
    endpoints(
        provider,
        false,
        async move |fabric| {
            let pair = if fd {
                fabric.connect_stream_fd(WAIT, SendRecvConfig::for_depth(4)?)?
            } else {
                fabric.connect_stream(WAIT, SendRecvConfig::default())?
            };
            client(pair).await
        },
        async move |mut listener| {
            let pair = if fd {
                listener.accept_stream_fd(WAIT, SendRecvConfig::for_depth(4)?)?
            } else {
                listener.accept_stream(WAIT, SendRecvConfig::default())?
            };
            server(pair).await
        },
    )
}

fn ring_pair(
    provider: &'static CStr,
    fd: bool,
    client: impl AsyncFnOnce(Endpoint) -> Result + Send,
    server: impl AsyncFnOnce(Endpoint) -> Result,
) -> Result {
    endpoints(
        provider,
        true,
        async move |fabric| {
            let ep = if fd {
                fabric.connect_fd(WAIT)?
            } else {
                fabric.connect(WAIT)?
            };
            client(ep).await
        },
        async move |mut listener| {
            let ep = if fd {
                listener.accept_fd(WAIT)?
            } else {
                listener.accept(WAIT)?
            };
            server(ep).await
        },
    )
}

fn endpoints(
    provider: &'static CStr,
    rma: bool,
    client: impl AsyncFnOnce(Fabric) -> Result + Send,
    server: impl AsyncFnOnce(Listener) -> Result,
) -> Result {
    let info = if provider == c"verbs" {
        let local = if rma {
            FabricInfo::local_ipv4_rma
        } else {
            FabricInfo::local_ipv4
        };
        let Some(info) = local()?.into_iter().find(|info| {
            info.provider_name() == provider && info.domain_name().to_bytes().starts_with(b"rxe")
        }) else {
            tracing::warn!("SKIPPED: stream test requires a local RXE verbs provider");
            return Ok(());
        };
        info
    } else {
        let listen = if rma {
            FabricInfo::for_listen_rma
        } else {
            FabricInfo::for_listen
        };
        listen(SocketAddr::from(([127, 0, 0, 1], 0)))?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("TCP loopback")
    };
    let listener = info.open()?.listen()?;
    let addr = listener.local_addr()?;
    std::thread::scope(|scope| {
        let peer = scope.spawn(move || -> Result {
            let connect = if rma {
                FabricInfo::for_connect_rma
            } else {
                FabricInfo::for_connect
            };
            let fabric = connect(addr)?
                .into_iter()
                .find(|info| info.provider_name() == provider)
                .expect("matching provider")
                .open()?;
            run(client(fabric))
        });
        let result = run(server(listener));
        let client_result = peer.join().unwrap();
        result?;
        client_result
    })
}

fn credit_pair(
    provider: &'static CStr,
    fd: bool,
    client: impl AsyncFnOnce(Connection) -> Result + Send,
    server: impl AsyncFnOnce(Connection) -> Result,
) -> Result {
    ring_pair(
        provider,
        fd,
        async move |ep| client(ep.into_credit_ring()?).await,
        async move |ep| server(ep.into_credit_ring()?).await,
    )
}

async fn request((mut stream, driver): Connection) -> Result {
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

async fn respond((mut stream, driver): Connection) -> Result {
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
    message_pair(c"tcp", false, request, respond)
}

#[test]
fn connection_addresses_require_the_matching_driver() -> Result {
    let mut listener = FabricInfo::for_listen(([127, 0, 0, 1], 0).into())?
        .into_iter()
        .find(|info| info.provider_name() == c"tcp")
        .unwrap()
        .open()?
        .listen()?;
    let addr = listener.local_addr()?;
    let peer = std::thread::spawn(move || {
        FabricInfo::for_connect(addr)?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .unwrap()
            .open()?
            .connect_stream::<Shared>(WAIT, SendRecvConfig::default())
    });
    let (server, accept) = listener.accept_stream::<Shared>(WAIT, SendRecvConfig::default())?;
    let (client, connect) = peer.join().unwrap()?;
    let (local, remote) = accept.connection_addrs(&server)?;
    assert_eq!(local, addr);
    assert_eq!(connect.connection_addrs(&client)?, (remote, local));
    assert!(matches!(
        connect.connection_addrs(&server),
        Err(Error::InvalidArgument(_))
    ));
    Ok(())
}

#[test]
fn preposted_accept_interoperates_with_plain_sends() -> Result {
    endpoints(
        c"tcp",
        false,
        async |fabric| {
            let mut ep = fabric.connect(WAIT)?;
            ep.send(&[2], WAIT)?;
            ep.send(&[], WAIT)?;
            let mut buf = [0; 2];
            assert_eq!(ep.recv(&mut buf, WAIT)?, 2);
            assert_eq!(&buf, b"OK");
            assert_eq!(ep.recv(&mut buf, WAIT)?, 0);
            assert_eq!(ep.recv(&mut buf, WAIT)?, 1);
            assert_eq!(buf[0], 2);
            ep.close()?;
            Ok(())
        },
        async |mut listener| {
            let (mut stream, driver) =
                listener.accept_stream::<Local>(WAIT, SendRecvConfig::default())?;
            let exchange = async {
                let mut request = Vec::new();
                stream.read_to_end(&mut request).await?;
                assert_eq!(request, [2]);
                stream.write_all(b"OK").await?;
                stream.close().await
            };
            let (io, progress) = tokio::join!(exchange, driver.run());
            progress?;
            io?;
            Ok(())
        },
    )
}

#[test]
fn verbs_half_close_and_partial_reads() -> Result {
    message_pair(c"verbs", false, request, respond)
}

#[test]
fn verbs_message_window_is_posted_before_the_first_completion() -> Result {
    let (flushed, burst) = std::sync::mpsc::channel();
    message_pair::<Local, Local>(
        c"verbs",
        false,
        async move |(mut stream, driver)| {
            let send = async move {
                for i in 1..=10 {
                    stream.write_all(&vec![i; i as usize]).await?;
                }
                stream.flush().await?;
                flushed.send(())?;
                stream.close().await?;
                Result::Ok(())
            };
            let (io, progress) = tokio::join!(send, driver.run());
            progress?;
            io
        },
        async move |(mut stream, driver)| {
            // Without a full preposted window the RC sender stalls on RNR:
            // no receive processing is allowed until all ten SENDs complete.
            burst.recv_timeout(WAIT)?;
            let read = async move {
                let mut bytes = Vec::new();
                stream.read_to_end(&mut bytes).await?;
                assert_eq!(
                    bytes,
                    (1..=10)
                        .flat_map(|i| vec![i; i as usize])
                        .collect::<Vec<_>>()
                );
                stream.close().await
            };
            let (io, progress) = tokio::join!(read, driver.run());
            progress?;
            io?;
            Ok(())
        },
    )
}

#[test]
fn shared_messages_keep_unread_slots_after_retirement() -> Result {
    async fn exchange((mut stream, driver): Connection<Shared>) -> Result {
        let send = async {
            for i in 1..=3 {
                stream.write_all(&[i; 17]).await?;
            }
            stream.close().await
        };
        let (io, progress) = tokio::join!(send, driver.run());
        progress?;
        io?;
        let mut data = Vec::new();
        stream.read_to_end(&mut data).await?;
        assert_eq!(data, [[1; 17], [2; 17], [3; 17]].concat());
        Ok(())
    }
    message_pair(c"verbs", false, exchange, exchange)
}

#[test]
fn tcp_credit_half_close() -> Result {
    credit_pair(c"tcp", false, request, respond)
}

#[test]
fn verbs_credit_half_close() -> Result {
    credit_pair(c"verbs", false, request, respond)
}

fn credit_window(provider: &'static CStr) -> Result {
    let (resume, wait) = futures_channel::oneshot::channel();
    ring_pair(
        provider,
        false,
        async move |ep| {
            let (mut stream, driver) = ep.into_credit_ring()?;
            let io = async move {
                for i in 0..8 {
                    stream.write_all(&[i; 33]).await?;
                }
                stream.flush().await?;
                stream.write_all(&[8; 33]).await?;
                let mut ack = [0];
                stream.read_exact(&mut ack).await?;
                assert_eq!(ack, [1]);
                // Keep driving both endpoints. Reading one byte must not
                // release the rest of slot zero to the ninth WRITE.
                assert!(
                    tokio::time::timeout(Duration::from_millis(20), stream.flush())
                        .await
                        .is_err()
                );
                resume.send(()).unwrap();
                for i in 9..64 {
                    stream.write_all(&[i; 33]).await?;
                }
                stream.close().await?;
                let mut reply = Vec::new();
                stream.read_to_end(&mut reply).await?;
                assert_eq!(reply, (0..64).collect::<Vec<_>>());
                Result::Ok(())
            };
            let (io, progress) = tokio::join!(io, driver.run());
            progress?;
            io
        },
        async move |ep| {
            let (mut stream, driver) = ep.into_credit_ring()?;
            let io = async move {
                let mut data = vec![0];
                stream.read_exact(&mut data).await?;
                stream.write_all(&[1]).await?;
                wait.await?;
                stream.read_to_end(&mut data).await?;
                assert_eq!(data, (0..64).flat_map(|i| [i; 33]).collect::<Vec<_>>());
                for i in 0..64 {
                    stream.write_all(&[i]).await?;
                }
                Result::Ok(())
            };
            let (io, progress) = tokio::join!(io, driver.run());
            progress?;
            io
        },
    )
}

#[test]
fn tcp_credit_partial_slot_and_wrap() -> Result {
    credit_window(c"tcp")
}

#[test]
fn verbs_credit_partial_slot_and_wrap() -> Result {
    credit_window(c"verbs")
}

#[test]
fn credit_read_after_driver_retirement() -> Result {
    async fn exchange(ep: Endpoint) -> Result {
        let (mut stream, driver) = ep.into_credit_ring()?;
        stream.write_all(b"still readable").await?;
        let (close, progress) = tokio::join!(stream.close(), driver.run());
        progress?;
        close?;
        let mut data = Vec::new();
        stream.read_to_end(&mut data).await?;
        assert_eq!(data, b"still readable");
        Ok(())
    }
    ring_pair(c"tcp", false, exchange, exchange)
}

#[test]
fn credit_requires_rma_discovery() -> Result {
    async fn check(ep: Endpoint) -> Result {
        assert!(matches!(ep.into_credit_ring(), Err(Error::Unsupported(_))));
        Ok(())
    }
    endpoints(
        c"tcp",
        false,
        async |fabric| check(fabric.connect(WAIT)?).await,
        async |mut listener| check(listener.accept(WAIT)?).await,
    )
}

#[test]
fn read_ring_rejects_tcp() -> Result {
    let addr = SocketAddr::from(([127, 0, 0, 1], 0));
    let listener = FabricInfo::for_listen_rma(addr)?
        .into_iter()
        .find(|i| i.provider_name() == c"tcp")
        .unwrap()
        .open()?
        .listen()?;
    let fabric = FabricInfo::for_connect_rma(listener.local_addr()?)?
        .into_iter()
        .find(|i| i.provider_name() == c"tcp")
        .unwrap()
        .open()?;
    // No accept: the dedicated path must reject the provider before CM.
    assert!(matches!(
        fabric.connect_read_ring::<libfabric_io::Local>(WAIT),
        Err(Error::Unsupported(_))
    ));

    async fn check(ep: Endpoint) -> Result {
        assert!(matches!(ep.into_read_ring(), Err(Error::Unsupported(_))));
        Ok(())
    }
    ring_pair(c"tcp", false, check, check)
}

#[test]
fn read_ring_preposted_setup() -> Result {
    let Some(info) = FabricInfo::local_ipv4_rma()?.into_iter().find(|info| {
        info.provider_name() == c"verbs" && info.domain_name().to_bytes().starts_with(b"rxe")
    }) else {
        tracing::warn!("SKIPPED: read ring requires a local RXE verbs provider");
        return Ok(());
    };
    let mut listener = info.open()?.listen()?;
    let addr = listener.local_addr()?;
    let client = std::thread::spawn(move || -> Result {
        let fabric = FabricInfo::for_connect_rma(addr)?
            .into_iter()
            .find(|info| info.provider_name() == c"verbs")
            .expect("matching provider")
            .open()?;
        let (mut stream, driver) = fabric.connect_read_ring::<libfabric_io::Local>(WAIT)?;
        run(async {
            let io = async move {
                stream.write_all(b"setup").await?;
                stream.close().await?;
                let mut response = Vec::new();
                stream.read_to_end(&mut response).await?;
                assert_eq!(response, b"ok");
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        })
    });
    let (mut stream, driver) = listener.accept_read_ring::<libfabric_io::Shared>(WAIT)?;
    run(async {
        let io = async move {
            let mut request = Vec::new();
            stream.read_to_end(&mut request).await?;
            assert_eq!(request, b"setup");
            stream.write_all(b"ok").await?;
            Result::Ok(())
        };
        let (work, progress) = tokio::join!(io, driver.run());
        progress?;
        work
    })?;
    client.join().unwrap()
}

#[test]
fn read_ring_pipeline_heartbeat_and_shutdown() -> Result {
    ring_pair(
        c"verbs",
        false,
        async |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async move {
                stream.write_all(&[0]).await?;
                // Without driver polls, 40 WRITEs plus the proactive head
                // READ reach the three-entry guard even with ample free bytes.
                for i in 1..40 {
                    assert_eq!(stream.write(&[i]).now_or_never().unwrap()?, 1);
                }
                assert!(stream.write(&[255]).now_or_never().is_none());
                assert!(stream.flush().now_or_never().is_none());
                stream.write_all(&[40, 41]).await?;
                stream.close().await?;
                stream.close().await?;
                assert_eq!(
                    stream.write(&[1]).await.unwrap_err().kind(),
                    ErrorKind::BrokenPipe
                );
                let mut reply = Vec::new();
                stream.read_to_end(&mut reply).await?;
                assert_eq!(reply, b"ok");
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        },
        async |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async move {
                let mut data = Vec::new();
                stream.read_to_end(&mut data).await?;
                assert_eq!(data, (0..42).collect::<Vec<_>>());
                stream.write_all(b"ok").await?;
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        },
    )
}

#[test]
fn read_ring_reposts_restore_notifications_before_application_reads() -> Result {
    let (resume, wait) = futures_channel::oneshot::channel();
    ring_pair(
        c"verbs",
        false,
        async move |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async move {
                for i in 0..100 {
                    stream.write_all(&[i]).await?;
                }
                stream.flush().await?;
                resume.send(()).unwrap();
                stream.close().await?;
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        },
        async move |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async move {
                wait.await?;
                let mut data = Vec::new();
                stream.read_to_end(&mut data).await?;
                assert_eq!(data, (0..100).collect::<Vec<_>>());
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        },
    )
}

#[test]
fn read_ring_overlaps_proactive_refresh_and_rejects_mid_record_head() -> Result {
    let (finish, wait) = futures_channel::oneshot::channel();
    ring_pair(
        c"verbs",
        false,
        async move |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async {
                let frame = [7; 4096];
                for _ in 0..13 {
                    stream.write_all(&frame).await?;
                }
                stream.flush().await?;
                // The 14th WRITE crosses low water. The 15th must still post
                // before the driver can collect the outstanding head READ.
                for _ in 0..2 {
                    assert_eq!(stream.write(&frame).now_or_never().unwrap()?, frame.len());
                }
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            work?;
            assert!(matches!(
                progress,
                Err(Error::Unexpected("head not on a posted record boundary"))
            ));
            finish.send(()).unwrap();
            Ok(())
        },
        async move |mut ep| {
            let mut token = [0; 58];
            assert_eq!(ep.recv(&mut token, WAIT)?, token.len());
            assert_eq!(&token[..4], b"LFR2");
            assert_eq!(&token[6..8], &43u16.to_be_bytes());
            let data = ep.export(vec![0; 65536], RemoteAccess::Write)?;
            let mut words = vec![0; 12];
            words[..4].copy_from_slice(&1u32.to_ne_bytes());
            let control = ep.export(words, RemoteAccess::Read)?;
            token[8..33].copy_from_slice(&data.descriptor().to_bytes());
            token[33..].copy_from_slice(&control.descriptor().to_bytes());
            ep.send(&token, WAIT)?;
            for i in 0..14 {
                assert_eq!(ep.recv_write_data(WAIT)?, (i * 4096) << 16 | 4096);
            }
            wait.await?;
            Ok(())
        },
    )
}

#[test]
fn read_ring_partial_consumption_and_padding() -> Result {
    let (resume, wait) = futures_channel::oneshot::channel();
    ring_pair(
        c"verbs",
        false,
        async move |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async move {
                stream.write_all(&vec![7; 65_407]).await?;
                stream.flush().await?;
                let mut ack = [0];
                stream.read_exact(&mut ack).await?;
                assert_eq!(ack, [1]);
                assert!(
                    tokio::time::timeout(Duration::from_millis(20), stream.write(&[0]))
                        .await
                        .is_err()
                );
                resume.send(()).unwrap();
                stream.write_all(&vec![13; 75_000]).await?;
                stream.close().await?;
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        },
        async move |ep| {
            let (mut stream, driver) = ep.into_read_ring()?;
            let io = async move {
                let mut data = vec![0; 4095];
                stream.read_exact(&mut data).await?;
                stream.write_all(&[1]).await?;
                wait.await?;
                stream.read_to_end(&mut data).await?;
                assert_eq!(data.len(), 65_407 + 75_000);
                assert!(data[..65_407].iter().all(|&b| b == 7));
                assert!(data[65_407..].iter().all(|&b| b == 13));
                Result::Ok(())
            };
            let (work, progress) = tokio::join!(io, driver.run());
            progress?;
            work
        },
    )
}

fn credit_peer(ep: &mut Endpoint) -> libfabric_io::Result<(RemoteRegion, bool)> {
    let mut token = [0; 29];
    assert_eq!(ep.recv(&mut token, WAIT)?, token.len());
    assert!(matches!(&token[..4], b"LFC1" | b"LFC2"));
    let target = RemoteRegion::from_bytes(token[4..].try_into().unwrap())?;
    let grant = ep.export(vec![0; target.capacity()], target.access())?;
    token[4..].copy_from_slice(&grant.descriptor().to_bytes());
    ep.send(&token, WAIT)?;
    Ok((target, &token[..4] == b"LFC2"))
}

#[test]
fn credit_delivers_payloads_before_fin_in_sequence_order() -> Result {
    ring_pair(
        c"tcp",
        false,
        async |mut ep| {
            let (target, sequenced) = credit_peer(&mut ep)?;
            let control = target.capacity() - 1;
            let seq = if sequenced { 1_u64 << 32 } else { 0 };
            if sequenced {
                // Simulate CQ delivery of FIN and the second slot before the first.
                ep.write_with_data(target, control, &[0], 2 * seq, WAIT)?;
                ep.write_with_data(target, 65536, b"bc", seq | 2, WAIT)?;
                ep.write_with_data(target, 0, b"a", 1, WAIT)?;
            } else {
                ep.write_with_data(target, 0, b"a", 1, WAIT)?;
                ep.write_with_data(target, 65536, b"bc", 2, WAIT)?;
                ep.write_with_data(target, control, &[0], 0, WAIT)?;
            }
            assert_eq!(ep.recv_write_data(WAIT)?, 0);
            ep.write_with_data(target, control, &[0], (3 * seq) | 65537, WAIT)?;
            assert_eq!(ep.recv_write_data(WAIT)?, seq | 65537);
            Ok(())
        },
        async |ep| {
            let (mut stream, driver) = ep.into_credit_ring()?;
            let (close, progress) = tokio::join!(stream.close(), driver.run());
            progress?;
            close?;
            let mut data = Vec::new();
            stream.read_to_end(&mut data).await?;
            assert_eq!(data, b"abc");
            Ok(())
        },
    )
}

#[test]
fn credit_rejects_unearned_advance() -> Result {
    let (finish, wait) = futures_channel::oneshot::channel();
    ring_pair(
        c"tcp",
        false,
        async move |mut ep| {
            let (target, _) = credit_peer(&mut ep)?;
            ep.write_with_data(target, target.capacity() - 1, &[0], 0x8000_0001, WAIT)?;
            wait.await?;
            Ok(())
        },
        async move |ep| {
            let (mut stream, driver) = ep.into_credit_ring()?;
            let mut byte = [0];
            let (read, progress) = tokio::join!(stream.read(&mut byte), driver.run());
            assert!(matches!(
                progress,
                Err(Error::Unexpected("invalid credit advance"))
            ));
            assert_eq!(read.unwrap_err().kind(), ErrorKind::InvalidData);
            finish.send(()).unwrap();
            Ok(())
        },
    )
}

async fn release((stream, driver): Connection) -> Result {
    drop(stream);
    driver.run().await?;
    Ok(())
}

async fn send_after_release((mut stream, driver): Connection) -> Result {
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
}

#[test]
fn release_drains_unread_peer_data() -> Result {
    message_pair(c"tcp", false, release, send_after_release)
}

#[test]
fn credit_release_returns_capacity_for_unread_data() -> Result {
    credit_pair(c"tcp", false, release, send_after_release)
}

#[test]
fn disconnect_without_fin_is_not_eof() -> Result {
    endpoints(
        c"tcp",
        false,
        async |fabric| {
            fabric.connect(WAIT)?.close()?;
            Ok(())
        },
        async |mut listener| {
            let (mut stream, driver) =
                listener.accept_stream::<Local>(WAIT, SendRecvConfig::default())?;
            let mut buf = [0; 1];
            let (read, progress) = tokio::join!(stream.read(&mut buf), driver.run());
            assert!(progress.is_err());
            assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
            Ok(())
        },
    )
}

#[cfg(feature = "tokio")]
#[test]
fn shared_fd_credit_disconnect_after_setup_is_not_eof() -> Result {
    ring_pair(
        c"tcp",
        true,
        async |mut ep| {
            credit_peer(&mut ep)?;
            assert_eq!(ep.recv_write_data(WAIT)?, 1);
            ep.close()?;
            Ok(())
        },
        async |ep| {
            let (mut stream, driver) = ep.into_shared_credit_ring()?;
            let mut byte = [0];
            let io = async {
                stream.write_all(b"x").await?;
                stream.read(&mut byte).await
            };
            let (read, progress) = tokio::join!(io, driver.run_tokio());
            assert!(progress.is_err());
            assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
            Ok(())
        },
    )
}

#[cfg(feature = "tokio")]
#[test]
fn parked_fd_driver_observes_disconnect_without_fin() -> Result {
    for provider in [c"tcp", c"verbs"] {
        let (close, wait) = std::sync::mpsc::channel();
        endpoints(
            provider,
            false,
            async move |fabric| {
                let ep = fabric.connect_fd(WAIT)?;
                wait.recv_timeout(WAIT)?;
                ep.close()?;
                Ok(())
            },
            async move |mut listener| {
                let (mut stream, driver) =
                    listener.accept_stream_fd::<Local>(WAIT, SendRecvConfig::default())?;
                let mut progress = std::pin::pin!(driver.run_tokio());
                // Arm the wait FDs before disconnecting the peer.
                assert!(progress.as_mut().now_or_never().is_none());
                assert!(progress.as_mut().now_or_never().is_none());
                close.send(())?;
                let mut buf = [0; 1];
                let (read, progress) = tokio::join!(stream.read(&mut buf), progress);
                assert!(progress.is_err());
                assert_eq!(read.unwrap_err().kind(), ErrorKind::UnexpectedEof);
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[test]
fn cancellation_and_explicit_abort_fail_stream_io() -> Result {
    message_pair::<Local, Local>(
        c"tcp",
        false,
        async |(mut stream, driver)| {
            let mut buf = [0; 1];
            assert!(stream.read(&mut buf).now_or_never().is_none());
            drop(driver);
            assert_eq!(
                stream.read(&mut buf).await.unwrap_err().kind(),
                ErrorKind::ConnectionAborted
            );
            Ok(())
        },
        async |(mut stream, driver)| {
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
async fn duplex(connection: Connection) -> Result {
    duplex_stream(connection, 64 * 1024).await
}

#[cfg(feature = "tokio")]
async fn duplex_stream<M: Threading>((stream, driver): Connection<M>, max_write: usize) -> Result {
    let (io, progress) = tokio::join!(duplex_io(stream, max_write), driver.run_tokio());
    progress?;
    io
}

#[cfg(feature = "tokio")]
async fn duplex_io<M: libfabric_io::Threading>(stream: ByteStream<M>, max_write: usize) -> Result {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (mut reader, mut writer) = tokio::io::split(stream);
    let send = async move {
        let payload = vec![0x5a; 1_100_000];
        let n = writer
            .write_vectored(&[IoSlice::new(&payload[..10]), IoSlice::new(&payload[10..])])
            .await?;
        assert_eq!(n, max_write);
        writer.write_all(&payload[n..]).await?;
        writer.shutdown().await
    };
    let recv = async move {
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await?;
        assert_eq!(data, vec![0x5a; 1_100_000]);
        std::io::Result::Ok(())
    };
    let (sent, received) = tokio::join!(send, recv);
    sent?;
    received?;
    Ok(())
}

#[cfg(feature = "tokio")]
#[test]
fn preposted_tcp_streams_recycle_the_window_in_fd_mode() -> Result {
    message_pair::<Shared, Local>(
        c"tcp",
        true,
        async |pair| duplex_stream(pair, 65536).await,
        duplex,
    )
}

#[cfg(feature = "tokio")]
#[test]
fn shared_streams_interoperate_with_local_drivers() -> Result {
    async fn shared((stream, driver): Connection<Shared>) -> Result {
        let progress = tokio::spawn(driver.run_tokio());
        tokio::spawn(duplex_io(stream, 64 * 1024)).await??;
        progress.await??;
        Ok(())
    }
    message_pair(c"tcp", true, shared, duplex)?;
    ring_pair(
        c"tcp",
        true,
        async |ep| shared(ep.into_shared_credit_ring()?).await,
        async |ep| duplex(ep.into_credit_ring()?).await,
    )
}

#[cfg(feature = "tokio")]
#[test]
fn shared_read_ring_drives_io_on_another_thread() -> Result {
    async fn exchange(ep: Endpoint) -> Result {
        let (stream, driver) = ep.into_shared_read_ring()?;
        let progress = std::thread::spawn(move || {
            run(async {
                driver.run_tokio().await?;
                Ok(())
            })
        });
        duplex_io(stream, 4096).await?;
        progress.join().unwrap()
    }
    ring_pair(c"verbs", true, exchange, exchange)
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_full_duplex_fd() -> Result {
    message_pair(c"tcp", true, duplex, duplex)
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_verbs_full_duplex_fd() -> Result {
    message_pair(c"verbs", true, duplex, duplex)
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_tcp_credit_duplex_fd() -> Result {
    credit_pair(c"tcp", true, duplex, duplex)
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_verbs_credit_duplex_fd() -> Result {
    credit_pair(c"verbs", true, duplex, duplex)
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_read_ring_duplex_fd() -> Result {
    async fn exchange(ep: Endpoint) -> Result {
        duplex_stream(ep.into_read_ring()?, 4096).await
    }
    ring_pair(c"verbs", true, exchange, exchange)
}
