use libfabric_io::{
    CompletionDriver, CqData, Endpoint, Error, FabricInfo, Listener, RemoteAccess, RemoteRegion,
    Result, TrySubmitError,
};
use std::ffi::CStr;
use std::net::SocketAddr;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);

fn listen() -> Result<Listener> {
    FabricInfo::for_listen_rma(SocketAddr::from(([127, 0, 0, 1], 0)))?
        .into_iter()
        .find(|info| info.provider_name() == c"tcp")
        .expect("TCP RMA provider on loopback")
        .open()?
        .listen()
}

#[tokio::test]
async fn tcp_rma() -> Result<()> {
    exchange(listen()?, c"tcp").await
}

fn rxe_listener() -> Result<Option<Listener>> {
    let Some(info) = FabricInfo::local_ipv4_rma()?.into_iter().find(|info| {
        info.provider_name() == c"verbs" && info.domain_name().to_bytes().starts_with(b"rxe")
    }) else {
        tracing::warn!("SKIPPED: test requires a local RXE verbs provider with RMA");
        return Ok(None);
    };
    Ok(Some(info.open()?.listen()?))
}

#[tokio::test]
async fn verbs_rma() -> Result<()> {
    let Some(listener) = rxe_listener()? else {
        return Ok(());
    };
    exchange(listener, c"verbs").await
}

async fn exchange(mut listener: Listener, provider: &'static CStr) -> Result<()> {
    let addr = listener.local_addr()?;
    let target = std::thread::spawn(move || -> Result<()> {
        let mut ep = FabricInfo::for_connect_rma(addr)?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("matching RMA provider")
            .open()?
            .connect(WAIT)?;
        assert!(ep.domain().supports_rma());
        let mut grant = ep.export(b"abcdefgh".to_vec(), RemoteAccess::ReadWrite)?;
        let detached = ep.export(b"immutable".to_vec(), RemoteAccess::Read)?;
        let first = grant.descriptor();
        let second = detached.descriptor();
        assert_ne!(first.key(), second.key());
        assert!(matches!(grant.try_reclaim(), Err(Error::StillPublished)));
        drop(detached);
        ep.send(&[first.to_bytes(), second.to_bytes()].concat(), WAIT)?;
        let mut ack = [0; 1];
        assert_eq!(ep.recv(&mut ack, WAIT)?, 1);
        assert_eq!(ack, [1]);
        ep.close()?;
        assert_eq!(grant.try_reclaim()?, b"abXYmn12");
        assert!(matches!(grant.try_reclaim(), Err(Error::Closed)));
        Ok(())
    });

    let mut ep = listener.accept(WAIT)?;
    assert!(ep.domain().supports_rma());
    assert!(matches!(
        ep.export(vec![0; 8], RemoteAccess::Atomic),
        Err(Error::Unsupported(_))
    ));
    let mut descriptors = [0; 50];
    assert_eq!(ep.recv(&mut descriptors, WAIT)?, descriptors.len());
    let first = RemoteRegion::from_bytes(descriptors[..25].try_into().unwrap())?;
    let second = RemoteRegion::from_bytes(descriptors[25..].try_into().unwrap())?;
    assert_eq!(first.address() == 0, provider == c"tcp");
    let mut dst = [42; 3];
    assert!(matches!(
        ep.read(first, usize::MAX, &mut dst, WAIT),
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(dst, [42; 3]);
    assert!(matches!(
        ep.write(second, 0, b"no", WAIT),
        Err(Error::InvalidArgument(_))
    ));
    ep.read(first, 1, &mut dst, WAIT)?;
    assert_eq!(&dst, b"bcd");
    ep.write(first, 2, b"XY", WAIT)?;

    let (ep, driver) = ep.into_async(2)?;
    let work = async move {
        let read = ep.try_read(second, 2, vec![0; 7]).unwrap();
        let write = ep.try_write(first, 6, b"12".to_vec()).unwrap();
        assert!(matches!(
            ep.try_send(vec![1]),
            Err(TrySubmitError::WouldBlock(_))
        ));
        assert_eq!(write.await?, b"12");
        assert_eq!(read.await?, b"mutable");
        assert_eq!(ep.read(first, 0, vec![0; 8]).await?, b"abXYef12");
        assert_eq!(ep.write(first, 4, b"mn".to_vec()).await?, b"mn");
        assert_eq!(ep.read(first, 4, vec![0; 2]).await?, b"mn");
        ep.send(vec![1]).await?;
        Ok(())
    };
    tokio::time::timeout(WAIT, async { tokio::try_join!(driver.run(), work) })
        .await
        .expect("RMA completion driver stalled")?;
    target.join().unwrap()
}

#[tokio::test]
async fn idle_async_target_progresses_remote_requests() -> Result<()> {
    idle_target(Listener::accept, CompletionDriver::run).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_retirement_returns_previously_published_storage() -> Result<()> {
    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let client = std::thread::spawn(move || {
        FabricInfo::for_connect_rma(addr)?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .unwrap()
            .open()?
            .connect(WAIT)?
            .into_shared(1)
    });
    let mut target = listener.accept(WAIT)?;
    let mut grant = target.export(vec![0; 4], RemoteAccess::Write)?;
    let (target, progress) = target.into_shared(1)?;
    let (peer, sender) = client.join().unwrap()?;
    let target_driver = tokio::spawn(progress.run());
    let sender_driver = tokio::spawn(sender.run());
    let descriptor = grant.descriptor();
    tokio::time::timeout(WAIT, async {
        let write = tokio::spawn(async move {
            peer.write_with_data(descriptor, 0, b"done".to_vec(), 42)
                .await
        });
        assert_eq!(target.recv_write_data().await?, 42);
        assert_eq!(write.await.unwrap()?, b"done");
        sender_driver.await.unwrap()?;
        drop(target);
        target_driver.await.unwrap()
    })
    .await
    .expect("shared write or retirement stalled")?;
    assert_eq!(grant.try_reclaim()?, b"done");
    assert!(matches!(grant.try_reclaim(), Err(Error::Closed)));
    Ok(())
}

#[cfg(feature = "tokio")]
#[test]
fn shared_fd_retirement_survives_cancelling_the_waiter() -> Result<()> {
    use futures_util::FutureExt;

    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let client = std::thread::spawn(move || {
        FabricInfo::for_connect_rma(addr)?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .unwrap()
            .open()?
            .connect(WAIT)?
            .into_shared(1)
    });
    let mut target = listener.accept_fd(WAIT)?;
    let _peer = client.join().unwrap()?;
    let mut grant = target.export(vec![7; 4], RemoteAccess::Write)?;
    let (handle, driver) = target.into_shared(1)?;
    drop(handle);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            // Queue retirement behind a known blocker. Cancelling the driver
            // waiter must neither reclaim the grant early nor lose cleanup.
            let (release, wait) = std::sync::mpsc::channel();
            let (started, ready) = futures_channel::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(WAIT).unwrap();
            });
            ready.await.unwrap();
            assert!(driver.run_tokio().now_or_never().is_none());
            assert!(matches!(grant.try_reclaim(), Err(Error::StillPublished)));
            release.send(()).unwrap();
            blocker.await.unwrap();
        });
    assert_eq!(grant.try_reclaim()?, [7; 4]);
    Ok(())
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn idle_fd_target_progresses_remote_requests() -> Result<()> {
    idle_target(Listener::accept_fd, CompletionDriver::run_tokio).await
}

async fn idle_target<F: Future<Output = Result<()>>>(
    accept: fn(&mut Listener, Duration) -> Result<Endpoint>,
    run: impl FnOnce(CompletionDriver) -> F,
) -> Result<()> {
    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let (done, finished) = futures_channel::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let mut ep = FabricInfo::for_connect_rma(addr)?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .unwrap()
            .open()?
            .connect(WAIT)?;
        let mut bytes = [0; 25];
        assert_eq!(ep.recv(&mut bytes, WAIT)?, bytes.len());
        let region = RemoteRegion::from_bytes(bytes)?;
        ep.write_with_data(region, 0, b"done", 19, WAIT)?;
        let mut dst = [0; 4];
        ep.read(region, 0, &mut dst, WAIT)?;
        assert_eq!(&dst, b"done");
        done.send(()).unwrap();
        wait.recv_timeout(WAIT).expect("target finished");
        Ok(())
    });
    let (ep, driver) = accept(&mut listener, WAIT)?.into_async(1)?;
    let work = async move {
        let mut grant = ep.export(vec![0; 4], RemoteAccess::ReadWrite)?;
        ep.send(grant.descriptor().to_bytes().to_vec()).await?;
        assert_eq!(ep.recv_write_data().await?, 19);
        finished.await.expect("client finished RMA");
        ep.abort()?;
        assert_eq!(grant.try_reclaim()?, b"done");
        release.send(()).unwrap();
        Ok(())
    };
    tokio::time::timeout(WAIT, async { tokio::try_join!(run(driver), work) })
        .await
        .expect("target progress stalled")?;
    client.join().unwrap()
}

#[test]
fn reject_invalid_descriptors() {
    assert!(RemoteRegion::new(1, 1, 8, RemoteAccess::Atomic).is_err());
    assert!(RemoteRegion::new(0, 1, 9, RemoteAccess::Atomic).is_err());
    assert!(RemoteRegion::new(u64::MAX, 1, 1, RemoteAccess::Read).is_err());
    assert!(RemoteRegion::new(0, 1, 0, RemoteAccess::Write).is_err());
    let mut bytes = RemoteRegion::new(0, 1, 16, RemoteAccess::ReadWrite)
        .unwrap()
        .to_bytes();
    bytes[24] = 5;
    assert!(RemoteRegion::from_bytes(bytes).is_err());
}

#[tokio::test]
async fn tcp_remote_cq_data() -> Result<()> {
    cq_exchange(listen()?, c"tcp").await
}

#[tokio::test]
async fn verbs_remote_cq_data() -> Result<()> {
    let Some(listener) = rxe_listener()? else {
        return Ok(());
    };
    cq_exchange(listener, c"verbs").await
}

async fn cq_exchange(mut listener: Listener, provider: &'static CStr) -> Result<()> {
    let addr = listener.local_addr()?;
    let client = std::thread::spawn(move || -> Result<()> {
        let mut ep = FabricInfo::for_connect_rma(addr)?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("matching provider")
            .open()?
            .connect(WAIT)?;
        let posted = ep.domain().write_data_requires_recv();
        let value = if ep.domain().cq_data_size() == 8 {
            u64::MAX
        } else {
            0xdead_beef
        };
        let mut grant = ep.export(vec![0; 4], RemoteAccess::Write)?;
        ep.send_with_data(&grant.descriptor().to_bytes(), 0, WAIT)?;
        let mut peer = [42; 25];
        if posted {
            assert_eq!(
                ep.recv_with_data(&mut peer, WAIT)?,
                (0, Some(CqData::Write(value)))
            );
            assert_eq!(peer, [42; 25]);
        }
        assert_eq!(
            ep.recv_with_data(&mut peer, WAIT)?,
            (25, Some(CqData::Send(7)))
        );
        if !posted {
            assert_eq!(ep.recv_write_data(WAIT)?, value);
        }
        assert_eq!(ep.recv_write_data(WAIT)?, 0);
        let remote = RemoteRegion::from_bytes(peer)?;
        ep.write_with_data(remote, 0, b"123", value, WAIT)?;
        ep.send_with_data(b"ok", 8, WAIT)?;
        ep.write_with_data(remote, 3, b"4", 0, WAIT)?;
        assert_eq!(ep.recv(&mut [0; 1], WAIT)?, 1);
        ep.close()?;
        assert_eq!(grant.try_reclaim()?, b"abcd");
        Ok(())
    });
    let ep = listener.accept(WAIT)?;
    let posted = ep.domain().write_data_requires_recv();
    let width = ep.domain().cq_data_size();
    eprintln!("{provider:?}: CQ bytes={width}, posted receive={posted}");
    let (ep, driver) = ep.into_async(3)?;
    let mut grant = ep.export(vec![0; 4], RemoteAccess::Write)?;
    let descriptor = grant.descriptor();
    let work = async move {
        let msg = ep.recv(vec![0; 25]).await?;
        assert_eq!(msg.cq_data, Some(CqData::Send(0)));
        let remote = RemoteRegion::from_bytes(msg.buffer.try_into().unwrap())?;
        let value = if width == 8 {
            u64::MAX
        } else {
            assert!(matches!(
                ep.try_write_with_data(remote, 0, vec![0], 1u64 << 32),
                Err(TrySubmitError::Failed(Error::InvalidArgument(_)))
            ));
            0xdead_beef
        };
        ep.write_with_data(remote, 0, b"abc".to_vec(), value)
            .await?;
        ep.send_with_data(descriptor.to_bytes().to_vec(), 7).await?;
        ep.try_write_with_data(remote, 3, b"d".to_vec(), 0)
            .unwrap()
            .await?;
        if posted {
            let event = ep.recv(vec![42; 2]).await?;
            assert_eq!(event.cq_data, Some(CqData::Write(value)));
            assert_eq!(event.len, 0);
            assert_eq!(event.buffer, [42; 2]);
        }
        let msg = ep.recv(vec![0; 2]).await?;
        assert_eq!(msg.cq_data, Some(CqData::Send(8)));
        assert_eq!(msg.buffer, b"ok");
        if !posted {
            assert_eq!(ep.recv_write_data().await?, value);
        }
        assert_eq!(ep.recv_write_data().await?, 0);
        ep.send(vec![1]).await?;
        Ok(())
    };
    tokio::time::timeout(WAIT, async { tokio::try_join!(driver.run(), work) })
        .await
        .expect("remote CQ data exchange stalled")?;
    assert_eq!(grant.try_reclaim()?, b"1234");
    client.join().unwrap()
}
