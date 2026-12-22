use libfabric_io::{
    CompletionDriver, Endpoint, Error, FabricInfo, Listener, RemoteAccess, RemoteRegion, Result,
    TrySubmitError,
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

#[tokio::test]
async fn verbs_rma() -> Result<()> {
    let Some(info) = FabricInfo::local_ipv4_rma()?.into_iter().find(|info| {
        info.provider_name() == c"verbs" && info.domain_name().to_bytes().starts_with(b"rxe")
    }) else {
        tracing::warn!("SKIPPED: test requires a local RXE verbs provider with RMA");
        return Ok(());
    };
    exchange(info.open()?.listen()?, c"verbs").await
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
        ep.write(region, 0, b"done", WAIT)?;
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
    assert!(RemoteRegion::new(u64::MAX, 1, 1, RemoteAccess::Read).is_err());
    assert!(RemoteRegion::new(0, 1, 0, RemoteAccess::Write).is_err());
    let mut bytes = RemoteRegion::new(0, 1, 16, RemoteAccess::ReadWrite)
        .unwrap()
        .to_bytes();
    bytes[24] = 4;
    assert!(RemoteRegion::from_bytes(bytes).is_err());
}
