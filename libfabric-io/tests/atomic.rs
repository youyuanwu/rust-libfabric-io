use libfabric_io::{Error, FabricInfo, RemoteAccess, RemoteRegion, Result, TrySubmitError};
use std::ffi::CStr;
use std::net::SocketAddr;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);
const START: u64 = 0x1122_3344_5566_7788;

#[tokio::test]
async fn sockets_atomics() -> Result<()> {
    let addr = SocketAddr::from(([127, 0, 0, 1], 0));
    exchange(FabricInfo::for_listen_atomic(addr), c"sockets").await
}

#[tokio::test]
async fn verbs_atomics() -> Result<()> {
    exchange(FabricInfo::local_ipv4_atomic(), c"verbs").await
}

async fn exchange(infos: Result<Vec<FabricInfo>>, provider: &'static CStr) -> Result<()> {
    let info = match infos {
        Ok(infos) => infos.into_iter().find(|info| {
            info.provider_name() == provider
                && (provider != c"verbs" || info.domain_name().to_bytes().starts_with(b"rxe"))
        }),
        Err(Error::Fabric { code, .. }) if code == libfabric_io_sys::FI_ENODATA as i32 => None,
        Err(error) => return Err(error),
    };
    let Some(info) = info else {
        tracing::warn!(?provider, "SKIPPED: no compatible local atomic provider");
        return Ok(());
    };
    eprintln!(
        "Testing native u64 atomics on {provider:?} / {:?}",
        info.domain_name()
    );
    let mut listener = info.open()?.listen()?;
    let addr = listener.local_addr()?;
    let target = std::thread::spawn(move || -> Result<()> {
        let mut ep = FabricInfo::for_connect_atomic(addr)?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("matching atomic provider")
            .open()?
            .connect(WAIT)?;
        assert!(ep.domain().supports_atomics());
        assert!(matches!(
            ep.export(vec![0; 9], RemoteAccess::Atomic),
            Err(Error::InvalidArgument(_))
        ));
        let bytes = [START.to_ne_bytes(), 11u64.to_ne_bytes()].concat();
        let mut grant = ep.export(bytes, RemoteAccess::Atomic)?;
        ep.send(&grant.descriptor().to_bytes(), WAIT)?;
        assert_eq!(ep.recv(&mut [0; 1], WAIT)?, 1);
        ep.close()?;
        let final_bytes = grant.try_reclaim()?;
        assert_eq!(
            final_bytes,
            [20u64.to_ne_bytes(), 9u64.to_ne_bytes()].concat()
        );
        Ok(())
    });

    let mut ep = match listener.accept(WAIT) {
        Ok(ep) => ep,
        Err(error) => {
            target.join().unwrap()?;
            return Err(error);
        }
    };
    let mut descriptor = [0; 25];
    assert_eq!(ep.recv(&mut descriptor, WAIT)?, descriptor.len());
    let remote = RemoteRegion::from_bytes(descriptor)?;
    assert_eq!(remote.access(), RemoteAccess::Atomic);
    for offset in [1, 16, usize::MAX] {
        assert!(matches!(
            ep.fetch_and_add(remote, offset, 1, WAIT),
            Err(Error::InvalidArgument(_))
        ));
    }
    assert!(matches!(
        ep.write(remote, 0, &[0; 8], WAIT),
        Err(Error::InvalidArgument(_))
    ));
    let rw = RemoteRegion::new(
        remote.address(),
        remote.key(),
        remote.capacity(),
        RemoteAccess::ReadWrite,
    )?;
    assert!(matches!(
        ep.fetch_and_add(rw, 0, 1, WAIT),
        Err(Error::InvalidArgument(_))
    ));

    assert_eq!(ep.compare_and_swap(remote, 0, 0, 99, WAIT)?, START);
    assert_eq!(
        ep.compare_and_swap(remote, 0, START, u64::MAX, WAIT)?,
        START
    );
    assert_eq!(ep.fetch_and_add(remote, 0, 2, WAIT)?, u64::MAX);

    let (ep, driver) = ep.into_async(2)?;
    let work = async move {
        let swap = ep.try_compare_and_swap(remote, 0, 1, 17).unwrap();
        let add = ep.try_fetch_and_add(remote, 8, 19).unwrap();
        assert!(matches!(
            ep.try_fetch_and_add(remote, 0, 1),
            Err(TrySubmitError::WouldBlock(()))
        ));
        assert_eq!(add.await?, 11);
        assert_eq!(swap.await?, 1);
        assert_eq!(ep.fetch_and_add(remote, 0, 3).await?, 17);
        assert_eq!(ep.compare_and_swap(remote, 8, 30, 9).await?, 30);
        ep.send(vec![1]).await?;
        Ok(())
    };
    tokio::time::timeout(WAIT, async { tokio::try_join!(driver.run(), work) })
        .await
        .expect("atomic progress stalled")?;
    target.join().unwrap()
}
