use libfabric_io::{Error, FabricInfo, Result, TrySubmitError};
use std::ffi::CStr;
use std::net::SocketAddr;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);
const TAG: u64 = 0xdead_beef_0000_0042;

fn local() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

fn select(infos: Result<Vec<FabricInfo>>, provider: &CStr) -> Result<Option<FabricInfo>> {
    let selected = match infos {
        Ok(infos) => infos.into_iter().find(|info| {
            info.provider_name() == provider
                && (provider != c"verbs;ofi_rxm"
                    || info.domain_name().to_bytes().starts_with(b"rxe"))
        }),
        Err(Error::Fabric { code, .. }) if code == libfabric_io_sys::FI_ENODATA as i32 => None,
        Err(error) => return Err(error),
    };
    if selected.is_none() {
        tracing::warn!(
            ?provider,
            "SKIPPED: compatible local tagged provider unavailable"
        );
    }
    Ok(selected)
}

#[tokio::test]
async fn connected_tagged_messages() -> Result<()> {
    let Some(info) = select(FabricInfo::for_listen_tagged(local()), c"sockets")? else {
        return Ok(());
    };
    let mut listener = info.open()?.listen()?;
    let addr = listener.local_addr()?;
    let client = std::thread::spawn(move || -> Result<()> {
        let mut ep = select(FabricInfo::for_connect_tagged(addr), c"sockets")?
            .expect("matching sockets provider")
            .open()?
            .connect(WAIT)?;
        ep.send_tagged(TAG, b"first", WAIT)?;
        ep.send(b"plain", WAIT)?;
        ep.send_tagged(0, b"zero", WAIT)?;
        let mut bytes = [0; 8];
        let info = ep.recv_tagged(0xab00, 0xff, &mut bytes, WAIT)?;
        assert_eq!(info.tag, Some(0xab12));
        assert_eq!(&bytes[..info.len], b"ack");
        Ok(())
    });
    let ep = listener.accept(WAIT)?;
    assert!(ep.domain().supports_tagged());
    let (ep, driver) = ep.into_async(3)?;
    let work = async move {
        let zero = ep.try_recv_tagged(0, 0, vec![0; 8]).unwrap();
        let first = ep.try_recv_tagged(TAG & !0xff, 0xff, vec![0; 8]).unwrap();
        let plain = ep.recv(vec![0; 8]).await?;
        assert_eq!(plain.tag, None);
        assert_eq!(&plain.buffer[..plain.len], b"plain");
        let zero = zero.await?;
        assert_eq!(zero.tag, Some(0));
        assert_eq!(&zero.buffer[..zero.len], b"zero");
        let first = first.await?;
        assert_eq!(first.tag, Some(TAG));
        assert_eq!(&first.buffer[..first.len], b"first");
        ep.send_tagged(0xab12, b"ack".to_vec()).await?;
        Ok(())
    };
    tokio::time::timeout(WAIT, async { tokio::try_join!(driver.run(), work) })
        .await
        .expect("tagged progress stalled")?;
    client.join().unwrap()
}

fn rdm_info(provider: &CStr) -> Result<Option<FabricInfo>> {
    let infos = if provider == c"verbs;ofi_rxm" {
        FabricInfo::local_ipv4_rdm()
    } else {
        FabricInfo::for_rdm(local())
    };
    select(infos, provider)
}

#[tokio::test]
async fn tcp_rxm_datagrams() -> Result<()> {
    datagrams(c"tcp;ofi_rxm").await
}

#[tokio::test]
async fn verbs_rxm_datagrams() -> Result<()> {
    datagrams(c"verbs;ofi_rxm").await
}

#[test]
fn synchronous_rxm_rendezvous() -> Result<()> {
    let Some(info) = rdm_info(c"tcp;ofi_rxm")? else {
        return Ok(());
    };
    let mut server = info.open()?.bind_rdm()?;
    let dst = server.local_addr()?;
    let (tx, rx) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let mut ep = rdm_info(c"tcp;ofi_rxm")?.unwrap().open()?.bind_rdm()?;
        ep.add_peer(dst)?;
        tx.send(ep.local_addr()?).unwrap();
        ep.send_tagged_to(dst, TAG, &vec![42; 128 * 1024], WAIT)?;
        assert_eq!(ep.recv_from(&mut [0], WAIT)?.source, Some(dst));
        Ok(())
    });
    let src = rx.recv_timeout(WAIT).unwrap();
    server.add_peer(src)?;
    let mut data = vec![0; 128 * 1024];
    let info = server.recv_tagged(TAG, 0, &mut data, WAIT)?;
    assert_eq!(info.source, Some(src));
    assert_eq!(info.len, data.len());
    assert!(data.iter().all(|&b| b == 42));
    server.send_to(src, &[1], WAIT)?;
    client.join().unwrap()
}

async fn datagrams(provider: &'static CStr) -> Result<()> {
    let Some(info) = rdm_info(provider)? else {
        return Ok(());
    };
    eprintln!("Testing RDM on {provider:?} / {:?}", info.domain_name());
    let fabric = info.open()?;
    let mut ep = fabric.bind_rdm()?;
    drop(fabric);
    let addr = ep.local_addr()?;
    assert_ne!(addr.port(), 0);
    assert!(matches!(
        ep.add_peer(local()),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        ep.send(b"no peer", WAIT),
        Err(Error::InvalidArgument(_))
    ));
    let (tx, rx) = std::sync::mpsc::channel();
    let (arrival, arrived) = futures_channel::oneshot::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let mut peer = rdm_info(provider)?
            .expect("matching RDM provider")
            .open()?
            .bind_rdm()?;
        peer.add_peer(addr)?;
        peer.add_peer(addr)?;
        tx.send(peer.local_addr()?).unwrap();
        peer.send_tagged_to(addr, TAG, b"tagged", WAIT)?;
        peer.send_to(addr, b"plain", WAIT)?;
        let mut bytes = [0; 16];
        let got = peer.recv_tagged(0, u64::MAX, &mut bytes, WAIT)?;
        assert_eq!(got.source, Some(addr));
        assert_eq!(got.tag, Some(123));
        assert_eq!(&bytes[..got.len], b"reply");
        let got = peer.recv_from(&mut bytes, WAIT)?;
        assert_eq!(got.source, Some(addr));
        assert_eq!(got.tag, None);
        assert_eq!(&bytes[..got.len], b"ack");
        arrival.send(()).unwrap();
        Ok(())
    });
    let peer = rx.recv_timeout(WAIT).unwrap();
    let (ep, driver) = ep.into_async(2)?;
    let work = async move {
        assert!(matches!(
            ep.try_send_to(peer, vec![1]),
            Err(TrySubmitError::Failed(Error::InvalidArgument(_)))
        ));
        ep.add_peer(peer)?;
        let tagged = ep.try_recv_tagged(TAG, 0, vec![0; 16]).unwrap();
        let plain = ep.recv(vec![0; 16]).await?;
        let tagged = tagged.await?;
        assert_eq!(plain.source, Some(peer));
        assert_eq!(tagged.source, Some(peer));
        assert_eq!(plain.tag, None);
        assert_eq!(tagged.tag, Some(TAG));
        assert_eq!(&plain.buffer[..plain.len], b"plain");
        assert_eq!(&tagged.buffer[..tagged.len], b"tagged");
        ep.send_tagged_to(peer, 123, b"reply".to_vec()).await?;
        ep.send_to(peer, b"ack".to_vec()).await?;
        arrived.await.expect("client finished");
        Ok(())
    };
    tokio::time::timeout(WAIT, async { tokio::try_join!(driver.run(), work) })
        .await
        .expect("datagram progress stalled")?;
    client.join().unwrap()
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn datagram_wait_fd() -> Result<()> {
    let Some(info) = rdm_info(c"tcp;ofi_rxm")? else {
        return Ok(());
    };
    let fabric = info.open()?;
    let mut a = fabric.bind_rdm_fd()?;
    let mut b = fabric.bind_rdm_fd()?;
    let src = a.local_addr()?;
    let dst = b.local_addr()?;
    a.add_peer(dst)?;
    b.add_peer(src)?;
    let (a, drive_a) = a.into_async(1)?;
    let (b, drive_b) = b.into_async(1)?;
    let work = async move {
        let (sent, received) = tokio::try_join!(
            a.send_tagged_to(dst, TAG, b"hello".to_vec()),
            b.recv_tagged(TAG, 0, vec![0; 5]),
        )?;
        assert_eq!(sent, received.buffer);
        assert_eq!(received.source, Some(src));
        assert_eq!(received.tag, Some(TAG));
        Ok(())
    };
    tokio::time::timeout(WAIT, async {
        tokio::try_join!(drive_a.run_tokio(), drive_b.run_tokio(), work)
    })
    .await
    .expect("FD datagram progress stalled")?;
    Ok(())
}

#[tokio::test]
async fn datagram_peer_tables_are_endpoint_local() -> Result<()> {
    let Some(info) = rdm_info(c"tcp;ofi_rxm")? else {
        return Ok(());
    };
    let fabric = info.open()?;
    let mut a = fabric.bind_rdm()?;
    let mut b = fabric.bind_rdm()?;
    let mut c = fabric.bind_rdm()?;
    let src = a.local_addr()?;
    let left = b.local_addr()?;
    let right = c.local_addr()?;
    a.add_peer(left)?;
    a.add_peer(right)?;
    b.add_peer(src)?;
    c.add_peer(src)?;
    assert!(matches!(
        b.send_to(right, b"unregistered", WAIT),
        Err(Error::InvalidArgument(_))
    ));
    let (a, da) = a.into_async(2)?;
    let (b, db) = b.into_async(2)?;
    let (c, dc) = c.into_async(2)?;
    let work = async move {
        let (_, _, left_msg, right_msg) = tokio::try_join!(
            a.send_tagged_to(left, 7, vec![1]),
            a.send_tagged_to(right, 7, vec![2]),
            b.recv_tagged(7, 0, vec![0]),
            c.recv_tagged(7, 0, vec![0]),
        )?;
        assert_eq!((left_msg.source, left_msg.buffer), (Some(src), vec![1]));
        assert_eq!((right_msg.source, right_msg.buffer), (Some(src), vec![2]));
        Ok(())
    };
    tokio::time::timeout(WAIT, async {
        tokio::try_join!(da.run(), db.run(), dc.run(), work)
    })
    .await
    .expect("multiple peer progress stalled")?;
    Ok(())
}
