use futures_util::FutureExt;
use libfabric_io::{
    CompletionDriver, Error, FabricInfo, Listener, RemoteAccess, Result, TrySubmitError,
};
use std::ffi::CStr;
use std::net::SocketAddr;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);

fn tcp(infos: Vec<FabricInfo>) -> FabricInfo {
    infos
        .into_iter()
        .find(|info| info.provider_name() == c"tcp")
        .expect("TCP message provider on loopback")
}

fn listen() -> Result<Listener> {
    let addr = SocketAddr::from(([127, 0, 0, 1], 0));
    let infos = FabricInfo::for_listen(addr)?;
    for info in &infos {
        assert_eq!(info.address()?, addr);
    }
    tcp(infos).open()?.listen()
}

#[test]
fn tcp_ping_pong() -> Result<()> {
    let listener = listen()?;
    assert!(listener.local_addr()?.ip().is_loopback());
    ping_pong(listener, c"tcp")
}

#[test]
fn verbs_ping_pong() -> Result<()> {
    let Some(listener) = rxe_listener()? else {
        return Ok(());
    };
    ping_pong(listener, c"verbs")
}

fn rxe_listener() -> Result<Option<Listener>> {
    let Some(info) = FabricInfo::local_ipv4()?.into_iter().find(|info| {
        info.provider_name() == c"verbs" && info.domain_name().to_bytes().starts_with(b"rxe")
    }) else {
        tracing::warn!("SKIPPED: test requires a local RXE verbs provider");
        return Ok(None);
    };
    Ok(Some(info.open()?.listen()?))
}

fn ping_pong(mut listener: Listener, provider: &'static CStr) -> Result<()> {
    let addr = listener.local_addr()?;
    assert_ne!(addr.port(), 0);
    let client = std::thread::spawn(move || -> Result<()> {
        let fabric = FabricInfo::for_connect(addr)?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("matching client provider")
            .open()?;
        let mut endpoint = fabric.connect(WAIT)?;
        drop(fabric);
        endpoint.send(b"hello", WAIT)?;
        let mut reply = [0; 16];
        let len = endpoint.recv(&mut reply, WAIT)?;
        assert_eq!(&reply[..len], b"world");
        endpoint.send(b"ack", WAIT)
    });
    let mut endpoint = listener.accept(WAIT)?;
    drop(listener);
    assert!(matches!(
        endpoint.send_tagged(1, b"not negotiated", WAIT),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        endpoint.add_peer(addr),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        endpoint.export(vec![1], RemoteAccess::Read),
        Err(Error::Unsupported(_))
    ));
    eprintln!(
        "provider={provider:?} local_mr={}",
        endpoint.domain().requires_local_registration()
    );
    let mut buf = [0xaa; 32];
    assert_eq!(endpoint.recv(&mut buf, WAIT)?, 5);
    assert_eq!(&buf[..6], b"hello\xaa");
    endpoint.send(b"world", WAIT)?;
    let len = endpoint.recv(&mut buf, WAIT)?;
    assert_eq!(&buf[..len], b"ack");
    client.join().unwrap()
}

#[test]
fn receive_timeout_retires_endpoint_but_accept_timeout_is_retryable() -> Result<()> {
    let mut listener = listen()?;
    let short = Duration::from_millis(20);
    assert!(matches!(listener.accept(short), Err(Error::Timeout(_))));
    let addr = listener.local_addr()?;
    let (done, wait) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let _endpoint = tcp(FabricInfo::for_connect(addr)?).open()?.connect(WAIT)?;
        wait.recv_timeout(WAIT).expect("server finished");
        Ok(())
    });
    let mut endpoint = listener.accept(WAIT)?;
    let mut buf = [42; 8];
    assert!(matches!(
        endpoint.recv(&mut buf, short),
        Err(Error::Timeout(_))
    ));
    assert_eq!(buf, [42; 8]);
    assert!(matches!(endpoint.send(b"late", WAIT), Err(Error::Closed)));
    done.send(()).unwrap();
    client.join().unwrap()
}

#[test]
fn truncated_message_reports_completion_error_without_copying() -> Result<()> {
    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let (done, wait) = std::sync::mpsc::channel();
    let client = oversized_send(addr, wait);
    let mut endpoint = listener.accept(WAIT)?;
    let mut buf = [42; 2];
    let error = endpoint.recv(&mut buf, WAIT).unwrap_err();
    done.send(()).unwrap();
    assert!(
        matches!(error, Error::Fabric { code, .. } if code == libfabric_io_sys::FI_ETRUNC as i32),
        "{error}"
    );
    assert_eq!(buf, [42; 2]);
    client.join().unwrap()
}

fn oversized_send(
    addr: SocketAddr,
    wait: std::sync::mpsc::Receiver<()>,
) -> std::thread::JoinHandle<Result<()>> {
    std::thread::spawn(move || -> Result<()> {
        let mut endpoint = tcp(FabricInfo::for_connect(addr)?).open()?.connect(WAIT)?;
        let sent = endpoint.send(b"too long", WAIT);
        wait.recv_timeout(WAIT).expect("server finished");
        // TCP can cancel the send when the receiver closes on FI_ETRUNC.
        match sent {
            Err(Error::Fabric { code, .. }) if code == libfabric_io_sys::FI_ECANCELED as i32 => {
                Ok(())
            }
            other => other,
        }
    })
}

#[tokio::test]
async fn async_truncation_reaches_the_receive_ticket() -> Result<()> {
    let mut listener = listen()?;
    let (done, wait) = std::sync::mpsc::channel();
    let client = oversized_send(listener.local_addr()?, wait);
    let (ep, driver) = listener.accept(WAIT)?.into_async(1)?;
    let received = ep.try_recv(vec![0; 2]).unwrap();
    drop(ep);
    let (progress, result) =
        tokio::time::timeout(WAIT, async { tokio::join!(driver.run(), received) })
            .await
            .expect("completion driver stalled");
    done.send(()).unwrap();
    assert!(
        matches!(progress, Ok(()) | Err(Error::Closed)),
        "{progress:?}"
    );
    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::Fabric { operation: "fi_cq_read", code, .. } if code == libfabric_io_sys::FI_ETRUNC as i32),
        "{error}"
    );
    client.join().unwrap()
}

#[tokio::test]
async fn async_tcp_messages() -> Result<()> {
    async_exchange(listen()?, c"tcp", Listener::accept, CompletionDriver::run).await
}

#[tokio::test]
async fn async_verbs_messages() -> Result<()> {
    let Some(listener) = rxe_listener()? else {
        return Ok(());
    };
    async_exchange(listener, c"verbs", Listener::accept, CompletionDriver::run).await
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn async_tcp_wait_fd() -> Result<()> {
    async_exchange(
        listen()?,
        c"tcp",
        Listener::accept_fd,
        CompletionDriver::run_tokio,
    )
    .await
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn async_verbs_wait_fd() -> Result<()> {
    let Some(listener) = rxe_listener()? else {
        return Ok(());
    };
    async_exchange(
        listener,
        c"verbs",
        Listener::accept_fd,
        CompletionDriver::run_tokio,
    )
    .await
}

async fn async_exchange<F: Future<Output = Result<()>>>(
    mut listener: Listener,
    provider: &'static CStr,
    accept: fn(&mut Listener, Duration) -> Result<libfabric_io::Endpoint>,
    run: impl FnOnce(CompletionDriver) -> F,
) -> Result<()> {
    let addr = listener.local_addr()?;
    let (done, wait) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let info = FabricInfo::for_connect(addr)?
            .into_iter()
            .find(|info| info.provider_name() == provider)
            .expect("matching client provider");
        let mut endpoint = info.open()?.connect(WAIT)?;
        let mut reply = [0; 8];
        assert_eq!(endpoint.recv(&mut reply, WAIT)?, 5);
        assert_eq!(&reply[..5], b"ready");
        for message in [b"one", b"two", b"end"] {
            endpoint.send(message, WAIT)?;
        }
        wait.recv_timeout(WAIT).expect("server finished");
        Ok(())
    });
    let (ep, driver) = accept(&mut listener, WAIT)?.into_async(2)?;
    let first = ep.try_recv(vec![0; 8]).unwrap();
    let second = ep.try_recv(vec![0; 8]).unwrap();
    drop(first);
    let spare = match ep.try_recv(vec![42; 8]) {
        Err(TrySubmitError::WouldBlock(buffer)) => buffer,
        _ => panic!("a detached receive must still occupy its slot"),
    };
    let message = b"ready".to_vec();
    let address = message.as_ptr();
    let sent = ep.try_send(message).unwrap();
    let work = async move {
        let last = ep.recv(spare).await?;
        assert_eq!(&last.buffer[..last.len], b"end");
        assert_eq!(last.buffer[last.len], 42);
        let second = second.await?;
        assert_eq!(&second.buffer[..second.len], b"two");
        let returned = sent.await?;
        assert_eq!(returned.as_ptr(), address);
        assert_eq!(returned, b"ready");
        Ok(())
    };
    let result = tokio::time::timeout(WAIT, async { tokio::try_join!(run(driver), work) })
        .await
        .expect("completion driver stalled");
    let _ = done.send(());
    result?;
    client.join().unwrap()
}

#[tokio::test]
async fn dropping_driver_closes_pending_and_waiting_operations() -> Result<()> {
    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let (done, wait) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let _ep = tcp(FabricInfo::for_connect(addr)?).open()?.connect(WAIT)?;
        wait.recv_timeout(WAIT).expect("server finished");
        Ok(())
    });
    let (ep, driver) = listener.accept(WAIT)?.into_async(1)?;
    let ticket = ep.try_recv(vec![0; 32]).unwrap();
    let mut waiting = Box::pin(ep.recv(vec![0; 32]));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut waiting)
            .await
            .is_err()
    );
    drop(driver);
    assert!(matches!(ticket.await, Err(Error::Closed)));
    assert!(matches!(waiting.await, Err(Error::Closed)));
    assert!(matches!(ep.send(vec![1]).await, Err(Error::Closed)));
    done.send(()).unwrap();
    client.join().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_concurrent_submissions_and_last_handle_shutdown() -> Result<()> {
    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let (done, wait) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> Result<()> {
        let mut peer = tcp(FabricInfo::for_connect(addr)?).open()?.connect(WAIT)?;
        let mut messages = Vec::new();
        for _ in 0..64 {
            let mut msg = [0];
            assert_eq!(peer.recv(&mut msg, WAIT)?, 1);
            messages.push(msg[0]);
        }
        messages.sort_unstable();
        assert_eq!(messages, (0..64).collect::<Vec<_>>());
        peer.send(b"ok", WAIT)?;
        wait.recv_timeout(WAIT)
            .expect("driver stopped without peer disconnect");
        Ok(())
    });
    let (ep, driver) = listener.accept(WAIT)?.into_shared(1)?;
    let progress = tokio::spawn(driver.run());
    let reply = ep.try_recv(vec![0; 2]).unwrap();
    let mut sends = tokio::task::JoinSet::new();
    for i in 0..64 {
        let ep = ep.clone();
        sends.spawn(async move {
            assert_eq!(ep.send(vec![i]).await?, [i]);
            Result::Ok(())
        });
    }
    drop(ep);
    tokio::time::timeout(WAIT, async {
        while let Some(sent) = sends.join_next().await {
            sent.unwrap()?;
        }
        assert_eq!(reply.await?.buffer, b"ok");
        progress.await.unwrap()
    })
    .await
    .expect("shared admission or driver stalled")?;
    done.send(()).unwrap();
    client.join().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_abort_with_detached_and_blocked_receivers() -> Result<()> {
    let mut listener = listen()?;
    let addr = listener.local_addr()?;
    let client = std::thread::spawn(move || {
        tcp(FabricInfo::for_connect(addr)?)
            .open()?
            .connect(WAIT)?
            .into_shared(1)
    });
    let (ep, driver) = listener.accept(WAIT)?.into_shared(2)?;
    let _peer = client.join().unwrap()?;
    drop(ep.try_recv(vec![0; 8]).unwrap());
    let ticket = ep.try_recv(vec![0; 8]).unwrap();
    let mut blocked = Box::pin(ep.recv(vec![0; 8]));
    assert!((&mut blocked).now_or_never().is_none());
    let other = ep.clone();
    let abort = tokio::spawn(async move { other.abort() });
    drop(driver);
    abort.await.unwrap()?;
    assert!(matches!(ticket.await, Err(Error::Closed)));
    assert!(matches!(
        tokio::time::timeout(WAIT, blocked).await.unwrap(),
        Err(Error::Closed)
    ));
    Ok(())
}
