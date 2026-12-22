use libfabric_io::{Error, FabricInfo, Listener, Result};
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
    let Some(info) = FabricInfo::local_ipv4()?.into_iter().find(|info| {
        info.provider_name() == c"verbs" && info.domain_name().to_bytes().starts_with(b"rxe")
    }) else {
        tracing::warn!("SKIPPED: test requires a local RXE verbs provider");
        return Ok(());
    };
    ping_pong(info.open()?.listen()?, c"verbs")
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
    let client = std::thread::spawn(move || -> Result<()> {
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
    });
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
