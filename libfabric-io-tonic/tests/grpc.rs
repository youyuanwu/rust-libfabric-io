use http::uri::PathAndQuery;
use libfabric_io::{
    ByteStream, Fabric, FabricInfo, Listener, SendRecvConfig, Shared, StreamDriver,
};
use libfabric_io_tonic::{FabricConnectInfo, FabricConnector, FabricStream, incoming};
use std::convert::Infallible;
use std::ffi::CStr;
use std::future::{Ready, ready};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tonic::body::Body;
use tonic::server::{NamedService, UnaryService};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use tower_service::Service;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
const WAIT: Duration = Duration::from_secs(10);

// The protobuf BytesValue mapping avoids a build script for this echo service.
#[derive(Clone)]
struct Echo(SocketAddr);

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl UnaryService<Vec<u8>> for Echo {
    type Response = Vec<u8>;
    type Future = Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, req: Request<Vec<u8>>) -> Self::Future {
        let info = req.extensions().get::<FabricConnectInfo>().unwrap();
        assert_eq!(info.local_addr, self.0);
        assert_eq!(info.remote_addr.ip(), self.0.ip());
        assert_ne!(info.remote_addr.port(), 0);
        ready(Ok(Response::new(req.into_inner())))
    }
}

impl Service<http::Request<Body>> for Echo {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(ProstCodec::<Vec<u8>, Vec<u8>>::default());
            Ok(grpc.unary(service, req).await)
        })
    }
}

async fn echo(channel: Channel, payload: Vec<u8>) -> TestResult {
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await?;
    let reply = grpc
        .unary(
            Request::new(payload.clone()),
            PathAndQuery::from_static("/test.Echo/Call"),
            ProstCodec::<Vec<u8>, Vec<u8>>::default(),
        )
        .await?;
    assert_eq!(reply.into_inner(), payload);
    Ok(())
}

type Progress = Pin<Box<dyn Future<Output = TestResult>>>;
type Connection = libfabric_io::Result<(FabricStream, Progress)>;

fn local(pair: (ByteStream, StreamDriver), fd: bool) -> Connection {
    let (stream, driver) = FabricStream::new(pair)?;
    Ok((
        stream,
        Box::pin(async move {
            if fd {
                driver.run_tokio().await?
            } else {
                driver.run().await?
            }
            Ok(())
        }),
    ))
}

fn shared(pair: (ByteStream<Shared>, StreamDriver<Shared>), fd: bool) -> Connection {
    let (stream, driver) = FabricStream::new_shared(pair)?;
    let progress = tokio::spawn(async move {
        if fd {
            driver.run_tokio().await
        } else {
            driver.run().await
        }
    });
    Ok((
        stream,
        Box::pin(async move {
            progress.await??;
            Ok(())
        }),
    ))
}

fn exercise(
    provider: &'static CStr,
    rma: bool,
    shared: bool,
    connect_stream: impl FnOnce(&Fabric) -> Connection + Send,
    accept_stream: impl FnOnce(&mut Listener) -> Connection,
) -> TestResult {
    let info = if provider == c"verbs" {
        let Some(info) = FabricInfo::local_ipv4_rma()?.into_iter().find(|info| {
            info.provider_name() == provider && info.domain_name().to_bytes().starts_with(b"rxe")
        }) else {
            tracing::warn!("SKIPPED: gRPC test requires a local RXE verbs provider");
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
            .expect("TCP provider")
    };
    let mut listener = info.open()?.listen()?;
    let addr = listener.local_addr()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(if shared { 2 } else { 1 })
        .enable_all()
        .build()?;
    std::thread::scope(|scope| {
        let handle = runtime.handle().clone();
        let client = scope.spawn(move || -> TestResult {
            handle.block_on(async {
                let (connector, mut requests) = FabricConnector::channel();
                let calls = tokio::spawn(async move {
                    let channel = Endpoint::from_shared(format!("http://{addr}"))?
                        .connect_with_connector(connector)
                        .await?;
                    tokio::try_join!(
                        echo(channel.clone(), b"hello".to_vec()),
                        echo(channel, (0..=255).cycle().take(600_000).collect()),
                    )?;
                    TestResult::Ok(())
                });
                let request = timeout(WAIT, requests.recv())
                    .await?
                    .expect("connect request");
                assert_eq!(request.address(), addr);
                let connect = if rma {
                    FabricInfo::for_connect_rma
                } else {
                    FabricInfo::for_connect
                };
                let fabric = connect(request.address())?
                    .into_iter()
                    .find(|info| info.provider_name() == provider)
                    .expect("matching provider")
                    .open()?;
                let (stream, driver) = connect_stream(&fabric)?;
                request.respond(Ok(stream))?;
                timeout(WAIT, driver).await??;
                timeout(WAIT, calls).await???;
                Ok(())
            })
        });
        let server = runtime.block_on(async {
            let (stream, driver) = accept_stream(&mut listener)?;
            let (accepted, streams) = incoming();
            accepted.send(Ok(stream)).await?;
            let server = tokio::spawn(
                Server::builder()
                    .add_service(Echo(addr))
                    .serve_with_incoming(streams),
            );
            timeout(WAIT, driver).await??;
            drop(accepted);
            timeout(WAIT, server).await???;
            TestResult::Ok(())
        });
        let client = client.join().unwrap();
        server?;
        client
    })
}

#[test]
fn tcp_messages_busy() -> TestResult {
    exercise(
        c"tcp",
        false,
        false,
        |f| local(f.connect_stream(WAIT, SendRecvConfig::default())?, false),
        |l| local(l.accept_stream(WAIT, SendRecvConfig::default())?, false),
    )
}

#[test]
fn tcp_credit_fd() -> TestResult {
    exercise(
        c"tcp",
        true,
        false,
        |f| local(f.connect_fd(WAIT)?.into_credit_ring()?, true),
        |l| local(l.accept_fd(WAIT)?.into_credit_ring()?, true),
    )
}

#[test]
fn verbs_read_fd() -> TestResult {
    exercise(
        c"verbs",
        true,
        false,
        |f| local(f.connect_read_ring_fd(WAIT)?, true),
        |l| local(l.accept_read_ring_fd(WAIT)?, true),
    )
}

#[test]
fn shared_direct_grpc() -> TestResult {
    exercise(
        c"tcp",
        false,
        true,
        |f| {
            shared(
                f.connect_stream(WAIT, SendRecvConfig::for_depth(4)?)?,
                false,
            )
        },
        |l| shared(l.accept_stream(WAIT, SendRecvConfig::for_depth(4)?)?, false),
    )?;
    exercise(
        c"tcp",
        true,
        true,
        |f| shared(f.connect_fd(WAIT)?.into_shared_credit_ring()?, true),
        |l| shared(l.accept_fd(WAIT)?.into_shared_credit_ring()?, true),
    )?;
    exercise(
        c"verbs",
        true,
        true,
        |f| shared(f.connect_read_ring_fd(WAIT)?, true),
        |l| shared(l.accept_read_ring_fd(WAIT)?, true),
    )
}

#[tokio::test]
async fn dropped_driver_fails_queued_io_instead_of_signalling_fin() -> TestResult {
    let mut listener = FabricInfo::for_listen(SocketAddr::from(([127, 0, 0, 1], 0)))?
        .into_iter()
        .find(|info| info.provider_name() == c"tcp")
        .unwrap()
        .open()?
        .listen()?;
    let addr = listener.local_addr()?;
    let (stop, wait) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || -> TestResult {
        let _ep = FabricInfo::for_connect(addr)?
            .into_iter()
            .find(|info| info.provider_name() == c"tcp")
            .unwrap()
            .open()?
            .connect(WAIT)?;
        wait.recv_timeout(WAIT)?;
        Ok(())
    });
    let (mut stream, driver) =
        FabricStream::new(listener.accept_stream(WAIT, SendRecvConfig::default())?)?;
    stream.write_all(&vec![1; 64 * 1024]).await?;
    assert!(
        timeout(Duration::from_millis(10), stream.write(&[2]))
            .await
            .is_err()
    );
    drop(driver);
    stop.send(())?;
    client.join().unwrap()?;
    assert_eq!(
        stream.read(&mut [0]).await.unwrap_err().kind(),
        io::ErrorKind::ConnectionAborted
    );
    assert_eq!(
        stream.flush().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        stream.shutdown().await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    Ok(())
}

#[tokio::test]
async fn connector_rejects_invalid_addresses_and_forwards_setup_failure() -> TestResult {
    let (mut connector, mut requests) = FabricConnector::channel();
    for uri in ["http://example.invalid:8080", "http://127.0.0.1"] {
        let err = connector.call(uri.parse()?).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
    let cancelled = tokio::select! {
        req = requests.recv() => req.unwrap(),
        _ = connector.call("http://127.0.0.1:8080".parse()?) => panic!("connected without a response"),
    };
    let err = cancelled
        .respond(Err(libfabric_io::Error::Closed))
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::ConnectionAborted);
    let client = connector.call("http://[::1]:8080".parse()?);
    let owner = async {
        let req = requests.recv().await.unwrap();
        assert_eq!(req.address(), "[::1]:8080".parse::<SocketAddr>().unwrap());
        req.respond(Err(libfabric_io::Error::Closed)).unwrap();
    };
    let (result, ()) = tokio::join!(client, owner);
    let err = result.unwrap_err();
    assert!(matches!(
        err.get_ref().unwrap().downcast_ref(),
        Some(libfabric_io::Error::Closed)
    ));
    drop(requests);
    let err = connector
        .call("http://127.0.0.1:8080".parse()?)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    Ok(())
}
