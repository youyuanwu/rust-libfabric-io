//! Libfabric verbs setup and caller-driven progress for local stream echo.

mod echo;
mod load;
mod report;

pub use echo::{measure, stream_echo_conn};
use libfabric_io::{ByteStream, Endpoint, Fabric, FabricInfo, Shared, StreamDriver, Threading};
pub use report::{BenchResult, PollMode};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::task::{JoinSet, LocalSet};

pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub const SETUP: Duration = Duration::from_secs(5);
pub const DRAIN: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Execution {
    Local,
    Shared,
}

pub enum Stream {
    Local(ByteStream),
    Shared(ByteStream<Shared>),
}

#[derive(clap::Args)]
pub struct Options {
    #[arg(long, default_value = "stream-echo", value_parser = ["stream-echo"])]
    mode: String,
    #[arg(long, default_value = "read-ring", value_parser = ["send-recv", "read-ring", "credit-ring"])]
    pub transport: String,
    #[arg(long, value_enum, default_value = "fd")]
    pub completion_mode: PollMode,
    /// The verbs domain on the requested interface (e.g. rxe0).
    #[arg(long)]
    device: String,
    #[arg(long, value_enum, default_value = "local")]
    pub threading: Execution,
    #[arg(long, default_value_t = 1)]
    pub threads: usize,
    #[arg(long, default_value_t = 1)]
    pub connections: usize,
    #[arg(long, default_value_t = 4)]
    pub in_flight: usize,
    #[arg(long, default_value_t = 64)]
    pub payload: usize,
    #[arg(long)]
    ring_max_msg: Option<usize>,
    #[arg(long)]
    ring_queue_depth: Option<usize>,
}

impl Options {
    pub fn validate(&self) -> Result {
        if self.threads == 0 || self.connections == 0 || self.in_flight == 0 || self.payload == 0 {
            return Err("threads, connections, in-flight and payload must be positive".into());
        }
        if self.threading == Execution::Local && self.threads != 1 {
            return Err(
                "local mode uses one owner; select --threading shared for multiple workers".into(),
            );
        }
        let limits = match self.transport.as_str() {
            "read-ring" => Some((4096, 43)),
            "credit-ring" => Some((65536, 8)),
            _ => None,
        };
        if self
            .ring_max_msg
            .is_some_and(|n| Some(n) != limits.map(|l| l.0))
            || self
                .ring_queue_depth
                .is_some_and(|n| Some(n) != limits.map(|l| l.1))
        {
            return Err(
                "unsupported ring limits: read-ring uses 4096/43, credit-ring uses 65536/8".into(),
            );
        }
        Ok(())
    }

    pub fn fabric(&self, addr: SocketAddr, listen: bool) -> Result<Fabric> {
        let discover = match (listen, self.transport.as_str()) {
            (true, "send-recv") => FabricInfo::for_listen,
            (false, "send-recv") => FabricInfo::for_connect,
            (true, _) => FabricInfo::for_listen_rma,
            (false, _) => FabricInfo::for_connect_rma,
        };
        let info = discover(addr)?
            .into_iter()
            .find(|info| {
                info.provider_name() == c"verbs"
                    && info.domain_name().to_bytes() == self.device.as_bytes()
            })
            .ok_or_else(|| format!("no verbs provider for {addr} on {}", self.device))?;
        eprintln!(
            "libfabric verbs on {} ({}, {:?})",
            self.device, self.transport, self.completion_mode
        );
        Ok(info.open()?)
    }

    pub fn fd(&self) -> bool {
        self.completion_mode == PollMode::Fd
    }

    pub fn start(&self, ep: Endpoint, tasks: &mut JoinSet<Result>) -> Result<Stream> {
        match self.threading {
            Execution::Local => {
                let (stream, driver) = match self.transport.as_str() {
                    "send-recv" => ep.into_stream()?,
                    "read-ring" => ep.into_read_ring()?,
                    "credit-ring" => ep.into_credit_ring()?,
                    _ => return Err("unsupported libfabric stream".into()),
                };
                tasks.spawn_local(drive(driver, self.fd()));
                Ok(Stream::Local(stream))
            }
            Execution::Shared => {
                let (stream, driver) = match self.transport.as_str() {
                    "send-recv" => ep.into_shared_stream()?,
                    "read-ring" => ep.into_shared_read_ring()?,
                    "credit-ring" => ep.into_shared_credit_ring()?,
                    _ => return Err("unsupported libfabric stream".into()),
                };
                tasks.spawn(drive(driver, self.fd()));
                Ok(Stream::Shared(stream))
            }
        }
    }
}

async fn drive<M: Threading>(driver: StreamDriver<M>, fd: bool) -> Result {
    if fd {
        driver.run_tokio().await?;
    } else {
        driver.run().await?;
    }
    Ok(())
}

pub async fn drain(tasks: &mut JoinSet<Result>) -> Result {
    while let Some(done) = tasks.join_next().await {
        done??;
    }
    Ok(())
}

pub fn run(opts: &Options, work: impl Future<Output = Result>) -> Result {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(opts.threads)
        .enable_all()
        .build()?;
    match opts.threading {
        Execution::Local => LocalSet::new().block_on(&runtime, work),
        Execution::Shared => runtime.block_on(work),
    }
}
