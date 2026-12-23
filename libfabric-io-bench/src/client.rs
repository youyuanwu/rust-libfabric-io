use clap::Parser;
use libfabric_io_bench::{DRAIN, Options, Result, SETUP, Stream, drain, measure, run};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;
use tokio::time::timeout;

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    opts: Options,
    #[arg(long)]
    connect: SocketAddr,
    #[arg(long, default_value_t = 2)]
    warmup: u64,
    #[arg(long, default_value_t = 5)]
    duration: u64,
    #[arg(long)]
    target_rps: Option<u64>,
    #[arg(long, default_value = "text", value_parser = ["text", "json"])]
    report: String,
}

async fn preflight(stream: &mut (impl AsyncReadExt + AsyncWriteExt + Unpin)) -> Result {
    stream.write_all(b"x").await?;
    if stream.read_u8().await? != b'x' {
        return Err("invalid preflight echo".into());
    }
    Ok(())
}

fn main() -> Result {
    let args = Args::parse();
    let opts = args.opts;
    opts.validate()?;
    if args.duration == 0 || args.target_rps == Some(0) {
        return Err("duration and target-rps must be positive".into());
    }
    let limit = Duration::from_secs(args.warmup)
        .checked_add(Duration::from_secs(args.duration))
        .and_then(|d| d.checked_add(DRAIN))
        .and_then(|d| tokio::time::Instant::now().checked_add(d).map(|_| d))
        .ok_or("benchmark deadline overflow")?;
    run(&opts, async {
        let fabric = opts.fabric(args.connect, false)?;
        let mut drivers = JoinSet::new();
        let mut streams = Vec::with_capacity(opts.connections);
        for _ in 0..opts.connections {
            let ep = if opts.fd() {
                fabric.connect_fd(SETUP)?
            } else {
                fabric.connect(SETUP)?
            };
            streams.push(opts.start(ep, &mut drivers)?);
        }

        // Ring setup runs in the drivers. Finish it before starting the clock,
        // even when the requested warmup is zero.
        timeout(SETUP, async {
            for stream in &mut streams {
                match stream {
                    Stream::Local(io) => preflight(io).await?,
                    Stream::Shared(io) => preflight(io).await?,
                }
            }
            Result::Ok(())
        })
        .await??;
        let (report, ()) = timeout(limit, async {
            tokio::try_join!(
                measure(streams, &opts, args.warmup, args.duration, args.target_rps),
                drain(&mut drivers)
            )
        })
        .await??;
        report.print(&args.report);
        Ok(())
    })
}
