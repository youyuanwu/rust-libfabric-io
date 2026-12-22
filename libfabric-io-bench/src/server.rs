use clap::Parser;
use libfabric_io_bench::{Options, Result, SETUP, drain, run, stream_echo_conn};
use std::net::SocketAddr;
use tokio::task::JoinSet;

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    opts: Options,
    #[arg(long)]
    bind: SocketAddr,
}

fn main() -> Result {
    let args = Args::parse();
    let opts = args.opts;
    opts.validate()?;
    run(async {
        let mut listener = opts.fabric(args.bind, true)?.listen()?;
        eprintln!(
            "libfabric server listening on {} (stream-echo/{})",
            listener.local_addr()?,
            opts.transport
        );
        let mut tasks = JoinSet::new();
        // Connection setup blocks the owner thread. Accept this run's entire
        // cohort before scheduling traffic; never accept during measurement.
        for _ in 0..opts.connections {
            let ep = if opts.fd() {
                listener.accept_fd(SETUP)?
            } else {
                listener.accept(SETUP)?
            };
            let (stream, driver) = opts.stream(ep)?;
            opts.drive(&mut tasks, driver);
            tasks.spawn_local(async move {
                stream_echo_conn(stream).await?;
                Ok(())
            });
        }
        drain(&mut tasks).await
    })
}
