use clap::Parser;
use libfabric_io_bench::{Options, Result, SETUP, Stream, drain, run, stream_echo_conn};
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
    run(&opts, async {
        let mut listener = opts.fabric(args.bind, true)?.listen()?;
        eprintln!(
            "libfabric server listening on {} (stream-echo/{})",
            listener.local_addr()?,
            opts.transport
        );
        let mut tasks = JoinSet::new();
        // Finish all blocking accepts before measurement.
        for _ in 0..opts.connections {
            let ep = if opts.fd() {
                listener.accept_fd(SETUP)?
            } else {
                listener.accept(SETUP)?
            };
            match opts.start(ep, &mut tasks)? {
                Stream::Local(io) => tasks.spawn_local(stream_echo_conn(io)),
                Stream::Shared(io) => tasks.spawn(stream_echo_conn(io)),
            };
        }
        drain(&mut tasks).await
    })
}
