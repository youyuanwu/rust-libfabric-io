//! Fixed-size byte echo with the same request timing as the native v3 runner.

use crate::load::RateSchedule;
use crate::{BenchResult, Options, Result, Stream};
use hdrhistogram::Histogram;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::JoinSet;

fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid histogram bounds")
}

fn cpu_seconds() -> io::Result<f64> {
    let stat = std::fs::read_to_string("/proc/self/stat")?;
    // Skip the parenthesized process name, which may itself contain spaces.
    let (_, rest) = stat.rsplit_once(')').ok_or(io::ErrorKind::InvalidData)?;
    let mut times = rest.split_whitespace().skip(11);
    let mut ticks = || {
        times
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(io::ErrorKind::InvalidData)
    };
    Ok((ticks()? + ticks()?) as f64 / 100.0)
}

async fn sample(warmup: Instant, end: Instant) -> io::Result<(f64, u64)> {
    tokio::time::sleep_until(warmup.into()).await;
    let start = cpu_seconds()?;
    tokio::time::sleep_until(end.into()).await;
    let cpu = cpu_seconds()? - start;
    let rss = std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|s| s.strip_prefix("VmHWM:"))
        .and_then(|s| s.split_whitespace().next()?.parse().ok())
        .ok_or(io::ErrorKind::InvalidData)?;
    Ok((cpu, rss))
}

pub async fn measure(
    streams: Vec<Stream>,
    opts: &Options,
    warmup: u64,
    duration: u64,
    target_rps: Option<u64>,
) -> Result<BenchResult> {
    if streams.len() != opts.connections {
        return Err("stream count does not match requested connections".into());
    }
    let payload: Arc<[u8]> = vec![b'x'; opts.payload].into();
    let start = Instant::now() + Duration::from_secs(warmup);
    let end = start + Duration::from_secs(duration);
    let sampler = tokio::spawn(sample(start, end));
    let rate = target_rps.map(|r| r as f64 / opts.connections as f64);
    let mut tasks = JoinSet::new();
    for stream in streams {
        let payload = payload.clone();
        let depth = opts.in_flight;
        match stream {
            Stream::Local(io) => {
                tasks.spawn_local(stream_client_conn(io, payload, depth, start, end, rate))
            }
            Stream::Shared(io) => {
                tasks.spawn(stream_client_conn(io, payload, depth, start, end, rate))
            }
        };
    }
    let mut merged = histogram();
    while let Some(done) = tasks.join_next().await {
        let hist = done??;
        if hist.is_empty() {
            return Err("stream-echo connection completed no measured requests".into());
        }
        merged.add(&hist)?;
    }
    let (cpu, rss) = sampler.await??;
    Ok(BenchResult::from_histogram(&merged, opts, duration)
        .with_resource_usage(cpu, rss)
        .with_target_rps(target_rps.map(|r| r as f64)))
}

async fn stream_client_conn(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    payload: Arc<[u8]>,
    depth: usize,
    warmup: Instant,
    end: Instant,
    open_loop: Option<f64>,
) -> io::Result<Histogram<u64>> {
    let (mut rd, mut wr) = tokio::io::split(stream);
    let mut hist = histogram();
    let mut sent = VecDeque::with_capacity(depth);
    let mut reply = vec![0; payload.len()];
    let (mut written, mut read) = (0, 0);
    let mut schedule = open_loop.map(|rate| RateSchedule::new(rate, Instant::now()));
    let deadline = tokio::time::sleep_until((end + Duration::from_secs(3)).into());
    tokio::pin!(deadline);
    loop {
        let now = Instant::now();
        let measuring = now < end;
        if !measuring && sent.is_empty() {
            break;
        }
        // Pace only the first byte. Drain replies and finish partial requests
        // even after the measurement cutoff.
        let can_start = measuring && written == 0 && sent.len() < depth;
        let next = schedule.as_ref().map_or(now, RateSchedule::next_scheduled);
        tokio::select! {
            biased;
            _ = &mut deadline => return Err(io::ErrorKind::TimedOut.into()),
            _ = async { tokio::time::sleep_until(next.min(end).into()).await },
                if can_start && next > now => continue,
            n = wr.write(&payload[written..]), if written != 0 || (can_start && next <= now) => {
                let n = n?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                if written == 0 {
                    sent.push_back(schedule.as_mut().map_or_else(Instant::now, RateSchedule::issue));
                }
                written += n;
                if written == payload.len() {
                    written = 0;
                }
            }
            n = rd.read(&mut reply[read..]), if !sent.is_empty() => {
                let n = n?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                read += n;
                if read == payload.len() {
                    let stamp = sent.pop_front().expect("outstanding request");
                    let now = Instant::now();
                    let in_window = if open_loop.is_some() { now >= warmup } else { stamp >= warmup };
                    if in_window && now < end {
                        hist.record(now.duration_since(stamp).as_micros() as u64).map_err(io::Error::other)?;
                    }
                    read = 0;
                }
            }
        }
    }
    tokio::time::timeout(Duration::from_secs(3), wr.shutdown()).await??;
    Ok(hist)
}

pub async fn stream_echo_conn(mut stream: impl AsyncRead + AsyncWrite + Unpin) -> Result {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        stream.write_all(&buf[..n]).await?;
    }
}

#[tokio::test]
async fn partial_io_counts_complete_requests_and_paces_only_new_ones() {
    for rate in [None, Some(1.0)] {
        let (client, server) = tokio::io::duplex(11);
        let echo = tokio::spawn(stream_echo_conn(server));
        let now = Instant::now();
        let hist = stream_client_conn(
            client,
            vec![b'x'; 64].into(),
            4,
            now,
            now + Duration::from_millis(150),
            rate,
        )
        .await
        .unwrap();
        if rate.is_some() {
            assert_eq!(hist.len(), 1);
        } else {
            assert!(hist.len() > 4);
        }
        echo.await.unwrap().unwrap();
    }
}
