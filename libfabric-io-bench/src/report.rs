use crate::{Execution, Options};
use hdrhistogram::Histogram;
use serde::Serialize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PollMode {
    #[default]
    Fd,
    BusyPoll,
}

#[derive(Serialize)]
pub struct BenchResult {
    pub backend: &'static str,
    pub completion_mode: PollMode,
    pub mode: &'static str,
    pub transport: String,
    pub connections: usize,
    pub threads: usize,
    pub threading: Execution,
    /// Requests kept outstanding per connection.
    pub in_flight: usize,
    pub duration_secs: u64,
    pub payload_bytes: usize,
    pub total_requests: u64,
    pub throughput_rps: f64,
    /// Target offered request rate for open-loop (`--target-rps`) runs; absent
    /// for the default closed-loop saturation runs (via `skip_serializing_if`).
    /// `throughput_rps` is always the *achieved* delivered rate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_rps: Option<f64>,
    pub latency_us: LatencyStats,
    pub errors: u64,
    /// Client-side user+system CPU seconds consumed during the measured window
    /// (all threads).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_seconds: Option<f64>,
    /// CPU microseconds spent per request (`cpu_seconds / total_requests`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_us_per_op: Option<f64>,
    /// Peak resident set size in kilobytes (process lifetime high-water mark).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_rss_kb: Option<u64>,
}

#[derive(Serialize)]
pub struct LatencyStats {
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub p999: f64,
    pub min: f64,
    pub max: f64,
    pub avg: f64,
}

impl BenchResult {
    pub(crate) fn from_histogram(
        hist: &Histogram<u64>,
        opts: &Options,
        duration_secs: u64,
    ) -> Self {
        let total = hist.len();
        let throughput = if duration_secs > 0 {
            total as f64 / duration_secs as f64
        } else {
            0.0
        };
        Self {
            backend: "libfabric",
            completion_mode: opts.completion_mode,
            mode: "stream-echo",
            transport: opts.transport.clone(),
            connections: opts.connections,
            threads: opts.threads,
            threading: opts.threading,
            in_flight: opts.in_flight,
            duration_secs,
            payload_bytes: opts.payload,
            total_requests: total,
            throughput_rps: throughput,
            target_rps: None,
            latency_us: LatencyStats {
                p50: hist.value_at_quantile(0.50) as f64,
                p95: hist.value_at_quantile(0.95) as f64,
                p99: hist.value_at_quantile(0.99) as f64,
                p999: hist.value_at_quantile(0.999) as f64,
                min: hist.min() as f64,
                max: hist.max() as f64,
                avg: hist.mean(),
            },
            errors: 0,
            cpu_seconds: None,
            cpu_us_per_op: None,
            peak_rss_kb: None,
        }
    }

    /// Attach client-side resource usage measured over the benchmark window.
    pub fn with_resource_usage(mut self, cpu_seconds: f64, peak_rss_kb: u64) -> Self {
        self.cpu_us_per_op = if self.total_requests > 0 {
            Some(cpu_seconds / self.total_requests as f64 * 1e6)
        } else {
            None
        };
        self.cpu_seconds = Some(cpu_seconds);
        self.peak_rss_kb = Some(peak_rss_kb);
        self
    }

    /// Record the open-loop target rate (`--target-rps`). `None` (the default,
    /// closed-loop) leaves the field absent from the output.
    pub fn with_target_rps(mut self, target_rps: Option<f64>) -> Self {
        self.target_rps = target_rps;
        self
    }

    pub fn print(&self, format: &str) {
        match format {
            "json" => self.print_json(),
            _ => self.print_text(),
        }
    }

    pub fn print_text(&self) {
        println!("=== Libfabric Benchmark Results ===");
        println!("Completion:   {:?}", self.completion_mode);
        println!("Mode:         {}", self.mode);
        println!("Transport:    {}", self.transport);
        println!("Connections:  {}", self.connections);
        println!("Threads:      {}", self.threads);
        println!("Threading:    {:?}", self.threading);
        println!("In-flight:    {}", self.in_flight);
        println!("Duration:     {}s", self.duration_secs);
        println!("Payload:      {} bytes", self.payload_bytes);
        println!();
        println!("Throughput:   {:.0} req/s", self.throughput_rps);
        if let Some(target) = self.target_rps {
            println!("Target rate:  {target:.0} req/s (open-loop)");
        }
        println!("Latency:");
        println!("  p50:        {:.1} µs", self.latency_us.p50);
        println!("  p95:        {:.1} µs", self.latency_us.p95);
        println!("  p99:        {:.1} µs", self.latency_us.p99);
        println!("  p999:       {:.1} µs", self.latency_us.p999);
        println!("  min:        {:.1} µs", self.latency_us.min);
        println!("  max:        {:.1} µs", self.latency_us.max);
        println!("  avg:        {:.1} µs", self.latency_us.avg);
        println!("Errors:       {}", self.errors);
        if let Some(cpu) = self.cpu_seconds {
            println!("CPU time:     {cpu:.2} s");
        }
        if let Some(cpu_op) = self.cpu_us_per_op {
            println!("CPU/op:       {cpu_op:.3} µs");
        }
        if let Some(rss) = self.peak_rss_kb {
            println!("Peak RSS:     {rss} KB");
        }
    }

    pub fn print_json(&self) {
        println!(
            "{}",
            serde_json::to_string_pretty(self).expect("serialize JSON")
        );
    }
}
