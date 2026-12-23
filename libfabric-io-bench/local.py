"""Run pinned libfabric stream echo on local RXE, optionally alongside native v3 binaries."""

import argparse
import csv
import itertools
import json
import math
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COUNTERS = ("rcvd_rnr_err", "completer_retry_err", "out_of_seq_request")


def query(*args):
    return json.loads(subprocess.check_output(args, cwd=ROOT, text=True))


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def environment(device, workers):
    links = [link for link in query("rdma", "-j", "link", "show")
             if link["ifname"].startswith("rxe") and link["state"] == "ACTIVE"
             and (not device or link["ifname"] == device)]
    if len(links) != 1:
        raise ValueError("expected one active RXE link; select one with device=rxe0")
    link = links[0]
    interfaces = query("ip", "-j", "-4", "addr", "show", "dev", link["netdev"], "scope", "global")
    ips = [addr["local"] for interface in interfaces for addr in interface["addr_info"]]
    if len(ips) != 1:
        raise ValueError(f"expected one global IPv4 address on {link['netdev']}, got {ips}")
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        cores.setdefault(siblings.read_text().strip(), cpu)
    if len(cores) < 2 * workers:
        raise ValueError(f"need {2 * workers} physical cores in the allowed CPU set")
    cpus = list(cores.values())[-2 * workers:]
    return dict(device=link["ifname"], link=f"{link['ifname']}/{link['port']}",
                ip=ips[0], server_cpus=cpus[::2], client_cpus=cpus[1::2])


def counters(link):
    stats, = query("rdma", "-j", "statistic", "show", "link", link)
    if not all(isinstance(stats.get(key), int) for key in COUNTERS):
        raise ValueError(f"missing RXE counters on {link}")
    return {key: stats[key] for key in COUNTERS}


def plan(arguments):
    options = {}
    for arg in arguments:
        key, sep, value = arg.partition("=")
        if not sep or not value or key in options:
            raise ValueError(f"expected a unique key=value, got {arg!r}")
        options[key] = value

    def axis(key, default, choices=None):
        values = list(dict.fromkeys(options.pop(key, default).split(",")))
        if choices:
            if not all(v in choices for v in values):
                raise ValueError(f"{key} must be one of {choices}")
            return values
        if not all(v.isdecimal() and int(v) > 0 for v in values):
            raise ValueError(f"{key} requires positive integers")
        return list(map(int, values))

    transports = axis("transport", "read-ring", ("send-recv", "credit-ring", "read-ring"))
    modes = axis("completion_mode", "fd", ("fd", "busy-poll"))
    backends = axis("backend", "libfabric", ("native", "libfabric"))
    if "threading" in options and "libfabric" not in backends:
        raise ValueError("threading requires the libfabric backend")
    threading = axis("threading", "local", ("local", "shared"))
    workers = axis("threads", "1")
    if "libfabric" in backends and "local" in threading and workers != [1]:
        raise ValueError("local mode requires threads=1; use threading=shared for multiple workers")
    executions = [(backend, model) for backend in backends
                  for model in (threading if backend == "libfabric" else ["native"])]
    payloads = axis("payload", "64")
    depths = axis("in_flight", "4")
    connections = axis("connections", "1")
    duration = int(options.pop("duration", "5"))
    warmup = int(options.pop("warmup", "2"))
    repeats = int(options.pop("repeats", "3"))
    device = options.pop("device", None)
    if options or duration < 1 or warmup < 0 or repeats < 1:
        raise ValueError(f"invalid duration, warmup, repeats or unknown options: {list(options)}")
    points = []
    for payload, transport, depth, count, mode, threads, (backend, model) in itertools.product(
            payloads, transports, depths, connections, modes, workers, executions):
        point = dict(backend=backend, mode="stream-echo", transport=transport, completion_mode=mode,
                     threads=threads, threading=model, payload=payload, in_flight=depth, connections=count,
                     warmup=warmup, duration=duration)
        if transport == "read-ring":
            point.update(ring_max_msg=4096, ring_queue_depth=43)
        elif transport == "credit-ring":
            size, slots = (65536, 8) if backend == "libfabric" else (4096, 7)
            point.update(ring_max_msg=size, ring_queue_depth=slots)
        points.append(point)
    return device, repeats, points


def listening(server, log, ip):
    deadline = time.monotonic() + 10
    while server.poll() is None:
        match = re.search(r"(?:v3|libfabric) server listening on (" + re.escape(ip) + r":\d+) ",
                          log.read_text())
        if match:
            return match[1]
        if time.monotonic() >= deadline:
            raise RuntimeError(f"server startup timed out: {log}")
        time.sleep(0.02)
    raise RuntimeError(f"server exited {server.returncode} during startup: {log}")


def validate(data, point):
    if not isinstance(data, dict):
        raise ValueError("expected a JSON benchmark result")
    expected = {k: point[k] for k in ("mode", "transport", "completion_mode", "threads",
                                     "connections", "in_flight")}
    expected.update(payload_bytes=point["payload"], duration_secs=point["duration"], errors=0)
    if point["backend"] == "libfabric":
        expected.update(backend="libfabric", threading=point["threading"])
    else:
        expected.update(api_version="v3")
    for key, value in expected.items():
        if data.get(key) != value:
            raise ValueError(f"expected {key}={value}, got {data.get(key)}")
    metrics = [data.get(k) for k in ("total_requests", "throughput_rps", "cpu_us_per_op", "peak_rss_kb")]
    metrics.extend(data.get("latency_us", {}).get(k) for k in ("p50", "p99", "max"))
    if not all(isinstance(n, (float, int)) and math.isfinite(n) and n >= 0 for n in metrics) or min(metrics[:2]) == 0:
        raise ValueError(f"invalid measurement: {metrics}")


def attempt(binaries, env, point, directory, name):
    fabric = point["backend"] == "libfabric"
    prefix = "libfabric-bench" if fabric else "rdma-bench"
    common = []
    child_env = os.environ.copy()
    if fabric:
        common.extend(["--device", env["device"], "--threading", point["threading"]])
        child_env.setdefault("FI_MR_CACHE_MONITOR", "disabled")
    for key in ("mode", "transport", "completion_mode", "threads", "connections", "in_flight",
                "payload", "ring_max_msg", "ring_queue_depth"):
        if key in point:
            common.extend(["--" + key.replace("_", "-"), str(point[key])])
    log = directory / "logs" / f"{name}-server.log"
    raw = log.with_name(f"{name}-client.json")
    server_cpus = ",".join(map(str, env["server_cpus"][-point["threads"]:]))
    client_cpus = ",".join(map(str, env["client_cpus"][-point["threads"]:]))
    before = counters(env["link"])
    with log.open("w") as stderr:
        server = subprocess.Popen(["taskset", "-c", server_cpus,
                                   binaries / f"{prefix}-server", "--bind", env["ip"] + ":0",
                                   *common], stdout=stderr, stderr=stderr, env=child_env)
        try:
            addr = listening(server, log, env["ip"])
            with raw.open("w") as output, log.with_name(f"{name}-client.log").open("w") as errors:
                subprocess.run(["taskset", "-c", client_cpus,
                                binaries / f"{prefix}-client", "--connect", addr, *common,
                                "--report", "json", "--warmup", str(point["warmup"]),
                                "--duration", str(point["duration"])],
                               stdout=output, stderr=errors, check=True, env=child_env,
                               timeout=point["warmup"] + point["duration"] + 30 + point["connections"])
            if fabric:
                server.wait(timeout=10)
            elif server.poll() is not None:
                raise RuntimeError(f"native server exited early: {log}")
        finally:
            if server.poll() is None:
                server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
                raise RuntimeError(f"server shutdown timed out: {log}") from None
    if server.returncode:
        raise RuntimeError(f"server exited {server.returncode}: {log}")
    data = json.loads(raw.read_text())
    validate(data, point)
    after = counters(env["link"])
    delta = {k: after[k] - before[k] for k in COUNTERS}
    if min(delta.values()) < 0:
        raise ValueError("RXE counters reset during measurement")
    save(directory / "results" / f"{name}.json", dict(data, rxe=delta))
    return dict(sample=name, **point, throughput_rps=data["throughput_rps"],
                total_requests=data["total_requests"], cpu_us_per_op=data["cpu_us_per_op"],
                peak_rss_kb=data["peak_rss_kb"], p50_us=data["latency_us"]["p50"],
                p99_us=data["latency_us"]["p99"], max_us=data["latency_us"]["max"], **delta)


def report(directory, rows):
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with (directory / "summary.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    lines = ["# RXE stream echo", "", "Medians of completed runs. CPU is client-side; "
             "RXE counters are link-wide totals including setup and warmup.", "",
             "| bytes | conns | depth | transport | completion | workers | backend | threading | runs | req/s | vs native | "
             "CPU/op us | p50 us | p99 us | worst us | RNR | retries | out of seq |",
             "|---:|---:|---:|---|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    groups = {}
    for row in rows:
        key = tuple(row[k] for k in ("payload", "connections", "in_flight", "transport", "completion_mode", "threads"))
        groups.setdefault(key, {}).setdefault((row["backend"], row["threading"]), []).append(row)
    for key, versions in groups.items():
        baseline = None
        for backend, model in (("native", "native"), ("libfabric", "local"), ("libfabric", "shared")):
            if (backend, model) not in versions:
                continue
            samples = versions[backend, model]
            rate, cpu, p50, p99 = (statistics.median(s[k] for s in samples)
                                   for k in ("throughput_rps", "cpu_us_per_op", "p50_us", "p99_us"))
            change = f"{rate / baseline - 1:+.1%}" if baseline else "-"
            if backend == "native":
                baseline = rate
            worst = max(s["max_us"] for s in samples)
            totals = " | ".join(str(sum(s[k] for s in samples)) for k in COUNTERS)
            lines.append(f"| {' | '.join(map(str, key))} | {backend} | {model} | {len(samples)} | {rate:,.1f} | "
                         f"{change} | {cpu:.3f} | {p50:.1f} | {p99:.1f} | {worst} | {totals} |")
    text = "\n".join(lines) + "\n"
    (directory / "report.md").write_text(text)
    print(text)


def run(args):
    device, repeats, points = plan(args.options)
    env = environment(device, max(p["threads"] for p in points))
    binaries = {}
    if any(p["backend"] == "native" for p in points):
        if not args.native_bin:
            raise ValueError("supply --native-bin with a directory containing native v3 binaries")
        binaries["native"] = args.native_bin.resolve()
    if any(p["backend"] == "libfabric" for p in points):
        if args.build:
            subprocess.run(["cargo", "build", "--release", "--locked", "-p", "libfabric-io-bench"],
                           cwd=ROOT, check=True)
        metadata = query("cargo", "metadata", "--no-deps", "--format-version", "1")
        binaries["libfabric"] = Path(metadata["target_directory"]) / "release"
    directory = args.output.resolve() / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    (directory / "results").mkdir(parents=True)
    (directory / "logs").mkdir()
    save(directory / "environment.json", env)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT):
        commit += "-dirty"
    save(directory / "config.json", dict(points=points, repeats=repeats, command=sys.argv, commit=commit,
                                        binaries={k: str(v) for k, v in binaries.items()}))
    print(f"Collection: {directory}", flush=True)
    rows = []
    for index, point in enumerate(points):
        for repeat in range(1, repeats + 1):
            name = f"{index:05d}-{repeat}"
            print(f"{name}: {point}", flush=True)
            rows.append(attempt(binaries[point["backend"]], env, point, directory, name))
    report(directory, rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", action="store_true", help="build the libfabric release binaries")
    parser.add_argument("--native-bin", type=Path, help="optional prebuilt native v3 benchmark directory")
    parser.add_argument("--output", type=Path, default=ROOT / "target/bench/local-rxe")
    parser.add_argument("options", nargs="*", metavar="key=value")
    try:
        run(parser.parse_args())
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        sys.exit(f"error: {exc}")
