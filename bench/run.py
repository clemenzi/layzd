#!/usr/bin/env python3
"""Measure a release daemon and a direct loopback baseline."""
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import platform
import queue
import re
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
TIMEOUT = 15
HOST = "127.0.0.1"


def capture(command):
    try:
        completed = subprocess.run(command, capture_output=True, text=True, timeout=30)
        return completed.stdout.strip() if completed.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def ports(count):
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind((HOST, 0))
        return [sock.getsockname()[1] for sock in sockets]


def config(public, idle, target=None):
    command = [sys.executable, str(ROOT / "bench/echo.py")]
    text = f'[defaults]\nbind = "{HOST}"\nidle = {idle}\nmax_connections = 128\n\n[services]\n'
    for i, port in enumerate(public):
        text += f"\n[services.echo{i}]\nport = {port}\ncommand = {json.dumps(command, ensure_ascii=False)}\n"
        if target is not None:
            text += f"target = {target}\n"
    return text


def wait_log(messages, fragment):
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        try:
            if fragment in messages.get(timeout=deadline - time.monotonic()):
                return
        except queue.Empty:
            break
    raise RuntimeError(f"daemon did not log {fragment!r}")


@contextlib.contextmanager
def daemon(binary, document, capture_stops=False):
    with tempfile.TemporaryDirectory(prefix="lazyd-bench-") as directory:
        path = Path(directory) / "lazy"
        path.mkdir()
        (path / "services.toml").write_text(document, encoding="utf-8")
        env = dict(os.environ, XDG_CONFIG_HOME=directory)
        messages = queue.Queue()
        started = time.perf_counter()
        child = subprocess.Popen(
            [str(binary)], env=env, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
        )

        def read_logs():
            for line in child.stderr:
                if "lazyd: ready" in line or (capture_stops and "stopped generation" in line):
                    messages.put(line)
                if "failed" in line:
                    print(line.rstrip(), file=sys.stderr)

        reader = threading.Thread(target=read_logs)
        reader.start()
        try:
            wait_log(messages, "lazyd: ready")
            yield child.pid, (time.perf_counter() - started) * 1000, messages
        finally:
            if child.poll() is None:
                child.terminate()
            try:
                status = child.wait(timeout=TIMEOUT)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
            finally:
                reader.join(timeout=TIMEOUT)
                child.stderr.close()
            if status:
                raise RuntimeError(f"daemon exited with status {status}")


def process_metrics(pid, footprint=False):
    info = capture(["ps", "-o", "rss=,%cpu=,time=", "-p", str(pid)])
    if info is None:
        raise RuntimeError("ps could not read daemon process metrics")
    rss, cpu, cpu_time = info.split()
    result = {"rss_kib": int(rss), "cpu_percent_ps": float(cpu), "cumulative_cpu_time_ps": cpu_time}
    if sys.platform == "darwin":
        threads = capture(["ps", "-M", "-p", str(pid)])
        result["threads"] = len(threads.splitlines()) - 1 if threads else None
        if footprint:
            report = capture(["footprint", "-p", str(pid)])
            match = re.search(r"^\s*phys_footprint:\s*([^\n]+)", report or "", re.MULTILINE)
            if not match:
                match = re.search(r"\bFootprint:\s*([0-9.]+\s+[A-Za-z]+)", report or "")
            result["physical_footprint"] = match.group(1).strip() if match else None
    elif sys.platform == "linux":
        fields = {}
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            key, _, value = line.partition(":")
            if key in {"Threads", "VmHWM", "VmRSS"}:
                fields[key] = int(value.split()[0])
        result.update(
            threads=fields["Threads"], proc_rss_kib=fields["VmRSS"], peak_rss_kib=fields["VmHWM"]
        )
    return result


def connection(port):
    return socket.create_connection((HOST, port), timeout=TIMEOUT)


def message(sock, payload):
    sock.sendall(payload)
    received = bytearray()
    while len(received) < len(payload):
        part = sock.recv(len(payload) - len(received))
        if not part:
            raise ConnectionError("unexpected EOF")
        received.extend(part)
    if received != payload:
        raise IOError("echo payload mismatch")


def transfer(port, total):
    payload = b"\x80" * min(total, 65536)
    with connection(port) as sock:
        remaining = total
        while remaining:
            block = payload[:remaining]
            message(sock, block)
            remaining -= len(block)


def latency(port, repetitions):
    with connection(port) as sock:
        message(sock, b"ready")
        samples = []
        for _ in range(repetitions):
            started = time.perf_counter()
            message(sock, b"a" * 64)
            samples.append((time.perf_counter() - started) * 1_000_000)
    return {
        "median_us": statistics.median(samples),
        "p95_us": sorted(samples)[int(0.95 * (len(samples) - 1))],
    }


def throughput(port, size, concurrency):
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        started = time.perf_counter()
        futures = [executor.submit(transfer, port, size) for _ in range(concurrency)]
        for future in futures:
            future.result()
        seconds = time.perf_counter() - started
    return (size * concurrency / (1024 * 1024)) / seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/lazyd")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--idle-seconds", type=float, default=2)
    parser.add_argument("--latency-requests", type=int, default=500)
    parser.add_argument("--mib", type=int, default=8, help="payload MiB per transfer and client")
    parser.add_argument("--connections", type=int, default=16)
    parser.add_argument("--cold-cycles", type=int, default=10)
    parser.add_argument("--soak-hours", type=float, default=0)
    parser.add_argument("--soak-interval", type=float, default=30)
    parser.add_argument("--startup-only", action="store_true", help="one listener; for external timing")
    args = parser.parse_args()
    if min(args.repetitions, args.latency_requests, args.mib, args.cold_cycles, args.soak_interval) <= 0:
        parser.error("sample counts, payload size and soak interval must be positive")
    if not 1 <= args.connections <= 127 or min(args.idle_seconds, args.soak_hours) < 0:
        parser.error("use 1–127 connections and nonnegative durations")

    binary = args.binary.resolve(strict=True)
    if args.startup_only:
        with daemon(binary, config(ports(1), idle=300)):
            return
    report = {
        "host": {
            "platform": platform.platform(),
            "architecture": platform.machine(),
            "macos_version": capture(["sw_vers", "-productVersion"]) if sys.platform == "darwin" else None,
            "model": capture(["sysctl", "-n", "hw.model"]) if sys.platform == "darwin" else None,
            "processor": capture(["sysctl", "-n", "machdep.cpu.brand_string"]) if sys.platform == "darwin"
                         else capture(["lscpu"]),
            "hardware_memory_bytes": capture(["sysctl", "-n", "hw.memsize"]) if sys.platform == "darwin" else None,
            "cpu_count": os.cpu_count(),
            "rustc": capture(["rustc", "-Vv"]),
            "python": sys.version,
        },
        "invocation": sys.argv,
        "binary_bytes": binary.stat().st_size,
        "release_profile": (ROOT / "Cargo.toml").read_text().split("[profile.release]", 1)[1].strip(),
        "dependencies": capture(["cargo", "tree", "--locked", "--offline", "--prefix", "none", "--manifest-path", str(ROOT / "Cargo.toml")]),
        "parameters": vars(args) | {"binary": str(binary)},
        "idle": [],
        "cold": [],
        "warm": [],
    }
    for count in (0, 1, 10, 100):
        document = config(ports(count), idle=300)
        scenario = {"services": count, "config": document, "samples": []}
        for _ in range(args.repetitions):
            with daemon(binary, document) as (pid, elapsed, _):
                before = process_metrics(pid)
                time.sleep(args.idle_seconds)
                after = process_metrics(pid, footprint=True)
                scenario["samples"].append({"startup_ms": elapsed, "before": before, "after": after})
        report["idle"].append(scenario)

    (public,) = ports(1)
    document = config([public], idle=0)
    report["cold_config"] = document
    with daemon(binary, document, capture_stops=True) as (_, _, logs):
        for i in range(args.cold_cycles):
            started = time.perf_counter()
            with connection(public) as sock:
                message(sock, b"wakeup")
                cold_ms = (time.perf_counter() - started) * 1000
            wait_log(logs, f"stopped generation {i + 1} (")
            report["cold"].append({"echo_ms": cold_ms, "cycle_ms": (time.perf_counter() - started) * 1000})

    public, target = ports(2)
    document = config([public], idle=300, target=target)
    report["warm_config"] = document
    with daemon(binary, document) as (pid, _, _), connection(public) as keepalive:
        message(keepalive, b"ready")
        size = args.mib * 1024 * 1024
        for repetition in range(args.repetitions):
            sample = {}
            endpoints = [("direct", target), ("proxy", public)]
            for label, port in (endpoints if repetition % 2 == 0 else reversed(endpoints)):
                sample[label] = {
                    "latency": latency(port, args.latency_requests),
                    "single_payload_mib_per_sec": throughput(port, size, 1),
                    "concurrent_payload_mib_per_sec": throughput(port, size, args.connections),
                }
            with contextlib.ExitStack() as stack:
                sessions = [stack.enter_context(connection(public)) for _ in range(args.connections - 1)]
                for session in sessions:
                    message(session, b"ready")
                sample["daemon_with_open_relays"] = process_metrics(pid, footprint=True)
            report["warm"].append(sample)

    if args.soak_hours:
        (public,) = ports(1)
        document = config([public], idle=0)
        report["soak_config"] = document
        report["soak"] = []
        with daemon(binary, document, capture_stops=True) as (pid, _, logs):
            end = time.monotonic() + args.soak_hours * 3600
            cycle = 0
            while time.monotonic() < end:
                cycle += 1
                started = time.monotonic()
                transfer(public, 65536)
                wait_log(logs, f"stopped generation {cycle} (")
                report["soak"].append(process_metrics(pid) | {"cycle_ms": (time.monotonic() - started) * 1000})
                time.sleep(max(0, min(args.soak_interval, end - time.monotonic())))

    json.dump(report, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
