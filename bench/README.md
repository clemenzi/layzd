# Reproducible benchmark

Run on a lightly loaded host with Python 3.9 or later and `ps`. On macOS the script also uses `footprint`. On Linux it reads current and peak RSS and thread count from `/proc/PID/status`. Each run starts processes and opens sockets only on loopback.

```sh
cargo build --locked --release
python3 bench/run.py > benchmark.json
```

The JSON contains hardware, OS, toolchain, dependencies, release profile, parameters, generated TOML and raw samples. By default it runs three repetitions, samples the idle daemon after two seconds with 0, 1, 10 and 100 stopped services, measures ten cold start and stop cycles, then compares the warm relay with direct access to the same backend. Warm measurements use 500 64-byte echo requests and 8 MiB transfers per client, with one and 16 clients. Throughput counts payload bytes sent and verified on return once. The process sample with 16 open relays is collected after the repetition traffic, with relay buffers already allocated.

For a 24-hour soak, add `--soak-hours 24 --soak-interval 30`. Each cycle opens a cold connection, sends and verifies 64 KiB, waits for the stop log and samples the daemon. The report is written at the end.

```sh
python3 bench/run.py --soak-hours 24 --soak-interval 30 > soak.json
```

The `ps` and `footprint` samples refer to the daemon PID. RSS and physical footprint are distinct metrics. Idle samples are taken with no backends running. Kernel socket buffers have a separate cost that this script does not isolate. Internal benchmark startup runs from process launch to the readiness log for all listeners. Use `hyperfine` to measure total startup and shutdown externally, including the Python wrapper.

```sh
hyperfine --warmup 3 --runs 10 'python3 bench/run.py --startup-only'
wc -c < target/release/layzd
```

## HTTP with wrk and TCP with iperf3

Use a temporary TOML file with these services. Replace `/path/to/files` with a test directory and add an `index.html` file with known content. The Python HTTP backend closes connections after HTTP/1.0 responses, so the result applies to this specific workload.

```toml
[defaults]
idle = 600
max_connections = 128

[services.http]
port = 39081
target = 39082
cwd = "/path/to/files"
command = ["python3", "-m", "http.server", "39082", "--bind", "127.0.0.1"]

[services.tcp]
port = 39083
target = 39084
command = ["iperf3", "-s", "-B", "127.0.0.1", "-p", "39084"]
```

In one shell, set `XDG_CONFIG_HOME` to the temporary directory containing `lazy/services.toml` and start `./target/release/layzd`. In another shell, wait for the readiness log, warm up the backends through the public ports and record their versions.

```sh
curl -fsS http://127.0.0.1:39081/index.html > /dev/null
iperf3 -c 127.0.0.1 -p 39083 -t 1
wrk --version
iperf3 --version

for rep in 1 2 3; do
  wrk -t2 -c16 -d10s --latency http://127.0.0.1:39082/index.html
  wrk -t2 -c16 -d10s --latency http://127.0.0.1:39081/index.html
  iperf3 -c 127.0.0.1 -p 39084 -t 10 --json
  iperf3 -c 127.0.0.1 -p 39083 -t 10 --json
done
```

Ports 39082 and 39084 measure the already running direct backend. Ports 39081 and 39083 go through the proxy. To test both TCP directions, repeat the iperf3 measurements with `-R`. Stop the daemon with Ctrl-C after the measurements.

## Measurements collected on December 23, 2026

Apple M3 Max, Mac15,9, 16 cores, 48 GiB RAM, macOS 27.0.1 ARM64. Rust 1.100.1 and Python 3.9.6. Built with `cargo build --locked --release`, `opt-level = 3`, LTO, one codegen unit and stripping. The binary is **869,600 bytes**. Exact dependencies are in [Cargo.lock](../Cargo.lock). Measurements use `python3 bench/run.py` with the defaults described above.

| Stopped services | RSS, KiB | Physical footprint, KB reported by macOS | Startup to readiness, ms |
| ---: | ---: | ---: | ---: |
| 0 | 2,400–2,416 | 1,424–1,440 | 4.42–169.63 |
| 1 | 2,464–2,480 | 1,456–1,472 | 4.76–5.34 |
| 10 | 2,560–2,576 | 1,552–1,568 | 4.18–5.00 |
| 100 | 3,504–3,520 | 2,512–2,528 | 5.52–6.94 |

`ps` reported one thread and 0.0% CPU in all idle samples after two seconds, to the precision of the tool. The 169.63 ms sample was the first invocation of the run. Across ten Python echo cold starts, the first round trip took 33.58–38.33 ms, with a median of 34.62 ms. The median full cycle through the stop log was 35.96 ms. With 16 open relays after traffic, the daemon used 2,832–2,848 KiB RSS and 1,792–1,808 KB footprint, with one thread.

| Warm echo, median of three repetitions | Direct backend | Via relay |
| --- | ---: | ---: |
| Median RTT for 64 bytes | 19.7 µs | 36.4 µs |
| p95 RTT for 64 bytes | 25.0 µs | 43.3 µs |
| Transfer, 1 client | 1,481.1 MiB/s | 626.3 MiB/s |
| Transfer, 16 clients | 2,303.4 MiB/s | 999.0 MiB/s |

The soak smoke test completed four cycles in 3.6 seconds. A 24-hour soak, `hyperfine`, `wrk`, `iperf3`, Docker and benchmarks on other platforms remain to be run.
