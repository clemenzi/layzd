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
wc -c < target/release/lazyd
```

## Script options

| Option | Default | Description |
| --- | --- | --- |
| `--binary` | `target/release/lazyd` | Path to the daemon executable |
| `--repetitions` | 3 | Samples per idle scenario and warm workload |
| `--idle-seconds` | 2 | Delay before measuring idle resources |
| `--latency-requests` | 500 | Echo requests per latency sample |
| `--mib` | 8 | Payload MiB per transfer and client |
| `--connections` | 16 | Concurrent clients (1–127) |
| `--cold-cycles` | 10 | Number of cold start/stop cycles |
| `--soak-hours` | 0 | Soak duration in hours, disabled by default |
| `--soak-interval` | 30 | Target seconds between soak cycles |
| `--startup-only` | off | Start and shut down one listener for external timing |

Sample counts, payload size and soak interval must be positive. Idle and soak durations may be zero. The benchmark alternates direct and relayed measurement order between repetitions.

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

In one shell, set `XDG_CONFIG_HOME` to the temporary directory containing `lazy/services.toml` and start `./target/release/lazyd`. In another shell, wait for the readiness log, warm up the backends through the public ports and record their versions.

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

See [benchmark results](benchmark-results.md) for historical measurements.
