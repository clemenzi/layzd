# Benchmark results — December 23, 2026

These are historical measurements collected with the methodology in [Benchmarks](benchmarks.md).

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
