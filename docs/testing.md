# Testing and CI

Run the verification suite from the repository root:

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --release
```

The tests require TCP loopback, Unix sockets and the ability to launch local processes. The Rust fixture starts from the test binary, avoiding external service dependencies for the integration suite.

## Coverage

| Suite | Coverage |
| --- | --- |
| [Configuration](../tests/cases/config.rs) | Invalid files, all-or-nothing public bind, defaults, IPv6 and XDG fallback |
| [Lifecycle](../tests/cases/lifecycle.rs) | Cold and warm relay, binary data, half-close, backpressure, resets, IPC locks, idle, dynamic/fixed targets, occupied ports and early exits |
| [Concurrency](../tests/cases/concurrency.rs) | Shared cold start, admission limits, readiness timeout, queued demand during stop, expiration and startup IPC |
| [Health](../tests/cases/health.rs) | Detached launchers, custom readiness, runtime health failure, cancellation, timeout cleanup, partial launch and detached stop confirmation |
| [Reload](../tests/cases/reload.rs) | Added, removed and updated services, preserved relays and IPC locks, invalid reload rollback, active target reservations |
| [Recovery](../tests/cases/recovery.rs) | Crash cleanup, stale records, identity mismatches and safe IPC handling |
| [Dependencies](../tests/cases/dependency.rs) | Dependency readiness, shared and transitive references, failures, deadlines and shutdown ordering |
| [Cooldown](../tests/cases/cooldown.rs) | Backoff limits, failure reset, cleanup demand and idle behavior |
| [Status](../tests/cases/status.rs) | Read-only snapshots, connection bounds, reload membership, live dependency counts and cooldown |
| [Shutdown](../tests/cases/shutdown.rs) | Signal-driven shutdown, pending streams, busy IPC, SIGKILL fallback, process-group cleanup and failed stop |
| [Config unit tests](../src/config.rs) | Health and detached settings validation and inheritance |

## Continuous integration

The [GitHub Actions workflow](../.github/workflows/ci.yml) runs the formatting, Clippy, tests and release build with stable Rust on:

- Ubuntu 24.04 x86-64 and ARM64
- macOS 15 x86-64 and ARM64

The suite and release binary have been verified locally on macOS ARM64. Other matrix environments and Docker remained unverified at the time of the documented local verification.

## Performance

Use the [benchmark guide](benchmarks.md) to reproduce RSS, footprint, startup, cold-start, latency, throughput and soak measurements. Historical results are recorded in [benchmark results](benchmark-results.md).
