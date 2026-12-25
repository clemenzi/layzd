# lazyd documentation

`lazyd` manages local TCP backends on demand, starting them when clients connect and stopping them when they become idle. These guides describe the behavior of the current code.

| Topic | Contents |
| --- | --- |
| [Getting started](getting-started.md) | Build, install, configure and try a first service |
| [Configuration](configuration.md) | TOML structure, complete option reference and validation |
| [Service examples](examples.md) | Dynamic and fixed ports, HTTP, Node.js and detached Docker |
| [Service lifecycle](lifecycle.md) | States, process supervision, idle timer and cleanup |
| [TCP relay](networking.md) | Listening addresses, port allocation, connection limits and forwarding |
| [Health checks](health-checks.md) | Startup readiness, runtime monitoring and failure handling |
| [IPC protocol](ipc.md) | BUSY/IDLE locks, wire format and backend integration |
| [Status socket](status.md) | Optional read-only daemon-wide service snapshots |
| [Operations](operations.md) | Running under a supervisor, logs, restarts and troubleshooting |
| [systemd on Linux](systemd.md) | User and system services, boot startup, graceful shutdown and journal logs |
| [launchd on macOS](launchd.md) | LaunchAgent and LaunchDaemon, login or boot startup, graceful shutdown and file logs |
| [Architecture](architecture.md) | Runtime design, modules and resource ownership |
| [Testing and CI](testing.md) | Verification commands, integration coverage and supported test environments |
| [Benchmarks](benchmarks.md) | Reproducible performance measurement |
| [Benchmark results](benchmark-results.md) | Historical measurements and verification status |

Return to the [project README](../README.md).
