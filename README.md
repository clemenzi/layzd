# layzd

`layzd` starts local TCP services on demand. It keeps public ports open, starts a single backend instance on the first connection, forwards TCP traffic, and stops the backend when the idle timer expires. The daemon runs in the foreground on a Tokio event loop.

## Build and startup

```sh
cargo build --locked --release
mkdir -p "${XDG_CONFIG_HOME:-$HOME/.config}/lazy"
cp config.example.toml "${XDG_CONFIG_HOME:-$HOME/.config}/lazy/services.toml"
./target/release/layzd
```

Leave `XDG_CONFIG_HOME` unset or set it to an absolute path for the commands above. The daemon reads `$XDG_CONFIG_HOME/lazy/services.toml` when it is absolute and nonempty; otherwise it reads `$HOME/.config/lazy/services.toml`. Adapt the example to commands and directories on your host and restart the daemon after changes. The binary uses standard system libraries. The minimum declared and tested Rust version is **1.100.1**.

For a quick test, replace the configuration with this service and visit `http://127.0.0.1:8080/` after starting the daemon. Choose a directory containing files to serve.

```toml
[services.files]
port = 8080
command = ["sh", "-c", 'exec python3 -m http.server "$PORT" --bind "$HOST"']
cwd = "/absolute/path/to/files"
idle = 30
```

`SIGINT` and `SIGTERM` close public listeners and connections and stop active generations. The daemon waits for children, removes IPC sockets, and exits nonzero if service cleanup fails. With launchd or systemd, run it in the foreground with the same user and TOML file. Allow the supervisor the configured stop timeout plus cleanup time.

## Configuration

Each service has a `[services.name]` table and requires `port` and `command`. Names accept ASCII letters, digits, `_` and `-`. Use an empty `[services]` table to run without listeners. Optional settings may be set in `[defaults]` and replaced per service, including the entire `env` map.

| Key | Default | Description |
| --- | --- | --- |
| `port` | required | Public TCP port, 1–65535 |
| `command` | required | Array containing executable and arguments |
| `bind` | `127.0.0.1` | Literal local IPv4 or IPv6 address. `0.0.0.0` listens on all IPv4 interfaces |
| `target` | dynamic | Backend IPv4 port on `127.0.0.1`, 1–65535 |
| `cwd` | daemon working directory | Working directory for start and stop |
| `env` | `{}` | Values overriding the inherited environment |
| `stop` | `SIGTERM` to group | Array containing executable and arguments to stop the service. Required for detached services |
| `foreground` | `true` | Whether the start command runs for the lifetime of the backend |
| `healthcheck` | TCP | Optional command argument array for application-level readiness and health |
| `healthcheck_interval` | 10 | Seconds between runtime health checks |
| `healthcheck_timeout` | 2 | Maximum seconds for an individual health check |
| `healthcheck_retries` | 3 | Consecutive runtime failures before stopping an unhealthy service |
| `idle` | 300 | Seconds without clients or IPC locks. `0` stops the service as soon as it becomes idle |
| `startup_timeout` | 30 | Seconds allowed for startup and readiness. A connection queued during shutdown has its own wait with the same limit |
| `stop_timeout` | 5 | Seconds allowed for graceful shutdown, possibly followed by a short cleanup wait |
| `max_connections` | 128 | Maximum waiting or relayed clients per service. Excess streams are closed |

Durations are integers limited to one year. Timeouts must be positive. All public listeners must open before traffic is accepted. Explicit targets must be distinct and compatible with public listeners. Commands run directly with stdin closed and stdout/stderr inherited. Declare a shell explicitly to use one, as in the example.

The daemon sets `PORT`, `HOST` and `LAZY_SOCKET` for each generation; these names are reserved in `env`. With a dynamic port, the service must use `HOST` and `PORT`. A legacy server can use the fixed target directly. Foreground backends must keep their processes in the assigned Unix group.

For independently managed services, set `foreground = false` and supply a stop command. The launcher must exit successfully within the startup deadline. Its exit does not establish backend readiness. The explicit stop command must also handle partially started services and return success when stopped, since the launcher PID cannot manage the external service.

The detached Docker PostgreSQL example assumes the container already exists, the engine is running, and the port is published only on `127.0.0.1:15432`. Previously, `docker start -a` kept the launcher attached for foreground supervision. Detached mode supports `docker start` with `docker stop` and an optional `pg_isready` check.

Health check commands run directly with the generation's working directory, environment, `HOST`, `PORT` and `LAZY_SOCKET`. They must avoid BUSY locks and use the private backend address. For HTTP application readiness, for example:

```toml
healthcheck = ["sh", "-c", 'curl -fsS "http://$HOST:$PORT/health"']
```

All health check durations and retry counts must be positive.

## Relay and lifecycle

- During cold start, admitted clients wait on their TCP streams. The daemon leaves data in kernel buffers and retries the private connection with backoff until the deadline. The backend sees a readiness connection without payload. TCP readiness only means the port accepts connections. When configured, a custom health check must also succeed. Launcher completion and both readiness checks share the startup deadline.
- During runtime, native TCP checks or the configured health command probe the private backend at the configured interval. Success resets the failure count. Sustained failures trigger cleanup and the next generation starts only on demand. Health checks do not count as clients or reset the idle deadline. No health checks run while stopped.
- The relay forwards bytes in both directions, preserving backpressure and half-close. The backend sees the local daemon as its peer. TLS and other protocols pass through the TCP stream unchanged. An open keep-alive session keeps the service running. Client timeouts may expire before readiness.
- The idle timer starts when the last client and IPC lock close. A new client or BUSY lock cancels it. During shutdown, newly admitted clients wait within the configured limit. The next generation can start once the previous one has been cleaned up.
- The daemon checks the port before spawning. For a dynamic target it releases the temporary bind before the child opens the port, so another process could occupy it. Even with a fixed target, readiness only checks port reachability. This model requires a trusted local host. An existing backend prevents spawning.
- Normal shutdown sends `SIGTERM` to the group and uses `SIGKILL` if the leader exceeds the deadline. It may use `SIGKILL` on remaining members before reaping the leader. A custom stop must succeed and, for foreground mode, the managed process must exit within the deadline. Detached stop requires a successful stop command and confirmation that the backend listener is gone. Failed health checks alone cannot confirm shutdown. If cleanup remains uncertain, the service rejects new connections until operator intervention and daemon restart. Processes that leave the group or external services require an appropriate custom stop.
- After `SIGKILL` or a daemon crash, backends or IPC sockets may survive. The new instance reports an occupied backend port when the service is requested. For remote operation the host must remain awake and reachable.

## Background work with BUSY and IDLE

The backend can open the Unix socket specified by `LAZY_SOCKET` to remain running after the TCP connection ends. Each generation directory has mode `0700` and its socket has mode `0600`. IPC relies on trust between processes owned by the same user.

1. Send `BUSY\n` and wait for `OK\n` before starting work.
2. Keep the IPC connection open while working. For multiple jobs, use separate connections or an application-side counter.
3. Send `IDLE\n` and wait for `OK\n`, or close the socket. An open IPC socket without a lock does not keep the service running.

`BUSY` and `IDLE` are idempotent per socket. EOF and errors release the lock. If IPC fails during work, handle the error and reacquire the lock if possible. The supervisor responds `ERR\n` to malformed commands and rejects new locks during shutdown. Lines longer than 16 bytes, including the newline, receive `ERR\n` and cause the peer to close. Up to 32 peers are allowed per generation, and the first line must arrive within 2 seconds. Daemon shutdown takes precedence over locks.

## Verification

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --release
```

Tests require TCP loopback, Unix sockets and local processes. The Rust fixture starts from the test binary. The GitHub Actions matrix is configured to run each check on macOS and Linux, on ARM64 and x86-64. The suite and release binary have been verified locally on macOS ARM64. Other matrix environments and Docker remain unverified.

See [bench/README.md](bench/README.md) for measurements of RSS, footprint, startup, cold start, latency and throughput.
