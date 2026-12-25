# Configuration

## Configuration file

At startup the daemon reads `$XDG_CONFIG_HOME/lazy/services.toml` when `XDG_CONFIG_HOME` is an absolute path. Otherwise it reads `$HOME/.config/lazy/services.toml`. Startup fails if neither location can be determined or the selected file cannot be read. Send `SIGHUP` to reload the same file. See [reload behavior](operations.md#reload-configuration).

## Structure and inheritance

The optional top-level `status_socket` setting is an absolute Unix domain socket path enabling the daemon-wide [status protocol](status.md). It is disabled by default and belongs before any table.

Each service is declared as a `[services.name]` table. Names must contain one or more ASCII letters, digits, underscores or hyphens. The service must specify its own `port` and `command`.

Optional settings other than `depends_on` may be defined in `[defaults]` and overridden in individual service tables. Array values and the entire `env` map are replaced when overridden.

```toml
[defaults]
idle = 60
startup_timeout = 30
env = { LOG_LEVEL = "info", MODE = "production" }

[services.web]
port = 8080
command = ["node", "server.js"]
cwd = "/srv/web"
env = { LOG_LEVEL = "debug" }
```

The web service inherits the timeouts. Its explicit environment map contains only `LOG_LEVEL`, in addition to the inherited daemon environment and the reserved runtime variables. Use an empty `[services]` table to start the daemon with zero listeners.

## Option reference

| Key | Default | Description |
| --- | --- | --- |
| `port` | required | Public TCP port, 1–65535 |
| `command` | required | Array containing the executable and arguments |
| `bind` | `127.0.0.1` | Literal IPv4 or IPv6 public listening address |
| `target` | dynamic | Private backend port on `127.0.0.1`, 1–65535 |
| `cwd` | daemon working directory | Working directory of start, stop and health commands |
| `env` | `{}` | String values overriding the inherited process environment |
| `stop` | SIGTERM to group | Command array for explicit shutdown. Required in detached mode |
| `foreground` | `true` | Start command remains alive for the lifetime of the backend |
| `healthcheck` | TCP | Optional command array for application-level readiness and runtime health |
| `healthcheck_interval` | 10 | Seconds between runtime probes |
| `healthcheck_timeout` | 2 | Maximum seconds for an individual health probe, plus process cleanup if needed |
| `healthcheck_retries` | 3 | Consecutive runtime failures before stopping the backend |
| `depends_on` | `[]` | Names of services required for this service to start and run |
| `idle` | 300 | Seconds without clients, IPC locks or dependent generations. Zero stops immediately when idle |
| `startup_timeout` | 30 | Seconds for dependency acquisition, startup and readiness, also used for connections waiting during shutdown and relay connection attempts |
| `stop_timeout` | 5 | Seconds for graceful shutdown, plus possible cleanup time |
| `failure_cooldown` | 0 | Initial cooldown in seconds after a failed startup or unexpected backend failure. Zero disables cooldown |
| `failure_cooldown_max` | 60 | Maximum cooldown in seconds |
| `failure_cooldown_reset` | 30 | Seconds of running after readiness required to reset failure backoff |
| `max_connections` | 128 | Maximum waiting or relayed clients per service |

## Command execution

Commands are executed directly with stdin closed and stdout/stderr inherited from the daemon. To use shell features such as environment expansion, explicitly invoke a shell (e.g. `["sh", "-c", 'exec my-server --port "$PORT"']`).

Every command receives the inherited environment, the configured `env` overrides and the following generation-specific variables:

| Variable | Value |
| --- | --- |
| `HOST` | `127.0.0.1` |
| `PORT` | Selected private backend port |
| `LAZY_SOCKET` | Path to the generation's Unix IPC socket |

A backend using dynamic ports must bind to the supplied `HOST` and `PORT`. A fixed-port backend may use its own equivalent configuration. Foreground services must keep their processes in the assigned Unix group. Detached services require a stop command capable of cleaning up even a partially started service.

## Validation

- Unknown fields, malformed TOML and missing mandatory fields cause startup or configuration reload to fail. TOML errors report the line and category without including raw values.
- Only literal IP addresses are accepted for `bind`.
- Public listener addresses must be unique, fixed targets must be distinct, and fixed targets cannot overlap public listeners that bind IPv4 loopback or a compatible wildcard address. All public sockets must bind successfully before traffic is accepted.
- Durations are integer seconds, bounded by 31,536,000 (365 days). Only `idle` and `failure_cooldown` accept zero. The initial `failure_cooldown` must be at most `failure_cooldown_max`.
- `max_connections` and `healthcheck_retries` must be positive integers.
- Commands require a nonempty executable and NUL-free arguments. Working directories must be NUL-free.
- Environment keys must be nonempty and contain neither an equals sign nor a NUL. Values must be strings without NUL characters. `PORT`, `HOST` and `LAZY_SOCKET` are reserved.
- `foreground = false` requires `stop`.
- `depends_on` belongs in a service table. Each entry must name a different configured service. Duplicate entries, self-dependencies and cycles are rejected.

See the [complete sample file](../config.example.toml), [examples](examples.md), [networking](networking.md) and [health checks](health-checks.md).
