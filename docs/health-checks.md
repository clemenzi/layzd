# Health checks

Health monitoring operates only for active backend generations.

## Startup readiness

The daemon retries connections to the private backend using exponential backoff from 10 ms up to 250 ms. By default, readiness means the backend accepts TCP connections.

When `healthcheck` is configured, TCP must become reachable and the custom command must exit successfully. Failed custom probes are retried after 250 ms when their helper process has been cleaned up. A detached service also requires a successful launcher exit. All startup conditions share the generation's `startup_timeout`.

## Runtime monitoring

| Setting | Default | Meaning |
| --- | --- | --- |
| `healthcheck` | TCP | Probe command, if provided |
| `healthcheck_interval` | 10 seconds | Delay before each runtime check |
| `healthcheck_timeout` | 2 seconds | Per-probe execution deadline |
| `healthcheck_retries` | 3 | Consecutive failures required to stop the service |

A successful probe resets the consecutive failure counter. Sustained failures trigger cleanup, closing active relays. A new generation starts only when client demand arrives after successful cleanup. An unreaped health helper also triggers cleanup without waiting for the full retry count.

Runtime health checks use the configured command or a native TCP connection. The monitor waits the interval between completed checks, so slow probes can extend the time between probe start times. Health checks run independently of idle timing.

## Custom probes

```toml
healthcheck = ["sh", "-c", 'curl -fsS "http://$HOST:$PORT/health"']
healthcheck_interval = 5
healthcheck_timeout = 2
healthcheck_retries = 3
```

The example requires curl and an HTTP health endpoint. Health commands run directly with the generation's working directory, environment, `HOST`, `PORT` and `LAZY_SOCKET`. They should use the private backend address and avoid BUSY locks. Exit status zero means success. Execution errors, nonzero exit status and timeouts are failures.

The daemon supervises command helpers in their own process groups and cleans them up when monitoring ends, including on idle shutdown, startup failure and daemon shutdown.

See [configuration](configuration.md) for valid parameter ranges and [lifecycle](lifecycle.md) for cleanup behavior.
