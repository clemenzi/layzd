# Operations and troubleshooting

## Running continuously

The daemon runs in the foreground and takes its configuration from the environment and TOML file. Start it with the same user that owns the backend files and processes.

With launchd on macOS or systemd on Linux, configure the supervisor to execute the release binary directly in the foreground, with the intended user, working directory, environment and configuration path. Allow enough shutdown time for the configured stop timeout and additional cleanup operations.

Follow the platform-specific installation and management guides:

- [systemd on Linux](systemd.md)
- [launchd on macOS](launchd.md)

Public listeners bind during daemon startup. The readiness message reports how many listeners were opened. A remote host must remain awake and reachable to accept network requests.

## Restart and shutdown

Send SIGINT or SIGTERM to request graceful shutdown. The daemon closes public listeners, queued streams and active relays, stops each active generation, reaps managed children and removes its IPC sockets. It exits nonzero if service cleanup fails.

To change the configuration, stop the daemon gracefully, edit the TOML file, and start it again. Startup reads the configuration once.

## Log messages

The daemon writes status messages and errors to stderr. Backend and helper stdout/stderr are inherited, so the launch environment or supervisor determines where they are captured.

| Message fragment | Meaning |
| --- | --- |
| `ready (… TCP listeners)` | All public listeners opened |
| `started generation … on 127.0.0.1:…` | Start command spawned and backend address assigned |
| `startup failed` | Backend exited, launcher failed, health/readiness timed out or another startup condition failed |
| `health check failed` | Runtime probe failed; the counter reports consecutive failures |
| `stopping generation` | Cleanup is underway |
| `stopped generation` | Cleanup completed successfully |
| `cleanup failed, restart after checking the service` | The supervisor cannot safely launch another generation |
| `shutting down` | Daemon-wide shutdown has started |

## Troubleshooting

| Symptom | Checks |
| --- | --- |
| Configuration file missing or unreadable | Verify HOME or absolute XDG_CONFIG_HOME and the selected file path |
| Invalid TOML | Inspect the reported line and compare with the [configuration reference](configuration.md) |
| Cannot bind public port | Check whether another process is listening or the daemon user can open the address |
| Backend port unavailable | Check that the fixed target is unused and compatible with the public listeners |
| Startup timeout | Verify the executable, cwd, environment, backend bind address, launcher exit and application health |
| Excess connections close | Review the service's max_connections setting and the number of open clients |
| Service remains running | Check open TCP connections, IPC locks and the idle duration |
| Repeated health failures | Run the equivalent probe against the private listener using the service's environment |
| Cleanup failed | Inspect the stop command, live backend processes and whether the private listener disappeared before restarting |

After SIGKILL or a daemon crash, some backend processes or IPC sockets may survive. The next daemon instance does not adopt external listeners. It reports an occupied fixed backend port when requested, or selects another available dynamic port. Inspect and clean up any surviving processes and stale sockets belonging to the old generation before restarting services.

See [service lifecycle](lifecycle.md) and [networking](networking.md) for failure semantics.
