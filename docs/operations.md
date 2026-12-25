# Operations and troubleshooting

## Running continuously

The daemon runs in the foreground and takes its configuration from the environment and TOML file. Start it with the same user that owns the backend files and processes.

With launchd on macOS or systemd on Linux, configure the supervisor to execute the release binary directly in the foreground, with the intended user, working directory, environment and configuration path. Allow enough shutdown time for the configured stop timeout and additional cleanup operations.

Follow the platform-specific installation and management guides:

- [systemd on Linux](systemd.md)
- [launchd on macOS](launchd.md)

Public listeners bind during daemon startup. The readiness message reports how many listeners were opened. A remote host must remain awake and reachable to accept network requests.

## Shutdown

Send SIGINT or SIGTERM to request graceful shutdown. The daemon closes public listeners, queued streams and active relays, stops each active generation, reaps managed children and removes its IPC sockets. It exits nonzero if service cleanup fails.

## Reload configuration

After saving changes to the TOML, send `SIGHUP` to the running daemon's PID. The daemon reads the same configuration path used at startup, validates the entire file and opens new listeners before committing any changes. Its log reports success or the reason the reload failed.

- Unchanged services keep their existing connections, BUSY locks, health checks and idle deadlines.
- Added services start listening immediately; removed services stop accepting connections and clean up their active generations.
- Listener address changes take effect after a successful reload. Existing relays continue on the active backend. Changes to commands, environment, target ports, health checks and other generation settings take effect the next time the service starts.
- Invalid configurations or conflicting listeners leave the previous configuration active. If an address is still reserved by a running or stopping service, retry the reload after that service has been removed and cleaned up. Re-adding a service that is still cleaning up is also rejected until cleanup completes.

Removing a failed service does not shut down unrelated services. An unresolved cleanup or recovery failure is retained for the remainder of the daemon run, so re-adding that service rejects demand until the daemon is restarted after operator verification. The daemon still exits nonzero on eventual shutdown to report the unresolved failure.

Reload and graceful shutdown are serialized. Signal delivery requests a reload; check the daemon log to confirm it succeeded.

## Log messages

The daemon writes status messages and errors to stderr. Backend and helper stdout/stderr are inherited, so the launch environment or supervisor determines where they are captured.

| Message fragment | Meaning |
| --- | --- |
| `ready (… TCP listeners)` | All public listeners opened |
| `configuration reloaded` | The new configuration was accepted |
| `configuration reload failed` | The previous configuration remains active |
| `started generation … on 127.0.0.1:…` | Start command spawned and backend address assigned |
| `startup failed` | Backend exited, launcher failed, health/readiness timed out or another startup condition failed |
| `health check failed` | Runtime probe failed; the counter reports consecutive failures |
| `stopping generation` | Cleanup is underway |
| `stopped generation` | Cleanup completed successfully |
| `cleanup failed, restart after checking the service` | The supervisor cannot safely launch another generation |
| `recovery blocked` | A stale generation cannot be verified or cleaned up safely |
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

## Crash recovery

The daemon creates a private `runtime/` directory beside `services.toml`, using mode 0700 and mode 0600 for its records. The configuration directory must be owned by the daemon user and writable only by that user. An exclusive file lock prevents concurrent daemons from using the same runtime directory.

Each active generation records its service name, management mode, private port, IPC directory identity and process group identities. Records contain no environment values or command arguments. The daemon writes process records before spawning commands and removes them after cleanup. Stopped services have no generation records.

On restart, the daemon inspects stale records before accepting demand. It can stop a foreground backend and its verified process group members using SIGTERM and a bounded SIGKILL fallback. Linux uses boot and process start identity with pidfds (Linux 5.3 or later). macOS uses process start identity and kernel-checked audit tokens. Both inspect group membership during recovery. The daemon also checks that the backend port is no longer listening and that the recorded IPC socket is owned and inactive before removing it.

If a record is incomplete, a process identity changed, or cleanup cannot be confirmed, the affected service rejects demand until the operator resolves the stale generation. Unrelated services remain available. Detached services and foreground services with custom stop commands may manage resources outside the recorded process group. For those configurations, the daemon cannot establish that a previous external service still belongs to the old generation or that the current stop command is safe. It preserves their records and requires operator verification after an interrupted generation. Occupied ports alone never establish ownership.

When the log contains `recovery blocked`, stop the daemon and inspect the indicated private runtime record. Identify the old generation's resources and use the service's own management mechanism to clean them up if their ownership is confirmed. Verify that the recorded backend is stopped and the recorded IPC directory is inactive. Remove only the resolved generation's stale IPC artifacts and its record directory, then restart the daemon. If ownership remains uncertain, leave the record in place.

An idle daemon keeps only the runtime directory lock open. It does not poll process identities or write generation records for stopped services.

See [service lifecycle](lifecycle.md) and [networking](networking.md) for failure semantics.
