# Service lifecycle

A generation is one attempt to start and run a backend. All concurrent clients of a service share its active generation. Individual services are supervised independently.

## State transitions

| State | Behavior | Transition |
| --- | --- | --- |
| Stopped | Public listener open, no backend or health timer | First admitted connection or dependent starts a generation |
| Starting | Acquire ready dependencies, select private port, create IPC socket, spawn command, queue clients and wait for readiness | Ready → running; error or daemon shutdown → stopping |
| Running | Relay traffic, monitor backend and honor IPC locks | Idle expiry, process exit, sustained health failure or shutdown → stopping |
| Stopping | Close relays, cancel health helpers, stop processes, confirm listener closed, remove IPC | Successful cleanup → stopped or cooldown; uncertain cleanup → failed |
| Cooldown | Reject incoming connections after a failure until the configured deadline | Deadline expires → stopped |
| Failed | Reject new connections while keeping public listener open | Operator intervention and daemon restart |

## Foreground and detached processes

By default, the start command runs for the lifetime of the backend. The daemon creates a Unix process group led by the child. An unexpected leader exit ends the generation, closes existing relays and begins cleanup. A later client may trigger a new generation.

With `foreground = false`, the start command is a launcher for an independently managed backend. The launcher must exit successfully within the startup deadline. TCP readiness and any configured [health check](health-checks.md) must also succeed. If startup is interrupted, the daemon cancels a still-running launcher before invoking the explicit stop command.

Foreground backends must keep their processes in the assigned group. Processes that detach from that group and external services need a custom stop command that handles partial startup as well as normal operation.

## Idle scheduling

The idle timer is armed once there are no active relay tasks, BUSY locks or dependent generations. A new accepted client, BUSY lock or dependency reference cancels the timer. Closing the last client or releasing the last lock or dependency reference starts a fresh idle interval. With `idle = 0`, shutdown may begin immediately when the service becomes idle.

Health checks do not count as clients or reset the idle deadline. See [IPC](ipc.md) for protecting background jobs.

## Failure cooldown

Set `failure_cooldown` to a positive number of seconds to enable startup backoff for a service. By default it is disabled. Start command errors, readiness failures, unexpected process exits and terminal health check failures trigger cooldown. After cleanup succeeds, the public listener rejects new connections until the cooldown expires. No restart is scheduled; only new incoming demand after expiry may start another generation.

The first cooldown lasts `failure_cooldown` seconds. Each subsequent failure doubles the delay up to `failure_cooldown_max` (default 60 seconds). A generation that remains running for at least `failure_cooldown_reset` seconds after readiness (default 30 seconds) resets the backoff. Normal idle shutdown never increases the delay. Unconfirmed cleanup still requires operator intervention.

## Dependencies

Use `depends_on = ["database"]` in a service table to start `database` before that service's backend. The dependency must pass its normal TCP readiness check and any configured application health check. Dependencies can themselves have dependencies, and concurrent requests share one generation per service.

The dependent's `startup_timeout` covers dependency acquisition and its own backend readiness. Each dependency is held for the lifetime of the dependent generation, including cleanup. A dependency can stop on idle only after all clients, BUSY locks and dependent generation references have been released. Internal references need no TCP client connection.

If a dependency exits or becomes unhealthy, dependent generations are stopped and can start again on new demand. References acquired during failed or cancelled startup are released. On daemon shutdown, active dependent generations finish cleanup before their dependencies stop.

## Shutdown and cleanup

Without a custom stop command, the daemon sends SIGTERM to the process group. If the leader fails to exit within `stop_timeout`, it logs the timeout and sends SIGKILL. It can also send SIGKILL to remaining group members before reaping the leader.

A custom stop command must return success within the stop deadline. In foreground mode, the managed leader must exit by the same deadline. For both foreground and detached services, cleanup includes confirmation that TCP connections to the private listener are refused. Failed health checks alone cannot confirm shutdown.

Cleanup may take additional time beyond the graceful stop timeout, including cancellation and reaping of helper processes, and up to two seconds to confirm the listener has disappeared. If cleanup is uncertain, the service enters the failed state and rejects new connections until the daemon is restarted after investigation.

During routine stopping, admitted clients queue for up to `startup_timeout` each. When cooldown is enabled, stopping a failed generation rejects new clients instead. After cleanup, remaining clients can trigger one new generation. Daemon-wide shutdown closes public listeners, drops queued streams and stops active generations even if BUSY locks remain, waiting for dependent generations to finish first.

See [operations](operations.md) for recovery after a failed stop or daemon crash.
