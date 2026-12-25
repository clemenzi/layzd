# Read-only status socket

The optional daemon-wide Unix domain socket exposes the current state of every configured service. It is separate from the generation-specific `LAZY_SOCKET` used for BUSY/IDLE locks.

## Enable the socket

Set `status_socket` at the top level of `services.toml`, before `[defaults]` or any service table:

```toml
status_socket = "/tmp/lazyd-1000/status.sock"

[services.echo]
port = 8080
command = ["my-server"]
```

Choose a short absolute path to a directory dedicated to the daemon, under a location controlled by you or in a trusted sticky directory such as `/tmp`. Replace `1000` with your own user ID when using this example. The immediate parent directory is created if absent. Existing directories must belong to the daemon's effective user and have mode `0700`. The socket uses mode `0600`; connections from a different effective user are rejected. The socket is disabled when the setting is omitted. Service entries follow configuration reloads. Changing the daemon-wide socket path or enabling/disabling it requires a daemon restart; a reload attempting to change it is rejected atomically.

A private `.status.lock` file prevents concurrent daemon instances from using the same directory. The daemon removes its own socket on shutdown, leaving the directory and lock file for reuse. After a crash it can remove a stale, user-owned socket only when the lock is free and connecting to the socket returns connection refused. A live socket, symlink, or other file is left untouched and startup fails.

## Protocol version 1

Open a stream connection, send the exact ASCII line `STATUS 1\n` and read one UTF-8 JSON line. The daemon sends one response and closes the connection. For example:

```json
{"version":1,"services":[{"name":"echo","state":"stopped","backend_port":null,"managed_pid":null,"active_clients":0,"queued_clients":0,"busy_locks":0,"dependency_references":0,"idle_remaining_ms":null,"cooldown_remaining_ms":null,"last_failure":null}]}
```

Every configured service appears once, including services which have never started. Fields in version 1 are:

| Field | Meaning |
| --- | --- |
| `name` | Configured service name |
| `state` | `stopped`, `starting`, `running`, `stopping`, `cooldown` or `failed` (cleanup or recovery could not be confirmed) |
| `backend_port` | Selected backend port, or `null` when no generation is tracked |
| `managed_pid` | Managed start-process PID, or `null` if unknown or reaped (e.g. detached backend). During stopping it identifies the generation being cleaned up and may already have exited |
| `active_clients` | Number of admitted TCP relays tracked by the supervisor |
| `queued_clients` | Number of TCP clients queued during startup or stopping |
| `busy_locks` | Number of IPC peers holding BUSY locks |
| `dependency_references` | Internal dependency reference count |
| `idle_remaining_ms` | Milliseconds until scheduled idle shutdown, or `null` if no deadline is armed |
| `cooldown_remaining_ms` | Milliseconds until startup cooldown expires, or `null` when no cooldown applies |
| `last_failure` | Most recent sanitized failure category (`start_failed`, `startup_failed`, `startup_timeout`, `backend_exited`, `health_failed`, `monitor_failed`, `dependency_failed`, `recovery_blocked`, or `cleanup_failed`), or `null` before any failure |

Status reads existing lifecycle state and deadlines. They do not start backends, reset deadlines, trigger health checks or acquire locks. The daemon updates the small snapshots as it processes its normal supervisor events and only serializes them on request. Time remaining is calculated from monotonic deadlines at the time of the request. Environment variables, command arguments and raw errors are excluded.

A malformed command receives `{"version":1,"error":"invalid_request"}` followed by LF when the connection permits. Excess peers are closed without a response. Each connection is limited to one nine-byte request and a two-second total deadline for request and response. At most 16 status peers are served concurrently. Configuration is rejected if its worst-case status response would exceed 1 MiB.

A third-party client can use any language supporting Unix domain sockets. For example, in Python:

```python
import json
import socket

with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
    peer.settimeout(2)
    peer.connect("/tmp/lazyd-1000/status.sock")
    peer.sendall(b"STATUS 1\n")
    with peer.makefile("rb") as reply:
        snapshot = json.loads(reply.readline())
    print(snapshot)
```
