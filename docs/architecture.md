# Architecture

The daemon uses Tokio's current-thread runtime. Public listeners, subprocess notifications, timers, IPC and TCP forwarding are coordinated asynchronously on one event loop.

```mermaid
flowchart LR
    Client["TCP client"] --> Public["Public listener"]
    Public --> Supervisor["Per-service supervisor"]
    Supervisor --> Relay["Bidirectional relay"]
    Relay --> Backend["Private backend on 127.0.0.1"]
    Supervisor --> Process["Process group / launcher"]
    Process --> Backend
    Supervisor --> Health["Readiness and health probes"]
    Health --> Backend
    Backend --> IPC["Unix BUSY/IDLE socket"]
    IPC --> Supervisor
```

## Source modules

| Module | Responsibility |
| --- | --- |
| [main.rs](../src/main.rs) | Load configuration, inspect stale generations, reserve configured ports, bind all listeners, start supervisors and coordinate shutdown signals |
| [config.rs](../src/config.rs) | Deserialize TOML, resolve defaults, validate values and address conflicts |
| [service.rs](../src/service.rs) | Per-service lifecycle, connection admission, readiness, idle scheduling, shutdown and generation ownership |
| [process.rs](../src/process.rs) | Private target allocation, child process groups, helper execution, signals, reaping and stop confirmation |
| [proxy.rs](../src/proxy.rs) | TCP readiness retry, health monitoring and bidirectional relay |
| [ipc.rs](../src/ipc.rs) | Unix socket creation, peer tasks, protocol parsing, lock state and IPC cleanup |
| [runtime.rs](../src/runtime.rs) | Private generation records, ownership checks and crash recovery |
| [identity.rs](../src/runtime/identity.rs) | Process identity inspection and process-bound recovery signals |

## Resource ownership

Each supervisor owns its public listener and waiting connection queue. An active generation owns its private target reservation, start-command group, health helper, IPC listener, relay task set and runtime record. This scopes client completions, IPC locks and helper cleanup to one generation.

Configured targets and public ports overlapping IPv4 loopback are reserved globally in a shared set. Dynamic targets are added when selected and normally removed when the generation is dropped. A failed cleanup retains the dynamic reservation.

Child groups are observed with `waitid` and `WNOWAIT`, keeping the exited leader unreaped until group signalling is finished. This prevents reuse of the leader's numeric PID during cleanup. macOS additionally handles an ambiguous EPERM result for exited process groups by checking group members with libproc.

Health commands have independently managed helper groups. Keeping the helper handle in generation state means a cancelled probe future can still be cleaned up when the supervisor stops.

## Concurrency

A supervisor serializes lifecycle transitions while serving independent client and IPC tasks. Waiting streams are admitted up to the configured per-service capacity. During normal shutdown, newly admitted clients can wait for cleanup and trigger a subsequent generation. The global shutdown signal closes admission and allows supervisors to finish cleaning their resources before the process exits.

See [service lifecycle](lifecycle.md) for state transitions and [testing](testing.md) for coverage.
