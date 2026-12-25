# IPC protocol and background work

A backend can use the Unix domain socket specified by `LAZY_SOCKET` to stay alive while doing background work after its client connections close. Each generation creates a unique socket in a short temporary directory under `/tmp`. The directory has mode `0700` and the socket has mode `0600`. IPC relies on trust between processes owned by the same user.

## Wire protocol

Commands are case-sensitive ASCII lines terminated with LF. Replies are also LF-terminated.

| Request | Successful reply | Effect |
| --- | --- | --- |
| `BUSY\n` | `OK\n` | Acquire the connection's lock |
| `IDLE\n` | `OK\n` | Release the connection's lock |

`ERR\n` indicates an invalid command or a request rejected during shutdown.

- Each socket connection holds at most one lock. Repeating BUSY or IDLE is idempotent.
- EOF and socket errors release the connection's lock. An open socket without a lock does not keep the backend running.
- Multiple jobs may use separate connections or share one connection with an application-level counter.
- Up to 32 simultaneous IPC peers are allowed per generation. Excess connections are closed.
- The first command must arrive within two seconds. Lines may contain up to 16 bytes including the newline. Oversized lines receive ERR and the connection closes.
- New requests during stopping receive ERR. Daemon shutdown takes precedence over existing locks.

## Backend usage

1. Connect to `LAZY_SOCKET`, send BUSY and wait for OK before starting background work.
2. Keep the connection open while the job runs.
3. Send IDLE and wait for OK, or close the connection, when the job finishes.

This Python example acquires and releases a lock around work:

```python
import os
import socket

with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
    peer.connect(os.environ["LAZY_SOCKET"])
    with peer.makefile("rb") as replies:
        peer.sendall(b"BUSY\n")
        if replies.readline() != b"OK\n":
            raise RuntimeError("Could not acquire lazyd lock")
        try:
            run_background_job()  # Replace with the application's work.
        finally:
            peer.sendall(b"IDLE\n")
            if replies.readline() != b"OK\n":
                raise RuntimeError("Could not release lazyd lock")
```

If IPC fails during work, handle the error and reacquire a lock if possible, since a disconnected peer no longer protects the generation from idle shutdown. The socket path belongs to the current generation and is removed during normal cleanup.

See [lifecycle](lifecycle.md#idle-scheduling) for how lock state affects the idle timer.
