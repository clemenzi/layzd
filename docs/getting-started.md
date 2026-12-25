# Getting started

## Requirements

- Rust 1.100.1 or later (minimum declared in [Cargo.toml](../Cargo.toml)).
- A Unix host with TCP loopback, Unix domain sockets and process groups. Local verification was performed on macOS ARM64. Linux is included in the CI matrix.
- The executables and working directories required by the configured services. The daemon uses standard system libraries.

Run the following commands from the repository root:

```sh
cargo build --locked --release
mkdir -p "${XDG_CONFIG_HOME:-$HOME/.config}/lazy"
cp config.example.toml "${XDG_CONFIG_HOME:-$HOME/.config}/lazy/services.toml"
```

Leave `XDG_CONFIG_HOME` unset or set it to an absolute path. Edit the copied [example configuration](../config.example.toml) to match your host. See [configuration discovery](configuration.md#configuration-file) for the exact lookup rules.

## Try a local HTTP server

Create a directory containing files to serve and use the following as your configuration, replacing the working directory with its actual absolute path. This example requires Python 3.

```toml
[services.files]
port = 8080
command = ["sh", "-c", 'exec python3 -m http.server "$PORT" --bind "$HOST"']
cwd = "/absolute/path/to/files"
idle = 30
```

Start the daemon:

```sh
./target/release/lazyd
```

Once the daemon logs `lazyd: ready (1 TCP listeners)`, visit `http://127.0.0.1:8080/` or run:

```sh
curl -v http://127.0.0.1:8080/
```

The first connection starts Python on a dynamically assigned private port. The daemon relays the request and subsequent connections to that backend. After 30 seconds with no active clients or IPC locks, the backend stops. Access the public port again to start another generation.

Press Ctrl-C to stop the daemon and its managed services. Send `SIGHUP` to the daemon process to apply TOML changes while it is running.

See [service examples](examples.md) for other backend configurations and [operations](operations.md) for general troubleshooting. For automatic startup, follow the [systemd](systemd.md) or [launchd](launchd.md) guide.
