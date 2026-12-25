# lazyd

`lazyd` starts local TCP services on demand. It keeps public ports open, starts a single backend instance on the first connection, forwards TCP traffic, and stops the backend when the idle timer expires. The daemon runs in the foreground on a single-threaded Tokio runtime. Send `SIGHUP` after editing the TOML configuration to reload it without interrupting unchanged services. On restart, private runtime records allow it to recover identifiable foreground processes and reject demand when cleanup cannot be verified. An optional [failure cooldown](docs/lifecycle.md#failure-cooldown) limits repeated cold starts when a backend fails. Services can declare dependencies with `depends_on`, and each dependency stays running while its dependent generation needs it. An optional [read-only Unix status socket](docs/status.md) exposes service state to third-party tools.

## Documentation

Start with the [getting started guide](docs/getting-started.md) or browse the [documentation index](docs/README.md) for installation, configuration, service examples, lifecycle, health checks, TCP relay, IPC, deployment, architecture, testing and benchmarks.
