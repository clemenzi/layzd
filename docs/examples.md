# Service examples

Each example is a TOML fragment for `services.toml`. Adapt the commands, paths and ports to the corresponding application.

## HTTP server with a dynamic port

```toml
[services.files]
port = 8080
command = ["sh", "-c", 'exec python3 -m http.server "$PORT" --bind "$HOST"']
cwd = "/srv/files"
idle = 30
```

Clients use port 8080. Python uses the private port selected for each generation.

## Node.js application

```toml
[services.cinema]
port = 8080
command = ["node", "server.js"]
cwd = "/srv/cinema"
idle = 300
```

The application must use `process.env.PORT` and `process.env.HOST` when opening its TCP listener.

## Fixed-port backend

```toml
[services.transcription]
port = 8081
target = 3001
command = ["python3", "server.py"]
cwd = "/srv/transcription"
idle = 120
startup_timeout = 120
env = { MODEL = "local" }
```

Configure the application to listen on `127.0.0.1:3001`. The client connects to port 8081. The extended startup timeout accommodates a slower launch, such as loading a model.

## HTTP application-level health check

```toml
[services.api]
port = 8090
command = ["node", "server.js"]
cwd = "/srv/api"
healthcheck = ["sh", "-c", 'curl -fsS "http://$HOST:$PORT/health"']
healthcheck_interval = 10
healthcheck_timeout = 2
healthcheck_retries = 3
```

The application must implement the health endpoint and use the assigned backend address. This probe requires curl and a successful HTTP response. See [health checks](health-checks.md).

## Detached PostgreSQL container

This example assumes the Docker engine is running, a container named `postgres` already exists, and the container's TCP port 5432 is published only on `127.0.0.1:15432`.

```toml
[services.postgres]
port = 5432
target = 15432
foreground = false
command = ["docker", "start", "postgres"]
healthcheck = ["docker", "exec", "postgres", "pg_isready"]
stop = ["docker", "stop", "-t", "5", "postgres"]
stop_timeout = 15
idle = 600
```

The launcher exits after starting the container. PostgreSQL must become reachable on the fixed target, and `pg_isready` must succeed before queued connections are relayed. At idle shutdown, the stop command must succeed and the private listener must disappear.

Docker integration has not yet been verified locally. See [lifecycle](lifecycle.md) for detached supervision behavior and [testing](testing.md) for verification status.

The repository provides a combined [example configuration](../config.example.toml).
