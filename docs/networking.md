# TCP relay and networking

## Public and private addresses

The public listener is determined by `bind` and `port`. The default address is `127.0.0.1`. Set `bind = "0.0.0.0"` to listen on all IPv4 interfaces, or specify an IPv6 literal such as `::1`. Public listeners open at daemon startup and stay open while their backends are stopped.

Every backend listens on IPv4 loopback (`127.0.0.1`) at the selected `target` port, regardless of the public address. Clients connect to the public listener.

## Backend port allocation

An explicit target is checked by temporarily binding and listening before launching the backend. When the target is omitted, the operating system selects a free port, which the daemon also reserves logically across its service supervisors. Fixed targets and public ports overlapping IPv4 loopback are excluded from dynamic allocation.

The temporary socket is released before the backend opens its own socket. Another process could claim the port in this interval. Readiness verifies port reachability, and cannot by itself establish the identity of the listener. This model assumes a trusted local host. An already occupied target causes the start attempt to fail without attaching to the existing backend.

## Connection admission

Each service enforces its `max_connections` limit on admitted clients waiting for startup or shutdown and on relay tasks while running. Excess accepted streams are closed.

During a cold start, clients wait on their TCP streams. Data stays in kernel buffers until the backend becomes ready. All waiting clients share the generation's startup and readiness deadline. Connections arriving during shutdown have individual wait deadlines before the next start.

Applications should allow enough time for a cold connection to become usable. Their own timeouts may expire before the backend is ready.

## Forwarding semantics

After readiness, each admitted client receives a separate private TCP connection. The daemon uses Tokio's bidirectional copy to forward bytes, preserving backpressure and half-close behavior. Backend connection attempts use `startup_timeout`.

The backend sees the local daemon as its peer. TLS, HTTP and other application protocols pass through the TCP stream unchanged. An open keep-alive connection counts as an active client and keeps the backend running. Normal disconnects and resets end the corresponding relay.

## Readiness traffic

The backend receives a TCP readiness connection without payload. Runtime TCP probes likewise connect directly to the private port. Services should tolerate these short connections. See [health checks](health-checks.md) for probing application-level readiness.

For remote clients, the host must remain awake and reachable. Exposing a public listener also exposes the application's protocol and authentication to the chosen network.
