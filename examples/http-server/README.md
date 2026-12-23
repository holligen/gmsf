# HTTP Server Example

Demonstrates a hardened `net/http` server with Go 1.22+ pattern routing, request-correlation middleware, liveness/readiness health endpoints, and graceful load-balancer drain.

## Packages Used

- `github.com/holligen/gmsf` — Lifecycle orchestration & `WithDrainDelay`
- `github.com/holligen/gmsf/transport/http` — Hardened HTTP(S) server component
- `github.com/holligen/gmsf/middleware` — `RequestID`, `AccessLog`, `Recovery`, `Timeout`
- `github.com/holligen/gmsf/health` — `/healthz` (liveness) and `/readyz` (readiness) probes
- `github.com/holligen/gmsf/logging` — Structured `slog` access and lifecycle logs

## Run

From the repository root (listens on `:8080`):

```bash
go run ./examples/http-server
```

## Test Endpoints

In another terminal:

```bash
# Greeting endpoint (auto-generates X-Request-ID)
curl -i http://localhost:8080/api/hello/gopher

# Propagate an existing correlation ID
curl -s -H "X-Request-ID: req-demo-123" http://localhost:8080/api/hello/world

# Liveness & readiness probes
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/readyz
```

Press `Ctrl+C` to observe graceful shutdown: `/readyz` immediately flips to `503 Service Unavailable` during the `2s` drain delay before active connections close within the `15s` shutdown budget.
