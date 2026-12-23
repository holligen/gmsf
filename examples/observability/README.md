# Observability Example

Demonstrates Prometheus metrics exposition (`/metrics`) with low-cardinality HTTP route pattern labels alongside pluggable OpenTelemetry tracing and context-propagation middleware hooks.

## Packages Used

- `github.com/holligen/gmsf` — Service lifecycle kernel
- `github.com/holligen/gmsf/observability` — `NewMetrics`, `WithNamespace`, `HTTPMiddleware`, `NoopTracer`, `NoopPropagator`
- `github.com/holligen/gmsf/transport/http`, `github.com/holligen/gmsf/middleware`, `github.com/holligen/gmsf/health`, `github.com/holligen/gmsf/logging`

## Run

From the repository root (listens on `:8080`):

```bash
go run ./examples/observability
```

## Inspect Metrics & Route Normalization

Send requests across distinct path parameter values, then query `/metrics`:

```bash
curl -s http://localhost:8080/api/items/42
curl -s http://localhost:8080/api/items/108

# Observe normalized route="/api/items/{id}" labels under the "demo" namespace
curl -s http://localhost:8080/metrics | grep '^demo_http_'
```

## Plugging in OpenTelemetry

`observability.NoopTracer()` and `observability.NoopPropagator()` impose zero external SDK overhead by default. When you want distributed tracing, pass your OpenTelemetry `Tracer` and W3C `Propagator` adapters into `observability.HTTPMiddleware` (and `GRPCUnaryInterceptor` / `GRPCStreamInterceptor`) without changing handler code.
