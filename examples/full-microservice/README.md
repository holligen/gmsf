# Full Reference Microservice (`orders-service`)

Complete, production-structured reference microservice combining HTTP REST, gRPC (`grpc.health.v1` + reflection), background interval & cron scheduling, Prometheus `/metrics`, resilience primitives, native `-service` daemon hosting, declarative YAML hot-reloading, and fast in-process integration tests (`gmsftest`).

## File Layout

- [`main.go`](./main.go) — Entry point using `gmsf.WithStartup`, `config.Load`, and declarative `wireHotReload` (`config.Bind` + `config.WarnImmutable`)
- [`service.go`](./service.go) — Typed `ServiceConfig` (`Validate()`) and reusable `buildService` assembly shared by `main()` and `main_test.go`
- [`orders.go`](./orders.go) — Bounded in-memory order store and REST handlers protected by `RateLimiter`, `CircuitBreaker`, and `Retryer`
- [`config.yaml`](./config.yaml) — Default YAML configuration across all subsystems
- [`main_test.go`](./main_test.go) — End-to-end and live hot-reload integration tests powered by `gmsftest`

## Run

From the repository root (HTTP on `:8080`, gRPC on `:9090`):

```bash
go run ./examples/full-microservice
```

Override config path, environment variables (`ORDERS_*`), or OS-service mode:

```bash
ORDERS_LOG_LEVEL=debug go run ./examples/full-microservice -config=examples/full-microservice/config.yaml -service=run
```

## Exercise the Service

```bash
# 1. Create an order
curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"item":"Mechanical Keyboard","quantity":2}'

# 2. List orders (watch "reconciled" flip to true after reconcile_job runs)
curl -s http://localhost:8080/api/orders

# 3. Fetch a specific order by ID
curl -s http://localhost:8080/api/orders/ord-0001

# 4. Check HTTP readiness & Prometheus metrics
curl -s http://localhost:8080/readyz
curl -s http://localhost:8080/metrics | grep '^orders_http_'

# 5. Check gRPC health & reflection (requires grpcurl)
grpcurl -plaintext localhost:9090 grpc.health.v1.Health/Check
grpcurl -plaintext localhost:9090 list
```

## Declarative Hot-Reloading

Edit [`config.yaml`](./config.yaml) while the service is running—`wireHotReload` in [`main.go`](./main.go) applies live updates across:
- **`log`:** `level`, `add_source`, console/file outputs, `text`/`json` formats, and file rotation settings
- **`request_timeout` & `max_body_bytes`:** Dynamic HTTP middleware limits (`TimeoutFunc`, `MaxBodyBytesFunc`)
- **`reconcile_job`:** Schedule interval/cron expression, jitter, timeout, and `enabled` pause/resume
- **`rate_limit`, `breaker`, `retry`:** Token-bucket limits, circuit breaker thresholds, and retry backoff policy
- **`http` & `grpc`:** Live TLS/mTLS certificate and client CA paths (while warning if restart-only fields like `addr` change)

## Run Integration Tests

```bash
go test -race -v ./examples/full-microservice
```
