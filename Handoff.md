# Handoff.md — Active Session State

> **Rule:** Keep under 65 lines. Overwrite stale state each session; durable decisions belong in `Decisions.md`.

---

## Current State
- **Completed (`v0.1.0` Ready — Feature-Organized Examples & Product-Wide Declarative Hot-Reload):**
  - **Config & Declarative Hot-Reload (`config/`):** Type-inferred `config.Load(ctx, defaults, opts...)` (non-generic `Option`s), `Manager.SetLogger`, `Section[S]` projections (`NewSection`), `Reconfigurable[S]`, `RestartRequired` field warnings, `config.Bind` / `BindFunc`, and `config.WarnImmutable` (`ADR-0008`).
  - **Full Dynamic Logging (`logging/`):** `Logger.Reconfigure(logging.Config)` hot-reloads `level`, `add_source`, `console` (`enabled`/`format`), and `file` (`enabled`/`path`/`format`/`rotation.*`) atomically; generation-cached `swappableHandler` inside `contextHandler` propagates live handler swaps to existing `Slog()` and `.With(...)`/`.WithGroup(...)` child loggers while reusing open `*rotatingWriter` handles on same-path updates.
  - **OS-Service (`osservice/`) & Kernel (`app/`, `gmsf.go`):** Native `systemd`/`sd_notify`, Windows SCM, macOS `launchd`, deferred `gmsf.WithStartup` / `WithShutdown`.
  - **HTTP, Middleware & Health (`health/`, `middleware/`, `transport/http/`):** Dynamic `TimeoutFunc` & `MaxBodyBytesFunc`, `http.Server.Reconfigure(http.Config)` with live TLS cert/key path migration (`internal/tlsutil.CertReloader.SetPaths`) preserving HTTP/2 ALPN + `RestartRequiredFields()`.
  - **gRPC (`transport/grpc/`) & Kafka (`transport/kafka/`):** `grpc.Server.Reconfigure(grpc.Config)` with atomic `GetConfigForClient` hot-reloading server cert/key paths, mTLS `ClientCAFile`, and `RequireClientCert` (preserving `"h2"` ALPN); pure-Go `franz-go` Kafka consumer/producer with contiguous offset watermarks.
  - **Scheduler (`scheduler/`), Observability (`observability/`) & Resilience (`resilience/`):** `scheduler.JobConfig` + `(*Job).Reconfigure` / `EveryTarget` / `CronTarget`; pure-data `RateLimitConfig`, `BreakerConfig`, `RetryConfig` with `Validate()` and `Reconfigure()` on `RateLimiter`, `CircuitBreaker`, and `Retryer`.
  - **Feature Examples (`examples/`) & Testing (`testing/`):** Reorganized by feature (`config-logging`, `os-service`, `http-server`, `grpc-server`, `kafka`, `scheduler`, `observability`, `resilience`, and `full-microservice` with declarative hot-reload E2E tests).
- **Repository:** `github.com/holligen/gmsf` (`go 1.27.4`, zero CGO).
  - **Git:** Initialized on `main` (uncommitted working tree, no remote yet).

## Verified Baseline (All Green)
- `gofmt -l .` (clean)
- `go vet ./...`
- `go test -race -count=1 ./...` (`app`, `config`, `examples/full-microservice`, `health`, `logging`, `middleware`, `observability`, `osservice`, `resilience`, `scheduler`, `testing`, `transport/grpc`, `transport/http`, `transport/kafka`)
- `CGO_ENABLED=0 GOOS=linux|windows|darwin go build ./...`

## Cold-Start Reading Plan for Next Agent
1. Do **not** re-read `AGENTS.md` if already auto-loaded in `<user_rules>`.
2. Read **`Roadmap.md`** (`v0.1.0` tag or Post-`v0.1.0` Backlog transports) and **`Design.md`** / **`Decisions.md`** (index first) as needed.

## Next Steps
- Create initial git commit and `v0.1.0` tag upon user confirmation, or start any selected Post-`v0.1.0` backlog transport (`websocket`, `net`, `fileserver`, `nats`, `rabbitmq`).
