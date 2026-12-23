# Architecture.md — gmsf (Go Microservice Framework)

> **Status:** `ACCEPTED (v1 Baseline)` — Finalized 2026-12-21.  
> **Scope:** System layers, package responsibilities, dependency direction, and architectural constraints.  
> **Out of Scope:** Detailed Go interfaces (see `Design.md`), decision rationale (see `Decisions.md`).

---

## 1. Architectural Vision

`gmsf` (`github.com/holligen/gmsf`) is a batteries-included, cross-platform (Windows, Linux, macOS) Go microservice framework providing a **native OS-service integration abstraction** and a **microservice utility SDK** so developers focus on business logic.

### Core Principles
1. **Explicit over magical:** Functional options (`gmsf.New(...)` aliasing `app.New(...)`) and narrow interfaces; zero reflection DI containers or hidden globals.
2. **Multi-workload by design:** One process can run any combination of HTTP(S), gRPC, Kafka consumers/producers, and interval/cron workers under one unified lifecycle.
3. **Single-binary OS-service integration:** The exact same compiled binary runs as an OS-managed daemon (Windows SCM, Linux `systemd`, macOS `launchd`), an interactive console process, or its own CLI service controller (`-service=install|uninstall|start|stop|status|run`).
4. **Standard-library first & pure Go:** Built on `context.Context`, `log/slog`, `net/http`, standard Go errors, and zero-CGO pure-Go libraries.
5. **Vertical-slice delivery:** Each subsystem is an independent, decoupled package delivered incrementally.

---

## 2. Layered Architecture

```mermaid
flowchart TD
    UserApp["Service Application (User Code)"]
    RootSDK["Root Convenience Package (gmsf: thin aliases to app)"]
    Kernel["Core Kernel (app: lifecycle, rollback, signals, shutdown)"]
    OSService["OS-Service Host (osservice: Windows SCM / systemd / launchd)"]
    Workloads["Workloads (transport/http, transport/grpc, transport/kafka, scheduler)"]
    Middleware["Middleware & Resilience (middleware, resilience)"]
    Observability["Observability (logging, health, observability)"]
    Config["Configuration (config: YAML/JSON, env, typed hot-reload)"]

    UserApp --> RootSDK
    UserApp --> Workloads
    UserApp --> Config
    RootSDK --> Kernel
    Kernel --> OSService
    Kernel --> Observability
    Workloads --> Middleware
    Workloads --> Observability
    Middleware --> Observability
```

### Dependency Direction Rules
- **No circular imports.** Subpackages (`app`, `config`, `logging`, `osservice`, `transport/*`, etc.) must **never** import the root `gmsf` package.
- **Foundation isolation:** `config`, `logging`, `health`, and `resilience` must **never** import `app`, `osservice`, `scheduler`, or `transport/*`.
- **Decoupled config hot-reload:** `config` exposes typed generic `OnChange` callbacks (`Manager[T]`); user code or setup helpers wire reload callbacks to `logging` (`LevelVar`) or transports without coupling `app` to `config`.
- **Host seam for Slice 1 → Slice 2:** `app` defines a narrow runtime host abstraction (defaulting to foreground `SIGINT`/`SIGTERM` handling in Slice 1) that `osservice` implements/plugs into in Slice 2.
- **Platform isolation:** OS-specific code lives strictly behind `_windows.go`, `_linux.go`, and `_darwin.go` build tags inside `osservice/`.

---

## 3. Package Layout

Single root `go.mod` (`github.com/holligen/gmsf`, `go 1.27`):

```text
gmsf/
├── go.mod
├── gmsf.go                 # Thin top-level re-exports (New, App, Component, Option, With...)
├── app/                    # Service kernel, Component lifecycle, host runner seam, graceful shutdown
├── config/                 # YAML-first (+ JSON) generic loader, env overrides, validation, hot-reload
├── logging/                # stdlib log/slog builder, dynamic LevelVar, console/file outputs & rotation
├── osservice/              # Native OS-service layer (Windows SCM, systemd, launchd) + -service CLI
├── health/                 # /healthz (liveness) & /readyz (readiness) registry synced with app
├── middleware/             # Core HTTP middleware (recovery, request ID, access log, timeout)
├── scheduler/              # Fixed-interval & cron job runner (overlap policy, jitter, drain)
├── transport/
│   ├── http/               # net/http ServeMux + pluggable http.Handler, TLS + cert hot-reload
│   ├── grpc/               # google.golang.org/grpc server, interceptors, TLS/mTLS, health, reflection
│   └── kafka/              # twmb/franz-go pure-Go group consumer & producer
├── observability/          # Prometheus /metrics + pluggable OpenTelemetry tracing/metrics (no-op default)
├── resilience/             # Retry (backoff/jitter), circuit breaker, rate limiter
├── testing/                # In-process test harness, ephemeral port helpers, fakes
├── internal/               # Private helpers outside public API compatibility guarantees
└── examples/               # Runnable feature examples and full reference microservice
```

*(Post-`v0.1.0` backlog under `transport/`: `websocket/`, `net/` (TCP/UDP), `fileserver/`, `nats/`, `rabbitmq/`.)*

---

## 4. Non-Functional Requirements

- **Go Version:** `go 1.27` (verified local toolchain: `go1.27.4`).
- **Cross-Platform & Zero CGO:** Must compile with `CGO_ENABLED=0` across `GOOS=linux`, `GOOS=windows`, and `GOOS=darwin`.
- **Error Philosophy:** Standard Go `error` values (`errors.Is`, `errors.As`, `%w`) everywhere — no custom error framework.
- **Hot-Reload Safety:** Invalid config or cert reloads must log an error and preserve the last-known-good state without crashing active workloads.
