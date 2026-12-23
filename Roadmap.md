# Roadmap.md — gmsf (Go Microservice Framework)

> **Status:** `SLICE 8 READY FOR v0.1.0 TAG` — All Slices 1–8 (`testing/`, `examples/full-microservice/`, `README.md`) implemented and verified green across `linux`, `windows`, and `darwin` (2026-12-21).

---

## Quick Status Overview

| Slice / Phase | Name | Status | Target Deliverable |
| :--- | :--- | :--- | :--- |
| **Phase 0** | Specification & Foundations | `DONE` | Context docs, `.agents/`, requirements interview, `ADR-0001`–`ADR-0007` |
| **Slice 1** | Core Kernel, Config & Logging | `DONE` | `go.mod`, `gmsf.go`, `app/`, `config/` (YAML+hot-reload), `logging/` (`slog`+rotation) |
| **Slice 2** | Native Cross-Platform OS-Service | `DONE` | `osservice/` (Windows SCM, Linux systemd, macOS launchd) + `-service` CLI |
| **Slice 3** | HTTP(S), Middleware & Health | `DONE` | `transport/http/` (TLS+cert reload), `middleware/`, `health/` (`/healthz`, `/readyz`) |
| **Slice 4** | Time-Interval & Cron Scheduler | `DONE` | `scheduler/` (tickers, cron, overlap policy, jitter, graceful drain) |
| **Slice 5** | gRPC Server | `DONE` | `transport/grpc/` (interceptors, TLS/mTLS, `grpc.health.v1`, reflection) |
| **Slice 6** | Kafka Consumer & Producer | `DONE` | `transport/kafka/` (`twmb/franz-go` pure-Go consumer + producer) |
| **Slice 7** | Observability & Resilience | `DONE` | Prometheus `/metrics`, pluggable OpenTelemetry hooks, `resilience/` |
| **Slice 8** | DX, Testing, Examples & `v0.1.0` | `DONE (Awaiting Tag)` | `testing/` harness, `examples/`, human-facing `README.md`, `v0.1.0` tag |
| **Backlog** | Additional Transports (Post-`v0.1.0`) | `DEFERRED` | WebSocket, TCP/UDP, File Server, NATS, RabbitMQ |

---

## Phase 0: Specification & Foundations
- [x] Create base context architecture (`AGENTS.md`, `Architecture.md`, `Decisions.md`, `Design.md`, `Handoff.md`, `Roadmap.md`)
- [x] Create `.agents/rules/` and `.agents/skills/` for low-token knowledge retention
- [x] Conduct requirements interview ("grill me")
- [x] Finalize `ADR-0001` through `ADR-0007` and update `Architecture.md` & `Design.md`
- **Exit Criteria:** Met — all Phase 1–7 architectural choices locked and accepted.

---

## Slice 1: Core Kernel, Config & Logging
- [x] Initialize `git`, `.gitignore`, and `go.mod` (`github.com/holligen/gmsf`, `go 1.27`)
- [x] Implement `config/`: generic `Manager[T]`, YAML-first (+ JSON) loading, env-var overrides, fail-fast `Validate()`, atomic-safe hot-reloading (`app.Component` + `OnChange`)
- [x] Implement `logging/`: `log/slog` builder, dynamic `slog.LevelVar` wired to config hot-reload, independent console/file output controls, pure-Go toggleable log file rotation
- [x] Implement `app/` + root `gmsf.go` aliases: functional options (`gmsf.New`), non-blocking `Component` + `RuntimeErrorer`, startup rollback, foreground signal host seam, reverse-order graceful shutdown
- [x] Add unit & race tests (`go test -race ./...`), cross-OS compile check (`windows`/`darwin`), and `examples/slice1-foundation/`
- **Exit Criteria:** Met — verified with `go vet`, `go test -race ./...`, and `CGO_ENABLED=0` builds for `linux`, `windows`, and `darwin`.

---

## Slice 2: Native Cross-Platform OS-Service Abstraction
- [x] Implement `osservice/` common interfaces & interactive-mode auto-detection
- [x] Implement Linux backend (`_linux.go`): `sd_notify` (`READY=1`/`STOPPING=1`/`WATCHDOG=1`), systemd `.service` generation & `systemctl` control
- [x] Implement Windows backend (`_windows.go`): `golang.org/x/sys/windows/svc` & `svc/mgr`
- [x] Implement macOS backend (`_darwin.go`): `launchd` `.plist` generation & `launchctl` control
- [x] Wire `-service=install|uninstall|start|stop|status|run` into `app.Run()` (with `WithDisableCLI()` for tests)
- [x] Verify cross-compilation: `GOOS=linux`, `GOOS=windows`, `GOOS=darwin` all compile cleanly
- **Exit Criteria:** Met — verified with `go vet` (linux/windows/darwin), `go test -race ./...`, `sd_notify` Unixgram tests, and `CGO_ENABLED=0` cross-builds.

---

## Slice 3: HTTP(S) Server, Core Middleware & Health Probes
- [x] Implement `health/`: liveness (`/healthz`) and readiness (`/readyz`) registry wired to `app` lifecycle
- [x] Implement `middleware/`: panic recovery, request ID, structured request logging, timeout enforcement
- [x] Implement `transport/http/`: stdlib `net/http` `ServeMux` + pluggable `http.Handler`, hardened server timeouts, TLS cert/key hot-reload
- [x] Add integration tests + HTTP example service
- **Exit Criteria:** Met — verified HTTPS live cert hot-reload, `/readyz` flipping to `503` during shutdown drain, middleware chain, `-race` tests, and `CGO_ENABLED=0` cross-builds (`linux`/`windows`/`darwin`).

---

## Slice 4: Time-Interval & Cron Scheduler
- [x] Implement `scheduler/` as an `app.Component` supporting fixed-interval tickers and cron expressions
- [x] Add overlap policy (`SkipIfRunning` / `AllowConcurrent`), optional immediate-first-run, jitter, and graceful in-flight job drain
- [x] Add deterministic unit tests + example worker
- **Exit Criteria:** Met — verified fixed-interval, 5/6-field cron + descriptors, `SkipIfRunning`/`AllowConcurrent`, `RunImmediately`, jitter bounds, per-job timeout, panic recovery, graceful drain, `-race` tests, and `CGO_ENABLED=0` cross-builds (`linux`/`windows`/`darwin`).

---

## Slice 5: gRPC Server
- [x] Implement `transport/grpc/` using `google.golang.org/grpc` as an `app.Component`
- [x] Add unified unary & streaming interceptors (recovery, request ID, structured logging)
- [x] Add TLS/mTLS support, `grpc.health.v1` synced with `health/`, and optional reflection toggle
- **Exit Criteria:** Met — verified unary/stream interceptors, TLS/mTLS, `grpc.health.v1` sync, reflection, concurrent HTTP + gRPC in one `app` with graceful drain, `-race` tests, and `CGO_ENABLED=0` cross-builds (`linux`/`windows`/`darwin`).

---

## Slice 6: Kafka Consumer & Producer
- [x] Implement `transport/kafka/` using pure-Go `twmb/franz-go` (zero CGO)
- [x] Implement group consumer (`app.Component`) with handler interface, commit strategies, concurrency, and graceful drain
- [x] Implement producer abstraction with context propagation and clean flush on shutdown
- **Exit Criteria:** Met — verified consumer commit policies, bounded concurrency, panic recovery, producer header propagation, flush on stop, `-race` tests, and `CGO_ENABLED=0` cross-builds (`linux`/`windows`/`darwin`).

---

## Slice 7: Observability & Resilience
- [x] Add Prometheus `/metrics` endpoint in `observability/`
- [x] Add pluggable OpenTelemetry tracing & metrics hooks (no-op by default) across HTTP, gRPC, and Kafka
- [x] Implement `resilience/` primitives (retry with exponential backoff + jitter, circuit breaker, rate limiter)
- **Exit Criteria:** Met — verified Prometheus `/metrics` exposition, zero-overhead no-op default, end-to-end trace propagation across HTTP/gRPC/Kafka, `resilience/` retry/breaker/rate-limiter `-race` tests, and `CGO_ENABLED=0` cross-builds (`linux`/`windows`/`darwin`).

---

## Slice 8: DX, Testing, Examples & `v0.1.0`
- [x] Build `testing/` helper package (`package gmsftest`: in-process app runner, ephemeral ports, HTTP/gRPC test clients, test fixtures)
- [x] Polish `examples/` demonstrating multi-workload microservices (`examples/full-microservice/` + end-to-end `-race` test)
- [x] Write human-facing `README.md` and quickstart guide
- [ ] Tag `v0.1.0` *(ready — awaiting user confirmation for initial git commit & `v0.1.0` tag)*
- **Exit Criteria:** Met for code, tests, docs & cross-OS builds — verified with `gofmt`, `go vet`, `go test -race -count=1 ./...`, and `CGO_ENABLED=0` builds (`linux`, `windows`, `darwin`).

---

## Future Backlog (Post-`v0.1.0`)
- [ ] WebSocket server (`transport/websocket`)
- [ ] TCP/UDP server (`transport/net`)
- [ ] File Server (`transport/fileserver`)
- [ ] NATS consumer/producer (`transport/nats`)
- [ ] RabbitMQ consumer/producer (`transport/rabbitmq`)
