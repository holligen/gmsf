# Handoff.md — Active Session State

> **Rule:** Keep under 65 lines. Overwrite stale state each session; durable decisions belong in `Decisions.md`.

---

## Current State
- **Completed (`v0.1.0` Hardened — Full Security, Concurrency & Reliability Audit Remediation / `ADR-0009`):**
  - **Lifecycle & OS-Service (`gmsf.go`, `app/`, `osservice/`, `health/`):** Configurable per-step shutdown floor (`WithShutdownStepTimeout`, default `min(2s, ShutdownTimeout)`) + per-component override (`StopTimeoutProvider`, `WithComponentStopTimeout`), fail-fast duplicate component name detection, startup panic/rollback `health.Registry` check cleanup (`RemoveChecker`), `WithWorkingDirectory` / `WithWatchdogInterval`, systemd `WorkingDirectory=` unquoted formatting + `$$` env escaping + trailing `\` stripping, macOS `LaunchAgents` `UserName` guard + XML control-char rejection, and Windows SCM `(true, 1)` service-specific exit codes + `WaitHint`/`CheckPoint`.
  - **Config & Logging (`config/`, `logging/`):** `WithStrictDecoding()` + `WithMaxFileBytes` (16 MiB default), single-read `reload()` (no TOCTOU double read), panic-safe `OnChange` notification draining, deep-cloned reference snapshots on `Manager.Get()` with cycle-safe `deepClone`, shared cross-transport `logging.WithRequestID` / `RequestIDFromContext`, collision-sequenced log rotation backups, `MaxSizeMB` overflow clamping, and `os.SameFile` writer reuse on `Logger.Reconfigure`.
  - **Transports, Middleware & Observability (`transport/*`, `middleware/`, `observability/`, `internal/tlsutil/`):** `httptransport.DisableTimeout` (`-1`) opt-out for SSE/streaming, `defer observability.SetMatchedRoute` on panics, `http.Flusher`/`http.Hijacker` pass-throughs, innermost gRPC `Recovery` interceptor placement, `internal/tlsutil` disk & symlink watching for `client_ca_file` (+ `reloader_test.go`), `grpc.health.v1` `codes.NotFound` for unknown service names, `UnknownServiceHandler` `/unknown` metric cardinality guard, and Kafka `FailurePolicy` (`FailureRetryPartition` pause/seek/backoff default, `FailureStopConsumer`, `FailureSkipAndCommit`) with serialized monotonic offset commits and rebalance revocation hooks.
  - **Scheduler, Resilience & Examples (`scheduler/`, `resilience/`, `examples/`):** Anchored jitter cadence (no drift/skipped ticks), panic-safe `CircuitBreaker.Execute` (`HalfOpen` slot release) + FIFO transition callbacks, `Retry` `MaxInterval`-bounded jitter, FIFO `RateLimiter.Wait` token reservation with cancel refund, and hardened `examples/`.
- **Repository:** `github.com/holligen/gmsf` (`go 1.27.4`, zero CGO).

## Verified Baseline (All Green)
- `gofmt -l .` (clean)
- `go vet ./...`
- `go test -race -count=1 ./...` (including `internal/tlsutil` and all 15 audit regression suites)
- `CGO_ENABLED=0 GOOS=linux|windows|darwin go build ./...`

## Cold-Start Reading Plan for Next Agent
1. Do **not** re-read `AGENTS.md` if already auto-loaded in `<user_rules>`.
2. Read **`Roadmap.md`** (`v0.1.0` tag or Post-`v0.1.0` Backlog transports) and **`Decisions.md`** (ADR Index lines 1–25 first) as needed.

## Next Steps
- Commit hardened baseline and tag `v0.1.0` upon user confirmation, or implement selected Post-`v0.1.0` backlog transports (`websocket`, `net`, `fileserver`, `nats`, `rabbitmq`).
