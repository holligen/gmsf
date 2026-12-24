# Design.md — gmsf (Go Microservice Framework)

> **Status:** `ACCEPTED (v1 Baseline)` — Modular design spec. Read only the section(s) needed for your active slice.

---

## 1. Public API Ergonomics & Entry Point (`gmsf.go`, `app/`)

`app/` implements the kernel (`github.com/holligen/gmsf/app`), while root `package gmsf` (`gmsf.go`) re-exports thin type aliases and option constructors (`gmsf.New`, `gmsf.App`, `gmsf.Component`, `gmsf.Option`, `gmsf.With...`) so users can import `"github.com/holligen/gmsf"` directly without subpackages ever importing root `gmsf`.

```go
cfgMgr, err := config.Load(ctx, DefaultServiceConfig(), config.WithFile("config.yaml"), config.WithWatch())
// ...
log, err := logging.New(cfgMgr.Get().Log)
cfgMgr.SetLogger(log.Slog())
config.Bind(cfgMgr, "log", func(c ServiceConfig) logging.Config { return c.Log }, log)

svc := gmsf.New(
    gmsf.WithName("orders-svc"),
    gmsf.WithLogger(log.Slog()),
    gmsf.WithComponents(cfgMgr, httpSrv, grpcSrv, kafkaConsumer, cleanupJob),
    gmsf.WithShutdownTimeout(15 * time.Second),
)
if err := svc.Run(context.Background()); err != nil {
    os.Exit(1)
}
```

- `gmsf.WithDisableCLI()` (Slice 2): disables `-service` CLI flag interception for unit/integration tests and embedded binaries.

---

## 2. Lifecycle & Graceful Shutdown (`app/`)

### Component Contracts
```go
// Component is implemented by every managed workload or background resource (including config watcher).
type Component interface {
    Name() string
    // Start performs synchronous initialization/binding (e.g. net.Listen) and returns nil once ready.
    // Long-running loops must run in internal goroutines spawned before Start returns.
    Start(ctx context.Context) error
    // Stop initiates graceful drain, stops internal goroutines, and waits until clean or ctx expires.
    Stop(ctx context.Context) error
}

// RuntimeErrorer is optionally implemented by components whose background loop can fail fatally after Start.
type RuntimeErrorer interface {
    Err() <-chan error
}

// HealthChecker is optionally implemented by components (wired to health/ in Slice 3).
type HealthChecker interface {
    CheckHealth(ctx context.Context) error
}
```

### Lifecycle State Machine
1. **CLI Dispatch (Slice 2+):** Unless `WithDisableCLI()` is set, inspect `-service` (`install|uninstall|start|stop|status|run`) without clobbering user flags; `-service=run` runs the service directly in foreground console mode, while management actions run via `osservice` and return.
2. **Start:** Call `Start(startCtx)` sequentially in registration order (`0..n-1`). If component `i` returns an error, stop already-started components `i-1..0` in reverse order and return a joined error.
3. **Ready:** Mark readiness healthy (Slice 3+) and notify the active OS host (Slice 2+: `systemd` `READY=1`, Windows SCM `svc.Running`).
4. **Run:** Wait for `ctx.Done()`, OS termination signal (`SIGINT`/`SIGTERM`), OS service stop command, or a non-nil error from any `RuntimeErrorer.Err()`.
5. **Drain & Stop:** Mark readiness unhealthy → notify OS host (`STOPPING=1` / `svc.StopPending`) → wait optional `DrainDelay` → call `Stop(stopCtx)` in reverse order (`n-1..0`) bounded by shared `ShutdownTimeout` (default `15s`) with a configurable per-step floor (`WithShutdownStepTimeout`, default `2s`) and optional per-component override (`StopTimeoutProvider` / `WithComponentStopTimeout`), aggregating any shutdown errors via `errors.Join`. Duplicate component names fail fast before startup, and rolled-back `HealthChecker`s are unregistered cleanly.

### Slice 1 → Slice 2 Host Seam
- In **Slice 1**, `app` ships with a default foreground signal host (`signal.NotifyContext` on `SIGINT`, `SIGTERM`).
- In **Slice 2**, `osservice` plugs into `app` via an internal/public `Host` interface so `svc.Run(ctx)` transparently handles Windows SCM, `systemd`, `launchd`, and `-service` CLI commands without changing Slice 1 component APIs.

---

## 3. Native OS-Service Abstraction (`osservice/` — Slice 2)

Zero third-party service wrappers; platform logic isolated by Go build tags:

| OS | Runtime Integration | Management (`-service=install\|uninstall\|start\|stop\|status\|run`) |
| :--- | :--- | :--- |
| **Linux** (`_linux.go`) | `SIGINT`/`SIGTERM`, raw Unixgram `sd_notify` (`READY=1`, `STOPPING=1`, `WATCHDOG=1`) via `$NOTIFY_SOCKET` | Writes/removes `/etc/systemd/system/<name>.service`; invokes `systemctl` |
| **Windows** (`_windows.go`) | `golang.org/x/sys/windows/svc` (`svc.IsWindowsService()`, `svc.Handler`) | Registers/removes/queries via `golang.org/x/sys/windows/svc/mgr` |
| **macOS** (`_darwin.go`) | `SIGINT`/`SIGTERM` under `launchd` | Writes/removes LaunchDaemon/LaunchAgent `.plist`; invokes `launchctl` |

- **Daemon Path & Flag Hygiene:** Resolve binary path via `os.Executable()` (`filepath.EvalSymlinks`), set explicit `WorkingDirectory` in generated units/plists, and parse `-service` non-destructively so user flags (e.g., `-config=/etc/svc/config.yaml`) pass through into installed service arguments.

---

## 4. Configuration System (`config/` — Slice 1)

Generic, thread-safe configuration manager `Manager[T any]`:
- **Constructor & Precedence (lowest → highest):** `Load(ctx, defaults, opts...)` merges caller-supplied `defaults T` → config file (**YAML primary** via `gopkg.in/yaml.v3`, JSON supported by extension; optional `WithStrictDecoding()` and `WithMaxFileBytes` default 16 MiB) → environment variable overrides (`WithEnvPrefix` + `env` struct tags).
- **Validation:** If `T` (or `*T`) implements `Validator` (`Validate() error`), `Load` fails fast before returning, and hot-reload rejects invalid updates.
- **Reads & Projected Sections:** Lock-free atomic snapshot access `Get() T` via `atomic.Pointer[T]` (deep-cloning reference-bearing `T` structs so callers cannot mutate shared snapshots), plus decoupled sub-config projections via `NewSection(mgr, extract) *Section[S]`.
- **Declarative Hot-Reloading (`Component` + `Reconfigurable[S]`):**
  - `Manager[T]` implements `app.Component` (`Start`/`Stop` manage the file/symlink watcher cleanly) and supports post-bootstrap `SetLogger(*slog.Logger)`.
  - `Bind(mgr, name, extract, target)` subscribes any `Reconfigurable[S]` (`Reconfigure(cfg S) error`) target with automatic diff filtering, `RestartRequired` (`RestartRequiredFields() []string`) warning classification, and last-known-good preservation.
  - `WarnImmutable(mgr, name, extract)` emits standardized warnings when restart-only fields change.

---

## 5. Logging (`logging/` — Slice 1)

Fine-grained structured logging built on stdlib `log/slog` with full live reconfiguration:
- **Full Runtime Hot-Reload (`Reconfigure(Config) error`):** Atomically updates `Level` (`*slog.LevelVar`), `AddSource`, `Console` (`Enabled`, `Format`), `File` (`Enabled`, `Path`, `Format`), and `File.Rotation` (`Enabled`, `MaxSizeMB`, `MaxAgeDays`, `MaxBackups`, `Compress`).
- **Child Logger Propagation:** A generation-cached `swappableHandler` inside `contextHandler` replays `WithAttrs` / `WithGroup` derivations on reload so existing `Slog()` pointers and `.With(...)` child loggers immediately adopt new outputs/formats while keeping `HandlesContextAttrs(...) == true`.
- **In-Place File Rotation Updates:** When `File.Path` is unchanged, `rotatingWriter.UpdateConfig` updates size/age/backup/compression thresholds without closing the file descriptor; when `File.Path` changes, the new file is opened and validated before swapping state and draining/closing the retired writer.
- **Context Helpers:** `WithLogger(ctx, logger)`, `FromContext(ctx)`, and `WithAttrs(ctx, ...)` attribute injection.

---

## 6. Transport Layer (`transport/` — Slices 3, 5, 6)

### 6.1 HTTP(S) (`transport/http/` — Slice 3)
- Default router: stdlib `http.ServeMux` (method + path wildcards) with pluggable `http.Handler` override.
- Synchronous `net.Listen` in `Start(ctx)` + background `Serve` / `ServeTLS`; `Shutdown(ctx)` in `Stop(ctx)`.
- **TLS Cert & Path Hot-Reload (`Reconfigure(Config) error`):** Dynamic cert/key loader via `tls.Config.GetCertificate` supporting both on-disk file swaps and live `CertFile`/`KeyFile` path changes (migrating `fsnotify` directory watches while preserving HTTP/2 ALPN `"h2"`), and reporting listener-bound field edits via `RestartRequiredFields()`.
- **Hardened Timeouts:** Sensible non-zero defaults for `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `IdleTimeout`, `MaxHeaderBytes`; pass negative durations (`httptransport.DisableTimeout` or `"-1s"`) to explicitly disable individual timeouts for SSE/streaming.
- **Middleware (`middleware/`):** Panic recovery (hijack-aware), unified cross-transport request ID (`logging.WithRequestID`), structured `slog` access logging (`http.Flusher`/`http.Hijacker` preserving), static and dynamic request timeout (`Timeout`, `TimeoutFunc`) and body size limits (`MaxBodyBytes`, `MaxBodyBytesFunc`).

### 6.2 gRPC (`transport/grpc/` — Slice 5)
- `google.golang.org/grpc` implementing `app.Component` + `RuntimeErrorer`.
- Unified unary & stream interceptor chain (`RequestID` → `Logging` → custom interceptors → innermost `Recovery`).
- **TLS/mTLS Hot-Reload (`Reconfigure(Config) error`):** Live server cert/key and `ClientCAFile` disk watching + path switching, dynamic `RequireClientCert` handshake updates via atomic `GetConfigForClient` (preserving `"h2"` ALPN), `grpc.health.v1` synced with `health/` (`codes.NotFound` for unknown service names), optional reflection.

### 6.3 Kafka (`transport/kafka/` — Slice 6)
- Pure-Go `github.com/twmb/franz-go/pkg/kgo` (zero CGO).
- Group consumer (`app.Component` + `RuntimeErrorer`) with `HandlerFunc`, configurable `CommitPolicy` and `FailurePolicy` (`FailureRetryPartition` pause/seek/backoff default, `FailureStopConsumer`, `FailureSkipAndCommit`), serialized monotonic partition offset commits, rebalance revocation cleanup, bounded worker concurrency, and clean poll drain on `Stop(ctx)`.
- Producer wrapper with context header propagation and `Flush(ctx)` on `Stop(ctx)`.

---

## 7. Time-Interval & Cron Scheduler (`scheduler/` — Slice 4)

- Implements `app.Component`.
- Supports fixed intervals (`Every(d)`), cron schedules (5-field standard + optional seconds + descriptors), and unified `JobConfig` (`Enabled`, `Schedule`, `MaxJitter`, `Timeout`) via `AddJob` and `(*Job).Reconfigure(JobConfig) error` (plus `EveryTarget` / `CronTarget`).
- Per-job options: `SkipIfRunning` (default) vs. `AllowConcurrent`, `RunImmediately`, `MaxJitter`, `Timeout`.
- `Stop(ctx)` halts future triggers immediately and waits for active job executions up to `ctx` deadline.

---

## 8. Observability & Resilience (`health/`, `observability/`, `resilience/` — Slices 3 & 7)

- **Health (`health/` — Slice 3):** Liveness (`/healthz`) and readiness (`/readyz`) HTTP handlers reflecting `app` lifecycle state + registered `HealthChecker`s.
- **Metrics & Tracing (`observability/` — Slice 7):** Prometheus `/metrics` handler and pluggable OpenTelemetry tracer/meter hooks (zero-overhead no-op default) across HTTP, gRPC, and Kafka.
- **Resilience (`resilience/` — Slice 7):** Pure-data, YAML/JSON/env-tagged configs (`RateLimitConfig`, `BreakerConfig`, `RetryConfig`) with `Validate()` and live `Reconfigure(...) error` on `*RateLimiter`, `*CircuitBreaker`, and `*Retryer` (plus stateless `Do` / `DoValue`).
