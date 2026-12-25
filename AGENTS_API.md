# AGENTS_API.md — `github.com/holligen/gmsf` Public API Reference

> **Audience:** AI coding agents building or maintaining Go microservices with `github.com/holligen/gmsf`.
> **Baseline:** Go 1.27+, 100% pure Go (`CGO_ENABLED=0`), Linux / Windows / macOS. Standard `context.Context`, `log/slog`, `net/http`, and `errors.Is`/`errors.As` (no DI container, no custom error taxonomy).

---

## 1. Mental Model & Core Invariants

- **Lifecycle order in `App.Run(ctx)`:**
  1. Optional `-service=<install|uninstall|start|stop|status|run>` CLI interception (skipped with `WithDisableCLI()`).
  2. `StartupFunc` hooks (`WithStartup`) run sequentially with `*Builder`. Failure runs `ShutdownFunc` hooks in reverse order.
  3. Duplicate `Component.Name()` values fail fast before any component starts (use `WithName` to disambiguate).
  4. Components `Start(ctx)` sequentially; failure rolls back already-started components in reverse order, removes auto-registered health checks, and runs `ShutdownFunc` hooks.
  5. If `runCtx` is still active: `health.SetReady(true)` → host `Ready()` → `onReady()` → wait for signal/cancel or any `RuntimeErrorer.Err()`.
  6. Shutdown: `health.SetReady(false)` → host `Stopping()` → `onStopping()` → `DrainDelay` → components `Stop(ctx)` in reverse order → `ShutdownFunc` hooks in reverse order.
- **Hard rules for callers:**
  - `Component.Start(ctx)` must be synchronous (bind/init, spawn background goroutines, return `nil`). **Never retain `Start`'s `ctx` for background loops** (it cancels when `StartupTimeout` expires).
  - `Start`, `Stop`, and `ShutdownFunc` enforce hard context deadlines (abandoned if non-cooperative); `onReady` and `onStopping` are panic-recovered and must be non-blocking.
  - Default `ShutdownTimeout` is `15s` with a per-step floor of `min(2s, ShutdownTimeout)` (`WithShutdownStepTimeout(0)` disables the floor for a strict cap; `WithComponentStopTimeout(c, d)` overrides per component).
  - First `SIGINT`/`SIGTERM` cancels `runCtx` and releases signal capture so a second signal immediately terminates the process.

---

## 2. Root & Lifecycle (`gmsf`, `app`)

Root package `github.com/holligen/gmsf` re-exports all `app` types and options.

```go
// Core interfaces
type Component interface {
    Name() string
    Start(ctx context.Context) error
    Stop(ctx context.Context) error
}
type RuntimeErrorer interface { Err() <-chan error }
type HealthChecker interface { CheckHealth(ctx context.Context) error }
type StopTimeoutProvider interface { StopTimeout() time.Duration }
type StartupFunc func(ctx context.Context, b *Builder) error
type ShutdownFunc func(ctx context.Context) error
type Host interface { Run(ctx context.Context, run func(runCtx context.Context, notify HostNotifier) error) error }
type HostNotifier interface { Ready(); Stopping() }
```

- **Constructor & run:** `gmsf.New(opts ...Option) *App` → `app.Run(ctx) error`, `app.Name() string`, `app.CLIDisabled() bool`.
- **Options:**
  - Identity / OS service: `WithName(string)`, `WithDisplayName(string)`, `WithDescription(string)`, `WithServiceUser(string)`, `WithWorkingDirectory(string)`, `WithWatchdogInterval(time.Duration)`, `WithHost(Host)`, `WithDisableCLI()`.
  - Wiring: `WithLogger(*slog.Logger)`, `WithHealth(*health.Registry)`, `WithComponents(...Component)`, `WithStartup(StartupFunc)`, `WithShutdown(ShutdownFunc)`, `WithOnReady(func())`, `WithOnStopping(func())`.
  - Timeouts: `WithStartupTimeout(time.Duration)` (default `0`), `WithShutdownTimeout(time.Duration)` (default `15s`), `WithShutdownStepTimeout(time.Duration)` (default `min(2s, ShutdownTimeout)`), `WithDrainDelay(time.Duration)`.
  - Per-component stop floor wrapper: `WithComponentStopTimeout(c Component, d time.Duration) Component` (preserves `RuntimeErrorer` & `HealthChecker`).
- **`Builder` (inside `StartupFunc`):** `Args() []string` (with `-service` stripped), `SetLogger(*slog.Logger)`, `SetHealth(*health.Registry)`, `AddComponents(...Component)`, `OnShutdown(ShutdownFunc)`, `SetStartupTimeout(d)` (grants fresh component-start budget), `SetShutdownTimeout(d)`, `SetShutdownStepTimeout(d)`, `SetDrainDelay(d)`.

---

## 3. Config & Hot-Reload (`github.com/holligen/gmsf/config`)

- **Load:** `config.Load[T any](ctx context.Context, defaults T, opts ...Option) (*Manager[T], error)`
  - Options: `WithFile(path)`, `WithEnvPrefix(prefix)`, `WithDisableEnv()`, `WithLookupEnv(fn)`, `WithWatch()`, `WithDebounce(d)`, `WithPollInterval(d)`, `WithStrictDecoding()`, `WithMaxFileBytes(int64)` (default 16 MiB), `WithLogger(*slog.Logger)`.
  - Precedence: `defaults` < YAML/JSON file < `env` vars (using `yaml`/`json`/`env` struct tags).
  - If `T` implements `Validator` (`Validate() error`), invalid reloads are rejected atomically.
- **`Manager[T]`** (implements `app.Component` when `WithWatch()` is enabled):
  - `Get() T` (deep-cloned snapshot), `Reload(ctx) error`, `OnChange(func(prev, next T)) (unsub func())`, `SetLogger(*slog.Logger)`.
- **Declarative section binding:**
  - `Reconfigurable[S]` (`Reconfigure(S) error`), `ReconfigureFunc[S]`, `RestartRequired` (`RestartRequiredFields() []string`).
  - `config.Bind[T, S](mgr, name, extract, target, opts...) func()`
  - `config.BindFunc[T, S](mgr, name, extract, fn, opts...) func()`
  - `config.OnSectionChange[T, S](mgr, extract, fn) func()`
  - `config.WarnImmutable[T, S](mgr, name, extract, opts...) func()`
  - `config.NewSection[T, S](mgr, extract, opts...) *Section[S]` → `Get() S`, `Bind(...)`, `BindFunc(...)`, `OnChange(...)`.
  - `BindOption`: `WithBindLogger(*slog.Logger)`, `WithOnReloadError(func(section string, err error))`.

---

## 4. Structured Logging (`github.com/holligen/gmsf/logging`)

- **Config (`DefaultConfig()`):**
  - `Level string` (`debug|info|warn|error`), `AddSource bool`
  - `Console ConsoleConfig` (`Enabled bool`, `Format string` `"text"|"json"`)
  - `File FileConfig` (`Enabled bool`, `Path string`, `Format string` `"json"|"text"`, `Rotation RotationConfig{Enabled, MaxSizeMB, MaxAgeDays, MaxBackups, Compress}`)
- **Constructor & methods:** `logging.New(cfg Config, opts ...Option) (*Logger, error)`
  - Options: `WithConsoleWriter(io.Writer)`, `WithReplaceAttr(func([]string, slog.Attr) slog.Attr)`.
  - Methods: `Slog() *slog.Logger`, `LevelVar() *slog.LevelVar`, `Config() Config`, `SetLevel(string) error`, `SetSlogLevel(slog.Level)`, `Reconfigure(Config) error` (implements `config.Reconfigurable[logging.Config]`), `Close() error`.
- **Context & Request ID helpers:**
  - `WithRequestID(ctx, id)`, `RequestIDFromContext(ctx) string`, `IsValidRequestID(id) bool` (`MaxRequestIDLen = 128`).
  - `WithAttrs(ctx, ...slog.Attr)`, `AttrsFromContext(ctx) []slog.Attr`, `WithLogger(ctx, *slog.Logger)`, `FromContext(ctx) *slog.Logger`, `ParseLevel(string) (slog.Level, error)`.

---

## 5. Health Probes (`github.com/holligen/gmsf/health`)

- **Constructor:** `health.New(opts ...Option) *Registry` (starts `live=true`, `ready=false`).
  - `WithCheckTimeout(d)` (default `5s`), `WithExposeDetails(bool)` (default `false`; redacts error strings to `"unhealthy"` over HTTP while preserving check names), `WithOmitChecks(bool)` (default `false`; omits `"checks"` map entirely over HTTP).
- **Methods:**
  - State: `SetLive(bool)`, `IsLive() bool`, `SetReady(bool)`, `IsReady() bool`.
  - Checks: `AddLivenessCheck(name, CheckFunc)`, `AddReadinessCheck(name, CheckFunc)`, `AddChecker(name, Checker)`, `HasReadinessCheck(name) bool`, `RemoveLivenessCheck(name)`, `RemoveReadinessCheck(name)`, `RemoveChecker(name)`.
  - Evaluation & HTTP: `CheckLiveness(ctx) (Report, bool)`, `CheckReadiness(ctx) (Report, bool)`, `LivenessHandler() http.Handler`, `ReadinessHandler() http.Handler`, `RegisterRoutes(mux *http.ServeMux)` (mounts `GET /healthz` and `GET /readyz`).
- Probes use single-flight coalescing and per-check in-flight guards (hung checks do not leak goroutines).

---

## 6. Transports

### HTTP(S) (`github.com/holligen/gmsf/transport/http`)
- **Config (`DefaultConfig()`):** `Addr`, `ReadHeaderTimeout`, `ReadTimeout`, `WriteTimeout`, `IdleTimeout`, `MaxHeaderBytes`, `TLS TLSConfig{Enabled, CertFile, KeyFile}`.
  - Zero timeouts inherit hardened defaults; pass `httptransport.DisableTimeout` (`-1`, or `"-1s"` in YAML) to disable a timeout (e.g., SSE/streaming).
- **Constructor:** `httptransport.New(cfg Config, opts ...Option) (*Server, error)`
  - Options: `WithName(string)`, `WithLogger(*slog.Logger)`, `WithHandler(http.Handler)`, `WithMiddleware(...middleware.Middleware)`, `WithTLSConfig(*tls.Config)`.
- **Methods (implements `Component`, `RuntimeErrorer`, `Reconfigurable[Config]`):**
  - `Mux() *http.ServeMux`, `Addr() string`, `Config() Config`, `Reconfigure(Config) error`, `ReconfigureTLS(TLSConfig) error`.

### gRPC (`github.com/holligen/gmsf/transport/grpc`)
- **Config (`DefaultConfig()`):** `Addr`, `EnableReflection bool`, `MaxRecvMsgSize int`, `MaxSendMsgSize int`, `TLS TLSConfig{Enabled, CertFile, KeyFile, ClientCAFile, RequireClientCert}`.
  - `EnableReflection: true` registers both `grpc.reflection.v1` and `v1alpha` via `reflection.Register`.
- **Constructor:** `grpctransport.New(cfg Config, opts ...Option) (*Server, error)`
  - Options: `WithName(string)`, `WithLogger(*slog.Logger)`, `WithHealth(*health.Registry)` (mounts `grpc.health.v1`, returning `codes.NotFound` for unknown service names), `WithReflection(bool)`, `WithTLSConfig(*tls.Config)`, `WithUnaryInterceptors(...)`, `WithStreamInterceptors(...)`, `WithDisableDefaultInterceptors()`, `WithServerOptions(...)`.
- **Methods (implements `Component`, `RuntimeErrorer`, `Reconfigurable[Config]`):**
  - `GRPCServer() *grpc.Server`, `Addr() string`, `Config() Config`, `Reconfigure(Config) error`, `ReconfigureTLS(TLSConfig) error`.
- **Interceptors:** `RequestIDUnaryInterceptor` / `RequestIDStreamInterceptor`, `LoggingUnaryInterceptor` / `LoggingStreamInterceptor`, `RecoveryUnaryInterceptor` / `RecoveryStreamInterceptor`, `RequestIDFromContext(ctx)`.

### Kafka (`github.com/holligen/gmsf/transport/kafka`, pure-Go `franz-go`)
- **Consumer:** `kafka.NewConsumer(cfg ConsumerConfig, handler HandlerFunc, opts ...ConsumerOption) (*Consumer, error)` (implements `Component`, `RuntimeErrorer`).
  - `ConsumerConfig` (`DefaultConsumerConfig()`): `Brokers`, `GroupID`, `Topics`, `ClientID`, `Concurrency`, `CommitPolicy` (`CommitAfterHandle`, `CommitAuto`), `FailurePolicy` (`FailureRetryPartition` default, `FailureStopConsumer`, `FailureSkipAndCommit`), `RetryBackoff`, `TLS`, `SASL`.
  - Options: `WithConsumerName(string)`, `WithConsumerLogger(*slog.Logger)`, `WithConsumerOnError(func(Message, error))`, `WithConsumerKgoOptions(...kgo.Opt)`.
- **Producer:** `kafka.NewProducer(cfg ProducerConfig, opts ...ProducerOption) (*Producer, error)` (implements `Component`).
  - `ProducerConfig` (`DefaultProducerConfig()`): `Brokers`, `ClientID`, `DefaultTopic`, `RequiredAcks`, `TLS`, `SASL`.
  - Methods: `Publish(ctx, Message) error`, `PublishAsync(ctx, Message, onComplete func(error)) error`, `Flush(ctx) error`.
  - Options: `WithProducerName(string)`, `WithProducerLogger(*slog.Logger)`, `WithProducerKgoOptions(...kgo.Opt)`.
- **Context helpers:** `WithRequestID(ctx, id)`, `RequestIDFromContext(ctx)`, `WithHeaders(ctx, ...Header)`, `HeadersFromContext(ctx)`.

---

## 7. Middleware (`middleware`) & Observability (`observability`)

- **HTTP Middleware (`github.com/holligen/gmsf/middleware`):**
  - `Chain(h, mws...)` — recommended outer-to-inner order: `RequestID("")`, `observability.HTTPMiddleware(...)`, `AccessLog(logger)`, `Recovery(logger)`, `MaxBodyBytes(n)` / `MaxBodyBytesFunc(fn)`, `Timeout(d)` / `TimeoutFunc(fn)`.
  - `RequestIDFromContext(ctx) string` (`DefaultRequestIDHeader = "X-Request-ID"`).
- **Observability (`github.com/holligen/gmsf/observability`):**
  - `NewMetrics(opts ...MetricsOption) *Metrics` (`WithNamespace(string)`, `WithDisableGoCollector()`).
  - Methods: `RegisterRoutes(mux)` (mounts `GET /metrics`), `Handler() http.Handler`, `Registry() *prometheus.Registry`, `RecordHTTP(...)`, `RecordGRPC(...)`, `RecordKafkaConsume(...)`, `RecordKafkaProduce(...)`.
  - Instrumentation: `HTTPMiddleware(m, tracer, prop)`, `GRPCUnaryInterceptor(m, tracer, prop)`, `GRPCStreamInterceptor(m, tracer, prop)`, `InstrumentKafkaConsume(ctx, topic, headers, m, tracer, prop, fn)`, `InjectTraceContext(ctx, prop, carrier)`, `SetMatchedRoute(ctx, pattern)`.
  - Narrow OTel-compatible interfaces: `Tracer` (`NoopTracer()`), `Span`, `Propagator` (`NoopPropagator()`), `TextMapCarrier` (`HeaderCarrier`, `MetadataCarrier`, `MapCarrier`).

---

## 8. Scheduler (`scheduler`) & Resilience (`resilience`)

- **Scheduler (`github.com/holligen/gmsf/scheduler`):** `scheduler.New(opts ...Option) *Scheduler` (implements `Component`).
  - Scheduler options: `WithName(string)`, `WithLogger(*slog.Logger)`, `WithLocation(*time.Location)`.
  - Registration: `Add(name, Schedule, JobFunc, ...JobOption)`, `AddEvery(name, d, fn, ...JobOption)`, `AddCron(name, expr, fn, ...JobOption)`, `AddJob(name, JobConfig, fn, ...JobOption) (*Job, error)`.
  - `JobConfig`: `Enabled *bool` (helper `scheduler.Bool(bool)`), `Schedule string` (`"10s"`, `"@every 10s"`, `"@hourly"`, or 5/6-field cron), `MaxJitter time.Duration`, `Timeout time.Duration`.
  - Hot-reload: `Job.Reconfigure(JobConfig) error`, `UpdateCron(name, expr)`, `UpdateEvery(name, d)`, `UpdateSchedule(name, sched)`, `CronTarget(name)`, `EveryTarget(name)`.
  - Job options: `WithMaxJitter(d)`, `WithTimeout(d)`, `WithOverlapPolicy(OverlapPolicy)` (`SkipIfRunning` default), `WithRunImmediately()`, `WithOnError(func(jobName string, err error))`.
- **Resilience (`github.com/holligen/gmsf/resilience`):**
  - **Retry:** `Do(ctx, cfg, fn, opts...) error`, `DoValue[T](ctx, cfg, fn, opts...) (T, error)`, `NewRetryer(cfg, opts...) (*Retryer, error)` (`Do`, `Reconfigure`, `Config`), `DoRetryerValue[T](ctx, r, fn)`, `Permanent(err)` (stops retries), `WithRetryIf(func(error) bool)`.
  - **Circuit Breaker:** `NewCircuitBreaker(cfg, opts...) (*CircuitBreaker, error)` → `Execute(ctx, fn) error`, `State() State`, `Reset()`, `Reconfigure(cfg) error`, `Config()`. Sentinel: `ErrCircuitOpen`. Options: `WithIsFailure(func(error) bool)`, `WithOnStateChange(func(from, to State))`.
  - **Rate Limiter:** `NewRateLimiter(cfg RateLimitConfig) (*RateLimiter, error)` → `Allow() bool`, `AllowN(int) bool`, `Wait(ctx) error`, `Reconfigure(cfg) error`, `Config()`. Sentinel: `ErrRateLimited`.

---

## 9. Native OS Service (`github.com/holligen/gmsf/osservice`)

Usually driven automatically by `app.App` via `-service=install|uninstall|start|stop|status|run`.
- `Config`: `Name`, `DisplayName`, `Description`, `Executable`, `WorkingDirectory`, `Arguments []string`, `User`, `WatchdogInterval time.Duration`, `WaitHint time.Duration`.
- Functions: `Run(ctx, cfg, fn)`, `RunConsole(ctx, fn)`, `IsInteractive() bool`, `ParseServiceFlag(args)`, `Dispatch(ctx, cfg, action, out)`, `Install`/`Uninstall`/`Start`/`Stop`/`Status`, `RenderSystemdUnit(cfg)`, `RenderLaunchdPlist(cfg)`, `ResolveExecutable(explicit)`.

---

## 10. In-Process Testing (`github.com/holligen/gmsf/testing`, package `gmsftest`)

Import path ends in `/testing` while package name is `gmsftest`, so it never collides with stdlib `"testing"`.

- **Lifecycle harness:**
  - `gmsftest.StartApp(tb, opts ...app.Option) *Harness` — starts app in-process with `WithDisableCLI()`, `TestLogger(tb)`, and automatic `tb.Cleanup` (fails test on uninspected exit/stop errors).
  - `gmsftest.TryStartApp(ctx, opts ...app.Option) (*Harness, error)` — returns startup/rollback errors directly; **caller must call `h.StopErr()`** if `h != nil`.
  - `Harness`: `App()`, `Ready()`, `Done()`, `StoppingObserved()`, `Stop()`, `StopErr() error`, `WaitDone(ctx) error`.
- **Fakes & network helpers:**
  - `NewFakeComponent(name, opts...)` (`WithOnStart`, `WithOnStop`, `WithOnHealthCheck`, `FailRuntime(err)`, `SetHealthError(err)`, `Started()`, `Stopped()`, `StartCount()`, `StopCount()`).
  - `NewFakeHealthChecker()` (`SetHealthy(bool)`, `SetError(error)`, `Calls() int`, `ErrFakeUnhealthy`).
  - `NewHTTPClient(tb, addrOrURL, opts...)` (`Get`, `GetJSON`, `PostJSON`, `Do`, `WithHTTPTLS`, `WithHTTPTimeout`).
  - `DialGRPC(tb, addr, opts...)`, `DialGRPCTLS(tb, addr, tlsCfg, opts...)`, `FreeAddr(tb)`, `FreePort(tb)`, `TestLogger(tb, WithLogLevel(...))`.

---

## 11. Canonical Wiring Pattern

```go
svc := gmsf.New(
    gmsf.WithName("orders-svc"),
    gmsf.WithStartup(func(ctx context.Context, b *gmsf.Builder) error {
        cfgMgr, err := config.Load(ctx, defaultCfg(), config.WithFile("config.yaml"), config.WithEnvPrefix("ORDERS"), config.WithWatch())
        if err != nil { return err }
        cfg := cfgMgr.Get()

        log, err := logging.New(cfg.Logging)
        if err != nil { return err }
        b.SetLogger(log.Slog())
        b.OnShutdown(func(context.Context) error { return log.Close() })

        healthReg := health.New()
        b.SetHealth(healthReg)
        metrics := observability.NewMetrics(observability.WithNamespace("orders"))

        httpSrv, err := httptransport.New(cfg.HTTP,
            httptransport.WithLogger(log.Slog()),
            httptransport.WithMiddleware(
                middleware.RequestID(""),
                observability.HTTPMiddleware(metrics, nil, nil),
                middleware.AccessLog(log.Slog()),
                middleware.Recovery(log.Slog()),
            ),
        )
        if err != nil { return err }
        healthReg.RegisterRoutes(httpSrv.Mux())
        metrics.RegisterRoutes(httpSrv.Mux())

        config.Bind(cfgMgr, "logging", func(c AppConfig) logging.Config { return c.Logging }, log)
        config.Bind(cfgMgr, "http", func(c AppConfig) httptransport.Config { return c.HTTP }, httpSrv)

        b.AddComponents(cfgMgr, httpSrv)
        return nil
    }),
)
if err := svc.Run(context.Background()); err != nil {
    os.Exit(1)
}
```
