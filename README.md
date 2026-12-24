# Go Microservice Framework

```text
                             ___  
                           /'___\ 
   __     ___ ___     ____/\ \__/ 
 /'_ `\ /' __` __`\  /',__\ \ ,__\
/\ \L\ \/\ \/\ \/\ \/\__, `\ \ \_/
\ \____ \ \_\ \_\ \_\/\____/\ \_\ 
 \/___L\ \/_/\/_/\/_/\/___/  \/_/ 
   /\____/                        
   \_/__/                         
```
**Build production-grade, cross-platform Go microservices. Shift focus towards mission critical business logic.**

`gmsf` (`github.com/holligen/gmsf`) combines a **deterministic service lifecycle kernel**, **native Windows / Linux / macOS daemon hosting**, and a **modular pure-Go toolkit** (HTTP/S, gRPC, Kafka, cron/interval schedulers, typed hot-reload config, structured `slog` logging, health probes, Prometheus/OTel hooks, resilience primitives, and an in-process test harness).

`Go 1.27+` · `100% Pure Go (Zero CGO)` · `Linux · Windows · macOS` · `stdlib context, net/http & log/slog`

**Notice:** This repo contains agentically developed code (Gemini Helium, Neon, and Carbon with Antigravity)

---

## Table of Contents

1. [Why `gmsf`?](#why-gmsf)
2. [60-Second Quickstart](#60-second-quickstart)
3. [The 10-Second Mental Model](#the-10-second-mental-model)
4. [Package Map](#package-map)
5. [Cookbook & Feature Guides](#cookbook--feature-guides)
   - [Configuration & Safe Hot-Reload](#1-configuration--safe-hot-reload)
   - [Structured Logging & Log Rotation](#2-structured-logging--log-rotation)
   - [Native OS-Service Hosting (systemd, Windows SCM, launchd)](#3-native-os-service-hosting-systemd-windows-scm-launchd)
   - [HTTP(S), Middleware, Health Probes & Live TLS Reload](#4-https-middleware-health-probes--live-tls-reload)
   - [gRPC Server](#5-grpc-server)
   - [Pure-Go Kafka Consumer & Producer](#6-pure-go-kafka-consumer--producer)
   - [Interval & Cron Background Scheduler](#7-interval--cron-background-scheduler)
   - [Observability (Prometheus & OpenTelemetry Hooks)](#8-observability-prometheus--opentelemetry-hooks)
   - [Resilience (Retry, Circuit Breaker & Rate Limiter)](#9-resilience-retry-circuit-breaker--rate-limiter)
   - [Writing Your Own Component](#10-writing-your-own-component)
   - [Fast In-Process Testing (`gmsftest`)](#11-fast-in-process-testing-gmsftest)
6. [Runnable Examples](#runnable-examples)
7. [Cross-Platform Builds & Verification](#cross-platform-builds--verification)

---

## Why `gmsf`?

- **Explicit, never magical:** Plain functional options (`gmsf.New(...)`) and small Go interfaces. No reflection DI containers, no hidden package globals, and no custom error wrappers—standard `context.Context`, `errors.Is`/`errors.As`, `net/http`, and `log/slog` everywhere.
- **Any workload mix in one binary:** Run HTTP(S), gRPC, Kafka consumers/producers, and scheduled background jobs together under a single coordinated startup and graceful drain.
- **One binary = Console app + Native OS Service:** Run interactively during local development (omitting `-service=...` auto-detects the session type; pass `-service=run` to force console mode), or manage the exact same compiled binary as a **Linux `systemd`** unit (with native `sd_notify`), **Windows Service (SCM)**, or **macOS `launchd`** daemon via `-service=install|uninstall|start|stop|status`.
- **100% Pure Go (`CGO_ENABLED=0`):** Every dependency—including Kafka (`twmb/franz-go`) and log rotation—is pure Go, so cross-compiling from any laptop or CI runner to Linux, Windows, and macOS works out of the box.

---

## 60-Second Quickstart

### 1. Install

```bash
go get github.com/holligen/gmsf
```

### 2. Create `main.go`

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/middleware"
	httptransport "github.com/holligen/gmsf/transport/http"
)

func main() {
	log, err := logging.New(logging.DefaultConfig())
	if err != nil {
		fmt.Fprintf(os.Stderr, "init logger: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = log.Close() }()

	healthReg := health.New()

	httpCfg := httptransport.DefaultConfig()
	httpCfg.Addr = ":8080"
	httpSrv, err := httptransport.New(
		httpCfg,
		httptransport.WithLogger(log.Slog()),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			middleware.AccessLog(log.Slog()),
			middleware.Recovery(log.Slog()),
		),
	)
	if err != nil {
		log.Slog().Error("init http server", "error", err)
		os.Exit(1)
	}

	healthReg.RegisterRoutes(httpSrv.Mux()) // mounts GET /healthz and GET /readyz
	httpSrv.Mux().HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"message":    "hello from gmsf",
			"request_id": middleware.RequestIDFromContext(r.Context()),
		})
	})

	svc := gmsf.New(
		gmsf.WithName("quickstart-svc"),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithHealth(healthReg),
		gmsf.WithShutdownTimeout(15*time.Second),
		gmsf.WithComponents(httpSrv),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited", "error", err)
		os.Exit(1)
	}
}
```

### 3. Run & Test

```bash
go run .
```

In another terminal:

```bash
$ curl -s localhost:8080/hello
{"message":"hello from gmsf","request_id":"9f1c4b2e8a0d47f1a3e2c5b8d9012f4a"}

$ curl -s localhost:8080/readyz
{"status":"ok"}
```

Press `Ctrl+C` to trigger graceful shutdown: `gmsf` marks `/readyz` unhealthy (`503`), drains any in-flight HTTP requests (add `gmsf.WithDrainDelay(2*time.Second)` in production so load balancers observe `503` before the listener closes), and exits cleanly.

---

## The 10-Second Mental Model

Once you understand **`Component` ordering**, you understand all of `gmsf`:

```mermaid
flowchart LR
    Start["1. Sequential Start (1 → N)"] --> Ready["2. Mark Ready (/readyz 200 & OS Notify)"]
    Ready --> Run["3. Serve & Monitor Runtime Errors"]
    Run --> Drain["4. Mark Stopping (/readyz 503 + DrainDelay)"]
    Drain --> Stop["5. Reverse-Order Stop (N → 1)"]
```

1. **Sequential Startup (`1 → N`):** Components start one by one in registration order (`gmsf.WithComponents(a, b, c)`). Synchronous setup (like `net.Listen`) completes before `Start` returns.
2. **Automatic Rollback:** If component `c` fails during `Start`, `gmsf` automatically stops `b` then `a` in reverse order before returning the joined error.
3. **Unified Readiness:** Once all components start, `health.Registry` flips `/readyz` (and gRPC `grpc.health.v1`) to ready, and the OS host is notified (`systemd` `READY=1`, Windows SCM `Running`).
4. **Crash Protection:** If any background workload emits a fatal error via `RuntimeErrorer`, `gmsf` initiates a controlled shutdown across all peer components instead of leaving a half-dead process.
5. **Graceful Drain & Reverse Shutdown (`N → 1`):** On `SIGINT`/`SIGTERM` or OS service stop, readiness flips to `503` immediately, an optional `WithDrainDelay` lets load balancers stop routing new traffic, and components shut down in **reverse order** (`c` → `b` → `a`) within `WithShutdownTimeout`.

> [!TIP]
> **Order components from dependencies to consumers.** For example, register `gmsf.WithComponents(cfgMgr, kafkaProducer, kafkaConsumer, httpSrv)`. On shutdown, `httpSrv` and `kafkaConsumer` finish draining in-flight work *before* `kafkaProducer` flushes and closes. Even if an outer component stalls for the full `WithShutdownTimeout`, `gmsf` guarantees downstream components and `WithShutdown` hooks a minimum per-step flush floor (`gmsf.WithShutdownStepTimeout`, default `2s`)—and you can customize any individual component's floor with `gmsf.WithComponentStopTimeout(kafkaProducer, 5*time.Second)`.

---

## Package Map

Use the whole framework or pick only the packages you need—foundation packages have zero coupling to transports or the `app` kernel.

| Package | Import Path | What It Solves |
| :--- | :--- | :--- |
| **`gmsf`** | `github.com/holligen/gmsf` | Top-level convenience aliases (`gmsf.New`, `Component`, `With...`) |
| **`app`** | `github.com/holligen/gmsf/app` | Lifecycle kernel, startup rollback, runtime supervision, graceful drain |
| **`config`** | `github.com/holligen/gmsf/config` | Generic `Manager[T]` for YAML/JSON + env overrides + atomic hot-reload |
| **`logging`** | `github.com/holligen/gmsf/logging` | `log/slog` builder, live `LevelVar`, console/file outputs & pure-Go rotation |
| **`osservice`** | `github.com/holligen/gmsf/osservice` | Native Windows SCM, Linux `systemd` (`sd_notify`), macOS `launchd` + `-service` CLI |
| **`health`** | `github.com/holligen/gmsf/health` | `/healthz` (liveness) & `/readyz` (readiness) registry synced with `App` |
| **`middleware`** | `github.com/holligen/gmsf/middleware` | HTTP request ID, structured `slog` access log, timeout, panic recovery |
| **`transport/http`** | `github.com/holligen/gmsf/transport/http` | Hardened `net/http` server, `ServeMux` or custom handler, TLS cert hot-reload |
| **`transport/grpc`** | `github.com/holligen/gmsf/transport/grpc` | gRPC server, unary/stream interceptors, TLS/mTLS hot-reload, `grpc.health.v1`, reflection |
| **`transport/kafka`** | `github.com/holligen/gmsf/transport/kafka` | Pure-Go (`twmb/franz-go`) consumer group & producer with header propagation |
| **`scheduler`** | `github.com/holligen/gmsf/scheduler` | Interval & 5/6-field cron job runner with overlap policies, jitter & drain |
| **`observability`** | `github.com/holligen/gmsf/observability` | Prometheus `/metrics` + zero-overhead pluggable OpenTelemetry hooks |
| **`resilience`** | `github.com/holligen/gmsf/resilience` | Pure-Go retry (backoff + jitter), circuit breaker, and token-bucket rate limiter |
| **`testing`** | `github.com/holligen/gmsf/testing` | `package gmsftest`: in-process `StartApp`, ephemeral ports, HTTP/gRPC test clients, fakes |

---

## Cookbook & Feature Guides

### 1. Configuration & Safe Hot-Reload

`config.Manager[T]` loads strongly typed Go structs with predictable precedence (**Defaults → YAML/JSON File → Environment Variables**) and lock-free `atomic.Pointer` reads via `cfgMgr.Get()`.

```go
type AppConfig struct {
	ServiceName string               `yaml:"service_name" env:"SERVICE_NAME"`
	HTTP        httptransport.Config `yaml:"http"         env:"HTTP"`
	Log         logging.Config       `yaml:"log"          env:"LOG"`
}

// Optional: implement Validate() error for fail-fast startup & reload protection.
func (c AppConfig) Validate() error {
	if c.ServiceName == "" {
		return errors.New("service_name is required")
	}
	return c.Log.Validate()
}

cfgMgr, err := config.Load(
	ctx,
	defaultCfg,
	config.WithFile("config.yaml"),
	config.WithEnvPrefix("ORDERS"), // e.g. ORDERS_HTTP_ADDR=":9000", ORDERS_LOG_LEVEL="debug"
	config.WithStrictDecoding(),    // optional: fail fast on unknown/misspelled YAML or JSON keys
	config.WithWatch(),             // watch file (handles editor atomic saves & K8s ConfigMap swaps)
)
```

Register `cfgMgr` in `gmsf.WithComponents(cfgMgr, ...)` so the file watcher starts and stops cleanly with your service.

> [!NOTE]
> **Last-known-good safety:** If someone saves malformed YAML or fails `Validate()` while the service is running, `config.Manager` logs the error and **keeps serving the last valid configuration snapshot** without crashing active traffic.

---

### 2. Structured Logging & Log Rotation

`logging` builds on standard library `log/slog` with independent console and file controls, pure-Go log rotation, and **full live reconfiguration across every parameter** (`level`, `add_source`, console/file outputs, `text`/`json` formats, file paths, and rotation thresholds)—propagating automatically to `log.Slog()` and all `.With(...)` child loggers.

```yaml
log:
  level: info            # debug | info | warn | error (all fields below hot-reload live!)
  add_source: false
  console:
    enabled: true
    format: text         # text | json
  file:
    enabled: true
    path: ./logs/orders.log
    format: json
    rotation:
      enabled: true      # set false to append to a single file without rotating
      max_size_mb: 25
      max_age_days: 14
      max_backups: 5
      compress: true
```

Bind `log` (and any other `Reconfigurable[S]` subsystem or user component) declaratively with `config.Bind`—no manual `OnChange` diffing required:

```go
cfgMgr.SetLogger(log.Slog())
config.Bind(cfgMgr, "log", func(c AppConfig) logging.Config { return c.Log }, log)
config.Bind(cfgMgr, "http", func(c AppConfig) httptransport.Config { return c.HTTP }, httpSrv)
config.Bind(cfgMgr, "rate_limit", func(c AppConfig) resilience.RateLimitConfig { return c.RateLimit }, limiter)
config.WarnImmutable(cfgMgr, "service_name", func(c AppConfig) string { return c.ServiceName })
```

Need a decoupled read-only live view of a sub-config slice (for example, feeding `middleware.TimeoutFunc` or `MaxBodyBytesFunc`)? Project a `*config.Section[S]` via `config.NewSection(cfgMgr, extract)`.

---

### 3. Native OS-Service Hosting (systemd, Windows SCM, launchd)

Every `gmsf` binary speaks its host operating system's native service protocol automatically—no wrapper scripts or third-party daemon managers required.

| Platform | Runtime Protocol | `-service=install` Target |
| :--- | :--- | :--- |
| **Linux** | `SIGINT`/`SIGTERM` + `sd_notify` (`READY=1`, `STOPPING=1`, `WATCHDOG=1`) | `/etc/systemd/system/<name>.service` (`systemctl`) |
| **Windows** | Native Service Control Manager (`golang.org/x/sys/windows/svc`) | Windows SCM Registry (`svc/mgr`) |
| **macOS** | `launchd` foreground daemon lifecycle | `LaunchDaemons` / `LaunchAgents` `.plist` (`launchctl`) |

#### Built-in CLI Commands

```bash
# Auto-detect host mode (default: runs interactively in a terminal, or integrates
# with Windows SCM / systemd sd_notify when launched by the OS service manager)
./orders-svc -config=/etc/orders/config.yaml

# Force foreground console mode (always uses SIGINT/SIGTERM and bypasses
# Windows SCM, systemd sd_notify, and launchd host integration)
./orders-svc -config=/etc/orders/config.yaml -service=run

# Install as a native OS daemon (persists your -config flag into the service definition!)
sudo ./orders-svc -config=/etc/orders/config.yaml -service=install

# Control and inspect the installed daemon
sudo ./orders-svc -service=start
sudo ./orders-svc -service=status
sudo ./orders-svc -service=stop
sudo ./orders-svc -service=uninstall
```

> [!NOTE]
> **No `-service` flag vs. `-service=run`:** Running without `-service` lets `gmsf` auto-detect its host environment (connecting to Windows SCM when non-interactive, or sending `sd_notify` heartbeats when `$NOTIFY_SOCKET` is set). Passing `-service=run` explicitly forces plain foreground console execution (`SIGINT`/`SIGTERM` only), which is useful in containers, CI pipelines, debuggers, or scripts that may inherit OS-service environment variables.

> [!TIP]
> **Deferred setup with `gmsf.WithStartup` & `gmsf.WithShutdown` (recommended):** Keep `main()` focused on service assembly—no manual `osservice.ParseServiceFlag` needed! `svc.Run()` handles `-service=install|uninstall|start|stop|status` first (without loading config or opening ports), and only invokes `WithStartup` when the service actually runs—passing your app flags via `b.Args()` with `-service` already stripped:
> ```go
> svc := gmsf.New(
> 	gmsf.WithName("orders-svc"),
> 	gmsf.WithStartup(func(ctx context.Context, b *gmsf.Builder) error {
> 		fs := flag.NewFlagSet("orders-svc", flag.ContinueOnError)
> 		cfgPath := fs.String("config", "config.yaml", "path to config file")
> 		if err := fs.Parse(b.Args()); err != nil {
> 			return err
> 		}
> 		cfgMgr, err := config.Load(ctx, defaultCfg, config.WithFile(*cfgPath), config.WithWatch())
> 		if err != nil {
> 			return err
> 		}
> 		log, err := logging.New(cfgMgr.Get().Log)
> 		if err != nil {
> 			return err
> 		}
> 		cfgMgr.SetLogger(log.Slog())
> 		config.Bind(cfgMgr, "log", func(c AppConfig) logging.Config { return c.Log }, log)
> 		b.SetLogger(log.Slog())
> 		b.OnShutdown(func(context.Context) error { return log.Close() })
> 		b.AddComponents(cfgMgr, httpSrv)
> 		return nil
> 	}),
> )
> ```

---

### 4. HTTP(S), Middleware, Health Probes & Live TLS Reload

`transport/http` wraps `net/http` with hardened timeouts, standard Go 1.22+ method/wildcard routing (`"POST /api/orders"`, `"GET /api/orders/{id}"`), or any custom `http.Handler` (Chi, Echo, generated OpenAPI routers) via `httptransport.WithHandler(...)`.

```go
healthReg := health.New()
healthReg.AddReadinessCheck("postgres", db.PingContext)

httpCfg := httptransport.DefaultConfig()
httpCfg.Addr = ":8443"
httpCfg.TLS = httptransport.TLSConfig{
	Enabled:  true,
	CertFile: "/etc/certs/tls.crt", // automatically hot-reloaded on renewal!
	KeyFile:  "/etc/certs/tls.key",
}

httpSrv, err := httptransport.New(
	httpCfg,
	httptransport.WithLogger(log.Slog()),
	httptransport.WithMiddleware(
		middleware.RequestID(""),          // reads or generates X-Request-ID
		middleware.AccessLog(log.Slog()),  // structured slog request summary
		middleware.Timeout(10*time.Second),
		middleware.Recovery(log.Slog()),   // converts panics into 500 + structured stack log
	),
)

healthReg.RegisterRoutes(httpSrv.Mux()) // GET /healthz (liveness) & GET /readyz (readiness)
```

> [!TIP]
> **Long-lived SSE or streaming routes:** Zero timeout fields inherit hardened defaults (`15s` read / `30s` write). To disable an individual connection-wide timeout for streaming endpoints while relying on `ReadHeaderTimeout` and per-route `middleware.Timeout`, set a negative duration (`httpCfg.WriteTimeout = httptransport.DisableTimeout` or `write_timeout: -1s` in YAML).

---

### 5. gRPC Server

`transport/grpc` provides built-in request-ID, structured logging, and panic-recovery interceptors for **both unary and streaming RPCs**, live TLS/mTLS certificate hot-reload, optional server reflection, and automatic `grpc.health.v1` synchronization with `health.Registry`.

```go
grpcCfg := grpctransport.DefaultConfig()
grpcCfg.Addr = ":9090"

grpcSrv, err := grpctransport.New(
	grpcCfg,
	grpctransport.WithLogger(log.Slog()),
	grpctransport.WithHealth(healthReg), // serves grpc.health.v1 synced with App readiness
	grpctransport.WithReflection(true),
)

// Register your generated protobuf services before svc.Run(ctx):
pb.RegisterOrdersServiceServer(grpcSrv.GRPCServer(), ordersImpl)
```

---

### 6. Pure-Go Kafka Consumer & Producer

`transport/kafka` wraps pure-Go `twmb/franz-go` (zero `librdkafka` / zero CGO) with bounded worker concurrency, configurable offset commit policies, TLS + SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), and automatic request-ID/header propagation.

```go
prodCfg := kafkatransport.DefaultProducerConfig()
prodCfg.Brokers = []string{"localhost:9092"}
prodCfg.DefaultTopic = "orders.processed"

producer, err := kafkatransport.NewProducer(prodCfg, kafkatransport.WithProducerLogger(log.Slog()))

consCfg := kafkatransport.DefaultConsumerConfig()
consCfg.Brokers = []string{"localhost:9092"}
consCfg.GroupID = "orders-processor"
consCfg.Topics = []string{"orders.incoming"}
consCfg.Concurrency = 8
// Optional FailurePolicy (default FailureRetryPartition pauses/seeks & retries after RetryBackoff;
// also supports FailureStopConsumer and FailureSkipAndCommit).

consumer, err := kafkatransport.NewConsumer(
	consCfg,
	func(ctx context.Context, msg kafkatransport.Message) error {
		// Context headers & request_id propagate automatically into downstream Publish calls!
		return producer.Publish(ctx, kafkatransport.Message{
			Key:   msg.Key,
			Value: transform(msg.Value),
		})
	},
	kafkatransport.WithConsumerLogger(log.Slog()),
)

// Register producer BEFORE consumer so consumer drains first and producer flushes last.
svc := gmsf.New(gmsf.WithComponents(producer, consumer))
```

---

### 7. Interval & Cron Background Scheduler

`scheduler` runs periodic tickers and cron jobs (standard 5-field cron, 6-field cron with seconds, and descriptors like `@hourly`, `@daily`, `@every 30s`) with panic recovery, jitter, per-job timeouts, overlap control (`SkipIfRunning` by default or `AllowConcurrent`), and graceful in-flight job drain on shutdown.

```go
sched := scheduler.New(scheduler.WithLogger(log.Slog()))

outboxJob, _ := sched.AddJob(
	"outbox-flush",
	scheduler.JobConfig{
		Schedule:  "5s",
		MaxJitter: 250 * time.Millisecond,
		Timeout:   4 * time.Second,
	},
	flushOutbox,
	scheduler.WithRunImmediately(),
)
// Bind outboxJob directly to config.Bind(cfgMgr, "outbox_job", ..., outboxJob) for live schedule/pause hot-reload!

_ = sched.AddCron(
	"nightly-compaction",
	"0 0 2 * * *", // 02:00:00 daily (6-field cron with seconds)
	compactSnapshots,
	scheduler.WithOverlapPolicy(scheduler.SkipIfRunning),
)
```

---

### 8. Observability (Prometheus & OpenTelemetry Hooks)

`observability` exposes Prometheus metrics (`/metrics`) for Go runtime stats, HTTP requests, gRPC RPCs, and Kafka consumers/producers, alongside zero-overhead pluggable `Tracer` and `Propagator` interfaces (`NoopTracer()` by default—bring the OpenTelemetry SDK only when you want distributed tracing).

```go
metrics := observability.NewMetrics(observability.WithNamespace("orders"))
tracer := observability.NoopTracer()     // or plug in your OTel Tracer adapter
prop := observability.NoopPropagator()   // or plug in W3C TraceContext propagator

// Pass observability options into your HTTP and gRPC servers:
httpSrv, err := httptransport.New(
	httpCfg,
	httptransport.WithMiddleware(observability.HTTPMiddleware(metrics, tracer, prop)),
)
grpcSrv, err := grpctransport.New(
	grpcCfg,
	grpctransport.WithUnaryInterceptors(observability.GRPCUnaryInterceptor(metrics, tracer, prop)),
	grpctransport.WithStreamInterceptors(observability.GRPCStreamInterceptor(metrics, tracer, prop)),
)

// Mount GET /metrics on a dedicated internal admin server (recommended in production) or your HTTP mux:
metrics.RegisterRoutes(httpSrv.Mux())
```

> [!IMPORTANT]
> **Production exposure:** Default HTTP (`":8080"`) and gRPC (`":9090"`) configs bind all interfaces for container compatibility. In production, serve `/metrics` on an internal-only admin listener (or behind auth/network policy) and disable gRPC server reflection (`enable_reflection: false`) on public-facing ports.

---

### 9. Resilience (Retry, Circuit Breaker & Rate Limiter)

`resilience` provides pure-Go, zero-dependency primitives that compose cleanly around unreliable downstream calls or inbound endpoints:

```go
limiter, _ := resilience.NewRateLimiter(resilience.RateLimitConfig{RPS: 50, Burst: 100})
breaker, _ := resilience.NewCircuitBreaker(resilience.DefaultBreakerConfig())
retryer, _ := resilience.NewRetryer(resilience.DefaultRetryConfig())

if !limiter.Allow() {
	return resilience.ErrRateLimited
}

err := breaker.Execute(ctx, func(ctx context.Context) error {
	return retryer.Do(ctx, func(ctx context.Context) error {
		err := chargeCard(ctx, req)
		if isValidationErr(err) {
			return resilience.Permanent(err) // abort retries immediately on 4xx errors
		}
		return err
	})
})
```

Need a typed return value from a retry loop? Use generic `resilience.DoValue[T](ctx, retryCfg, fn)`.

---

### 10. Writing Your Own Component

Wrapping any database pool, cache client, or custom worker takes just three methods (`Name`, `Start`, `Stop`). Implement `HealthChecker` or `RuntimeErrorer` only if needed:

```go
type PostgresComponent struct {
	db *sql.DB
}

func (p *PostgresComponent) Name() string { return "postgres" }

func (p *PostgresComponent) Start(ctx context.Context) error {
	return p.db.PingContext(ctx)
}

func (p *PostgresComponent) Stop(_ context.Context) error {
	return p.db.Close()
}

// Optional: automatically registered in /readyz and grpc.health.v1 when gmsf.WithHealth is set!
func (p *PostgresComponent) CheckHealth(ctx context.Context) error {
	return p.db.PingContext(ctx)
}
```

---

### 11. Fast In-Process Testing (`gmsftest`)

The `github.com/holligen/gmsf/testing` package declares `package gmsftest`, so importing it alongside Go's standard `"testing"` package never causes a name collision.

- **`gmsftest.StartApp(t, opts...)`** disables `-service` CLI parsing and OS signal hooks, routes logs to `t.Log` (silent unless a test fails or `-v` is passed), waits until every component reaches `Ready`, and registers `t.Cleanup` for automatic graceful shutdown.
- **Zero port collisions:** Bind servers to `"127.0.0.1:0"` and pass `httpSrv.Addr()` / `grpcSrv.Addr()` straight into `gmsftest.NewHTTPClient` and `gmsftest.DialGRPC`.

```go
package orders_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/testing"
	httptransport "github.com/holligen/gmsf/transport/http"
)

func TestOrdersService(t *testing.T) {
	t.Parallel()

	healthReg := health.New()
	dbCheck := gmsftest.NewFakeHealthChecker()
	healthReg.AddChecker("db", dbCheck)

	cfg := httptransport.DefaultConfig()
	cfg.Addr = "127.0.0.1:0" // ephemeral loopback port
	httpSrv, err := httptransport.New(cfg, httptransport.WithLogger(gmsftest.TestLogger(t)))
	if err != nil {
		t.Fatal(err)
	}
	healthReg.RegisterRoutes(httpSrv.Mux())

	gmsftest.StartApp(t,
		gmsf.WithHealth(healthReg),
		gmsf.WithComponents(httpSrv),
	)

	client := gmsftest.NewHTTPClient(t, httpSrv.Addr())

	var report health.Report
	resp := client.GetJSON(context.Background(), "/readyz", &report)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	// Simulate a downstream outage and assert readiness flips to 503:
	dbCheck.SetHealthy(false)
	if client.GetJSON(context.Background(), "/readyz", &report).StatusCode != http.StatusServiceUnavailable {
		t.Fatal("expected 503 when db is unhealthy")
	}
}
```

Need to test startup rollback or fatal runtime errors? Use `gmsftest.TryStartApp(ctx, ...)` and `gmsftest.NewFakeComponent("worker")` (`worker.FailRuntime(err)` + `harness.WaitDone(ctx)`).

---

## Runnable Examples

Every feature has a self-contained runnable example under [`examples/`](./examples), culminating in a complete multi-workload reference microservice:

| Example | Highlights | Run Command |
| :--- | :--- | :--- |
| **[`examples/full-microservice`](./examples/full-microservice)** | **Complete reference service:** YAML hot-reload, dynamic `slog`, HTTP REST API, gRPC + reflection, shared `/healthz` & `/readyz`, Prometheus `/metrics`, scheduler, rate limiter + circuit breaker + retry, `-service` CLI, and `main_test.go` (`gmsftest`) | `go run ./examples/full-microservice` |
| [`examples/config-logging`](./examples/config-logging) | Typed YAML config, env overrides, file watch hot-reload, dynamic `slog` levels & rotation | `go run ./examples/config-logging` |
| [`examples/os-service`](./examples/os-service) | Cross-platform `-service=install\|uninstall\|start\|stop\|status\|run` daemon hosting with `gmsf.WithStartup` | `go run ./examples/os-service` |
| [`examples/http-server`](./examples/http-server) | Hardened HTTP server, middleware chain, `/healthz` & `/readyz` probes | `go run ./examples/http-server` |
| [`examples/grpc-server`](./examples/grpc-server) | Concurrent HTTP + gRPC servers sharing one `health.Registry` + gRPC reflection | `go run ./examples/grpc-server` |
| [`examples/kafka`](./examples/kafka) | Pure-Go Kafka consumer group + producer forwarding with context headers | `go run ./examples/kafka` |
| [`examples/scheduler`](./examples/scheduler) | Interval tickers, 6-field cron jobs, jitter, overlap control, graceful drain | `go run ./examples/scheduler` |
| [`examples/observability`](./examples/observability) | Prometheus `/metrics` endpoint and pluggable OpenTelemetry HTTP middleware hooks | `go run ./examples/observability` |
| [`examples/resilience`](./examples/resilience) | Token-bucket rate limiter, circuit breaker, and retry with exponential backoff | `go run ./examples/resilience` |

---

## Cross-Platform Builds & Verification

Because `gmsf` uses zero CGO dependencies, cross-compiling static service binaries for any target OS takes a single `go build`:

```bash
# Linux (systemd + sd_notify)
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/orders-svc ./examples/full-microservice

# Windows (native Windows Service Control Manager .exe)
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o bin/orders-svc.exe ./examples/full-microservice

# macOS Apple Silicon (launchd)
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -o bin/orders-svc ./examples/full-microservice
```

### Run the Full Verification Suite

```bash
gofmt -l . && \
go vet ./... && \
go test -race -count=1 ./... && \
CGO_ENABLED=0 GOOS=linux go build ./... && \
CGO_ENABLED=0 GOOS=windows go build ./... && \
CGO_ENABLED=0 GOOS=darwin go build ./...
```
