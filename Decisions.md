# Decisions.md — Architecture Decision Records (ADRs)

> **Token-Efficiency Rule:** Always scan the **ADR Index** below first. Only read the full body of an ADR when your task directly touches its area.

---

## ADR Index

| ID | Title | Status | Area | Date |
| :--- | :--- | :--- | :--- | :--- |
| [ADR-0001](#adr-0001-tiered-agent-context-architecture) | Tiered Agent Context Architecture | `ACCEPTED` | Workflow / Docs | 2026-12-21 |
| [ADR-0002](#adr-0002-go-module-structure-go-version--error-model) | Go Module Structure, Go Version & Error Model | `ACCEPTED` | Core / Repo | 2026-12-21 |
| [ADR-0003](#adr-0003-explicit-functional-options--multi-workload-kernel) | Explicit Functional Options & Multi-Workload Kernel | `ACCEPTED` | Core / Kernel | 2026-12-21 |
| [ADR-0004](#adr-0004-transports-http-grpc-kafka--scheduler) | Transports (HTTP, gRPC, Kafka) & Scheduler | `ACCEPTED` | Transport | 2026-12-21 |
| [ADR-0005](#adr-0005-logging-health-metrics--tracing-stack) | Logging, Health, Metrics & Tracing Stack | `ACCEPTED` | Observability | 2026-12-21 |
| [ADR-0006](#adr-0006-native-cross-platform-os-service-layer--single-binary-cli) | Native Cross-Platform OS-Service Layer & Single-Binary CLI | `ACCEPTED` | OS-Service | 2026-12-21 |
| [ADR-0007](#adr-0007-custom-yaml-first-config-library-with-hot-reload) | Custom YAML-First Config Library with Hot-Reload | `ACCEPTED` | Config | 2026-12-21 |
| [ADR-0008](#adr-0008-consumer-defined-reconfigurables-binding--full-subsystem-hot-reload) | Consumer-Defined `Reconfigurable[S]` Binding & Full Subsystem Hot-Reload | `ACCEPTED` | Config / All | 2026-12-23 |
| [ADR-0009](#adr-0009-hardened-failure-policies-shutdown-step-floors-strict-config--timeout-opt-out) | Hardened Failure Policies, Shutdown Step Floors, Strict Config & Timeout Opt-Out | `ACCEPTED` | All / Hardening | 2026-12-23 |

---

## ADR Template

```markdown
## ADR-XXXX: <Short Decision Title>
- **Status:** PROPOSED | ACCEPTED | SUPERSEDED | DEPRECATED
- **Date:** YYYY-MM-DD
- **Area:** <Subsystem>
- **Context:** What problem or constraint forces a decision?
- **Decision:** What was chosen?
- **Alternatives Considered:** Brief list of rejected options and why.
- **Consequences:** Positive/negative trade-offs and follow-up actions.
```

---

## ADR-0001: Tiered Agent Context Architecture
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** Workflow / Docs
- **Context:** Large monolithic context files waste tokens on every agent turn and drift out of sync quickly.
- **Decision:** Split project knowledge into 6 single-responsibility markdown files (`AGENTS.md`, `Handoff.md`, `Roadmap.md`, `Architecture.md`, `Design.md`, `Decisions.md`) plus `.agents/rules/` and `.agents/skills/` with a 3-tier progressive loading protocol.
- **Alternatives Considered:** Single giant `AGENTS.md`; no structured handoff file.
- **Consequences:** Minimal cold-start token usage; requires brief end-of-session upkeep of `Handoff.md` and `.agents/`.

---

## ADR-0002: Go Module Structure, Go Version & Error Model
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** Core / Repo
- **Context:** Need a clear module path, Go version target, dependency layout, and error-handling convention for `gmsf`.
- **Decision:** Use a **single root `go.mod`** permanently at `github.com/holligen/gmsf` (batteries-included SDK), targeting **`go 1.27`** (matching local `go1.27.4`), and use **standard Go errors only** (no custom canonical error package).
- **Alternatives Considered:** Multi-module repo (more versioning/release friction); custom canonical error taxonomy (extra coupling for users).
- **Consequences:** Simple `go get github.com/holligen/gmsf` UX and idiomatic Go error handling. All optional transport libraries must be pure Go (zero CGO) so cross-platform builds remain effortless.

---

## ADR-0003: Explicit Functional Options & Multi-Workload Kernel
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** Core / Kernel
- **Context:** Need a predictable way for users to compose microservices that may expose multiple protocols or background workers.
- **Decision:** Use explicit Go wiring with functional options (`gmsf.New(...)` aliasing `app.New(...)`) and narrow interfaces (`Component`) supporting **multi-workload** processes (any mix of HTTP, gRPC, Kafka, and interval/cron jobs under one lifecycle).
- **Alternatives Considered:** Reflection DI (`uber-go/fx`), codegen DI (`google/wire`), config-only declarative wiring, single-workload-per-binary.
- **Consequences:** Zero reflection magic, compile-time type safety, easy testing, and unified graceful shutdown across all workloads.

---

## ADR-0004: Transports (HTTP, gRPC, Kafka) & Scheduler
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** Transport
- **Context:** Need concrete library and feature choices for the guaranteed v1 transports and time-interval architecture across Windows, Linux, and macOS.
- **Decision:**
  - **HTTP(S):** Stdlib `net/http` (`http.ServeMux`) with pluggable `http.Handler` + TLS cert/key hot-reload.
  - **gRPC:** Standard `google.golang.org/grpc` with unified interceptor chain, TLS/mTLS, `grpc.health.v1`, and optional reflection.
  - **Kafka:** Pure-Go `twmb/franz-go` (zero CGO), consumer-first with producer abstraction alongside it.
  - **Scheduler:** Both fixed-interval tickers and cron schedules with configurable overlap policy (`skip`/`allow`), optional immediate-first-run, jitter, and graceful drain.
- **Alternatives Considered:** `chi`/`echo` as hard HTTP dependency; `confluent-kafka-go` (CGO breaks easy Windows/cross builds); ConnectRPC; fixed-interval-only scheduler.
- **Consequences:** Pure-Go cross-compilation everywhere; users can still plug in any `http.Handler` router.

---

## ADR-0005: Logging, Health, Metrics & Tracing Stack
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** Observability
- **Context:** Services need production-grade logging and observability without forcing heavy vendor lock-in or monolithic delivery.
- **Decision:** Build logging on stdlib `log/slog` with dynamic level (`slog.LevelVar`) linked to config hot-reload and fine-grained output controls (console, file, toggleable rotation). Implement `/healthz` & `/readyz`, Prometheus `/metrics`, and pluggable OpenTelemetry tracing/metrics hooks (no-op by default) as independent vertical slices.
- **Alternatives Considered:** `zap` or `zerolog` as logging core; bundling all observability into Slice 1.
- **Consequences:** Zero-dependency stdlib logging interface (`*slog.Logger`) with rich operational controls and incremental delivery.

---

## ADR-0006: Native Cross-Platform OS-Service Layer & Single-Binary CLI
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** OS-Service
- **Context:** `gmsf` promises first-class Windows, Linux, and macOS OS-service integration where the exact same compiled binary acts as both the installed service and its own installer/controller.
- **Decision:** Build a **custom native OS-service abstraction** (`osservice/`) with zero third-party service wrappers: Windows SCM (`golang.org/x/sys/windows/svc`), Linux `systemd` (`sd_notify`/watchdog + unit generation), and macOS `launchd` (`.plist` generation). Integrate `-service=install|uninstall|start|stop|status` directly into `app.Run()` (with an opt-out option for tests).
- **Alternatives Considered:** Wrapping `kardianos/service`; runtime-only daemon integration; Cobra subcommand CLI.
- **Consequences:** Complete control over platform behaviors and zero external wrapper limitations; requires thorough build-tag isolation and platform-specific tests.

---

## ADR-0007: Custom YAML-First Config Library with Hot-Reload
- **Status:** `ACCEPTED`
- **Date:** 2026-12-21
- **Area:** Config
- **Context:** Microservices need typed config loading from files + env vars, and runtime hot-reloading (especially for dynamic log levels) without Viper's quirks.
- **Decision:** Build a lightweight custom `config/` package preferring **YAML** (with JSON support), env-var overrides, fail-fast struct validation, and safe file hot-reloading with subscriber callbacks (retaining last-known-good config on reload error).
- **Alternatives Considered:** `viper`, `koanf`, JSON-only stdlib loader.
- **Consequences:** Predictable behavior, minimal dependencies (`gopkg.in/yaml.v3` + file watcher), and seamless integration with `logging` (`slog.LevelVar`).

---

## ADR-0008: Consumer-Defined `Reconfigurable[S]` Binding & Full Subsystem Hot-Reload
- **Status:** `ACCEPTED`
- **Date:** 2026-12-23
- **Area:** Config / Logging / Resilience / Scheduler / Transport
- **Context:** Raw `Manager[T].OnChange` callbacks required repetitive per-field diffing, error logging, and restart-warning scaffolding in user services, while `logging.Logger` only hot-reloaded `Level` (not `AddSource`, outputs, formats, or rotation) and other subsystems mixed callbacks into config structs or lacked a uniform reload contract.
- **Decision:**
  - Make `config.Load(ctx, defaults, opts...)` infer `T` with non-generic `Option`s, and introduce `config.Reconfigurable[S]` (`Reconfigure(cfg S) error`), `config.RestartRequired` (`RestartRequiredFields() []string`), `config.Section[S]`, `config.Bind`, and `config.WarnImmutable`.
  - Keep all subsystem `Config` structs pure comparable data (moving behavioral callbacks to functional `Option`s) and implement atomic, last-known-good `Reconfigure(Config) error` across `*logging.Logger` (via a generation-cached `swappableHandler` propagating to existing `Slog()` and `.With(...)` child loggers), `*resilience.RateLimiter`, `*resilience.CircuitBreaker`, `*resilience.Retryer`, `*scheduler.Job`, `*httptransport.Server`, and `*grpctransport.Server`.
- **Alternatives Considered:** Reflection-based struct-field auto-discovery; coupling foundation packages to `config`; recreating `*slog.Logger` instances on reload.
- **Consequences:** Zero cross-package import coupling (satisfied via Go structural typing), compile-time type safety, one-line declarative hot-reload wiring per subsystem, and seamless propagation to pre-existing derived child loggers.

---

## ADR-0009: Hardened Failure Policies, Shutdown Step Floors, Strict Config & Timeout Opt-Out
- **Status:** `ACCEPTED`
- **Date:** 2026-12-23
- **Area:** App / Config / Transports / Resilience / OS-Service
- **Context:** Full-codebase security and reliability audit surfaced 4 API/policy trade-offs: (1) Kafka `CommitAfterHandle` partition recovery after handler failures, (2) opting out of hardened HTTP timeouts for SSE/streaming while keeping pure value `Config` structs, (3) preventing one hung component from starving downstream shutdown flushes, and (4) catching misspelled YAML/JSON keys without breaking flexible configs.
- **Decision:**
  - **Kafka `FailurePolicy`:** Add configurable `FailurePolicy` on `ConsumerConfig` defaulting to `FailureRetryPartition` (pause partition, skip remaining buffered records on that partition, rewind via `SetOffsets`, and resume after `RetryBackoff`), alongside `FailureStopConsumer` and `FailureSkipAndCommit`, plus serialized monotonic offset commits and rebalance revocation hooks.
  - **HTTP `DisableTimeout`:** Keep `http.Config` timeout fields as comparable `time.Duration` values where `0` inherits hardened defaults and any negative value (`httptransport.DisableTimeout = -1` or `"-1s"` in YAML) explicitly disables that timeout (`0` on `net/http.Server`).
  - **Shutdown Step & Per-Component Floors:** Keep `ShutdownTimeout` (default `15s`) as the shared graceful shutdown budget, add a configurable default per-step floor (`WithShutdownStepTimeout`, default `min(2s, ShutdownTimeout)`, `0` for strict cap), and allow per-component overrides via `StopTimeoutProvider` or `WithComponentStopTimeout(comp, d)`.
  - **Config Strictness & Snapshot Isolation:** Keep permissive decoding by default with opt-in `config.WithStrictDecoding()` (`KnownFields` / `DisallowUnknownFields` + trailing-content rejection) and `WithMaxFileBytes` (default 16 MiB), and deep-clone reference-bearing `T` values in `Manager.Get()`.
- **Alternatives Considered:** Pointer `*time.Duration` fields on `http.Config` (hurts pure-value ergonomics and `ADR-0008` comparability); strict hard shutdown cutoff with zero grace floor for finalizers; default-on unknown-field rejection.
- **Consequences:** Preserves backward-compatible pure-value `Config` structs while eliminating partition commit stalls, shutdown starvation, snapshot mutation leaks, and streaming timeout traps.
