package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/middleware"
	"github.com/holligen/gmsf/observability"
	"github.com/holligen/gmsf/resilience"
	"github.com/holligen/gmsf/scheduler"
	grpctransport "github.com/holligen/gmsf/transport/grpc"
	httptransport "github.com/holligen/gmsf/transport/http"
)

// ServiceConfig is the typed, hot-reloadable configuration for the orders microservice.
type ServiceConfig struct {
	ServiceName    string                     `yaml:"service_name" json:"service_name" env:"SERVICE_NAME"`
	RequestTimeout time.Duration              `yaml:"request_timeout" json:"request_timeout" env:"REQUEST_TIMEOUT"`
	MaxBodyBytes   int64                      `yaml:"max_body_bytes" json:"max_body_bytes" env:"MAX_BODY_BYTES"`
	ReconcileJob   scheduler.JobConfig        `yaml:"reconcile_job" json:"reconcile_job" env:"RECONCILE_JOB"`
	HTTP           httptransport.Config       `yaml:"http" json:"http" env:"HTTP"`
	GRPC           grpctransport.Config       `yaml:"grpc" json:"grpc" env:"GRPC"`
	RateLimit      resilience.RateLimitConfig `yaml:"rate_limit" json:"rate_limit" env:"RATE_LIMIT"`
	Breaker        resilience.BreakerConfig   `yaml:"breaker" json:"breaker" env:"BREAKER"`
	Retry          resilience.RetryConfig     `yaml:"retry" json:"retry" env:"RETRY"`
	Log            logging.Config             `yaml:"log" json:"log" env:"LOG"`
}

// DefaultServiceConfig returns production-ready defaults for the orders service.
func DefaultServiceConfig() ServiceConfig {
	grpcCfg := grpctransport.DefaultConfig()
	grpcCfg.EnableReflection = true
	return ServiceConfig{
		ServiceName:    "orders-service",
		RequestTimeout: 10 * time.Second,
		MaxBodyBytes:   defaultMaxOrderBodyBytes,
		ReconcileJob: scheduler.JobConfig{
			Schedule:  "10s",
			MaxJitter: 200 * time.Millisecond,
			Timeout:   5 * time.Second,
		},
		HTTP:      httptransport.DefaultConfig(),
		GRPC:      grpcCfg,
		RateLimit: resilience.RateLimitConfig{RPS: 25, Burst: 50},
		Breaker:   resilience.DefaultBreakerConfig(),
		Retry:     resilience.DefaultRetryConfig(),
		Log:       logging.DefaultConfig(),
	}
}

// Validate enforces fail-fast startup and safe hot-reload invariants across all sections.
func (c ServiceConfig) Validate() error {
	if strings.TrimSpace(c.ServiceName) == "" {
		return errors.New("service_name must not be empty")
	}
	if c.RequestTimeout < 0 {
		return errors.New("request_timeout must be >= 0")
	}
	if c.MaxBodyBytes < 0 {
		return errors.New("max_body_bytes must be >= 0")
	}
	return errors.Join(
		c.ReconcileJob.Validate(),
		c.HTTP.Validate(),
		c.GRPC.Validate(),
		c.RateLimit.Validate(),
		c.Breaker.Validate(),
		c.Retry.Validate(),
		c.Log.Validate(),
	)
}

// RuntimeComponents bundles the wired transports and hot-reload targets so both
// main() and integration tests run the exact same microservice assembly.
type RuntimeComponents struct {
	Health       *health.Registry
	Metrics      *observability.Metrics
	Limiter      *resilience.RateLimiter
	Breaker      *resilience.CircuitBreaker
	Retryer      *resilience.Retryer
	HTTP         *httptransport.Server
	GRPC         *grpctransport.Server
	Schedule     *scheduler.Scheduler
	ReconcileJob *scheduler.Job
	Components   []gmsf.Component
	Options      []gmsf.Option
}

func buildService(cfgProvider func() ServiceConfig, logger *slog.Logger, extraComponents ...gmsf.Component) (*RuntimeComponents, error) {
	cfg := cfgProvider()
	healthReg := health.New()
	metrics := observability.NewMetrics(observability.WithNamespace("orders"))
	tracer := observability.NoopTracer()
	prop := observability.NoopPropagator()

	store := newOrderStore()
	healthReg.AddReadinessCheck("order-store", func(context.Context) error {
		return nil
	})

	limiter, err := resilience.NewRateLimiter(cfg.RateLimit)
	if err != nil {
		return nil, fmt.Errorf("init rate limiter: %w", err)
	}
	breaker, err := resilience.NewCircuitBreaker(cfg.Breaker)
	if err != nil {
		return nil, fmt.Errorf("init circuit breaker: %w", err)
	}
	retryer, err := resilience.NewRetryer(cfg.Retry)
	if err != nil {
		return nil, fmt.Errorf("init retryer: %w", err)
	}

	// 1. HTTP(S) Server with dynamic Request Limits, Health Probes, Prometheus /metrics, and REST Routes.
	httpSrv, err := httptransport.New(
		cfg.HTTP,
		httptransport.WithLogger(logger),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			middleware.MaxBodyBytesFunc(func() int64 { return cfgProvider().MaxBodyBytes }),
			observability.HTTPMiddleware(metrics, tracer, prop),
			middleware.AccessLog(logger),
			middleware.TimeoutFunc(func() time.Duration { return cfgProvider().RequestTimeout }),
			middleware.Recovery(logger),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init http server: %w", err)
	}

	healthReg.RegisterRoutes(httpSrv.Mux())
	metrics.RegisterRoutes(httpSrv.Mux())
	registerOrderRoutes(httpSrv.Mux(), store, limiter, breaker, retryer)

	// 2. gRPC Server sharing the same health.Registry and Prometheus/OTel interceptors.
	grpcSrv, err := grpctransport.New(
		cfg.GRPC,
		httptransportLoggerToGRPC(logger),
		grpctransport.WithHealth(healthReg),
		grpctransport.WithUnaryInterceptors(observability.GRPCUnaryInterceptor(metrics, tracer, prop)),
		grpctransport.WithStreamInterceptors(observability.GRPCStreamInterceptor(metrics, tracer, prop)),
	)
	if err != nil {
		return nil, fmt.Errorf("init grpc server: %w", err)
	}

	// 3. Background Scheduler running hot-reloadable reconciliation + cron reporting.
	sched := scheduler.New(
		scheduler.WithName("orders-scheduler"),
		scheduler.WithLogger(logger),
	)
	reconcileJob, err := sched.AddJob(
		"reconcile-orders",
		cfg.ReconcileJob,
		func(ctx context.Context) error {
			if n := store.reconcilePending(); n > 0 {
				logger.InfoContext(ctx, "reconciled orders", "count", n)
			}
			return nil
		},
	)
	if err != nil {
		return nil, fmt.Errorf("register reconcile job: %w", err)
	}
	if err := sched.AddCron(
		"minute-summary",
		"0 * * * * *",
		func(ctx context.Context) error {
			logger.InfoContext(ctx, "orders snapshot", "total_orders", len(store.list()))
			return nil
		},
		scheduler.WithOverlapPolicy(scheduler.SkipIfRunning),
	); err != nil {
		return nil, fmt.Errorf("register summary cron: %w", err)
	}

	comps := make([]gmsf.Component, 0, len(extraComponents)+3)
	comps = append(comps, extraComponents...)
	comps = append(comps, httpSrv, grpcSrv, sched)

	opts := []gmsf.Option{
		gmsf.WithName(cfg.ServiceName),
		gmsf.WithDisplayName("GMSF Orders Microservice"),
		gmsf.WithDescription("Reference multi-workload gmsf microservice (HTTP, gRPC, Scheduler, Metrics)"),
		gmsf.WithLogger(logger),
		gmsf.WithHealth(healthReg),
		gmsf.WithDrainDelay(2 * time.Second),
		gmsf.WithShutdownTimeout(15 * time.Second),
		gmsf.WithComponents(comps...),
	}

	return &RuntimeComponents{
		Health:       healthReg,
		Metrics:      metrics,
		Limiter:      limiter,
		Breaker:      breaker,
		Retryer:      retryer,
		HTTP:         httpSrv,
		GRPC:         grpcSrv,
		Schedule:     sched,
		ReconcileJob: reconcileJob,
		Components:   comps,
		Options:      opts,
	}, nil
}

func httptransportLoggerToGRPC(logger *slog.Logger) grpctransport.Option {
	return grpctransport.WithLogger(logger)
}
