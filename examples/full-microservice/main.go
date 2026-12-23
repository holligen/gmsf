package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/config"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/resilience"
	"github.com/holligen/gmsf/scheduler"
	grpctransport "github.com/holligen/gmsf/transport/grpc"
	httptransport "github.com/holligen/gmsf/transport/http"
)

func main() {
	var log *logging.Logger

	svc := gmsf.New(
		gmsf.WithName("orders-service"),
		gmsf.WithDisplayName("GMSF Orders Microservice"),
		gmsf.WithDescription("Reference multi-workload gmsf microservice (HTTP, gRPC, Scheduler, Metrics)"),
		gmsf.WithDrainDelay(2*time.Second),
		gmsf.WithShutdownTimeout(15*time.Second),
		// WithStartup runs only when the service actually starts—after -service
		// management commands (install/uninstall/start/stop/status) have already
		// been handled and stripped from b.Args().
		gmsf.WithStartup(func(ctx context.Context, b *gmsf.Builder) error {
			fs := flag.NewFlagSet("orders-service", flag.ContinueOnError)
			cfgPath := fs.String("config", "examples/full-microservice/config.yaml", "path to YAML/JSON config file")
			if err := fs.Parse(b.Args()); err != nil {
				return err
			}

			cfgMgr, err := config.Load(
				ctx,
				DefaultServiceConfig(),
				config.WithFile(*cfgPath),
				config.WithEnvPrefix("ORDERS"),
				config.WithWatch(),
			)
			if err != nil {
				return fmt.Errorf("load config: %w", err)
			}

			log, err = logging.New(cfgMgr.Get().Log)
			if err != nil {
				return fmt.Errorf("init logger: %w", err)
			}
			cfgMgr.SetLogger(log.Slog())
			b.SetLogger(log.Slog())

			rt, err := buildService(cfgMgr.Get, log.Slog(), cfgMgr)
			if err != nil {
				return fmt.Errorf("assemble service: %w", err)
			}

			wireHotReload(cfgMgr, log, rt)

			b.SetHealth(rt.Health)
			b.AddComponents(rt.Components...)
			return nil
		}),
		// WithShutdown runs after all components have stopped (and on startup rollback).
		gmsf.WithShutdown(func(context.Context) error {
			if log != nil {
				return log.Close()
			}
			return nil
		}),
	)

	if err := svc.Run(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "service exited with error: %v\n", err)
		os.Exit(1)
	}
}

func wireHotReload(cfgMgr *config.Manager[ServiceConfig], log *logging.Logger, rt *RuntimeComponents) {
	config.Bind(cfgMgr, "log", func(c ServiceConfig) logging.Config { return c.Log }, log)
	config.Bind(cfgMgr, "http", func(c ServiceConfig) httptransport.Config { return c.HTTP }, rt.HTTP)
	config.Bind(cfgMgr, "grpc", func(c ServiceConfig) grpctransport.Config { return c.GRPC }, rt.GRPC)
	config.Bind(cfgMgr, "rate_limit", func(c ServiceConfig) resilience.RateLimitConfig { return c.RateLimit }, rt.Limiter)
	config.Bind(cfgMgr, "breaker", func(c ServiceConfig) resilience.BreakerConfig { return c.Breaker }, rt.Breaker)
	config.Bind(cfgMgr, "retry", func(c ServiceConfig) resilience.RetryConfig { return c.Retry }, rt.Retryer)
	config.Bind(cfgMgr, "reconcile_job", func(c ServiceConfig) scheduler.JobConfig { return c.ReconcileJob }, rt.ReconcileJob)
	config.WarnImmutable(cfgMgr, "service_name", func(c ServiceConfig) string { return c.ServiceName })
}
