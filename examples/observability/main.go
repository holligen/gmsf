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
	"github.com/holligen/gmsf/observability"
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
	metrics := observability.NewMetrics(observability.WithNamespace("demo"))
	tracer := observability.NoopTracer()
	prop := observability.NoopPropagator()

	httpCfg := httptransport.DefaultConfig()
	httpCfg.Addr = ":8080"
	httpSrv, err := httptransport.New(
		httpCfg,
		httptransport.WithLogger(log.Slog()),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			observability.HTTPMiddleware(metrics, tracer, prop),
			middleware.AccessLog(log.Slog()),
			middleware.Recovery(log.Slog()),
		),
	)
	if err != nil {
		log.Slog().Error("failed to initialize http server", "error", err)
		os.Exit(1)
	}

	healthReg.RegisterRoutes(httpSrv.Mux())
	metrics.RegisterRoutes(httpSrv.Mux()) // mounts GET /metrics

	httpSrv.Mux().HandleFunc("GET /api/items/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"id":         r.PathValue("id"),
			"request_id": middleware.RequestIDFromContext(r.Context()),
		})
	})

	svc := gmsf.New(
		gmsf.WithName("observability-demo"),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithHealth(healthReg),
		gmsf.WithShutdownTimeout(15*time.Second),
		gmsf.WithComponents(httpSrv),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited with error", "error", err)
		os.Exit(1)
	}
}
