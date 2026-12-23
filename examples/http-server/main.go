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

	srv, err := httptransport.New(
		httpCfg,
		httptransport.WithLogger(log.Slog()),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			middleware.AccessLog(log.Slog()),
			middleware.Recovery(log.Slog()),
			middleware.Timeout(10*time.Second),
		),
	)
	if err != nil {
		log.Slog().Error("failed to initialize http server", "error", err)
		os.Exit(1)
	}

	healthReg.RegisterRoutes(srv.Mux())
	srv.Mux().HandleFunc("GET /api/hello/{name}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"message":    "Hello, " + r.PathValue("name"),
			"request_id": middleware.RequestIDFromContext(r.Context()),
		})
	})

	svc := gmsf.New(
		gmsf.WithName("http-server-demo"),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithHealth(healthReg),
		gmsf.WithDrainDelay(2*time.Second),
		gmsf.WithShutdownTimeout(15*time.Second),
		gmsf.WithComponents(srv),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited with error", "error", err)
		os.Exit(1)
	}
}
