package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/middleware"
	"github.com/holligen/gmsf/resilience"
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
	breaker, err := resilience.NewCircuitBreaker(resilience.DefaultBreakerConfig())
	if err != nil {
		log.Slog().Error("failed to initialize circuit breaker", "error", err)
		os.Exit(1)
	}
	limiter, err := resilience.NewRateLimiter(resilience.RateLimitConfig{RPS: 10, Burst: 20})
	if err != nil {
		log.Slog().Error("failed to initialize rate limiter", "error", err)
		os.Exit(1)
	}
	retryer, err := resilience.NewRetryer(resilience.DefaultRetryConfig())
	if err != nil {
		log.Slog().Error("failed to initialize retryer", "error", err)
		os.Exit(1)
	}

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
		log.Slog().Error("failed to initialize http server", "error", err)
		os.Exit(1)
	}

	healthReg.RegisterRoutes(httpSrv.Mux())

	var calls atomic.Int64
	httpSrv.Mux().HandleFunc("GET /api/work", func(w http.ResponseWriter, r *http.Request) {
		if !limiter.Allow() {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		// Simulate a transient failure on every 3rd call when ?flaky=1 is passed.
		flaky := r.URL.Query().Get("flaky") == "1"
		attempt := 0
		err := breaker.Execute(r.Context(), func(ctx context.Context) error {
			return retryer.Do(ctx, func(ctx context.Context) error {
				attempt++
				if flaky && attempt == 1 && calls.Add(1)%3 == 0 {
					return errors.New("transient upstream timeout")
				}
				return nil
			})
		})
		if errors.Is(err, resilience.ErrCircuitOpen) {
			http.Error(w, "upstream circuit open", http.StatusServiceUnavailable)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":   "ok",
			"attempts": attempt,
			"breaker":  breaker.State().String(),
		})
	})

	svc := gmsf.New(
		gmsf.WithName("resilience-demo"),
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
