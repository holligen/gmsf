package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/config"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/logging"
	gmsftest "github.com/holligen/gmsf/testing"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestFullMicroserviceEndToEnd(t *testing.T) {
	t.Parallel()

	cfg := DefaultServiceConfig()
	cfg.HTTP.Addr = "127.0.0.1:0"
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.ReconcileJob.Schedule = "50ms"

	rt, err := buildService(func() ServiceConfig { return cfg }, gmsftest.TestLogger(t))
	if err != nil {
		t.Fatalf("buildService: %v", err)
	}

	// Override DrainDelay so test cleanup finishes instantaneously.
	opts := append(rt.Options, gmsf.WithDrainDelay(0))
	gmsftest.StartApp(t, opts...)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := gmsftest.NewHTTPClient(t, rt.HTTP.Addr())

	// 1. Verify HTTP liveness and readiness probes.
	var ready health.Report
	resp := client.GetJSON(ctx, "/readyz", &ready)
	if resp.StatusCode != http.StatusOK || ready.Status != "ok" {
		t.Fatalf("GET /readyz = %d (%+v), want 200 ok", resp.StatusCode, ready)
	}

	// 2. Create and fetch an order via REST API.
	var created Order
	postResp := client.PostJSON(ctx, "/api/orders", map[string]any{
		"item":     "Mechanical Keyboard",
		"quantity": 2,
	}, &created)
	if postResp.StatusCode != http.StatusCreated || created.ID == "" {
		t.Fatalf("POST /api/orders = %d (%+v), want 201 with ID", postResp.StatusCode, created)
	}
	if created.RequestID == "" {
		t.Fatalf("expected X-Request-ID middleware to populate Order.RequestID")
	}

	var fetched Order
	getResp := client.GetJSON(ctx, "/api/orders/"+created.ID, &fetched)
	if getResp.StatusCode != http.StatusOK || fetched.Item != "Mechanical Keyboard" {
		t.Fatalf("GET /api/orders/%s = %d (%+v)", created.ID, getResp.StatusCode, fetched)
	}

	// 3. Verify Prometheus /metrics exposition includes orders namespace metrics.
	metricsResp := client.Get(ctx, "/metrics")
	rawMetrics, err := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if metricsResp.StatusCode != http.StatusOK || !strings.Contains(string(rawMetrics), "orders_http_requests_total") {
		t.Fatalf("expected orders_http_requests_total in /metrics output")
	}
	if !strings.Contains(string(rawMetrics), `route="/api/orders/{id}"`) {
		t.Fatalf("expected normalized ServeMux pattern route=\"/api/orders/{id}\" in /metrics:\n%s", string(rawMetrics))
	}

	// 4. Verify gRPC health check reports SERVING on the shared health registry.
	conn := gmsftest.DialGRPC(t, rt.GRPC.Addr())
	grpcHealth := grpc_health_v1.NewHealthClient(conn)
	gResp, err := grpcHealth.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("grpc Health.Check: %v", err)
	}
	if gResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("grpc health = %v, want SERVING", gResp.GetStatus())
	}
}

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func TestFullMicroserviceDeclarativeHotReload(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	logFile := filepath.Join(dir, "orders.log")

	initialYAML := `
service_name: orders-service
request_timeout: 5s
max_body_bytes: 4096
reconcile_job:
  schedule: 1h
  timeout: 2s
http:
  addr: "127.0.0.1:0"
grpc:
  addr: "127.0.0.1:0"
  enable_reflection: true
rate_limit:
  rps: 50
  burst: 50
breaker:
  failure_threshold: 5
retry:
  max_attempts: 2
log:
  level: info
  console:
    enabled: true
    format: text
  file:
    enabled: false
`
	if err := os.WriteFile(cfgPath, []byte(initialYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfgMgr, err := config.Load(
		context.Background(),
		DefaultServiceConfig(),
		config.WithFile(cfgPath),
		config.WithDisableEnv(),
	)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	var console syncBuf
	log, err := logging.New(cfgMgr.Get().Log, logging.WithConsoleWriter(&console))
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	cfgMgr.SetLogger(log.Slog())

	rt, err := buildService(cfgMgr.Get, log.Slog(), cfgMgr)
	if err != nil {
		t.Fatalf("buildService: %v", err)
	}
	wireHotReload(cfgMgr, log, rt)

	opts := append(rt.Options, gmsf.WithDrainDelay(0))
	gmsftest.StartApp(t, opts...)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := gmsftest.NewHTTPClient(t, rt.HTTP.Addr())

	// Create an order before reload (reconcile_job is on a 1h schedule, so Reconciled starts false).
	var ord Order
	if resp := client.PostJSON(ctx, "/api/orders", map[string]any{"item": "Desk", "quantity": 1}, &ord); resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/orders = %d, want 201", resp.StatusCode)
	}

	// Reload YAML: switch logging to debug+JSON+file output, tighten max_body_bytes to 16 bytes,
	// update rate_limit/breaker/retry, and drop reconcile_job schedule from 1h to 30ms.
	updatedYAML := `
service_name: orders-service
request_timeout: 5s
max_body_bytes: 16
reconcile_job:
  schedule: 30ms
  timeout: 2s
http:
  addr: "127.0.0.1:0"
grpc:
  addr: "127.0.0.1:0"
  enable_reflection: true
rate_limit:
  rps: 100
  burst: 10
breaker:
  failure_threshold: 8
retry:
  max_attempts: 5
log:
  level: debug
  add_source: true
  console:
    enabled: true
    format: json
  file:
    enabled: true
    path: ` + logFile + `
    format: json
`
	if err := os.WriteFile(cfgPath, []byte(updatedYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cfgMgr.Reload(ctx); err != nil {
		t.Fatalf("cfgMgr.Reload: %v", err)
	}

	if rt.Limiter.Config().Burst != 10 || rt.Breaker.Config().FailureThreshold != 8 || rt.Retryer.Config().MaxAttempts != 5 {
		t.Fatalf("resilience targets did not hot-reload: limiter=%+v breaker=%+v retry=%+v",
			rt.Limiter.Config(), rt.Breaker.Config(), rt.Retryer.Config())
	}

	// Dynamic MaxBodyBytesFunc should now reject payloads > 16 bytes with 413.
	var errResp map[string]any
	tooLarge := client.PostJSON(ctx, "/api/orders", map[string]any{"item": "Oversized Ergonomic Chair", "quantity": 1}, &errResp)
	if tooLarge.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("POST oversized payload = %d, want 413", tooLarge.StatusCode)
	}

	// Reconcile job hot-reloaded from 1h -> 30ms should reconcile the pending order quickly.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var current Order
		client.GetJSON(ctx, "/api/orders/"+ord.ID, &current)
		if current.Reconciled {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	var finalOrd Order
	client.GetJSON(ctx, "/api/orders/"+ord.ID, &finalOrd)
	if !finalOrd.Reconciled {
		t.Fatal("expected hot-reloaded reconcile_job (30ms) to reconcile order")
	}

	// Verify file logging enabled dynamically at runtime received JSON access/reconcile logs with source attribution.
	fileData, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read dynamically enabled log file: %v", err)
	}
	if !strings.Contains(string(fileData), `"source"`) || !strings.Contains(string(fileData), `"http request"`) {
		t.Fatalf("expected JSON log file with source attribution and http request logs, got:\n%s", string(fileData))
	}
}
