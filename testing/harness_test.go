package gmsftest_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/middleware"
	gmsftest "github.com/holligen/gmsf/testing"
	grpctransport "github.com/holligen/gmsf/transport/grpc"
	httptransport "github.com/holligen/gmsf/transport/http"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestStartAppLifecycleOrdering(t *testing.T) {
	t.Parallel()

	var (
		mu     sync.Mutex
		events []string
		record = func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
	)

	first := gmsftest.NewFakeComponent("first",
		gmsftest.WithOnStart(func(context.Context) error {
			record("start:first")
			return nil
		}),
		gmsftest.WithOnStop(func(context.Context) error {
			record("stop:first")
			return nil
		}),
	)
	second := gmsftest.NewFakeComponent("second",
		gmsftest.WithOnStart(func(context.Context) error {
			record("start:second")
			return nil
		}),
		gmsftest.WithOnStop(func(context.Context) error {
			record("stop:second")
			return nil
		}),
	)

	h := gmsftest.StartApp(t,
		gmsf.WithName("ordering-test"),
		gmsf.WithComponents(first, second),
	)

	if !first.Started() || !second.Started() {
		t.Fatalf("expected both components to be started before StartApp returns")
	}

	h.Stop()

	if !h.StoppingObserved() {
		t.Fatalf("expected host Stopping notification to be recorded")
	}
	if !first.Stopped() || !second.Stopped() {
		t.Fatalf("expected both components to be stopped")
	}

	want := []string{"start:first", "start:second", "stop:second", "stop:first"}
	if !slices.Equal(events, want) {
		t.Fatalf("lifecycle events = %v, want %v", events, want)
	}
}

func TestTryStartAppRollbackOnStartupFailure(t *testing.T) {
	t.Parallel()

	boom := errors.New("bind failed")
	first := gmsftest.NewFakeComponent("db-pool")
	second := gmsftest.NewFakeComponent("broken-listener",
		gmsftest.WithOnStart(func(context.Context) error {
			return boom
		}),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	h, err := gmsftest.TryStartApp(ctx,
		gmsf.WithLogger(gmsftest.TestLogger(t)),
		gmsf.WithComponents(first, second),
	)
	if h != nil {
		t.Fatalf("expected nil harness on startup failure")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("expected startup error wrapping %v, got %v", boom, err)
	}
	if first.StartCount() != 1 || first.StopCount() != 1 {
		t.Fatalf("expected first component to start and roll back cleanly (starts=%d stops=%d)",
			first.StartCount(), first.StopCount())
	}
}

func TestHarnessRuntimeErrorTriggersShutdown(t *testing.T) {
	t.Parallel()

	crashErr := errors.New("fatal consumer disconnect")
	peer := gmsftest.NewFakeComponent("peer-server")
	worker := gmsftest.NewFakeComponent("worker")

	h := gmsftest.StartApp(t,
		gmsf.WithName("runtime-err-test"),
		gmsf.WithComponents(peer, worker),
	)

	worker.FailRuntime(crashErr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := h.WaitDone(ctx)
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected WaitDone error wrapping %v, got %v", crashErr, err)
	}
	if !peer.Stopped() || !worker.Stopped() {
		t.Fatalf("expected all started components to stop after runtime failure")
	}
}

func TestMultiTransportHTTPAndGRPCIntegration(t *testing.T) {
	t.Parallel()

	healthReg := health.New()
	dbHealth := gmsftest.NewFakeHealthChecker()
	healthReg.AddChecker("postgres", dbHealth)

	httpCfg := httptransport.DefaultConfig()
	httpCfg.Addr = "127.0.0.1:0"
	httpSrv, err := httptransport.New(
		httpCfg,
		httptransport.WithLogger(gmsftest.TestLogger(t)),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			middleware.Recovery(gmsftest.TestLogger(t)),
		),
	)
	if err != nil {
		t.Fatalf("httptransport.New: %v", err)
	}
	healthReg.RegisterRoutes(httpSrv.Mux())

	type echoReq struct {
		Message string `json:"message"`
	}
	type echoResp struct {
		Echo string `json:"echo"`
	}
	httpSrv.Mux().HandleFunc("POST /api/echo", func(w http.ResponseWriter, r *http.Request) {
		var in echoReq
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(echoResp{Echo: in.Message})
	})

	grpcCfg := grpctransport.DefaultConfig()
	grpcCfg.Addr = "127.0.0.1:0"
	grpcSrv, err := grpctransport.New(
		grpcCfg,
		grpctransport.WithLogger(gmsftest.TestLogger(t)),
		grpctransport.WithHealth(healthReg),
	)
	if err != nil {
		t.Fatalf("grpctransport.New: %v", err)
	}

	// StartApp boots both servers and registers automatic cleanup.
	gmsftest.StartApp(t,
		gmsf.WithName("integration-svc"),
		gmsf.WithHealth(healthReg),
		gmsf.WithComponents(httpSrv, grpcSrv),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Verify HTTP client helper against /readyz and POST /api/echo.
	httpClient := gmsftest.NewHTTPClient(t, httpSrv.Addr())

	var readyReport health.Report
	readyHTTP := httpClient.GetJSON(ctx, "/readyz", &readyReport)
	if readyHTTP.StatusCode != http.StatusOK || readyReport.Status != "ok" {
		t.Fatalf("GET /readyz = %d (%+v), want 200 ok", readyHTTP.StatusCode, readyReport)
	}

	var out echoResp
	echoHTTP := httpClient.PostJSON(ctx, "/api/echo", echoReq{Message: "hello gmsf"}, &out)
	if echoHTTP.StatusCode != http.StatusOK || out.Echo != "hello gmsf" {
		t.Fatalf("POST /api/echo = %d (%+v), want 200 hello gmsf", echoHTTP.StatusCode, out)
	}

	// 2. Verify gRPC health reflects ready state.
	grpcConn := gmsftest.DialGRPC(t, grpcSrv.Addr())
	grpcHealth := grpc_health_v1.NewHealthClient(grpcConn)

	gResp, err := grpcHealth.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("grpc Health.Check: %v", err)
	}
	if gResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("grpc health = %v, want SERVING", gResp.GetStatus())
	}

	// 3. Toggle FakeHealthChecker unhealthy and confirm both HTTP & gRPC report degraded readiness.
	dbHealth.SetHealthy(false)

	degradedHTTP := httpClient.GetJSON(ctx, "/readyz", &readyReport)
	if degradedHTTP.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("degraded GET /readyz = %d, want 503", degradedHTTP.StatusCode)
	}

	gResp, err = grpcHealth.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("degraded grpc Health.Check: %v", err)
	}
	if gResp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("degraded grpc health = %v, want NOT_SERVING", gResp.GetStatus())
	}
	if dbHealth.Calls() < 2 {
		t.Fatalf("expected FakeHealthChecker to record probes, got %d", dbHealth.Calls())
	}
}

func TestFreeAddrAndPort(t *testing.T) {
	t.Parallel()

	addr := gmsftest.FreeAddr(t)
	if addr == "" {
		t.Fatalf("expected non-empty FreeAddr")
	}
	port := gmsftest.FreePort(t)
	if port <= 0 || port > 65535 {
		t.Fatalf("FreePort = %d, want valid ephemeral port", port)
	}
}

type cleanupCaptureTB struct {
	testing.TB
	mu       sync.Mutex
	cleanups []func()
	errors   []string
}

func (c *cleanupCaptureTB) Cleanup(fn func()) {
	c.mu.Lock()
	c.cleanups = append(c.cleanups, fn)
	c.mu.Unlock()
}

func (c *cleanupCaptureTB) Errorf(format string, args ...any) {
	c.mu.Lock()
	c.errors = append(c.errors, format)
	c.mu.Unlock()
}

func (c *cleanupCaptureTB) runCleanups() {
	for i := len(c.cleanups) - 1; i >= 0; i-- {
		c.cleanups[i]()
	}
}

func TestStartAppCleanupReportsUninspectedStopError(t *testing.T) {
	t.Parallel()

	stopBoom := errors.New("flush failed")
	comp := gmsftest.NewFakeComponent("flusher",
		gmsftest.WithOnStop(func(context.Context) error {
			return stopBoom
		}),
	)

	fakeTB := &cleanupCaptureTB{TB: t}
	_ = gmsftest.StartApp(fakeTB, gmsf.WithComponents(comp))

	// Run registered cleanups without calling Stop/StopErr/WaitDone.
	fakeTB.runCleanups()

	if len(fakeTB.errors) != 1 {
		t.Fatalf("expected 1 cleanup Errorf for uninspected stop error, got %d (%v)", len(fakeTB.errors), fakeTB.errors)
	}
}

func TestFakeComponentReuseDrainsStaleRuntimeError(t *testing.T) {
	t.Parallel()

	comp := gmsftest.NewFakeComponent("reusable")
	comp.FailRuntime(errors.New("stale error from prior run"))

	h := gmsftest.StartApp(t, gmsf.WithComponents(comp))
	select {
	case <-h.Done():
		t.Fatal("app exited immediately due to stale buffered runtime error")
	case <-time.After(30 * time.Millisecond):
	}
	h.Stop()
}
