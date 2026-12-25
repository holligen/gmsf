package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHealthzAndReadyzLifecycle(t *testing.T) {
	reg := New()
	mux := http.NewServeMux()
	reg.RegisterRoutes(mux)

	// Initially live (200) and not ready (503).
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("initial /healthz status = %d, want 200", w.Code)
	}

	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("initial /readyz status = %d, want 503", w.Code)
	}

	// Mark ready -> 200.
	reg.SetReady(true)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("ready /readyz status = %d, want 200", w.Code)
	}

	// Failing readiness check -> 503 with redacted HTTP detail by default, full detail programmatically.
	reg.AddReadinessCheck("db", func(ctx context.Context) error {
		return errors.New("postgres://admin:secret@10.0.0.5:5432 connection refused")
	})
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("failing check /readyz status = %d, want 503", w.Code)
	}
	var rep Report
	if err := json.Unmarshal(w.Body.Bytes(), &rep); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if rep.Status != "unavailable" || rep.Checks["db"] != "unhealthy" {
		t.Fatalf("expected redacted HTTP check status 'unhealthy', got: %+v", rep)
	}

	// Programmatic CheckReadiness retains full error details for internal logging/diagnostics.
	progRep, ok := reg.CheckReadiness(context.Background())
	if ok || !strings.Contains(progRep.Checks["db"], "connection refused") {
		t.Fatalf("expected full error in programmatic CheckReadiness, got: %+v", progRep)
	}

	// Opt-in WithExposeDetails(true) exposes raw check errors over HTTP when desired.
	verboseReg := New(WithExposeDetails(true))
	verboseReg.SetReady(true)
	verboseReg.AddReadinessCheck("db", func(context.Context) error {
		return errors.New("connection refused")
	})
	vw := httptest.NewRecorder()
	verboseReg.ReadinessHandler().ServeHTTP(vw, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var verboseRep Report
	if err := json.Unmarshal(vw.Body.Bytes(), &verboseRep); err != nil {
		t.Fatalf("decode verbose report: %v", err)
	}
	if verboseRep.Checks["db"] != "connection refused" {
		t.Fatalf("expected exposed error detail, got: %+v", verboseRep)
	}

	// Mark not ready again -> 503 lifecycle.
	reg.SetReady(false)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("stopping /readyz status = %d, want 503", w.Code)
	}
}

func TestCheckTimeout(t *testing.T) {
	reg := New(WithCheckTimeout(30 * time.Millisecond))
	reg.SetReady(true)
	reg.AddReadinessCheck("slow", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	rep, ok := reg.CheckReadiness(context.Background())
	if ok {
		t.Fatalf("expected timeout failure, got ok with %+v", rep)
	}
	if rep.Checks["slow"] == "" || rep.Checks["slow"] == "ok" {
		t.Fatalf("expected timeout error in checks, got %+v", rep.Checks)
	}
}

func TestPanicRecoveryNonCooperativeTimeoutAndSingleflight(t *testing.T) {
	t.Parallel()

	unblock := make(chan struct{})
	defer close(unblock)

	var executions atomic.Int32
	reg := New(WithCheckTimeout(40 * time.Millisecond))
	reg.SetReady(true)
	reg.AddReadinessCheck("panicker", func(context.Context) error {
		panic("driver nil pointer")
	})
	reg.AddReadinessCheck("hung-non-cooperative", func(context.Context) error {
		executions.Add(1)
		// Deliberately ignores ctx.Done() to verify CheckReadiness still returns on checkTimeout.
		<-unblock
		return nil
	})

	start := time.Now()
	const callers = 16
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep, ok := reg.CheckReadiness(context.Background())
			if ok {
				t.Errorf("expected unhealthy report, got ok: %+v", rep)
				return
			}
			if !strings.Contains(rep.Checks["panicker"], "panicked") {
				t.Errorf("expected recovered panic in checks, got %+v", rep.Checks)
			}
			if rep.Checks["hung-non-cooperative"] == "" || rep.Checks["hung-non-cooperative"] == "ok" {
				t.Errorf("expected timeout for hung check, got %+v", rep.Checks)
			}
		}()
	}
	wg.Wait()

	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("non-cooperative check bypassed timeout; took %v", elapsed)
	}
	if got := executions.Load(); got != 1 {
		t.Fatalf("expected singleflight to coalesce concurrent probes into 1 execution, got %d", got)
	}
}

func TestHungHealthCheckDoesNotLeakGoroutinesAcrossProbes(t *testing.T) {
	t.Parallel()

	unblock := make(chan struct{})
	var executions atomic.Int32

	reg := New(WithCheckTimeout(25 * time.Millisecond))
	reg.SetReady(true)
	reg.AddReadinessCheck("hung", func(context.Context) error {
		executions.Add(1)
		<-unblock
		return nil
	})

	// Run multiple sequential probes after checkTimeout; the hung check must not
	// be re-invoked while its previous invocation is still in flight.
	for i := 0; i < 5; i++ {
		rep, ok := reg.CheckReadiness(context.Background())
		if ok {
			t.Fatalf("probe %d: expected unhealthy report, got ok: %+v", i, rep)
		}
		if rep.Checks["hung"] == "" || rep.Checks["hung"] == "ok" {
			t.Fatalf("probe %d: expected timeout status, got %+v", i, rep)
		}
	}

	if got := executions.Load(); got != 1 {
		t.Fatalf("expected hung check to execute once across 5 probes, got %d", got)
	}

	// Once unblocked, subsequent probes should execute normally again and succeed.
	close(unblock)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, ok := reg.CheckReadiness(context.Background()); ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected health check to recover once unblocked")
}

func TestWithOmitChecksHidesCheckNamesOverHTTP(t *testing.T) {
	t.Parallel()

	reg := New(WithOmitChecks(true))
	reg.SetReady(true)
	reg.AddReadinessCheck("postgres-orders", func(context.Context) error {
		return errors.New("connection refused")
	})

	w := httptest.NewRecorder()
	reg.ReadinessHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", w.Code)
	}

	var rep Report
	if err := json.Unmarshal(w.Body.Bytes(), &rep); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if rep.Status != "unavailable" || len(rep.Checks) != 0 {
		t.Fatalf("expected omitted checks map, got %+v", rep)
	}
	if strings.Contains(w.Body.String(), "postgres-orders") {
		t.Fatalf("expected check name hidden from HTTP body, got %s", w.Body.String())
	}
}
