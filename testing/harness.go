// Package gmsftest provides an in-process test harness, ephemeral network
// helpers, and fake fixtures for testing microservices built with gmsf.
//
// Because the package identifier is gmsftest while its import path ends in
// "/testing", test files can import both standard library "testing" and
// "github.com/holligen/gmsf/testing" without an import alias collision:
//
//	import (
//	    "testing"
//
//	    "github.com/holligen/gmsf"
//	    "github.com/holligen/gmsf/testing"
//	)
//
//	func TestService(t *testing.T) {
//	    gmsftest.StartApp(t, gmsf.WithComponents(httpSrv))
//	    // httpSrv is bound, ready, and automatically stopped via t.Cleanup.
//	}
package gmsftest

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holligen/gmsf/app"
)

// Harness manages a running in-process gmsf App during a test.
type Harness struct {
	tb       testing.TB
	app      *app.App
	cancel   context.CancelFunc
	readyCh  <-chan struct{}
	doneCh   chan struct{}
	stopping *atomic.Bool

	errMu        sync.Mutex
	runErr       error
	errInspected bool
	stopOnce     sync.Once
}

type testHost struct {
	readyOnce sync.Once
	readyCh   chan struct{}
	stopping  atomic.Bool
}

func newTestHost() *testHost {
	return &testHost{
		readyCh: make(chan struct{}),
	}
}

func (h *testHost) Ready() {
	h.readyOnce.Do(func() {
		close(h.readyCh)
	})
}

func (h *testHost) Stopping() {
	h.stopping.Store(true)
}

func (h *testHost) Run(ctx context.Context, run func(runCtx context.Context, notify app.HostNotifier) error) error {
	return run(ctx, h)
}

// StartApp boots a gmsf App in-process, blocks until all components have started
// and reached the Ready state, and registers a tb.Cleanup hook to perform
// graceful reverse-order shutdown when the test finishes.
//
// CLI flag interception (-service) and OS signal trapping are automatically
// disabled so go test flags and parallel test runners are unaffected.
func StartApp(tb testing.TB, opts ...app.Option) *Harness {
	tb.Helper()

	merged := make([]app.Option, 0, len(opts)+1)
	merged = append(merged, app.WithLogger(TestLogger(tb)))
	merged = append(merged, opts...)

	h, err := TryStartApp(context.Background(), merged...)
	if err != nil {
		tb.Fatalf("gmsftest.StartApp: %v", err)
	}
	h.tb = tb

	tb.Cleanup(func() {
		err := h.stopInternal(false)
		h.errMu.Lock()
		inspected := h.errInspected
		h.errMu.Unlock()
		if err != nil && !inspected {
			tb.Errorf("gmsftest: app exited with error: %v", err)
		}
	})
	return h
}

// TryStartApp starts a gmsf App in-process and waits until it either becomes
// Ready or fails during startup (including reverse-order startup rollback).
// Unlike StartApp, TryStartApp returns startup errors directly so tests can
// assert fail-fast configuration or component startup rollback behavior.
// TryStartApp does not register tb.Cleanup; callers that receive a non-nil
// Harness must call h.StopErr() (or h.Stop()) to shut down the app cleanly.
func TryStartApp(ctx context.Context, opts ...app.Option) (*Harness, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	th := newTestHost()
	finalOpts := make([]app.Option, 0, len(opts)+2)
	finalOpts = append(finalOpts, opts...)
	finalOpts = append(finalOpts, app.WithDisableCLI(), app.WithHost(th))

	a := app.New(finalOpts...)
	runCtx, cancel := context.WithCancel(context.Background())

	h := &Harness{
		app:      a,
		cancel:   cancel,
		readyCh:  th.readyCh,
		doneCh:   make(chan struct{}),
		stopping: &th.stopping,
	}

	go func() {
		err := a.Run(runCtx)
		h.errMu.Lock()
		h.runErr = err
		h.errMu.Unlock()
		close(h.doneCh)
	}()

	select {
	case <-th.readyCh:
		return h, nil
	case <-h.doneCh:
		cancel()
		h.errMu.Lock()
		err := h.runErr
		h.errMu.Unlock()
		if err == nil {
			err = fmt.Errorf("app exited before signaling ready")
		}
		return nil, err
	case <-ctx.Done():
		cancel()
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-h.doneCh:
			timer.Stop()
		case <-timer.C:
		}
		return nil, ctx.Err()
	}
}

// App returns the underlying *app.App instance.
func (h *Harness) App() *app.App {
	return h.app
}

// Ready returns a channel closed once the App has reached the Ready state.
func (h *Harness) Ready() <-chan struct{} {
	return h.readyCh
}

// Done returns a channel closed once App.Run has completely exited.
func (h *Harness) Done() <-chan struct{} {
	return h.doneCh
}

// StoppingObserved reports whether the App notified its host that shutdown began.
func (h *Harness) StoppingObserved() bool {
	return h.stopping.Load()
}

// Stop triggers graceful shutdown, waits for App.Run to exit, and fails the test
// if App.Run returned a non-nil error.
func (h *Harness) Stop() {
	if h.tb != nil {
		h.tb.Helper()
	}
	err := h.stopInternal(h.tb != nil)
	if err != nil && h.tb != nil {
		h.tb.Fatalf("gmsftest.Harness.Stop: %v", err)
	}
}

// StopErr triggers graceful shutdown, waits for App.Run to exit, and returns
// any runtime or shutdown error without failing the test via tb.Cleanup.
func (h *Harness) StopErr() error {
	return h.stopInternal(true)
}

// WaitDone waits for App.Run to terminate on its own (for example, in response
// to a component RuntimeErrorer failure) up to ctx expiration, marks the result
// as inspected, and returns the App.Run error.
func (h *Harness) WaitDone(ctx context.Context) error {
	select {
	case <-h.doneCh:
		h.errMu.Lock()
		h.errInspected = true
		err := h.runErr
		h.errMu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Harness) stopInternal(markInspected bool) error {
	h.stopOnce.Do(func() {
		h.cancel()
		<-h.doneCh
	})
	h.errMu.Lock()
	if markInspected {
		h.errInspected = true
	}
	err := h.runErr
	h.errMu.Unlock()
	return err
}

// LoggerOption customizes a TestLogger.
type LoggerOption func(*loggerOptions)

type loggerOptions struct {
	level slog.Level
}

// WithLogLevel sets the minimum level emitted by TestLogger (defaults to slog.LevelDebug).
func WithLogLevel(level slog.Level) LoggerOption {
	return func(o *loggerOptions) {
		o.level = level
	}
}

// TestLogger returns a *slog.Logger that forwards structured log records to
// tb.Log so output appears only on test failure or when running go test -v.
// Writes after test completion are safely discarded to prevent late-goroutine panics.
func TestLogger(tb testing.TB, opts ...LoggerOption) *slog.Logger {
	tb.Helper()
	cfg := loggerOptions{level: slog.LevelDebug}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	w := &tbWriter{tb: tb}
	tb.Cleanup(func() {
		w.close()
	})

	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{
		Level: cfg.level,
	}))
}

type tbWriter struct {
	tb     testing.TB
	mu     sync.Mutex
	closed bool
}

func (w *tbWriter) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
}

func (w *tbWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return len(p), nil
	}
	msg := strings.TrimRight(string(bytes.TrimSpace(p)), "\r\n")
	if msg != "" {
		w.tb.Log(msg)
	}
	return len(p), nil
}
