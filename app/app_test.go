package app_test

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/app"
)

type fakeComponent struct {
	name     string
	events   *[]string
	mu       *sync.Mutex
	startErr error
	stopErr  error
	errCh    chan error
}

func (f *fakeComponent) Name() string { return f.name }

func (f *fakeComponent) record(ev string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*f.events = append(*f.events, ev)
}

func (f *fakeComponent) Start(ctx context.Context) error {
	f.record("start:" + f.name)
	return f.startErr
}

func (f *fakeComponent) Stop(ctx context.Context) error {
	f.record("stop:" + f.name)
	return f.stopErr
}

func (f *fakeComponent) Err() <-chan error {
	return f.errCh
}

type fakeHost struct {
	readyCalled    bool
	stoppingCalled bool
	onReady        func(cancel context.CancelFunc)
}

type fakeNotifier struct {
	host   *fakeHost
	cancel context.CancelFunc
}

func (n *fakeNotifier) Ready() {
	n.host.readyCalled = true
	if n.host.onReady != nil {
		n.host.onReady(n.cancel)
	}
}

func (n *fakeNotifier) Stopping() {
	n.host.stoppingCalled = true
}

func (h *fakeHost) Run(ctx context.Context, run func(runCtx context.Context, notify app.HostNotifier) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	return run(runCtx, &fakeNotifier{host: h, cancel: cancel})
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestAppLifecycleOrderAndHostNotifications(t *testing.T) {
	var mu sync.Mutex
	var events []string

	c1 := &fakeComponent{name: "c1", events: &events, mu: &mu}
	c2 := &fakeComponent{name: "c2", events: &events, mu: &mu}
	c3 := &fakeComponent{name: "c3", events: &events, mu: &mu}

	host := &fakeHost{
		onReady: func(cancel context.CancelFunc) {
			go func() {
				time.Sleep(15 * time.Millisecond)
				cancel()
			}()
		},
	}

	svc := gmsf.New(
		gmsf.WithName("test-svc"),
		gmsf.WithLogger(discardLogger()),
		gmsf.WithHost(host),
		gmsf.WithComponents(c1, c2, c3),
		gmsf.WithShutdownTimeout(2*time.Second),
	)

	if err := svc.Run(context.Background()); err != nil {
		t.Fatalf("Run returned unexpected error: %v", err)
	}

	if !host.readyCalled || !host.stoppingCalled {
		t.Fatalf("expected Ready=%v and Stopping=%v both true", host.readyCalled, host.stoppingCalled)
	}

	want := []string{"start:c1", "start:c2", "start:c3", "stop:c3", "stop:c2", "stop:c1"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("lifecycle events = %v, want %v", events, want)
	}
}

func TestAppStartupRollbackOnFailure(t *testing.T) {
	var mu sync.Mutex
	var events []string
	boom := errors.New("bind failed")

	c1 := &fakeComponent{name: "c1", events: &events, mu: &mu}
	c2 := &fakeComponent{name: "c2", events: &events, mu: &mu}
	c3 := &fakeComponent{name: "c3", events: &events, mu: &mu, startErr: boom}
	c4 := &fakeComponent{name: "c4", events: &events, mu: &mu}

	host := &fakeHost{}
	svc := gmsf.New(
		gmsf.WithLogger(discardLogger()),
		gmsf.WithHost(host),
		gmsf.WithComponents(c1, c2, c3, c4),
	)

	err := svc.Run(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("expected error wrapping %v, got %v", boom, err)
	}
	if host.readyCalled {
		t.Fatal("Ready must not be called when startup fails")
	}

	want := []string{"start:c1", "start:c2", "start:c3", "stop:c2", "stop:c1"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("rollback events = %v, want %v", events, want)
	}
}

func TestAppRuntimeErrorerTriggersShutdown(t *testing.T) {
	var mu sync.Mutex
	var events []string
	fatalErr := errors.New("listener died")

	errCh := make(chan error, 1)
	c1 := &fakeComponent{name: "c1", events: &events, mu: &mu}
	c2 := &fakeComponent{name: "c2", events: &events, mu: &mu, errCh: errCh}

	host := &fakeHost{
		onReady: func(cancel context.CancelFunc) {
			go func() {
				time.Sleep(15 * time.Millisecond)
				errCh <- fatalErr
			}()
		},
	}

	svc := gmsf.New(
		gmsf.WithLogger(discardLogger()),
		gmsf.WithHost(host),
		gmsf.WithComponents(c1, c2),
	)

	err := svc.Run(context.Background())
	if !errors.Is(err, fatalErr) {
		t.Fatalf("expected error wrapping %v, got %v", fatalErr, err)
	}
	if !host.stoppingCalled {
		t.Fatal("expected Stopping() notification on runtime error shutdown")
	}

	want := []string{"start:c1", "start:c2", "stop:c2", "stop:c1"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestAppDefaultSignalHostContextCancel(t *testing.T) {
	var mu sync.Mutex
	var events []string
	c1 := &fakeComponent{name: "worker", events: &events, mu: &mu}

	ctx, cancel := context.WithCancel(context.Background())
	svc := gmsf.New(
		gmsf.WithLogger(discardLogger()),
		gmsf.WithComponents(c1),
		gmsf.WithOnReady(func() {
			go func() {
				time.Sleep(15 * time.Millisecond)
				cancel()
			}()
		}),
	)

	if err := svc.Run(ctx); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	want := []string{"start:worker", "stop:worker"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}
