package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/osservice"
)

type startupSpyComponent struct {
	name     string
	mu       *sync.Mutex
	events   *[]string
	startErr error
}

func (s *startupSpyComponent) Name() string { return s.name }

func (s *startupSpyComponent) record(ev string) {
	s.mu.Lock()
	*s.events = append(*s.events, ev)
	s.mu.Unlock()
}

func (s *startupSpyComponent) Start(context.Context) error {
	s.record("start:" + s.name)
	return s.startErr
}

func (s *startupSpyComponent) Stop(context.Context) error {
	s.record("stop:" + s.name)
	return nil
}

type immediateCancelHost struct{}

func (immediateCancelHost) Run(ctx context.Context, run func(runCtx context.Context, notify HostNotifier) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	return run(runCtx, cancelOnReadyNotifier{cancel: cancel})
}

type cancelOnReadyNotifier struct {
	cancel context.CancelFunc
}

func (n cancelOnReadyNotifier) Ready()    { n.cancel() }
func (n cancelOnReadyNotifier) Stopping() {}

func TestStartupAndShutdownLifecycleOrder(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.Mutex
		events   []string
		gotArgs  []string
		record   = func(ev string) { mu.Lock(); events = append(events, ev); mu.Unlock() }
		reg      = health.New()
		compA    = &startupSpyComponent{name: "a", mu: &mu, events: &events}
		compB    = &startupSpyComponent{name: "b", mu: &mu, events: &events}
		readyHit bool
	)

	a := New(
		WithName("startup-order-test"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithHost(immediateCancelHost{}),
		WithShutdown(func(context.Context) error {
			record("shutdown:option")
			return nil
		}),
		WithStartup(func(_ context.Context, b *Builder) error {
			record("startup")
			gotArgs = b.Args()
			b.SetLogger(slog.New(slog.DiscardHandler))
			b.SetHealth(reg)
			b.AddComponents(compA, compB)
			b.OnShutdown(func(context.Context) error {
				record("shutdown:builder")
				return nil
			})
			return nil
		}),
		WithOnReady(func() {
			readyHit = reg.IsReady()
		}),
	)
	a.cliArgs = []string{"-config=/etc/orders/config.yaml"}

	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if !readyHit {
		t.Fatalf("expected health.Registry set via Builder.SetHealth to be ready at OnReady")
	}
	if !slices.Equal(gotArgs, []string{"-config=/etc/orders/config.yaml"}) {
		t.Fatalf("Builder.Args() = %v, want [-config=/etc/orders/config.yaml]", gotArgs)
	}

	want := []string{
		"startup",
		"start:a",
		"start:b",
		"stop:b",
		"stop:a",
		"shutdown:builder",
		"shutdown:option",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestServiceCLIManagementSkipsStartupAndShutdown(t *testing.T) {
	t.Parallel()

	var (
		startupCalled  bool
		shutdownCalled bool
		dispatchedAct  osservice.Action
		dispatchedArgs []string
	)

	var out bytes.Buffer
	a := New(
		WithName("cli-skip-test"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithStartup(func(context.Context, *Builder) error {
			startupCalled = true
			return nil
		}),
		WithShutdown(func(context.Context) error {
			shutdownCalled = true
			return nil
		}),
	)
	a.cliArgs = []string{"-config=/etc/orders/config.yaml", "-service=install"}
	a.cliOutput = &out
	a.cliDispatch = func(_ context.Context, cfg osservice.Config, action osservice.Action, _ io.Writer) error {
		dispatchedAct = action
		dispatchedArgs = cfg.Arguments
		return nil
	}

	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if startupCalled || shutdownCalled {
		t.Fatalf("expected startup=%v and shutdown=%v both false during -service=install", startupCalled, shutdownCalled)
	}
	if dispatchedAct != osservice.ActionInstall {
		t.Fatalf("dispatched action = %q, want %q", dispatchedAct, osservice.ActionInstall)
	}
	if !slices.Equal(dispatchedArgs, []string{"-config=/etc/orders/config.yaml"}) {
		t.Fatalf("dispatched args = %v, want [-config=/etc/orders/config.yaml]", dispatchedArgs)
	}
}

func TestStartupFailureRunsShutdownHooks(t *testing.T) {
	t.Parallel()

	boom := errors.New("config file missing")
	var (
		mu     sync.Mutex
		events []string
		record = func(ev string) { mu.Lock(); events = append(events, ev); mu.Unlock() }
	)

	a := New(
		WithName("startup-fail-test"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithHost(immediateCancelHost{}),
		WithDisableCLI(),
		WithShutdown(func(context.Context) error {
			record("shutdown:option")
			return nil
		}),
		WithStartup(func(_ context.Context, b *Builder) error {
			b.OnShutdown(func(context.Context) error {
				record("shutdown:partial-resource")
				return nil
			})
			return boom
		}),
	)

	err := a.Run(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("Run error = %v, want wrapped %v", err, boom)
	}
	want := []string{"shutdown:partial-resource", "shutdown:option"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestComponentStartFailureRunsRollbackAndShutdownHooks(t *testing.T) {
	t.Parallel()

	bindErr := errors.New("port already in use")
	var (
		mu     sync.Mutex
		events []string
		record = func(ev string) { mu.Lock(); events = append(events, ev); mu.Unlock() }
		comp1  = &startupSpyComponent{name: "c1", mu: &mu, events: &events}
		comp2  = &startupSpyComponent{name: "c2", mu: &mu, events: &events, startErr: bindErr}
	)

	a := New(
		WithName("rollback-shutdown-test"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithHost(immediateCancelHost{}),
		WithDisableCLI(),
		WithStartup(func(_ context.Context, b *Builder) error {
			b.AddComponents(comp1, comp2)
			b.OnShutdown(func(context.Context) error {
				record("shutdown:close-logger")
				return nil
			})
			return nil
		}),
	)

	err := a.Run(context.Background())
	if !errors.Is(err, bindErr) {
		t.Fatalf("Run error = %v, want wrapped %v", err, bindErr)
	}
	want := []string{"start:c1", "start:c2", "stop:c1", "shutdown:close-logger"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

type ctxDeadlineProbeComponent struct {
	gotRemaining time.Duration
}

func (p *ctxDeadlineProbeComponent) Name() string { return "deadline-probe" }
func (p *ctxDeadlineProbeComponent) Start(ctx context.Context) error {
	if dl, ok := ctx.Deadline(); ok {
		p.gotRemaining = time.Until(dl)
	}
	return nil
}
func (p *ctxDeadlineProbeComponent) Stop(context.Context) error { return nil }

func TestBuilderSetStartupTimeoutOverridesAppOption(t *testing.T) {
	t.Parallel()

	probe := &ctxDeadlineProbeComponent{}
	a := New(
		WithName("override-startup-timeout"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithHost(immediateCancelHost{}),
		WithDisableCLI(),
		WithStartupTimeout(50*time.Millisecond),
		WithStartup(func(_ context.Context, b *Builder) error {
			b.SetStartupTimeout(5 * time.Second)
			b.AddComponents(probe)
			return nil
		}),
	)

	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if probe.gotRemaining < 2*time.Second {
		t.Fatalf("expected Builder.SetStartupTimeout(5s) to override 50ms option, got remaining=%v", probe.gotRemaining)
	}
}
