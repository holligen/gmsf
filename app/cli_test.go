package app

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"reflect"
	"testing"

	"github.com/holligen/gmsf/osservice"
)

type spyComponent struct {
	started bool
}

func (s *spyComponent) Name() string                    { return "spy" }
func (s *spyComponent) Start(ctx context.Context) error { s.started = true; return nil }
func (s *spyComponent) Stop(ctx context.Context) error  { return nil }

func TestAppCLIDispatchInterceptsServiceFlag(t *testing.T) {
	spy := &spyComponent{}
	var gotCfg osservice.Config
	var gotAction osservice.Action
	var out bytes.Buffer

	a := New(
		WithName("orders-svc"),
		WithDisplayName("Orders Service"),
		WithDescription("Handles order processing"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithComponents(spy),
	)
	a.cliArgs = []string{"-service=install", "-config=/etc/orders/config.yaml"}
	a.cliOutput = &out
	a.cliDispatch = func(ctx context.Context, cfg osservice.Config, action osservice.Action, w io.Writer) error {
		gotCfg = cfg
		gotAction = action
		return nil
	}

	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if spy.started {
		t.Fatal("components must not start when -service CLI action is dispatched")
	}
	if gotAction != osservice.ActionInstall {
		t.Fatalf("action = %q, want install", gotAction)
	}
	if gotCfg.Name != "orders-svc" || gotCfg.DisplayName != "Orders Service" || gotCfg.Description != "Handles order processing" {
		t.Fatalf("unexpected service config: %+v", gotCfg)
	}
	wantArgs := []string{"-config=/etc/orders/config.yaml"}
	if !reflect.DeepEqual(gotCfg.Arguments, wantArgs) {
		t.Fatalf("passthrough arguments = %v, want %v", gotCfg.Arguments, wantArgs)
	}
}

func TestAppWithDisableCLISkipsServiceFlag(t *testing.T) {
	spy := &spyComponent{}
	dispatched := false

	ctx, cancel := context.WithCancel(context.Background())
	a := New(
		WithName("embedded-svc"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithDisableCLI(),
		WithComponents(spy),
		WithOnReady(cancel),
	)
	a.cliArgs = []string{"-service=install"}
	a.cliDispatch = func(ctx context.Context, cfg osservice.Config, action osservice.Action, w io.Writer) error {
		dispatched = true
		return nil
	}

	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if dispatched {
		t.Fatal("CLI dispatch must not run when WithDisableCLI is set")
	}
	if !spy.started {
		t.Fatal("expected normal component lifecycle to start when WithDisableCLI is set")
	}
}

func TestAppCLIRunRunsInConsole(t *testing.T) {
	spy := &spyComponent{}
	dispatched := false

	ctx, cancel := context.WithCancel(context.Background())
	a := New(
		WithName("console-svc"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithComponents(spy),
		WithOnReady(cancel),
	)
	a.cliArgs = []string{"-service=run", "-config=dev.yaml"}
	a.cliDispatch = func(ctx context.Context, cfg osservice.Config, action osservice.Action, w io.Writer) error {
		dispatched = true
		return nil
	}

	if err := a.Run(ctx); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if dispatched {
		t.Fatal("cliDispatch must not be called for -service=run")
	}
	if !spy.started {
		t.Fatal("expected components to start in console mode for -service=run")
	}
}

type customCLIHost struct {
	called bool
}

func (h *customCLIHost) Run(ctx context.Context, run func(runCtx context.Context, notify HostNotifier) error) error {
	h.called = true
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	return run(runCtx, cancelOnReadyNotifier{cancel: cancel})
}

func TestAppCLIRunRespectsExplicitWithHost(t *testing.T) {
	spy := &spyComponent{}
	host := &customCLIHost{}

	a := New(
		WithName("custom-host-cli"),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithHost(host),
		WithComponents(spy),
	)
	a.cliArgs = []string{"-service=run"}

	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if !host.called {
		t.Fatal("expected -service=run to respect explicitly configured WithHost")
	}
	if !spy.started {
		t.Fatal("expected component to start")
	}
}
