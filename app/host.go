package app

import (
	"context"

	"github.com/holligen/gmsf/osservice"
)

// HostNotifier allows App to report lifecycle state transitions to the active OS host
// (e.g. systemd READY=1 / STOPPING=1 or Windows SCM Running / StopPending).
type HostNotifier interface {
	Ready()
	Stopping()
}

// Host abstracts the process execution environment.
// By default, App uses the native osservice host (Windows SCM, Linux systemd sd_notify,
// macOS launchd, or interactive foreground SIGINT/SIGTERM).
type Host interface {
	Run(ctx context.Context, run func(runCtx context.Context, notify HostNotifier) error) error
}

// osserviceHost bridges osservice.Run to the app.Host interface.
type osserviceHost struct {
	cfg osservice.Config
}

func newOSServiceHost(cfg osservice.Config) Host {
	return &osserviceHost{cfg: cfg}
}

func (h *osserviceHost) Run(ctx context.Context, run func(runCtx context.Context, notify HostNotifier) error) error {
	return osservice.Run(ctx, h.cfg, func(runCtx context.Context, notify osservice.Notifier) error {
		return run(runCtx, notify)
	})
}

// consoleHost runs the service directly in the foreground console (SIGINT/SIGTERM).
type consoleHost struct{}

func newConsoleHost() Host {
	return consoleHost{}
}

func (consoleHost) Run(ctx context.Context, run func(runCtx context.Context, notify HostNotifier) error) error {
	return osservice.RunConsole(ctx, func(runCtx context.Context, notify osservice.Notifier) error {
		return run(runCtx, notify)
	})
}
