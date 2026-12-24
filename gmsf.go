package gmsf

import (
	"log/slog"
	"time"

	"github.com/holligen/gmsf/app"
	"github.com/holligen/gmsf/health"
)

// Thin top-level re-exports of the core app kernel types and options.
type (
	App                 = app.App
	Builder             = app.Builder
	Component           = app.Component
	RuntimeErrorer      = app.RuntimeErrorer
	HealthChecker       = app.HealthChecker
	StopTimeoutProvider = app.StopTimeoutProvider
	Host                = app.Host
	HostNotifier        = app.HostNotifier
	Option              = app.Option
	StartupFunc         = app.StartupFunc
	ShutdownFunc        = app.ShutdownFunc
)

// New constructs a new gmsf microservice App.
func New(opts ...Option) *App {
	return app.New(opts...)
}

// WithName sets the service name.
func WithName(name string) Option {
	return app.WithName(name)
}

// WithDisplayName sets the human-readable OS service display name.
func WithDisplayName(name string) Option {
	return app.WithDisplayName(name)
}

// WithDescription sets the OS service description metadata.
func WithDescription(desc string) Option {
	return app.WithDescription(desc)
}

// WithServiceUser sets the OS user account for systemd/launchd service installation.
func WithServiceUser(user string) Option {
	return app.WithServiceUser(user)
}

// WithWorkingDirectory sets the daemon working directory for OS-service installation and execution.
func WithWorkingDirectory(dir string) Option {
	return app.WithWorkingDirectory(dir)
}

// WithWatchdogInterval overrides the systemd watchdog ping interval on Linux.
func WithWatchdogInterval(d time.Duration) Option {
	return app.WithWatchdogInterval(d)
}

// WithLogger sets the structured logger used by the App kernel.
func WithLogger(l *slog.Logger) Option {
	return app.WithLogger(l)
}

// WithComponents appends components to the App lifecycle in registration order.
func WithComponents(components ...Component) Option {
	return app.WithComponents(components...)
}

// WithComponentStopTimeout wraps c so its Stop(ctx) call overrides the App's
// default per-step shutdown timeout floor with d.
func WithComponentStopTimeout(c Component, d time.Duration) Component {
	return app.WithComponentStopTimeout(c, d)
}

// WithStartup registers a deferred setup callback invoked inside App.Run only when
// the service actually runs (not during -service=install|uninstall|start|stop|status).
func WithStartup(fn StartupFunc) Option {
	return app.WithStartup(fn)
}

// WithShutdown registers a cleanup callback invoked in reverse order after all
// started components have stopped (and on startup failure rollback).
func WithShutdown(fn ShutdownFunc) Option {
	return app.WithShutdown(fn)
}

// WithStartupTimeout bounds the startup phase across registered components.
func WithStartupTimeout(d time.Duration) Option {
	return app.WithStartupTimeout(d)
}

// WithShutdownTimeout bounds reverse-order graceful shutdown (default 15s).
func WithShutdownTimeout(d time.Duration) Option {
	return app.WithShutdownTimeout(d)
}

// WithShutdownStepTimeout sets the minimum per-step timeout floor guaranteed to
// each component Stop and OnShutdown hook when earlier steps exhaust the shared
// ShutdownTimeout budget (default 2s; 0 disables the floor).
func WithShutdownStepTimeout(d time.Duration) Option {
	return app.WithShutdownStepTimeout(d)
}

// WithDrainDelay sets an optional pause after marking stopping before component stops.
func WithDrainDelay(d time.Duration) Option {
	return app.WithDrainDelay(d)
}

// WithHost overrides the runtime Host implementation.
func WithHost(h Host) Option {
	return app.WithHost(h)
}

// WithDisableCLI disables -service CLI flag interception.
func WithDisableCLI() Option {
	return app.WithDisableCLI()
}

// WithHealth connects a health.Registry to the App lifecycle.
func WithHealth(reg *health.Registry) Option {
	return app.WithHealth(reg)
}

// WithOnReady registers a hook called once all components have started.
func WithOnReady(fn func()) Option {
	return app.WithOnReady(fn)
}

// WithOnStopping registers a hook called when shutdown begins.
func WithOnStopping(fn func()) Option {
	return app.WithOnStopping(fn)
}
