package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/osservice"
)

const defaultShutdownTimeout = 15 * time.Second

// Component is implemented by every managed workload or background resource
// (servers, consumers, schedulers, config watcher, etc.).
type Component interface {
	Name() string
	// Start performs synchronous initialization/binding and returns nil once ready.
	// Long-running loops must run in internal goroutines spawned before Start returns.
	Start(ctx context.Context) error
	// Stop initiates graceful drain, stops internal goroutines, and waits until clean or ctx expires.
	Stop(ctx context.Context) error
}

// RuntimeErrorer is optionally implemented by components whose background loop
// can fail fatally after Start returns.
type RuntimeErrorer interface {
	Err() <-chan error
}

// HealthChecker is optionally implemented by components to participate in health checks.
type HealthChecker interface {
	CheckHealth(ctx context.Context) error
}

// StartupFunc runs inside App.Run only when the service is actually starting
// (after -service CLI management commands such as install/status/stop have
// already been dispatched). Use b to parse remaining CLI flags, load config,
// set the logger/health registry, register components, and attach shutdown hooks.
type StartupFunc func(ctx context.Context, b *Builder) error

// ShutdownFunc runs during graceful shutdown after all started components have
// been stopped (or during startup rollback if StartupFunc or component Start fails).
type ShutdownFunc func(ctx context.Context) error

// Builder allows a StartupFunc to configure the running App lifecycle dynamically
// (e.g. after loading configuration inside App.Run).
type Builder struct {
	args              []string
	logger            *slog.Logger
	healthReg         *health.Registry
	components        []Component
	shutdownFns       []ShutdownFunc
	startupTimeout    time.Duration
	startupTimeoutSet bool
	shutdownTimeout   time.Duration
	drainDelay        time.Duration
}

// Args returns the process CLI arguments with any -service flag already removed
// (or nil when CLI parsing is disabled via WithDisableCLI).
func (b *Builder) Args() []string {
	out := make([]string, len(b.args))
	copy(out, b.args)
	return out
}

// SetLogger overrides the structured logger used by the App kernel for this run.
func (b *Builder) SetLogger(l *slog.Logger) {
	if l != nil {
		b.logger = l
	}
}

// SetHealth connects a health.Registry to the App lifecycle for this run.
func (b *Builder) SetHealth(reg *health.Registry) {
	b.healthReg = reg
}

// AddComponents appends one or more components to the App lifecycle in registration order.
func (b *Builder) AddComponents(components ...Component) {
	for _, c := range components {
		if c != nil {
			b.components = append(b.components, c)
		}
	}
}

// OnShutdown registers a cleanup hook executed in reverse order after all components stop.
func (b *Builder) OnShutdown(fn ShutdownFunc) {
	if fn != nil {
		b.shutdownFns = append(b.shutdownFns, fn)
	}
}

// SetStartupTimeout overrides the startup timeout for component starts in this run.
func (b *Builder) SetStartupTimeout(d time.Duration) {
	b.startupTimeout = d
	b.startupTimeoutSet = true
}

// SetShutdownTimeout overrides the reverse-order shutdown timeout for this run.
func (b *Builder) SetShutdownTimeout(d time.Duration) {
	if d > 0 {
		b.shutdownTimeout = d
	}
}

// SetDrainDelay overrides the pre-shutdown readiness drain delay for this run.
func (b *Builder) SetDrainDelay(d time.Duration) {
	b.drainDelay = d
}

// Option configures an App instance.
type Option func(*App)

// App is the core microservice lifecycle kernel.
type App struct {
	name            string
	displayName     string
	description     string
	serviceUser     string
	logger          *slog.Logger
	components      []Component
	startupFns      []StartupFunc
	shutdownFns     []ShutdownFunc
	startupTimeout  time.Duration
	shutdownTimeout time.Duration
	drainDelay      time.Duration
	host            Host
	disableCLI      bool
	cliArgs         []string
	cliOutput       io.Writer
	cliDispatch     func(ctx context.Context, cfg osservice.Config, action osservice.Action, out io.Writer) error
	healthReg       *health.Registry
	onReady         func()
	onStopping      func()
}

// New constructs a new App with the provided functional options.
func New(opts ...Option) *App {
	a := &App{
		name:            "gmsf-service",
		logger:          slog.Default(),
		shutdownTimeout: defaultShutdownTimeout,
		cliOutput:       os.Stdout,
		cliDispatch:     osservice.Dispatch,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	if a.logger == nil {
		a.logger = slog.Default()
	}
	if a.shutdownTimeout <= 0 {
		a.shutdownTimeout = defaultShutdownTimeout
	}
	if a.host == nil {
		a.host = newOSServiceHost(a.serviceConfig(nil))
	}
	return a
}

// WithName sets the service name used in logs and OS-service registration.
func WithName(name string) Option {
	return func(a *App) {
		if name != "" {
			a.name = name
		}
	}
}

// WithDisplayName sets the human-readable OS service display name.
func WithDisplayName(name string) Option {
	return func(a *App) {
		a.displayName = name
	}
}

// WithDescription sets the OS service description metadata.
func WithDescription(desc string) Option {
	return func(a *App) {
		a.description = desc
	}
}

// WithServiceUser sets the OS user account for systemd/launchd service installation.
func WithServiceUser(user string) Option {
	return func(a *App) {
		a.serviceUser = user
	}
}

// WithLogger sets the structured logger used by the App kernel.
func WithLogger(l *slog.Logger) Option {
	return func(a *App) {
		a.logger = l
	}
}

// WithComponents appends one or more components to the App lifecycle in registration order.
func WithComponents(components ...Component) Option {
	return func(a *App) {
		for _, c := range components {
			if c != nil {
				a.components = append(a.components, c)
			}
		}
	}
}

// WithStartup registers a deferred setup callback invoked inside App.Run only when
// the service actually runs (not during -service=install|uninstall|start|stop|status).
func WithStartup(fn StartupFunc) Option {
	return func(a *App) {
		if fn != nil {
			a.startupFns = append(a.startupFns, fn)
		}
	}
}

// WithShutdown registers a cleanup callback invoked in reverse order after all
// started components have stopped (and on startup failure rollback).
func WithShutdown(fn ShutdownFunc) Option {
	return func(a *App) {
		if fn != nil {
			a.shutdownFns = append(a.shutdownFns, fn)
		}
	}
}

// WithStartupTimeout bounds the startup phase across all registered components.
func WithStartupTimeout(d time.Duration) Option {
	return func(a *App) {
		a.startupTimeout = d
	}
}

// WithShutdownTimeout bounds reverse-order graceful shutdown across all started components.
// Defaults to 15s.
func WithShutdownTimeout(d time.Duration) Option {
	return func(a *App) {
		a.shutdownTimeout = d
	}
}

// WithDrainDelay sets an optional pause after marking the service stopping before
// stopping components (useful for load-balancer readiness propagation).
func WithDrainDelay(d time.Duration) Option {
	return func(a *App) {
		a.drainDelay = d
	}
}

// WithHost overrides the runtime Host implementation (defaults to foreground SIGINT/SIGTERM).
func WithHost(h Host) Option {
	return func(a *App) {
		a.host = h
	}
}

// WithDisableCLI disables -service CLI flag interception (used by osservice in Slice 2).
func WithDisableCLI() Option {
	return func(a *App) {
		a.disableCLI = true
	}
}

// WithHealth connects a health.Registry to the App lifecycle: components implementing
// HealthChecker are registered automatically, readiness flips to true on Ready, and
// flips to false on Stopping (before DrainDelay).
func WithHealth(reg *health.Registry) Option {
	return func(a *App) {
		a.healthReg = reg
	}
}

// WithOnReady registers a hook called once all components have started successfully.
func WithOnReady(fn func()) Option {
	return func(a *App) {
		a.onReady = fn
	}
}

// WithOnStopping registers a hook called when shutdown begins, prior to DrainDelay and component stops.
func WithOnStopping(fn func()) Option {
	return func(a *App) {
		a.onStopping = fn
	}
}

// Name returns the configured service name.
func (a *App) Name() string {
	return a.name
}

// CLIDisabled reports whether -service CLI interception is disabled.
func (a *App) CLIDisabled() bool {
	return a.disableCLI
}

// Run executes the full microservice lifecycle:
// optional -service CLI dispatch -> deferred startup hooks -> sequential start
// (with reverse rollback on error) -> ready -> wait for stop or runtime error ->
// drain -> bounded reverse-order graceful shutdown -> shutdown hooks.
func (a *App) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var remainingArgs []string
	if !a.disableCLI {
		args := a.cliArgs
		if args == nil && len(os.Args) > 1 {
			args = os.Args[1:]
		}
		action, remaining, found, err := osservice.ParseServiceFlag(args)
		if err != nil {
			return err
		}
		remainingArgs = remaining
		if found {
			if action == osservice.ActionRun {
				return newConsoleHost().Run(ctx, func(runCtx context.Context, notify HostNotifier) error {
					return a.runLifecycleWithArgs(runCtx, notify, remainingArgs)
				})
			}
			return a.cliDispatch(ctx, a.serviceConfig(remaining), action, a.cliOutput)
		}
	} else if a.cliArgs != nil {
		remainingArgs = a.cliArgs
	}

	return a.host.Run(ctx, func(runCtx context.Context, notify HostNotifier) error {
		return a.runLifecycleWithArgs(runCtx, notify, remainingArgs)
	})
}

func (a *App) serviceConfig(args []string) osservice.Config {
	return osservice.Config{
		Name:        a.name,
		DisplayName: a.displayName,
		Description: a.description,
		User:        a.serviceUser,
		Arguments:   args,
	}
}

type runtimeFailure struct {
	name string
	err  error
}

func (a *App) runLifecycleWithArgs(runCtx context.Context, notify HostNotifier, args []string) error {
	b := &Builder{
		args:            args,
		logger:          a.logger,
		healthReg:       a.healthReg,
		components:      append([]Component(nil), a.components...),
		shutdownFns:     append([]ShutdownFunc(nil), a.shutdownFns...),
		startupTimeout:  a.startupTimeout,
		shutdownTimeout: a.shutdownTimeout,
		drainDelay:      a.drainDelay,
	}

	hookCtx := runCtx
	var cancelHook context.CancelFunc
	if b.startupTimeout > 0 {
		hookCtx, cancelHook = context.WithTimeout(runCtx, b.startupTimeout)
		defer cancelHook()
	}

	for _, fn := range a.startupFns {
		if err := fn(hookCtx, b); err != nil {
			b.logger.Error("startup hook failed; running shutdown hooks", "service", a.name, "error", err)
			startErr := fmt.Errorf("app: startup: %w", err)
			stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
			defer cancelStop()
			shutdownErr := a.runShutdownHooks(stopCtx, b.logger, b.shutdownFns)
			return errors.Join(startErr, shutdownErr)
		}
	}

	// Apply Builder.SetStartupTimeout override (if called) or keep initial startup context.
	compStartCtx := hookCtx
	if b.startupTimeoutSet {
		if b.startupTimeout > 0 {
			var cancelComp context.CancelFunc
			compStartCtx, cancelComp = context.WithTimeout(runCtx, b.startupTimeout)
			defer cancelComp()
		} else {
			compStartCtx = runCtx
		}
	}

	started := make([]Component, 0, len(b.components))
	for _, c := range b.components {
		b.logger.Info("starting component", "service", a.name, "component", c.Name())
		if err := c.Start(compStartCtx); err != nil {
			b.logger.Error("component failed to start; rolling back", "service", a.name, "component", c.Name(), "error", err)
			startErr := fmt.Errorf("app: start component %q: %w", c.Name(), err)
			stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
			defer cancelStop()
			rollbackErr := a.stopComponentsWith(stopCtx, b.logger, started)
			shutdownErr := a.runShutdownHooks(stopCtx, b.logger, b.shutdownFns)
			return errors.Join(startErr, rollbackErr, shutdownErr)
		}
		started = append(started, c)
		if b.healthReg != nil {
			if hc, ok := c.(HealthChecker); ok {
				b.healthReg.AddChecker(c.Name(), hc)
			}
		}
	}

	if b.healthReg != nil {
		b.healthReg.SetReady(true)
	}
	if notify != nil {
		notify.Ready()
	}
	if a.onReady != nil {
		a.onReady()
	}
	b.logger.Info("service ready", "service", a.name, "components", len(started))

	rtErr := a.waitForShutdown(runCtx, started)
	if rtErr != nil {
		b.logger.Error("component runtime error triggered shutdown", "service", a.name, "error", rtErr)
	} else {
		b.logger.Info("shutdown signal received", "service", a.name)
	}

	if b.healthReg != nil {
		b.healthReg.SetReady(false)
	}
	if notify != nil {
		notify.Stopping()
	}
	if a.onStopping != nil {
		a.onStopping()
	}

	if b.drainDelay > 0 {
		b.logger.Info("draining before shutdown", "service", a.name, "delay", b.drainDelay)
		timer := time.NewTimer(b.drainDelay)
		<-timer.C
	}

	stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
	defer cancelStop()

	stopErr := a.stopComponentsWith(stopCtx, b.logger, started)
	if stopErr != nil {
		b.logger.Error("service stopped with errors", "service", a.name, "error", stopErr)
	} else {
		b.logger.Info("service stopped cleanly", "service", a.name)
	}

	shutdownErr := a.runShutdownHooks(stopCtx, b.logger, b.shutdownFns)
	return errors.Join(rtErr, stopErr, shutdownErr)
}

func (a *App) waitForShutdown(runCtx context.Context, started []Component) error {
	waitCtx, cancelWait := context.WithCancel(runCtx)
	defer cancelWait()

	errCh := make(chan runtimeFailure, len(started))
	var wg sync.WaitGroup

	for _, c := range started {
		re, ok := c.(RuntimeErrorer)
		if !ok {
			continue
		}
		ch := re.Err()
		if ch == nil {
			continue
		}
		compName := c.Name()
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case err, ok := <-ch:
				if ok && err != nil {
					errCh <- runtimeFailure{name: compName, err: err}
				}
			case <-waitCtx.Done():
			}
		}()
	}

	var result error
	select {
	case <-runCtx.Done():
	case fail := <-errCh:
		result = fmt.Errorf("app: component %q runtime error: %w", fail.name, fail.err)
	}

	cancelWait()
	wg.Wait()
	return result
}

func newShutdownContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}
	return context.WithTimeout(context.Background(), timeout)
}

func (a *App) stopComponentsWith(stopCtx context.Context, logger *slog.Logger, started []Component) error {
	if len(started) == 0 {
		return nil
	}

	var errs []error
	for i := len(started) - 1; i >= 0; i-- {
		c := started[i]
		logger.Info("stopping component", "service", a.name, "component", c.Name())
		if err := c.Stop(stopCtx); err != nil {
			logger.Error("component stop failed", "service", a.name, "component", c.Name(), "error", err)
			errs = append(errs, fmt.Errorf("app: stop component %q: %w", c.Name(), err))
		}
	}
	return errors.Join(errs...)
}

func (a *App) runShutdownHooks(stopCtx context.Context, logger *slog.Logger, hooks []ShutdownFunc) error {
	if len(hooks) == 0 {
		return nil
	}

	var errs []error
	for i := len(hooks) - 1; i >= 0; i-- {
		if err := hooks[i](stopCtx); err != nil {
			logger.Error("shutdown hook failed", "service", a.name, "error", err)
			errs = append(errs, fmt.Errorf("app: shutdown: %w", err))
		}
	}
	return errors.Join(errs...)
}
