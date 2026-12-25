package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime/debug"
	"sync"
	"time"

	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/osservice"
)

const (
	defaultShutdownTimeout     = 15 * time.Second
	defaultShutdownStepTimeout = 2 * time.Second
)

// Component is implemented by every managed workload or background resource
// (servers, consumers, schedulers, config watcher, etc.).
type Component interface {
	Name() string
	// Start performs synchronous initialization/binding and returns nil once ready.
	// Long-running loops must run in internal goroutines spawned before Start returns
	// and must not retain ctx past Start (ctx may be cancelled when StartupTimeout expires).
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

// StopTimeoutProvider may be implemented by a Component to override the App's
// default per-step shutdown timeout floor for that component's Stop(ctx) call.
// Returning <= 0 disables the per-step floor for this component so it is bounded
// strictly by the remaining shared ShutdownTimeout.
type StopTimeoutProvider interface {
	StopTimeout() time.Duration
}

type stopTimeoutBase struct {
	Component
	timeout time.Duration
}

func (w stopTimeoutBase) StopTimeout() time.Duration { return w.timeout }

type stopTimeoutWithErr struct {
	stopTimeoutBase
	re RuntimeErrorer
}

func (w stopTimeoutWithErr) Err() <-chan error { return w.re.Err() }

type stopTimeoutWithHealth struct {
	stopTimeoutBase
	hc HealthChecker
}

func (w stopTimeoutWithHealth) CheckHealth(ctx context.Context) error { return w.hc.CheckHealth(ctx) }

type stopTimeoutWithErrAndHealth struct {
	stopTimeoutBase
	re RuntimeErrorer
	hc HealthChecker
}

func (w stopTimeoutWithErrAndHealth) Err() <-chan error { return w.re.Err() }
func (w stopTimeoutWithErrAndHealth) CheckHealth(ctx context.Context) error {
	return w.hc.CheckHealth(ctx)
}

// WithComponentStopTimeout wraps c so its Stop(ctx) call overrides the App's
// default per-step shutdown timeout floor with timeout (<= 0 disables the floor
// for this component). Optional RuntimeErrorer and HealthChecker interfaces on c
// are preserved faithfully.
func WithComponentStopTimeout(c Component, timeout time.Duration) Component {
	if c == nil {
		return nil
	}
	base := stopTimeoutBase{Component: c, timeout: timeout}
	re, hasRE := c.(RuntimeErrorer)
	hc, hasHC := c.(HealthChecker)
	switch {
	case hasRE && hasHC:
		return stopTimeoutWithErrAndHealth{stopTimeoutBase: base, re: re, hc: hc}
	case hasRE:
		return stopTimeoutWithErr{stopTimeoutBase: base, re: re}
	case hasHC:
		return stopTimeoutWithHealth{stopTimeoutBase: base, hc: hc}
	default:
		return base
	}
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
	args                   []string
	logger                 *slog.Logger
	healthReg              *health.Registry
	components             []Component
	shutdownFns            []ShutdownFunc
	startupTimeout         time.Duration
	startupTimeoutSet      bool
	shutdownTimeout        time.Duration
	shutdownStepTimeout    time.Duration
	shutdownStepTimeoutSet bool
	drainDelay             time.Duration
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

// SetStartupTimeout overrides the startup timeout for component starts in this run,
// granting component Start calls a fresh timeout budget independent of StartupFunc hooks.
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

// SetShutdownStepTimeout overrides the default per-step shutdown timeout floor
// for this run (<= 0 disables the per-step floor).
func (b *Builder) SetShutdownStepTimeout(d time.Duration) {
	b.shutdownStepTimeout = d
	b.shutdownStepTimeoutSet = true
}

// SetDrainDelay overrides the pre-shutdown readiness drain delay for this run.
func (b *Builder) SetDrainDelay(d time.Duration) {
	b.drainDelay = d
}

// Option configures an App instance.
type Option func(*App)

// App is the core microservice lifecycle kernel.
type App struct {
	name                   string
	displayName            string
	description            string
	serviceUser            string
	workingDir             string
	watchdogInterval       time.Duration
	logger                 *slog.Logger
	components             []Component
	startupFns             []StartupFunc
	shutdownFns            []ShutdownFunc
	startupTimeout         time.Duration
	shutdownTimeout        time.Duration
	shutdownStepTimeout    time.Duration
	shutdownStepTimeoutSet bool
	drainDelay             time.Duration
	host                   Host
	hostSet                bool
	disableCLI             bool
	cliArgs                []string
	cliOutput              io.Writer
	cliDispatch            func(ctx context.Context, cfg osservice.Config, action osservice.Action, out io.Writer) error
	healthReg              *health.Registry
	onReady                func()
	onStopping             func()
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

// WithWorkingDirectory sets the daemon working directory used by OS-service
// installation (systemd/launchd) and Windows SCM runtime startup.
func WithWorkingDirectory(dir string) Option {
	return func(a *App) {
		a.workingDir = dir
	}
}

// WithWatchdogInterval overrides the systemd watchdog heartbeat interval on Linux.
func WithWatchdogInterval(d time.Duration) Option {
	return func(a *App) {
		a.watchdogInterval = d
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

// WithStartupTimeout bounds the startup phase across StartupFunc hooks and
// component Start calls (defaults to 0, meaning bounded only by the parent run
// context). Calling Builder.SetStartupTimeout inside a StartupFunc replaces the
// budget for component starts with a fresh deadline.
func WithStartupTimeout(d time.Duration) Option {
	return func(a *App) {
		a.startupTimeout = d
	}
}

// WithShutdownTimeout bounds reverse-order graceful shutdown across all started components.
// Defaults to 15s. When a per-step floor is enabled (see WithShutdownStepTimeout),
// worst-case shutdown duration is DrainDelay + ShutdownTimeout + N*stepFloor.
func WithShutdownTimeout(d time.Duration) Option {
	return func(a *App) {
		a.shutdownTimeout = d
	}
}

// WithShutdownStepTimeout sets the default per-step timeout floor guaranteed to
// each component Stop(ctx) and OnShutdown hook when earlier steps exhaust the
// shared ShutdownTimeout budget (defaults to min(2s, ShutdownTimeout); <= 0
// disables the floor so ShutdownTimeout acts as a strict hard cap).
func WithShutdownStepTimeout(d time.Duration) Option {
	return func(a *App) {
		a.shutdownStepTimeout = d
		a.shutdownStepTimeoutSet = true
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
		a.hostSet = h != nil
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

// WithOnReady registers a non-blocking hook called once all components have
// started successfully. Panics are recovered and trigger graceful shutdown.
func WithOnReady(fn func()) Option {
	return func(a *App) {
		a.onReady = fn
	}
}

// WithOnStopping registers a non-blocking hook called when shutdown begins,
// prior to DrainDelay and component stops. Panics are recovered so shutdown proceeds.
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
				runHost := newConsoleHost()
				if a.hostSet && a.host != nil {
					runHost = a.host
				}
				return runHost.Run(ctx, func(runCtx context.Context, notify HostNotifier) error {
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
	stepFloor := resolveDefaultStepFloor(a.shutdownTimeout, a.shutdownStepTimeout, a.shutdownStepTimeoutSet)
	totalSteps := len(a.components) + len(a.shutdownFns)
	waitHint := a.drainDelay + a.shutdownTimeout + time.Duration(totalSteps)*stepFloor
	if a.startupTimeout > waitHint {
		waitHint = a.startupTimeout
	}
	return osservice.Config{
		Name:             a.name,
		DisplayName:      a.displayName,
		Description:      a.description,
		WorkingDirectory: a.workingDir,
		User:             a.serviceUser,
		WatchdogInterval: a.watchdogInterval,
		WaitHint:         waitHint,
		Arguments:        args,
	}
}

type runtimeFailure struct {
	name string
	err  error
}

func (a *App) runLifecycleWithArgs(runCtx context.Context, notify HostNotifier, args []string) error {
	b := &Builder{
		args:                   args,
		logger:                 a.logger,
		healthReg:              a.healthReg,
		components:             append([]Component(nil), a.components...),
		shutdownFns:            append([]ShutdownFunc(nil), a.shutdownFns...),
		startupTimeout:         a.startupTimeout,
		shutdownTimeout:        a.shutdownTimeout,
		shutdownStepTimeout:    a.shutdownStepTimeout,
		shutdownStepTimeoutSet: a.shutdownStepTimeoutSet,
		drainDelay:             a.drainDelay,
	}

	hookCtx := runCtx
	var cancelHook context.CancelFunc
	if b.startupTimeout > 0 {
		hookCtx, cancelHook = context.WithTimeout(runCtx, b.startupTimeout)
		defer cancelHook()
	}

	for _, fn := range a.startupFns {
		if err := safeCallStartup(hookCtx, b, fn); err != nil {
			b.logger.Error("startup hook failed; running shutdown hooks", "service", a.name, "error", err)
			startErr := fmt.Errorf("app: startup: %w", err)
			stepFloor := resolveDefaultStepFloor(b.shutdownTimeout, b.shutdownStepTimeout, b.shutdownStepTimeoutSet)
			stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
			defer cancelStop()
			shutdownErr := a.runShutdownHooks(stopCtx, stepFloor, b.logger, b.shutdownFns)
			return errors.Join(startErr, shutdownErr)
		}
	}

	stepFloor := resolveDefaultStepFloor(b.shutdownTimeout, b.shutdownStepTimeout, b.shutdownStepTimeoutSet)

	// Fail fast on duplicate component names before starting workloads so logs
	// and health.Registry checks cannot collide or silently overwrite each other.
	seenNames := make(map[string]struct{}, len(b.components))
	for _, c := range b.components {
		name := c.Name()
		if _, dup := seenNames[name]; dup {
			dupErr := fmt.Errorf("app: duplicate component name %q (use WithName to disambiguate)", name)
			b.logger.Error("duplicate component name; running shutdown hooks", "service", a.name, "component", name)
			stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
			defer cancelStop()
			shutdownErr := a.runShutdownHooks(stopCtx, stepFloor, b.logger, b.shutdownFns)
			return errors.Join(dupErr, shutdownErr)
		}
		seenNames[name] = struct{}{}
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
	var autoRegisteredHealth []string
	unregisterAutoHealth := func() {
		if b.healthReg == nil {
			return
		}
		for _, name := range autoRegisteredHealth {
			b.healthReg.RemoveChecker(name)
		}
	}

	for _, c := range b.components {
		b.logger.Info("starting component", "service", a.name, "component", c.Name())
		err, abandoned := runBounded(compStartCtx, func(ctx context.Context) error {
			return safeComponentStart(ctx, c)
		})
		if err != nil {
			if abandoned {
				b.logger.Error("component start exceeded deadline; abandoning hung Start and rolling back",
					"service", a.name, "component", c.Name(), "error", err)
			} else {
				b.logger.Error("component failed to start; rolling back", "service", a.name, "component", c.Name(), "error", err)
			}
			startErr := fmt.Errorf("app: start component %q: %w", c.Name(), err)
			if b.healthReg != nil {
				b.healthReg.SetReady(false)
			}
			unregisterAutoHealth()
			stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
			defer cancelStop()
			rollbackErr := a.stopComponentsWith(stopCtx, stepFloor, b.logger, started)
			shutdownErr := a.runShutdownHooks(stopCtx, stepFloor, b.logger, b.shutdownFns)
			return errors.Join(startErr, rollbackErr, shutdownErr)
		}
		started = append(started, c)
		if b.healthReg != nil {
			if hc, ok := c.(HealthChecker); ok {
				if b.healthReg.HasReadinessCheck(c.Name()) {
					b.logger.Warn("skipping auto-registration of component health check; readiness check already registered",
						"service", a.name, "component", c.Name())
				} else {
					b.healthReg.AddChecker(c.Name(), hc)
					autoRegisteredHealth = append(autoRegisteredHealth, c.Name())
				}
			}
		}
	}

	var rtErr error
	if runCtx.Err() != nil {
		b.logger.Info("shutdown signal received during startup; skipping ready transition", "service", a.name)
	} else {
		if b.healthReg != nil {
			b.healthReg.SetReady(true)
		}
		if notify != nil {
			notify.Ready()
		}
		if readyErr := safeCallHook("onReady", a.onReady); readyErr != nil {
			b.logger.Error("onReady hook panicked; triggering shutdown", "service", a.name, "error", readyErr)
			rtErr = readyErr
		} else {
			b.logger.Info("service ready", "service", a.name, "components", len(started))
			rtErr = a.waitForShutdown(runCtx, started)
			if rtErr != nil {
				b.logger.Error("component runtime error triggered shutdown", "service", a.name, "error", rtErr)
			} else {
				b.logger.Info("shutdown signal received", "service", a.name)
			}
		}
	}

	if b.healthReg != nil {
		b.healthReg.SetReady(false)
	}
	if notify != nil {
		notify.Stopping()
	}
	var stoppingErr error
	if err := safeCallHook("onStopping", a.onStopping); err != nil {
		b.logger.Error("onStopping hook panicked", "service", a.name, "error", err)
		stoppingErr = err
	}

	if b.drainDelay > 0 {
		b.logger.Info("draining before shutdown", "service", a.name, "delay", b.drainDelay)
		timer := time.NewTimer(b.drainDelay)
		<-timer.C
		timer.Stop()
	}

	stopCtx, cancelStop := newShutdownContext(b.shutdownTimeout)
	defer cancelStop()

	stopErr := a.stopComponentsWith(stopCtx, stepFloor, b.logger, started)
	unregisterAutoHealth()
	if stopErr != nil {
		b.logger.Error("service stopped with errors", "service", a.name, "error", stopErr)
	} else {
		b.logger.Info("service stopped cleanly", "service", a.name)
	}

	shutdownErr := a.runShutdownHooks(stopCtx, stepFloor, b.logger, b.shutdownFns)
	return errors.Join(rtErr, stoppingErr, stopErr, shutdownErr)
}

func safeCallHook(name string, fn func()) (err error) {
	if fn == nil {
		return nil
	}
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("app: %s hook panicked: %v\n%s", name, rec, debug.Stack())
		}
	}()
	fn()
	return nil
}

func runBounded(ctx context.Context, fn func(context.Context) error) (error, bool) {
	done := make(chan error, 1)
	go func() {
		done <- fn(ctx)
	}()
	select {
	case err := <-done:
		return err, false
	case <-ctx.Done():
		select {
		case err := <-done:
			return err, false
		default:
			return ctx.Err(), true
		}
	}
}

func safeCallStartup(ctx context.Context, b *Builder, fn StartupFunc) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("startup hook panicked: %v\n%s", rec, debug.Stack())
		}
	}()
	return fn(ctx, b)
}

func safeComponentStart(ctx context.Context, c Component) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic in Start: %v\n%s", rec, debug.Stack())
		}
	}()
	return c.Start(ctx)
}

func safeComponentStop(ctx context.Context, c Component) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic in Stop: %v\n%s", rec, debug.Stack())
		}
	}()
	return c.Stop(ctx)
}

func safeCallShutdown(ctx context.Context, fn ShutdownFunc) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("shutdown hook panicked: %v\n%s", rec, debug.Stack())
		}
	}()
	return fn(ctx)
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

func resolveDefaultStepFloor(shutdownTimeout, stepTimeout time.Duration, stepSet bool) time.Duration {
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	if stepSet {
		if stepTimeout <= 0 {
			return 0
		}
		return stepTimeout
	}
	if shutdownTimeout < defaultShutdownStepTimeout {
		return shutdownTimeout
	}
	return defaultShutdownStepTimeout
}

func stepShutdownContext(sharedCtx context.Context, floor time.Duration) (context.Context, context.CancelFunc) {
	if floor <= 0 {
		return sharedCtx, func() {}
	}
	if dl, ok := sharedCtx.Deadline(); ok && sharedCtx.Err() == nil {
		if time.Until(dl) >= floor {
			return sharedCtx, func() {}
		}
	}
	return context.WithTimeout(context.Background(), floor)
}

func (a *App) stopComponentsWith(stopCtx context.Context, defaultFloor time.Duration, logger *slog.Logger, started []Component) error {
	if len(started) == 0 {
		return nil
	}

	var errs []error
	for i := len(started) - 1; i >= 0; i-- {
		c := started[i]
		floor := defaultFloor
		if stp, ok := c.(StopTimeoutProvider); ok {
			override := stp.StopTimeout()
			if override <= 0 {
				floor = 0
			} else {
				floor = override
			}
		}
		stepCtx, cancelStep := stepShutdownContext(stopCtx, floor)
		logger.Info("stopping component", "service", a.name, "component", c.Name())
		err, abandoned := runBounded(stepCtx, func(ctx context.Context) error {
			return safeComponentStop(ctx, c)
		})
		cancelStep()
		if err != nil {
			if abandoned {
				logger.Error("component stop exceeded deadline; abandoning hung Stop",
					"service", a.name, "component", c.Name(), "error", err)
			} else {
				logger.Error("component stop failed", "service", a.name, "component", c.Name(), "error", err)
			}
			errs = append(errs, fmt.Errorf("app: stop component %q: %w", c.Name(), err))
		}
	}
	return errors.Join(errs...)
}

func (a *App) runShutdownHooks(stopCtx context.Context, defaultFloor time.Duration, logger *slog.Logger, hooks []ShutdownFunc) error {
	if len(hooks) == 0 {
		return nil
	}

	var errs []error
	for i := len(hooks) - 1; i >= 0; i-- {
		stepCtx, cancelStep := stepShutdownContext(stopCtx, defaultFloor)
		err, abandoned := runBounded(stepCtx, func(ctx context.Context) error {
			return safeCallShutdown(ctx, hooks[i])
		})
		cancelStep()
		if err != nil {
			if abandoned {
				logger.Error("shutdown hook exceeded deadline; abandoning hung hook",
					"service", a.name, "error", err)
			} else {
				logger.Error("shutdown hook failed", "service", a.name, "error", err)
			}
			errs = append(errs, fmt.Errorf("app: shutdown: %w", err))
		}
	}
	return errors.Join(errs...)
}
