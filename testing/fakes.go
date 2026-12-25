package gmsftest

import (
	"context"
	"errors"
	"sync"

	"github.com/holligen/gmsf/app"
	"github.com/holligen/gmsf/health"
)

var (
	_ app.Component      = (*FakeComponent)(nil)
	_ app.RuntimeErrorer = (*FakeComponent)(nil)
	_ app.HealthChecker  = (*FakeComponent)(nil)
	_ health.Checker     = (*FakeHealthChecker)(nil)
)

// FakeComponentOption configures a FakeComponent test fixture.
type FakeComponentOption func(*FakeComponent)

// WithOnStart registers a custom Start hook on a FakeComponent.
func WithOnStart(fn func(ctx context.Context) error) FakeComponentOption {
	return func(c *FakeComponent) {
		c.onStart = fn
	}
}

// WithOnStop registers a custom Stop hook on a FakeComponent.
func WithOnStop(fn func(ctx context.Context) error) FakeComponentOption {
	return func(c *FakeComponent) {
		c.onStop = fn
	}
}

// WithOnHealthCheck registers a custom CheckHealth hook on a FakeComponent.
func WithOnHealthCheck(fn func(ctx context.Context) error) FakeComponentOption {
	return func(c *FakeComponent) {
		c.onHealth = fn
	}
}

// FakeComponent is a thread-safe spy/stub implementing app.Component,
// app.RuntimeErrorer, and app.HealthChecker for lifecycle and failure tests.
type FakeComponent struct {
	name     string
	onStart  func(ctx context.Context) error
	onStop   func(ctx context.Context) error
	onHealth func(ctx context.Context) error
	errCh    chan error

	mu         sync.Mutex
	startCount int
	stopCount  int
	healthErr  error
}

// NewFakeComponent creates a FakeComponent with the given name and optional hooks.
func NewFakeComponent(name string, opts ...FakeComponentOption) *FakeComponent {
	if name == "" {
		name = "fake-component"
	}
	c := &FakeComponent{
		name:  name,
		errCh: make(chan error, 1),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// Name returns the component name.
func (c *FakeComponent) Name() string {
	return c.name
}

// Start increments StartCount, drains any stale buffered runtime error from a
// prior run, and executes any configured OnStart hook.
func (c *FakeComponent) Start(ctx context.Context) error {
	c.mu.Lock()
	c.startCount++
	fn := c.onStart
	c.mu.Unlock()

drain:
	for {
		select {
		case <-c.errCh:
		default:
			break drain
		}
	}

	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// Stop increments StopCount and executes any configured OnStop hook.
func (c *FakeComponent) Stop(ctx context.Context) error {
	c.mu.Lock()
	c.stopCount++
	fn := c.onStop
	c.mu.Unlock()

	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// Err returns the RuntimeErrorer channel monitored by app.App.
func (c *FakeComponent) Err() <-chan error {
	return c.errCh
}

// FailRuntime pushes a fatal runtime error onto Err() so the App initiates
// emergency graceful shutdown.
func (c *FakeComponent) FailRuntime(err error) {
	if err == nil {
		return
	}
	select {
	case c.errCh <- err:
	default:
	}
}

// CheckHealth returns any configured health error or invokes OnHealthCheck.
func (c *FakeComponent) CheckHealth(ctx context.Context) error {
	c.mu.Lock()
	err := c.healthErr
	fn := c.onHealth
	c.mu.Unlock()

	if err != nil {
		return err
	}
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// SetHealthError sets or clears the static error returned by CheckHealth.
func (c *FakeComponent) SetHealthError(err error) {
	c.mu.Lock()
	c.healthErr = err
	c.mu.Unlock()
}

// Started reports whether Start was called at least once.
func (c *FakeComponent) Started() bool {
	return c.StartCount() > 0
}

// Stopped reports whether Stop was called at least once.
func (c *FakeComponent) Stopped() bool {
	return c.StopCount() > 0
}

// StartCount returns how many times Start has been invoked.
func (c *FakeComponent) StartCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.startCount
}

// StopCount returns how many times Stop has been invoked.
func (c *FakeComponent) StopCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopCount
}

// ErrFakeUnhealthy is the default error used when FakeHealthChecker.SetHealthy(false) is called.
var ErrFakeUnhealthy = errors.New("gmsftest: fake dependency unhealthy")

// FakeHealthChecker is a thread-safe health.Checker test double whose health
// status can be toggled dynamically at runtime.
type FakeHealthChecker struct {
	mu    sync.Mutex
	err   error
	calls int
}

// NewFakeHealthChecker constructs a FakeHealthChecker that starts healthy.
func NewFakeHealthChecker() *FakeHealthChecker {
	return &FakeHealthChecker{}
}

// CheckHealth records the probe call and returns the current error (nil when healthy).
func (f *FakeHealthChecker) CheckHealth(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.err
}

// SetError sets the exact error returned by subsequent CheckHealth calls (nil for healthy).
func (f *FakeHealthChecker) SetError(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

// SetHealthy toggles between nil (healthy) and ErrFakeUnhealthy (unhealthy).
func (f *FakeHealthChecker) SetHealthy(healthy bool) {
	if healthy {
		f.SetError(nil)
		return
	}
	f.SetError(ErrFakeUnhealthy)
}

// Calls returns the number of times CheckHealth was invoked.
func (f *FakeHealthChecker) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}
