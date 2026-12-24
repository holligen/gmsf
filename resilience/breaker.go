package resilience

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrCircuitOpen is returned when the circuit breaker rejects a call in the Open state
// (or when HalfOpen concurrency is saturated).
var ErrCircuitOpen = errors.New("resilience: circuit breaker is open")

// State represents the current state of a CircuitBreaker.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// BreakerConfig holds pure, serializable configuration for a CircuitBreaker.
// Zero fields inherit defaults from DefaultBreakerConfig().
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive failures in Closed state before opening (default 5).
	FailureThreshold int `yaml:"failure_threshold" json:"failure_threshold" env:"FAILURE_THRESHOLD"`
	// SuccessThreshold is the number of consecutive successes in HalfOpen state to close (default 2).
	SuccessThreshold int `yaml:"success_threshold" json:"success_threshold" env:"SUCCESS_THRESHOLD"`
	// OpenTimeout is how long the breaker remains Open before allowing HalfOpen probes (default 30s).
	OpenTimeout time.Duration `yaml:"open_timeout" json:"open_timeout" env:"OPEN_TIMEOUT"`
	// MaxHalfOpen limits concurrent probe requests in HalfOpen state (default 1).
	MaxHalfOpen int `yaml:"max_half_open" json:"max_half_open" env:"MAX_HALF_OPEN"`
}

// DefaultBreakerConfig returns sensible circuit breaker defaults.
func DefaultBreakerConfig() BreakerConfig {
	return BreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		OpenTimeout:      30 * time.Second,
		MaxHalfOpen:      1,
	}
}

// Validate checks BreakerConfig fields for negative values.
func (c BreakerConfig) Validate() error {
	if c.FailureThreshold < 0 {
		return fmt.Errorf("resilience: breaker failure_threshold must be >= 0, got %d", c.FailureThreshold)
	}
	if c.SuccessThreshold < 0 {
		return fmt.Errorf("resilience: breaker success_threshold must be >= 0, got %d", c.SuccessThreshold)
	}
	if c.OpenTimeout < 0 {
		return fmt.Errorf("resilience: breaker open_timeout must be >= 0, got %v", c.OpenTimeout)
	}
	if c.MaxHalfOpen < 0 {
		return fmt.Errorf("resilience: breaker max_half_open must be >= 0, got %d", c.MaxHalfOpen)
	}
	return nil
}

func (c BreakerConfig) normalized() BreakerConfig {
	def := DefaultBreakerConfig()
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = def.FailureThreshold
	}
	if c.SuccessThreshold <= 0 {
		c.SuccessThreshold = def.SuccessThreshold
	}
	if c.OpenTimeout <= 0 {
		c.OpenTimeout = def.OpenTimeout
	}
	if c.MaxHalfOpen <= 0 {
		c.MaxHalfOpen = def.MaxHalfOpen
	}
	return c
}

// BreakerOption customizes behavioral hooks on a CircuitBreaker.
type BreakerOption func(*breakerOptions)

type breakerOptions struct {
	isFailure     func(error) bool
	onStateChange func(from, to State)
}

// WithIsFailure classifies whether err counts as a circuit failure (default err != nil).
func WithIsFailure(fn func(error) bool) BreakerOption {
	return func(o *breakerOptions) {
		o.isFailure = fn
	}
}

// WithOnStateChange registers a hook invoked whenever the breaker transitions states.
func WithOnStateChange(fn func(from, to State)) BreakerOption {
	return func(o *breakerOptions) {
		o.onStateChange = fn
	}
}

type stateTransition struct {
	from State
	to   State
}

// CircuitBreaker protects downstream dependencies by tripping Open after repeated failures.
type CircuitBreaker struct {
	isFailure     func(error) bool
	onStateChange func(from, to State)
	nowFn         func() time.Time

	mu                  sync.Mutex
	cfg                 BreakerConfig
	state               State
	generation          uint64
	consecutiveFailures int
	consecutiveSuccess  int
	openedAt            time.Time
	halfOpenInFlight    int
	transitionQueue     []stateTransition
	notifyActive        bool
}

// NewCircuitBreaker constructs a CircuitBreaker initialized in StateClosed.
func NewCircuitBreaker(cfg BreakerConfig, opts ...BreakerOption) (*CircuitBreaker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	bo := breakerOptions{
		isFailure: func(err error) bool { return err != nil },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&bo)
		}
	}
	if bo.isFailure == nil {
		bo.isFailure = func(err error) bool { return err != nil }
	}
	return &CircuitBreaker{
		isFailure:     bo.isFailure,
		onStateChange: bo.onStateChange,
		nowFn:         time.Now,
		cfg:           cfg.normalized(),
		state:         StateClosed,
	}, nil
}

// Config returns the currently active normalized BreakerConfig.
func (cb *CircuitBreaker) Config() BreakerConfig {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.cfg
}

func (cb *CircuitBreaker) enqueueTransitionLocked(from, to State) bool {
	if cb.onStateChange == nil {
		return false
	}
	cb.transitionQueue = append(cb.transitionQueue, stateTransition{from: from, to: to})
	if cb.notifyActive {
		return false
	}
	cb.notifyActive = true
	return true
}

func (cb *CircuitBreaker) drainTransitions() {
	var cleanExit bool
	defer func() {
		if !cleanExit {
			cb.mu.Lock()
			cb.notifyActive = false
			cb.mu.Unlock()
		}
	}()

	for {
		cb.mu.Lock()
		if len(cb.transitionQueue) == 0 {
			cb.transitionQueue = nil
			cb.notifyActive = false
			cleanExit = true
			cb.mu.Unlock()
			return
		}
		item := cb.transitionQueue[0]
		cb.transitionQueue = cb.transitionQueue[1:]
		cb.mu.Unlock()

		cb.onStateChange(item.from, item.to)
	}
}

// Reconfigure atomically updates the circuit breaker's thresholds and timeouts.
// If current consecutive failure/success counts already satisfy newly lowered
// thresholds, the state transitions immediately.
func (cb *CircuitBreaker) Reconfigure(cfg BreakerConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	norm := cfg.normalized()

	cb.mu.Lock()
	cb.cfg = norm
	var shouldDrain bool
	switch cb.state {
	case StateClosed:
		if cb.consecutiveFailures >= cb.cfg.FailureThreshold {
			cb.state = StateOpen
			cb.generation++
			cb.openedAt = cb.nowFn()
			cb.consecutiveFailures = 0
			shouldDrain = cb.enqueueTransitionLocked(StateClosed, StateOpen)
		}
	case StateHalfOpen:
		if cb.consecutiveSuccess >= cb.cfg.SuccessThreshold {
			cb.state = StateClosed
			cb.generation++
			cb.consecutiveSuccess = 0
			cb.openedAt = time.Time{}
			shouldDrain = cb.enqueueTransitionLocked(StateHalfOpen, StateClosed)
		}
	}
	cb.mu.Unlock()

	if shouldDrain {
		cb.drainTransitions()
	}
	return nil
}

// State returns the current breaker state (accounting for OpenTimeout expiry).
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateOpen && cb.nowFn().Sub(cb.openedAt) >= cb.cfg.OpenTimeout {
		return StateHalfOpen
	}
	return cb.state
}

// Reset forces the circuit breaker back to StateClosed and clears counters.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	prev := cb.state
	cb.state = StateClosed
	cb.generation++
	cb.consecutiveFailures = 0
	cb.consecutiveSuccess = 0
	cb.halfOpenInFlight = 0
	cb.openedAt = time.Time{}
	var shouldDrain bool
	if prev != StateClosed {
		shouldDrain = cb.enqueueTransitionLocked(prev, StateClosed)
	}
	cb.mu.Unlock()

	if shouldDrain {
		cb.drainTransitions()
	}
}

// Execute runs fn if the circuit permits it, recording the outcome to update breaker state.
// If fn panics, Execute records a failure (releasing any HalfOpen probe slot) before re-panicking.
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func(ctx context.Context) error) error {
	if fn == nil {
		return errors.New("resilience: circuit breaker function must not be nil")
	}

	gen, isHalfOpen, err := cb.beforeCall()
	if err != nil {
		return err
	}

	var completed bool
	defer func() {
		if !completed {
			cb.afterCall(gen, isHalfOpen, true)
		}
	}()

	callErr := fn(ctx)
	completed = true
	cb.afterCall(gen, isHalfOpen, cb.isFailure(callErr))
	return callErr
}

func (cb *CircuitBreaker) beforeCall() (uint64, bool, error) {
	cb.mu.Lock()
	switch cb.state {
	case StateClosed:
		gen := cb.generation
		cb.mu.Unlock()
		return gen, false, nil
	case StateOpen:
		if cb.nowFn().Sub(cb.openedAt) < cb.cfg.OpenTimeout {
			cb.mu.Unlock()
			return 0, false, ErrCircuitOpen
		}
		cb.state = StateHalfOpen
		cb.generation++
		gen := cb.generation
		cb.consecutiveSuccess = 0
		cb.halfOpenInFlight = 1
		shouldDrain := cb.enqueueTransitionLocked(StateOpen, StateHalfOpen)
		cb.mu.Unlock()
		if shouldDrain {
			cb.drainTransitions()
		}
		return gen, true, nil
	case StateHalfOpen:
		if cb.halfOpenInFlight >= cb.cfg.MaxHalfOpen {
			cb.mu.Unlock()
			return 0, false, ErrCircuitOpen
		}
		cb.halfOpenInFlight++
		gen := cb.generation
		cb.mu.Unlock()
		return gen, true, nil
	default:
		gen := cb.generation
		cb.mu.Unlock()
		return gen, false, nil
	}
}

func (cb *CircuitBreaker) afterCall(callGen uint64, wasHalfOpen bool, failed bool) {
	cb.mu.Lock()
	if callGen != cb.generation {
		cb.mu.Unlock()
		return
	}
	var shouldDrain bool

	if wasHalfOpen && cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}

	if failed {
		cb.consecutiveSuccess = 0
		switch cb.state {
		case StateClosed:
			cb.consecutiveFailures++
			if cb.consecutiveFailures >= cb.cfg.FailureThreshold {
				cb.state = StateOpen
				cb.generation++
				cb.openedAt = cb.nowFn()
				cb.consecutiveFailures = 0
				shouldDrain = cb.enqueueTransitionLocked(StateClosed, StateOpen)
			}
		case StateHalfOpen:
			cb.state = StateOpen
			cb.generation++
			cb.openedAt = cb.nowFn()
			shouldDrain = cb.enqueueTransitionLocked(StateHalfOpen, StateOpen)
		}
	} else {
		cb.consecutiveFailures = 0
		if cb.state == StateHalfOpen {
			cb.consecutiveSuccess++
			if cb.consecutiveSuccess >= cb.cfg.SuccessThreshold {
				cb.state = StateClosed
				cb.generation++
				cb.consecutiveSuccess = 0
				cb.openedAt = time.Time{}
				shouldDrain = cb.enqueueTransitionLocked(StateHalfOpen, StateClosed)
			}
		}
	}
	cb.mu.Unlock()

	if shouldDrain {
		cb.drainTransitions()
	}
}
