package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// RetryConfig holds pure, serializable exponential backoff settings for Retryer and Do.
// Zero fields inherit defaults from DefaultRetryConfig().
type RetryConfig struct {
	// MaxAttempts is the total number of attempts including the initial call (default 3).
	MaxAttempts int `yaml:"max_attempts" json:"max_attempts" env:"MAX_ATTEMPTS"`
	// InitialInterval is the base delay before the second attempt (default 100ms).
	InitialInterval time.Duration `yaml:"initial_interval" json:"initial_interval" env:"INITIAL_INTERVAL"`
	// MaxInterval caps the computed backoff delay (default 5s).
	MaxInterval time.Duration `yaml:"max_interval" json:"max_interval" env:"MAX_INTERVAL"`
	// Multiplier scales the backoff interval after each failed attempt (default 2.0).
	Multiplier float64 `yaml:"multiplier" json:"multiplier" env:"MULTIPLIER"`
	// Jitter adds uniform random jitter in [0, delay*Jitter) (0..1, default 0.2).
	Jitter float64 `yaml:"jitter" json:"jitter" env:"JITTER"`
}

// DefaultRetryConfig returns balanced exponential backoff defaults.
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     5 * time.Second,
		Multiplier:      2.0,
		Jitter:          0.2,
	}
}

// Validate checks RetryConfig values for invalid ranges.
func (c RetryConfig) Validate() error {
	if c.MaxAttempts < 0 {
		return fmt.Errorf("resilience: retry max_attempts must be >= 0, got %d", c.MaxAttempts)
	}
	if c.InitialInterval < 0 {
		return fmt.Errorf("resilience: retry initial_interval must be >= 0, got %v", c.InitialInterval)
	}
	if c.MaxInterval < 0 {
		return fmt.Errorf("resilience: retry max_interval must be >= 0, got %v", c.MaxInterval)
	}
	if c.MaxInterval > 0 && c.InitialInterval > 0 && c.MaxInterval < c.InitialInterval {
		return fmt.Errorf("resilience: retry max_interval (%v) must be >= initial_interval (%v)", c.MaxInterval, c.InitialInterval)
	}
	if math.IsNaN(c.Multiplier) || math.IsInf(c.Multiplier, 0) || c.Multiplier < 0 {
		return fmt.Errorf("resilience: retry multiplier must be a finite number >= 0, got %v", c.Multiplier)
	}
	if math.IsNaN(c.Jitter) || math.IsInf(c.Jitter, 0) || c.Jitter < 0 || c.Jitter > 1 {
		return fmt.Errorf("resilience: retry jitter must be in [0, 1], got %v", c.Jitter)
	}
	return nil
}

func (c RetryConfig) normalized() RetryConfig {
	def := DefaultRetryConfig()
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = def.MaxAttempts
	}
	origInitial := c.InitialInterval
	origMax := c.MaxInterval
	if c.InitialInterval <= 0 {
		c.InitialInterval = def.InitialInterval
	}
	if c.MaxInterval <= 0 {
		c.MaxInterval = def.MaxInterval
	}
	if c.MaxInterval < c.InitialInterval {
		if origInitial <= 0 && origMax > 0 {
			c.InitialInterval = c.MaxInterval
		} else {
			c.MaxInterval = c.InitialInterval
		}
	}
	if c.Multiplier <= 0 {
		c.Multiplier = def.Multiplier
	}
	if c.Jitter < 0 {
		c.Jitter = 0
	}
	if c.Jitter > 1 {
		c.Jitter = 1
	}
	return c
}

// RetryOption customizes retry classification behavior.
type RetryOption func(*retryOptions)

type retryOptions struct {
	retryIf func(error) bool
}

// WithRetryIf overrides the predicate deciding whether an error is retryable.
// When unset, all non-nil errors except Permanent(err), context.Canceled, and
// context.DeadlineExceeded are retried.
func WithRetryIf(fn func(error) bool) RetryOption {
	return func(o *retryOptions) {
		o.retryIf = fn
	}
}

// Retryer holds a hot-reloadable RetryConfig for repeated operations.
type Retryer struct {
	cfg     atomic.Pointer[RetryConfig]
	retryIf func(error) bool
}

// NewRetryer constructs a thread-safe, hot-reloadable Retryer from cfg.
func NewRetryer(cfg RetryConfig, opts ...RetryOption) (*Retryer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	ro := retryOptions{retryIf: defaultRetryIf}
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}
	if ro.retryIf == nil {
		ro.retryIf = defaultRetryIf
	}
	norm := cfg.normalized()
	r := &Retryer{retryIf: ro.retryIf}
	r.cfg.Store(&norm)
	return r, nil
}

// Config returns the currently active normalized RetryConfig.
func (r *Retryer) Config() RetryConfig {
	if p := r.cfg.Load(); p != nil {
		return *p
	}
	return DefaultRetryConfig()
}

// Reconfigure atomically updates the retry policy for subsequent Do calls.
func (r *Retryer) Reconfigure(cfg RetryConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	norm := cfg.normalized()
	r.cfg.Store(&norm)
	return nil
}

// Do invokes fn using the Retryer's current hot-reloadable configuration.
func (r *Retryer) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	_, err := DoRetryerValue(ctx, r, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	})
	return err
}

// DoRetryerValue invokes fn using r's current configuration and returns its typed value.
func DoRetryerValue[T any](ctx context.Context, r *Retryer, fn func(ctx context.Context) (T, error)) (T, error) {
	if r == nil {
		var zero T
		return zero, errors.New("resilience: retryer must not be nil")
	}
	return doValueWith(ctx, r.Config(), r.retryIf, fn)
}

type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent wraps err so Do / DoValue stops retrying immediately and returns err.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

func defaultRetryIf(err error) bool {
	if err == nil {
		return false
	}
	var perm *permanentError
	if errors.As(err, &perm) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

// Do invokes fn up to cfg.MaxAttempts times with exponential backoff and jitter.
// It stops early when fn succeeds, ctx is cancelled, or the error is non-retryable.
func Do(ctx context.Context, cfg RetryConfig, fn func(ctx context.Context) error, opts ...RetryOption) error {
	_, err := DoValue(ctx, cfg, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	}, opts...)
	return err
}

// DoValue invokes fn up to cfg.MaxAttempts times and returns its result or final error.
func DoValue[T any](ctx context.Context, cfg RetryConfig, fn func(ctx context.Context) (T, error), opts ...RetryOption) (T, error) {
	var zero T
	if err := cfg.Validate(); err != nil {
		return zero, err
	}
	ro := retryOptions{retryIf: defaultRetryIf}
	for _, opt := range opts {
		if opt != nil {
			opt(&ro)
		}
	}
	if ro.retryIf == nil {
		ro.retryIf = defaultRetryIf
	}
	return doValueWith(ctx, cfg.normalized(), ro.retryIf, fn)
}

func doValueWith[T any](ctx context.Context, cfg RetryConfig, retryIf func(error) bool, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if fn == nil {
		return zero, errors.New("resilience: retry function must not be nil")
	}

	var lastErr error
	for attempt := 0; attempt < cfg.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}

		val, err := fn(ctx)
		if err == nil {
			return val, nil
		}

		var perm *permanentError
		if errors.As(err, &perm) {
			return zero, perm.err
		}
		lastErr = err

		if attempt+1 >= cfg.MaxAttempts || !retryIf(err) {
			return zero, lastErr
		}

		delay := backoffDelay(cfg, attempt)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
	}
	return zero, lastErr
}

func backoffDelay(cfg RetryConfig, attempt int) time.Duration {
	scaled := float64(cfg.InitialInterval) * math.Pow(cfg.Multiplier, float64(attempt))
	if scaled > float64(cfg.MaxInterval) || math.IsInf(scaled, 0) || math.IsNaN(scaled) || scaled < 0 {
		scaled = float64(cfg.MaxInterval)
	}
	delay := time.Duration(scaled)
	if cfg.Jitter > 0 && delay > 0 {
		maxJ := int64(float64(delay) * cfg.Jitter)
		if maxJ > 0 {
			// Keep jittered backoff strictly within [0, cfg.MaxInterval] without
			// collapsing random de-correlation once delay reaches MaxInterval.
			base := delay
			if int64(cfg.MaxInterval)-int64(base) < maxJ {
				base = cfg.MaxInterval - time.Duration(maxJ)
				if base < 0 {
					base = 0
					maxJ = int64(cfg.MaxInterval)
				}
			}
			if maxJ > 0 {
				delay = base + time.Duration(rand.Int64N(maxJ))
			}
		}
	}
	if delay > cfg.MaxInterval {
		delay = cfg.MaxInterval
	}
	return delay
}
