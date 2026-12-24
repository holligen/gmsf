package resilience

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// ErrRateLimited is returned by helpers when a non-blocking rate limit check fails.
var ErrRateLimited = errors.New("resilience: rate limit exceeded")

const maxSafeBurst int64 = 1 << 50

// RateLimitConfig configures a token-bucket RateLimiter.
type RateLimitConfig struct {
	RPS   float64 `yaml:"rps" json:"rps" env:"RPS"`
	Burst int     `yaml:"burst" json:"burst" env:"BURST"`
}

// DefaultRateLimitConfig returns sensible token-bucket rate limiter defaults.
func DefaultRateLimitConfig() RateLimitConfig {
	return RateLimitConfig{
		RPS:   100,
		Burst: 200,
	}
}

// Validate checks RateLimitConfig values for validity.
func (c RateLimitConfig) Validate() error {
	if math.IsNaN(c.RPS) || math.IsInf(c.RPS, 0) || c.RPS <= 0 {
		return fmt.Errorf("resilience: rps must be a finite number > 0, got %v", c.RPS)
	}
	if c.Burst < 1 || int64(c.Burst) > maxSafeBurst {
		return fmt.Errorf("resilience: burst must be in [1, %d], got %d", maxSafeBurst, c.Burst)
	}
	return nil
}

// RateLimiter implements a thread-safe pure-Go token-bucket rate limiter.
type RateLimiter struct {
	nowFn func() time.Time

	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  int
	tokens float64
	last   time.Time
}

// NewRateLimiter constructs a token-bucket RateLimiter from cfg (starting full).
func NewRateLimiter(cfg RateLimitConfig) (*RateLimiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	now := time.Now()
	return &RateLimiter{
		nowFn:  time.Now,
		rate:   cfg.RPS,
		burst:  cfg.Burst,
		tokens: float64(cfg.Burst),
		last:   now,
	}, nil
}

// Reconfigure dynamically updates the token refill rate and maximum burst size.
// Existing accrued tokens are preserved up to the new burst cap.
func (rl *RateLimiter) Reconfigure(cfg RateLimitConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.refillLocked(rl.nowFn())
	rl.rate = cfg.RPS
	rl.burst = cfg.Burst
	if rl.tokens > float64(rl.burst) {
		rl.tokens = float64(rl.burst)
	}
	return nil
}

// Config returns the currently active RateLimitConfig.
func (rl *RateLimiter) Config() RateLimitConfig {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	return RateLimitConfig{
		RPS:   rl.rate,
		Burst: rl.burst,
	}
}

// Allow reports whether 1 token is available and consumes it immediately.
func (rl *RateLimiter) Allow() bool {
	return rl.AllowN(1)
}

// AllowN reports whether n tokens are available and consumes them immediately.
func (rl *RateLimiter) AllowN(n int) bool {
	if n <= 0 {
		return true
	}
	rl.mu.Lock()
	defer rl.mu.Unlock()

	rl.refillLocked(rl.nowFn())
	need := float64(n)
	if rl.tokens >= need {
		rl.tokens -= need
		return true
	}
	return false
}

// Wait blocks in FIFO order until 1 token is reserved and available or ctx is cancelled.
func (rl *RateLimiter) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	rl.mu.Lock()
	now := rl.nowFn()
	rl.refillLocked(now)
	if rl.tokens >= 1.0 {
		rl.tokens -= 1.0
		rl.mu.Unlock()
		return nil
	}

	deficit := 1.0 - rl.tokens
	rate := rl.rate
	waitNs := (deficit / rate) * float64(time.Second)
	var waitDur time.Duration
	const maxDurationFloat = float64(math.MaxInt64)
	if math.IsNaN(waitNs) || math.IsInf(waitNs, 0) || waitNs >= maxDurationFloat {
		rl.mu.Unlock()
		// Wait time exceeds representable time.Duration; block until ctx cancels.
		<-ctx.Done()
		return ctx.Err()
	}
	waitDur = time.Duration(math.Ceil(waitNs))
	// Reserve the token now so concurrent Wait/Allow callers queue in FIFO order
	// without thundering-herd wakeups or starvation.
	rl.tokens -= 1.0
	rl.mu.Unlock()

	if waitDur <= 0 {
		return nil
	}

	timer := time.NewTimer(waitDur)
	select {
	case <-ctx.Done():
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		// Refund the unelapsed share of the reserved token on cancellation.
		rl.mu.Lock()
		cancelNow := rl.nowFn()
		rl.refillLocked(cancelNow)
		elapsed := cancelNow.Sub(now)
		if elapsed < waitDur {
			remaining := waitDur - elapsed
			refund := remaining.Seconds() * rl.rate
			if refund > 1.0 {
				refund = 1.0
			}
			if refund > 0 {
				rl.tokens += refund
				if rl.tokens > float64(rl.burst) {
					rl.tokens = float64(rl.burst)
				}
			}
		}
		rl.mu.Unlock()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (rl *RateLimiter) refillLocked(now time.Time) {
	if now.After(rl.last) {
		elapsed := now.Sub(rl.last).Seconds()
		rl.tokens += elapsed * rl.rate
		maxTokens := float64(rl.burst)
		if rl.tokens > maxTokens {
			rl.tokens = maxTokens
		}
		rl.last = now
	}
}
