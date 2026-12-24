package resilience

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetrySucceedsAfterTransientFailures(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	cfg := RetryConfig{
		MaxAttempts:     4,
		InitialInterval: 5 * time.Millisecond,
		MaxInterval:     20 * time.Millisecond,
		Multiplier:      2.0,
		Jitter:          0.1,
	}

	val, err := DoValue(context.Background(), cfg, func(ctx context.Context) (string, error) {
		if attempts.Add(1) < 3 {
			return "", errors.New("temporary")
		}
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("DoValue unexpected error: %v", err)
	}
	if val != "ok" {
		t.Fatalf("val = %q, want %q", val, "ok")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}

func TestRetryerReconfigureAndValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewRetryer(RetryConfig{Jitter: 1.5}); err == nil {
		t.Fatal("expected error for jitter > 1")
	}
	if _, err := NewRetryer(RetryConfig{InitialInterval: 10 * time.Second, MaxInterval: time.Second}); err == nil {
		t.Fatal("expected error when max_interval < initial_interval")
	}

	retryer, err := NewRetryer(RetryConfig{
		MaxAttempts:     2,
		InitialInterval: 2 * time.Millisecond,
		MaxInterval:     10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRetryer: %v", err)
	}

	var calls atomic.Int32
	_ = retryer.Do(context.Background(), func(context.Context) error {
		calls.Add(1)
		return errors.New("fail")
	})
	if calls.Load() != 2 {
		t.Fatalf("expected 2 attempts initially, got %d", calls.Load())
	}

	if err := retryer.Reconfigure(RetryConfig{MaxAttempts: -1}); err == nil {
		t.Fatal("expected error for negative max_attempts")
	}
	if retryer.Config().MaxAttempts != 2 {
		t.Fatalf("expected previous MaxAttempts=2 preserved on failed Reconfigure, got %d", retryer.Config().MaxAttempts)
	}

	if err := retryer.Reconfigure(RetryConfig{
		MaxAttempts:     4,
		InitialInterval: 2 * time.Millisecond,
		MaxInterval:     10 * time.Millisecond,
	}); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	calls.Store(0)
	_ = retryer.Do(context.Background(), func(context.Context) error {
		calls.Add(1)
		return errors.New("fail")
	})
	if calls.Load() != 4 {
		t.Fatalf("expected 4 attempts after Reconfigure, got %d", calls.Load())
	}
}

func TestRetryStopsOnPermanentErrorAndContextCancel(t *testing.T) {
	t.Parallel()

	var attempts atomic.Int32
	sentinel := errors.New("bad request")
	err := Do(context.Background(), RetryConfig{
		MaxAttempts:     5,
		InitialInterval: 5 * time.Millisecond,
	}, func(ctx context.Context) error {
		attempts.Add(1)
		return Permanent(sentinel)
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected 1 attempt on Permanent error, got %d", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = Do(ctx, RetryConfig{
		MaxAttempts:     10,
		InitialInterval: 50 * time.Millisecond,
	}, func(ctx context.Context) error {
		return errors.New("keep failing")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}

func TestCircuitBreakerStateTransitionsAndReconfigure(t *testing.T) {
	t.Parallel()

	if _, err := NewCircuitBreaker(BreakerConfig{FailureThreshold: -1}); err == nil {
		t.Fatal("expected error for negative failure_threshold")
	}

	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	var transitions []string

	cb, err := NewCircuitBreaker(
		BreakerConfig{
			FailureThreshold: 2,
			SuccessThreshold: 2,
			OpenTimeout:      10 * time.Second,
			MaxHalfOpen:      1,
		},
		WithOnStateChange(func(from, to State) {
			transitions = append(transitions, from.String()+"->"+to.String())
		}),
	)
	if err != nil {
		t.Fatalf("NewCircuitBreaker: %v", err)
	}
	cb.nowFn = func() time.Time { return now }

	fail := func(context.Context) error { return errors.New("boom") }
	ok := func(context.Context) error { return nil }

	// 2 failures trip Closed -> Open.
	_ = cb.Execute(context.Background(), fail)
	if cb.State() != StateClosed {
		t.Fatalf("state after 1 failure = %v, want closed", cb.State())
	}
	_ = cb.Execute(context.Background(), fail)
	if cb.State() != StateOpen {
		t.Fatalf("state after 2 failures = %v, want open", cb.State())
	}

	// Calls while Open are rejected immediately.
	if err := cb.Execute(context.Background(), ok); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// Advance past OpenTimeout -> HalfOpen -> 2 successes -> Closed.
	now = now.Add(11 * time.Second)
	if cb.State() != StateHalfOpen {
		t.Fatalf("state after OpenTimeout = %v, want half-open", cb.State())
	}
	if err := cb.Execute(context.Background(), ok); err != nil {
		t.Fatalf("half-open probe 1 failed: %v", err)
	}
	if cb.State() != StateHalfOpen {
		t.Fatalf("state after 1 half-open success = %v, want half-open", cb.State())
	}
	if err := cb.Execute(context.Background(), ok); err != nil {
		t.Fatalf("half-open probe 2 failed: %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("state after 2 half-open successes = %v, want closed", cb.State())
	}

	if len(transitions) != 3 || transitions[0] != "closed->open" || transitions[1] != "open->half-open" || transitions[2] != "half-open->closed" {
		t.Fatalf("unexpected state transitions: %v", transitions)
	}

	// Reconfigure: record 2 failures under FailureThreshold=5, then lower threshold to 2 -> trips Open immediately.
	if err := cb.Reconfigure(BreakerConfig{FailureThreshold: 5, OpenTimeout: 5 * time.Second}); err != nil {
		t.Fatalf("Reconfigure: %v", err)
	}
	_ = cb.Execute(context.Background(), fail)
	_ = cb.Execute(context.Background(), fail)
	if cb.State() != StateClosed {
		t.Fatalf("expected Closed with 2/5 failures, got %v", cb.State())
	}
	if err := cb.Reconfigure(BreakerConfig{FailureThreshold: 2, OpenTimeout: 5 * time.Second}); err != nil {
		t.Fatalf("Reconfigure lowered threshold: %v", err)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected immediate transition to Open when threshold lowered to 2, got %v", cb.State())
	}
}

func TestRateLimiterAllowAndWait(t *testing.T) {
	t.Parallel()

	if _, err := NewRateLimiter(RateLimitConfig{RPS: 0, Burst: 1}); err == nil {
		t.Error("expected error for rps <= 0")
	}
	if _, err := NewRateLimiter(RateLimitConfig{RPS: 10, Burst: 0}); err == nil {
		t.Error("expected error for burst < 1")
	}

	rl, err := NewRateLimiter(RateLimitConfig{RPS: 100, Burst: 2})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}

	// Burst of 2 succeeds immediately, 3rd rejected.
	if !rl.Allow() || !rl.Allow() {
		t.Fatal("expected initial burst of 2 to succeed")
	}
	if rl.Allow() {
		t.Fatal("expected 3rd immediate Allow to fail")
	}

	// Wait succeeds once token refills (~10ms at 100/sec).
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := rl.Wait(waitCtx); err != nil {
		t.Fatalf("Wait failed: %v", err)
	}

	// Slow limiter respects context cancellation.
	slow, _ := NewRateLimiter(RateLimitConfig{RPS: 0.5, Burst: 1})
	_ = slow.Allow() // drain burst
	cancelCtx, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if err := slow.Wait(cancelCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
}

func TestRateLimiterNaNInfOverflowAndBreakerStaleGeneration(t *testing.T) {
	t.Parallel()

	for _, badRate := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1} {
		if _, err := NewRateLimiter(RateLimitConfig{RPS: badRate, Burst: 1}); err == nil {
			t.Fatalf("expected error for invalid rate %v", badRate)
		}
	}

	// Ultra-small rate whose wait nanoseconds exceed math.MaxInt64 must not overflow to 1ms spin.
	tiny, err := NewRateLimiter(RateLimitConfig{RPS: 1e-18, Burst: 1})
	if err != nil {
		t.Fatalf("NewRateLimiter tiny: %v", err)
	}
	_ = tiny.Allow()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := tiny.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on tiny rate, got %v", err)
	}

	// Stale pre-trip Closed-state call completing during HalfOpen must not count toward HalfOpen SuccessThreshold.
	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	cb, err := NewCircuitBreaker(BreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		OpenTimeout:      5 * time.Second,
		MaxHalfOpen:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	cb.nowFn = func() time.Time { return now }

	staleEntered := make(chan struct{})
	releaseStale := make(chan struct{})
	staleDone := make(chan struct{})

	go func() {
		defer close(staleDone)
		_ = cb.Execute(context.Background(), func(context.Context) error {
			close(staleEntered)
			<-releaseStale
			return nil // succeeds late
		})
	}()

	<-staleEntered
	// Trip Closed -> Open via another failing call.
	_ = cb.Execute(context.Background(), func(context.Context) error {
		return errors.New("trip")
	})
	if cb.State() != StateOpen {
		t.Fatalf("expected Open state, got %v", cb.State())
	}

	// Advance past OpenTimeout and enter HalfOpen with an active probe.
	now = now.Add(6 * time.Second)
	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		_ = cb.Execute(context.Background(), func(context.Context) error {
			close(probeEntered)
			<-releaseProbe
			return nil
		})
	}()
	<-probeEntered

	// Complete the stale Closed-state call while HalfOpen probe is still running.
	close(releaseStale)
	<-staleDone

	if cb.State() != StateHalfOpen {
		close(releaseProbe)
		<-probeDone
		t.Fatalf("stale pre-open call prematurely closed HalfOpen breaker; state=%v", cb.State())
	}

	close(releaseProbe)
	<-probeDone
	if cb.State() != StateClosed {
		t.Fatalf("expected legitimate HalfOpen probe to close breaker; state=%v", cb.State())
	}
}

func TestRateLimiterReconfigure(t *testing.T) {
	t.Parallel()

	rl, err := NewRateLimiter(RateLimitConfig{RPS: 1, Burst: 5})
	if err != nil {
		t.Fatalf("NewRateLimiter: %v", err)
	}

	// Invalid updates must fail and preserve existing limit.
	for _, bad := range []RateLimitConfig{
		{RPS: 0, Burst: 5},
		{RPS: -1, Burst: 5},
		{RPS: math.NaN(), Burst: 5},
		{RPS: math.Inf(1), Burst: 5},
		{RPS: 10, Burst: 0},
	} {
		if err := rl.Reconfigure(bad); err == nil {
			t.Fatalf("Reconfigure(%+v) expected error", bad)
		}
	}
	if got := rl.Config(); got != (RateLimitConfig{RPS: 1, Burst: 5}) {
		t.Fatalf("Config() after failed updates = %+v, want {RPS:1 Burst:5}", got)
	}

	// Lowering burst clamps existing tokens from 5 down to 2.
	if err := rl.Reconfigure(RateLimitConfig{RPS: 100, Burst: 2}); err != nil {
		t.Fatalf("Reconfigure(100, 2): %v", err)
	}
	if got := rl.Config(); got != (RateLimitConfig{RPS: 100, Burst: 2}) {
		t.Fatalf("Config() = %+v, want {RPS:100 Burst:2}", got)
	}
	if !rl.Allow() || !rl.Allow() {
		t.Fatal("expected clamped burst of 2 tokens to succeed")
	}
	if rl.Allow() {
		t.Fatal("expected 3rd immediate Allow to fail after burst lowered to 2")
	}
}

func TestCircuitBreakerHalfOpenPanicRecoveryRetryMaxIntervalCapAndRateLimiterFIFORefund(t *testing.T) {
	t.Parallel()

	// 1. A panicking HalfOpen probe must NOT permanently wedge halfOpenInFlight;
	// it must transition back to Open and allow a fresh probe after OpenTimeout.
	now := time.Date(2026, time.January, 1, 12, 0, 0, 0, time.UTC)
	cb, err := NewCircuitBreaker(BreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		OpenTimeout:      5 * time.Second,
		MaxHalfOpen:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	cb.nowFn = func() time.Time { return now }

	// Trip Closed -> Open via panic.
	func() {
		defer func() { _ = recover() }()
		_ = cb.Execute(context.Background(), func(context.Context) error {
			panic("closed crash")
		})
	}()
	if cb.State() != StateOpen {
		t.Fatalf("expected panic in Closed state to trip Open, got %v", cb.State())
	}

	// Advance to HalfOpen, then panic inside the single HalfOpen probe.
	now = now.Add(6 * time.Second)
	func() {
		defer func() { _ = recover() }()
		_ = cb.Execute(context.Background(), func(context.Context) error {
			panic("half-open crash")
		})
	}()
	if cb.State() != StateOpen {
		t.Fatalf("expected HalfOpen panic to re-open breaker cleanly, got %v", cb.State())
	}

	// Advance past OpenTimeout again -> breaker must accept a new probe and close!
	now = now.Add(6 * time.Second)
	if err := cb.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("expected recovery probe after HalfOpen panic to succeed, got %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected Closed after successful probe, got %v", cb.State())
	}

	// 2. RetryConfig with small MaxInterval and default InitialInterval=0 preserves MaxInterval,
	// and backoffDelay with Jitter=1.0 never exceeds MaxInterval.
	r, err := NewRetryer(RetryConfig{MaxInterval: 20 * time.Millisecond, Jitter: 1.0})
	if err != nil {
		t.Fatalf("NewRetryer: %v", err)
	}
	normCfg := r.Config()
	if normCfg.MaxInterval != 20*time.Millisecond || normCfg.InitialInterval > 20*time.Millisecond {
		t.Fatalf("expected MaxInterval=20ms preserved, got %+v", normCfg)
	}
	for attempt := 0; attempt < 10; attempt++ {
		for i := 0; i < 50; i++ {
			if d := backoffDelay(normCfg, attempt); d < 0 || d > normCfg.MaxInterval {
				t.Fatalf("backoffDelay(%d) = %v exceeded MaxInterval %v", attempt, d, normCfg.MaxInterval)
			}
		}
	}

	// 3. RateLimiter cancelled Wait refunds reserved future token so subsequent Wait is not delayed by cancelled caller.
	rl, err := NewRateLimiter(RateLimitConfig{RPS: 20, Burst: 1}) // 50ms per token
	if err != nil {
		t.Fatal(err)
	}
	_ = rl.Allow() // empty initial token

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancelShort()
	if err := rl.Wait(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	// Next caller should wait only ~45ms (1 token), NOT ~95ms (2 tokens).
	start := time.Now()
	okCtx, cancelOK := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelOK()
	if err := rl.Wait(okCtx); err != nil {
		t.Fatalf("second Wait failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 85*time.Millisecond {
		t.Fatalf("expected cancelled Wait token refund (~45ms wait), took %v", elapsed)
	}
}
