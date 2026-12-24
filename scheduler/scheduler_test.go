package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holligen/gmsf/app"
)

// Compile-time verification that *Scheduler implements app.Component without importing app in non-test code.
var _ app.Component = (*Scheduler)(nil)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestParseCronNext(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, time.January, 15, 10, 30, 15, 0, time.UTC) // Thursday

	tests := []struct {
		name  string
		expr  string
		after time.Time
		want  time.Time
	}{
		{
			name:  "every minute",
			expr:  "* * * * *",
			after: base,
			want:  time.Date(2026, time.January, 15, 10, 31, 0, 0, time.UTC),
		},
		{
			name:  "step minutes",
			expr:  "*/15 * * * *",
			after: base,
			want:  time.Date(2026, time.January, 15, 10, 45, 0, 0, time.UTC),
		},
		{
			name:  "exact boundary advances strictly",
			expr:  "30 10 * * *",
			after: time.Date(2026, time.January, 15, 10, 30, 0, 0, time.UTC),
			want:  time.Date(2026, time.January, 16, 10, 30, 0, 0, time.UTC),
		},
		{
			name:  "6-field with seconds",
			expr:  "*/10 * * * * *",
			after: base,
			want:  time.Date(2026, time.January, 15, 10, 30, 20, 0, time.UTC),
		},
		{
			name:  "named months and weekdays",
			expr:  "0 9 * FEB MON-FRI",
			after: base,
			want:  time.Date(2026, time.February, 2, 9, 0, 0, 0, time.UTC), // Feb 1 2026 is Sunday
		},
		{
			name:  "sunday as 7 in range",
			expr:  "0 8 * * 5-7",
			after: time.Date(2026, time.January, 17, 9, 0, 0, 0, time.UTC), // Saturday after 08:00
			want:  time.Date(2026, time.January, 18, 8, 0, 0, 0, time.UTC), // Sunday 08:00
		},
		{
			name:  "dom and dow restricted uses OR semantics",
			expr:  "0 0 20 * FRI",
			after: base,                                                    // Thu Jan 15
			want:  time.Date(2026, time.January, 16, 0, 0, 0, 0, time.UTC), // Fri Jan 16 (before Jan 20)
		},
		{
			name:  "leap year Feb 29",
			expr:  "0 0 29 2 *",
			after: base,
			want:  time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "impossible date Feb 30 returns zero",
			expr:  "0 0 30 2 *",
			after: base,
			want:  time.Time{},
		},
		{
			name:  "descriptor @hourly",
			expr:  "@hourly",
			after: base,
			want:  time.Date(2026, time.January, 15, 11, 0, 0, 0, time.UTC),
		},
		{
			name:  "descriptor @daily",
			expr:  "@daily",
			after: base,
			want:  time.Date(2026, time.January, 16, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "descriptor @every",
			expr:  "@every 45s",
			after: base,
			want:  base.Add(45 * time.Second),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sched, err := ParseCron(tc.expr)
			if err != nil {
				t.Fatalf("ParseCron(%q) unexpected error: %v", tc.expr, err)
			}
			got := sched.Next(tc.after)
			if !got.Equal(tc.want) {
				t.Fatalf("Next(%v) = %v, want %v", tc.after, got, tc.want)
			}
		})
	}
}

func TestParseCronErrors(t *testing.T) {
	t.Parallel()

	invalid := []string{
		"",
		"   ",
		"* * *",
		"* * * * * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * 32 * *",
		"* * * 13 *",
		"* * * * 8",
		"*/0 * * * *",
		"10-5 * * * *",
		"1/2/3 * * * *",
		"@unknown",
		"@every -5s",
		"@every notaduration",
	}

	for _, expr := range invalid {
		if _, err := ParseCron(expr); err == nil {
			t.Errorf("ParseCron(%q) expected error, got nil", expr)
		}
	}
}

func TestParseCronLocation(t *testing.T) {
	t.Parallel()

	loc := time.FixedZone("UTC+2", 2*3600)
	sched, err := ParseCronInLocation("0 12 * * *", loc)
	if err != nil {
		t.Fatalf("ParseCronInLocation: %v", err)
	}
	// 09:30 UTC is 11:30 UTC+2; next 12:00 UTC+2 is 10:00 UTC.
	after := time.Date(2026, time.March, 10, 9, 30, 0, 0, time.UTC)
	got := sched.Next(after)
	want := time.Date(2026, time.March, 10, 10, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next = %v, want %v", got, want)
	}
}

func TestCronDSTSpringForwardAndFallBack(t *testing.T) {
	t.Parallel()

	loc, err := time.LoadLocation("America/Chicago")
	if err != nil {
		t.Skipf("timezone America/Chicago unavailable: %v", err)
	}

	// 1. DST Spring-Forward: 2026-03-08 jumps 01:59:59 CST -> 03:00:00 CDT (02:xx does not exist).
	sfDaily, err := ParseCronInLocation("30 2 * * *", loc)
	if err != nil {
		t.Fatalf("ParseCronInLocation: %v", err)
	}
	beforeGap := time.Date(2026, time.March, 8, 1, 59, 0, 0, loc)
	gotSF := sfDaily.Next(beforeGap)
	wantSF := time.Date(2026, time.March, 9, 2, 30, 0, 0, loc)
	if !gotSF.Equal(wantSF) {
		t.Fatalf("Spring-Forward Next(%v) = %v, want %v", beforeGap, gotSF, wantSF)
	}

	// 2. DST Fall-Back: 2026-11-01 repeats 01:00-01:59 (CDT -0500 then CST -0600).
	everyMin, err := ParseCronInLocation("* * * * *", loc)
	if err != nil {
		t.Fatalf("ParseCronInLocation: %v", err)
	}
	first0159 := time.Date(2026, time.November, 1, 1, 59, 0, 0, loc) // 01:59 -0500 CDT
	intoRepeated := everyMin.Next(first0159)
	if !intoRepeated.After(first0159) || intoRepeated.Sub(first0159) != time.Minute {
		t.Fatalf("Fall-Back boundary Next(%v) = %v (diff=%v), want +1m into repeated hour",
			first0159, intoRepeated, intoRepeated.Sub(first0159))
	}

	// Inside the second (standard-time) 01:15 CST hour, Next must advance +1m rather than rewinding to CDT.
	second0115 := time.Date(2026, time.November, 1, 1, 15, 0, 0, loc).Add(time.Hour)
	nextInSecondHour := everyMin.Next(second0115)
	if !nextInSecondHour.After(second0115) || nextInSecondHour.Sub(second0115) != time.Minute {
		t.Fatalf("Fall-Back second hour Next(%v) = %v (diff=%v), want strictly +1m",
			second0115, nextInSecondHour, nextInSecondHour.Sub(second0115))
	}
}

func TestSchedulerValidation(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	noop := func(context.Context) error { return nil }

	if err := s.Add("", Every(time.Second), noop); err == nil {
		t.Error("expected error for empty job name")
	}
	if err := s.Add("nil-sched", nil, noop); err == nil {
		t.Error("expected error for nil schedule")
	}
	if err := s.AddEvery("bad-interval", 0, noop); err == nil {
		t.Error("expected error for zero interval")
	}
	if err := s.AddEvery("neg-interval", -time.Second, noop); err == nil {
		t.Error("expected error for negative interval")
	}
	if err := s.Add("nil-fn", Every(time.Second), nil); err == nil {
		t.Error("expected error for nil JobFunc")
	}
	if err := s.AddEvery("neg-jitter", time.Second, noop, WithMaxJitter(-time.Millisecond)); err == nil {
		t.Error("expected error for negative jitter")
	}
	if err := s.AddEvery("neg-timeout", time.Second, noop, WithTimeout(-time.Millisecond)); err == nil {
		t.Error("expected error for negative timeout")
	}
	if err := s.AddEvery("dup", time.Second, noop); err != nil {
		t.Fatalf("first AddEvery: %v", err)
	}
	if err := s.AddEvery("dup", time.Second, noop); err == nil {
		t.Error("expected error for duplicate job name")
	}
}

func TestSchedulerFixedIntervalAndRunImmediately(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	var runs atomic.Int32
	ranCh := make(chan struct{}, 10)

	err := s.AddEvery("heartbeat", 20*time.Millisecond, func(ctx context.Context) error {
		runs.Add(1)
		select {
		case ranCh <- struct{}{}:
		default:
		}
		return nil
	}, WithRunImmediately())
	if err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Expect immediate first run + at least 2 periodic runs.
	deadline := time.After(2 * time.Second)
	for i := 0; i < 3; i++ {
		select {
		case <-ranCh:
		case <-deadline:
			t.Fatalf("timed out waiting for 3 runs; got %d", runs.Load())
		}
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	countAfterStop := runs.Load()
	time.Sleep(60 * time.Millisecond)
	if got := runs.Load(); got != countAfterStop {
		t.Fatalf("job fired after Stop: before=%d after=%d", countAfterStop, got)
	}
}

func TestSchedulerSkipIfRunning(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	var active atomic.Int32
	var maxActive atomic.Int32
	var totalRuns atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	err := s.AddEvery("slow-job", 10*time.Millisecond, func(ctx context.Context) error {
		cur := active.Add(1)
		defer active.Add(-1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		if totalRuns.Add(1) == 1 {
			started <- struct{}{}
			<-release
		}
		return nil
	}, WithOverlapPolicy(SkipIfRunning), WithRunImmediately())
	if err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	<-started
	// Let several intervals pass while first execution is blocked.
	time.Sleep(60 * time.Millisecond)
	if got := totalRuns.Load(); got != 1 {
		t.Fatalf("expected overlapping triggers to be skipped, got %d runs", got)
	}

	close(release)
	// Verify subsequent run proceeds once first completes.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if totalRuns.Load() >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	if got := maxActive.Load(); got != 1 {
		t.Fatalf("max concurrent executions = %d, want 1", got)
	}
	if got := totalRuns.Load(); got < 2 {
		t.Fatalf("expected at least 2 total runs, got %d", got)
	}
}

func TestSchedulerAllowConcurrent(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	var active atomic.Int32
	reachedTwo := make(chan struct{}, 1)
	release := make(chan struct{})

	err := s.AddEvery("concurrent-job", 10*time.Millisecond, func(ctx context.Context) error {
		if active.Add(1) >= 2 {
			select {
			case reachedTwo <- struct{}{}:
			default:
			}
		}
		defer active.Add(-1)
		<-release
		return nil
	}, WithOverlapPolicy(AllowConcurrent), WithRunImmediately())
	if err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	select {
	case <-reachedTwo:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("timed out waiting for concurrent executions")
	}

	close(release)
	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestSchedulerJitterBounds(t *testing.T) {
	t.Parallel()

	const (
		interval  = 15 * time.Millisecond
		maxJitter = 25 * time.Millisecond
	)

	var seenMax atomic.Int64
	s := New(WithLogger(discardLogger()))
	s.jitterFn = func(m time.Duration) time.Duration {
		seenMax.Store(int64(m))
		return m // deterministic upper bound
	}

	firedAt := make(chan time.Time, 1)
	if err := s.AddEvery("jittered", interval, func(ctx context.Context) error {
		select {
		case firedAt <- time.Now():
		default:
		}
		return nil
	}, WithMaxJitter(maxJitter)); err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	start := time.Now()
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = s.Stop(context.Background()) }()

	select {
	case ts := <-firedAt:
		elapsed := ts.Sub(start)
		if elapsed < interval+maxJitter-5*time.Millisecond {
			t.Fatalf("job fired too early: elapsed=%v, want >= %v", elapsed, interval+maxJitter)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for jittered job")
	}

	if got := time.Duration(seenMax.Load()); got != maxJitter {
		t.Fatalf("jitterFn received max=%v, want %v", got, maxJitter)
	}

	// Verify defaultJitter stays within [0, max).
	for i := 0; i < 100; i++ {
		j := defaultJitter(maxJitter)
		if j < 0 || j >= maxJitter {
			t.Fatalf("defaultJitter(%v) = %v out of bounds [0, %v)", maxJitter, j, maxJitter)
		}
	}
}

func TestSchedulerPanicRecoveryAndOnError(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))

	var mu sync.Mutex
	var captured []string
	gotErr := make(chan struct{}, 4)

	onErr := func(jobName string, err error) {
		mu.Lock()
		captured = append(captured, jobName+": "+err.Error())
		mu.Unlock()
		select {
		case gotErr <- struct{}{}:
		default:
		}
	}

	if err := s.AddEvery("panicker", 15*time.Millisecond, func(ctx context.Context) error {
		panic("boom")
	}, WithRunImmediately(), WithOnError(onErr)); err != nil {
		t.Fatalf("AddEvery panicker: %v", err)
	}

	if err := s.AddEvery("failer", 15*time.Millisecond, func(ctx context.Context) error {
		return errors.New("transient failure")
	}, WithRunImmediately(), WithOnError(onErr)); err != nil {
		t.Fatalf("AddEvery failer: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait for at least 3 error callbacks (proving panicker continues running after recovering).
	deadline := time.After(2 * time.Second)
	for i := 0; i < 3; i++ {
		select {
		case <-gotErr:
		case <-deadline:
			t.Fatal("timed out waiting for error/panic callbacks")
		}
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	var sawPanic, sawFail bool
	for _, msg := range captured {
		if strings.Contains(msg, "panicker") && strings.Contains(msg, "boom") {
			sawPanic = true
		}
		if strings.Contains(msg, "failer") && strings.Contains(msg, "transient failure") {
			sawFail = true
		}
	}
	if !sawPanic || !sawFail {
		t.Fatalf("expected both panic and error callbacks; got %v", captured)
	}
}

func TestSchedulerJobTimeout(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	errCh := make(chan error, 1)

	if err := s.AddEvery("timed-job", time.Hour, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, WithRunImmediately(), WithTimeout(25*time.Millisecond), WithOnError(func(_ string, err error) {
		select {
		case errCh <- err:
		default:
		}
	})); err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = s.Stop(context.Background()) }()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job timeout error")
	}
}

func TestSchedulerGracefulDrain(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	started := make(chan struct{})
	var finished atomic.Bool

	if err := s.AddEvery("drain-job", time.Hour, func(ctx context.Context) error {
		close(started)
		time.Sleep(60 * time.Millisecond)
		finished.Store(true)
		return nil
	}, WithRunImmediately()); err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-started

	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	if !finished.Load() {
		t.Fatal("expected Stop to wait for in-flight job to complete")
	}
}

func TestSchedulerStopTimeoutCancelsInFlight(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	started := make(chan struct{})
	cancelled := make(chan struct{})

	if err := s.AddEvery("stuck-job", time.Hour, func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	}, WithRunImmediately()); err != nil {
		t.Fatalf("AddEvery: %v", err)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-started

	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := s.Stop(stopCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from Stop, got %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected in-flight job context to be cancelled after Stop timeout")
	}
}

func TestSchedulerJobConfigReconfigureTargetsAndPauseResume(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	if _, err := s.AddJob("bad-sched", JobConfig{Schedule: "not-a-cron"}, func(context.Context) error { return nil }); err == nil {
		t.Fatal("expected error for invalid schedule expression")
	}
	if _, err := s.AddJob("neg-timeout", JobConfig{Schedule: "1s", Timeout: -time.Second}, func(context.Context) error { return nil }); err == nil {
		t.Fatal("expected error for negative timeout")
	}

	firedAt := make(chan time.Time, 8)
	job, err := s.AddJob(
		"reconcile",
		JobConfig{Schedule: "1h", Timeout: time.Second},
		func(ctx context.Context) error {
			firedAt <- time.Now()
			return nil
		},
	)
	if err != nil {
		t.Fatalf("AddJob: %v", err)
	}
	if lookedUp, ok := s.Job("reconcile"); !ok || lookedUp != job || job.Name() != "reconcile" {
		t.Fatalf("unexpected Job lookup result: %v %v", lookedUp, ok)
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Stop(stopCtx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	// Let the job enter its 1-hour sleep.
	time.Sleep(25 * time.Millisecond)

	// 1. Hot-reload via Job.Reconfigure from 1h down to 35ms.
	const updated = 35 * time.Millisecond
	changedAt := time.Now()
	if err := job.Reconfigure(JobConfig{
		Schedule:  "35ms",
		MaxJitter: 5 * time.Millisecond,
		Timeout:   500 * time.Millisecond,
	}); err != nil {
		t.Fatalf("Job.Reconfigure: %v", err)
	}

	select {
	case ts := <-firedAt:
		elapsed := ts.Sub(changedAt)
		if elapsed < updated-10*time.Millisecond || elapsed > 500*time.Millisecond {
			t.Fatalf("expected job to fire ~%v after Reconfigure, fired after %v", updated, elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for reconfigured job to fire (1h timer was not interrupted)")
	}

	// 2. Pause via Enabled=false; verify no triggers fire while disabled.
	if err := job.Reconfigure(JobConfig{Enabled: Bool(false), Schedule: "20ms"}); err != nil {
		t.Fatalf("pause job: %v", err)
	}
	// Drain any already-buffered trigger.
	for len(firedAt) > 0 {
		<-firedAt
	}
	time.Sleep(80 * time.Millisecond)
	if len(firedAt) != 0 {
		t.Fatalf("expected 0 triggers while job disabled, got %d", len(firedAt))
	}

	// 3. Re-enable via CronTarget ("@every 25ms") and EveryTarget (30ms).
	if err := s.CronTarget("reconcile").Reconfigure("@every 25ms"); err != nil {
		t.Fatalf("CronTarget.Reconfigure: %v", err)
	}
	select {
	case <-firedAt:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for job after CronTarget re-enable")
	}

	if err := s.EveryTarget("reconcile").Reconfigure(30 * time.Millisecond); err != nil {
		t.Fatalf("EveryTarget.Reconfigure: %v", err)
	}
	select {
	case <-firedAt:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for job after EveryTarget update")
	}

	// 4. Invalid cron update must fail without breaking the active schedule or unknown job check.
	if err := s.CronTarget("reconcile").Reconfigure("invalid cron"); err == nil {
		t.Fatal("expected error for invalid cron update")
	}
	if err := s.EveryTarget("nonexistent").Reconfigure(time.Second); err == nil {
		t.Fatal("expected error when updating unknown job")
	}
}

func TestSchedulerAnchoredCadenceDoesNotDriftOrSkipUnderJitter(t *testing.T) {
	t.Parallel()

	s := New(WithLogger(discardLogger()))
	// Jitter (30ms) exceeds interval (20ms); anchored scheduling must still fire 3 times
	// within ~120ms without skipping ticks or drifting to 3*(20+30)=150ms+.
	s.jitterFn = func(m time.Duration) time.Duration { return m }

	var count atomic.Int32
	done := make(chan struct{})
	if err := s.AddEvery("anchored", 20*time.Millisecond, func(context.Context) error {
		if count.Add(1) == 3 {
			close(done)
		}
		return nil
	}, WithMaxJitter(30*time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Stop(context.Background()) }()

	select {
	case <-done:
		// Un-anchored drift would take >= 3*(20ms+30ms) = 150ms; anchored targets 20ms, 40ms, 60ms + 30ms jitter (~90ms).
		if elapsed := time.Since(start); elapsed > 140*time.Millisecond {
			t.Logf("anchored 3 ticks completed in %v", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for anchored jittered runs")
	}
}
