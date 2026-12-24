package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// JobFunc is the unit of work executed on each scheduled trigger.
type JobFunc func(ctx context.Context) error

// OverlapPolicy controls how a job behaves when its next trigger arrives
// while a previous execution is still in progress.
type OverlapPolicy int

const (
	// SkipIfRunning skips a trigger if a previous execution of the same job
	// is still running. This is the default policy.
	SkipIfRunning OverlapPolicy = iota
	// AllowConcurrent allows overlapping executions of the same job to run concurrently.
	AllowConcurrent
)

// JobConfig holds pure, serializable configuration for a hot-reloadable scheduled job.
type JobConfig struct {
	// Enabled controls whether the job actively triggers. Nil defaults to true.
	Enabled *bool `yaml:"enabled,omitempty" json:"enabled,omitempty" env:"ENABLED"`
	// Schedule accepts a Go duration ("10s"), "@every 10s", "@hourly", or a 5/6-field cron expression.
	Schedule  string        `yaml:"schedule" json:"schedule" env:"SCHEDULE"`
	MaxJitter time.Duration `yaml:"max_jitter" json:"max_jitter" env:"MAX_JITTER"`
	Timeout   time.Duration `yaml:"timeout" json:"timeout" env:"TIMEOUT"`
}

// Bool returns a pointer to v for setting JobConfig.Enabled literals.
func Bool(v bool) *bool {
	return &v
}

func (c JobConfig) isEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// Validate checks JobConfig values for validity.
func (c JobConfig) Validate() error {
	if c.MaxJitter < 0 {
		return fmt.Errorf("scheduler: max_jitter must be >= 0, got %v", c.MaxJitter)
	}
	if c.Timeout < 0 {
		return fmt.Errorf("scheduler: timeout must be >= 0, got %v", c.Timeout)
	}
	if c.isEnabled() || strings.TrimSpace(c.Schedule) != "" {
		if _, err := ParseSchedule(c.Schedule); err != nil {
			return err
		}
	}
	return nil
}

// Option configures a Scheduler instance.
type Option func(*Scheduler)

// WithName sets the component name reported by Name() (default "scheduler").
func WithName(name string) Option {
	return func(s *Scheduler) {
		if name != "" {
			s.name = name
		}
	}
}

// WithLogger sets the structured logger used by the Scheduler.
func WithLogger(l *slog.Logger) Option {
	return func(s *Scheduler) {
		if l != nil {
			s.logger = l
		}
	}
}

// WithLocation sets the timezone used for evaluating schedules (default time.Local).
func WithLocation(loc *time.Location) Option {
	return func(s *Scheduler) {
		if loc != nil {
			s.loc = loc
		}
	}
}

// JobOption configures an individual scheduled job.
type JobOption func(*Job)

// WithOverlapPolicy sets the overlap policy for a job (default SkipIfRunning).
func WithOverlapPolicy(p OverlapPolicy) JobOption {
	return func(j *Job) {
		j.overlap = p
	}
}

// WithRunImmediately runs the job once immediately upon Scheduler.Start
// before waiting for the first scheduled trigger (when enabled).
func WithRunImmediately() JobOption {
	return func(j *Job) {
		j.runImmediately = true
	}
}

// WithMaxJitter adds a uniform random delay in [0, d) before each scheduled trigger.
func WithMaxJitter(d time.Duration) JobOption {
	return func(j *Job) {
		j.maxJitter = d
	}
}

// WithTimeout bounds each individual job execution with a context deadline.
func WithTimeout(d time.Duration) JobOption {
	return func(j *Job) {
		j.timeout = d
	}
}

// WithOnError registers a callback invoked whenever a job returns an error or panics.
func WithOnError(fn func(jobName string, err error)) JobOption {
	return func(j *Job) {
		j.onError = fn
	}
}

// Job represents a registered scheduled task whose schedule, jitter, timeout,
// and enabled state can be reconfigured at runtime.
type Job struct {
	scheduler      *Scheduler
	name           string
	fn             JobFunc
	overlap        OverlapPolicy
	runImmediately bool
	onError        func(jobName string, err error)
	running        atomic.Bool
	rescheduleCh   chan struct{}

	mu        sync.RWMutex
	enabled   bool
	sched     Schedule
	maxJitter time.Duration
	timeout   time.Duration
}

// Name returns the registered job name.
func (j *Job) Name() string {
	return j.name
}

// Reconfigure atomically updates the job's enabled state, schedule expression,
// jitter, and execution timeout, immediately waking the job's sleep timer.
func (j *Job) Reconfigure(cfg JobConfig) error {
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("scheduler: job %q: %w", j.name, err)
	}
	j.scheduler.mu.Lock()
	stopped := j.scheduler.stopped
	started := j.scheduler.started
	loc := j.scheduler.loc
	j.scheduler.mu.Unlock()

	if stopped {
		return fmt.Errorf("scheduler: cannot reconfigure job %q after scheduler has stopped", j.name)
	}

	enabled := cfg.isEnabled()
	var parsed Schedule
	if strings.TrimSpace(cfg.Schedule) != "" {
		var err error
		parsed, err = ParseScheduleInLocation(cfg.Schedule, loc)
		if err != nil {
			return fmt.Errorf("scheduler: job %q: %w", j.name, err)
		}
	}

	j.mu.Lock()
	j.enabled = enabled
	if parsed != nil {
		j.sched = parsed
	}
	j.maxJitter = cfg.MaxJitter
	j.timeout = cfg.Timeout
	j.mu.Unlock()

	if started {
		j.notifyReschedule()
	}
	return nil
}

func (j *Job) snapshot() (enabled bool, sched Schedule, maxJitter time.Duration) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.enabled, j.sched, j.maxJitter
}

func (j *Job) getTimeout() time.Duration {
	j.mu.RLock()
	defer j.mu.RUnlock()
	return j.timeout
}

func (j *Job) setSchedule(sched Schedule) {
	j.mu.Lock()
	j.enabled = true
	j.sched = sched
	j.mu.Unlock()
}

func (j *Job) notifyReschedule() {
	select {
	case j.rescheduleCh <- struct{}{}:
	default:
	}
}

// EveryUpdater adapts a named job's fixed interval to config.Reconfigurable[time.Duration].
type EveryUpdater struct {
	sched *Scheduler
	name  string
}

// Reconfigure updates the target job to trigger every interval.
func (u EveryUpdater) Reconfigure(interval time.Duration) error {
	return u.sched.UpdateEvery(u.name, interval)
}

// CronUpdater adapts a named job's schedule expression to config.Reconfigurable[string].
type CronUpdater struct {
	sched *Scheduler
	name  string
}

// Reconfigure updates the target job using expr (cron expression, descriptor, or Go duration).
func (u CronUpdater) Reconfigure(expr string) error {
	return u.sched.UpdateCron(u.name, expr)
}

// Scheduler runs fixed-interval and cron jobs as an app.Component.
type Scheduler struct {
	name   string
	logger *slog.Logger
	loc    *time.Location

	// Test seams (default to time.Now and math/rand/v2).
	nowFn    func() time.Time
	jitterFn func(max time.Duration) time.Duration

	mu         sync.Mutex
	jobs       []*Job
	jobsByName map[string]*Job
	started    bool
	stopped    bool
	stopCh     chan struct{}
	jobCtx     context.Context
	jobCancel  context.CancelFunc
	loopWG     sync.WaitGroup
	jobWG      sync.WaitGroup
}

// New constructs a new Scheduler with the given options.
func New(opts ...Option) *Scheduler {
	s := &Scheduler{
		name:       "scheduler",
		logger:     slog.Default(),
		loc:        time.Local,
		jobsByName: make(map[string]*Job),
		nowFn:      time.Now,
		jitterFn:   defaultJitter,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.loc == nil {
		s.loc = time.Local
	}
	return s
}

func defaultJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(max)))
}

// Name implements app.Component.
func (s *Scheduler) Name() string {
	return s.name
}

// Job looks up a registered job by name.
func (s *Scheduler) Job(name string) (*Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobsByName[name]
	return j, ok
}

// Add registers a job with the given Schedule.
// Jobs may be added before Start or while the Scheduler is running, but not after Stop.
func (s *Scheduler) Add(name string, sched Schedule, fn JobFunc, opts ...JobOption) error {
	_, err := s.addJobInternal(name, true, sched, fn, opts...)
	return err
}

// AddJob registers a hot-reloadable job from a declarative JobConfig and returns its *Job handle.
func (s *Scheduler) AddJob(name string, cfg JobConfig, fn JobFunc, opts ...JobOption) (*Job, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("scheduler: job %q: %w", name, err)
	}
	var sched Schedule
	if strings.TrimSpace(cfg.Schedule) != "" {
		var err error
		sched, err = ParseScheduleInLocation(cfg.Schedule, s.loc)
		if err != nil {
			return nil, fmt.Errorf("scheduler: job %q: %w", name, err)
		}
	}
	combinedOpts := make([]JobOption, 0, len(opts)+2)
	combinedOpts = append(combinedOpts, WithMaxJitter(cfg.MaxJitter), WithTimeout(cfg.Timeout))
	combinedOpts = append(combinedOpts, opts...)
	return s.addJobInternal(name, cfg.isEnabled(), sched, fn, combinedOpts...)
}

func (s *Scheduler) addJobInternal(name string, enabled bool, sched Schedule, fn JobFunc, opts ...JobOption) (*Job, error) {
	if name == "" {
		return nil, errors.New("scheduler: job name must not be empty")
	}
	if enabled && sched == nil {
		return nil, fmt.Errorf("scheduler: job %q requires a non-nil schedule", name)
	}
	if sched != nil {
		if v, ok := sched.(interface{ validate() error }); ok {
			if err := v.validate(); err != nil {
				return nil, fmt.Errorf("scheduler: job %q: %w", name, err)
			}
		}
	}
	if fn == nil {
		return nil, fmt.Errorf("scheduler: job %q requires a non-nil JobFunc", name)
	}

	j := &Job{
		scheduler:    s,
		name:         name,
		enabled:      enabled,
		sched:        sched,
		fn:           fn,
		overlap:      SkipIfRunning,
		rescheduleCh: make(chan struct{}, 1),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(j)
		}
	}
	if j.maxJitter < 0 {
		return nil, fmt.Errorf("scheduler: job %q maxJitter must be >= 0, got %v", name, j.maxJitter)
	}
	if j.timeout < 0 {
		return nil, fmt.Errorf("scheduler: job %q timeout must be >= 0, got %v", name, j.timeout)
	}
	if j.overlap != SkipIfRunning && j.overlap != AllowConcurrent {
		return nil, fmt.Errorf("scheduler: job %q has invalid overlap policy %d", name, j.overlap)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return nil, fmt.Errorf("scheduler: cannot add job %q after scheduler has stopped", name)
	}
	if _, exists := s.jobsByName[name]; exists {
		return nil, fmt.Errorf("scheduler: duplicate job name %q", name)
	}
	s.jobsByName[name] = j
	s.jobs = append(s.jobs, j)

	if s.started {
		s.launchJobLoopLocked(j)
	}
	return j, nil
}

// AddEvery registers a fixed-interval job firing every interval.
func (s *Scheduler) AddEvery(name string, interval time.Duration, fn JobFunc, opts ...JobOption) error {
	return s.Add(name, Every(interval), fn, opts...)
}

// AddCron parses a 5- or 6-field cron expression (or descriptor) and registers the job.
func (s *Scheduler) AddCron(name string, expr string, fn JobFunc, opts ...JobOption) error {
	sched, err := ParseCronInLocation(expr, s.loc)
	if err != nil {
		return fmt.Errorf("scheduler: job %q: %w", name, err)
	}
	return s.Add(name, sched, fn, opts...)
}

// UpdateSchedule replaces the Schedule of the named job (enabling it if paused)
// and immediately resets its sleep timer so the next activation is computed from now.
func (s *Scheduler) UpdateSchedule(name string, sched Schedule) error {
	if sched == nil {
		return fmt.Errorf("scheduler: job %q requires a non-nil schedule", name)
	}
	if v, ok := sched.(interface{ validate() error }); ok {
		if err := v.validate(); err != nil {
			return fmt.Errorf("scheduler: job %q: %w", name, err)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return fmt.Errorf("scheduler: cannot update job %q after scheduler has stopped", name)
	}
	j, exists := s.jobsByName[name]
	if !exists {
		return fmt.Errorf("scheduler: job %q not found", name)
	}
	j.setSchedule(sched)
	if s.started {
		j.notifyReschedule()
	}
	return nil
}

// UpdateEvery replaces the named job's schedule with Every(interval) and wakes its timer.
func (s *Scheduler) UpdateEvery(name string, interval time.Duration) error {
	return s.UpdateSchedule(name, Every(interval))
}

// UpdateCron parses expr (cron expression, descriptor, or Go duration) and updates
// the named job's schedule atomically, preserving the previous schedule on parse error.
func (s *Scheduler) UpdateCron(name string, expr string) error {
	sched, err := ParseScheduleInLocation(expr, s.loc)
	if err != nil {
		return fmt.Errorf("scheduler: job %q: %w", name, err)
	}
	return s.UpdateSchedule(name, sched)
}

// EveryTarget returns a Reconfigurable[time.Duration] target for the named job.
func (s *Scheduler) EveryTarget(name string) EveryUpdater {
	return EveryUpdater{sched: s, name: name}
}

// CronTarget returns a Reconfigurable[string] target for the named job.
func (s *Scheduler) CronTarget(name string) CronUpdater {
	return CronUpdater{sched: s, name: name}
}

// Start implements app.Component. It spawns per-job scheduling goroutines and returns immediately.
func (s *Scheduler) Start(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return errors.New("scheduler: cannot restart a stopped scheduler")
	}
	if s.started {
		return nil
	}

	s.started = true
	s.stopCh = make(chan struct{})
	s.jobCtx, s.jobCancel = context.WithCancel(context.Background())

	for _, j := range s.jobs {
		s.launchJobLoopLocked(j)
	}

	s.logger.Info("scheduler started", "component", s.name, "jobs", len(s.jobs))
	return nil
}

func (s *Scheduler) launchJobLoopLocked(j *Job) {
	s.loopWG.Add(1)
	go s.runJobLoop(j)
}

// Stop implements app.Component. It immediately halts future triggers and waits
// for in-flight job executions to complete up to ctx's deadline. If ctx expires
// before all jobs finish, in-flight job contexts are cancelled and ctx.Err() is returned.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.started || s.stopped {
		s.stopped = true
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	close(s.stopCh)
	s.mu.Unlock()

	// Wait for all scheduling loops to exit so no new executions can be spawned.
	s.loopWG.Wait()

	// Wait for in-flight executions to drain cleanly up to ctx deadline.
	done := make(chan struct{})
	go func() {
		s.jobWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.jobCancel()
		s.logger.Info("scheduler stopped cleanly", "component", s.name)
		return nil
	case <-ctx.Done():
		s.jobCancel()
		s.logger.Warn("scheduler stop timed out; cancelled in-flight jobs", "component", s.name, "error", ctx.Err())
		return ctx.Err()
	}
}

func (s *Scheduler) runJobLoop(j *Job) {
	defer s.loopWG.Done()

	if enabled, _, _ := j.snapshot(); enabled && j.runImmediately {
		select {
		case <-s.stopCh:
			return
		default:
			s.triggerJob(j)
		}
	}

	var anchor time.Time
	for {
		enabled, sched, maxJitter := j.snapshot()
		var next time.Time
		now := s.nowFn().In(s.loc)
		if enabled && sched != nil {
			base := now
			if !anchor.IsZero() {
				base = anchor
			}
			next = sched.Next(base)
			// Re-anchor to now if the clock jumped or execution fell behind by more than
			// the jitter window (e.g., process suspend) so stale catch-up bursts do not fire.
			if !next.IsZero() && !anchor.IsZero() && now.Sub(next) > maxJitter+time.Second {
				next = sched.Next(now)
			}
		}
		if !enabled || next.IsZero() {
			anchor = time.Time{}
			s.logger.Debug("job schedule exhausted or paused", "component", s.name, "job", j.name)
			select {
			case <-s.stopCh:
				return
			case <-j.rescheduleCh:
				continue
			}
		}

		wait := next.Sub(now)
		if wait < 0 {
			wait = 0
		} else if wait == 0 && anchor.IsZero() {
			// Guard against custom Schedule implementations returning non-future times.
			wait = time.Millisecond
		}
		if maxJitter > 0 {
			wait += s.jitterFn(maxJitter)
		}

		timer := time.NewTimer(wait)
		select {
		case <-s.stopCh:
			timer.Stop()
			return
		case <-j.rescheduleCh:
			timer.Stop()
			anchor = time.Time{}
			continue
		case <-timer.C:
		}

		// Re-check stopCh and rescheduleCh before launching in case they raced with timer.C.
		select {
		case <-s.stopCh:
			return
		case <-j.rescheduleCh:
			anchor = time.Time{}
			continue
		default:
			anchor = next
			s.triggerJob(j)
		}
	}
}

func (s *Scheduler) triggerJob(j *Job) {
	if j.overlap == SkipIfRunning {
		if !j.running.CompareAndSwap(false, true) {
			s.logger.Warn("skipping overlapping job execution", "component", s.name, "job", j.name)
			return
		}
	}

	s.jobWG.Add(1)
	go s.executeJob(j)
}

func (s *Scheduler) executeJob(j *Job) {
	defer s.jobWG.Done()
	if j.overlap == SkipIfRunning {
		defer j.running.Store(false)
	}

	execCtx := s.jobCtx
	var cancel context.CancelFunc
	if timeout := j.getTimeout(); timeout > 0 {
		execCtx, cancel = context.WithTimeout(s.jobCtx, timeout)
		defer cancel()
	}

	start := s.nowFn()
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("scheduler: job %q panicked: %v", j.name, r)
				s.logger.Error("scheduled job panicked",
					"component", s.name,
					"job", j.name,
					"panic", r,
					"stack", string(debug.Stack()),
				)
			}
		}()
		err = j.fn(execCtx)
	}()

	if err != nil {
		s.logger.Error("scheduled job failed",
			"component", s.name,
			"job", j.name,
			"duration", s.nowFn().Sub(start),
			"error", err,
		)
		if j.onError != nil {
			j.onError(j.name, err)
		}
	}
}
