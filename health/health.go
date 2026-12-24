package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const defaultCheckTimeout = 5 * time.Second

// CheckFunc evaluates the health of a single dependency or subsystem.
type CheckFunc func(ctx context.Context) error

// Checker is implemented by components that can report their health.
type Checker interface {
	CheckHealth(ctx context.Context) error
}

// Report is the JSON payload returned by /healthz and /readyz handlers.
type Report struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

// Option customizes a Registry.
type Option func(*Registry)

// WithCheckTimeout sets the per-probe timeout applied across registered checks (default 5s).
func WithCheckTimeout(d time.Duration) Option {
	return func(r *Registry) {
		if d > 0 {
			r.checkTimeout = d
		}
	}
}

// WithExposeDetails controls whether HTTP /healthz and /readyz responses include
// raw CheckFunc error strings. By default (false), HTTP responses redact failure
// details to "unhealthy" to prevent leaking internal hostnames, paths, or DSNs,
// while programmatic CheckLiveness/CheckReadiness calls retain full error strings.
func WithExposeDetails(expose bool) Option {
	return func(r *Registry) {
		r.exposeDetails = expose
	}
}

type probeCall struct {
	done   chan struct{}
	report Report
	ok     bool
}

// Registry tracks process liveness, readiness, and named health checks.
// It is safe for concurrent use and has zero dependencies on app or transports.
type Registry struct {
	live          atomic.Bool
	ready         atomic.Bool
	checkTimeout  time.Duration
	exposeDetails bool

	mu              sync.RWMutex
	livenessChecks  map[string]CheckFunc
	readinessChecks map[string]CheckFunc

	flightMu       sync.Mutex
	livenessFlight *probeCall
	readyFlight    *probeCall
}

// New creates a Registry that starts live (true) and not ready (false) until SetReady(true) is called.
func New(opts ...Option) *Registry {
	r := &Registry{
		checkTimeout:    defaultCheckTimeout,
		livenessChecks:  make(map[string]CheckFunc),
		readinessChecks: make(map[string]CheckFunc),
	}
	r.live.Store(true)
	r.ready.Store(false)
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// SetLive updates the liveness state.
func (r *Registry) SetLive(live bool) {
	r.live.Store(live)
}

// IsLive reports the current liveness state flag.
func (r *Registry) IsLive() bool {
	return r.live.Load()
}

// SetReady updates the readiness state (typically synced with app Ready/Stopping lifecycle).
func (r *Registry) SetReady(ready bool) {
	r.ready.Store(ready)
}

// IsReady reports the current readiness state flag.
func (r *Registry) IsReady() bool {
	return r.ready.Load()
}

// AddLivenessCheck registers a named check evaluated by /healthz.
func (r *Registry) AddLivenessCheck(name string, fn CheckFunc) {
	if name == "" || fn == nil {
		return
	}
	r.mu.Lock()
	r.livenessChecks[name] = fn
	r.mu.Unlock()
}

// AddReadinessCheck registers a named check evaluated by /readyz.
func (r *Registry) AddReadinessCheck(name string, fn CheckFunc) {
	if name == "" || fn == nil {
		return
	}
	r.mu.Lock()
	r.readinessChecks[name] = fn
	r.mu.Unlock()
}

// AddChecker registers a Checker as a readiness check under name.
func (r *Registry) AddChecker(name string, c Checker) {
	if c == nil {
		return
	}
	r.AddReadinessCheck(name, c.CheckHealth)
}

// HasReadinessCheck reports whether a readiness check is currently registered under name.
func (r *Registry) HasReadinessCheck(name string) bool {
	if name == "" {
		return false
	}
	r.mu.RLock()
	_, ok := r.readinessChecks[name]
	r.mu.RUnlock()
	return ok
}

// RemoveLivenessCheck unregisters the named liveness check if present.
func (r *Registry) RemoveLivenessCheck(name string) {
	if name == "" {
		return
	}
	r.mu.Lock()
	delete(r.livenessChecks, name)
	r.mu.Unlock()
}

// RemoveReadinessCheck unregisters the named readiness check if present.
func (r *Registry) RemoveReadinessCheck(name string) {
	if name == "" {
		return
	}
	r.mu.Lock()
	delete(r.readinessChecks, name)
	r.mu.Unlock()
}

// RemoveChecker unregisters the readiness check previously added under name.
func (r *Registry) RemoveChecker(name string) {
	r.RemoveReadinessCheck(name)
}

// CheckLiveness evaluates the liveness flag and all registered liveness checks.
func (r *Registry) CheckLiveness(ctx context.Context) (Report, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !r.live.Load() {
		return Report{
			Status: "unavailable",
			Checks: map[string]string{"lifecycle": "not live"},
		}, false
	}
	return r.runChecks(ctx, false)
}

// CheckReadiness evaluates the readiness flag and all registered readiness checks.
func (r *Registry) CheckReadiness(ctx context.Context) (Report, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !r.ready.Load() {
		return Report{
			Status: "unavailable",
			Checks: map[string]string{"lifecycle": "not ready"},
		}, false
	}
	return r.runChecks(ctx, true)
}

func (r *Registry) runChecks(ctx context.Context, readiness bool) (Report, bool) {
	if err := ctx.Err(); err != nil {
		return Report{
			Status: "unavailable",
			Checks: map[string]string{"context": err.Error()},
		}, false
	}

	r.mu.RLock()
	var src map[string]CheckFunc
	if readiness {
		src = r.readinessChecks
	} else {
		src = r.livenessChecks
	}
	checks := make(map[string]CheckFunc, len(src))
	for k, v := range src {
		checks[k] = v
	}
	r.mu.RUnlock()

	if len(checks) == 0 {
		return Report{Status: "ok"}, true
	}

	// Coalesce concurrent identical probes so unauthenticated probe floods cannot
	// amplify into unbounded concurrent health-check goroutines.
	r.flightMu.Lock()
	var call *probeCall
	var leader bool
	if readiness {
		if r.readyFlight == nil {
			r.readyFlight = &probeCall{done: make(chan struct{})}
			leader = true
		}
		call = r.readyFlight
	} else {
		if r.livenessFlight == nil {
			r.livenessFlight = &probeCall{done: make(chan struct{})}
			leader = true
		}
		call = r.livenessFlight
	}
	r.flightMu.Unlock()

	if leader {
		go func() {
			rep, ok := r.executeProbeChecks(checks)
			call.report = rep
			call.ok = ok

			r.flightMu.Lock()
			if readiness {
				r.readyFlight = nil
			} else {
				r.livenessFlight = nil
			}
			r.flightMu.Unlock()
			close(call.done)
		}()
	}

	select {
	case <-call.done:
		return cloneReport(call.report), call.ok
	case <-ctx.Done():
		errMsg := ctx.Err().Error()
		res := make(map[string]string, len(checks))
		for name := range checks {
			res[name] = errMsg
		}
		return Report{Status: "unavailable", Checks: res}, false
	}
}

func (r *Registry) executeProbeChecks(checks map[string]CheckFunc) (Report, bool) {
	checkCtx, cancel := context.WithTimeout(context.Background(), r.checkTimeout)
	defer cancel()

	results := make(map[string]string, len(checks))
	var (
		resMu    sync.Mutex
		wg       sync.WaitGroup
		ok       = true
		sealed   bool
		allEnded = make(chan struct{})
	)

	for name, fn := range checks {
		wg.Add(1)
		go func(n string, f CheckFunc) {
			defer wg.Done()
			var err error
			func() {
				defer func() {
					if rec := recover(); rec != nil {
						err = fmt.Errorf("health check panicked: %v", rec)
					}
				}()
				err = f(checkCtx)
			}()

			resMu.Lock()
			if !sealed {
				if err != nil {
					ok = false
					results[n] = err.Error()
				} else {
					results[n] = "ok"
				}
			}
			resMu.Unlock()
		}(name, fn)
	}

	go func() {
		wg.Wait()
		close(allEnded)
	}()

	select {
	case <-allEnded:
	case <-checkCtx.Done():
		resMu.Lock()
		sealed = true
		ok = false
		timeoutMsg := checkCtx.Err().Error()
		for name := range checks {
			if _, done := results[name]; !done {
				results[name] = timeoutMsg
			}
		}
		resMu.Unlock()
	}

	resMu.Lock()
	sealed = true
	finalOK := ok
	snapshot := make(map[string]string, len(results))
	for k, v := range results {
		snapshot[k] = v
	}
	resMu.Unlock()

	status := "ok"
	if !finalOK {
		status = "unavailable"
	}
	return Report{Status: status, Checks: snapshot}, finalOK
}

func cloneReport(rep Report) Report {
	if len(rep.Checks) == 0 {
		return Report{Status: rep.Status}
	}
	cp := make(map[string]string, len(rep.Checks))
	for k, v := range rep.Checks {
		cp[k] = v
	}
	return Report{Status: rep.Status, Checks: cp}
}

func redactReport(rep Report) Report {
	if len(rep.Checks) == 0 {
		return rep
	}
	cp := make(map[string]string, len(rep.Checks))
	for k, v := range rep.Checks {
		if v == "ok" || (k == "lifecycle" && (v == "not live" || v == "not ready")) {
			cp[k] = v
		} else {
			cp[k] = "unhealthy"
		}
	}
	return Report{Status: rep.Status, Checks: cp}
}

// LivenessHandler returns an http.Handler serving liveness checks (200 OK or 503).
func (r *Registry) LivenessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		report, ok := r.CheckLiveness(req.Context())
		if !r.exposeDetails {
			report = redactReport(report)
		}
		writeReport(w, report, ok)
	})
}

// ReadinessHandler returns an http.Handler serving readiness checks (200 OK or 503).
func (r *Registry) ReadinessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		report, ok := r.CheckReadiness(req.Context())
		if !r.exposeDetails {
			report = redactReport(report)
		}
		writeReport(w, report, ok)
	})
}

// RegisterRoutes mounts /healthz (liveness) and /readyz (readiness) on mux.
func (r *Registry) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle("GET /healthz", r.LivenessHandler())
	mux.Handle("GET /readyz", r.ReadinessHandler())
}

func writeReport(w http.ResponseWriter, report Report, ok bool) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if ok {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(report)
}
