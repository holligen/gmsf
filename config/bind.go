package config

import (
	"errors"
	"log/slog"
	"reflect"
)

// Reconfigurable is implemented by any subsystem or user component that can
// atomically apply an updated configuration section S at runtime.
type Reconfigurable[S any] interface {
	Reconfigure(cfg S) error
}

// ReconfigureFunc adapts an ordinary function to Reconfigurable[S].
type ReconfigureFunc[S any] func(cfg S) error

// Reconfigure invokes f(cfg).
func (f ReconfigureFunc[S]) Reconfigure(cfg S) error {
	return f(cfg)
}

// RestartRequired may be implemented by an error returned from Reconfigure when
// live-reloadable fields succeeded (or were unchanged) while one or more fields
// require a service restart to take effect.
type RestartRequired interface {
	error
	RestartRequiredFields() []string
}

// BindOption customizes section change bindings and diagnostics.
type BindOption func(*bindOptions)

type bindOptions struct {
	logger        *slog.Logger
	onReloadError func(section string, err error)
}

// WithBindLogger overrides the logger used to report hot-reload events for a binding.
// When unset, the parent Manager's logger is used dynamically.
func WithBindLogger(l *slog.Logger) BindOption {
	return func(o *bindOptions) {
		o.logger = l
	}
}

// WithOnReloadError registers an optional callback invoked whenever a bound
// Reconfigurable target returns a non-RestartRequired error.
func WithOnReloadError(fn func(section string, err error)) BindOption {
	return func(o *bindOptions) {
		o.onReloadError = fn
	}
}

// Section projects a narrow, decoupled sub-configuration view S from a root Manager[T].
// Downstream components can read live snapshots via Get() or subscribe via OnChange/Bind
// without coupling to the root configuration struct T.
type Section[S any] struct {
	get      func() S
	onChange func(func(prev, next S)) func()
	loggerFn func() *slog.Logger
	baseOpts bindOptions
}

// NewSection creates a live projected Section[S] extracted from mgr using extract.
func NewSection[T, S any](mgr *Manager[T], extract func(T) S, opts ...BindOption) *Section[S] {
	var bo bindOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&bo)
		}
	}

	if mgr == nil || extract == nil {
		return &Section[S]{
			get:      func() S { var zero S; return zero },
			onChange: func(func(prev, next S)) func() { return func() {} },
			loggerFn: func() *slog.Logger { return bo.logger },
			baseOpts: bo,
		}
	}

	return &Section[S]{
		get: func() S {
			return extract(mgr.Get())
		},
		onChange: func(fn func(prev, next S)) func() {
			if fn == nil {
				return func() {}
			}
			return mgr.OnChange(func(prev, next T) {
				prevS := extract(prev)
				nextS := extract(next)
				if reflect.DeepEqual(prevS, nextS) {
					return
				}
				fn(prevS, nextS)
			})
		},
		loggerFn: func() *slog.Logger {
			if bo.logger != nil {
				return bo.logger
			}
			return mgr.Logger()
		},
		baseOpts: bo,
	}
}

// Get returns the latest projected section snapshot without locking.
func (s *Section[S]) Get() S {
	if s == nil || s.get == nil {
		var zero S
		return zero
	}
	return s.get()
}

// OnChange registers a callback invoked only when the projected section S changes.
// Returns a function that unregisters the callback.
func (s *Section[S]) OnChange(fn func(prev, next S)) func() {
	if s == nil || s.onChange == nil || fn == nil {
		return func() {}
	}
	return s.onChange(fn)
}

// Bind wires target.Reconfigure to run automatically whenever this section changes,
// emitting structured reload, restart-required, or failure logs.
func (s *Section[S]) Bind(name string, target Reconfigurable[S], opts ...BindOption) func() {
	if s == nil || target == nil {
		return func() {}
	}
	bo := s.baseOpts
	for _, opt := range opts {
		if opt != nil {
			opt(&bo)
		}
	}
	resolveLogger := func() *slog.Logger {
		if bo.logger != nil {
			return bo.logger
		}
		if s.loggerFn != nil {
			return s.loggerFn()
		}
		return nil
	}

	return s.OnChange(func(_, next S) {
		err := target.Reconfigure(next)
		log := resolveLogger()
		if err == nil {
			if log != nil {
				log.Info("config section hot-reloaded", "section", name)
			}
			return
		}

		var rr RestartRequired
		if errors.As(err, &rr) {
			if log != nil {
				log.Warn("config section has fields requiring service restart",
					"section", name,
					"fields", rr.RestartRequiredFields(),
				)
			}
			return
		}

		if bo.onReloadError != nil {
			bo.onReloadError(name, err)
		}
		if log != nil {
			log.Error("config section hot-reload failed; keeping last-known-good state",
				"section", name,
				"error", err,
			)
		}
	})
}

// BindFunc wires fn to run automatically whenever this section changes.
func (s *Section[S]) BindFunc(name string, fn func(S) error, opts ...BindOption) func() {
	if fn == nil {
		return func() {}
	}
	return s.Bind(name, ReconfigureFunc[S](fn), opts...)
}

// Bind subscribes target to sub-configuration S extracted from mgr, calling
// target.Reconfigure whenever S changes and emitting standardized structured logs.
func Bind[T, S any](mgr *Manager[T], name string, extract func(T) S, target Reconfigurable[S], opts ...BindOption) func() {
	if mgr == nil || extract == nil || target == nil {
		return func() {}
	}
	return NewSection(mgr, extract, opts...).Bind(name, target)
}

// BindFunc subscribes fn to sub-configuration S extracted from mgr, calling fn
// whenever S changes and emitting standardized structured logs.
func BindFunc[T, S any](mgr *Manager[T], name string, extract func(T) S, fn func(S) error, opts ...BindOption) func() {
	if fn == nil {
		return func() {}
	}
	return Bind(mgr, name, extract, ReconfigureFunc[S](fn), opts...)
}

// OnSectionChange invokes fn(prevS, nextS) only when the projected sub-configuration S changes.
func OnSectionChange[T, S any](mgr *Manager[T], extract func(T) S, fn func(prev, next S)) func() {
	return NewSection(mgr, extract).OnChange(fn)
}

// WarnImmutable logs a structured warning whenever an immutable configuration
// section S changes at runtime and requires a service restart to take effect.
func WarnImmutable[T, S any](mgr *Manager[T], name string, extract func(T) S, opts ...BindOption) func() {
	if mgr == nil || extract == nil {
		return func() {}
	}
	sec := NewSection(mgr, extract, opts...)
	return sec.OnChange(func(_, _ S) {
		if log := sec.loggerFn(); log != nil {
			log.Warn("config section changed; service restart required", "section", name)
		}
	})
}
