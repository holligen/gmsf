package logging

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
)

type opKind uint8

const (
	opAttrs opKind = iota + 1
	opGroup
)

type handlerOp struct {
	kind  opKind
	attrs []slog.Attr
	group string
}

type derivedCache struct {
	gen uint64
	h   slog.Handler
}

// swappableHandler dynamically resolves the active slog.Handler on Logger,
// replaying any WithAttrs / WithGroup derivations whenever Logger.Reconfigure
// swaps the underlying output handlers.
type swappableHandler struct {
	logger *Logger
	ops    []handlerOp
	cached atomic.Pointer[derivedCache]
}

func (s *swappableHandler) resolve() slog.Handler {
	st := s.logger.state.Load()
	if st == nil {
		return slog.DiscardHandler
	}
	if len(s.ops) == 0 {
		return st.base
	}
	if c := s.cached.Load(); c != nil && c.gen == st.gen {
		return c.h
	}

	h := st.base
	for _, op := range s.ops {
		switch op.kind {
		case opAttrs:
			h = h.WithAttrs(op.attrs)
		case opGroup:
			h = h.WithGroup(op.group)
		}
	}
	s.cached.Store(&derivedCache{gen: st.gen, h: h})
	return h
}

func (s *swappableHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return s.resolve().Enabled(ctx, level)
}

func (s *swappableHandler) Handle(ctx context.Context, r slog.Record) error {
	s.logger.writeMu.RLock()
	defer s.logger.writeMu.RUnlock()
	return s.resolve().Handle(ctx, r)
}

func (s *swappableHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return s
	}
	cpAttrs := make([]slog.Attr, len(attrs))
	copy(cpAttrs, attrs)
	nextOps := make([]handlerOp, len(s.ops)+1)
	copy(nextOps, s.ops)
	nextOps[len(s.ops)] = handlerOp{kind: opAttrs, attrs: cpAttrs}
	return &swappableHandler{
		logger: s.logger,
		ops:    nextOps,
	}
}

func (s *swappableHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return s
	}
	nextOps := make([]handlerOp, len(s.ops)+1)
	copy(nextOps, s.ops)
	nextOps[len(s.ops)] = handlerOp{kind: opGroup, group: name}
	return &swappableHandler{
		logger: s.logger,
		ops:    nextOps,
	}
}

// multiHandler fans out log records to multiple slog.Handlers.
type multiHandler struct {
	handlers []slog.Handler
}

func (m *multiHandler) Enabled(ctx context.Context, level slog.Level) bool {
	for _, h := range m.handlers {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (m *multiHandler) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	for _, h := range m.handlers {
		if h.Enabled(ctx, r.Level) {
			if err := h.Handle(ctx, r.Clone()); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (m *multiHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Handler, len(m.handlers))
	for i, h := range m.handlers {
		next[i] = h.WithAttrs(attrs)
	}
	return &multiHandler{handlers: next}
}

func (m *multiHandler) WithGroup(name string) slog.Handler {
	next := make([]slog.Handler, len(m.handlers))
	for i, h := range m.handlers {
		next[i] = h.WithGroup(name)
	}
	return &multiHandler{handlers: next}
}

// contextHandler injects attributes attached via logging.WithAttrs(ctx, ...).
type contextHandler struct {
	next slog.Handler
}

func (c *contextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return c.next.Enabled(ctx, level)
}

func (c *contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if attrs := AttrsFromContext(ctx); len(attrs) > 0 {
		r = r.Clone()
		r.AddAttrs(attrs...)
	}
	return c.next.Handle(ctx, r)
}

func (c *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &contextHandler{next: c.next.WithAttrs(attrs)}
}

func (c *contextHandler) WithGroup(name string) slog.Handler {
	return &contextHandler{next: c.next.WithGroup(name)}
}
