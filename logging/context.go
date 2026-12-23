package logging

import (
	"context"
	"log/slog"
)

type ctxLoggerKey struct{}
type ctxAttrsKey struct{}

// WithLogger returns a child context carrying logger.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	if logger == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxLoggerKey{}, logger)
}

// FromContext retrieves the *slog.Logger stored in ctx, or slog.Default() if absent.
func FromContext(ctx context.Context) *slog.Logger {
	if ctx != nil {
		if l, ok := ctx.Value(ctxLoggerKey{}).(*slog.Logger); ok && l != nil {
			return l
		}
	}
	return slog.Default()
}

// WithAttrs returns a child context with additional slog attributes that are
// automatically attached to log records emitted by a gmsf Logger using *Context methods.
func WithAttrs(ctx context.Context, attrs ...slog.Attr) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	existing := AttrsFromContext(ctx)
	combined := make([]slog.Attr, 0, len(existing)+len(attrs))
	combined = append(combined, existing...)
	combined = append(combined, attrs...)
	return context.WithValue(ctx, ctxAttrsKey{}, combined)
}

// AttrsFromContext returns a copy of any slog attributes attached to ctx via WithAttrs.
func AttrsFromContext(ctx context.Context) []slog.Attr {
	if ctx == nil {
		return nil
	}
	attrs, ok := ctx.Value(ctxAttrsKey{}).([]slog.Attr)
	if !ok || len(attrs) == 0 {
		return nil
	}
	out := make([]slog.Attr, len(attrs))
	copy(out, attrs)
	return out
}

// HandlesContextAttrs reports whether logger automatically injects attributes
// stored via WithAttrs(ctx, ...) when logging with *Context methods.
func HandlesContextAttrs(logger *slog.Logger) bool {
	if logger == nil {
		return false
	}
	_, ok := logger.Handler().(*contextHandler)
	return ok
}
