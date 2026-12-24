package logging

import (
	"context"
	"log/slog"
)

type ctxLoggerKey struct{}
type ctxAttrsKey struct{}
type ctxRequestIDKey struct{}

// MaxRequestIDLen is the maximum accepted length of a request/correlation ID.
const MaxRequestIDLen = 128

// IsValidRequestID reports whether id is 1..128 visible ASCII characters (0x21..0x7e).
func IsValidRequestID(id string) bool {
	if len(id) == 0 || len(id) > MaxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

// WithRequestID stores a validated correlation ID in ctx (shared across HTTP,
// gRPC, and Kafka packages) and attaches it as a "request_id" slog attribute.
// Invalid or empty IDs return ctx unchanged.
func WithRequestID(ctx context.Context, id string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if !IsValidRequestID(id) {
		return ctx
	}
	ctx = context.WithValue(ctx, ctxRequestIDKey{}, id)
	existing := AttrsFromContext(ctx)
	combined := make([]slog.Attr, 0, len(existing)+1)
	for _, a := range existing {
		if a.Key == "request_id" {
			continue
		}
		combined = append(combined, a)
	}
	combined = append(combined, slog.String("request_id", id))
	return context.WithValue(ctx, ctxAttrsKey{}, combined)
}

// RequestIDFromContext returns the correlation ID stored in ctx via WithRequestID, or "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(ctxRequestIDKey{}).(string)
	return id
}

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
