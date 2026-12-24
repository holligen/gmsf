package middleware

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/holligen/gmsf/logging"
)

// DefaultRequestIDHeader is the default HTTP header inspected and written by RequestID.
const DefaultRequestIDHeader = "X-Request-ID"

// Middleware wraps an http.Handler to add cross-cutting behavior.
type Middleware func(http.Handler) http.Handler

// Chain wraps h with mws such that mws[0] is the outermost middleware.
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] != nil {
			h = mws[i](h)
		}
	}
	return h
}

// RequestIDFromContext returns the correlation ID stored in ctx (across HTTP,
// gRPC, or Kafka), or "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	return logging.RequestIDFromContext(ctx)
}

// RequestID ensures every request has a validated correlation ID (reusing headerName
// when it is 1..128 visible ASCII characters, or generating a random 128-bit hex ID),
// sets it on the response header, stores it in context, and attaches it via logging.WithRequestID.
func RequestID(headerName string) Middleware {
	if headerName == "" {
		headerName = DefaultRequestIDHeader
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(headerName)
			if !logging.IsValidRequestID(id) {
				id = generateID()
			}
			w.Header().Set(headerName, id)
			ctx := logging.WithRequestID(r.Context(), id)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func generateID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().UTC().Format("20060102150405.000000000")))
	}
	return hex.EncodeToString(b[:])
}

// MaxBodyBytes caps incoming request body reads using http.MaxBytesReader to
// protect handlers against unbounded payload memory exhaustion.
func MaxBodyBytes(maxBytes int64) Middleware {
	return func(next http.Handler) http.Handler {
		if maxBytes <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			}
			next.ServeHTTP(w, r)
		})
	}
}

// MaxBodyBytesFunc caps incoming request body reads using a dynamically evaluated
// byte limit (e.g. from config.Section[int64].Get). Returning <= 0 on a request
// skips attaching a body size limit for that request.
func MaxBodyBytesFunc(fn func() int64) Middleware {
	return func(next http.Handler) http.Handler {
		if fn == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if maxBytes := fn(); maxBytes > 0 && r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			}
			next.ServeHTTP(w, r)
		})
	}
}

// Recovery catches panics in downstream handlers (re-panicking http.ErrAbortHandler
// to preserve stdlib stream-abort semantics), logs the panic and stack trace,
// and writes a 500 Internal Server Error response if final headers have not been sent
// and the connection has not been hijacked.
func Recovery(logger *slog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rw := &statusWriter{ResponseWriter: w}
			defer func() {
				if rec := recover(); rec != nil {
					if rec == http.ErrAbortHandler {
						panic(rec)
					}
					log := logger
					if log == nil {
						log = logging.FromContext(r.Context())
					}
					log.ErrorContext(
						r.Context(),
						"http handler panic recovered",
						"panic", rec,
						"method", r.Method,
						"path", r.URL.Path,
						"stack", string(debug.Stack()),
					)
					if !rw.wroteHeader && !rw.hijacked {
						http.Error(rw, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
					}
				}
			}()
			next.ServeHTTP(rw, r)
		})
	}
}

// AccessLog emits a structured slog record after each HTTP request completes.
func AccessLog(logger *slog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rw, r)

			log := logger
			if log == nil {
				log = logging.FromContext(r.Context())
			}
			dur := time.Since(start)
			attrs := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"status", rw.status,
				"bytes", rw.bytes,
				"duration_ms", dur.Milliseconds(),
				"remote_addr", r.RemoteAddr,
			}
			if id := RequestIDFromContext(r.Context()); id != "" && !logging.HandlesContextAttrs(log) {
				attrs = append(attrs, "request_id", id)
			}

			switch {
			case rw.status >= 500:
				log.ErrorContext(r.Context(), "http request", attrs...)
			case rw.status >= 400:
				log.WarnContext(r.Context(), "http request", attrs...)
			default:
				log.InfoContext(r.Context(), "http request", attrs...)
			}
		})
	}
}

// Timeout attaches a cooperative deadline to the request context.
// Combined with http.Server timeouts, this bounds downstream handler and I/O work
// without breaking streaming or http.Flusher semantics.
func Timeout(d time.Duration) Middleware {
	return func(next http.Handler) http.Handler {
		if d <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// TimeoutFunc attaches a cooperative deadline to the request context using a
// dynamically evaluated duration (e.g. from config.Section[time.Duration].Get).
// Returning <= 0 on a request skips attaching a deadline for that request.
func TimeoutFunc(fn func() time.Duration) Middleware {
	return func(next http.Handler) http.Handler {
		if fn == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d := fn()
			if d <= 0 {
				next.ServeHTTP(w, r)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	bytes       int
	wroteHeader bool
	hijacked    bool
}

func (w *statusWriter) WriteHeader(code int) {
	if code >= 100 && code <= 199 {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += n
	return n, err
}

// Flush implements http.Flusher, forwarding flushes to the underlying ResponseWriter.
func (w *statusWriter) Flush() {
	if !w.wroteHeader && !w.hijacked {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Hijack implements http.Hijacker, delegating connection takeover to the underlying ResponseWriter.
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("middleware: underlying ResponseWriter does not implement http.Hijacker")
	}
	conn, rw, err := hj.Hijack()
	if err == nil {
		w.hijacked = true
	}
	return conn, rw, err
}

// Unwrap supports http.ResponseController (Flusher, Hijacker, SetWriteDeadline, etc.).
func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
