package observability

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	hijacked    bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if code >= 100 && code <= 199 {
		r.ResponseWriter.WriteHeader(code)
		return
	}
	if !r.wroteHeader {
		r.status = code
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	return r.ResponseWriter.Write(p)
}

func (r *statusRecorder) Flush() {
	if !r.wroteHeader && !r.hijacked {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := r.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("observability: underlying ResponseWriter does not implement http.Hijacker")
	}
	conn, rw, err := hj.Hijack()
	if err == nil {
		r.hijacked = true
	}
	return conn, rw, err
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func normalizeHTTPMethod(method string) string {
	switch method {
	case http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodConnect,
		http.MethodOptions,
		http.MethodTrace:
		return method
	default:
		return "OTHER"
	}
}

func normalizeRoutePattern(pattern string) string {
	p := strings.TrimSpace(pattern)
	if p == "" {
		return "unmatched"
	}
	// Strip optional Go 1.22+ ServeMux leading method prefix (e.g. "GET /api/orders/{id}" -> "/api/orders/{id}").
	if _, rest, ok := strings.Cut(p, " "); ok {
		rest = strings.TrimSpace(rest)
		if rest != "" {
			return rest
		}
	}
	return p
}

func normalizeGRPCMethod(fullMethod string, unknownService bool) string {
	if unknownService || !isValidGRPCFullMethod(fullMethod) {
		return "/unknown"
	}
	return fullMethod
}

func isValidGRPCFullMethod(m string) bool {
	if len(m) < 4 || len(m) > 256 || m[0] != '/' {
		return false
	}
	slashIdx := strings.IndexByte(m[1:], '/')
	if slashIdx <= 0 {
		return false
	}
	rest := m[1+slashIdx+1:]
	if len(rest) == 0 || strings.IndexByte(rest, '/') >= 0 {
		return false
	}
	for i := 0; i < len(m); i++ {
		if m[i] <= 0x20 || m[i] > 0x7e {
			return false
		}
	}
	return true
}

type routeHolderCtxKey struct{}

// SetMatchedRoute records the matched router pattern (e.g. from net/http.ServeMux)
// into ctx so outer HTTPMiddleware preserves the low-cardinality route template
// even when inner middlewares clone *http.Request via r.WithContext.
func SetMatchedRoute(ctx context.Context, pattern string) {
	if ctx == nil || pattern == "" {
		return
	}
	if holder, ok := ctx.Value(routeHolderCtxKey{}).(*string); ok && holder != nil {
		*holder = pattern
	}
}

// HTTPMiddleware instruments an http.Handler with Prometheus metrics and pluggable tracing.
// Route labels are derived strictly from matched ServeMux patterns (falling back to
// "unmatched") to prevent unbounded Prometheus label cardinality on dynamic URL paths.
// When m is nil and tracer/prop are nil or no-op, it returns next directly with zero overhead.
func HTTPMiddleware(m *Metrics, tracer Tracer, prop Propagator) func(http.Handler) http.Handler {
	noTrace := isNoopTracer(tracer)
	noProp := isNoopPropagator(prop)
	if m == nil && noTrace && noProp {
		return func(next http.Handler) http.Handler { return next }
	}
	if tracer == nil {
		tracer = NoopTracer()
	}
	if prop == nil {
		prop = NoopPropagator()
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ctx := prop.Extract(r.Context(), HeaderCarrier(r.Header))
			var matchedPattern string
			ctx = context.WithValue(ctx, routeHolderCtxKey{}, &matchedPattern)
			method := normalizeHTTPMethod(r.Method)

			spanName := method
			if r.Pattern != "" {
				spanName = method + " " + normalizeRoutePattern(r.Pattern)
			}

			var span Span
			ctx, span = tracer.Start(ctx, spanName,
				Attribute{Key: "http.method", Value: method},
			)
			defer span.End()

			req := r.WithContext(ctx)
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			var completed bool
			defer func() {
				rawPattern := req.Pattern
				if rawPattern == "" {
					rawPattern = matchedPattern
				}
				route := normalizeRoutePattern(rawPattern)
				statusCode := rec.status
				if !completed {
					if !rec.wroteHeader && !rec.hijacked {
						statusCode = http.StatusInternalServerError
					}
					span.RecordError(fmt.Errorf("http handler panicked (status %d)", statusCode))
				} else if statusCode >= 500 {
					span.RecordError(fmt.Errorf("http status %d", statusCode))
				}
				span.SetAttributes(
					Attribute{Key: "http.route", Value: route},
					Attribute{Key: "http.status_code", Value: statusCode},
				)
				m.RecordHTTP(method, route, statusCode, time.Since(start))
			}()

			next.ServeHTTP(rec, req)
			completed = true
		})
	}
}

// GRPCUnaryInterceptor instruments unary gRPC handlers with Prometheus metrics and pluggable tracing.
func GRPCUnaryInterceptor(m *Metrics, tracer Tracer, prop Propagator) grpc.UnaryServerInterceptor {
	noTrace := isNoopTracer(tracer)
	noProp := isNoopPropagator(prop)
	if m == nil && noTrace && noProp {
		return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(ctx, req)
		}
	}
	if tracer == nil {
		tracer = NoopTracer()
	}
	if prop == nil {
		prop = NoopPropagator()
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = prop.Extract(ctx, MetadataCarrier(md))
		}

		method := normalizeGRPCMethod(info.FullMethod, false)
		ctx, span := tracer.Start(ctx, method,
			Attribute{Key: "rpc.system", Value: "grpc"},
			Attribute{Key: "rpc.method", Value: method},
		)
		defer span.End()

		var (
			resp      any
			err       error
			completed bool
		)
		defer func() {
			codeStr := codes.Internal.String()
			if completed {
				codeStr = status.Code(err).String()
				if err != nil {
					span.RecordError(err)
				}
			} else {
				span.RecordError(errors.New("grpc unary handler panicked"))
			}
			span.SetAttributes(Attribute{Key: "rpc.grpc.status_code", Value: codeStr})
			m.RecordGRPC(method, "unary", codeStr, time.Since(start))
		}()

		resp, err = handler(ctx, req)
		completed = true
		return resp, err
	}
}

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// GRPCStreamInterceptor instruments streaming gRPC handlers with Prometheus metrics and pluggable tracing.
func GRPCStreamInterceptor(m *Metrics, tracer Tracer, prop Propagator) grpc.StreamServerInterceptor {
	noTrace := isNoopTracer(tracer)
	noProp := isNoopPropagator(prop)
	if m == nil && noTrace && noProp {
		return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, ss)
		}
	}
	if tracer == nil {
		tracer = NoopTracer()
	}
	if prop == nil {
		prop = NoopPropagator()
	}

	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		ctx := ss.Context()
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = prop.Extract(ctx, MetadataCarrier(md))
		}

		// When grpc.UnknownServiceHandler is configured, grpc passes srv == nil;
		// normalize unknown methods to "/unknown" to prevent unbounded metric cardinality.
		method := normalizeGRPCMethod(info.FullMethod, srv == nil)
		ctx, span := tracer.Start(ctx, method,
			Attribute{Key: "rpc.system", Value: "grpc"},
			Attribute{Key: "rpc.method", Value: method},
		)
		defer span.End()

		var (
			err       error
			completed bool
		)
		defer func() {
			codeStr := codes.Internal.String()
			if completed {
				codeStr = status.Code(err).String()
				if err != nil {
					span.RecordError(err)
				}
			} else {
				span.RecordError(errors.New("grpc stream handler panicked"))
			}
			span.SetAttributes(Attribute{Key: "rpc.grpc.status_code", Value: codeStr})
			m.RecordGRPC(method, "stream", codeStr, time.Since(start))
		}()

		err = handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
		completed = true
		return err
	}
}

// InstrumentKafkaConsume extracts trace context from headers, starts a span,
// invokes fn, and records Kafka consumption metrics.
func InstrumentKafkaConsume(
	ctx context.Context,
	topic string,
	headers map[string]string,
	m *Metrics,
	tracer Tracer,
	prop Propagator,
	fn func(context.Context) error,
) error {
	if m == nil && isNoopTracer(tracer) && isNoopPropagator(prop) {
		return fn(ctx)
	}
	if tracer == nil {
		tracer = NoopTracer()
	}
	if prop == nil {
		prop = NoopPropagator()
	}

	start := time.Now()
	if len(headers) > 0 {
		ctx = prop.Extract(ctx, MapCarrier(headers))
	}
	ctx, span := tracer.Start(ctx, "kafka.consume "+topic,
		Attribute{Key: "messaging.system", Value: "kafka"},
		Attribute{Key: "messaging.destination", Value: topic},
	)
	defer span.End()

	var (
		err       error
		completed bool
	)
	defer func() {
		recErr := err
		if !completed {
			recErr = errors.New("kafka consume handler panicked")
		}
		if recErr != nil {
			span.RecordError(recErr)
		}
		m.RecordKafkaConsume(topic, time.Since(start), recErr)
	}()

	err = fn(ctx)
	completed = true
	return err
}

// InjectTraceContext injects trace context from ctx into carrier using prop.
func InjectTraceContext(ctx context.Context, prop Propagator, carrier TextMapCarrier) {
	if isNoopPropagator(prop) || carrier == nil {
		return
	}
	prop.Inject(ctx, carrier)
}
