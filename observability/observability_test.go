package observability

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type traceIDKey struct{}

type fakeSpan struct {
	mu    sync.Mutex
	name  string
	ended bool
	errs  []error
	attrs []Attribute
}

func (s *fakeSpan) End() {
	s.mu.Lock()
	s.ended = true
	s.mu.Unlock()
}

func (s *fakeSpan) RecordError(err error) {
	s.mu.Lock()
	s.errs = append(s.errs, err)
	s.mu.Unlock()
}

func (s *fakeSpan) SetAttributes(attrs ...Attribute) {
	s.mu.Lock()
	s.attrs = append(s.attrs, attrs...)
	s.mu.Unlock()
}

type fakeTracer struct {
	mu    sync.Mutex
	spans []*fakeSpan
}

func (t *fakeTracer) Start(ctx context.Context, spanName string, attrs ...Attribute) (context.Context, Span) {
	sp := &fakeSpan{name: spanName, attrs: append([]Attribute(nil), attrs...)}
	t.mu.Lock()
	t.spans = append(t.spans, sp)
	t.mu.Unlock()
	return ctx, sp
}

type fakePropagator struct{}

func (fakePropagator) Inject(ctx context.Context, carrier TextMapCarrier) {
	if id, _ := ctx.Value(traceIDKey{}).(string); id != "" {
		carrier.Set("traceparent", id)
	}
}

func (fakePropagator) Extract(ctx context.Context, carrier TextMapCarrier) context.Context {
	if id := carrier.Get("traceparent"); id != "" {
		return context.WithValue(ctx, traceIDKey{}, id)
	}
	return ctx
}

func TestNoopOverheadFastPath(t *testing.T) {
	t.Parallel()

	called := false
	base := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusAccepted)
	})
	wrapped := HTTPMiddleware(nil, NoopTracer(), NoopPropagator())(base)
	rr := httptest.NewRecorder()
	wrapped.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/noop", nil))
	if !called || rr.Code != http.StatusAccepted {
		t.Fatalf("expected direct handler execution; called=%v code=%d", called, rr.Code)
	}
}

func TestPrometheusMetricsAndTracePropagation(t *testing.T) {
	t.Parallel()

	m := NewMetrics(WithDisableGoCollector())
	tracer := &fakeTracer{}
	prop := fakePropagator{}

	// 1. HTTP middleware extracts traceparent and records metrics.
	var httpTraceID string
	mux := http.NewServeMux()
	m.RegisterRoutes(mux)
	mux.Handle("GET /items", HTTPMiddleware(m, tracer, prop)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpTraceID, _ = r.Context().Value(traceIDKey{}).(string)
		w.WriteHeader(http.StatusCreated)
	})))

	req := httptest.NewRequest(http.MethodGet, "/items", nil)
	req.Header.Set("traceparent", "00-trace123-span456-01")
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	if rr.Code != http.StatusCreated {
		t.Fatalf("HTTP status = %d, want 201", rr.Code)
	}
	if httpTraceID != "00-trace123-span456-01" {
		t.Fatalf("HTTP extracted traceparent = %q, want %q", httpTraceID, "00-trace123-span456-01")
	}

	// 2. gRPC unary interceptor extracts metadata traceparent and records metrics.
	unary := GRPCUnaryInterceptor(m, tracer, prop)
	inCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("traceparent", "00-grpc-trace-01"))
	var grpcTraceID string
	_, err := unary(inCtx, "req", &grpc.UnaryServerInfo{FullMethod: "/pkg.Svc/Ping"}, func(ctx context.Context, req any) (any, error) {
		grpcTraceID, _ = ctx.Value(traceIDKey{}).(string)
		return nil, status.Error(codes.InvalidArgument, "bad input")
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("gRPC code = %v, want InvalidArgument", status.Code(err))
	}
	if grpcTraceID != "00-grpc-trace-01" {
		t.Fatalf("gRPC extracted traceparent = %q, want %q", grpcTraceID, "00-grpc-trace-01")
	}

	// 3. Kafka inject + consume extracts traceparent and records metrics.
	kafkaHeaders := map[string]string{}
	InjectTraceContext(context.WithValue(context.Background(), traceIDKey{}, "00-kafka-trace-01"), prop, MapCarrier(kafkaHeaders))
	var kafkaTraceID string
	_ = InstrumentKafkaConsume(context.Background(), "orders", kafkaHeaders, m, tracer, prop, func(ctx context.Context) error {
		kafkaTraceID, _ = ctx.Value(traceIDKey{}).(string)
		return errors.New("db timeout")
	})
	m.RecordKafkaProduce("orders.dlq", nil)
	if kafkaTraceID != "00-kafka-trace-01" {
		t.Fatalf("Kafka extracted traceparent = %q, want %q", kafkaTraceID, "00-kafka-trace-01")
	}

	// 4. Verify all spans ended and /metrics exposes HTTP, gRPC, and Kafka metrics.
	if len(tracer.spans) != 3 {
		t.Fatalf("recorded spans = %d, want 3", len(tracer.spans))
	}
	for _, sp := range tracer.spans {
		if !sp.ended {
			t.Errorf("span %q was not ended", sp.name)
		}
	}

	metricsRR := httptest.NewRecorder()
	mux.ServeHTTP(metricsRR, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metricsRR.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", metricsRR.Code)
	}
	body := metricsRR.Body.String()
	for _, metricName := range []string{
		"gmsf_http_requests_total",
		"gmsf_http_request_duration_seconds",
		"gmsf_grpc_requests_total",
		"gmsf_grpc_request_duration_seconds",
		"gmsf_kafka_messages_consumed_total",
		"gmsf_kafka_consume_duration_seconds",
		"gmsf_kafka_messages_produced_total",
	} {
		if !strings.Contains(body, metricName) {
			t.Errorf("/metrics output missing %q", metricName)
		}
	}
}

func TestHTTPMiddlewareRoutePatternCardinalityProtection(t *testing.T) {
	t.Parallel()

	m := NewMetrics(WithDisableGoCollector())
	tracer := &fakeTracer{}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	m.RegisterRoutes(mux)

	// Wrap mux externally (matching httptransport.WithMiddleware).
	wrapped := HTTPMiddleware(m, tracer, nil)(mux)

	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/orders/ord-001"},
		{http.MethodGet, "/api/orders/ord-002"},
		{http.MethodGet, "/unmatched-uuid-111"},
		{http.MethodGet, "/unmatched-uuid-222"},
		{"ATTACKVERB", "/unmatched-uuid-333"},
	} {
		rr := httptest.NewRecorder()
		wrapped.ServeHTTP(rr, httptest.NewRequest(tc.method, tc.path, nil))
	}

	metricsRR := httptest.NewRecorder()
	mux.ServeHTTP(metricsRR, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := metricsRR.Body.String()

	if !strings.Contains(body, `route="/api/orders/{id}"`) {
		t.Fatalf("expected normalized ServeMux pattern route=\"/api/orders/{id}\" in metrics:\n%s", body)
	}
	if !strings.Contains(body, `route="unmatched"`) {
		t.Fatalf("expected route=\"unmatched\" for 404 paths in metrics:\n%s", body)
	}
	if !strings.Contains(body, `method="OTHER"`) {
		t.Fatalf("expected method=\"OTHER\" for non-standard verb in metrics:\n%s", body)
	}
	for _, rawLeak := range []string{"ord-001", "ord-002", "unmatched-uuid", "ATTACKVERB"} {
		if strings.Contains(body, rawLeak) {
			t.Fatalf("metrics leaked unbounded high-cardinality label %q:\n%s", rawLeak, body)
		}
	}
}

func TestPanicMetricsAndGRPCUnknownServiceCardinalityProtection(t *testing.T) {
	t.Parallel()

	m := NewMetrics(WithDisableGoCollector())
	tracer := &fakeTracer{}

	// 1. Unrecovered HTTP panic still records status="500" metric and span error before unwinding.
	panickingHTTP := HTTPMiddleware(m, tracer, nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, ok := w.(http.Flusher); !ok {
			t.Error("expected observability statusRecorder to implement http.Flusher")
		}
		panic("unrecovered http boom")
	}))
	func() {
		defer func() { _ = recover() }()
		panickingHTTP.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/boom", nil))
	}()

	// 2. UnknownServiceHandler (srv == nil) normalizes arbitrary client method path to "/unknown".
	streamInt := GRPCStreamInterceptor(m, tracer, nil)
	_ = streamInt(nil, &fakeServerStream{ctx: context.Background()}, &grpc.StreamServerInfo{
		FullMethod: "/attacker.RandomUUID12345/ExploitMethod999",
	}, func(any, grpc.ServerStream) error {
		return status.Error(codes.Unimplemented, "unknown")
	})

	// 3. Unrecovered Kafka panic records error metric and span error.
	func() {
		defer func() { _ = recover() }()
		_ = InstrumentKafkaConsume(context.Background(), "events", nil, m, tracer, nil, func(context.Context) error {
			panic("kafka boom")
		})
	}()

	rr := httptest.NewRecorder()
	m.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rr.Body.String()

	if !strings.Contains(body, `gmsf_http_requests_total{method="GET",route="unmatched",status="500"} 1`) {
		t.Fatalf("expected HTTP panic 500 metric in:\n%s", body)
	}
	if !strings.Contains(body, `gmsf_grpc_requests_total{code="Unimplemented",method="/unknown",rpc_type="stream"} 1`) {
		t.Fatalf("expected normalized /unknown gRPC stream metric in:\n%s", body)
	}
	if strings.Contains(body, "RandomUUID12345") {
		t.Fatalf("leaked high-cardinality unknown gRPC method in:\n%s", body)
	}
	if !strings.Contains(body, `gmsf_kafka_messages_consumed_total{status="error",topic="events"} 1`) {
		t.Fatalf("expected Kafka panic error metric in:\n%s", body)
	}
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *fakeServerStream) Context() context.Context { return f.ctx }
