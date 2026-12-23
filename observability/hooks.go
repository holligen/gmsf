package observability

import (
	"context"
	"net/http"
	"strings"

	"google.golang.org/grpc/metadata"
)

// Attribute is a key-value pair attached to a trace span.
type Attribute struct {
	Key   string
	Value any
}

// Span represents an active distributed tracing span.
type Span interface {
	End()
	RecordError(err error)
	SetAttributes(attrs ...Attribute)
}

// Tracer starts spans for instrumented operations (pluggable OpenTelemetry hook).
type Tracer interface {
	Start(ctx context.Context, spanName string, attrs ...Attribute) (context.Context, Span)
}

// TextMapCarrier gets and sets string key-value pairs for cross-process context propagation.
type TextMapCarrier interface {
	Get(key string) string
	Set(key, value string)
}

// Propagator injects and extracts trace context across transport boundaries.
type Propagator interface {
	Inject(ctx context.Context, carrier TextMapCarrier)
	Extract(ctx context.Context, carrier TextMapCarrier) context.Context
}

// MapCarrier adapts a map[string]string (e.g., Kafka headers) to TextMapCarrier.
type MapCarrier map[string]string

// Get returns the value for key (case-insensitive fallback).
func (c MapCarrier) Get(key string) string {
	if v, ok := c[key]; ok {
		return v
	}
	lower := strings.ToLower(key)
	for k, v := range c {
		if strings.ToLower(k) == lower {
			return v
		}
	}
	return ""
}

// Set stores key=value in the map.
func (c MapCarrier) Set(key, value string) {
	c[key] = value
}

// HeaderCarrier adapts net/http.Header to TextMapCarrier.
type HeaderCarrier http.Header

// Get returns the first header value associated with key.
func (c HeaderCarrier) Get(key string) string {
	return http.Header(c).Get(key)
}

// Set sets the header entry associated with key.
func (c HeaderCarrier) Set(key, value string) {
	http.Header(c).Set(key, value)
}

// MetadataCarrier adapts gRPC metadata.MD to TextMapCarrier.
type MetadataCarrier metadata.MD

// Get returns the first metadata value for key.
func (c MetadataCarrier) Get(key string) string {
	vals := metadata.MD(c).Get(strings.ToLower(key))
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

// Set stores key=value in gRPC metadata.
func (c MetadataCarrier) Set(key, value string) {
	metadata.MD(c).Set(strings.ToLower(key), value)
}

type noopSpan struct{}

func (noopSpan) End()                       {}
func (noopSpan) RecordError(error)          {}
func (noopSpan) SetAttributes(...Attribute) {}

type noopTracer struct{}

func (noopTracer) Start(ctx context.Context, _ string, _ ...Attribute) (context.Context, Span) {
	return ctx, noopSpanInstance
}

type noopPropagator struct{}

func (noopPropagator) Inject(context.Context, TextMapCarrier) {}
func (noopPropagator) Extract(ctx context.Context, _ TextMapCarrier) context.Context {
	return ctx
}

var (
	noopSpanInstance       Span       = noopSpan{}
	noopTracerInstance     Tracer     = noopTracer{}
	noopPropagatorInstance Propagator = noopPropagator{}
)

// NoopTracer returns a zero-allocation Tracer that performs no work.
func NoopTracer() Tracer { return noopTracerInstance }

// NoopPropagator returns a zero-allocation Propagator that performs no work.
func NoopPropagator() Propagator { return noopPropagatorInstance }

func isNoopTracer(t Tracer) bool {
	if t == nil {
		return true
	}
	_, ok := t.(noopTracer)
	return ok
}

func isNoopPropagator(p Propagator) bool {
	if p == nil {
		return true
	}
	_, ok := p.(noopPropagator)
	return ok
}
