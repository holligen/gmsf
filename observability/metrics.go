package observability

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MetricsOption configures a Metrics registry.
type MetricsOption func(*metricsOptions)

type metricsOptions struct {
	namespace          string
	disableGoCollector bool
}

// WithNamespace overrides the Prometheus metric namespace prefix (default "gmsf").
func WithNamespace(ns string) MetricsOption {
	return func(o *metricsOptions) {
		if ns != "" {
			o.namespace = ns
		}
	}
}

// WithDisableGoCollector omits the default Go runtime collector from the registry.
func WithDisableGoCollector() MetricsOption {
	return func(o *metricsOptions) {
		o.disableGoCollector = true
	}
}

// Metrics holds an isolated Prometheus registry and standard transport metrics
// for HTTP, gRPC, and Kafka workloads.
type Metrics struct {
	registry *prometheus.Registry

	httpRequestsTotal   *prometheus.CounterVec
	httpRequestDuration *prometheus.HistogramVec

	grpcRequestsTotal   *prometheus.CounterVec
	grpcRequestDuration *prometheus.HistogramVec

	kafkaConsumedTotal   *prometheus.CounterVec
	kafkaConsumeDuration *prometheus.HistogramVec
	kafkaProducedTotal   *prometheus.CounterVec
}

// NewMetrics constructs a new isolated Prometheus Metrics instance.
func NewMetrics(opts ...MetricsOption) *Metrics {
	cfg := metricsOptions{namespace: "gmsf"}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	reg := prometheus.NewRegistry()
	if !cfg.disableGoCollector {
		reg.MustRegister(collectors.NewGoCollector())
	}

	m := &Metrics{
		registry: reg,
		httpRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Subsystem: "http",
			Name:      "requests_total",
			Help:      "Total number of HTTP requests handled.",
		}, []string{"method", "route", "status"}),
		httpRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Subsystem: "http",
			Name:      "request_duration_seconds",
			Help:      "HTTP request latency distribution in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"method", "route"}),
		grpcRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Subsystem: "grpc",
			Name:      "requests_total",
			Help:      "Total number of gRPC requests handled.",
		}, []string{"method", "rpc_type", "code"}),
		grpcRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Subsystem: "grpc",
			Name:      "request_duration_seconds",
			Help:      "gRPC request latency distribution in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"method", "rpc_type"}),
		kafkaConsumedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Subsystem: "kafka",
			Name:      "messages_consumed_total",
			Help:      "Total number of Kafka messages consumed.",
		}, []string{"topic", "status"}),
		kafkaConsumeDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: cfg.namespace,
			Subsystem: "kafka",
			Name:      "consume_duration_seconds",
			Help:      "Kafka message handling latency distribution in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"topic"}),
		kafkaProducedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: cfg.namespace,
			Subsystem: "kafka",
			Name:      "messages_produced_total",
			Help:      "Total number of Kafka messages produced.",
		}, []string{"topic", "status"}),
	}

	reg.MustRegister(
		m.httpRequestsTotal,
		m.httpRequestDuration,
		m.grpcRequestsTotal,
		m.grpcRequestDuration,
		m.kafkaConsumedTotal,
		m.kafkaConsumeDuration,
		m.kafkaProducedTotal,
	)
	return m
}

// Registry returns the underlying *prometheus.Registry for registering custom app metrics.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// Handler returns an http.Handler serving Prometheus metrics in exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RegisterRoutes mounts GET /metrics on mux.
func (m *Metrics) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle("GET /metrics", m.Handler())
}

// RecordHTTP records an HTTP request count and duration.
func (m *Metrics) RecordHTTP(method, route string, statusCode int, dur time.Duration) {
	if m == nil {
		return
	}
	m.httpRequestsTotal.WithLabelValues(method, route, strconv.Itoa(statusCode)).Inc()
	m.httpRequestDuration.WithLabelValues(method, route).Observe(dur.Seconds())
}

// RecordGRPC records a gRPC request count and duration.
func (m *Metrics) RecordGRPC(method, rpcType, code string, dur time.Duration) {
	if m == nil {
		return
	}
	m.grpcRequestsTotal.WithLabelValues(method, rpcType, code).Inc()
	m.grpcRequestDuration.WithLabelValues(method, rpcType).Observe(dur.Seconds())
}

// RecordKafkaConsume records a Kafka message consumption outcome and duration.
func (m *Metrics) RecordKafkaConsume(topic string, dur time.Duration, err error) {
	if m == nil {
		return
	}
	status := "ok"
	if err != nil {
		status = "error"
	}
	m.kafkaConsumedTotal.WithLabelValues(topic, status).Inc()
	m.kafkaConsumeDuration.WithLabelValues(topic).Observe(dur.Seconds())
}

// RecordKafkaProduce records a Kafka message production outcome.
func (m *Metrics) RecordKafkaProduce(topic string, err error) {
	if m == nil {
		return
	}
	status := "ok"
	if err != nil {
		status = "error"
	}
	m.kafkaProducedTotal.WithLabelValues(topic, status).Inc()
}
