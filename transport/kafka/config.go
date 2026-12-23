package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/holligen/gmsf/logging"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// DefaultRequestIDHeader is the Kafka record header used for request/correlation ID propagation.
const DefaultRequestIDHeader = "x-request-id"

// Header represents a single Kafka record key-value header.
type Header struct {
	Key   string
	Value []byte
}

// Message is the transport-level representation of a Kafka record.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// TLSConfig configures optional TLS/mTLS for Kafka broker connections.
type TLSConfig struct {
	Enabled            bool   `yaml:"enabled" json:"enabled" env:"ENABLED"`
	CAFile             string `yaml:"ca_file" json:"ca_file" env:"CA_FILE"`
	CertFile           string `yaml:"cert_file" json:"cert_file" env:"CERT_FILE"`
	KeyFile            string `yaml:"key_file" json:"key_file" env:"KEY_FILE"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify" json:"insecure_skip_verify" env:"INSECURE_SKIP_VERIFY"`
}

// SASLConfig configures optional pure-Go SASL authentication (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512).
type SASLConfig struct {
	Mechanism string `yaml:"mechanism" json:"mechanism" env:"MECHANISM"`
	Username  string `yaml:"username" json:"username" env:"USERNAME"`
	Password  string `yaml:"password" json:"password" env:"PASSWORD"`
}

type (
	headersCtxKey   struct{}
	requestIDCtxKey struct{}
)

// WithHeaders returns a child context carrying Kafka headers that Producer.Publish
// will automatically propagate onto outgoing records.
func WithHeaders(ctx context.Context, headers ...Header) context.Context {
	existing := HeadersFromContext(ctx)
	merged := make([]Header, 0, len(existing)+len(headers))
	merged = append(merged, existing...)
	merged = append(merged, headers...)
	return context.WithValue(ctx, headersCtxKey{}, merged)
}

// HeadersFromContext returns a copy of Kafka headers stored in ctx.
func HeadersFromContext(ctx context.Context) []Header {
	if ctx == nil {
		return nil
	}
	hs, _ := ctx.Value(headersCtxKey{}).([]Header)
	if len(hs) == 0 {
		return nil
	}
	cp := make([]Header, len(hs))
	copy(cp, hs)
	return cp
}

// WithRequestID attaches a correlation ID to ctx for Kafka header propagation and slog logging.
func WithRequestID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	ctx = context.WithValue(ctx, requestIDCtxKey{}, id)
	ctx = logging.WithAttrs(ctx, slog.String("request_id", id))
	return ctx
}

// RequestIDFromContext returns the Kafka correlation ID stored in ctx, or "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDCtxKey{}).(string)
	return id
}

func buildCommonKgoOpts(brokers []string, clientID string, tlsCfg TLSConfig, saslCfg SASLConfig) ([]kgo.Opt, error) {
	cleanBrokers := make([]string, 0, len(brokers))
	for _, b := range brokers {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			cleanBrokers = append(cleanBrokers, trimmed)
		}
	}
	if len(cleanBrokers) == 0 {
		return nil, errors.New("transport/kafka: at least one broker address is required")
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cleanBrokers...),
	}
	if strings.TrimSpace(clientID) != "" {
		opts = append(opts, kgo.ClientID(strings.TrimSpace(clientID)))
	}

	if tlsCfg.Enabled {
		tc, err := buildTLSConfig(tlsCfg)
		if err != nil {
			return nil, fmt.Errorf("transport/kafka: init TLS: %w", err)
		}
		opts = append(opts, kgo.DialTLSConfig(tc))
	}

	if mech := strings.ToLower(strings.TrimSpace(saslCfg.Mechanism)); mech != "" && mech != "none" {
		if saslCfg.Username == "" {
			return nil, fmt.Errorf("transport/kafka: SASL mechanism %q requires username", saslCfg.Mechanism)
		}
		switch mech {
		case "plain":
			opts = append(opts, kgo.SASL(plain.Auth{
				User: saslCfg.Username,
				Pass: saslCfg.Password,
			}.AsMechanism()))
		case "scram-sha-256", "scram_sha_256":
			opts = append(opts, kgo.SASL(scram.Auth{
				User: saslCfg.Username,
				Pass: saslCfg.Password,
			}.AsSha256Mechanism()))
		case "scram-sha-512", "scram_sha_512":
			opts = append(opts, kgo.SASL(scram.Auth{
				User: saslCfg.Username,
				Pass: saslCfg.Password,
			}.AsSha512Mechanism()))
		default:
			return nil, fmt.Errorf("transport/kafka: unsupported SASL mechanism %q", saslCfg.Mechanism)
		}
	}

	return opts, nil
}

func buildTLSConfig(cfg TLSConfig) (*tls.Config, error) {
	tc := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}
	if cfg.CAFile != "" {
		pemBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse CA file %q: no valid PEM certificates found", cfg.CAFile)
		}
		tc.RootCAs = pool
	}
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		if cfg.CertFile == "" || cfg.KeyFile == "" {
			return nil, errors.New("both cert_file and key_file must be set for client TLS")
		}
		pair, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		tc.Certificates = []tls.Certificate{pair}
	}
	return tc, nil
}

func recordToMessage(r *kgo.Record) Message {
	headers := make([]Header, len(r.Headers))
	for i, h := range r.Headers {
		headers[i] = Header{Key: h.Key, Value: h.Value}
	}
	return Message{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Key:       r.Key,
		Value:     r.Value,
		Headers:   headers,
		Timestamp: r.Timestamp,
	}
}

func mergeRecordHeaders(ctx context.Context, explicit []Header) []kgo.RecordHeader {
	seen := make(map[string]struct{}, len(explicit)+2)
	out := make([]kgo.RecordHeader, 0, len(explicit)+2)

	for _, h := range explicit {
		if h.Key == "" {
			continue
		}
		seen[strings.ToLower(h.Key)] = struct{}{}
		out = append(out, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}

	if id := RequestIDFromContext(ctx); id != "" {
		if _, exists := seen[DefaultRequestIDHeader]; !exists {
			seen[DefaultRequestIDHeader] = struct{}{}
			out = append(out, kgo.RecordHeader{Key: DefaultRequestIDHeader, Value: []byte(id)})
		}
	}

	for _, h := range HeadersFromContext(ctx) {
		if h.Key == "" {
			continue
		}
		if _, exists := seen[strings.ToLower(h.Key)]; !exists {
			seen[strings.ToLower(h.Key)] = struct{}{}
			out = append(out, kgo.RecordHeader{Key: h.Key, Value: h.Value})
		}
	}

	return out
}
