package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ProducerConfig configures a Kafka producer component.
type ProducerConfig struct {
	Brokers      []string   `yaml:"brokers" json:"brokers" env:"BROKERS"`
	ClientID     string     `yaml:"client_id" json:"client_id" env:"CLIENT_ID"`
	DefaultTopic string     `yaml:"default_topic" json:"default_topic" env:"DEFAULT_TOPIC"`
	RequiredAcks string     `yaml:"required_acks" json:"required_acks" env:"REQUIRED_ACKS"`
	TLS          TLSConfig  `yaml:"tls" json:"tls" env:"TLS"`
	SASL         SASLConfig `yaml:"sasl" json:"sasl" env:"SASL"`
}

// DefaultProducerConfig returns durable defaults for a Kafka producer.
func DefaultProducerConfig() ProducerConfig {
	return ProducerConfig{
		RequiredAcks: "all",
	}
}

// ProducerOption customizes a Producer instance.
type ProducerOption func(*Producer)

// WithProducerName overrides the component name (defaults to "kafka-producer").
func WithProducerName(name string) ProducerOption {
	return func(p *Producer) {
		if name != "" {
			p.name = name
		}
	}
}

// WithProducerLogger sets the structured logger used by the Producer.
func WithProducerLogger(l *slog.Logger) ProducerOption {
	return func(p *Producer) {
		if l != nil {
			p.logger = l
		}
	}
}

// WithProducerKgoOptions appends raw franz-go kgo.Opt values.
func WithProducerKgoOptions(opts ...kgo.Opt) ProducerOption {
	return func(p *Producer) {
		p.extraKgoOpts = append(p.extraKgoOpts, opts...)
	}
}

type producerClient interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
	Flush(ctx context.Context) error
	Close()
}

// Producer wraps a pure-Go franz-go client as a gmsf app.Component with
// context header propagation and clean Flush on Stop.
type Producer struct {
	name         string
	cfg          ProducerConfig
	logger       *slog.Logger
	extraKgoOpts []kgo.Opt

	// clientFactory allows tests to inject a fake producerClient without a live broker.
	clientFactory func([]kgo.Opt) (producerClient, error)

	mu      sync.RWMutex
	started bool
	client  producerClient
}

// NewProducer validates configuration and constructs a new Kafka Producer.
func NewProducer(cfg ProducerConfig, opts ...ProducerOption) (*Producer, error) {
	if _, err := parseRequiredAcks(cfg.RequiredAcks); err != nil {
		return nil, err
	}
	if _, err := buildCommonKgoOpts(cfg.Brokers, cfg.ClientID, cfg.TLS, cfg.SASL); err != nil {
		return nil, err
	}

	p := &Producer{
		name:   "kafka-producer",
		cfg:    cfg,
		logger: slog.Default(),
		clientFactory: func(kgoOpts []kgo.Opt) (producerClient, error) {
			return kgo.NewClient(kgoOpts...)
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.logger == nil {
		p.logger = slog.Default()
	}
	return p, nil
}

func parseRequiredAcks(raw string) (kgo.Acks, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "all", "-1":
		return kgo.AllISRAcks(), nil
	case "leader", "1":
		return kgo.LeaderAck(), nil
	case "none", "0":
		return kgo.NoAck(), nil
	default:
		return kgo.Acks{}, fmt.Errorf("transport/kafka: invalid required_acks %q (want all, leader, or none)", raw)
	}
}

// Name implements app.Component.
func (p *Producer) Name() string {
	return p.name
}

// Start implements app.Component. It initializes the underlying franz-go client.
func (p *Producer) Start(_ context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.started {
		return nil
	}

	kgoOpts, err := buildCommonKgoOpts(p.cfg.Brokers, p.cfg.ClientID, p.cfg.TLS, p.cfg.SASL)
	if err != nil {
		return err
	}
	acks, err := parseRequiredAcks(p.cfg.RequiredAcks)
	if err != nil {
		return err
	}
	kgoOpts = append(kgoOpts, kgo.RequiredAcks(acks))
	if acks != kgo.AllISRAcks() {
		// franz-go enables idempotent writes by default, which requires AllISRAcks.
		kgoOpts = append(kgoOpts, kgo.DisableIdempotentWrite())
	}
	if p.cfg.DefaultTopic != "" {
		kgoOpts = append(kgoOpts, kgo.DefaultProduceTopic(p.cfg.DefaultTopic))
	}
	kgoOpts = append(kgoOpts, p.extraKgoOpts...)

	client, err := p.clientFactory(kgoOpts)
	if err != nil {
		return fmt.Errorf("transport/kafka: create producer client: %w", err)
	}

	p.client = client
	p.started = true
	p.logger.Info("kafka producer started", "component", p.name, "brokers", p.cfg.Brokers)
	return nil
}

// Publish synchronously produces msg to Kafka, propagating context headers and request ID.
func (p *Producer) Publish(ctx context.Context, msg Message) error {
	p.mu.RLock()
	client := p.client
	p.mu.RUnlock()

	if client == nil {
		return errors.New("transport/kafka: producer is not started")
	}

	rec, err := p.buildRecord(ctx, msg)
	if err != nil {
		return err
	}
	if err := client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("transport/kafka: publish to %q: %w", rec.Topic, err)
	}
	return nil
}

// PublishAsync enqueues msg for asynchronous delivery and invokes onComplete (if non-nil) once finished.
func (p *Producer) PublishAsync(ctx context.Context, msg Message, onComplete func(err error)) error {
	rec, err := p.buildRecord(ctx, msg)
	if err != nil {
		return err
	}

	p.mu.RLock()
	client := p.client
	if client == nil {
		p.mu.RUnlock()
		return errors.New("transport/kafka: producer is not started")
	}
	client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
		if onComplete != nil {
			onComplete(err)
		}
	})
	p.mu.RUnlock()
	return nil
}

// Flush waits for all buffered asynchronous records to be delivered up to ctx's deadline.
func (p *Producer) Flush(ctx context.Context) error {
	p.mu.RLock()
	client := p.client
	p.mu.RUnlock()

	if client == nil {
		return nil
	}
	if err := client.Flush(ctx); err != nil {
		return fmt.Errorf("transport/kafka: flush: %w", err)
	}
	return nil
}

// Stop implements app.Component. It flushes buffered records up to ctx's deadline and closes the client.
func (p *Producer) Stop(ctx context.Context) error {
	p.mu.Lock()
	client := p.client
	p.client = nil
	p.started = false
	p.mu.Unlock()

	if client == nil {
		return nil
	}

	flushErr := client.Flush(ctx)
	client.Close()
	if flushErr != nil {
		p.logger.Warn("kafka producer flush failed on stop", "component", p.name, "error", flushErr)
		return fmt.Errorf("transport/kafka: stop flush: %w", flushErr)
	}
	p.logger.Info("kafka producer stopped cleanly", "component", p.name)
	return nil
}

func (p *Producer) buildRecord(ctx context.Context, msg Message) (*kgo.Record, error) {
	topic := strings.TrimSpace(msg.Topic)
	if topic == "" {
		topic = strings.TrimSpace(p.cfg.DefaultTopic)
	}
	if topic == "" {
		return nil, errors.New("transport/kafka: message topic is empty and no default_topic is configured")
	}
	return &kgo.Record{
		Topic:     topic,
		Partition: msg.Partition,
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   mergeRecordHeaders(ctx, msg.Headers),
		Timestamp: msg.Timestamp,
	}, nil
}
