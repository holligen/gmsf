package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const maxRequestIDLen = 128

// CommitPolicy controls when consumer offsets are committed.
type CommitPolicy int

const (
	// CommitAfterHandle disables auto-commit and commits contiguous completed
	// partition offsets once HandlerFunc returns nil, never advancing past an
	// in-flight or failed offset on the same partition. This is the default policy.
	CommitAfterHandle CommitPolicy = iota
	// CommitAuto delegates periodic offset commits to franz-go's auto-committer.
	CommitAuto
	// CommitManual disables automatic commits; offsets are not committed by Consumer.
	CommitManual
)

// HandlerFunc processes a single consumed Kafka Message.
type HandlerFunc func(ctx context.Context, msg Message) error

// ConsumerConfig configures a Kafka consumer group component.
type ConsumerConfig struct {
	Brokers      []string     `yaml:"brokers" json:"brokers" env:"BROKERS"`
	GroupID      string       `yaml:"group_id" json:"group_id" env:"GROUP_ID"`
	Topics       []string     `yaml:"topics" json:"topics" env:"TOPICS"`
	ClientID     string       `yaml:"client_id" json:"client_id" env:"CLIENT_ID"`
	Concurrency  int          `yaml:"concurrency" json:"concurrency" env:"CONCURRENCY"`
	CommitPolicy CommitPolicy `yaml:"commit_policy" json:"commit_policy" env:"COMMIT_POLICY"`
	TLS          TLSConfig    `yaml:"tls" json:"tls" env:"TLS"`
	SASL         SASLConfig   `yaml:"sasl" json:"sasl" env:"SASL"`
}

// DefaultConsumerConfig returns sensible defaults for a Kafka group consumer.
func DefaultConsumerConfig() ConsumerConfig {
	return ConsumerConfig{
		Concurrency:  1,
		CommitPolicy: CommitAfterHandle,
	}
}

// ConsumerOption customizes a Consumer instance.
type ConsumerOption func(*Consumer)

// WithConsumerName overrides the component name (defaults to "kafka-consumer").
func WithConsumerName(name string) ConsumerOption {
	return func(c *Consumer) {
		if name != "" {
			c.name = name
		}
	}
}

// WithConsumerLogger sets the structured logger used by the Consumer.
func WithConsumerLogger(l *slog.Logger) ConsumerOption {
	return func(c *Consumer) {
		if l != nil {
			c.logger = l
		}
	}
}

// WithConsumerKgoOptions appends raw franz-go kgo.Opt values.
func WithConsumerKgoOptions(opts ...kgo.Opt) ConsumerOption {
	return func(c *Consumer) {
		c.extraKgoOpts = append(c.extraKgoOpts, opts...)
	}
}

// WithConsumerOnError registers a callback invoked when HandlerFunc fails or panics.
func WithConsumerOnError(fn func(msg Message, err error)) ConsumerOption {
	return func(c *Consumer) {
		c.onError = fn
	}
}

type consumerClient interface {
	PollFetches(ctx context.Context) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	CommitUncommittedOffsets(ctx context.Context) error
	Close()
}

type topicPartition struct {
	topic     string
	partition int32
}

type trackedRecord struct {
	rec       *kgo.Record
	succeeded bool
}

type partitionCommitState struct {
	pending    []trackedRecord
	hasFailure bool
	failedAt   int64
}

// offsetCommitTracker ensures CommitAfterHandle never commits offset N+1 while
// an earlier offset <= N on the same (topic, partition) is still in-flight or failed.
type offsetCommitTracker struct {
	mu         sync.Mutex
	partitions map[topicPartition]*partitionCommitState
}

func newOffsetCommitTracker() *offsetCommitTracker {
	return &offsetCommitTracker{
		partitions: make(map[topicPartition]*partitionCommitState),
	}
}

func (t *offsetCommitTracker) track(rec *kgo.Record) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	st, ok := t.partitions[tp]
	if !ok {
		st = &partitionCommitState{}
		t.partitions[tp] = st
	}

	// If a group rebalance or seek rewound consumption to/before a previously
	// failed or pending offset, reset state from rec.Offset onward.
	if st.hasFailure {
		if rec.Offset <= st.failedAt {
			st.hasFailure = false
			st.failedAt = 0
			st.pruneFrom(rec.Offset)
		} else {
			return
		}
	} else if n := len(st.pending); n > 0 && rec.Offset <= st.pending[n-1].rec.Offset {
		st.pruneFrom(rec.Offset)
	}

	st.pending = append(st.pending, trackedRecord{rec: rec})
}

func (t *offsetCommitTracker) markSucceeded(rec *kgo.Record) *kgo.Record {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	st, ok := t.partitions[tp]
	if !ok {
		return nil
	}
	if st.hasFailure && rec.Offset >= st.failedAt {
		return nil
	}

	for i := range st.pending {
		if st.pending[i].rec.Offset == rec.Offset {
			st.pending[i].succeeded = true
			break
		}
	}
	return st.popContiguousSucceeded()
}

func (t *offsetCommitTracker) markFailed(rec *kgo.Record) *kgo.Record {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	st, ok := t.partitions[tp]
	if !ok {
		return nil
	}
	if !st.hasFailure || rec.Offset < st.failedAt {
		st.hasFailure = true
		st.failedAt = rec.Offset
	}
	st.pruneFrom(st.failedAt)
	return st.popContiguousSucceeded()
}

func (s *partitionCommitState) pruneFrom(offset int64) {
	kept := s.pending[:0]
	for _, entry := range s.pending {
		if entry.rec.Offset < offset {
			kept = append(kept, entry)
		}
	}
	s.pending = kept
}

func (s *partitionCommitState) popContiguousSucceeded() *kgo.Record {
	var highest *kgo.Record
	cut := 0
	for cut < len(s.pending) && s.pending[cut].succeeded {
		highest = s.pending[cut].rec
		cut++
	}
	if cut > 0 {
		remaining := copy(s.pending, s.pending[cut:])
		s.pending = s.pending[:remaining]
	}
	return highest
}

// Consumer wraps a pure-Go franz-go consumer group client as a gmsf app.Component
// and app.RuntimeErrorer with bounded worker concurrency, panic recovery, and graceful drain.
type Consumer struct {
	name         string
	cfg          ConsumerConfig
	handler      HandlerFunc
	logger       *slog.Logger
	extraKgoOpts []kgo.Opt
	onError      func(msg Message, err error)

	// clientFactory allows tests to inject a fake consumerClient without a live broker.
	clientFactory func([]kgo.Opt) (consumerClient, error)

	mu            sync.Mutex
	started       bool
	client        consumerClient
	pollCancel    context.CancelFunc
	handlerCtx    context.Context
	handlerCancel context.CancelFunc
	pollDone      chan struct{}
	workerWG      sync.WaitGroup
	errCh         chan error
}

// NewConsumer validates configuration and constructs a new Kafka group Consumer.
func NewConsumer(cfg ConsumerConfig, handler HandlerFunc, opts ...ConsumerOption) (*Consumer, error) {
	if handler == nil {
		return nil, errors.New("transport/kafka: consumer requires a non-nil HandlerFunc")
	}
	if strings.TrimSpace(cfg.GroupID) == "" {
		return nil, errors.New("transport/kafka: consumer requires a non-empty group_id")
	}
	cleanTopics := make([]string, 0, len(cfg.Topics))
	for _, t := range cfg.Topics {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			cleanTopics = append(cleanTopics, trimmed)
		}
	}
	if len(cleanTopics) == 0 {
		return nil, errors.New("transport/kafka: consumer requires at least one topic")
	}
	cfg.Topics = cleanTopics
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.CommitPolicy != CommitAfterHandle && cfg.CommitPolicy != CommitAuto && cfg.CommitPolicy != CommitManual {
		return nil, fmt.Errorf("transport/kafka: invalid commit policy %d", cfg.CommitPolicy)
	}

	// Validate broker/TLS/SASL options eagerly.
	if _, err := buildCommonKgoOpts(cfg.Brokers, cfg.ClientID, cfg.TLS, cfg.SASL); err != nil {
		return nil, err
	}

	c := &Consumer{
		name:    "kafka-consumer",
		cfg:     cfg,
		handler: handler,
		logger:  slog.Default(),
		errCh:   make(chan error, 1),
		clientFactory: func(kgoOpts []kgo.Opt) (consumerClient, error) {
			return kgo.NewClient(kgoOpts...)
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	return c, nil
}

// Name implements app.Component.
func (c *Consumer) Name() string {
	return c.name
}

// Err implements app.RuntimeErrorer.
func (c *Consumer) Err() <-chan error {
	return c.errCh
}

// Start implements app.Component. It initializes the franz-go client and launches
// the background poll loop before returning nil.
func (c *Consumer) Start(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.started {
		return nil
	}

	kgoOpts, err := buildCommonKgoOpts(c.cfg.Brokers, c.cfg.ClientID, c.cfg.TLS, c.cfg.SASL)
	if err != nil {
		return err
	}
	kgoOpts = append(kgoOpts,
		kgo.ConsumerGroup(c.cfg.GroupID),
		kgo.ConsumeTopics(c.cfg.Topics...),
	)
	if c.cfg.CommitPolicy != CommitAuto {
		kgoOpts = append(kgoOpts, kgo.DisableAutoCommit())
	}
	kgoOpts = append(kgoOpts, c.extraKgoOpts...)

	client, err := c.clientFactory(kgoOpts)
	if err != nil {
		return fmt.Errorf("transport/kafka: create consumer client: %w", err)
	}

	pollCtx, pollCancel := context.WithCancel(context.Background())
	handlerCtx, handlerCancel := context.WithCancel(context.Background())
	pollDone := make(chan struct{})

	c.started = true
	c.client = client
	c.pollCancel = pollCancel
	c.handlerCtx = handlerCtx
	c.handlerCancel = handlerCancel
	c.pollDone = pollDone

	c.logger.Info("kafka consumer started",
		"component", c.name,
		"group_id", c.cfg.GroupID,
		"topics", c.cfg.Topics,
		"concurrency", c.cfg.Concurrency,
	)

	go c.pollLoop(pollCtx, client, pollDone)
	return nil
}

// Stop implements app.Component. It stops polling immediately, drains in-flight
// message handlers up to ctx's deadline, commits offsets if applicable, and closes the client.
func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	if !c.started {
		c.mu.Unlock()
		return nil
	}
	c.started = false
	pollCancel := c.pollCancel
	handlerCancel := c.handlerCancel
	pollDone := c.pollDone
	client := c.client
	c.client = nil
	c.mu.Unlock()

	// Stop fetching new records immediately.
	pollCancel()

	// Wait for poll loop to finish dispatching.
	var errs []error
	select {
	case <-pollDone:
	case <-ctx.Done():
		errs = append(errs, ctx.Err())
	}

	// Drain in-flight worker goroutines up to ctx deadline.
	workersDone := make(chan struct{})
	go func() {
		defer close(workersDone)
		c.workerWG.Wait()
	}()

	select {
	case <-workersDone:
		handlerCancel()
	case <-ctx.Done():
		c.logger.Warn("kafka consumer drain timed out; cancelling in-flight handlers", "component", c.name, "error", ctx.Err())
		handlerCancel()
		errs = append(errs, ctx.Err())
	}

	if client != nil {
		if c.cfg.CommitPolicy == CommitAuto {
			if err := client.CommitUncommittedOffsets(ctx); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				errs = append(errs, fmt.Errorf("transport/kafka: commit offsets on stop: %w", err))
			}
		}
		client.Close()
	}

	if len(errs) == 0 {
		c.logger.Info("kafka consumer stopped cleanly", "component", c.name)
	}
	return errors.Join(errs...)
}

func isRecoverableFetchError(err error) bool {
	if err == nil {
		return true
	}
	var dataLoss *kgo.ErrDataLoss
	if errors.As(err, &dataLoss) {
		return true
	}
	var groupSess *kgo.ErrGroupSession
	if errors.As(err, &groupSess) {
		return true
	}
	var ke *kerr.Error
	if errors.As(err, &ke) && ke.Retriable {
		return true
	}
	return false
}

func (c *Consumer) pollLoop(pollCtx context.Context, client consumerClient, pollDone chan struct{}) {
	defer close(pollDone)

	sem := make(chan struct{}, c.cfg.Concurrency)
	var tracker *offsetCommitTracker
	if c.cfg.CommitPolicy == CommitAfterHandle {
		tracker = newOffsetCommitTracker()
	}

	for {
		fetches := client.PollFetches(pollCtx)
		if pollCtx.Err() != nil || fetches.IsClientClosed() {
			return
		}

		var fatalErr error
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.Canceled) || errors.Is(err, kgo.ErrClientClosed) || pollCtx.Err() != nil {
				return
			}
			if isRecoverableFetchError(err) {
				c.logger.Warn("kafka recoverable fetch warning",
					"component", c.name,
					"topic", topic,
					"partition", partition,
					"error", err,
				)
				return
			}
			c.logger.Error("kafka fatal fetch error",
				"component", c.name,
				"topic", topic,
				"partition", partition,
				"error", err,
			)
			if fatalErr == nil {
				fatalErr = err
			}
		})

		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			if rec == nil {
				continue
			}

			select {
			case sem <- struct{}{}:
			case <-pollCtx.Done():
				return
			}

			if tracker != nil {
				tracker.track(rec)
			}

			c.workerWG.Add(1)
			go func(r *kgo.Record) {
				defer c.workerWG.Done()
				defer func() { <-sem }()
				c.processRecord(client, tracker, r)
			}(rec)
		}

		if fatalErr != nil {
			select {
			case c.errCh <- fmt.Errorf("transport/kafka: poll: %w", fatalErr):
			default:
			}
			return
		}
	}
}

func isValidRequestID(id string) bool {
	if len(id) == 0 || len(id) > maxRequestIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x21 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func (c *Consumer) processRecord(client consumerClient, tracker *offsetCommitTracker, rec *kgo.Record) {
	msg := recordToMessage(rec)
	ctx := c.handlerCtx
	if len(msg.Headers) > 0 {
		ctx = WithHeaders(ctx, msg.Headers...)
		for _, h := range msg.Headers {
			if strings.EqualFold(h.Key, DefaultRequestIDHeader) && len(h.Value) > 0 {
				if id := string(h.Value); isValidRequestID(id) {
					ctx = WithRequestID(ctx, id)
				}
				break
			}
		}
	}

	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("transport/kafka: handler panicked: %v", r)
				c.logger.ErrorContext(ctx, "kafka handler panicked",
					"component", c.name,
					"topic", msg.Topic,
					"partition", msg.Partition,
					"offset", msg.Offset,
					"panic", r,
					"stack", string(debug.Stack()),
				)
			}
		}()
		err = c.handler(ctx, msg)
	}()

	if err != nil {
		c.logger.ErrorContext(ctx, "kafka message handler failed",
			"component", c.name,
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"error", err,
		)
		if c.onError != nil {
			c.onError(msg, err)
		}
		if tracker != nil {
			if toCommit := tracker.markFailed(rec); toCommit != nil {
				c.commitRecord(ctx, client, toCommit)
			}
		}
		return
	}

	if tracker != nil {
		if toCommit := tracker.markSucceeded(rec); toCommit != nil {
			c.commitRecord(ctx, client, toCommit)
		}
	}
}

func (c *Consumer) commitRecord(ctx context.Context, client consumerClient, rec *kgo.Record) {
	if commitErr := client.CommitRecords(c.handlerCtx, rec); commitErr != nil {
		msg := recordToMessage(rec)
		c.logger.ErrorContext(ctx, "kafka offset commit failed",
			"component", c.name,
			"topic", msg.Topic,
			"partition", msg.Partition,
			"offset", msg.Offset,
			"error", commitErr,
		)
		if c.onError != nil {
			c.onError(msg, commitErr)
		}
	}
}
