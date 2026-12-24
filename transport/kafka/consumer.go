package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/holligen/gmsf/logging"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultRetryBackoff = 500 * time.Millisecond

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

// UnmarshalText parses a CommitPolicy from YAML/JSON/env text ("after_handle", "auto", "manual").
func (p *CommitPolicy) UnmarshalText(text []byte) error {
	switch strings.ToLower(strings.TrimSpace(string(text))) {
	case "", "after_handle", "after-handle", "0":
		*p = CommitAfterHandle
	case "auto", "1":
		*p = CommitAuto
	case "manual", "2":
		*p = CommitManual
	default:
		return fmt.Errorf("transport/kafka: invalid commit_policy %q (expected after_handle, auto, or manual)", string(text))
	}
	return nil
}

// FailurePolicy controls how Consumer handles a HandlerFunc error or panic
// when CommitPolicy is CommitAfterHandle.
type FailurePolicy int

const (
	// FailureRetryPartition pauses the failed partition, skips remaining undispatched
	// buffered records on that partition, rewinds the fetch cursor back to the failed
	// offset once in-flight workers on that partition drain, and resumes fetching
	// after RetryBackoff (default 500ms). This is the default policy.
	FailureRetryPartition FailurePolicy = iota
	// FailureStopConsumer emits a fatal runtime error on Err() to initiate
	// coordinated graceful shutdown of the service without committing the failed offset.
	FailureStopConsumer
	// FailureSkipAndCommit logs the error, invokes WithConsumerOnError (e.g., for
	// DLQ forwarding), and marks the offset handled so contiguous commits advance.
	FailureSkipAndCommit
)

// UnmarshalText parses a FailurePolicy from YAML/JSON/env text ("retry", "stop", "skip").
func (p *FailurePolicy) UnmarshalText(text []byte) error {
	switch strings.ToLower(strings.TrimSpace(string(text))) {
	case "", "retry", "retry_partition", "retry-partition", "0":
		*p = FailureRetryPartition
	case "stop", "stop_consumer", "stop-consumer", "1":
		*p = FailureStopConsumer
	case "skip", "skip_and_commit", "skip-and-commit", "2":
		*p = FailureSkipAndCommit
	default:
		return fmt.Errorf("transport/kafka: invalid failure_policy %q (expected retry, stop, or skip)", string(text))
	}
	return nil
}

// HandlerFunc processes a single consumed Kafka Message.
type HandlerFunc func(ctx context.Context, msg Message) error

// ConsumerConfig configures a Kafka consumer group component.
type ConsumerConfig struct {
	Brokers       []string      `yaml:"brokers" json:"brokers" env:"BROKERS"`
	GroupID       string        `yaml:"group_id" json:"group_id" env:"GROUP_ID"`
	Topics        []string      `yaml:"topics" json:"topics" env:"TOPICS"`
	ClientID      string        `yaml:"client_id" json:"client_id" env:"CLIENT_ID"`
	Concurrency   int           `yaml:"concurrency" json:"concurrency" env:"CONCURRENCY"`
	CommitPolicy  CommitPolicy  `yaml:"commit_policy" json:"commit_policy" env:"COMMIT_POLICY"`
	FailurePolicy FailurePolicy `yaml:"failure_policy" json:"failure_policy" env:"FAILURE_POLICY"`
	RetryBackoff  time.Duration `yaml:"retry_backoff" json:"retry_backoff" env:"RETRY_BACKOFF"`
	TLS           TLSConfig     `yaml:"tls" json:"tls" env:"TLS"`
	SASL          SASLConfig    `yaml:"sasl" json:"sasl" env:"SASL"`
}

// DefaultConsumerConfig returns sensible defaults for a Kafka group consumer.
func DefaultConsumerConfig() ConsumerConfig {
	return ConsumerConfig{
		Concurrency:   1,
		CommitPolicy:  CommitAfterHandle,
		FailurePolicy: FailureRetryPartition,
		RetryBackoff:  defaultRetryBackoff,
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
	PauseFetchPartitions(topicPartitions map[string][]int32) map[string][]int32
	ResumeFetchPartitions(topicPartitions map[string][]int32)
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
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

type retryRequest struct {
	shouldSchedule bool
	offset         int64
	epoch          int32
}

type partitionCommitState struct {
	commitMu       sync.Mutex
	lastCommitted  int64
	pending        []trackedRecord
	inFlight       int
	inFlightZeroCh chan struct{}
	hasFailure     bool
	failedAt       int64
	failedEpoch    int32
	retryScheduled bool
	retryTimer     *time.Timer
	revoked        bool
}

func newPartitionCommitState() *partitionCommitState {
	return &partitionCommitState{
		lastCommitted: -1,
	}
}

// offsetCommitTracker ensures CommitAfterHandle never commits offset N+1 while
// an earlier offset <= N on the same (topic, partition) is still in-flight or failed,
// serializes broker offset commits so concurrent workers cannot regress committed
// offsets out of order, and cleans up partition state across group rebalances.
type offsetCommitTracker struct {
	mu         sync.Mutex
	partitions map[topicPartition]*partitionCommitState
}

func newOffsetCommitTracker() *offsetCommitTracker {
	return &offsetCommitTracker{
		partitions: make(map[topicPartition]*partitionCommitState),
	}
}

func (t *offsetCommitTracker) getOrCreateLocked(tp topicPartition) *partitionCommitState {
	st, ok := t.partitions[tp]
	if !ok {
		st = newPartitionCommitState()
		t.partitions[tp] = st
	}
	return st
}

// tryTrackForDispatch records rec as in-flight for CommitAfterHandle tracking.
// Returns false if the partition currently has an unresolved failure at an earlier
// offset so undispatched records > failedAt are not executed out of order before rewind.
func (t *offsetCommitTracker) tryTrackForDispatch(rec *kgo.Record) (*partitionCommitState, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	st := t.getOrCreateLocked(tp)
	st.revoked = false

	// If a seek or rebalance rewound consumption to/before a previously failed
	// or pending offset, reset state from rec.Offset onward.
	if st.hasFailure {
		if rec.Offset <= st.failedAt {
			st.hasFailure = false
			st.failedAt = 0
			st.failedEpoch = 0
			st.stopRetryTimerLocked()
			st.pruneFrom(rec.Offset)
			if rec.Offset <= st.lastCommitted {
				st.lastCommitted = rec.Offset - 1
			}
		} else {
			return nil, false
		}
	} else if n := len(st.pending); n > 0 && rec.Offset <= st.pending[n-1].rec.Offset {
		st.pruneFrom(rec.Offset)
		if rec.Offset <= st.lastCommitted {
			st.lastCommitted = rec.Offset - 1
		}
	}

	st.inFlight++
	if st.inFlight == 1 {
		st.inFlightZeroCh = make(chan struct{})
	}
	st.pending = append(st.pending, trackedRecord{rec: rec})
	return st, true
}

func (t *offsetCommitTracker) finishInFlightLocked(st *partitionCommitState) retryRequest {
	if st.inFlight > 0 {
		st.inFlight--
		if st.inFlight == 0 && st.inFlightZeroCh != nil {
			close(st.inFlightZeroCh)
			st.inFlightZeroCh = nil
		}
	}
	if st.hasFailure && !st.retryScheduled && st.inFlight == 0 && !st.revoked {
		st.retryScheduled = true
		return retryRequest{
			shouldSchedule: true,
			offset:         st.failedAt,
			epoch:          st.failedEpoch,
		}
	}
	return retryRequest{}
}

func (t *offsetCommitTracker) markSucceeded(rec *kgo.Record) (*partitionCommitState, *kgo.Record, retryRequest) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	st, ok := t.partitions[tp]
	if !ok {
		return nil, nil, retryRequest{}
	}
	retryReq := t.finishInFlightLocked(st)
	if st.revoked || (st.hasFailure && rec.Offset >= st.failedAt) {
		return st, nil, retryReq
	}

	for i := range st.pending {
		if st.pending[i].rec.Offset == rec.Offset {
			st.pending[i].succeeded = true
			break
		}
	}
	return st, st.popContiguousSucceeded(), retryReq
}

func (t *offsetCommitTracker) markFailed(rec *kgo.Record, scheduleRetry bool) (*partitionCommitState, *kgo.Record, retryRequest) {
	t.mu.Lock()
	defer t.mu.Unlock()

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}
	st, ok := t.partitions[tp]
	if !ok {
		return nil, nil, retryRequest{}
	}

	if !st.hasFailure || rec.Offset < st.failedAt {
		st.hasFailure = true
		st.failedAt = rec.Offset
		st.failedEpoch = rec.LeaderEpoch
		// If an earlier offset failed after a higher offset had already scheduled a retry,
		// cancel the higher retry so we rewind to the earliest failed offset.
		st.stopRetryTimerLocked()
	}
	st.pruneFrom(st.failedAt)

	var retryReq retryRequest
	if scheduleRetry {
		retryReq = t.finishInFlightLocked(st)
	} else {
		_ = t.finishInFlightLocked(st)
	}
	if st.revoked {
		return st, nil, retryRequest{}
	}
	return st, st.popContiguousSucceeded(), retryReq
}

func (t *offsetCommitTracker) setRetryTimer(tp topicPartition, st *partitionCommitState, timer *time.Timer) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	cur, ok := t.partitions[tp]
	if !ok || cur != st || st.revoked || !st.retryScheduled {
		return false
	}
	st.retryTimer = timer
	return true
}

func (t *offsetCommitTracker) completeRetryWait(tp topicPartition, st *partitionCommitState, offset int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	cur, ok := t.partitions[tp]
	if !ok || cur != st || st.revoked || !st.hasFailure || st.failedAt != offset {
		return false
	}
	st.hasFailure = false
	st.failedAt = 0
	st.failedEpoch = 0
	st.retryScheduled = false
	st.retryTimer = nil
	st.pruneFrom(offset)
	return true
}

func (t *offsetCommitTracker) shouldCommit(st *partitionCommitState, offset int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return !st.revoked && offset > st.lastCommitted
}

func (t *offsetCommitTracker) recordCommitted(st *partitionCommitState, offset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !st.revoked && offset > st.lastCommitted {
		st.lastCommitted = offset
	}
}

func (t *offsetCommitTracker) waitInFlightAndRevoke(ctx context.Context, topicPartitions map[string][]int32, waitForWorkers bool) {
	if waitForWorkers {
		var waitChs []chan struct{}
		t.mu.Lock()
		for topic, parts := range topicPartitions {
			for _, part := range parts {
				if st, ok := t.partitions[topicPartition{topic: topic, partition: part}]; ok && st.inFlight > 0 && st.inFlightZeroCh != nil {
					waitChs = append(waitChs, st.inFlightZeroCh)
				}
			}
		}
		t.mu.Unlock()

		for _, ch := range waitChs {
			select {
			case <-ch:
			case <-ctx.Done():
			}
		}
	}

	t.mu.Lock()
	for topic, parts := range topicPartitions {
		for _, part := range parts {
			tp := topicPartition{topic: topic, partition: part}
			if st, ok := t.partitions[tp]; ok {
				st.revoked = true
				st.stopRetryTimerLocked()
				delete(t.partitions, tp)
			}
		}
	}
	t.mu.Unlock()
}

func (t *offsetCommitTracker) stopAllTimers() {
	t.mu.Lock()
	for _, st := range t.partitions {
		st.stopRetryTimerLocked()
	}
	t.mu.Unlock()
}

func (s *partitionCommitState) stopRetryTimerLocked() {
	if s.retryTimer != nil {
		s.retryTimer.Stop()
		s.retryTimer = nil
	}
	s.retryScheduled = false
}

func (s *partitionCommitState) pruneFrom(offset int64) {
	kept := s.pending[:0]
	for _, entry := range s.pending {
		if entry.rec.Offset < offset {
			kept = append(kept, entry)
		}
	}
	for i := len(kept); i < len(s.pending); i++ {
		s.pending[i] = trackedRecord{}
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
		for i := remaining; i < len(s.pending); i++ {
			s.pending[i] = trackedRecord{}
		}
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
	tracker       *offsetCommitTracker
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
	if cfg.FailurePolicy != FailureRetryPartition && cfg.FailurePolicy != FailureStopConsumer && cfg.FailurePolicy != FailureSkipAndCommit {
		return nil, fmt.Errorf("transport/kafka: invalid failure policy %d", cfg.FailurePolicy)
	}
	if cfg.RetryBackoff < 0 {
		return nil, fmt.Errorf("transport/kafka: retry_backoff must be >= 0, got %v", cfg.RetryBackoff)
	}
	if cfg.RetryBackoff == 0 {
		cfg.RetryBackoff = defaultRetryBackoff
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

	var tracker *offsetCommitTracker
	if c.cfg.CommitPolicy == CommitAfterHandle {
		tracker = newOffsetCommitTracker()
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
	if tracker != nil {
		kgoOpts = append(kgoOpts,
			kgo.OnPartitionsRevoked(func(revCtx context.Context, cl *kgo.Client, revoked map[string][]int32) {
				c.handlePartitionsReleased(revCtx, cl, tracker, revoked, true)
			}),
			kgo.OnPartitionsLost(func(lostCtx context.Context, cl *kgo.Client, lost map[string][]int32) {
				c.handlePartitionsReleased(lostCtx, cl, tracker, lost, false)
			}),
		)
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
	c.tracker = tracker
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

	go c.pollLoop(pollCtx, client, tracker, pollDone)
	return nil
}

func (c *Consumer) handlePartitionsReleased(ctx context.Context, client consumerClient, tracker *offsetCommitTracker, released map[string][]int32, waitForWorkers bool) {
	if tracker == nil || len(released) == 0 {
		return
	}
	tracker.waitInFlightAndRevoke(ctx, released, waitForWorkers)
	if client != nil {
		client.ResumeFetchPartitions(released)
	}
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
	tracker := c.tracker
	c.client = nil
	c.tracker = nil
	c.mu.Unlock()

	// Stop fetching new records and cancel any pending partition retry timers immediately.
	pollCancel()
	if tracker != nil {
		tracker.stopAllTimers()
	}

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

func (c *Consumer) pollLoop(pollCtx context.Context, client consumerClient, tracker *offsetCommitTracker, pollDone chan struct{}) {
	defer close(pollDone)

	sem := make(chan struct{}, c.cfg.Concurrency)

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

			var partState *partitionCommitState
			if tracker != nil {
				var ok bool
				partState, ok = tracker.tryTrackForDispatch(rec)
				if !ok {
					<-sem
					continue
				}
			}

			c.workerWG.Add(1)
			go func(r *kgo.Record, st *partitionCommitState) {
				defer c.workerWG.Done()
				defer func() { <-sem }()
				c.processRecord(pollCtx, client, tracker, st, r)
			}(rec, partState)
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

func (c *Consumer) processRecord(
	pollCtx context.Context,
	client consumerClient,
	tracker *offsetCommitTracker,
	partState *partitionCommitState,
	rec *kgo.Record,
) {
	msg := recordToMessage(rec)
	ctx := c.handlerCtx
	if len(msg.Headers) > 0 {
		ctx = WithHeaders(ctx, msg.Headers...)
		for _, h := range msg.Headers {
			if strings.EqualFold(h.Key, DefaultRequestIDHeader) && len(h.Value) > 0 {
				if id := string(h.Value); logging.IsValidRequestID(id) {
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

	tp := topicPartition{topic: rec.Topic, partition: rec.Partition}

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

		if tracker == nil {
			if c.cfg.FailurePolicy == FailureStopConsumer {
				c.emitFatalHandlerError(msg, err)
			}
			return
		}

		switch c.cfg.FailurePolicy {
		case FailureSkipAndCommit:
			st, toCommit, retryReq := tracker.markSucceeded(rec)
			if toCommit != nil {
				c.commitPartitionRecord(ctx, client, tracker, st, toCommit)
			}
			if retryReq.shouldSchedule {
				c.schedulePartitionRetry(pollCtx, client, tracker, tp, st, retryReq)
			}

		case FailureStopConsumer:
			st, toCommit, _ := tracker.markFailed(rec, false)
			if toCommit != nil {
				c.commitPartitionRecord(ctx, client, tracker, st, toCommit)
			}
			c.emitFatalHandlerError(msg, err)

		default: // FailureRetryPartition
			client.PauseFetchPartitions(map[string][]int32{rec.Topic: {rec.Partition}})
			st, toCommit, retryReq := tracker.markFailed(rec, true)
			if toCommit != nil {
				c.commitPartitionRecord(ctx, client, tracker, st, toCommit)
			}
			if retryReq.shouldSchedule {
				c.schedulePartitionRetry(pollCtx, client, tracker, tp, st, retryReq)
			}
		}
		return
	}

	if tracker != nil {
		st, toCommit, retryReq := tracker.markSucceeded(rec)
		if toCommit != nil {
			c.commitPartitionRecord(ctx, client, tracker, st, toCommit)
		}
		if retryReq.shouldSchedule {
			c.schedulePartitionRetry(pollCtx, client, tracker, tp, st, retryReq)
		}
	}
}

func (c *Consumer) emitFatalHandlerError(msg Message, err error) {
	fatalErr := fmt.Errorf("transport/kafka: handler failed on %s[%d]@%d: %w", msg.Topic, msg.Partition, msg.Offset, err)
	select {
	case c.errCh <- fatalErr:
	default:
	}
	c.mu.Lock()
	cancel := c.pollCancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Consumer) schedulePartitionRetry(
	pollCtx context.Context,
	client consumerClient,
	tracker *offsetCommitTracker,
	tp topicPartition,
	st *partitionCommitState,
	req retryRequest,
) {
	if pollCtx.Err() != nil || st == nil {
		return
	}
	client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		tp.topic: {
			tp.partition: {
				Epoch:  req.epoch,
				Offset: req.offset,
			},
		},
	})

	var timer *time.Timer
	timer = time.AfterFunc(c.cfg.RetryBackoff, func() {
		if pollCtx.Err() != nil {
			return
		}
		if tracker.completeRetryWait(tp, st, req.offset) {
			client.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
		}
	})
	if !tracker.setRetryTimer(tp, st, timer) {
		timer.Stop()
	}
}

func (c *Consumer) commitPartitionRecord(
	ctx context.Context,
	client consumerClient,
	tracker *offsetCommitTracker,
	st *partitionCommitState,
	rec *kgo.Record,
) {
	if st == nil || rec == nil {
		return
	}

	st.commitMu.Lock()
	defer st.commitMu.Unlock()

	if !tracker.shouldCommit(st, rec.Offset) {
		return
	}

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
		return
	}
	tracker.recordCommitted(st, rec.Offset)
}
