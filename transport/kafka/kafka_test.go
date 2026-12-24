package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holligen/gmsf/app"
	"github.com/holligen/gmsf/middleware"
	"github.com/twmb/franz-go/pkg/kgo"
	"net/http"
	"net/http/httptest"
)

// Compile-time checks that Consumer and Producer satisfy app.Component / app.RuntimeErrorer.
var (
	_ app.Component      = (*Consumer)(nil)
	_ app.RuntimeErrorer = (*Consumer)(nil)
	_ app.Component      = (*Producer)(nil)
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type fakeConsumerClient struct {
	batches chan kgo.Fetches

	mu         sync.Mutex
	committed  []*kgo.Record
	paused     map[string][]int32
	resumed    map[string][]int32
	setOffsets map[string]map[int32]kgo.EpochOffset
	onCommit   func(*kgo.Record)
	closed     bool
}

func newFakeConsumerClient() *fakeConsumerClient {
	return &fakeConsumerClient{
		batches:    make(chan kgo.Fetches, 8),
		paused:     make(map[string][]int32),
		resumed:    make(map[string][]int32),
		setOffsets: make(map[string]map[int32]kgo.EpochOffset),
	}
}

func (f *fakeConsumerClient) PollFetches(ctx context.Context) kgo.Fetches {
	select {
	case <-ctx.Done():
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{{Err: ctx.Err()}}}}}}
	case b := <-f.batches:
		return b
	}
}

func (f *fakeConsumerClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	for _, r := range rs {
		if f.onCommit != nil {
			f.onCommit(r)
		}
	}
	f.mu.Lock()
	f.committed = append(f.committed, rs...)
	f.mu.Unlock()
	return nil
}

func (f *fakeConsumerClient) CommitUncommittedOffsets(context.Context) error {
	return nil
}

func (f *fakeConsumerClient) PauseFetchPartitions(tps map[string][]int32) map[string][]int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	for t, ps := range tps {
		f.paused[t] = append(f.paused[t], ps...)
	}
	return f.paused
}

func (f *fakeConsumerClient) ResumeFetchPartitions(tps map[string][]int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for t, ps := range tps {
		f.resumed[t] = append(f.resumed[t], ps...)
	}
}

func (f *fakeConsumerClient) SetOffsets(offsets map[string]map[int32]kgo.EpochOffset) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for t, pm := range offsets {
		if f.setOffsets[t] == nil {
			f.setOffsets[t] = make(map[int32]kgo.EpochOffset)
		}
		for p, eo := range pm {
			f.setOffsets[t][p] = eo
		}
	}
}

func (f *fakeConsumerClient) Close() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
}

func makeFetchBatch(topic string, records ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{
		{
			Topics: []kgo.FetchTopic{
				{
					Topic: topic,
					Partitions: []kgo.FetchPartition{
						{
							Partition: 0,
							Records:   records,
						},
					},
				},
			},
		},
	}
}

type fakeProducerClient struct {
	mu       sync.Mutex
	produced []*kgo.Record
	flushed  bool
	closed   bool
	flushErr error
	prodErr  error
}

func (f *fakeProducerClient) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.mu.Lock()
	defer f.mu.Unlock()
	res := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		if f.prodErr == nil {
			f.produced = append(f.produced, r)
		}
		res = append(res, kgo.ProduceResult{Record: r, Err: f.prodErr})
	}
	return res
}

func (f *fakeProducerClient) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	f.mu.Lock()
	err := f.prodErr
	if err == nil {
		f.produced = append(f.produced, r)
	}
	f.mu.Unlock()
	if promise != nil {
		promise(r, err)
	}
}

func (f *fakeProducerClient) Flush(context.Context) error {
	f.mu.Lock()
	f.flushed = true
	err := f.flushErr
	f.mu.Unlock()
	return err
}

func (f *fakeProducerClient) Close() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
}

func TestConfigValidation(t *testing.T) {
	t.Parallel()

	noop := func(context.Context, Message) error { return nil }

	if _, err := NewConsumer(ConsumerConfig{}, noop); err == nil {
		t.Error("expected error for missing group_id/topics/brokers")
	}
	if _, err := NewConsumer(ConsumerConfig{Brokers: []string{"localhost:9092"}, GroupID: "g", Topics: []string{"t"}}, nil); err == nil {
		t.Error("expected error for nil handler")
	}
	if _, err := NewConsumer(ConsumerConfig{
		Brokers: []string{"localhost:9092"},
		GroupID: "g",
		Topics:  []string{"t"},
		SASL:    SASLConfig{Mechanism: "bogus", Username: "u"},
	}, noop); err == nil {
		t.Error("expected error for invalid SASL mechanism")
	}
	if _, err := NewProducer(ProducerConfig{}); err == nil {
		t.Error("expected error for producer without brokers")
	}
	if _, err := NewProducer(ProducerConfig{Brokers: []string{"localhost:9092"}, RequiredAcks: "invalid"}); err == nil {
		t.Error("expected error for invalid required_acks")
	}
}

func TestConsumerCommitPolicyHeadersAndPanicRecovery(t *testing.T) {
	t.Parallel()

	fake := newFakeConsumerClient()
	var (
		mu       sync.Mutex
		gotReqID string
		gotErrs  []string
		doneCnt  atomic.Int32
	)
	allProcessed := make(chan struct{})

	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{"localhost:9092"}
	cfg.GroupID = "test-group"
	cfg.Topics = []string{"events"}
	cfg.CommitPolicy = CommitAfterHandle

	consumer, err := NewConsumer(
		cfg,
		func(ctx context.Context, msg Message) error {
			defer func() {
				if doneCnt.Add(1) == 3 {
					close(allProcessed)
				}
			}()
			switch string(msg.Key) {
			case "ok":
				mu.Lock()
				gotReqID = RequestIDFromContext(ctx)
				mu.Unlock()
				return nil
			case "fail":
				return errors.New("handler error")
			case "panic":
				panic("kaboom")
			default:
				return nil
			}
		},
		WithConsumerLogger(discardLogger()),
		WithConsumerOnError(func(msg Message, err error) {
			mu.Lock()
			gotErrs = append(gotErrs, string(msg.Key)+":"+err.Error())
			mu.Unlock()
		}),
	)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	consumer.clientFactory = func([]kgo.Opt) (consumerClient, error) { return fake, nil }

	if err := consumer.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	fake.batches <- kgo.Fetches{
		{
			Topics: []kgo.FetchTopic{
				{
					Topic: "events",
					Partitions: []kgo.FetchPartition{
						{
							Partition: 0,
							Records: []*kgo.Record{
								{
									Topic:     "events",
									Partition: 0,
									Offset:    1,
									Key:       []byte("ok"),
									Value:     []byte("payload-1"),
									Headers:   []kgo.RecordHeader{{Key: DefaultRequestIDHeader, Value: []byte("req-xyz")}},
								},
								{Topic: "events", Partition: 0, Offset: 2, Key: []byte("fail"), Value: []byte("payload-2")},
								// Undispatched record after failure on Partition 0 must be skipped until rewind.
								{Topic: "events", Partition: 0, Offset: 3, Key: []byte("skipped-after-fail"), Value: []byte("payload-skip")},
							},
						},
						{
							Partition: 1,
							Records: []*kgo.Record{
								{Topic: "events", Partition: 1, Offset: 1, Key: []byte("panic"), Value: []byte("payload-3")},
							},
						},
					},
				},
			},
		},
	}

	select {
	case <-allProcessed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for records to be processed")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotReqID != "req-xyz" {
		t.Fatalf("RequestIDFromContext = %q, want %q", gotReqID, "req-xyz")
	}
	if len(gotErrs) != 2 {
		t.Fatalf("expected 2 errors (fail + panic), got %v", gotErrs)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if !fake.closed {
		t.Fatal("expected consumer client to be closed on Stop")
	}
	if len(fake.committed) != 1 || fake.committed[0].Offset != 1 {
		t.Fatalf("expected only offset 1 to be committed, got %d records", len(fake.committed))
	}
}

func TestConsumerBoundedConcurrencyAndGracefulDrain(t *testing.T) {
	t.Parallel()

	fake := newFakeConsumerClient()
	var (
		active    atomic.Int32
		maxActive atomic.Int32
		started   atomic.Int32
		finished  atomic.Int32
	)
	twoRunning := make(chan struct{})
	release := make(chan struct{})

	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{"localhost:9092"}
	cfg.GroupID = "conc-group"
	cfg.Topics = []string{"work"}
	cfg.Concurrency = 2

	consumer, err := NewConsumer(cfg, func(ctx context.Context, msg Message) error {
		cur := active.Add(1)
		defer active.Add(-1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		if started.Add(1) == 2 {
			close(twoRunning)
		}
		<-release
		finished.Add(1)
		return nil
	}, WithConsumerLogger(discardLogger()))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	consumer.clientFactory = func([]kgo.Opt) (consumerClient, error) { return fake, nil }

	if err := consumer.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	fake.batches <- makeFetchBatch("work",
		&kgo.Record{Topic: "work", Offset: 1},
		&kgo.Record{Topic: "work", Offset: 2},
		&kgo.Record{Topic: "work", Offset: 3},
		&kgo.Record{Topic: "work", Offset: 4},
	)

	select {
	case <-twoRunning:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("timed out waiting for 2 concurrent workers")
	}

	time.Sleep(30 * time.Millisecond)
	if got := maxActive.Load(); got > 2 {
		close(release)
		t.Fatalf("concurrency exceeded bound: maxActive=%d, want <= 2", got)
	}

	// Start graceful stop in background and release in-flight work.
	stopDone := make(chan error, 1)
	go func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stopDone <- consumer.Stop(stopCtx)
	}()

	time.Sleep(25 * time.Millisecond)
	close(release)

	select {
	case err := <-stopDone:
		if err != nil {
			t.Fatalf("Stop returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for consumer Stop")
	}

	if got := finished.Load(); got < 2 {
		t.Fatalf("expected in-flight handlers to finish before Stop returned, finished=%d", got)
	}
}

func TestProducerPublishHeadersAsyncAndStopFlush(t *testing.T) {
	t.Parallel()

	fake := &fakeProducerClient{}
	cfg := DefaultProducerConfig()
	cfg.Brokers = []string{"localhost:9092"}
	cfg.DefaultTopic = "default-events"

	prod, err := NewProducer(cfg, WithProducerLogger(discardLogger()))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	prod.clientFactory = func([]kgo.Opt) (producerClient, error) { return fake, nil }

	if err := prod.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	ctx := WithRequestID(context.Background(), "req-999")
	ctx = WithHeaders(ctx, Header{Key: "x-tenant", Value: []byte("acme")}, Header{Key: "x-override", Value: []byte("from-ctx")})

	// Explicit header should take precedence over context header.
	err = prod.Publish(ctx, Message{
		Key:     []byte("k1"),
		Value:   []byte("v1"),
		Headers: []Header{{Key: "x-override", Value: []byte("explicit")}},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	asyncDone := make(chan error, 1)
	err = prod.PublishAsync(ctx, Message{Topic: "custom-topic", Value: []byte("v2")}, func(err error) {
		asyncDone <- err
	})
	if err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	if err := <-asyncDone; err != nil {
		t.Fatalf("PublishAsync callback err: %v", err)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := prod.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if !fake.flushed || !fake.closed {
		t.Fatalf("expected Flush and Close on Stop; flushed=%v closed=%v", fake.flushed, fake.closed)
	}
	if len(fake.produced) != 2 {
		t.Fatalf("produced count = %d, want 2", len(fake.produced))
	}
	if fake.produced[0].Topic != "default-events" {
		t.Fatalf("record[0].Topic = %q, want %q", fake.produced[0].Topic, "default-events")
	}
	if fake.produced[1].Topic != "custom-topic" {
		t.Fatalf("record[1].Topic = %q, want %q", fake.produced[1].Topic, "custom-topic")
	}

	hdrs := make(map[string]string)
	for _, h := range fake.produced[0].Headers {
		hdrs[strings.ToLower(h.Key)] = string(h.Value)
	}
	if hdrs[DefaultRequestIDHeader] != "req-999" {
		t.Fatalf("propagated request_id = %q, want %q", hdrs[DefaultRequestIDHeader], "req-999")
	}
	if hdrs["x-tenant"] != "acme" {
		t.Fatalf("propagated x-tenant = %q, want %q", hdrs["x-tenant"], "acme")
	}
	if hdrs["x-override"] != "explicit" {
		t.Fatalf("x-override = %q, want %q", hdrs["x-override"], "explicit")
	}
}

func TestConsumerContiguousWatermarkPreventsOutOfOrderAndFailedOffsetLoss(t *testing.T) {
	t.Parallel()

	fake := newFakeConsumerClient()
	cfg := DefaultConsumerConfig()
	cfg.Brokers = []string{"localhost:9092"}
	cfg.GroupID = "watermark-group"
	cfg.Topics = []string{"orders"}
	cfg.Concurrency = 2
	cfg.CommitPolicy = CommitAfterHandle

	offset10Entered := make(chan struct{})
	releaseOffset10 := make(chan struct{})
	offset11Done := make(chan struct{})
	batch2Done := make(chan struct{})
	var batch2Count atomic.Int32

	consumer, err := NewConsumer(cfg, func(_ context.Context, msg Message) error {
		switch msg.Offset {
		case 10:
			close(offset10Entered)
			<-releaseOffset10
			return nil
		case 11:
			defer close(offset11Done)
			return nil
		case 12:
			if batch2Count.Add(1) == 2 {
				close(batch2Done)
			}
			return errors.New("db outage on offset 12")
		case 13:
			if batch2Count.Add(1) == 2 {
				close(batch2Done)
			}
			return nil
		default:
			return nil
		}
	}, WithConsumerLogger(discardLogger()))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	consumer.clientFactory = func([]kgo.Opt) (consumerClient, error) { return fake, nil }

	if err := consumer.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Batch 1: Offset 11 finishes while Offset 10 is still blocked.
	fake.batches <- makeFetchBatch("orders",
		&kgo.Record{Topic: "orders", Partition: 0, Offset: 10},
		&kgo.Record{Topic: "orders", Partition: 0, Offset: 11},
	)

	<-offset10Entered
	<-offset11Done
	time.Sleep(25 * time.Millisecond)

	fake.mu.Lock()
	if len(fake.committed) != 0 {
		fake.mu.Unlock()
		close(releaseOffset10)
		t.Fatalf("offset 11 committed prematurely while offset 10 was still running: %v", fake.committed)
	}
	fake.mu.Unlock()

	// Release Offset 10 -> contiguous watermark should now commit Offset 11.
	close(releaseOffset10)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		fake.mu.Lock()
		n := len(fake.committed)
		fake.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Batch 2: Offset 12 fails and Offset 13 succeeds -> Offset 13 must NOT be committed over failed Offset 12,
	// while an informational *kgo.ErrDataLoss on partition 1 must not crash the consumer.
	fake.batches <- kgo.Fetches{
		{
			Topics: []kgo.FetchTopic{
				{
					Topic: "orders",
					Partitions: []kgo.FetchPartition{
						{
							Partition: 1,
							Err:       &kgo.ErrDataLoss{Topic: "orders", Partition: 1},
						},
						{
							Partition: 0,
							Records: []*kgo.Record{
								{Topic: "orders", Partition: 0, Offset: 12},
								{Topic: "orders", Partition: 0, Offset: 13},
							},
						},
					},
				},
			},
		},
	}

	select {
	case <-batch2Done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for batch 2 records")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := consumer.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	select {
	case rtErr := <-consumer.Err():
		t.Fatalf("unexpected fatal runtime error on recoverable ErrDataLoss: %v", rtErr)
	default:
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.committed) != 1 || fake.committed[0].Offset != 11 {
		t.Fatalf("expected committed watermark to stop at offset 11 (not 13), got %+v", fake.committed)
	}
}

func TestProducerPreservesTimestamp(t *testing.T) {
	t.Parallel()

	fake := &fakeProducerClient{}
	cfg := DefaultProducerConfig()
	cfg.Brokers = []string{"localhost:9092"}
	cfg.DefaultTopic = "ts-topic"

	prod, err := NewProducer(cfg, WithProducerLogger(discardLogger()))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	prod.clientFactory = func([]kgo.Opt) (producerClient, error) { return fake, nil }
	if err := prod.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = prod.Stop(context.Background()) }()

	ts := time.Date(2026, time.December, 22, 18, 0, 0, 0, time.UTC)
	if err := prod.Publish(context.Background(), Message{Value: []byte("hi"), Timestamp: ts}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.produced) != 1 || !fake.produced[0].Timestamp.Equal(ts) {
		t.Fatalf("expected record Timestamp=%v, got %+v", ts, fake.produced)
	}
}

func TestCrossTransportRequestIDFailurePoliciesMonotonicCommitsAndRebalanceReset(t *testing.T) {
	t.Parallel()

	// 1. Cross-transport correlation: HTTP middleware.RequestID propagates automatically into Kafka Producer.Publish.
	fakeProd := &fakeProducerClient{}
	prodCfg := DefaultProducerConfig()
	prodCfg.Brokers = []string{"localhost:9092"}
	prodCfg.DefaultTopic = "orders"
	prod, err := NewProducer(prodCfg, WithProducerLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	prod.clientFactory = func([]kgo.Opt) (producerClient, error) { return fakeProd, nil }
	if err := prod.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prod.Stop(context.Background()) }()

	httpHandler := middleware.RequestID("")(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if err := prod.Publish(r.Context(), Message{Partition: 3, Value: []byte("order")}); err != nil {
			t.Errorf("Publish from HTTP handler: %v", err)
		}
	}))
	req := httptest.NewRequest(http.MethodPost, "/orders", nil)
	req.Header.Set(middleware.DefaultRequestIDHeader, "http-to-kafka-req-42")
	httpHandler.ServeHTTP(httptest.NewRecorder(), req)

	fakeProd.mu.Lock()
	if len(fakeProd.produced) != 1 || fakeProd.produced[0].Partition != 3 {
		fakeProd.mu.Unlock()
		t.Fatalf("expected 1 produced record on partition 3, got %+v", fakeProd.produced)
	}
	var gotHeaderID string
	for _, h := range fakeProd.produced[0].Headers {
		if h.Key == DefaultRequestIDHeader {
			gotHeaderID = string(h.Value)
		}
	}
	fakeProd.mu.Unlock()
	if gotHeaderID != "http-to-kafka-req-42" {
		t.Fatalf("expected HTTP X-Request-ID to propagate into Kafka header, got %q", gotHeaderID)
	}

	// 2. FailureRetryPartition pauses partition, rewinds offset via SetOffsets, and resumes after RetryBackoff.
	retryFake := newFakeConsumerClient()
	retryCfg := DefaultConsumerConfig()
	retryCfg.Brokers = []string{"localhost:9092"}
	retryCfg.GroupID = "retry-group"
	retryCfg.Topics = []string{"jobs"}
	retryCfg.RetryBackoff = 25 * time.Millisecond

	var attempts atomic.Int32
	recoveredDone := make(chan struct{})
	retryConsumer, err := NewConsumer(retryCfg, func(_ context.Context, msg Message) error {
		if msg.Offset == 5 && attempts.Add(1) == 1 {
			return errors.New("transient db error")
		}
		if msg.Offset == 6 {
			close(recoveredDone)
		}
		return nil
	}, WithConsumerLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	retryConsumer.clientFactory = func([]kgo.Opt) (consumerClient, error) { return retryFake, nil }
	if err := retryConsumer.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	retryFake.batches <- makeFetchBatch("jobs",
		&kgo.Record{Topic: "jobs", Partition: 0, Offset: 5, LeaderEpoch: 2},
		&kgo.Record{Topic: "jobs", Partition: 0, Offset: 6, LeaderEpoch: 2},
	)

	// Wait for Pause + SetOffsets(5) + Resume after 25ms RetryBackoff.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		retryFake.mu.Lock()
		resumed := len(retryFake.resumed["jobs"]) > 0
		eo := retryFake.setOffsets["jobs"][0]
		retryFake.mu.Unlock()
		if resumed && eo.Offset == 5 && eo.Epoch == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	retryFake.mu.Lock()
	if len(retryFake.paused["jobs"]) == 0 || len(retryFake.resumed["jobs"]) == 0 || retryFake.setOffsets["jobs"][0].Offset != 5 {
		retryFake.mu.Unlock()
		_ = retryConsumer.Stop(context.Background())
		t.Fatalf("expected pause, SetOffsets(5), and resume; paused=%v setOffsets=%v resumed=%v",
			retryFake.paused, retryFake.setOffsets, retryFake.resumed)
	}
	retryFake.mu.Unlock()

	// Deliver re-fetched batch from offset 5 -> succeeds and commits through offset 6.
	retryFake.batches <- makeFetchBatch("jobs",
		&kgo.Record{Topic: "jobs", Partition: 0, Offset: 5, LeaderEpoch: 2},
		&kgo.Record{Topic: "jobs", Partition: 0, Offset: 6, LeaderEpoch: 2},
	)
	select {
	case <-recoveredDone:
	case <-time.After(2 * time.Second):
		_ = retryConsumer.Stop(context.Background())
		t.Fatal("timed out waiting for retried partition records")
	}
	_ = retryConsumer.Stop(context.Background())

	// 3. FailureStopConsumer emits fatal error on Err() without committing failed record.
	stopFake := newFakeConsumerClient()
	stopCfg := DefaultConsumerConfig()
	stopCfg.Brokers = []string{"localhost:9092"}
	stopCfg.GroupID = "stop-group"
	stopCfg.Topics = []string{"critical"}
	stopCfg.FailurePolicy = FailureStopConsumer
	stopConsumer, err := NewConsumer(stopCfg, func(context.Context, Message) error {
		return errors.New("poison record")
	}, WithConsumerLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	stopConsumer.clientFactory = func([]kgo.Opt) (consumerClient, error) { return stopFake, nil }
	_ = stopConsumer.Start(context.Background())
	stopFake.batches <- makeFetchBatch("critical", &kgo.Record{Topic: "critical", Partition: 0, Offset: 9})
	select {
	case fatalErr := <-stopConsumer.Err():
		if fatalErr == nil {
			t.Fatal("expected non-nil fatal error on FailureStopConsumer")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for FailureStopConsumer Err()")
	}
	_ = stopConsumer.Stop(context.Background())

	// 4. FailureSkipAndCommit advances watermark past failed record; tracker revocation clears stale failure state;
	// and concurrent commit serialization prevents stale offset 10 from overwriting newer offset 11.
	skipFake := newFakeConsumerClient()
	commit10Entered := make(chan struct{})
	releaseCommit10 := make(chan struct{})
	var commit10Once sync.Once
	skipFake.onCommit = func(r *kgo.Record) {
		if r.Offset == 10 {
			commit10Once.Do(func() {
				close(commit10Entered)
				<-releaseCommit10
			})
		}
	}

	skipCfg := DefaultConsumerConfig()
	skipCfg.Brokers = []string{"localhost:9092"}
	skipCfg.GroupID = "skip-group"
	skipCfg.Topics = []string{"dlq-source"}
	skipCfg.Concurrency = 2
	skipCfg.FailurePolicy = FailureSkipAndCommit

	offset10Done := make(chan struct{})
	allDone := make(chan struct{})
	var processed atomic.Int32
	skipConsumer, err := NewConsumer(skipCfg, func(_ context.Context, msg Message) error {
		defer func() {
			if processed.Add(1) == 2 {
				close(allDone)
			}
		}()
		if msg.Offset == 10 {
			close(offset10Done)
			return errors.New("skip me to DLQ")
		}
		<-offset10Done
		return nil
	}, WithConsumerLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	skipConsumer.clientFactory = func([]kgo.Opt) (consumerClient, error) { return skipFake, nil }
	_ = skipConsumer.Start(context.Background())
	skipFake.batches <- makeFetchBatch("dlq-source",
		&kgo.Record{Topic: "dlq-source", Partition: 0, Offset: 10},
		&kgo.Record{Topic: "dlq-source", Partition: 0, Offset: 11},
	)
	<-commit10Entered
	<-allDone
	close(releaseCommit10)
	_ = skipConsumer.Stop(context.Background())

	skipFake.mu.Lock()
	nCommits := len(skipFake.committed)
	var prevOff int64 = -1
	for _, rec := range skipFake.committed {
		if rec.Offset <= prevOff {
			skipFake.mu.Unlock()
			t.Fatalf("committed offsets regressed out of order: %+v", skipFake.committed)
		}
		prevOff = rec.Offset
	}
	skipFake.mu.Unlock()
	if nCommits == 0 || prevOff != 11 {
		t.Fatalf("expected FailureSkipAndCommit monotonic watermark to reach 11, got last=%d count=%d", prevOff, nCommits)
	}

	// Verify rebalance revocation clears stale failedAt so reassignment at a higher offset commits normally.
	tr := newOffsetCommitTracker()
	r100 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 100}
	_, _ = tr.tryTrackForDispatch(r100)
	_, _, _ = tr.markFailed(r100, false)
	tr.waitInFlightAndRevoke(context.Background(), map[string][]int32{"orders": {0}}, false)

	r200 := &kgo.Record{Topic: "orders", Partition: 0, Offset: 200}
	if _, ok := tr.tryTrackForDispatch(r200); !ok {
		t.Fatal("expected reassigned partition after revocation to accept offset 200")
	}
	if _, toCommit, _ := tr.markSucceeded(r200); toCommit == nil || toCommit.Offset != 200 {
		t.Fatalf("expected offset 200 to commit after revocation cleared stale failedAt=100, got %+v", toCommit)
	}
}
