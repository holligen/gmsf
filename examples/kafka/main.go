package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/logging"
	kafkatransport "github.com/holligen/gmsf/transport/kafka"
)

func main() {
	log, err := logging.New(logging.DefaultConfig())
	if err != nil {
		fmt.Fprintf(os.Stderr, "init logger: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = log.Close() }()

	brokers := strings.Split(envOrDefault("KAFKA_BROKERS", "localhost:9092"), ",")

	prodCfg := kafkatransport.DefaultProducerConfig()
	prodCfg.Brokers = brokers
	prodCfg.DefaultTopic = "gmsf.events.processed"

	producer, err := kafkatransport.NewProducer(
		prodCfg,
		kafkatransport.WithProducerLogger(log.Slog()),
	)
	if err != nil {
		log.Slog().Error("failed to initialize kafka producer", "error", err)
		os.Exit(1)
	}

	consCfg := kafkatransport.DefaultConsumerConfig()
	consCfg.Brokers = brokers
	consCfg.GroupID = "kafka-demo"
	consCfg.Topics = []string{"gmsf.events.incoming"}
	consCfg.Concurrency = 4

	consumer, err := kafkatransport.NewConsumer(
		consCfg,
		func(ctx context.Context, msg kafkatransport.Message) error {
			// request_id is automatically injected into InfoContext records by gmsf's contextHandler.
			log.Slog().InfoContext(ctx, "consumed kafka message",
				"topic", msg.Topic,
				"partition", msg.Partition,
				"offset", msg.Offset,
			)
			// Forward processed event with automatic context header propagation.
			return producer.Publish(ctx, kafkatransport.Message{
				Key:   msg.Key,
				Value: msg.Value,
			})
		},
		kafkatransport.WithConsumerLogger(log.Slog()),
	)
	if err != nil {
		log.Slog().Error("failed to initialize kafka consumer", "error", err)
		os.Exit(1)
	}

	// Register producer before consumer so reverse-order shutdown drains consumer
	// first and flushes producer last.
	svc := gmsf.New(
		gmsf.WithName("kafka-demo"),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithShutdownTimeout(15*time.Second),
		gmsf.WithComponents(producer, consumer),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
