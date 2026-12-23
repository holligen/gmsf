# Kafka Consumer & Producer Example

Demonstrates a 100% pure-Go (`twmb/franz-go`, zero CGO / zero `librdkafka`) Kafka consumer group and producer pipeline with bounded worker concurrency, automatic correlation header propagation, and ordered graceful drain.

## Packages Used

- `github.com/holligen/gmsf` — Ordered startup (`producer` → `consumer`) and reverse shutdown (`consumer` → `producer`)
- `github.com/holligen/gmsf/transport/kafka` — Group `Consumer` (contiguous per-partition offset commit watermarks) and `Producer`
- `github.com/holligen/gmsf/logging` — Context-aware structured `slog` logging

## Prerequisites

A reachable Kafka or Redpanda broker (defaults to `localhost:9092`) with topics:
- `gmsf.events.incoming` (consumed by group `kafka-demo` with `Concurrency: 4`)
- `gmsf.events.processed` (published by the handler)

## Run

From the repository root:

```bash
KAFKA_BROKERS=localhost:9092 go run ./examples/kafka
```

## Highlights

- **Context Header Propagation:** `producer.Publish(ctx, ...)` automatically forwards `x-request-id` and any headers attached to `ctx` by the consumer.
- **Safe Shutdown Ordering:** Registering `gmsf.WithComponents(producer, consumer)` guarantees `consumer` finishes processing in-flight messages and commits contiguous offsets *before* `producer` flushes and closes on shutdown.
