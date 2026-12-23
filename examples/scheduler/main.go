package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/scheduler"
)

func main() {
	log, err := logging.New(logging.DefaultConfig())
	if err != nil {
		fmt.Fprintf(os.Stderr, "init logger: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = log.Close() }()

	sched := scheduler.New(
		scheduler.WithName("worker-scheduler"),
		scheduler.WithLogger(log.Slog()),
	)

	var tickCount atomic.Int64
	if _, err := sched.AddJob(
		"heartbeat",
		scheduler.JobConfig{
			Schedule:  "2s",
			MaxJitter: 250 * time.Millisecond,
			Timeout:   5 * time.Second,
		},
		func(ctx context.Context) error {
			n := tickCount.Add(1)
			time.Sleep(3 * time.Second)
			log.Slog().Info("heartbeat tick", "count", n)
			return nil
		},
		scheduler.WithRunImmediately(),
		scheduler.WithOverlapPolicy(scheduler.AllowConcurrent),
	); err != nil {
		log.Slog().Error("failed to register heartbeat job", "error", err)
		os.Exit(1)
	}

	if err := sched.AddCron(
		"minute-report",
		"0 * * * * *", // top of every minute (6-field cron with seconds)
		func(ctx context.Context) error {
			log.Slog().Info("running periodic report", "time", time.Now().Format(time.RFC3339))
			return nil
		},
		scheduler.WithOverlapPolicy(scheduler.SkipIfRunning),
	); err != nil {
		log.Slog().Error("failed to register cron job", "error", err)
		os.Exit(1)
	}

	svc := gmsf.New(
		gmsf.WithName("scheduler-demo"),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithShutdownTimeout(15*time.Second),
		gmsf.WithComponents(sched),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited with error", "error", err)
		os.Exit(1)
	}
}
