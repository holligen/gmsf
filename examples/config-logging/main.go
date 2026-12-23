package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/config"
	"github.com/holligen/gmsf/logging"
)

type ServiceConfig struct {
	ServiceName string         `yaml:"service_name" json:"service_name" env:"SERVICE_NAME"`
	Heartbeat   time.Duration  `yaml:"heartbeat" json:"heartbeat" env:"HEARTBEAT"`
	Log         logging.Config `yaml:"log" json:"log" env:"LOG"`
}

func (c ServiceConfig) Validate() error {
	if c.ServiceName == "" {
		return errors.New("service_name must not be empty")
	}
	if c.Heartbeat <= 0 {
		return errors.New("heartbeat must be positive")
	}
	return c.Log.Validate()
}

type heartbeatWorker struct {
	serviceName func() string
	logger      *slog.Logger
	interval    atomic.Int64
	reconfigCh  chan struct{}
	cancel      context.CancelFunc
	done        chan struct{}
}

func newHeartbeatWorker(initial time.Duration, serviceName func() string, logger *slog.Logger) *heartbeatWorker {
	w := &heartbeatWorker{
		serviceName: serviceName,
		logger:      logger,
		reconfigCh:  make(chan struct{}, 1),
	}
	w.interval.Store(int64(initial))
	return w
}

func (w *heartbeatWorker) Name() string { return "heartbeat-worker" }

// Reconfigure satisfies config.Reconfigurable[time.Duration] so config.Bind
// updates the live ticker cadence whenever heartbeat changes in config.yaml.
func (w *heartbeatWorker) Reconfigure(d time.Duration) error {
	if d <= 0 {
		return errors.New("heartbeat must be positive")
	}
	w.interval.Store(int64(d))
	select {
	case w.reconfigCh <- struct{}{}:
	default:
	}
	return nil
}

func (w *heartbeatWorker) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel
	w.done = make(chan struct{})

	go func() {
		defer close(w.done)
		cur := time.Duration(w.interval.Load())
		ticker := time.NewTicker(cur)
		defer ticker.Stop()

		for {
			select {
			case <-runCtx.Done():
				return
			case <-w.reconfigCh:
				cur = time.Duration(w.interval.Load())
				ticker.Reset(cur)
			case <-ticker.C:
				w.logger.Info("heartbeat", "service", w.serviceName(), "interval", cur.String())
				w.logger.Debug("heartbeat debug details", "interval", cur.String())
			}
		}
	}()
	return nil
}

func (w *heartbeatWorker) Stop(ctx context.Context) error {
	if w.cancel != nil {
		w.cancel()
	}
	if w.done == nil {
		return nil
	}
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func main() {
	cfgPath := flag.String("config", "examples/config-logging/config.yaml", "path to YAML/JSON config file")
	flag.Parse()

	defaults := ServiceConfig{
		ServiceName: "config-logging-demo",
		Heartbeat:   2 * time.Second,
		Log:         logging.DefaultConfig(),
	}

	cfgMgr, err := config.Load(
		context.Background(),
		defaults,
		config.WithFile(*cfgPath),
		config.WithEnvPrefix("GMSF"),
		config.WithWatch(),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	log, err := logging.New(cfgMgr.Get().Log)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to initialize logger: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = log.Close() }()
	cfgMgr.SetLogger(log.Slog())

	serviceNameSec := config.NewSection(cfgMgr, func(c ServiceConfig) string { return c.ServiceName })
	worker := newHeartbeatWorker(cfgMgr.Get().Heartbeat, serviceNameSec.Get, log.Slog())

	// Bind full logging config (level, add_source, console/file outputs, formats, rotation)
	// and worker heartbeat interval with zero manual diffing scaffolding.
	config.Bind(cfgMgr, "log", func(c ServiceConfig) logging.Config { return c.Log }, log)
	config.Bind(cfgMgr, "heartbeat", func(c ServiceConfig) time.Duration { return c.Heartbeat }, worker)
	config.WarnImmutable(cfgMgr, "service_name", func(c ServiceConfig) string { return c.ServiceName })

	svc := gmsf.New(
		gmsf.WithName(cfgMgr.Get().ServiceName),
		gmsf.WithLogger(log.Slog()),
		gmsf.WithComponents(cfgMgr, worker),
		gmsf.WithShutdownTimeout(10*time.Second),
	)

	if err := svc.Run(context.Background()); err != nil {
		log.Slog().Error("service exited with error", "error", err)
		os.Exit(1)
	}
}
