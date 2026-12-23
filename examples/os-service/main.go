package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/osservice"
)

type tickerComponent struct {
	env    string
	logger *slog.Logger
	cancel context.CancelFunc
	done   chan struct{}
}

func (c *tickerComponent) Name() string { return "daemon-worker" }

func (c *tickerComponent) Start(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.done = make(chan struct{})
	go func() {
		defer close(c.done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				c.logger.Info("service heartbeat",
					"env", c.env,
					"interactive", osservice.IsInteractive(),
				)
			}
		}
	}()
	return nil
}

func (c *tickerComponent) Stop(ctx context.Context) error {
	if c.cancel != nil {
		c.cancel()
	}
	if c.done == nil {
		return nil
	}
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func main() {
	svc := gmsf.New(
		gmsf.WithName("gmsf-demo-svc"),
		gmsf.WithDisplayName("GMSF Demo Service"),
		gmsf.WithDescription("Native OS service example (systemd, Windows SCM, launchd)"),
		gmsf.WithShutdownTimeout(15*time.Second),
		// WithStartup runs only when the service actually starts—after -service
		// management commands (install/uninstall/start/stop/status) have already
		// been handled and stripped from b.Args().
		gmsf.WithStartup(func(ctx context.Context, b *gmsf.Builder) error {
			fs := flag.NewFlagSet("gmsf-demo-svc", flag.ContinueOnError)
			envName := fs.String("env", "dev", "deployment environment")
			if err := fs.Parse(b.Args()); err != nil {
				return err
			}

			log, err := logging.New(logging.DefaultConfig())
			if err != nil {
				return fmt.Errorf("init logger: %w", err)
			}
			b.SetLogger(log.Slog())
			b.OnShutdown(func(context.Context) error { return log.Close() })
			b.AddComponents(&tickerComponent{env: *envName, logger: log.Slog()})
			return nil
		}),
	)

	if err := svc.Run(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "service exited with error: %v\n", err)
		os.Exit(1)
	}
}
