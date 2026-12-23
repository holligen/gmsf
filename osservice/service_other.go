//go:build !linux && !windows && !darwin

package osservice

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
)

var errUnsupportedOS = errors.New("osservice: service management is not supported on this OS")

// IsInteractive always returns true on unsupported platforms.
func IsInteractive() bool {
	return true
}

// Run executes fn under a SIGINT/SIGTERM signal context.
func Run(ctx context.Context, cfg Config, fn func(runCtx context.Context, notify Notifier) error) error {
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return fn(sigCtx, noopNotifier{})
}

func Install(ctx context.Context, cfg Config) error          { return errUnsupportedOS }
func Uninstall(ctx context.Context, cfg Config) error        { return errUnsupportedOS }
func Start(ctx context.Context, cfg Config) error            { return errUnsupportedOS }
func Stop(ctx context.Context, cfg Config) error             { return errUnsupportedOS }
func Status(ctx context.Context, cfg Config) (string, error) { return "unknown", errUnsupportedOS }
