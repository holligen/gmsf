//go:build linux

package osservice

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
)

const systemdUnitDir = "/etc/systemd/system"

// IsInteractive reports whether the process is running interactively rather than
// under systemd management.
func IsInteractive() bool {
	return os.Getenv("INVOCATION_ID") == "" && os.Getenv("NOTIFY_SOCKET") == ""
}

// Run executes fn under a SIGINT/SIGTERM signal context with systemd sd_notify integration.
func Run(ctx context.Context, cfg Config, fn func(runCtx context.Context, notify Notifier) error) error {
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	notifier := newSystemdNotifier(cfg.WatchdogInterval)
	defer notifier.stopWatchdog()
	return fn(sigCtx, notifier)
}

func unitName(name string) string {
	if strings.HasSuffix(name, ".service") {
		return name
	}
	return name + ".service"
}

func unitFilePath(name string) string {
	return filepath.Join(systemdUnitDir, unitName(name))
}

// Install writes a systemd unit file and enables the service via systemctl.
func Install(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	unit, err := RenderSystemdUnit(norm)
	if err != nil {
		return err
	}

	path := unitFilePath(norm.Name)
	if err := os.WriteFile(path, []byte(unit), 0o644); err != nil {
		return fmt.Errorf("osservice: write systemd unit %q: %w", path, err)
	}
	if err := runSystemctl(ctx, "daemon-reload"); err != nil {
		return err
	}
	return runSystemctl(ctx, "enable", "--", unitName(norm.Name))
}

// Uninstall disables and removes the systemd unit file and reloads systemd.
func Uninstall(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}

	uName := unitName(norm.Name)
	_ = runSystemctl(ctx, "stop", "--", uName)
	_ = runSystemctl(ctx, "disable", "--", uName)

	path := unitFilePath(norm.Name)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("osservice: remove systemd unit %q: %w", path, err)
	}
	return runSystemctl(ctx, "daemon-reload")
}

// Start starts the systemd service.
func Start(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	return runSystemctl(ctx, "start", "--", unitName(norm.Name))
}

// Stop stops the systemd service.
func Stop(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	return runSystemctl(ctx, "stop", "--", unitName(norm.Name))
}

// Status queries systemd for the current state of the service.
func Status(ctx context.Context, cfg Config) (string, error) {
	norm, err := cfg.Normalized()
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(unitFilePath(norm.Name)); errors.Is(err, os.ErrNotExist) {
		return "not-installed", nil
	}

	cmd := exec.CommandContext(ctx, "systemctl", "is-active", "--", unitName(norm.Name))
	out, err := cmd.CombinedOutput()
	state := strings.TrimSpace(string(out))
	switch state {
	case "active":
		return "running", nil
	case "inactive", "failed", "deactivating":
		return "stopped", nil
	case "activating":
		return "starting", nil
	}
	if err != nil {
		if state != "" {
			return state, nil
		}
		return "unknown", fmt.Errorf("osservice: systemctl is-active: %w", err)
	}
	return state, nil
}

func runSystemctl(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "systemctl", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("osservice: systemctl %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}
