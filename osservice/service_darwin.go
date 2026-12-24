//go:build darwin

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

// IsInteractive reports whether the process is running interactively rather than
// as a launchd-managed daemon (where parent PID is 1).
func IsInteractive() bool {
	return os.Getppid() != 1
}

// Run executes fn under a SIGINT/SIGTERM signal context compatible with launchd.
func Run(ctx context.Context, cfg Config, fn func(runCtx context.Context, notify Notifier) error) error {
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return fn(sigCtx, noopNotifier{})
}

func plistPath(name string) (string, error) {
	if os.Geteuid() == 0 {
		return filepath.Join("/Library/LaunchDaemons", name+".plist"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("osservice: resolve user home dir: %w", err)
	}
	return filepath.Join(home, "Library", "LaunchAgents", name+".plist"), nil
}

// Install writes a launchd .plist and loads it via launchctl.
func Install(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	// UserName is only valid for system-wide LaunchDaemons (root), not per-user LaunchAgents.
	if os.Geteuid() != 0 {
		norm.User = ""
	}
	plist, err := RenderLaunchdPlist(norm)
	if err != nil {
		return err
	}
	path, err := plistPath(norm.Name)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("osservice: create plist dir: %w", err)
	}
	if err := os.WriteFile(path, []byte(plist), 0o644); err != nil {
		return fmt.Errorf("osservice: write plist %q: %w", path, err)
	}
	return runLaunchctl(ctx, "load", "-w", path)
}

// Uninstall unloads and removes the launchd .plist.
func Uninstall(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	path, err := plistPath(norm.Name)
	if err != nil {
		return err
	}
	_ = runLaunchctl(ctx, "unload", "-w", path)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("osservice: remove plist %q: %w", path, err)
	}
	return nil
}

// Start starts the launchd service.
func Start(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	return runLaunchctl(ctx, "start", norm.Name)
}

// Stop stops the launchd service.
func Stop(ctx context.Context, cfg Config) error {
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	return runLaunchctl(ctx, "stop", norm.Name)
}

// Status queries launchctl for the current service state.
func Status(ctx context.Context, cfg Config) (string, error) {
	norm, err := cfg.Normalized()
	if err != nil {
		return "", err
	}
	path, err := plistPath(norm.Name)
	if err != nil {
		return "", err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return "not-installed", nil
	}

	cmd := exec.CommandContext(ctx, "launchctl", "list", norm.Name)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "stopped", nil
	}
	for _, line := range strings.Split(string(out), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, `"PID"`) && strings.Contains(trimmed, "=") {
			return "running", nil
		}
	}
	return "stopped", nil
}

func runLaunchctl(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "launchctl", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("osservice: launchctl %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}
