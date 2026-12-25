package osservice

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Action represents a supported -service CLI management command.
type Action string

const (
	ActionInstall   Action = "install"
	ActionUninstall Action = "uninstall"
	ActionStart     Action = "start"
	ActionStop      Action = "stop"
	ActionStatus    Action = "status"
	ActionRun       Action = "run"
)

// Notifier allows a running service lifecycle to report state transitions
// to the active OS service manager (e.g. systemd sd_notify or Windows SCM).
type Notifier interface {
	Ready()
	Stopping()
}

type noopNotifier struct{}

func (noopNotifier) Ready()    {}
func (noopNotifier) Stopping() {}

// notifySignalContext listens for SIGINT/SIGTERM and releases signal interception
// as soon as the first signal (or parent cancellation) arrives, so a second
// SIGINT/SIGTERM immediately restores default OS process termination.
func notifySignalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			close(done)
			stop()
		})
	}
	go func() {
		select {
		case <-sigCtx.Done():
			stop()
		case <-done:
		}
	}()
	return sigCtx, cleanup
}

// RunConsole executes fn directly in the foreground console using SIGINT/SIGTERM
// signal handling, bypassing OS service manager integration (SCM/systemd/launchd).
func RunConsole(ctx context.Context, fn func(runCtx context.Context, notify Notifier) error) error {
	sigCtx, stop := notifySignalContext(ctx)
	defer stop()
	return fn(sigCtx, noopNotifier{})
}

// Config describes an OS-managed service installation and runtime identity.
type Config struct {
	// Name is the OS service identifier (e.g. "orders-svc"). Required.
	Name string
	// DisplayName is a human-friendly service name (defaults to Name).
	DisplayName string
	// Description describes the service in systemd/SCM metadata.
	Description string
	// Executable is the absolute path to the service binary.
	// If empty, resolved automatically via os.Executable + filepath.EvalSymlinks.
	Executable string
	// WorkingDirectory is the working directory for the service daemon.
	// If empty, defaults to filepath.Dir(Executable).
	WorkingDirectory string
	// Arguments are command-line flags passed through to the installed service
	// (excluding the -service management flag).
	Arguments []string
	// User optionally sets the OS account under which the daemon runs (Linux/macOS).
	User string
	// WatchdogInterval optionally overrides the watchdog heartbeat interval on Linux.
	WatchdogInterval time.Duration
	// WaitHint optionally hints the Windows SCM StartPending/StopPending wait
	// duration (defaults to 30s when <= 0).
	WaitHint time.Duration
}

// Normalized returns a validated copy of Config with resolved Executable,
// DisplayName, and WorkingDirectory populated.
func (c Config) Normalized() (Config, error) {
	c.Name = strings.TrimSpace(c.Name)
	if c.Name == "" {
		return c, errors.New("osservice: service name must not be empty")
	}
	if !isValidServiceName(c.Name) {
		return c, fmt.Errorf("osservice: invalid service name %q (must start with alphanumeric and contain only [A-Za-z0-9._@-])", c.Name)
	}
	c.User = strings.TrimSpace(c.User)
	if strings.ContainsAny(c.User, " \t\r\n\x00\\") {
		return c, fmt.Errorf("osservice: invalid service user %q", c.User)
	}
	if strings.TrimSpace(c.DisplayName) == "" {
		c.DisplayName = c.Name
	}

	exe, err := ResolveExecutable(c.Executable)
	if err != nil {
		return c, err
	}
	c.Executable = exe

	if strings.TrimSpace(c.WorkingDirectory) == "" {
		c.WorkingDirectory = filepath.Dir(exe)
	}
	return c, nil
}

func isValidServiceName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	if name[len(name)-1] == '@' {
		return false
	}
	first := name[0]
	if !((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || (first >= '0' && first <= '9')) {
		return false
	}
	for i := 1; i < len(name); i++ {
		ch := name[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') ||
			ch == '.' || ch == '_' || ch == '-' || ch == '@' {
			continue
		}
		return false
	}
	return true
}

// ResolveExecutable resolves the target binary path using os.Executable (when
// explicit is empty) and filepath.EvalSymlinks so OS service definitions always
// reference a stable absolute path.
func ResolveExecutable(explicit string) (string, error) {
	path := strings.TrimSpace(explicit)
	if path == "" {
		var err error
		path, err = os.Executable()
		if err != nil {
			return "", fmt.Errorf("osservice: resolve executable: %w", err)
		}
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("osservice: resolve absolute path %q: %w", path, err)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	return abs, nil
}

// ParseServiceFlag scans args non-destructively for -service=<action> or
// -service <action> (also accepting --service). It returns the parsed Action,
// the remaining arguments with only the -service flag removed, whether the
// flag was present, and any validation error.
func ParseServiceFlag(args []string) (Action, []string, bool, error) {
	remaining := make([]string, 0, len(args))
	var (
		found  bool
		rawVal string
	)

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			remaining = append(remaining, args[i:]...)
			break
		}

		if val, ok := cutServiceEq(arg); ok {
			if found {
				return "", nil, true, errors.New("osservice: duplicate -service flag")
			}
			found = true
			rawVal = val
			continue
		}
		if arg == "-service" || arg == "--service" {
			if found {
				return "", nil, true, errors.New("osservice: duplicate -service flag")
			}
			found = true
			if i+1 >= len(args) {
				return "", nil, true, errors.New("osservice: -service flag requires a value (install|uninstall|start|stop|status|run)")
			}
			i++
			rawVal = args[i]
			continue
		}

		remaining = append(remaining, arg)
	}

	if !found {
		return "", remaining, false, nil
	}

	action, err := parseAction(rawVal)
	if err != nil {
		return "", nil, true, err
	}
	return action, remaining, true, nil
}

func cutServiceEq(arg string) (string, bool) {
	if strings.HasPrefix(arg, "-service=") {
		return strings.TrimPrefix(arg, "-service="), true
	}
	if strings.HasPrefix(arg, "--service=") {
		return strings.TrimPrefix(arg, "--service="), true
	}
	return "", false
}

func parseAction(raw string) (Action, error) {
	switch Action(strings.ToLower(strings.TrimSpace(raw))) {
	case ActionInstall:
		return ActionInstall, nil
	case ActionUninstall:
		return ActionUninstall, nil
	case ActionStart:
		return ActionStart, nil
	case ActionStop:
		return ActionStop, nil
	case ActionStatus:
		return ActionStatus, nil
	case ActionRun:
		return ActionRun, nil
	default:
		return "", fmt.Errorf("osservice: unsupported -service action %q (expected install, uninstall, start, stop, status, or run)", raw)
	}
}

// Dispatch executes a -service CLI management action and writes a concise result to out.
func Dispatch(ctx context.Context, cfg Config, action Action, out io.Writer) error {
	if out == nil {
		out = os.Stdout
	}
	switch action {
	case ActionInstall:
		if err := Install(ctx, cfg); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "service %q installed\n", cfg.Name)
		return nil
	case ActionUninstall:
		if err := Uninstall(ctx, cfg); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "service %q uninstalled\n", cfg.Name)
		return nil
	case ActionStart:
		if err := Start(ctx, cfg); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "service %q started\n", cfg.Name)
		return nil
	case ActionStop:
		if err := Stop(ctx, cfg); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "service %q stopped\n", cfg.Name)
		return nil
	case ActionStatus:
		st, err := Status(ctx, cfg)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "service %q status: %s\n", cfg.Name, st)
		return nil
	case ActionRun:
		return errors.New("osservice: ActionRun must be executed via RunConsole or app.Run")
	default:
		return fmt.Errorf("osservice: unknown action %q", action)
	}
}
