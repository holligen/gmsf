//go:build windows

package osservice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/windows/svc"
	"golang.org/x/sys/windows/svc/mgr"
)

// IsInteractive reports whether the process is running in an interactive console
// session rather than under the Windows Service Control Manager (SCM).
func IsInteractive() bool {
	inService, err := svc.IsWindowsService()
	if err != nil {
		return true
	}
	return !inService
}

// Run executes fn interactively with SIGINT/SIGTERM handling, or under Windows SCM
// when started by the Service Control Manager.
func Run(ctx context.Context, cfg Config, fn func(runCtx context.Context, notify Notifier) error) error {
	if IsInteractive() {
		sigCtx, stop := notifySignalContext(ctx)
		defer stop()
		return fn(sigCtx, noopNotifier{})
	}

	// Windows SCM starts services in C:\Windows\System32; switch to the configured
	// WorkingDirectory (defaulting to the binary's directory) to match systemd/launchd.
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}
	if norm.WorkingDirectory != "" {
		if err := os.Chdir(norm.WorkingDirectory); err != nil {
			return fmt.Errorf("osservice: chdir %q: %w", norm.WorkingDirectory, err)
		}
	}

	h := &scmHandler{
		parentCtx:  ctx,
		fn:         fn,
		waitHintMs: resolveWaitHintMs(cfg.WaitHint),
	}
	if err := svc.Run(norm.Name, h); err != nil {
		return fmt.Errorf("osservice: windows svc.Run: %w", err)
	}
	return h.runErr
}

const scmPendingWaitHintMs = 30000

func resolveWaitHintMs(d time.Duration) uint32 {
	if d <= 0 {
		return scmPendingWaitHintMs
	}
	ms := d.Milliseconds()
	if ms < 1000 {
		return 1000
	}
	if ms > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(ms)
}

type scmNotifier struct {
	mu         sync.Mutex
	changes    chan<- svc.Status
	state      svc.Status
	checkPoint uint32
	waitHintMs uint32
}

func (n *scmNotifier) set(st svc.Status) {
	n.mu.Lock()
	if st.State == svc.StartPending || st.State == svc.StopPending {
		n.checkPoint++
		st.CheckPoint = n.checkPoint
		if st.WaitHint == 0 {
			if n.waitHintMs > 0 {
				st.WaitHint = n.waitHintMs
			} else {
				st.WaitHint = scmPendingWaitHintMs
			}
		}
	} else {
		n.checkPoint = 0
	}
	n.state = st
	n.changes <- st
	n.mu.Unlock()
}

func (n *scmNotifier) interrogate() {
	n.mu.Lock()
	n.changes <- n.state
	n.mu.Unlock()
}

func (n *scmNotifier) Ready() {
	n.set(svc.Status{
		State:   svc.Running,
		Accepts: svc.AcceptStop | svc.AcceptShutdown,
	})
}

func (n *scmNotifier) Stopping() {
	n.set(svc.Status{State: svc.StopPending})
}

type scmHandler struct {
	parentCtx  context.Context
	fn         func(runCtx context.Context, notify Notifier) error
	runErr     error
	waitHintMs uint32
}

func (h *scmHandler) Execute(args []string, r <-chan svc.ChangeRequest, changes chan<- svc.Status) (bool, uint32) {
	notifier := &scmNotifier{
		changes:    changes,
		state:      svc.Status{State: svc.StartPending},
		waitHintMs: h.waitHintMs,
	}
	notifier.set(svc.Status{State: svc.StartPending})

	runCtx, cancel := context.WithCancel(h.parentCtx)
	defer cancel()

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- h.fn(runCtx, notifier)
	}()

	var stopping bool
	for {
		select {
		case err := <-doneCh:
			h.runErr = err
			if err != nil {
				return true, 1
			}
			return false, 0

		case c := <-r:
			switch c.Cmd {
			case svc.Interrogate:
				notifier.interrogate()
			case svc.Stop, svc.Shutdown:
				if !stopping {
					stopping = true
					notifier.Stopping()
					cancel()
				}
			}
		}
	}
}

// Install registers the executable with the Windows Service Control Manager.
func Install(ctx context.Context, cfg Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("osservice: connect SCM: %w", err)
	}
	defer func() { _ = m.Disconnect() }()

	if s, err := m.OpenService(norm.Name); err == nil {
		_ = s.Close()
		return fmt.Errorf("osservice: service %q already exists", norm.Name)
	}

	s, err := m.CreateService(norm.Name, norm.Executable, mgr.Config{
		DisplayName: norm.DisplayName,
		Description: norm.Description,
		StartType:   mgr.StartAutomatic,
	}, norm.Arguments...)
	if err != nil {
		return fmt.Errorf("osservice: create service %q: %w", norm.Name, err)
	}
	return s.Close()
}

// Uninstall deletes the service from the Windows Service Control Manager.
func Uninstall(ctx context.Context, cfg Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("osservice: connect SCM: %w", err)
	}
	defer func() { _ = m.Disconnect() }()

	s, err := m.OpenService(norm.Name)
	if err != nil {
		return fmt.Errorf("osservice: open service %q: %w", norm.Name, err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Delete(); err != nil {
		return fmt.Errorf("osservice: delete service %q: %w", norm.Name, err)
	}
	return nil
}

// Start starts the registered Windows service.
func Start(ctx context.Context, cfg Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("osservice: connect SCM: %w", err)
	}
	defer func() { _ = m.Disconnect() }()

	s, err := m.OpenService(norm.Name)
	if err != nil {
		return fmt.Errorf("osservice: open service %q: %w", norm.Name, err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Start(); err != nil {
		return fmt.Errorf("osservice: start service %q: %w", norm.Name, err)
	}
	return nil
}

// Stop sends a stop control request to the registered Windows service and waits for it to stop.
func Stop(ctx context.Context, cfg Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	norm, err := cfg.Normalized()
	if err != nil {
		return err
	}

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("osservice: connect SCM: %w", err)
	}
	defer func() { _ = m.Disconnect() }()

	s, err := m.OpenService(norm.Name)
	if err != nil {
		return fmt.Errorf("osservice: open service %q: %w", norm.Name, err)
	}
	defer func() { _ = s.Close() }()

	status, err := s.Control(svc.Stop)
	if err != nil {
		return fmt.Errorf("osservice: stop service %q: %w", norm.Name, err)
	}

	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(60 * time.Second)
	}
	for status.State != svc.Stopped {
		if time.Now().After(deadline) {
			return fmt.Errorf("osservice: timed out waiting for service %q to stop", norm.Name)
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		status, err = s.Query()
		if err != nil {
			return fmt.Errorf("osservice: query service %q: %w", norm.Name, err)
		}
	}
	return nil
}

// Status queries the Windows Service Control Manager for the current service state.
func Status(ctx context.Context, cfg Config) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	norm, err := cfg.Normalized()
	if err != nil {
		return "", err
	}

	m, err := mgr.Connect()
	if err != nil {
		return "", fmt.Errorf("osservice: connect SCM: %w", err)
	}
	defer func() { _ = m.Disconnect() }()

	s, err := m.OpenService(norm.Name)
	if err != nil {
		if errors.Is(err, syscall.Errno(1060)) { // ERROR_SERVICE_DOES_NOT_EXIST
			return "not-installed", nil
		}
		return "", fmt.Errorf("osservice: open service %q: %w", norm.Name, err)
	}
	defer func() { _ = s.Close() }()

	st, err := s.Query()
	if err != nil {
		return "", fmt.Errorf("osservice: query service %q: %w", norm.Name, err)
	}
	switch st.State {
	case svc.Running:
		return "running", nil
	case svc.Stopped:
		return "stopped", nil
	case svc.StartPending:
		return "starting", nil
	case svc.StopPending:
		return "stopping", nil
	default:
		return "unknown", nil
	}
}
