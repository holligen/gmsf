//go:build linux

package osservice

import (
	"context"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	sdNotifyReady    = "READY=1"
	sdNotifyStopping = "STOPPING=1"
	sdNotifyWatchdog = "WATCHDOG=1"
)

// sdNotify sends a state payload to the systemd notify Unixgram socket.
// It is a pure-Go implementation with zero CGO dependencies.
func sdNotify(socketPath, state string) error {
	if socketPath == "" || state == "" {
		return nil
	}
	// Abstract sockets in systemd start with '@' and map to NUL-prefixed Unix names.
	if strings.HasPrefix(socketPath, "@") {
		socketPath = "\x00" + socketPath[1:]
	}
	conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: socketPath, Net: "unixgram"})
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	_, err = conn.Write([]byte(state))
	return err
}

type systemdNotifier struct {
	socketPath       string
	watchdogInterval time.Duration

	mu           sync.Mutex
	watchdogStop context.CancelFunc
	watchdogDone chan struct{}
}

func newSystemdNotifier(overrideWatchdog time.Duration) *systemdNotifier {
	sock := os.Getenv("NOTIFY_SOCKET")
	interval := overrideWatchdog
	if interval <= 0 && watchdogTargetsCurrentPID() {
		if raw := os.Getenv("WATCHDOG_USEC"); raw != "" {
			if usec, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil && usec > 0 {
				const maxWatchdogUsec = math.MaxInt64 / int64(time.Microsecond)
				if usec > maxWatchdogUsec {
					usec = maxWatchdogUsec
				}
				// Systemd recommends pinging at half the configured WatchdogSec.
				interval = (time.Duration(usec) * time.Microsecond) / 2
			}
		}
	}
	return &systemdNotifier{
		socketPath:       sock,
		watchdogInterval: interval,
	}
}

func watchdogTargetsCurrentPID() bool {
	rawPID := strings.TrimSpace(os.Getenv("WATCHDOG_PID"))
	if rawPID == "" {
		return true
	}
	pid, err := strconv.Atoi(rawPID)
	return err == nil && pid == os.Getpid()
}

func (n *systemdNotifier) Ready() {
	if n.socketPath == "" {
		return
	}
	_ = sdNotify(n.socketPath, sdNotifyReady)

	if n.watchdogInterval > 0 {
		n.mu.Lock()
		if n.watchdogStop == nil {
			wdCtx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			n.watchdogStop = cancel
			n.watchdogDone = done
			interval := n.watchdogInterval
			sock := n.socketPath
			go func() {
				defer close(done)
				ticker := time.NewTicker(interval)
				defer ticker.Stop()
				for {
					select {
					case <-wdCtx.Done():
						return
					case <-ticker.C:
						_ = sdNotify(sock, sdNotifyWatchdog)
					}
				}
			}()
		}
		n.mu.Unlock()
	}
}

func (n *systemdNotifier) Stopping() {
	n.stopWatchdog()
	if n.socketPath == "" {
		return
	}
	_ = sdNotify(n.socketPath, sdNotifyStopping)
}

func (n *systemdNotifier) stopWatchdog() {
	n.mu.Lock()
	cancel := n.watchdogStop
	done := n.watchdogDone
	n.watchdogStop = nil
	n.watchdogDone = nil
	n.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}
