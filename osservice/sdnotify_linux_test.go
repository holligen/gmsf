//go:build linux

package osservice

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func TestSystemdNotifyAndWatchdog(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "notify.sock")
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: sockPath, Net: "unixgram"})
	if err != nil {
		t.Fatalf("listen unixgram: %v", err)
	}
	defer func() { _ = conn.Close() }()

	received := make(chan string, 16)
	go func() {
		buf := make([]byte, 256)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			received <- string(buf[:n])
		}
	}()

	t.Setenv("NOTIFY_SOCKET", sockPath)

	err = Run(context.Background(), Config{
		Name:             "test-sdnotify",
		WatchdogInterval: 20 * time.Millisecond,
	}, func(runCtx context.Context, notify Notifier) error {
		notify.Ready()
		time.Sleep(65 * time.Millisecond)
		notify.Stopping()
		return nil
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	var gotReady, gotWatchdog, gotStopping bool
	timeout := time.After(1 * time.Second)
	for !(gotReady && gotWatchdog && gotStopping) {
		select {
		case msg := <-received:
			switch msg {
			case sdNotifyReady:
				gotReady = true
			case sdNotifyWatchdog:
				gotWatchdog = true
			case sdNotifyStopping:
				gotStopping = true
			}
		case <-timeout:
			t.Fatalf("missing expected sd_notify messages: ready=%v watchdog=%v stopping=%v", gotReady, gotWatchdog, gotStopping)
		}
	}
}

func TestSystemdWatchdogPIDGuardAndOverflow(t *testing.T) {
	t.Setenv("NOTIFY_SOCKET", "/tmp/nonexistent-test.sock")
	t.Setenv("WATCHDOG_USEC", "1000000")
	t.Setenv("WATCHDOG_PID", "999999999") // mismatch with current os.Getpid()

	n := newSystemdNotifier(0)
	if n.watchdogInterval != 0 {
		t.Fatalf("expected watchdogInterval=0 when WATCHDOG_PID mismatches, got %v", n.watchdogInterval)
	}

	t.Setenv("WATCHDOG_PID", "")
	t.Setenv("WATCHDOG_USEC", "9223372036854775807") // math.MaxInt64 usec (~292,000 years)
	nOverflow := newSystemdNotifier(0)
	if nOverflow.watchdogInterval <= 0 {
		t.Fatalf("expected positive clamped watchdogInterval on huge WATCHDOG_USEC, got %v", nOverflow.watchdogInterval)
	}
}
