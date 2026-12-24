package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
)

// Name returns the component name for lifecycle integration.
func (m *Manager[T]) Name() string {
	return "config"
}

// Start launches the configuration hot-reload watcher if WithWatch was enabled.
// If watching is disabled, Start is a no-op and returns nil.
func (m *Manager[T]) Start(ctx context.Context) error {
	if !m.opts.watch {
		return nil
	}
	if m.opts.filePath == "" {
		return ErrNotWatching
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	m.watchMu.Lock()
	defer m.watchMu.Unlock()
	if m.watchStop != nil {
		return nil
	}

	absPath, err := filepath.Abs(m.opts.filePath)
	if err != nil {
		return fmt.Errorf("config: resolve path %q: %w", m.opts.filePath, err)
	}
	watchDir := filepath.Dir(absPath)

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("config: create watcher: %w", err)
	}
	if err := watcher.Add(watchDir); err != nil {
		_ = watcher.Close()
		return fmt.Errorf("config: watch directory %q: %w", watchDir, err)
	}

	watchCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	m.watchStop = cancel
	m.watchDone = done

	go m.watchLoop(watchCtx, watcher, absPath, done)
	return nil
}

// Stop terminates the background watcher goroutine and waits for clean exit
// or ctx expiration. Safe to call multiple times or when watching is disabled.
func (m *Manager[T]) Stop(ctx context.Context) error {
	m.watchMu.Lock()
	cancel := m.watchStop
	done := m.watchDone
	m.watchStop = nil
	m.watchDone = nil
	m.watchMu.Unlock()

	if cancel == nil || done == nil {
		return nil
	}
	cancel()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager[T]) watchLoop(ctx context.Context, watcher *fsnotify.Watcher, absPath string, done chan struct{}) {
	defer close(done)
	defer func() { _ = watcher.Close() }()

	baseName := filepath.Base(absPath)
	isRelevantEvent := func(evName string) bool {
		evBase := filepath.Base(evName)
		if evBase == baseName {
			return true
		}
		fi, err := os.Lstat(absPath)
		if err != nil || (fi.Mode()&os.ModeSymlink == 0) {
			return false
		}
		// Kubernetes ConfigMap/Secret swaps rename "..data"; direct symlinks may update their target.
		if strings.HasPrefix(evBase, "..") {
			return true
		}
		target, err := os.Readlink(absPath)
		if err != nil || target == "" {
			return false
		}
		cleanTarget := filepath.Clean(target)
		return evBase == filepath.Base(cleanTarget) ||
			strings.HasPrefix(cleanTarget, evBase+string(filepath.Separator))
	}

	var debounceTimer *time.Timer
	var debounceCh <-chan time.Time
	resetDebounce := func() {
		if debounceTimer == nil {
			debounceTimer = time.NewTimer(m.opts.debounce)
			debounceCh = debounceTimer.C
			return
		}
		if !debounceTimer.Stop() {
			select {
			case <-debounceTimer.C:
			default:
			}
		}
		debounceTimer.Reset(m.opts.debounce)
	}
	defer func() {
		if debounceTimer != nil {
			debounceTimer.Stop()
		}
	}()

	var pollTicker *time.Ticker
	var pollCh <-chan time.Time
	if m.opts.pollInterval > 0 {
		pollTicker = time.NewTicker(m.opts.pollInterval)
		pollCh = pollTicker.C
		defer pollTicker.Stop()
	}

	triggerReload := func() {
		defer func() {
			if rec := recover(); rec != nil {
				m.logError("config OnChange callback panicked during hot-reload", fmt.Errorf("panic: %v", rec))
			}
		}()
		changed, err := m.reload(true)
		if err != nil {
			m.logError("config reload failed; keeping last-known-good configuration", err)
			return
		}
		if changed {
			m.logInfo("config reloaded")
		}
	}

	for {
		select {
		case <-ctx.Done():
			return

		case event, ok := <-watcher.Events:
			if !ok {
				return
			}
			// Match direct writes, atomic renames into absPath, or symlink target swaps (e.g. Kubernetes ConfigMap ..data).
			if isRelevantEvent(event.Name) {
				if event.Has(fsnotify.Write) || event.Has(fsnotify.Create) || event.Has(fsnotify.Rename) {
					resetDebounce()
				}
			}

		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			m.logError("config watcher error", err)

		case <-debounceCh:
			debounceCh = nil
			debounceTimer = nil
			triggerReload()

		case <-pollCh:
			triggerReload()
		}
	}
}
