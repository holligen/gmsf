package logging

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultMaxSizeMB = 100
	backupTimeFormat = "2006-01-02T15-04-05.000000000"
)

type maintTask struct {
	backupPath string
	now        time.Time
	cfg        RotationConfig
}

// rotatingWriter is a pure-Go, thread-safe io.WriteCloser that writes to a file
// and optionally rotates it based on size, compressing and pruning backups
// asynchronously in a serialized background worker flushed on Close.
type rotatingWriter struct {
	mu       sync.Mutex
	path     string
	cfg      RotationConfig
	maxBytes int64
	now      func() time.Time

	file   *os.File
	size   int64
	closed bool

	maintQueue   []maintTask
	maintRunning bool
	maintDone    chan struct{}
}

func newRotatingWriter(path string, cfg RotationConfig) (*rotatingWriter, error) {
	w := &rotatingWriter{
		path:     path,
		cfg:      cfg,
		maxBytes: computeMaxBytes(cfg),
		now:      func() time.Time { return time.Now().UTC() },
	}
	if err := w.openExistingOrNew(); err != nil {
		return nil, err
	}
	return w, nil
}

func computeMaxBytes(cfg RotationConfig) int64 {
	maxSizeMB := cfg.MaxSizeMB
	if cfg.Enabled && maxSizeMB <= 0 {
		maxSizeMB = defaultMaxSizeMB
	}
	if maxSizeMB <= 0 {
		return 0
	}
	const maxSafeMB = math.MaxInt64 / (1024 * 1024)
	if int64(maxSizeMB) > maxSafeMB {
		return math.MaxInt64
	}
	return int64(maxSizeMB) * 1024 * 1024
}

// UpdateConfig atomically updates rotation thresholds on an open writer without
// closing or reopening the underlying log file descriptor.
func (w *rotatingWriter) UpdateConfig(cfg RotationConfig) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return
	}
	w.cfg = cfg
	w.maxBytes = computeMaxBytes(cfg)
	if cfg.Enabled && (cfg.MaxBackups > 0 || cfg.MaxAgeDays > 0) {
		w.enqueueMaintLocked(maintTask{now: w.now(), cfg: cfg})
	}
}

func (w *rotatingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, os.ErrClosed
	}

	if w.file == nil {
		if err := w.openExistingOrNew(); err != nil {
			return 0, err
		}
	}

	if w.cfg.Enabled && w.maxBytes > 0 && w.size > 0 && w.size+int64(len(p)) > w.maxBytes {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}

	n, err := w.file.Write(p)
	w.size += int64(n)
	return n, err
}

func (w *rotatingWriter) Close() error {
	w.mu.Lock()
	w.closed = true
	err := w.closeLocked()
	done := w.maintDone
	w.mu.Unlock()

	if done != nil {
		<-done
	}
	return err
}

func (w *rotatingWriter) closeLocked() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func (w *rotatingWriter) openExistingOrNew() error {
	dir := filepath.Dir(w.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create log dir %q: %w", dir, err)
		}
	}

	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("open log file %q: %w", w.path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat log file %q: %w", w.path, err)
	}

	w.file = f
	w.size = info.Size()
	return nil
}

func (w *rotatingWriter) rotateLocked() error {
	// Close active file before renaming (required on Windows).
	if err := w.closeLocked(); err != nil {
		return fmt.Errorf("close before rotate: %w", err)
	}

	ts := w.now()
	backupPath := w.uniqueBackupName(ts)
	if err := os.Rename(w.path, backupPath); err != nil && !os.IsNotExist(err) {
		// Re-open the original file so logging does not silently drop on rename error.
		_ = w.openExistingOrNew()
		return fmt.Errorf("rename log file for rotation: %w", err)
	}

	if err := w.openExistingOrNew(); err != nil {
		return err
	}

	if w.cfg.Compress || w.cfg.MaxBackups > 0 || w.cfg.MaxAgeDays > 0 {
		w.enqueueMaintLocked(maintTask{backupPath: backupPath, now: ts, cfg: w.cfg})
	}
	return nil
}

func (w *rotatingWriter) enqueueMaintLocked(task maintTask) {
	w.maintQueue = append(w.maintQueue, task)
	if w.maintRunning {
		return
	}
	w.maintRunning = true
	done := make(chan struct{})
	w.maintDone = done
	path := w.path
	go w.runMaintLoop(path, done)
}

func (w *rotatingWriter) runMaintLoop(path string, done chan struct{}) {
	defer close(done)

	for {
		w.mu.Lock()
		if len(w.maintQueue) == 0 {
			w.maintRunning = false
			w.maintDone = nil
			w.mu.Unlock()
			return
		}
		task := w.maintQueue[0]
		w.maintQueue = w.maintQueue[1:]
		w.mu.Unlock()

		if task.cfg.Compress && task.backupPath != "" {
			_ = compressFile(task.backupPath)
		}
		cleanupBackups(path, task.cfg, task.now)
	}
}

func (w *rotatingWriter) backupName(t time.Time, seq int) string {
	dir := filepath.Dir(w.path)
	base := filepath.Base(w.path)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	if seq <= 0 {
		return filepath.Join(dir, fmt.Sprintf("%s-%s%s", stem, t.Format(backupTimeFormat), ext))
	}
	return filepath.Join(dir, fmt.Sprintf("%s-%s-%d%s", stem, t.Format(backupTimeFormat), seq, ext))
}

func (w *rotatingWriter) uniqueBackupName(t time.Time) string {
	for seq := 0; seq < 10_000; seq++ {
		candidate := w.backupName(t, seq)
		if !pathOrGzExists(candidate) {
			return candidate
		}
	}
	return w.backupName(t, 10_000)
}

func pathOrGzExists(path string) bool {
	if _, err := os.Lstat(path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return true
	}
	if _, err := os.Lstat(path + ".gz"); err == nil || !errors.Is(err, os.ErrNotExist) {
		return true
	}
	return false
}

type backupFile struct {
	path      string
	timestamp time.Time
	seq       int
}

func cleanupBackups(logPath string, cfg RotationConfig, now time.Time) {
	if cfg.MaxBackups == 0 && cfg.MaxAgeDays == 0 {
		return
	}

	backups, err := listBackups(logPath)
	if err != nil || len(backups) == 0 {
		return
	}

	// Sort newest first (tie-breaking equal timestamps by higher collision sequence).
	sort.Slice(backups, func(i, j int) bool {
		if backups[i].timestamp.Equal(backups[j].timestamp) {
			return backups[i].seq > backups[j].seq
		}
		return backups[i].timestamp.After(backups[j].timestamp)
	})

	var toRemove []backupFile
	var kept []backupFile

	if cfg.MaxBackups > 0 && len(backups) > cfg.MaxBackups {
		kept = backups[:cfg.MaxBackups]
		toRemove = append(toRemove, backups[cfg.MaxBackups:]...)
	} else {
		kept = backups
	}

	if cfg.MaxAgeDays > 0 {
		cutoff := now.Add(-time.Duration(cfg.MaxAgeDays) * 24 * time.Hour)
		for _, b := range kept {
			if b.timestamp.Before(cutoff) {
				toRemove = append(toRemove, b)
			}
		}
	}

	for _, b := range toRemove {
		_ = os.Remove(b.path)
	}
}

func listBackups(logPath string) ([]backupFile, error) {
	dir := filepath.Dir(logPath)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	base := filepath.Base(logPath)
	ext := filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	prefix := stem + "-"

	var backups []backupFile
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		tsStr := strings.TrimPrefix(name, prefix)
		switch {
		case strings.HasSuffix(tsStr, ext+".gz"):
			tsStr = strings.TrimSuffix(tsStr, ext+".gz")
		case strings.HasSuffix(tsStr, ext):
			tsStr = strings.TrimSuffix(tsStr, ext)
		default:
			continue
		}
		t, seq, ok := parseBackupTimestamp(tsStr)
		if !ok {
			continue
		}
		backups = append(backups, backupFile{
			path:      filepath.Join(dir, name),
			timestamp: t,
			seq:       seq,
		})
	}
	return backups, nil
}

func parseBackupTimestamp(raw string) (time.Time, int, bool) {
	if t, err := time.Parse(backupTimeFormat, raw); err == nil {
		return t, 0, true
	}
	if len(raw) > len(backupTimeFormat)+1 && raw[len(backupTimeFormat)] == '-' {
		t, err := time.Parse(backupTimeFormat, raw[:len(backupTimeFormat)])
		if err != nil {
			return time.Time{}, 0, false
		}
		seq, err := strconv.Atoi(raw[len(backupTimeFormat)+1:])
		if err != nil || seq <= 0 {
			return time.Time{}, 0, false
		}
		return t, seq, true
	}
	return time.Time{}, 0, false
}

func compressFile(src string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}

	dst := src + ".gz"
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = in.Close()
		return err
	}

	gz := gzip.NewWriter(out)
	if _, err := io.Copy(gz, in); err != nil {
		_ = gz.Close()
		_ = out.Close()
		_ = in.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := gz.Close(); err != nil {
		_ = out.Close()
		_ = in.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Close(); err != nil {
		_ = in.Close()
		return err
	}
	if err := in.Close(); err != nil {
		return err
	}
	return os.Remove(src)
}
