package logging

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *syncBuffer) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf.Reset()
}

func TestDynamicLevelAndFanOut(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "service.log")
	var consoleBuf bytes.Buffer

	cfg := Config{
		Level: "info",
		Console: ConsoleConfig{
			Enabled: true,
			Format:  "text",
		},
		File: FileConfig{
			Enabled: true,
			Path:    logPath,
			Format:  "json",
			Rotation: RotationConfig{
				Enabled: false,
			},
		},
	}

	logger, err := New(cfg, WithConsoleWriter(&consoleBuf))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer func() { _ = logger.Close() }()

	// Debug should be suppressed initially at "info".
	logger.Slog().Debug("suppressed-debug")
	logger.Slog().Info("visible-info", "k", "v")

	if strings.Contains(consoleBuf.String(), "suppressed-debug") {
		t.Fatalf("debug message should not appear at info level: %s", consoleBuf.String())
	}
	if !strings.Contains(consoleBuf.String(), "visible-info") {
		t.Fatalf("expected info message on console: %s", consoleBuf.String())
	}

	// Dynamically raise verbosity to debug.
	if err := logger.SetLevel("debug"); err != nil {
		t.Fatalf("SetLevel(debug) failed: %v", err)
	}
	logger.Slog().Debug("now-visible-debug")

	if !strings.Contains(consoleBuf.String(), "now-visible-debug") {
		t.Fatalf("expected debug message after SetLevel(debug): %s", consoleBuf.String())
	}

	if err := logger.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	fileBytes, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(fileBytes)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSON log lines in file, got %d:\n%s", len(lines), string(fileBytes))
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("expected valid JSON in file output: %v", err)
	}
	if rec["msg"] != "visible-info" || rec["k"] != "v" {
		t.Fatalf("unexpected JSON record: %+v", rec)
	}
}

func TestFullReconfigureAcrossOutputsFormatsSourceRotationAndChildLoggers(t *testing.T) {
	dir := t.TempDir()
	fileA := filepath.Join(dir, "a.log")
	fileB := filepath.Join(dir, "b.log")
	var console syncBuffer

	cfg := DefaultConfig() // info, text console enabled, file disabled, add_source false
	logger, err := New(cfg, WithConsoleWriter(&console))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = logger.Close() }()

	// Derive a child logger with attributes and a group BEFORE any Reconfigure call.
	child := logger.Slog().With("component", "orders").WithGroup("req")
	if !HandlesContextAttrs(logger.Slog()) || !HandlesContextAttrs(child) {
		t.Fatal("expected HandlesContextAttrs to be true on both root and child loggers")
	}

	// 1. Switch console to JSON, enable add_source, level=debug, and turn ON fileA (JSON).
	cfgV2 := Config{
		Level:     "debug",
		AddSource: true,
		Console: ConsoleConfig{
			Enabled: true,
			Format:  "json",
		},
		File: FileConfig{
			Enabled: true,
			Path:    fileA,
			Format:  "json",
			Rotation: RotationConfig{
				Enabled:    true,
				MaxSizeMB:  5,
				MaxBackups: 3,
			},
		},
	}
	if err := logger.Reconfigure(cfgV2); err != nil {
		t.Fatalf("Reconfigure v2: %v", err)
	}
	if got := logger.Config(); got != cfgV2 {
		t.Fatalf("Config() = %+v, want %+v", got, cfgV2)
	}

	ctx := WithAttrs(context.Background(), slog.String("trace_id", "tr-99"))
	child.DebugContext(ctx, "order created", "id", "ord-1")

	var consoleRec map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(console.String())), &consoleRec); err != nil {
		t.Fatalf("expected JSON console record after Reconfigure: %v (%s)", err, console.String())
	}
	if consoleRec["component"] != "orders" {
		t.Fatalf("missing child component attr after Reconfigure: %+v", consoleRec)
	}
	if consoleRec["source"] == nil {
		t.Fatalf("expected source attribute when AddSource=true: %+v", consoleRec)
	}
	reqGroup, _ := consoleRec["req"].(map[string]any)
	if reqGroup["id"] != "ord-1" || reqGroup["trace_id"] != "tr-99" {
		t.Fatalf("expected grouped attrs req.id=ord-1 and req.trace_id=tr-99, got %+v", consoleRec)
	}

	// 2. Reconfigure same fileA path with updated format/rotation and AddSource=false (reuses open fileWriter).
	console.Reset()
	cfgV3 := cfgV2
	cfgV3.AddSource = false
	cfgV3.Console.Enabled = false
	cfgV3.File.Rotation.MaxBackups = 1
	cfgV3.File.Rotation.Compress = true
	if err := logger.Reconfigure(cfgV3); err != nil {
		t.Fatalf("Reconfigure v3 (same file path): %v", err)
	}
	child.Info("second-line-in-fileA", "id", "ord-2")
	if console.String() != "" {
		t.Fatalf("expected no console output when Console.Enabled=false, got %q", console.String())
	}

	// 3. Switch file path to fileB; fileA must retain its 2 records and stop receiving new writes.
	cfgV4 := cfgV3
	cfgV4.File.Path = fileB
	if err := logger.Reconfigure(cfgV4); err != nil {
		t.Fatalf("Reconfigure v4 (new file path): %v", err)
	}
	child.Info("first-line-in-fileB", "id", "ord-3")

	// 4. Invalid Reconfigure (bad format & bad file path) must fail and preserve fileB logging.
	badCfg := cfgV4
	badCfg.File.Format = "xml"
	if err := logger.Reconfigure(badCfg); err == nil {
		t.Fatal("expected error for unsupported format xml")
	}
	// Create a directory where a file path is expected so openFile fails on OS open.
	dirAsFile := filepath.Join(dir, "is-a-directory")
	if err := os.MkdirAll(dirAsFile, 0o750); err != nil {
		t.Fatal(err)
	}
	badPathCfg := cfgV4
	badPathCfg.File.Path = dirAsFile
	if err := logger.Reconfigure(badPathCfg); err == nil {
		t.Fatal("expected error when file.path points to an existing directory")
	}
	child.Info("second-line-in-fileB", "id", "ord-4")

	// 5. Disable both outputs (discard mode), then close.
	cfgV5 := cfgV4
	cfgV5.Console.Enabled = false
	cfgV5.File.Enabled = false
	if err := logger.Reconfigure(cfgV5); err != nil {
		t.Fatalf("Reconfigure v5 (discard): %v", err)
	}
	child.Info("discarded-line")

	dataA, err := os.ReadFile(fileA)
	if err != nil {
		t.Fatalf("read fileA: %v", err)
	}
	linesA := strings.Split(strings.TrimSpace(string(dataA)), "\n")
	if len(linesA) != 2 {
		t.Fatalf("expected 2 lines in fileA, got %d:\n%s", len(linesA), string(dataA))
	}

	dataB, err := os.ReadFile(fileB)
	if err != nil {
		t.Fatalf("read fileB: %v", err)
	}
	linesB := strings.Split(strings.TrimSpace(string(dataB)), "\n")
	if len(linesB) != 2 {
		t.Fatalf("expected 2 lines in fileB, got %d:\n%s", len(linesB), string(dataB))
	}
}

func TestConcurrentLoggingAndReconfigureRaceFree(t *testing.T) {
	dir := t.TempDir()
	var console syncBuffer

	logger, err := New(DefaultConfig(), WithConsoleWriter(&console))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = logger.Close() }()

	child := logger.Slog().With("worker", 1)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sub := child.With("goroutine", id)
			for {
				select {
				case <-stop:
					return
				default:
					sub.Info("concurrent log", "iter", id)
					sub.Debug("concurrent debug")
				}
			}
		}(i)
	}

	formats := []string{"text", "json"}
	levels := []string{"info", "debug", "warn"}
	for i := 0; i < 20; i++ {
		cfg := Config{
			Level:     levels[i%len(levels)],
			AddSource: i%2 == 0,
			Console: ConsoleConfig{
				Enabled: true,
				Format:  formats[i%len(formats)],
			},
			File: FileConfig{
				Enabled: i%3 != 0,
				Path:    filepath.Join(dir, "live.log"),
				Format:  "json",
				Rotation: RotationConfig{
					Enabled:    true,
					MaxSizeMB:  10,
					MaxBackups: 2,
				},
			},
		}
		if err := logger.Reconfigure(cfg); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("concurrent Reconfigure %d: %v", i, err)
		}
	}

	close(stop)
	wg.Wait()
}

func TestContextHelpers(t *testing.T) {
	var buf bytes.Buffer
	cfg := DefaultConfig()
	cfg.Console.Format = "json"

	logger, err := New(cfg, WithConsoleWriter(&buf))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = logger.Close() }()

	ctx := WithLogger(context.Background(), logger.Slog())
	ctx = WithAttrs(ctx, slog.String("request_id", "req-123"))

	FromContext(ctx).InfoContext(ctx, "handled request")

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("unmarshal log line: %v", err)
	}
	if rec["request_id"] != "req-123" {
		t.Fatalf("expected request_id=req-123 in record, got %+v", rec)
	}
}

func TestRotatingWriterEnabledCompressAndMaxBackups(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "app.log")

	w, err := newRotatingWriter(logPath, RotationConfig{
		Enabled:    true,
		MaxSizeMB:  1,
		MaxBackups: 2,
		Compress:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Override byte threshold and deterministic clock for fast unit testing.
	w.maxBytes = 50
	baseTime := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	step := 0
	w.now = func() time.Time {
		step++
		return baseTime.Add(time.Duration(step) * time.Second)
	}

	payload := strings.Repeat("a", 35) + "\n"
	for i := 0; i < 6; i++ {
		if _, err := w.Write([]byte(payload)); err != nil {
			t.Fatalf("write %d failed: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}

	var gzFiles []string
	var activeFound bool
	for _, e := range entries {
		name := e.Name()
		if name == "app.log" {
			activeFound = true
		} else if strings.HasSuffix(name, ".gz") {
			gzFiles = append(gzFiles, filepath.Join(dir, name))
		}
	}
	if !activeFound {
		t.Fatal("expected active app.log to exist")
	}
	if len(gzFiles) != 2 {
		t.Fatalf("expected MaxBackups=2 compressed backups, got %d (%v)", len(gzFiles), gzFiles)
	}

	// Verify one compressed backup decompresses to expected payload.
	f, err := os.Open(gzFiles[0])
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gz.Close() }()
	data, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != payload {
		t.Fatalf("unexpected decompressed backup content: %q", string(data))
	}
}

func TestRotatingWriterDisabledAppendsSingleFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "single.log")

	w, err := newRotatingWriter(logPath, RotationConfig{
		Enabled:   false,
		MaxSizeMB: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	w.maxBytes = 20 // Must be ignored when Rotation.Enabled is false.

	for i := 0; i < 10; i++ {
		if _, err := w.Write([]byte("line-entry-1234567890\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "single.log" {
		t.Fatalf("expected only single.log when rotation is disabled, got %d entries", len(entries))
	}
}

func TestConfigValidation(t *testing.T) {
	bad := Config{
		Level: "not-a-level",
	}
	if _, err := New(bad); err == nil {
		t.Fatal("expected error for invalid level")
	}

	noPath := Config{
		Level: "info",
		File:  FileConfig{Enabled: true, Path: ""},
	}
	if _, err := New(noPath); err == nil {
		t.Fatal("expected error for enabled file logging with empty path")
	}
}

func TestRotatingWriterRestrictedPermissionsAndGzStemCleanup(t *testing.T) {
	dir := t.TempDir()
	// Edge case: active log filename itself ends in .gz with compression disabled.
	logPath := filepath.Join(dir, "audit.gz")

	w, err := newRotatingWriter(logPath, RotationConfig{
		Enabled:    true,
		MaxSizeMB:  1,
		MaxBackups: 1,
		Compress:   false,
	})
	if err != nil {
		t.Fatal(err)
	}
	w.maxBytes = 30
	baseTime := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	step := 0
	w.now = func() time.Time {
		step++
		return baseTime.Add(time.Duration(step) * time.Second)
	}

	for i := 0; i < 4; i++ {
		if _, err := w.Write([]byte("01234567890123456789\n")); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if runtime.GOOS != "windows" {
		fi, err := os.Stat(logPath)
		if err != nil {
			t.Fatal(err)
		}
		if perm := fi.Mode().Perm(); perm != 0o600 {
			t.Fatalf("log file perm = %04o, want 0600", perm)
		}
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Expect active "audit.gz" + at most MaxBackups=1 rotated backup.
	if len(entries) != 2 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected 2 files (active + 1 backup), got %d: %v", len(entries), names)
	}
}

func TestRotatingWriterSameTimestampCollisionAndOverflowClamp(t *testing.T) {
	t.Parallel()

	if got := computeMaxBytes(RotationConfig{Enabled: true, MaxSizeMB: 1 << 50}); got <= 0 {
		t.Fatalf("expected positive clamped maxBytes on huge MaxSizeMB, got %d", got)
	}

	dir := t.TempDir()
	logPath := filepath.Join(dir, "collision.log")
	w, err := newRotatingWriter(logPath, RotationConfig{
		Enabled:    true,
		MaxSizeMB:  1,
		MaxBackups: 2,
		Compress:   false,
	})
	if err != nil {
		t.Fatal(err)
	}
	w.maxBytes = 20
	frozen := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	w.now = func() time.Time { return frozen }

	// Four writes > 20 bytes force 3 rotations at the exact same timestamp;
	// sequence suffixes must prevent overwriting and MaxBackups=2 must prune oldest.
	for i := 0; i < 4; i++ {
		if _, err := w.Write([]byte("line-payload-0123456789\n")); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Active collision.log + MaxBackups=2 unique backups = 3 files.
	if len(entries) != 3 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected 3 files (active + 2 collision-sequenced backups), got %d: %v", len(entries), names)
	}
}

func TestSharedRequestIDValidationAndDeduplication(t *testing.T) {
	t.Parallel()

	ctx := WithRequestID(context.Background(), "bad\nid")
	if got := RequestIDFromContext(ctx); got != "" {
		t.Fatalf("expected invalid request ID to be rejected, got %q", got)
	}

	ctx = WithRequestID(ctx, "req-first")
	ctx = WithRequestID(ctx, "req-second")
	if got := RequestIDFromContext(ctx); got != "req-second" {
		t.Fatalf("RequestIDFromContext = %q, want req-second", got)
	}
	attrs := AttrsFromContext(ctx)
	count := 0
	for _, a := range attrs {
		if a.Key == "request_id" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected deduplicated request_id attr count=1, got %d (%v)", count, attrs)
	}
}
