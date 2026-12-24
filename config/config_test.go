package config

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sampleLog struct {
	Level   string `yaml:"level" json:"level" env:"LEVEL"`
	Enabled bool   `yaml:"enabled" json:"enabled" env:"ENABLED"`
}

type sampleConfig struct {
	Name    string        `yaml:"name" json:"name" env:"NAME"`
	Port    int           `yaml:"port" json:"port" env:"PORT"`
	Timeout time.Duration `yaml:"timeout" json:"timeout" env:"TIMEOUT"`
	Tags    []string      `yaml:"tags" json:"tags" env:"TAGS"`
	Log     sampleLog     `yaml:"log" json:"log" env:"LOG"`
}

func (c sampleConfig) Validate() error {
	if c.Port < 1 || c.Port > 65535 {
		return errors.New("port must be between 1 and 65535")
	}
	if c.Name == "" {
		return errors.New("name must not be empty")
	}
	return nil
}

func TestLoadPrecedenceYAMLAndEnv(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlContent := `
name: from-yaml
port: 8080
timeout: 5s
tags:
  - alpha
  - beta
log:
  level: warn
  enabled: true
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o644); err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"SVC_PORT":      "9090",
		"SVC_TIMEOUT":   "12s",
		"SVC_TAGS":      "one, two , three",
		"SVC_LOG_LEVEL": "debug",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	defaults := sampleConfig{
		Name:    "from-default",
		Port:    3000,
		Timeout: 1 * time.Second,
		Log:     sampleLog{Level: "info", Enabled: false},
	}

	mgr, err := Load(
		context.Background(),
		defaults,
		WithFile(cfgPath),
		WithEnvPrefix("SVC"),
		WithLookupEnv(lookup),
	)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	got := mgr.Get()
	if got.Name != "from-yaml" {
		t.Errorf("Name = %q, want %q", got.Name, "from-yaml")
	}
	if got.Port != 9090 {
		t.Errorf("Port = %d, want 9090", got.Port)
	}
	if got.Timeout != 12*time.Second {
		t.Errorf("Timeout = %v, want 12s", got.Timeout)
	}
	if len(got.Tags) != 3 || got.Tags[0] != "one" || got.Tags[1] != "two" || got.Tags[2] != "three" {
		t.Errorf("Tags = %v, want [one two three]", got.Tags)
	}
	if got.Log.Level != "debug" {
		t.Errorf("Log.Level = %q, want debug", got.Log.Level)
	}
	if !got.Log.Enabled {
		t.Errorf("Log.Enabled = false, want true")
	}
}

func TestLoadJSON(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	jsonContent := `{"name":"json-svc","port":7070,"log":{"level":"error","enabled":true}}`
	if err := os.WriteFile(cfgPath, []byte(jsonContent), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := Load(
		context.Background(),
		sampleConfig{},
		WithFile(cfgPath),
		WithDisableEnv(),
	)
	if err != nil {
		t.Fatalf("Load JSON failed: %v", err)
	}

	got := mgr.Get()
	if got.Name != "json-svc" || got.Port != 7070 || got.Log.Level != "error" {
		t.Fatalf("unexpected JSON config: %+v", got)
	}
}

func TestLoadValidationFailsFast(t *testing.T) {
	_, err := Load(
		context.Background(),
		sampleConfig{Name: "bad-port", Port: 0},
		WithDisableEnv(),
	)
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}
}

func TestHotReloadAtomicRenameAndInvalidFallback(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("name: v1\nport: 8080\nlog:\n  level: info\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := Load(
		context.Background(),
		sampleConfig{},
		WithFile(cfgPath),
		WithWatch(),
		WithDebounce(30*time.Millisecond),
		WithDisableEnv(),
	)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	type changeEvent struct {
		prev sampleConfig
		next sampleConfig
	}
	changes := make(chan changeEvent, 4)
	unsub := mgr.OnChange(func(prev, next sampleConfig) {
		changes <- changeEvent{prev: prev, next: next}
	})
	defer unsub()

	if err := mgr.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := mgr.Stop(stopCtx); err != nil {
			t.Errorf("Stop failed: %v", err)
		}
	}()

	// Atomic rename swap (simulating editor save / k8s ConfigMap).
	tmpFile := filepath.Join(dir, "config.yaml.tmp")
	if err := os.WriteFile(tmpFile, []byte("name: v2\nport: 8081\nlog:\n  level: debug\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpFile, cfgPath); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-changes:
		if ev.prev.Name != "v1" || ev.next.Name != "v2" || ev.next.Port != 8081 || ev.next.Log.Level != "debug" {
			t.Fatalf("unexpected change event: prev=%+v next=%+v", ev.prev, ev.next)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for atomic rename hot-reload")
	}

	// Write invalid config (port 0 fails Validate); must retain v2.
	if err := os.WriteFile(cfgPath, []byte("name: v3-bad\nport: 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)

	select {
	case ev := <-changes:
		t.Fatalf("unexpected OnChange for invalid config: %+v", ev)
	default:
	}
	if got := mgr.Get(); got.Name != "v2" || got.Port != 8081 {
		t.Fatalf("expected last-known-good v2 to be preserved, got %+v", got)
	}

	// Recover with a valid v3 update.
	if err := os.WriteFile(cfgPath, []byte("name: v3-good\nport: 8082\nlog:\n  level: warn\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-changes:
		if ev.prev.Name != "v2" || ev.next.Name != "v3-good" || ev.next.Port != 8082 {
			t.Fatalf("unexpected recovery event: prev=%+v next=%+v", ev.prev, ev.next)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recovery hot-reload")
	}
}

func TestConcurrentGetAndReloadRaceFree(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("name: race\nport: 8080\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr, err := Load(
		context.Background(),
		sampleConfig{},
		WithFile(cfgPath),
		WithDisableEnv(),
	)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				cfg := mgr.Get()
				if cfg.Port != 8080 {
					t.Errorf("unexpected port %d", cfg.Port)
					return
				}
			}
		}()
	}

	for i := 0; i < 20; i++ {
		if err := mgr.Reload(context.Background()); err != nil {
			t.Fatalf("Reload failed: %v", err)
		}
	}
	wg.Wait()
}

type nestedInner struct {
	Host string `yaml:"host" env:"HOST"`
}

type nestedOuter struct {
	Inner *nestedInner `yaml:"inner" env:"INNER"`
}

type deepSampleConfig struct {
	Valid  bool              `yaml:"valid" env:"VALID"`
	Outer  *nestedOuter      `yaml:"outer" env:"OUTER"`
	Labels map[string]string `yaml:"labels"`
}

func (c deepSampleConfig) Validate() error {
	if !c.Valid {
		return errors.New("config marked invalid")
	}
	return nil
}

func TestDeepCloneIsolationFailedReloadAndReentrantOnChange(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "deep.yaml")
	if err := os.WriteFile(cfgPath, []byte("valid: true\nouter:\n  inner:\n    host: v1.local\nlabels:\n  env: prod\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	defaults := deepSampleConfig{
		Valid:  true,
		Outer:  &nestedOuter{Inner: &nestedInner{Host: "default.local"}},
		Labels: map[string]string{"env": "default", "keep": "yes"},
	}

	mgr, err := Load(
		context.Background(),
		defaults,
		WithFile(cfgPath),
		WithDisableEnv(),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	// Verify defaults were not mutated during initial Load.
	if defaults.Outer.Inner.Host != "default.local" || defaults.Labels["env"] != "default" {
		t.Fatalf("defaults value was mutated: %+v", defaults)
	}

	// Concurrent readers reading pointer and map fields while an invalid Reload is rejected.
	var wg sync.WaitGroup
	stopReaders := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					snap := mgr.Get()
					if snap.Outer == nil || snap.Outer.Inner == nil || snap.Outer.Inner.Host == "corrupted.local" {
						t.Errorf("live snapshot corrupted during invalid reload: %+v", snap.Outer)
						return
					}
					_ = snap.Labels["env"]
				}
			}
		}()
	}

	if err := os.WriteFile(cfgPath, []byte("valid: false\nouter:\n  inner:\n    host: corrupted.local\nlabels:\n  env: broken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Reload(context.Background()); err == nil {
		close(stopReaders)
		wg.Wait()
		t.Fatal("expected Reload validation error")
	}
	close(stopReaders)
	wg.Wait()

	got := mgr.Get()
	if got.Outer.Inner.Host != "v1.local" || got.Labels["env"] != "prod" {
		t.Fatalf("last-known-good snapshot was mutated on failed reload: host=%q labels=%v", got.Outer.Inner.Host, got.Labels)
	}

	// Verify re-entrant Reload inside OnChange does not deadlock and preserves distinct prev/next pointers.
	var reentered bool
	mgr.OnChange(func(prev, next deepSampleConfig) {
		if prev.Outer == next.Outer || prev.Outer.Inner == next.Outer.Inner {
			t.Errorf("expected prev and next pointers to be distinct heap allocations")
		}
		if prev.Outer.Inner.Host == next.Outer.Inner.Host {
			t.Errorf("expected distinct prev (%q) and next (%q) hosts", prev.Outer.Inner.Host, next.Outer.Inner.Host)
		}
		if !reentered {
			reentered = true
			if err := os.WriteFile(cfgPath, []byte("valid: true\nouter:\n  inner:\n    host: v3.local\n"), 0o600); err != nil {
				t.Errorf("write v3: %v", err)
				return
			}
			_ = mgr.Reload(context.Background())
		}
	})

	if err := os.WriteFile(cfgPath, []byte("valid: true\nouter:\n  inner:\n    host: v2.local\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("valid Reload failed: %v", err)
	}
	if !reentered || mgr.Get().Outer.Inner.Host != "v3.local" {
		t.Fatalf("expected reentrant OnChange reload to reach v3.local; host=%q", mgr.Get().Outer.Inner.Host)
	}
}

func TestNestedNilPointerStructEnvOverrides(t *testing.T) {
	env := map[string]string{
		"APP_OUTER_INNER_HOST": "env-nested.local",
	}
	mgr, err := Load(
		context.Background(),
		deepSampleConfig{Valid: true}, // Outer and Inner are both nil
		WithEnvPrefix("APP"),
		WithLookupEnv(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}),
	)
	if err != nil {
		t.Fatalf("Load with nested pointer env failed: %v", err)
	}
	got := mgr.Get()
	if got.Outer == nil || got.Outer.Inner == nil || got.Outer.Inner.Host != "env-nested.local" {
		t.Fatalf("expected nested pointer chain to be allocated from env, got %+v", got.Outer)
	}
}

type fakeRestartRequiredErr struct {
	fields []string
}

func (e *fakeRestartRequiredErr) Error() string                   { return "restart required" }
func (e *fakeRestartRequiredErr) RestartRequiredFields() []string { return e.fields }

type fakeLogTarget struct {
	calls atomic.Int32
	last  atomic.Value
	errFn func(sampleLog) error
}

func (f *fakeLogTarget) Reconfigure(cfg sampleLog) error {
	f.calls.Add(1)
	if f.errFn != nil {
		if err := f.errFn(cfg); err != nil {
			return err
		}
	}
	f.last.Store(cfg)
	return nil
}

func TestSectionBindRestartRequiredAndWarnImmutable(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "bind.yaml")
	if err := os.WriteFile(cfgPath, []byte("name: svc-a\nport: 8080\ntimeout: 3s\nlog:\n  level: info\n  enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := Load(
		context.Background(),
		sampleConfig{},
		WithFile(cfgPath),
		WithDisableEnv(),
	)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	syncWriter := writerFunc(func(p []byte) (int, error) {
		logMu.Lock()
		defer logMu.Unlock()
		return logBuf.Write(p)
	})
	mgr.SetLogger(slog.New(slog.NewJSONHandler(syncWriter, nil)))

	logTarget := &fakeLogTarget{}
	unsubLog := Bind(mgr, "log", func(c sampleConfig) sampleLog { return c.Log }, logTarget)
	defer unsubLog()

	timeoutSec := NewSection(mgr, func(c sampleConfig) time.Duration { return c.Timeout })
	if got := timeoutSec.Get(); got != 3*time.Second {
		t.Fatalf("timeoutSec.Get() = %v, want 3s", got)
	}

	var portCalls atomic.Int32
	BindFunc(mgr, "http", func(c sampleConfig) int { return c.Port }, func(port int) error {
		portCalls.Add(1)
		return &fakeRestartRequiredErr{fields: []string{"addr"}}
	})

	WarnImmutable(mgr, "service_name", func(c sampleConfig) string { return c.Name })

	// 1. Reload changing only timeout: logTarget, port, and service_name bindings must NOT fire.
	if err := os.WriteFile(cfgPath, []byte("name: svc-a\nport: 8080\ntimeout: 9s\nlog:\n  level: info\n  enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("Reload 1: %v", err)
	}
	if got := timeoutSec.Get(); got != 9*time.Second {
		t.Fatalf("timeoutSec.Get() = %v, want 9s", got)
	}
	if logTarget.calls.Load() != 0 || portCalls.Load() != 0 {
		t.Fatalf("expected unchanged sections to be skipped: logCalls=%d portCalls=%d", logTarget.calls.Load(), portCalls.Load())
	}

	// 2. Reload changing log, port (RestartRequired), and name (WarnImmutable).
	if err := os.WriteFile(cfgPath, []byte("name: svc-b\nport: 9090\ntimeout: 9s\nlog:\n  level: debug\n  enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("Reload 2: %v", err)
	}
	if logTarget.calls.Load() != 1 || logTarget.last.Load().(sampleLog).Level != "debug" {
		t.Fatalf("expected logTarget to reconfigure to debug, calls=%d", logTarget.calls.Load())
	}
	if portCalls.Load() != 1 {
		t.Fatalf("expected port binding to fire once, got %d", portCalls.Load())
	}

	// 3. Reload triggering a target Reconfigure failure; verify WithOnReloadError fires and error is logged.
	var errSection string
	var errCaptured error
	unsubLog()
	logTarget.errFn = func(cfg sampleLog) error {
		return errors.New("cannot open log file")
	}
	Bind(mgr, "log", func(c sampleConfig) sampleLog { return c.Log }, logTarget, WithOnReloadError(func(sec string, err error) {
		errSection = sec
		errCaptured = err
	}))

	if err := os.WriteFile(cfgPath, []byte("name: svc-b\nport: 9090\ntimeout: 9s\nlog:\n  level: error\n  enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("Reload 3: %v", err)
	}
	if errSection != "log" || errCaptured == nil {
		t.Fatalf("expected WithOnReloadError for log, got section=%q err=%v", errSection, errCaptured)
	}

	logMu.Lock()
	logs := logBuf.String()
	logMu.Unlock()
	for _, want := range []string{
		`"msg":"config section hot-reloaded"`,
		`"msg":"config section has fields requiring service restart"`,
		`"msg":"config section changed; service restart required"`,
		`"msg":"config section hot-reload failed; keeping last-known-good state"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %s in diagnostic logs:\n%s", want, logs)
		}
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

type cyclicNode struct {
	Name string
	Self *cyclicNode
}

func TestStrictDecodingMaxFileBytesSnapshotIsolationCyclicCloneAndPanicRecovery(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	// 1. WithStrictDecoding rejects unknown YAML and JSON fields + trailing documents.
	unknownYAML := filepath.Join(dir, "unknown.yaml")
	if err := os.WriteFile(unknownYAML, []byte("name: strict-svc\nport: 8080\ntypo_field: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(context.Background(), sampleConfig{}, WithFile(unknownYAML), WithDisableEnv(), WithStrictDecoding()); err == nil {
		t.Fatal("expected WithStrictDecoding to reject unknown YAML field")
	}

	unknownJSON := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownJSON, []byte(`{"name":"strict-svc","port":8080,"unknown":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(context.Background(), sampleConfig{}, WithFile(unknownJSON), WithDisableEnv(), WithStrictDecoding()); err == nil {
		t.Fatal("expected WithStrictDecoding to reject unknown JSON field")
	}

	trailingJSON := filepath.Join(dir, "trailing.json")
	if err := os.WriteFile(trailingJSON, []byte(`{"name":"strict-svc","port":8080}{"extra":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(context.Background(), sampleConfig{}, WithFile(trailingJSON), WithDisableEnv(), WithStrictDecoding()); err == nil {
		t.Fatal("expected WithStrictDecoding to reject trailing JSON document")
	}

	// 2. WithMaxFileBytes rejects oversized config files.
	if _, err := Load(context.Background(), sampleConfig{}, WithFile(unknownYAML), WithDisableEnv(), WithMaxFileBytes(8)); err == nil {
		t.Fatal("expected WithMaxFileBytes(8) to reject larger file")
	}

	// 3. Manager.Get() deep-clones reference fields so caller mutations never corrupt live snapshot.
	validYAML := filepath.Join(dir, "valid.yaml")
	if err := os.WriteFile(validYAML, []byte("valid: true\nouter:\n  inner:\n    host: clean.local\nlabels:\n  env: prod\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mgr, err := Load(context.Background(), deepSampleConfig{Valid: true}, WithFile(validYAML), WithDisableEnv())
	if err != nil {
		t.Fatalf("Load valid: %v", err)
	}
	mutated := mgr.Get()
	mutated.Labels["env"] = "hacked"
	mutated.Outer.Inner.Host = "hacked.local"
	fresh := mgr.Get()
	if fresh.Labels["env"] != "prod" || fresh.Outer.Inner.Host != "clean.local" {
		t.Fatalf("caller mutation of Get() leaked into shared snapshot: %+v %+v", fresh.Labels, fresh.Outer.Inner)
	}

	// 4. Cyclic pointer struct in deepClone does not stack-overflow.
	node := &cyclicNode{Name: "cycle"}
	node.Self = node
	cloned := deepClone(node)
	if cloned == node || cloned.Self != cloned || cloned.Name != "cycle" {
		t.Fatalf("unexpected cyclic deepClone result: %+v", cloned)
	}

	// 5. Panicking OnChange callback does NOT permanently wedge notifyActive for future reloads.
	var panicOnce atomic.Bool
	panicOnce.Store(true)
	var successCount atomic.Int32
	mgr.OnChange(func(_, _ deepSampleConfig) {
		if panicOnce.CompareAndSwap(true, false) {
			panic("subscriber bug")
		}
		successCount.Add(1)
	})

	if err := os.WriteFile(validYAML, []byte("valid: true\nouter:\n  inner:\n    host: v2.local\nlabels:\n  env: stage\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { _ = recover() }()
		_ = mgr.Reload(context.Background())
	}()

	// Subsequent reload must still notify OnChange subscribers cleanly!
	if err := os.WriteFile(validYAML, []byte("valid: true\nouter:\n  inner:\n    host: v3.local\nlabels:\n  env: dev\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Reload(context.Background()); err != nil {
		t.Fatalf("Reload after callback panic: %v", err)
	}
	if successCount.Load() != 1 {
		t.Fatalf("expected OnChange notifications to recover after panic; successCount=%d", successCount.Load())
	}
}
