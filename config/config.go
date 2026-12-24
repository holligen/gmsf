package config

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"
)

const defaultMaxConfigFileBytes int64 = 16 << 20 // 16 MiB

// Validator may be implemented by a configuration type T (or *T) to validate
// loaded and hot-reloaded configuration snapshots.
type Validator interface {
	Validate() error
}

// Option configures how a Manager[T] loads and watches configuration.
type Option func(*options)

type options struct {
	filePath       string
	envPrefix      string
	disableEnv     bool
	lookupEnv      func(string) (string, bool)
	watch          bool
	debounce       time.Duration
	pollInterval   time.Duration
	strictDecoding bool
	maxFileBytes   int64
	logger         *slog.Logger
}

// WithFile configures the path to a YAML (primary) or JSON configuration file.
func WithFile(path string) Option {
	return func(o *options) {
		o.filePath = path
	}
}

// WithEnvPrefix sets a prefix prepended to struct `env` tag names (separated by "_").
func WithEnvPrefix(prefix string) Option {
	return func(o *options) {
		o.envPrefix = prefix
	}
}

// WithDisableEnv disables environment variable overrides.
func WithDisableEnv() Option {
	return func(o *options) {
		o.disableEnv = true
	}
}

// WithLookupEnv overrides the environment variable lookup function (defaults to os.LookupEnv).
func WithLookupEnv(fn func(string) (string, bool)) Option {
	return func(o *options) {
		o.lookupEnv = fn
	}
}

// WithWatch enables hot-reloading of the configured file when Manager.Start is called.
func WithWatch() Option {
	return func(o *options) {
		o.watch = true
	}
}

// WithDebounce configures the file-watch debounce window (default 100ms).
func WithDebounce(d time.Duration) Option {
	return func(o *options) {
		o.debounce = d
	}
}

// WithPollInterval configures an optional periodic stat/hash poll fallback for
// filesystems where OS file notifications may not fire reliably.
func WithPollInterval(d time.Duration) Option {
	return func(o *options) {
		o.pollInterval = d
	}
}

// WithLogger sets the initial logger used to report hot-reload events and errors.
// Use Manager.SetLogger to attach or replace the logger after bootstrap.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		o.logger = l
	}
}

// WithStrictDecoding rejects unknown YAML/JSON keys and trailing documents/tokens
// during initial load and hot-reloads so misspelled configuration fields fail fast.
func WithStrictDecoding() Option {
	return func(o *options) {
		o.strictDecoding = true
	}
}

// WithMaxFileBytes caps the maximum configuration file size read from disk
// (defaults to 16 MiB). Passing a negative value disables the size limit.
func WithMaxFileBytes(maxBytes int64) Option {
	return func(o *options) {
		o.maxFileBytes = maxBytes
	}
}

type callbackEntry[T any] struct {
	id uint64
	fn func(prev, next T)
}

type changeNotification[T any] struct {
	prev T
	next T
	cbs  []callbackEntry[T]
}

// Manager provides lock-free typed configuration snapshots and optional hot-reloading.
// It implements the app.Component contract (Name, Start, Stop) without importing app.
type Manager[T any] struct {
	defaultVal T
	opts       options
	needsClone bool
	logger     atomic.Pointer[slog.Logger]

	current atomic.Pointer[T]

	reloadMu sync.Mutex
	lastHash [sha256.Size]byte
	hasHash  bool

	cbMu         sync.RWMutex
	nextCBID     uint64
	callbacks    []callbackEntry[T]
	notifyQueue  []changeNotification[T]
	notifyActive bool

	watchMu   sync.Mutex
	watchStop context.CancelFunc
	watchDone chan struct{}
}

// Load constructs a Manager[T], loads configuration using the precedence order
// (defaults -> file -> env overrides), validates the result, and stores the initial snapshot.
func Load[T any](ctx context.Context, defaults T, opts ...Option) (*Manager[T], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	o := options{
		lookupEnv:    os.LookupEnv,
		debounce:     100 * time.Millisecond,
		maxFileBytes: defaultMaxConfigFileBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.lookupEnv == nil {
		o.lookupEnv = os.LookupEnv
	}
	if o.debounce <= 0 {
		o.debounce = 100 * time.Millisecond
	}
	if o.maxFileBytes == 0 {
		o.maxFileBytes = defaultMaxConfigFileBytes
	}

	m := &Manager[T]{
		defaultVal: deepClone(defaults),
		opts:       o,
		needsClone: typeNeedsDeepClone(reflect.TypeFor[T](), nil),
	}
	if o.logger != nil {
		m.logger.Store(o.logger)
	}

	var data []byte
	var hasData bool
	if o.filePath != "" {
		var readErr error
		data, readErr = readConfigFile(o.filePath, o.maxFileBytes)
		if readErr != nil {
			return nil, readErr
		}
		hasData = true
	}

	cfg, hash, hasHash, err := m.loadSnapshotFromData(data, hasData)
	if err != nil {
		return nil, err
	}

	snap := deepClone(cfg)
	m.current.Store(&snap)
	m.lastHash = hash
	m.hasHash = hasHash
	return m, nil
}

// SetLogger atomically attaches or updates the logger used for file-watcher,
// Bind, and WarnImmutable diagnostics.
func (m *Manager[T]) SetLogger(l *slog.Logger) {
	m.logger.Store(l)
}

// Logger returns the logger currently attached to m (or nil if unset).
func (m *Manager[T]) Logger() *slog.Logger {
	return m.logger.Load()
}

// Get returns the current configuration snapshot without locking.
// When T contains reference fields (slices, maps, pointers, or interfaces),
// Get returns an isolated deep copy so callers cannot mutate the shared snapshot.
func (m *Manager[T]) Get() T {
	p := m.current.Load()
	if p == nil {
		var zero T
		return zero
	}
	if m.needsClone {
		return deepClone(*p)
	}
	return *p
}

// OnChange registers a callback invoked sequentially whenever a reload succeeds.
// The returned function unregisters the callback.
func (m *Manager[T]) OnChange(fn func(prev, next T)) func() {
	if fn == nil {
		return func() {}
	}
	m.cbMu.Lock()
	m.nextCBID++
	id := m.nextCBID
	m.callbacks = append(m.callbacks, callbackEntry[T]{id: id, fn: fn})
	m.cbMu.Unlock()

	return func() {
		m.cbMu.Lock()
		defer m.cbMu.Unlock()
		for i, c := range m.callbacks {
			if c.id == id {
				m.callbacks = append(m.callbacks[:i], m.callbacks[i+1:]...)
				return
			}
		}
	}
}

// Reload re-reads the configuration file and environment overrides, validates the
// new snapshot, swaps it atomically, and notifies registered OnChange callbacks.
// If loading or validation fails, the last-known-good snapshot is preserved.
func (m *Manager[T]) Reload(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := m.reload(false)
	return err
}

func (m *Manager[T]) reload(skipIfUnchanged bool) (bool, error) {
	m.reloadMu.Lock()

	var (
		data    []byte
		hasData bool
	)
	if m.opts.filePath != "" {
		var err error
		data, err = readConfigFile(m.opts.filePath, m.opts.maxFileBytes)
		if err != nil {
			m.reloadMu.Unlock()
			return false, err
		}
		hasData = true
		if skipIfUnchanged && m.hasHash && sha256.Sum256(data) == m.lastHash {
			m.reloadMu.Unlock()
			return false, nil
		}
	}

	next, hash, hasHash, err := m.loadSnapshotFromData(data, hasData)
	if err != nil {
		m.reloadMu.Unlock()
		return false, err
	}

	var prev T
	if cur := m.current.Load(); cur != nil {
		prev = deepClone(*cur)
	}
	snap := deepClone(next)
	m.current.Store(&snap)
	m.lastHash = hash
	m.hasHash = hasHash

	m.cbMu.Lock()
	cbs := make([]callbackEntry[T], len(m.callbacks))
	copy(cbs, m.callbacks)
	var shouldDrain bool
	if len(cbs) > 0 {
		m.notifyQueue = append(m.notifyQueue, changeNotification[T]{
			prev: prev,
			next: deepClone(next),
			cbs:  cbs,
		})
		if !m.notifyActive {
			m.notifyActive = true
			shouldDrain = true
		}
	}
	m.cbMu.Unlock()
	m.reloadMu.Unlock()

	if shouldDrain {
		m.drainNotifications()
	}
	return true, nil
}

func (m *Manager[T]) drainNotifications() {
	var cleanExit bool
	defer func() {
		if !cleanExit {
			m.cbMu.Lock()
			m.notifyActive = false
			m.cbMu.Unlock()
		}
	}()

	for {
		m.cbMu.Lock()
		if len(m.notifyQueue) == 0 {
			m.notifyQueue = nil
			m.notifyActive = false
			cleanExit = true
			m.cbMu.Unlock()
			return
		}
		item := m.notifyQueue[0]
		m.notifyQueue[0] = changeNotification[T]{}
		m.notifyQueue = m.notifyQueue[1:]
		m.cbMu.Unlock()

		for _, cb := range item.cbs {
			cb.fn(item.prev, item.next)
		}
	}
}

func readConfigFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	if maxBytes > 0 {
		if fi, err := f.Stat(); err == nil && fi.Mode().IsRegular() && fi.Size() > maxBytes {
			return nil, fmt.Errorf("config: file %q size (%d bytes) exceeds max limit (%d bytes)", path, fi.Size(), maxBytes)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			return nil, fmt.Errorf("config: read %q: %w", path, err)
		}
		if int64(len(data)) > maxBytes {
			return nil, fmt.Errorf("config: file %q exceeds max limit (%d bytes)", path, maxBytes)
		}
		return data, nil
	}

	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("config: read %q: %w", path, err)
	}
	return data, nil
}

func (m *Manager[T]) loadSnapshotFromData(data []byte, hasData bool) (T, [sha256.Size]byte, bool, error) {
	cfg := deepClone(m.defaultVal)
	var hash [sha256.Size]byte
	var hasHash bool

	if hasData {
		hash = sha256.Sum256(data)
		hasHash = true

		if err := unmarshalFile(m.opts.filePath, data, m.opts.strictDecoding, &cfg); err != nil {
			return cfg, hash, false, fmt.Errorf("config: parse %q: %w", m.opts.filePath, err)
		}
	}

	if !m.opts.disableEnv {
		if err := applyEnvOverrides(&cfg, m.opts.envPrefix, m.opts.lookupEnv); err != nil {
			return cfg, hash, false, fmt.Errorf("config: env override: %w", err)
		}
	}

	if err := validateConfig(&cfg); err != nil {
		return cfg, hash, false, fmt.Errorf("config: validate: %w", err)
	}

	return cfg, hash, hasHash, nil
}

func unmarshalFile(path string, data []byte, strict bool, dst any) error {
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".json" {
		if !strict {
			return json.Unmarshal(data, dst)
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if err := dec.Decode(dst); err != nil {
			return err
		}
		var extra any
		if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
			if err == nil {
				return errors.New("unexpected trailing JSON content")
			}
			return err
		}
		return nil
	}
	if !strict {
		return yaml.Unmarshal(data, dst)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing YAML document")
		}
		return err
	}
	return nil
}

func validateConfig[T any](cfg *T) error {
	if v, ok := any(cfg).(Validator); ok {
		return v.Validate()
	}
	if v, ok := any(*cfg).(Validator); ok {
		return v.Validate()
	}
	return nil
}

func (m *Manager[T]) logError(msg string, err error) {
	if l := m.logger.Load(); l != nil {
		l.Error(msg, "path", m.opts.filePath, "error", err)
	}
}

func (m *Manager[T]) logInfo(msg string) {
	if l := m.logger.Load(); l != nil {
		l.Info(msg, "path", m.opts.filePath)
	}
}

func typeNeedsDeepClone(t reflect.Type, seen map[reflect.Type]bool) bool {
	if t == nil {
		return false
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Interface, reflect.Chan, reflect.Func:
		return true
	case reflect.Array:
		return typeNeedsDeepClone(t.Elem(), seen)
	case reflect.Struct:
		if seen == nil {
			seen = make(map[reflect.Type]bool)
		}
		if seen[t] {
			return false
		}
		seen[t] = true
		for i := 0; i < t.NumField(); i++ {
			if t.Field(i).IsExported() && typeNeedsDeepClone(t.Field(i).Type, seen) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

type visitKey struct {
	addr uintptr
	typ  reflect.Type
}

// deepClone returns an independent deep copy of v so unmarshaling, env
// overrides, and caller mutations never corrupt m.defaultVal or an active atomic snapshot.
func deepClone[T any](v T) T {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return v
	}
	return deepCloneValue(rv, nil).Interface().(T)
}

func deepCloneValue(rv reflect.Value, visited map[visitKey]reflect.Value) reflect.Value {
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		key := visitKey{addr: rv.Pointer(), typ: rv.Type()}
		if visited != nil {
			if existing, ok := visited[key]; ok {
				return existing
			}
		} else {
			visited = make(map[visitKey]reflect.Value)
		}
		cp := reflect.New(rv.Type().Elem())
		visited[key] = cp
		cp.Elem().Set(deepCloneValue(rv.Elem(), visited))
		return cp

	case reflect.Struct:
		cp := reflect.New(rv.Type()).Elem()
		// Preserve unexported fields (e.g., time.Time) first.
		cp.Set(rv)
		t := rv.Type()
		for i := 0; i < t.NumField(); i++ {
			if t.Field(i).IsExported() && cp.Field(i).CanSet() {
				cp.Field(i).Set(deepCloneValue(rv.Field(i), visited))
			}
		}
		return cp

	case reflect.Slice:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		cp := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		for i := 0; i < rv.Len(); i++ {
			cp.Index(i).Set(deepCloneValue(rv.Index(i), visited))
		}
		return cp

	case reflect.Array:
		cp := reflect.New(rv.Type()).Elem()
		for i := 0; i < rv.Len(); i++ {
			cp.Index(i).Set(deepCloneValue(rv.Index(i), visited))
		}
		return cp

	case reflect.Map:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		cp := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			cp.SetMapIndex(deepCloneValue(iter.Key(), visited), deepCloneValue(iter.Value(), visited))
		}
		return cp

	case reflect.Interface:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		cp := reflect.New(rv.Type()).Elem()
		cp.Set(deepCloneValue(rv.Elem(), visited))
		return cp

	default:
		return rv
	}
}

// ErrNotWatching is returned if watcher operations require a configured file path.
var ErrNotWatching = errors.New("config: watch requested without file path")
