package logging

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// Config controls structured logging outputs, formats, levels, and file rotation.
type Config struct {
	Level     string        `yaml:"level" json:"level" env:"LEVEL"`
	AddSource bool          `yaml:"add_source" json:"add_source" env:"ADD_SOURCE"`
	Console   ConsoleConfig `yaml:"console" json:"console" env:"CONSOLE"`
	File      FileConfig    `yaml:"file" json:"file" env:"FILE"`
}

// ConsoleConfig controls console/stdout logging output.
type ConsoleConfig struct {
	Enabled bool   `yaml:"enabled" json:"enabled" env:"ENABLED"`
	Format  string `yaml:"format" json:"format" env:"FORMAT"` // "text" (default) or "json"
}

// FileConfig controls file logging output and optional rotation.
type FileConfig struct {
	Enabled  bool           `yaml:"enabled" json:"enabled" env:"ENABLED"`
	Path     string         `yaml:"path" json:"path" env:"PATH"`
	Format   string         `yaml:"format" json:"format" env:"FORMAT"` // "json" (default) or "text"
	Rotation RotationConfig `yaml:"rotation" json:"rotation" env:"ROTATION"`
}

// RotationConfig controls pure-Go log file rotation.
// Setting Enabled to false disables rotation and appends indefinitely to a single file.
type RotationConfig struct {
	Enabled    bool `yaml:"enabled" json:"enabled" env:"ENABLED"`
	MaxSizeMB  int  `yaml:"max_size_mb" json:"max_size_mb" env:"MAX_SIZE_MB"`
	MaxAgeDays int  `yaml:"max_age_days" json:"max_age_days" env:"MAX_AGE_DAYS"`
	MaxBackups int  `yaml:"max_backups" json:"max_backups" env:"MAX_BACKUPS"`
	Compress   bool `yaml:"compress" json:"compress" env:"COMPRESS"`
}

// DefaultConfig returns sensible defaults: info level, text console enabled, file disabled.
func DefaultConfig() Config {
	return Config{
		Level: "info",
		Console: ConsoleConfig{
			Enabled: true,
			Format:  "text",
		},
		File: FileConfig{
			Enabled: false,
			Format:  "json",
			Rotation: RotationConfig{
				Enabled:    true,
				MaxSizeMB:  100,
				MaxAgeDays: 28,
				MaxBackups: 5,
				Compress:   false,
			},
		},
	}
}

// Validate checks Config values for consistency.
func (c Config) Validate() error {
	if c.Level != "" {
		if _, err := ParseLevel(c.Level); err != nil {
			return err
		}
	}
	if c.Console.Enabled {
		if err := validateFormat(c.Console.Format); err != nil {
			return fmt.Errorf("logging console format: %w", err)
		}
	}
	if c.File.Enabled {
		if strings.TrimSpace(c.File.Path) == "" {
			return errors.New("logging file path must not be empty when file logging is enabled")
		}
		if err := validateFormat(c.File.Format); err != nil {
			return fmt.Errorf("logging file format: %w", err)
		}
		if c.File.Rotation.MaxSizeMB < 0 {
			return errors.New("logging rotation max_size_mb must be >= 0")
		}
		if c.File.Rotation.MaxAgeDays < 0 {
			return errors.New("logging rotation max_age_days must be >= 0")
		}
		if c.File.Rotation.MaxBackups < 0 {
			return errors.New("logging rotation max_backups must be >= 0")
		}
	}
	return nil
}

func validateFormat(format string) error {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "text", "json":
		return nil
	default:
		return fmt.Errorf("unsupported format %q (expected \"text\" or \"json\")", format)
	}
}

// ParseLevel parses a log level string into a slog.Level.
func ParseLevel(s string) (slog.Level, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return slog.LevelInfo, nil
	}
	switch strings.ToLower(trimmed) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(trimmed)); err != nil {
		return slog.LevelInfo, fmt.Errorf("logging: invalid level %q: %w", s, err)
	}
	return lvl, nil
}

// Option customizes Logger construction.
type Option func(*options)

type options struct {
	consoleWriter io.Writer
	replaceAttr   func(groups []string, a slog.Attr) slog.Attr
}

// WithConsoleWriter overrides the writer used for console output (defaults to os.Stdout).
func WithConsoleWriter(w io.Writer) Option {
	return func(o *options) {
		o.consoleWriter = w
	}
}

// WithReplaceAttr sets slog.HandlerOptions.ReplaceAttr on constructed handlers.
func WithReplaceAttr(fn func(groups []string, a slog.Attr) slog.Attr) Option {
	return func(o *options) {
		o.replaceAttr = fn
	}
}

type loggerState struct {
	gen        uint64
	cfg        Config
	base       slog.Handler
	fileWriter *rotatingWriter
	filePath   string
}

// Logger wraps a stdlib *slog.Logger with full runtime hot-reloading across
// level, source attribution, console/file outputs, formats, and file rotation.
type Logger struct {
	opts     options
	slog     *slog.Logger
	levelVar *slog.LevelVar
	state    atomic.Pointer[loggerState]

	reconfigMu sync.Mutex
	writeMu    sync.RWMutex
	closed     bool
}

// New constructs a Logger from cfg and optional functional options.
func New(cfg Config, opts ...Option) (*Logger, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	o := options{
		consoleWriter: os.Stdout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.consoleWriter == nil {
		o.consoleWriter = os.Stdout
	}

	lvl, err := ParseLevel(cfg.Level)
	if err != nil {
		return nil, err
	}
	levelVar := new(slog.LevelVar)
	levelVar.Set(lvl)

	var fw *rotatingWriter
	var filePath string
	if cfg.File.Enabled {
		filePath = filepath.Clean(cfg.File.Path)
		fw, err = newRotatingWriter(cfg.File.Path, cfg.File.Rotation)
		if err != nil {
			return nil, fmt.Errorf("logging: open file output: %w", err)
		}
	}

	l := &Logger{
		opts:     o,
		levelVar: levelVar,
	}
	l.state.Store(&loggerState{
		gen:        1,
		cfg:        cfg,
		base:       buildBaseHandler(cfg, o, levelVar, fw),
		fileWriter: fw,
		filePath:   filePath,
	})
	l.slog = slog.New(&contextHandler{next: &swappableHandler{logger: l}})
	return l, nil
}

func buildBaseHandler(cfg Config, o options, levelVar *slog.LevelVar, fw io.Writer) slog.Handler {
	handlerOpts := &slog.HandlerOptions{
		AddSource:   cfg.AddSource,
		Level:       levelVar,
		ReplaceAttr: o.replaceAttr,
	}

	var handlers []slog.Handler
	if cfg.Console.Enabled {
		format := strings.ToLower(strings.TrimSpace(cfg.Console.Format))
		if format == "" {
			format = "text"
		}
		handlers = append(handlers, buildHandler(format, o.consoleWriter, handlerOpts))
	}

	if cfg.File.Enabled && fw != nil {
		format := strings.ToLower(strings.TrimSpace(cfg.File.Format))
		if format == "" {
			format = "json"
		}
		handlers = append(handlers, buildHandler(format, fw, handlerOpts))
	}

	switch len(handlers) {
	case 0:
		return slog.DiscardHandler
	case 1:
		return handlers[0]
	default:
		return &multiHandler{handlers: handlers}
	}
}

func buildHandler(format string, w io.Writer, opts *slog.HandlerOptions) slog.Handler {
	if format == "json" {
		return slog.NewJSONHandler(w, opts)
	}
	return slog.NewTextHandler(w, opts)
}

// Slog returns the underlying stdlib *slog.Logger. Any configuration changes applied
// via Reconfigure propagate automatically to this logger and all child loggers
// previously derived from it via With or WithGroup.
func (l *Logger) Slog() *slog.Logger {
	return l.slog
}

// Config returns the currently active logging configuration snapshot.
func (l *Logger) Config() Config {
	if st := l.state.Load(); st != nil {
		return st.cfg
	}
	return Config{}
}

// LevelVar returns the dynamic *slog.LevelVar controlling this logger.
func (l *Logger) LevelVar() *slog.LevelVar {
	return l.levelVar
}

// SetLevel dynamically updates the log level from a string (e.g. "debug", "info", "warn", "error").
func (l *Logger) SetLevel(level string) error {
	lvl, err := ParseLevel(level)
	if err != nil {
		return err
	}
	l.reconfigMu.Lock()
	defer l.reconfigMu.Unlock()

	if l.closed {
		return errors.New("logging: logger is closed")
	}

	l.levelVar.Set(lvl)
	if prev := l.state.Load(); prev != nil {
		next := *prev
		next.cfg.Level = level
		l.state.Store(&next)
	}
	return nil
}

// SetSlogLevel dynamically updates the log level using a slog.Level value.
func (l *Logger) SetSlogLevel(level slog.Level) {
	l.reconfigMu.Lock()
	defer l.reconfigMu.Unlock()

	if l.closed {
		return
	}

	l.levelVar.Set(level)
	if prev := l.state.Load(); prev != nil {
		next := *prev
		next.cfg.Level = level.String()
		l.state.Store(&next)
	}
}

// Reconfigure atomically applies a full logging.Config update at runtime—including
// level, add_source, console enabled/format, file enabled/path/format, and rotation
// parameters. If validation or opening a new log file fails, the previous active
// configuration and outputs remain untouched.
func (l *Logger) Reconfigure(cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	lvl, err := ParseLevel(cfg.Level)
	if err != nil {
		return err
	}

	l.reconfigMu.Lock()
	defer l.reconfigMu.Unlock()

	if l.closed {
		return errors.New("logging: logger is closed")
	}

	prev := l.state.Load()
	if prev != nil && prev.cfg == cfg {
		return nil
	}

	// Fast path: only Level changed; update LevelVar without rebuilding handlers.
	if prev != nil &&
		prev.cfg.AddSource == cfg.AddSource &&
		prev.cfg.Console == cfg.Console &&
		prev.cfg.File == cfg.File {
		l.levelVar.Set(lvl)
		next := *prev
		next.cfg = cfg
		l.state.Store(&next)
		return nil
	}

	var (
		nextFW       *rotatingWriter
		nextFilePath string
		retireFW     *rotatingWriter
	)

	if cfg.File.Enabled {
		nextFilePath = filepath.Clean(cfg.File.Path)
		if prev != nil && prev.fileWriter != nil && (prev.filePath == nextFilePath || sameExistingFile(prev.filePath, nextFilePath)) {
			nextFW = prev.fileWriter
			nextFW.UpdateConfig(cfg.File.Rotation)
		} else {
			fw, openErr := newRotatingWriter(cfg.File.Path, cfg.File.Rotation)
			if openErr != nil {
				return fmt.Errorf("logging: open file output: %w", openErr)
			}
			nextFW = fw
			if prev != nil && prev.fileWriter != nil {
				retireFW = prev.fileWriter
			}
		}
	} else if prev != nil && prev.fileWriter != nil {
		retireFW = prev.fileWriter
	}

	nextBase := buildBaseHandler(cfg, l.opts, l.levelVar, nextFW)
	var nextGen uint64 = 1
	if prev != nil {
		nextGen = prev.gen + 1
	}

	l.writeMu.Lock()
	l.levelVar.Set(lvl)
	l.state.Store(&loggerState{
		gen:        nextGen,
		cfg:        cfg,
		base:       nextBase,
		fileWriter: nextFW,
		filePath:   nextFilePath,
	})
	l.writeMu.Unlock()

	if retireFW != nil {
		return retireFW.Close()
	}
	return nil
}

// Close flushes and closes any managed file writers while keeping console output
// available for final shutdown messages. Safe to call multiple times.
func (l *Logger) Close() error {
	l.reconfigMu.Lock()
	if l.closed {
		l.reconfigMu.Unlock()
		return nil
	}
	l.closed = true

	var retireFW *rotatingWriter
	prev := l.state.Load()
	if prev != nil {
		retireFW = prev.fileWriter
		consoleOnly := prev.cfg
		consoleOnly.File.Enabled = false

		l.writeMu.Lock()
		l.state.Store(&loggerState{
			gen:  prev.gen + 1,
			cfg:  consoleOnly,
			base: buildBaseHandler(consoleOnly, l.opts, l.levelVar, nil),
		})
		l.writeMu.Unlock()
	}
	l.reconfigMu.Unlock()

	if retireFW != nil {
		return retireFW.Close()
	}
	return nil
}

func sameExistingFile(pathA, pathB string) bool {
	if pathA == "" || pathB == "" {
		return false
	}
	fiA, errA := os.Stat(pathA)
	if errA != nil {
		return false
	}
	fiB, errB := os.Stat(pathB)
	if errB != nil {
		return false
	}
	return os.SameFile(fiA, fiB)
}
