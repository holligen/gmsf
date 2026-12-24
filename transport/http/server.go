package http

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/holligen/gmsf/internal/tlsutil"
	"github.com/holligen/gmsf/middleware"
	"github.com/holligen/gmsf/observability"
)

// DisableTimeout is a sentinel negative duration (any negative duration is accepted)
// that explicitly disables an HTTP server timeout (setting the underlying net/http.Server
// field to 0) for long-lived SSE, streaming, or large download workloads, while 0
// inherits DefaultConfig()'s hardened timeout.
const DisableTimeout time.Duration = -1

// Config configures the HTTP(S) transport server.
// Zero timeout fields inherit hardened defaults from DefaultConfig(); negative
// durations (such as DisableTimeout or "-1s" in YAML) explicitly disable that timeout.
type Config struct {
	Addr              string        `yaml:"addr" json:"addr" env:"ADDR"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout" json:"read_header_timeout" env:"READ_HEADER_TIMEOUT"`
	ReadTimeout       time.Duration `yaml:"read_timeout" json:"read_timeout" env:"READ_TIMEOUT"`
	WriteTimeout      time.Duration `yaml:"write_timeout" json:"write_timeout" env:"WRITE_TIMEOUT"`
	IdleTimeout       time.Duration `yaml:"idle_timeout" json:"idle_timeout" env:"IDLE_TIMEOUT"`
	MaxHeaderBytes    int           `yaml:"max_header_bytes" json:"max_header_bytes" env:"MAX_HEADER_BYTES"`
	TLS               TLSConfig     `yaml:"tls" json:"tls" env:"TLS"`
}

// TLSConfig configures TLS certificate loading and automatic hot-reloading.
type TLSConfig struct {
	Enabled  bool   `yaml:"enabled" json:"enabled" env:"ENABLED"`
	CertFile string `yaml:"cert_file" json:"cert_file" env:"CERT_FILE"`
	KeyFile  string `yaml:"key_file" json:"key_file" env:"KEY_FILE"`
}

// Validate checks TLSConfig values for consistency.
func (c TLSConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if strings.TrimSpace(c.CertFile) == "" || strings.TrimSpace(c.KeyFile) == "" {
		return errors.New("transport/http: tls.cert_file and tls.key_file are required when tls.enabled is true")
	}
	return nil
}

// Validate checks Config values for invalid negative limits and TLS consistency.
// Negative timeout values are valid and explicitly disable that timeout.
func (c Config) Validate() error {
	if c.MaxHeaderBytes < 0 {
		return errors.New("transport/http: max_header_bytes must be >= 0")
	}
	return c.TLS.Validate()
}

// DefaultConfig returns hardened HTTP server defaults.
func DefaultConfig() Config {
	return Config{
		Addr:              ":8080",
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20, // 1 MiB
	}
}

func normalizeTimeout(val, def time.Duration) time.Duration {
	if val < 0 {
		return DisableTimeout
	}
	if val == 0 {
		return def
	}
	return val
}

func effectiveHTTPTimeout(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

func (c Config) withDefaults() Config {
	def := DefaultConfig()
	if c.Addr == "" {
		c.Addr = def.Addr
	}
	c.ReadHeaderTimeout = normalizeTimeout(c.ReadHeaderTimeout, def.ReadHeaderTimeout)
	c.ReadTimeout = normalizeTimeout(c.ReadTimeout, def.ReadTimeout)
	c.WriteTimeout = normalizeTimeout(c.WriteTimeout, def.WriteTimeout)
	c.IdleTimeout = normalizeTimeout(c.IdleTimeout, def.IdleTimeout)
	if c.MaxHeaderBytes <= 0 {
		c.MaxHeaderBytes = def.MaxHeaderBytes
	}
	return c
}

type restartRequiredError struct {
	fields []string
}

func (e *restartRequiredError) Error() string {
	return fmt.Sprintf("transport/http: service restart required to apply changes to %v", e.fields)
}

func (e *restartRequiredError) RestartRequiredFields() []string {
	out := make([]string, len(e.fields))
	copy(out, e.fields)
	return out
}

// Option customizes an HTTP Server.
type Option func(*Server)

// WithName overrides the component name (defaults to "http-server").
func WithName(name string) Option {
	return func(s *Server) {
		if name != "" {
			s.name = name
		}
	}
}

// WithLogger sets the structured logger used by the server and TLS reloader.
func WithLogger(l *slog.Logger) Option {
	return func(s *Server) {
		s.logger = l
	}
}

// WithHandler replaces the default http.ServeMux with a custom http.Handler.
func WithHandler(h http.Handler) Option {
	return func(s *Server) {
		s.customHandler = h
	}
}

// WithMiddleware appends HTTP middleware applied around the server handler.
func WithMiddleware(mws ...middleware.Middleware) Option {
	return func(s *Server) {
		s.middlewares = append(s.middlewares, mws...)
	}
}

// WithTLSConfig supplies a base *tls.Config merged with the server's dynamic GetCertificate loader.
func WithTLSConfig(tc *tls.Config) Option {
	return func(s *Server) {
		s.baseTLS = tc
	}
}

// Server wraps net/http.Server as a gmsf app.Component and app.RuntimeErrorer
// with hardened timeouts, middleware chaining, and automatic TLS certificate hot-reload.
type Server struct {
	name          string
	logger        *slog.Logger
	mux           *http.ServeMux
	customHandler http.Handler
	middlewares   []middleware.Middleware
	baseTLS       *tls.Config

	mu           sync.Mutex
	cfg          Config
	certReloader *tlsutil.CertReloader
	httpServer   *http.Server
	boundAddr    string
	serveDone    chan struct{}
	errCh        chan error
}

// New constructs a new HTTP(S) Server. If TLS is enabled, the initial certificate
// and key pair are loaded and validated immediately.
func New(cfg Config, opts ...Option) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	s := &Server{
		name:   "http-server",
		cfg:    cfg,
		logger: slog.Default(),
		mux:    http.NewServeMux(),
		errCh:  make(chan error, 1),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}

	if cfg.TLS.Enabled {
		reloader, err := tlsutil.NewCertReloader(cfg.TLS.CertFile, cfg.TLS.KeyFile, s.logger)
		if err != nil {
			return nil, fmt.Errorf("transport/http: init TLS: %w", err)
		}
		s.certReloader = reloader
	}
	return s, nil
}

// Name returns the component name.
func (s *Server) Name() string {
	return s.name
}

// Config returns the currently active server configuration snapshot.
func (s *Server) Config() Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg
}

// Mux returns the default *http.ServeMux for registering routes.
func (s *Server) Mux() *http.ServeMux {
	return s.mux
}

// Addr returns the bound listener address once Start has succeeded, or the configured address beforehand.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.boundAddr != "" {
		return s.boundAddr
	}
	return s.cfg.Addr
}

// Err returns a channel that receives a fatal Serve error if the server stops unexpectedly.
func (s *Server) Err() <-chan error {
	return s.errCh
}

// ReconfigureTLS dynamically updates TLS certificate/key paths on the server.
// Toggling TLS.Enabled while the server is already listening returns a RestartRequired error.
func (s *Server) ReconfigureTLS(tlsCfg TLSConfig) error {
	if err := tlsCfg.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.httpServer == nil {
		if tlsCfg.Enabled {
			if s.certReloader == nil {
				reloader, err := tlsutil.NewCertReloader(tlsCfg.CertFile, tlsCfg.KeyFile, s.logger)
				if err != nil {
					return fmt.Errorf("transport/http: init TLS: %w", err)
				}
				s.certReloader = reloader
			} else if err := s.certReloader.SetPaths(tlsCfg.CertFile, tlsCfg.KeyFile); err != nil {
				return fmt.Errorf("transport/http: reload TLS: %w", err)
			}
		} else {
			s.certReloader = nil
		}
		s.cfg.TLS = tlsCfg
		return nil
	}

	if tlsCfg.Enabled != s.cfg.TLS.Enabled {
		return &restartRequiredError{fields: []string{"tls.enabled"}}
	}
	if !tlsCfg.Enabled {
		return nil
	}
	if err := s.certReloader.SetPaths(tlsCfg.CertFile, tlsCfg.KeyFile); err != nil {
		return fmt.Errorf("transport/http: reload TLS: %w", err)
	}
	s.cfg.TLS = tlsCfg
	return nil
}

// Reconfigure applies hot-reloadable configuration updates (such as TLS cert/key
// file path changes). If listener- or connection-level fields changed while the
// server is already running, live TLS updates are applied first and an error
// implementing RestartRequiredFields() []string is returned.
func (s *Server) Reconfigure(cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	next := cfg.withDefaults()

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.httpServer == nil {
		if next.TLS.Enabled {
			if s.certReloader == nil {
				reloader, err := tlsutil.NewCertReloader(next.TLS.CertFile, next.TLS.KeyFile, s.logger)
				if err != nil {
					return fmt.Errorf("transport/http: init TLS: %w", err)
				}
				s.certReloader = reloader
			} else if err := s.certReloader.SetPaths(next.TLS.CertFile, next.TLS.KeyFile); err != nil {
				return fmt.Errorf("transport/http: reload TLS: %w", err)
			}
		} else {
			s.certReloader = nil
		}
		s.cfg = next
		return nil
	}

	if s.cfg.TLS.Enabled && next.TLS.Enabled {
		if next.TLS.CertFile != s.cfg.TLS.CertFile || next.TLS.KeyFile != s.cfg.TLS.KeyFile {
			if err := s.certReloader.SetPaths(next.TLS.CertFile, next.TLS.KeyFile); err != nil {
				return fmt.Errorf("transport/http: reload TLS: %w", err)
			}
			s.cfg.TLS = next.TLS
		}
	}

	var immutable []string
	if next.Addr != s.cfg.Addr {
		immutable = append(immutable, "addr")
	}
	if next.TLS.Enabled != s.cfg.TLS.Enabled {
		immutable = append(immutable, "tls.enabled")
	}
	if next.ReadHeaderTimeout != s.cfg.ReadHeaderTimeout {
		immutable = append(immutable, "read_header_timeout")
	}
	if next.ReadTimeout != s.cfg.ReadTimeout {
		immutable = append(immutable, "read_timeout")
	}
	if next.WriteTimeout != s.cfg.WriteTimeout {
		immutable = append(immutable, "write_timeout")
	}
	if next.IdleTimeout != s.cfg.IdleTimeout {
		immutable = append(immutable, "idle_timeout")
	}
	if next.MaxHeaderBytes != s.cfg.MaxHeaderBytes {
		immutable = append(immutable, "max_header_bytes")
	}
	if len(immutable) > 0 {
		return &restartRequiredError{fields: immutable}
	}
	return nil
}

// Start binds the TCP listener synchronously (wrapping with TLS if enabled) and
// spawns the background Serve goroutine before returning nil.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.httpServer != nil {
		return nil
	}

	baseHandler := http.Handler(s.mux)
	if s.customHandler != nil {
		baseHandler = s.customHandler
	}
	rootHandler := http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			observability.SetMatchedRoute(r.Context(), r.Pattern)
		}()
		baseHandler.ServeHTTP(w, r)
	}))
	if len(s.middlewares) > 0 {
		rootHandler = middleware.Chain(rootHandler, s.middlewares...)
	}

	var tlsCfg *tls.Config
	if s.cfg.TLS.Enabled {
		if err := s.certReloader.Start(ctx); err != nil {
			return fmt.Errorf("transport/http: start TLS watcher: %w", err)
		}
		if s.baseTLS != nil {
			tlsCfg = s.baseTLS.Clone()
		} else {
			tlsCfg = &tls.Config{}
		}
		if tlsCfg.MinVersion == 0 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
		tlsCfg.GetCertificate = s.certReloader.GetCertificate
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.cfg.Addr)
	if err != nil {
		if s.certReloader != nil {
			_ = s.certReloader.Stop(context.Background())
		}
		return fmt.Errorf("transport/http: listen %q: %w", s.cfg.Addr, err)
	}

	srv := &http.Server{
		Handler:           rootHandler,
		ReadHeaderTimeout: effectiveHTTPTimeout(s.cfg.ReadHeaderTimeout),
		ReadTimeout:       effectiveHTTPTimeout(s.cfg.ReadTimeout),
		WriteTimeout:      effectiveHTTPTimeout(s.cfg.WriteTimeout),
		IdleTimeout:       effectiveHTTPTimeout(s.cfg.IdleTimeout),
		MaxHeaderBytes:    s.cfg.MaxHeaderBytes,
		TLSConfig:         tlsCfg,
	}

	done := make(chan struct{})
	s.httpServer = srv
	s.boundAddr = ln.Addr().String()
	s.serveDone = done

	s.logger.Info("http server listening", "component", s.name, "addr", s.boundAddr, "tls", s.cfg.TLS.Enabled)

	go func() {
		defer close(done)
		var serveErr error
		if tlsCfg != nil {
			// ServeTLS configures ALPN ("h2", "http/1.1") and HTTP/2 while delegating
			// dynamic certificates to srv.TLSConfig.GetCertificate.
			serveErr = srv.ServeTLS(ln, "", "")
		} else {
			serveErr = srv.Serve(ln)
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			select {
			case s.errCh <- serveErr:
			default:
			}
		}
	}()

	return nil
}

// Stop gracefully drains active connections up to ctx's deadline and stops any TLS watcher.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.httpServer
	done := s.serveDone
	reloader := s.certReloader
	s.httpServer = nil
	s.serveDone = nil
	s.mu.Unlock()

	var errs []error
	if srv != nil {
		if err := srv.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("transport/http: shutdown: %w", err))
		}
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			errs = append(errs, ctx.Err())
		}
	}
	if reloader != nil {
		if err := reloader.Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
