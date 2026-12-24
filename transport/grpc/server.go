package grpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/internal/tlsutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

// Config configures the gRPC transport server.
type Config struct {
	Addr             string    `yaml:"addr" json:"addr" env:"ADDR"`
	EnableReflection bool      `yaml:"enable_reflection" json:"enable_reflection" env:"ENABLE_REFLECTION"`
	MaxRecvMsgSize   int       `yaml:"max_recv_msg_size" json:"max_recv_msg_size" env:"MAX_RECV_MSG_SIZE"`
	MaxSendMsgSize   int       `yaml:"max_send_msg_size" json:"max_send_msg_size" env:"MAX_SEND_MSG_SIZE"`
	TLS              TLSConfig `yaml:"tls" json:"tls" env:"TLS"`
}

// TLSConfig configures TLS and optional mTLS for the gRPC server with automatic
// server certificate and client CA hot-reloading.
type TLSConfig struct {
	Enabled           bool   `yaml:"enabled" json:"enabled" env:"ENABLED"`
	CertFile          string `yaml:"cert_file" json:"cert_file" env:"CERT_FILE"`
	KeyFile           string `yaml:"key_file" json:"key_file" env:"KEY_FILE"`
	ClientCAFile      string `yaml:"client_ca_file" json:"client_ca_file" env:"CLIENT_CA_FILE"`
	RequireClientCert bool   `yaml:"require_client_cert" json:"require_client_cert" env:"REQUIRE_CLIENT_CERT"`
}

// Validate checks TLSConfig values for consistency.
func (c TLSConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if strings.TrimSpace(c.CertFile) == "" || strings.TrimSpace(c.KeyFile) == "" {
		return errors.New("transport/grpc: tls.cert_file and tls.key_file are required when tls.enabled is true")
	}
	if c.RequireClientCert && strings.TrimSpace(c.ClientCAFile) == "" {
		return errors.New("transport/grpc: require_client_cert is enabled but client_ca_file is empty")
	}
	return nil
}

// Validate checks Config values for invalid negative limits and TLS consistency.
func (c Config) Validate() error {
	if c.MaxRecvMsgSize < 0 || c.MaxSendMsgSize < 0 {
		return errors.New("transport/grpc: message size limits must be >= 0")
	}
	return c.TLS.Validate()
}

// DefaultConfig returns sensible gRPC server defaults.
func DefaultConfig() Config {
	return Config{
		Addr:           ":9090",
		MaxRecvMsgSize: 4 << 20, // 4 MiB
		MaxSendMsgSize: 4 << 20, // 4 MiB
	}
}

func (c Config) withDefaults() Config {
	def := DefaultConfig()
	if c.Addr == "" {
		c.Addr = def.Addr
	}
	if c.MaxRecvMsgSize <= 0 {
		c.MaxRecvMsgSize = def.MaxRecvMsgSize
	}
	if c.MaxSendMsgSize <= 0 {
		c.MaxSendMsgSize = def.MaxSendMsgSize
	}
	return c
}

type restartRequiredError struct {
	fields []string
}

func (e *restartRequiredError) Error() string {
	return fmt.Sprintf("transport/grpc: service restart required to apply changes to %v", e.fields)
}

func (e *restartRequiredError) RestartRequiredFields() []string {
	out := make([]string, len(e.fields))
	copy(out, e.fields)
	return out
}

// Option customizes a gRPC Server.
type Option func(*Server)

// WithName overrides the component name (defaults to "grpc-server").
func WithName(name string) Option {
	return func(s *Server) {
		if name != "" {
			s.name = name
		}
	}
}

// WithLogger sets the structured logger used by the server, interceptors, and TLS reloader.
func WithLogger(l *slog.Logger) Option {
	return func(s *Server) {
		if l != nil {
			s.logger = l
		}
	}
}

// WithHealth wires a gmsf health.Registry to the standard grpc.health.v1 Health service.
func WithHealth(reg *health.Registry) Option {
	return func(s *Server) {
		s.healthReg = reg
	}
}

// WithReflection enables or disables gRPC server reflection (overrides Config.EnableReflection).
func WithReflection(enabled bool) Option {
	return func(s *Server) {
		s.cfg.EnableReflection = enabled
	}
}

// WithUnaryInterceptors appends custom unary interceptors after the default chain.
func WithUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) Option {
	return func(s *Server) {
		s.unaryInterceptors = append(s.unaryInterceptors, interceptors...)
	}
}

// WithStreamInterceptors appends custom stream interceptors after the default chain.
func WithStreamInterceptors(interceptors ...grpc.StreamServerInterceptor) Option {
	return func(s *Server) {
		s.streamInterceptors = append(s.streamInterceptors, interceptors...)
	}
}

// WithDisableDefaultInterceptors disables the built-in request ID, logging, and recovery interceptors.
func WithDisableDefaultInterceptors() Option {
	return func(s *Server) {
		s.disableDefaultInterceptors = true
	}
}

// WithTLSConfig supplies a base *tls.Config merged with the server's dynamic GetCertificate loader.
func WithTLSConfig(tc *tls.Config) Option {
	return func(s *Server) {
		s.baseTLS = tc
	}
}

// WithServerOptions appends raw grpc.ServerOption values to the underlying grpc.Server.
func WithServerOptions(opts ...grpc.ServerOption) Option {
	return func(s *Server) {
		s.extraServerOpts = append(s.extraServerOpts, opts...)
	}
}

// Server wraps google.golang.org/grpc.Server as a gmsf app.Component and app.RuntimeErrorer
// with unified interceptors, TLS/mTLS hot-reload, grpc.health.v1 integration, and graceful drain.
type Server struct {
	name                       string
	logger                     *slog.Logger
	healthReg                  *health.Registry
	unaryInterceptors          []grpc.UnaryServerInterceptor
	streamInterceptors         []grpc.StreamServerInterceptor
	disableDefaultInterceptors bool
	baseTLS                    *tls.Config
	extraServerOpts            []grpc.ServerOption

	certReloader *tlsutil.CertReloader
	activeTLS    atomic.Pointer[tls.Config]
	grpcServer   *grpc.Server

	mu        sync.Mutex
	cfg       Config
	started   bool
	stopped   bool
	boundAddr string
	serveDone chan struct{}
	errCh     chan error
}

// New constructs a new gRPC Server. Services may be registered on GRPCServer()
// before calling Start. If TLS/mTLS is enabled, certificates and client CAs are
// loaded and validated immediately.
func New(cfg Config, opts ...Option) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	s := &Server{
		name:   "grpc-server",
		cfg:    cfg,
		logger: slog.Default(),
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

	var serverOpts []grpc.ServerOption
	serverOpts = append(serverOpts,
		grpc.MaxRecvMsgSize(s.cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(s.cfg.MaxSendMsgSize),
	)

	if s.cfg.TLS.Enabled {
		reloader, err := tlsutil.NewCertReloaderWithCA(
			s.cfg.TLS.CertFile,
			s.cfg.TLS.KeyFile,
			s.cfg.TLS.ClientCAFile,
			s.logger,
			s.refreshActiveTLSFromReloader,
		)
		if err != nil {
			return nil, fmt.Errorf("transport/grpc: init TLS: %w", err)
		}
		handshakeCfg, err := s.buildHandshakeTLSConfig(s.cfg.TLS, reloader, reloader.ClientCAs())
		if err != nil {
			return nil, fmt.Errorf("transport/grpc: init TLS: %w", err)
		}
		s.certReloader = reloader
		s.activeTLS.Store(handshakeCfg)

		rootTLS := handshakeCfg.Clone()
		rootTLS.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
			if tc := s.activeTLS.Load(); tc != nil {
				return tc, nil
			}
			return nil, errors.New("transport/grpc: no active TLS configuration")
		}
		serverOpts = append(serverOpts, grpc.Creds(credentials.NewTLS(rootTLS)))
	}

	var unaryChain []grpc.UnaryServerInterceptor
	var streamChain []grpc.StreamServerInterceptor
	if !s.disableDefaultInterceptors {
		unaryChain = append(unaryChain,
			RequestIDUnaryInterceptor(DefaultRequestIDMetadataKey),
			LoggingUnaryInterceptor(s.logger),
		)
		streamChain = append(streamChain,
			RequestIDStreamInterceptor(DefaultRequestIDMetadataKey),
			LoggingStreamInterceptor(s.logger),
		)
	}
	unaryChain = append(unaryChain, s.unaryInterceptors...)
	streamChain = append(streamChain, s.streamInterceptors...)
	if !s.disableDefaultInterceptors {
		// Place panic recovery innermost so custom interceptors (such as
		// observability metrics/tracing) observe the recovered codes.Internal error.
		unaryChain = append(unaryChain, RecoveryUnaryInterceptor(s.logger))
		streamChain = append(streamChain, RecoveryStreamInterceptor(s.logger))
	}

	if len(unaryChain) > 0 {
		serverOpts = append(serverOpts, grpc.ChainUnaryInterceptor(unaryChain...))
	}
	if len(streamChain) > 0 {
		serverOpts = append(serverOpts, grpc.ChainStreamInterceptor(streamChain...))
	}

	serverOpts = append(serverOpts, s.extraServerOpts...)
	s.grpcServer = grpc.NewServer(serverOpts...)

	if s.healthReg != nil {
		grpc_health_v1.RegisterHealthServer(s.grpcServer, newHealthAdapter(s.healthReg, func(svcName string) bool {
			_, ok := s.grpcServer.GetServiceInfo()[svcName]
			return ok
		}))
	}
	if s.cfg.EnableReflection {
		reflection.Register(s.grpcServer)
	}

	return s, nil
}

func (s *Server) buildHandshakeTLSConfig(tlsOpts TLSConfig, reloader *tlsutil.CertReloader, caPool *x509.CertPool) (*tls.Config, error) {
	var tlsCfg *tls.Config
	if s.baseTLS != nil {
		tlsCfg = s.baseTLS.Clone()
	} else {
		tlsCfg = &tls.Config{}
	}
	if tlsCfg.MinVersion == 0 {
		tlsCfg.MinVersion = tls.VersionTLS12
	}
	tlsCfg.NextProtos = ensureNextProtoH2(tlsCfg.NextProtos)
	tlsCfg.GetCertificate = reloader.GetCertificate

	if strings.TrimSpace(tlsOpts.ClientCAFile) != "" {
		if caPool == nil {
			return nil, fmt.Errorf("client CA pool for %q is not loaded", tlsOpts.ClientCAFile)
		}
		tlsCfg.ClientCAs = caPool
		if tlsOpts.RequireClientCert {
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		} else if tlsCfg.ClientAuth == tls.NoClientCert {
			tlsCfg.ClientAuth = tls.VerifyClientCertIfGiven
		}
	} else if tlsOpts.RequireClientCert {
		return nil, errors.New("require_client_cert is enabled but client_ca_file is empty")
	}

	return tlsCfg, nil
}

func (s *Server) refreshActiveTLSFromReloader() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.certReloader == nil || !s.cfg.TLS.Enabled {
		return
	}
	handshakeCfg, err := s.buildHandshakeTLSConfig(s.cfg.TLS, s.certReloader, s.certReloader.ClientCAs())
	if err == nil {
		s.activeTLS.Store(handshakeCfg)
	}
}

func ensureNextProtoH2(protos []string) []string {
	for _, p := range protos {
		if p == "h2" {
			return protos
		}
	}
	out := make([]string, len(protos)+1)
	copy(out, protos)
	out[len(protos)] = "h2"
	return out
}

// Name implements app.Component.
func (s *Server) Name() string {
	return s.name
}

// Config returns the currently active gRPC server configuration snapshot.
func (s *Server) Config() Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg
}

// GRPCServer returns the underlying *grpc.Server for registering protobuf services.
func (s *Server) GRPCServer() *grpc.Server {
	return s.grpcServer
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

// Err implements app.RuntimeErrorer, returning a channel that receives a fatal Serve error.
func (s *Server) Err() <-chan error {
	return s.errCh
}

// ReconfigureTLS dynamically updates server certificate/key paths, client CA bundle,
// and client-cert requirement on a TLS-enabled gRPC server. Toggling TLS.Enabled
// returns a RestartRequired error.
func (s *Server) ReconfigureTLS(tlsCfg TLSConfig) error {
	if err := tlsCfg.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if tlsCfg.Enabled != s.cfg.TLS.Enabled {
		return &restartRequiredError{fields: []string{"tls.enabled"}}
	}
	if !tlsCfg.Enabled {
		return nil
	}
	return s.applyTLSLocked(tlsCfg)
}

// Reconfigure applies hot-reloadable configuration updates (TLS server cert/key paths,
// mTLS client CA file, and require_client_cert). If server-init or listener-bound
// fields differ from the active server, live TLS updates are applied first and an
// error implementing RestartRequiredFields() []string is returned.
func (s *Server) Reconfigure(cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	next := cfg.withDefaults()

	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		s.cfg.Addr = next.Addr
	}

	if s.cfg.TLS.Enabled && next.TLS.Enabled && next.TLS != s.cfg.TLS {
		if err := s.applyTLSLocked(next.TLS); err != nil {
			return err
		}
	}

	var immutable []string
	if next.Addr != s.cfg.Addr {
		immutable = append(immutable, "addr")
	}
	if next.TLS.Enabled != s.cfg.TLS.Enabled {
		immutable = append(immutable, "tls.enabled")
	}
	if next.EnableReflection != s.cfg.EnableReflection {
		immutable = append(immutable, "enable_reflection")
	}
	if next.MaxRecvMsgSize != s.cfg.MaxRecvMsgSize {
		immutable = append(immutable, "max_recv_msg_size")
	}
	if next.MaxSendMsgSize != s.cfg.MaxSendMsgSize {
		immutable = append(immutable, "max_send_msg_size")
	}
	if len(immutable) > 0 {
		return &restartRequiredError{fields: immutable}
	}
	return nil
}

func (s *Server) applyTLSLocked(next TLSConfig) error {
	if err := next.Validate(); err != nil {
		return fmt.Errorf("transport/grpc: reload TLS: %w", err)
	}
	if err := s.certReloader.SetFiles(next.CertFile, next.KeyFile, next.ClientCAFile); err != nil {
		return fmt.Errorf("transport/grpc: reload TLS: %w", err)
	}
	handshakeCfg, err := s.buildHandshakeTLSConfig(next, s.certReloader, s.certReloader.ClientCAs())
	if err != nil {
		return fmt.Errorf("transport/grpc: reload TLS: %w", err)
	}
	s.activeTLS.Store(handshakeCfg)
	s.cfg.TLS = next
	return nil
}

// Start implements app.Component. It binds the TCP listener synchronously and
// spawns the background Serve goroutine before returning nil.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return errors.New("transport/grpc: cannot restart a stopped server")
	}
	if s.started {
		return nil
	}

	if s.certReloader != nil {
		if err := s.certReloader.Start(ctx); err != nil {
			return fmt.Errorf("transport/grpc: start TLS watcher: %w", err)
		}
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.cfg.Addr)
	if err != nil {
		if s.certReloader != nil {
			_ = s.certReloader.Stop(context.Background())
		}
		return fmt.Errorf("transport/grpc: listen %q: %w", s.cfg.Addr, err)
	}

	done := make(chan struct{})
	s.started = true
	s.boundAddr = ln.Addr().String()
	s.serveDone = done

	s.logger.Info("grpc server listening",
		"component", s.name,
		"addr", s.boundAddr,
		"tls", s.cfg.TLS.Enabled,
		"mtls", s.cfg.TLS.Enabled && s.cfg.TLS.ClientCAFile != "" && s.cfg.TLS.RequireClientCert,
		"reflection", s.cfg.EnableReflection,
	)

	go func() {
		defer close(done)
		if err := s.grpcServer.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			select {
			case s.errCh <- err:
			default:
			}
		}
	}()

	return nil
}

// Stop implements app.Component. It calls GracefulStop and waits up to ctx's deadline,
// falling back to an immediate Stop if ctx expires first.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	s.stopped = true
	done := s.serveDone
	reloader := s.certReloader
	s.serveDone = nil
	s.mu.Unlock()

	var errs []error
	gracefulDone := make(chan struct{})
	go func() {
		defer close(gracefulDone)
		s.grpcServer.GracefulStop()
	}()

	select {
	case <-gracefulDone:
	case <-ctx.Done():
		s.logger.Warn("grpc graceful stop timed out; forcing immediate stop", "component", s.name, "error", ctx.Err())
		s.grpcServer.Stop()
		<-gracefulDone
		errs = append(errs, ctx.Err())
	}

	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
		}
	}
	if reloader != nil {
		if err := reloader.Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
