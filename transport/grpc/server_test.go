package grpc

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/holligen/gmsf/app"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/logging"
	"github.com/holligen/gmsf/observability"
	httptransport "github.com/holligen/gmsf/transport/http"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
)

// Compile-time checks that *Server satisfies app.Component and app.RuntimeErrorer.
var (
	_ app.Component      = (*Server)(nil)
	_ app.RuntimeErrorer = (*Server)(nil)
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testEchoService is a minimal protobuf-backed service registered via grpc.ServiceDesc
// so we can test unary and streaming interceptors (request ID + panic recovery) without protoc.
type testEchoServer interface {
	Echo(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error)
	PanicUnary(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error)
	PanicStream(grpc.ServerStream) error
}

type testEchoImpl struct {
	lastReqID func(id string)
}

func (e *testEchoImpl) Echo(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	if e.lastReqID != nil {
		e.lastReqID(RequestIDFromContext(ctx))
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func (e *testEchoImpl) PanicUnary(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	panic("unary boom")
}

func (e *testEchoImpl) PanicStream(grpc.ServerStream) error {
	panic("stream boom")
}

var testEchoServiceDesc = grpc.ServiceDesc{
	ServiceName: "gmsf.test.Echo",
	HandlerType: (*testEchoServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Echo",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(grpc_health_v1.HealthCheckRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(testEchoServer).Echo(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/gmsf.test.Echo/Echo"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(testEchoServer).Echo(ctx, req.(*grpc_health_v1.HealthCheckRequest))
				})
			},
		},
		{
			MethodName: "PanicUnary",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(grpc_health_v1.HealthCheckRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				if interceptor == nil {
					return srv.(testEchoServer).PanicUnary(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/gmsf.test.Echo/PanicUnary"}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					return srv.(testEchoServer).PanicUnary(ctx, req.(*grpc_health_v1.HealthCheckRequest))
				})
			},
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "PanicStream",
			ServerStreams: true,
			Handler: func(srv any, stream grpc.ServerStream) error {
				return srv.(testEchoServer).PanicStream(stream)
			},
		},
	},
}

func TestServerHealthReflectionAndInterceptors(t *testing.T) {
	t.Parallel()

	healthReg := health.New()
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"

	srv, err := New(
		cfg,
		WithLogger(discardLogger()),
		WithHealth(healthReg),
		WithReflection(true),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var gotCtxReqID string
	srv.GRPCServer().RegisterService(&testEchoServiceDesc, &testEchoImpl{
		lastReqID: func(id string) { gotCtxReqID = id },
	})

	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Stop(stopCtx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Health Check reflects readiness transitions.
	hc := grpc_health_v1.NewHealthClient(conn)
	resp, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("Check (initial): %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("initial readiness status = %v, want NOT_SERVING", resp.GetStatus())
	}

	liveResp, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "liveness"})
	if err != nil {
		t.Fatalf("Check (liveness): %v", err)
	}
	if liveResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("liveness status = %v, want SERVING", liveResp.GetStatus())
	}

	healthReg.SetReady(true)
	resp, err = hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("Check (ready): %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("ready status = %v, want SERVING", resp.GetStatus())
	}

	// 2. Request ID propagation (caller-supplied and auto-generated).
	var header metadata.MD
	outCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(DefaultRequestIDMetadataKey, "req-abc-123"))
	var echoResp grpc_health_v1.HealthCheckResponse
	if err := conn.Invoke(outCtx, "/gmsf.test.Echo/Echo", &grpc_health_v1.HealthCheckRequest{}, &echoResp, grpc.Header(&header)); err != nil {
		t.Fatalf("Echo invoke: %v", err)
	}
	if gotCtxReqID != "req-abc-123" {
		t.Fatalf("handler ctx request_id = %q, want %q", gotCtxReqID, "req-abc-123")
	}
	if vals := header.Get(DefaultRequestIDMetadataKey); len(vals) == 0 || vals[0] != "req-abc-123" {
		t.Fatalf("response header x-request-id = %v, want [req-abc-123]", vals)
	}

	// Auto-generated request ID when none sent.
	header = nil
	if err := conn.Invoke(ctx, "/gmsf.test.Echo/Echo", &grpc_health_v1.HealthCheckRequest{}, &echoResp, grpc.Header(&header)); err != nil {
		t.Fatalf("Echo invoke (auto id): %v", err)
	}
	if gotCtxReqID == "" {
		t.Fatal("expected generated request_id in handler context")
	}
	if vals := header.Get(DefaultRequestIDMetadataKey); len(vals) == 0 || vals[0] != gotCtxReqID {
		t.Fatalf("response header x-request-id = %v, want [%s]", vals, gotCtxReqID)
	}

	// 3. Unary panic recovery returns codes.Internal and keeps server alive.
	err = conn.Invoke(ctx, "/gmsf.test.Echo/PanicUnary", &grpc_health_v1.HealthCheckRequest{}, &echoResp)
	if status.Code(err) != codes.Internal {
		t.Fatalf("PanicUnary code = %v, want Internal (err=%v)", status.Code(err), err)
	}

	// 4. Stream panic recovery returns codes.Internal.
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/gmsf.test.Echo/PanicStream")
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	err = stream.RecvMsg(&echoResp)
	if status.Code(err) != codes.Internal {
		t.Fatalf("PanicStream code = %v, want Internal (err=%v)", status.Code(err), err)
	}

	// 5. Reflection lists registered services.
	rc := grpc_reflection_v1.NewServerReflectionClient(conn)
	rStream, err := rc.ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatalf("ServerReflectionInfo: %v", err)
	}
	if err := rStream.Send(&grpc_reflection_v1.ServerReflectionRequest{
		MessageRequest: &grpc_reflection_v1.ServerReflectionRequest_ListServices{ListServices: ""},
	}); err != nil {
		t.Fatalf("reflection Send: %v", err)
	}
	rResp, err := rStream.Recv()
	if err != nil {
		t.Fatalf("reflection Recv: %v", err)
	}
	var foundHealth bool
	for _, svc := range rResp.GetListServicesResponse().GetService() {
		if svc.GetName() == "grpc.health.v1.Health" {
			foundHealth = true
			break
		}
	}
	if !foundHealth {
		t.Fatalf("expected grpc.health.v1.Health in reflection services, got %v", rResp.GetListServicesResponse().GetService())
	}
}

func TestServerMTLS(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caPEM, caCert, caKey := generateCA(t)
	caFile := filepath.Join(dir, "ca.pem")
	writeFile(t, caFile, caPEM)

	srvCertPEM, srvKeyPEM := generateSignedCert(t, caCert, caKey, "127.0.0.1", x509.ExtKeyUsageServerAuth)
	srvCertFile := filepath.Join(dir, "server.crt")
	srvKeyFile := filepath.Join(dir, "server.key")
	writeFile(t, srvCertFile, srvCertPEM)
	writeFile(t, srvKeyFile, srvKeyPEM)

	cliCertPEM, cliKeyPEM := generateSignedCert(t, caCert, caKey, "test-client", x509.ExtKeyUsageClientAuth)
	clientPair, err := tls.X509KeyPair(cliCertPEM, cliKeyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair client: %v", err)
	}

	healthReg := health.New()
	healthReg.SetReady(true)

	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.TLS = TLSConfig{
		Enabled:           true,
		CertFile:          srvCertFile,
		KeyFile:           srvKeyFile,
		ClientCAFile:      caFile,
		RequireClientCert: true,
	}

	srv, err := New(cfg, WithLogger(discardLogger()), WithHealth(healthReg))
	if err != nil {
		t.Fatalf("New mTLS server: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(context.Background()) }()

	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	// Client WITHOUT client certificate must fail mTLS handshake.
	noCertCreds := credentials.NewTLS(&tls.Config{
		RootCAs:    caPool,
		ServerName: "127.0.0.1",
		MinVersion: tls.VersionTLS12,
	})
	badConn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(noCertCreds))
	if err != nil {
		t.Fatalf("NewClient (no cert): %v", err)
	}
	defer func() { _ = badConn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := grpc_health_v1.NewHealthClient(badConn).Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err == nil {
		t.Fatal("expected mTLS call without client certificate to fail")
	}

	// Client WITH valid CA-signed client certificate must succeed.
	mtlsCreds := credentials.NewTLS(&tls.Config{
		RootCAs:      caPool,
		Certificates: []tls.Certificate{clientPair},
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	})
	goodConn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(mtlsCreds))
	if err != nil {
		t.Fatalf("NewClient (mTLS): %v", err)
	}
	defer func() { _ = goodConn.Close() }()

	resp, err := grpc_health_v1.NewHealthClient(goodConn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("mTLS Health Check failed: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("mTLS Health status = %v, want SERVING", resp.GetStatus())
	}
}

func TestAppRunsHTTPAndGRPCConcurrently(t *testing.T) {
	t.Parallel()

	healthReg := health.New()

	httpCfg := httptransport.DefaultConfig()
	httpCfg.Addr = "127.0.0.1:0"
	httpSrv, err := httptransport.New(httpCfg, httptransport.WithLogger(discardLogger()))
	if err != nil {
		t.Fatalf("http New: %v", err)
	}
	healthReg.RegisterRoutes(httpSrv.Mux())

	grpcCfg := DefaultConfig()
	grpcCfg.Addr = "127.0.0.1:0"
	grpcSrv, err := New(grpcCfg, WithLogger(discardLogger()), WithHealth(healthReg))
	if err != nil {
		t.Fatalf("grpc New: %v", err)
	}

	svc := app.New(
		app.WithName("dual-transport-test"),
		app.WithLogger(discardLogger()),
		app.WithDisableCLI(),
		app.WithHealth(healthReg),
		app.WithShutdownTimeout(3*time.Second),
		app.WithComponents(httpSrv, grpcSrv),
	)

	runCtx, cancelRun := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- svc.Run(runCtx)
	}()

	// Wait until readiness flips true (both transports started).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if healthReg.IsReady() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !healthReg.IsReady() {
		cancelRun()
		t.Fatal("app did not become ready in time")
	}

	// Verify HTTP /readyz returns 200 OK.
	httpResp, err := http.Get("http://" + httpSrv.Addr() + "/readyz")
	if err != nil {
		cancelRun()
		t.Fatalf("HTTP GET /readyz: %v", err)
	}
	_ = httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		cancelRun()
		t.Fatalf("HTTP /readyz status = %d, want 200", httpResp.StatusCode)
	}

	// Verify gRPC grpc.health.v1/Check returns SERVING.
	conn, err := grpc.NewClient(grpcSrv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancelRun()
		t.Fatalf("gRPC NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	checkCtx, cancelCheck := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelCheck()
	gResp, err := grpc_health_v1.NewHealthClient(conn).Check(checkCtx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		cancelRun()
		t.Fatalf("gRPC Check: %v", err)
	}
	if gResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		cancelRun()
		t.Fatalf("gRPC Check status = %v, want SERVING", gResp.GetStatus())
	}

	// Trigger graceful shutdown.
	cancelRun()
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("app.Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for app shutdown")
	}
}

func generateCA(t *testing.T) ([]byte, *x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "gmsf-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return pemBytes, cert, key
}

func generateSignedCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, usage x509.ExtKeyUsage) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}

func TestGRPCInterceptorSingleRequestIDLogAndSanitizesUntrustedMetadata(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logCfg := logging.DefaultConfig()
	logCfg.Console.Format = "json"
	gmsfLog, err := logging.New(logCfg, logging.WithConsoleWriter(&logBuf))
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	defer func() { _ = gmsfLog.Close() }()

	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	srv, err := New(cfg, WithLogger(gmsfLog.Slog()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var gotID string
	srv.GRPCServer().RegisterService(&testEchoServiceDesc, &testEchoImpl{
		lastReqID: func(id string) { gotID = id },
	})
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(context.Background()) }()

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Send an oversized x-request-id; server must replace it and emit "request_id" once in JSON logs.
	logBuf.Reset()
	oversized := strings.Repeat("z", 250)
	outCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(DefaultRequestIDMetadataKey, oversized))
	var resp grpc_health_v1.HealthCheckResponse
	if err := conn.Invoke(outCtx, "/gmsf.test.Echo/Echo", &grpc_health_v1.HealthCheckRequest{}, &resp); err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if gotID == oversized || len(gotID) != 32 {
		t.Fatalf("expected regenerated 32-char request ID, got %q", gotID)
	}

	var rpcLine string
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		if strings.Contains(line, `"msg":"grpc request"`) {
			rpcLine = line
			break
		}
	}
	if rpcLine == "" {
		t.Fatalf("missing grpc request log line in:\n%s", logBuf.String())
	}
	if cnt := strings.Count(rpcLine, `"request_id"`); cnt != 1 {
		t.Fatalf("expected exactly 1 request_id key in JSON log, got %d: %s", cnt, rpcLine)
	}
}

func TestServerReconfigureMTLSPathsAndClientCA(t *testing.T) {
	t.Parallel()

	dirA := t.TempDir()
	caAPEM, caACert, caAKey := generateCA(t)
	caAFile := filepath.Join(dirA, "caA.pem")
	writeFile(t, caAFile, caAPEM)

	srvACert, srvAKey := generateSignedCert(t, caACert, caAKey, "127.0.0.1", x509.ExtKeyUsageServerAuth)
	srvACertFile := filepath.Join(dirA, "srvA.crt")
	srvAKeyFile := filepath.Join(dirA, "srvA.key")
	writeFile(t, srvACertFile, srvACert)
	writeFile(t, srvAKeyFile, srvAKey)

	cliACert, cliAKey := generateSignedCert(t, caACert, caAKey, "client-a", x509.ExtKeyUsageClientAuth)
	cliAPair, err := tls.X509KeyPair(cliACert, cliAKey)
	if err != nil {
		t.Fatal(err)
	}

	healthReg := health.New()
	healthReg.SetReady(true)

	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.TLS = TLSConfig{
		Enabled:           true,
		CertFile:          srvACertFile,
		KeyFile:           srvAKeyFile,
		ClientCAFile:      caAFile,
		RequireClientCert: true,
	}

	srv, err := New(cfg, WithLogger(discardLogger()), WithHealth(healthReg))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(context.Background()) }()

	// Prepare completely separate PKI B in dirB.
	dirB := t.TempDir()
	caBPEM, caBCert, caBKey := generateCA(t)
	caBFile := filepath.Join(dirB, "caB.pem")
	writeFile(t, caBFile, caBPEM)

	srvBCert, srvBKey := generateSignedCert(t, caBCert, caBKey, "127.0.0.1", x509.ExtKeyUsageServerAuth)
	srvBCertFile := filepath.Join(dirB, "srvB.crt")
	srvBKeyFile := filepath.Join(dirB, "srvB.key")
	writeFile(t, srvBCertFile, srvBCert)
	writeFile(t, srvBKeyFile, srvBKey)

	cliBCert, cliBKey := generateSignedCert(t, caBCert, caBKey, "client-b", x509.ExtKeyUsageClientAuth)
	cliBPair, err := tls.X509KeyPair(cliBCert, cliBKey)
	if err != nil {
		t.Fatal(err)
	}

	// Reconfigure server live to PKI B (new server cert/key paths + new client CA file).
	nextCfg := srv.Config()
	nextCfg.TLS.CertFile = srvBCertFile
	nextCfg.TLS.KeyFile = srvBKeyFile
	nextCfg.TLS.ClientCAFile = caBFile
	if err := srv.Reconfigure(nextCfg); err != nil {
		t.Fatalf("Reconfigure to PKI B: %v", err)
	}

	caBPool := x509.NewCertPool()
	caBPool.AppendCertsFromPEM(caBPEM)

	// Old client A certificate must now be rejected against rotated ClientCAFile B.
	oldClientCreds := credentials.NewTLS(&tls.Config{
		RootCAs:      caBPool,
		Certificates: []tls.Certificate{cliAPair},
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	})
	oldConn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(oldClientCreds))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = oldConn.Close() }()

	ctx1, cancel1 := context.WithTimeout(context.Background(), time.Second)
	defer cancel1()
	if _, err := grpc_health_v1.NewHealthClient(oldConn).Check(ctx1, &grpc_health_v1.HealthCheckRequest{}); err == nil {
		t.Fatal("expected client signed by old CA A to fail after ClientCAFile hot-reloaded to CA B")
	}

	// New client B certificate signed by CA B must succeed over HTTP/2 gRPC.
	newClientCreds := credentials.NewTLS(&tls.Config{
		RootCAs:      caBPool,
		Certificates: []tls.Certificate{cliBPair},
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	})
	newConn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(newClientCreds))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = newConn.Close() }()

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	resp, err := grpc_health_v1.NewHealthClient(newConn).Check(ctx2, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("expected SERVING with PKI B client, got resp=%v err=%v", resp, err)
	}

	// Verify immutable field changes report RestartRequiredFields.
	immCfg := srv.Config()
	immCfg.Addr = "127.0.0.1:9998"
	err = srv.Reconfigure(immCfg)
	var rr interface{ RestartRequiredFields() []string }
	if !errors.As(err, &rr) || len(rr.RestartRequiredFields()) != 1 || rr.RestartRequiredFields()[0] != "addr" {
		t.Fatalf("expected RestartRequiredFields=[addr], got err=%v", err)
	}
}

func TestGRPCInPlaceClientCADiskReloadObservabilityPanicMetricsUnknownHealthAndRestartGuard(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caAPEM, caACert, caAKey := generateCA(t)
	caFile := filepath.Join(dir, "ca.pem")
	writeFile(t, caFile, caAPEM)

	srvCert, srvKey := generateSignedCert(t, caACert, caAKey, "127.0.0.1", x509.ExtKeyUsageServerAuth)
	srvCertFile := filepath.Join(dir, "srv.crt")
	srvKeyFile := filepath.Join(dir, "srv.key")
	writeFile(t, srvCertFile, srvCert)
	writeFile(t, srvKeyFile, srvKey)

	caBPEM, caBCert, caBKey := generateCA(t)
	cliBCert, cliBKey := generateSignedCert(t, caBCert, caBKey, "client-b", x509.ExtKeyUsageClientAuth)
	cliBPair, err := tls.X509KeyPair(cliBCert, cliBKey)
	if err != nil {
		t.Fatal(err)
	}

	healthReg := health.New()
	healthReg.SetReady(true)
	metrics := observability.NewMetrics(observability.WithDisableGoCollector())

	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.TLS = TLSConfig{
		Enabled:           true,
		CertFile:          srvCertFile,
		KeyFile:           srvKeyFile,
		ClientCAFile:      caFile,
		RequireClientCert: true,
	}

	srv, err := New(
		cfg,
		WithLogger(discardLogger()),
		WithHealth(healthReg),
		WithUnaryInterceptors(observability.GRPCUnaryInterceptor(metrics, nil, nil)),
		WithStreamInterceptors(observability.GRPCStreamInterceptor(metrics, nil, nil)),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv.GRPCServer().RegisterService(&testEchoServiceDesc, &testEchoImpl{})

	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Update ca.pem IN PLACE on disk (same path!) to trust CA B -> fsnotify must hot-reload ClientCAs.
	writeFile(t, caFile, caBPEM)

	srvRootPool := x509.NewCertPool()
	srvRootPool.AppendCertsFromPEM(caAPEM)
	clientBCreds := credentials.NewTLS(&tls.Config{
		RootCAs:      srvRootPool,
		Certificates: []tls.Certificate{cliBPair},
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	})

	var checkOK bool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, dialErr := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(clientBCreds))
		if dialErr == nil {
			callCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			resp, callErr := grpc_health_v1.NewHealthClient(conn).Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: "gmsf.test.Echo"})
			cancel()
			_ = conn.Close()
			if callErr == nil && resp.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING {
				checkOK = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !checkOK {
		_ = srv.Stop(context.Background())
		t.Fatal("expected in-place disk update of client_ca_file to hot-reload ClientCAs")
	}

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(clientBCreds))
	if err != nil {
		_ = srv.Stop(context.Background())
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Unknown service name in grpc.health.v1 must return codes.NotFound.
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "nonexistent.Service"})
	if status.Code(err) != codes.NotFound {
		_ = conn.Close()
		_ = srv.Stop(context.Background())
		t.Fatalf("expected codes.NotFound for unknown health service, got %v", err)
	}

	// Panicking unary and stream RPCs must record code="Internal" in observability metrics
	// (proving Recovery runs innermost inside custom WithUnaryInterceptors / WithStreamInterceptors).
	var dummy grpc_health_v1.HealthCheckResponse
	_ = conn.Invoke(ctx, "/gmsf.test.Echo/PanicUnary", &grpc_health_v1.HealthCheckRequest{}, &dummy)
	st, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/gmsf.test.Echo/PanicStream")
	if err == nil {
		_ = st.RecvMsg(&dummy)
	}
	_ = conn.Close()

	mRec := &bytes.Buffer{}
	rw := &simpleRespRecorder{body: mRec, hdr: make(http.Header)}
	metrics.Handler().ServeHTTP(rw, mustGetReq("/metrics"))
	if !strings.Contains(mRec.String(), `gmsf_grpc_requests_total{code="Internal",method="/gmsf.test.Echo/PanicUnary",rpc_type="unary"} 1`) ||
		!strings.Contains(mRec.String(), `gmsf_grpc_requests_total{code="Internal",method="/gmsf.test.Echo/PanicStream",rpc_type="stream"} 1`) {
		_ = srv.Stop(context.Background())
		t.Fatalf("expected Internal panic metrics for unary & stream RPCs, got:\n%s", mRec.String())
	}

	// Stop server, then verify attempting to Start a stopped Server fails explicitly.
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := srv.Start(context.Background()); err == nil {
		t.Fatal("expected Start after Stop to return an error")
	}
}

type simpleRespRecorder struct {
	hdr    http.Header
	body   *bytes.Buffer
	status int
}

func (r *simpleRespRecorder) Header() http.Header         { return r.hdr }
func (r *simpleRespRecorder) Write(p []byte) (int, error) { return r.body.Write(p) }
func (r *simpleRespRecorder) WriteHeader(code int)        { r.status = code }

func mustGetReq(target string) *http.Request {
	req, _ := http.NewRequest(http.MethodGet, target, nil)
	return req
}
