package http_test

import (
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

	"github.com/holligen/gmsf"
	"github.com/holligen/gmsf/health"
	"github.com/holligen/gmsf/middleware"
	"github.com/holligen/gmsf/observability"
	httptransport "github.com/holligen/gmsf/transport/http"
)

func TestHTTPServerWithAppHealthDrainLifecycle(t *testing.T) {
	reg := health.New()
	cfg := httptransport.DefaultConfig()
	cfg.Addr = "127.0.0.1:0"

	srv, err := httptransport.New(
		cfg,
		httptransport.WithLogger(slog.New(slog.DiscardHandler)),
		httptransport.WithMiddleware(
			middleware.RequestID(""),
			middleware.Recovery(slog.New(slog.DiscardHandler)),
		),
	)
	if err != nil {
		t.Fatalf("New server failed: %v", err)
	}
	reg.RegisterRoutes(srv.Mux())
	srv.Mux().HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("pong"))
	})

	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	stoppingCh := make(chan struct{})

	svc := gmsf.New(
		gmsf.WithName("http-health-test"),
		gmsf.WithLogger(slog.New(slog.DiscardHandler)),
		gmsf.WithDisableCLI(),
		gmsf.WithHealth(reg),
		gmsf.WithDrainDelay(150*time.Millisecond),
		gmsf.WithComponents(srv),
		gmsf.WithOnReady(func() { close(readyCh) }),
		gmsf.WithOnStopping(func() { close(stoppingCh) }),
	)

	runDone := make(chan error, 1)
	go func() {
		runDone <- svc.Run(ctx)
	}()

	select {
	case <-readyCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for service ready")
	}

	baseURL := "http://" + srv.Addr()
	client := &http.Client{Timeout: 2 * time.Second}

	// Verify /readyz is 200 and /ping responds while ready.
	resp, err := client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/readyz status = %d, want 200", resp.StatusCode)
	}

	resp, err = client.Get(baseURL + "/ping")
	if err != nil {
		t.Fatalf("GET /ping failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get(middleware.DefaultRequestIDHeader) == "" {
		t.Fatalf("/ping unexpected status=%d reqID=%q", resp.StatusCode, resp.Header.Get(middleware.DefaultRequestIDHeader))
	}

	// Trigger shutdown: during DrainDelay, /readyz must flip to 503 while server is still serving.
	cancel()
	<-stoppingCh

	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz during drain failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz during drain status = %d, want 503", resp.StatusCode)
	}

	if err := <-runDone; err != nil {
		t.Fatalf("svc.Run returned error: %v", err)
	}
}

func TestHTTPSTLSKeypairHotReload(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")

	writeSelfSignedCert(t, certPath, keyPath, "cert-v1")

	cfg := httptransport.DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.TLS = httptransport.TLSConfig{
		Enabled:  true,
		CertFile: certPath,
		KeyFile:  keyPath,
	}

	srv, err := httptransport.New(cfg, httptransport.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatalf("New TLS server failed: %v", err)
	}
	srv.Mux().HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("tls-ok"))
	})

	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Stop(stopCtx); err != nil {
			t.Errorf("Stop failed: %v", err)
		}
	}()

	getPeerCN := func() string {
		tr := &http.Transport{
			ForceAttemptHTTP2: true,
			TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // self-signed test cert
		}
		defer tr.CloseIdleConnections()
		c := &http.Client{Transport: tr, Timeout: 2 * time.Second}
		resp, err := c.Get("https://" + srv.Addr() + "/hello")
		if err != nil {
			t.Fatalf("HTTPS GET failed: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.ProtoMajor != 2 {
			t.Fatalf("expected HTTP/2 over TLS, got %s (ALPN=%q)", resp.Proto, resp.TLS.NegotiatedProtocol)
		}
		if resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 {
			t.Fatal("missing peer certificate")
		}
		return resp.TLS.PeerCertificates[0].Subject.CommonName
	}

	if cn := getPeerCN(); cn != "cert-v1" {
		t.Fatalf("initial cert CN = %q, want cert-v1", cn)
	}

	// Atomically swap cert & key to cert-v2.
	tmpCert := filepath.Join(dir, "server.crt.tmp")
	tmpKey := filepath.Join(dir, "server.key.tmp")
	writeSelfSignedCert(t, tmpCert, tmpKey, "cert-v2")
	if err := os.Rename(tmpCert, certPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpKey, keyPath); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if getPeerCN() == "cert-v2" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if cn := getPeerCN(); cn != "cert-v2" {
		t.Fatalf("reloaded cert CN = %q, want cert-v2", cn)
	}

	// Corrupt cert file: must preserve last-known-good cert-v2.
	if err := os.WriteFile(certPath, []byte("not-a-pem-cert"), 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if cn := getPeerCN(); cn != "cert-v2" {
		t.Fatalf("expected last-known-good cert-v2 after corrupt write, got %q", cn)
	}

	// Reconfigure to a brand-new cert/key path in a different directory while server is running.
	dir2 := t.TempDir()
	certPath3 := filepath.Join(dir2, "rotated.crt")
	keyPath3 := filepath.Join(dir2, "rotated.key")
	writeSelfSignedCert(t, certPath3, keyPath3, "cert-v3-newpath")

	nextCfg := srv.Config()
	nextCfg.TLS.CertFile = certPath3
	nextCfg.TLS.KeyFile = keyPath3
	if err := srv.Reconfigure(nextCfg); err != nil {
		t.Fatalf("Reconfigure new TLS paths: %v", err)
	}
	if cn := getPeerCN(); cn != "cert-v3-newpath" {
		t.Fatalf("cert CN after path Reconfigure = %q, want cert-v3-newpath", cn)
	}

	// Verify disk watcher migrated to dir2 by updating certPath3 in-place to cert-v4.
	tmpCert4 := filepath.Join(dir2, "rotated.crt.tmp")
	tmpKey4 := filepath.Join(dir2, "rotated.key.tmp")
	writeSelfSignedCert(t, tmpCert4, tmpKey4, "cert-v4-watched")
	if err := os.Rename(tmpCert4, certPath3); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpKey4, keyPath3); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if getPeerCN() == "cert-v4-watched" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if cn := getPeerCN(); cn != "cert-v4-watched" {
		t.Fatalf("expected migrated watcher to reload cert-v4-watched, got %q", cn)
	}

	// Invalid path Reconfigure must fail and preserve cert-v4-watched.
	badTLS := srv.Config()
	badTLS.TLS.CertFile = filepath.Join(dir2, "nonexistent.crt")
	if err := srv.Reconfigure(badTLS); err == nil {
		t.Fatal("expected error for nonexistent cert_file")
	}
	if cn := getPeerCN(); cn != "cert-v4-watched" {
		t.Fatalf("expected cert-v4-watched preserved after failed Reconfigure, got %q", cn)
	}

	// Changing immutable Addr while running returns RestartRequiredFields().
	addrChanged := srv.Config()
	addrChanged.Addr = "127.0.0.1:9999"
	err = srv.Reconfigure(addrChanged)
	var rr interface{ RestartRequiredFields() []string }
	if !errors.As(err, &rr) || len(rr.RestartRequiredFields()) != 1 || rr.RestartRequiredFields()[0] != "addr" {
		t.Fatalf("expected RestartRequiredFields=[addr], got err=%v", err)
	}
}

func writeSelfSignedCert(t *testing.T, certPath, keyPath, commonName string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})

	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := os.WriteFile(certPath, certPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPDisableTimeoutsAndMatchedRoutePreservedOnPanic(t *testing.T) {
	t.Parallel()

	metrics := observability.NewMetrics(observability.WithDisableGoCollector())
	cfg := httptransport.DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.WriteTimeout = httptransport.DisableTimeout
	cfg.ReadTimeout = -5 * time.Second // any negative value normalizes to DisableTimeout

	srv, err := httptransport.New(
		cfg,
		httptransport.WithLogger(slog.New(slog.DiscardHandler)),
		httptransport.WithMiddleware(
			observability.HTTPMiddleware(metrics, nil, nil),
			middleware.Recovery(slog.New(slog.DiscardHandler)),
		),
	)
	if err != nil {
		t.Fatalf("New with disabled timeouts: %v", err)
	}
	if srv.Config().WriteTimeout != httptransport.DisableTimeout || srv.Config().ReadTimeout != httptransport.DisableTimeout {
		t.Fatalf("expected negative timeouts to normalize to DisableTimeout, got %+v", srv.Config())
	}

	metrics.RegisterRoutes(srv.Mux())
	srv.Mux().HandleFunc("GET /orders/{id}", func(http.ResponseWriter, *http.Request) {
		panic("handler crash")
	})

	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(context.Background()) }()

	resp, err := http.Get("http://" + srv.Addr() + "/orders/42")
	if err != nil {
		t.Fatalf("GET /orders/42: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", resp.StatusCode)
	}

	mResp, err := http.Get("http://" + srv.Addr() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	body, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if !strings.Contains(string(body), `gmsf_http_requests_total{method="GET",route="/orders/{id}",status="500"} 1`) {
		t.Fatalf("expected panic 500 metric to preserve matched route \"/orders/{id}\", got:\n%s", string(body))
	}
}
