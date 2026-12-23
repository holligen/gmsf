package gmsftest

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// FreeAddr reserves an ephemeral loopback TCP address ("127.0.0.1:<port>"),
// closes the temporary listener, and returns the address string.
//
// Tip: When testing gmsf HTTP or gRPC servers directly, prefer configuring
// Addr: "127.0.0.1:0" and reading srv.Addr() after StartApp to avoid any port
// reuse window. Use FreeAddr when an address must be written into a config file
// prior to starting the service.
func FreeAddr(tb testing.TB) string {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("gmsftest.FreeAddr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// FreePort reserves an ephemeral loopback TCP port, closes the temporary
// listener, and returns the port number.
func FreePort(tb testing.TB) int {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("gmsftest.FreePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// HTTPClientOption configures a test HTTPClient.
type HTTPClientOption func(*httpClientOptions)

type httpClientOptions struct {
	tlsConfig *tls.Config
	timeout   time.Duration
}

// WithHTTPTLS configures TLS for the test HTTPClient and defaults bare host:port
// addresses to the "https://" scheme.
func WithHTTPTLS(cfg *tls.Config) HTTPClientOption {
	return func(o *httpClientOptions) {
		o.tlsConfig = cfg
	}
}

// WithHTTPTimeout sets the request timeout on the underlying *http.Client (default 5s).
func WithHTTPTimeout(d time.Duration) HTTPClientOption {
	return func(o *httpClientOptions) {
		if d > 0 {
			o.timeout = d
		}
	}
}

// HTTPClient wraps *http.Client with base-URL resolution and JSON assertion
// helpers tailored for integration testing gmsf HTTP endpoints.
type HTTPClient struct {
	tb      testing.TB
	baseURL string
	client  *http.Client
}

// NewHTTPClient creates an HTTPClient targeting addrOrURL (for example
// httpSrv.Addr() such as "127.0.0.1:54321" or "http://127.0.0.1:54321").
// Idle connections are automatically closed during tb.Cleanup.
func NewHTTPClient(tb testing.TB, addrOrURL string, opts ...HTTPClientOption) *HTTPClient {
	tb.Helper()
	cfg := httpClientOptions{
		timeout: 5 * time.Second,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	base := strings.TrimRight(strings.TrimSpace(addrOrURL), "/")
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		scheme := "http://"
		if cfg.tlsConfig != nil {
			scheme = "https://"
		}
		base = scheme + base
	}

	transport := &http.Transport{
		TLSClientConfig: cfg.tlsConfig,
	}
	stdClient := &http.Client{
		Timeout:   cfg.timeout,
		Transport: transport,
	}

	tb.Cleanup(func() {
		stdClient.CloseIdleConnections()
	})

	return &HTTPClient{
		tb:      tb,
		baseURL: base,
		client:  stdClient,
	}
}

// BaseURL returns the normalized base URL (without trailing slash).
func (c *HTTPClient) BaseURL() string {
	return c.baseURL
}

// URL resolves a relative path (such as "/readyz" or "api/orders") against BaseURL.
func (c *HTTPClient) URL(path string) string {
	if strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://") {
		return path
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return c.baseURL + path
}

// StdClient returns the underlying *http.Client.
func (c *HTTPClient) StdClient() *http.Client {
	return c.client
}

// Do executes req using the underlying *http.Client, failing tb on transport errors.
func (c *HTTPClient) Do(req *http.Request) *http.Response {
	c.tb.Helper()
	resp, err := c.client.Do(req)
	if err != nil {
		c.tb.Fatalf("gmsftest.HTTPClient.Do(%s %s): %v", req.Method, req.URL, err)
	}
	return resp
}

// Get performs an HTTP GET against path and returns the response.
// Callers are responsible for closing resp.Body (unless using GetJSON / PostJSON).
func (c *HTTPClient) Get(ctx context.Context, path string) *http.Response {
	c.tb.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL(path), nil)
	if err != nil {
		c.tb.Fatalf("gmsftest.HTTPClient.Get(%s): %v", path, err)
	}
	return c.Do(req)
}

// GetJSON performs an HTTP GET against path, decodes the JSON response body into
// dst (when dst != nil), closes resp.Body, and returns the *http.Response for
// status/header inspection.
func (c *HTTPClient) GetJSON(ctx context.Context, path string, dst any) *http.Response {
	c.tb.Helper()
	resp := c.Get(ctx, path)
	defer func() { _ = resp.Body.Close() }()
	decodeJSONBody(c.tb, "GET", path, resp.Body, dst)
	return resp
}

// PostJSON marshals body as JSON, sends an HTTP POST to path, decodes any JSON
// response into dst (when dst != nil), closes resp.Body, and returns the
// *http.Response for status/header inspection.
func (c *HTTPClient) PostJSON(ctx context.Context, path string, body any, dst any) *http.Response {
	c.tb.Helper()
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			c.tb.Fatalf("gmsftest.HTTPClient.PostJSON(%s) marshal: %v", path, err)
		}
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL(path), reader)
	if err != nil {
		c.tb.Fatalf("gmsftest.HTTPClient.PostJSON(%s): %v", path, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp := c.Do(req)
	defer func() { _ = resp.Body.Close() }()
	decodeJSONBody(c.tb, "POST", path, resp.Body, dst)
	return resp
}

func decodeJSONBody(tb testing.TB, method, path string, r io.Reader, dst any) {
	tb.Helper()
	raw, err := io.ReadAll(r)
	if err != nil {
		tb.Fatalf("gmsftest.HTTPClient %s %s read body: %v", method, path, err)
	}
	if dst == nil || len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		tb.Fatalf("gmsftest.HTTPClient %s %s decode JSON (%s): %v", method, path, fmt.Sprintf("%q", string(raw)), err)
	}
}

// DialGRPC creates an insecure *grpc.ClientConn targeting addr (such as
// grpcSrv.Addr()) and registers tb.Cleanup to close the connection.
func DialGRPC(tb testing.TB, addr string, opts ...grpc.DialOption) *grpc.ClientConn {
	tb.Helper()
	dialOpts := make([]grpc.DialOption, 0, len(opts)+1)
	dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	dialOpts = append(dialOpts, opts...)

	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		tb.Fatalf("gmsftest.DialGRPC(%s): %v", addr, err)
	}
	tb.Cleanup(func() {
		_ = conn.Close()
	})
	return conn
}

// DialGRPCTLS creates a TLS-enabled *grpc.ClientConn targeting addr using tlsCfg
// and registers tb.Cleanup to close the connection.
func DialGRPCTLS(tb testing.TB, addr string, tlsCfg *tls.Config, opts ...grpc.DialOption) *grpc.ClientConn {
	tb.Helper()
	dialOpts := make([]grpc.DialOption, 0, len(opts)+1)
	dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	dialOpts = append(dialOpts, opts...)

	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		tb.Fatalf("gmsftest.DialGRPCTLS(%s): %v", addr, err)
	}
	tb.Cleanup(func() {
		_ = conn.Close()
	})
	return conn
}
