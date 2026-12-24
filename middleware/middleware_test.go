package middleware

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/holligen/gmsf/logging"
)

func TestMiddlewareChainRequestIDAccessLogAndRecovery(t *testing.T) {
	var logBuf bytes.Buffer
	cfg := logging.DefaultConfig()
	cfg.Console.Format = "json"
	log, err := logging.New(cfg, logging.WithConsoleWriter(&logBuf))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = log.Close() }()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ok", func(w http.ResponseWriter, r *http.Request) {
		if RequestIDFromContext(r.Context()) == "" {
			t.Error("expected request ID in context")
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello"))
	})
	mux.HandleFunc("GET /panic", func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})

	handler := Chain(
		mux,
		RequestID(""),
		AccessLog(log.Slog()),
		Recovery(log.Slog()),
		Timeout(2*time.Second),
	)

	// 1. Normal request with generated request ID.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ok", nil)
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK || w.Body.String() != "hello" {
		t.Fatalf("unexpected /ok response: %d %q", w.Code, w.Body.String())
	}
	reqID := w.Header().Get(DefaultRequestIDHeader)
	if reqID == "" {
		t.Fatal("expected generated X-Request-ID header")
	}

	// Verify JSON access log includes request_id from logging.WithAttrs.
	var rec map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(logBuf.String())), &rec); err != nil {
		t.Fatalf("parse access log JSON: %v (%s)", err, logBuf.String())
	}
	if rec["request_id"] != reqID || rec["path"] != "/ok" {
		t.Fatalf("unexpected access log record: %+v", rec)
	}

	// 2. Panic request recovers cleanly with 500 and preserves incoming X-Request-ID.
	logBuf.Reset()
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/panic", nil)
	req.Header.Set(DefaultRequestIDHeader, "custom-id-42")
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on panic, got %d", w.Code)
	}
	if got := w.Header().Get(DefaultRequestIDHeader); got != "custom-id-42" {
		t.Fatalf("X-Request-ID = %q, want custom-id-42", got)
	}
	if !strings.Contains(logBuf.String(), "http handler panic recovered") {
		t.Fatalf("expected panic recovery log, got: %s", logBuf.String())
	}
}

func TestTimeoutMiddlewareAttachesDeadline(t *testing.T) {
	var hasDeadline bool
	h := Chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasDeadline = r.Context().Deadline()
		w.WriteHeader(http.StatusNoContent)
	}), Timeout(500*time.Millisecond))

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if !hasDeadline {
		t.Fatal("expected request context to have a deadline")
	}
}

func TestRequestIDValidationAbortHandler1xxAndMaxBodyBytes(t *testing.T) {
	var logBuf bytes.Buffer
	cfg := logging.DefaultConfig()
	cfg.Console.Format = "json"
	log, err := logging.New(cfg, logging.WithConsoleWriter(&logBuf))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = log.Close() }()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /upload", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		if _, err := io.ReadAll(r.Body); err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("GET /abort", func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	})

	handler := Chain(
		mux,
		RequestID(""),
		MaxBodyBytes(16),
		AccessLog(log.Slog()),
		Recovery(log.Slog()),
	)

	// 1. Oversized / control-char X-Request-ID is replaced, 103 Early Hints does not mask final 413 status,
	// and MaxBodyBytes caps body reads.
	for _, untrustedID := range []string{strings.Repeat("a", 200), "bad\x1b[31mid", "   "} {
		logBuf.Reset()
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader(strings.Repeat("x", 64)))
		req.Header.Set(DefaultRequestIDHeader, untrustedID)
		handler.ServeHTTP(w, req)

		gotID := w.Header().Get(DefaultRequestIDHeader)
		if gotID == untrustedID || len(gotID) != 32 {
			t.Fatalf("expected regenerated 32-char hex ID for %q, got %q", untrustedID, gotID)
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(logBuf.String())), &rec); err != nil {
			t.Fatalf("unmarshal access log: %v", err)
		}
		if int(rec["status"].(float64)) != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected final status 413 after 103 Early Hints, got %v", rec["status"])
		}
	}

	// 2. http.ErrAbortHandler must be re-panicked rather than swallowed by Recovery.
	logBuf.Reset()
	var panickedWith any
	func() {
		defer func() { panickedWith = recover() }()
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/abort", nil))
	}()
	if panickedWith != http.ErrAbortHandler {
		t.Fatalf("expected http.ErrAbortHandler re-panic, got %v", panickedWith)
	}
	if strings.Contains(logBuf.String(), "http handler panic recovered") {
		t.Fatalf("http.ErrAbortHandler should not log panic stack: %s", logBuf.String())
	}
}

func TestDynamicTimeoutFuncAndMaxBodyBytesFunc(t *testing.T) {
	timeoutDur := 500 * time.Millisecond
	maxBytes := int64(8)

	var sawDeadline bool
	h := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, sawDeadline = r.Context().Deadline()
			if _, err := io.ReadAll(r.Body); err != nil {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				return
			}
			w.WriteHeader(http.StatusOK)
		}),
		TimeoutFunc(func() time.Duration { return timeoutDur }),
		MaxBodyBytesFunc(func() int64 { return maxBytes }),
	)

	// 1. 12-byte body rejected at maxBytes=8, deadline attached.
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("123456789012")))
	if w.Code != http.StatusRequestEntityTooLarge || !sawDeadline {
		t.Fatalf("expected 413 with deadline, got code=%d deadline=%v", w.Code, sawDeadline)
	}

	// 2. Dynamically raise maxBytes to 32 and disable timeout (0); same payload succeeds without deadline.
	timeoutDur = 0
	maxBytes = 32
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("123456789012")))
	if w.Code != http.StatusOK || sawDeadline {
		t.Fatalf("expected 200 without deadline after dynamic update, got code=%d deadline=%v", w.Code, sawDeadline)
	}
}

type hijackableRecorder struct {
	*httptest.ResponseRecorder
	hijacked    bool
	wroteStatus int
}

func (h *hijackableRecorder) WriteHeader(code int) {
	h.wroteStatus = code
	h.ResponseRecorder.WriteHeader(code)
}

func (h *hijackableRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h.hijacked = true
	c1, c2 := net.Pipe()
	_ = c2.Close()
	return c1, bufio.NewReadWriter(bufio.NewReader(c1), bufio.NewWriter(c1)), nil
}

func TestStatusWriterFlusherHijackerAndPanicAfterHijack(t *testing.T) {
	t.Parallel()

	var flushed bool
	flushChain := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			f, ok := w.(http.Flusher)
			if !ok {
				t.Error("expected wrapped ResponseWriter to satisfy http.Flusher directly")
				return
			}
			f.Flush()
			flushed = true
		}),
		AccessLog(slog.New(slog.DiscardHandler)),
		Recovery(slog.New(slog.DiscardHandler)),
	)
	rec := httptest.NewRecorder()
	flushChain.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sse", nil))
	if !flushed || !rec.Flushed {
		t.Fatalf("expected direct http.Flusher assertion and flush propagation; flushed=%v rec.Flushed=%v", flushed, rec.Flushed)
	}

	// Hijack followed by panic must NOT attempt to write a 500 header to the hijacked writer.
	hijackChain := Chain(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("expected wrapped ResponseWriter to satisfy http.Hijacker directly")
				return
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Errorf("Hijack: %v", err)
				return
			}
			_ = conn.Close()
			panic("ws post-hijack panic")
		}),
		Recovery(slog.New(slog.DiscardHandler)),
	)
	hjRec := &hijackableRecorder{ResponseRecorder: httptest.NewRecorder()}
	hijackChain.ServeHTTP(hjRec, httptest.NewRequest(http.MethodGet, "/ws", nil))
	if !hjRec.hijacked || hjRec.wroteStatus == http.StatusInternalServerError {
		t.Fatalf("expected hijacked connection without 500 header write; hijacked=%v wroteStatus=%d", hjRec.hijacked, hjRec.wroteStatus)
	}
}
