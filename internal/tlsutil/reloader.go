package tlsutil

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
)

const defaultReloadDebounce = 100 * time.Millisecond

// CertReloader loads a TLS certificate/key pair and supports lock-free reads
// via GetCertificate, fsnotify-driven disk hot-reloading, and live file-path
// switching via SetPaths. Invalid reloads log an error and preserve the
// last-known-good certificate.
type CertReloader struct {
	logger   *slog.Logger
	debounce time.Duration

	cert     atomic.Pointer[tls.Certificate]
	reloadMu sync.Mutex
	certFile string
	keyFile  string

	watchMu   sync.Mutex
	watchStop context.CancelFunc
	watchDone chan struct{}
}

// NewCertReloader loads the initial X.509 keypair and returns a ready CertReloader.
func NewCertReloader(certFile, keyFile string, logger *slog.Logger) (*CertReloader, error) {
	if strings.TrimSpace(certFile) == "" || strings.TrimSpace(keyFile) == "" {
		return nil, errors.New("tlsutil: cert_file and key_file must not be empty")
	}
	r := &CertReloader{
		certFile: certFile,
		keyFile:  keyFile,
		logger:   logger,
		debounce: defaultReloadDebounce,
	}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// Paths returns the currently configured certificate and key file paths.
func (r *CertReloader) Paths() (certFile, keyFile string) {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	return r.certFile, r.keyFile
}

// GetCertificate satisfies tls.Config.GetCertificate with lock-free atomic reads.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c := r.cert.Load()
	if c == nil {
		return nil, errors.New("tlsutil: no certificate loaded")
	}
	return c, nil
}

// Reload re-reads certFile and keyFile from disk and atomically swaps the active keypair.
// On error, the previously loaded certificate remains active.
func (r *CertReloader) Reload() error {
	_, err := r.reloadWithPath()
	return err
}

func (r *CertReloader) reloadWithPath() (string, error) {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	pair, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		return r.certFile, fmt.Errorf("tlsutil: load keypair (%q, %q): %w", r.certFile, r.keyFile, err)
	}
	r.cert.Store(&pair)
	return r.certFile, nil
}

// SetPaths atomically switches the certificate and key file paths, validating
// and loading the new X.509 keypair first and migrating the background fsnotify
// watcher if active. On error, the previous paths, certificate, and watcher remain active.
func (r *CertReloader) SetPaths(certFile, keyFile string) error {
	if strings.TrimSpace(certFile) == "" || strings.TrimSpace(keyFile) == "" {
		return errors.New("tlsutil: cert_file and key_file must not be empty")
	}

	r.watchMu.Lock()
	defer r.watchMu.Unlock()

	r.reloadMu.Lock()
	samePaths := certFile == r.certFile && keyFile == r.keyFile
	r.reloadMu.Unlock()
	if samePaths {
		return r.Reload()
	}

	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return fmt.Errorf("tlsutil: load keypair (%q, %q): %w", certFile, keyFile, err)
	}

	if r.watchStop != nil {
		watcher, certBase, keyBase, watchErr := newPairWatcher(certFile, keyFile)
		if watchErr != nil {
			return watchErr
		}

		oldCancel := r.watchStop
		oldDone := r.watchDone

		r.reloadMu.Lock()
		r.certFile = certFile
		r.keyFile = keyFile
		r.cert.Store(&pair)
		r.reloadMu.Unlock()

		oldCancel()
		<-oldDone

		watchCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		r.watchStop = cancel
		r.watchDone = done
		go r.watchLoop(watchCtx, watcher, certBase, keyBase, done)
		return nil
	}

	r.reloadMu.Lock()
	r.certFile = certFile
	r.keyFile = keyFile
	r.cert.Store(&pair)
	r.reloadMu.Unlock()
	return nil
}

func newPairWatcher(certFile, keyFile string) (*fsnotify.Watcher, string, string, error) {
	certAbs, err := filepath.Abs(certFile)
	if err != nil {
		return nil, "", "", fmt.Errorf("tlsutil: resolve cert path: %w", err)
	}
	keyAbs, err := filepath.Abs(keyFile)
	if err != nil {
		return nil, "", "", fmt.Errorf("tlsutil: resolve key path: %w", err)
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, "", "", fmt.Errorf("tlsutil: create watcher: %w", err)
	}

	dirs := map[string]struct{}{
		filepath.Dir(certAbs): {},
		filepath.Dir(keyAbs):  {},
	}
	for dir := range dirs {
		if err := watcher.Add(dir); err != nil {
			_ = watcher.Close()
			return nil, "", "", fmt.Errorf("tlsutil: watch dir %q: %w", dir, err)
		}
	}
	return watcher, filepath.Base(certAbs), filepath.Base(keyAbs), nil
}

// Start launches the background fsnotify watcher for certFile and keyFile.
func (r *CertReloader) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.watchMu.Lock()
	defer r.watchMu.Unlock()
	if r.watchStop != nil {
		return nil
	}

	certFile, keyFile := r.Paths()
	watcher, certBase, keyBase, err := newPairWatcher(certFile, keyFile)
	if err != nil {
		return err
	}

	watchCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.watchStop = cancel
	r.watchDone = done

	go r.watchLoop(watchCtx, watcher, certBase, keyBase, done)
	return nil
}

// Stop terminates the background watcher and waits until exit or ctx expiration.
func (r *CertReloader) Stop(ctx context.Context) error {
	r.watchMu.Lock()
	cancel := r.watchStop
	done := r.watchDone
	r.watchStop = nil
	r.watchDone = nil
	r.watchMu.Unlock()

	if cancel == nil || done == nil {
		return nil
	}
	cancel()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *CertReloader) watchLoop(ctx context.Context, watcher *fsnotify.Watcher, certBase, keyBase string, done chan struct{}) {
	defer close(done)
	defer func() { _ = watcher.Close() }()

	var timer *time.Timer
	var timerCh <-chan time.Time
	resetTimer := func() {
		if timer == nil {
			timer = time.NewTimer(r.debounce)
			timerCh = timer.C
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(r.debounce)
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-watcher.Events:
			if !ok {
				return
			}
			base := filepath.Base(ev.Name)
			if base == certBase || base == keyBase || strings.HasPrefix(base, "..") {
				if ev.Has(fsnotify.Write) || ev.Has(fsnotify.Create) || ev.Has(fsnotify.Rename) {
					resetTimer()
				}
			}
		case err, ok := <-watcher.Errors:
			if !ok {
				return
			}
			if r.logger != nil {
				r.logger.Error("tls watcher error", "error", err)
			}
		case <-timerCh:
			timer = nil
			timerCh = nil
			if certPath, err := r.reloadWithPath(); err != nil {
				if r.logger != nil {
					r.logger.Error("tls certificate reload failed; keeping last-known-good certificate", "error", err)
				}
			} else if r.logger != nil {
				r.logger.Info("tls certificate reloaded", "cert_file", certPath)
			}
		}
	}
}
