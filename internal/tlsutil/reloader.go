package tlsutil

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
)

const defaultReloadDebounce = 100 * time.Millisecond

// CertReloader loads a TLS certificate/key pair (and optional client CA bundle)
// and supports lock-free reads via GetCertificate and ClientCAs, fsnotify-driven
// disk hot-reloading (including symlink swaps), and live file-path switching via
// SetPaths / SetFiles. Invalid reloads log an error and preserve the last-known-good state.
type CertReloader struct {
	logger   *slog.Logger
	debounce time.Duration
	onReload func()

	cert     atomic.Pointer[tls.Certificate]
	caPool   atomic.Pointer[x509.CertPool]
	reloadMu sync.Mutex
	certFile string
	keyFile  string
	caFile   string

	watchMu   sync.Mutex
	watchStop context.CancelFunc
	watchDone chan struct{}
}

// NewCertReloader loads the initial X.509 keypair and returns a ready CertReloader.
func NewCertReloader(certFile, keyFile string, logger *slog.Logger) (*CertReloader, error) {
	return NewCertReloaderWithCA(certFile, keyFile, "", logger, nil)
}

// NewCertReloaderWithCA loads the initial X.509 keypair and optional PEM CA bundle,
// invoking onReload (if non-nil) whenever files reload successfully.
func NewCertReloaderWithCA(certFile, keyFile, caFile string, logger *slog.Logger, onReload func()) (*CertReloader, error) {
	if strings.TrimSpace(certFile) == "" || strings.TrimSpace(keyFile) == "" {
		return nil, errors.New("tlsutil: cert_file and key_file must not be empty")
	}
	r := &CertReloader{
		certFile: certFile,
		keyFile:  keyFile,
		caFile:   strings.TrimSpace(caFile),
		logger:   logger,
		debounce: defaultReloadDebounce,
		onReload: onReload,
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

// Files returns the currently configured certificate, key, and optional CA file paths.
func (r *CertReloader) Files() (certFile, keyFile, caFile string) {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()
	return r.certFile, r.keyFile, r.caFile
}

// GetCertificate satisfies tls.Config.GetCertificate with lock-free atomic reads.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c := r.cert.Load()
	if c == nil {
		return nil, errors.New("tlsutil: no certificate loaded")
	}
	return c, nil
}

// ClientCAs returns the most recently loaded client CA pool (or nil when no CA file is configured).
func (r *CertReloader) ClientCAs() *x509.CertPool {
	return r.caPool.Load()
}

// Reload re-reads certFile, keyFile, and optional caFile from disk and atomically
// swaps the active TLS material. On error, all previously loaded TLS material remains active.
func (r *CertReloader) Reload() error {
	_, err := r.reloadWithPath()
	return err
}

func loadCertAndCA(certFile, keyFile, caFile string) (*tls.Certificate, *x509.CertPool, error) {
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("tlsutil: load keypair (%q, %q): %w", certFile, keyFile, err)
	}
	var pool *x509.CertPool
	if strings.TrimSpace(caFile) != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, nil, fmt.Errorf("tlsutil: read CA file %q: %w", caFile, err)
		}
		pool = x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, nil, fmt.Errorf("tlsutil: parse CA file %q: no valid PEM certificates found", caFile)
		}
	}
	return &pair, pool, nil
}

func (r *CertReloader) reloadWithPath() (string, error) {
	r.reloadMu.Lock()
	pair, pool, err := loadCertAndCA(r.certFile, r.keyFile, r.caFile)
	if err != nil {
		certPath := r.certFile
		r.reloadMu.Unlock()
		return certPath, err
	}
	r.cert.Store(pair)
	r.caPool.Store(pool)
	certPath := r.certFile
	r.reloadMu.Unlock()

	return certPath, nil
}

// SetPaths atomically switches the certificate and key file paths (preserving any
// configured CA file path), validating and loading the new X.509 keypair first and
// migrating the background fsnotify watcher if active.
func (r *CertReloader) SetPaths(certFile, keyFile string) error {
	_, _, caFile := r.Files()
	return r.SetFiles(certFile, keyFile, caFile)
}

// SetFiles atomically switches the certificate, key, and optional CA file paths,
// validating all files first and migrating the background fsnotify watcher if active.
// On error, the previous paths, TLS material, and watcher remain active.
func (r *CertReloader) SetFiles(certFile, keyFile, caFile string) error {
	if strings.TrimSpace(certFile) == "" || strings.TrimSpace(keyFile) == "" {
		return errors.New("tlsutil: cert_file and key_file must not be empty")
	}
	caFile = strings.TrimSpace(caFile)

	r.watchMu.Lock()
	defer r.watchMu.Unlock()

	r.reloadMu.Lock()
	sameFiles := certFile == r.certFile && keyFile == r.keyFile && caFile == r.caFile
	r.reloadMu.Unlock()
	if sameFiles {
		return r.Reload()
	}

	pair, pool, err := loadCertAndCA(certFile, keyFile, caFile)
	if err != nil {
		return err
	}

	if r.watchStop != nil {
		watcher, absFiles, watchErr := newFilesWatcher(certFile, keyFile, caFile)
		if watchErr != nil {
			return watchErr
		}

		oldCancel := r.watchStop
		oldDone := r.watchDone

		r.reloadMu.Lock()
		r.certFile = certFile
		r.keyFile = keyFile
		r.caFile = caFile
		r.cert.Store(pair)
		r.caPool.Store(pool)
		r.reloadMu.Unlock()

		oldCancel()
		<-oldDone

		watchCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		r.watchStop = cancel
		r.watchDone = done
		go r.watchLoop(watchCtx, watcher, absFiles, done)
		return nil
	}

	r.reloadMu.Lock()
	r.certFile = certFile
	r.keyFile = keyFile
	r.caFile = caFile
	r.cert.Store(pair)
	r.caPool.Store(pool)
	r.reloadMu.Unlock()

	return nil
}

func newFilesWatcher(paths ...string) (*fsnotify.Watcher, []string, error) {
	var absFiles []string
	dirs := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return nil, nil, fmt.Errorf("tlsutil: resolve path %q: %w", p, err)
		}
		absFiles = append(absFiles, abs)
		dirs[filepath.Dir(abs)] = struct{}{}
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, nil, fmt.Errorf("tlsutil: create watcher: %w", err)
	}

	for dir := range dirs {
		if err := watcher.Add(dir); err != nil {
			_ = watcher.Close()
			return nil, nil, fmt.Errorf("tlsutil: watch dir %q: %w", dir, err)
		}
	}
	return watcher, absFiles, nil
}

// Start launches the background fsnotify watcher for configured TLS files.
func (r *CertReloader) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.watchMu.Lock()
	defer r.watchMu.Unlock()
	if r.watchStop != nil {
		return nil
	}

	certFile, keyFile, caFile := r.Files()
	watcher, absFiles, err := newFilesWatcher(certFile, keyFile, caFile)
	if err != nil {
		return err
	}

	watchCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.watchStop = cancel
	r.watchDone = done

	go r.watchLoop(watchCtx, watcher, absFiles, done)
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

func isRelevantTLSFileEvent(evName string, absFiles []string) bool {
	evBase := filepath.Base(evName)
	for _, absPath := range absFiles {
		if evBase == filepath.Base(absPath) {
			return true
		}
		fi, err := os.Lstat(absPath)
		if err != nil || (fi.Mode()&os.ModeSymlink == 0) {
			continue
		}
		if strings.HasPrefix(evBase, "..") {
			return true
		}
		target, err := os.Readlink(absPath)
		if err != nil || target == "" {
			continue
		}
		cleanTarget := filepath.Clean(target)
		if evBase == filepath.Base(cleanTarget) ||
			strings.HasPrefix(cleanTarget, evBase+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func (r *CertReloader) watchLoop(ctx context.Context, watcher *fsnotify.Watcher, absFiles []string, done chan struct{}) {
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
			if isRelevantTLSFileEvent(ev.Name, absFiles) {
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
			} else {
				if r.onReload != nil {
					r.onReload()
				}
				if r.logger != nil {
					r.logger.Info("tls certificate reloaded", "cert_file", certPath)
				}
			}
		}
	}
}
