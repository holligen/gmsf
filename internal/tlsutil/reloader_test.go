package tlsutil

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func generateTestCertAndCA(t *testing.T, cn string) (certPEM, keyPEM, caPEM []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn + "-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, caPEM
}

func TestCertReloaderWatchesCAFileSymlinksAndConcurrentSetFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	caPath := filepath.Join(dir, "ca.pem")

	cert1, key1, ca1 := generateTestCertAndCA(t, "v1")
	if err := os.WriteFile(certPath, cert1, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, key1, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, ca1, 0o600); err != nil {
		t.Fatal(err)
	}

	var reloadCount atomic.Int32
	r, err := NewCertReloaderWithCA(certPath, keyPath, caPath, nil, func() {
		reloadCount.Add(1)
	})
	if err != nil {
		t.Fatalf("NewCertReloaderWithCA: %v", err)
	}
	r.debounce = 25 * time.Millisecond

	if err := r.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = r.Stop(context.Background()) }()

	initialPool := r.ClientCAs()
	if initialPool == nil {
		t.Fatal("expected initial ClientCAs pool")
	}

	// Update ONLY ca.pem in place on disk; watcher must reload ClientCAs and fire onReload.
	_, _, ca2 := generateTestCertAndCA(t, "v2")
	if err := os.WriteFile(caPath, ca2, 0o600); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if reloadCount.Load() >= 1 && r.ClientCAs() != initialPool {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	rotatedPool := r.ClientCAs()
	if reloadCount.Load() < 1 || rotatedPool == initialPool {
		t.Fatalf("expected in-place CA update to reload ClientCAs; reloads=%d", reloadCount.Load())
	}

	// Corrupt ca.pem: must preserve last-known-good rotatedPool and server cert.
	if err := os.WriteFile(caPath, []byte("invalid-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if r.ClientCAs() != rotatedPool {
		t.Fatal("expected corrupt CA write to preserve last-known-good ClientCAs")
	}

	// Test direct symlink target update on non-Windows platforms.
	if runtime.GOOS != "windows" {
		symDir := t.TempDir()
		targetCert := filepath.Join(symDir, "real-cert.pem")
		targetKey := filepath.Join(symDir, "real-key.pem")
		linkCert := filepath.Join(symDir, "cert-link.pem")
		linkKey := filepath.Join(symDir, "key-link.pem")

		cA, kA, _ := generateTestCertAndCA(t, "sym-v1")
		if err := os.WriteFile(targetCert, cA, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(targetKey, kA, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("real-cert.pem", linkCert); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("real-key.pem", linkKey); err != nil {
			t.Fatal(err)
		}

		if err := r.SetFiles(linkCert, linkKey, ""); err != nil {
			t.Fatalf("SetFiles symlink: %v", err)
		}

		cB, kB, _ := generateTestCertAndCA(t, "sym-v2")
		if err := os.WriteFile(targetCert, cB, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(targetKey, kB, 0o600); err != nil {
			t.Fatal(err)
		}

		deadline = time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			cert, _ := r.GetCertificate(nil)
			if cert != nil && cert.Leaf != nil && cert.Leaf.Subject.CommonName == "sym-v2" {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		cert, _ := r.GetCertificate(nil)
		if cert == nil || cert.Leaf == nil || cert.Leaf.Subject.CommonName != "sym-v2" {
			t.Fatalf("expected symlink target edit to reload sym-v2, got %+v", cert)
		}
	}

	// Concurrent reads + Reload race check.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if _, err := r.GetCertificate(nil); err != nil {
					t.Errorf("GetCertificate: %v", err)
					return
				}
				_ = r.ClientCAs()
			}
		}()
	}
	for i := 0; i < 10; i++ {
		_ = r.Reload()
	}
	wg.Wait()
}
