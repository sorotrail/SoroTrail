package config

import (
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newRefreshReloader creates a CertReloader over a valid server cert pair and
// CA bundle, with logging silenced.
func newRefreshReloader(t *testing.T) (r *CertReloader, pki *testPKI, certFile, keyFile string) {
	t.Helper()
	pki = newTestPKI(t, "refresh-ca")
	now := time.Now()
	certFile, keyFile = pki.issueCert(t, "server", "server-v1", "",
		now.Add(-time.Hour), now.Add(7*24*time.Hour), true)
	r, err := NewCertReloader(certFile, keyFile, pki.caFile, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return r, pki, certFile, keyFile
}

// bumpFileMtime moves a file's modification time forward so a change is
// detected even when the new contents are the same byte length.
func bumpFileMtime(t *testing.T, path string) {
	t.Helper()
	future := time.Now().Add(2 * time.Second)
	require.NoError(t, os.Chtimes(path, future, future))
}

func TestCertReloader_RefreshIfChanged(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name   string
		mutate func(t *testing.T, pki *testPKI, certFile, keyFile string)
		check  func(t *testing.T, r *CertReloader, beforeCert *tls.Certificate, beforePool *x509.CertPool)
	}{
		{
			name:   "unchanged files keep the active material",
			mutate: nil,
			check: func(t *testing.T, r *CertReloader, beforeCert *tls.Certificate, beforePool *x509.CertPool) {
				t.Helper()
				got, err := r.GetCertificate(nil)
				require.NoError(t, err)
				assert.Same(t, beforeCert, got, "an unchanged certificate must not be reloaded")
				assert.Same(t, beforePool, r.CAPool(), "an unchanged CA bundle must not be reloaded")
			},
		},
		{
			name: "rotated certificate and key are reloaded",
			mutate: func(t *testing.T, pki *testPKI, certFile, keyFile string) {
				t.Helper()
				cert2, key2 := pki.issueCert(t, "rotated", "server-v2", "",
					now.Add(-time.Hour), now.Add(60*24*time.Hour), true)
				cert2Bytes, err := os.ReadFile(cert2)
				require.NoError(t, err)
				key2Bytes, err := os.ReadFile(key2)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(certFile, cert2Bytes, 0o600))
				require.NoError(t, os.WriteFile(keyFile, key2Bytes, 0o600))
				bumpFileMtime(t, certFile)
				bumpFileMtime(t, keyFile)
			},
			check: func(t *testing.T, r *CertReloader, beforeCert *tls.Certificate, beforePool *x509.CertPool) {
				t.Helper()
				got, err := r.GetCertificate(nil)
				require.NoError(t, err)
				assert.NotSame(t, beforeCert, got, "the rotated certificate must replace the old one")
				assert.Equal(t, "server-v2", got.Leaf.Subject.CommonName)
				assert.InDelta(t, 60.0, r.DaysToExpiry(now), 0.2)
				assert.Same(t, beforePool, r.CAPool(), "an unchanged CA bundle must not be reloaded")
			},
		},
		{
			name: "rotated CA bundle is reloaded",
			mutate: func(t *testing.T, pki *testPKI, certFile, keyFile string) {
				t.Helper()
				other := newTestPKI(t, "refresh-ca-2")
				require.NoError(t, os.WriteFile(pki.caFile, other.caPEM, 0o600))
				bumpFileMtime(t, pki.caFile)
			},
			check: func(t *testing.T, r *CertReloader, beforeCert *tls.Certificate, beforePool *x509.CertPool) {
				t.Helper()
				pool := r.CAPool()
				require.NotNil(t, pool)
				assert.NotSame(t, beforePool, pool, "the rotated CA bundle must replace the old pool")
				assert.False(t, pool.Equal(beforePool))
				got, err := r.GetCertificate(nil)
				require.NoError(t, err)
				assert.Same(t, beforeCert, got, "an unchanged certificate must not be reloaded")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, pki, certFile, keyFile := newRefreshReloader(t)
			r.mu.RLock()
			beforeCert, beforePool := r.activeCert, r.activePool
			r.mu.RUnlock()

			if tc.mutate != nil {
				tc.mutate(t, pki, certFile, keyFile)
			}

			require.NoError(t, r.RefreshIfChanged())
			tc.check(t, r, beforeCert, beforePool)
		})
	}
}

func TestCertReloader_RefreshIfChanged_ErrorsKeepLastGoodMaterial(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(t *testing.T, pki *testPKI, certFile, keyFile string)
		wantErr string
	}{
		{
			name: "missing certificate file",
			mutate: func(t *testing.T, _ *testPKI, certFile, _ string) {
				t.Helper()
				require.NoError(t, os.Remove(certFile))
			},
			wantErr: "stat TLS cert",
		},
		{
			name: "missing private key file",
			mutate: func(t *testing.T, _ *testPKI, _, keyFile string) {
				t.Helper()
				require.NoError(t, os.Remove(keyFile))
			},
			wantErr: "stat TLS key",
		},
		{
			name: "missing CA file",
			mutate: func(t *testing.T, pki *testPKI, _, _ string) {
				t.Helper()
				require.NoError(t, os.Remove(pki.caFile))
			},
			wantErr: "stat TLS CA file",
		},
		{
			name: "corrupt rotated certificate",
			mutate: func(t *testing.T, _ *testPKI, certFile, _ string) {
				t.Helper()
				require.NoError(t, os.WriteFile(certFile, []byte("not a pem"), 0o600))
				bumpFileMtime(t, certFile)
			},
			wantErr: "loading X.509 key pair",
		},
		{
			name: "invalid CA bundle",
			mutate: func(t *testing.T, pki *testPKI, _, _ string) {
				t.Helper()
				require.NoError(t, os.WriteFile(pki.caFile, []byte("not a pem"), 0o600))
				bumpFileMtime(t, pki.caFile)
			},
			wantErr: "contains no valid PEM certificates",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, pki, certFile, keyFile := newRefreshReloader(t)
			r.mu.RLock()
			beforeCert, beforePool := r.activeCert, r.activePool
			r.mu.RUnlock()

			tc.mutate(t, pki, certFile, keyFile)

			err := r.RefreshIfChanged()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)

			// The last valid material must stay active so handshakes keep working.
			r.mu.RLock()
			afterCert, afterPool := r.activeCert, r.activePool
			r.mu.RUnlock()
			assert.Same(t, beforeCert, afterCert, "a failed refresh must keep the last valid certificate")
			assert.Same(t, beforePool, afterPool, "a failed refresh must keep the last valid CA pool")

			got, err := r.GetCertificate(nil)
			require.NoError(t, err, "GetCertificate must still serve the last valid certificate")
			assert.Equal(t, "server-v1", got.Leaf.Subject.CommonName)
		})
	}
}

func TestCertReloader_RefreshIfChanged_NilReceiver(t *testing.T) {
	var r *CertReloader
	require.NoError(t, r.RefreshIfChanged(), "a nil reloader must be a safe no-op")
}
