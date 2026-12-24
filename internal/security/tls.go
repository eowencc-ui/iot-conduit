package security

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"iot-hub/internal/model"
)

type certMeta struct {
	subject           string
	issuer            string
	fingerprintSHA256 string
	notBefore         time.Time
	notAfter          time.Time
	lastReloadedAt    time.Time
}

// TLSManager manages hot-reloadable X.509 server certificates and Go 1.24 hybrid
// post-quantum TLS 1.3 (tls.X25519MLKEM768) negotiation with configurable fallback.
type TLSManager struct {
	certPath    string
	keyPath     string
	caPath      string
	pqcEnabled  bool
	pqcFallback bool

	cert     atomic.Pointer[tls.Certificate]
	meta     atomic.Pointer[certMeta]
	caPool   atomic.Pointer[x509.CertPool]
	lastErr  atomic.Pointer[string]

	pqcHandshakes       atomic.Uint64
	classicalHandshakes atomic.Uint64
}

// NewTLSManager initializes a TLSManager and attempts an initial certificate load.
// Even when cert files are absent on startup, a non-nil TLSManager is returned alongside the load error.
func NewTLSManager(certPath, keyPath, caPath string, pqcEnabled, pqcFallback bool) (*TLSManager, error) {
	m := &TLSManager{
		certPath:    certPath,
		keyPath:     keyPath,
		caPath:      caPath,
		pqcEnabled:  pqcEnabled,
		pqcFallback: pqcFallback,
	}
	err := m.Reload()
	return m, err
}

// Reload atomically reloads the server certificate/key pair and optional CA pool from disk.
func (m *TLSManager) Reload() error {
	if m.certPath == "" || m.keyPath == "" {
		msg := "tls cert/key paths not configured"
		m.lastErr.Store(&msg)
		return errors.New(msg)
	}
	pair, err := tls.LoadX509KeyPair(m.certPath, m.keyPath)
	if err != nil {
		msg := err.Error()
		m.lastErr.Store(&msg)
		return fmt.Errorf("load x509 key pair: %w", err)
	}
	if len(pair.Certificate) == 0 {
		msg := "empty certificate chain"
		m.lastErr.Store(&msg)
		return errors.New(msg)
	}
	leaf := pair.Leaf
	if leaf == nil {
		leaf, err = x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			msg := err.Error()
			m.lastErr.Store(&msg)
			return fmt.Errorf("parse leaf certificate: %w", err)
		}
		pair.Leaf = leaf
	}

	if m.caPath != "" {
		if caBytes, err := os.ReadFile(m.caPath); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(caBytes) {
				m.caPool.Store(pool)
			}
		}
	}

	fp := sha256.Sum256(leaf.Raw)
	meta := &certMeta{
		subject:           leaf.Subject.String(),
		issuer:            leaf.Issuer.String(),
		fingerprintSHA256: hex.EncodeToString(fp[:]),
		notBefore:         leaf.NotBefore.UTC(),
		notAfter:          leaf.NotAfter.UTC(),
		lastReloadedAt:    time.Now().UTC(),
	}

	m.cert.Store(&pair)
	m.meta.Store(meta)
	empty := ""
	m.lastErr.Store(&empty)
	return nil
}

// HasCert reports whether a valid server certificate is loaded in memory.
func (m *TLSManager) HasCert() bool {
	return m.cert.Load() != nil
}

// ServerTLSConfig returns a *tls.Config wired for zero-downtime certificate reloads
// and Go 1.24 X25519MLKEM768 hybrid post-quantum key exchange.
func (m *TLSManager) ServerTLSConfig() *tls.Config {
	minVer := uint16(tls.VersionTLS13)
	if m.pqcFallback {
		minVer = tls.VersionTLS12
	}

	curves := m.curveIDs()
	baseCfg := &tls.Config{
		MinVersion:       minVer,
		CurvePreferences: curves,
		ClientCAs:        m.caPool.Load(),
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			c := m.cert.Load()
			if c == nil {
				return nil, errors.New("no TLS certificate loaded")
			}
			return c, nil
		},
	}
	baseCfg.GetConfigForClient = func(chi *tls.ClientHelloInfo) (*tls.Config, error) {
		if chi != nil {
			isPQC := m.pqcEnabled &&
				slices.Contains(chi.SupportedVersions, tls.VersionTLS13) &&
				slices.Contains(chi.SupportedCurves, tls.X25519MLKEM768)
			if isPQC {
				m.pqcHandshakes.Add(1)
			} else if !m.pqcEnabled || m.pqcFallback {
				// Do not count non-PQC ClientHellos that will be rejected when pqcFallback=false.
				m.classicalHandshakes.Add(1)
			}
		}
		cloned := baseCfg.Clone()
		cloned.GetConfigForClient = nil
		cloned.ClientCAs = m.caPool.Load()
		return cloned, nil
	}
	return baseCfg
}

// ClientTLSConfig returns a *tls.Config for outbound TLS/mTLS client connections
// (such as external MQTT brokers over ssl:// / tls:// / wss://), verifying peers
// against the live atomic CA pool so CA rotations take effect without restarting clients.
func (m *TLSManager) ClientTLSConfig() *tls.Config {
	if m == nil {
		return nil
	}
	minVer := uint16(tls.VersionTLS13)
	if m.pqcFallback {
		minVer = tls.VersionTLS12
	}
	return &tls.Config{
		MinVersion:         minVer,
		CurvePreferences:   m.curveIDs(),
		RootCAs:            m.caPool.Load(),
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("tls: server presented no certificates")
			}
			roots := m.caPool.Load()
			if m.caPath != "" && roots == nil {
				return errors.New("tls: configured CA pool not loaded")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range cs.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			opts := x509.VerifyOptions{
				Roots:         roots,
				Intermediates: intermediates,
				DNSName:       cs.ServerName,
				CurrentTime:   time.Now(),
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			_, err := cs.PeerCertificates[0].Verify(opts)
			return err
		},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			if c := m.cert.Load(); c != nil {
				return c, nil
			}
			return &tls.Certificate{}, nil
		},
	}
}

func (m *TLSManager) curveIDs() []tls.CurveID {
	if m.pqcEnabled {
		if m.pqcFallback {
			return []tls.CurveID{tls.X25519MLKEM768, tls.X25519, tls.CurveP256}
		}
		return []tls.CurveID{tls.X25519MLKEM768}
	}
	return []tls.CurveID{tls.X25519, tls.CurveP256}
}

func (m *TLSManager) curveNames() []string {
	ids := m.curveIDs()
	names := make([]string, 0, len(ids))
	for _, id := range ids {
		switch id {
		case tls.X25519MLKEM768:
			names = append(names, "X25519MLKEM768")
		case tls.X25519:
			names = append(names, "X25519")
		case tls.CurveP256:
			names = append(names, "CurveP256")
		default:
			names = append(names, id.String())
		}
	}
	return names
}

// Info returns a snapshot of the active TLS certificate metadata and PQC handshake counters.
func (m *TLSManager) Info() model.TLSInfo {
	info := model.TLSInfo{
		Enabled:             m.HasCert(),
		PQCEnabled:          m.pqcEnabled,
		PQCFallback:         m.pqcFallback,
		CurvePreferences:    m.curveNames(),
		PQCHandshakes:       m.pqcHandshakes.Load(),
		ClassicalHandshakes: m.classicalHandshakes.Load(),
	}
	if meta := m.meta.Load(); meta != nil {
		info.Subject = meta.subject
		info.Issuer = meta.issuer
		info.FingerprintSHA256 = meta.fingerprintSHA256
		info.NotBefore = meta.notBefore
		info.NotAfter = meta.notAfter
		info.LastReloadedAt = meta.lastReloadedAt
	}
	if ep := m.lastErr.Load(); ep != nil && *ep != "" {
		info.Error = *ep
	}
	return info
}
