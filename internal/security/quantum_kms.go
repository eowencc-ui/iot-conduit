package security

import (
	"errors"
	"os"
	"strings"
)

// QuantumKMSProvider is the crypto-agility extension point for external
// Quantum KMS (QKMS/QKD) or Chinese commercial SM2/SM4 HSM appliances.
type QuantumKMSProvider struct {
	endpoint string
	fallback *LocalKeyProvider
}

// NewQuantumKMSProvider initializes the QKMS/HSM adapter stub.
// When IOT_QKMS_ENDPOINT is unset, it exposes the extension point while safely returning
// an explicit error on Encrypt/Decrypt unless a local fallback key is explicitly supplied.
func NewQuantumKMSProvider(masterKey string) *QuantumKMSProvider {
	q := &QuantumKMSProvider{
		endpoint: strings.TrimSpace(os.Getenv("IOT_QKMS_ENDPOINT")),
	}
	if strings.TrimSpace(masterKey) != "" {
		q.fallback = NewLocalKeyProvider(masterKey)
	}
	return q
}

func (q *QuantumKMSProvider) Suite() string {
	return "qkms-stub-v1"
}

func (q *QuantumKMSProvider) Encrypt(plaintext []byte) (string, error) {
	if q.endpoint == "" {
		if q.fallback != nil {
			return q.fallback.Encrypt(plaintext)
		}
		return "", errors.New("quantum_kms: IOT_QKMS_ENDPOINT not configured")
	}
	return "", errors.New("quantum_kms: external QKMS/HSM driver not linked in this build")
}

func (q *QuantumKMSProvider) Decrypt(encoded string) ([]byte, error) {
	if q.endpoint == "" {
		if q.fallback != nil {
			return q.fallback.Decrypt(encoded)
		}
		return nil, errors.New("quantum_kms: IOT_QKMS_ENDPOINT not configured")
	}
	return nil, errors.New("quantum_kms: external QKMS/HSM driver not linked in this build")
}
