package security

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"
)

// KeyProvider abstracts cryptographic sealing of device secrets and sink credentials.
type KeyProvider interface {
	Suite() string
	Encrypt(plaintext []byte) (string, error)
	Decrypt(encoded string) ([]byte, error)
}

// NewKeyProvider constructs the configured KeyProvider ("local" or "quantum").
func NewKeyProvider(provider, masterKey string) (KeyProvider, error) {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "", "local":
		return NewLocalKeyProvider(masterKey), nil
	case "quantum", "qkms":
		return NewQuantumKMSProvider(masterKey), nil
	default:
		return nil, fmt.Errorf("unsupported KMS provider %q", provider)
	}
}

// HashSHA256Hex computes lowercase SHA-256 hex digest.
func HashSHA256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// GenerateSecret generates a cryptographically random hex string of exactly charLen characters (even length).
func GenerateSecret(charLen int) (string, error) {
	if charLen <= 0 {
		charLen = 32
	}
	nBytes := (charLen + 1) / 2
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	out := hex.EncodeToString(buf)
	if len(out) > charLen {
		out = out[:charLen]
	}
	return out, nil
}

// ConstantTimeEqual performs constant-time string comparison.
func ConstantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
