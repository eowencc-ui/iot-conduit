package security

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"os"
	"strings"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

var (
	ErrDeviceNotFound = errors.New("device not registered")
	ErrDeviceDisabled = errors.New("device is disabled or revoked")
	ErrInvalidSecret  = errors.New("invalid device credential")
)

const encPrefix = "v1:gcm:"

// LocalKeyProvider implements AES-256-GCM envelope encryption using a SHA-256-derived master key.
type LocalKeyProvider struct {
	key [32]byte
}

// NewLocalKeyProvider creates a LocalKeyProvider from masterKey.
func NewLocalKeyProvider(masterKey string) *LocalKeyProvider {
	masterKey = strings.TrimSpace(masterKey)
	if masterKey == "" {
		slog.Warn("IOT_MASTER_KEY is empty; using development fallback key (set IOT_MASTER_KEY in production)")
		masterKey = "iot-hub-dev-insecure-default-master-key"
	}
	return &LocalKeyProvider{
		key: sha256.Sum256([]byte(masterKey)),
	}
}

func (l *LocalKeyProvider) Suite() string {
	return "aes-256-gcm"
}

func (l *LocalKeyProvider) Encrypt(plaintext []byte) (string, error) {
	block, err := aes.NewCipher(l.key[:])
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nonce, nonce, plaintext, nil)
	return encPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

func (l *LocalKeyProvider) Decrypt(encoded string) ([]byte, error) {
	if encoded == "" {
		return nil, errors.New("empty ciphertext")
	}
	if !strings.HasPrefix(encoded, encPrefix) {
		return nil, errors.New("invalid ciphertext prefix")
	}
	payload := strings.TrimPrefix(encoded, encPrefix)
	raw, err := base64.StdEncoding.DecodeString(payload)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(l.key[:])
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	if len(raw) < ns {
		return nil, errors.New("ciphertext too short")
	}
	return gcm.Open(nil, raw[:ns], raw[ns:], nil)
}

// DeviceAuthService handles device credential verification, MQTT protocol auth & ACL,
// one-time claim token activation, X.509 device cert issuance, and dual-secret rotation.
type DeviceAuthService struct {
	store              *store.Store
	cache              *store.Cache
	kms                KeyProvider
	caCertPath         string
	caKeyPath          string
	strictRegistration bool
	graceWindow        time.Duration
}

// NewDeviceAuthService creates a DeviceAuthService.
func NewDeviceAuthService(
	st *store.Store,
	cache *store.Cache,
	kms KeyProvider,
	caCertPath, caKeyPath string,
	strictRegistration bool,
	graceWindow time.Duration,
) *DeviceAuthService {
	if graceWindow <= 0 {
		graceWindow = 24 * time.Hour
	}
	return &DeviceAuthService{
		store:              st,
		cache:              cache,
		kms:                kms,
		caCertPath:         caCertPath,
		caKeyPath:          caKeyPath,
		strictRegistration: strictRegistration,
		graceWindow:        graceWindow,
	}
}

func (a *DeviceAuthService) lookupDevice(ctx context.Context, deviceID string) (*model.Device, error) {
	if a.cache != nil {
		if dev, ok := a.cache.GetDevice(deviceID); ok {
			return dev, nil
		}
	}
	if a.store != nil {
		dev, err := a.store.GetDevice(ctx, deviceID)
		if err == nil {
			if a.cache != nil {
				a.cache.UpsertDeviceLocal(*dev)
			}
			return dev, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return nil, err
		}
	}
	return nil, ErrDeviceNotFound
}

func (a *DeviceAuthService) decryptDeviceSecrets(dev *model.Device) (primary string, prev string) {
	if dev == nil || a.kms == nil {
		return "", ""
	}
	if dev.SecretEnc != "" {
		if raw, err := a.kms.Decrypt(dev.SecretEnc); err == nil {
			primary = string(raw)
		}
	}
	if dev.PrevSecretEnc != "" && dev.PrevSecretExpiresAt != nil && time.Now().UTC().Before(*dev.PrevSecretExpiresAt) {
		if raw, err := a.kms.Decrypt(dev.PrevSecretEnc); err == nil {
			prev = string(raw)
		}
	}
	return primary, prev
}

// GetDevicePlainSecret decrypts and returns the device's current primary plaintext secret for admin onboarding guides.
func (a *DeviceAuthService) GetDevicePlainSecret(ctx context.Context, deviceID string) (string, error) {
	if a == nil || a.store == nil {
		return "", ErrDeviceNotFound
	}
	dev, err := a.store.GetDevice(ctx, strings.TrimSpace(deviceID))
	if err != nil {
		return "", err
	}
	primary, _ := a.decryptDeviceSecrets(dev)
	return primary, nil
}

// VerifySecret verifies deviceID and presentedSecret against the primary secret or active grace prev_secret.
func (a *DeviceAuthService) VerifySecret(ctx context.Context, deviceID, presentedSecret string) (*model.Device, bool, error) {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return nil, false, ErrDeviceNotFound
	}
	dev, err := a.lookupDevice(ctx, deviceID)
	if err != nil {
		if errors.Is(err, ErrDeviceNotFound) && !a.strictRegistration {
			return &model.Device{ID: deviceID, ProductID: "device_telemetry", Status: "active"}, true, nil
		}
		return nil, false, err
	}
	return a.verifyAgainstDevice(dev, presentedSecret)
}

// VerifyMQTT authenticates an MQTT client supporting:
// 1. Direct DeviceID + DeviceSecret
// 2. Huawei Cloud IoTDA clientId `{deviceId}_{0|1}_{0|1}_{YYYYMMDDHH}` with HMAC-SHA256 (both key/msg orders) or direct secret
// 3. Aliyun IoT username `deviceName&productKey` with direct secret or HMAC-SHA256
// 4. Tencent Cloud TxIOT username `{productID}{deviceName};12010126;...` with direct secret or HMAC-SHA256 (raw or base64-decoded secret)
// 5. ThingsBoard passwordless token auth (`username="<id>:<secret>"`, `clientID`+token in `username`, or token lookup)
// 6. OneNET / CTWing / DevelopLink fallback (lookup by `username`, falling back to `clientID` when `username` is productId)
func (a *DeviceAuthService) VerifyMQTT(ctx context.Context, clientID, username, password string) (*model.Device, bool, error) {
	clientID = strings.TrimSpace(clientID)
	username = strings.TrimSpace(username)

	// 1. Check Huawei Cloud IoTDA clientID format: {deviceId}_{0|1}_{0|1}_{YYYYMMDDHH}
	if devID, hwTS, ok := parseHuaweiClientID(clientID); ok {
		dev, err := a.lookupDevice(ctx, devID)
		if err != nil {
			if errors.Is(err, ErrDeviceNotFound) && !a.strictRegistration {
				return &model.Device{ID: devID, ProductID: "device_telemetry", Status: "active"}, true, nil
			}
			return nil, false, err
		}
		if dev.Status == "disabled" || dev.Status == "revoked" {
			return dev, false, ErrDeviceDisabled
		}
		primary, prev := a.decryptDeviceSecrets(dev)
		if matchHuaweiPassword(password, hwTS, primary) || (prev != "" && matchHuaweiPassword(password, hwTS, prev)) {
			if a.cache != nil {
				a.cache.TouchDevice(dev.ID, time.Now().UTC())
			}
			return dev, true, nil
		}
		return dev, false, ErrInvalidSecret
	}

	// 2. Check Aliyun format: username = deviceName&productKey
	if strings.Contains(username, "&") {
		parts := strings.SplitN(username, "&", 2)
		devName := strings.TrimSpace(parts[0])
		prodKey := strings.TrimSpace(parts[1])
		dev, err := a.lookupDevice(ctx, devName)
		if err != nil {
			if errors.Is(err, ErrDeviceNotFound) && !a.strictRegistration {
				return &model.Device{ID: devName, ProductID: "device_telemetry", Status: "active"}, true, nil
			}
			return nil, false, err
		}
		if dev.Status == "disabled" || dev.Status == "revoked" {
			return dev, false, ErrDeviceDisabled
		}
		if dev.ProductKey != "" && dev.ProductKey != prodKey {
			return dev, false, ErrInvalidSecret
		}
		primary, prev := a.decryptDeviceSecrets(dev)
		if matchAliyunPassword(password, clientID, devName, prodKey, primary) ||
			(prev != "" && matchAliyunPassword(password, clientID, devName, prodKey, prev)) {
			if a.cache != nil {
				a.cache.TouchDevice(dev.ID, time.Now().UTC())
			}
			return dev, true, nil
		}
		return dev, false, ErrInvalidSecret
	}

	// 3. Check Tencent Cloud TxIOT format: username = {productID}{deviceName};12010126;...
	if strings.Contains(username, ";") {
		prefix := strings.TrimSpace(strings.SplitN(username, ";", 2)[0])
		dev, err := a.lookupTxIOTDevice(ctx, prefix, clientID)
		if err != nil {
			if errors.Is(err, ErrDeviceNotFound) && !a.strictRegistration {
				fallbackID := clientID
				if fallbackID == "" {
					fallbackID = prefix
				}
				return &model.Device{ID: fallbackID, ProductID: "device_telemetry", Status: "active"}, true, nil
			}
			return nil, false, err
		}
		if dev.Status == "disabled" || dev.Status == "revoked" {
			return dev, false, ErrDeviceDisabled
		}
		primary, prev := a.decryptDeviceSecrets(dev)
		if matchTxIOTPassword(password, username, primary) || (prev != "" && matchTxIOTPassword(password, username, prev)) {
			if a.cache != nil {
				a.cache.TouchDevice(dev.ID, time.Now().UTC())
			}
			return dev, true, nil
		}
		return dev, false, ErrInvalidSecret
	}

	// 4. Check ThingsBoard passwordless token auth (password == "" && username != "")
	if password == "" && username != "" {
		if strings.Contains(username, ":") {
			parts := strings.SplitN(username, ":", 2)
			left := strings.TrimSpace(parts[0])
			if clientID != "" {
				if dev, err := a.lookupDevice(ctx, clientID); err == nil && dev != nil && dev.ID != left {
					return nil, false, ErrInvalidSecret
				} else if err != nil && !errors.Is(err, ErrDeviceNotFound) {
					return nil, false, err
				}
			}
			return a.VerifySecret(ctx, left, parts[1])
		}
		if clientID != "" {
			if dev, err := a.lookupDevice(ctx, clientID); err == nil {
				if dev.Status == "disabled" || dev.Status == "revoked" {
					return dev, false, ErrDeviceDisabled
				}
				primary, prev := a.decryptDeviceSecrets(dev)
				if (primary != "" && ConstantTimeEqual(primary, username)) ||
					(prev != "" && ConstantTimeEqual(prev, username)) {
					if a.cache != nil {
						a.cache.TouchDevice(dev.ID, time.Now().UTC())
					}
					return dev, true, nil
				}
				return dev, false, ErrInvalidSecret
			}
		}
		if a.cache != nil {
			for _, d := range a.cache.LookupDevicesBySecretHash(HashSHA256Hex(username)) {
				dev := d
				primary, prev := a.decryptDeviceSecrets(&dev)
				if (primary != "" && ConstantTimeEqual(primary, username)) ||
					(prev != "" && ConstantTimeEqual(prev, username)) {
					if dev.Status == "disabled" || dev.Status == "revoked" {
						return &dev, false, ErrDeviceDisabled
					}
					a.cache.TouchDevice(dev.ID, time.Now().UTC())
					return &dev, true, nil
				}
			}
		}
		if !a.strictRegistration {
			fallbackID := clientID
			if fallbackID == "" {
				fallbackID = username
			}
			return &model.Device{ID: fallbackID, ProductID: "device_telemetry", Status: "active"}, true, nil
		}
		return nil, false, ErrDeviceNotFound
	}
	if password != "" && strings.Contains(username, ":") {
		return nil, false, ErrInvalidSecret
	}

	// 5. Direct secret authentication + OneNET / CTWing / DevelopLink fallback
	// Try registered device by username first, then fall back to clientID (e.g. OneNET username=productId, clientID=deviceName).
	if username != "" {
		dev, err := a.lookupDevice(ctx, username)
		if err == nil {
			return a.verifyAgainstDevice(dev, password)
		}
		if !errors.Is(err, ErrDeviceNotFound) {
			return nil, false, err
		}
	}
	if clientID != "" {
		dev, err := a.lookupDevice(ctx, clientID)
		if err == nil {
			return a.verifyAgainstDevice(dev, password)
		}
		if !errors.Is(err, ErrDeviceNotFound) {
			return nil, false, err
		}
	}
	if !a.strictRegistration {
		fallbackID := clientID
		if fallbackID == "" {
			fallbackID = username
		}
		if fallbackID != "" {
			return &model.Device{ID: fallbackID, ProductID: "device_telemetry", Status: "active"}, true, nil
		}
	}
	return nil, false, ErrDeviceNotFound
}

// ResolveMQTTDeviceID resolves the canonical device_id across all supported MQTT auth
// protocols (Huawei, Aliyun, TxIOT, ThingsBoard, Direct/OneNET/CTWing) without requiring a password.
func (a *DeviceAuthService) ResolveMQTTDeviceID(ctx context.Context, clientID, username string) string {
	if a == nil {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	clientID = strings.TrimSpace(clientID)
	username = strings.TrimSpace(username)

	// 1. Huawei Cloud IoTDA: {deviceId}_{0|1}_{0|1}_{YYYYMMDDHH}
	if devID, _, ok := parseHuaweiClientID(clientID); ok {
		return devID
	}

	// 2. Aliyun IoT: username = deviceName&productKey
	if strings.Contains(username, "&") {
		parts := strings.SplitN(username, "&", 2)
		if devName := strings.TrimSpace(parts[0]); devName != "" {
			return devName
		}
	}

	// 3. Tencent Cloud TxIOT: username = {productID}{deviceName};12010126;...
	if strings.Contains(username, ";") {
		prefix := strings.TrimSpace(strings.SplitN(username, ";", 2)[0])
		if dev, err := a.lookupTxIOTDevice(ctx, prefix, clientID); err == nil && dev != nil {
			return dev.ID
		}
		if clientID != "" {
			return clientID
		}
		return prefix
	}

	// 4. Direct registered-device lookup on username before ':' splitting.
	if username != "" {
		if dev, err := a.lookupDevice(ctx, username); err == nil && dev != nil {
			return dev.ID
		}
	}

	// 5. ThingsBoard colon-delimited credentials (username="<deviceID>:<token>")
	// Only resolve left when left is a registered device whose primary or grace prev secret matches right;
	// if right fails, fall through to clientID lookup.
	if strings.Contains(username, ":") {
		parts := strings.SplitN(username, ":", 2)
		left := strings.TrimSpace(parts[0])
		right := parts[1]
		if left != "" && right != "" {
			if dev, err := a.lookupDevice(ctx, left); err == nil && dev != nil {
				primary, prev := a.decryptDeviceSecrets(dev)
				if (primary != "" && ConstantTimeEqual(primary, right)) ||
					(prev != "" && ConstantTimeEqual(prev, right)) {
					return dev.ID
				}
			}
		}
	}

	// 6. Direct registered-device lookup on clientID (OneNET / CTWing / ThingsBoard clientID fallback).
	if clientID != "" {
		if dev, err := a.lookupDevice(ctx, clientID); err == nil && dev != nil {
			return dev.ID
		}
	}

	// ThingsBoard passwordless token-only username lookup via SHA-256 secret hash index.
	if username != "" && a.cache != nil {
		for _, d := range a.cache.LookupDevicesBySecretHash(HashSHA256Hex(username)) {
			dev := d
			primary, prev := a.decryptDeviceSecrets(&dev)
			if (primary != "" && ConstantTimeEqual(primary, username)) ||
				(prev != "" && ConstantTimeEqual(prev, username)) {
				return dev.ID
			}
		}
	}

	if username != "" {
		return username
	}
	return clientID
}

func (a *DeviceAuthService) verifyAgainstDevice(dev *model.Device, presentedSecret string) (*model.Device, bool, error) {
	if dev.Status == "disabled" || dev.Status == "revoked" {
		return dev, false, ErrDeviceDisabled
	}
	primary, prev := a.decryptDeviceSecrets(dev)
	if primary == "" && prev == "" {
		return dev, false, ErrInvalidSecret
	}
	if (primary != "" && ConstantTimeEqual(primary, presentedSecret)) ||
		(prev != "" && ConstantTimeEqual(prev, presentedSecret)) {
		if a.cache != nil {
			a.cache.TouchDevice(dev.ID, time.Now().UTC())
		}
		return dev, true, nil
	}
	return dev, false, ErrInvalidSecret
}

func (a *DeviceAuthService) lookupTxIOTDevice(ctx context.Context, prefix, clientID string) (*model.Device, error) {
	if prefix != "" {
		if dev, err := a.lookupDevice(ctx, prefix); err == nil {
			return dev, nil
		}
	}
	if clientID != "" {
		if dev, err := a.lookupDevice(ctx, clientID); err == nil {
			return dev, nil
		}
	}
	if prefix != "" && a.cache != nil {
		if d, ok := a.cache.LookupDeviceByProductKeyPrefix(prefix); ok {
			return &d, nil
		}
	}
	return nil, ErrDeviceNotFound
}

func matchTxIOTPassword(presented, username, secret string) bool {
	if secret == "" || presented == "" {
		return false
	}
	if ConstantTimeEqual(presented, secret) {
		return true
	}
	norm := strings.TrimSpace(presented)
	if idx := strings.Index(norm, ";"); idx > 0 {
		norm = norm[:idx]
	}
	if ConstantTimeEqual(norm, secret) {
		return true
	}
	normLower := strings.ToLower(norm)
	if ConstantTimeEqual(normLower, hmacSHA256Hex(secret, username)) {
		return true
	}
	if decoded, err := base64.StdEncoding.DecodeString(secret); err == nil && len(decoded) > 0 {
		m := hmac.New(sha256.New, decoded)
		m.Write([]byte(username))
		if ConstantTimeEqual(normLower, hex.EncodeToString(m.Sum(nil))) {
			return true
		}
	}
	return false
}

func parseHuaweiClientID(clientID string) (deviceID string, ts string, ok bool) {
	parts := strings.Split(clientID, "_")
	if len(parts) < 4 {
		return "", "", false
	}
	n := len(parts)
	sigType := parts[n-3]
	connType := parts[n-2]
	tsPart := parts[n-1]
	if (sigType != "0" && sigType != "1") || (connType != "0" && connType != "1") || len(tsPart) != 10 {
		return "", "", false
	}
	for i := 0; i < len(tsPart); i++ {
		if tsPart[i] < '0' || tsPart[i] > '9' {
			return "", "", false
		}
	}
	devID := strings.Join(parts[:n-3], "_")
	if devID == "" {
		return "", "", false
	}
	return devID, tsPart, true
}

func matchHuaweiPassword(presented, ts, secret string) bool {
	if secret == "" || presented == "" {
		return false
	}
	if ConstantTimeEqual(presented, secret) {
		return true
	}
	norm := strings.ToLower(strings.TrimSpace(presented))
	// Order 1: HMAC-SHA256(key=timestamp, msg=secret) per Huawei IoTDA doc
	mac1 := hmacSHA256Hex(ts, secret)
	if ConstantTimeEqual(norm, mac1) {
		return true
	}
	// Order 2: HMAC-SHA256(key=secret, msg=timestamp)
	mac2 := hmacSHA256Hex(secret, ts)
	return ConstantTimeEqual(norm, mac2)
}

func matchAliyunPassword(presented, clientID, devName, prodKey, secret string) bool {
	if secret == "" || presented == "" {
		return false
	}
	if ConstantTimeEqual(presented, secret) {
		return true
	}
	// Aliyun clientId may carry "|securemode=3,signmethod=hmacsha256,timestamp=123456|"
	rawCID := clientID
	ts := ""
	if idx := strings.Index(clientID, "|"); idx >= 0 {
		rawCID = clientID[:idx]
		exts := strings.Trim(clientID[idx:], "|")
		for _, kv := range strings.Split(exts, ",") {
			if strings.HasPrefix(kv, "timestamp=") {
				ts = strings.TrimPrefix(kv, "timestamp=")
			}
		}
	}
	var content string
	if ts != "" {
		content = fmt.Sprintf("clientId%sdeviceName%sproductKey%stimestamp%s", rawCID, devName, prodKey, ts)
	} else {
		content = fmt.Sprintf("clientId%sdeviceName%sproductKey%s", rawCID, devName, prodKey)
	}
	norm := strings.ToLower(strings.TrimSpace(presented))
	return ConstantTimeEqual(norm, hmacSHA256Hex(secret, content))
}

func hmacSHA256Hex(key, msg string) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte(msg))
	return hex.EncodeToString(m.Sum(nil))
}

// IsAllowed returns true if deviceID is permitted to publish/ingest (not disabled or revoked).
func (a *DeviceAuthService) IsAllowed(deviceID string) bool {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return false
	}
	if a.cache == nil {
		return !a.strictRegistration
	}
	dev, ok := a.cache.GetDevice(deviceID)
	if !ok {
		return !a.strictRegistration
	}
	return dev.Status != "disabled" && dev.Status != "revoked"
}

// CheckMQTTPublishACL prevents cross-device topic spoofing and blocks $SYS publishing
// on the embedded broker (where authenticated client identity is always preserved).
func (a *DeviceAuthService) CheckMQTTPublishACL(deviceID, topic string) bool {
	return a.checkDeviceScopedPublishACL(deviceID, topic, true)
}

// CheckExternalMQTTPublishACL enforces a strict fail-closed allow-list for external brokers
// where shared subscriptions ($share/<group>/#) strip publisher client identity.
func (a *DeviceAuthService) CheckExternalMQTTPublishACL(deviceID, topic string) bool {
	return a.checkDeviceScopedPublishACL(deviceID, topic, false)
}

var singleSegmentDevicePublishPrefixes = []string{
	"$oc/devices/",
	"$dp/",
	"ctwing/",
	"aep/",
	"up/data/",
	"iot/v1/devices/",
	"iot/devices/",
	"devices/",
	"telemetry/",
	"jt808/",
	"ntrip/",
	"jetlinks/",
}

func isDownlinkPublishNamespace(topic string) bool {
	for _, ns := range []string{"cmd", "downlink", "$thing/down", "v1/devices/me/rpc/request"} {
		if topic == ns || strings.HasPrefix(topic, ns+"/") {
			return true
		}
	}
	return false
}

func firstTopicSegment(rest string) string {
	return strings.SplitN(rest, "/", 2)[0]
}

func secondTopicSegment(rest string) string {
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) < 2 || parts[0] == "" {
		return ""
	}
	return parts[1]
}

func (a *DeviceAuthService) checkDeviceScopedPublishACL(deviceID, topic string, allowUnscopedDefault bool) bool {
	deviceID = strings.TrimSpace(deviceID)
	topic = strings.TrimSpace(topic)
	if deviceID == "" || topic == "" {
		return false
	}
	if topic == "$SYS" || strings.HasPrefix(topic, "$SYS/") {
		return false
	}
	if strings.ContainsAny(topic, "+#") {
		return false
	}
	if isDownlinkPublishNamespace(topic) {
		return false
	}

	// Check device-scoped topic patterns
	for _, prefix := range singleSegmentDevicePublishPrefixes {
		if strings.HasPrefix(topic, prefix) {
			return firstTopicSegment(strings.TrimPrefix(topic, prefix)) == deviceID
		}
	}

	switch {
	case strings.HasPrefix(topic, "/sys/"):
		// /sys/{productKey}/{deviceName}/...
		return secondTopicSegment(strings.TrimPrefix(topic, "/sys/")) == deviceID
	case strings.HasPrefix(topic, "$sys/"):
		// $sys/{pid}/{deviceName}/... (OneNET)
		return secondTopicSegment(strings.TrimPrefix(topic, "$sys/")) == deviceID
	case strings.HasPrefix(topic, "$thing/up/property/"):
		// $thing/up/property/{pk}/{dev}/... (TxIOT)
		rest := strings.TrimPrefix(topic, "$thing/up/property/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		if len(parts) < 2 || parts[0] == "" {
			return false
		}
		return parts[1] == deviceID
	case topic == "v1/devices/me" || strings.HasPrefix(topic, "v1/devices/me/"):
		// ThingsBoard topic carries no device_id segment; safe only when broker preserves client identity.
		return allowUnscopedDefault
	default:
		if !allowUnscopedDefault {
			return false
		}
		if a != nil && a.cache != nil {
			firstSeg := firstTopicSegment(topic)
			if firstSeg != "" && firstSeg != deviceID {
				if _, exists := a.cache.GetDevice(firstSeg); exists {
					return false
				}
			}
		}
		return true
	}
}

// CreateClaimToken creates a factory one-time claim token for device onboarding.
func (a *DeviceAuthService) CreateClaimToken(ctx context.Context, deviceID, productID, protocol string, issueCert bool, ttl time.Duration) (string, *model.ClaimToken, error) {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return "", nil, errors.New("device_id is required")
	}
	if productID == "" {
		productID = "device_telemetry"
	}
	if protocol == "" {
		protocol = "mqtt_std"
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}

	rawToken, err := GenerateSecret(32)
	if err != nil {
		return "", nil, err
	}
	ct := model.ClaimToken{
		TokenHash:   HashSHA256Hex(rawToken),
		TokenPrefix: rawToken[:8],
		DeviceID:    deviceID,
		ProductID:   productID,
		Protocol:    protocol,
		IssueCert:   issueCert,
		Status:      "unused",
		ExpiresAt:   time.Now().UTC().Add(ttl),
	}
	if err := a.store.CreateClaimToken(ctx, ct); err != nil {
		return "", nil, err
	}
	_ = a.store.RecordAudit(ctx, model.AuditLog{
		Actor:      "admin",
		Action:     "claim_token_created",
		TargetType: "device",
		TargetID:   deviceID,
		Result:     "ok",
		Detail:     map[string]any{"token_prefix": ct.TokenPrefix, "issue_cert": issueCert, "expires_at": ct.ExpiresAt},
	})
	return rawToken, &ct, nil
}

// ActivateClaimToken atomically redeems a one-time claim token, issuing a 32-char DeviceSecret
// and optional ECDSA X.509 device certificate.
func (a *DeviceAuthService) ActivateClaimToken(ctx context.Context, rawToken, remoteIP string) (*model.Device, string, string, string, error) {
	rawToken = strings.TrimSpace(rawToken)
	if rawToken == "" {
		return nil, "", "", "", store.ErrClaimTokenInvalid
	}

	newSecret, err := GenerateSecret(32)
	if err != nil {
		return nil, "", "", "", err
	}
	encSecret, err := a.kms.Encrypt([]byte(newSecret))
	if err != nil {
		return nil, "", "", "", err
	}

	ct, dev, err := a.store.RedeemClaimToken(ctx, HashSHA256Hex(rawToken), remoteIP, encSecret, a.kms.Suite())
	if err != nil {
		_ = a.store.RecordAudit(ctx, model.AuditLog{
			Actor:      "device",
			Action:     "claim_token_activate",
			TargetType: "claim_token",
			TargetID:   safePrefix(rawToken, 8),
			Result:     "denied",
			RemoteIP:   remoteIP,
			Detail:     map[string]any{"error": err.Error()},
		})
		return nil, "", "", "", err
	}

	var certPEM, keyPEM string
	if ct.IssueCert {
		certRec, privPEM, certErr := a.IssueDeviceCert(ctx, dev.ID, 365)
		if certErr != nil {
			return dev, newSecret, "", "", fmt.Errorf("claim redeemed but cert issuance failed: %w", certErr)
		}
		certPEM = certRec.CertPEM
		keyPEM = privPEM
	}

	if a.cache != nil {
		a.cache.UpsertDeviceLocal(*dev)
	}
	_ = a.store.RecordAudit(ctx, model.AuditLog{
		Actor:      dev.ID,
		Action:     "claim_token_activate",
		TargetType: "device",
		TargetID:   dev.ID,
		Result:     "ok",
		RemoteIP:   remoteIP,
		Detail:     map[string]any{"token_prefix": ct.TokenPrefix, "issued_cert": ct.IssueCert},
	})
	return dev, newSecret, certPEM, keyPEM, nil
}

// IssueDeviceCert generates an ECDSA P-256 X.509 certificate for deviceID, signed by the local CA if present
// (or self-signed fallback), persists it in sys_device_certs, and returns the cert record + private key PEM.
func (a *DeviceAuthService) IssueDeviceCert(ctx context.Context, deviceID string, validDays int) (*model.DeviceCert, string, error) {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return nil, "", errors.New("device_id is required")
	}
	if validDays <= 0 {
		validDays = 365
	}

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, "", err
	}
	serialNum, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		return nil, "", err
	}

	now := time.Now().UTC()
	notAfter := now.Add(time.Duration(validDays) * 24 * time.Hour)
	subject := pkix.Name{
		CommonName:   deviceID,
		Organization: []string{"IoT-Hub Device"},
	}

	tmpl := &x509.Certificate{
		SerialNumber: serialNum,
		Subject:      subject,
		NotBefore:    now.Add(-1 * time.Minute),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{deviceID},
	}

	parent := tmpl
	var signer any = priv
	if strings.TrimSpace(a.caCertPath) != "" || strings.TrimSpace(a.caKeyPath) != "" {
		caCert, caKey, loadErr := loadCA(a.caCertPath, a.caKeyPath)
		if loadErr != nil {
			return nil, "", fmt.Errorf("load device CA: %w", loadErr)
		}
		parent = caCert
		signer = caKey
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &priv.PublicKey, signer)
	if err != nil {
		return nil, "", err
	}

	certPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, "", err
	}
	keyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))

	fp := sha256.Sum256(der)
	rec := model.DeviceCert{
		Serial:            fmt.Sprintf("%x", serialNum),
		DeviceID:          deviceID,
		Subject:           "CN=" + deviceID,
		FingerprintSHA256: hex.EncodeToString(fp[:]),
		CertPEM:           certPEM,
		Status:            "active",
		NotBefore:         tmpl.NotBefore,
		NotAfter:          tmpl.NotAfter,
	}
	if err := a.store.SaveDeviceCert(ctx, rec); err != nil {
		return nil, "", err
	}
	_ = a.store.RecordAudit(ctx, model.AuditLog{
		Actor:      "admin",
		Action:     "device_cert_issued",
		TargetType: "device",
		TargetID:   deviceID,
		Result:     "ok",
		Detail:     map[string]any{"serial": rec.Serial, "fingerprint_sha256": rec.FingerprintSHA256},
	})
	return &rec, keyPEM, nil
}

// RotateDeviceSecret generates a new 32-char DeviceSecret while retaining the old secret
// during the dual-secret grace window.
func (a *DeviceAuthService) RotateDeviceSecret(ctx context.Context, deviceID string, graceWindow time.Duration) (string, time.Time, error) {
	if graceWindow <= 0 {
		graceWindow = a.graceWindow
	}
	dev, err := a.store.GetDevice(ctx, deviceID)
	if err != nil {
		return "", time.Time{}, err
	}
	newSecret, err := GenerateSecret(32)
	if err != nil {
		return "", time.Time{}, err
	}
	newEnc, err := a.kms.Encrypt([]byte(newSecret))
	if err != nil {
		return "", time.Time{}, err
	}
	expiresAt := time.Now().UTC().Add(graceWindow)
	if err := a.store.UpdateDeviceSecrets(ctx, dev.ID, newEnc, dev.SecretEnc, &expiresAt, a.kms.Suite()); err != nil {
		return "", time.Time{}, err
	}
	if updated, err := a.store.GetDevice(ctx, dev.ID); err == nil && a.cache != nil {
		a.cache.UpsertDeviceLocal(*updated)
	}
	_ = a.store.RecordAudit(ctx, model.AuditLog{
		Actor:      "admin",
		Action:     "device_secret_rotated",
		TargetType: "device",
		TargetID:   dev.ID,
		Result:     "ok",
		Detail:     map[string]any{"grace_expires_at": expiresAt},
	})
	return newSecret, expiresAt, nil
}

func loadCA(certPath, keyPath string) (*x509.Certificate, any, error) {
	if certPath == "" || keyPath == "" {
		return nil, nil, errors.New("ca paths not configured")
	}
	certBytes, err := os.ReadFile(certPath)
	if err != nil {
		return nil, nil, err
	}
	keyBytes, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, err
	}
	certBlock, _ := pem.Decode(certBytes)
	if certBlock == nil {
		return nil, nil, errors.New("invalid ca cert pem")
	}
	caCert, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, nil, err
	}
	keyBlock, _ := pem.Decode(keyBytes)
	if keyBlock == nil {
		return nil, nil, errors.New("invalid ca key pem")
	}
	if k, err := x509.ParseECPrivateKey(keyBlock.Bytes); err == nil {
		return caCert, k, nil
	}
	if k, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes); err == nil {
		return caCert, k, nil
	}
	if k, err := x509.ParsePKCS1PrivateKey(keyBlock.Bytes); err == nil {
		return caCert, k, nil
	}
	return nil, nil, errors.New("unsupported ca private key format")
}

func safePrefix(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
