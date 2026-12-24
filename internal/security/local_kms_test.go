package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

func TestLocalKeyProviderRoundTripAndStrictPrefix(t *testing.T) {
	kms := NewLocalKeyProvider("test-master-key-123")
	if got := kms.Suite(); got != "aes-256-gcm" {
		t.Fatalf("expected suite aes-256-gcm, got %q", got)
	}

	const plaintext = "super-secret-device-credential"
	enc, err := kms.Encrypt([]byte(plaintext))
	if err != nil {
		t.Fatalf("Encrypt failed: %v", err)
	}
	if !strings.HasPrefix(enc, "v1:gcm:") {
		t.Fatalf("expected encrypted value to carry v1:gcm: prefix, got %q", enc)
	}

	dec, err := kms.Decrypt(enc)
	if err != nil {
		t.Fatalf("Decrypt failed: %v", err)
	}
	if string(dec) != plaintext {
		t.Fatalf("expected decrypted %q, got %q", plaintext, string(dec))
	}

	// Tamper with ciphertext bytes after prefix and confirm GCM authentication fails.
	rawPayload, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(enc, "v1:gcm:"))
	if err != nil {
		t.Fatalf("decode ciphertext base64: %v", err)
	}
	rawPayload[len(rawPayload)-1] ^= 0xff
	tampered := "v1:gcm:" + base64.StdEncoding.EncodeToString(rawPayload)

	invalidCases := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "missing_prefix", input: plaintext},
		{name: "wrong_prefix", input: "v2:gcm:" + strings.TrimPrefix(enc, "v1:gcm:")},
		{name: "invalid_base64", input: "v1:gcm:%%%not-base64%%%"},
		{name: "short_ciphertext", input: "v1:gcm:" + base64.StdEncoding.EncodeToString([]byte{1, 2, 3})},
		{name: "tampered_gcm_tag", input: tampered},
	}
	for _, tc := range invalidCases {
		if _, err := kms.Decrypt(tc.input); err == nil {
			t.Fatalf("case %s: expected Decrypt error for %q, got nil", tc.name, tc.input)
		}
	}
}

func TestVerifyMQTTHuaweiAliyunTxIOTThingsBoard(t *testing.T) {
	ctx := context.Background()
	kms := NewLocalKeyProvider("test-master-key-123")
	st := store.New(nil, kms, "iot_reader")
	cache := store.NewCache(st, 2*time.Minute)
	auth := NewDeviceAuthService(nil, cache, kms, "", "", true, time.Hour)

	mustEncrypt := func(secret string) string {
		enc, err := kms.Encrypt([]byte(secret))
		if err != nil {
			t.Fatalf("encrypt secret: %v", err)
		}
		return enc
	}

	// 1. Huawei IoTDA HMAC authentication.
	const hwSecret = "hw-secret-01"
	cache.UpsertDeviceLocal(model.Device{
		ID:        "hw-dev-1",
		ProductID: "dtu_temperature",
		Status:    "active",
		SecretEnc: mustEncrypt(hwSecret),
	})
	const hwTS = "2026120908"
	const hwCID = "hw-dev-1_0_0_" + hwTS
	for _, pwd := range []string{hmacSHA256Hex(hwTS, hwSecret), hmacSHA256Hex(hwSecret, hwTS)} {
		dev, ok, err := auth.VerifyMQTT(ctx, hwCID, "hw-dev-1", pwd)
		if err != nil || !ok || dev == nil || dev.ID != "hw-dev-1" {
			t.Fatalf("Huawei VerifyMQTT failed: dev=%v ok=%v err=%v", dev, ok, err)
		}
	}
	if _, ok, err := auth.VerifyMQTT(ctx, hwCID, "hw-dev-1", "wrong-hmac"); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret for Huawei bad password, got ok=%v err=%v", ok, err)
	}

	// 2. Aliyun IoT HMAC authentication.
	const aliSecret = "ali-secret-01"
	cache.UpsertDeviceLocal(model.Device{
		ID:         "ali-dev-1",
		ProductID:  "dtu_temperature",
		ProductKey: "pkAli01",
		Status:     "active",
		SecretEnc:  mustEncrypt(aliSecret),
	})
	const aliRawCID = "cid01"
	const aliFullCID = aliRawCID + "|securemode=3,signmethod=hmacsha256,timestamp=1700000000|"
	const aliUser = "ali-dev-1&pkAli01"
	aliSignContent := "clientId" + aliRawCID + "deviceNameali-dev-1productKeypkAli01timestamp1700000000"
	aliPwd := hmacSHA256Hex(aliSecret, aliSignContent)
	if dev, ok, err := auth.VerifyMQTT(ctx, aliFullCID, aliUser, aliPwd); err != nil || !ok || dev == nil || dev.ID != "ali-dev-1" {
		t.Fatalf("Aliyun VerifyMQTT failed: dev=%v ok=%v err=%v", dev, ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, aliFullCID, "ali-dev-1&wrongPK", aliPwd); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret for Aliyun productKey mismatch, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, aliFullCID, aliUser, "bad-sign"); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret for Aliyun bad signature, got ok=%v err=%v", ok, err)
	}

	// 3. Tencent Cloud TxIOT O(1) productKey+deviceID prefix index lookup.
	const txSecret = "tx-secret-01"
	cache.UpsertDeviceLocal(model.Device{
		ID:         "tx-dev-1",
		ProductID:  "dtu_temperature",
		ProductKey: "PKTX01",
		Status:     "active",
		SecretEnc:  mustEncrypt(txSecret),
	})
	const txUser = "PKTX01tx-dev-1;12010126;conn01;1893456000"
	txPwd := hmacSHA256Hex(txSecret, txUser)
	if dev, ok, err := auth.VerifyMQTT(ctx, "arbitrary-tx-cid", txUser, txPwd); err != nil || !ok || dev == nil || dev.ID != "tx-dev-1" {
		t.Fatalf("TxIOT VerifyMQTT failed: dev=%v ok=%v err=%v", dev, ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, "arbitrary-tx-cid", txUser, "bad-tx-pwd"); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret for TxIOT bad password, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, "arbitrary-tx-cid", "UNKNOWNPKunknown;12010126;c;1", txPwd); ok || !errors.Is(err, ErrDeviceNotFound) {
		t.Fatalf("expected ErrDeviceNotFound for unknown TxIOT prefix, got ok=%v err=%v", ok, err)
	}

	// 4. ThingsBoard O(1) secret-hash lookup + dual-secret grace rotation.
	const tbPrimary = "tb-token-primary-01"
	const tbPrev = "tb-token-prev-01"
	future := time.Now().UTC().Add(time.Hour)
	cache.UpsertDeviceLocal(model.Device{
		ID:                  "tb-dev-1",
		ProductID:           "dtu_temperature",
		Status:              "active",
		SecretEnc:           mustEncrypt(tbPrimary),
		PrevSecretEnc:       mustEncrypt(tbPrev),
		PrevSecretExpiresAt: &future,
	})
	if dev, ok, err := auth.VerifyMQTT(ctx, "", tbPrimary, ""); err != nil || !ok || dev == nil || dev.ID != "tb-dev-1" {
		t.Fatalf("ThingsBoard primary token failed: dev=%v ok=%v err=%v", dev, ok, err)
	}
	if dev, ok, err := auth.VerifyMQTT(ctx, "", tbPrev, ""); err != nil || !ok || dev == nil || dev.ID != "tb-dev-1" {
		t.Fatalf("ThingsBoard grace prev token failed: dev=%v ok=%v err=%v", dev, ok, err)
	}

	past := time.Now().UTC().Add(-time.Hour)
	cache.UpsertDeviceLocal(model.Device{
		ID:                  "tb-dev-1",
		ProductID:           "dtu_temperature",
		Status:              "active",
		SecretEnc:           mustEncrypt(tbPrimary),
		PrevSecretEnc:       mustEncrypt(tbPrev),
		PrevSecretExpiresAt: &past,
	})
	if _, ok, err := auth.VerifyMQTT(ctx, "", tbPrev, ""); ok || err == nil {
		t.Fatalf("expected expired ThingsBoard prev token to be rejected, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, "", "nonexistent-tb-token", ""); ok || !errors.Is(err, ErrDeviceNotFound) {
		t.Fatalf("expected ErrDeviceNotFound for unknown ThingsBoard token, got ok=%v err=%v", ok, err)
	}

	// 5. Disabled and revoked devices must be rejected across auth modes.
	const disSecret = "disabled-token-01"
	cache.UpsertDeviceLocal(model.Device{
		ID:         "dev-disabled",
		ProductID:  "dtu_temperature",
		ProductKey: "PKDIS01",
		Status:     "disabled",
		SecretEnc:  mustEncrypt(disSecret),
	})
	if _, ok, err := auth.VerifyMQTT(ctx, "dev-disabled_0_0_2026120908", "dev-disabled", disSecret); ok || !errors.Is(err, ErrDeviceDisabled) {
		t.Fatalf("expected ErrDeviceDisabled for Huawei disabled device, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, "", disSecret, ""); ok || !errors.Is(err, ErrDeviceDisabled) {
		t.Fatalf("expected ErrDeviceDisabled for ThingsBoard disabled device, got ok=%v err=%v", ok, err)
	}

	const revSecret = "revoked-token-01"
	cache.UpsertDeviceLocal(model.Device{
		ID:        "dev-revoked",
		ProductID: "dtu_temperature",
		Status:    "revoked",
		SecretEnc: mustEncrypt(revSecret),
	})
	if _, ok, err := auth.VerifyMQTT(ctx, "dev-revoked", "dev-revoked", revSecret); ok || !errors.Is(err, ErrDeviceDisabled) {
		t.Fatalf("expected ErrDeviceDisabled for revoked device, got ok=%v err=%v", ok, err)
	}
}

func TestResolveMQTTDeviceID_AllProtocolFamilies(t *testing.T) {
	ctx := context.Background()
	kms := NewLocalKeyProvider("test-master-key-123")
	st := store.New(nil, kms, "iot_reader")
	cache := store.NewCache(st, 2*time.Minute)
	auth := NewDeviceAuthService(nil, cache, kms, "", "", true, time.Hour)

	mustEncrypt := func(secret string) string {
		enc, err := kms.Encrypt([]byte(secret))
		if err != nil {
			t.Fatalf("encrypt secret: %v", err)
		}
		return enc
	}

	cache.UpsertDeviceLocal(model.Device{
		ID:         "hw-dev-1",
		ProductID:  "dtu_temperature",
		Status:     "active",
		SecretEnc:  mustEncrypt("hw-secret"),
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:         "ali-dev-1",
		ProductID:  "dtu_temperature",
		ProductKey: "pkAli01",
		Status:     "active",
		SecretEnc:  mustEncrypt("ali-secret"),
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:         "tx-dev-1",
		ProductID:  "dtu_temperature",
		ProductKey: "PKTX01",
		Status:     "active",
		SecretEnc:  mustEncrypt("tx-secret"),
	})
	const tbToken = "tb-token-secret-01"
	const tbPrevToken = "tb-token-prev-01"
	future := time.Now().UTC().Add(time.Hour)
	cache.UpsertDeviceLocal(model.Device{
		ID:                  "tb-dev-1",
		ProductID:           "dtu_temperature",
		Status:              "active",
		SecretEnc:           mustEncrypt(tbToken),
		PrevSecretEnc:       mustEncrypt(tbPrevToken),
		PrevSecretExpiresAt: &future,
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:        "onenet-dev-1",
		ProductID: "onenet_pid_99",
		Status:    "active",
		SecretEnc: mustEncrypt("onenet-secret"),
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:        "ctwing-dev-1",
		ProductID: "ctwing_prod",
		Status:    "active",
		SecretEnc: mustEncrypt("ct-secret"),
	})

	cases := []struct {
		name     string
		clientID string
		username string
		want     string
	}{
		{
			name:     "huawei",
			clientID: "hw-dev-1_0_0_2026120908",
			username: "ignored-user",
			want:     "hw-dev-1",
		},
		{
			name:     "aliyun",
			clientID: "cid01|securemode=3,signmethod=hmacsha256|",
			username: "ali-dev-1&pkAli01",
			want:     "ali-dev-1",
		},
		{
			name:     "txiot_product_prefix",
			clientID: "arbitrary-tx-cid",
			username: "PKTX01tx-dev-1;12010126;conn01;1893456000",
			want:     "tx-dev-1",
		},
		{
			name:     "thingsboard_colon_pair",
			clientID: "tb-random-cid",
			username: "tb-dev-1:" + tbToken,
			want:     "tb-dev-1",
		},
		{
			name:     "thingsboard_colon_pair_grace_prev",
			clientID: "tb-random-cid",
			username: "tb-dev-1:" + tbPrevToken,
			want:     "tb-dev-1",
		},
		{
			name:     "thingsboard_colon_pair_wrong_secret",
			clientID: "tb-random-cid",
			username: "tb-dev-1:wrong-token",
			want:     "tb-dev-1:wrong-token",
		},
		{
			name:     "thingsboard_colon_pair_verified_before_clientid",
			clientID: "ctwing-dev-1",
			username: "tb-dev-1:" + tbToken,
			want:     "tb-dev-1",
		},
		{
			name:     "thingsboard_colon_wrong_secret_falls_through_to_clientid",
			clientID: "ctwing-dev-1",
			username: "tb-dev-1:wrong-token",
			want:     "ctwing-dev-1",
		},
		{
			name:     "thingsboard_client_id",
			clientID: "tb-dev-1",
			username: "arbitrary-token",
			want:     "tb-dev-1",
		},
		{
			name:     "thingsboard_secret_hash",
			clientID: "tb-ephemeral-cid",
			username: tbToken,
			want:     "tb-dev-1",
		},
		{
			name:     "thingsboard_grace_prev_secret_hash",
			clientID: "",
			username: tbPrevToken,
			want:     "tb-dev-1",
		},
		{
			name:     "onenet_username_is_product_id_client_is_device",
			clientID: "onenet-dev-1",
			username: "onenet_pid_99",
			want:     "onenet-dev-1",
		},
		{
			name:     "ctwing_direct_by_username",
			clientID: "ctwing-cid-alias",
			username: "ctwing-dev-1",
			want:     "ctwing-dev-1",
		},
		{
			name:     "unregistered_fallback_username",
			clientID: "unreg-cid",
			username: "unreg-user",
			want:     "unreg-user",
		},
		{
			name:     "unregistered_fallback_clientid",
			clientID: "unreg-cid",
			username: "",
			want:     "unreg-cid",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := auth.ResolveMQTTDeviceID(ctx, tc.clientID, tc.username); got != tc.want {
				t.Fatalf("ResolveMQTTDeviceID(%q, %q) = %q, want %q", tc.clientID, tc.username, got, tc.want)
			}
		})
	}
}

func TestVerifyMQTT_ColonUsernameWithPasswordRejected(t *testing.T) {
	ctx := context.Background()
	kms := NewLocalKeyProvider("test-master-key-123")
	st := store.New(nil, kms, "iot_reader")
	cache := store.NewCache(st, 2*time.Minute)
	auth := NewDeviceAuthService(nil, cache, kms, "", "", true, time.Hour)

	mustEncrypt := func(secret string) string {
		enc, err := kms.Encrypt([]byte(secret))
		if err != nil {
			t.Fatalf("encrypt secret: %v", err)
		}
		return enc
	}

	const tbSecret = "tb-token-01"
	const ctSecret = "ct-secret-01"
	cache.UpsertDeviceLocal(model.Device{
		ID:        "tb-dev-1",
		ProductID: "dtu_temperature",
		Status:    "active",
		SecretEnc: mustEncrypt(tbSecret),
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:        "ctwing-dev-1",
		ProductID: "dtu_temperature",
		Status:    "active",
		SecretEnc: mustEncrypt(ctSecret),
	})

	// Passwordless colon auth succeeds with matching secret (unknown or same clientID).
	if dev, ok, err := auth.VerifyMQTT(ctx, "tb-random-cid", "tb-dev-1:"+tbSecret, ""); err != nil || !ok || dev == nil || dev.ID != "tb-dev-1" {
		t.Fatalf("expected passwordless colon auth to succeed, got dev=%v ok=%v err=%v", dev, ok, err)
	}
	if dev, ok, err := auth.VerifyMQTT(ctx, "tb-dev-1", "tb-dev-1:"+tbSecret, ""); err != nil || !ok || dev == nil || dev.ID != "tb-dev-1" {
		t.Fatalf("expected passwordless colon auth with matching clientID to succeed, got dev=%v ok=%v err=%v", dev, ok, err)
	}
	// Passwordless colon auth with clientID belonging to a DIFFERENT registered device must be rejected.
	if _, ok, err := auth.VerifyMQTT(ctx, "ctwing-dev-1", "tb-dev-1:"+tbSecret, ""); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret when passwordless colon username conflicts with registered clientID, got ok=%v err=%v", ok, err)
	}
	// Non-empty password with ':' in username must be rejected instead of falling through to clientID.
	if _, ok, err := auth.VerifyMQTT(ctx, "ctwing-dev-1", "tb-dev-1:wrong", ctSecret); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret when password is non-empty and username contains ':', got ok=%v err=%v", ok, err)
	}
	if _, ok, err := auth.VerifyMQTT(ctx, "tb-dev-1", "tb-dev-1:"+tbSecret, tbSecret); ok || !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("expected ErrInvalidSecret when both colon username and non-empty password are provided, got ok=%v err=%v", ok, err)
	}
}

func TestCheckMQTTPublishACLAndExternalAllowList(t *testing.T) {
	kms := NewLocalKeyProvider("test-master-key-123")
	auth := NewDeviceAuthService(nil, nil, kms, "", "", true, time.Hour)

	// Embedded broker CheckMQTTPublishACL: rejects wildcards, $SYS, downlink namespaces, and cross-device topics;
	// supports iot/v1/devices/{id}/... and external prefixes; permits v1/devices/me/telemetry and custom topics.
	for _, topic := range []string{
		"$oc/devices/dev1/sys/properties/report",
		"/sys/pk1/dev1/thing/event/property/post",
		"$sys/pid1/dev1/dp/post/json",
		"$thing/up/property/pk1/dev1",
		"$thing/up/property/pk1/dev1/report",
		"$dp/dev1/data",
		"iot/v1/devices/dev1/telemetry",
		"iot/devices/dev1/telemetry",
		"devices/dev1/telemetry",
		"telemetry/dev1/up",
		"ctwing/dev1/up",
		"aep/dev1/up",
		"up/data/dev1/1",
		"jt808/dev1/pos",
		"ntrip/dev1/gga",
		"jetlinks/dev1/properties",
		"v1/devices/me/telemetry",
		"custom/app/topic",
	} {
		if !auth.CheckMQTTPublishACL("dev1", topic) {
			t.Fatalf("CheckMQTTPublishACL(dev1, %q) = false, want true", topic)
		}
	}

	for _, topic := range []string{
		"",
		"$SYS",
		"$SYS/brokers",
		"#",
		"+",
		"devices/+/telemetry",
		"devices/dev1/#",
		"custom/+",
		"cmd",
		"cmd/dev1/reboot",
		"downlink",
		"downlink/dev1/cfg",
		"$thing/down",
		"$thing/down/property/pk1/dev1",
		"$thing/down/action/pk1/dev1",
		"v1/devices/me/rpc/request",
		"v1/devices/me/rpc/request/1",
		"$oc/devices/dev2/sys/properties/report",
		"/sys/pk1/dev2/thing/event/property/post",
		"$sys/pid1/dev2/dp/post/json",
		"$thing/up/property/pk1/dev2",
		"$thing/up/property/pk1/dev2/dev1",
		"$dp/dev2/data",
		"iot/v1/devices/dev2/telemetry",
		"iot/devices/dev2/telemetry",
		"devices/dev2/telemetry",
		"telemetry/dev2/up",
		"ctwing/dev2/up",
		"aep/dev2/up",
		"up/data/dev2/1",
		"jt808/dev2/pos",
		"ntrip/dev2/gga",
		"jetlinks/dev2/properties",
	} {
		if auth.CheckMQTTPublishACL("dev1", topic) {
			t.Fatalf("CheckMQTTPublishACL(dev1, %q) = true, want false", topic)
		}
	}

	// Embedded CheckMQTTPublishACL with cache must deny unscoped "<otherDeviceID>/..." while allowing own and custom topics.
	cache := store.NewCache(nil, time.Minute)
	cache.UpsertDeviceLocal(model.Device{ID: "dev1", ProductID: "device_telemetry", Status: "active"})
	cache.UpsertDeviceLocal(model.Device{ID: "dev2", ProductID: "device_telemetry", Status: "active"})
	authWithCache := NewDeviceAuthService(nil, cache, kms, "", "", true, time.Hour)
	if authWithCache.CheckMQTTPublishACL("dev1", "dev2/reply") || authWithCache.CheckMQTTPublishACL("dev1", "dev2") {
		t.Fatalf("expected CheckMQTTPublishACL to deny publishing into another registered device's namespace")
	}
	if !authWithCache.CheckMQTTPublishACL("dev1", "dev1/reply") || !authWithCache.CheckMQTTPublishACL("dev1", "custom/app/topic") {
		t.Fatalf("expected CheckMQTTPublishACL to allow own prefix and custom non-device topics")
	}

	// External broker CheckExternalMQTTPublishACL: strict fail-closed allow-list.
	extAllowed := []string{
		"$oc/devices/dev1/sys/properties/report",
		"/sys/pk1/dev1/thing/event/property/post",
		"$sys/pid1/dev1/dp/post/json",
		"$thing/up/property/pk1/dev1",
		"$thing/up/property/pk1/dev1/report",
		"$dp/dev1/data",
		"iot/v1/devices/dev1/telemetry",
		"iot/devices/dev1/telemetry",
		"devices/dev1/telemetry",
		"telemetry/dev1/up",
		"ctwing/dev1/up",
		"aep/dev1/up",
		"up/data/dev1/1",
		"jt808/dev1/pos",
		"ntrip/dev1/gga",
		"jetlinks/dev1/properties",
	}
	for _, topic := range extAllowed {
		if !auth.CheckExternalMQTTPublishACL("dev1", topic) {
			t.Fatalf("CheckExternalMQTTPublishACL(dev1, %q) = false, want true", topic)
		}
	}

	extDenied := []string{
		"",
		"$SYS",
		"$SYS/brokers",
		"#",
		"+",
		"devices/+/telemetry",
		"devices/dev1/#",
		"v1/devices/me",
		"v1/devices/me/telemetry",
		"v1/devices/me/rpc/request/1",
		"cmd/dev1/reboot",
		"downlink/dev1/cfg",
		"$thing/down/action/pk1/dev1",
		"custom/spoof",
		"dev1/telemetry",
		"$oc/devices/",
		"/sys//dev1/post",
		"$sys//dev1/dp",
		"$thing/up/property/pk1",
		"$thing/up/property/pk1/dev2/dev1",
		"$dp/dev2/data",
		"$oc/devices/dev2/sys/properties/report",
		"/sys/pk1/dev2/thing/event/property/post",
		"$sys/pid1/dev2/dp/post/json",
		"$thing/up/property/pk1/dev2",
		"iot/v1/devices/dev2/telemetry",
		"iot/devices/dev2/telemetry",
		"devices/dev2/telemetry",
		"telemetry/dev2/up",
		"ctwing/dev2/up",
		"aep/dev2/up",
		"up/data/dev2/1",
		"jt808/dev2/pos",
		"ntrip/dev2/gga",
		"jetlinks/dev2/properties",
	}
	for _, topic := range extDenied {
		if auth.CheckExternalMQTTPublishACL("dev1", topic) {
			t.Fatalf("CheckExternalMQTTPublishACL(dev1, %q) = true, want false", topic)
		}
	}
	if auth.CheckExternalMQTTPublishACL("", "devices/dev1/telemetry") {
		t.Fatalf("expected empty deviceID denied")
	}
}

func TestTLSManager_HotReloadClientCAsAndLiveClientRotation(t *testing.T) {
	genCAAndLeaf := func(t *testing.T, cn string) (caPEM, certPEM, keyPEM []byte, caCert *x509.Certificate, caKey *ecdsa.PrivateKey) {
		t.Helper()
		var err error
		caKey, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("gen ca key: %v", err)
		}
		caTmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: cn + "-ca"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
		caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create ca cert: %v", err)
		}
		caCert, _ = x509.ParseCertificate(caDER)
		caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

		leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("gen leaf key: %v", err)
		}
		leafTmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: "127.0.0.1"},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}
		leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create leaf cert: %v", err)
		}
		certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
		keyDER, _ := x509.MarshalECPrivateKey(leafKey)
		keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		return caPEM, certPEM, keyPEM, caCert, caKey
	}

	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	caPath := filepath.Join(dir, "ca.crt")

	ca1PEM, cert1PEM, key1PEM, _, _ := genCAAndLeaf(t, "rot-1")
	_ = os.WriteFile(caPath, ca1PEM, 0o644)
	_ = os.WriteFile(certPath, cert1PEM, 0o644)
	_ = os.WriteFile(keyPath, key1PEM, 0o600)

	mgr, err := NewTLSManager(certPath, keyPath, caPath, true, true)
	if err != nil {
		t.Fatalf("NewTLSManager failed: %v", err)
	}

	srvCfg := mgr.ServerTLSConfig()
	initialCfg, err := srvCfg.GetConfigForClient(&tls.ClientHelloInfo{
		SupportedVersions: []uint16{tls.VersionTLS13},
		SupportedCurves:   []tls.CurveID{tls.X25519MLKEM768},
	})
	if err != nil || initialCfg == nil || initialCfg.ClientCAs == nil {
		t.Fatalf("expected cloned config with initial ClientCAs, got cfg=%v err=%v", initialCfg, err)
	}

	// Capture ClientTLSConfig BEFORE CA rotation, and verify live rotation against TLS servers.
	clientCfg := mgr.ClientTLSConfig()
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: clientCfg},
	}

	ca2PEM, cert2PEM, key2PEM, _, _ := genCAAndLeaf(t, "rot-2")
	pair2, err := tls.X509KeyPair(cert2PEM, key2PEM)
	if err != nil {
		t.Fatalf("load pair2: %v", err)
	}
	srv2 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv2.TLS = &tls.Config{Certificates: []tls.Certificate{pair2}}
	srv2.StartTLS()
	defer srv2.Close()

	// Before rotation, clientCfg trusts CA1 and must reject srv2 (signed by CA2).
	if resp, reqErr := client.Get(srv2.URL); reqErr == nil {
		_ = resp.Body.Close()
		t.Fatalf("expected pre-rotation client to reject CA2 server")
	}

	// Rotate CA2 + cert2 on disk and Reload().
	_ = os.WriteFile(caPath, ca2PEM, 0o644)
	_ = os.WriteFile(certPath, cert2PEM, 0o644)
	_ = os.WriteFile(keyPath, key2PEM, 0o600)
	if err := mgr.Reload(); err != nil {
		t.Fatalf("Reload after CA rotation failed: %v", err)
	}

	rotatedCfg, err := srvCfg.GetConfigForClient(&tls.ClientHelloInfo{
		SupportedVersions: []uint16{tls.VersionTLS13},
		SupportedCurves:   []tls.CurveID{tls.X25519MLKEM768},
	})
	if err != nil || rotatedCfg == nil || rotatedCfg.ClientCAs == initialCfg.ClientCAs {
		t.Fatalf("expected GetConfigForClient to return updated ClientCAs pool after Reload")
	}

	// Existing clientCfg (created before rotation) must now accept srv2 live.
	resp, err := client.Get(srv2.URL)
	if err != nil {
		t.Fatalf("expected existing ClientTLSConfig to accept CA2 server after Reload: %v", err)
	}
	_ = resp.Body.Close()
}

func TestIssueDeviceCert_ConfiguredCAButMissingFailsExplicitly(t *testing.T) {
	kms := NewLocalKeyProvider("test-master-key-123")
	missingDir := t.TempDir()
	auth := NewDeviceAuthService(
		nil,
		nil,
		kms,
		filepath.Join(missingDir, "missing-ca.crt"),
		filepath.Join(missingDir, "missing-ca.key"),
		true,
		time.Hour,
	)
	if _, _, err := auth.IssueDeviceCert(context.Background(), "dev-ca-missing", 30); err == nil {
		t.Fatalf("expected IssueDeviceCert to fail explicitly when CA paths are configured but missing")
	}
}
