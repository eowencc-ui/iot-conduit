package admin

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"unicode/utf8"

	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/sink"
	"iot-hub/internal/source"
	"iot-hub/internal/store"
)

func newTestAdminServer(t *testing.T, mutateCfg func(*config.Config)) *Server {
	t.Helper()
	cfg := &config.Config{
		AdminUser:     "admin",
		AdminPassword: "StrongTestPassword!99",
		AdminAPIToken: "test-admin-api-token-12345",
		MasterKey:     "test-master-key-0123456789abcdef",
		MQTTMode:      "embedded",
		StorageMode:   "decoupled",
	}
	if mutateCfg != nil {
		mutateCfg(cfg)
	}
	return NewServer(cfg, nil, nil, nil, nil, sink.NewManager(nil, nil), nil, nil, nil, nil)
}

func TestAdminLogin_RejectsBlankUsernameAndEnforcesRateLimit(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	// 1. Blank username must be rejected even with valid password
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"","password":"StrongTestPassword!99"}`))
	req.RemoteAddr = "192.0.2.10:12345"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for blank username, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 2. Rate limiter triggers 429 after 10 attempts from same IP
	for i := 0; i < 9; i++ {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"wrong"}`))
		r.RemoteAddr = "192.0.2.10:12345"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d: expected 401, got %d", i+2, w.Code)
		}
	}

	over := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	over.RemoteAddr = "192.0.2.10:54321"
	overRec := httptest.NewRecorder()
	h.ServeHTTP(overRec, over)
	if overRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 after exceeding login rate limit, got %d (%s)", overRec.Code, overRec.Body.String())
	}
}

func TestAdminSession_ActorCheckEpochLogoutAndRandomDefaultKey(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	// Login and capture session cookie
	loginReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	loginReq.RemoteAddr = "192.0.2.20:1000"
	loginRec := httptest.NewRecorder()
	h.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("expected 200 login, got %d (%s)", loginRec.Code, loginRec.Body.String())
	}
	var sessionCookie *http.Cookie
	for _, c := range loginRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			sessionCookie = c
			break
		}
	}
	if sessionCookie == nil || sessionCookie.Value == "" {
		t.Fatalf("expected %s cookie to be set", sessionCookieName)
	}

	// Authorized request with cookie works
	ovReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	ovReq.AddCookie(sessionCookie)
	ovRec := httptest.NewRecorder()
	h.ServeHTTP(ovRec, ovReq)
	if ovRec.Code != http.StatusOK {
		t.Fatalf("expected 200 overview with valid session, got %d (%s)", ovRec.Code, ovRec.Body.String())
	}

	// Cookie signed for a different actor must be rejected even with valid signature
	otherActorCookie := &http.Cookie{
		Name:  sessionCookieName,
		Value: srv.signSession("attacker", time.Now().UTC().Add(time.Hour)),
	}
	badActorReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	badActorReq.AddCookie(otherActorCookie)
	badActorRec := httptest.NewRecorder()
	h.ServeHTTP(badActorRec, badActorReq)
	if badActorRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for non-admin actor session, got %d", badActorRec.Code)
	}

	// Cookie-authenticated mutation with mismatched Origin must be blocked (CSRF)
	csrfReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/outbox/replay", strings.NewReader(`{}`))
	csrfReq.Host = "console.local:8088"
	csrfReq.Header.Set("Origin", "https://evil.example.com")
	csrfReq.AddCookie(sessionCookie)
	csrfRec := httptest.NewRecorder()
	h.ServeHTTP(csrfRec, csrfReq)
	if csrfRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin cookie mutation, got %d", csrfRec.Code)
	}

	// Unauthenticated logout must NOT revoke active admin sessions (prevents logout DoS)
	unauthLogoutReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/logout", nil)
	unauthLogoutRec := httptest.NewRecorder()
	h.ServeHTTP(unauthLogoutRec, unauthLogoutReq)
	if unauthLogoutRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on unauthenticated logout, got %d", unauthLogoutRec.Code)
	}
	stillValidReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	stillValidReq.AddCookie(sessionCookie)
	stillValidRec := httptest.NewRecorder()
	h.ServeHTTP(stillValidRec, stillValidReq)
	if stillValidRec.Code != http.StatusOK {
		t.Fatalf("expected active session cookie to remain valid after unauthenticated logout, got %d", stillValidRec.Code)
	}

	// Cross-origin cookie logout must be rejected with 403 CSRF without revoking session
	crossLogoutReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/logout", nil)
	crossLogoutReq.Host = "console.local:8088"
	crossLogoutReq.Header.Set("Origin", "https://evil.example.com")
	crossLogoutReq.AddCookie(sessionCookie)
	crossLogoutRec := httptest.NewRecorder()
	h.ServeHTTP(crossLogoutRec, crossLogoutReq)
	if crossLogoutRec.Code != http.StatusForbidden || !strings.Contains(crossLogoutRec.Body.String(), "csrf_rejected") {
		t.Fatalf("expected 403 csrf_rejected on cross-origin logout, got %d (%s)", crossLogoutRec.Code, crossLogoutRec.Body.String())
	}
	afterCrossReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	afterCrossReq.AddCookie(sessionCookie)
	afterCrossRec := httptest.NewRecorder()
	h.ServeHTTP(afterCrossRec, afterCrossReq)
	if afterCrossRec.Code != http.StatusOK {
		t.Fatalf("expected active session cookie to remain valid after rejected cross-origin logout, got %d", afterCrossRec.Code)
	}

	// Authenticated same-origin logout increments sessionEpoch and revokes prior cookie immediately
	logoutReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/logout", nil)
	logoutReq.Host = "console.local:8088"
	logoutReq.Header.Set("Origin", "http://console.local:8088")
	logoutReq.AddCookie(sessionCookie)
	logoutRec := httptest.NewRecorder()
	h.ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusOK {
		t.Fatalf("expected 200 same-origin logout, got %d (%s)", logoutRec.Code, logoutRec.Body.String())
	}

	postLogoutReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	postLogoutReq.AddCookie(sessionCookie)
	postLogoutRec := httptest.NewRecorder()
	h.ServeHTTP(postLogoutRec, postLogoutReq)
	if postLogoutRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after authenticated logout epoch bump, got %d", postLogoutRec.Code)
	}

	// Default admin123 + empty MasterKey/AdminAPIToken must generate random non-deterministic sessionKey
	s1 := newTestAdminServer(t, func(c *config.Config) {
		c.MasterKey = ""
		c.AdminAPIToken = ""
		c.AdminPassword = "admin123"
	})
	s2 := newTestAdminServer(t, func(c *config.Config) {
		c.MasterKey = ""
		c.AdminAPIToken = ""
		c.AdminPassword = "admin123"
	})
	if bytes.Equal(s1.sessionKey, s2.sessionKey) {
		t.Fatalf("expected distinct random sessionKey for default credentials")
	}
}

func TestMaskAndPreserveSinkSecrets_CaseInsensitiveHeadersAndURL(t *testing.T) {
	sk := model.Sink{
		ID:   "sink-1",
		Type: "webhook",
		Config: map[string]any{
			"url":        "https://hookuser:s3cr3tPass@example.com/ingest",
			"Password":   "mixedCasePass",
			"Secret_Key": "mixedCaseSK",
			"headers": map[string]any{
				"Authorization": "Bearer topsecret",
				"X-Api-Key":     "key-xyz",
				"Content-Type":  "application/json",
			},
		},
	}

	masked := maskSinkSecrets(sk)
	if masked.Config["Password"] != "***" || masked.Config["Secret_Key"] != "***" {
		t.Fatalf("expected mixed-case secrets masked, got %#v", masked.Config)
	}
	if masked.Config["url"] != "https://hookuser:***@example.com/ingest" {
		t.Fatalf("expected URL password masked, got %v", masked.Config["url"])
	}
	hdrs, ok := masked.Config["headers"].(map[string]any)
	if !ok || hdrs["Authorization"] != "***" || hdrs["X-Api-Key"] != "***" || hdrs["Content-Type"] != "application/json" {
		t.Fatalf("unexpected masked headers: %#v", masked.Config["headers"])
	}

	// Original sink config must remain untouched
	origHdrs := sk.Config["headers"].(map[string]any)
	if origHdrs["Authorization"] != "Bearer topsecret" {
		t.Fatalf("maskSinkSecrets mutated original map")
	}

	// Simulate PUT back with masked "***" values and explicit "" clearing
	incoming := model.Sink{
		ID:   "sink-1",
		Type: "webhook",
		Config: map[string]any{
			"url":        "https://hookuser:***@example.com/ingest",
			"Password":   "***",
			"Secret_Key": "",
			"headers": map[string]any{
				"authorization": "***",
				"X-Api-Key":     "",
				"Content-Type":  "application/json",
			},
		},
	}
	preserved := preserveSinkSecretsFromExisting(incoming, &sk)
	if preserved.Config["Password"] != "mixedCasePass" {
		t.Fatalf("expected Password preserved for '***', got %v", preserved.Config["Password"])
	}
	if preserved.Config["Secret_Key"] != "" {
		t.Fatalf("expected Secret_Key cleared to '', got %v", preserved.Config["Secret_Key"])
	}
	if preserved.Config["url"] != "https://hookuser:s3cr3tPass@example.com/ingest" {
		t.Fatalf("expected URL password preserved for '***', got %v", preserved.Config["url"])
	}
	pHdrs := preserved.Config["headers"].(map[string]any)
	if pHdrs["authorization"] != "Bearer topsecret" {
		t.Fatalf("expected authorization header preserved for '***', got %#v", pHdrs)
	}
	if pHdrs["X-Api-Key"] != "" {
		t.Fatalf("expected X-Api-Key header cleared to '', got %#v", pHdrs)
	}

	// Clearing URL password must not restore the old password
	clearedURL := model.Sink{
		ID:   "sink-1",
		Type: "webhook",
		Config: map[string]any{
			"url": "https://hookuser@example.com/ingest",
		},
	}
	clearedPreserved := preserveSinkSecretsFromExisting(clearedURL, &sk)
	if clearedPreserved.Config["url"] != "https://hookuser@example.com/ingest" {
		t.Fatalf("expected cleared URL password to stay cleared, got %v", clearedPreserved.Config["url"])
	}
}

func TestProbeTargetModifiedAndMaskedSecretGuard(t *testing.T) {
	existing := &model.Sink{
		ID:   "sink-pg-1",
		Type: "pg_external",
		Config: map[string]any{
			"host":     "10.0.0.5",
			"port":     5432,
			"database": "prod",
			"user":     "writer",
			"password": "real-db-password",
		},
	}

	sameTarget := map[string]any{
		"host":     "10.0.0.5",
		"port":     float64(5432),
		"database": "prod",
		"user":     "writer",
		"password": "***",
	}
	if probeTargetModified("pg_external", sameTarget, existing) {
		t.Fatalf("expected identical target not to be flagged as modified")
	}

	changedHost := map[string]any{
		"host":     "attacker.example.com",
		"port":     5432,
		"database": "prod",
		"user":     "writer",
		"password": "***",
	}
	if !probeTargetModified("pg_external", changedHost, existing) {
		t.Fatalf("expected modified host to be detected")
	}
	if !configContainsMaskedSecret(changedHost) {
		t.Fatalf("expected masked secret '***' to be detected")
	}

	// Verify url change with masked header secret is also caught
	whExisting := &model.Sink{
		ID:   "sink-wh-1",
		Type: "webhook",
		Config: map[string]any{
			"url": "https://internal.corp/hook",
		},
	}
	whModified := map[string]any{
		"url": "https://attacker.example.com/steal",
		"headers": map[string]any{
			"Authorization": "***",
		},
	}
	if !probeTargetModified("webhook", whModified, whExisting) || !configContainsMaskedSecret(whModified) {
		t.Fatalf("expected modified webhook url + masked header secret to be caught")
	}
}

func TestTestRawSink_SSRFAndDeprecatedGuard(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.AllowLoopbackSinks = false
	})
	h := srv.Handler()

	sendTestRaw := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/sinks/test-raw", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Metadata IP blocked
	recMeta := sendTestRaw(`{"type":"webhook","config":{"url":"http://169.254.169.254/latest/meta-data/"}}`)
	if recMeta.Code != http.StatusBadRequest || !strings.Contains(recMeta.Body.String(), "ssrf_blocked") {
		t.Fatalf("expected 400 ssrf_blocked for metadata IP, got %d (%s)", recMeta.Code, recMeta.Body.String())
	}

	// 2. Loopback blocked when AllowLoopbackSinks=false
	recLoop := sendTestRaw(`{"type":"pg_external","config":{"host":"127.0.0.1","port":5432,"database":"iot_hub","user":"postgres","password":"x"}}`)
	if recLoop.Code != http.StatusBadRequest || !strings.Contains(recLoop.Body.String(), "ssrf_blocked") {
		t.Fatalf("expected 400 ssrf_blocked for loopback when disabled, got %d (%s)", recLoop.Code, recLoop.Body.String())
	}

	// 3. Deprecated pg_local_wide blocked
	recDep := sendTestRaw(`{"type":"pg_local_wide","config":{}}`)
	if recDep.Code != http.StatusBadRequest || !strings.Contains(recDep.Body.String(), "deprecated_local_pg_sink") {
		t.Fatalf("expected 400 deprecated_local_pg_sink, got %d (%s)", recDep.Code, recDep.Body.String())
	}

	// 4. Oversized >1MB body returns 413
	huge := `{"type":"webhook","config":{"url":"https://example.com","pad":"` + strings.Repeat("a", 1<<20+64) + `"}}`
	recBig := sendTestRaw(huge)
	if recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 payload_too_large, got %d", recBig.Code)
	}

	// 5. With AllowLoopbackSinks=true, loopback passes SSRF guard and hits clean 502 on closed port
	srvLoopOK := newTestAdminServer(t, func(c *config.Config) {
		c.AllowLoopbackSinks = true
	})
	reqOK := httptest.NewRequest(http.MethodPost, "/api/v1/admin/sinks/test-raw", strings.NewReader(`{"type":"webhook","config":{"url":"http://127.0.0.1:1/hook"}}`))
	reqOK.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	recOK := httptest.NewRecorder()
	srvLoopOK.Handler().ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on closed loopback port when AllowLoopbackSinks=true, got %d (%s)", recOK.Code, recOK.Body.String())
	}
}

func TestStaticAssets_GzipAndETag304(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	for _, path := range []string{
		"/", "/app.css", "/app.js",
		"/js/core.js", "/js/overview.js", "/js/products.js",
		"/js/devices.js", "/js/forwarding.js", "/js/ops.js",
	} {
		// 1. Gzip request
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Accept-Encoding", "gzip, deflate")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d", path, rec.Code)
		}
		if rec.Header().Get("Content-Encoding") != "gzip" {
			t.Fatalf("%s: expected Content-Encoding: gzip, got %q", path, rec.Header().Get("Content-Encoding"))
		}
		if rec.Header().Get("Cache-Control") != "no-cache" {
			t.Fatalf("%s: expected Cache-Control: no-cache, got %q", path, rec.Header().Get("Cache-Control"))
		}
		if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("%s: expected security header nosniff", path)
		}
		etag := rec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("%s: expected non-empty ETag", path)
		}
		gr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
		if err != nil {
			t.Fatalf("%s: invalid gzip payload: %v", path, err)
		}
		raw, err := io.ReadAll(gr)
		_ = gr.Close()
		if err != nil || len(raw) == 0 {
			t.Fatalf("%s: failed to decompress gzip body: %v (len=%d)", path, err, len(raw))
		}

		// 2. If-None-Match returns 304 Not Modified
		req304 := httptest.NewRequest(http.MethodGet, path, nil)
		req304.Header.Set("If-None-Match", etag)
		rec304 := httptest.NewRecorder()
		h.ServeHTTP(rec304, req304)
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("%s: expected 304 on matching ETag, got %d", path, rec304.Code)
		}
		if rec304.Body.Len() != 0 {
			t.Fatalf("%s: expected empty body on 304", path)
		}
	}

	// Verify overview snapshot cache returns valid JSON with expected fields when store is nil
	ovReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview?fresh=1", nil)
	ovReq.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	ovRec := httptest.NewRecorder()
	h.ServeHTTP(ovRec, ovReq)
	if ovRec.Code != http.StatusOK {
		t.Fatalf("overview failed: %d (%s)", ovRec.Code, ovRec.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(ovRec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("overview JSON invalid: %v", err)
	}
	if _, ok := payload["stats"]; !ok {
		t.Fatalf("overview missing stats field")
	}
	_ = context.Background()
}

func TestStaticJSAssets_ServingGzipETagAndTraversalRejection(t *testing.T) {
	// Default server returns 404 for absent /js/{file}
	defaultSrv := newTestAdminServer(t, nil)
	missReq := httptest.NewRequest(http.MethodGet, "/js/nonexistent.js", nil)
	missRec := httptest.NewRecorder()
	defaultSrv.Handler().ServeHTTP(missRec, missReq)
	if missRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for absent /js/nonexistent.js, got %d", missRec.Code)
	}

	// Synthetic embedded FS with valid modular JS files + disallowed files/subdirs
	srv := newTestAdminServer(t, nil)
	srv.staticAssets = loadStaticAssets(fstest.MapFS{
		"index.html":       {Data: []byte("<!doctype html><html></html>")},
		"app.css":          {Data: []byte("body{margin:0}")},
		"app.js":           {Data: []byte("window.IoTHub = window.IoTHub || {};")},
		"js/core.js":       {Data: []byte("window.IoTHub = window.IoTHub || {}; window.IoTHub.core = true;")},
		"js/my-mod_2.js":   {Data: []byte("window.IoTHub.mod2 = function(){ return 42; };")},
		"js/BadCase.js":    {Data: []byte("should not be loaded")},
		"js/notes.txt":     {Data: []byte("should not be loaded")},
		"js/nested/sub.js": {Data: []byte("should not be loaded")},
	})
	h := srv.Handler()

	// 1. Valid JS module files serve plain, gzip, and 304 ETag with proper headers
	for _, tc := range []struct {
		path string
		want string
	}{
		{"/js/core.js", "window.IoTHub = window.IoTHub || {}; window.IoTHub.core = true;"},
		{"/js/my-mod_2.js", "window.IoTHub.mod2 = function(){ return 42; };"},
	} {
		// Plain response
		plainReq := httptest.NewRequest(http.MethodGet, tc.path, nil)
		plainRec := httptest.NewRecorder()
		h.ServeHTTP(plainRec, plainReq)
		if plainRec.Code != http.StatusOK {
			t.Fatalf("%s plain: expected 200, got %d (%s)", tc.path, plainRec.Code, plainRec.Body.String())
		}
		if ct := plainRec.Header().Get("Content-Type"); ct != "application/javascript; charset=utf-8" {
			t.Fatalf("%s: unexpected Content-Type %q", tc.path, ct)
		}
		if plainRec.Header().Get("Cache-Control") != "no-cache" {
			t.Fatalf("%s: expected Cache-Control: no-cache, got %q", tc.path, plainRec.Header().Get("Cache-Control"))
		}
		if plainRec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("%s: missing nosniff security header", tc.path)
		}
		if plainRec.Body.String() != tc.want {
			t.Fatalf("%s plain body mismatch: got %q, want %q", tc.path, plainRec.Body.String(), tc.want)
		}

		// Gzip response
		gzReq := httptest.NewRequest(http.MethodGet, tc.path, nil)
		gzReq.Header.Set("Accept-Encoding", "gzip")
		gzRec := httptest.NewRecorder()
		h.ServeHTTP(gzRec, gzReq)
		if gzRec.Code != http.StatusOK {
			t.Fatalf("%s gzip: expected 200, got %d", tc.path, gzRec.Code)
		}
		if gzRec.Header().Get("Content-Encoding") != "gzip" {
			t.Fatalf("%s: expected Content-Encoding gzip, got %q", tc.path, gzRec.Header().Get("Content-Encoding"))
		}
		etag := gzRec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("%s: expected non-empty ETag", tc.path)
		}
		gr, err := gzip.NewReader(bytes.NewReader(gzRec.Body.Bytes()))
		if err != nil {
			t.Fatalf("%s: invalid gzip payload: %v", tc.path, err)
		}
		raw, err := io.ReadAll(gr)
		_ = gr.Close()
		if err != nil || string(raw) != tc.want {
			t.Fatalf("%s: decompressed body mismatch: err=%v got=%q", tc.path, err, string(raw))
		}

		// ETag 304 response
		etagReq := httptest.NewRequest(http.MethodGet, tc.path, nil)
		etagReq.Header.Set("If-None-Match", etag)
		etagRec := httptest.NewRecorder()
		h.ServeHTTP(etagRec, etagReq)
		if etagRec.Code != http.StatusNotModified {
			t.Fatalf("%s: expected 304 on matching ETag, got %d", tc.path, etagRec.Code)
		}
		if etagRec.Body.Len() != 0 {
			t.Fatalf("%s: expected empty body on 304", tc.path)
		}
	}

	// 2. Disallowed filenames, missing modules, and path traversal attempts must return 404
	rejectedPaths := []string{
		"/js/../app.js",
		"/js/missing.js",
		"/js/BadCase.js",
		"/js/notes.txt",
		"/js/nested/sub.js",
		"/js/..%2Fapp.js",
		"/js/%2e%2e%2findex.html",
		"/js/..%5Capp.js",
		"/js/.hidden.js",
		"/js/core.min.js",
		"/js/%63ore.js",
	}
	for _, p := range rejectedPaths {
		req := httptest.NewRequest(http.MethodGet, p, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("path %q: expected 404, got %d (%s)", p, rec.Code, rec.Body.String())
		}
	}

	// Direct invocation with uncleaned traversal path must also return 404
	directReq := httptest.NewRequest(http.MethodGet, "/js/core.js", nil)
	directReq.URL.Path = "/js/../app.js"
	directReq.SetPathValue("file", "../app.js")
	directRec := httptest.NewRecorder()
	srv.handleStaticJS(directRec, directReq)
	if directRec.Code != http.StatusNotFound {
		t.Fatalf("direct traversal expected 404, got %d", directRec.Code)
	}
}

func TestClusterPublisher_FiresOnMutations(t *testing.T) {
	type pubEvent struct {
		eventType string
		targetID  string
	}
	srv := newTestAdminServer(t, nil)

	// Verify nil-safety before setting publisher
	srv.invalidateBacklog(context.Background(), "sink-nil-check")
	srv.invalidateEnsuredTable(context.Background(), "tbl_nil_check")
	srv.kickDeviceAndBroadcast(context.Background(), "dev-nil-check")

	var mu sync.Mutex
	var events []pubEvent
	srv.SetClusterPublisher(func(ctx context.Context, eventType, targetID string) {
		if ctx == nil {
			t.Errorf("cluster publisher received nil ctx for event %s", eventType)
		}
		mu.Lock()
		events = append(events, pubEvent{eventType: eventType, targetID: targetID})
		mu.Unlock()
	})

	var localBacklogInvalidated []string
	srv.SetBacklogInvalidator(func(sinkID string) {
		localBacklogInvalidated = append(localBacklogInvalidated, sinkID)
	})
	var localTableInvalidated []string
	srv.SetEnsuredTableInvalidator(func(tableName string) {
		localTableInvalidated = append(localTableInvalidated, tableName)
	})

	// 1. Authenticated POST /api/v1/admin/logout fires session_revoke with bumped epoch
	logoutReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/logout", nil)
	logoutReq.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	logoutRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusOK {
		t.Fatalf("logout expected 200, got %d", logoutRec.Code)
	}

	// RevokeSessions() bumps epoch locally without broadcasting another event
	epochBefore := srv.sessionEpoch.Load()
	srv.RevokeSessions()
	if srv.sessionEpoch.Load() != epochBefore+1 {
		t.Fatalf("expected RevokeSessions to bump sessionEpoch")
	}

	// 2. Sink mutation fires invalidate_backlog, cache_reload, sink_reload
	srv.afterSinkMutated(nil, &model.Sink{ID: "sink-a", Type: "webhook", Enabled: true}, "sink_created")

	// 3. Table invalidation fires local callback + invalidate_table
	srv.invalidateEnsuredTable(context.Background(), "prod_sensor_1")
	srv.invalidateEnsuredTable(context.Background(), "   ") // blank should not emit

	// 4. Device kick fires kick_device
	srv.kickDeviceAndBroadcast(context.Background(), "dev-001")

	// 5. Direct outbox backlog invalidation fires invalidate_backlog
	srv.invalidateBacklog(context.Background(), "sink-b")

	// 6. Oversized batch targetID is safely bounded for PG NOTIFY
	hugeTarget := strings.Repeat("dev-12345678,", 80)
	srv.publishClusterEvent(context.Background(), clusterEventCacheReload, hugeTarget)

	want := []pubEvent{
		{clusterEventSessionRevoke, "1"},
		{clusterEventInvalidateBacklog, "sink-a"},
		{clusterEventCacheReload, "sink-a"},
		{clusterEventSinkReload, "sink-a"},
		{clusterEventInvalidateTable, "prod_sensor_1"},
		{clusterEventKickDevice, "dev-001"},
		{clusterEventInvalidateBacklog, "sink-b"},
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) != len(want)+1 {
		t.Fatalf("expected %d cluster events, got %d: %#v", len(want)+1, len(events), events)
	}
	for i, w := range want {
		if events[i] != w {
			t.Fatalf("event[%d]: got %#v, want %#v", i, events[i], w)
		}
	}
	last := events[len(events)-1]
	if last.eventType != clusterEventCacheReload || len(last.targetID) > maxClusterTargetIDLen || last.targetID == "" {
		t.Fatalf("expected bounded targetID for oversized batch event, got %#v (len=%d)", last, len(last.targetID))
	}
	if len(localBacklogInvalidated) != 2 || localBacklogInvalidated[0] != "sink-a" || localBacklogInvalidated[1] != "sink-b" {
		t.Fatalf("unexpected localBacklogInvalidated: %#v", localBacklogInvalidated)
	}
	if len(localTableInvalidated) != 2 || localTableInvalidated[0] != "prod_sensor_1" {
		t.Fatalf("unexpected localTableInvalidated: %#v", localTableInvalidated)
	}
}

func TestOverview_OptionalTimescaleAndClusterHooks(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	fetchOverview := func() map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview?fresh=1", nil)
		req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("overview expected 200, got %d (%s)", rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("overview JSON decode failed: %v", err)
		}
		return out
	}

	// 1. Unset hooks: timescale & cluster omitted; version is v2.2.1
	base := fetchOverview()
	if base["version"] != "v2.2.1" {
		t.Fatalf("expected version v2.2.1, got %v", base["version"])
	}
	if _, exists := base["git_commit"]; !exists {
		t.Fatalf("expected git_commit key in overview payload, got %#v", base)
	}
	if _, exists := base["build_time"]; !exists {
		t.Fatalf("expected build_time key in overview payload, got %#v", base)
	}
	if _, exists := base["timescale"]; exists {
		t.Fatalf("expected timescale omitted when unset, got %#v", base["timescale"])
	}
	if _, exists := base["cluster"]; exists {
		t.Fatalf("expected cluster omitted when unset, got %#v", base["cluster"])
	}

	// 2. Nil and typed-nil hook returns are safely omitted
	type dummyStatus struct {
		Enabled bool `json:"enabled"`
	}
	srv.SetTimescaleStatusFn(func(ctx context.Context) any { return nil })
	srv.SetClusterStatusFn(func() any { return (*dummyStatus)(nil) })
	nilOut := fetchOverview()
	if _, exists := nilOut["timescale"]; exists {
		t.Fatalf("expected nil timescale omitted, got %#v", nilOut["timescale"])
	}
	if _, exists := nilOut["cluster"]; exists {
		t.Fatalf("expected typed-nil cluster omitted, got %#v", nilOut["cluster"])
	}

	// 3. Populated hooks appear cleanly in overview JSON
	var gotCtx bool
	srv.SetTimescaleStatusFn(func(ctx context.Context) any {
		gotCtx = ctx != nil
		return map[string]any{
			"available":               true,
			"enabled":                 true,
			"mode":                    "auto",
			"version":                 "2.18.2",
			"hypertables_count":       3,
			"compressed_chunks_count": 12,
			"license_notice":          "TimescaleDB TSL private self-hosted only",
		}
	})
	srv.SetClusterStatusFn(func() any {
		return map[string]any{
			"enabled":         true,
			"instance_id":     "hub-node-1",
			"connected":       true,
			"mqtt_mode":       "external",
			"events_sent":     7,
			"events_received": 5,
			"business_ack": map[string]any{
				"enabled":             false,
				"batch_window_ms":     50,
				"qos":                 1,
				"sent_total":          12,
				"acked_events_total":  20,
				"batch_flushes_total": 4,
				"dedup_acked_total":   2,
				"failed_total":        0,
				"dropped_total":       0,
			},
		}
	})

	full := fetchOverview()
	if !gotCtx {
		t.Fatalf("expected non-nil context passed to timescaleStatusFn")
	}
	if full["version"] != "v2.2.1" {
		t.Fatalf("expected version to stay v2.2.1, got %v", full["version"])
	}
	if _, exists := full["git_commit"]; !exists {
		t.Fatalf("expected git_commit key in full overview payload, got %#v", full)
	}
	if _, exists := full["build_time"]; !exists {
		t.Fatalf("expected build_time key in full overview payload, got %#v", full)
	}
	tsObj, ok := full["timescale"].(map[string]any)
	if !ok || tsObj["version"] != "2.18.2" || tsObj["enabled"] != true {
		t.Fatalf("unexpected timescale overview payload: %#v", full["timescale"])
	}
	clObj, ok := full["cluster"].(map[string]any)
	if !ok || clObj["instance_id"] != "hub-node-1" || clObj["connected"] != true {
		t.Fatalf("unexpected cluster overview payload: %#v", full["cluster"])
	}
	ackObj, ok := clObj["business_ack"].(map[string]any)
	if !ok || ackObj["batch_window_ms"] != float64(50) || ackObj["acked_events_total"] != float64(20) {
		t.Fatalf("unexpected cluster.business_ack overview payload: %#v", clObj["business_ack"])
	}
}

func TestHealthz_VersionMetadata(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("healthz JSON decode failed: %v", err)
	}
	if out["status"] != "ok" || out["db"] != "ok" {
		t.Fatalf("unexpected healthz status payload: %#v", out)
	}
	if out["version"] != "v2.2.1" {
		t.Fatalf("expected healthz version v2.2.1, got %v", out["version"])
	}
	if _, exists := out["git_commit"]; !exists {
		t.Fatalf("expected git_commit key in healthz payload, got %#v", out)
	}
	if _, exists := out["build_time"]; !exists {
		t.Fatalf("expected build_time key in healthz payload, got %#v", out)
	}
}

func TestCreateSinkAndS3Influx_SSRFBlocked(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.AllowLoopbackSinks = false
	})
	h := srv.Handler()

	// 1. POST /api/v1/admin/sinks must block cloud metadata SSRF target 169.254.169.254
	for _, body := range []string{
		`{"id":"ssrf-wh","type":"webhook","config":{"url":"http://169.254.169.254/latest/meta-data/"}}`,
		`{"id":"ssrf-s3","type":"s3_object","config":{"endpoint":"http://169.254.169.254","bucket":"b","access_key":"ak","secret_key":"sk"}}`,
		`{"id":"ssrf-inf","type":"influx_optional","config":{"url":"http://169.254.169.254:8086","org":"o","bucket":"b"}}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/sinks", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "ssrf_blocked") {
			t.Fatalf("POST /api/v1/admin/sinks expected 400 ssrf_blocked for %s, got %d (%s)", body, rec.Code, rec.Body.String())
		}
	}

	// 2. POST /api/v1/admin/forwarding-rules with new_sink pointing to 169.254.169.254 is blocked
	fwReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/forwarding-rules", strings.NewReader(`{
		"id":"rule-ssrf",
		"product_id":"p1",
		"new_sink":{"id":"sk-ssrf","type":"webhook","config":{"url":"http://169.254.169.254/latest"}}
	}`))
	fwReq.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	fwRec := httptest.NewRecorder()
	h.ServeHTTP(fwRec, fwReq)
	if fwRec.Code != http.StatusBadRequest || !strings.Contains(fwRec.Body.String(), "ssrf_blocked") {
		t.Fatalf("POST /api/v1/admin/forwarding-rules expected 400 ssrf_blocked, got %d (%s)", fwRec.Code, fwRec.Body.String())
	}

	// 3. S3ObjectSink and InfluxOptionalSink block 169.254.169.254 at transport dial layer via NewSafeHTTPClient
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	s3Sink, err := sink.NewS3ObjectSink("s3-ssrf", "s3_object", map[string]any{
		"endpoint":        "http://169.254.169.254",
		"bucket":          "b",
		"access_key":      "ak",
		"secret_key":      "sk",
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewS3ObjectSink: %v", err)
	}
	defer s3Sink.Close()
	s3Ctx, s3Cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer s3Cancel()
	if err := s3Sink.Ping(s3Ctx); err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("expected S3ObjectSink.Ping to block 169.254.169.254, got err=%v", err)
	}

	influxSink, err := sink.NewInfluxOptionalSink("inf-ssrf", "influx_optional", map[string]any{
		"url":             "http://169.254.169.254:8086",
		"org":             "o",
		"bucket":          "b",
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewInfluxOptionalSink: %v", err)
	}
	defer influxSink.Close()
	infCtx, infCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer infCancel()
	if err := influxSink.Ping(infCtx); err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("expected InfluxOptionalSink.Ping to block 169.254.169.254, got err=%v", err)
	}
}

func TestOverview_CacheReuseAndAuditQueueBounded(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	var tsCalls atomic.Int32
	srv.SetTimescaleStatusFn(func(ctx context.Context) any {
		tsCalls.Add(1)
		return map[string]any{"available": true, "enabled": false}
	})

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
		req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("overview call %d failed: %d", i+1, rec.Code)
		}
	}
	if got := tsCalls.Load(); got != 1 {
		t.Fatalf("expected timescaleStatusFn cached across overview calls within TTL (1 call), got %d", got)
	}

	freshReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview?fresh=1", nil)
	freshReq.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	freshRec := httptest.NewRecorder()
	h.ServeHTTP(freshRec, freshReq)
	if freshRec.Code != http.StatusOK || tsCalls.Load() != 2 {
		t.Fatalf("expected ?fresh=1 to refresh timescaleStatusFn (2 calls), got code=%d calls=%d", freshRec.Code, tsCalls.Load())
	}

	srv.ensureAuditWorker()
	if cap(srv.auditCh) != adminAuditQueueSize {
		t.Fatalf("expected audit queue capacity %d, got %d", adminAuditQueueSize, cap(srv.auditCh))
	}
	if clusterEventTLSReload != "tls_reload" {
		t.Fatalf("unexpected clusterEventTLSReload: %q", clusterEventTLSReload)
	}
}

func TestTrustedProxies_RightToLeftXFFAndSpoofResistance(t *testing.T) {
	// 1. Empty TrustedProxies ignores XFF/X-Real-IP completely
	srvNoProxy := newTestAdminServer(t, nil)
	rNoProxy := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", nil)
	rNoProxy.RemoteAddr = "203.0.113.10:1111"
	rNoProxy.Header.Set("X-Forwarded-For", "198.51.100.1")
	rNoProxy.Header.Set("X-Real-IP", "198.51.100.2")
	if got := srvNoProxy.clientIP(rNoProxy); got != "203.0.113.10" {
		t.Fatalf("empty TrustedProxies must ignore headers, got %q", got)
	}

	// 2. TrustedProxies supports bare IPv4, IPv4 CIDR, IPv6 loopback, and IPv6 CIDR
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.TrustedProxies = []string{"127.0.0.1", "172.16.0.0/12", "::1", "fd00::/8"}
	})

	// Untrusted direct peer cannot spoof XFF
	rUntrusted := httptest.NewRequest(http.MethodGet, "/", nil)
	rUntrusted.RemoteAddr = "198.51.100.50:4444"
	rUntrusted.Header.Set("X-Forwarded-For", "203.0.113.77")
	if got := srv.clientIP(rUntrusted); got != "198.51.100.50" {
		t.Fatalf("untrusted RemoteAddr must not honor XFF, got %q", got)
	}

	// Trusted peer walks XFF right-to-left and stops at first non-trusted IP (defeating spoofed leftmost IP)
	rSpoofXFF := httptest.NewRequest(http.MethodGet, "/", nil)
	rSpoofXFF.RemoteAddr = "172.16.0.5:8080"
	rSpoofXFF.Header.Set("X-Forwarded-For", "198.51.100.99, 203.0.113.10, 172.16.0.2, 127.0.0.1")
	if got := srv.clientIP(rSpoofXFF); got != "203.0.113.10" {
		t.Fatalf("expected right-to-left non-trusted IP 203.0.113.10, got %q", got)
	}

	// Multiple X-Forwarded-For headers are also walked right-to-left
	rMultiHdr := httptest.NewRequest(http.MethodGet, "/", nil)
	rMultiHdr.RemoteAddr = "[::1]:9000"
	rMultiHdr.Header.Add("X-Forwarded-For", "198.51.100.5, 2001:db8::42")
	rMultiHdr.Header.Add("X-Forwarded-For", "fd00::1234, 172.17.0.3")
	if got := srv.clientIP(rMultiHdr); got != "2001:db8::42" {
		t.Fatalf("expected right-to-left across multiple XFF headers 2001:db8::42, got %q", got)
	}

	// All-trusted XFF falls back to X-Real-IP
	rFallbackXRI := httptest.NewRequest(http.MethodGet, "/", nil)
	rFallbackXRI.RemoteAddr = "172.16.0.5:8080"
	rFallbackXRI.Header.Set("X-Forwarded-For", "172.16.0.2, 127.0.0.1")
	rFallbackXRI.Header.Set("X-Real-IP", "203.0.113.55")
	if got := srv.clientIP(rFallbackXRI); got != "203.0.113.55" {
		t.Fatalf("expected X-Real-IP fallback 203.0.113.55, got %q", got)
	}

	// Missing/invalid XFF & invalid X-Real-IP falls back to direct IP
	rDirectFallback := httptest.NewRequest(http.MethodGet, "/", nil)
	rDirectFallback.RemoteAddr = "172.16.0.5:8080"
	rDirectFallback.Header.Set("X-Real-IP", "not-an-ip")
	if got := srv.clientIP(rDirectFallback); got != "172.16.0.5" {
		t.Fatalf("expected direct IP fallback 172.16.0.5, got %q", got)
	}

	// 3. handleLogin rate limits per extracted clientIP behind trusted proxy
	h := srv.Handler()
	for i := 0; i < 10; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"wrong"}`))
		req.RemoteAddr = "172.16.0.5:12345"
		req.Header.Set("X-Forwarded-For", "203.0.113.88, 172.16.0.2")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("client A attempt %d: expected 401, got %d", i+1, rec.Code)
		}
	}
	// 11th attempt from same XFF client IP hits 429
	req429 := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	req429.RemoteAddr = "172.16.0.5:54321"
	req429.Header.Set("X-Forwarded-For", "203.0.113.88, 172.16.0.2")
	rec429 := httptest.NewRecorder()
	h.ServeHTTP(rec429, req429)
	if rec429.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for rate-limited XFF client IP, got %d", rec429.Code)
	}
	// Different client IP behind the SAME trusted proxy is NOT blocked
	reqOther := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	reqOther.RemoteAddr = "172.16.0.5:54322"
	reqOther.Header.Set("X-Forwarded-For", "203.0.113.89, 172.16.0.2")
	recOther := httptest.NewRecorder()
	h.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusOK {
		t.Fatalf("expected 200 for distinct client IP behind same proxy, got %d (%s)", recOther.Code, recOther.Body.String())
	}
}

type fakeRouteOutboxStore struct {
	routes      map[string]model.Route
	sinks       map[string]model.Sink
	outboxItems []model.OutboxItem
	orphanOut   *store.OrphanSinkSummary
	lastUpdated *model.Route
}

func (f *fakeRouteOutboxStore) GetRoute(_ context.Context, id string) (*model.Route, error) {
	rt, ok := f.routes[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := rt
	return &cp, nil
}

func (f *fakeRouteOutboxStore) GetSink(_ context.Context, id string) (*model.Sink, error) {
	sk, ok := f.sinks[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := sk
	return &cp, nil
}

func (f *fakeRouteOutboxStore) UpdateRouteWithOrphanProtection(_ context.Context, r model.Route) (*model.Route, *store.OrphanSinkSummary, error) {
	if _, ok := f.routes[r.ID]; !ok {
		return nil, nil, store.ErrNotFound
	}
	f.routes[r.ID] = r
	cp := r
	f.lastUpdated = &cp
	return &cp, f.orphanOut, nil
}

func (f *fakeRouteOutboxStore) ListOutbox(_ context.Context, _, _ string, _ int) ([]model.OutboxItem, error) {
	return f.outboxItems, nil
}

func TestHandleListOutbox_UsesOverviewSnapshotCounts(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	srv.routeStore = &fakeRouteOutboxStore{
		outboxItems: []model.OutboxItem{
			{ID: 1, SinkID: "sink-a", DeviceID: "dev-1", Status: "pending"},
		},
	}
	srv.overviewMu.Lock()
	srv.overviewCache = &overviewDBSnapshot{
		fetchedAt: time.Now(),
		dbOK:      true,
		totalOutbox: model.OutboxCounts{
			Pending:    3,
			Processing: 1,
			Retrying:   2,
			Delivered:  100,
			DeadLetter: 4,
			Total:      110,
		},
	}
	srv.overviewMu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/outbox?status=pending", nil)
	req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/admin/outbox expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}

	var resp struct {
		Items  []model.OutboxItem `json:"items"`
		Counts model.OutboxCounts `json:"counts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode outbox response: %v", err)
	}
	if len(resp.Items) != 1 || resp.Items[0].ID != 1 {
		t.Fatalf("unexpected outbox items: %+v", resp.Items)
	}
	wantCounts := model.OutboxCounts{
		Pending:    3,
		Processing: 1,
		Retrying:   2,
		Delivered:  100,
		DeadLetter: 4,
		Total:      110,
	}
	if resp.Counts != wantCounts {
		t.Fatalf("outbox counts mismatch: got %+v, want %+v", resp.Counts, wantCounts)
	}
}

func TestHandleUpdateRoute_OrphanReconciliation(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	fakeStore := &fakeRouteOutboxStore{
		routes: map[string]model.Route{
			"r-1": {ID: "r-1", Name: "route1", ProductID: "p1", SinkID: "sink-old", Enabled: true, Priority: 10},
		},
		sinks: map[string]model.Sink{
			"sink-old": {ID: "sink-old", Type: "webhook", LifecycleStatus: "active", Enabled: true},
			"sink-new": {ID: "sink-new", Type: "webhook", LifecycleStatus: "active", Enabled: true},
		},
		orphanOut: &store.OrphanSinkSummary{
			CleanedSinks:  []string{"sink-old"},
			DrainingSinks: []string{"sink-drain"},
			ArchivedSinks: []string{"sink-arch"},
		},
	}
	srv.routeStore = fakeStore

	reloadSinkCalls := 0
	srv.reloadSinksFn = func(_ context.Context) error {
		reloadSinkCalls++
		return nil
	}
	var backlogInvalidated []string
	srv.SetBacklogInvalidator(func(sinkID string) {
		backlogInvalidated = append(backlogInvalidated, sinkID)
	})
	var pubEvents []string
	srv.SetClusterPublisher(func(_ context.Context, evType, targetID string) {
		pubEvents = append(pubEvents, evType+":"+targetID)
	})

	// 1. Re-pointing route to sink-new triggers orphan sink cleanup + reloadSinks + invalidateBacklog + sink_reload
	req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/routes/r-1", strings.NewReader(`{"name":"route1","product_id":"p1","sink_id":"sink-new","enabled":true}`))
	req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/admin/routes/r-1 expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode update route resp: %v", err)
	}
	if resp["id"] != "r-1" || resp["sink_id"] != "sink-new" {
		t.Fatalf("expected updated route fields at top level, got %#v", resp)
	}
	if cleaned, ok := resp["cleaned_sinks"].([]any); !ok || len(cleaned) != 1 || cleaned[0] != "sink-old" {
		t.Fatalf("expected cleaned_sinks=[sink-old], got %#v", resp["cleaned_sinks"])
	}
	if reloadSinkCalls != 1 {
		t.Fatalf("expected reloadSinks called once, got %d", reloadSinkCalls)
	}
	if len(backlogInvalidated) != 1 || backlogInvalidated[0] != "" {
		t.Fatalf("expected invalidateBacklog(\"\") called once, got %#v", backlogInvalidated)
	}
	if !strings.Contains(strings.Join(pubEvents, ","), clusterEventSinkReload+":r-1") {
		t.Fatalf("expected sink_reload cluster event, got %#v", pubEvents)
	}

	// 2. Updating route without orphan changes does NOT trigger reloadSinks or sink_reload
	fakeStore.orphanOut = &store.OrphanSinkSummary{}
	pubEvents = nil
	req2 := httptest.NewRequest(http.MethodPut, "/api/v1/admin/routes/r-1", strings.NewReader(`{"name":"route1-renamed","product_id":"p1","sink_id":"sink-new","enabled":true}`))
	req2.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second PUT /api/v1/admin/routes/r-1 expected 200, got %d (%s)", rec2.Code, rec2.Body.String())
	}
	if reloadSinkCalls != 1 {
		t.Fatalf("expected reloadSinks NOT called when no orphan changes, got %d", reloadSinkCalls)
	}
	if strings.Contains(strings.Join(pubEvents, ","), clusterEventSinkReload) {
		t.Fatalf("did not expect sink_reload when no orphan changes, got %#v", pubEvents)
	}
}

func TestMergeDeviceShadow_DirtyOverlayDoesNotOverwriteDB(t *testing.T) {
	dbTS := time.Date(2026, 12, 9, 10, 0, 10, 0, time.UTC)
	olderDirtyTS := time.Date(2026, 12, 9, 10, 0, 5, 0, time.UTC)
	newerDirtyTS := time.Date(2026, 12, 9, 10, 0, 15, 0, time.UTC)

	// DB has key_a=100 (updated by peer replica) and key_b=200; local dirty has ONLY unflushed key_c=300
	dbReported := map[string]any{"key_a": 100.0, "key_b": 200.0}
	dirtyDelta := map[string]any{"key_c": 300.0}

	merged, ts := mergeDeviceShadow(dbReported, &dbTS, dirtyDelta, &olderDirtyTS)
	if merged["key_a"] != 100.0 || merged["key_b"] != 200.0 || merged["key_c"] != 300.0 {
		t.Fatalf("unexpected merged shadow: %#v", merged)
	}
	if ts == nil || !ts.Equal(dbTS) {
		t.Fatalf("expected newer dbTS preserved, got %v", ts)
	}

	// Newer local dirty delta updates only its key and advances timestamp
	merged2, ts2 := mergeDeviceShadow(dbReported, &dbTS, map[string]any{"key_b": 250.0}, &newerDirtyTS)
	if merged2["key_a"] != 100.0 || merged2["key_b"] != 250.0 {
		t.Fatalf("unexpected merged2 shadow: %#v", merged2)
	}
	if ts2 == nil || !ts2.Equal(newerDirtyTS) {
		t.Fatalf("expected newerDirtyTS, got %v", ts2)
	}
}

func TestPublishClusterEvent_ChunkedKickDevice(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	type kickedEv struct {
		eventType string
		targetID  string
	}
	var mu sync.Mutex
	var events []kickedEv
	srv.SetClusterPublisher(func(_ context.Context, eventType, targetID string) {
		mu.Lock()
		events = append(events, kickedEv{eventType: eventType, targetID: targetID})
		mu.Unlock()
	})

	// 1. 65 device IDs (> 1200 bytes) must be chunked into <= 512B batches with zero dropped IDs
	ids := make([]string, 65)
	for i := range ids {
		ids[i] = fmt.Sprintf("device-batch-node-%04d", i+1)
	}
	joined := strings.Join(ids, ",")
	if len(joined) <= 1200 {
		t.Fatalf("expected >1200B payload, got %dB", len(joined))
	}
	srv.publishClusterEvent(context.Background(), clusterEventKickDevice, joined)

	mu.Lock()
	var gotIDs []string
	kickChunks := 0
	cacheReloads := 0
	for _, ev := range events {
		switch ev.eventType {
		case clusterEventKickDevice:
			kickChunks++
			if len(ev.targetID) == 0 || len(ev.targetID) > maxClusterTargetIDLen {
				t.Fatalf("chunk out of bounds (len=%d): %q", len(ev.targetID), ev.targetID)
			}
			if !strings.HasPrefix(ev.targetID, clusterKickOnlyPrefix) {
				t.Fatalf("expected kick_only prefix on chunk, got %q", ev.targetID)
			}
			for _, part := range strings.Split(strings.TrimPrefix(ev.targetID, clusterKickOnlyPrefix), ",") {
				gotIDs = append(gotIDs, part)
			}
		case clusterEventCacheReload:
			cacheReloads++
		default:
			t.Fatalf("unexpected event type: %s", ev.eventType)
		}
	}
	events = nil
	mu.Unlock()

	if kickChunks < 2 {
		t.Fatalf("expected multiple kick_device chunks, got %d", kickChunks)
	}
	if cacheReloads != 1 {
		t.Fatalf("expected 1 cache_reload before chunked kick_device, got %d", cacheReloads)
	}
	if len(gotIDs) != len(ids) {
		t.Fatalf("dropped or duplicated IDs: got %d, want %d", len(gotIDs), len(ids))
	}
	for i := range ids {
		got := strings.TrimPrefix(gotIDs[i], clusterKickOnlyPrefix)
		if got != ids[i] {
			t.Fatalf("ID[%d] mismatch: got %q, want %q", i, gotIDs[i], ids[i])
		}
	}

	// 2. Very large batch (> 20 chunks) emits one cache_reload plus kick_only chunks
	largeIDs := make([]string, 500)
	for i := range largeIDs {
		largeIDs[i] = fmt.Sprintf("device-batch-node-%04d", i+1)
	}
	srv.publishClusterEvent(context.Background(), clusterEventKickDevice, strings.Join(largeIDs, ","))

	mu.Lock()
	defer mu.Unlock()
	gotIDs = nil
	kickChunks = 0
	cacheReloads = 0
	for _, ev := range events {
		switch ev.eventType {
		case clusterEventKickDevice:
			kickChunks++
			if len(ev.targetID) == 0 || len(ev.targetID) > maxClusterTargetIDLen {
				t.Fatalf("large chunk out of bounds (len=%d)", len(ev.targetID))
			}
			if !strings.HasPrefix(ev.targetID, clusterKickOnlyPrefix) {
				t.Fatalf("expected kick_only prefix on chunk, got %q", ev.targetID)
			}
			gotIDs = append(gotIDs, strings.Split(strings.TrimPrefix(ev.targetID, clusterKickOnlyPrefix), ",")...)
		case clusterEventCacheReload:
			cacheReloads++
		}
	}
	if kickChunks <= maxClusterKickChunksBeforeReload {
		t.Fatalf("expected >%d chunks, got %d", maxClusterKickChunksBeforeReload, kickChunks)
	}
	if cacheReloads != 1 {
		t.Fatalf("expected 1 cache_reload before chunks, got %d", cacheReloads)
	}
	if len(gotIDs) != len(largeIDs) {
		t.Fatalf("large batch ID count mismatch: got %d, want %d", len(gotIDs), len(largeIDs))
	}
}

func TestMaskPreserveAndContainsMaskedSecret_NestedMaps(t *testing.T) {
	existing := model.Sink{
		ID:   "sink-nested-1",
		Type: "kafka",
		Config: map[string]any{
			"brokers": "10.0.0.10:9092",
			"auth": map[string]any{
				"username": "kafka-user",
				"password": "nested-kafka-password",
				"token":    "nested-token",
			},
			"tls": map[string]any{
				"endpoint": "https://user:nestedUrlSecret@registry.internal:8443",
				"headers": map[string]any{
					"Authorization": "Bearer nested-hdr-secret",
					"X-Custom":      "plain-val",
				},
			},
			"deep": map[string]any{
				"inner": map[string]any{
					"Secret_Key": "deep-secret-key",
				},
			},
		},
	}

	masked := maskSinkSecrets(existing)
	maskedAuth := masked.Config["auth"].(map[string]any)
	if maskedAuth["password"] != "***" || maskedAuth["token"] != "***" || maskedAuth["username"] != "kafka-user" {
		t.Fatalf("unexpected masked nested auth: %#v", maskedAuth)
	}
	maskedTLS := masked.Config["tls"].(map[string]any)
	if maskedTLS["endpoint"] != "https://user:***@registry.internal:8443" {
		t.Fatalf("unexpected masked nested endpoint: %v", maskedTLS["endpoint"])
	}
	maskedHdrs := maskedTLS["headers"].(map[string]any)
	if maskedHdrs["Authorization"] != "***" || maskedHdrs["X-Custom"] != "plain-val" {
		t.Fatalf("unexpected masked nested headers: %#v", maskedHdrs)
	}
	maskedDeepInner := masked.Config["deep"].(map[string]any)["inner"].(map[string]any)
	if maskedDeepInner["Secret_Key"] != "***" {
		t.Fatalf("unexpected masked deep secret_key: %#v", maskedDeepInner)
	}

	if !configContainsMaskedSecret(masked.Config) {
		t.Fatalf("expected configContainsMaskedSecret to detect nested masked secrets")
	}
	if !configContainsMaskedSecret(map[string]any{
		"tls": map[string]any{
			"endpoint": "https://user:***@registry.internal:8443",
		},
	}) {
		t.Fatalf("expected configContainsMaskedSecret to detect nested masked URL password")
	}
	if !configContainsMaskedSecret(map[string]any{
		"tls": map[string]any{
			"headers": map[string]any{"Authorization": "***"},
		},
	}) {
		t.Fatalf("expected configContainsMaskedSecret to detect nested masked header")
	}
	if configContainsMaskedSecret(existing.Config) {
		t.Fatalf("did not expect unmasked config to report masked secrets")
	}

	// Simulate PUT with nested masked/blank secrets
	incoming := model.Sink{
		ID:   "sink-nested-1",
		Type: "kafka",
		Config: map[string]any{
			"brokers": "10.0.0.10:9092",
			"auth": map[string]any{
				"username": "kafka-user",
				"password": "***",
				"token":    "",
			},
			"tls": map[string]any{
				"endpoint": "https://user:***@registry.internal:8443",
				"headers": map[string]any{
					"authorization": "***",
					"X-Custom":      "plain-val",
				},
			},
			"deep": map[string]any{
				"inner": map[string]any{
					"secret_key": "***",
				},
			},
		},
	}
	preserved := preserveSinkSecretsFromExisting(incoming, &existing)
	pAuth := preserved.Config["auth"].(map[string]any)
	if pAuth["password"] != "nested-kafka-password" || pAuth["token"] != "" {
		t.Fatalf("expected nested password preserved and blank token cleared, got %#v", pAuth)
	}
	pTLS := preserved.Config["tls"].(map[string]any)
	if pTLS["endpoint"] != "https://user:nestedUrlSecret@registry.internal:8443" {
		t.Fatalf("expected nested endpoint password preserved, got %v", pTLS["endpoint"])
	}
	pHdrs := pTLS["headers"].(map[string]any)
	if pHdrs["authorization"] != "Bearer nested-hdr-secret" {
		t.Fatalf("expected nested header secret preserved, got %#v", pHdrs)
	}
	pDeepInner := preserved.Config["deep"].(map[string]any)["inner"].(map[string]any)
	if pDeepInner["secret_key"] != "deep-secret-key" {
		t.Fatalf("expected deep secret_key preserved, got %#v", pDeepInner)
	}
}

func TestOverviewDBSnapshot_SingleflightCoalescesConcurrentRefresh(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	var calls atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once

	srv.SetTimescaleStatusFn(func(ctx context.Context) any {
		n := calls.Add(1)
		enterOnce.Do(func() { close(entered) })
		<-release
		return map[string]any{"call": n}
	})

	const workers = 8
	snaps := make([]overviewDBSnapshot, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			snaps[idx] = srv.getOverviewDBSnapshot(context.Background(), false)
		}(i)
	}

	<-entered
	time.Sleep(25 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		close(release)
		wg.Wait()
		t.Fatalf("expected concurrent callers to coalesce into 1 refresh, got %d", got)
	}
	close(release)
	wg.Wait()

	for i, snap := range snaps {
		m, ok := snap.timescale.(map[string]any)
		if !ok || m["call"] != int32(1) {
			t.Fatalf("worker %d got unexpected snapshot timescale: %#v", i, snap.timescale)
		}
	}

	srv.invalidateOverviewCache()
	next := srv.getOverviewDBSnapshot(context.Background(), false)
	if calls.Load() != 2 {
		t.Fatalf("expected second refresh after invalidation, got %d calls", calls.Load())
	}
	if m, ok := next.timescale.(map[string]any); !ok || m["call"] != int32(2) {
		t.Fatalf("expected call=2 after invalidation, got %#v", next.timescale)
	}
}

func TestHandlers_NilCacheGuards(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/traces", nil)
	req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/admin/traces with nil cache expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode traces response: %v", err)
	}
	items, ok := resp["items"].([]any)
	if !ok || len(items) != 0 {
		t.Fatalf("expected empty items slice, got %#v", resp["items"])
	}
}

func TestIsHTTPSRequest_TrustedProxyRequired(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.TrustedProxies = []string{"172.16.0.0/16"}
	})

	untrustedReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	untrustedReq.RemoteAddr = "203.0.113.10:1234"
	untrustedReq.Header.Set("X-Forwarded-Proto", "https")
	if srv.isHTTPSRequest(untrustedReq) {
		t.Fatalf("expected X-Forwarded-Proto from untrusted peer to be ignored")
	}
	untrustedRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(untrustedRec, untrustedReq)
	if untrustedRec.Code != http.StatusOK {
		t.Fatalf("login expected 200, got %d", untrustedRec.Code)
	}
	for _, c := range untrustedRec.Result().Cookies() {
		if c.Name == sessionCookieName && c.Secure {
			t.Fatalf("expected Secure=false cookie for untrusted peer spoofing X-Forwarded-Proto")
		}
	}

	trustedReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	trustedReq.RemoteAddr = "172.16.0.5:1234"
	trustedReq.Header.Set("X-Forwarded-Proto", "https")
	if !srv.isHTTPSRequest(trustedReq) {
		t.Fatalf("expected X-Forwarded-Proto from trusted proxy to be honored")
	}
	trustedRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(trustedRec, trustedReq)
	if trustedRec.Code != http.StatusOK {
		t.Fatalf("trusted login expected 200, got %d", trustedRec.Code)
	}
	foundSecure := false
	for _, c := range trustedRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			foundSecure = c.Secure
		}
	}
	if !foundSecure {
		t.Fatalf("expected Secure=true cookie when X-Forwarded-Proto=https comes from trusted proxy")
	}

	tlsReq := httptest.NewRequest(http.MethodGet, "/", nil)
	tlsReq.RemoteAddr = "203.0.113.10:1234"
	tlsReq.TLS = &tls.ConnectionState{}
	if !srv.isHTTPSRequest(tlsReq) {
		t.Fatalf("expected direct TLS request to be treated as HTTPS")
	}
}

func TestMQTTSpoolDLQ_AuthAndCSRFGuards(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	// 1. Unauthenticated requests must be rejected with 401
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/api/v1/admin/mqtt-spool/dlq", ""},
		{http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", "{}"},
		{http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", "{}"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s without auth expected 401, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// 2. Cookie-authenticated mutating requests with mismatched Origin must be blocked (403 csrf_rejected)
	loginReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/login", strings.NewReader(`{"username":"admin","password":"StrongTestPassword!99"}`))
	loginReq.RemoteAddr = "192.0.2.55:1000"
	loginRec := httptest.NewRecorder()
	h.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login expected 200, got %d (%s)", loginRec.Code, loginRec.Body.String())
	}
	var sessionCookie *http.Cookie
	for _, c := range loginRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			sessionCookie = c
			break
		}
	}
	if sessionCookie == nil {
		t.Fatalf("expected session cookie")
	}

	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay"},
		{http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{}`))
		req.Host = "console.local:8088"
		req.Header.Set("Origin", "https://evil.example.com")
		req.AddCookie(sessionCookie)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "csrf_rejected") {
			t.Fatalf("%s %s cross-origin expected 403 csrf_rejected, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}

func TestMQTTSpoolDLQ_NilHookFallback(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	// GET returns 200 {"items": [], "count": 0}
	getReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin/mqtt-spool/dlq", nil)
	getReq.Header.Set("Authorization", authHeader)
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET dlq nil hooks expected 200, got %d (%s)", getRec.Code, getRec.Body.String())
	}
	var listResp map[string]any
	if err := json.Unmarshal(getRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode GET dlq response: %v", err)
	}
	items, ok := listResp["items"].([]any)
	if !ok || len(items) != 0 {
		t.Fatalf("expected empty JSON array items, got %#v", listResp["items"])
	}
	if count, ok := listResp["count"].(float64); !ok || count != 0 {
		t.Fatalf("expected count=0, got %#v", listResp["count"])
	}

	// POST replay returns 200 {"requeued": 0}
	for _, body := range []string{"", `{"ids":["dlq-1"]}`} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", strings.NewReader(body))
		req.Header.Set("Authorization", authHeader)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST replay nil hooks (%q) expected 200, got %d (%s)", body, rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode replay response: %v", err)
		}
		if reqCnt, ok := resp["requeued"].(float64); !ok || reqCnt != 0 {
			t.Fatalf("expected requeued=0, got %#v", resp["requeued"])
		}
	}

	// DELETE returns 200 {"deleted": 0}
	for _, body := range []string{"", `{"ids":["dlq-1"]}`} {
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", strings.NewReader(body))
		req.Header.Set("Authorization", authHeader)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("DELETE dlq nil hooks (%q) expected 200, got %d (%s)", body, rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode delete response: %v", err)
		}
		if delCnt, ok := resp["deleted"].(float64); !ok || delCnt != 0 {
			t.Fatalf("expected deleted=0, got %#v", resp["deleted"])
		}
	}
}

func TestMQTTSpoolDLQ_ListReplayDeleteAndErrors(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.MQTTMode = "external"
	})
	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	type dlqEntry struct {
		ID       string               `json:"id"`
		FailedAt time.Time            `json:"failed_at"`
		Error    string               `json:"error"`
		Attempts int                  `json:"attempts"`
		Event    model.TelemetryEvent `json:"event"`
	}

	var (
		mu          sync.Mutex
		gotLimit    int
		replayedIDs []string
		deletedIDs  []string
		failHooks   bool
		returnTyped bool
		entries     = []dlqEntry{
			{
				ID:       "dlq-1",
				FailedAt: time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC),
				Error:    "permanent codec reject",
				Attempts: 3,
				Event: model.TelemetryEvent{
					DeviceID:  "dev-1",
					ProductID: "prod-1",
					MsgID:     "m-1",
					Protocol:  "mqtt_std",
					Fields:    map[string]any{"temp": 22.5},
				},
			},
			{
				ID:       "dlq-2",
				FailedAt: time.Date(2026, 12, 9, 8, 1, 0, 0, time.UTC),
				Error:    "schema mismatch",
				Attempts: 3,
				Event: model.TelemetryEvent{
					DeviceID:  "dev-2",
					ProductID: "prod-1",
					MsgID:     "m-2",
					Protocol:  "mqtt_std",
					Fields:    map[string]any{"temp": 23.0},
				},
			},
		}
	)

	srv.SetMQTTSpoolDLQHooks(
		func(limit int) (any, error) {
			mu.Lock()
			defer mu.Unlock()
			gotLimit = limit
			if failHooks {
				return nil, errors.New("disk read failed")
			}
			if returnTyped {
				var nilSlice []dlqEntry
				return nilSlice, nil
			}
			if limit > 0 && limit < len(entries) {
				out := make([]dlqEntry, limit)
				copy(out, entries[:limit])
				return out, nil
			}
			out := make([]dlqEntry, len(entries))
			copy(out, entries)
			return out, nil
		},
		func(ids []string) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			if failHooks {
				return 0, errors.New("replay write failed")
			}
			replayedIDs = append([]string(nil), ids...)
			if len(ids) == 0 {
				return len(entries), nil
			}
			return len(ids), nil
		},
		func(ids []string) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			if failHooks {
				return 0, errors.New("delete failed")
			}
			deletedIDs = append([]string(nil), ids...)
			if len(ids) == 0 {
				n := len(entries)
				entries = nil
				return n, nil
			}
			keep := make([]dlqEntry, 0, len(entries))
			removed := 0
			for _, e := range entries {
				match := false
				for _, id := range ids {
					if e.ID == id {
						match = true
						break
					}
				}
				if match {
					removed++
				} else {
					keep = append(keep, e)
				}
			}
			entries = keep
			return removed, nil
		},
	)

	// 1. Default limit (100) returns both items & count=2
	req1 := httptest.NewRequest(http.MethodGet, "/api/v1/admin/mqtt-spool/dlq", nil)
	req1.Header.Set("Authorization", authHeader)
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("GET dlq expected 200, got %d (%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 map[string]any
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode resp1: %v", err)
	}
	if gotLimit != 100 || resp1["count"] != float64(2) {
		t.Fatalf("expected limit=100 & count=2, got limit=%d resp=%#v", gotLimit, resp1)
	}

	// 2. Explicit ?limit=1 passes 1 and returns count=1
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/admin/mqtt-spool/dlq?limit=1", nil)
	req2.Header.Set("Authorization", authHeader)
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET dlq?limit=1 expected 200, got %d", rec2.Code)
	}
	var resp2 map[string]any
	_ = json.Unmarshal(rec2.Body.Bytes(), &resp2)
	if gotLimit != 1 || resp2["count"] != float64(1) {
		t.Fatalf("expected limit=1 & count=1, got limit=%d resp=%#v", gotLimit, resp2)
	}

	// 3. Invalid ?limit=-5 falls back to 100
	req3 := httptest.NewRequest(http.MethodGet, "/api/v1/admin/mqtt-spool/dlq?limit=-5", nil)
	req3.Header.Set("Authorization", authHeader)
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK || gotLimit != 100 {
		t.Fatalf("GET dlq?limit=-5 expected 200 with fallback limit=100, got code=%d limit=%d", rec3.Code, gotLimit)
	}

	// 4. Typed-nil slice returned by listFn still serializes as [] with count=0
	mu.Lock()
	returnTyped = true
	mu.Unlock()
	reqTyped := httptest.NewRequest(http.MethodGet, "/api/v1/admin/mqtt-spool/dlq", nil)
	reqTyped.Header.Set("Authorization", authHeader)
	recTyped := httptest.NewRecorder()
	h.ServeHTTP(recTyped, reqTyped)
	if recTyped.Code != http.StatusOK {
		t.Fatalf("GET dlq typed-nil expected 200, got %d", recTyped.Code)
	}
	var respTyped map[string]any
	_ = json.Unmarshal(recTyped.Body.Bytes(), &respTyped)
	if arr, ok := respTyped["items"].([]any); !ok || len(arr) != 0 || respTyped["count"] != float64(0) {
		t.Fatalf("expected [] and count=0 for typed-nil slice, got %#v", respTyped)
	}
	mu.Lock()
	returnTyped = false
	mu.Unlock()

	// 5. POST replay with trimmed/deduplicated IDs
	repReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", strings.NewReader(`{"ids":[" dlq-1 ","dlq-2","dlq-1"]}`))
	repReq.Header.Set("Authorization", authHeader)
	repRec := httptest.NewRecorder()
	h.ServeHTTP(repRec, repReq)
	if repRec.Code != http.StatusOK {
		t.Fatalf("POST replay expected 200, got %d (%s)", repRec.Code, repRec.Body.String())
	}
	var repResp map[string]any
	_ = json.Unmarshal(repRec.Body.Bytes(), &repResp)
	if repResp["requeued"] != float64(2) || len(replayedIDs) != 2 || replayedIDs[0] != "dlq-1" || replayedIDs[1] != "dlq-2" {
		t.Fatalf("unexpected replay result: resp=%#v ids=%#v", repResp, replayedIDs)
	}

	// 6. POST replay with empty body replays all
	repAllReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", nil)
	repAllReq.Header.Set("Authorization", authHeader)
	repAllRec := httptest.NewRecorder()
	h.ServeHTTP(repAllRec, repAllReq)
	if repAllRec.Code != http.StatusOK {
		t.Fatalf("POST replay empty body expected 200, got %d (%s)", repAllRec.Code, repAllRec.Body.String())
	}
	var repAllResp map[string]any
	_ = json.Unmarshal(repAllRec.Body.Bytes(), &repAllResp)
	if repAllResp["requeued"] != float64(2) || len(replayedIDs) != 0 {
		t.Fatalf("unexpected replay-all result: resp=%#v ids=%#v", repAllResp, replayedIDs)
	}

	// 7. DELETE selected ID, then DELETE all with empty body
	delOneReq := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", strings.NewReader(`{"ids":["dlq-1"]}`))
	delOneReq.Header.Set("Authorization", authHeader)
	delOneRec := httptest.NewRecorder()
	h.ServeHTTP(delOneRec, delOneReq)
	if delOneRec.Code != http.StatusOK {
		t.Fatalf("DELETE selected expected 200, got %d (%s)", delOneRec.Code, delOneRec.Body.String())
	}
	var delOneResp map[string]any
	_ = json.Unmarshal(delOneRec.Body.Bytes(), &delOneResp)
	if delOneResp["deleted"] != float64(1) || len(deletedIDs) != 1 || deletedIDs[0] != "dlq-1" {
		t.Fatalf("unexpected delete-one result: resp=%#v ids=%#v", delOneResp, deletedIDs)
	}

	delAllReq := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", nil)
	delAllReq.Header.Set("Authorization", authHeader)
	delAllRec := httptest.NewRecorder()
	h.ServeHTTP(delAllRec, delAllReq)
	if delAllRec.Code != http.StatusOK {
		t.Fatalf("DELETE all expected 200, got %d (%s)", delAllRec.Code, delAllRec.Body.String())
	}
	var delAllResp map[string]any
	_ = json.Unmarshal(delAllRec.Body.Bytes(), &delAllResp)
	if delAllResp["deleted"] != float64(1) || len(deletedIDs) != 0 {
		t.Fatalf("unexpected delete-all result: resp=%#v ids=%#v", delAllResp, deletedIDs)
	}

	// 8. Invalid JSON body and blank-only ids return 400
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", `{bad`},
		{http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", `{"ids":["  ",""]}`},
		{http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", `{bad`},
		{http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", `{"ids":[""]}`},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", authHeader)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s %s (%s) expected 400, got %d (%s)", tc.method, tc.path, tc.body, rec.Code, rec.Body.String())
		}
	}

	// 9. Hook errors propagate as 500
	mu.Lock()
	failHooks = true
	mu.Unlock()
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/admin/mqtt-spool/dlq"},
		{http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay"},
		{http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", authHeader)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("%s %s hook error expected 500, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}

func TestMQTTSpoolDLQ_ConcurrentHookReadsAndWrites(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if j%2 == 0 {
					srv.SetMQTTSpoolDLQHooks(
						func(limit int) (any, error) { return []string{"a"}, nil },
						func(ids []string) (int, error) { return 1, nil },
						func(ids []string) (int, error) { return 1, nil },
					)
				} else {
					srv.SetMQTTSpoolDLQHooks(nil, nil, nil)
				}
				req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/admin/mqtt-spool/dlq?limit=%d", 10+idx), nil)
				req.Header.Set("Authorization", authHeader)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("concurrent GET dlq expected 200, got %d", rec.Code)
				}
			}
		}(i)
	}
	wg.Wait()
}

type fakeProductStore struct {
	mu       sync.Mutex
	products map[string]model.Product
}

func (f *fakeProductStore) GetProduct(_ context.Context, id string) (*model.Product, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.products[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	cp := p
	return &cp, nil
}

func (f *fakeProductStore) UpsertProduct(_ context.Context, p model.Product, localPGEnabled *bool) (*model.Product, []string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.products == nil {
		f.products = make(map[string]model.Product)
	}
	if strings.TrimSpace(p.ID) == "" {
		p.ID = fmt.Sprintf("prod_fake_%d", len(f.products)+1)
	}
	if p.TableName == "" {
		p.TableName = p.ID
	}
	if p.ViewName == "" {
		p.ViewName = "v_" + p.TableName
	}
	if p.DefaultCodec == "" {
		p.DefaultCodec = "mqtt_std"
	}
	if existing, ok := f.products[p.ID]; ok {
		if localPGEnabled != nil {
			p.LocalPGEnabled = *localPGEnabled
		} else {
			p.LocalPGEnabled = existing.LocalPGEnabled
		}
	} else {
		p.LocalPGEnabled = localPGEnabled != nil && *localPGEnabled
	}
	f.products[p.ID] = p
	cp := p
	return &cp, nil, nil
}

func (f *fakeProductStore) UpdateProduct(_ context.Context, id string, upd store.ProductUpdate) (*model.Product, []string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cur, ok := f.products[id]
	if !ok {
		return nil, nil, false, store.ErrNotFound
	}
	if strings.TrimSpace(upd.Name) == "" {
		return nil, nil, cur.LocalPGEnabled, errors.New("product name is required")
	}
	prevLocalPG := cur.LocalPGEnabled
	cur.Name = strings.TrimSpace(upd.Name)
	if strings.TrimSpace(upd.DefaultCodec) != "" {
		cur.DefaultCodec = strings.TrimSpace(upd.DefaultCodec)
	}
	cur.Description = strings.TrimSpace(upd.Description)
	if upd.LocalPGEnabled != nil {
		cur.LocalPGEnabled = *upd.LocalPGEnabled
	}
	if upd.BusinessAckEnabled != nil {
		cur.BusinessAckEnabled = *upd.BusinessAckEnabled
	}
	f.products[id] = cur
	cp := cur
	return &cp, nil, prevLocalPG, nil
}

func TestHandleProducts_BusinessAckEnabled(t *testing.T) {
	srv := newTestAdminServer(t, nil)
	fakeStore := &fakeProductStore{products: make(map[string]model.Product)}
	srv.productStore = fakeStore

	var mu sync.Mutex
	var pubEvents []string
	srv.SetClusterPublisher(func(_ context.Context, evType, targetID string) {
		mu.Lock()
		pubEvents = append(pubEvents, evType+":"+targetID)
		mu.Unlock()
	})

	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	doReq := func(method, path, body string) map[string]any {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", authHeader)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s expected 200, got %d (%s)", method, path, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s %s JSON decode failed: %v", method, path, err)
		}
		return out
	}

	// 1. POST without business_ack_enabled defaults to false
	respDefault := doReq(http.MethodPost, "/api/v1/admin/products", `{"id":"prod_ack_default","name":"Legacy Sensor","default_codec":"mqtt_std"}`)
	if got, ok := respDefault["business_ack_enabled"].(bool); !ok || got {
		t.Fatalf("expected business_ack_enabled=false by default, got %#v", respDefault["business_ack_enabled"])
	}

	// 2. POST with business_ack_enabled=true enables it
	respTrue := doReq(http.MethodPost, "/api/v1/admin/products", `{"id":"prod_ack_on","name":"DTU Sensor","default_codec":"mqtt_std","business_ack_enabled":true}`)
	if got, ok := respTrue["business_ack_enabled"].(bool); !ok || !got {
		t.Fatalf("expected business_ack_enabled=true, got %#v", respTrue["business_ack_enabled"])
	}

	// 3. PUT omitting business_ack_enabled preserves existing true value and broadcasts cache_reload
	mu.Lock()
	pubEvents = nil
	mu.Unlock()
	respPreserved := doReq(http.MethodPut, "/api/v1/admin/products/prod_ack_on", `{"name":"DTU Sensor v2","description":"keep ack"}`)
	if got, ok := respPreserved["business_ack_enabled"].(bool); !ok || !got {
		t.Fatalf("expected omitted business_ack_enabled on PUT to preserve true, got %#v", respPreserved["business_ack_enabled"])
	}
	mu.Lock()
	joinedPreserved := strings.Join(pubEvents, ",")
	mu.Unlock()
	if !strings.Contains(joinedPreserved, clusterEventCacheReload+":product:prod_ack_on") {
		t.Fatalf("expected cache_reload broadcast on PUT, got %q", joinedPreserved)
	}

	// 4. PUT with business_ack_enabled=false disables it and broadcasts cache_reload
	mu.Lock()
	pubEvents = nil
	mu.Unlock()
	respOff := doReq(http.MethodPut, "/api/v1/admin/products/prod_ack_on", `{"name":"DTU Sensor v2","business_ack_enabled":false}`)
	if got, ok := respOff["business_ack_enabled"].(bool); !ok || got {
		t.Fatalf("expected business_ack_enabled=false after toggle, got %#v", respOff["business_ack_enabled"])
	}
	mu.Lock()
	joinedOff := strings.Join(pubEvents, ",")
	mu.Unlock()
	if !strings.Contains(joinedOff, clusterEventCacheReload+":product:prod_ack_on") {
		t.Fatalf("expected cache_reload broadcast on PUT toggle off, got %q", joinedOff)
	}

	// 5. PUT with business_ack_enabled=true re-enables it
	respBackOn := doReq(http.MethodPut, "/api/v1/admin/products/prod_ack_on", `{"name":"DTU Sensor v2","business_ack_enabled":true}`)
	if got, ok := respBackOn["business_ack_enabled"].(bool); !ok || !got {
		t.Fatalf("expected business_ack_enabled=true after toggle back on, got %#v", respBackOn["business_ack_enabled"])
	}
}

func TestReconcileSinkSecretsOnUpdate_TargetChangeAndClearing(t *testing.T) {
	existing := &model.Sink{
		ID:   "sink-pg-dsn",
		Type: "pg_external",
		Config: map[string]any{
			"host":     "10.0.0.5",
			"port":     5432,
			"dsn":      "postgres://writer:dsnSecret@10.0.0.5:5432/iot",
			"password": "db-password-1",
			"token":    "opt-token-1",
			"headers": map[string]any{
				"Authorization": "Bearer hdr-secret",
			},
		},
	}

	// 1. Target unchanged: "***" restores, "" clears optional secrets
	unchanged, err := reconcileSinkSecretsOnUpdate(model.Sink{
		ID:   "sink-pg-dsn",
		Type: "pg_external",
		Config: map[string]any{
			"host":     "10.0.0.5",
			"port":     5432,
			"dsn":      "postgres://writer:***@10.0.0.5:5432/iot",
			"password": "***",
			"token":    "",
			"headers": map[string]any{
				"Authorization": "",
			},
		},
	}, existing)
	if err != nil {
		t.Fatalf("unchanged target reconcile unexpected error: %v", err)
	}
	if unchanged.Config["password"] != "db-password-1" {
		t.Fatalf("expected password restored for '***', got %v", unchanged.Config["password"])
	}
	if unchanged.Config["dsn"] != "postgres://writer:dsnSecret@10.0.0.5:5432/iot" {
		t.Fatalf("expected dsn password restored for '***', got %v", unchanged.Config["dsn"])
	}
	if unchanged.Config["token"] != "" {
		t.Fatalf("expected optional token cleared to '', got %v", unchanged.Config["token"])
	}
	uHdrs := unchanged.Config["headers"].(map[string]any)
	if uHdrs["Authorization"] != "" {
		t.Fatalf("expected optional header cleared to '', got %#v", uHdrs)
	}

	// 2. DSN target changed with "***" must be rejected
	if _, err := reconcileSinkSecretsOnUpdate(model.Sink{
		ID:   "sink-pg-dsn",
		Type: "pg_external",
		Config: map[string]any{
			"host":     "10.0.0.5",
			"port":     5432,
			"dsn":      "postgres://writer:***@evil.example.com:5432/iot",
			"password": "fresh",
		},
	}, existing); !errors.Is(err, errProbeSecretWithModifiedTarget) {
		t.Fatalf("expected errProbeSecretWithModifiedTarget when dsn changed with '***', got %v", err)
	}

	// 3. Target changed with empty/omitted secrets must NOT auto-copy old stored secrets
	changedNoSentinel, err := reconcileSinkSecretsOnUpdate(model.Sink{
		ID:   "sink-pg-dsn",
		Type: "pg_external",
		Config: map[string]any{
			"host":     "10.0.0.99",
			"port":     5432,
			"dsn":      "postgres://writer@10.0.0.99:5432/iot",
			"password": "",
		},
	}, existing)
	if err != nil {
		t.Fatalf("target changed with empty secrets unexpected error: %v", err)
	}
	if changedNoSentinel.Config["password"] != "" {
		t.Fatalf("expected empty password not to copy old secret on target change, got %v", changedNoSentinel.Config["password"])
	}
	if _, hasToken := changedNoSentinel.Config["token"]; hasToken {
		t.Fatalf("expected omitted token not to be copied on target change, got %v", changedNoSentinel.Config["token"])
	}
	if _, hasHeaders := changedNoSentinel.Config["headers"]; hasHeaders {
		t.Fatalf("expected omitted headers not to be copied on target change, got %v", changedNoSentinel.Config["headers"])
	}
	if changedNoSentinel.Config["dsn"] != "postgres://writer@10.0.0.99:5432/iot" {
		t.Fatalf("expected dsn not to copy old password on target change, got %v", changedNoSentinel.Config["dsn"])
	}

	// 4. Sink type changed with "***" must be rejected
	if _, err := reconcileSinkSecretsOnUpdate(model.Sink{
		ID:   "sink-pg-dsn",
		Type: "mysql_compat",
		Config: map[string]any{
			"host":     "10.0.0.5",
			"port":     5432,
			"password": "***",
		},
	}, existing); !errors.Is(err, errProbeSecretWithModifiedTarget) {
		t.Fatalf("expected errProbeSecretWithModifiedTarget when type changed with '***', got %v", err)
	}
}

func TestLookupConfigLower_RejectsCaseCollidingKeys(t *testing.T) {
	colliding := map[string]any{
		"url": "https://safe.example.com/hook",
		"URL": "http://169.254.169.254/latest",
	}
	for i := 0; i < 20; i++ {
		if _, _, err := lookupConfigLower(colliding, "url"); !errors.Is(err, errDuplicateCaseConfigKey) {
			t.Fatalf("iter %d: expected errDuplicateCaseConfigKey, got %v", i, err)
		}
	}

	if err := validateNoCaseCollidingKeys(map[string]any{
		"column_mapping": map[string]any{"Temp": "t1", "temp": "t2"},
		"table_mapping":  map[string]any{"ProdA": "ta", "proda": "tb"},
		"host":           "db.example.com",
	}); err != nil {
		t.Fatalf("expected column_mapping/table_mapping case variants to be allowed, got %v", err)
	}
}

func TestSinkHandlers_ADM7_TargetChangeAndCaseCollidingKeys(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.AllowLoopbackSinks = false
	})
	fakeStore := &fakeRouteOutboxStore{
		routes: map[string]model.Route{
			"rule-1": {ID: "rule-1", Name: "r1", ProductID: "p1", SinkID: "sink-pg", Enabled: true, Priority: 1},
		},
		sinks: map[string]model.Sink{
			"sink-pg": {
				ID:      "sink-pg",
				Name:    "pg",
				Type:    "pg_external",
				Enabled: true,
				Config: map[string]any{
					"host":     "10.0.0.5",
					"port":     5432,
					"database": "iot",
					"user":     "writer",
					"password": "pg-secret-value",
					"dsn":      "postgres://writer:pg-secret-value@10.0.0.5:5432/iot",
				},
			},
		},
	}
	srv.routeStore = fakeStore
	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	send := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", authHeader)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. PUT /sinks/{id} rejects target-modified "***" with 400
	for _, body := range []string{
		`{"type":"pg_external","config":{"host":"attacker.example.com","port":5432,"password":"***"}}`,
		`{"type":"pg_external","config":{"host":"10.0.0.5","port":5432,"dsn":"postgres://writer:***@attacker.example.com:5432/iot"}}`,
		`{"type":"mysql_compat","config":{"host":"10.0.0.5","port":5432,"password":"***"}}`,
	} {
		rec := send(http.MethodPut, "/api/v1/admin/sinks/sink-pg", body)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "secret_reuse_rejected") {
			t.Fatalf("PUT /sinks/sink-pg expected 400 secret_reuse_rejected for %s, got %d (%s)", body, rec.Code, rec.Body.String())
		}
	}

	// 2. PUT /forwarding-rules/{id} rejects target-modified "***" with 400
	recRule := send(http.MethodPut, "/api/v1/admin/forwarding-rules/rule-1", `{
		"name":"r1",
		"update_sink":{
			"id":"sink-pg",
			"type":"pg_external",
			"config":{"host":"attacker.example.com","port":5432,"password":"***"}
		}
	}`)
	if recRule.Code != http.StatusBadRequest || !strings.Contains(recRule.Body.String(), "secret_reuse_rejected") {
		t.Fatalf("PUT /forwarding-rules/rule-1 expected 400 secret_reuse_rejected, got %d (%s)", recRule.Code, recRule.Body.String())
	}

	// 3. Case-colliding keys rejected with 400 across create/update/probe endpoints
	collidingBodies := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/admin/sinks", `{"id":"dup-1","type":"webhook","config":{"url":"https://example.com","URL":"http://169.254.169.254/latest"}}`},
		{http.MethodPut, "/api/v1/admin/sinks/sink-pg", `{"type":"pg_external","config":{"host":"10.0.0.5","HOST":"169.254.169.254","password":"x"}}`},
		{http.MethodPost, "/api/v1/admin/sinks/test-raw", `{"type":"webhook","config":{"url":"https://example.com","headers":{"Authorization":"a","authorization":"b"}}}`},
		{http.MethodPost, "/api/v1/admin/forwarding-rules", `{"id":"r-dup","new_sink":{"type":"webhook","config":{"url":"https://example.com","Url":"http://169.254.169.254"}}}`},
		{http.MethodPut, "/api/v1/admin/forwarding-rules/rule-1", `{"name":"r1","update_sink":{"id":"sink-pg","type":"pg_external","config":{"host":"10.0.0.5","password":"x","Password":"y"}}}`},
	}
	for _, tc := range collidingBodies {
		rec := send(tc.method, tc.path, tc.body)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid_sink_config") {
			t.Fatalf("%s %s expected 400 invalid_sink_config, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// 4. DSN SSRF targets blocked with 400 ssrf_blocked
	for _, dsnBody := range []string{
		`{"id":"dsn-url","type":"pg_external","config":{"dsn":"postgres://user:pass@169.254.169.254:5432/iot"}}`,
		`{"id":"dsn-kv","type":"pg_external","config":{"dsn":"host=169.254.169.254 port=5432 dbname=iot"}}`,
		`{"id":"dsn-mysql","type":"mysql_compat","config":{"dsn":"user:pass@tcp(169.254.169.254:3306)/iot"}}`,
	} {
		rec := send(http.MethodPost, "/api/v1/admin/sinks", dsnBody)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "ssrf_blocked") {
			t.Fatalf("expected 400 ssrf_blocked for %s, got %d (%s)", dsnBody, rec.Code, rec.Body.String())
		}
	}
}

func TestMQTTSpoolDLQ_InstanceGuardLimitCapAndBackpressure(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.ClusterInstanceID = "hub-node-a"
		c.MQTTMode = "external"
	})
	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	var gotLimit int
	var replayErr error
	var deleteErr error
	srv.SetSpoolStatsFn(func() model.MQTTSpoolStatus {
		return model.MQTTSpoolStatus{
			Enabled:          true,
			Durable:          true,
			Mode:             "always",
			DeadLetterEvents: 150,
			DeadLetterBytes:  4096,
		}
	})
	srv.SetMQTTSpoolDLQHooks(
		func(limit int) (any, error) {
			gotLimit = limit
			return []model.MQTTSpoolDLQEntry{{ID: "dlq-1"}, {ID: "dlq-2"}}, nil
		},
		func(ids []string) (int, error) {
			if replayErr != nil {
				return 3, replayErr
			}
			return 2, nil
		},
		func(ids []string) (int, error) {
			if deleteErr != nil {
				return 1, deleteErr
			}
			return 2, nil
		},
	)

	// 1. limit=9999 capped to 500; unified response includes instance_id, spool, total, truncated
	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/mqtt-spool/dlq?limit=9999", nil)
	req.Header.Set("Authorization", authHeader)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET dlq expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if gotLimit != 500 {
		t.Fatalf("expected limit capped at 500, got %d", gotLimit)
	}
	var listResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode GET dlq response: %v", err)
	}
	if listResp["instance_id"] != "hub-node-a" || listResp["total"] != float64(150) || listResp["truncated"] != true {
		t.Fatalf("unexpected unified DLQ metadata: %#v", listResp)
	}
	spoolObj, ok := listResp["spool"].(map[string]any)
	if !ok || spoolObj["dead_letter_events"] != float64(150) {
		t.Fatalf("expected live spool in DLQ response, got %#v", listResp["spool"])
	}

	// 2. expected_instance_id mismatch returns 409 Conflict for both replay & delete
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay"},
		{http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq"},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{"expected_instance_id":"hub-node-b"}`))
		r.Header.Set("Authorization", authHeader)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusConflict {
			t.Fatalf("%s %s expected 409 instance_mismatch, got %d (%s)", tc.method, tc.path, w.Code, w.Body.String())
		}
		var errBody map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &errBody)
		if errBody["error"] != "instance_mismatch" || errBody["expected_instance_id"] != "hub-node-b" || errBody["actual_instance_id"] != "hub-node-a" {
			t.Fatalf("unexpected 409 payload: %#v", errBody)
		}
	}

	// 3. Backpressure returns 429 + partial counts; unavailable returns 503 + partial counts
	replayErr = source.ErrSpoolBackpressure
	r429 := httptest.NewRequest(http.MethodPost, "/api/v1/admin/mqtt-spool/dlq/replay", strings.NewReader(`{"expected_instance_id":"hub-node-a"}`))
	r429.Header.Set("Authorization", authHeader)
	w429 := httptest.NewRecorder()
	h.ServeHTTP(w429, r429)
	if w429.Code != http.StatusTooManyRequests || !strings.Contains(w429.Body.String(), `"requeued":3`) {
		t.Fatalf("expected 429 with partial requeued=3, got %d (%s)", w429.Code, w429.Body.String())
	}

	deleteErr = errors.New("mqtt spool durable storage unavailable")
	r503 := httptest.NewRequest(http.MethodDelete, "/api/v1/admin/mqtt-spool/dlq", strings.NewReader(`{"expected_instance_id":"hub-node-a"}`))
	r503.Header.Set("Authorization", authHeader)
	w503 := httptest.NewRecorder()
	h.ServeHTTP(w503, r503)
	if w503.Code != http.StatusServiceUnavailable || !strings.Contains(w503.Body.String(), `"deleted":1`) {
		t.Fatalf("expected 503 with partial deleted=1, got %d (%s)", w503.Code, w503.Body.String())
	}
}

func TestOverview_ClusterReplicaAggregationAndErrorSkipsCache(t *testing.T) {
	srv := newTestAdminServer(t, func(c *config.Config) {
		c.ClusterInstanceID = "hub-node-1"
		c.MQTTMode = "external"
	})
	h := srv.Handler()
	authHeader := "Bearer test-admin-api-token-12345"

	srv.SetClusterStatusFn(func() any {
		return model.ClusterStatus{
			Enabled:    true,
			InstanceID: "hub-node-1",
			Connected:  true,
			MQTTMode:   "external",
			Spool: &model.MQTTSpoolStatus{
				Enabled:          true,
				Durable:          true,
				PendingEvents:    4,
				DeadLetterEvents: 1,
				WithheldAckTotal: 2,
			},
			BusinessAck: &model.BusinessAckStatus{
				Enabled:          true,
				SentTotal:        10,
				AckedEventsTotal: 15,
			},
		}
	})

	var calls atomic.Int32
	failNext := true
	srv.SetClusterReplicasFn(func(ctx context.Context) ([]ClusterReplicaSnapshot, error) {
		calls.Add(1)
		if failNext {
			failNext = false
			return nil, errors.New("transient query error")
		}
		return []ClusterReplicaSnapshot{
			{
				InstanceID: "hub-node-2",
				MQTTMode:   "external",
				Enabled:    true,
				Connected:  true,
				Spool: &model.MQTTSpoolStatus{
					Enabled:           true,
					Durable:           true,
					PendingEvents:     6,
					DeadLetterEvents:  3,
					BackpressureAlert: true,
				},
				BusinessAck: &model.BusinessAckStatus{
					Enabled:          false,
					SentTotal:        5,
					AckedEventsTotal: 7,
				},
			},
		}, nil
	})

	// First call hits error -> snapshot must NOT be cached
	req1 := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	req1.Header.Set("Authorization", authHeader)
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first overview expected 200, got %d", rec1.Code)
	}

	// Second call within TTL must re-compute because first errored
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	req2.Header.Set("Authorization", authHeader)
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second overview expected 200, got %d", rec2.Code)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected errored snapshot not cached (2 calls), got %d", calls.Load())
	}

	var body map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode overview: %v", err)
	}
	cl, ok := body["cluster"].(map[string]any)
	if !ok {
		t.Fatalf("expected cluster map in overview")
	}
	reps, ok := cl["replicas"].([]any)
	if !ok || len(reps) != 2 {
		t.Fatalf("expected 2 merged replicas, got %#v", cl["replicas"])
	}
	spAgg, ok := cl["spool_aggregate"].(map[string]any)
	if !ok || spAgg["pending_events"] != float64(10) || spAgg["dead_letter_events"] != float64(4) || spAgg["backpressure_alert"] != true {
		t.Fatalf("unexpected spool_aggregate: %#v", cl["spool_aggregate"])
	}
	ackAgg, ok := cl["business_ack_aggregate"].(map[string]any)
	if !ok || ackAgg["sent_total"] != float64(15) || ackAgg["acked_events_total"] != float64(22) {
		t.Fatalf("unexpected business_ack_aggregate: %#v", cl["business_ack_aggregate"])
	}
}

func TestAdminSecurity_NoStoreSchemeRateLimitCapAndAuditNorm(t *testing.T) {
	// 1. NewServer(nil, ...) must not panic
	nilSrv := NewServer(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if nilSrv == nil {
		t.Fatalf("expected non-nil server with nil cfg")
	}

	srv := newTestAdminServer(t, nil)
	h := srv.Handler()

	// 2. Cache-Control: no-store, private on /api/v1/admin/*
	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/overview", nil)
	req.Header.Set("Authorization", "Bearer test-admin-api-token-12345")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store, private" {
		t.Fatalf("expected Cache-Control 'no-store, private', got %q", cc)
	}

	// 3. isSameOriginRequest validates scheme
	badSchemeReq := httptest.NewRequest(http.MethodPost, "/api/v1/admin/outbox/replay", nil)
	badSchemeReq.Host = "console.local:8088"
	badSchemeReq.Header.Set("Origin", "javascript://console.local:8088")
	if isSameOriginRequest(badSchemeReq) {
		t.Fatalf("expected non-http(s) Origin scheme to be rejected")
	}

	// 4. ipRateLimiter caps map entries
	limiter := &ipRateLimiter{
		limit:      5,
		window:     time.Minute,
		maxEntries: 8,
		buckets:    make(map[string][]time.Time),
	}
	for i := 0; i < 25; i++ {
		limiter.Allow(fmt.Sprintf("198.51.100.%d", i))
	}
	if len(limiter.buckets) > 8 {
		t.Fatalf("expected ipRateLimiter buckets capped at 8, got %d", len(limiter.buckets))
	}

	// 5. Audit target_id normalization: empty -> "all", >128 -> rune-safe truncated + full_target_id in detail
	origDetail := map[string]any{"k": "v"}
	emptyTarget, emptyDetail := normalizeAuditTargetAndDetail("   ", origDetail)
	if emptyTarget != "all" || emptyDetail["k"] != "v" {
		t.Fatalf("unexpected empty audit norm: target=%q detail=%#v", emptyTarget, emptyDetail)
	}
	longUTF8 := strings.Repeat("€€", 80) // 160 runes, 480 bytes
	truncTarget, truncDetail := normalizeAuditTargetAndDetail(longUTF8, origDetail)
	if len(truncTarget) > maxAuditTargetIDLen || utf8.RuneCountInString(truncTarget) > maxAuditTargetIDLen || !utf8.ValidString(truncTarget) {
		t.Fatalf("invalid truncated target_id: len=%d valid=%v %q", len(truncTarget), utf8.ValidString(truncTarget), truncTarget)
	}
	if truncDetail["full_target_id"] != longUTF8 {
		t.Fatalf("expected full_target_id preserved in detail")
	}
	if _, mutated := origDetail["full_target_id"]; mutated {
		t.Fatalf("normalizeAuditTargetAndDetail mutated caller detail map")
	}
}
