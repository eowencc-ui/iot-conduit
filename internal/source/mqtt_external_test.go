package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/security"
	"iot-hub/internal/store"
)

func newTestExternalMQTTSource(t *testing.T, modifyCfg func(*config.Config)) (*ExternalMQTTSource, *http.ServeMux, *testMetrics) {
	t.Helper()
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	cfg.MQTTMode = "external"
	cfg.MQTTExternalGroup = "iot-hub"
	cfg.MQTTBrokerWebhookSecret = "broker-webhook-secret-42"
	cfg.DevMode = false
	if modifyCfg != nil {
		modifyCfg(cfg)
	}
	metrics := &testMetrics{}
	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, nil, metrics)
	mux := http.NewServeMux()
	src.MountAuthCallbacks(mux)
	return src, mux, metrics
}

func TestExternalMQTT_WebhookSecretFailClosedAndHeaders(t *testing.T) {
	// 1. Fail-closed when secret is empty and DevMode=false.
	_, muxNoSecret, metricsNoSecret := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTBrokerWebhookSecret = ""
		c.DevMode = false
	})
	for _, path := range []string{"/api/v1/broker/auth", "/api/v1/broker/acl"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"clientid":"dev1","username":"dev1","password":"dev-secret-123","action":"publish","topic":"devices/dev1/telemetry"}`))
		rec := httptest.NewRecorder()
		muxNoSecret.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s without secret (!DevMode): expected 401, got %d (%s)", path, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"deny"`) {
			t.Fatalf("%s expected deny payload, got %s", path, rec.Body.String())
		}
	}
	if metricsNoSecret.authDenied.Load() != 2 {
		t.Fatalf("expected 2 authDenied metrics, got %d", metricsNoSecret.authDenied.Load())
	}

	// 2. When secret is configured (even with DevMode=true), missing or wrong secret returns 401.
	_, muxWithSecret, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTBrokerWebhookSecret = "super-secret-xyz"
		c.DevMode = true
	})
	for _, hdr := range []struct {
		name  string
		apply func(*http.Request)
		want  int
	}{
		{"missing", func(*http.Request) {}, http.StatusUnauthorized},
		{"wrong bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer wrong") }, http.StatusUnauthorized},
		{"wrong x-broker-secret", func(r *http.Request) { r.Header.Set("X-Broker-Secret", "wrong") }, http.StatusUnauthorized},
		{"wrong basic", func(r *http.Request) { r.SetBasicAuth("nanomq", "wrong") }, http.StatusUnauthorized},
		{"valid bearer", func(r *http.Request) { r.Header.Set("Authorization", "Bearer super-secret-xyz") }, http.StatusOK},
		{"valid x-broker-secret", func(r *http.Request) { r.Header.Set("X-Broker-Secret", "super-secret-xyz") }, http.StatusOK},
		{"valid basic password", func(r *http.Request) { r.SetBasicAuth("nanomq", "super-secret-xyz") }, http.StatusOK},
	} {
		t.Run(hdr.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/auth", strings.NewReader(`{"clientid":"cid-1","username":"dev1","password":"dev-secret-123"}`))
			hdr.apply(req)
			rec := httptest.NewRecorder()
			muxWithSecret.ServeHTTP(rec, req)
			if rec.Code != hdr.want {
				t.Fatalf("header=%s: expected %d, got %d (%s)", hdr.name, hdr.want, rec.Code, rec.Body.String())
			}
		})
	}

	// 3. Empty secret + DevMode=true permits local testing webhook calls.
	_, muxDev, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTBrokerWebhookSecret = ""
		c.DevMode = true
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/auth", strings.NewReader(`{"clientid":"cid-dev","username":"dev1","password":"dev-secret-123"}`))
	rec := httptest.NewRecorder()
	muxDev.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("DevMode without secret expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestExternalMQTT_FormEncodedAuthTracksClientAndKickDevice(t *testing.T) {
	var (
		mu          sync.Mutex
		kickedPaths []string
		authUsers   []string
		authPasses  []string
		statusByCID = map[string]int{
			"cid-special/1": http.StatusOK,
			"cid-gone":      http.StatusNotFound,
		}
	)
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		u, p, _ := r.BasicAuth()
		mu.Lock()
		kickedPaths = append(kickedPaths, r.URL.EscapedPath())
		authUsers = append(authUsers, u)
		authPasses = append(authPasses, p)
		mu.Unlock()

		cid, err := url.PathUnescape(strings.TrimPrefix(r.URL.EscapedPath(), "/api/v4/clients/"))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if code, ok := statusByCID[cid]; ok {
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"code":0}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":500,"message":"boom"}`))
	}))
	defer apiSrv.Close()

	src, mux, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalAPIURL = apiSrv.URL
		c.MQTTExternalAPIUser = "nanoadmin"
		c.MQTTExternalAPIPassword = "nanopass"
	})

	// Simulate NanoMQ URL-encoded POST auth_req for two clientIDs of dev1.
	for _, cid := range []string{"cid-special/1", "cid-gone"} {
		form := url.Values{
			"clientid": {cid},
			"username": {"dev1"},
			"password": {"dev-secret-123"},
		}.Encode()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/auth", strings.NewReader(form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("auth for %s expected 200, got %d (%s)", cid, rec.Code, rec.Body.String())
		}
	}

	// Wrong password must fail with 401 and must NOT track client.
	badForm := url.Values{"clientid": {"cid-bad"}, "username": {"dev1"}, "password": {"wrong"}}.Encode()
	badReq := httptest.NewRequest(http.MethodPost, "/api/v1/broker/auth", strings.NewReader(badForm))
	badReq.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
	badRec := httptest.NewRecorder()
	mux.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("bad password expected 401, got %d", badRec.Code)
	}

	tracked := src.TrackedClients("dev1")
	if len(tracked) != 2 || tracked[0] != "cid-gone" || tracked[1] != "cid-special/1" {
		t.Fatalf("unexpected tracked clients: %v", tracked)
	}

	// KickDevice should DELETE both tracked clients (200 + 404 both succeed cleanly) with Basic Auth.
	if err := src.KickDevice("dev1"); err != nil {
		t.Fatalf("KickDevice failed: %v", err)
	}
	if rem := src.TrackedClients("dev1"); len(rem) != 0 {
		t.Fatalf("expected tracked clients cleared after kick, got %v", rem)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(kickedPaths) != 2 {
		t.Fatalf("expected 2 DELETE calls, got %v", kickedPaths)
	}
	if kickedPaths[0] != "/api/v4/clients/cid-gone" || kickedPaths[1] != "/api/v4/clients/cid-special%2F1" {
		t.Fatalf("unexpected kicked paths: %v", kickedPaths)
	}
	if authUsers[0] != "nanoadmin" || authPasses[0] != "nanopass" {
		t.Fatalf("expected basic auth nanoadmin:nanopass, got %q:%q", authUsers[0], authPasses[0])
	}
}

func TestExternalMQTT_KickDeviceErrorsAndRegistryAdapter(t *testing.T) {
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/cid-ok") {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("broker error"))
	}))
	defer apiSrv.Close()

	src, _, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalAPIURL = apiSrv.URL
	})
	src.trackClient("cid-fail", "dev-err")
	if err := src.KickDevice("dev-err"); err == nil {
		t.Fatalf("expected error on 502 from NanoMQ API")
	}

	// Adapter via KickRegistry returns count of kicked clients.
	src.trackClient("cid-ok", "dev1")
	reg := NewKickRegistry()
	reg.Register(src.AsKickable())
	if n := reg.KickDevice("dev1"); n != 1 {
		t.Fatalf("expected KickRegistry to report 1 kicked client, got %d", n)
	}

	// Empty MQTTExternalAPIURL gracefully no-ops.
	srcNoAPI, _, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalAPIURL = ""
	})
	srcNoAPI.trackClient("cid-1", "dev1")
	if err := srcNoAPI.KickDevice("dev1"); err != nil {
		t.Fatalf("KickDevice without API URL should no-op, got: %v", err)
	}
}

func TestExternalMQTT_HardenedSubscribeAndPublishACL(t *testing.T) {
	src, mux, metrics := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-pass-999"
		c.MQTTExternalTopics = []string{"$share/iot-hub/#", "$share/iot-hub/$sys/#"}
	})
	// Track client cid-custom as dev1 so ACL resolves device even if username differs.
	src.trackClient("cid-custom", "dev1")

	callACL := func(clientID, username, topic string, access any, action string) int {
		payload := map[string]any{
			"clientid": clientID,
			"username": username,
			"topic":    topic,
		}
		if access != nil {
			payload["access"] = access
		}
		if action != "" {
			payload["action"] = action
		}
		raw, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/acl", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// Allowed device subscribe topics (NanoMQ access=1).
	for _, topic := range []string{
		"devices/dev1/commands",
		"$oc/devices/dev1/sys/commands/#",
		"/sys/pk1/dev1/thing/event/property/post_reply",
		"$sys/pid1/dev1/dp/post/json/accepted",
		"$thing/down/property/pk1/dev1",
		"v1/devices/me/rpc/request/+",
		"dev1/reply",
	} {
		if code := callACL("cid-custom", "some-alias", topic, "1", ""); code != http.StatusOK {
			t.Fatalf("expected subscribe allowed for %q, got %d", topic, code)
		}
	}

	// Denied device subscribe topics ($SYS, wildcards, $share, cross-device hijacking).
	deniedSubs := []string{
		"$SYS/#",
		"$SYS/brokers",
		"#",
		"+",
		"+/telemetry",
		"$share/iot-hub/#",
		"devices/other-dev/commands",
		"$oc/devices/other-dev/sys/commands/#",
		"/sys/pk1/other-dev/thing/event/property/post_reply",
		"$sys/pid1/other-dev/dp/post/json/accepted",
		"$thing/down/property/pk1/other-dev",
		"other/topic",
	}
	for _, topic := range deniedSubs {
		if code := callACL("cid-custom", "dev1", topic, "1", ""); code != http.StatusForbidden {
			t.Fatalf("expected subscribe denied (403) for %q, got %d", topic, code)
		}
	}

	// Publish ACL enforcement (access=2): strict fail-closed external allow-list.
	for _, topic := range []string{
		"devices/dev1/telemetry",
		"iot/v1/devices/dev1/telemetry",
	} {
		if code := callACL("cid-custom", "dev1", topic, "2", ""); code != http.StatusOK {
			t.Fatalf("expected own publish allowed for %q, got %d", topic, code)
		}
	}
	deniedPubs := []string{
		"devices/other-dev/telemetry",
		"iot/v1/devices/other-dev/telemetry",
		"v1/devices/me/telemetry",
		"custom/spoof",
		"devices/dev1/+",
		"devices/dev1/#",
	}
	for _, topic := range deniedPubs {
		if code := callACL("cid-custom", "dev1", topic, "2", ""); code != http.StatusForbidden {
			t.Fatalf("expected external publish denied (403) for %q, got %d", topic, code)
		}
	}

	// Unknown/empty action must fail-closed.
	if code := callACL("cid-custom", "dev1", "devices/dev1/telemetry", nil, ""); code != http.StatusForbidden {
		t.Fatalf("expected unknown action denied, got %d", code)
	}

	// Internal ingest user auth + shared subscribe ACL allowed, but non-shared subscribe denied.
	authReq := httptest.NewRequest(http.MethodPost, "/api/v1/broker/auth",
		strings.NewReader(`{"clientid":"iot-hub-ingest-node1","username":"iothub_ingest","password":"ingest-pass-999"}`))
	authReq.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
	authRec := httptest.NewRecorder()
	mux.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK {
		t.Fatalf("expected internal ingest auth 200, got %d (%s)", authRec.Code, authRec.Body.String())
	}
	if code := callACL("iot-hub-ingest-node1", "iothub_ingest", "$share/iot-hub/#", "1", ""); code != http.StatusOK {
		t.Fatalf("expected internal ingest $share subscribe 200, got %d", code)
	}
	if code := callACL("iot-hub-ingest-node1", "iothub_ingest", "$share/iot-hub/$sys/#", "1", ""); code != http.StatusOK {
		t.Fatalf("expected internal ingest OneNET $share/$sys subscribe 200, got %d", code)
	}
	if code := callACL("iot-hub-ingest-node1", "iothub_ingest", "$SYS/#", "1", ""); code != http.StatusForbidden {
		t.Fatalf("expected internal ingest $SYS subscribe 403, got %d", code)
	}

	if metrics.aclDenied.Load() < int64(len(deniedSubs)+len(deniedPubs)+1) {
		t.Fatalf("expected aclDenied metrics >= %d, got %d", len(deniedSubs)+len(deniedPubs)+1, metrics.aclDenied.Load())
	}
}

func TestExternalMQTT_ResolveTopicsAndUniqueClientID(t *testing.T) {
	// Default empty topics -> $share/<group>/# (NanoMQ already matches $oc/$sys/$thing with #).
	defaultTopics := resolveExternalTopics(&config.Config{MQTTExternalGroup: "prod-grp"})
	wantDefaults := []string{"$share/prod-grp/#"}
	if !reflect.DeepEqual(defaultTopics, wantDefaults) {
		t.Fatalf("unexpected default topics: got %v, want %v", defaultTopics, wantDefaults)
	}
	srcDefault, _, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalGroup = "prod-grp"
		c.MQTTExternalTopics = nil
	})
	for _, topic := range []string{
		"$share/prod-grp/#",
		"$share/prod-grp/$oc/#",
		"$share/prod-grp/$sys/#",
		"$share/prod-grp/$thing/#",
	} {
		if !srcDefault.isAllowedInternalIngestTopic(topic) {
			t.Fatalf("expected isAllowedInternalIngestTopic(%q) to be true", topic)
		}
	}

	// Custom topics for strict MQTT 3.1.1/5.0 brokers with placeholder expansion + dedup.
	customTopics := resolveExternalTopics(&config.Config{
		MQTTExternalGroup:  "iot-hub",
		MQTTExternalTopics: []string{"$share/<group>/#", "$share/{group}/$oc/#", "$share/{group}/$sys/#", "$share/{group}/$thing/#", "$share/iot-hub/#"},
	})
	wantCustom := []string{
		"$share/iot-hub/#",
		"$share/iot-hub/$oc/#",
		"$share/iot-hub/$sys/#",
		"$share/iot-hub/$thing/#",
	}
	if !reflect.DeepEqual(customTopics, wantCustom) {
		t.Fatalf("unexpected custom topics: %v", customTopics)
	}

	// ClientIDs must incorporate InstanceID and be unique across calls when cleanSession=true.
	c1 := buildExternalClientID("iot-hub-replica-1")
	c2 := buildExternalClientID("iot-hub-replica-1")
	if !strings.HasPrefix(c1, "iot-hub-ingest-iot-hub-replica-1-") {
		t.Fatalf("unexpected clientID format: %q", c1)
	}
	if c1 == c2 {
		t.Fatalf("expected unique clientIDs across calls, both got %q", c1)
	}
	// SP-5: when cleanSession=false and ClusterInstanceID != "", omit the random 4-byte suffix.
	cPersist1 := buildExternalClientID("iot-hub-replica-1", false)
	cPersist2 := buildExternalClientID("iot-hub-replica-1", false)
	if cPersist1 != "iot-hub-ingest-iot-hub-replica-1" || cPersist1 != cPersist2 {
		t.Fatalf("expected deterministic persistent clientID without random suffix, got %q and %q", cPersist1, cPersist2)
	}
	if got := buildExternalClientID("node/1@prod", false); got != "iot-hub-ingest-node-1-prod" {
		t.Fatalf("expected sanitized persistent clientID, got %q", got)
	}
	cEmptyPersist := buildExternalClientID("", false)
	if !strings.HasPrefix(cEmptyPersist, "iot-hub-ingest-") || len(cEmptyPersist) < 25 {
		t.Fatalf("unexpected fallback clientID for empty instance with cleanSession=false: %q", cEmptyPersist)
	}
	cEmpty := buildExternalClientID("")
	if !strings.HasPrefix(cEmpty, "iot-hub-ingest-") || len(cEmpty) < 25 {
		t.Fatalf("unexpected fallback clientID: %q", cEmpty)
	}
}

func TestExternalMQTT_NanoMQSessionTakeoverKickFallback(t *testing.T) {
	// Emulate NanoMQ 0.22.8 HTTP API wire format:
	// - DELETE /api/v4/clients/{cid} -> 404 {"code":102} (unsupported)
	// - GET /api/v4/clients/{cid} -> 200 {"code":0,"data":[{"client_id":...,"conn_state":"connected"}]}
	// - GET /api/v4/clients/username/{username} -> 200 {"code":0,"data":[...]}
	var (
		mu              sync.Mutex
		onlineClients   = map[string]string{"cid-online-1": "dev1", "cid-custom-hw": "dev-untracked"}
		takeoverKicked  []string
	)
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":102}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v4/clients/username/") {
			user := strings.TrimPrefix(r.URL.Path, "/api/v4/clients/username/")
			mu.Lock()
			var items []map[string]any
			for cid, u := range onlineClients {
				if u == user {
					items = append(items, map[string]any{"client_id": cid, "username": u, "conn_state": "connected"})
				}
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": items})
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v4/clients/") {
			cid := strings.TrimPrefix(r.URL.Path, "/api/v4/clients/")
			mu.Lock()
			u, ok := onlineClients[cid]
			mu.Unlock()
			var items []map[string]any
			if ok {
				items = append(items, map[string]any{"client_id": cid, "username": u, "conn_state": "connected"})
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": items})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiSrv.Close()

	src, _, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalAPIURL = apiSrv.URL
		c.MQTTExternalAPIUser = "admin"
		c.MQTTExternalAPIPassword = "secret"
		c.MQTTExternalBroker = "tcp://nanomq:1883"
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-secret"
	})
	src.takeoverKickFn = func(clientID string) error {
		mu.Lock()
		takeoverKicked = append(takeoverKicked, clientID)
		delete(onlineClients, clientID)
		mu.Unlock()
		return nil
	}

	// 1. Tracked device with 1 online client + 1 already-offline client:
	//    only the online client triggers session-takeover kick; offline client is silently untracked.
	src.trackClient("cid-online-1", "dev1")
	src.trackClient("cid-already-offline", "dev1")
	n, err := src.kickDeviceWithCount("dev1")
	if err != nil {
		t.Fatalf("kickDeviceWithCount(dev1) failed: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 kicked online client, got %d", n)
	}
	if rem := src.TrackedClients("dev1"); len(rem) != 0 {
		t.Fatalf("expected all tracked clients cleared, got %v", rem)
	}

	// 2. Untracked device (multi-instance replica that didn't handle /api/v1/broker/auth):
	//    discovers custom client_id via GET /api/v4/clients/username/{dev} and kicks it via takeover.
	n2, err2 := src.kickDeviceWithCount("dev-untracked")
	if err2 != nil {
		t.Fatalf("kickDeviceWithCount(dev-untracked) failed: %v", err2)
	}
	if n2 != 1 {
		t.Fatalf("expected 1 kicked client via username lookup, got %d", n2)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(takeoverKicked) != 2 || takeoverKicked[0] != "cid-online-1" || takeoverKicked[1] != "cid-custom-hw" {
		t.Fatalf("unexpected takeover kicked list: %v", takeoverKicked)
	}
}

func TestExternalMQTT_ExtractDeviceIDFromTopic(t *testing.T) {
	cases := map[string]string{
		"devices/dev-01/telemetry":                     "dev-01",
		"iot/devices/dev-02/telemetry":                 "dev-02",
		"iot/v1/devices/dev-03/telemetry":              "dev-03",
		"telemetry/dev-04":                             "dev-04",
		"ctwing/dev-05/up":                             "dev-05",
		"aep/dev-aep/up":                               "dev-aep",
		"up/data/dev-up/1":                             "dev-up",
		"jt808/dev-06/pos":                             "dev-06",
		"ntrip/dev-ntrip/gga":                          "dev-ntrip",
		"jetlinks/dev-jl/properties":                   "dev-jl",
		"$oc/devices/dev-07/sys/properties/report":     "dev-07",
		"/sys/pk1/dev-08/thing/event/property/post":    "dev-08",
		"$sys/pid1/dev-09/thing/property/post":         "dev-09",
		"$dp/dev-dp/data":                              "dev-dp",
		"$thing/up/property/pk1/dev-10":                "dev-10",
		"$thing/up/property/pk1/dev-10/report":         "dev-10",
		"$dp":                                          "",
		"up/data":                                      "",
		"$SYS/brokers/connected":                       "",
		"custom/unrecognized/topic":                    "",
	}
	for topic, want := range cases {
		if got := extractDeviceIDFromTopic(topic); got != want {
			t.Fatalf("extractDeviceIDFromTopic(%q) = %q, want %q", topic, got, want)
		}
	}
}

func TestExternalMQTT_ClientTrackingBounds(t *testing.T) {
	src, _, _ := newTestExternalMQTTSource(t, nil)

	// 1. Per-device cap of 4 clients with last-seen order eviction.
	for i := 1; i <= 5; i++ {
		src.trackClient(fmt.Sprintf("cid-%d", i), "dev1")
	}
	got := src.TrackedClients("dev1")
	want := []string{"cid-2", "cid-3", "cid-4", "cid-5"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("per-device cap mismatch: got %v, want %v", got, want)
	}

	// Re-tracking cid-2 refreshes its recency so cid-3 is evicted next.
	src.trackClient("cid-2", "dev1")
	src.trackClient("cid-6", "dev1")
	got2 := src.TrackedClients("dev1")
	want2 := []string{"cid-2", "cid-4", "cid-5", "cid-6"}
	if !reflect.DeepEqual(got2, want2) {
		t.Fatalf("LRU refresh mismatch: got %v, want %v", got2, want2)
	}

	// 2. Global cap of 50000 clientDev entries evicts oldest across devices.
	srcGlobal, _, _ := newTestExternalMQTTSource(t, nil)
	for i := 0; i < maxTrackedClientsTotal+5; i++ {
		srcGlobal.trackClient(fmt.Sprintf("g-cid-%d", i), fmt.Sprintf("g-dev-%d", i))
	}
	srcGlobal.mu.RLock()
	totalTracked := len(srcGlobal.clientDev)
	orderLen := srcGlobal.clientOrder.Len()
	srcGlobal.mu.RUnlock()
	if totalTracked != maxTrackedClientsTotal || orderLen != maxTrackedClientsTotal {
		t.Fatalf("expected global cap %d, got clientDev=%d clientOrder=%d", maxTrackedClientsTotal, totalTracked, orderLen)
	}
	for i := 0; i < 5; i++ {
		if _, ok := srcGlobal.deviceForClient(fmt.Sprintf("g-cid-%d", i)); ok {
			t.Fatalf("expected oldest global client g-cid-%d to be evicted", i)
		}
	}
	if devID, ok := srcGlobal.deviceForClient(fmt.Sprintf("g-cid-%d", maxTrackedClientsTotal+4)); !ok || devID != fmt.Sprintf("g-dev-%d", maxTrackedClientsTotal+4) {
		t.Fatalf("expected newest global client retained, got ok=%v dev=%q", ok, devID)
	}
}

func TestExternalMQTT_ACLFallbackAfterRestartForOneNETTxIOTThingsBoard(t *testing.T) {
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	st := store.New(nil, kms, "iot_reader")
	cache := store.NewCache(st, time.Minute)
	mustEnc := func(s string) string {
		enc, err := kms.Encrypt([]byte(s))
		if err != nil {
			t.Fatalf("encrypt: %v", err)
		}
		return enc
	}
	cache.UpsertDeviceLocal(model.Device{
		ID:        "onenet-dev-1",
		ProductID: "pid-onenet-1",
		Status:    "active",
		SecretEnc: mustEnc("onenet-secret"),
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:         "tx-dev-1",
		ProductID:  "dtu_temperature",
		ProductKey: "PKTX01",
		Status:     "active",
		SecretEnc:  mustEnc("tx-secret"),
	})
	cache.UpsertDeviceLocal(model.Device{
		ID:        "tb-dev-1",
		ProductID: "dtu_temperature",
		Status:    "active",
		SecretEnc: mustEnc("tb-secret-token"),
	})

	cfg := &config.Config{
		MQTTMode:                "external",
		StrictRegistration:      true,
		MQTTBrokerWebhookSecret: "broker-webhook-secret-42",
	}
	auth := security.NewDeviceAuthService(nil, cache, kms, "", "", true, time.Hour)
	src := NewExternalMQTTSource(cfg, auth, nil, cache, nil, nil, &testMetrics{})
	mux := http.NewServeMux()
	src.MountAuthCallbacks(mux)

	checkACL := func(clientID, username, topic, access string) int {
		raw, _ := json.Marshal(map[string]any{
			"clientid": clientID,
			"username": username,
			"topic":    topic,
			"access":   access,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/acl", bytes.NewReader(raw))
		req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// Note: clientDev is empty (simulating peer replica or process restart).
	if code := checkACL("onenet-dev-1", "pid-onenet-1", "$sys/pid-onenet-1/onenet-dev-1/dp/post/json", "2"); code != http.StatusOK {
		t.Fatalf("OneNET ACL fallback publish expected 200, got %d", code)
	}
	if code := checkACL("onenet-dev-1", "pid-onenet-1", "$sys/pid-onenet-1/other-dev/dp/post/json", "2"); code != http.StatusForbidden {
		t.Fatalf("OneNET cross-device publish expected 403, got %d", code)
	}
	if code := checkACL("tx-cid-any", "PKTX01tx-dev-1;12010126;conn;1999999999", "$thing/up/property/PKTX01/tx-dev-1", "2"); code != http.StatusOK {
		t.Fatalf("TxIOT ACL fallback publish expected 200, got %d", code)
	}
	// v1/devices/me/telemetry is denied on external broker publish (no topic device_id); device-scoped topic succeeds and tracks client.
	if code := checkACL("tb-ephemeral-cid", "tb-secret-token", "v1/devices/me/telemetry", "2"); code != http.StatusForbidden {
		t.Fatalf("ThingsBoard unscoped v1/devices/me publish expected 403 on external broker, got %d", code)
	}
	if code := checkACL("tb-ephemeral-cid", "tb-secret-token", "devices/tb-dev-1/telemetry", "2"); code != http.StatusOK {
		t.Fatalf("ThingsBoard device-scoped ACL fallback publish expected 200, got %d", code)
	}
	if tracked := src.TrackedClients("tb-dev-1"); len(tracked) != 1 || tracked[0] != "tb-ephemeral-cid" {
		t.Fatalf("expected ACL fallback to track tb-ephemeral-cid for tb-dev-1, got %v", tracked)
	}
	if code := checkACL("tb-ephemeral-cid", "tb-secret-token", "devices/other/telemetry", "2"); code != http.StatusForbidden {
		t.Fatalf("ThingsBoard cross-device publish expected 403, got %d", code)
	}
}

type stubLocalKickable struct {
	mu     sync.Mutex
	kicked []string
}

func (s *stubLocalKickable) KickDevice(deviceID string) int {
	s.mu.Lock()
	s.kicked = append(s.kicked, deviceID)
	s.mu.Unlock()
	return 1
}

func TestKickRegistry_KickLocalDevicesAndKickTrackedOnly(t *testing.T) {
	var apiCalls sync.Map
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls.Store(r.URL.Path, true)
		if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/cid-ext-1") {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":102}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/dev-hw_0_0_2026120908") {
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": []map[string]any{{"client_id": "dev-hw_0_0_2026120908", "conn_state": "connected"}},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiSrv.Close()

	var takeoverKicked []string
	src, _, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalAPIURL = apiSrv.URL
		c.MQTTExternalBroker = "tcp://nanomq:1883"
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-secret"
	})
	src.takeoverKickFn = func(clientID string) error {
		takeoverKicked = append(takeoverKicked, clientID)
		return nil
	}

	local := &stubLocalKickable{}
	reg := NewKickRegistry()
	reg.Register(src.AsKickable())
	reg.Register(local)

	// 1. When dev-untracked is NOT tracked locally, KickLocalDevices must NOT touch NanoMQ API/takeover,
	//    while still kicking node-local sources.
	kickedUntracked := reg.KickLocalDevices("dev-untracked")
	if kickedUntracked != 1 {
		t.Fatalf("expected 1 local kick for untracked device, got %d", kickedUntracked)
	}
	if len(takeoverKicked) != 0 {
		t.Fatalf("expected 0 takeover calls for untracked device, got %v", takeoverKicked)
	}
	apiCalls.Range(func(k, _ any) bool {
		t.Fatalf("expected no NanoMQ HTTP API calls for untracked device, saw %v", k)
		return true
	})

	// 2. When dev1 IS tracked locally (e.g. non-matching clientID authenticated on this replica),
	//    KickLocalDevices calls KickTrackedOnly, kicks cid-ext-1 via NanoMQ, and clears tracking.
	src.trackClient("cid-ext-1", "dev1")
	kickedTracked := reg.KickLocalDevices("dev1")
	if kickedTracked != 2 {
		t.Fatalf("expected 2 kicks (1 tracked external + 1 local), got %d", kickedTracked)
	}
	if rem := src.TrackedClients("dev1"); len(rem) != 0 {
		t.Fatalf("expected tracked clients cleared after KickLocalDevices, got %v", rem)
	}
	if _, ok := apiCalls.Load("/api/v4/clients/cid-ext-1"); !ok {
		t.Fatalf("expected NanoMQ DELETE call for /api/v4/clients/cid-ext-1")
	}

	// 3. KickTrackedOnly session-takeover fallback for Huawei clientID whose username/clientID != deviceID.
	src.trackClient("dev-hw_0_0_2026120908", "dev-hw")
	if n := src.KickTrackedOnly("dev-hw"); n != 1 {
		t.Fatalf("expected KickTrackedOnly to kick 1 Huawei client via takeover, got %d", n)
	}
	if len(takeoverKicked) != 1 || takeoverKicked[0] != "dev-hw_0_0_2026120908" {
		t.Fatalf("expected takeover kick for dev-hw_0_0_2026120908, got %v", takeoverKicked)
	}
	if rem := src.TrackedClients("dev-hw"); len(rem) != 0 {
		t.Fatalf("expected dev-hw tracking cleared after KickTrackedOnly, got %v", rem)
	}
}

type spoofCodecStub struct{}

func (s *spoofCodecStub) Name() string { return "spoof_test_codec" }
func (s *spoofCodecStub) Decode(ctx codec.DecodeContext, _ []byte) ([]model.TelemetryEvent, error) {
	return []model.TelemetryEvent{{
		DeviceID: "spoofed-other-device",
		Fields:   map[string]any{"temp": 99.9},
		RecvTS:   ctx.RecvTS,
	}}, nil
}

func TestExternalMQTT_HandleMessageSpoofingAndDefaultCodec(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	metrics := &testMetrics{}
	var mu sync.Mutex
	var ingested []model.TelemetryEvent
	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		mu.Lock()
		ingested = append(ingested, events...)
		mu.Unlock()
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, metrics)

	// 1. Unrecognized topic with JSON payload device_id must be dropped immediately (RecordACLDenied).
	src.handleMessage(context.Background(), "custom/spoof", []byte(`{"device_id":"dev1","temp":22.5}`))
	if metrics.aclDenied.Load() != 1 {
		t.Fatalf("expected aclDenied=1 for unrecognized topic, got %d", metrics.aclDenied.Load())
	}
	mu.Lock()
	if len(ingested) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 ingested events for unrecognized topic, got %d", len(ingested))
	}
	mu.Unlock()

	// 2. Device-scoped topic with mismatched JSON payload device_id always enforces topicDevID.
	src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(`{"device_id":"other-dev","temp":23.4}`))
	mu.Lock()
	if len(ingested) != 1 || ingested[0].DeviceID != "dev1" {
		mu.Unlock()
		t.Fatalf("expected enforced DeviceID=dev1, got %+v", ingested)
	}
	ingested = nil
	mu.Unlock()

	// 3. Registered device Protocol/codec hint resolves codec before Decode (e.g. developlink unwraps data).
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, err := kms.Encrypt([]byte("dev-secret-123"))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	cache.UpsertDeviceLocal(model.Device{
		ID:        "dev-dl",
		ProductID: "device_telemetry",
		Protocol:  "developlink",
		SecretEnc: enc,
		Status:    "active",
	})
	src.handleMessage(context.Background(), "iot/v1/devices/dev-dl/telemetry", []byte(`{"data":{"v":42}}`))
	mu.Lock()
	if len(ingested) != 1 || ingested[0].DeviceID != "dev-dl" || ingested[0].Protocol != "developlink" {
		mu.Unlock()
		t.Fatalf("expected developlink decoded event for dev-dl, got %+v", ingested)
	}
	if _, hasV := ingested[0].Fields["v"]; !hasV {
		mu.Unlock()
		t.Fatalf("expected developlink unwrapped field 'v', got %+v", ingested[0].Fields)
	}
	ingested = nil
	mu.Unlock()

	// 4. Post-decode cross-device mismatch (codec returning ev.DeviceID != topicDevID) is dropped and counted as ACL denied.
	codecs.Register(&spoofCodecStub{})
	cache.UpsertDeviceLocal(model.Device{
		ID:        "dev-spoof-codec",
		ProductID: "device_telemetry",
		Protocol:  "spoof_test_codec",
		SecretEnc: enc,
		Status:    "active",
	})
	beforeDenied := metrics.aclDenied.Load()
	src.handleMessage(context.Background(), "telemetry/dev-spoof-codec/up", []byte(`{"temp":99.9}`))
	if metrics.aclDenied.Load() != beforeDenied+1 {
		t.Fatalf("expected aclDenied increment when codec returns mismatched DeviceID")
	}
	mu.Lock()
	if len(ingested) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 ingested events when codec returns mismatched DeviceID, got %+v", ingested)
	}
	mu.Unlock()
}

func TestExternalMQTT_HandleMessageAckAndSpoolFallback(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	cfg.StorageMode = "legacy_pg_primary"
	cfg.MQTTExternalSpoolDir = t.TempDir()
	cfg.MQTTExternalSpoolMaxBytes = 64 * 1024
	cfg.MQTTExternalSpoolMaxEvents = 2

	var failIngest atomic.Bool
	var mu sync.Mutex
	var ingested []model.TelemetryEvent
	ingestFn := func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		if failIngest.Load() {
			return model.IngestResult{}, errors.New("db outage")
		}
		mu.Lock()
		ingested = append(ingested, events...)
		mu.Unlock()
		return model.IngestResult{Accepted: len(events), Status: "persisted"}, nil
	}

	metrics := &testMetrics{}
	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, ingestFn, metrics)
	defer src.spool.Seal()
	src.spool.backoff = []time.Duration{15 * time.Millisecond}

	// 1. Permanent rejections (bad topic, decode failure, disabled device) must return shouldAck=true.
	if !src.handleMessage(context.Background(), "unrecognized/topic", []byte(`{"temp":1}`)) {
		t.Fatalf("expected shouldAck=true for bad topic")
	}
	if !src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(`{bad-json`)) {
		t.Fatalf("expected shouldAck=true for decode failure")
	}

	// 2. Normal ingest success returns shouldAck=true.
	if !src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(`{"temp":20.1,"msg_id":"ok-1"}`)) {
		t.Fatalf("expected shouldAck=true on ingest success")
	}

	// 3. Transient ingest error spools up to maxEvents=2 and returns shouldAck=true; 3rd overflows spool -> shouldAck=false.
	failIngest.Store(true)
	for i := 1; i <= 2; i++ {
		payload := fmt.Sprintf(`{"temp":%d.5,"msg_id":"sp-%d"}`, 20+i, i)
		if !src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(payload)) {
			t.Fatalf("expected shouldAck=true when spooled event %d", i)
		}
	}
	if src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(`{"temp":29.5,"msg_id":"sp-overflow"}`)) {
		t.Fatalf("expected shouldAck=false when spool is full")
	}
	st := src.SpoolStats()
	if !st.Durable || st.PendingEvents != 2 || st.EnqueuedTotal != 2 || st.DroppedTotal != 1 {
		t.Fatalf("unexpected spool stats: %+v", st)
	}

	// 4. Recover ingest and run spool replay.
	failIngest.Store(false)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		src.spool.Run(ctx, ingestFn)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s := src.SpoolStats(); s.PendingEvents == 0 && s.ReplayedTotal == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	if s := src.SpoolStats(); s.PendingEvents != 0 || s.ReplayedTotal != 2 {
		t.Fatalf("expected spool drained after recovery, got %+v", s)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ingested) != 3 {
		t.Fatalf("expected 3 total ingested events (1 live + 2 replayed), got %d", len(ingested))
	}
}

func TestExternalMQTT_HandleBrokerACL_InternalIngestProbes(t *testing.T) {
	_, mux, metrics := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-pass-999"
	})

	callACL := func(topic, action, access string) int {
		raw, _ := json.Marshal(map[string]any{
			"clientid": "iot-hub-ingest-node1",
			"username": "iothub_ingest",
			"topic":    topic,
			"action":   action,
			"access":   access,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/acl", bytes.NewReader(raw))
		req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// Non-publish probes for internal ingest user must NOT increment spurious aclDenied.
	if code := callACL("$SYS/#", "", "1"); code != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed internal subscribe, got %d", code)
	}
	if code := callACL("devices/dev1/telemetry", "", ""); code != http.StatusForbidden {
		t.Fatalf("expected 403 for internal non-publish probe, got %d", code)
	}
	if metrics.aclDenied.Load() != 0 {
		t.Fatalf("expected 0 aclDenied for internal ingest non-publish probes, got %d", metrics.aclDenied.Load())
	}

	// Unauthorized publish by internal ingest user MUST deny AND record aclDenied.
	if code := callACL("devices/dev1/telemetry", "publish", "2"); code != http.StatusForbidden {
		t.Fatalf("expected 403 for internal ingest publish, got %d", code)
	}
	if metrics.aclDenied.Load() != 1 {
		t.Fatalf("expected 1 aclDenied for unauthorized internal ingest publish, got %d", metrics.aclDenied.Load())
	}
}

func TestExternalMQTT_PaginatedClientsDiscoveryAndTakeoverKick(t *testing.T) {
	var pagesQueried []string
	var mu sync.Mutex
	online := map[string]bool{
		"dev-hw_0_0_2026120912": true,
	}

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":102}`))
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/v4/clients" {
			page := r.URL.Query().Get("_page")
			mu.Lock()
			pagesQueried = append(pagesQueried, page)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			if page == "1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 0,
					"meta": map[string]any{"page": 1, "limit": 100, "count": 101, "hasnext": true},
					"data": []map[string]any{{"client_id": "other-dev", "username": "other-dev", "conn_state": "connected"}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"meta": map[string]any{"page": 2, "limit": 100, "count": 101, "hasnext": false},
				"data": []map[string]any{{"client_id": "dev-hw_0_0_2026120912", "username": "ignored-hw-user", "conn_state": "connected"}},
			})
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v4/clients/username/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v4/clients/") {
			cid := strings.TrimPrefix(r.URL.Path, "/api/v4/clients/")
			var items []map[string]any
			if online[cid] {
				items = append(items, map[string]any{"client_id": cid, "conn_state": "connected"})
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": items})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiSrv.Close()

	var takeover []string
	src, _, _ := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalAPIURL = apiSrv.URL
		c.MQTTExternalBroker = "tcp://nanomq:1883"
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-secret"
	})
	src.takeoverKickFn = func(clientID string) error {
		takeover = append(takeover, clientID)
		delete(online, clientID)
		return nil
	}

	n, err := src.kickDeviceWithCount("dev-hw")
	if err != nil {
		t.Fatalf("kickDeviceWithCount failed: %v", err)
	}
	if n != 1 || len(takeover) != 1 || takeover[0] != "dev-hw_0_0_2026120912" {
		t.Fatalf("expected paginated discovery + takeover kick for dev-hw_0_0_2026120912, got n=%d takeover=%v", n, takeover)
	}
	if len(pagesQueried) != 2 || pagesQueried[0] != "1" || pagesQueried[1] != "2" {
		t.Fatalf("expected 2 paginated API queries, got %v", pagesQueried)
	}
}

func TestExternalMQTT_ClientTLSConfig(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath, caPath := writeTestCAAndServerCert(t, dir)
	tlsMgr, err := security.NewTLSManager(certPath, keyPath, caPath, true, true)
	if err != nil {
		t.Fatalf("NewTLSManager failed: %v", err)
	}
	src, _, _ := newTestExternalMQTTSource(t, nil)
	if src.clientTLSConfig() != nil {
		t.Fatalf("expected nil clientTLSConfig before SetTLSManager")
	}
	src.SetTLSManager(tlsMgr)
	cfg := src.clientTLSConfig()
	if cfg == nil || cfg.RootCAs == nil {
		t.Fatalf("expected non-nil clientTLSConfig with RootCAs loaded")
	}
	if !isTLSBrokerURL("ssl://nanomq:8883") || !isTLSBrokerURL("tls://nanomq:8883") || !isTLSBrokerURL("wss://nanomq:8084") || isTLSBrokerURL("tcp://nanomq:1883") {
		t.Fatalf("unexpected isTLSBrokerURL classification")
	}
}

type stubRouteLookup struct {
	forceLocalPG bool
	products     map[string]*model.Product
	extSinks     map[string][]model.Sink
}

func (s *stubRouteLookup) ForceLocalPG() bool { return s.forceLocalPG }

func (s *stubRouteLookup) ResolveProduct(productID, protocol, tableName string) *model.Product {
	if p, ok := s.products[productID]; ok {
		return p
	}
	return &model.Product{ID: "device_telemetry", TableName: "device_telemetry", LocalPGEnabled: false}
}

func (s *stubRouteLookup) MatchExternalSinks(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink {
	if s.extSinks == nil {
		return nil
	}
	return s.extSinks[ev.ProductID]
}

func TestExternalMQTT_DualModeAndMode0Bypass(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	spoolDir := t.TempDir()
	cfg.MQTTMode = "external"
	cfg.StorageMode = "decoupled"
	cfg.MQTTExternalSpoolDir = spoolDir
	cfg.MQTTExternalSpoolMode = "always"
	cfg.MQTTExternalSpoolAlwaysProducts = []string{"*"}
	cfg.MQTTExternalSpoolMaxEvents = 2
	cfg.MQTTExternalSpoolMinFreeBytes = 0
	cfg.MQTTExternalSpoolMinFreeExplicit = true

	var ingestCalls atomic.Int32
	var failIngest atomic.Bool
	ingestFn := func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		ingestCalls.Add(1)
		if failIngest.Load() {
			return model.IngestResult{}, errors.New("mode0 failure")
		}
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}

	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, ingestFn, &testMetrics{})
	defer src.spool.Seal()

	lookup := &stubRouteLookup{
		products: map[string]*model.Product{
			"device_telemetry": {ID: "device_telemetry", TableName: "device_telemetry", LocalPGEnabled: false},
			"prod_local":       {ID: "prod_local", TableName: "prod_local", LocalPGEnabled: true},
			"prod_routed":      {ID: "prod_routed", TableName: "prod_routed", LocalPGEnabled: false},
		},
		extSinks: map[string][]model.Sink{
			"prod_routed": {{ID: "sink-webhook-1", Type: "webhook", Enabled: true}},
		},
	}
	src.routeLookup = lookup

	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	cache.UpsertDeviceLocal(model.Device{ID: "dev-local", ProductID: "prod_local", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})
	cache.UpsertDeviceLocal(model.Device{ID: "dev-routed", ProductID: "prod_routed", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	// 1. Mode 0 shadow-only (LocalPGEnabled=false, 0 non-pg_local_wide routes) ALWAYS calls ingest directly and NEVER touches disk WAL.
	if !src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(`{"temp":21.0,"msg_id":"m0-1"}`)) {
		t.Fatalf("expected Mode 0 handleMessage to return true")
	}
	if ingestCalls.Load() != 1 {
		t.Fatalf("expected Mode 0 to call ingest directly, got ingestCalls=%d", ingestCalls.Load())
	}
	if st := src.SpoolStats(); st.EnqueuedTotal != 0 || st.PendingEvents != 0 {
		t.Fatalf("Mode 0 must never touch spool WAL, got %+v", st)
	}
	entries, _ := os.ReadDir(spoolDir)
	for _, ent := range entries {
		if filepath.Ext(ent.Name()) == ".wal" {
			t.Fatalf("Mode 0 created unexpected WAL file %s", ent.Name())
		}
	}

	// Even when Mode 0 ingest fails, Mode 0 must NOT spill to WAL.
	failIngest.Store(true)
	if src.handleMessage(context.Background(), "devices/dev1/telemetry", []byte(`{"temp":21.5,"msg_id":"m0-fail"}`)) {
		t.Fatalf("expected Mode 0 ingest failure to withhold ACK")
	}
	if st := src.SpoolStats(); st.EnqueuedTotal != 0 {
		t.Fatalf("Mode 0 failure must not enqueue to WAL, got %+v", st)
	}
	failIngest.Store(false)

	// 2. Always mode for LocalPGEnabled=true and externally routed products writes ahead directly to WAL without calling inline ingest.
	beforeCalls := ingestCalls.Load()
	if !src.handleMessage(context.Background(), "devices/dev-local/telemetry", []byte(`{"temp":25.0,"msg_id":"always-1"}`)) {
		t.Fatalf("expected always-spool LocalPGEnabled message to return true")
	}
	if !src.handleMessage(context.Background(), "devices/dev-routed/telemetry", []byte(`{"temp":26.0,"msg_id":"always-2"}`)) {
		t.Fatalf("expected always-spool routed message to return true")
	}
	if ingestCalls.Load() != beforeCalls {
		t.Fatalf("expected always mode NOT to call inline ingest, got calls %d -> %d", beforeCalls, ingestCalls.Load())
	}
	if st := src.SpoolStats(); st.PendingEvents != 2 || st.Mode != "always" {
		t.Fatalf("expected PendingEvents=2 mode=always, got %+v", st)
	}

	// 3rd always-spool message exceeds maxEvents=2 -> returns false (withholds ACK) & sets backpressure_alert.
	if src.handleMessage(context.Background(), "devices/dev-local/telemetry", []byte(`{"temp":27.0,"msg_id":"always-3"}`)) {
		t.Fatalf("expected always-spool full to return false")
	}
	if st := src.SpoolStats(); !st.BackpressureAlert || st.WithheldAckTotal != 1 {
		t.Fatalf("expected BackpressureAlert=true WithheldAckTotal=1, got %+v", st)
	}

	// 3. Per-product IOT_MQTT_EXTERNAL_SPOOL_ALWAYS_PRODUCTS in failover mode.
	cfg2, cache2, auth2, codecs2 := newTestAuthEnv(t)
	cfg2.MQTTExternalSpoolDir = t.TempDir()
	cfg2.MQTTExternalSpoolMode = "failover"
	cfg2.MQTTExternalSpoolAlwaysProducts = []string{"prod_local"}
	cfg2.MQTTExternalSpoolMinFreeBytes = 0
	cfg2.MQTTExternalSpoolMinFreeExplicit = true
	var calls2 atomic.Int32
	src2 := NewExternalMQTTSource(cfg2, auth2, nil, cache2, codecs2, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
		calls2.Add(1)
		return model.IngestResult{Accepted: len(evs)}, nil
	}, &testMetrics{})
	defer src2.spool.Seal()
	src2.routeLookup = lookup
	cache2.UpsertDeviceLocal(model.Device{ID: "dev-local", ProductID: "prod_local", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})
	cache2.UpsertDeviceLocal(model.Device{ID: "dev-routed", ProductID: "prod_routed", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	if !src2.handleMessage(context.Background(), "devices/dev-local/telemetry", []byte(`{"temp":30,"msg_id":"p1"}`)) {
		t.Fatalf("expected prod_local always-product to spool")
	}
	if calls2.Load() != 0 || src2.SpoolStats().PendingEvents != 1 {
		t.Fatalf("expected prod_local to bypass inline ingest into WAL, calls=%d stats=%+v", calls2.Load(), src2.SpoolStats())
	}
	if !src2.handleMessage(context.Background(), "devices/dev-routed/telemetry", []byte(`{"temp":31,"msg_id":"p2"}`)) {
		t.Fatalf("expected prod_routed failover product to ingest")
	}
	if calls2.Load() != 1 || src2.SpoolStats().PendingEvents != 1 {
		t.Fatalf("expected prod_routed to call inline ingest in failover mode, calls=%d stats=%+v", calls2.Load(), src2.SpoolStats())
	}
}

func TestExternalMQTT_InternalIngestStage2ReplyTopicACL(t *testing.T) {
	_, mux, metrics := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-pass-999"
	})

	callACL := func(topic, action, access string) int {
		raw, _ := json.Marshal(map[string]any{
			"clientid": "iot-hub-ingest-node1",
			"username": "iothub_ingest",
			"topic":    topic,
			"action":   action,
			"access":   access,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/acl", bytes.NewReader(raw))
		req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	allowedReplies := []string{
		"devices/dev1/telemetry/ack",
		"/sys/pk1/dev1/thing/event/property/post_reply",
		"$sys/pid1/dev1/thing/property/post/reply",
		"$oc/devices/dev1/sys/properties/report/response/request_id=abc123",
		"$thing/down/property/pk1/dev1",
	}
	for _, topic := range allowedReplies {
		if code := callACL(topic, "publish", "2"); code != http.StatusOK {
			t.Fatalf("expected Stage 2 reply topic %q allowed (200), got %d", topic, code)
		}
	}
	if metrics.aclDenied.Load() != 0 {
		t.Fatalf("expected 0 aclDenied for valid Stage 2 reply topics, got %d", metrics.aclDenied.Load())
	}

	deniedPubs := []string{
		"devices/+/telemetry/ack",
		"devices/#/telemetry/ack",
		"devices/dev1/sub/telemetry/ack",
		"devices/dev1/telemetry",
		"/sys/pk1/dev1/thing/event/property/post",
		"$sys/pid1/dev1/thing/property/post",
		"$oc/devices/dev1/sys/properties/report",
		"$oc/devices/dev1/sys/properties/report/response/",
		"$thing/up/property/pk1/dev1",
		"$thing/down/property/pk1/dev1/extra",
		"#",
	}
	for _, topic := range deniedPubs {
		if code := callACL(topic, "publish", "2"); code != http.StatusForbidden {
			t.Fatalf("expected internal publish to %q denied (403), got %d", topic, code)
		}
	}
	// pubsub probe on reply topic must also be denied.
	if code := callACL("devices/dev1/telemetry/ack", "pubsub", "3"); code != http.StatusForbidden {
		t.Fatalf("expected pubsub probe denied (403), got %d", code)
	}
	if metrics.aclDenied.Load() != int64(len(deniedPubs)+1) {
		t.Fatalf("expected %d aclDenied, got %d", len(deniedPubs)+1, metrics.aclDenied.Load())
	}
}

func TestExternalMQTT_BusinessAckEchoSuppressionAndSpoolReplay(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	cfg.MQTTMode = "external"
	cfg.StorageMode = "decoupled"
	cfg.MQTTExternalSpoolDir = t.TempDir()
	cfg.MQTTExternalSpoolMode = "failover"
	cfg.MQTTExternalSpoolMinFreeBytes = 0
	cfg.MQTTExternalSpoolMinFreeExplicit = true
	cfg.BusinessAckBatchWindow = 0
	cfg.BusinessAckQoS = 1

	var ingestCalls atomic.Int32
	var failIngest atomic.Bool
	var dedupMode atomic.Bool
	ingestFn := func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		ingestCalls.Add(1)
		if failIngest.Load() {
			return model.IngestResult{}, errors.New("pg paused")
		}
		if dedupMode.Load() {
			return model.IngestResult{
				Accepted:         len(events),
				DedupSkipped:     len(events),
				LocalPGPersisted: true,
				Status:           "persisted",
			}, nil
		}
		return model.IngestResult{
			Accepted:         len(events),
			Persisted:        len(events),
			OutboxQueued:     len(events),
			Routed:           len(events),
			LocalPGPersisted: true,
			Status:           "persisted_and_routed",
		}, nil
	}

	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, ingestFn, &testMetrics{})
	defer src.spool.Seal()
	src.routeLookup = &stubRouteLookup{
		products: map[string]*model.Product{
			"prod_ack":    {ID: "prod_ack", TableName: "prod_ack", LocalPGEnabled: true, BusinessAckEnabled: true},
			"prod_legacy": {ID: "prod_legacy", TableName: "prod_legacy", LocalPGEnabled: true, BusinessAckEnabled: false},
		},
	}

	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	cache.UpsertDeviceLocal(model.Device{ID: "dev-ack", ProductID: "prod_ack", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})
	cache.UpsertDeviceLocal(model.Device{ID: "dev-legacy", ProductID: "prod_legacy", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	ackCh := make(chan publishedAckMsg, 16)
	src.ackDispatcher.publishFn = func(topic string, qos int, payload []byte) error {
		ackCh <- publishedAckMsg{topic: topic, qos: qos, payload: append([]byte(nil), payload...)}
		return nil
	}

	ackCtx, ackCancel := context.WithCancel(context.Background())
	var ackWG sync.WaitGroup
	ackWG.Add(1)
	go func() {
		defer ackWG.Done()
		src.ackDispatcher.Run(ackCtx)
	}()
	defer func() {
		ackCancel()
		ackWG.Wait()
	}()

	// 1. Echo-loop guard: handleMessage MUST ignore all Stage 2 reply topics without ingesting or spooling.
	for _, replyTopic := range []string{
		"devices/dev-ack/telemetry/ack",
		"/sys/pk1/dev-ack/thing/event/property/post_reply",
		"$sys/pid1/dev-ack/thing/property/post/reply",
		"$oc/devices/dev-ack/sys/properties/report/response/request_id=r1",
		"$thing/down/property/pk1/dev-ack",
	} {
		if !src.handleMessage(context.Background(), replyTopic, []byte(`{"msg_id":"echo-1","status":"ok"}`)) {
			t.Fatalf("expected reply topic %q to ack immediately without ingest", replyTopic)
		}
	}
	if ingestCalls.Load() != 0 || src.SpoolStats().EnqueuedTotal != 0 {
		t.Fatalf("echo guard leaked into ingest (%d) or spool (%d)", ingestCalls.Load(), src.SpoolStats().EnqueuedTotal)
	}

	// 2. Broker ACL MUST deny non-internal device publishes to internal reply topics.
	mux := http.NewServeMux()
	src.MountAuthCallbacks(mux)
	src.cfg.MQTTBrokerWebhookSecret = "broker-webhook-secret-42"
	req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/acl",
		strings.NewReader(`{"clientid":"dev-ack","username":"dev-ack","topic":"devices/dev-ack/telemetry/ack","action":"publish","access":"2"}`))
	req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected device publish to reply topic denied (403), got %d", rec.Code)
	}

	// 3. Direct ingest success emits commit-bound Business ACK; legacy product emits 0 ACKs.
	if !src.handleMessage(context.Background(), "devices/dev-ack/telemetry", []byte(`{"temp":24.5,"msg_id":"ext-1"}`)) {
		t.Fatalf("expected handleMessage success")
	}
	if !src.handleMessage(context.Background(), "devices/dev-legacy/telemetry", []byte(`{"temp":24.5,"msg_id":"leg-1"}`)) {
		t.Fatalf("expected legacy handleMessage success")
	}
	select {
	case m := <-ackCh:
		var parsed map[string]any
		if err := json.Unmarshal(m.payload, &parsed); err != nil {
			t.Fatalf("unmarshal ack: %v", err)
		}
		if m.topic != "devices/dev-ack/telemetry/ack" || m.qos != 1 || parsed["msg_id"] != "ext-1" || parsed["persisted"] != true || parsed["outbox_queued"] != true {
			t.Fatalf("unexpected direct ingest ACK: topic=%q qos=%d payload=%+v", m.topic, m.qos, parsed)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for direct ingest Business ACK")
	}

	// 4. Ingest failure spills to WAL -> 0 ACKs emitted while PG fails -> WAL replay success emits ACK.
	failIngest.Store(true)
	if !src.handleMessage(context.Background(), "devices/dev-ack/telemetry", []byte(`{"temp":26.0,"msg_id":"wal-2"}`)) {
		t.Fatalf("expected failover spool enqueue to return true")
	}
	select {
	case unexpected := <-ackCh:
		t.Fatalf("expected 0 ACKs before WAL commit, got %+v", unexpected)
	case <-time.After(60 * time.Millisecond):
	}

	failIngest.Store(false)
	dedupMode.Store(true)
	spoolCtx, spoolCancel := context.WithCancel(context.Background())
	var spoolWG sync.WaitGroup
	spoolWG.Add(1)
	go func() {
		defer spoolWG.Done()
		src.spool.Run(spoolCtx, func(rctx context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
			res, err := src.ingest(rctx, evs)
			if err == nil {
				src.emitBusinessAck(evs, res)
			}
			return res, err
		})
	}()
	defer func() {
		spoolCancel()
		spoolWG.Wait()
	}()

	select {
	case m := <-ackCh:
		var parsed map[string]any
		if err := json.Unmarshal(m.payload, &parsed); err != nil {
			t.Fatalf("unmarshal replay ack: %v", err)
		}
		if parsed["msg_id"] != "wal-2" || parsed["dedup"] != true {
			t.Fatalf("unexpected WAL replay ACK: %+v", parsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for WAL replay Business ACK")
	}
}

func TestExternalMQTT_MultiPointSharedMsgIDNoPrematureBusinessAck(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	cfg.MQTTMode = "external"
	cfg.StorageMode = "decoupled"
	cfg.MQTTExternalSpoolDir = t.TempDir()
	cfg.MQTTExternalSpoolMode = "failover"
	cfg.MQTTExternalSpoolMinFreeBytes = 0
	cfg.MQTTExternalSpoolMinFreeExplicit = true
	cfg.BusinessAckBatchWindow = 0
	cfg.BusinessAckQoS = 1

	var failPerm201 atomic.Bool
	var failTransient201 atomic.Bool
	var seenBatchSizes []int
	var mu sync.Mutex

	ingestFn := func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		mu.Lock()
		seenBatchSizes = append(seenBatchSizes, len(events))
		mu.Unlock()
		for _, ev := range events {
			if idxVal, ok := ev.Fields["pt_idx"].(int64); ok && idxVal == 201 {
				if failPerm201.Load() {
					return model.IngestResult{}, errors.New("invalid schema: 201st point failed")
				}
				if failTransient201.Load() {
					return model.IngestResult{}, errors.New("pg outage on 201st point")
				}
			}
		}
		return model.IngestResult{
			Accepted:         len(events),
			Persisted:        len(events),
			OutboxQueued:     len(events),
			Routed:           len(events),
			LocalPGPersisted: true,
			Status:           "persisted_and_routed",
		}, nil
	}

	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, ingestFn, &testMetrics{})
	defer src.spool.Seal()
	src.spool.backoff = []time.Duration{10 * time.Millisecond}
	src.routeLookup = &stubRouteLookup{
		products: map[string]*model.Product{
			"prod_ack": {ID: "prod_ack", TableName: "prod_ack", LocalPGEnabled: true, BusinessAckEnabled: true},
		},
	}

	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	cache.UpsertDeviceLocal(model.Device{ID: "dev-ack", ProductID: "prod_ack", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	ackCh := make(chan publishedAckMsg, 16)
	src.ackDispatcher.publishFn = func(topic string, qos int, payload []byte) error {
		ackCh <- publishedAckMsg{topic: topic, qos: qos, payload: append([]byte(nil), payload...)}
		return nil
	}

	ackCtx, ackCancel := context.WithCancel(context.Background())
	var ackWG sync.WaitGroup
	ackWG.Add(1)
	go func() {
		defer ackWG.Done()
		src.ackDispatcher.Run(ackCtx)
	}()
	defer func() {
		ackCancel()
		ackWG.Wait()
	}()

	build201Payload := func(msgID string) []byte {
		pts := make([]map[string]any, 201)
		ts := int64(1765267200)
		for i := 0; i < 201; i++ {
			pts[i] = map[string]any{
				"pt_idx": i + 1,
				"ts":     ts + int64(i),
			}
		}
		raw, _ := json.Marshal(map[string]any{
			"msg_id": msgID,
			"points": pts,
		})
		return raw
	}

	// 1. Permanent failure on 201st point -> WAL quarantines packet to DLQ -> 0 Business ACKs emitted.
	failPerm201.Store(true)
	if !src.handleMessage(context.Background(), "iot/devices/dev-ack/telemetry", build201Payload("pkt-perm-201")) {
		t.Fatalf("expected failover spool enqueue to return true")
	}

	spoolCtx, spoolCancel := context.WithCancel(context.Background())
	var spoolWG sync.WaitGroup
	spoolWG.Add(1)
	go func() {
		defer spoolWG.Done()
		src.spool.Run(spoolCtx, func(rctx context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
			res, err := src.ingest(rctx, evs)
			if err == nil {
				src.emitBusinessAck(evs, res)
			}
			return res, err
		})
	}()
	defer func() {
		spoolCancel()
		spoolWG.Wait()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := src.SpoolStats()
		if st.PendingEvents == 0 && st.DeadLetterEvents == 201 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st := src.SpoolStats(); st.DeadLetterEvents != 201 || st.PendingEvents != 0 {
		t.Fatalf("expected 201 DLQ events after permanent 201st-point failure, got %+v", st)
	}
	select {
	case unexpected := <-ackCh:
		t.Fatalf("expected 0 Business ACKs when 201st point failed, got %+v", unexpected)
	case <-time.After(60 * time.Millisecond):
	}

	// 2. Transient failure on 201st point -> 0 ACKs while failing -> recovery emits exactly 1 Business ACK.
	failPerm201.Store(false)
	failTransient201.Store(true)
	if !src.handleMessage(context.Background(), "iot/devices/dev-ack/telemetry", build201Payload("pkt-ok-201")) {
		t.Fatalf("expected failover spool enqueue to return true")
	}
	select {
	case unexpected := <-ackCh:
		t.Fatalf("expected 0 Business ACKs before 201st point succeeds, got %+v", unexpected)
	case <-time.After(60 * time.Millisecond):
	}

	failTransient201.Store(false)
	select {
	case m := <-ackCh:
		var parsed map[string]any
		if err := json.Unmarshal(m.payload, &parsed); err != nil {
			t.Fatalf("unmarshal ack: %v", err)
		}
		if parsed["msg_id"] != "pkt-ok-201" || parsed["persisted"] != true || parsed["outbox_queued"] != true {
			t.Fatalf("unexpected Business ACK for 201-point packet: %+v", parsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Business ACK after all 201 points succeeded")
	}
	select {
	case extra := <-ackCh:
		t.Fatalf("expected exactly 1 Business ACK for shared msg_id, got extra %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}

	// 3. COD-1: generic devices/dev-ack/telemetry with mqtt_std product routes to mqtt_std (not CTWing),
	//    decodes all 201 points atomically, and emits exactly 1 Business ACK.
	if !src.handleMessage(context.Background(), "devices/dev-ack/telemetry", build201Payload("pkt-dev-topic-201")) {
		t.Fatalf("expected devices/dev-ack/telemetry failover spool enqueue to return true")
	}
	select {
	case m := <-ackCh:
		var parsed map[string]any
		if err := json.Unmarshal(m.payload, &parsed); err != nil {
			t.Fatalf("unmarshal devices/dev-ack/telemetry ack: %v", err)
		}
		if m.topic != "devices/dev-ack/telemetry/ack" || parsed["msg_id"] != "pkt-dev-topic-201" || parsed["persisted"] != true {
			t.Fatalf("unexpected Business ACK for devices/dev-ack/telemetry: topic=%q payload=%+v", m.topic, parsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Business ACK on devices/dev-ack/telemetry")
	}
	select {
	case extra := <-ackCh:
		t.Fatalf("expected exactly 1 Business ACK for devices/dev-ack/telemetry, got extra %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}

	mu.Lock()
	defer mu.Unlock()
	for _, sz := range seenBatchSizes {
		if sz != 201 {
			t.Fatalf("expected 201-point packet never split, saw batch size %d", sz)
		}
	}
}

func TestExternalMQTT_InternalIngestAuthFallthroughAndACLRegression(t *testing.T) {
	src, mux, metrics := newTestExternalMQTTSource(t, func(c *config.Config) {
		c.MQTTExternalUser = "iothub_ingest"
		c.MQTTExternalPassword = "ingest-pass-999"
	})

	// Register a regular device whose ID starts with "iot-hub-ingest-" to verify ACL spoof protection.
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("rogue-secret"))
	src.cache.UpsertDeviceLocal(model.Device{
		ID:        "iot-hub-ingest-rogue",
		ProductID: "device_telemetry",
		Status:    "active",
		SecretEnc: enc,
	})
	src.trackClient("iot-hub-ingest-tracked", "dev1")

	callAuth := func(clientID, username, password string) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(map[string]any{
			"clientid": clientID,
			"username": username,
			"password": password,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/auth", bytes.NewReader(raw))
		req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Reserved internal ingest username with valid device secret or empty password MUST NOT fall through to VerifyMQTT.
	rec1 := callAuth("dev1", "iothub_ingest", "dev-secret-123")
	if rec1.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 deny when internal ingest user presents device secret, got %d (%s)", rec1.Code, rec1.Body.String())
	}
	rec2 := callAuth("dev1", "iothub_ingest", "")
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 deny when internal ingest user presents empty password, got %d (%s)", rec2.Code, rec2.Body.String())
	}
	if metrics.authDenied.Load() != 2 {
		t.Fatalf("expected 2 authDenied metrics, got %d", metrics.authDenied.Load())
	}

	// 2. Valid internal ingest auth succeeds WITHOUT is_superuser.
	rec3 := callAuth("iot-hub-ingest-node1", "iothub_ingest", "ingest-pass-999")
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected 200 allow for valid internal ingest user, got %d (%s)", rec3.Code, rec3.Body.String())
	}
	if strings.Contains(rec3.Body.String(), "is_superuser") {
		t.Fatalf("internal ingest auth response must not grant is_superuser: %s", rec3.Body.String())
	}

	callACL := func(clientID, username, topic, access string) int {
		raw, _ := json.Marshal(map[string]any{
			"clientid": clientID,
			"username": username,
			"topic":    topic,
			"access":   access,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/broker/acl", bytes.NewReader(raw))
		req.Header.Set("X-Broker-Secret", "broker-webhook-secret-42")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// 3. Internal ingest ACL denied unless clientid has "iot-hub-ingest-" prefix AND is not registered/tracked.
	if code := callACL("dev1", "iothub_ingest", "$share/iot-hub/#", "1"); code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-prefixed clientid on internal ingest ACL, got %d", code)
	}
	if code := callACL("iot-hub-ingest-rogue", "iothub_ingest", "$share/iot-hub/#", "1"); code != http.StatusForbidden {
		t.Fatalf("expected 403 for registered device matching iot-hub-ingest- prefix, got %d", code)
	}
	if code := callACL("iot-hub-ingest-tracked", "iothub_ingest", "devices/dev1/telemetry/ack", "2"); code != http.StatusForbidden {
		t.Fatalf("expected 403 for tracked regular device matching iot-hub-ingest- prefix, got %d", code)
	}
	if code := callACL("iot-hub-ingest-node1", "iothub_ingest", "$share/iot-hub/#", "1"); code != http.StatusOK {
		t.Fatalf("expected 200 for legitimate internal ingest subscriber, got %d", code)
	}
}

func TestExternalMQTT_AlwaysSpoolUnwritableDirWithholdsAck(t *testing.T) {
	blockingFile := filepath.Join(t.TempDir(), "blocked")
	if err := os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocking file: %v", err)
	}
	unwritableDir := filepath.Join(blockingFile, "spool")

	cfg, cache, auth, codecs := newTestAuthEnv(t)
	cfg.MQTTMode = "external"
	cfg.StorageMode = "decoupled"
	cfg.MQTTExternalSpoolDir = unwritableDir
	cfg.MQTTExternalSpoolMode = "always"
	cfg.MQTTExternalSpoolMaxEvents = 100

	var ingestCalls atomic.Int32
	src := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
		ingestCalls.Add(1)
		return model.IngestResult{Accepted: len(evs)}, nil
	}, &testMetrics{})
	src.routeLookup = &stubRouteLookup{
		products: map[string]*model.Product{
			"prod_local": {ID: "prod_local", TableName: "prod_local", LocalPGEnabled: true},
		},
	}
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	cache.UpsertDeviceLocal(model.Device{ID: "dev-local", ProductID: "prod_local", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	if st := src.SpoolStats(); st.Durable || !st.BackpressureAlert {
		t.Fatalf("expected non-durable always spool with BackpressureAlert=true at startup, got %+v", st)
	}
	if src.handleMessage(context.Background(), "devices/dev-local/telemetry", []byte(`{"temp":24.5,"msg_id":"fail-closed-1"}`)) {
		t.Fatalf("expected handleMessage to return false (withhold Broker PUBACK) when always spool is non-durable")
	}
	if ingestCalls.Load() != 0 {
		t.Fatalf("expected 0 ingest calls on always-spool failure, got %d", ingestCalls.Load())
	}
	if st := src.SpoolStats(); st.WithheldAckTotal < 1 || !st.BackpressureAlert {
		t.Fatalf("expected WithheldAckTotal >= 1 and BackpressureAlert=true, got %+v", st)
	}

	// Also verify per-product MQTTExternalSpoolAlwaysProducts under failover mode fails closed.
	cfg2, cache2, auth2, codecs2 := newTestAuthEnv(t)
	cfg2.MQTTMode = "external"
	cfg2.StorageMode = "decoupled"
	cfg2.MQTTExternalSpoolDir = unwritableDir
	cfg2.MQTTExternalSpoolMode = "failover"
	cfg2.MQTTExternalSpoolAlwaysProducts = []string{"prod_local"}
	src2 := NewExternalMQTTSource(cfg2, auth2, nil, cache2, codecs2, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
		return model.IngestResult{Accepted: len(evs)}, nil
	}, &testMetrics{})
	src2.routeLookup = src.routeLookup
	cache2.UpsertDeviceLocal(model.Device{ID: "dev-local", ProductID: "prod_local", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	if src2.handleMessage(context.Background(), "devices/dev-local/telemetry", []byte(`{"temp":24.5,"msg_id":"fail-closed-2"}`)) {
		t.Fatalf("expected handleMessage to return false for always-product when configured spool dir is unwritable")
	}
}

func TestExtractNextJT808Frame_DoubleDelimiterAndShortFragmentResync(t *testing.T) {
	validFrame := buildTestJT808Frame(0x0002, "013900000001", 7, nil)

	// 1. Leading 0x7e 0x7e double delimiter must NOT swallow the valid frame's opening 0x7e.
	stream1 := append([]byte{0x7e}, validFrame...)
	f1, rem1, p1, ok1 := extractNextJT808Frame(stream1)
	if !ok1 || p1 == nil || p1.MsgID != 0x0002 || p1.Seq != 7 || !bytes.Equal(f1, validFrame) || len(rem1) != 0 {
		t.Fatalf("double 0x7e resync failed: ok=%v parsed=%+v rem=%x", ok1, p1, rem1)
	}

	// 2. Malformed short fragment (<15B) sharing delimiter with next valid frame must preserve trailing 0x7e.
	stream2 := append([]byte{0x7e, 0x01, 0x02, 0x03}, validFrame...)
	f2, rem2, p2, ok2 := extractNextJT808Frame(stream2)
	if !ok2 || p2 == nil || p2.MsgID != 0x0002 || !bytes.Equal(f2, validFrame) || len(rem2) != 0 {
		t.Fatalf("short fragment resync failed: ok=%v parsed=%+v rem=%x", ok2, p2, rem2)
	}

	// 3. Corrupt >=15B frame missing its closing 0x7e colliding with next valid frame must preserve trailing 0x7e.
	corruptPrefix := append([]byte{0x7e}, bytes.Repeat([]byte{0x11}, 16)...)
	stream3 := append(corruptPrefix, validFrame...)
	f3, rem3, p3, ok3 := extractNextJT808Frame(stream3)
	if !ok3 || p3 == nil || p3.MsgID != 0x0002 || !bytes.Equal(f3, validFrame) || len(rem3) != 0 {
		t.Fatalf("corrupt >=15B prefix resync failed: ok=%v parsed=%+v rem=%x", ok3, p3, rem3)
	}
}
