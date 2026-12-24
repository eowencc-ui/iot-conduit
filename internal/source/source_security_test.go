package source

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	paho "github.com/eclipse/paho.mqtt.golang"
)

type testMetrics struct {
	authDenied     atomic.Int64
	aclDenied      atomic.Int64
	scannerDropped atomic.Int64
}

func (m *testMetrics) RecordAuthDenied()     { m.authDenied.Add(1) }
func (m *testMetrics) RecordACLDenied()      { m.aclDenied.Add(1) }
func (m *testMetrics) RecordScannerDropped() { m.scannerDropped.Add(1) }

func newTestAuthEnv(t *testing.T) (*config.Config, *store.Cache, *security.DeviceAuthService, *codec.Registry) {
	t.Helper()
	cfg := &config.Config{
		StrictRegistration: true,
		HTTPMaxBodyBytes:   1024,
		TCPMaxConns:        16,
	}
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	cache := store.NewCache(nil, time.Minute)
	enc, err := kms.Encrypt([]byte("dev-secret-123"))
	if err != nil {
		t.Fatalf("encrypt secret: %v", err)
	}
	for _, d := range []model.Device{
		{ID: "dev1", ProductID: "device_telemetry", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"},
		{ID: "dev-tcp", ProductID: "device_telemetry", Protocol: "tcp", SecretEnc: enc, Status: "active"},
		{ID: "013900000001", ProductID: "vehicle_gps", Protocol: "jt808", SecretEnc: enc, Status: "active"},
	} {
		cache.UpsertDeviceLocal(d)
	}
	auth := security.NewDeviceAuthService(nil, cache, kms, "", "", true, time.Hour)
	return cfg, cache, auth, codec.NewRegistry()
}

func TestEmbeddedMQTT_OneNETRewriteAndSubscribeACL(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	metrics := &testMetrics{}
	src := NewEmbeddedMQTTSource(cfg, auth, nil, nil, cache, codecs, func(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, metrics)

	cl := &mqtt.Client{ID: "mqtt-cl-1"}
	src.hook.trackClient(cl, "dev1")

	// OnPacketRead must rewrite lowercase $sys/ in Publish, Subscribe, and Unsubscribe, while keeping uppercase $SYS/ intact.
	subPk, err := src.hook.OnPacketRead(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Subscribe},
		Filters: packets.Subscriptions{
			{Filter: "$sys/pid1/dev1/dp/post/json/accepted"},
			{Filter: "$SYS/brokers"},
		},
	})
	if err != nil {
		t.Fatalf("OnPacketRead subscribe err: %v", err)
	}
	if subPk.Filters[0].Filter != onenetTopicAliasPrefix+"pid1/dev1/dp/post/json/accepted" {
		t.Fatalf("expected OneNET $sys subscribe rewrite, got %q", subPk.Filters[0].Filter)
	}
	if subPk.Filters[1].Filter != "$SYS/brokers" {
		t.Fatalf("expected uppercase $SYS preserved for blocking, got %q", subPk.Filters[1].Filter)
	}

	unsubPk, err := src.hook.OnPacketRead(cl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Unsubscribe},
		Filters:     packets.Subscriptions{{Filter: "$sys/pid1/dev1/cmd/#"}},
	})
	if err != nil || unsubPk.Filters[0].Filter != onenetTopicAliasPrefix+"pid1/dev1/cmd/#" {
		t.Fatalf("expected OneNET $sys unsubscribe rewrite, got %+v err=%v", unsubPk.Filters, err)
	}

	// Subscribe ACL checks (!write).
	allowedSubs := []string{
		"$oc/devices/dev1/sys/commands/#",
		"/sys/pk1/dev1/thing/event/property/post_reply",
		onenetTopicAliasPrefix + "pid1/dev1/dp/post/json/accepted",
		"$thing/down/property/pk1/dev1",
		"v1/devices/me/rpc/request/+",
		"v1/devices/me/rpc/response/+",
		"v1/devices/me/attributes/response/+",
		"devices/dev1/commands",
		"dev1/reply",
	}
	for _, topic := range allowedSubs {
		if !src.hook.OnACLCheck(cl, topic, false) {
			t.Fatalf("expected subscribe allowed for %q", topic)
		}
	}

	deniedSubs := []string{
		"#",
		"+",
		"+/telemetry",
		"$SYS/brokers",
		"$share/g/devices/#",
		"v1/devices/me",
		"v1/devices/me/#",
		"v1/devices/me/+",
		"v1/devices/me/telemetry",
		"v1/devices/me/attributes",
		"v1/devices/me/rpc/request/#",
		"$oc/devices/other-dev/sys/commands/#",
		"/sys/pk1/other-dev/thing/event/property/post_reply",
		onenetTopicAliasPrefix + "pid1/other-dev/dp/post/json/accepted",
		"$thing/down/property/pk1/other-dev",
		"devices/other-dev/commands",
		"other/topic",
	}
	for _, topic := range deniedSubs {
		if src.hook.OnACLCheck(cl, topic, false) {
			t.Fatalf("expected subscribe denied for %q", topic)
		}
	}
	if metrics.aclDenied.Load() != int64(len(deniedSubs)) {
		t.Fatalf("expected %d ACL denials, got %d", len(deniedSubs), metrics.aclDenied.Load())
	}
}

func TestEmbeddedMQTT_SameClientIDReconnectPreservesNewSession(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	src := NewEmbeddedMQTTSource(cfg, auth, nil, nil, cache, codecs, nil, nil)

	oldCl := &mqtt.Client{ID: "dtu-shared-cid"}
	newCl := &mqtt.Client{ID: "dtu-shared-cid"}

	src.hook.trackClient(oldCl, "dev1")
	src.hook.trackClient(newCl, "dev1")
	// Simulated disconnect of superseded old client must NOT untrack newCl.
	src.hook.OnDisconnect(oldCl, nil, false)

	devID, ok := src.hook.deviceForClient("dtu-shared-cid")
	if !ok || devID != "dev1" {
		t.Fatalf("expected new session to stay tracked after old client disconnect, got ok=%v dev=%q", ok, devID)
	}

	src.hook.OnDisconnect(newCl, nil, false)
	if _, ok := src.hook.deviceForClient("dtu-shared-cid"); ok {
		t.Fatalf("expected session untracked after active newCl disconnect")
	}
}

func buildTestJT808Frame(msgID uint16, phone string, seq uint16, body []byte) []byte {
	raw := make([]byte, 12+len(body)+1)
	binary.BigEndian.PutUint16(raw[0:2], msgID)
	binary.BigEndian.PutUint16(raw[2:4], uint16(len(body))&0x03ff)
	copy(raw[4:10], codec.PhoneStringToBCD(phone))
	binary.BigEndian.PutUint16(raw[10:12], seq)
	copy(raw[12:12+len(body)], body)
	var cs byte
	for i := 0; i < len(raw)-1; i++ {
		cs ^= raw[i]
	}
	raw[len(raw)-1] = cs

	out := make([]byte, 0, len(raw)+8)
	out = append(out, 0x7e)
	for _, b := range raw {
		switch b {
		case 0x7e:
			out = append(out, 0x7d, 0x02)
		case 0x7d:
			out = append(out, 0x7d, 0x01)
		default:
			out = append(out, b)
		}
	}
	out = append(out, 0x7e)
	return out
}

func TestJT808_AuthLockAnd64KBCap(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	metrics := &testMetrics{}
	var ingested atomic.Int64
	u := NewUDPJT808NTRIPSource(cfg, auth, nil, cache, codecs, func(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		ingested.Add(int64(len(events)))
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, metrics)

	locBody := make([]byte, 28)
	binary.BigEndian.PutUint32(locBody[8:12], 31230416)
	binary.BigEndian.PutUint32(locBody[12:16], 121473701)
	copy(locBody[22:28], []byte{0x26, 0x12, 0x09, 0x08, 0x00, 0x00})

	// 1. Unauthenticated 0x0200 must be rejected with 0x8001 failure (result=1).
	s1, c1 := net.Pipe()
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		u.handleJT808Conn(ctx1, s1)
	}()

	_, _ = c1.Write(buildTestJT808Frame(0x0200, "013900000001", 1, locBody))
	ackBuf := make([]byte, 128)
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := c1.Read(ackBuf)
	if err != nil {
		t.Fatalf("read unauth ack failed: %v", err)
	}
	parsedAck, err := codec.ParseJT808Frame(ackBuf[:n])
	if err != nil || parsedAck.MsgID != 0x8001 || parsedAck.Body[4] != 1 {
		t.Fatalf("expected 0x8001 failure ack, got %+v err=%v", parsedAck, err)
	}
	if ingested.Load() != 0 || metrics.authDenied.Load() == 0 {
		t.Fatalf("expected 0 ingested and authDenied > 0, got ingested=%d denied=%d", ingested.Load(), metrics.authDenied.Load())
	}
	_ = c1.Close()
	<-done1

	// 2. Authenticated 0x0102 followed by 0x0200 succeeds.
	s2, c2 := net.Pipe()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		u.handleJT808Conn(ctx2, s2)
	}()
	_, _ = c2.Write(buildTestJT808Frame(0x0102, "013900000001", 1, []byte("dev-secret-123")))
	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err = c2.Read(ackBuf)
	if err != nil {
		t.Fatalf("read auth ack failed: %v", err)
	}
	parsedAck, err = codec.ParseJT808Frame(ackBuf[:n])
	if err != nil || parsedAck.Body[4] != 0 {
		t.Fatalf("expected 0x0102 success ack, got %+v err=%v", parsedAck, err)
	}
	_, _ = c2.Write(buildTestJT808Frame(0x0200, "013900000001", 2, locBody))
	n, err = c2.Read(ackBuf)
	if err != nil {
		t.Fatalf("read 0x0200 ack failed: %v", err)
	}
	parsedAck, err = codec.ParseJT808Frame(ackBuf[:n])
	if err != nil || parsedAck.Body[4] != 0 || ingested.Load() != 1 {
		t.Fatalf("expected 0x0200 success ack + 1 ingested, got ack=%+v ingested=%d err=%v", parsedAck, ingested.Load(), err)
	}
	_ = c2.Close()
	<-done2

	// 3. Unclosed 0x7e frame > 64KB closes connection safely without OOM.
	s3, c3 := net.Pipe()
	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()
	done3 := make(chan struct{})
	go func() {
		defer close(done3)
		u.handleJT808Conn(ctx3, s3)
	}()
	go func() {
		_, _ = c3.Write([]byte{0x7e})
		chunk := bytes.Repeat([]byte("A"), 8192)
		for i := 0; i < 10; i++ {
			if _, wErr := c3.Write(chunk); wErr != nil {
				return
			}
		}
	}()
	select {
	case <-done3:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected >64KB JT808 stream to close promptly")
	}
	_ = c3.Close()
}

func TestTCP_CrossReadFramingAndBinaryNewlinePreserved(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	var mu sync.Mutex
	var events []model.TelemetryEvent
	tcpSrc := NewTCPSource(cfg, auth, nil, nil, cache, codecs, func(ctx context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
		mu.Lock()
		events = append(events, evs...)
		mu.Unlock()
		return model.IngestResult{Accepted: len(evs), Status: "shadow_only"}, nil
	}, &testMetrics{})

	s, c := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		tcpSrc.handleConn(ctx, s)
	}()

	readResp := func() string {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 256)
		n, err := c.Read(buf)
		if err != nil {
			t.Fatalf("tcp read resp failed: %v", err)
		}
		return string(bytes.TrimSpace(buf[:n]))
	}

	// Split REG: across two writes.
	_, _ = c.Write([]byte("REG:dev-tcp:"))
	time.Sleep(15 * time.Millisecond)
	_, _ = c.Write([]byte("dev-secret-123\n"))
	if got := readResp(); got != "REG_OK" {
		t.Fatalf("expected REG_OK for split REG packet, got %q", got)
	}

	// Split JSON across two writes.
	_, _ = c.Write([]byte(`{"temp":`))
	time.Sleep(15 * time.Millisecond)
	_, _ = c.Write([]byte("25.5}\n"))
	if got := readResp(); got != "OK" {
		t.Fatalf("expected OK for split JSON packet, got %q", got)
	}

	// Send JT808 binary frame containing 0x0a ('\n') inside body over TCP :9001 without splitting.
	bodyWithNL := make([]byte, 28)
	binary.BigEndian.PutUint32(bodyWithNL[8:12], 0x010a0203) // contains 0x0a!
	binary.BigEndian.PutUint32(bodyWithNL[12:16], 121473701)
	copy(bodyWithNL[22:28], []byte{0x26, 0x12, 0x09, 0x08, 0x00, 0x00})
	_, _ = c.Write(buildTestJT808Frame(0x0200, "dev-tcp", 3, bodyWithNL))
	if got := readResp(); got != "OK" {
		t.Fatalf("expected OK for binary frame containing 0x0a, got %q", got)
	}

	_ = c.Close()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 || events[1].Protocol != "jt808" {
		t.Fatalf("expected 2 decoded events (json + jt808), got %+v", events)
	}
}

func TestUDP_MalformedJSONCannotBypassStrictAuth(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	metrics := &testMetrics{}
	var ingested atomic.Int64
	u := NewUDPJT808NTRIPSource(cfg, auth, nil, cache, codecs, func(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		ingested.Add(int64(len(events)))
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, metrics)

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp failed: %v", err)
	}
	defer pc.Close()

	u.handleUDPDatagram(context.Background(), pc, pc.LocalAddr(), []byte("{malformed-json"))
	if ingested.Load() != 0 || metrics.authDenied.Load() != 1 {
		t.Fatalf("expected malformed '{' packet denied in strict mode, got ingested=%d denied=%d", ingested.Load(), metrics.authDenied.Load())
	}
}

func TestHTTP_MaxBody413(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	httpSrc := NewHTTPSource(cfg, auth, nil, nil, cache, codecs, func(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, &testMetrics{})

	oversize := bytes.Repeat([]byte("a"), 2048)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest", bytes.NewReader(oversize))
	rec := httptest.NewRecorder()
	httpSrc.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversize body, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestHTTP_SetClusterPublisherAndBoundedAuditQueue(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	httpSrc := NewHTTPSource(cfg, auth, nil, nil, cache, codecs, func(ctx context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, &testMetrics{})

	var gotType, gotTarget string
	httpSrc.SetClusterPublisher(func(_ context.Context, eventType, targetID string) {
		gotType = eventType
		gotTarget = targetID
	})
	httpSrc.publishClusterEvent(context.Background(), "cache_reload", "claimed-dev-1")
	if gotType != "cache_reload" || gotTarget != "claimed-dev-1" {
		t.Fatalf("unexpected published event: type=%q target=%q", gotType, gotTarget)
	}

	// Failed/empty claim request must not trigger cluster publish.
	gotType, gotTarget = "", ""
	req := httptest.NewRequest(http.MethodPost, "/api/v1/provision/claim", bytes.NewReader([]byte(`{}`)))
	rec := httptest.NewRecorder()
	httpSrc.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty claim token, got %d", rec.Code)
	}
	if gotType != "" || gotTarget != "" {
		t.Fatalf("failed claim must not publish cluster event, got type=%q target=%q", gotType, gotTarget)
	}

	// Bounded audit queue must drop non-blockingly when channel is saturated.
	var q boundedAuditQueue
	q.once.Do(func() {
		q.ch = make(chan auditWorkItem, 2)
		// Deliberately do not start worker so channel fills to capacity and drops cleanly.
	})
	st := store.New(nil, nil, "iot_reader")
	for i := 0; i < 10; i++ {
		q.enqueue(st, model.AuditLog{Actor: "test", Action: "probe"})
	}
	if len(q.ch) != 2 {
		t.Fatalf("expected bounded audit queue capped at 2, got %d", len(q.ch))
	}
}

func TestNTRIP_ProductResolutionAndTCPMaxConns(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	cfg.TCPMaxConns = 2
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, err := kms.Encrypt([]byte("dev-secret-123"))
	if err != nil {
		t.Fatalf("encrypt secret: %v", err)
	}
	cache.UpsertDeviceLocal(model.Device{
		ID:        "rtk-01",
		ProductID: "vehicle_gps",
		Protocol:  "ntrip",
		SecretEnc: enc,
		Status:    "active",
	})

	var mu sync.Mutex
	var events []model.TelemetryEvent
	u := NewUDPJT808NTRIPSource(cfg, auth, nil, cache, codecs, func(ctx context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
		mu.Lock()
		events = append(events, evs...)
		mu.Unlock()
		return model.IngestResult{Accepted: len(evs), Status: "shadow_only"}, nil
	}, &testMetrics{})

	// 1. NTRIP REG + $GPGGA ingest resolves device and decodes NMEA coordinates.
	s, c := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		u.handleNTRIPConn(ctx, s)
	}()

	_, _ = c.Write([]byte("REG:rtk-01:dev-secret-123\n"))
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	ackBuf := make([]byte, 64)
	n, err := c.Read(ackBuf)
	if err != nil || string(bytes.TrimSpace(ackBuf[:n])) != "REG_OK" {
		t.Fatalf("expected REG_OK, got %q err=%v", string(ackBuf[:n]), err)
	}
	_, _ = c.Write([]byte("$GPGGA,123519,4807.038,N,01131.000,E,1,08,0.9,545.4,M,46.9,M,,*47\n"))
	time.Sleep(50 * time.Millisecond)
	_ = c.Close()
	<-done

	mu.Lock()
	if len(events) != 1 || events[0].DeviceID != "rtk-01" || events[0].Protocol != "ntrip" {
		mu.Unlock()
		t.Fatalf("expected 1 decoded NTRIP event for rtk-01, got %+v", events)
	}
	if _, hasLat := events[0].Fields["lat"]; !hasLat {
		mu.Unlock()
		t.Fatalf("expected decoded lat field in NTRIP event, got %+v", events[0].Fields)
	}
	mu.Unlock()

	// 2. serveTCP enforces cfg.TCPMaxConns active connection limit.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	srvCtx, srvCancel := context.WithCancel(context.Background())
	var srvWG sync.WaitGroup
	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		u.serveTCP(srvCtx, ln, &srvWG, u.handleNTRIPConn)
	}()

	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	c2, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()

	// Wait briefly until serveTCP tracks both active connections.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		u.mu.Lock()
		cnt := len(u.allConns)
		u.mu.Unlock()
		if cnt == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	c3, err := net.Dial("tcp", ln.Addr().String())
	if err == nil {
		_ = c3.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 16)
		_, readErr := c3.Read(buf)
		_ = c3.Close()
		if readErr == nil {
			t.Fatalf("expected 3rd connection above TCPMaxConns=2 to be closed immediately")
		}
	}

	srvCancel()
	u.closeAllRawConns()
	srvWG.Wait()
}

func writeTestCAAndServerCert(t *testing.T, dir string) (certPath, keyPath, caPath string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iot-hub-test-ca"},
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
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatalf("write ca.crt: %v", err)
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}), 0o600); err != nil {
		t.Fatalf("write server.crt: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}), 0o600); err != nil {
		t.Fatalf("write server.key: %v", err)
	}
	return certPath, keyPath, caPath
}

func TestJT808_Strict0100DoesNotActivateOrTouchUntil0102(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, err := kms.Encrypt([]byte("prov-secret"))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	cache.UpsertDeviceLocal(model.Device{
		ID:        "013900000099",
		ProductID: "vehicle_gps",
		Protocol:  "jt808",
		SecretEnc: enc,
		Status:    "provisioned",
	})

	metrics := &testMetrics{}
	u := NewUDPJT808NTRIPSource(cfg, auth, nil, cache, codecs, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		return model.IngestResult{Accepted: len(events)}, nil
	}, metrics)

	s, c := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		u.handleJT808Conn(ctx, s)
	}()

	// Unauthenticated 0x0100 registration must succeed ACK but must NOT activate or mark device online.
	_, _ = c.Write(buildTestJT808Frame(0x0100, "013900000099", 1, []byte{0x00, 0x01}))
	ackBuf := make([]byte, 128)
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := c.Read(ackBuf)
	if err != nil {
		t.Fatalf("read 0x0100 ack failed: %v", err)
	}
	parsedAck, err := codec.ParseJT808Frame(ackBuf[:n])
	if err != nil || parsedAck.Body[4] != 0 {
		t.Fatalf("expected 0x0100 ack=0, got %+v err=%v", parsedAck, err)
	}
	devAfter0100, ok := cache.GetDevice("013900000099")
	if !ok || devAfter0100.Online || devAfter0100.Status != "provisioned" {
		t.Fatalf("expected provisioned/offline after unauthenticated 0x0100, got ok=%v status=%q online=%v", ok, devAfter0100.Status, devAfter0100.Online)
	}

	// Authenticated 0x0102 with valid secret DOES touch/activate device.
	_, _ = c.Write(buildTestJT808Frame(0x0102, "013900000099", 2, []byte("prov-secret")))
	n, err = c.Read(ackBuf)
	if err != nil {
		t.Fatalf("read 0x0102 ack failed: %v", err)
	}
	parsedAck, err = codec.ParseJT808Frame(ackBuf[:n])
	if err != nil || parsedAck.Body[4] != 0 {
		t.Fatalf("expected 0x0102 ack=0, got %+v err=%v", parsedAck, err)
	}
	devAfter0102, ok := cache.GetDevice("013900000099")
	if !ok || !devAfter0102.Online {
		t.Fatalf("expected device online after valid 0x0102 auth, got ok=%v online=%v", ok, devAfter0102.Online)
	}
	_ = c.Close()
	<-done
}

func TestNTRIP_BasicAuthDeniedUntrackAndPerFrameIsAllowed(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	for _, id := range []string{"rtk-a", "rtk-b"} {
		cache.UpsertDeviceLocal(model.Device{
			ID:        id,
			ProductID: "vehicle_gps",
			Protocol:  "ntrip",
			SecretEnc: enc,
			Status:    "active",
		})
	}

	metrics := &testMetrics{}
	var ingested atomic.Int64
	u := NewUDPJT808NTRIPSource(cfg, auth, nil, cache, codecs, func(_ context.Context, evs []model.TelemetryEvent) (model.IngestResult, error) {
		ingested.Add(int64(len(evs)))
		return model.IngestResult{Accepted: len(evs)}, nil
	}, metrics)

	// 1. Invalid Basic Auth records authDenied exactly once and returns 401.
	s1, c1 := net.Pipe()
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		u.handleNTRIPConn(ctx1, s1)
	}()
	badCreds := base64.StdEncoding.EncodeToString([]byte("rtk-a:wrong-secret"))
	_, _ = c1.Write([]byte("GET /MOUNT HTTP/1.0\r\nAuthorization: Basic " + badCreds + "\r\n\r\n"))
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	respBuf := make([]byte, 128)
	n, _ := c1.Read(respBuf)
	if !strings.Contains(string(respBuf[:n]), "401") {
		t.Fatalf("expected 401 Unauthorized, got %q", string(respBuf[:n]))
	}
	<-done1
	if metrics.authDenied.Load() != 1 {
		t.Fatalf("expected authDenied=1 on failed Basic auth, got %d", metrics.authDenied.Load())
	}

	// 2. Re-auth untracks previous deviceID, and disabling active device rejects subsequent $GPGGA frame.
	s2, c2 := net.Pipe()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		u.handleNTRIPConn(ctx2, s2)
	}()
	_, _ = c2.Write([]byte("REG:rtk-a:dev-secret-123\n"))
	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := c2.Read(respBuf)
	if err != nil || !strings.Contains(string(respBuf[:n]), "REG_OK") {
		t.Fatalf("expected REG_OK for rtk-a, got %q err=%v", string(respBuf[:n]), err)
	}
	_, _ = c2.Write([]byte("REG:rtk-b:dev-secret-123\n"))
	n, err = c2.Read(respBuf)
	if err != nil || !strings.Contains(string(respBuf[:n]), "REG_OK") {
		t.Fatalf("expected REG_OK for rtk-b, got %q err=%v", string(respBuf[:n]), err)
	}

	u.mu.Lock()
	_, stillHasA := u.conns["rtk-a"]
	_, hasB := u.conns["rtk-b"]
	u.mu.Unlock()
	if stillHasA || !hasB {
		t.Fatalf("expected rtk-a untracked and rtk-b tracked after re-auth, hasA=%v hasB=%v", stillHasA, hasB)
	}

	// Disable rtk-b mid-stream and send $GPGGA -> must reject and close connection without ingesting.
	cache.UpsertDeviceLocal(model.Device{
		ID:        "rtk-b",
		ProductID: "vehicle_gps",
		Protocol:  "ntrip",
		SecretEnc: enc,
		Status:    "disabled",
	})
	_, _ = c2.Write([]byte("$GPGGA,123519,4807.038,N,01131.000,E,1,08,0.9,545.4,M,46.9,M,,*47\n"))
	select {
	case <-done2:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected NTRIP conn closed when disabled device sends $GPGGA frame")
	}
	if ingested.Load() != 0 || metrics.authDenied.Load() != 2 {
		t.Fatalf("expected 0 ingested and authDenied=2, got ingested=%d denied=%d", ingested.Load(), metrics.authDenied.Load())
	}
	_ = c2.Close()
}

func TestHTTP_JSONArrayIngest(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	var mu sync.Mutex
	var got []model.TelemetryEvent
	httpSrc := NewHTTPSource(cfg, auth, nil, nil, cache, codecs, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		mu.Lock()
		got = append(got, events...)
		mu.Unlock()
		return model.IngestResult{Accepted: len(events), Status: "shadow_only"}, nil
	}, &testMetrics{})

	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest", strings.NewReader(`[{"temp":21.5},{"temp":22.5,"msg_id":"arr-m2"}]`))
	req.Header.Set("X-Device-ID", "dev1")
	req.Header.Set("X-Device-Secret", "dev-secret-123")
	rec := httptest.NewRecorder()
	httpSrc.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for JSON array HTTP ingest, got %d (%s)", rec.Code, rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0].DeviceID != "dev1" || got[1].DeviceID != "dev1" || got[1].Fields["temp"] != 22.5 {
		t.Fatalf("unexpected ingested events from JSON array: %+v", got)
	}
}

func TestDeferredTLS_ListenersBindBeforeCertProvisioned(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	caPath := filepath.Join(dir, "ca.crt")

	// Start with missing certs; NewTLSManager returns error + non-nil manager.
	tlsMgr, err := security.NewTLSManager(certPath, keyPath, caPath, true, false)
	if err == nil || tlsMgr == nil || tlsMgr.HasCert() {
		t.Fatalf("expected non-nil TLSManager without cert on missing paths, got err=%v hasCert=%v", err, tlsMgr != nil && tlsMgr.HasCert())
	}

	srvTLS := tlsMgr.ServerTLSConfig()
	if _, certErr := srvTLS.GetCertificate(&tls.ClientHelloInfo{}); certErr == nil {
		t.Fatalf("expected GetCertificate error while cert is absent")
	}

	// Verify !pqcFallback does NOT increment classicalHandshakes for a non-PQC ClientHello.
	_, _ = srvTLS.GetConfigForClient(&tls.ClientHelloInfo{
		SupportedVersions: []uint16{tls.VersionTLS12},
		SupportedCurves:   []tls.CurveID{tls.X25519},
	})
	if info := tlsMgr.Info(); info.ClassicalHandshakes != 0 {
		t.Fatalf("expected classicalHandshakes=0 when !pqcFallback rejects non-PQC ClientHello, got %d", info.ClassicalHandshakes)
	}

	// Bind deferred TLS listener BEFORE certs are provisioned.
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvTLS)
	if err != nil {
		t.Fatalf("deferred tls.Listen failed: %v", err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	// Provision cert + CA and trigger Reload().
	_, _, _ = writeTestCAAndServerCert(t, dir)
	if err := tlsMgr.Reload(); err != nil {
		t.Fatalf("Reload after cert provisioning failed: %v", err)
	}
	if !tlsMgr.HasCert() {
		t.Fatalf("expected HasCert=true after Reload")
	}
	if tlsMgr.ServerTLSConfig().ClientCAs == nil {
		t.Fatalf("expected ServerTLSConfig().ClientCAs populated after Reload")
	}

	// Verify HTTPS request against the pre-bound listener succeeds after Reload using ClientTLSConfig().
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{TLSClientConfig: tlsMgr.ClientTLSConfig()},
	}
	resp, err := client.Get("https://" + ln.Addr().String() + "/healthz")
	if err != nil {
		t.Fatalf("TLS client request after deferred Reload failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 over deferred TLS listener, got %d", resp.StatusCode)
	}
}

func TestKickRegistry_KickDisallowedAcrossSources(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	for _, id := range []string{"dev-keep", "dev-drop"} {
		cache.UpsertDeviceLocal(model.Device{
			ID:        id,
			ProductID: "device_telemetry",
			Protocol:  "tcp",
			SecretEnc: enc,
			Status:    "active",
		})
	}

	tcpSrc := NewTCPSource(cfg, auth, nil, nil, cache, codecs, nil, &testMetrics{})
	udpSrc := NewUDPJT808NTRIPSource(cfg, auth, nil, cache, codecs, nil, &testMetrics{})
	embSrc := NewEmbeddedMQTTSource(cfg, auth, nil, nil, cache, codecs, nil, &testMetrics{})
	extSrc := NewExternalMQTTSource(cfg, auth, nil, cache, codecs, nil, &testMetrics{})
	extSrc.takeoverKickFn = func(string) error { return nil }
	extSrc.cfg.MQTTExternalBroker = "tcp://nanomq:1883"
	extSrc.cfg.MQTTExternalUser = "u"
	extSrc.cfg.MQTTExternalPassword = "p"

	sKeep, cKeep := net.Pipe()
	defer sKeep.Close()
	defer cKeep.Close()
	sDrop, cDrop := net.Pipe()
	defer cDrop.Close()
	sUDP, cUDP := net.Pipe()
	defer cUDP.Close()

	tcpSrc.trackConn("dev-keep", sKeep)
	tcpSrc.trackConn("dev-drop", sDrop)
	udpSrc.trackConn("dev-drop", sUDP)
	extSrc.trackClient("cid-ext-drop", "dev-drop")
	extSrc.trackClient("cid-ext-keep", "dev-keep")

	reg := NewKickRegistry()
	reg.Register(tcpSrc)
	reg.Register(udpSrc)
	reg.Register(embSrc)
	reg.Register(extSrc.AsKickable())

	// Disable dev-drop in cache, then sweep via KickDisallowed.
	cache.UpsertDeviceLocal(model.Device{
		ID:        "dev-drop",
		ProductID: "device_telemetry",
		Protocol:  "tcp",
		SecretEnc: enc,
		Status:    "disabled",
	})

	kicked := reg.KickDisallowed(context.Background())
	if kicked != 3 {
		t.Fatalf("expected 3 kicked sessions (tcp+udp+ext) for dev-drop, got %d", kicked)
	}
	if rem := extSrc.TrackedClients("dev-drop"); len(rem) != 0 {
		t.Fatalf("expected dev-drop untracked on extSrc, got %v", rem)
	}
	if keep := extSrc.TrackedClients("dev-keep"); len(keep) != 1 || keep[0] != "cid-ext-keep" {
		t.Fatalf("expected dev-keep untouched on extSrc, got %v", keep)
	}
}

func TestEmbeddedMQTT_BusinessAckInlineEchoSuppressionAndOneNETRestore(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	cfg.MQTTMode = "embedded"
	cfg.MQTTAddr = addr
	cfg.MQTTTLSAddr = ""
	cfg.MQTTWSAddr = ""
	cfg.BusinessAckBatchWindow = 0
	cfg.BusinessAckQoS = 1

	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	cache.UpsertDeviceLocal(model.Device{ID: "dev-ack", ProductID: "prod_ack", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})
	cache.UpsertDeviceLocal(model.Device{ID: "dev-onenet", ProductID: "prod_ack", Protocol: "onenet", SecretEnc: enc, Status: "active"})
	cache.UpsertDeviceLocal(model.Device{ID: "dev-legacy", ProductID: "prod_legacy", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	var ingestCalls atomic.Int32
	metrics := &testMetrics{}
	src := NewEmbeddedMQTTSource(cfg, auth, nil, nil, cache, codecs, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		ingestCalls.Add(int32(len(events)))
		return model.IngestResult{
			Accepted:         len(events),
			Persisted:        len(events),
			LocalPGPersisted: true,
			Status:           "persisted",
		}, nil
	}, metrics)
	src.productLookup = &stubAckProductLookup{
		products: map[string]*model.Product{
			"prod_ack":    {ID: "prod_ack", TableName: "prod_ack", BusinessAckEnabled: true},
			"prod_legacy": {ID: "prod_legacy", TableName: "prod_legacy", BusinessAckEnabled: false},
		},
	}

	// Unit-check hook inline & reply-topic guards + OnPacketEncode OneNET restoration.
	inlineCl := &mqtt.Client{ID: "inline"}
	inlineCl.Net.Inline = true
	if !src.hook.OnACLCheck(inlineCl, "devices/dev-ack/telemetry/ack", true) {
		t.Fatalf("expected inline client allowed in OnACLCheck")
	}
	if _, err := src.hook.OnPublish(inlineCl, packets.Packet{TopicName: "devices/dev-ack/telemetry/ack"}); err != nil {
		t.Fatalf("expected inline client OnPublish allowed, got %v", err)
	}
	devCl := &mqtt.Client{ID: "cl-dev-ack"}
	src.hook.trackClient(devCl, "dev-ack")
	if src.hook.OnACLCheck(devCl, "devices/dev-ack/telemetry/ack", true) {
		t.Fatalf("expected non-inline device publish to reply topic denied in OnACLCheck")
	}
	if _, err := src.hook.OnPublish(devCl, packets.Packet{TopicName: "devices/dev-ack/telemetry/ack", Payload: []byte(`{"temp":1}`)}); err == nil {
		t.Fatalf("expected non-inline device publish to reply topic rejected in OnPublish")
	}
	encoded := src.hook.OnPacketEncode(devCl, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish},
		TopicName:   onenetTopicAliasPrefix + "pid1/dev-onenet/thing/property/post/reply",
	})
	if encoded.TopicName != "$sys/pid1/dev-onenet/thing/property/post/reply" {
		t.Fatalf("expected OnPacketEncode to restore $sys/, got %q", encoded.TopicName)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- src.Start(ctx)
	}()

	connectClient := func(devID string) paho.Client {
		opts := paho.NewClientOptions().
			AddBroker("tcp://" + addr).
			SetClientID(devID).
			SetUsername(devID).
			SetPassword("dev-secret-123").
			SetConnectTimeout(3 * time.Second).
			SetAutoReconnect(false)
		cl := paho.NewClient(opts)
		var tok paho.Token
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			tok = cl.Connect()
			if tok.WaitTimeout(time.Second) && tok.Error() == nil {
				return cl
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("connect %s failed: %v", devID, tok.Error())
		return nil
	}

	// 1. Standard device subscribes to devices/dev-ack/telemetry/ack and receives Business ACK.
	clAck := connectClient("dev-ack")
	defer clAck.Disconnect(100)
	stdAckCh := make(chan []byte, 4)
	if tok := clAck.Subscribe("devices/dev-ack/telemetry/ack", 1, func(_ paho.Client, m paho.Message) {
		stdAckCh <- append([]byte(nil), m.Payload()...)
	}); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("subscribe std ack failed: %v", tok.Error())
	}
	if tok := clAck.Publish("devices/dev-ack/telemetry", 1, false, `{"temp":23.4,"msg_id":"emb-1"}`); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("publish std telemetry failed: %v", tok.Error())
	}
	select {
	case raw := <-stdAckCh:
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal std ack: %v", err)
		}
		if got["msg_id"] != "emb-1" || got["status"] != "ok" || got["persisted"] != true {
			t.Fatalf("unexpected embedded std ack payload: %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for embedded Business ACK")
	}

	// 2. OneNET device subscribes to $sys/pid1/dev-onenet/thing/property/post/reply and sees "$sys/..." restored.
	clOne := connectClient("dev-onenet")
	defer clOne.Disconnect(100)
	oneTopicCh := make(chan string, 4)
	onePayloadCh := make(chan []byte, 4)
	if tok := clOne.Subscribe("$sys/pid1/dev-onenet/thing/property/post/reply", 1, func(_ paho.Client, m paho.Message) {
		oneTopicCh <- m.Topic()
		onePayloadCh <- append([]byte(nil), m.Payload()...)
	}); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("subscribe OneNET reply failed: %v", tok.Error())
	}
	if tok := clOne.Publish("$sys/pid1/dev-onenet/thing/property/post", 1, false, `{"id":"one-99","params":{"temp":{"value":28}}}`); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("publish OneNET telemetry failed: %v", tok.Error())
	}
	select {
	case topic := <-oneTopicCh:
		raw := <-onePayloadCh
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal OneNET ack: %v", err)
		}
		if topic != "$sys/pid1/dev-onenet/thing/property/post/reply" || got["id"] != "one-99" || got["code"] != float64(200) {
			t.Fatalf("unexpected OneNET reply topic=%q payload=%+v", topic, got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for OneNET $sys Business ACK")
	}

	// 3. Legacy product receives 0 Business ACKs.
	clLeg := connectClient("dev-legacy")
	defer clLeg.Disconnect(100)
	legAckCh := make(chan []byte, 4)
	if tok := clLeg.Subscribe("devices/dev-legacy/telemetry/ack", 1, func(_ paho.Client, m paho.Message) {
		legAckCh <- append([]byte(nil), m.Payload()...)
	}); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("subscribe legacy ack failed: %v", tok.Error())
	}
	if tok := clLeg.Publish("devices/dev-legacy/telemetry", 1, false, `{"temp":20,"msg_id":"leg-1"}`); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("publish legacy telemetry failed: %v", tok.Error())
	}
	select {
	case unexpected := <-legAckCh:
		t.Fatalf("expected 0 ACKs for legacy opt-out product, got %s", string(unexpected))
	case <-time.After(200 * time.Millisecond):
	}

	// Ensure inline publishes never incremented ingestCalls beyond the 3 device messages.
	if got := ingestCalls.Load(); got != 3 {
		t.Fatalf("expected 3 ingested events (no echo loop), got %d", got)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("EmbeddedMQTTSource Start returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("EmbeddedMQTTSource shutdown timed out")
	}
	_ = fmt.Sprintf("%+v", src.BusinessAckStats())
}

func TestEmbeddedMQTT_PublishACLDeniesDownlinkAndShutdownDrainsInFlightAck(t *testing.T) {
	cfg, cache, auth, codecs := newTestAuthEnv(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	cfg.MQTTMode = "embedded"
	cfg.MQTTAddr = addr
	cfg.MQTTTLSAddr = ""
	cfg.MQTTWSAddr = ""
	cfg.BusinessAckBatchWindow = 25 * time.Millisecond
	cfg.BusinessAckQoS = 1

	kms := security.NewLocalKeyProvider("unit-test-master-key-32-bytes!!")
	enc, _ := kms.Encrypt([]byte("dev-secret-123"))
	cache.UpsertDeviceLocal(model.Device{ID: "dev-ack", ProductID: "prod_ack", Protocol: "mqtt_std", SecretEnc: enc, Status: "active"})

	ingestStarted := make(chan struct{})
	releaseIngest := make(chan struct{})
	var startOnce sync.Once
	metrics := &testMetrics{}
	src := NewEmbeddedMQTTSource(cfg, auth, nil, nil, cache, codecs, func(_ context.Context, events []model.TelemetryEvent) (model.IngestResult, error) {
		startOnce.Do(func() { close(ingestStarted) })
		<-releaseIngest
		return model.IngestResult{
			Accepted:         len(events),
			Persisted:        len(events),
			LocalPGPersisted: true,
			Status:           "persisted",
		}, nil
	}, metrics)
	src.productLookup = &stubAckProductLookup{
		products: map[string]*model.Product{
			"prod_ack": {ID: "prod_ack", TableName: "prod_ack", BusinessAckEnabled: true},
		},
	}

	// Verify embedded publish ACL rejects downlink namespaces, TxIOT suffix hijack, and other registered devices' namespaces.
	devCl := &mqtt.Client{ID: "cl-dev1"}
	src.hook.trackClient(devCl, "dev1")
	for _, topic := range []string{
		"cmd/dev1/reboot",
		"downlink/dev1/cfg",
		"$thing/down/action/pk1/dev1",
		"v1/devices/me/rpc/request/1",
		"$thing/up/property/pk1/dev-tcp/dev1",
		"dev-tcp/reply",
		"dev-tcp",
	} {
		if src.hook.OnACLCheck(devCl, topic, true) {
			t.Fatalf("expected embedded publish ACL to deny %q for dev1", topic)
		}
	}
	for _, topic := range []string{
		"dev1/reply",
		"custom/app/topic",
		"$thing/up/property/pk1/dev1/report",
		"aep/dev1/up",
		"up/data/dev1/1",
		"ntrip/dev1/gga",
		"jetlinks/dev1/props",
		"$dp/dev1/data",
	} {
		if !src.hook.OnACLCheck(devCl, topic, true) {
			t.Fatalf("expected embedded publish ACL to allow %q for dev1", topic)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- src.Start(ctx)
	}()

	opts := paho.NewClientOptions().
		AddBroker("tcp://" + addr).
		SetClientID("dev-ack").
		SetUsername("dev-ack").
		SetPassword("dev-secret-123").
		SetConnectTimeout(3 * time.Second).
		SetAutoReconnect(false)
	cl := paho.NewClient(opts)
	var connTok paho.Token
	connected := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		connTok = cl.Connect()
		if connTok.WaitTimeout(time.Second) && connTok.Error() == nil {
			connected = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !connected {
		var connErr error
		if connTok != nil {
			connErr = connTok.Error()
		}
		t.Fatalf("connect dev-ack failed: %v", connErr)
	}
	defer cl.Disconnect(100)

	ackCh := make(chan []byte, 2)
	if tok := cl.Subscribe("devices/dev-ack/telemetry/ack", 1, func(_ paho.Client, m paho.Message) {
		ackCh <- append([]byte(nil), m.Payload()...)
	}); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("subscribe ack failed: %v", tok.Error())
	}

	// Publish QoS 1 message whose ingest blocks until shutdown starts.
	pubTok := cl.Publish("devices/dev-ack/telemetry", 1, false, `{"temp":24.0,"msg_id":"shutdown-ack-1"}`)
	select {
	case <-ingestStarted:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for in-flight OnPublish ingest to start")
	}

	// Trigger shutdown while OnPublish is still in-flight, then release ingest.
	cancel()
	time.Sleep(20 * time.Millisecond)
	close(releaseIngest)

	if !pubTok.WaitTimeout(3*time.Second) || pubTok.Error() != nil {
		t.Fatalf("publish token failed during graceful shutdown: %v", pubTok.Error())
	}

	select {
	case raw := <-ackCh:
		var got map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal shutdown ack: %v", err)
		}
		if got["msg_id"] != "shutdown-ack-1" || got["persisted"] != true {
			t.Fatalf("unexpected shutdown ack payload: %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Business ACK flushed before server close")
	}

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("EmbeddedMQTTSource Start returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("EmbeddedMQTTSource shutdown timed out")
	}
	if kicked := src.KickDevice("dev-ack"); kicked != 0 {
		t.Fatalf("expected KickDevice after shutdown to safely return 0, got %d", kicked)
	}
}
