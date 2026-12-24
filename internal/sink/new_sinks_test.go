package sink

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	amqp "github.com/rabbitmq/amqp091-go"

	"iot-hub/internal/model"
)

func sampleTestEvents() []model.TelemetryEvent {
	ts := time.Date(2026, 12, 8, 10, 30, 0, 0, time.UTC)
	return []model.TelemetryEvent{
		{
			DedupKey:  "dk-001",
			DeviceID:  "dev-01",
			ProductID: "dtu_temperature",
			TableName: "dtu_temperature",
			Protocol:  "mqtt_std",
			DeviceTS:  ts,
			RecvTS:    ts.Add(50 * time.Millisecond),
			Fields: map[string]any{
				"temp":     23.5,
				"humidity": 61,
			},
		},
		{
			DedupKey:  "dk-002",
			DeviceID:  "dev-02",
			ProductID: "sensor_env",
			TableName: "sensor_env",
			Protocol:  "http",
			DeviceTS:  ts.Add(time.Second),
			RecvTS:    ts.Add(1050 * time.Millisecond),
			Fields: map[string]any{
				"pressure": 1013.2,
			},
		},
	}
}

func TestS3ObjectSink_SigV4PingAndPutJSONLCSVGzip(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	type recordedReq struct {
		method          string
		path            string
		host            string
		auth            string
		amzDate         string
		amzSha256       string
		contentType     string
		contentEncoding string
		body            []byte
	}
	var mu sync.Mutex
	var reqs []recordedReq

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sum := sha256.Sum256(body)
		wantHash := hex.EncodeToString(sum[:])

		mu.Lock()
		reqs = append(reqs, recordedReq{
			method:          r.Method,
			path:            r.URL.Path,
			host:            r.Host,
			auth:            r.Header.Get("Authorization"),
			amzDate:         r.Header.Get("x-amz-date"),
			amzSha256:       r.Header.Get("x-amz-content-sha256"),
			contentType:     r.Header.Get("Content-Type"),
			contentEncoding: r.Header.Get("Content-Encoding"),
			body:            body,
		})
		mu.Unlock()

		if r.Header.Get("x-amz-content-sha256") != wantHash {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=ak-test/20261208/cn-east-3/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fixedNow := time.Date(2026, 12, 8, 11, 22, 33, 0, time.UTC)

	// 1. JSONL + gzip + path_style=true
	skJSONL, err := NewS3ObjectSink("s3-1", "s3_object", map[string]any{
		"endpoint":   srv.URL,
		"region":     "cn-east-3",
		"bucket":     "iot-archive",
		"access_key": "ak-test",
		"secret_key": "sk-secret",
		"prefix":     "iot-hub",
		"format":     "jsonl",
		"gzip":       true,
		"path_style": true,
	})
	if err != nil {
		t.Fatalf("NewS3ObjectSink jsonl: %v", err)
	}
	skJSONL.nowFunc = func() time.Time { return fixedNow }
	defer skJSONL.Close()

	if err := skJSONL.Ping(context.Background()); err != nil {
		t.Fatalf("S3 Ping failed: %v", err)
	}
	if err := skJSONL.WriteBatch(context.Background(), sampleTestEvents()); err != nil {
		t.Fatalf("S3 WriteBatch jsonl.gz failed: %v", err)
	}

	mu.Lock()
	if len(reqs) != 3 {
		mu.Unlock()
		t.Fatalf("expected 3 S3 requests (1 HEAD + 2 table PUTs), got %d", len(reqs))
	}
	if reqs[0].method != http.MethodHead || reqs[0].path != "/iot-archive" {
		mu.Unlock()
		t.Fatalf("unexpected HEAD request: %+v", reqs[0])
	}
	putPathRe := regexp.MustCompile(`^/iot-archive/iot-hub/(dtu_temperature|sensor_env)/2026/12/08/11/\d+_[0-9a-f]{8}\.jsonl\.gz$`)
	for _, rq := range reqs[1:] {
		if rq.method != http.MethodPut || !putPathRe.MatchString(rq.path) {
			mu.Unlock()
			t.Fatalf("unexpected PUT path %q", rq.path)
		}
		if rq.contentEncoding != "gzip" {
			mu.Unlock()
			t.Fatalf("expected gzip Content-Encoding, got %q", rq.contentEncoding)
		}
		gr, gErr := gzip.NewReader(bytes.NewReader(rq.body))
		if gErr != nil {
			mu.Unlock()
			t.Fatalf("gunzip PUT body: %v", gErr)
		}
		raw, _ := io.ReadAll(gr)
		_ = gr.Close()
		var decoded model.TelemetryEvent
		if uErr := json.Unmarshal(bytes.TrimSpace(raw), &decoded); uErr != nil {
			mu.Unlock()
			t.Fatalf("unmarshal jsonl line: %v", uErr)
		}
	}
	reqs = nil
	mu.Unlock()

	// 2. CSV (uncompressed)
	skCSV, err := NewS3ObjectSink("s3-2", "s3_object", map[string]any{
		"endpoint":   srv.URL,
		"region":     "cn-east-3",
		"bucket":     "iot-archive",
		"access_key": "ak-test",
		"secret_key": "sk-secret",
		"format":     "csv",
		"gzip":       false,
	})
	if err != nil {
		t.Fatalf("NewS3ObjectSink csv: %v", err)
	}
	skCSV.nowFunc = func() time.Time { return fixedNow }
	defer skCSV.Close()

	if err := skCSV.WriteBatch(context.Background(), sampleTestEvents()[:1]); err != nil {
		t.Fatalf("S3 WriteBatch csv failed: %v", err)
	}
	mu.Lock()
	if len(reqs) != 1 || !strings.HasSuffix(reqs[0].path, ".csv") {
		mu.Unlock()
		t.Fatalf("expected 1 CSV PUT, got %+v", reqs)
	}
	csvRows, csvErr := csv.NewReader(bytes.NewReader(reqs[0].body)).ReadAll()
	mu.Unlock()
	if csvErr != nil || len(csvRows) != 2 {
		t.Fatalf("expected 2 CSV rows (header+data), got err=%v rows=%v", csvErr, csvRows)
	}

	// 3. Virtual-hosted style request construction (path_style=false)
	skVHost, err := NewS3ObjectSink("s3-3", "s3_object", map[string]any{
		"endpoint":   "https://oss-cn-hangzhou.aliyuncs.com",
		"region":     "cn-hangzhou",
		"bucket":     "my-bucket",
		"access_key": "ak",
		"secret_key": "sk",
		"path_style": false,
	})
	if err != nil {
		t.Fatalf("NewS3ObjectSink vhost: %v", err)
	}
	vReq, err := skVHost.newSignedRequest(context.Background(), http.MethodPut, "iot-hub/a.jsonl", []byte("{}\n"), "application/x-ndjson")
	if err != nil {
		t.Fatalf("newSignedRequest vhost: %v", err)
	}
	if vReq.Host != "my-bucket.oss-cn-hangzhou.aliyuncs.com" || vReq.URL.Path != "/iot-hub/a.jsonl" {
		t.Fatalf("unexpected vhost URL/Host: host=%q path=%q", vReq.Host, vReq.URL.Path)
	}
}

func TestRocketMQSink_RemotingAndHTTP(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	// Mock Broker TCP server
	brokerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock broker: %v", err)
	}
	defer brokerLn.Close()

	var brokerMu sync.Mutex
	var sentCmds []rmqCommand
	var sentBodies [][]byte

	brokerAddr := brokerLn.Addr().String()
	go func() {
		for {
			conn, err := brokerLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, body, err := DecodeRocketMQFrame(c)
					if err != nil {
						return
					}
					brokerMu.Lock()
					sentCmds = append(sentCmds, cmd)
					sentBodies = append(sentBodies, body)
					brokerMu.Unlock()

					resp := rmqCommand{
						Code:   rmqCodeSuccess,
						Opaque: cmd.Opaque,
						Flag:   1,
					}
					frame, fErr := EncodeRocketMQFrame(resp, nil)
					if fErr != nil {
						return
					}
					if _, wErr := c.Write(frame); wErr != nil {
						return
					}
				}
			}(conn)
		}
	}()

	// Mock NameServer TCP server
	nsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock namesrv: %v", err)
	}
	defer nsLn.Close()

	go func() {
		for {
			conn, err := nsLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, _, err := DecodeRocketMQFrame(c)
					if err != nil {
						return
					}
					routePayload, _ := json.Marshal(map[string]any{
						"queueDatas": []map[string]any{
							{"brokerName": "broker-a", "writeQueueNums": 4},
						},
						"brokerDatas": []map[string]any{
							{"brokerName": "broker-a", "brokerAddrs": map[string]string{"0": brokerAddr}},
						},
					})
					resp := rmqCommand{
						Code:   rmqCodeSuccess,
						Opaque: cmd.Opaque,
						Flag:   1,
					}
					frame, fErr := EncodeRocketMQFrame(resp, routePayload)
					if fErr != nil {
						return
					}
					if _, wErr := c.Write(frame); wErr != nil {
						return
					}
				}
			}(conn)
		}
	}()

	rmqRemoting, err := NewRocketMQSink("rmq-1", "rocketmq", map[string]any{
		"mode":           "remoting",
		"namesrv_addr":   nsLn.Addr().String(),
		"topic":          "iot.{table}",
		"tag":            "{protocol}",
		"producer_group": "iot_hub_test",
		"access_key":     "rmq-ak",
		"secret_key":     "rmq-sk",
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink remoting: %v", err)
	}
	defer rmqRemoting.Close()

	if err := rmqRemoting.Ping(context.Background()); err != nil {
		t.Fatalf("RocketMQ remoting Ping failed: %v", err)
	}
	if err := rmqRemoting.WriteBatch(context.Background(), sampleTestEvents()[:1]); err != nil {
		t.Fatalf("RocketMQ remoting WriteBatch failed: %v", err)
	}

	brokerMu.Lock()
	if len(sentCmds) != 1 {
		brokerMu.Unlock()
		t.Fatalf("expected 1 SEND_MESSAGE_V2 frame at mock broker, got %d", len(sentCmds))
	}
	gotCmd := sentCmds[0]
	gotBody := sentBodies[0]
	brokerMu.Unlock()

	if gotCmd.Code != rmqCodeSendMessageV2 || gotCmd.ExtFields["b"] != "iot.dtu_temperature" {
		t.Fatalf("unexpected SEND_MESSAGE_V2 command: %+v", gotCmd)
	}
	if !strings.Contains(gotCmd.ExtFields["i"], "KEYS\x01dk-001") || !strings.Contains(gotCmd.ExtFields["i"], "TAGS\x01mqtt_std") {
		t.Fatalf("missing KEYS/TAGS in properties: %q", gotCmd.ExtFields["i"])
	}
	if gotCmd.ExtFields["AccessKey"] != "rmq-ak" || gotCmd.ExtFields["Signature"] == "" {
		t.Fatalf("expected RocketMQ ACL AccessKey & Signature, got %+v", gotCmd.ExtFields)
	}
	var evDecoded model.TelemetryEvent
	if err := json.Unmarshal(gotBody, &evDecoded); err != nil || evDecoded.DeviceID != "dev-01" {
		t.Fatalf("unexpected RocketMQ message body: %s err=%v", string(gotBody), err)
	}

	// HTTP proxy mode
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	var gotHTTPTopic, gotHTTPKeys, gotHTTPSig string
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		gotHTTPTopic = r.Header.Get("X-RocketMQ-Topic")
		gotHTTPKeys = r.Header.Get("X-RocketMQ-Keys")
		gotHTTPSig = r.Header.Get("X-RocketMQ-Signature")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer httpSrv.Close()

	rmqHTTP, err := NewRocketMQSink("rmq-http", "rocketmq", map[string]any{
		"mode":       "http",
		"endpoint":   httpSrv.URL,
		"topic":      "iot.{table}",
		"access_key": "ak",
		"secret_key": "sk",
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink http: %v", err)
	}
	if err := rmqHTTP.Ping(context.Background()); err != nil {
		t.Fatalf("RocketMQ http Ping failed: %v", err)
	}
	if err := rmqHTTP.WriteBatch(context.Background(), sampleTestEvents()[:1]); err != nil {
		t.Fatalf("RocketMQ http WriteBatch failed: %v", err)
	}
	if gotHTTPTopic != "iot.dtu_temperature" || gotHTTPKeys != "dk-001" || gotHTTPSig == "" {
		t.Fatalf("unexpected RocketMQ HTTP headers: topic=%q keys=%q sig=%q", gotHTTPTopic, gotHTTPKeys, gotHTTPSig)
	}
}

func TestRocketMQSink_RemotingRetriesStalePooledConn(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")

	brokerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock broker: %v", err)
	}
	defer brokerLn.Close()

	var brokerCalls atomic.Int32
	go func() {
		for {
			conn, err := brokerLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, _, err := DecodeRocketMQFrame(c)
					if err != nil {
						return
					}
					brokerCalls.Add(1)
					frame, fErr := EncodeRocketMQFrame(rmqCommand{
						Code:   rmqCodeSuccess,
						Opaque: cmd.Opaque,
						Flag:   1,
					}, nil)
					if fErr != nil {
						return
					}
					if _, wErr := c.Write(frame); wErr != nil {
						return
					}
				}
			}(conn)
		}
	}()

	nsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock namesrv: %v", err)
	}
	defer nsLn.Close()

	brokerAddr := brokerLn.Addr().String()
	var nsConns atomic.Int32
	firstConnClosed := make(chan struct{})
	var closeOnce sync.Once
	go func() {
		for {
			conn, err := nsLn.Accept()
			if err != nil {
				return
			}
			idx := nsConns.Add(1)
			go func(c net.Conn, connIdx int32) {
				defer func() {
					_ = c.Close()
					if connIdx == 1 {
						closeOnce.Do(func() { close(firstConnClosed) })
					}
				}()
				for {
					cmd, _, err := DecodeRocketMQFrame(c)
					if err != nil {
						return
					}
					routePayload, _ := json.Marshal(map[string]any{
						"queueDatas": []map[string]any{
							{"brokerName": "broker-a", "writeQueueNums": 4},
						},
						"brokerDatas": []map[string]any{
							{"brokerName": "broker-a", "brokerAddrs": map[string]string{"0": brokerAddr}},
						},
					})
					frame, fErr := EncodeRocketMQFrame(rmqCommand{
						Code:   rmqCodeSuccess,
						Opaque: cmd.Opaque,
						Flag:   1,
					}, routePayload)
					if fErr != nil {
						return
					}
					if _, wErr := c.Write(frame); wErr != nil {
						return
					}
					// Force an immediate RST/EOF on the first connection so the next
					// pooled remotingCall encounters a stale/reset connection and retries.
					if connIdx == 1 {
						if tc, ok := c.(*net.TCPConn); ok {
							_ = tc.SetLinger(0)
						}
						return
					}
				}
			}(conn, idx)
		}
	}()

	rmqSink, err := NewRocketMQSink("rmq-retry", "rocketmq", map[string]any{
		"mode":           "remoting",
		"namesrv_addr":   nsLn.Addr().String(),
		"topic":          "iot.{table}",
		"producer_group": "iot_hub_test",
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink: %v", err)
	}
	defer rmqSink.Close()

	if err := rmqSink.Ping(context.Background()); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	<-firstConnClosed
	// Give the local loopback stack a brief moment to deliver the RST/FIN before WriteBatch.
	time.Sleep(10 * time.Millisecond)

	if err := rmqSink.WriteBatch(context.Background(), sampleTestEvents()[:1]); err != nil {
		t.Fatalf("WriteBatch failed after stale pooled conn: %v", err)
	}
	if nsConns.Load() < 2 {
		t.Fatalf("expected at least 2 NameServer connections due to retry, got %d", nsConns.Load())
	}
	if brokerCalls.Load() != 1 {
		t.Fatalf("expected 1 broker call, got %d", brokerCalls.Load())
	}
}

func TestKafkaAndAMQPConfigValidationAndTemplates(t *testing.T) {
	if _, err := NewKafkaSink("k-bad", "kafka", map[string]any{}); err == nil {
		t.Fatal("expected error for missing kafka brokers")
	}
	if _, err := NewKafkaSink("k-bad-sasl", "kafka", map[string]any{
		"brokers":        "127.0.0.1:9092",
		"sasl_mechanism": "scram-sha256",
	}); err == nil {
		t.Fatal("expected error for scram-sha256 without username")
	}
	ks, err := NewKafkaSink("k-ok", "kafka", map[string]any{
		"brokers":        "k1:9092, k2:9092",
		"topic":          "iot.{table}.{device_id}",
		"sasl_mechanism": "scram-sha512",
		"username":       "u",
		"password":       "p",
		"tls_enabled":    true,
	})
	if err != nil {
		t.Fatalf("NewKafkaSink valid: %v", err)
	}
	defer ks.Close()
	if len(ks.cfg.Brokers) != 2 || ks.cfg.Brokers[1] != "k2:9092" {
		t.Fatalf("unexpected parsed brokers: %v", ks.cfg.Brokers)
	}
	if got := renderSinkTemplate(ks.cfg.Topic, sampleTestEvents()[0]); got != "iot.dtu_temperature.dev-01" {
		t.Fatalf("unexpected rendered kafka topic: %q", got)
	}

	if _, err := NewAMQPSink("a-bad", "amqp", map[string]any{}); err == nil {
		t.Fatal("expected error for missing amqp url/host")
	}
	if _, err := NewAMQPSink("a-bad-ex", "amqp", map[string]any{
		"host":          "rabbitmq",
		"exchange_type": "invalid",
	}); err == nil {
		t.Fatal("expected error for invalid exchange_type")
	}
	as, err := NewAMQPSink("a-ok", "amqp", map[string]any{
		"host":        "rabbitmq",
		"port":        5671,
		"vhost":       "/iot",
		"username":    "guest",
		"password":    "guest",
		"tls_enabled": true,
		"routing_key": "iot.{table}.{device_id}",
	})
	if err != nil {
		t.Fatalf("NewAMQPSink valid: %v", err)
	}
	defer as.Close()
	if !as.declareExchange || !as.useTLS || !strings.HasPrefix(as.dialURL, "amqps://") {
		t.Fatalf("unexpected AMQP derived settings: declare=%v tls=%v url=%q", as.declareExchange, as.useTLS, as.dialURL)
	}
	if got := renderSinkTemplate(as.cfg.RoutingKey, sampleTestEvents()[0]); got != "iot.dtu_temperature.dev-01" {
		t.Fatalf("unexpected rendered routing key: %q", got)
	}
}

func TestManagerBuildSinkAll8Types(t *testing.T) {
	mgr := NewManager(nil, nil)
	cases := []struct {
		id       string
		sinkType string
		cfg      map[string]any
	}{
		{
			id:       "s-mysql",
			sinkType: "mysql_compat",
			cfg:      map[string]any{"host": "127.0.0.1", "user": "u", "database": "db"},
		},
		{
			id:       "s-influx",
			sinkType: "influx_optional",
			cfg:      map[string]any{"url": "http://127.0.0.1:8086", "org": "o", "bucket": "b"},
		},
		{
			id:       "s-webhook",
			sinkType: "webhook",
			cfg:      map[string]any{"url": "http://127.0.0.1:8099/hook"},
		},
		{
			id:       "s-mqtt",
			sinkType: "mqtt_external",
			cfg:      map[string]any{"broker": "tcp://127.0.0.1:1883"},
		},
		{
			id:       "s-kafka",
			sinkType: "kafka",
			cfg:      map[string]any{"brokers": []string{"127.0.0.1:9092"}},
		},
		{
			id:       "s-s3",
			sinkType: "s3_object",
			cfg:      map[string]any{"endpoint": "http://127.0.0.1:9000", "bucket": "iot", "access_key": "ak", "secret_key": "sk"},
		},
		{
			id:       "s-obs",
			sinkType: "obs",
			cfg:      map[string]any{"endpoint": "obs.cn-east-3.myhuaweicloud.com", "bucket": "iot", "access_key": "ak", "secret_key": "sk"},
		},
		{
			id:       "s-amqp",
			sinkType: "amqp",
			cfg:      map[string]any{"url": "amqp://guest:guest@127.0.0.1:5672/"},
		},
		{
			id:       "s-rmq",
			sinkType: "rocketmq",
			cfg:      map[string]any{"mode": "remoting", "namesrv_addr": "127.0.0.1:9876", "topic": "iot_topic"},
		},
	}

	for _, tc := range cases {
		sk, err := mgr.BuildSink(model.Sink{
			ID:     tc.id,
			Type:   tc.sinkType,
			Config: tc.cfg,
		})
		if err != nil {
			t.Fatalf("BuildSink(%s, %s) failed: %v", tc.id, tc.sinkType, err)
		}
		if sk.ID() != tc.id || sk.Type() != tc.sinkType {
			t.Fatalf("unexpected ID/Type: got (%q, %q) want (%q, %q)", sk.ID(), sk.Type(), tc.id, tc.sinkType)
		}
		if err := sk.Close(); err != nil {
			t.Fatalf("Close(%s) failed: %v", tc.id, err)
		}
	}

	if _, err := mgr.BuildSink(model.Sink{ID: "bad", Type: "unknown_sink"}); err == nil {
		t.Fatal("expected error for unsupported sink type")
	}
}

func TestSSRFValidateTargetHostAndSafeClient(t *testing.T) {
	ctx := context.Background()

	blocked := []string{
		"169.254.169.254",
		"http://169.254.169.254/latest/meta-data/",
		"100.100.100.200",
		"http://100.100.100.200/latest/meta-data/",
		"http://[::ffff:100.100.100.200]/",
		"fd00:ec2::254",
		"http://[fd00:ec2::254]/latest/meta-data/",
		"0.0.0.0:80",
		"0.1.2.3:80",
		"[64:ff9b::169.254.169.254]",
		"http://[64:ff9b::127.0.0.1]:8080/",
		"http://[64:ff9b:1::10.0.0.1]:80/",
		"127.0.0.1:8080",
		"http://[::1]:8088",
		"http://[::ffff:127.0.0.1]:8080",
		"http://[::ffff:169.254.169.254]/",
		"localhost",
	}
	for _, target := range blocked {
		if err := ValidateTargetHost(ctx, target, false); err == nil {
			t.Fatalf("expected ValidateTargetHost(%q, allowLoopback=false) to be blocked", target)
		}
	}

	// RFC1918 LAN, Docker bridge, and non-IMDS CGNAT IPs must be permitted.
	allowedLAN := []string{"10.0.0.5:3306", "172.17.0.3:8099", "192.168.1.50:5432", "100.64.0.10:8080", "100.100.100.201:80"}
	for _, target := range allowedLAN {
		if err := ValidateTargetHost(ctx, target, false); err != nil {
			t.Fatalf("expected target %q to be allowed, got: %v", target, err)
		}
	}

	// allowLoopback=true permits 127.0.0.1/localhost while still blocking metadata, this-network, and NAT64 IPs.
	if err := ValidateTargetHost(ctx, "http://127.0.0.1:8099/hook", true); err != nil {
		t.Fatalf("expected loopback allowed when allowLoopback=true, got: %v", err)
	}
	for _, alwaysBlocked := range []string{
		"169.254.169.254",
		"100.100.100.200",
		"fd00:ec2::254",
		"0.1.2.3",
		"[64:ff9b::169.254.169.254]",
		"[64:ff9b:1::10.0.0.1]",
	} {
		if err := ValidateTargetHost(ctx, alwaysBlocked, true); err == nil {
			t.Fatalf("expected %q to remain blocked even with allowLoopback=true", alwaysBlocked)
		}
	}

	// NewSafeHTTPClient blocks loopback requests when allowLoopback=false and permits when true.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	denyClient := NewSafeHTTPClient(2*time.Second, false)
	if resp, err := denyClient.Get(srv.URL); err == nil {
		resp.Body.Close()
		t.Fatalf("expected NewSafeHTTPClient(allowLoopback=false) to reject dial to %s", srv.URL)
	}
	allowClient := NewSafeHTTPClient(2*time.Second, true)
	resp, err := allowClient.Get(srv.URL)
	if err != nil {
		t.Fatalf("expected NewSafeHTTPClient(allowLoopback=true) to succeed: %v", err)
	}
	resp.Body.Close()
}

func TestWebhookBatchIdempotencyKeyDeterministic(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")

	var mu sync.Mutex
	var idemKeys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		idemKeys = append(idemKeys, r.Header.Get("X-Idempotency-Key"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sk, err := NewWebhookSink("wh-batch", "webhook", map[string]any{
		"url":        srv.URL,
		"batch_mode": true,
	})
	if err != nil {
		t.Fatalf("NewWebhookSink: %v", err)
	}
	defer sk.Close()

	evs := sampleTestEvents()
	if err := sk.WriteBatch(context.Background(), evs); err != nil {
		t.Fatalf("WriteBatch order 1: %v", err)
	}
	if err := sk.WriteBatch(context.Background(), []model.TelemetryEvent{evs[1], evs[0]}); err != nil {
		t.Fatalf("WriteBatch order 2: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(idemKeys) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(idemKeys))
	}
	if len(idemKeys[0]) != 64 || idemKeys[0] != idemKeys[1] {
		t.Fatalf("expected identical 64-char SHA-256 batch idempotency key regardless of order, got %q vs %q", idemKeys[0], idemKeys[1])
	}
}

func TestMySQLCompatSink_DSNAndIdentValidation(t *testing.T) {
	// Password with @:/?#& must succeed via mysql.NewConfig().FormatDSN().
	sk, err := NewMySQLCompatSink("my-special", "mysql_compat", map[string]any{
		"host":     "127.0.0.1",
		"user":     "iot_user",
		"password": "p@ss:w/rd?a=1&b=2#x",
		"database": "iot_data",
		"table_mapping": map[string]string{
			"dtu_temperature": "legacy_temp",
		},
		"field_mappings": []map[string]string{
			{"target_column": "temp_val", "source": "temp"},
		},
	})
	if err != nil {
		t.Fatalf("NewMySQLCompatSink with special password failed: %v", err)
	}
	_ = sk.Close()

	// Invalid table_mapping identifier must be rejected at construction time.
	if _, err := NewMySQLCompatSink("my-bad-tbl", "mysql_compat", map[string]any{
		"host":     "127.0.0.1",
		"user":     "u",
		"database": "db",
		"table_mapping": map[string]string{
			"dtu_temperature": "bad`table;DROP TABLE x",
		},
	}); err == nil {
		t.Fatal("expected error for invalid mysql table_mapping identifier")
	}

	// Invalid field_mappings target_column must be rejected at construction time.
	if _, err := NewMySQLCompatSink("my-bad-col", "mysql_compat", map[string]any{
		"host":     "127.0.0.1",
		"user":     "u",
		"database": "db",
		"field_mappings": []map[string]string{
			{"target_column": "bad col", "source": "temp"},
		},
	}); err == nil {
		t.Fatal("expected error for invalid mysql field_mappings target_column")
	}
}

func TestRocketMQSink_ConnectionReuseAndRouteInvalidation(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	brokerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock broker: %v", err)
	}
	defer brokerLn.Close()

	var brokerMu sync.Mutex
	var connCount int
	var frameCount int
	var returnErrNext bool

	go func() {
		for {
			conn, err := brokerLn.Accept()
			if err != nil {
				return
			}
			brokerMu.Lock()
			connCount++
			brokerMu.Unlock()
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, _, err := DecodeRocketMQFrame(c)
					if err != nil {
						return
					}
					brokerMu.Lock()
					frameCount++
					failNow := returnErrNext
					returnErrNext = false
					brokerMu.Unlock()

					code := rmqCodeSuccess
					remark := ""
					if failNow {
						code = rmqCodeTopicNotExist
						remark = "route_moved"
					}
					resp := rmqCommand{Code: code, Opaque: cmd.Opaque, Flag: 1, Remark: remark}
					if frame, fErr := EncodeRocketMQFrame(resp, nil); fErr == nil {
						if _, wErr := c.Write(frame); wErr != nil {
							return
						}
					}
				}
			}(conn)
		}
	}()

	nsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock namesrv: %v", err)
	}
	defer nsLn.Close()

	var nsLookups sync.Mutex
	var nsRouteQueries int
	go func() {
		for {
			conn, err := nsLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					cmd, _, err := DecodeRocketMQFrame(c)
					if err != nil {
						return
					}
					nsLookups.Lock()
					nsRouteQueries++
					nsLookups.Unlock()
					routePayload, _ := json.Marshal(map[string]any{
						"queueDatas": []map[string]any{{"brokerName": "b0", "writeQueueNums": 2}},
						"brokerDatas": []map[string]any{{"brokerName": "b0", "brokerAddrs": map[string]string{"0": brokerLn.Addr().String()}}},
					})
					resp := rmqCommand{Code: rmqCodeSuccess, Opaque: cmd.Opaque, Flag: 1}
					if frame, fErr := EncodeRocketMQFrame(resp, routePayload); fErr == nil {
						if _, wErr := c.Write(frame); wErr != nil {
							return
						}
					}
				}
			}(conn)
		}
	}()

	sk, err := NewRocketMQSink("rmq-pool", "rocketmq", map[string]any{
		"mode":         "remoting",
		"namesrv_addr": nsLn.Addr().String(),
		"topic":        "iot.{table}",
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink: %v", err)
	}

	ev := sampleTestEvents()[:1]
	if err := sk.WriteBatch(context.Background(), ev); err != nil {
		t.Fatalf("WriteBatch 1: %v", err)
	}
	if err := sk.WriteBatch(context.Background(), ev); err != nil {
		t.Fatalf("WriteBatch 2: %v", err)
	}

	brokerMu.Lock()
	if connCount != 1 || frameCount != 2 {
		brokerMu.Unlock()
		t.Fatalf("expected persistent TCP reuse (1 conn, 2 frames), got connCount=%d frameCount=%d", connCount, frameCount)
	}
	returnErrNext = true
	brokerMu.Unlock()

	if err := sk.WriteBatch(context.Background(), ev); err == nil {
		t.Fatal("expected broker error on WriteBatch 3")
	}
	nsLookups.Lock()
	gotQueries := nsRouteQueries
	nsLookups.Unlock()
	if gotQueries != 1 {
		t.Fatalf("expected 1 cached namesrv route query across 3 writes, got %d", gotQueries)
	}
	sk.routeMu.RLock()
	_, stillCached := sk.routeCache["iot.dtu_temperature"]
	sk.routeMu.RUnlock()
	if stillCached {
		t.Fatal("expected non-zero broker error to invalidate routeCache entry")
	}

	if err := sk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	sk.connMu.Lock()
	remainingConns := len(sk.conns)
	sk.connMu.Unlock()
	if remainingConns != 0 {
		t.Fatalf("expected Close() to clear pooled connections, got %d", remainingConns)
	}
}

func TestSSRF_NonHTTPSinksDialBlockingAndMQTTWebSocket(t *testing.T) {
	// Ensure loopback is blocked by default.
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen loopback tcp: %v", err)
	}
	defer ln.Close()

	var accepted atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = c.Close()
		}
	}()

	loopbackAddr := ln.Addr().String()
	host, portStr, err := net.SplitHostPort(loopbackAddr)
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}
	var port int
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}

	// 1. Direct NewSafeDialer / safeDialContext checks for loopback and link-local metadata.
	if c, dErr := safeDialContext(time.Second)(context.Background(), "tcp", loopbackAddr); dErr == nil {
		_ = c.Close()
		t.Fatalf("expected safeDialContext to block loopback %s", loopbackAddr)
	}
	if c, dErr := NewSafeDialer(time.Second, true).DialContext(context.Background(), "tcp", "169.254.169.254:80"); dErr == nil {
		_ = c.Close()
		t.Fatal("expected NewSafeDialer(allowLoopback=true) to still block link-local 169.254.169.254:80")
	}

	shortCtx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer cancel()

	// 2. PGExternalSink blocks loopback dial.
	pgSk, err := NewPGExternalSink("pg-ssrf", "pg_external", map[string]any{
		"host":            host,
		"port":            port,
		"database":        "db",
		"user":            "u",
		"password":        "p",
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewPGExternalSink: %v", err)
	}
	defer pgSk.Close()
	if err := pgSk.Ping(shortCtx); err == nil {
		t.Fatal("expected PGExternalSink.Ping to block loopback dial")
	}

	// 3. MySQLCompatSink blocks loopback dial via registered "safe_tcp" dialer.
	mySk, err := NewMySQLCompatSink("my-ssrf", "mysql_compat", map[string]any{
		"host":     host,
		"port":     port,
		"user":     "u",
		"password": "p",
		"database": "db",
	})
	if err != nil {
		t.Fatalf("NewMySQLCompatSink: %v", err)
	}
	defer mySk.Close()
	if err := mySk.Ping(shortCtx); err == nil {
		t.Fatal("expected MySQLCompatSink.Ping to block loopback dial")
	}

	// 4. KafkaSink blocks loopback dial on Ping and Writer Transport.
	kSk, err := NewKafkaSink("k-ssrf", "kafka", map[string]any{
		"brokers":         []string{loopbackAddr},
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewKafkaSink: %v", err)
	}
	defer kSk.Close()
	if err := kSk.Ping(shortCtx); err == nil {
		t.Fatal("expected KafkaSink.Ping to block loopback dial")
	}
	kCtx, kCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer kCancel()
	if err := kSk.WriteBatch(kCtx, sampleTestEvents()[:1]); err == nil {
		t.Fatal("expected KafkaSink.WriteBatch to block loopback dial")
	}

	// 5. AMQPSink blocks loopback dial.
	aSk, err := NewAMQPSink("a-ssrf", "amqp", map[string]any{
		"host":            host,
		"port":            port,
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewAMQPSink: %v", err)
	}
	defer aSk.Close()
	if err := aSk.Ping(shortCtx); err == nil {
		t.Fatal("expected AMQPSink.Ping to block loopback dial")
	}

	// 6. ExternalMQTTSink blocks loopback across tcp://, tls://, ws://, wss://.
	for _, scheme := range []string{"tcp", "tls", "ws", "wss"} {
		u, uErr := url.Parse(scheme + "://" + loopbackAddr + "/mqtt")
		if uErr != nil {
			t.Fatalf("parse url: %v", uErr)
		}
		opts := mqtt.NewClientOptions().SetConnectTimeout(time.Second)
		if c, cErr := safeMQTTOpenConnection(u, *opts); cErr == nil {
			_ = c.Close()
			t.Fatalf("expected safeMQTTOpenConnection(%s) to block loopback", u.String())
		}
	}
	mSk, err := NewExternalMQTTSink("mqtt-ssrf", "mqtt_external", map[string]any{
		"broker":          "tcp://" + loopbackAddr,
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewExternalMQTTSink: %v", err)
	}
	defer mSk.Close()
	mCtx, mCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer mCancel()
	if err := mSk.Ping(mCtx); err == nil {
		t.Fatal("expected ExternalMQTTSink.Ping to block loopback dial")
	}

	// 7. RocketMQSink blocks loopback NameServer dial when IOT_ALLOW_LOOPBACK_SINKS is unset.
	rmqSk, err := NewRocketMQSink("rmq-ssrf-ns", "rocketmq", map[string]any{
		"mode":            "remoting",
		"namesrv_addr":    loopbackAddr,
		"topic":           "iot_topic",
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink: %v", err)
	}
	defer rmqSk.Close()
	if err := rmqSk.Ping(shortCtx); err == nil {
		t.Fatal("expected RocketMQSink.Ping to block loopback NameServer")
	}

	if n := accepted.Load(); n != 0 {
		t.Fatalf("expected 0 TCP connections accepted on loopback listener while SSRF blocking enabled, got %d", n)
	}

	// 8. RocketMQSink blocks dynamically discovered Broker link-local IP (169.254.169.254:10911)
	//    even when IOT_ALLOW_LOOPBACK_SINKS=true permits the local NameServer.
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	nsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock namesrv: %v", err)
	}
	defer nsLn.Close()
	go func() {
		for {
			c, err := nsLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				cmd, _, err := DecodeRocketMQFrame(conn)
				if err != nil {
					return
				}
				payload, _ := json.Marshal(map[string]any{
					"queueDatas": []map[string]any{{"brokerName": "b-meta", "writeQueueNums": 2}},
					"brokerDatas": []map[string]any{
						{"brokerName": "b-meta", "brokerAddrs": map[string]string{"0": "169.254.169.254:10911"}},
					},
				})
				if frame, fErr := EncodeRocketMQFrame(rmqCommand{Code: rmqCodeSuccess, Opaque: cmd.Opaque, Flag: 1}, payload); fErr == nil {
					_, _ = conn.Write(frame)
				}
			}(c)
		}
	}()

	rmqMetaSk, err := NewRocketMQSink("rmq-ssrf-broker", "rocketmq", map[string]any{
		"mode":            "remoting",
		"namesrv_addr":    nsLn.Addr().String(),
		"topic":           "iot_topic",
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink meta: %v", err)
	}
	defer rmqMetaSk.Close()
	if err := rmqMetaSk.WriteBatch(context.Background(), sampleTestEvents()[:1]); err == nil || !strings.Contains(err.Error(), "link-local/metadata") {
		t.Fatalf("expected RocketMQSink to block dynamic metadata broker 169.254.169.254, got: %v", err)
	}

	// 9. Verify ws:// safeMQTTOpenConnection + wsNetConn frame round-trip when loopback is allowed.
	wsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ws mock: %v", err)
	}
	defer wsLn.Close()
	go func() {
		c, err := wsLn.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		br := bufio.NewReader(c)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		sum := sha1.Sum([]byte(req.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		accept := base64.StdEncoding.EncodeToString(sum[:])
		_, _ = io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+accept+"\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n")

		// Read one masked client binary frame and echo payload back as an unmasked binary frame.
		var hdr [2]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		plen := int(hdr[1] & 0x7F)
		var mk [4]byte
		if _, err := io.ReadFull(br, mk[:]); err != nil {
			return
		}
		buf := make([]byte, plen)
		if _, err := io.ReadFull(br, buf); err != nil {
			return
		}
		for i := range buf {
			buf[i] ^= mk[i%4]
		}
		var replyHdr [2]byte
		replyHdr[0] = 0x82
		replyHdr[1] = byte(len(buf))
		var resp bytes.Buffer
		resp.Write(replyHdr[:])
		resp.Write(buf)
		// Ensure binary package is referenced cleanly in test.
		_ = binary.BigEndian
		_, _ = c.Write(resp.Bytes())
	}()

	wsURL, _ := url.Parse("ws://" + wsLn.Addr().String() + "/mqtt")
	wsOpts := mqtt.NewClientOptions().SetConnectTimeout(2 * time.Second)
	wsConn, err := safeMQTTOpenConnection(wsURL, *wsOpts)
	if err != nil {
		t.Fatalf("safeMQTTOpenConnection ws failed: %v", err)
	}
	defer wsConn.Close()
	if _, err := wsConn.Write([]byte("ping-mqtt")); err != nil {
		t.Fatalf("wsConn.Write failed: %v", err)
	}
	gotBuf := make([]byte, 16)
	n, err := wsConn.Read(gotBuf)
	if err != nil || string(gotBuf[:n]) != "ping-mqtt" {
		t.Fatalf("wsConn.Read mismatch: n=%d val=%q err=%v", n, string(gotBuf[:n]), err)
	}
}

type fakeAMQPChannel struct {
	confirmCh chan amqp.Confirmation
	published atomic.Int64
	nackAt    int64
	closed    atomic.Bool
}

func (f *fakeAMQPChannel) PublishWithContext(ctx context.Context, _, _ string, _, _ bool, _ amqp.Publishing) error {
	seq := f.published.Add(1)
	ack := f.nackAt <= 0 || seq != f.nackAt
	select {
	case f.confirmCh <- amqp.Confirmation{DeliveryTag: uint64(seq), Ack: ack}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeAMQPChannel) Close() error {
	f.closed.Store(true)
	return nil
}

func (f *fakeAMQPChannel) IsClosed() bool {
	return f.closed.Load()
}

func TestAMQPSink_WriteBatchLargeNoDeadlock(t *testing.T) {
	sk, err := NewAMQPSink("amqp-large", "amqp", map[string]any{
		"host":            "127.0.0.1",
		"timeout_seconds": 3,
	})
	if err != nil {
		t.Fatalf("NewAMQPSink failed: %v", err)
	}

	fakeCh := &fakeAMQPChannel{
		confirmCh: make(chan amqp.Confirmation, amqpConfirmBufferSize),
	}
	sk.dialChannelFn = func() (amqpPublishChannel, <-chan amqp.Confirmation, error) {
		return fakeCh, fakeCh.confirmCh, nil
	}

	const totalEvents = 650
	events := make([]model.TelemetryEvent, totalEvents)
	ts := time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)
	for i := 0; i < totalEvents; i++ {
		events[i] = model.TelemetryEvent{
			DedupKey:  string(rune('a'+i%26)) + "-" + time.Duration(i).String(),
			DeviceID:  "dev-amqp",
			ProductID: "dtu_temperature",
			TableName: "dtu_temperature",
			Protocol:  "mqtt_std",
			DeviceTS:  ts,
			RecvTS:    ts,
			Fields:    map[string]any{"temp": 20.5},
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := sk.WriteBatch(ctx, events); err != nil {
		t.Fatalf("AMQPSink.WriteBatch(%d events) failed (deadlock or timeout?): %v", totalEvents, err)
	}
	if got := fakeCh.published.Load(); got != totalEvents {
		t.Fatalf("expected %d published events, got %d", totalEvents, got)
	}

	// Verify broker NACK mid-batch fails promptly and closes channel.
	nackCh := &fakeAMQPChannel{
		confirmCh: make(chan amqp.Confirmation, amqpConfirmBufferSize),
		nackAt:    300,
	}
	sk.dialChannelFn = func() (amqpPublishChannel, <-chan amqp.Confirmation, error) {
		return nackCh, nackCh.confirmCh, nil
	}
	_ = sk.Close()
	if err := sk.WriteBatch(ctx, events); err == nil || !strings.Contains(err.Error(), "nack") {
		t.Fatalf("expected broker nack error, got: %v", err)
	}
	if !nackCh.closed.Load() {
		t.Fatalf("expected channel closed after broker nack")
	}
}

func TestPGExternalAndMySQLCompat_ZeroColumnsErrorAndDedupSkip(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")
	ev := sampleTestEvents()[0]
	ev.TableName = "t_empty"

	// MySQLCompatSink: 0 resolved columns must return an error; fallback fields must skip dedup_column.
	mySk, err := NewMySQLCompatSink("my-zero", "mysql_compat", map[string]any{
		"host":         "127.0.0.1",
		"user":         "u",
		"database":     "db",
		"dedup_column": "dedup_key",
		"time_column":  "ts",
	})
	if err != nil {
		t.Fatalf("NewMySQLCompatSink: %v", err)
	}
	defer mySk.Close()

	mySk.mu.Lock()
	mySk.tableCols["t_empty"] = map[string]string{"unrelated_col": "unrelated_col"}
	mySk.mu.Unlock()
	if err := mySk.WriteBatch(context.Background(), []model.TelemetryEvent{ev}); err == nil || !strings.Contains(err.Error(), "0 target columns") {
		t.Fatalf("expected mysql_compat 0 target columns error, got %v", err)
	}

	evSpoof := ev
	evSpoof.Fields = map[string]any{"dedup_key": "spoofed-key", "temp": 24.5}
	row := mySk.buildRow("t_dedup", map[string]string{
		"ts":        "ts",
		"device_id": "device_id",
		"dedup_key": "dedup_key",
		"temp":      "temp",
	}, evSpoof)
	for i, c := range row.cols {
		if c == "dedup_key" && row.vals[i] != evSpoof.DedupKey {
			t.Fatalf("expected dedup_column=%q preserved over Fields spoof, got %v", evSpoof.DedupKey, row.vals[i])
		}
	}

	// PGExternalSink: 0 resolved columns must return an error.
	pgSk, err := NewPGExternalSink("pg-zero", "pg_external", map[string]any{
		"host":     "127.0.0.1",
		"database": "db",
		"user":     "u",
	})
	if err != nil {
		t.Fatalf("NewPGExternalSink: %v", err)
	}
	defer pgSk.Close()

	pgSk.colMu.Lock()
	pgSk.tableCols["t_empty"] = map[string]string{"unrelated_col": "unrelated_col"}
	pgSk.colMu.Unlock()
	if err := pgSk.WriteBatch(context.Background(), []model.TelemetryEvent{ev}); err == nil || !strings.Contains(err.Error(), "0 target columns") {
		t.Fatalf("expected pg_external 0 target columns error, got %v", err)
	}
}

func TestInfluxOptionalSink_LineProtocolEscaping(t *testing.T) {
	sk, err := NewInfluxOptionalSink("inf-esc", "influx_optional", map[string]any{
		"url":    "http://influx.example.com:8086",
		"org":    "o",
		"bucket": "b",
	})
	if err != nil {
		t.Fatalf("NewInfluxOptionalSink: %v", err)
	}
	defer sk.Close()

	ts := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	line, ok := sk.formatLine(model.TelemetryEvent{
		DeviceID:  "dev,1=a b\\c\nd\re",
		ProductID: "p 1,2=3",
		TableName: "meas,1 2\\3\n4\r5",
		Protocol:  "mqtt_std",
		DeviceTS:  ts,
		RecvTS:    ts,
		Fields: map[string]any{
			"f,1=2 3\\4\n5\r6": 42,
		},
	})
	if !ok {
		t.Fatal("expected formatLine ok=true")
	}
	if strings.Contains(line, "\n") || strings.Contains(line, "\r") {
		t.Fatalf("line protocol output must not contain raw newlines: %q", line)
	}
	for _, want := range []string{
		`meas\,1\ 2\\3\n4\r5`,
		`device_id=dev\,1\=a\ b\\c\nd\re`,
		`product_id=p\ 1\,2\=3`,
		`f\,1\=2\ 3\\4\n5\r6=42i`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected escaped fragment %q in line %q", want, line)
		}
	}
}

func TestAMQPSink_IPv6DialURLAndConcurrentPing(t *testing.T) {
	sk, err := NewAMQPSink("amqp-v6", "amqp", map[string]any{
		"host":            "::1",
		"port":            5672,
		"timeout_seconds": 1,
	})
	if err != nil {
		t.Fatalf("NewAMQPSink IPv6 failed: %v", err)
	}
	defer sk.Close()
	if !strings.HasPrefix(sk.dialURL, "amqp://[::1]:5672/") {
		t.Fatalf("expected IPv6 dialURL amqp://[::1]:5672/..., got %q", sk.dialURL)
	}

	// Ping must not acquire s.mu (can proceed while s.mu is held by WriteBatch).
	sk.mu.Lock()
	pingDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		pingDone <- sk.Ping(ctx)
	}()
	select {
	case <-pingDone:
	case <-time.After(time.Second):
		sk.mu.Unlock()
		t.Fatal("AMQPSink.Ping deadlocked behind held s.mu")
	}
	sk.mu.Unlock()
}

func TestS3ObjectSink_LowercaseSigV4Host(t *testing.T) {
	sk, err := NewS3ObjectSink("s3-case", "s3_object", map[string]any{
		"endpoint":   "https://OSS-CN-Hangzhou.Example.COM:9000",
		"region":     "cn-hangzhou",
		"bucket":     "MyBucket",
		"access_key": "ak",
		"secret_key": "sk",
		"path_style": false,
	})
	if err != nil {
		t.Fatalf("NewS3ObjectSink: %v", err)
	}
	req, err := sk.newSignedRequest(context.Background(), http.MethodPut, "k.jsonl", []byte("{}"), "application/x-ndjson")
	if err != nil {
		t.Fatalf("newSignedRequest: %v", err)
	}
	if req.Host != "mybucket.oss-cn-hangzhou.example.com:9000" {
		t.Fatalf("expected lowercased req.Host, got %q", req.Host)
	}
}

func TestRocketMQSink_OpaqueMismatchDeviceHashFailoverAndClosedGuard(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")

	// 1. Opaque mismatch closes socket and returns error.
	badBrokerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen bad broker: %v", err)
	}
	defer badBrokerLn.Close()
	go func() {
		for {
			c, err := badBrokerLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				cmd, _, err := DecodeRocketMQFrame(conn)
				if err != nil {
					return
				}
				resp := rmqCommand{Code: rmqCodeSuccess, Opaque: cmd.Opaque + 999, Flag: 1}
				if frame, fErr := EncodeRocketMQFrame(resp, nil); fErr == nil {
					_, _ = conn.Write(frame)
				}
			}(c)
		}
	}()

	// 2. Good broker records queueIDs for DeviceID hash determinism.
	goodBrokerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen good broker: %v", err)
	}
	defer goodBrokerLn.Close()
	var qMu sync.Mutex
	var queueIDs []string
	go func() {
		for {
			c, err := goodBrokerLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				for {
					cmd, _, err := DecodeRocketMQFrame(conn)
					if err != nil {
						return
					}
					qMu.Lock()
					queueIDs = append(queueIDs, cmd.ExtFields["e"])
					qMu.Unlock()
					resp := rmqCommand{Code: rmqCodeSuccess, Opaque: cmd.Opaque, Flag: 1}
					if frame, fErr := EncodeRocketMQFrame(resp, nil); fErr == nil {
						_, _ = conn.Write(frame)
					}
				}
			}(c)
		}
	}()

	// NameServer returns two master brokers: badBroker and goodBroker -> failover must succeed via goodBroker!
	nsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen namesrv: %v", err)
	}
	defer nsLn.Close()
	go func() {
		for {
			c, err := nsLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				for {
					cmd, _, err := DecodeRocketMQFrame(conn)
					if err != nil {
						return
					}
					routePayload, _ := json.Marshal(map[string]any{
						"queueDatas": []map[string]any{
							{"brokerName": "b-bad", "writeQueueNums": 8},
							{"brokerName": "b-good", "writeQueueNums": 8},
						},
						"brokerDatas": []map[string]any{
							{"brokerName": "b-bad", "brokerAddrs": map[string]string{"0": badBrokerLn.Addr().String()}},
							{"brokerName": "b-good", "brokerAddrs": map[string]string{"0": goodBrokerLn.Addr().String()}},
						},
					})
					resp := rmqCommand{Code: rmqCodeSuccess, Opaque: cmd.Opaque, Flag: 1}
					if frame, fErr := EncodeRocketMQFrame(resp, routePayload); fErr == nil {
						_, _ = conn.Write(frame)
					}
				}
			}(c)
		}
	}()

	sk, err := NewRocketMQSink("rmq-ss10", "rocketmq", map[string]any{
		"mode":            "remoting",
		"namesrv_addr":    nsLn.Addr().String(),
		"topic":           "iot_topic",
		"timeout_seconds": 2,
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink: %v", err)
	}

	// Direct remotingCall to badBroker must reject mismatched Opaque.
	if _, _, err := sk.remotingCall(context.Background(), badBrokerLn.Addr().String(), rmqCommand{
		Code: rmqCodeSendMessageV2, Opaque: 42,
	}, nil); err == nil || !strings.Contains(err.Error(), "opaque mismatch") {
		t.Fatalf("expected opaque mismatch error, got %v", err)
	}

	// Failover across master brokers succeeds and hashes DeviceID to deterministic queueID.
	ev := sampleTestEvents()[0]
	for i := 0; i < 3; i++ {
		if err := sk.WriteBatch(context.Background(), []model.TelemetryEvent{ev}); err != nil {
			t.Fatalf("WriteBatch failover send %d failed: %v", i, err)
		}
	}
	qMu.Lock()
	if len(queueIDs) != 3 || queueIDs[0] != queueIDs[1] || queueIDs[1] != queueIDs[2] {
		qMu.Unlock()
		t.Fatalf("expected deterministic queueID across sends for same DeviceID, got %v", queueIDs)
	}
	qMu.Unlock()

	// Bound s.conns to rmqMaxConns.
	for i := 0; i < rmqMaxConns+10; i++ {
		if _, err := sk.getPooledConnEntry(fmt.Sprintf("10.0.0.%d:10911", i+1)); err != nil {
			t.Fatalf("getPooledConnEntry: %v", err)
		}
	}
	sk.connMu.Lock()
	connMapLen := len(sk.conns)
	sk.connMu.Unlock()
	if connMapLen > rmqMaxConns {
		t.Fatalf("expected s.conns bounded to <=%d, got %d", rmqMaxConns, connMapLen)
	}

	// Close() prevents subsequent remotingCall from dialing.
	if err := sk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, err := sk.remotingCall(context.Background(), goodBrokerLn.Addr().String(), rmqCommand{
		Code: rmqCodeSendMessageV2, Opaque: 99,
	}, nil); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected closed error after Close(), got %v", err)
	}
}

type poolFakeAMQPChannel struct {
	confirmCh chan amqp.Confirmation
	published atomic.Int64
	nackFirst bool
	closed    atomic.Bool
	onPublish func()
}

func (f *poolFakeAMQPChannel) PublishWithContext(ctx context.Context, _, _ string, _, _ bool, _ amqp.Publishing) error {
	if f.onPublish != nil {
		f.onPublish()
	}
	seq := f.published.Add(1)
	ack := !(f.nackFirst && seq == 1)
	select {
	case f.confirmCh <- amqp.Confirmation{DeliveryTag: uint64(seq), Ack: ack}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *poolFakeAMQPChannel) Close() error {
	f.closed.Store(true)
	return nil
}

func (f *poolFakeAMQPChannel) IsClosed() bool {
	return f.closed.Load()
}

func TestAMQPSink_BoundedChannelPoolConcurrentPublish(t *testing.T) {
	sk, err := NewAMQPSink("amqp-pool", "amqp", map[string]any{
		"host":            "127.0.0.1",
		"timeout_seconds": 3,
	})
	if err != nil {
		t.Fatalf("NewAMQPSink failed: %v", err)
	}
	defer sk.Close()

	var dials atomic.Int32
	var active atomic.Int32
	var maxActive atomic.Int32
	var channelsMu sync.Mutex
	var channels []*poolFakeAMQPChannel
	var failNext atomic.Bool

	sk.dialChannelFn = func() (amqpPublishChannel, <-chan amqp.Confirmation, error) {
		dials.Add(1)
		ch := &poolFakeAMQPChannel{
			confirmCh: make(chan amqp.Confirmation, amqpConfirmBufferSize),
			nackFirst: failNext.Swap(false),
			onPublish: func() {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(25 * time.Millisecond)
				active.Add(-1)
			},
		}
		channelsMu.Lock()
		channels = append(channels, ch)
		channelsMu.Unlock()
		return ch, ch.confirmCh, nil
	}

	ev := sampleTestEvents()[:1]
	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- sk.WriteBatch(context.Background(), ev)
		}()
	}
	wg.Wait()
	close(errs)
	for wErr := range errs {
		if wErr != nil {
			t.Fatalf("concurrent AMQP WriteBatch failed: %v", wErr)
		}
	}

	if peak := maxActive.Load(); peak <= 1 || peak > amqpChannelPoolSize {
		t.Fatalf("expected concurrent AMQP publish in (1..%d], got maxActive=%d", amqpChannelPoolSize, peak)
	}
	firstDials := dials.Load()
	if firstDials == 0 || firstDials > amqpChannelPoolSize {
		t.Fatalf("expected channel dials in [1..%d], got %d", amqpChannelPoolSize, firstDials)
	}

	// Sequential reuse must not dial new channels.
	for i := 0; i < 6; i++ {
		if err := sk.WriteBatch(context.Background(), ev); err != nil {
			t.Fatalf("reused WriteBatch %d failed: %v", i, err)
		}
	}
	if got := dials.Load(); got != firstDials {
		t.Fatalf("expected pooled channels reused without extra dials (want %d, got %d)", firstDials, got)
	}

	// Reset pool, inject NACK on first opened channel, verify broken channel is discarded & closed,
	// and subsequent WriteBatch opens a healthy replacement channel cleanly.
	_ = sk.Close()
	failNext.Store(true)
	if err := sk.WriteBatch(context.Background(), ev); err == nil || !strings.Contains(err.Error(), "nack") {
		t.Fatalf("expected broker nack error, got %v", err)
	}
	channelsMu.Lock()
	brokenCh := channels[len(channels)-1]
	channelsMu.Unlock()
	if !brokenCh.closed.Load() {
		t.Fatalf("expected broken channel closed and discarded on error")
	}
	if err := sk.WriteBatch(context.Background(), ev); err != nil {
		t.Fatalf("expected fresh replacement channel after discard, got %v", err)
	}
}

func TestHTTPSinks_KeepAliveResponseBodyDrained(t *testing.T) {
	t.Setenv("IOT_ALLOW_LOOPBACK_SINKS", "true")

	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"accepted","detail":"` + strings.Repeat("x", 512) + `"}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	wh, err := NewWebhookSink("wh-ka", "webhook", map[string]any{
		"url":             srv.URL,
		"timeout_seconds": 3,
	})
	if err != nil {
		t.Fatalf("NewWebhookSink: %v", err)
	}
	defer wh.Close()

	ev := sampleTestEvents()[:1]
	for i := 0; i < 4; i++ {
		if err := wh.WriteBatch(context.Background(), ev); err != nil {
			t.Fatalf("WebhookSink WriteBatch %d: %v", i, err)
		}
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("expected 1 reused HTTP keep-alive connection for WebhookSink, got %d", got)
	}

	newConns.Store(0)
	rmq, err := NewRocketMQSink("rmq-ka", "rocketmq", map[string]any{
		"mode":            "http",
		"endpoint":        srv.URL,
		"topic":           "iot.{table}",
		"timeout_seconds": 3,
	})
	if err != nil {
		t.Fatalf("NewRocketMQSink: %v", err)
	}
	defer rmq.Close()

	for i := 0; i < 4; i++ {
		if err := rmq.WriteBatch(context.Background(), ev); err != nil {
			t.Fatalf("RocketMQSink HTTP WriteBatch %d: %v", i, err)
		}
	}
	if got := newConns.Load(); got != 1 {
		t.Fatalf("expected 1 reused HTTP keep-alive connection for RocketMQSink HTTP mode, got %d", got)
	}
}
