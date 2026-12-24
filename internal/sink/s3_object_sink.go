package sink

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"iot-hub/internal/model"
)

// S3ObjectConfig configures S3ObjectSink (compatible with Huawei OBS, Aliyun OSS, MinIO, AWS S3).
type S3ObjectConfig struct {
	Endpoint       string `json:"endpoint"`
	Region         string `json:"region"`
	Bucket         string `json:"bucket"`
	AccessKey      string `json:"access_key"`
	SecretKey      string `json:"secret_key"`
	Prefix         string `json:"prefix"`
	Format         string `json:"format"` // jsonl | csv
	Gzip           bool   `json:"gzip"`
	PathStyle      *bool  `json:"path_style"`
	TimeoutSeconds int    `json:"timeout_seconds"`
}

// S3ObjectSink writes batched telemetry archives to S3-compatible object storage using zero-dep AWS SigV4.
type S3ObjectSink struct {
	id        string
	sinkType  string
	cfg       S3ObjectConfig
	pathStyle bool
	scheme    string
	host      string
	basePath  string
	client    *http.Client
	nowFunc   func() time.Time
}

// NewS3ObjectSink constructs an S3ObjectSink from raw JSON configuration.
func NewS3ObjectSink(id, sinkType string, rawCfg map[string]any) (*S3ObjectSink, error) {
	cfg, err := decodeConfig[S3ObjectConfig](rawCfg)
	if err != nil {
		return nil, fmt.Errorf("s3_object config decode: %w", err)
	}
	cfg.Endpoint = strings.TrimSpace(cfg.Endpoint)
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("s3_object endpoint is required")
	}
	if !strings.Contains(cfg.Endpoint, "://") {
		cfg.Endpoint = "https://" + cfg.Endpoint
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid s3_object endpoint %q", cfg.Endpoint)
	}
	cfg.Bucket = strings.TrimSpace(cfg.Bucket)
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("s3_object bucket is required")
	}
	if strings.TrimSpace(cfg.AccessKey) == "" || strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, fmt.Errorf("s3_object access_key and secret_key are required")
	}
	if strings.TrimSpace(cfg.Region) == "" {
		cfg.Region = "cn-east-3"
	}
	cfg.Prefix = strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	if cfg.Prefix == "" && rawCfg["prefix"] == nil {
		cfg.Prefix = "iot-hub"
	}
	cfg.Format = strings.ToLower(strings.TrimSpace(cfg.Format))
	if cfg.Format == "" {
		cfg.Format = "jsonl"
	}
	if cfg.Format != "jsonl" && cfg.Format != "csv" {
		return nil, fmt.Errorf("invalid s3_object format %q (want jsonl or csv)", cfg.Format)
	}
	pathStyle := true
	if cfg.PathStyle != nil {
		pathStyle = *cfg.PathStyle
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 15
	}
	if sinkType == "" {
		sinkType = "s3_object"
	}

	return &S3ObjectSink{
		id:        id,
		sinkType:  sinkType,
		cfg:       cfg,
		pathStyle: pathStyle,
		scheme:    strings.ToLower(u.Scheme),
		host:      strings.ToLower(u.Host),
		basePath:  strings.TrimRight(u.Path, "/"),
		client:    NewSafeHTTPClient(time.Duration(cfg.TimeoutSeconds)*time.Second, allowLoopbackFromEnv()),
		nowFunc:   func() time.Time { return time.Now().UTC() },
	}, nil
}

func (s *S3ObjectSink) ID() string   { return s.id }
func (s *S3ObjectSink) Type() string { return s.sinkType }

// Ping sends an AWS SigV4 signed HEAD request to the configured bucket.
func (s *S3ObjectSink) Ping(ctx context.Context) error {
	cctx, cancel := withDefaultTimeout(ctx, 10*time.Second)
	defer cancel()

	req, err := s.newSignedRequest(cctx, http.MethodHead, "", nil, "")
	if err != nil {
		return err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("s3_object ping: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("s3_object ping HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	return nil
}

// Close releases idle HTTP connections.
func (s *S3ObjectSink) Close() error {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	return nil
}

// WriteBatch groups events by TableName, serializes as JSONL or CSV (with optional gzip), and PUTs via SigV4.
func (s *S3ObjectSink) WriteBatch(ctx context.Context, events []model.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	grouped := make(map[string][]model.TelemetryEvent)
	var tableOrder []string
	for _, ev := range events {
		tbl := eventTableName(ev)
		if _, ok := grouped[tbl]; !ok {
			tableOrder = append(tableOrder, tbl)
		}
		grouped[tbl] = append(grouped[tbl], ev)
	}
	sort.Strings(tableOrder)

	now := s.nowFunc().UTC()
	for _, tbl := range tableOrder {
		evs := grouped[tbl]
		rawBody, contentType, err := s.serializeBatch(evs)
		if err != nil {
			return err
		}
		if s.cfg.Gzip {
			var gzBuf bytes.Buffer
			gw := gzip.NewWriter(&gzBuf)
			if _, err := gw.Write(rawBody); err != nil {
				return err
			}
			if err := gw.Close(); err != nil {
				return err
			}
			rawBody = gzBuf.Bytes()
		}

		hashSum := sha256.Sum256(rawBody)
		batchHash8 := hex.EncodeToString(hashSum[:])[:8]
		ext := s.cfg.Format
		if s.cfg.Gzip {
			ext += ".gz"
		}
		key := fmt.Sprintf("%s/%s/%s_%s.%s",
			tbl,
			now.Format("2006/01/02/15"),
			strconv.FormatInt(now.UnixMilli(), 10),
			batchHash8,
			ext,
		)
		if s.cfg.Prefix != "" {
			key = s.cfg.Prefix + "/" + key
		}

		cctx, cancel := withDefaultTimeout(ctx, time.Duration(s.cfg.TimeoutSeconds)*time.Second)
		req, err := s.newSignedRequest(cctx, http.MethodPut, key, rawBody, contentType)
		if err != nil {
			cancel()
			return err
		}
		if s.cfg.Gzip {
			req.Header.Set("Content-Encoding", "gzip")
		}
		resp, err := s.client.Do(req)
		cancel()
		if err != nil {
			return fmt.Errorf("s3_object put %s: %w", key, err)
		}
		bodySnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("s3_object put %s HTTP %d: %s", key, resp.StatusCode, strings.TrimSpace(string(bodySnippet)))
		}
	}
	return nil
}

func (s *S3ObjectSink) serializeBatch(events []model.TelemetryEvent) ([]byte, string, error) {
	if s.cfg.Format == "csv" {
		return serializeCSV(events)
	}
	var buf bytes.Buffer
	for _, ev := range events {
		b, err := json.Marshal(ev)
		if err != nil {
			return nil, "", fmt.Errorf("s3_object marshal jsonl: %w", err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), "application/x-ndjson", nil
}

func serializeCSV(events []model.TelemetryEvent) ([]byte, string, error) {
	fieldSet := make(map[string]bool)
	for _, ev := range events {
		for k := range ev.Fields {
			fieldSet[k] = true
		}
	}
	fieldCols := make([]string, 0, len(fieldSet))
	for k := range fieldSet {
		fieldCols = append(fieldCols, k)
	}
	sort.Strings(fieldCols)

	header := []string{"dedup_key", "device_id", "product_id", "table_name", "protocol", "device_ts", "recv_ts"}
	header = append(header, fieldCols...)
	header = append(header, "raw_hex")

	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.Write(header); err != nil {
		return nil, "", err
	}
	for _, ev := range events {
		row := make([]string, 0, len(header))
		row = append(row,
			ev.DedupKey,
			ev.DeviceID,
			ev.ProductID,
			eventTableName(ev),
			ev.Protocol,
			formatTimeRFC3339(ev.DeviceTS),
			formatTimeRFC3339(ev.RecvTS),
		)
		for _, col := range fieldCols {
			if val, ok := ev.Fields[col]; ok && val != nil {
				row = append(row, csvValueString(val))
			} else {
				row = append(row, "")
			}
		}
		row = append(row, ev.RawHex)
		if err := w.Write(row); err != nil {
			return nil, "", err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), "text/csv; charset=utf-8", nil
}

func formatTimeRFC3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func csvValueString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case bool:
		return strconv.FormatBool(val)
	case int:
		return strconv.Itoa(val)
	case int64:
		return strconv.FormatInt(val, 10)
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64)
	case json.Number:
		return val.String()
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}

func (s *S3ObjectSink) newSignedRequest(ctx context.Context, method, key string, body []byte, contentType string) (*http.Request, error) {
	var targetHost string
	var rawPath string

	key = strings.TrimLeft(key, "/")
	if s.pathStyle {
		targetHost = s.host
		if key == "" {
			rawPath = s.basePath + "/" + s.cfg.Bucket
		} else {
			rawPath = s.basePath + "/" + s.cfg.Bucket + "/" + key
		}
	} else {
		targetHost = s.cfg.Bucket + "." + s.host
		if key == "" {
			rawPath = s.basePath + "/"
		} else {
			rawPath = s.basePath + "/" + key
		}
	}

	targetHost = strings.ToLower(targetHost)
	canonicalURI := encodeS3URI(rawPath)
	reqURL := s.scheme + "://" + targetHost + canonicalURI

	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, reqURL, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Host = targetHost
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	now := s.nowFunc().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := sha256Hex(body)

	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadHash)

	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
		targetHost, payloadHash, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"

	canonicalRequest := strings.Join([]string{
		method,
		canonicalURI,
		"",
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, s.cfg.Region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+s.cfg.SecretKey), dateStamp)
	kRegion := hmacSHA256(kDate, s.cfg.Region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.cfg.AccessKey, scope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
	return req, nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

func encodeS3URI(path string) string {
	if path == "" {
		return "/"
	}
	parts := strings.Split(path, "/")
	for i, p := range parts {
		parts[i] = awsURIEscape(p)
	}
	res := strings.Join(parts, "/")
	if !strings.HasPrefix(res, "/") {
		res = "/" + res
	}
	return res
}

func awsURIEscape(s string) string {
	var sb strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			sb.WriteByte(c)
		} else {
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}
