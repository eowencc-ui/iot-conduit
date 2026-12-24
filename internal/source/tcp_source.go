package source

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/model"
	"iot-hub/internal/security"
	"iot-hub/internal/store"
)

const maxTCPStreamBytes = 64 * 1024

// TCPSource handles TCP (:9001) and optional TCP+TLS DTU passthrough connections,
// including first-packet scanner probe interception, REG:<id>:<secret>, JSON auth,
// DTU heartbeats, immediate KickDevice socket closure, and explicit backpressure/persist errors.
type TCPSource struct {
	cfg     *config.Config
	auth    *security.DeviceAuthService
	tlsMgr  *security.TLSManager
	store   *store.Store
	cache   *store.Cache
	codecs  *codec.Registry
	ingest  IngestFunc
	metrics SecurityMetrics

	mu         sync.Mutex
	conns      map[string]map[net.Conn]struct{}
	allConns   map[net.Conn]struct{}
	auditQueue boundedAuditQueue
}

// NewTCPSource constructs a TCP/TCP+TLS DTU passthrough source.
func NewTCPSource(
	cfg *config.Config,
	auth *security.DeviceAuthService,
	tlsMgr *security.TLSManager,
	st *store.Store,
	cache *store.Cache,
	codecs *codec.Registry,
	ingest IngestFunc,
	metrics SecurityMetrics,
) *TCPSource {
	return &TCPSource{
		cfg:     cfg,
		auth:    auth,
		tlsMgr:  tlsMgr,
		store:   st,
		cache:   cache,
		codecs:  codecs,
		ingest:   ingest,
		metrics:  metrics,
		conns:    make(map[string]map[net.Conn]struct{}),
		allConns: make(map[net.Conn]struct{}),
	}
}

func (t *TCPSource) Name() string { return "tcp_source" }

// Start opens the configured TCP and optional TCP+TLS listeners until ctx is canceled.
func (t *TCPSource) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	if addr := strings.TrimSpace(t.cfg.TCPAddr); addr != "" {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return err
		}
		slog.Info("tcp source listening", "addr", addr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.acceptLoop(ctx, ln, false, &wg, errCh)
		}()
	}

	if addr := strings.TrimSpace(t.cfg.TCPTLSAddr); addr != "" && t.tlsMgr != nil {
		if tlsCfg := t.tlsMgr.ServerTLSConfig(); tlsCfg != nil {
			ln, err := tls.Listen("tcp", addr, tlsCfg)
			if err != nil {
				return err
			}
			slog.Info("tcp+tls source listening", "addr", addr)
			wg.Add(1)
			go func() {
				defer wg.Done()
				t.acceptLoop(ctx, ln, true, &wg, errCh)
			}()
		}
	}

	select {
	case err := <-errCh:
		t.closeAllConns()
		wg.Wait()
		return err
	case <-ctx.Done():
		t.closeAllConns()
		wg.Wait()
		return nil
	}
}

func (t *TCPSource) acceptLoop(ctx context.Context, ln net.Listener, isTLS bool, wg *sync.WaitGroup, errCh chan<- error) {
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	maxConns := 4096
	if t.cfg != nil && t.cfg.TCPMaxConns > 0 {
		maxConns = t.cfg.TCPMaxConns
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				slog.Warn("tcp accept error", "tls", isTLS, "err", err)
				continue
			}
		}
		if !t.tryTrackRawConn(conn, maxConns) {
			slog.Warn("tcp max connections reached; dropping connection", "max_conns", maxConns, "remote", conn.RemoteAddr().String())
			_ = conn.Close()
			continue
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			t.handleConn(ctx, c)
		}(conn)
	}
}

func (t *TCPSource) tryTrackRawConn(conn net.Conn, maxConns int) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.allConns) >= maxConns {
		return false
	}
	t.allConns[conn] = struct{}{}
	return true
}

func (t *TCPSource) untrackRawConn(conn net.Conn) {
	t.mu.Lock()
	delete(t.allConns, conn)
	t.mu.Unlock()
}

func (t *TCPSource) closeAllConns() {
	t.mu.Lock()
	targets := make([]net.Conn, 0, len(t.allConns))
	for c := range t.allConns {
		targets = append(targets, c)
	}
	t.mu.Unlock()
	for _, c := range targets {
		_ = c.Close()
	}
}

// KickDevice closes all active TCP sockets associated with deviceID immediately.
func (t *TCPSource) KickDevice(deviceID string) int {
	t.mu.Lock()
	set := t.conns[deviceID]
	targets := make([]net.Conn, 0, len(set))
	for c := range set {
		targets = append(targets, c)
	}
	delete(t.conns, deviceID)
	t.mu.Unlock()

	for _, c := range targets {
		_ = c.Close()
	}
	if len(targets) > 0 {
		slog.Info("kicked tcp connections", "device_id", deviceID, "count", len(targets))
	}
	return len(targets)
}

// KickDisallowed closes active TCP sockets whose devices are no longer allowed.
func (t *TCPSource) KickDisallowed(_ context.Context) int {
	if t == nil || t.auth == nil {
		return 0
	}
	t.mu.Lock()
	devIDs := make([]string, 0, len(t.conns))
	for devID := range t.conns {
		devIDs = append(devIDs, devID)
	}
	t.mu.Unlock()

	kicked := 0
	for _, devID := range devIDs {
		if !t.auth.IsAllowed(devID) {
			kicked += t.KickDevice(devID)
		}
	}
	return kicked
}

func (t *TCPSource) trackConn(deviceID string, conn net.Conn) {
	if deviceID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	set, ok := t.conns[deviceID]
	if !ok {
		set = make(map[net.Conn]struct{})
		t.conns[deviceID] = set
	}
	set[conn] = struct{}{}
}

func (t *TCPSource) untrackConn(deviceID string, conn net.Conn) {
	if deviceID == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if set, ok := t.conns[deviceID]; ok {
		delete(set, conn)
		if len(set) == 0 {
			delete(t.conns, deviceID)
		}
	}
}

func (t *TCPSource) handleConn(ctx context.Context, conn net.Conn) {
	var deviceID string
	defer func() {
		t.untrackRawConn(conn)
		t.untrackConn(deviceID, conn)
		_ = conn.Close()
	}()

	authed := !t.cfg.StrictRegistration
	tmp := make([]byte, 16*1024)
	var streamBuf []byte
	firstPacket := true

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		deadline := 30 * time.Second
		if authed {
			deadline = 10 * time.Minute
		}
		_ = conn.SetReadDeadline(time.Now().Add(deadline))
		n, err := conn.Read(tmp)
		if n > 0 {
			chunk := tmp[:n]
			if firstPacket && isScannerProbe(chunk) {
				if t.metrics != nil {
					t.metrics.RecordScannerDropped()
				}
				t.recordAudit("scanner", "tcp_scanner_drop", "tcp", remoteIP(conn.RemoteAddr().String()), "denied", remoteIP(conn.RemoteAddr().String()), nil)
				return
			}
			if len(streamBuf)+n > maxTCPStreamBytes {
				slog.Warn("tcp stream buffer exceeded limit; closing connection", "device_id", deviceID, "limit", maxTCPStreamBytes)
				return
			}
			streamBuf = append(streamBuf, chunk...)
			if firstPacket && isScannerProbe(streamBuf) {
				if t.metrics != nil {
					t.metrics.RecordScannerDropped()
				}
				t.recordAudit("scanner", "tcp_scanner_drop", "tcp", remoteIP(conn.RemoteAddr().String()), "denied", remoteIP(conn.RemoteAddr().String()), nil)
				return
			}
			firstPacket = false

			frames := extractTCPFrames(&streamBuf, err != nil)
			for _, frame := range frames {
				if deviceID == "" && isScannerProbe(frame) {
					if t.metrics != nil {
						t.metrics.RecordScannerDropped()
					}
					return
				}
				prevID := deviceID
				var closeConn bool
				deviceID, authed, closeConn = t.processFrame(ctx, conn, deviceID, authed, frame)
				if deviceID != "" && deviceID != prevID {
					if prevID != "" {
						t.untrackConn(prevID, conn)
					}
					t.trackConn(deviceID, conn)
				}
				if closeConn {
					return
				}
			}
		} else if err != nil && len(streamBuf) > 0 {
			frames := extractTCPFrames(&streamBuf, true)
			for _, frame := range frames {
				if deviceID == "" && isScannerProbe(frame) {
					if t.metrics != nil {
						t.metrics.RecordScannerDropped()
					}
					return
				}
				prevID := deviceID
				var closeConn bool
				deviceID, authed, closeConn = t.processFrame(ctx, conn, deviceID, authed, frame)
				if deviceID != "" && deviceID != prevID {
					if prevID != "" {
						t.untrackConn(prevID, conn)
					}
					t.trackConn(deviceID, conn)
				}
				if closeConn {
					return
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				slog.Debug("tcp connection closed", "device_id", deviceID, "err", err)
			}
			return
		}
	}
}

func (t *TCPSource) processFrame(ctx context.Context, conn net.Conn, deviceID string, authed bool, frame []byte) (string, bool, bool) {
	trimmed := strings.TrimSpace(string(frame))
	if trimmed == "" {
		return deviceID, authed, false
	}

	// 1. Registration packet: REG:<device_id>:<device_secret> or REG:<device_id>
	if strings.HasPrefix(trimmed, "REG:") {
		rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "REG:"))
		id := rest
		secret := ""
		if idx := strings.IndexByte(rest, ':'); idx > 0 {
			id = strings.TrimSpace(rest[:idx])
			secret = strings.TrimSpace(rest[idx+1:])
		}
		if id == "" {
			_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
			if t.metrics != nil {
				t.metrics.RecordAuthDenied()
			}
			return deviceID, false, true
		}
		if _, ok, _ := t.auth.VerifySecret(ctx, id, secret); !ok {
			_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
			if t.metrics != nil {
				t.metrics.RecordAuthDenied()
			}
			t.recordAudit(id, "tcp_auth", "device", id, "denied", remoteIP(conn.RemoteAddr().String()), nil)
			return deviceID, false, true
		}
		_ = writeConnWithDeadline(conn, []byte("REG_OK\n"))
		return id, true, false
	}

	// 2. JSON payload (can also carry device_id + device_secret to authenticate)
	if strings.HasPrefix(trimmed, "{") {
		if raw, err := codec.DecodeJSONMap([]byte(trimmed)); err == nil && raw != nil {
			dev := firstNonEmptyStr(jsonStr(raw["device_id"]), jsonStr(raw["deviceId"]), jsonStr(raw["devId"]), jsonStr(raw["sn"]), deviceID)
			if !authed {
				secret := jsonStr(raw["device_secret"])
				if _, ok, _ := t.auth.VerifySecret(ctx, dev, secret); !ok {
					_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
					if t.metrics != nil {
						t.metrics.RecordAuthDenied()
					}
					return deviceID, false, true
				}
				deviceID = dev
				authed = true
			} else if t.cfg.StrictRegistration {
				if dev == "" || (deviceID != "" && dev != deviceID) || !t.auth.IsAllowed(dev) {
					_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
					if t.metrics != nil {
						t.metrics.RecordAuthDenied()
					}
					return deviceID, false, true
				}
				if deviceID == "" {
					deviceID = dev
				}
			}

			if dev == "" {
				dev = strings.ReplaceAll(conn.RemoteAddr().String(), ":", "_")
			}
			return t.decodeAndIngest(ctx, conn, dev, authed, frame, "tcp", raw)
		}
	}

	// Enforce registration/auth before heartbeats or raw binary frames in strict mode
	if t.cfg.StrictRegistration && !authed {
		_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
		if t.metrics != nil {
			t.metrics.RecordAuthDenied()
		}
		return deviceID, false, true
	}

	// 3. DTU Heartbeat detection
	if isHeartbeat(trimmed) {
		if t.cfg.StrictRegistration && !t.auth.IsAllowed(deviceID) {
			_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
			if t.metrics != nil {
				t.metrics.RecordAuthDenied()
			}
			return deviceID, false, true
		}
		if t.cache != nil && deviceID != "" {
			t.cache.TouchDevice(deviceID, time.Now().UTC())
		}
		_ = writeConnWithDeadline(conn, []byte("OK\n"))
		return deviceID, authed, false
	}

	// 4. First printable ASCII token binds connection deviceID (permissive mode only)
	if !t.cfg.StrictRegistration && deviceID == "" && isPrintableID(trimmed) {
		_ = writeConnWithDeadline(conn, []byte("REG_OK\n"))
		return trimmed, authed, false
	}

	// 5. Binary / JT808 / NMEA / raw_hex frame
	dev := deviceID
	if dev == "" {
		dev = strings.ReplaceAll(conn.RemoteAddr().String(), ":", "_")
	}
	if t.cfg.StrictRegistration && !t.auth.IsAllowed(dev) {
		_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
		if t.metrics != nil {
			t.metrics.RecordAuthDenied()
		}
		return deviceID, false, true
	}
	return t.decodeAndIngest(ctx, conn, dev, authed, frame, "tcp", nil)
}

func (t *TCPSource) decodeAndIngest(ctx context.Context, conn net.Conn, devID string, authed bool, frame []byte, protoHint string, parsedMap map[string]any) (string, bool, bool) {
	var productID, tableName, explicitCodec, devProto string
	if t.cache != nil {
		if dev, ok := t.cache.GetDevice(devID); ok {
			productID = dev.ProductID
			devProto = dev.Protocol
		}
		if prod := t.cache.ResolveProduct(productID, devProto, ""); prod != nil {
			productID = prod.ID
			tableName = prod.TableName
			explicitCodec = prod.DefaultCodec
		}
	}

	events, err := t.codecs.Decode(codec.DecodeContext{
		DeviceID:      devID,
		ProductID:     productID,
		TableName:     tableName,
		ExplicitCodec: explicitCodec,
		ProtocolHint:  firstNonEmptyStr(devProto, protoHint),
		RecvTS:        time.Now().UTC(),
		ParsedMap:     parsedMap,
	}, frame)
	if err != nil {
		_ = writeConnWithDeadline(conn, []byte("ERR_DECODE\n"))
		return devID, authed, false
	}
	for i := range events {
		events[i].DeviceID = devID
	}

	ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if _, err := t.ingest(ingestCtx, events); err != nil {
		if isBackpressureError(err) {
			_ = writeConnWithDeadline(conn, []byte("ERR_BUSY\n"))
		} else {
			_ = writeConnWithDeadline(conn, []byte("ERR_PERSIST\n"))
		}
		return devID, authed, false
	}

	_ = writeConnWithDeadline(conn, []byte("OK\n"))
	return devID, authed, false
}

func extractTCPFrames(bufPtr *[]byte, eof bool) [][]byte {
	var out [][]byte
	for len(*bufPtr) > 0 {
		buf := *bufPtr
		// Strip leading CR/LF delimiters between text frames without touching binary framing.
		if buf[0] == '\r' || buf[0] == '\n' {
			*bufPtr = buf[1:]
			continue
		}

		// 1. JT/T 808 frame (0x7e ... 0x7e): preserve internal 0x0a bytes intact.
		if buf[0] == 0x7e {
			end := bytes.IndexByte(buf[1:], 0x7e)
			if end >= 0 {
				frameLen := end + 2
				frame := make([]byte, frameLen)
				copy(frame, buf[:frameLen])
				out = append(out, frame)
				*bufPtr = buf[frameLen:]
				continue
			}
			if !eof {
				break
			}
			frame := make([]byte, len(buf))
			copy(frame, buf)
			out = append(out, frame)
			*bufPtr = nil
			break
		}

		// 2. Opaque binary frame (non-text control bytes and not REG:/JSON): never split on 0x0a.
		if !bytes.HasPrefix(buf, []byte("REG:")) && buf[0] != '{' && hasBinaryControlBytes(buf) {
			frame := make([]byte, len(buf))
			copy(frame, buf)
			out = append(out, frame)
			*bufPtr = nil
			break
		}

		// 3. Newline-delimited text / REG: / JSON lines.
		if nl := bytes.IndexByte(buf, '\n'); nl >= 0 {
			line := bytes.TrimRight(buf[:nl], "\r")
			if len(line) > 0 {
				frame := make([]byte, len(line))
				copy(frame, line)
				out = append(out, frame)
			}
			*bufPtr = buf[nl+1:]
			continue
		}

		// 4. Complete single JSON object sent without trailing newline.
		if buf[0] == '{' && json.Valid(buf) {
			frame := make([]byte, len(buf))
			copy(frame, buf)
			out = append(out, frame)
			*bufPtr = nil
			break
		}

		// 5. Heartbeat token sent without trailing newline.
		if isHeartbeat(strings.TrimSpace(string(buf))) {
			frame := make([]byte, len(buf))
			copy(frame, buf)
			out = append(out, frame)
			*bufPtr = nil
			break
		}

		if eof {
			trimmed := bytes.TrimRight(buf, "\r")
			if len(trimmed) > 0 {
				frame := make([]byte, len(trimmed))
				copy(frame, trimmed)
				out = append(out, frame)
			}
			*bufPtr = nil
			break
		}
		break
	}
	if len(*bufPtr) == 0 {
		*bufPtr = nil
	}
	return out
}

func hasBinaryControlBytes(b []byte) bool {
	for _, c := range b {
		if c == '\t' || c == '\n' || c == '\r' {
			continue
		}
		if c < 0x20 || c >= 0x7f {
			return true
		}
	}
	return false
}

func isScannerProbe(frame []byte) bool {
	if len(frame) >= 3 && frame[0] == 0x16 && frame[1] == 0x03 && frame[2] <= 0x04 {
		return true
	}
	upper := strings.ToUpper(strings.TrimLeft(string(frame), " \t\r\n"))
	for _, prefix := range []string{
		"GET ", "POST ", "HEAD ", "PUT ", "DELETE ", "OPTIONS ", "CONNECT ", "PATCH ", "TRACE ", "PRI * HTTP", "SSH-",
	} {
		if strings.HasPrefix(upper, prefix) {
			return true
		}
	}
	return false
}

func isHeartbeat(line string) bool {
	upper := strings.ToUpper(line)
	return line == "www.usr.cn" || upper == "PING" || upper == "HB" || upper == "HEARTBEAT"
}

func isPrintableID(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= 0x20 || c >= 0x7f {
			return false
		}
	}
	return true
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func (t *TCPSource) recordAudit(actor, action, targetType, targetID, result, ip string, detail map[string]any) {
	if t == nil || t.store == nil {
		return
	}
	t.auditQueue.enqueue(t.store, model.AuditLog{
		Actor:      actor,
		Action:     action,
		TargetType: targetType,
		TargetID:   targetID,
		Result:     result,
		RemoteIP:   ip,
		Detail:     detail,
	})
}
