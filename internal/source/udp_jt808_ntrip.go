package source

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/security"
	"iot-hub/internal/store"
)

const (
	maxJT808FrameBytes = 64 * 1024
	maxNTRIPLineBytes  = 8 * 1024
	udpWorkerCount     = 16
	udpQueueSize       = 1024
)

var errLineTooLong = errors.New("line exceeds maximum length")

type udpDatagramTask struct {
	remoteAddr net.Addr
	frame      []byte
}

// UDPJT808NTRIPSource handles UDP (:9002), optional JT/T 808 TCP (:6207),
// and optional NTRIP RTK TCP (:2101) ingestion.
type UDPJT808NTRIPSource struct {
	cfg     *config.Config
	auth    *security.DeviceAuthService
	store   *store.Store
	cache   *store.Cache
	codecs  *codec.Registry
	ingest  IngestFunc
	metrics SecurityMetrics

	seqCounter atomic.Uint32
	udpDropped atomic.Uint64

	mu       sync.Mutex
	conns    map[string]map[net.Conn]struct{}
	allConns map[net.Conn]struct{}
}

// NewUDPJT808NTRIPSource constructs the UDP / JT808 / NTRIP southbound source.
func NewUDPJT808NTRIPSource(
	cfg *config.Config,
	auth *security.DeviceAuthService,
	st *store.Store,
	cache *store.Cache,
	codecs *codec.Registry,
	ingest IngestFunc,
	metrics SecurityMetrics,
) *UDPJT808NTRIPSource {
	return &UDPJT808NTRIPSource{
		cfg:     cfg,
		auth:    auth,
		store:   st,
		cache:   cache,
		codecs:  codecs,
		ingest:  ingest,
		metrics:  metrics,
		conns:    make(map[string]map[net.Conn]struct{}),
		allConns: make(map[net.Conn]struct{}),
	}
}

func (u *UDPJT808NTRIPSource) Name() string { return "udp_jt808_ntrip" }

// UDPDropped returns the number of UDP datagrams dropped due to bounded worker queue saturation.
func (u *UDPJT808NTRIPSource) UDPDropped() uint64 { return u.udpDropped.Load() }

// KickDevice disconnects active JT808/NTRIP TCP connections belonging to deviceID.
func (u *UDPJT808NTRIPSource) KickDevice(deviceID string) int {
	u.mu.Lock()
	set := u.conns[deviceID]
	targets := make([]net.Conn, 0, len(set))
	for c := range set {
		targets = append(targets, c)
	}
	delete(u.conns, deviceID)
	u.mu.Unlock()

	for _, c := range targets {
		_ = c.Close()
	}
	return len(targets)
}

// KickDisallowed disconnects active JT808/NTRIP TCP sockets whose devices are no longer allowed.
func (u *UDPJT808NTRIPSource) KickDisallowed(_ context.Context) int {
	if u == nil || u.auth == nil {
		return 0
	}
	u.mu.Lock()
	devIDs := make([]string, 0, len(u.conns))
	for devID := range u.conns {
		devIDs = append(devIDs, devID)
	}
	u.mu.Unlock()

	kicked := 0
	for _, devID := range devIDs {
		if !u.auth.IsAllowed(devID) {
			kicked += u.KickDevice(devID)
		}
	}
	return kicked
}

func (u *UDPJT808NTRIPSource) trackConn(deviceID string, c net.Conn) {
	if deviceID == "" {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	set, ok := u.conns[deviceID]
	if !ok {
		set = make(map[net.Conn]struct{})
		u.conns[deviceID] = set
	}
	set[c] = struct{}{}
}

func (u *UDPJT808NTRIPSource) untrackConn(deviceID string, c net.Conn) {
	if deviceID == "" {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if set, ok := u.conns[deviceID]; ok {
		delete(set, c)
		if len(set) == 0 {
			delete(u.conns, deviceID)
		}
	}
}

func (u *UDPJT808NTRIPSource) tryTrackRawConn(c net.Conn, maxConns int) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.allConns) >= maxConns {
		return false
	}
	u.allConns[c] = struct{}{}
	return true
}

func (u *UDPJT808NTRIPSource) untrackRawConn(c net.Conn) {
	u.mu.Lock()
	delete(u.allConns, c)
	u.mu.Unlock()
}

func (u *UDPJT808NTRIPSource) closeAllRawConns() {
	u.mu.Lock()
	targets := make([]net.Conn, 0, len(u.allConns))
	for c := range u.allConns {
		targets = append(targets, c)
	}
	u.mu.Unlock()
	for _, c := range targets {
		_ = c.Close()
	}
}

// Start runs the UDP listener and, when enabled, JT808 and NTRIP TCP listeners.
func (u *UDPJT808NTRIPSource) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 3)

	if addr := strings.TrimSpace(u.cfg.UDPAddr); addr != "" {
		pc, err := net.ListenPacket("udp", addr)
		if err != nil {
			return err
		}
		slog.Info("udp source listening", "addr", addr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.serveUDP(ctx, pc)
		}()
	}

	if u.cfg.JT808Enabled && strings.TrimSpace(u.cfg.JT808Addr) != "" {
		ln, err := net.Listen("tcp", strings.TrimSpace(u.cfg.JT808Addr))
		if err != nil {
			return err
		}
		slog.Info("jt808 tcp source listening", "addr", u.cfg.JT808Addr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.serveTCP(ctx, ln, &wg, u.handleJT808Conn)
		}()
	}

	if u.cfg.NTRIPEnabled && strings.TrimSpace(u.cfg.NTRIPAddr) != "" {
		ln, err := net.Listen("tcp", strings.TrimSpace(u.cfg.NTRIPAddr))
		if err != nil {
			return err
		}
		slog.Info("ntrip tcp source listening", "addr", u.cfg.NTRIPAddr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.serveTCP(ctx, ln, &wg, u.handleNTRIPConn)
		}()
	}

	select {
	case err := <-errCh:
		u.closeAllRawConns()
		wg.Wait()
		return err
	case <-ctx.Done():
		u.closeAllRawConns()
		wg.Wait()
		return nil
	}
}

func (u *UDPJT808NTRIPSource) serveUDP(ctx context.Context, pc net.PacketConn) {
	go func() {
		<-ctx.Done()
		_ = pc.Close()
	}()

	tasks := make(chan udpDatagramTask, udpQueueSize)
	var workerWG sync.WaitGroup
	for i := 0; i < udpWorkerCount; i++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for task := range tasks {
				u.handleUDPDatagram(ctx, pc, task.remoteAddr, task.frame)
			}
		}()
	}
	defer func() {
		close(tasks)
		workerWG.Wait()
	}()

	buf := make([]byte, 16*1024)
	for {
		n, remoteAddr, err := pc.ReadFrom(buf)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				slog.Warn("udp read error", "err", err)
				continue
			}
		}
		if n == 0 {
			continue
		}
		frame := make([]byte, n)
		copy(frame, buf[:n])
		select {
		case tasks <- udpDatagramTask{remoteAddr: remoteAddr, frame: frame}:
		default:
			u.udpDropped.Add(1)
		}
	}
}

func (u *UDPJT808NTRIPSource) handleUDPDatagram(ctx context.Context, pc net.PacketConn, remoteAddr net.Addr, frame []byte) {
	trimmed := strings.TrimSpace(string(frame))
	if trimmed == "" {
		return
	}

	if isHeartbeat(trimmed) {
		if !u.cfg.StrictRegistration {
			_ = writePacketWithDeadline(pc, []byte("OK\n"), remoteAddr)
		}
		return
	}

	defaultDev := strings.ReplaceAll(remoteAddr.String(), ":", "_")
	regAuthed := false
	providedSecret := ""

	if strings.HasPrefix(trimmed, "REG:") {
		rest := strings.TrimPrefix(trimmed, "REG:")
		if idx := strings.IndexByte(rest, '|'); idx > 0 {
			header := strings.TrimSpace(rest[:idx])
			if cidx := strings.IndexByte(header, ':'); cidx > 0 {
				defaultDev = strings.TrimSpace(header[:cidx])
				providedSecret = strings.TrimSpace(header[cidx+1:])
			} else if header != "" {
				defaultDev = header
			}
			trimmed = strings.TrimSpace(rest[idx+1:])
			frame = []byte(trimmed)
			regAuthed = true
		}
	}

	if isHeartbeat(trimmed) {
		if u.cfg.StrictRegistration {
			if !regAuthed {
				return
			}
			if _, ok, _ := u.auth.VerifySecret(ctx, defaultDev, providedSecret); !ok {
				if u.metrics != nil {
					u.metrics.RecordAuthDenied()
				}
				return
			}
		}
		if u.cache != nil {
			u.cache.TouchDevice(defaultDev, time.Now().UTC())
		}
		_ = writePacketWithDeadline(pc, []byte("OK\n"), remoteAddr)
		return
	}

	devID := defaultDev
	var parsedMap map[string]any
	if strings.HasPrefix(trimmed, "{") {
		raw, err := codec.DecodeJSONMap([]byte(trimmed))
		if err != nil || raw == nil {
			if u.cfg.StrictRegistration && u.metrics != nil {
				u.metrics.RecordAuthDenied()
			}
			return
		}
		parsedMap = raw
		if candidate := firstNonEmptyStr(jsonStr(raw["device_id"]), jsonStr(raw["deviceId"]), jsonStr(raw["devId"]), jsonStr(raw["sn"])); candidate != "" {
			devID = candidate
		}
		secret := providedSecret
		if s := jsonStr(raw["device_secret"]); s != "" {
			secret = s
		}
		if u.cfg.StrictRegistration {
			if _, ok, _ := u.auth.VerifySecret(ctx, devID, secret); !ok {
				if u.metrics != nil {
					u.metrics.RecordAuthDenied()
				}
				return
			}
		}
	} else if u.cfg.StrictRegistration {
		if !regAuthed {
			if u.metrics != nil {
				u.metrics.RecordAuthDenied()
			}
			return
		}
		if _, ok, _ := u.auth.VerifySecret(ctx, devID, providedSecret); !ok {
			if u.metrics != nil {
				u.metrics.RecordAuthDenied()
			}
			return
		}
	}

	var productID, tableName, explicitCodec string
	if u.cache != nil {
		var devProto string
		if dev, ok := u.cache.GetDevice(devID); ok {
			productID = dev.ProductID
			devProto = dev.Protocol
		}
		if prod := u.cache.ResolveProduct(productID, devProto, ""); prod != nil {
			productID = prod.ID
			tableName = prod.TableName
			explicitCodec = prod.DefaultCodec
		}
	}

	events, err := u.codecs.Decode(codec.DecodeContext{
		DeviceID:      devID,
		ProductID:     productID,
		TableName:     tableName,
		ExplicitCodec: explicitCodec,
		ProtocolHint:  "udp",
		RecvTS:        time.Now().UTC(),
		ParsedMap:     parsedMap,
	}, frame)
	if err != nil {
		return
	}
	for i := range events {
		events[i].DeviceID = devID
	}

	ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if _, err := u.ingest(ingestCtx, events); err != nil {
		if regAuthed {
			if isBackpressureError(err) {
				_ = writePacketWithDeadline(pc, []byte("ERR_BUSY\n"), remoteAddr)
			} else {
				_ = writePacketWithDeadline(pc, []byte("ERR_PERSIST\n"), remoteAddr)
			}
		}
		return
	}

	if regAuthed {
		_ = writePacketWithDeadline(pc, []byte("OK\n"), remoteAddr)
	}
}

func (u *UDPJT808NTRIPSource) serveTCP(ctx context.Context, ln net.Listener, wg *sync.WaitGroup, handler func(context.Context, net.Conn)) {
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	maxConns := 4096
	if u.cfg != nil && u.cfg.TCPMaxConns > 0 {
		maxConns = u.cfg.TCPMaxConns
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				continue
			}
		}
		if !u.tryTrackRawConn(conn, maxConns) {
			remote := ""
			if addr := conn.RemoteAddr(); addr != nil {
				remote = addr.String()
			}
			slog.Warn("jt808/ntrip tcp max connections reached; dropping connection", "max_conns", maxConns, "remote", remote)
			_ = conn.Close()
			continue
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer u.untrackRawConn(c)
			handler(ctx, c)
		}(conn)
	}
}

func (u *UDPJT808NTRIPSource) handleJT808Conn(ctx context.Context, conn net.Conn) {
	var boundDev string
	defer func() {
		u.untrackConn(boundDev, conn)
		_ = conn.Close()
	}()

	authed := !u.cfg.StrictRegistration
	var buf []byte
	tmp := make([]byte, 8192)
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
			if firstPacket && isScannerProbe(tmp[:n]) {
				if u.metrics != nil {
					u.metrics.RecordScannerDropped()
				}
				return
			}
			firstPacket = false
			if len(buf)+n > maxJT808FrameBytes {
				slog.Warn("jt808 frame buffer exceeded limit; closing connection", "device_id", boundDev, "limit", maxJT808FrameBytes)
				return
			}
			buf = append(buf, tmp[:n]...)

			for {
				var frame []byte
				var parsed *codec.JT808Frame
				var ok bool
				frame, buf, parsed, ok = extractNextJT808Frame(buf)
				if !ok {
					break
				}
				devID := parsed.Phone
				if u.cache != nil && devID != "" {
					if _, ok := u.cache.GetDevice(devID); !ok {
						if trimmedPhone := strings.TrimLeft(devID, "0"); trimmedPhone != "" {
							if _, ok2 := u.cache.GetDevice(trimmedPhone); ok2 {
								devID = trimmedPhone
							}
						}
					}
				}

				respSeq := uint16(u.seqCounter.Add(1))
				if parsed.MsgID == 0x0102 {
					if u.cfg.StrictRegistration {
						if _, ok, _ := u.auth.VerifySecret(ctx, devID, string(parsed.Body)); !ok {
							if u.metrics != nil {
								u.metrics.RecordAuthDenied()
							}
							_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 1))
							return
						}
					}
					authed = true
					if boundDev != "" && boundDev != devID {
						u.untrackConn(boundDev, conn)
					}
					boundDev = devID
					u.trackConn(boundDev, conn)
					if u.cache != nil && devID != "" {
						u.cache.TouchDevice(devID, time.Now().UTC())
					}
					_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 0))
					continue
				}

				if u.cfg.StrictRegistration {
					if parsed.MsgID == 0x0100 {
						if !u.auth.IsAllowed(devID) || (boundDev != "" && devID != boundDev) {
							if u.metrics != nil {
								u.metrics.RecordAuthDenied()
							}
							_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 1))
							return
						}
					} else if !authed || boundDev == "" || devID != boundDev || !u.auth.IsAllowed(devID) {
						if u.metrics != nil {
							u.metrics.RecordAuthDenied()
						}
						_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 1))
						return
					}
				} else if boundDev == "" && devID != "" {
					boundDev = devID
					u.trackConn(boundDev, conn)
				}

				if parsed.MsgID == 0x0100 {
					// In StrictRegistration mode, defer TouchDevice/activation until 0x0102 secret auth succeeds.
					if !u.cfg.StrictRegistration && u.cache != nil && devID != "" {
						u.cache.TouchDevice(devID, time.Now().UTC())
					}
					_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 0))
					continue
				}
				if parsed.MsgID == 0x0002 {
					if u.cache != nil {
						u.cache.TouchDevice(devID, time.Now().UTC())
					}
					_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 0))
					continue
				}

				var productID, tableName string
				if u.cache != nil {
					var devProto string
					if dev, ok := u.cache.GetDevice(devID); ok {
						productID = dev.ProductID
						devProto = dev.Protocol
					} else {
						devProto = "jt808"
					}
					if prod := u.cache.ResolveProduct(productID, devProto, "vehicle_gps"); prod != nil {
						productID = prod.ID
						tableName = prod.TableName
					}
				}
				if tableName == "" {
					tableName = "vehicle_gps"
				}

				events, decErr := u.codecs.Decode(codec.DecodeContext{
					DeviceID:      devID,
					ProductID:     productID,
					TableName:     tableName,
					ExplicitCodec: "binary_jt808_ntrip",
					ProtocolHint:  "jt808",
					RecvTS:        time.Now().UTC(),
				}, frame)
				if decErr != nil {
					_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 2))
					continue
				}
				for i := range events {
					events[i].DeviceID = devID
				}

				ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
				_, ingErr := u.ingest(ingestCtx, events)
				cancel()
				if ingErr != nil {
					_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 1))
					continue
				}
				_ = writeConnWithDeadline(conn, codec.BuildJT808Ack(parsed.PhoneBCD, respSeq, parsed.Seq, parsed.MsgID, 0))
			}
		}
		if err != nil {
			if err != io.EOF {
				slog.Debug("jt808 tcp closed", "device_id", boundDev, "err", err)
			}
			return
		}
	}
}

func extractNextJT808Frame(buf []byte) ([]byte, []byte, *codec.JT808Frame, bool) {
	for len(buf) > 0 {
		start := bytes.IndexByte(buf, 0x7e)
		if start < 0 {
			return nil, nil, nil, false
		}
		if start > 0 {
			buf = buf[start:]
		}
		end := bytes.IndexByte(buf[1:], 0x7e)
		if end < 0 {
			return nil, buf, nil, false
		}
		frameLen := end + 2
		if frameLen < 15 {
			buf = buf[frameLen-1:]
			continue
		}
		frame := make([]byte, frameLen)
		copy(frame, buf[:frameLen])
		parsed, err := codec.ParseJT808Frame(frame)
		if err != nil {
			buf = buf[frameLen-1:]
			continue
		}
		rem := buf[frameLen:]
		if len(rem) == 0 {
			rem = nil
		}
		return frame, rem, parsed, true
	}
	return nil, nil, nil, false
}

func readBoundedLine(r *bufio.Reader, maxBytes int) (string, error) {
	frag, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) || len(frag) > maxBytes {
		return "", errLineTooLong
	}
	return string(frag), err
}

func (u *UDPJT808NTRIPSource) handleNTRIPConn(ctx context.Context, conn net.Conn) {
	var deviceID string
	defer func() {
		u.untrackConn(deviceID, conn)
		_ = conn.Close()
	}()

	reader := bufio.NewReaderSize(conn, maxNTRIPLineBytes)
	authed := !u.cfg.StrictRegistration
	inHeaders := false
	authDeniedRecorded := false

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
		line, err := readBoundedLine(reader, maxNTRIPLineBytes)
		if errors.Is(err, errLineTooLong) {
			slog.Warn("ntrip line exceeded limit; closing connection", "device_id", deviceID, "limit", maxNTRIPLineBytes)
			return
		}
		trimmed := strings.TrimSpace(line)

		if trimmed != "" {
			// NTRIP caster handshake line: GET /MOUNTPOINT HTTP/1.x or SOURCE ...
			if strings.HasPrefix(trimmed, "GET /") || strings.HasPrefix(trimmed, "SOURCE ") {
				inHeaders = true
				continue
			}
			if inHeaders {
				if strings.HasPrefix(strings.ToLower(trimmed), "authorization: basic ") {
					b64 := strings.TrimSpace(trimmed[len("authorization: basic "):])
					basicOK := false
					if rawCreds, decErr := base64.StdEncoding.DecodeString(b64); decErr == nil {
						parts := strings.SplitN(string(rawCreds), ":", 2)
						if len(parts) == 2 {
							if _, ok, _ := u.auth.VerifySecret(ctx, parts[0], parts[1]); ok {
								newID := strings.TrimSpace(parts[0])
								if deviceID != "" && deviceID != newID {
									u.untrackConn(deviceID, conn)
								}
								deviceID = newID
								authed = true
								authDeniedRecorded = false
								u.trackConn(deviceID, conn)
								basicOK = true
							}
						}
					}
					if !basicOK && u.metrics != nil {
						u.metrics.RecordAuthDenied()
						authDeniedRecorded = true
					}
				}
				continue
			}

			if strings.HasPrefix(trimmed, "REG:") {
				rest := strings.TrimPrefix(trimmed, "REG:")
				if idx := strings.IndexByte(rest, ':'); idx > 0 {
					id := strings.TrimSpace(rest[:idx])
					sec := strings.TrimSpace(rest[idx+1:])
					if _, ok, _ := u.auth.VerifySecret(ctx, id, sec); !ok {
						if u.metrics != nil {
							u.metrics.RecordAuthDenied()
						}
						_ = writeConnWithDeadline(conn, []byte("ERR_AUTH\n"))
						return
					}
					if deviceID != "" && deviceID != id {
						u.untrackConn(deviceID, conn)
					}
					deviceID = id
					authed = true
					u.trackConn(deviceID, conn)
					_ = writeConnWithDeadline(conn, []byte("REG_OK\n"))
					continue
				}
			}

			if strings.HasPrefix(trimmed, "$") {
				dev := deviceID
				if dev == "" {
					dev = strings.ReplaceAll(conn.RemoteAddr().String(), ":", "_")
				}
				if u.cfg.StrictRegistration && (!authed || u.auth == nil || !u.auth.IsAllowed(dev)) {
					if u.metrics != nil {
						u.metrics.RecordAuthDenied()
					}
					return
				}
				var productID, tableName string
				if u.cache != nil {
					var devProto string
					if devRec, ok := u.cache.GetDevice(dev); ok {
						productID = devRec.ProductID
						devProto = devRec.Protocol
					} else {
						devProto = "ntrip"
					}
					if prod := u.cache.ResolveProduct(productID, devProto, "vehicle_gps"); prod != nil {
						productID = prod.ID
						tableName = prod.TableName
					}
				}
				if tableName == "" {
					tableName = "vehicle_gps"
				}
				events, decErr := u.codecs.Decode(codec.DecodeContext{
					DeviceID:      dev,
					ProductID:     productID,
					TableName:     tableName,
					ExplicitCodec: "binary_jt808_ntrip",
					ProtocolHint:  "ntrip",
					RecvTS:        time.Now().UTC(),
				}, []byte(trimmed))
				if decErr == nil {
					for i := range events {
						events[i].DeviceID = dev
					}
					ingestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
					_, _ = u.ingest(ingestCtx, events)
					cancel()
				}
			}
		} else if inHeaders {
			inHeaders = false
			if u.cfg.StrictRegistration && !authed {
				if !authDeniedRecorded && u.metrics != nil {
					u.metrics.RecordAuthDenied()
				}
				_ = writeConnWithDeadline(conn, []byte("HTTP/1.0 401 Unauthorized\r\n\r\n"))
				return
			}
			_ = writeConnWithDeadline(conn, []byte("ICY 200 OK\r\n\r\n"))
		}

		if err != nil {
			return
		}
	}
}
