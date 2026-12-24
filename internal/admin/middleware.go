package admin

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"iot-hub/internal/model"
	"iot-hub/internal/security"
)

const (
	sessionCookieName         = "iot_hub_session"
	sessionTTL                = 24 * time.Hour
	maxAdminJSONBytes   int64 = 1 << 20 // 1MB
	adminAuditQueueSize       = 1024
	maxAuditTargetIDLen       = 128
	maxIPRateLimiterEntries   = 8192
)

// ---------- Auth & Session ----------

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	ip := s.clientIP(r)
	if s.loginLimiter != nil && !s.loginLimiter.Allow(ip) {
		s.audit(r, "", "admin_login", "session", ip, "rate_limited", nil)
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error": "Too many login attempts, please try again later",
			"code":  "rate_limited",
		})
		return
	}

	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if !decodeJSONBody(w, r, &req) {
		return
	}

	username := strings.TrimSpace(req.Username)
	userOK := username != "" && username == s.cfg.AdminUser
	passOK := s.cfg.AdminPassword != "" && security.ConstantTimeEqual(req.Password, s.cfg.AdminPassword)
	tokenOK := s.cfg.AdminAPIToken != "" && security.ConstantTimeEqual(req.Password, s.cfg.AdminAPIToken)

	if !(userOK && (passOK || tokenOK)) {
		s.audit(r, username, "admin_login", "session", username, "denied", nil)
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "Invalid username or password"})
		return
	}

	s.SyncSessionEpoch(r.Context())
	cookieVal := s.signSession(username, time.Now().UTC().Add(sessionTTL))
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    cookieVal,
		Path:     "/",
		HttpOnly: true,
		Secure:   s.isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(sessionTTL.Seconds()),
	})
	s.audit(r, username, "admin_login", "session", username, "ok", nil)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "username": username})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	_, viaCookie, ok := s.authenticateAdmin(r)
	if ok {
		if viaCookie && !isSameOriginRequest(r) {
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error": "CSRF check failed: origin mismatch",
				"code":  "csrf_rejected",
			})
			return
		}
		s.revokeSessionsAndBroadcast(r.Context())
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   s.isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) setSessionEpochAtLeast(target uint64) uint64 {
	for {
		cur := s.sessionEpoch.Load()
		if cur >= target {
			return cur
		}
		if s.sessionEpoch.CompareAndSwap(cur, target) {
			return target
		}
	}
}

// SyncSessionEpoch loads the persisted admin_session_epoch from sys_runtime_meta
// and updates s.sessionEpoch monotonically to max(local, db).
func (s *Server) SyncSessionEpoch(ctx context.Context) {
	if s == nil || s.store == nil || s.store.Pool() == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	dbEpoch, err := s.store.GetAdminSessionEpoch(qctx)
	if err != nil {
		slog.Warn("sync admin_session_epoch failed", "err", err)
		return
	}
	if dbEpoch > 0 {
		s.setSessionEpochAtLeast(dbEpoch)
	}
}

// RevokeSessions syncs the session epoch from PostgreSQL monotonically (or increments
// locally when store is nil or unreachable) without broadcasting to peers
// (safe to invoke from incoming cluster session_revoke listeners).
func (s *Server) RevokeSessions() {
	if s.store != nil && s.store.Pool() != nil {
		qctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		dbEpoch, err := s.store.GetAdminSessionEpoch(qctx)
		cancel()
		if err == nil && dbEpoch > 0 {
			s.setSessionEpochAtLeast(dbEpoch)
			return
		}
		if err != nil {
			slog.Warn("sync admin_session_epoch on revoke failed; incrementing locally", "err", err)
		}
	}
	s.sessionEpoch.Add(1)
}

func (s *Server) revokeSessionsAndBroadcast(ctx context.Context) {
	var next uint64
	if s.store != nil && s.store.Pool() != nil {
		qctx := ctx
		if qctx == nil {
			qctx = context.Background()
		}
		bctx, cancel := context.WithTimeout(qctx, 2*time.Second)
		bumped, err := s.store.BumpAdminSessionEpoch(bctx)
		cancel()
		if err == nil && bumped > 0 {
			next = s.setSessionEpochAtLeast(bumped)
		} else {
			if err != nil {
				slog.Warn("bump admin_session_epoch failed; falling back to local increment", "err", err)
			}
			next = s.sessionEpoch.Add(1)
		}
	} else {
		next = s.sessionEpoch.Add(1)
	}
	s.publishClusterEvent(ctx, clusterEventSessionRevoke, strconv.FormatUint(next, 10))
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		actor, viaCookie, ok := s.authenticateAdmin(r)
		if !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
			return
		}
		if viaCookie && isMutatingMethod(r.Method) && !isSameOriginRequest(r) {
			writeJSON(w, http.StatusForbidden, map[string]any{
				"error": "CSRF check failed: origin mismatch",
				"code":  "csrf_rejected",
			})
			return
		}
		next(w, r.WithContext(withActor(r.Context(), actor)))
	}
}

func (s *Server) authenticateAdmin(r *http.Request) (actor string, viaCookie bool, ok bool) {
	if tok := strings.TrimSpace(s.cfg.AdminAPIToken); tok != "" {
		if k := strings.TrimSpace(r.Header.Get("X-API-Key")); k != "" && security.ConstantTimeEqual(k, tok) {
			return s.cfg.AdminUser, false, true
		}
		if b := extractBearer(r); b != "" && security.ConstantTimeEqual(b, tok) {
			return s.cfg.AdminUser, false, true
		}
	}
	if c, err := r.Cookie(sessionCookieName); err == nil && c.Value != "" {
		if act, valid := s.verifySession(c.Value); valid {
			return act, true, true
		}
	}
	return "", false, false
}

func (s *Server) isAdminAuthorized(r *http.Request) bool {
	_, _, ok := s.authenticateAdmin(r)
	return ok
}

func (s *Server) requireReadonlyGET(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{
				"error": "method not allowed: readonly endpoints only accept GET",
			})
			return
		}
		expected := strings.TrimSpace(s.cfg.ReadonlyAPIToken)
		if expected == "" {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "readonly token not configured"})
			return
		}
		presented := strings.TrimSpace(r.Header.Get("X-Readonly-Token"))
		if presented == "" {
			presented = extractBearer(r)
		}
		if presented == "" || !security.ConstantTimeEqual(presented, expected) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "invalid readonly token"})
			return
		}
		next(w, r)
	}
}

func (s *Server) signSession(actor string, exp time.Time) string {
	epoch := s.sessionEpoch.Load()
	payload := fmt.Sprintf("%s|%d|%d", actor, exp.Unix(), epoch)
	mac := hmac.New(sha256.New, s.sessionKey)
	mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))
	return base64.RawURLEncoding.EncodeToString([]byte(payload + "|" + sig))
}

func (s *Server) verifySession(token string) (string, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return "", false
	}
	parts := strings.Split(string(raw), "|")
	if len(parts) != 4 {
		return "", false
	}
	actor, expStr, epochStr, sig := parts[0], parts[1], parts[2], parts[3]
	if actor == "" || actor != s.cfg.AdminUser {
		return "", false
	}
	expUnix, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || time.Now().UTC().Unix() > expUnix {
		return "", false
	}
	epoch, err := strconv.ParseUint(epochStr, 10, 64)
	if err != nil || epoch != s.sessionEpoch.Load() {
		return "", false
	}
	payload := actor + "|" + expStr + "|" + epochStr
	mac := hmac.New(sha256.New, s.sessionKey)
	mac.Write([]byte(payload))
	expected := hex.EncodeToString(mac.Sum(nil))
	if !security.ConstantTimeEqual(sig, expected) {
		return "", false
	}
	return actor, true
}

// ---------- Audit, Security Headers, CSRF, Rate Limiter & JSON Helpers ----------

func (s *Server) ensureAuditWorker() {
	if s == nil {
		return
	}
	s.auditOnce.Do(func() {
		s.auditCh = make(chan model.AuditLog, adminAuditQueueSize)
		go s.runAuditWorker()
	})
}

func (s *Server) runAuditWorker() {
	for entry := range s.auditCh {
		if s.store == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := s.store.RecordAudit(ctx, entry); err != nil {
			slog.Warn("admin audit record failed",
				"action", entry.Action,
				"target_type", entry.TargetType,
				"target_id", entry.TargetID,
				"result", entry.Result,
				"err", err,
			)
		}
		cancel()
	}
}

func truncateUTF8AuditTargetID(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	if len(s) <= maxLen && utf8.RuneCountInString(s) <= maxLen {
		return s
	}
	const suffix = "..."
	budget := maxLen - len(suffix)
	if budget < 0 {
		budget = 0
	}
	var b strings.Builder
	runes := 0
	for _, r := range s {
		rw := utf8.RuneLen(r)
		if rw < 0 {
			rw = 1
		}
		if b.Len()+rw > budget || runes+1 > budget {
			break
		}
		b.WriteRune(r)
		runes++
	}
	b.WriteString(suffix)
	return b.String()
}

func normalizeAuditTargetAndDetail(targetID string, detail map[string]any) (string, map[string]any) {
	trimmed := strings.TrimSpace(targetID)
	var detailCopy map[string]any
	if len(detail) > 0 {
		detailCopy = make(map[string]any, len(detail)+1)
		for k, v := range detail {
			detailCopy[k] = v
		}
	}
	if trimmed == "" {
		return "all", detailCopy
	}
	if len(trimmed) <= maxAuditTargetIDLen && utf8.RuneCountInString(trimmed) <= maxAuditTargetIDLen {
		return trimmed, detailCopy
	}
	if detailCopy == nil {
		detailCopy = make(map[string]any, 1)
	}
	if _, exists := detailCopy["full_target_id"]; !exists {
		detailCopy["full_target_id"] = trimmed
	}
	return truncateUTF8AuditTargetID(trimmed, maxAuditTargetIDLen), detailCopy
}

func (s *Server) audit(r *http.Request, actor, action, targetType, targetID, result string, detail map[string]any) {
	if s == nil || s.store == nil {
		return
	}
	s.ensureAuditWorker()
	var ip string
	if r != nil {
		ip = s.clientIP(r)
	}
	normTargetID, normDetail := normalizeAuditTargetAndDetail(targetID, detail)
	entry := model.AuditLog{
		Actor:      actor,
		Action:     action,
		TargetType: targetType,
		TargetID:   normTargetID,
		Result:     result,
		RemoteIP:   ip,
		Detail:     normDetail,
	}
	select {
	case s.auditCh <- entry:
	default:
		dropped := s.auditDropped.Add(1)
		now := time.Now()
		s.auditDropMu.Lock()
		shouldLog := s.auditLastDrop.IsZero() || now.Sub(s.auditLastDrop) >= 10*time.Second
		if shouldLog {
			s.auditLastDrop = now
		}
		s.auditDropMu.Unlock()
		if shouldLog {
			slog.Warn("admin audit queue full; dropping audit log", "action", action, "dropped_total", dropped)
		}
	}
}

func decodeJSONInternal(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) bool {
	if r.Body == nil {
		if allowEmpty {
			return true
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAdminJSONBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{
				"error": "request body exceeds 1MB limit",
				"code":  "payload_too_large",
			})
			return false
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return false
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		if allowEmpty {
			return true
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return false
	}
	if err := json.Unmarshal(body, dst); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return false
	}
	return true
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	return decodeJSONInternal(w, r, dst, false)
}

func decodeOptionalJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	return decodeJSONInternal(w, r, dst, true)
}

type ctxKeyActor struct{}

func withActor(ctx context.Context, actor string) context.Context {
	return context.WithValue(ctx, ctxKeyActor{}, actor)
}

func (s *Server) actorFromRequest(r *http.Request) string {
	if r != nil {
		if v, ok := r.Context().Value(ctxKeyActor{}).(string); ok && strings.TrimSpace(v) != "" {
			return v
		}
	}
	if s != nil && s.cfg != nil {
		return s.cfg.AdminUser
	}
	return "admin"
}

func (s *Server) withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "same-origin")
		if strings.HasPrefix(r.URL.Path, "/api/v1/admin/") || r.URL.Path == "/api/v1/admin" || r.URL.Path == "/api/v1/auth/login" {
			w.Header().Set("Cache-Control", "no-store, private")
			w.Header().Set("Pragma", "no-cache")
		}
		// Block path traversal or encoded segments under /js/ before ServeMux canonicalizes
		// /js/../app.js into a 301 redirect.
		if strings.HasPrefix(r.URL.Path, "/js/") && (strings.Contains(r.URL.Path, "..") || strings.Contains(r.URL.RawPath, "%")) {
			http.Error(w, "asset not found", http.StatusNotFound)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) isHTTPSRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	directAddr, ok := parseIPAddr(remoteIP(r.RemoteAddr))
	if !ok || !s.isTrustedProxy(directAddr) {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func isSameOriginRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	reqHost := strings.TrimSpace(r.Host)
	if reqHost == "" {
		return false
	}
	checkSameOriginURL := func(raw string) bool {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return false
		}
		scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
		if scheme != "http" && scheme != "https" {
			return false
		}
		return strings.EqualFold(u.Host, reqHost)
	}
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		if strings.EqualFold(origin, "null") {
			return false
		}
		return checkSameOriginURL(origin)
	}
	if referer := strings.TrimSpace(r.Header.Get("Referer")); referer != "" {
		return checkSameOriginURL(referer)
	}
	return false
}

type ipRateLimiter struct {
	mu         sync.Mutex
	limit      int
	window     time.Duration
	maxEntries int
	buckets    map[string][]time.Time
}

func newIPRateLimiter(limit int, window time.Duration) *ipRateLimiter {
	return &ipRateLimiter{
		limit:      limit,
		window:     window,
		maxEntries: maxIPRateLimiterEntries,
		buckets:    make(map[string][]time.Time),
	}
}

func (l *ipRateLimiter) Allow(ip string) bool {
	if l == nil || l.limit <= 0 {
		return true
	}
	now := time.Now()
	cutoff := now.Add(-l.window)

	l.mu.Lock()
	defer l.mu.Unlock()

	maxCap := l.maxEntries
	if maxCap <= 0 {
		maxCap = maxIPRateLimiterEntries
	}
	_, exists := l.buckets[ip]
	if !exists && len(l.buckets) >= maxCap {
		for k, times := range l.buckets {
			if len(times) == 0 || !times[len(times)-1].After(cutoff) {
				delete(l.buckets, k)
			}
		}
		for len(l.buckets) >= maxCap {
			oldestKey := ""
			var oldestTS time.Time
			for k, times := range l.buckets {
				var ts time.Time
				if len(times) > 0 {
					ts = times[len(times)-1]
				}
				if oldestKey == "" || ts.Before(oldestTS) {
					oldestKey = k
					oldestTS = ts
				}
			}
			if oldestKey == "" {
				break
			}
			delete(l.buckets, oldestKey)
		}
	} else if len(l.buckets) > 1024 {
		for k, times := range l.buckets {
			if len(times) == 0 || times[len(times)-1].Before(cutoff) {
				delete(l.buckets, k)
			}
		}
	}

	hist := l.buckets[ip]
	kept := hist[:0]
	for _, ts := range hist {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= l.limit {
		l.buckets[ip] = kept
		return false
	}
	kept = append(kept, now)
	l.buckets[ip] = kept
	return true
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func extractBearer(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

func parseIntQuery(r *http.Request, key string, fallback int) int {
	v := strings.TrimSpace(r.URL.Query().Get(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func parseTimeParam(raw string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), nil
	}
	if sec, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if sec > 1e12 {
			return time.UnixMilli(sec).UTC(), nil
		}
		return time.Unix(sec, 0).UTC(), nil
	}
	return time.Time{}, fmt.Errorf("unsupported time format %q", raw)
}

func remoteIP(addr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(addr)
}

func parseIPAddr(raw string) (netip.Addr, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return netip.Addr{}, false
	}
	s = strings.TrimPrefix(strings.TrimSuffix(s, "]"), "[")
	if addr, err := netip.ParseAddr(s); err == nil {
		return addr.Unmap().WithZone(""), true
	}
	if host, _, err := net.SplitHostPort(s); err == nil && host != "" {
		host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
		if addr, err := netip.ParseAddr(host); err == nil {
			return addr.Unmap().WithZone(""), true
		}
	}
	return netip.Addr{}, false
}

func parseTrustedProxies(entries []string) []netip.Prefix {
	if len(entries) == 0 {
		return nil
	}
	prefixes := make([]netip.Prefix, 0, len(entries))
	for _, raw := range entries {
		item := strings.TrimSpace(raw)
		if item == "" {
			continue
		}
		if p, err := netip.ParsePrefix(item); err == nil {
			addr := p.Addr()
			if addr.Is4In6() {
				bits := p.Bits() - 96
				if bits >= 0 && bits <= 32 {
					p = netip.PrefixFrom(addr.Unmap(), bits)
				}
			}
			prefixes = append(prefixes, p.Masked())
			continue
		}
		if addr, ok := parseIPAddr(item); ok {
			prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
			continue
		}
		slog.Warn("invalid trusted proxy entry ignored", "entry", item)
	}
	return prefixes
}

func (s *Server) isTrustedProxy(addr netip.Addr) bool {
	if s == nil || !addr.IsValid() || len(s.trustedProxies) == 0 {
		return false
	}
	addr = addr.Unmap()
	for _, p := range s.trustedProxies {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// clientIP extracts the originating client IP, honoring X-Forwarded-For (right-to-left,
// stopping at the first non-trusted valid IP) and X-Real-IP only when the direct peer
// matches a configured trusted proxy prefix.
func (s *Server) clientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	direct := remoteIP(r.RemoteAddr)
	directAddr, ok := parseIPAddr(direct)
	if !ok || !s.isTrustedProxy(directAddr) {
		return direct
	}

	xffValues := r.Header.Values("X-Forwarded-For")
	for i := len(xffValues) - 1; i >= 0; i-- {
		parts := strings.Split(xffValues[i], ",")
		for j := len(parts) - 1; j >= 0; j-- {
			cand := strings.TrimSpace(parts[j])
			if cand == "" {
				continue
			}
			if addr, valid := parseIPAddr(cand); valid && !s.isTrustedProxy(addr) {
				return addr.String()
			}
		}
	}

	if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
		if addr, valid := parseIPAddr(xri); valid {
			return addr.String()
		}
	}
	return direct
}

func mergeTrimmedIDs(slices ...[]string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, list := range slices {
		for _, raw := range list {
			id := strings.TrimSpace(raw)
			if id == "" || seen[id] {
				continue
			}
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}
