package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"iot-hub/internal/model"

	"github.com/jackc/pgx/v5"
)

// ProductRoutingSummary summarizes a product's effective storage & external forwarding posture.
type ProductRoutingSummary struct {
	StorageMode             string          `json:"storage_mode"` // "local_pg_only" | "external_only" | "local_pg_and_external" | "shadow_only"
	ExternalRouteCount      int             `json:"external_route_count"`
	HasFullExternalCoverage bool            `json:"has_full_external_coverage"`
	HasScopedOnlyRoutes     bool            `json:"has_scoped_only_routes"`
	ExternalSinks           []model.SinkRef `json:"external_sinks"`
}

// StorageOverviewSummary aggregates cluster-wide product storage and legacy sink metrics for Overview.
type StorageOverviewSummary struct {
	LocalPGWideEnabled        bool           `json:"local_pg_wide_enabled"`
	LocalPGProductsCount      int            `json:"local_pg_products_count"`
	LocalPGTablesCount        int            `json:"local_pg_tables_count"`
	ActiveExternalRoutesCount int            `json:"active_external_routes_count"`
	LegacyLocalPGSinksCount   int            `json:"legacy_local_pg_sinks_count"`
	LegacyLocalPGActiveRoutes int            `json:"legacy_local_pg_active_routes_count"`
	StorageDistribution       map[string]int `json:"storage_distribution"`
}

// Cache keeps a thread-safe in-memory snapshot of products, devices, sinks, and routes
// so hot-path auth, decoding, and routing do not hit PostgreSQL per message.
//
// Strict lock ordering hierarchy (NEVER invert; acquiring a lower-ranked lock while
// holding a higher-ranked one is forbidden):
//  1. reloadMu (coalesces concurrent full Reload scans)
//  2. mu (products, devices, secondary auth indexes, sinks, routes)
//  3. presenceShards[0..63].mu (sharded live online/last_seen/activated presence)
//  4. shadowShards[0..63].mu (sharded shadow, per-device trace ring, unrouted set)
//  5. touchMu / shadowMu / globalTraceMu (leaf locks; never acquire other locks inside)
//
// Hot-path TouchDevice takes only mu.RLock() (released immediately) followed by
// presenceShards[idx].mu.Lock() and touchMu.Lock(), avoiding global mu.Lock() contention.
type Cache struct {
	mu                        sync.RWMutex
	store                     *Store
	offlineTimeout            time.Duration
	forceLocalPG              bool
	products                  map[string]model.Product
	productsByTable           map[string]model.Product
	devices                   map[string]model.Device
	devicesBySecretHash       map[string]map[string]bool
	devicesByProductKeyPrefix map[string]string
	devSecretHashes           map[string][]string
	devPKPrefixes             map[string][]string
	sinks                     map[string]model.Sink
	routes                    []model.Route
	mutationGen               uint64
	deviceMutGen              map[string]uint64
	productMutGen             map[string]uint64

	presenceShards [presenceShardCount]presenceShard

	touchMu sync.Mutex
	touches map[string]time.Time

	shadowShards      [shadowShardCount]shadowShard
	maxShadowPerShard int

	shadowMu        sync.RWMutex
	dirtyShadows    map[string]DeviceShadowUpdate
	inFlightShadows map[string]DeviceShadowUpdate

	globalTraceMu   sync.RWMutex
	globalTraceRing *traceRing

	reloadMu           sync.Mutex
	reloadInFlight     *reloadCall
	reloadNext         *reloadCall
	reloadFn           func(ctx context.Context) error
	listProductsFn     func(ctx context.Context) ([]model.Product, error)
	loadSnapshotFn     func(ctx context.Context) ([]model.Product, []model.Device, []model.Sink, []model.Route, error)
	getDeviceFn        func(ctx context.Context, id string) (*model.Device, error)
	getProductFn       func(ctx context.Context, id string) (*model.Product, error)
	flushTouchesFn     func(ctx context.Context, touches []DeviceTouch) error
	markStaleOfflineFn func(ctx context.Context, cutoff time.Time) error
	flushShadowsFn     func(ctx context.Context, updates []DeviceShadowUpdate) error
}

const (
	presenceShardCount     = 64
	shadowShardCount       = 64
	maxCachedShadowDevices = 50000
	maxDeviceTraces        = 20
	maxGlobalTraces        = 100
)

type reloadCall struct {
	done    chan struct{}
	started bool
	err     error
}

type presenceEntry struct {
	online      bool
	lastSeenAt  *time.Time
	activatedAt *time.Time
	activated   bool
}

type presenceShard struct {
	mu      sync.RWMutex
	entries map[string]presenceEntry
}

type shadowShard struct {
	mu              sync.RWMutex
	shadows         map[string]map[string]any
	shadowUpdated   map[string]time.Time
	registered      map[string]bool
	deviceTraces    map[string]*traceRing
	unroutedDevices map[string]time.Time
}

type traceRing struct {
	buf   []model.MessageTrace
	next  int
	count int
}

func newTraceRing(capacity int) *traceRing {
	if capacity <= 0 {
		capacity = 1
	}
	return &traceRing{
		buf: make([]model.MessageTrace, capacity),
	}
}

func (r *traceRing) push(tr model.MessageTrace) {
	if len(r.buf) == 0 {
		return
	}
	r.buf[r.next] = tr
	r.next = (r.next + 1) % len(r.buf)
	if r.count < len(r.buf) {
		r.count++
	}
}

func (r *traceRing) latest(limit int) []model.MessageTrace {
	if r == nil || r.count == 0 || len(r.buf) == 0 {
		return []model.MessageTrace{}
	}
	if limit <= 0 || limit > r.count {
		limit = r.count
	}
	out := make([]model.MessageTrace, limit)
	n := len(r.buf)
	for i := 0; i < limit; i++ {
		idx := (r.next - 1 - i + n*2) % n
		tr := r.buf[idx]
		tr.Fields = cloneAnyMap(tr.Fields)
		sinks := make([]string, len(tr.MatchedSinks))
		copy(sinks, tr.MatchedSinks)
		tr.MatchedSinks = sinks
		out[i] = tr
	}
	return out
}

func (r *traceRing) allRaw() []model.MessageTrace {
	if r == nil || r.count == 0 || len(r.buf) == 0 {
		return nil
	}
	out := make([]model.MessageTrace, r.count)
	n := len(r.buf)
	for i := 0; i < r.count; i++ {
		idx := (r.next - 1 - i + n*2) % n
		out[i] = r.buf[idx]
	}
	return out
}

func (r *traceRing) filterOut(drop map[string]bool) {
	if r == nil || r.count == 0 || len(r.buf) == 0 {
		return
	}
	n := len(r.buf)
	start := (r.next - r.count + n) % n
	kept := make([]model.MessageTrace, 0, r.count)
	for i := 0; i < r.count; i++ {
		idx := (start + i) % n
		if !drop[r.buf[idx].DeviceID] {
			kept = append(kept, r.buf[idx])
		}
		r.buf[idx] = model.MessageTrace{}
	}
	r.next = 0
	r.count = 0
	for _, tr := range kept {
		r.push(tr)
	}
}

func shadowShardIdx(deviceID string) int {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(deviceID); i++ {
		h ^= uint32(deviceID[i])
		h *= prime32
	}
	return int(h & (shadowShardCount - 1))
}

func (s *shadowShard) ensureInitLocked() {
	if s.shadows == nil {
		s.shadows = make(map[string]map[string]any)
	}
	if s.shadowUpdated == nil {
		s.shadowUpdated = make(map[string]time.Time)
	}
	if s.registered == nil {
		s.registered = make(map[string]bool)
	}
	if s.deviceTraces == nil {
		s.deviceTraces = make(map[string]*traceRing)
	}
	if s.unroutedDevices == nil {
		s.unroutedDevices = make(map[string]time.Time)
	}
}

// NewCache creates a new hot metadata cache backed by Store.
func NewCache(st *Store, offlineTimeout time.Duration) *Cache {
	if offlineTimeout <= 0 {
		offlineTimeout = 2 * time.Minute
	}
	c := &Cache{
		store:                     st,
		offlineTimeout:            offlineTimeout,
		products:                  make(map[string]model.Product),
		productsByTable:           make(map[string]model.Product),
		devices:                   make(map[string]model.Device),
		devicesBySecretHash:       make(map[string]map[string]bool),
		devicesByProductKeyPrefix: make(map[string]string),
		devSecretHashes:           make(map[string][]string),
		devPKPrefixes:             make(map[string][]string),
		sinks:                     make(map[string]model.Sink),
		deviceMutGen:              make(map[string]uint64),
		productMutGen:             make(map[string]uint64),
		touches:                   make(map[string]time.Time),
		maxShadowPerShard:         (maxCachedShadowDevices + shadowShardCount - 1) / shadowShardCount,
		dirtyShadows:              make(map[string]DeviceShadowUpdate),
		inFlightShadows:           make(map[string]DeviceShadowUpdate),
		globalTraceRing:           newTraceRing(maxGlobalTraces),
	}
	for i := range c.presenceShards {
		c.presenceShards[i].entries = make(map[string]presenceEntry)
	}
	for i := range c.shadowShards {
		c.shadowShards[i].ensureInitLocked()
	}
	return c
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func overlayPresence(d model.Device, pe presenceEntry, hasPE bool) model.Device {
	if d.Status == "disabled" || d.Status == "revoked" {
		d.Online = false
		return d
	}
	if !hasPE {
		return d
	}
	d.Online = pe.online
	if pe.lastSeenAt != nil && (d.LastSeenAt == nil || pe.lastSeenAt.After(*d.LastSeenAt)) {
		d.LastSeenAt = cloneTimePtr(pe.lastSeenAt)
	}
	if d.ActivatedAt == nil && pe.activatedAt != nil {
		d.ActivatedAt = cloneTimePtr(pe.activatedAt)
	}
	if pe.activated && d.Status == "provisioned" {
		d.Status = "active"
	}
	return d
}

func mergeDevicePresenceLocked(ps *presenceShard, d model.Device, offlineCutoff time.Time) {
	if ps.entries == nil {
		ps.entries = make(map[string]presenceEntry)
	}
	pe, exists := ps.entries[d.ID]
	if d.Status == "disabled" || d.Status == "revoked" {
		pe.online = false
		pe.activated = false
		if d.LastSeenAt != nil && (pe.lastSeenAt == nil || d.LastSeenAt.After(*pe.lastSeenAt)) {
			pe.lastSeenAt = cloneTimePtr(d.LastSeenAt)
		}
		if pe.activatedAt == nil && d.ActivatedAt != nil {
			pe.activatedAt = cloneTimePtr(d.ActivatedAt)
		}
		ps.entries[d.ID] = pe
		return
	}
	if !exists {
		ps.entries[d.ID] = presenceEntry{
			online:      d.Online,
			lastSeenAt:  cloneTimePtr(d.LastSeenAt),
			activatedAt: cloneTimePtr(d.ActivatedAt),
		}
		return
	}
	if d.LastSeenAt != nil && (pe.lastSeenAt == nil || d.LastSeenAt.After(*pe.lastSeenAt)) {
		pe.lastSeenAt = cloneTimePtr(d.LastSeenAt)
		pe.online = d.Online
	} else if d.Online && !pe.online && (d.LastSeenAt == nil || !d.LastSeenAt.Before(offlineCutoff)) {
		pe.online = true
	}
	if pe.activatedAt == nil && d.ActivatedAt != nil {
		pe.activatedAt = cloneTimePtr(d.ActivatedAt)
	}
	if d.Status != "provisioned" {
		pe.activated = false
	}
	ps.entries[d.ID] = pe
}

func backfillDeviceShadowLocked(sh *shadowShard, d model.Device) {
	sh.ensureInitLocked()
	sh.registered[d.ID] = true
	existing, hasMem := sh.shadows[d.ID]
	memTS := sh.shadowUpdated[d.ID]
	dbNewer := d.ShadowUpdatedAt != nil && d.ShadowUpdatedAt.After(memTS)
	if !hasMem || len(existing) == 0 || dbNewer {
		sh.shadows[d.ID] = cloneAnyMap(d.ShadowReported)
		if d.ShadowUpdatedAt != nil {
			sh.shadowUpdated[d.ID] = *d.ShadowUpdatedAt
		}
	}
}

// Reload refreshes products, devices, sinks, and routes from PostgreSQL with coalesced
// singleflight protection so concurrent burst callers do not trigger N back-to-back full scans.
func (c *Cache) Reload(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.reloadMu.Lock()
	if c.reloadInFlight == nil && c.reloadNext == nil {
		call := &reloadCall{done: make(chan struct{})}
		c.reloadInFlight = call
		c.reloadMu.Unlock()

		err := c.reloadOnce(ctx)

		c.reloadMu.Lock()
		call.err = err
		c.reloadInFlight = nil
		close(call.done)
		c.reloadMu.Unlock()
		return err
	}

	waitFirst := c.reloadInFlight
	if c.reloadNext == nil {
		c.reloadNext = &reloadCall{done: make(chan struct{})}
	}
	next := c.reloadNext
	c.reloadMu.Unlock()

	if waitFirst != nil {
		select {
		case <-waitFirst.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	c.reloadMu.Lock()
	if next.started {
		c.reloadMu.Unlock()
		select {
		case <-next.done:
			return next.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	next.started = true
	if c.reloadNext == next {
		c.reloadNext = nil
	}
	c.reloadInFlight = next
	c.reloadMu.Unlock()

	err := c.reloadOnce(ctx)

	c.reloadMu.Lock()
	next.err = err
	if c.reloadInFlight == next {
		c.reloadInFlight = nil
	}
	close(next.done)
	c.reloadMu.Unlock()
	return err
}

func (c *Cache) bumpDeviceMutationLocked(deviceID string) {
	c.mutationGen++
	if c.deviceMutGen == nil {
		c.deviceMutGen = make(map[string]uint64)
	}
	if deviceID != "" {
		c.deviceMutGen[deviceID] = c.mutationGen
	}
}

func (c *Cache) bumpProductMutationLocked(productID string) {
	c.mutationGen++
	if c.productMutGen == nil {
		c.productMutGen = make(map[string]uint64)
	}
	if productID != "" {
		c.productMutGen[productID] = c.mutationGen
	}
}

func (c *Cache) reloadOnce(ctx context.Context) error {
	if c.reloadFn != nil {
		return c.reloadFn(ctx)
	}
	if c.loadSnapshotFn == nil && c.store == nil {
		return nil
	}

	const maxReloadAttempts = 2
	for attempt := 0; attempt < maxReloadAttempts; attempt++ {
		c.mu.RLock()
		startGen := c.mutationGen
		c.mu.RUnlock()

		var (
			products []model.Product
			devices  []model.Device
			sinks    []model.Sink
			routes   []model.Route
			err      error
		)
		if c.loadSnapshotFn != nil {
			products, devices, sinks, routes, err = c.loadSnapshotFn(ctx)
		} else {
			products, err = c.store.ListProducts(ctx)
			if err == nil {
				devices, err = c.store.ListDevices(ctx)
			}
			if err == nil {
				sinks, err = c.store.ListSinks(ctx)
			}
			if err == nil {
				routes, err = c.store.ListRoutes(ctx)
			}
		}
		if err != nil {
			return err
		}
		advanced := c.applyReloadSnapshotWithGen(products, devices, sinks, routes, startGen)
		if !advanced || ctx.Err() != nil {
			return nil
		}
	}
	return nil
}

// ReloadDevice refreshes a single device row (including its auth indexes, presence, and shadow)
// from PostgreSQL, or evicts it from memory if the row no longer exists.
func (c *Cache) ReloadDevice(ctx context.Context, deviceID string) error {
	deviceID = strings.TrimSpace(deviceID)
	if c == nil || deviceID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var dev *model.Device
	var err error
	if c.getDeviceFn != nil {
		dev, err = c.getDeviceFn(ctx, deviceID)
	} else {
		if c.store == nil || c.store.Pool() == nil {
			return nil
		}
		dev, err = c.store.GetDevice(ctx, deviceID)
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, pgx.ErrNoRows) {
			c.EvictDevices(deviceID)
			return nil
		}
		return err
	}
	if dev == nil {
		c.EvictDevices(deviceID)
		return nil
	}

	hashes, prefixes := c.computeDeviceIndexKeys(*dev)

	c.mu.Lock()
	c.removeDeviceIndexesLocked(dev.ID)
	c.devices[dev.ID] = *dev
	c.addDeviceIndexesLocked(dev.ID, hashes, prefixes)
	c.bumpDeviceMutationLocked(dev.ID)
	c.mu.Unlock()

	cutoff := time.Now().UTC().Add(-c.offlineTimeout)
	ps := &c.presenceShards[shadowShardIdx(dev.ID)]
	ps.mu.Lock()
	mergeDevicePresenceLocked(ps, *dev, cutoff)
	ps.mu.Unlock()

	sh := &c.shadowShards[shadowShardIdx(dev.ID)]
	sh.mu.Lock()
	sh.ensureInitLocked()
	sh.registered[dev.ID] = true
	if len(dev.ShadowReported) > 0 {
		backfillDeviceShadowLocked(sh, *dev)
	}
	sh.mu.Unlock()
	return nil
}

// ReloadProduct refreshes a single product definition (and its table_name lookup index)
// from PostgreSQL, or removes it from cache if the row no longer exists.
func (c *Cache) ReloadProduct(ctx context.Context, productID string) error {
	productID = strings.TrimSpace(productID)
	if c == nil || productID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var prod *model.Product
	var err error
	if c.getProductFn != nil {
		prod, err = c.getProductFn(ctx, productID)
	} else {
		if c.store == nil || c.store.Pool() == nil {
			return nil
		}
		prod, err = c.store.GetProduct(ctx, productID)
	}
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, pgx.ErrNoRows) {
			c.mu.Lock()
			c.removeProductLocked(productID)
			c.bumpProductMutationLocked(productID)
			c.mu.Unlock()
			return nil
		}
		return err
	}
	if prod == nil {
		c.mu.Lock()
		c.removeProductLocked(productID)
		c.bumpProductMutationLocked(productID)
		c.mu.Unlock()
		return nil
	}

	c.mu.Lock()
	c.removeProductLocked(prod.ID)
	c.products[prod.ID] = *prod
	if prod.TableName != "" {
		c.productsByTable[prod.TableName] = *prod
	}
	c.bumpProductMutationLocked(prod.ID)
	c.mu.Unlock()
	return nil
}

func (c *Cache) removeProductLocked(productID string) {
	if old, ok := c.products[productID]; ok {
		delete(c.products, productID)
		if old.TableName != "" {
			if curByTbl, exists := c.productsByTable[old.TableName]; exists && curByTbl.ID == productID {
				delete(c.productsByTable, old.TableName)
			}
		}
	}
}

func (c *Cache) applyReloadSnapshot(products []model.Product, devices []model.Device, sinks []model.Sink, routes []model.Route) {
	c.mu.RLock()
	startGen := c.mutationGen
	c.mu.RUnlock()
	c.applyReloadSnapshotWithGen(products, devices, sinks, routes, startGen)
}

func (c *Cache) applyReloadSnapshotWithGen(products []model.Product, devices []model.Device, sinks []model.Sink, routes []model.Route, startGen uint64) bool {
	pMap := make(map[string]model.Product, len(products))
	pByTable := make(map[string]model.Product, len(products))
	for _, p := range products {
		pMap[p.ID] = p
		if p.TableName != "" {
			pByTable[p.TableName] = p
		}
	}

	dMap := make(map[string]model.Device, len(devices))
	secIdx := make(map[string]map[string]bool)
	pkIdx := make(map[string]string)
	revSec := make(map[string][]string, len(devices))
	revPK := make(map[string][]string, len(devices))
	for _, d := range devices {
		dMap[d.ID] = d
		hashes, prefixes := c.computeDeviceIndexKeys(d)
		if len(hashes) > 0 {
			revSec[d.ID] = hashes
			for _, h := range hashes {
				if secIdx[h] == nil {
					secIdx[h] = make(map[string]bool)
				}
				secIdx[h][d.ID] = true
			}
		}
		if len(prefixes) > 0 {
			revPK[d.ID] = prefixes
			for _, pfx := range prefixes {
				if _, exists := pkIdx[pfx]; !exists {
					pkIdx[pfx] = d.ID
				}
			}
		}
	}

	sMap := make(map[string]model.Sink, len(sinks))
	for _, sk := range sinks {
		sMap[sk.ID] = sk
	}

	sortedRoutes := make([]model.Route, len(routes))
	copy(sortedRoutes, routes)
	sort.Slice(sortedRoutes, func(i, j int) bool {
		if sortedRoutes[i].Priority != sortedRoutes[j].Priority {
			return sortedRoutes[i].Priority < sortedRoutes[j].Priority
		}
		return sortedRoutes[i].ID < sortedRoutes[j].ID
	})

	c.mu.Lock()
	advanced := c.mutationGen != startGen
	for pid, mgen := range c.productMutGen {
		if mgen <= startGen {
			delete(c.productMutGen, pid)
			continue
		}
		if oldSnap, hasSnap := pMap[pid]; hasSnap && oldSnap.TableName != "" {
			if curByTbl, ok := pByTable[oldSnap.TableName]; ok && curByTbl.ID == pid {
				delete(pByTable, oldSnap.TableName)
			}
		}
		if curP, exists := c.products[pid]; exists {
			pMap[pid] = curP
			if curP.TableName != "" {
				pByTable[curP.TableName] = curP
			}
		} else {
			delete(pMap, pid)
		}
	}

	for did, mgen := range c.deviceMutGen {
		if mgen <= startGen {
			delete(c.deviceMutGen, did)
			continue
		}
		// Remove any snapshot indexes for did before applying the targeted concurrent state.
		if hashes, ok := revSec[did]; ok {
			for _, h := range hashes {
				if idSet := secIdx[h]; idSet != nil {
					delete(idSet, did)
					if len(idSet) == 0 {
						delete(secIdx, h)
					}
				}
			}
			delete(revSec, did)
		}
		if prefixes, ok := revPK[did]; ok {
			for _, pfx := range prefixes {
				if owner, exists := pkIdx[pfx]; exists && owner == did {
					delete(pkIdx, pfx)
				}
			}
			delete(revPK, did)
		}
		if curD, exists := c.devices[did]; exists {
			dMap[did] = curD
			if hashes := c.devSecretHashes[did]; len(hashes) > 0 {
				cpH := append([]string(nil), hashes...)
				revSec[did] = cpH
				for _, h := range cpH {
					if secIdx[h] == nil {
						secIdx[h] = make(map[string]bool)
					}
					secIdx[h][did] = true
				}
			}
			if prefixes := c.devPKPrefixes[did]; len(prefixes) > 0 {
				cpP := append([]string(nil), prefixes...)
				revPK[did] = cpP
				for _, pfx := range cpP {
					if _, exists := pkIdx[pfx]; !exists {
						pkIdx[pfx] = did
					}
				}
			}
		} else {
			delete(dMap, did)
		}
	}

	c.products = pMap
	c.productsByTable = pByTable
	c.devices = dMap
	c.devicesBySecretHash = secIdx
	c.devicesByProductKeyPrefix = pkIdx
	c.devSecretHashes = revSec
	c.devPKPrefixes = revPK
	c.sinks = sMap
	c.routes = sortedRoutes
	c.mu.Unlock()

	// Keep sharded live presence in sync with the reloaded device set and evict deleted devices.
	var devsByShard [presenceShardCount][]model.Device
	for _, d := range dMap {
		devsByShard[shadowShardIdx(d.ID)] = append(devsByShard[shadowShardIdx(d.ID)], d)
	}
	cutoff := time.Now().UTC().Add(-c.offlineTimeout)
	for i := range c.presenceShards {
		ps := &c.presenceShards[i]
		ps.mu.Lock()
		if ps.entries == nil {
			ps.entries = make(map[string]presenceEntry)
		}
		for _, d := range devsByShard[i] {
			mergeDevicePresenceLocked(ps, d, cutoff)
		}
		for id := range ps.entries {
			if _, exists := dMap[id]; !exists {
				delete(ps.entries, id)
			}
		}
		ps.mu.Unlock()
	}

	// Evict previously registered devices that were deleted on peer replicas so they cannot
	// leave ghost shadows, traces, dirty updates, or unrouted alerts in memory.
	evictedDrop := make(map[string]bool)
	for i := range c.shadowShards {
		sh := &c.shadowShards[i]
		sh.mu.Lock()
		for id, wasReg := range sh.registered {
			if !wasReg {
				continue
			}
			if _, exists := dMap[id]; exists {
				continue
			}
			delete(sh.shadows, id)
			delete(sh.shadowUpdated, id)
			delete(sh.registered, id)
			delete(sh.deviceTraces, id)
			delete(sh.unroutedDevices, id)
			evictedDrop[id] = true
		}
		sh.mu.Unlock()
	}
	if len(evictedDrop) > 0 {
		c.evictRuntimeState(evictedDrop)
	}

	// Backfill device shadows from DB without overwriting fresher in-memory shadows.
	for _, d := range dMap {
		if len(d.ShadowReported) == 0 {
			continue
		}
		sh := &c.shadowShards[shadowShardIdx(d.ID)]
		sh.mu.Lock()
		backfillDeviceShadowLocked(sh, d)
		sh.mu.Unlock()
	}
	return advanced
}

// ReloadProducts refreshes only product definitions (including Thing Model and candidate_fields)
// without reloading devices, sinks, or routes.
func (c *Cache) ReloadProducts(ctx context.Context) error {
	if c.listProductsFn == nil && c.store == nil {
		return nil
	}
	const maxReloadAttempts = 2
	for attempt := 0; attempt < maxReloadAttempts; attempt++ {
		c.mu.RLock()
		startGen := c.mutationGen
		c.mu.RUnlock()

		var (
			products []model.Product
			err      error
		)
		if c.listProductsFn != nil {
			products, err = c.listProductsFn(ctx)
		} else {
			products, err = c.store.ListProducts(ctx)
		}
		if err != nil {
			return err
		}

		pMap := make(map[string]model.Product, len(products))
		pByTable := make(map[string]model.Product, len(products))
		for _, p := range products {
			pMap[p.ID] = p
			if p.TableName != "" {
				pByTable[p.TableName] = p
			}
		}

		c.mu.Lock()
		advanced := c.mutationGen != startGen
		for pid, mgen := range c.productMutGen {
			if mgen <= startGen {
				delete(c.productMutGen, pid)
				continue
			}
			if oldSnap, hasSnap := pMap[pid]; hasSnap && oldSnap.TableName != "" {
				if curByTbl, ok := pByTable[oldSnap.TableName]; ok && curByTbl.ID == pid {
					delete(pByTable, oldSnap.TableName)
				}
			}
			if curP, exists := c.products[pid]; exists {
				pMap[pid] = curP
				if curP.TableName != "" {
					pByTable[curP.TableName] = curP
				}
			} else {
				delete(pMap, pid)
			}
		}
		c.products = pMap
		c.productsByTable = pByTable
		c.mu.Unlock()

		if !advanced || ctx.Err() != nil {
			return nil
		}
	}
	return nil
}

// StartTouchFlusher periodically flushes buffered TouchDevice timestamps to PostgreSQL
// and marks stale devices offline. Runs until ctx is canceled.
func (c *Cache) StartTouchFlusher(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			c.flushTouches(flushCtx)
			cancel()
			return
		case <-ticker.C:
			c.flushTouches(ctx)
		}
	}
}

func (c *Cache) flushTouches(ctx context.Context) {
	c.touchMu.Lock()
	if len(c.touches) == 0 {
		c.touchMu.Unlock()
	} else {
		pending := c.touches
		c.touches = make(map[string]time.Time, len(pending))
		c.touchMu.Unlock()

		batch := make([]DeviceTouch, 0, len(pending))
		for devID, ts := range pending {
			batch = append(batch, DeviceTouch{DeviceID: devID, LastSeenAt: ts})
		}
		var touchErr error
		if c.flushTouchesFn != nil {
			touchErr = c.flushTouchesFn(ctx, batch)
		} else if c.store != nil {
			touchErr = c.store.FlushDeviceTouches(ctx, batch)
		}
		if touchErr != nil {
			slog.Warn("flush device touches failed", "err", touchErr, "count", len(batch))
			c.touchMu.Lock()
			if c.touches == nil {
				c.touches = make(map[string]time.Time)
			}
			for devID, ts := range pending {
				if curTS, ok := c.touches[devID]; ok {
					if ts.After(curTS) {
						c.touches[devID] = ts
					}
				} else if len(c.touches) < maxCachedShadowDevices {
					c.touches[devID] = ts
				}
			}
			c.touchMu.Unlock()
		}
	}

	cutoff := time.Now().UTC().Add(-c.offlineTimeout)
	if c.markStaleOfflineFn != nil {
		if err := c.markStaleOfflineFn(ctx, cutoff); err != nil {
			slog.Debug("mark stale devices offline failed", "err", err)
		}
	} else if c.store != nil {
		if err := c.store.MarkStaleDevicesOffline(ctx, cutoff); err != nil {
			slog.Debug("mark stale devices offline failed", "err", err)
		}
	}

	for i := range c.presenceShards {
		ps := &c.presenceShards[i]
		ps.mu.Lock()
		for id, pe := range ps.entries {
			if pe.online && (pe.lastSeenAt == nil || pe.lastSeenAt.Before(cutoff)) {
				pe.online = false
				ps.entries[id] = pe
			}
		}
		ps.mu.Unlock()
	}

	c.shadowMu.Lock()
	if len(c.dirtyShadows) > 0 && (c.flushShadowsFn != nil || c.store != nil) {
		pendingShadows := c.dirtyShadows
		c.dirtyShadows = make(map[string]DeviceShadowUpdate, len(pendingShadows))
		c.inFlightShadows = pendingShadows
		c.shadowMu.Unlock()

		shadowBatch := make([]DeviceShadowUpdate, 0, len(pendingShadows))
		for _, upd := range pendingShadows {
			shadowBatch = append(shadowBatch, upd)
		}
		var shadowErr error
		if c.flushShadowsFn != nil {
			shadowErr = c.flushShadowsFn(ctx, shadowBatch)
		} else {
			shadowErr = c.store.FlushDeviceShadows(ctx, shadowBatch)
		}
		c.shadowMu.Lock()
		inFlight := c.inFlightShadows
		c.inFlightShadows = nil
		if shadowErr != nil {
			slog.Warn("flush device shadows failed", "err", shadowErr, "count", len(shadowBatch))
			if c.dirtyShadows == nil {
				c.dirtyShadows = make(map[string]DeviceShadowUpdate)
			}
			for devID, oldUpd := range inFlight {
				cur, exists := c.dirtyShadows[devID]
				if !exists {
					if len(c.dirtyShadows) < maxCachedShadowDevices {
						c.dirtyShadows[devID] = oldUpd
					}
					continue
				}
				if cur.Reported == nil {
					cur.Reported = make(map[string]any, len(oldUpd.Reported))
				}
				oldIsNewer := oldUpd.UpdatedAt.After(cur.UpdatedAt)
				for k, v := range oldUpd.Reported {
					if _, hasNewer := cur.Reported[k]; !hasNewer || oldIsNewer {
						cur.Reported[k] = v
					}
				}
				cur.DeviceID = devID
				if cur.UpdatedAt.IsZero() || oldIsNewer {
					cur.UpdatedAt = oldUpd.UpdatedAt
				}
				c.dirtyShadows[devID] = cur
			}
		}
		c.shadowMu.Unlock()
	} else {
		c.shadowMu.Unlock()
	}
}

// SetForceLocalPG sets the deprecated global local-PG override flag (IOT_STORAGE_MODE=legacy_pg_primary).
func (c *Cache) SetForceLocalPG(force bool) {
	c.mu.Lock()
	c.forceLocalPG = force
	c.mutationGen++
	c.mu.Unlock()
}

// ForceLocalPG reports whether the deprecated global local-PG override flag is active.
func (c *Cache) ForceLocalPG() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.forceLocalPG
}

// ProductLocalPGEnabled reports whether productID has local PostgreSQL wide-table persistence enabled
// (either directly on the product or via the deprecated forceLocalPG override).
func (c *Cache) ProductLocalPGEnabled(productID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.forceLocalPG {
		return true
	}
	if p, ok := c.products[productID]; ok {
		return p.LocalPGEnabled
	}
	return false
}

// MarkProductLocalTableExists immediately updates the in-memory HasLocalTable flag for productID
// after lazy wide-table creation without requiring a full DB reload on the hot path.
func (c *Cache) MarkProductLocalTableExists(productID string) {
	c.mu.Lock()
	if p, ok := c.products[productID]; ok && !p.HasLocalTable {
		p.HasLocalTable = true
		c.products[productID] = p
		if p.TableName != "" {
			c.productsByTable[p.TableName] = p
		}
		c.bumpProductMutationLocked(productID)
	}
	c.mu.Unlock()
}

// Products returns a slice of all cached products.
func (c *Cache) Products() []model.Product {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]model.Product, 0, len(c.products))
	for _, p := range c.products {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// GetProduct looks up a product by ID.
func (c *Cache) GetProduct(id string) (*model.Product, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.products[id]
	if !ok {
		return nil, false
	}
	cp := p
	return &cp, true
}

// ResolveProduct resolves a product by explicit productID, tableName, protocol heuristic, or fallback device_telemetry.
func (c *Cache) ResolveProduct(productID, protocol, tableName string) *model.Product {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if productID != "" {
		if p, ok := c.products[productID]; ok {
			cp := p
			return &cp
		}
	}
	if tableName != "" {
		if p, ok := c.productsByTable[tableName]; ok {
			cp := p
			return &cp
		}
	}
	switch strings.ToLower(protocol) {
	case "jt808", "ntrip":
		if p, ok := c.products["vehicle_gps"]; ok {
			cp := p
			return &cp
		}
	}
	if p, ok := c.products["device_telemetry"]; ok {
		cp := p
		return &cp
	}
	return &model.Product{
		ID:           "device_telemetry",
		Name:         "Generic Device Telemetry",
		DefaultCodec: "mqtt_std",
		TableName:    "device_telemetry",
		ViewName:     "v_device_telemetry",
		FixedColumns: []model.FixedColumn{
			{Name: "value", Type: "DOUBLE PRECISION"},
			{Name: "status", Type: "DOUBLE PRECISION"},
			{Name: "raw_hex", Type: "TEXT"},
		},
		UnitDict: map[string]string{},
	}
}

// Devices returns a snapshot slice of all cached devices with live presence overlaid.
func (c *Cache) Devices() []model.Device {
	c.mu.RLock()
	out := make([]model.Device, 0, len(c.devices))
	for _, d := range c.devices {
		out = append(out, d)
	}
	c.mu.RUnlock()

	byShard := make(map[int][]int)
	for i := range out {
		idx := shadowShardIdx(out[i].ID)
		byShard[idx] = append(byShard[idx], i)
	}
	for idx, indices := range byShard {
		ps := &c.presenceShards[idx]
		ps.mu.RLock()
		for _, i := range indices {
			pe, hasPE := ps.entries[out[i].ID]
			out[i] = overlayPresence(out[i], pe, hasPE)
		}
		ps.mu.RUnlock()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// GetDevice returns a copy of a cached device by ID with live presence overlaid.
func (c *Cache) GetDevice(id string) (*model.Device, bool) {
	c.mu.RLock()
	d, ok := c.devices[id]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	ps := &c.presenceShards[shadowShardIdx(id)]
	ps.mu.RLock()
	pe, hasPE := ps.entries[id]
	ps.mu.RUnlock()
	cp := overlayPresence(d, pe, hasPE)
	return &cp, true
}

// UpsertDeviceLocal updates the in-memory device map and secondary lookup indexes immediately,
// preserving live runtime presence while the device is not disabled or revoked.
func (c *Cache) UpsertDeviceLocal(d model.Device) {
	hashes, prefixes := c.computeDeviceIndexKeys(d)

	c.mu.Lock()
	c.removeDeviceIndexesLocked(d.ID)
	c.devices[d.ID] = d
	c.addDeviceIndexesLocked(d.ID, hashes, prefixes)
	c.bumpDeviceMutationLocked(d.ID)
	c.mu.Unlock()

	cutoff := time.Now().UTC().Add(-c.offlineTimeout)
	ps := &c.presenceShards[shadowShardIdx(d.ID)]
	ps.mu.Lock()
	mergeDevicePresenceLocked(ps, d, cutoff)
	ps.mu.Unlock()
}

// DeleteDeviceLocal evicts a single device and its indexes from the in-memory cache.
func (c *Cache) DeleteDeviceLocal(deviceID string) {
	c.EvictDevices(deviceID)
}

// LookupDevicesBySecretHash returns cached devices matching a SHA-256 hex digest of their
// primary or grace-period secret in O(1) time.
func (c *Cache) LookupDevicesBySecretHash(secretHash string) []model.Device {
	secretHash = strings.TrimSpace(secretHash)
	if secretHash == "" {
		return nil
	}
	c.mu.RLock()
	idSet := c.devicesBySecretHash[secretHash]
	if len(idSet) == 0 {
		c.mu.RUnlock()
		return nil
	}
	out := make([]model.Device, 0, len(idSet))
	for devID := range idSet {
		if d, ok := c.devices[devID]; ok {
			out = append(out, d)
		}
	}
	c.mu.RUnlock()

	for i := range out {
		ps := &c.presenceShards[shadowShardIdx(out[i].ID)]
		ps.mu.RLock()
		pe, hasPE := ps.entries[out[i].ID]
		ps.mu.RUnlock()
		out[i] = overlayPresence(out[i], pe, hasPE)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// LookupDeviceByProductKeyPrefix resolves a cached device by Tencent TxIOT prefix ({productKey}{deviceID} or {productKey}_{deviceID}).
func (c *Cache) LookupDeviceByProductKeyPrefix(prefix string) (model.Device, bool) {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return model.Device{}, false
	}
	c.mu.RLock()
	devID, ok := c.devicesByProductKeyPrefix[prefix]
	if !ok {
		c.mu.RUnlock()
		return model.Device{}, false
	}
	d, exists := c.devices[devID]
	c.mu.RUnlock()
	if !exists {
		return model.Device{}, false
	}
	ps := &c.presenceShards[shadowShardIdx(d.ID)]
	ps.mu.RLock()
	pe, hasPE := ps.entries[d.ID]
	ps.mu.RUnlock()
	return overlayPresence(d, pe, hasPE), true
}

func (c *Cache) computeDeviceIndexKeys(d model.Device) (hashes []string, prefixes []string) {
	if d.ProductKey != "" && d.ID != "" {
		p1 := d.ProductKey + d.ID
		p2 := d.ProductKey + "_" + d.ID
		if p1 == p2 {
			prefixes = []string{p1}
		} else {
			prefixes = []string{p1, p2}
		}
	}
	if c.store != nil {
		seen := make(map[string]bool, 2)
		addSecret := func(enc string) {
			if enc == "" {
				return
			}
			plain, err := c.store.DecryptSecret(enc)
			if err != nil || plain == "" {
				return
			}
			sum := sha256.Sum256([]byte(plain))
			h := hex.EncodeToString(sum[:])
			if !seen[h] {
				seen[h] = true
				hashes = append(hashes, h)
			}
		}
		addSecret(d.SecretEnc)
		addSecret(d.PrevSecretEnc)
	}
	return hashes, prefixes
}

func (c *Cache) removeDeviceIndexesLocked(deviceID string) {
	if hashes, ok := c.devSecretHashes[deviceID]; ok {
		for _, h := range hashes {
			if idSet := c.devicesBySecretHash[h]; idSet != nil {
				delete(idSet, deviceID)
				if len(idSet) == 0 {
					delete(c.devicesBySecretHash, h)
				}
			}
		}
		delete(c.devSecretHashes, deviceID)
	}
	if prefixes, ok := c.devPKPrefixes[deviceID]; ok {
		for _, pfx := range prefixes {
			if owner, exists := c.devicesByProductKeyPrefix[pfx]; exists && owner == deviceID {
				delete(c.devicesByProductKeyPrefix, pfx)
			}
		}
		delete(c.devPKPrefixes, deviceID)
	}
}

func (c *Cache) addDeviceIndexesLocked(deviceID string, hashes, prefixes []string) {
	if len(hashes) > 0 {
		if c.devicesBySecretHash == nil {
			c.devicesBySecretHash = make(map[string]map[string]bool)
		}
		if c.devSecretHashes == nil {
			c.devSecretHashes = make(map[string][]string)
		}
		c.devSecretHashes[deviceID] = hashes
		for _, h := range hashes {
			if c.devicesBySecretHash[h] == nil {
				c.devicesBySecretHash[h] = make(map[string]bool)
			}
			c.devicesBySecretHash[h][deviceID] = true
		}
	}
	if len(prefixes) > 0 {
		if c.devicesByProductKeyPrefix == nil {
			c.devicesByProductKeyPrefix = make(map[string]string)
		}
		if c.devPKPrefixes == nil {
			c.devPKPrefixes = make(map[string][]string)
		}
		c.devPKPrefixes[deviceID] = prefixes
		for _, pfx := range prefixes {
			if _, exists := c.devicesByProductKeyPrefix[pfx]; !exists {
				c.devicesByProductKeyPrefix[pfx] = deviceID
			}
		}
	}
}

// EvictDevices removes devices and all associated live touch, shadow, trace,
// and unrouted state from the in-memory cache.
func (c *Cache) EvictDevices(deviceIDs ...string) {
	clean := dedupNonEmptyIDs(deviceIDs)
	if len(clean) == 0 {
		return
	}
	drop := make(map[string]bool, len(clean))
	for _, id := range clean {
		drop[id] = true
	}

	c.mu.Lock()
	for id := range drop {
		c.removeDeviceIndexesLocked(id)
		delete(c.devices, id)
		c.bumpDeviceMutationLocked(id)
	}
	c.mu.Unlock()

	byShard := make(map[int][]string)
	for id := range drop {
		idx := shadowShardIdx(id)
		byShard[idx] = append(byShard[idx], id)
	}
	for idx, ids := range byShard {
		ps := &c.presenceShards[idx]
		ps.mu.Lock()
		for _, id := range ids {
			delete(ps.entries, id)
		}
		ps.mu.Unlock()
	}
	for idx, ids := range byShard {
		sh := &c.shadowShards[idx]
		sh.mu.Lock()
		for _, id := range ids {
			delete(sh.shadows, id)
			delete(sh.shadowUpdated, id)
			delete(sh.registered, id)
			delete(sh.deviceTraces, id)
			delete(sh.unroutedDevices, id)
		}
		sh.mu.Unlock()
	}

	c.evictRuntimeState(drop)
}

func (c *Cache) evictRuntimeState(drop map[string]bool) {
	c.touchMu.Lock()
	for id := range drop {
		delete(c.touches, id)
	}
	c.touchMu.Unlock()

	c.shadowMu.Lock()
	for id := range drop {
		delete(c.dirtyShadows, id)
		delete(c.inFlightShadows, id)
	}
	c.shadowMu.Unlock()

	c.globalTraceMu.Lock()
	if c.globalTraceRing != nil {
		c.globalTraceRing.filterOut(drop)
	}
	c.globalTraceMu.Unlock()
}

// SetDeviceStatus updates a device's status (and clears Online on disable/revoke) in memory immediately.
func (c *Cache) SetDeviceStatus(deviceID, status string) {
	c.mu.Lock()
	if d, ok := c.devices[deviceID]; ok {
		d.Status = status
		if status == "disabled" || status == "revoked" {
			d.Online = false
		}
		c.devices[deviceID] = d
		c.bumpDeviceMutationLocked(deviceID)
	}
	c.mu.Unlock()

	ps := &c.presenceShards[shadowShardIdx(deviceID)]
	ps.mu.Lock()
	if pe, ok := ps.entries[deviceID]; ok {
		if status == "disabled" || status == "revoked" {
			pe.online = false
			pe.activated = false
		} else if status != "provisioned" {
			pe.activated = false
		}
		ps.entries[deviceID] = pe
	}
	ps.mu.Unlock()
}

// TouchDevice updates live online/activated_at/last_seen_at in a 64-way presence shard
// and queues an async DB flush, taking only c.mu.RLock() to verify device status.
func (c *Cache) TouchDevice(deviceID string, seenAt time.Time) {
	if deviceID == "" {
		return
	}
	if seenAt.IsZero() {
		seenAt = time.Now().UTC()
	}

	c.mu.RLock()
	d, ok := c.devices[deviceID]
	if !ok || d.Status == "disabled" || d.Status == "revoked" {
		c.mu.RUnlock()
		return
	}
	isProvisioned := d.Status == "provisioned"
	c.mu.RUnlock()

	ps := &c.presenceShards[shadowShardIdx(deviceID)]
	ps.mu.Lock()
	if ps.entries == nil {
		ps.entries = make(map[string]presenceEntry)
	}
	pe := ps.entries[deviceID]
	pe.online = true
	if pe.lastSeenAt == nil || seenAt.After(*pe.lastSeenAt) {
		ts := seenAt
		pe.lastSeenAt = &ts
	}
	if pe.activatedAt == nil {
		ts := seenAt
		pe.activatedAt = &ts
	}
	if isProvisioned {
		pe.activated = true
	}
	ps.entries[deviceID] = pe
	ps.mu.Unlock()

	c.touchMu.Lock()
	if prev, ok := c.touches[deviceID]; !ok || seenAt.After(prev) {
		c.touches[deviceID] = seenAt
	}
	c.touchMu.Unlock()
}

// Sinks returns all cached sinks.
func (c *Cache) Sinks() []model.Sink {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]model.Sink, 0, len(c.sinks))
	for _, sk := range c.sinks {
		out = append(out, sk)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// GetSink looks up a sink by ID.
func (c *Cache) GetSink(id string) (*model.Sink, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sk, ok := c.sinks[id]
	if !ok {
		return nil, false
	}
	cp := sk
	return &cp, true
}

// Routes returns all cached routes sorted by priority.
func (c *Cache) Routes() []model.Route {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]model.Route, len(c.routes))
	copy(out, c.routes)
	return out
}

// MatchSinks resolves enabled sinks matching the event via enabled routes.
func (c *Cache) MatchSinks(ev model.TelemetryEvent) []model.Sink {
	return c.MatchExternalSinks(ev, false)
}

// MatchExternalSinks resolves enabled sinks matching ev via enabled routes.
// When excludeLocalPGWide is true, legacy pg_local_wide family sinks are filtered out
// to strictly prevent double writes when product-level local PG storage is active.
func (c *Cache) MatchExternalSinks(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.matchSinksLocked(ev, excludeLocalPGWide)
}

func (c *Cache) matchSinksLocked(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink {
	var matched []model.Sink
	seen := make(map[string]bool)
	for _, r := range c.routes {
		if !r.Enabled {
			continue
		}
		if r.ProductID != "" && r.ProductID != "*" && r.ProductID != ev.ProductID {
			continue
		}
		if r.GroupID != "" && r.GroupID != "*" {
			dev, ok := c.devices[ev.DeviceID]
			if !ok || dev.GroupID != r.GroupID {
				continue
			}
		}
		if r.DeviceID != "" && r.DeviceID != "*" && r.DeviceID != ev.DeviceID {
			continue
		}
		if r.Protocol != "" && r.Protocol != "*" && !strings.EqualFold(r.Protocol, ev.Protocol) {
			continue
		}
		if seen[r.SinkID] {
			continue
		}
		sk, ok := c.sinks[r.SinkID]
		if !ok || !sk.Enabled {
			continue
		}
		if excludeLocalPGWide && IsLocalPGWideSinkType(sk.Type) {
			continue
		}
		seen[r.SinkID] = true
		matched = append(matched, sk)
	}
	return matched
}

// ProductRoutingSummary computes the live storage mode and external forwarding coverage for productID.
func (c *Cache) ProductRoutingSummary(productID string) ProductRoutingSummary {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.productRoutingSummaryLocked(productID)
}

func (c *Cache) productRoutingSummaryLocked(productID string) ProductRoutingSummary {
	localOn := c.forceLocalPG
	if p, ok := c.products[productID]; ok && p.LocalPGEnabled {
		localOn = true
	}

	extRouteCount := 0
	hasFullCoverage := false
	sinkRefsMap := make(map[string]model.SinkRef)

	for _, r := range c.routes {
		if !r.Enabled {
			continue
		}
		sk, ok := c.sinks[r.SinkID]
		if !ok || !sk.Enabled || IsLocalPGWideSinkType(sk.Type) {
			continue
		}
		if r.ProductID != "" && r.ProductID != "*" && r.ProductID != productID {
			continue
		}
		if r.DeviceID != "" && r.DeviceID != "*" {
			if dev, exists := c.devices[r.DeviceID]; exists && dev.ProductID != "" && dev.ProductID != productID {
				continue
			}
		}
		if r.GroupID != "" && r.GroupID != "*" && r.ProductID != productID {
			hasDevInGroup := false
			for _, dev := range c.devices {
				if dev.ProductID == productID && dev.GroupID == r.GroupID {
					hasDevInGroup = true
					break
				}
			}
			if !hasDevInGroup {
				continue
			}
		}

		extRouteCount++
		sinkRefsMap[sk.ID] = model.SinkRef{ID: sk.ID, Name: sk.Name, Type: sk.Type}

		isFull := (r.GroupID == "" || r.GroupID == "*") &&
			(r.DeviceID == "" || r.DeviceID == "*") &&
			(r.Protocol == "" || r.Protocol == "*")
		if isFull {
			hasFullCoverage = true
		}
	}

	extSinks := make([]model.SinkRef, 0, len(sinkRefsMap))
	for _, sr := range sinkRefsMap {
		extSinks = append(extSinks, sr)
	}
	sort.Slice(extSinks, func(i, j int) bool { return extSinks[i].ID < extSinks[j].ID })

	mode := "shadow_only"
	switch {
	case localOn && extRouteCount > 0:
		mode = "local_pg_and_external"
	case localOn:
		mode = "local_pg_only"
	case extRouteCount > 0:
		mode = "external_only"
	}

	return ProductRoutingSummary{
		StorageMode:             mode,
		ExternalRouteCount:      extRouteCount,
		HasFullExternalCoverage: hasFullCoverage,
		HasScopedOnlyRoutes:     extRouteCount > 0 && !hasFullCoverage,
		ExternalSinks:           extSinks,
	}
}

// EffectiveDeviceMode evaluates the live storage & external forwarding posture for a specific device
// taking product, group, device, and protocol rules into account.
func (c *Cache) EffectiveDeviceMode(dev model.Device) (string, []model.SinkRef) {
	prod := c.ResolveProduct(dev.ProductID, dev.Protocol, "")
	prodID := dev.ProductID
	if prod != nil && prod.ID != "" {
		prodID = prod.ID
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	localOn := c.forceLocalPG || (prod != nil && prod.LocalPGEnabled)
	probe := model.TelemetryEvent{
		DeviceID:  dev.ID,
		ProductID: prodID,
		Protocol:  dev.Protocol,
	}
	extMatched := c.matchSinksLocked(probe, true)
	if !localOn {
		for _, sk := range c.matchSinksLocked(probe, false) {
			if IsLocalPGWideSinkType(sk.Type) {
				localOn = true
				break
			}
		}
	}

	refs := make([]model.SinkRef, 0, len(extMatched))
	for _, sk := range extMatched {
		refs = append(refs, model.SinkRef{ID: sk.ID, Name: sk.Name, Type: sk.Type})
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].ID < refs[j].ID })

	mode := "shadow_only"
	switch {
	case localOn && len(refs) > 0:
		mode = "local_pg_and_external"
	case localOn:
		mode = "local_pg_only"
	case len(refs) > 0:
		mode = "external_only"
	}
	return mode, refs
}

// StorageOverview computes product storage distribution, active external route count,
// and legacy pg_local_wide sink/route counters for the Overview dashboard.
func (c *Cache) StorageOverview() StorageOverviewSummary {
	c.mu.RLock()
	defer c.mu.RUnlock()

	dist := map[string]int{
		"local_pg_only":         0,
		"external_only":         0,
		"local_pg_and_external": 0,
		"shadow_only":           0,
	}
	localPGProducts := 0
	localPGTables := 0
	for id, p := range c.products {
		if c.forceLocalPG || p.LocalPGEnabled {
			localPGProducts++
		}
		if p.HasLocalTable {
			localPGTables++
		}
		sum := c.productRoutingSummaryLocked(id)
		dist[sum.StorageMode]++
	}

	legacySinksCount := 0
	hasEnabledLegacySink := false
	for _, sk := range c.sinks {
		if IsLocalPGWideSinkType(sk.Type) {
			legacySinksCount++
			if sk.Enabled {
				hasEnabledLegacySink = true
			}
		}
	}

	activeExtRoutes := 0
	legacyActiveRoutes := 0
	for _, r := range c.routes {
		if !r.Enabled {
			continue
		}
		sk, ok := c.sinks[r.SinkID]
		if !ok || !sk.Enabled {
			continue
		}
		if IsLocalPGWideSinkType(sk.Type) {
			legacyActiveRoutes++
		} else {
			activeExtRoutes++
		}
	}

	return StorageOverviewSummary{
		LocalPGWideEnabled:        c.forceLocalPG || localPGProducts > 0 || hasEnabledLegacySink,
		LocalPGProductsCount:      localPGProducts,
		LocalPGTablesCount:        localPGTables,
		ActiveExternalRoutesCount: activeExtRoutes,
		LegacyLocalPGSinksCount:   legacySinksCount,
		LegacyLocalPGActiveRoutes: legacyActiveRoutes,
		StorageDistribution:       dist,
	}
}

// RecordShadowAndTrace merges event fields into the device's reported shadow,
// appends bounded per-device (<=20) and global (<=100) live message traces via ring buffers
// across 64 lock shards, and tracks unrouted devices when routeStatus == "unrouted_shadow_only".
func (c *Cache) RecordShadowAndTrace(ev model.TelemetryEvent, matchedSinks []string, routeStatus string) {
	deviceID := strings.TrimSpace(ev.DeviceID)
	if deviceID == "" {
		return
	}
	ts := ev.RecvTS
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	cleanFields := cloneTelemetryFields(ev.Fields)
	sinksCopy := make([]string, len(matchedSinks))
	copy(sinksCopy, matchedSinks)

	_, isRegistered := c.GetDevice(deviceID)

	localPGPersisted := routeStatus == "local_pg_only" || routeStatus == "local_pg_and_routed" || routeStatus == "legacy_persisted"
	trace := model.MessageTrace{
		DeviceID:         deviceID,
		ProductID:        ev.ProductID,
		Protocol:         ev.Protocol,
		Topic:            ev.Topic,
		DedupKey:         ev.DedupKey,
		DeviceTS:         ev.DeviceTS,
		RecvTS:           ts,
		Fields:           cloneAnyMap(cleanFields),
		MatchedSinks:     sinksCopy,
		LocalPGPersisted: localPGPersisted,
		RouteStatus:      routeStatus,
	}

	maxPerShard := c.maxShadowPerShard
	if maxPerShard <= 0 {
		maxPerShard = (maxCachedShadowDevices + shadowShardCount - 1) / shadowShardCount
	}

	sh := &c.shadowShards[shadowShardIdx(deviceID)]
	var evictedID string

	sh.mu.Lock()
	sh.ensureInitLocked()
	shadow, hasShadow := sh.shadows[deviceID]
	if !hasShadow {
		if len(sh.shadows) >= maxPerShard {
			evictedID = evictOldestShadowLocked(sh, isRegistered)
		}
		shadow = make(map[string]any, len(cleanFields))
	}
	curTS, hasTS := sh.shadowUpdated[deviceID]
	isOutOfOrder := hasTS && !curTS.IsZero() && ts.Before(curTS)
	for k, v := range cleanFields {
		if isOutOfOrder {
			if _, exists := shadow[k]; exists {
				continue
			}
		}
		shadow[k] = cloneAnyValue(v)
	}
	sh.shadows[deviceID] = shadow
	if !isOutOfOrder {
		sh.shadowUpdated[deviceID] = ts
	}
	sh.registered[deviceID] = isRegistered

	ring := sh.deviceTraces[deviceID]
	if ring == nil {
		ring = newTraceRing(maxDeviceTraces)
		sh.deviceTraces[deviceID] = ring
	}
	ring.push(trace)

	if len(matchedSinks) == 0 && routeStatus == "unrouted_shadow_only" {
		if curUnr, exists := sh.unroutedDevices[deviceID]; !exists {
			if len(sh.unroutedDevices) >= maxPerShard {
				evictOldestUnroutedLocked(sh)
			}
			sh.unroutedDevices[deviceID] = ts
		} else if ts.After(curUnr) {
			sh.unroutedDevices[deviceID] = ts
		}
	} else {
		delete(sh.unroutedDevices, deviceID)
	}
	sh.mu.Unlock()

	// Accumulate only delta fields since the last flush so multi-instance partial reports
	// merge cleanly in PostgreSQL via JSONB || without clobbering keys from peer replicas.
	c.shadowMu.Lock()
	if evictedID != "" {
		delete(c.dirtyShadows, evictedID)
	}
	cur := c.dirtyShadows[deviceID]
	if cur.Reported == nil {
		cur.Reported = make(map[string]any, len(cleanFields))
	}
	dirtyOutOfOrder := !cur.UpdatedAt.IsZero() && ts.Before(cur.UpdatedAt)
	for k, v := range cleanFields {
		if dirtyOutOfOrder {
			if _, exists := cur.Reported[k]; exists {
				continue
			}
		}
		cur.Reported[k] = cloneAnyValue(v)
	}
	cur.DeviceID = deviceID
	if !dirtyOutOfOrder {
		cur.UpdatedAt = ts
	}
	c.dirtyShadows[deviceID] = cur
	c.shadowMu.Unlock()

	c.globalTraceMu.Lock()
	if c.globalTraceRing == nil {
		c.globalTraceRing = newTraceRing(maxGlobalTraces)
	}
	c.globalTraceRing.push(trace)
	c.globalTraceMu.Unlock()
}

func evictOldestShadowLocked(sh *shadowShard, preferUnregistered bool) string {
	var victimUnreg, victimAny string
	var oldestUnreg, oldestAny time.Time
	for id, ts := range sh.shadowUpdated {
		if !sh.registered[id] && (victimUnreg == "" || ts.Before(oldestUnreg)) {
			victimUnreg = id
			oldestUnreg = ts
		}
		if victimAny == "" || ts.Before(oldestAny) {
			victimAny = id
			oldestAny = ts
		}
	}
	victim := victimUnreg
	if victim == "" && !preferUnregistered {
		return ""
	}
	if victim == "" {
		victim = victimAny
	}
	if victim != "" {
		delete(sh.shadows, victim)
		delete(sh.shadowUpdated, victim)
		delete(sh.registered, victim)
		delete(sh.deviceTraces, victim)
		delete(sh.unroutedDevices, victim)
	}
	return victim
}

func evictOldestUnroutedLocked(sh *shadowShard) {
	var victim string
	var oldest time.Time
	for id, ts := range sh.unroutedDevices {
		if victim == "" || ts.Before(oldest) {
			victim = id
			oldest = ts
		}
	}
	if victim != "" {
		delete(sh.unroutedDevices, victim)
	}
}

// GetDeviceShadow returns a deep copy of the device's reported shadow and its last update time.
func (c *Cache) GetDeviceShadow(deviceID string) (map[string]any, *time.Time) {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return map[string]any{}, nil
	}
	sh := &c.shadowShards[shadowShardIdx(deviceID)]
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	reported := cloneAnyMap(sh.shadows[deviceID])
	if ts, ok := sh.shadowUpdated[deviceID]; ok && !ts.IsZero() {
		cp := ts
		return reported, &cp
	}
	return reported, nil
}

// GetDeviceShadowDirty returns a deep copy of ONLY unflushed delta shadow fields
// (merging any in-flight flush batch with newer dirty deltas) and update timestamp for deviceID,
// or (nil, nil) if no unflushed delta is buffered.
func (c *Cache) GetDeviceShadowDirty(deviceID string) (map[string]any, *time.Time) {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return nil, nil
	}
	c.shadowMu.RLock()
	inFlight, hasInFlight := c.inFlightShadows[deviceID]
	dirty, hasDirty := c.dirtyShadows[deviceID]

	hasIF := hasInFlight && len(inFlight.Reported) > 0
	hasDY := hasDirty && len(dirty.Reported) > 0
	if !hasIF && !hasDY {
		c.shadowMu.RUnlock()
		return nil, nil
	}

	merged := make(map[string]any)
	var maxTS time.Time
	applyUpdate := func(u DeviceShadowUpdate) {
		for k, v := range u.Reported {
			merged[k] = cloneAnyValue(v)
		}
		if !u.UpdatedAt.IsZero() && (maxTS.IsZero() || u.UpdatedAt.After(maxTS)) {
			maxTS = u.UpdatedAt
		}
	}

	switch {
	case hasIF && hasDY:
		if dirty.UpdatedAt.Before(inFlight.UpdatedAt) {
			applyUpdate(dirty)
			applyUpdate(inFlight)
		} else {
			applyUpdate(inFlight)
			applyUpdate(dirty)
		}
	case hasIF:
		applyUpdate(inFlight)
	default:
		applyUpdate(dirty)
	}
	c.shadowMu.RUnlock()

	if len(merged) == 0 {
		return nil, nil
	}
	var tsPtr *time.Time
	if !maxTS.IsZero() {
		ts := maxTS
		tsPtr = &ts
	}
	return merged, tsPtr
}

// GetDeviceTraces returns up to limit (max 20) recent traces for deviceID, newest first.
func (c *Cache) GetDeviceTraces(deviceID string, limit int) []model.MessageTrace {
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return []model.MessageTrace{}
	}
	if limit <= 0 || limit > maxDeviceTraces {
		limit = maxDeviceTraces
	}
	sh := &c.shadowShards[shadowShardIdx(deviceID)]
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	return sh.deviceTraces[deviceID].latest(limit)
}

// GetRecentTraces returns recent traces for deviceID if non-empty, or up to limit (max 100) global traces.
func (c *Cache) GetRecentTraces(deviceID string, limit int) []model.MessageTrace {
	if strings.TrimSpace(deviceID) != "" {
		return c.GetDeviceTraces(deviceID, limit)
	}
	if limit <= 0 || limit > maxGlobalTraces {
		limit = maxGlobalTraces
	}
	c.globalTraceMu.RLock()
	defer c.globalTraceMu.RUnlock()

	return c.globalTraceRing.latest(limit)
}

// UnroutedDeviceIDs prunes stale unrouted entries, re-evaluates live routing rules for each
// remaining device (removing any that now match an enabled sink), and returns sorted IDs.
func (c *Cache) UnroutedDeviceIDs() []string {
	ttl := c.offlineTimeout
	if ttl < 30*time.Minute {
		ttl = 30 * time.Minute
	}
	cutoff := time.Now().UTC().Add(-ttl)

	snap := make(map[string]time.Time)
	for i := range c.shadowShards {
		sh := &c.shadowShards[i]
		sh.mu.RLock()
		for id, ts := range sh.unroutedDevices {
			snap[id] = ts
		}
		sh.mu.RUnlock()
	}

	if len(snap) == 0 {
		return []string{}
	}

	toRemove := make(map[int][]string)
	toRemoveTS := make(map[string]time.Time)
	active := make([]string, 0, len(snap))
	for devID, ts := range snap {
		if ts.Before(cutoff) {
			idx := shadowShardIdx(devID)
			toRemove[idx] = append(toRemove[idx], devID)
			toRemoveTS[devID] = ts
			continue
		}
		probe := model.TelemetryEvent{DeviceID: devID}
		if dev, ok := c.GetDevice(devID); ok {
			probe.ProductID = dev.ProductID
			probe.Protocol = dev.Protocol
		}
		if c.ForceLocalPG() {
			idx := shadowShardIdx(devID)
			toRemove[idx] = append(toRemove[idx], devID)
			toRemoveTS[devID] = ts
			continue
		}
		if prod := c.ResolveProduct(probe.ProductID, probe.Protocol, ""); prod != nil && prod.LocalPGEnabled {
			idx := shadowShardIdx(devID)
			toRemove[idx] = append(toRemove[idx], devID)
			toRemoveTS[devID] = ts
			continue
		}
		if len(c.MatchExternalSinks(probe, false)) > 0 {
			idx := shadowShardIdx(devID)
			toRemove[idx] = append(toRemove[idx], devID)
			toRemoveTS[devID] = ts
			continue
		}
		active = append(active, devID)
	}

	for idx, devIDs := range toRemove {
		sh := &c.shadowShards[idx]
		sh.mu.Lock()
		for _, devID := range devIDs {
			ts := toRemoveTS[devID]
			if cur, exists := sh.unroutedDevices[devID]; exists && cur.Equal(ts) {
				delete(sh.unroutedDevices, devID)
			}
		}
		sh.mu.Unlock()
	}

	sort.Strings(active)
	return active
}

// GetObservedPropertiesByProduct aggregates unmodeled telemetry keys observed across
// device shadows, recent traces, and product candidate fields for productID.
func (c *Cache) GetObservedPropertiesByProduct(productID string) []model.ObservedProperty {
	productID = strings.TrimSpace(productID)
	if productID == "" {
		return []model.ObservedProperty{}
	}

	prod, hasProd := c.GetProduct(productID)
	modeled := make(map[string]bool)
	if hasProd {
		for _, prop := range prod.Properties {
			modeled[prop.Identifier] = true
		}
	}

	devByShard := make(map[int][]string)
	observed := make(map[string]model.ObservedProperty)

	record := func(ident string, sample any, inferred string, ts time.Time) {
		ident = strings.TrimSpace(ident)
		if ident == "" || !ValidPropertyIdent(ident) || IsReservedColumn(ident) || modeled[ident] {
			return
		}
		if inferred == "" {
			inferred = InferPropertyDataType(sample)
		} else if norm, ok := NormalizePropertyDataType(inferred); ok {
			inferred = norm
		} else {
			inferred = InferPropertyDataType(sample)
		}

		cur, exists := observed[ident]
		if !exists {
			observed[ident] = model.ObservedProperty{
				Identifier:   ident,
				InferredType: inferred,
				SampleValue:  cloneAnyValue(sample),
				LastSeen:     ts,
			}
			return
		}
		if !ts.IsZero() && (cur.LastSeen.IsZero() || !ts.Before(cur.LastSeen)) {
			cur.LastSeen = ts
			if sample != nil {
				cur.SampleValue = cloneAnyValue(sample)
				cur.InferredType = inferred
			}
		} else if cur.SampleValue == nil && sample != nil {
			cur.SampleValue = cloneAnyValue(sample)
			cur.InferredType = inferred
		}
		observed[ident] = cur
	}

	c.mu.RLock()
	for _, d := range c.devices {
		if d.ProductID != productID {
			continue
		}
		idx := shadowShardIdx(d.ID)
		devByShard[idx] = append(devByShard[idx], d.ID)
		var ts time.Time
		if d.ShadowUpdatedAt != nil {
			ts = *d.ShadowUpdatedAt
		}
		for k, v := range d.ShadowReported {
			record(k, v, "", ts)
		}
	}
	c.mu.RUnlock()

	for idx, devIDs := range devByShard {
		sh := &c.shadowShards[idx]
		sh.mu.RLock()
		for _, devID := range devIDs {
			shTS := sh.shadowUpdated[devID]
			for k, v := range sh.shadows[devID] {
				record(k, v, "", shTS)
			}
			for _, tr := range sh.deviceTraces[devID].allRaw() {
				for k, v := range tr.Fields {
					record(k, v, "", tr.RecvTS)
				}
			}
		}
		sh.mu.RUnlock()
	}

	c.globalTraceMu.RLock()
	for _, tr := range c.globalTraceRing.allRaw() {
		if tr.ProductID != productID {
			continue
		}
		for k, v := range tr.Fields {
			record(k, v, "", tr.RecvTS)
		}
	}
	c.globalTraceMu.RUnlock()

	if hasProd {
		for _, cf := range prod.CandidateFields {
			record(cf.Name, cf.SampleValue, cf.InferredType, cf.LastSeen)
		}
	}

	if len(observed) == 0 {
		return []model.ObservedProperty{}
	}
	keys := make([]string, 0, len(observed))
	for k := range observed {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]model.ObservedProperty, 0, len(keys))
	for _, k := range keys {
		out = append(out, observed[k])
	}
	return out
}

// UnroutedDevicesCount returns the number of active unrouted devices after live route re-evaluation.
func (c *Cache) UnroutedDevicesCount() int {
	return len(c.UnroutedDeviceIDs())
}

// HasEnabledSinkType reports whether at least one enabled sink matches sinkType
// (case-insensitive, treating pg_local_wide / pg_local / local_pg as equivalent).
func (c *Cache) HasEnabledSinkType(sinkType string) bool {
	target := normalizeSinkTypeFamily(sinkType)
	if target == "" {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, sk := range c.sinks {
		if !sk.Enabled {
			continue
		}
		if normalizeSinkTypeFamily(sk.Type) == target {
			return true
		}
	}
	return false
}

// IsLocalPGWideSinkType reports whether sinkType belongs to the deprecated pg_local_wide family.
func IsLocalPGWideSinkType(t string) bool {
	return normalizeSinkTypeFamily(t) == "pg_local_wide"
}

func normalizeSinkTypeFamily(t string) string {
	norm := strings.ToLower(strings.TrimSpace(t))
	switch norm {
	case "pg_local_wide", "pg_local", "local_pg":
		return "pg_local_wide"
	default:
		return norm
	}
}

func cloneTelemetryFields(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		if IsReservedColumn(k) {
			continue
		}
		out[k] = cloneAnyValue(v)
	}
	return out
}

func cloneAnyMap(src map[string]any) map[string]any {
	if len(src) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = cloneAnyValue(v)
	}
	return out
}

func cloneAnyValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		return cloneAnyMap(val)
	case []any:
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = cloneAnyValue(item)
		}
		return cp
	default:
		return val
	}
}
