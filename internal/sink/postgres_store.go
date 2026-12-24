package sink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"iot-hub/internal/model"
	"iot-hub/internal/store"
)

// ErrBacklogExceeded is returned when an external sink reaches MaxBacklogCount and OverflowPolicy == "reject".
var ErrBacklogExceeded = errors.New("sink outbox backlog limit exceeded")

const backlogCacheTTL = 2 * time.Second

// BatchItemInput preserves caller-level atomicity boundaries inside a merged ingest batch.
type BatchItemInput struct {
	Events []model.TelemetryEvent
}

// BatchItemResult reports the exact synchronous outcome for a single BatchItemInput.
type BatchItemResult struct {
	Result model.IngestResult
	Err    error
}

// PersistSummary summarizes the outcome of a unified transactional storage/routing batch.
type PersistSummary struct {
	Persisted        int
	DedupSkipped     int
	OutboxQueued     int
	OutboxDeadLetter int
	Routed           int
	Unrouted         int
	RejectedBacklog  int
	RejectedPersist  int
	PerEventNew      []bool
	PerEventRouted   []bool
	PerEventSinks    [][]string
	MatchedSinks     []string
	ItemResults      []BatchItemResult
}

type sinkBacklogEntry struct {
	est           int64
	updatedAt     time.Time
	valid         bool
	epoch         uint64
	inFlightDelta int64
}

type mode0Cache interface {
	GetDevice(id string) (*model.Device, bool)
	ResolveProduct(productID, protocol, tableName string) *model.Product
	MatchExternalSinks(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink
	TouchDevice(deviceID string, seenAt time.Time)
	RecordShadowAndTrace(ev model.TelemetryEvent, matchedSinks []string, routeStatus string)
}

type tableFlightCall struct {
	done chan struct{}
	err  error
}

type tableSingleflight struct {
	mu    sync.Mutex
	calls map[string]*tableFlightCall
}

func (g *tableSingleflight) Do(ctx context.Context, key string, fn func(context.Context) error) error {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*tableFlightCall)
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c := &tableFlightCall{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			c.err = fmt.Errorf("ensure table panic: %v", r)
		}
		g.mu.Lock()
		delete(g.calls, key)
		g.mu.Unlock()
		close(c.done)
	}()

	c.err = fn(ctx)
	return c.err
}

// PostgresStore manages unified product-level PostgreSQL wide-table persistence and decoupled outbox routing.
type PostgresStore struct {
	pool  *pgxpool.Pool
	store *store.Store
	cache *store.Cache
	mode0 mode0Cache

	ensuredTables sync.Map // tableName -> true
	tableFlight   tableSingleflight
	ensureTableFn func(ctx context.Context, prod model.Product) error

	backlogMu    sync.Mutex
	backlogCache map[string]sinkBacklogEntry
	backlogEpoch map[string]uint64
	globalEpoch  uint64

	candMu                   sync.Mutex
	pendingCand              map[string]map[string]model.CandidateField
	knownCandidates          map[string]map[string]string
	knownCandTables          map[string]string
	mergeCandidatesFn        func(ctx context.Context, productID string, observed []model.CandidateField) error
	mergeCandidatesChangedFn func(ctx context.Context, productID string, observed []model.CandidateField) (bool, error)

	hookMu           sync.RWMutex
	onOutboxEnqueued func([]string)
}

// NewPostgresStore creates a PostgresStore backed by the primary pool, metadata store, and hot cache.
func NewPostgresStore(pool *pgxpool.Pool, st *store.Store, cache *store.Cache) *PostgresStore {
	ps := &PostgresStore{
		pool:            pool,
		store:           st,
		cache:           cache,
		backlogCache:    make(map[string]sinkBacklogEntry),
		backlogEpoch:    make(map[string]uint64),
		pendingCand:     make(map[string]map[string]model.CandidateField),
		knownCandidates: make(map[string]map[string]string),
		knownCandTables: make(map[string]string),
	}
	if cache != nil {
		ps.mode0 = cache
		for _, p := range cache.Products() {
			if p.HasLocalTable && p.TableName != "" {
				ps.ensuredTables.Store(p.TableName, true)
			}
		}
	}
	return ps
}

// SetOnOutboxEnqueued registers a post-commit hook invoked with sink IDs that received new pending outbox rows.
func (ps *PostgresStore) SetOnOutboxEnqueued(fn func([]string)) {
	ps.hookMu.Lock()
	ps.onOutboxEnqueued = fn
	ps.hookMu.Unlock()
}

func (ps *PostgresStore) notifyOutboxEnqueued(perSinkPending map[string]int) {
	if len(perSinkPending) == 0 {
		return
	}
	ps.hookMu.RLock()
	fn := ps.onOutboxEnqueued
	ps.hookMu.RUnlock()
	if fn == nil {
		return
	}
	sinkIDs := make([]string, 0, len(perSinkPending))
	for sid, cnt := range perSinkPending {
		if cnt > 0 {
			sinkIDs = append(sinkIDs, sid)
		}
	}
	if len(sinkIDs) == 0 {
		return
	}
	sort.Strings(sinkIDs)
	fn(sinkIDs)
}

// Ping verifies PostgreSQL pool connectivity.
func (ps *PostgresStore) Ping(ctx context.Context) error {
	if ps.pool == nil {
		return errors.New("nil pgxpool")
	}
	return ps.pool.Ping(ctx)
}

// InvalidateEnsuredTable removes tableName from the ensured-table cache (or clears all entries when tableName is empty),
// and invalidates any cached candidate-field deduplication state for that table.
func (ps *PostgresStore) InvalidateEnsuredTable(tableName string) {
	if t := strings.TrimSpace(tableName); t != "" {
		ps.ensuredTables.Delete(t)
		ps.candMu.Lock()
		for pid, tbl := range ps.knownCandTables {
			if tbl == t {
				delete(ps.knownCandidates, pid)
				delete(ps.knownCandTables, pid)
			}
		}
		ps.candMu.Unlock()
		return
	}
	ps.ensuredTables.Range(func(k, _ any) bool {
		ps.ensuredTables.Delete(k)
		return true
	})
	ps.candMu.Lock()
	ps.knownCandidates = make(map[string]map[string]string)
	ps.knownCandTables = make(map[string]string)
	ps.candMu.Unlock()
}

// AdjustSinkBacklog applies a post-commit or post-delivery delta to the in-memory sink backlog estimate.
func (ps *PostgresStore) AdjustSinkBacklog(sinkID string, delta int64) {
	sinkID = strings.TrimSpace(sinkID)
	if sinkID == "" || delta == 0 {
		return
	}
	ps.backlogMu.Lock()
	if entry, ok := ps.backlogCache[sinkID]; ok {
		entry.inFlightDelta += delta
		if entry.valid {
			entry.est += delta
			if entry.est < 0 {
				entry.est = 0
			}
		}
		ps.backlogCache[sinkID] = entry
	}
	ps.backlogMu.Unlock()
}

// InvalidateSinkBacklog drops cached backlog estimates for sinkID (or all sinks when sinkID is empty).
func (ps *PostgresStore) InvalidateSinkBacklog(sinkID string) {
	sinkID = strings.TrimSpace(sinkID)
	ps.backlogMu.Lock()
	if ps.backlogEpoch == nil {
		ps.backlogEpoch = make(map[string]uint64)
	}
	if sinkID == "" {
		ps.globalEpoch++
		ps.backlogCache = make(map[string]sinkBacklogEntry)
		ps.backlogEpoch = make(map[string]uint64)
	} else {
		ps.backlogEpoch[sinkID]++
		delete(ps.backlogCache, sinkID)
	}
	ps.backlogMu.Unlock()
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (ps *PostgresStore) queryBoundedSinkBacklog(ctx context.Context, q rowQuerier, sinkID string, limit int64) (int64, error) {
	var cnt int64
	err := q.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT 1
			FROM sys_outbox
			WHERE sink_id = $1 AND status IN ('pending', 'processing', 'retrying')
			LIMIT $2
		) t`, sinkID, limit).Scan(&cnt)
	return cnt, err
}

func (ps *PostgresStore) getSinkBacklog(ctx context.Context, q rowQuerier, sk model.Sink, batchNeed int64, now time.Time) (int64, error) {
	if sk.MaxBacklogCount <= 0 {
		return 0, nil
	}

	ps.backlogMu.Lock()
	if ps.backlogCache == nil {
		ps.backlogCache = make(map[string]sinkBacklogEntry)
	}
	if ps.backlogEpoch == nil {
		ps.backlogEpoch = make(map[string]uint64)
	}
	entry, has := ps.backlogCache[sk.ID]
	startGlobalEpoch := ps.globalEpoch
	startSinkEpoch := ps.backlogEpoch[sk.ID]
	threshold := rejectGateThreshold(sk.MaxBacklogCount)
	if has && entry.valid && now.Sub(entry.updatedAt) < backlogCacheTTL &&
		sk.MaxBacklogCount > 20 &&
		entry.est < threshold &&
		entry.est+batchNeed < threshold {
		est := entry.est
		ps.backlogMu.Unlock()
		return est, nil
	}
	// Reset inFlightDelta under lock before launching DB probe so concurrent AdjustSinkBacklog
	// deltas arriving during the query are folded cleanly instead of lost.
	entry.inFlightDelta = 0
	entry.epoch = startSinkEpoch
	ps.backlogCache[sk.ID] = entry
	ps.backlogMu.Unlock()

	cnt, err := ps.queryBoundedSinkBacklog(ctx, q, sk.ID, sk.MaxBacklogCount)
	if err != nil {
		return 0, err
	}

	ps.backlogMu.Lock()
	curGlobal := ps.globalEpoch
	curSink := ps.backlogEpoch[sk.ID]
	curEntry, stillPresent := ps.backlogCache[sk.ID]
	if curGlobal == startGlobalEpoch && curSink == startSinkEpoch && stillPresent {
		adj := cnt + curEntry.inFlightDelta
		if adj < 0 {
			adj = 0
		}
		ps.backlogCache[sk.ID] = sinkBacklogEntry{
			est:       adj,
			updatedAt: now,
			valid:     true,
			epoch:     curSink,
		}
		ps.backlogMu.Unlock()
		return adj, nil
	}
	ps.backlogMu.Unlock()
	return cnt, nil
}

func (ps *PostgresStore) ensureProductTable(ctx context.Context, prod *model.Product) error {
	if prod == nil {
		return errors.New("nil product")
	}
	if prod.HasLocalTable {
		ps.ensuredTables.Store(prod.TableName, true)
		return nil
	}
	if _, ok := ps.ensuredTables.Load(prod.TableName); ok {
		return nil
	}
	if ps.ensureTableFn == nil && ps.store == nil {
		return errors.New("nil store")
	}
	return ps.tableFlight.Do(ctx, prod.TableName, func(flightCtx context.Context) error {
		if _, ok := ps.ensuredTables.Load(prod.TableName); ok {
			return nil
		}
		var err error
		if ps.ensureTableFn != nil {
			err = ps.ensureTableFn(flightCtx, *prod)
		} else {
			err = ps.store.EnsureProductTable(flightCtx, *prod)
		}
		if err != nil {
			return err
		}
		ps.ensuredTables.Store(prod.TableName, true)
		if ps.cache != nil && prod.ID != "" {
			ps.cache.MarkProductLocalTableExists(prod.ID)
		}
		return nil
	})
}

// StartCandidateFlusher periodically flushes observed unknown JSONB keys to sys_products.candidate_fields
// in the background, completely decoupled from the ingest hot path.
func (ps *PostgresStore) StartCandidateFlusher(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			ps.flushCandidates(flushCtx)
			cancel()
			return
		case <-ticker.C:
			ps.flushCandidates(ctx)
		}
	}
}

func candidateMatchesProduct(cands []model.CandidateField, name, inferredType string) bool {
	wantType := strings.TrimSpace(inferredType)
	for _, cf := range cands {
		if cf.Name != name {
			continue
		}
		curType := strings.TrimSpace(cf.InferredType)
		if strings.EqualFold(curType, wantType) || strings.EqualFold(curType, "TEXT") {
			return true
		}
		if strings.EqualFold(curType, "DOUBLE PRECISION") && strings.EqualFold(wantType, "BIGINT") {
			return true
		}
		return false
	}
	return false
}

func candidateExistsInProduct(cands []model.CandidateField, name string) bool {
	for _, cf := range cands {
		if cf.Name == name {
			return true
		}
	}
	return false
}

func (ps *PostgresStore) queueCandidateFields(prod *model.Product, observed []model.CandidateField) {
	if prod == nil || len(observed) == 0 || prod.ID == "" {
		return
	}
	productID := prod.ID
	candCapReached := len(prod.CandidateFields) >= 200

	ps.candMu.Lock()
	defer ps.candMu.Unlock()

	known := ps.knownCandidates[productID]
	var byField map[string]model.CandidateField
	for _, obs := range observed {
		if candidateMatchesProduct(prod.CandidateFields, obs.Name, obs.InferredType) {
			continue
		}
		if candCapReached && !candidateExistsInProduct(prod.CandidateFields, obs.Name) {
			continue
		}
		if known != nil {
			if kt, ok := known[obs.Name]; ok && strings.EqualFold(strings.TrimSpace(kt), strings.TrimSpace(obs.InferredType)) {
				continue
			}
		}
		if byField == nil {
			if ps.pendingCand == nil {
				ps.pendingCand = make(map[string]map[string]model.CandidateField)
			}
			var ok bool
			byField, ok = ps.pendingCand[productID]
			if !ok {
				byField = make(map[string]model.CandidateField)
				ps.pendingCand[productID] = byField
			}
			if ps.knownCandTables == nil {
				ps.knownCandTables = make(map[string]string)
			}
			if prod.TableName != "" {
				ps.knownCandTables[productID] = prod.TableName
			}
		}
		if existing, exists := byField[obs.Name]; exists {
			existing.SeenCount += obs.SeenCount
			if obs.LastSeen.After(existing.LastSeen) {
				existing.LastSeen = obs.LastSeen
			}
			if obs.SampleValue != nil {
				existing.SampleValue = obs.SampleValue
			}
			if existing.Unit == "" && obs.Unit != "" {
				existing.Unit = obs.Unit
			}
			byField[obs.Name] = existing
		} else if len(byField) < 500 {
			byField[obs.Name] = obs
		}
	}
}

func (ps *PostgresStore) flushCandidates(ctx context.Context) {
	ps.candMu.Lock()
	if len(ps.pendingCand) == 0 {
		ps.candMu.Unlock()
		return
	}
	snapshot := ps.pendingCand
	ps.pendingCand = make(map[string]map[string]model.CandidateField)
	ps.candMu.Unlock()

	if ps.mergeCandidatesChangedFn == nil && ps.mergeCandidatesFn == nil && ps.store == nil {
		return
	}
	updatedAny := false
	for productID, fieldMap := range snapshot {
		list := make([]model.CandidateField, 0, len(fieldMap))
		for _, cf := range fieldMap {
			list = append(list, cf)
		}
		sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
		var changed bool
		var err error
		if ps.mergeCandidatesChangedFn != nil {
			changed, err = ps.mergeCandidatesChangedFn(ctx, productID, list)
		} else if ps.mergeCandidatesFn != nil {
			err = ps.mergeCandidatesFn(ctx, productID, list)
			changed = err == nil
		} else {
			changed, err = ps.store.MergeCandidateFieldsChanged(ctx, productID, list)
		}
		if err != nil {
			slog.Warn("flush candidate fields failed", "product_id", productID, "err", err)
			continue
		}
		ps.candMu.Lock()
		if ps.knownCandidates == nil {
			ps.knownCandidates = make(map[string]map[string]string)
		}
		known, ok := ps.knownCandidates[productID]
		if !ok {
			known = make(map[string]string, len(list))
			ps.knownCandidates[productID] = known
		}
		for _, cf := range list {
			if _, exists := known[cf.Name]; exists || len(known) < 500 {
				known[cf.Name] = cf.InferredType
			}
		}
		ps.candMu.Unlock()
		if changed {
			updatedAny = true
		}
	}
	if updatedAny && ps.cache != nil {
		_ = ps.cache.ReloadProducts(ctx)
	}
}

type wideInsertKey struct {
	dedupKey string
	tsMicro  int64
}

type preparedEvent struct {
	index    int
	event    model.TelemetryEvent
	product  *model.Product
	fixedVal []any
	extraRaw []byte
	cands    []model.CandidateField
}

type classifiedEvent struct {
	idx         int
	itemIdx     int
	event       model.TelemetryEvent
	product     *model.Product
	wantLocalPG bool
	extSinks    []model.Sink
	extSinkIDs  []string
	mode        int // 0=shadow_only, 1=local_only, 2=external_only, 3=dual
	routeStatus string
	fixedVal    []any
	extraRaw    []byte
	cands       []model.CandidateField
}

type outboxEventItem struct {
	eventIdx int
	event    model.TelemetryEvent
}

type outboxSinkGroup struct {
	sink  model.Sink
	items []outboxEventItem
}

type outboxEnqueueResult struct {
	queued                int
	deadLetter            int
	dedupSkipped          int
	eventHasNew           []bool
	perEventQueued        []int
	perEventDeadLetter    []int
	perSinkPendingQueued  map[string]int
}

func (ps *PostgresStore) normalizeEvent(ev model.TelemetryEvent, now time.Time) (model.TelemetryEvent, *model.Product, error) {
	if ps.cache == nil {
		return ps.normalizeEventWithLookup(ev, now, nil)
	}
	return ps.normalizeEventWithLookup(ev, now, ps.cache)
}

func (ps *PostgresStore) normalizeEventWithLookup(ev model.TelemetryEvent, now time.Time, lookup mode0Cache) (model.TelemetryEvent, *model.Product, error) {
	if ev.RecvTS.IsZero() {
		ev.RecvTS = now
	}
	ev.RecvTS = ev.RecvTS.UTC().Truncate(time.Microsecond)
	if ev.DeviceTS.IsZero() {
		ev.DeviceTS = ev.RecvTS
	}
	ev.DeviceTS = ev.DeviceTS.UTC().Truncate(time.Microsecond)

	if ev.ProductID == "" && ev.DeviceID != "" && lookup != nil {
		if dev, ok := lookup.GetDevice(ev.DeviceID); ok && dev.ProductID != "" {
			ev.ProductID = dev.ProductID
		}
	}
	var prod *model.Product
	if lookup != nil {
		prod = lookup.ResolveProduct(ev.ProductID, ev.Protocol, ev.TableName)
	} else {
		prod = fallbackProduct()
	}
	if !store.ValidIdent(prod.TableName) {
		return ev, nil, fmt.Errorf("invalid product table name %q", prod.TableName)
	}

	ev.ProductID = prod.ID
	ev.TableName = prod.TableName
	if ev.Protocol == "" {
		ev.Protocol = "unknown"
	} else if len(ev.Protocol) > 32 {
		ev.Protocol = ev.Protocol[:32]
	}
	if ev.DedupKey == "" {
		ev.DedupKey = computeFallbackDedupKey(ev)
	} else if len(ev.DedupKey) > 64 {
		sum := sha256.Sum256([]byte(ev.DedupKey))
		ev.DedupKey = hex.EncodeToString(sum[:])
	}
	return ev, prod, nil
}

func (ps *PostgresStore) prepareWideEvents(events []model.TelemetryEvent, now time.Time) ([]preparedEvent, map[string][]int, []string, error) {
	prepared := make([]preparedEvent, len(events))
	byTable := make(map[string][]int)
	var tableOrder []string

	for i, rawEv := range events {
		ev, prod, err := ps.normalizeEvent(rawEv, now)
		if err != nil {
			return nil, nil, nil, err
		}
		fixedVals, extraRaw, cands := splitEventFields(ev, prod, now)
		prepared[i] = preparedEvent{
			index:    i,
			event:    ev,
			product:  prod,
			fixedVal: fixedVals,
			extraRaw: extraRaw,
			cands:    cands,
		}
		if _, exists := byTable[prod.TableName]; !exists {
			tableOrder = append(tableOrder, prod.TableName)
		}
		byTable[prod.TableName] = append(byTable[prod.TableName], i)
	}
	return prepared, byTable, tableOrder, nil
}

func buildWideTableInsertSQL(tableName string, validFixedCols []model.FixedColumn, fixedTypes []string) string {
	sysCols := []string{"device_id", "device_ts", "recv_ts", "protocol", "dedup_key"}
	colNames := make([]string, 0, 6+len(validFixedCols))
	selectCols := make([]string, 0, 6+len(validFixedCols))
	unnestExprs := []string{"$1::varchar[]", "$2::timestamptz[]", "$3::timestamptz[]", "$4::varchar[]", "$5::varchar[]"}

	for _, col := range sysCols {
		colNames = append(colNames, pgx.Identifier{col}.Sanitize())
		selectCols = append(selectCols, pgx.Identifier{"t", col}.Sanitize())
	}

	argIdx := 6
	for c, fc := range validFixedCols {
		colNames = append(colNames, pgx.Identifier{fc.Name}.Sanitize())
		selectCols = append(selectCols, pgx.Identifier{"t", fc.Name}.Sanitize())
		switch fixedTypes[c] {
		case "DOUBLE PRECISION":
			unnestExprs = append(unnestExprs, "$"+strconv.Itoa(argIdx)+"::double precision[]")
		case "BIGINT":
			unnestExprs = append(unnestExprs, "$"+strconv.Itoa(argIdx)+"::bigint[]")
		case "BOOLEAN":
			unnestExprs = append(unnestExprs, "$"+strconv.Itoa(argIdx)+"::boolean[]")
		default:
			unnestExprs = append(unnestExprs, "$"+strconv.Itoa(argIdx)+"::text[]")
		}
		argIdx++
	}

	colNames = append(colNames, pgx.Identifier{"extra"}.Sanitize())
	selectCols = append(selectCols, pgx.Identifier{"t", "extra"}.Sanitize()+"::jsonb")
	unnestExprs = append(unnestExprs, "$"+strconv.Itoa(argIdx)+"::text[]")

	colList := strings.Join(colNames, ", ")
	return fmt.Sprintf(
		`INSERT INTO %s (%s) SELECT %s FROM UNNEST(%s) AS %s(%s) ON CONFLICT (%s, %s) DO NOTHING RETURNING %s, %s`,
		pgx.Identifier{tableName}.Sanitize(),
		colList,
		strings.Join(selectCols, ", "),
		strings.Join(unnestExprs, ", "),
		pgx.Identifier{"t"}.Sanitize(),
		colList,
		pgx.Identifier{"dedup_key"}.Sanitize(),
		pgx.Identifier{"device_ts"}.Sanitize(),
		pgx.Identifier{"dedup_key"}.Sanitize(),
		pgx.Identifier{"device_ts"}.Sanitize(),
	)
}

func shouldPreQueryOutboxDedup(sk model.Sink, currentBacklog int64, batchLen int) bool {
	return sk.MaxBacklogCount > 0 && currentBacklog+int64(batchLen) > sk.MaxBacklogCount
}

func insertWideTablesInTx(
	ctx context.Context,
	tx pgx.Tx,
	prepared []preparedEvent,
	byTable map[string][]int,
	tableOrder []string,
) (persisted int, dedupSkipped int, perEventNew []bool, newlyPersisted []int, err error) {
	perEventNew = make([]bool, len(prepared))

	for _, tableName := range tableOrder {
		indices := byTable[tableName]
		nRows := len(indices)
		prod := prepared[indices[0]].product

		validFixedCols := make([]model.FixedColumn, 0, len(prod.FixedColumns))
		for _, fc := range prod.FixedColumns {
			if store.ValidIdent(fc.Name) && !store.IsReservedColumn(fc.Name) {
				validFixedCols = append(validFixedCols, fc)
			}
		}

		deviceIDs := make([]string, nRows)
		deviceTSs := make([]time.Time, nRows)
		recvTSs := make([]time.Time, nRows)
		protocols := make([]string, nRows)
		dedupKeys := make([]string, nRows)
		extras := make([]string, nRows)

		fixedTypes := make([]string, len(validFixedCols))
		floatCols := make([][]*float64, len(validFixedCols))
		intCols := make([][]*int64, len(validFixedCols))
		boolCols := make([][]*bool, len(validFixedCols))
		textCols := make([][]*string, len(validFixedCols))

		for c, fc := range validFixedCols {
			normType, ok := store.NormalizeColumnType(fc.Type)
			if !ok {
				normType = "TEXT"
			}
			fixedTypes[c] = normType
			switch normType {
			case "DOUBLE PRECISION":
				floatCols[c] = make([]*float64, nRows)
			case "BIGINT":
				intCols[c] = make([]*int64, nRows)
			case "BOOLEAN":
				boolCols[c] = make([]*bool, nRows)
			default:
				textCols[c] = make([]*string, nRows)
			}
		}

		for r, idx := range indices {
			pe := prepared[idx]
			ev := pe.event
			deviceIDs[r] = ev.DeviceID
			deviceTSs[r] = ev.DeviceTS
			recvTSs[r] = ev.RecvTS
			protocols[r] = ev.Protocol
			dedupKeys[r] = ev.DedupKey
			if len(pe.extraRaw) > 0 {
				extras[r] = string(pe.extraRaw)
			} else {
				extras[r] = "{}"
			}

			for c := range validFixedCols {
				if c >= len(pe.fixedVal) || pe.fixedVal[c] == nil {
					continue
				}
				switch fixedTypes[c] {
				case "DOUBLE PRECISION":
					if v, ok := pe.fixedVal[c].(float64); ok {
						cp := v
						floatCols[c][r] = &cp
					}
				case "BIGINT":
					if v, ok := pe.fixedVal[c].(int64); ok {
						cp := v
						intCols[c][r] = &cp
					}
				case "BOOLEAN":
					if v, ok := pe.fixedVal[c].(bool); ok {
						cp := v
						boolCols[c][r] = &cp
					}
				default:
					if v, ok := pe.fixedVal[c].(string); ok {
						cp := v
						textCols[c][r] = &cp
					}
				}
			}
		}

		args := make([]any, 0, 6+len(validFixedCols))
		args = append(args, deviceIDs, deviceTSs, recvTSs, protocols, dedupKeys)

		for c := range validFixedCols {
			switch fixedTypes[c] {
			case "DOUBLE PRECISION":
				args = append(args, floatCols[c])
			case "BIGINT":
				args = append(args, intCols[c])
			case "BOOLEAN":
				args = append(args, boolCols[c])
			default:
				args = append(args, textCols[c])
			}
		}

		args = append(args, extras)

		insertSQL := buildWideTableInsertSQL(tableName, validFixedCols, fixedTypes)

		rows, qErr := tx.Query(ctx, insertSQL, args...)
		if qErr != nil {
			return persisted, dedupSkipped, perEventNew, newlyPersisted, fmt.Errorf("insert telemetry into %s: %w", tableName, qErr)
		}

		insertedKeys := make(map[wideInsertKey]int)
		for rows.Next() {
			var dk string
			var ts time.Time
			if scanErr := rows.Scan(&dk, &ts); scanErr != nil {
				rows.Close()
				return persisted, dedupSkipped, perEventNew, newlyPersisted, fmt.Errorf("scan inserted key from %s: %w", tableName, scanErr)
			}
			insertedKeys[wideInsertKey{dedupKey: dk, tsMicro: ts.UTC().UnixMicro()}]++
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return persisted, dedupSkipped, perEventNew, newlyPersisted, fmt.Errorf("iterate inserted keys from %s: %w", tableName, rErr)
		}
		rows.Close()

		for _, idx := range indices {
			ev := prepared[idx].event
			k := wideInsertKey{dedupKey: ev.DedupKey, tsMicro: ev.DeviceTS.UTC().UnixMicro()}
			if cnt := insertedKeys[k]; cnt > 0 {
				insertedKeys[k] = cnt - 1
				persisted++
				perEventNew[idx] = true
				newlyPersisted = append(newlyPersisted, idx)
			} else {
				dedupSkipped++
			}
		}
	}
	return persisted, dedupSkipped, perEventNew, newlyPersisted, nil
}

func queryExistingOutboxKeys(ctx context.Context, tx pgx.Tx, sinkID string, items []outboxEventItem) (map[string]bool, int, error) {
	unique := make([]string, 0, len(items))
	seen := make(map[string]bool, len(items))
	for _, it := range items {
		dk := it.event.DedupKey
		if dk == "" || seen[dk] {
			continue
		}
		seen[dk] = true
		unique = append(unique, dk)
	}
	existing := make(map[string]bool)
	if len(unique) == 0 {
		return existing, 0, nil
	}
	rows, err := tx.Query(ctx, `SELECT dedup_key FROM sys_outbox WHERE sink_id = $1 AND dedup_key = ANY($2)`, sinkID, unique)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var dk string
		if err := rows.Scan(&dk); err != nil {
			return nil, 0, err
		}
		existing[dk] = true
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	netNew := 0
	for _, dk := range unique {
		if !existing[dk] {
			netNew++
		}
	}
	return existing, netNew, nil
}

func (ps *PostgresStore) enqueueOutboxForSinkInTx(
	ctx context.Context,
	tx pgx.Tx,
	sk model.Sink,
	items []outboxEventItem,
	currentBacklog int64,
	existingKeys map[string]bool,
	now time.Time,
	res *outboxEnqueueResult,
) (int64, error) {
	if len(items) == 0 {
		return currentBacklog, nil
	}
	ttl := time.Duration(sk.TTLSeconds) * time.Second
	if ttl <= 0 {
		ttl = 72 * time.Hour
	}
	expireAt := now.Add(ttl)

	type queuedMeta struct {
		status   string
		eventIdx int
		dedupKey string
	}
	metas := make([]queuedMeta, 0, len(items))
	seenNewInBatch := make(map[string]bool, len(items))

	dedupKeys := make([]string, 0, len(items))
	deviceIDs := make([]string, 0, len(items))
	productIDs := make([]string, 0, len(items))
	payloads := make([]string, 0, len(items))
	statuses := make([]string, 0, len(items))
	lastErrors := make([]string, 0, len(items))

	for _, item := range items {
		ev := item.event
		payloadJSON, err := json.Marshal(ev)
		if err != nil {
			return currentBacklog, fmt.Errorf("marshal outbox payload: %w", err)
		}

		isKnownDup := existingKeys[ev.DedupKey] || seenNewInBatch[ev.DedupKey]
		rowStatus := "pending"
		rowErr := ""
		if !isKnownDup && sk.MaxBacklogCount > 0 && currentBacklog >= sk.MaxBacklogCount {
			if strings.EqualFold(sk.OverflowPolicy, "reject") {
				return currentBacklog, fmt.Errorf("%w: sink=%s current=%d limit=%d",
					ErrBacklogExceeded, sk.ID, currentBacklog, sk.MaxBacklogCount)
			}
			rowStatus = "dead_letter"
			rowErr = "backlog_limit_exceeded"
			seenNewInBatch[ev.DedupKey] = true
		} else if !isKnownDup {
			seenNewInBatch[ev.DedupKey] = true
			currentBacklog++
		}

		dedupKeys = append(dedupKeys, ev.DedupKey)
		deviceIDs = append(deviceIDs, ev.DeviceID)
		productIDs = append(productIDs, ev.ProductID)
		payloads = append(payloads, string(payloadJSON))
		statuses = append(statuses, rowStatus)
		lastErrors = append(lastErrors, rowErr)
		metas = append(metas, queuedMeta{status: rowStatus, eventIdx: item.eventIdx, dedupKey: ev.DedupKey})
	}

	rows, err := tx.Query(ctx, `
		INSERT INTO sys_outbox (sink_id, dedup_key, device_id, product_id, payload, status, expire_at, last_error)
		SELECT $1, t.dedup_key, t.device_id, t.product_id, t.payload::jsonb, t.status, $2, t.last_error
		FROM UNNEST($3::varchar[], $4::varchar[], $5::varchar[], $6::text[], $7::varchar[], $8::text[])
		  AS t(dedup_key, device_id, product_id, payload, status, last_error)
		ON CONFLICT (sink_id, dedup_key) DO NOTHING
		RETURNING dedup_key, status`,
		sk.ID, expireAt, dedupKeys, deviceIDs, productIDs, payloads, statuses, lastErrors)
	if err != nil {
		return currentBacklog, fmt.Errorf("insert sys_outbox for sink %s: %w", sk.ID, err)
	}
	insertedStatus := make(map[string]string, len(metas))
	for rows.Next() {
		var dk, st string
		if scanErr := rows.Scan(&dk, &st); scanErr != nil {
			rows.Close()
			return currentBacklog, fmt.Errorf("scan inserted sys_outbox key for sink %s: %w", sk.ID, scanErr)
		}
		insertedStatus[dk] = st
	}
	if rErr := rows.Err(); rErr != nil {
		rows.Close()
		return currentBacklog, fmt.Errorf("iterate inserted sys_outbox keys for sink %s: %w", sk.ID, rErr)
	}
	rows.Close()

	for _, meta := range metas {
		st, inserted := insertedStatus[meta.dedupKey]
		if !inserted {
			res.dedupSkipped++
			continue
		}
		delete(insertedStatus, meta.dedupKey)
		if st == "dead_letter" {
			res.deadLetter++
			if meta.eventIdx >= 0 && meta.eventIdx < len(res.perEventDeadLetter) {
				res.perEventDeadLetter[meta.eventIdx]++
			}
		} else {
			res.queued++
			res.perSinkPendingQueued[sk.ID]++
			if meta.eventIdx >= 0 && meta.eventIdx < len(res.perEventQueued) {
				res.perEventQueued[meta.eventIdx]++
			}
		}
		if meta.eventIdx >= 0 && meta.eventIdx < len(res.eventHasNew) {
			res.eventHasNew[meta.eventIdx] = true
		}
	}
	return currentBacklog, nil
}

func (ps *PostgresStore) enqueueOutboxInTx(
	ctx context.Context,
	tx pgx.Tx,
	perSink map[string]*outboxSinkGroup,
	sinkOrder []string,
	knownBacklog map[string]int64,
	totalEvents int,
	now time.Time,
) (outboxEnqueueResult, error) {
	return ps.enqueueOutboxInTxWithExact(ctx, tx, perSink, sinkOrder, knownBacklog, nil, totalEvents, now)
}

func (ps *PostgresStore) enqueueOutboxInTxWithExact(
	ctx context.Context,
	tx pgx.Tx,
	perSink map[string]*outboxSinkGroup,
	sinkOrder []string,
	knownBacklog map[string]int64,
	exactRejectSinks map[string]bool,
	totalEvents int,
	now time.Time,
) (outboxEnqueueResult, error) {
	res := outboxEnqueueResult{
		eventHasNew:          make([]bool, totalEvents),
		perEventQueued:       make([]int, totalEvents),
		perEventDeadLetter:   make([]int, totalEvents),
		perSinkPendingQueued: make(map[string]int, len(sinkOrder)),
	}
	for _, sinkID := range sinkOrder {
		sq := perSink[sinkID]
		sk := sq.sink

		var currentBacklog int64
		if sk.MaxBacklogCount > 0 {
			isReject := strings.EqualFold(sk.OverflowPolicy, "reject")
			needExact := isReject
			if isReject && exactRejectSinks != nil {
				needExact = exactRejectSinks[sk.ID]
			} else if isReject {
				needExact = ps.rejectSinkNeedsExactCheck(sk, knownBacklog, int64(len(sq.items)), now)
			}
			if needExact {
				// Probe live active backlog inside the locked transaction when at/above 85% threshold,
				// small-cap (MaxBacklogCount <= 20), or cached backlog is unavailable/stale.
				var err error
				currentBacklog, err = ps.queryBoundedSinkBacklog(ctx, tx, sk.ID, sk.MaxBacklogCount+1)
				if err != nil {
					return res, fmt.Errorf("count outbox backlog for sink %s: %w", sk.ID, err)
				}
			} else if pre, ok := knownBacklog[sk.ID]; ok {
				currentBacklog = pre
			} else {
				var err error
				currentBacklog, err = ps.getSinkBacklog(ctx, tx, sk, int64(len(sq.items)), now)
				if err != nil {
					return res, fmt.Errorf("count outbox backlog for sink %s: %w", sk.ID, err)
				}
			}
		}

		var existingKeys map[string]bool
		if shouldPreQueryOutboxDedup(sk, currentBacklog, len(sq.items)) {
			var err error
			existingKeys, _, err = queryExistingOutboxKeys(ctx, tx, sk.ID, sq.items)
			if err != nil {
				return res, fmt.Errorf("lookup existing outbox keys for sink %s: %w", sk.ID, err)
			}
		}

		if _, err := ps.enqueueOutboxForSinkInTx(ctx, tx, sk, sq.items, currentBacklog, existingKeys, now, &res); err != nil {
			return res, err
		}
	}
	return res, nil
}

type pgTxOutcome struct {
	wideNew             map[int]bool
	outboxAnyInserted   map[int]bool
	perEventOutboxQ     map[int]int
	perEventDeadLetter  map[int]int
	perSinkPendingQueue map[string]int
}

func collectRejectSinkIDs(itemIndices []int, itemBounds [][2]int, classified []classifiedEvent) []string {
	seen := make(map[string]struct{})
	for _, m := range itemIndices {
		start, end := itemBounds[m][0], itemBounds[m][1]
		for idx := start; idx < end; idx++ {
			for _, sk := range classified[idx].extSinks {
				if sk.MaxBacklogCount > 0 && strings.EqualFold(sk.OverflowPolicy, "reject") {
					seen[sk.ID] = struct{}{}
				}
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func acquireRejectSinkLocksInTx(ctx context.Context, tx pgx.Tx, rejectSinkIDs []string) error {
	for _, sid := range rejectSinkIDs {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('iot_hub_sink_reject:' || $1::text))`, sid); err != nil {
			return fmt.Errorf("acquire reject advisory lock for sink %s: %w", sid, err)
		}
	}
	return nil
}

func rejectGateThreshold(maxBacklog int64) int64 {
	return int64(float64(maxBacklog) * 0.85)
}

func (ps *PostgresStore) rejectSinkNeedsExactCheck(sk model.Sink, knownBacklog map[string]int64, batchNeed int64, now time.Time) bool {
	if sk.MaxBacklogCount <= 0 || !strings.EqualFold(sk.OverflowPolicy, "reject") {
		return false
	}
	if sk.MaxBacklogCount <= 20 {
		return true
	}
	threshold := rejectGateThreshold(sk.MaxBacklogCount)
	pre, hasPre := knownBacklog[sk.ID]
	if !hasPre || pre >= threshold || pre+batchNeed >= threshold {
		return true
	}
	ps.backlogMu.Lock()
	entry, has := ps.backlogCache[sk.ID]
	ps.backlogMu.Unlock()
	if !has || !entry.valid || now.Sub(entry.updatedAt) >= backlogCacheTTL {
		return true
	}
	if entry.est >= threshold || entry.est+batchNeed >= threshold {
		return true
	}
	return false
}

func (ps *PostgresStore) collectGatedRejectSinks(
	itemIndices []int,
	itemBounds [][2]int,
	classified []classifiedEvent,
	knownBacklog map[string]int64,
	now time.Time,
) ([]string, map[string]bool) {
	sinksByID := make(map[string]model.Sink)
	needByID := make(map[string]int64)
	for _, m := range itemIndices {
		start, end := itemBounds[m][0], itemBounds[m][1]
		for idx := start; idx < end; idx++ {
			for _, sk := range classified[idx].extSinks {
				if sk.MaxBacklogCount > 0 && strings.EqualFold(sk.OverflowPolicy, "reject") {
					sinksByID[sk.ID] = sk
					needByID[sk.ID]++
				}
			}
		}
	}
	if len(sinksByID) == 0 {
		return nil, nil
	}
	exactSinks := make(map[string]bool, len(sinksByID))
	var lockIDs []string
	for sid, sk := range sinksByID {
		exact := ps.rejectSinkNeedsExactCheck(sk, knownBacklog, needByID[sid], now)
		exactSinks[sid] = exact
		if exact {
			lockIDs = append(lockIDs, sid)
		}
	}
	sort.Strings(lockIDs)
	return lockIDs, exactSinks
}

func (ps *PostgresStore) executePGItemsInSingleTx(
	ctx context.Context,
	itemIndices []int,
	itemBounds [][2]int,
	classified []classifiedEvent,
	knownBacklog map[string]int64,
	now time.Time,
) (*pgTxOutcome, error) {
	tx, err := ps.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin unified tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	lockSinkIDs, exactRejectSinks := ps.collectGatedRejectSinks(itemIndices, itemBounds, classified, knownBacklog, now)
	if len(lockSinkIDs) > 0 {
		if err := acquireRejectSinkLocksInTx(ctx, tx, lockSinkIDs); err != nil {
			return nil, err
		}
	}

	totalEvents := len(classified)
	prepared := make([]preparedEvent, totalEvents)
	byTable := make(map[string][]int)
	var tableOrder []string

	for _, m := range itemIndices {
		start, end := itemBounds[m][0], itemBounds[m][1]
		for idx := start; idx < end; idx++ {
			ce := classified[idx]
			if !ce.wantLocalPG {
				continue
			}
			prepared[idx] = preparedEvent{
				index:    idx,
				event:    ce.event,
				product:  ce.product,
				fixedVal: ce.fixedVal,
				extraRaw: ce.extraRaw,
				cands:    ce.cands,
			}
			tbl := ce.product.TableName
			if _, exists := byTable[tbl]; !exists {
				tableOrder = append(tableOrder, tbl)
			}
			byTable[tbl] = append(byTable[tbl], idx)
		}
	}

	sort.Strings(tableOrder)
	outcome := &pgTxOutcome{
		wideNew:             make(map[int]bool),
		outboxAnyInserted:   make(map[int]bool),
		perEventOutboxQ:     make(map[int]int),
		perEventDeadLetter:  make(map[int]int),
		perSinkPendingQueue: make(map[string]int),
	}

	if len(tableOrder) > 0 {
		_, _, perEventNew, _, err := insertWideTablesInTx(ctx, tx, prepared, byTable, tableOrder)
		if err != nil {
			return nil, err
		}
		for _, tbl := range tableOrder {
			for _, idx := range byTable[tbl] {
				if perEventNew[idx] {
					outcome.wideNew[idx] = true
				}
			}
		}
	}

	// Build external outbox groups:
	// - Mode 2 events: always enqueue to matched sinks.
	// - Mode 3 events: ONLY enqueue when wide table insert was new (prevents duplicate outbox after 24h cleanup).
	// - Mode 1 events: never enter sys_outbox.
	perSink := make(map[string]*outboxSinkGroup)
	var sinkOrder []string
	for _, m := range itemIndices {
		start, end := itemBounds[m][0], itemBounds[m][1]
		for idx := start; idx < end; idx++ {
			ce := classified[idx]
			if len(ce.extSinks) == 0 {
				continue
			}
			if ce.wantLocalPG && !outcome.wideNew[idx] {
				continue
			}
			for _, sk := range ce.extSinks {
				sq, ok := perSink[sk.ID]
				if !ok {
					sq = &outboxSinkGroup{sink: sk}
					perSink[sk.ID] = sq
					sinkOrder = append(sinkOrder, sk.ID)
				}
				sq.items = append(sq.items, outboxEventItem{eventIdx: idx, event: ce.event})
			}
		}
	}

	if len(sinkOrder) > 0 {
		sort.Strings(sinkOrder)
		enqRes, err := ps.enqueueOutboxInTxWithExact(ctx, tx, perSink, sinkOrder, knownBacklog, exactRejectSinks, totalEvents, now)
		if err != nil {
			return nil, err
		}
		for idx := 0; idx < totalEvents; idx++ {
			if enqRes.eventHasNew[idx] {
				outcome.outboxAnyInserted[idx] = true
			}
			if enqRes.perEventQueued[idx] > 0 {
				outcome.perEventOutboxQ[idx] = enqRes.perEventQueued[idx]
			}
			if enqRes.perEventDeadLetter[idx] > 0 {
				outcome.perEventDeadLetter[idx] = enqRes.perEventDeadLetter[idx]
			}
		}
		for sid, q := range enqRes.perSinkPendingQueued {
			if q > 0 {
				outcome.perSinkPendingQueue[sid] = q
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit unified tx: %w", err)
	}

	// Post-commit: apply only newly committed pending row counts to the in-memory backlog estimator
	// and wake outbox workers for affected sinks immediately.
	for sid, q := range outcome.perSinkPendingQueue {
		ps.AdjustSinkBacklog(sid, int64(q))
	}
	ps.notifyOutboxEnqueued(outcome.perSinkPendingQueue)
	return outcome, nil
}

// executePGItemsWithSavepointsInTx runs per-item atomic SAVEPOINTs inside a single pgx.Tx when
// at least one OverflowPolicy='reject' sink is at or near capacity. Net-new outbox rows are evaluated
// AFTER wide-table dedup (Mode 3) and existing sys_outbox dedup_key lookup so full-backlog redeliveries
// succeed as dedup_skipped, while overflowing new items roll back atomically without harming sibling items.
func (ps *PostgresStore) executePGItemsWithSavepointsInTx(
	ctx context.Context,
	itemIndices []int,
	itemBounds [][2]int,
	classified []classifiedEvent,
	now time.Time,
) (*pgTxOutcome, map[int]error, error) {
	tx, err := ps.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("begin savepoint tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if rejectSinkIDs := collectRejectSinkIDs(itemIndices, itemBounds, classified); len(rejectSinkIDs) > 0 {
		if err := acquireRejectSinkLocksInTx(ctx, tx, rejectSinkIDs); err != nil {
			return nil, nil, err
		}
	}

	totalEvents := len(classified)
	outcome := &pgTxOutcome{
		wideNew:             make(map[int]bool),
		outboxAnyInserted:   make(map[int]bool),
		perEventOutboxQ:     make(map[int]int),
		perEventDeadLetter:  make(map[int]int),
		perSinkPendingQueue: make(map[string]int),
	}
	itemRejected := make(map[int]error)
	txBacklog := make(map[string]int64)

	for _, m := range itemIndices {
		spName := fmt.Sprintf("sp_item_%d", m)
		if _, err := tx.Exec(ctx, "SAVEPOINT "+spName); err != nil {
			return nil, nil, fmt.Errorf("create savepoint %s: %w", spName, err)
		}

		start, end := itemBounds[m][0], itemBounds[m][1]
		prepared := make([]preparedEvent, totalEvents)
		byTable := make(map[string][]int)
		var tableOrder []string

		for idx := start; idx < end; idx++ {
			ce := classified[idx]
			if !ce.wantLocalPG {
				continue
			}
			prepared[idx] = preparedEvent{
				index:    idx,
				event:    ce.event,
				product:  ce.product,
				fixedVal: ce.fixedVal,
				extraRaw: ce.extraRaw,
				cands:    ce.cands,
			}
			tbl := ce.product.TableName
			if _, exists := byTable[tbl]; !exists {
				tableOrder = append(tableOrder, tbl)
			}
			byTable[tbl] = append(byTable[tbl], idx)
		}

		itemWideNew := make(map[int]bool)
		if len(tableOrder) > 0 {
			sort.Strings(tableOrder)
			_, _, perEventNew, _, err := insertWideTablesInTx(ctx, tx, prepared, byTable, tableOrder)
			if err != nil {
				return nil, nil, err
			}
			for _, tbl := range tableOrder {
				for _, idx := range byTable[tbl] {
					if perEventNew[idx] {
						itemWideNew[idx] = true
					}
				}
			}
		}

		perSink := make(map[string]*outboxSinkGroup)
		var sinkOrder []string
		for idx := start; idx < end; idx++ {
			ce := classified[idx]
			if len(ce.extSinks) == 0 {
				continue
			}
			if ce.wantLocalPG && !itemWideNew[idx] {
				continue
			}
			for _, sk := range ce.extSinks {
				sq, ok := perSink[sk.ID]
				if !ok {
					sq = &outboxSinkGroup{sink: sk}
					perSink[sk.ID] = sq
					sinkOrder = append(sinkOrder, sk.ID)
				}
				sq.items = append(sq.items, outboxEventItem{eventIdx: idx, event: ce.event})
			}
		}

		sort.Strings(sinkOrder)
		existingBySink := make(map[string]map[string]bool, len(sinkOrder))
		var rejectErr error
		for _, sid := range sinkOrder {
			sq := perSink[sid]
			sk := sq.sink
			if sk.MaxBacklogCount <= 0 {
				continue
			}
			existingKeys, netNew, qErr := queryExistingOutboxKeys(ctx, tx, sid, sq.items)
			if qErr != nil {
				return nil, nil, fmt.Errorf("lookup existing outbox keys for sink %s: %w", sid, qErr)
			}
			existingBySink[sid] = existingKeys

			isReject := strings.EqualFold(sk.OverflowPolicy, "reject")
			if isReject && netNew == 0 {
				// Pure redelivery/duplicate: 0 net-new rows needed, succeeds even at full backlog.
				continue
			}

			curBacklog, loaded := txBacklog[sid]
			if !loaded {
				curBacklog, qErr = ps.queryBoundedSinkBacklog(ctx, tx, sid, sk.MaxBacklogCount+1)
				if qErr != nil {
					return nil, nil, fmt.Errorf("count outbox backlog for sink %s: %w", sid, qErr)
				}
				txBacklog[sid] = curBacklog
			}
			if isReject {
				rem := sk.MaxBacklogCount - curBacklog
				if rem < 0 {
					rem = 0
				}
				if int64(netNew) > rem {
					rejectErr = fmt.Errorf("%w: sink=%s need=%d remaining=%d limit=%d",
						ErrBacklogExceeded, sid, netNew, rem, sk.MaxBacklogCount)
					break
				}
			}
		}

		if rejectErr != nil {
			if _, rbErr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+spName); rbErr != nil {
				return nil, nil, fmt.Errorf("rollback savepoint %s: %w", spName, rbErr)
			}
			_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+spName)
			itemRejected[m] = rejectErr
			continue
		}

		itemEnq := outboxEnqueueResult{
			eventHasNew:          make([]bool, totalEvents),
			perEventQueued:       make([]int, totalEvents),
			perEventDeadLetter:   make([]int, totalEvents),
			perSinkPendingQueued: make(map[string]int, len(sinkOrder)),
		}
		for _, sid := range sinkOrder {
			sq := perSink[sid]
			nextBacklog, enqErr := ps.enqueueOutboxForSinkInTx(ctx, tx, sq.sink, sq.items, txBacklog[sid], existingBySink[sid], now, &itemEnq)
			if enqErr != nil {
				return nil, nil, enqErr
			}
			txBacklog[sid] = nextBacklog
		}

		if _, relErr := tx.Exec(ctx, "RELEASE SAVEPOINT "+spName); relErr != nil {
			return nil, nil, fmt.Errorf("release savepoint %s: %w", spName, relErr)
		}

		for idx, isNew := range itemWideNew {
			if isNew {
				outcome.wideNew[idx] = true
			}
		}
		for idx := start; idx < end; idx++ {
			if itemEnq.eventHasNew[idx] {
				outcome.outboxAnyInserted[idx] = true
			}
			if itemEnq.perEventQueued[idx] > 0 {
				outcome.perEventOutboxQ[idx] = itemEnq.perEventQueued[idx]
			}
			if itemEnq.perEventDeadLetter[idx] > 0 {
				outcome.perEventDeadLetter[idx] = itemEnq.perEventDeadLetter[idx]
			}
		}
		for sid, q := range itemEnq.perSinkPendingQueued {
			if q > 0 {
				outcome.perSinkPendingQueue[sid] += q
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("commit savepoint tx: %w", err)
	}

	for sid, q := range outcome.perSinkPendingQueue {
		ps.AdjustSinkBacklog(sid, int64(q))
	}
	ps.notifyOutboxEnqueued(outcome.perSinkPendingQueue)
	return outcome, itemRejected, nil
}

func pgErrorCode(err error) string {
	if err == nil {
		return ""
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func isPGConnectionError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	code := pgErrorCode(err)
	if len(code) >= 2 && (code[:2] == "08" || code[:2] == "57") {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "failed to connect") ||
		strings.Contains(msg, "pool closed") ||
		strings.Contains(msg, "unexpected eof")
}

func classifyEventMode(wantLocalPG bool, extSinks []model.Sink) (int, string, []string) {
	var sinkIDs []string
	if len(extSinks) > 0 {
		sinkIDs = make([]string, 0, len(extSinks))
		for _, sk := range extSinks {
			sinkIDs = append(sinkIDs, sk.ID)
		}
	}
	switch {
	case wantLocalPG && len(extSinks) > 0:
		return 3, "local_pg_and_routed", sinkIDs
	case wantLocalPG:
		return 1, "local_pg_only", nil
	case len(extSinks) > 0:
		return 2, "routed", sinkIDs
	default:
		return 0, "unrouted_shadow_only", nil
	}
}

func newMode0IngestResult(n int) model.IngestResult {
	perEvent := make([]model.EventIngestOutcome, n)
	for i := range perEvent {
		perEvent[i] = model.EventIngestOutcome{Status: "shadow_only"}
	}
	return model.IngestResult{
		Accepted: n,
		Unrouted: n,
		Status:   "shadow_only",
		PerEvent: perEvent,
	}
}

// TryProcessMode0FastPath checks whether every event in events is a pure Mode 0
// (shadow-only) telemetry event and, if so, updates the 64-shard shadow/trace cache
// and device last-seen buffer completely in memory without entering an Ingester shard
// or opening a PostgreSQL transaction.
func (ps *PostgresStore) TryProcessMode0FastPath(events []model.TelemetryEvent, forceLocalPG bool) (model.IngestResult, bool) {
	if ps == nil || forceLocalPG || len(events) == 0 || ps.mode0 == nil {
		return model.IngestResult{}, false
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	normalized := make([]model.TelemetryEvent, len(events))
	for i, rawEv := range events {
		ev, prod, err := ps.normalizeEventWithLookup(rawEv, now, ps.mode0)
		if err != nil {
			return model.IngestResult{}, false
		}
		if prod != nil && prod.LocalPGEnabled {
			return model.IngestResult{}, false
		}
		if len(ps.mode0.MatchExternalSinks(ev, false)) > 0 {
			return model.IngestResult{}, false
		}
		normalized[i] = ev
	}
	for _, ev := range normalized {
		if ev.DeviceID != "" {
			ps.mode0.TouchDevice(ev.DeviceID, ev.RecvTS)
		}
		ps.mode0.RecordShadowAndTrace(ev, nil, "unrouted_shadow_only")
	}
	return newMode0IngestResult(len(events)), true
}

type productResolveKey struct {
	productID string
	protocol  string
	tableName string
}

type batchProductMemo struct {
	base    mode0Cache
	byKey   map[productResolveKey]*model.Product
	byTable map[string]*model.Product
}

func newBatchProductMemo(base mode0Cache) *batchProductMemo {
	return &batchProductMemo{
		base:    base,
		byKey:   make(map[productResolveKey]*model.Product),
		byTable: make(map[string]*model.Product),
	}
}

func (m *batchProductMemo) GetDevice(id string) (*model.Device, bool) {
	return m.base.GetDevice(id)
}

func (m *batchProductMemo) ResolveProduct(productID, protocol, tableName string) *model.Product {
	key := productResolveKey{productID: productID, protocol: protocol, tableName: tableName}
	if p, ok := m.byKey[key]; ok {
		return p
	}
	if productID == "" && tableName != "" {
		if p, ok := m.byTable[tableName]; ok {
			m.byKey[key] = p
			return p
		}
	}
	prod := m.base.ResolveProduct(productID, protocol, tableName)
	if prod != nil {
		if existing, ok := m.byTable[prod.TableName]; ok && existing.ID == prod.ID {
			prod = existing
		} else if prod.TableName != "" {
			m.byTable[prod.TableName] = prod
		}
	}
	m.byKey[key] = prod
	return prod
}

func (m *batchProductMemo) MatchExternalSinks(ev model.TelemetryEvent, excludeLocalPGWide bool) []model.Sink {
	return m.base.MatchExternalSinks(ev, excludeLocalPGWide)
}

func (m *batchProductMemo) TouchDevice(deviceID string, seenAt time.Time) {
	m.base.TouchDevice(deviceID, seenAt)
}

func (m *batchProductMemo) RecordShadowAndTrace(ev model.TelemetryEvent, matchedSinks []string, routeStatus string) {
	m.base.RecordShadowAndTrace(ev, matchedSinks, routeStatus)
}

// ProcessBatch executes the unified 5-stage mixed-mode ingestion pipeline across Mode 0/1/2/3 events:
//   - Stage 0:   normalize (microsecond UTC truncation before fallback dedup key) & intent classification
//   - Stage 0.5: Mode 0 fast path (zero PG dependency; shadow + traces updated immediately)
//   - Stage 1:   lazy wide-table safety net for Mode 1/3 products (updating Cache.HasLocalTable)
//   - Stage 2:   per-item atomic backpressure pre-flight admission for OverflowPolicy='reject' sinks
//   - Stage 3:   single merged pgx.Tx for admitted Mode 1/2/3 items with sync self-healing & isolated fallback
//   - Stage 4:   post-commit shadow/trace/candidate updates and exact intent-based per-item IngestResult
func (ps *PostgresStore) ProcessBatch(ctx context.Context, items []BatchItemInput, forceLocalPG bool) (PersistSummary, error) {
	var summary PersistSummary
	if len(items) == 0 {
		return summary, nil
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	totalEvents := 0
	itemBounds := make([][2]int, len(items))
	for m, it := range items {
		itemBounds[m] = [2]int{totalEvents, totalEvents + len(it.Events)}
		totalEvents += len(it.Events)
	}

	summary.PerEventNew = make([]bool, totalEvents)
	summary.PerEventRouted = make([]bool, totalEvents)
	summary.PerEventSinks = make([][]string, totalEvents)
	summary.ItemResults = make([]BatchItemResult, len(items))

	if totalEvents == 0 {
		for m := range items {
			summary.ItemResults[m] = BatchItemResult{
				Result: model.IngestResult{Status: "ok"},
			}
		}
		return summary, nil
	}

	classified := make([]classifiedEvent, totalEvents)
	itemErr := make([]error, len(items))
	itemDone := make([]bool, len(items))
	itemNeedsPG := make([]bool, len(items))

	var normLookup mode0Cache
	if ps.cache != nil {
		normLookup = newBatchProductMemo(ps.cache)
	}

	// Stage 0: Normalize and classify all events by intent.
	for m, it := range items {
		if len(it.Events) == 0 {
			summary.ItemResults[m] = BatchItemResult{
				Result: model.IngestResult{Status: "ok"},
			}
			itemDone[m] = true
			continue
		}
		start := itemBounds[m][0]
		for j, rawEv := range it.Events {
			idx := start + j
			ev, prod, err := ps.normalizeEventWithLookup(rawEv, now, normLookup)
			if err != nil {
				itemErr[m] = err
				break
			}
			wantLocalPG := forceLocalPG || (prod != nil && prod.LocalPGEnabled)
			var extSinks []model.Sink
			if ps.cache != nil {
				extSinks = ps.cache.MatchExternalSinks(ev, wantLocalPG)
			}
			mode, routeStatus, sinkIDs := classifyEventMode(wantLocalPG, extSinks)
			ce := classifiedEvent{
				idx:         idx,
				itemIdx:     m,
				event:       ev,
				product:     prod,
				wantLocalPG: wantLocalPG,
				extSinks:    extSinks,
				extSinkIDs:  sinkIDs,
				mode:        mode,
				routeStatus: routeStatus,
			}
			if wantLocalPG {
				ce.fixedVal, ce.extraRaw, ce.cands = splitEventFields(ev, prod, now)
			}
			classified[idx] = ce
			if mode != 0 {
				itemNeedsPG[m] = true
			}
		}
	}

	// Stage 0.5: Complete pure Mode-0 items immediately in memory (completely independent of PG).
	var pgItems []int
	for m := range items {
		if itemDone[m] || itemErr[m] != nil {
			continue
		}
		if !itemNeedsPG[m] {
			start, end := itemBounds[m][0], itemBounds[m][1]
			n := end - start
			if ps.cache != nil {
				for idx := start; idx < end; idx++ {
					ev := classified[idx].event
					if ev.DeviceID != "" {
						ps.cache.TouchDevice(ev.DeviceID, ev.RecvTS)
					}
					ps.cache.RecordShadowAndTrace(ev, nil, "unrouted_shadow_only")
				}
			}
			summary.Unrouted += n
			summary.ItemResults[m] = BatchItemResult{
				Result: newMode0IngestResult(n),
			}
			itemDone[m] = true
			continue
		}
		pgItems = append(pgItems, m)
	}

	// Finalize any items that already failed normalization in Stage 0.
	finalizeFailedItem := func(m int, err error) {
		n := itemBounds[m][1] - itemBounds[m][0]
		status := "error"
		if errors.Is(err, ErrBacklogExceeded) {
			status = "rejected"
			summary.RejectedBacklog += n
		} else {
			summary.RejectedPersist += n
		}
		summary.ItemResults[m] = BatchItemResult{
			Result: model.IngestResult{
				Accepted: n,
				Status:   status,
				Error:    err.Error(),
			},
			Err: err,
		}
		itemDone[m] = true
	}
	for m := range items {
		if !itemDone[m] && itemErr[m] != nil {
			finalizeFailedItem(m, itemErr[m])
		}
	}

	if len(pgItems) == 0 {
		return summary, nil
	}

	if ps.pool == nil {
		nilErr := errors.New("nil pgxpool")
		for _, m := range pgItems {
			finalizeFailedItem(m, nilErr)
		}
		return summary, nil
	}

	// Stage 1: Lazy wide-table safety net for Mode 1/3 products in this batch.
	ensuredChecked := make(map[string]error)
	var afterStage1 []int
	for _, m := range pgItems {
		start, end := itemBounds[m][0], itemBounds[m][1]
		var tblErr error
		for idx := start; idx < end; idx++ {
			ce := classified[idx]
			if !ce.wantLocalPG || ce.product == nil {
				continue
			}
			tbl := ce.product.TableName
			if cachedErr, checked := ensuredChecked[tbl]; checked {
				if cachedErr != nil {
					tblErr = cachedErr
					break
				}
				continue
			}
			err := ps.ensureProductTable(ctx, ce.product)
			if err != nil {
				err = fmt.Errorf("ensure product table %s: %w", tbl, err)
			}
			ensuredChecked[tbl] = err
			if err != nil {
				tblErr = err
				break
			}
		}
		if tblErr != nil {
			finalizeFailedItem(m, tblErr)
			continue
		}
		afterStage1 = append(afterStage1, m)
	}

	if len(afterStage1) == 0 {
		return summary, nil
	}

	// Stage 2: Check whether any OverflowPolicy='reject' sink is near or at capacity.
	// Unlike naive pre-flight rejection, we only trigger per-item SAVEPOINT admission when
	// current_backlog + batch_need > MaxBacklogCount, so full-backlog pure redeliveries (netNew == 0)
	// still succeed as dedup_skipped while overflowing new items roll back atomically.
	rejectSinks := make(map[string]model.Sink)
	rejectBatchNeed := make(map[string]int64)
	for _, m := range afterStage1 {
		start, end := itemBounds[m][0], itemBounds[m][1]
		for idx := start; idx < end; idx++ {
			for _, sk := range classified[idx].extSinks {
				if sk.MaxBacklogCount > 0 && strings.EqualFold(sk.OverflowPolicy, "reject") {
					rejectSinks[sk.ID] = sk
					rejectBatchNeed[sk.ID]++
				}
			}
		}
	}

	knownBacklog := make(map[string]int64, len(rejectSinks))
	needsSavepointCheck := false
	if len(rejectSinks) > 0 {
		rejectIDs := make([]string, 0, len(rejectSinks))
		for sid := range rejectSinks {
			rejectIDs = append(rejectIDs, sid)
		}
		sort.Strings(rejectIDs)
		for _, sid := range rejectIDs {
			sk := rejectSinks[sid]
			cur, err := ps.getSinkBacklog(ctx, ps.pool, sk, rejectBatchNeed[sid], now)
			if err != nil {
				needsSavepointCheck = true
				continue
			}
			knownBacklog[sid] = cur
			if cur+rejectBatchNeed[sid] > sk.MaxBacklogCount {
				needsSavepointCheck = true
			}
		}
	}

	admittedItems := afterStage1
	if len(admittedItems) == 0 {
		return summary, nil
	}

	// Stage 3: Single merged pgx.Tx for all Mode 1/2/3 items (with SAVEPOINT isolation when near reject limit),
	// plus sync self-healing (42P01/23503) & isolated fallback.
	committedOutcomes := make(map[int]*pgTxOutcome, len(admittedItems))
	var mergedOutcome *pgTxOutcome
	var savepointRejected map[int]error
	var txErr error
	if needsSavepointCheck {
		mergedOutcome, savepointRejected, txErr = ps.executePGItemsWithSavepointsInTx(ctx, admittedItems, itemBounds, classified, now)
	} else {
		mergedOutcome, txErr = ps.executePGItemsInSingleTx(ctx, admittedItems, itemBounds, classified, knownBacklog, now)
	}
	if txErr == nil {
		for _, m := range admittedItems {
			if rejErr, rejected := savepointRejected[m]; rejected {
				finalizeFailedItem(m, rejErr)
				continue
			}
			committedOutcomes[m] = mergedOutcome
		}
	} else if isPGConnectionError(txErr) {
		for _, m := range admittedItems {
			finalizeFailedItem(m, txErr)
		}
	} else {
		if errors.Is(txErr, ErrBacklogExceeded) {
			for sid := range rejectSinks {
				ps.InvalidateSinkBacklog(sid)
			}
			needsSavepointCheck = true
		}
		code := pgErrorCode(txErr)
		if code == "42P01" {
			// Evict cached table flags and re-ensure missing wide tables before isolated retry.
			reEnsured := make(map[string]bool)
			for _, m := range admittedItems {
				start, end := itemBounds[m][0], itemBounds[m][1]
				for idx := start; idx < end; idx++ {
					ce := classified[idx]
					if ce.wantLocalPG && ce.product != nil && !reEnsured[ce.product.TableName] {
						reEnsured[ce.product.TableName] = true
						ps.InvalidateEnsuredTable(ce.product.TableName)
						pCopy := *ce.product
						pCopy.HasLocalTable = false
						_ = ps.ensureProductTable(ctx, &pCopy)
					}
				}
			}
		} else if code == "23503" && ps.cache != nil {
			// Synchronous short-timeout cache reload on concurrent sink deletion FK race, then re-match sinks.
			rctx, rcancel := context.WithTimeout(ctx, 2*time.Second)
			if relErr := ps.cache.Reload(rctx); relErr != nil {
				slog.Warn("sync cache reload on 23503 failed", "err", relErr)
			}
			rcancel()
			for _, m := range admittedItems {
				start, end := itemBounds[m][0], itemBounds[m][1]
				needsPG := false
				for idx := start; idx < end; idx++ {
					ce := &classified[idx]
					ce.extSinks = ps.cache.MatchExternalSinks(ce.event, ce.wantLocalPG)
					ce.mode, ce.routeStatus, ce.extSinkIDs = classifyEventMode(ce.wantLocalPG, ce.extSinks)
					if ce.mode != 0 {
						needsPG = true
					}
				}
				itemNeedsPG[m] = needsPG
			}
		}

		// Isolated per-item retry (at most 1 attempt per item) to prevent cross-device collateral damage.
		if len(admittedItems) == 1 && code != "42P01" && code != "23503" {
			finalizeFailedItem(admittedItems[0], txErr)
		} else {
			for _, m := range admittedItems {
				if !itemNeedsPG[m] {
					start, end := itemBounds[m][0], itemBounds[m][1]
					n := end - start
					if ps.cache != nil {
						for idx := start; idx < end; idx++ {
							ev := classified[idx].event
							if ev.DeviceID != "" {
								ps.cache.TouchDevice(ev.DeviceID, ev.RecvTS)
							}
							ps.cache.RecordShadowAndTrace(ev, nil, "unrouted_shadow_only")
						}
					}
					summary.Unrouted += n
					summary.ItemResults[m] = BatchItemResult{
						Result: newMode0IngestResult(n),
					}
					itemDone[m] = true
					continue
				}
				var singleOut *pgTxOutcome
				var singleRej map[int]error
				var singleErr error
				if needsSavepointCheck {
					singleOut, singleRej, singleErr = ps.executePGItemsWithSavepointsInTx(ctx, []int{m}, itemBounds, classified, now)
				} else {
					singleOut, singleErr = ps.executePGItemsInSingleTx(ctx, []int{m}, itemBounds, classified, nil, now)
				}
				if singleErr != nil {
					finalizeFailedItem(m, singleErr)
					continue
				}
				if rejErr, rejected := singleRej[m]; rejected {
					finalizeFailedItem(m, rejErr)
					continue
				}
				committedOutcomes[m] = singleOut
			}
		}
	}

	// Stage 4: Post-commit memory updates and exact intent-based per-item IngestResult assembly.
	allMatchedSet := make(map[string]bool)
	for _, m := range admittedItems {
		if itemDone[m] {
			continue
		}
		out := committedOutcomes[m]
		if out == nil {
			continue
		}
		start, end := itemBounds[m][0], itemBounds[m][1]
		for idx := start; idx < end; idx++ {
			ce := classified[idx]
			if ps.cache != nil {
				if ce.event.DeviceID != "" {
					ps.cache.TouchDevice(ce.event.DeviceID, ce.event.RecvTS)
				}
				ps.cache.RecordShadowAndTrace(ce.event, ce.extSinkIDs, ce.routeStatus)
			}
			if ce.wantLocalPG && len(ce.cands) > 0 && ce.product != nil {
				ps.queueCandidateFields(ce.product, ce.cands)
			}
		}
		summary.ItemResults[m] = buildStage4ItemResult(start, end, classified, out, &summary, allMatchedSet)
		itemDone[m] = true
	}

	if len(allMatchedSet) > 0 {
		summary.MatchedSinks = make([]string, 0, len(allMatchedSet))
		for sid := range allMatchedSet {
			summary.MatchedSinks = append(summary.MatchedSinks, sid)
		}
		sort.Strings(summary.MatchedSinks)
	}
	return summary, nil
}

func buildStage4ItemResult(
	start, end int,
	classified []classifiedEvent,
	out *pgTxOutcome,
	summary *PersistSummary,
	allMatchedSet map[string]bool,
) BatchItemResult {
	n := end - start
	perEvent := make([]model.EventIngestOutcome, n)
	itemPersisted := 0
	itemDedup := 0
	itemOutboxQ := 0
	itemOutboxDL := 0
	itemRouted := 0
	itemDeadLetterOnly := 0
	itemUnrouted := 0
	itemWantLocalPG := false
	itemSinkSet := make(map[string]bool)

	for idx := start; idx < end; idx++ {
		ce := classified[idx]
		evIdx := idx - start

		switch ce.mode {
		case 0:
			itemUnrouted++
			if summary != nil {
				summary.Unrouted++
			}
			perEvent[evIdx] = model.EventIngestOutcome{Status: "shadow_only"}
		case 1:
			itemWantLocalPG = true
			if out.wideNew[idx] {
				itemPersisted++
				if summary != nil {
					summary.Persisted++
					summary.PerEventNew[idx] = true
				}
				perEvent[evIdx] = model.EventIngestOutcome{
					Status:    "persisted",
					Persisted: true,
				}
			} else {
				itemDedup++
				if summary != nil {
					summary.DedupSkipped++
				}
				perEvent[evIdx] = model.EventIngestOutcome{
					Status:    "persisted",
					Persisted: true,
					Dedup:     true,
				}
			}
		case 2:
			itemRouted++
			if summary != nil {
				summary.Routed++
				summary.PerEventRouted[idx] = true
				summary.PerEventSinks[idx] = ce.extSinkIDs
			}
			for _, sid := range ce.extSinkIDs {
				itemSinkSet[sid] = true
				if allMatchedSet != nil {
					allMatchedSet[sid] = true
				}
			}
			q := out.perEventOutboxQ[idx]
			dl := out.perEventDeadLetter[idx]
			itemOutboxQ += q
			itemOutboxDL += dl
			if summary != nil {
				summary.OutboxQueued += q
				summary.OutboxDeadLetter += dl
			}
			isDedup := !out.outboxAnyInserted[idx]
			if out.outboxAnyInserted[idx] {
				if summary != nil {
					summary.PerEventNew[idx] = true
				}
			} else {
				itemDedup++
				if summary != nil {
					summary.DedupSkipped++
				}
			}
			if dl > 0 && q == 0 {
				itemDeadLetterOnly++
				perEvent[evIdx] = model.EventIngestOutcome{
					Status:           "dead_letter",
					Persisted:        false,
					OutboxQueued:     false,
					OutboxDeadLetter: true,
					Dedup:            isDedup,
				}
			} else {
				perEvent[evIdx] = model.EventIngestOutcome{
					Status:           "routed",
					Persisted:        false,
					OutboxQueued:     q > 0 || isDedup,
					OutboxDeadLetter: dl > 0,
					Dedup:            isDedup,
				}
			}
		case 3:
			itemWantLocalPG = true
			itemRouted++
			if summary != nil {
				summary.Routed++
				summary.PerEventRouted[idx] = true
				summary.PerEventSinks[idx] = ce.extSinkIDs
			}
			for _, sid := range ce.extSinkIDs {
				itemSinkSet[sid] = true
				if allMatchedSet != nil {
					allMatchedSet[sid] = true
				}
			}
			q := out.perEventOutboxQ[idx]
			dl := out.perEventDeadLetter[idx]
			itemOutboxQ += q
			itemOutboxDL += dl
			if summary != nil {
				summary.OutboxQueued += q
				summary.OutboxDeadLetter += dl
			}
			isDedup := !out.wideNew[idx]
			if out.wideNew[idx] {
				itemPersisted++
				if summary != nil {
					summary.Persisted++
					summary.PerEventNew[idx] = true
				}
			} else {
				itemDedup++
				if summary != nil {
					summary.DedupSkipped++
				}
			}
			perEvent[evIdx] = model.EventIngestOutcome{
				Status:           "persisted_and_routed",
				Persisted:        true,
				OutboxQueued:     q > 0 || !out.outboxAnyInserted[idx],
				OutboxDeadLetter: dl > 0,
				Dedup:            isDedup,
			}
		}
	}

	var itemMatched []string
	if len(itemSinkSet) > 0 {
		itemMatched = make([]string, 0, len(itemSinkSet))
		for sid := range itemSinkSet {
			itemMatched = append(itemMatched, sid)
		}
		sort.Strings(itemMatched)
	}

	itemStatus := "shadow_only"
	switch {
	case itemWantLocalPG && itemRouted > 0:
		itemStatus = "persisted_and_routed"
	case itemWantLocalPG:
		itemStatus = "persisted"
	case itemRouted > 0 && itemDeadLetterOnly == itemRouted:
		itemStatus = "dead_letter"
	case itemRouted > 0:
		itemStatus = "routed"
	}

	return BatchItemResult{
		Result: model.IngestResult{
			Accepted:         n,
			Persisted:        itemPersisted,
			DedupSkipped:     itemDedup,
			OutboxQueued:     itemOutboxQ,
			OutboxDeadLetter: itemOutboxDL,
			Routed:           itemRouted,
			Unrouted:         itemUnrouted,
			LocalPGPersisted: itemWantLocalPG,
			MatchedSinks:     itemMatched,
			Status:           itemStatus,
			PerEvent:         perEvent,
		},
	}
}

// RouteAndBufferBatch is a compatibility wrapper delegating to the unified ProcessBatch engine (forceLocalPG=false).
func (ps *PostgresStore) RouteAndBufferBatch(ctx context.Context, events []model.TelemetryEvent) (PersistSummary, error) {
	if len(events) == 0 {
		return PersistSummary{}, nil
	}
	summary, err := ps.ProcessBatch(ctx, []BatchItemInput{{Events: events}}, false)
	if err != nil {
		return summary, err
	}
	if len(summary.ItemResults) > 0 && summary.ItemResults[0].Err != nil {
		return summary, summary.ItemResults[0].Err
	}
	return summary, nil
}

// PersistWideTablesOnly lazily ensures product wide tables & views exist and writes telemetry rows
// into PostgreSQL wide tables inside ONE pgx.Tx (without writing sys_outbox). Used by deprecated PGLocalWideSink.
func (ps *PostgresStore) PersistWideTablesOnly(ctx context.Context, events []model.TelemetryEvent) (PersistSummary, error) {
	var summary PersistSummary
	if len(events) == 0 {
		return summary, nil
	}
	if ps.pool == nil {
		return summary, errors.New("nil pgxpool")
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	prepared, byTable, tableOrder, err := ps.prepareWideEvents(events, now)
	if err != nil {
		return summary, err
	}

	for _, tableName := range tableOrder {
		indices := byTable[tableName]
		if err := ps.ensureProductTable(ctx, prepared[indices[0]].product); err != nil {
			return summary, fmt.Errorf("ensure product table %s: %w", tableName, err)
		}
	}

	tx, err := ps.pool.Begin(ctx)
	if err != nil {
		return summary, fmt.Errorf("begin wide-table tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	persisted, dedupSkipped, perEventNew, _, err := insertWideTablesInTx(ctx, tx, prepared, byTable, tableOrder)
	if err != nil {
		return summary, err
	}
	if err := tx.Commit(ctx); err != nil {
		return summary, fmt.Errorf("commit wide-table tx: %w", err)
	}

	summary.Persisted = persisted
	summary.DedupSkipped = dedupSkipped
	summary.PerEventNew = perEventNew

	for _, pe := range prepared {
		if len(pe.cands) > 0 && pe.product != nil {
			ps.queueCandidateFields(pe.product, pe.cands)
		}
	}
	return summary, nil
}

// PersistBatchWithOutbox is a compatibility wrapper delegating to the unified ProcessBatch engine (forceLocalPG=true).
func (ps *PostgresStore) PersistBatchWithOutbox(ctx context.Context, events []model.TelemetryEvent) (PersistSummary, error) {
	if len(events) == 0 {
		return PersistSummary{}, nil
	}
	summary, err := ps.ProcessBatch(ctx, []BatchItemInput{{Events: events}}, true)
	if err != nil {
		return summary, err
	}
	if len(summary.ItemResults) > 0 && summary.ItemResults[0].Err != nil {
		return summary, summary.ItemResults[0].Err
	}
	return summary, nil
}

func splitEventFields(ev model.TelemetryEvent, prod *model.Product, now time.Time) ([]any, []byte, []model.CandidateField) {
	validFixed := make([]model.FixedColumn, 0, len(prod.FixedColumns))
	sourceKeys := make([]string, 0, len(prod.FixedColumns))
	consumedKeys := make(map[string]bool, len(prod.FixedColumns))
	for _, fc := range prod.FixedColumns {
		if store.ValidIdent(fc.Name) && !store.IsReservedColumn(fc.Name) {
			validFixed = append(validFixed, fc)
			sourceKey := strings.TrimSpace(fc.SourceField)
			if sourceKey == "" {
				sourceKey = fc.Name
			}
			sourceKeys = append(sourceKeys, sourceKey)
			consumedKeys[sourceKey] = true
		}
	}

	fixedVals := make([]any, len(validFixed))
	extraMap := make(map[string]any)
	var cands []model.CandidateField

	for i, fc := range validFixed {
		sourceKey := sourceKeys[i]
		rawVal, ok := ev.Fields[sourceKey]
		if !ok && fc.Name == "raw_hex" && sourceKey == "raw_hex" && ev.RawHex != "" {
			rawVal = ev.RawHex
			ok = true
		}
		if !ok || rawVal == nil {
			fixedVals[i] = nil
			continue
		}
		coerced, coercedOK := coerceFixedValue(rawVal, fc.Type)
		if coercedOK {
			fixedVals[i] = coerced
		} else {
			fixedVals[i] = nil
			extraMap[sourceKey] = rawVal
		}
	}

	for k, v := range ev.Fields {
		if consumedKeys[k] {
			continue
		}
		if store.IsReservedColumn(k) {
			continue
		}
		extraMap[k] = v
		if store.ValidIdent(k) {
			unit := ""
			if ev.Units != nil {
				unit = ev.Units[k]
			}
			if unit == "" && prod.UnitDict != nil {
				unit = prod.UnitDict[k]
			}
			cands = append(cands, model.CandidateField{
				Name:         k,
				InferredType: inferPGColumnType(v),
				SampleValue:  v,
				Unit:         unit,
				SeenCount:    1,
				FirstSeen:    now,
				LastSeen:     now,
			})
		}
	}

	if len(extraMap) == 0 {
		return fixedVals, []byte(`{}`), cands
	}
	extraRaw, err := json.Marshal(extraMap)
	if err != nil {
		return fixedVals, []byte(`{}`), cands
	}
	return fixedVals, extraRaw, cands
}

func coerceFixedValue(v any, pgType string) (any, bool) {
	normType, ok := store.NormalizeColumnType(pgType)
	if !ok {
		normType = strings.ToUpper(strings.TrimSpace(pgType))
	}
	switch normType {
	case "DOUBLE PRECISION":
		return toFloat64(v)
	case "BIGINT":
		return toInt64(v)
	case "BOOLEAN":
		return toBool(v)
	case "TEXT":
		return toText(v)
	default:
		return nil, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch val := v.(type) {
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, false
		}
		return val, true
	case float32:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int:
		return float64(val), true
	case int8:
		return float64(val), true
	case int16:
		return float64(val), true
	case int32:
		return float64(val), true
	case int64:
		return float64(val), true
	case uint:
		return float64(val), true
	case uint8:
		return float64(val), true
	case uint16:
		return float64(val), true
	case uint32:
		return float64(val), true
	case uint64:
		return float64(val), true
	case json.Number:
		f, err := val.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case bool:
		if val {
			return 1, true
		}
		return 0, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func toInt64(v any) (int64, bool) {
	switch val := v.(type) {
	case int:
		return int64(val), true
	case int8:
		return int64(val), true
	case int16:
		return int64(val), true
	case int32:
		return int64(val), true
	case int64:
		return val, true
	case uint:
		return int64(val), true
	case uint8:
		return int64(val), true
	case uint16:
		return int64(val), true
	case uint32:
		return int64(val), true
	case uint64:
		if val > math.MaxInt64 {
			return 0, false
		}
		return int64(val), true
	case float32:
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return int64(f), true
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, false
		}
		return int64(val), true
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i, true
		}
		if f, err := val.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return int64(f), true
		}
		return 0, false
	case bool:
		if val {
			return 1, true
		}
		return 0, true
	case string:
		s := strings.TrimSpace(val)
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return i, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return int64(f), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func toBool(v any) (bool, bool) {
	switch val := v.(type) {
	case bool:
		return val, true
	case int:
		return val != 0, true
	case int64:
		return val != 0, true
	case float64:
		return val != 0, true
	case json.Number:
		if f, err := val.Float64(); err == nil {
			return f != 0, true
		}
		return false, false
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(val))
		return b, err == nil
	default:
		return false, false
	}
}

func toText(v any) (string, bool) {
	switch val := v.(type) {
	case string:
		return val, true
	case json.Number:
		return val.String(), true
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64), true
	case int64:
		return strconv.FormatInt(val, 10), true
	case int:
		return strconv.Itoa(val), true
	case bool:
		return strconv.FormatBool(val), true
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val), true
		}
		return string(b), true
	}
}

func inferPGColumnType(v any) string {
	switch val := v.(type) {
	case bool:
		return "BOOLEAN"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "BIGINT"
	case float32, float64:
		return "DOUBLE PRECISION"
	case json.Number:
		if _, err := val.Int64(); err == nil {
			return "BIGINT"
		}
		return "DOUBLE PRECISION"
	default:
		return "TEXT"
	}
}

func computeFallbackDedupKey(ev model.TelemetryEvent) string {
	b, _ := json.Marshal(ev.Fields)
	raw := fmt.Sprintf("%s|%d|%s|%s|%s", ev.DeviceID, ev.DeviceTS.UnixNano(), ev.Protocol, ev.MsgID, string(b))
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])[:32]
}

func fallbackProduct() *model.Product {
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
