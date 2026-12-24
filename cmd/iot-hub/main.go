package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"iot-hub/internal/admin"
	"iot-hub/internal/cluster"
	"iot-hub/internal/codec"
	"iot-hub/internal/config"
	"iot-hub/internal/migrations"
	"iot-hub/internal/model"
	"iot-hub/internal/pipeline"
	"iot-hub/internal/security"
	"iot-hub/internal/sink"
	"iot-hub/internal/source"
	"iot-hub/internal/store"
	"iot-hub/internal/version"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	for _, arg := range os.Args[1:] {
		if arg == "--healthcheck" || arg == "-healthcheck" {
			os.Exit(runHealthcheck())
		}
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}

	initLogger(cfg.LogLevel)
	if err := cfg.ValidateStartupSecurity(); err != nil {
		slog.Error("startup security validation failed", "err", err)
		fmt.Fprintf(os.Stderr, "startup security validation failed: %v\n", err)
		os.Exit(1)
	}
	slog.Info("starting iot-hub",
		"version", version.Version,
		"git_commit", version.GitCommit,
		"build_time", version.BuildTime,
		"mqtt_mode", cfg.MQTTMode,
		"storage_mode", cfg.StorageMode,
		"timescale_enabled", cfg.TimescaleEnabled,
		"cluster_sync_enabled", cfg.ClusterSyncEnabled,
		"cluster_instance_id", cfg.ClusterInstanceID,
		"ingest_workers", cfg.IngestWorkers,
		"outbox_workers_per_sink", cfg.OutboxWorkersPerSink,
		"pg_max_conns", cfg.PGMaxConns,
		"outbox_delivered_retention", cfg.OutboxDeliveredRetention.String(),
		"admin_addr", cfg.AdminAddr,
		"http_addr", cfg.HTTPAddr,
		"https_addr", cfg.HTTPSAddr,
		"tcp_addr", cfg.TCPAddr,
		"udp_addr", cfg.UDPAddr,
		"pqc_enabled", cfg.TLSPQCEnabled,
	)

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	// 1. Connect PostgreSQL pool with startup retry loop
	pool, err := connectPGWithRetry(rootCtx, cfg.PGDSN, cfg.PGMaxConns)
	if err != nil {
		slog.Error("failed to connect postgresql", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	// 2. Run embedded SQL migrations and ensure restricted reader grants
	migCtx, migCancel := context.WithTimeout(rootCtx, 30*time.Second)
	if err := migrations.Run(migCtx, pool); err != nil {
		migCancel()
		slog.Error("database migration failed", "err", err)
		os.Exit(1)
	}
	if err := migrations.EnsureReaderGrants(migCtx, pool, cfg.ReadonlyPGUser); err != nil {
		slog.Warn("ensure reader grants failed", "reader", cfg.ReadonlyPGUser, "err", err)
	}
	migCancel()

	// 3. Security: KeyProvider, TLSManager, Store + Hot Cache, DeviceAuthService
	kms, err := security.NewKeyProvider(cfg.KMSProvider, cfg.MasterKey)
	if err != nil {
		slog.Error("init key provider failed", "err", err)
		os.Exit(1)
	}

	metaStore := store.New(pool, kms, cfg.ReadonlyPGUser)
	cache := store.NewCache(metaStore, cfg.DeviceOfflineTimeout)
	if cfg.StorageMode == "legacy_pg_primary" {
		slog.Warn("IOT_STORAGE_MODE=legacy_pg_primary is deprecated; forcing local_pg_enabled=true for all products in-memory; migrate to per-product local_pg_enabled checkbox")
		metaStore.SetForceLocalPG(true)
		cache.SetForceLocalPG(true)
	}
	metaStore.SetTimescaleConfig(store.TimescaleConfig{
		Mode:          cfg.TimescaleEnabled,
		ChunkInterval: cfg.TimescaleChunkInterval,
		CompressAfter: cfg.TimescaleCompressAfter,
		RetentionDays: cfg.TimescaleRetentionDays,
	})
	tsTimeout := cfg.TimescaleInitTimeout
	if tsTimeout <= 0 {
		tsTimeout = 2 * time.Minute
	}
	tsCtx, tsCancel := context.WithTimeout(rootCtx, tsTimeout)
	if err := metaStore.InitTimescale(tsCtx); err != nil {
		tsCancel()
		slog.Error("timescaledb initialization failed", "err", err)
		os.Exit(1)
	}
	tsCancel()
	if err := cache.Reload(rootCtx); err != nil {
		slog.Error("initial store cache reload failed", "err", err)
		os.Exit(1)
	}

	tlsMgr, tlsErr := security.NewTLSManager(cfg.TLSCertPath, cfg.TLSKeyPath, cfg.TLSCAPath, cfg.TLSPQCEnabled, cfg.TLSPQCFallback)
	if tlsErr != nil {
		slog.Warn("initial TLS cert load failed (TLS listeners bound; handshakes await cert provisioning and reload)", "err", tlsErr)
	}

	authSvc := security.NewDeviceAuthService(
		metaStore,
		cache,
		kms,
		cfg.TLSCAPath,
		cfg.TLSCAKeyPath,
		cfg.StrictRegistration,
		cfg.SecretGraceWindow,
	)

	// 4. Sinks, PostgresStore, Ingester, OutboxDispatcher, and Multi-Instance Cluster Sync Bus
	clusterBus := cluster.NewBus(cluster.Options{
		Enabled:    cfg.ClusterSyncEnabled,
		DSN:        cfg.PGDSN,
		Pool:       pool,
		InstanceID: cfg.ClusterInstanceID,
	})
	publishCluster := func(ctx context.Context, eventType, targetID string) {
		if ctx == nil {
			ctx = context.Background()
		}
		pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := clusterBus.Publish(pubCtx, eventType, targetID); err != nil {
			slog.Warn("cluster publish failed", "type", eventType, "target_id", targetID, "err", err)
		}
	}

	sinkMgr := sink.NewManager(metaStore, kms)
	pgStore := sink.NewPostgresStore(pool, metaStore, cache)
	ingester := pipeline.NewIngester(cfg, pgStore, metaStore)
	outbox := pipeline.NewOutboxDispatcher(metaStore, sinkMgr, cfg.OutboxBatchSize, cfg.OutboxPollInterval)
	outbox.SetWorkersPerSink(cfg.OutboxWorkersPerSink)

	ingester.SetCache(cache)
	sinkMgr.SetLocalPGStore(pgStore, ingester.RecordLocalPGPersisted)
	outbox.SetOnBacklogChanged(pgStore.AdjustSinkBacklog)
	pgStore.SetOnOutboxEnqueued(outbox.NotifyNewOutbox)
	outbox.SetCleanupPolicy(cfg.OutboxDeliveredRetention, cfg.OutboxCleanupInterval)
	outbox.SetOnSinkFinalized(func(cctx context.Context) {
		_ = cache.Reload(cctx)
		publishCluster(cctx, cluster.EventCacheReload, "")
		publishCluster(cctx, cluster.EventSinkReload, "")
	})
	ingester.SetOutboxCleanedFn(outbox.CleanedCount)
	ingester.SetOldestPendingAgeFn(outbox.OldestPendingAgeSec)
	ingester.SetOutboxCountsFn(func(cctx context.Context) (model.OutboxCounts, error) {
		bySink, err := metaStore.GetOutboxActiveAndDeadCountsBySink(cctx)
		if err != nil {
			return model.OutboxCounts{}, err
		}
		var total model.OutboxCounts
		for _, c := range bySink {
			total.Pending += c.Pending
			total.Processing += c.Processing
			total.Retrying += c.Retrying
			total.DeadLetter += c.DeadLetter
		}
		for _, cnt := range outbox.CachedDeliveredCountsBySink(cctx) {
			total.Delivered += cnt
		}
		total.Total = total.Pending + total.Processing + total.Retrying + total.Delivered + total.DeadLetter
		return total, nil
	})

	// Start background flushers & pipeline workers
	bgCtx, bgCancel := context.WithCancel(context.Background())
	var bgWG sync.WaitGroup
	bgWG.Add(2)
	go func() {
		defer bgWG.Done()
		cache.StartTouchFlusher(bgCtx, cfg.DeviceTouchFlushInterval)
	}()
	go func() {
		defer bgWG.Done()
		pgStore.StartCandidateFlusher(bgCtx, 2*time.Second)
	}()
	ingester.Start(bgCtx)
	if err := outbox.Start(rootCtx); err != nil {
		slog.Error("start outbox dispatcher failed", "err", err)
		os.Exit(1)
	}

	// 5. Codecs & Southbound Sources
	codecs := codec.NewRegistry()
	kickReg := source.NewKickRegistry()

	sourceCtx, sourceCancel := context.WithCancel(context.Background())
	var sourceWG sync.WaitGroup

	startSource := func(name string, fn func(context.Context) error) {
		sourceWG.Add(1)
		go func() {
			defer sourceWG.Done()
			if err := fn(sourceCtx); err != nil && sourceCtx.Err() == nil {
				slog.Error("source exited with error", "source", name, "err", err)
			}
		}()
	}

	var extMQTT *source.ExternalMQTTSource
	var embMQTT *source.EmbeddedMQTTSource
	if strings.EqualFold(cfg.MQTTMode, "external") {
		extMQTT = source.NewExternalMQTTSource(cfg, authSvc, metaStore, cache, codecs, ingester.Ingest, ingester)
		extMQTT.SetTLSManager(tlsMgr)
		kickReg.Register(extMQTT.AsKickable())
		startSource(extMQTT.Name(), extMQTT.Start)
	} else {
		embMQTT = source.NewEmbeddedMQTTSource(cfg, authSvc, tlsMgr, metaStore, cache, codecs, ingester.Ingest, ingester)
		kickReg.Register(embMQTT)
		startSource(embMQTT.Name(), embMQTT.Start)
	}

	httpSrc := source.NewHTTPSource(cfg, authSvc, tlsMgr, metaStore, cache, codecs, ingester.Ingest, ingester)
	httpSrc.SetClusterPublisher(publishCluster)
	startSource(httpSrc.Name(), httpSrc.Start)

	tcpSrc := source.NewTCPSource(cfg, authSvc, tlsMgr, metaStore, cache, codecs, ingester.Ingest, ingester)
	kickReg.Register(tcpSrc)
	startSource(tcpSrc.Name(), tcpSrc.Start)

	udpSrc := source.NewUDPJT808NTRIPSource(cfg, authSvc, metaStore, cache, codecs, ingester.Ingest, ingester)
	kickReg.Register(udpSrc)
	startSource(udpSrc.Name(), udpSrc.Start)

	// 6. Admin Console, Read-Only Downstream API Server, & Multi-Instance Cluster Sync Bus
	adminSrv := admin.NewServer(cfg, metaStore, cache, authSvc, tlsMgr, sinkMgr, ingester, outbox, kickReg, extMQTT)
	adminSrv.SetBacklogInvalidator(pgStore.InvalidateSinkBacklog)
	adminSrv.SetEnsuredTableInvalidator(pgStore.InvalidateEnsuredTable)
	syncCtx, syncCancel := context.WithTimeout(rootCtx, 5*time.Second)
	adminSrv.SyncSessionEpoch(syncCtx)
	syncCancel()

	hooks := clusterEventHooks{
		reloadCache:       cache.Reload,
		reloadDevice:      cache.ReloadDevice,
		reloadProduct:     cache.ReloadProduct,
		reloadSinks:       outbox.ReloadSinks,
		kickDevice:        kickReg.KickLocalDevices,
		kickDisallowed:    kickReg.KickDisallowed,
		invalidateTable:   pgStore.InvalidateEnsuredTable,
		invalidateBacklog: pgStore.InvalidateSinkBacklog,
		revokeSessions:    adminSrv.RevokeSessions,
		syncSessionEpoch:  adminSrv.SyncSessionEpoch,
		reloadTLS: func() error {
			if tlsMgr == nil {
				return nil
			}
			return tlsMgr.Reload()
		},
	}
	clusterBus.SetOnEvent(func(evCtx context.Context, ev cluster.Event) {
		dispatchClusterEvent(evCtx, ev, hooks)
	})
	clusterBus.SetOnFirstConnect(func(rctx context.Context) {
		resyncClusterState(rctx, hooks)
	})
	clusterBus.SetOnReconnect(func(rctx context.Context) {
		resyncClusterState(rctx, hooks)
	})
	adminSrv.SetClusterPublisher(publishCluster)
	adminSrv.SetTimescaleStatusFn(func(ctx context.Context) any {
		return metaStore.GetTimescaleStatus(ctx)
	})
	buildLocalClusterStatus := func() model.ClusterStatus {
		var spool *model.MQTTSpoolStatus
		var businessAck *model.BusinessAckStatus
		if extMQTT != nil {
			st := extMQTT.SpoolStats()
			spool = &st
			ackSt := extMQTT.BusinessAckStats()
			businessAck = &ackSt
		} else if embMQTT != nil {
			ackSt := embMQTT.BusinessAckStats()
			businessAck = &ackSt
		}
		return buildClusterStatusWithSpool(clusterBus.Status(), cfg.MQTTMode, spool, businessAck)
	}
	adminSrv.SetClusterStatusFn(func() any {
		return buildLocalClusterStatus()
	})
	if extMQTT != nil {
		adminSrv.SetSpoolStatsFn(extMQTT.SpoolStats)
		wireMQTTSpoolDLQHooks(adminSrv, extMQTT)
	}
	upsertReplicaSnapshot := func(ctx context.Context) {
		st := buildLocalClusterStatus()
		uCtx, uCancel := context.WithTimeout(ctx, 3*time.Second)
		defer uCancel()
		if err := admin.UpsertClusterReplicaSnapshot(uCtx, pool, admin.ClusterReplicaSnapshot{
			InstanceID:  st.InstanceID,
			MQTTMode:    st.MQTTMode,
			Enabled:     st.Enabled,
			Connected:   st.Connected,
			UpdatedAt:   time.Now().UTC(),
			Spool:       st.Spool,
			BusinessAck: st.BusinessAck,
		}); err != nil && uCtx.Err() == nil {
			slog.Warn("cluster replica snapshot upsert failed", "instance_id", st.InstanceID, "err", err)
		}
	}
	upsertReplicaSnapshot(rootCtx)
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
				upsertReplicaSnapshot(bgCtx)
			}
		}
	}()

	var clusterWG sync.WaitGroup
	clusterWG.Add(1)
	go func() {
		defer clusterWG.Done()
		if err := clusterBus.Start(rootCtx); err != nil && rootCtx.Err() == nil {
			slog.Error("cluster bus exited with error", "err", err)
		}
	}()

	startSource("admin_http", adminSrv.Start)

	// 7. Signal loop: SIGHUP hot reload, SIGINT/SIGTERM graceful drain
	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)

	for sig := range sigCh {
		if sig == syscall.SIGHUP {
			slog.Info("received SIGHUP: reloading TLS certificates, metadata cache, and sinks")
			rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
			if tlsMgr != nil {
				if err := tlsMgr.Reload(); err != nil {
					slog.Warn("SIGHUP tls reload failed", "err", err)
				} else {
					publishCluster(rctx, cluster.EventTLSReload, "server")
				}
			}
			if err := cache.Reload(rctx); err != nil {
				slog.Warn("SIGHUP cache reload failed", "err", err)
			}
			if err := outbox.ReloadSinks(rctx); err != nil {
				slog.Warn("SIGHUP sink reload failed", "err", err)
			}
			pgStore.InvalidateEnsuredTable("")
			pgStore.InvalidateSinkBacklog("")
			rcancel()
			continue
		}

		slog.Info("received shutdown signal, draining gracefully", "signal", sig.String())
		break
	}

	// Stop southbound & admin listeners first so no new traffic arrives;
	// in-flight items continue draining via independent bounded shutdown contexts.
	sourceCancel()
	waitGroupWithTimeout(&sourceWG, 15*time.Second)

	// Drain bounded ingest queue to PostgreSQL and finish in-flight outbox deliveries
	ingCtx, ingCancel := context.WithTimeout(context.Background(), 18*time.Second)
	if err := ingester.Shutdown(ingCtx); err != nil {
		slog.Warn("ingester shutdown timeout", "err", err)
	}
	ingCancel()

	outCtx, outCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := outbox.Shutdown(outCtx); err != nil {
		slog.Warn("outbox shutdown timeout", "err", err)
	}
	outCancel()

	// Flush pending device touches, shadows, and candidate JSONB fields before closing pool
	bgCancel()
	waitGroupWithTimeout(&bgWG, 5*time.Second)

	if err := sinkMgr.Close(); err != nil {
		slog.Warn("close sink manager failed", "err", err)
	}
	rootCancel()
	waitGroupWithTimeout(&clusterWG, 5*time.Second)
	slog.Info("iot-hub stopped cleanly")
}

type clusterEventHooks struct {
	reloadCache       func(ctx context.Context) error
	reloadDevice      func(ctx context.Context, deviceID string) error
	reloadProduct     func(ctx context.Context, productID string) error
	reloadSinks       func(ctx context.Context) error
	kickDevice        func(deviceID string) int
	kickDisallowed    func(ctx context.Context) int
	invalidateTable   func(tableName string)
	invalidateBacklog func(sinkID string)
	revokeSessions    func()
	syncSessionEpoch  func(ctx context.Context)
	reloadTLS         func() error
}

func splitCommaIDs(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		id := strings.TrimSpace(p)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

func dispatchClusterEvent(evCtx context.Context, ev cluster.Event, hooks clusterEventHooks) {
	if evCtx == nil {
		evCtx = context.Background()
	}
	opCtx, cancel := context.WithTimeout(evCtx, 10*time.Second)
	defer cancel()

	switch ev.Type {
	case cluster.EventCacheReload:
		target := strings.TrimSpace(ev.TargetID)
		switch {
		case strings.HasPrefix(target, "device:") && hooks.reloadDevice != nil:
			if devID := strings.TrimSpace(strings.TrimPrefix(target, "device:")); devID != "" {
				if err := hooks.reloadDevice(opCtx, devID); err != nil {
					slog.Warn("cluster device reload failed", "from", ev.InstanceID, "device_id", devID, "err", err)
				}
				return
			}
		case strings.HasPrefix(target, "product:") && hooks.reloadProduct != nil:
			if prodID := strings.TrimSpace(strings.TrimPrefix(target, "product:")); prodID != "" {
				if err := hooks.reloadProduct(opCtx, prodID); err != nil {
					slog.Warn("cluster product reload failed", "from", ev.InstanceID, "product_id", prodID, "err", err)
				}
				return
			}
		}
		if hooks.reloadCache != nil {
			if err := hooks.reloadCache(opCtx); err != nil {
				slog.Warn("cluster cache reload failed", "from", ev.InstanceID, "target_id", ev.TargetID, "err", err)
			}
		}
	case cluster.EventSinkReload:
		if hooks.reloadSinks != nil {
			if err := hooks.reloadSinks(opCtx); err != nil {
				slog.Warn("cluster sink reload failed", "from", ev.InstanceID, "target_id", ev.TargetID, "err", err)
			}
		}
	case cluster.EventKickDevice:
		rawTarget := strings.TrimSpace(ev.TargetID)
		kickOnly := strings.HasPrefix(rawTarget, "kick_only:")
		if kickOnly {
			rawTarget = strings.TrimPrefix(rawTarget, "kick_only:")
		}
		ids := splitCommaIDs(rawTarget)
		if !kickOnly {
			// Always refresh metadata cache BEFORE kicking so an immediate reconnect sees the disabled/revoked/deleted status.
			if len(ids) > 0 && len(ids) <= 10 && hooks.reloadDevice != nil {
				for _, id := range ids {
					if err := hooks.reloadDevice(opCtx, id); err != nil {
						slog.Warn("cluster pre-kick device reload failed", "from", ev.InstanceID, "device_id", id, "err", err)
					}
				}
			} else if hooks.reloadCache != nil {
				if err := hooks.reloadCache(opCtx); err != nil {
					slog.Warn("cluster pre-kick cache reload failed", "from", ev.InstanceID, "target_id", ev.TargetID, "err", err)
				}
			}
		}
		if hooks.kickDevice != nil {
			for _, id := range ids {
				kicked := hooks.kickDevice(id)
				slog.Info("cluster kick device applied", "from", ev.InstanceID, "device_id", id, "kicked", kicked)
			}
		}
	case cluster.EventInvalidateTable:
		if hooks.invalidateTable != nil {
			hooks.invalidateTable(ev.TargetID)
		}
	case cluster.EventInvalidateBacklog:
		if hooks.invalidateBacklog != nil {
			hooks.invalidateBacklog(ev.TargetID)
		}
	case cluster.EventSessionRevoke:
		// Local epoch bump only — never re-broadcast to prevent loops.
		if hooks.revokeSessions != nil {
			hooks.revokeSessions()
		}
	case cluster.EventTLSReload:
		if hooks.reloadTLS != nil {
			if err := hooks.reloadTLS(); err != nil {
				slog.Warn("cluster tls reload failed", "from", ev.InstanceID, "err", err)
			}
		}
	}
}

func resyncClusterState(rctx context.Context, hooks clusterEventHooks) {
	if rctx == nil {
		rctx = context.Background()
	}
	opCtx, cancel := context.WithTimeout(rctx, 15*time.Second)
	defer cancel()

	if hooks.reloadCache != nil {
		if err := hooks.reloadCache(opCtx); err != nil {
			slog.Warn("cluster reconnect cache reload failed", "err", err)
		}
	}
	if hooks.reloadSinks != nil {
		if err := hooks.reloadSinks(opCtx); err != nil {
			slog.Warn("cluster reconnect sink reload failed", "err", err)
		}
	}
	if hooks.invalidateTable != nil {
		hooks.invalidateTable("")
	}
	if hooks.invalidateBacklog != nil {
		hooks.invalidateBacklog("")
	}
	if hooks.syncSessionEpoch != nil {
		hooks.syncSessionEpoch(opCtx)
	}
	if hooks.reloadTLS != nil {
		if err := hooks.reloadTLS(); err != nil {
			slog.Warn("cluster reconnect tls reload failed", "err", err)
		}
	}
	if hooks.kickDisallowed != nil {
		if kicked := hooks.kickDisallowed(opCtx); kicked > 0 {
			slog.Info("cluster reconnect kicked disallowed sessions", "count", kicked)
		}
	}
}

func buildClusterStatus(st cluster.Status, mqttMode string) model.ClusterStatus {
	return buildClusterStatusWithSpool(st, mqttMode, nil)
}

func buildClusterStatusWithSpool(st cluster.Status, mqttMode string, spool *model.MQTTSpoolStatus, businessAck ...*model.BusinessAckStatus) model.ClusterStatus {
	var ack *model.BusinessAckStatus
	if len(businessAck) > 0 {
		ack = businessAck[0]
	}
	return model.ClusterStatus{
		Enabled:        st.Enabled,
		InstanceID:     st.InstanceID,
		Connected:      st.Connected,
		MQTTMode:       mqttMode,
		EventsSent:     st.EventsSent,
		EventsReceived: st.EventsReceived,
		Reconnects:     st.Reconnects,
		LastEventAt:    st.LastEventAt,
		Spool:          spool,
		BusinessAck:    ack,
	}
}

type mqttSpoolDLQHookSetter interface {
	SetMQTTSpoolDLQHooks(
		listFn func(limit int) (any, error),
		replayFn func(ids []string) (int, error),
		deleteFn func(ids []string) (int, error),
	)
}

func wireMQTTSpoolDLQHooks(target any, ext *source.ExternalMQTTSource) {
	if target == nil || ext == nil {
		return
	}
	setter, ok := target.(mqttSpoolDLQHookSetter)
	if !ok {
		return
	}
	setter.SetMQTTSpoolDLQHooks(
		func(limit int) (any, error) {
			return ext.ListSpoolDLQ(limit)
		},
		ext.ReplaySpoolDLQ,
		ext.DeleteSpoolDLQ,
	)
}

func runHealthcheck() int {
	addr := strings.TrimSpace(os.Getenv("IOT_ADMIN_ADDR"))
	if addr == "" {
		addr = strings.TrimSpace(os.Getenv("ADMIN_ADDR"))
	}
	port := "8088"
	if addr != "" {
		if _, p, err := net.SplitHostPort(addr); err == nil && p != "" {
			port = p
		} else if trimmed := strings.TrimPrefix(addr, ":"); trimmed != "" && !strings.Contains(trimmed, ":") {
			port = trimmed
		}
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://127.0.0.1:" + port + "/api/v1/healthz")
	if err != nil {
		return 1
	}
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return 0
	}
	return 1
}

func initLogger(level string) {
	lvl := slog.LevelInfo
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	slog.SetDefault(slog.New(h))
}

func connectPGWithRetry(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse pg dsn: %w", err)
	}
	if maxConns > 0 {
		poolCfg.MaxConns = maxConns
	}

	var lastErr error
	for attempt := 1; attempt <= 30; attempt++ {
		cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		pool, err := pgxpool.NewWithConfig(cctx, poolCfg)
		if err == nil {
			if pingErr := pool.Ping(cctx); pingErr == nil {
				cancel()
				slog.Info("connected to postgresql", "attempt", attempt)
				return pool, nil
			} else {
				lastErr = pingErr
				pool.Close()
			}
		} else {
			lastErr = err
		}
		cancel()

		slog.Warn("waiting for postgresql", "attempt", attempt, "err", lastErr)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return nil, fmt.Errorf("postgresql unreachable after retries: %w", lastErr)
}

func waitGroupWithTimeout(wg *sync.WaitGroup, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		slog.Warn("timed out waiting for sources to stop")
	}
}
