/* IoT-Hub Ops Console — Tab 1: Overview, Dual-Exit Telemetry, TLS/PQC, TimescaleDB & Cluster Status */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});
  const {
    state, SVG, api, esc, fmtNum, fmtTime, toast,
    isLocalPGWideSinkType, sinkTypeLabel, sinkLifecycleBadgeHTML
  } = H;

  const htmlSnapshotCache = new WeakMap();
  function setHTMLIfChanged(el, nextHTML) {
    if (!el) return false;
    if (htmlSnapshotCache.get(el) === nextHTML) return false;
    htmlSnapshotCache.set(el, nextHTML);
    el.innerHTML = nextHTML;
    return true;
  }

  function fmtBytes(bytes) {
    const n = Number(bytes || 0);
    if (!isFinite(n) || n <= 0) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB', 'TB'];
    let idx = 0;
    let val = n;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx++;
    }
    return (idx === 0 ? String(Math.round(val)) : val.toFixed(1)) + ' ' + units[idx];
  }

  function fmtAgeSec(sec) {
    const n = Number(sec || 0);
    if (!isFinite(n) || n <= 0) return '0s';
    if (n < 60) return n.toFixed(1) + 's';
    if (n < 3600) return Math.floor(n / 60) + 'm ' + Math.round(n % 60) + 's';
    return Math.floor(n / 3600) + 'h ' + Math.floor((n % 3600) / 60) + 'm';
  }

  function renderPhase2RuntimeCards(data) {
    const grid = document.getElementById('phase2StatusGrid');
    const tsCard = document.getElementById('timescaleStatusCard');
    const clCard = document.getElementById('clusterStatusCard');
    if (!grid) return;

    const ts = data && data.timescale && typeof data.timescale === 'object' ? data.timescale : null;
    const cl = data && data.cluster && typeof data.cluster === 'object' ? data.cluster : null;

    if (!ts && !cl) {
      grid.classList.add('hidden');
      if (tsCard) tsCard.classList.add('hidden');
      if (clCard) clCard.classList.add('hidden');
      return;
    }

    grid.classList.remove('hidden');
    grid.classList.toggle('single-col', Boolean(ts) !== Boolean(cl));

    // Card 1: TimescaleDB Hypertable & Compression Status
    if (tsCard) {
      if (!ts) {
        tsCard.classList.add('hidden');
      } else {
        tsCard.classList.remove('hidden');
        const badgeEl = document.getElementById('tsStatusBadge');
        const modeVerEl = document.getElementById('tsModeVersion');
        const policyEl = document.getElementById('tsPolicy');
        const retentionEl = document.getElementById('tsRetention');
        const countsEl = document.getElementById('tsCounts');
        const noticeEl = document.getElementById('tsLicenseNotice');

        const mode = String(ts.mode || 'auto');
        const ver = String(ts.version || '').trim();
        const enabled = !!ts.enabled;
        const available = !!ts.available;

        if (badgeEl) {
          if (enabled) {
            badgeEl.className = 'badge ok';
            badgeEl.textContent = ver ? ('Enabled v' + ver) : 'Hypertable compression enabled';
          } else if (mode === 'false') {
            badgeEl.className = 'badge neutral';
            badgeEl.textContent = 'Disabled (standard PG)';
          } else if (!available) {
            badgeEl.className = 'badge info';
            badgeEl.textContent = 'Standard PG wide table (extension not installed)';
          } else {
            badgeEl.className = 'badge warn';
            badgeEl.textContent = 'Extension available · not enabled';
          }
        }

        if (modeVerEl) {
          const verText = available ? ('TimescaleDB ' + (ver || 'installed')) : 'Standard PostgreSQL (no extension)';
          modeVerEl.textContent = `Mode: ${mode} · ${verText}`;
        }

        if (policyEl) {
          if (enabled) {
            const chunk = ts.chunk_interval || '7 days';
            const comp = ts.compress_after || '7 days';
            policyEl.textContent = `Chunk ${chunk} · Auto columnar compression after ${comp}`;
          } else {
            policyEl.textContent = 'Standard relational wide table (zero extra DDL overhead)';
          }
        }

        if (retentionEl) {
          const days = Number(ts.retention_days || 0);
          retentionEl.textContent = days > 0 ? `Auto-drop old chunks after ${fmtNum(days)} days` : 'Retain forever (auto-expiration disabled)';
        }

        if (countsEl) {
          countsEl.textContent = `${fmtNum(ts.hypertables_count)} hypertables · ${fmtNum(ts.compressed_chunks_count)} compressed chunks`;
        }

        if (noticeEl) {
          const noticeText = String(ts.license_notice || '').trim();
          if (noticeText) {
            noticeEl.textContent = noticeText;
            noticeEl.classList.remove('hidden');
          } else {
            noticeEl.textContent = '';
            noticeEl.classList.add('hidden');
          }
        }
      }
    }

    // Card 2: Multi-Instance Cluster Bus & Broker Status
    if (clCard) {
      if (!cl) {
        clCard.classList.add('hidden');
      } else {
        clCard.classList.remove('hidden');
        const badgeEl = document.getElementById('clusterStatusBadge');
        const instEl = document.getElementById('clusterInstanceId');
        const brokerEl = document.getElementById('clusterMqttMode');
        const syncEl = document.getElementById('clusterSyncStats');
        const lastEl = document.getElementById('clusterLastEvent');

        const clEnabled = !!cl.enabled;
        const connected = !!cl.connected;
        const mqttMode = String(cl.mqtt_mode || (data && data.mqtt_mode) || 'embedded');

        if (badgeEl) {
          if (!clEnabled) {
            badgeEl.className = 'badge neutral';
            badgeEl.textContent = 'Single-instance mode';
          } else if (connected) {
            badgeEl.className = 'badge ok';
            badgeEl.textContent = 'Cluster bus connected';
          } else {
            badgeEl.className = 'badge warn';
            badgeEl.textContent = 'Bus reconnecting';
          }
        }

        if (instEl) {
          instEl.textContent = cl.instance_id || '-';
          instEl.title = cl.instance_id || '';
        }

        if (brokerEl) {
          const brokerHTML = mqttMode === 'external'
            ? '<span class="badge purple">External Broker (NanoMQ / $share)</span>'
            : `<span class="badge info">Embedded Broker (${esc(mqttMode)})</span>`;
          setHTMLIfChanged(brokerEl, brokerHTML);
        }

        if (syncEl) {
          if (!clEnabled) {
            syncEl.textContent = 'Multi-instance sync disabled (IOT_CLUSTER_SYNC_ENABLED=false)';
          } else {
            syncEl.textContent = `Sent ${fmtNum(cl.events_sent)} · Received ${fmtNum(cl.events_received)} · Reconnects ${fmtNum(cl.reconnects)}`;
          }
        }

        if (lastEl) {
          lastEl.textContent = cl.last_event_at ? fmtTime(cl.last_event_at) : 'No sync events yet';
        }

        const spool = cl && cl.spool && typeof cl.spool === 'object' ? cl.spool : null;
        const spoolAgg = cl && cl.spool_aggregate && typeof cl.spool_aggregate === 'object' ? cl.spool_aggregate : null;
        const replicas = cl && Array.isArray(cl.replicas) ? cl.replicas : [];
        let spoolRow = document.getElementById('clusterSpoolRow');
        if (!spoolRow) {
          const kvList = clCard.querySelector('.kv-list');
          if (kvList) {
            spoolRow = document.createElement('div');
            spoolRow.id = 'clusterSpoolRow';
            spoolRow.className = 'kv-row hidden';
            spoolRow.innerHTML = '<span>External MQTT spool queue</span><span id="clusterSpoolStats">-</span>';
            kvList.appendChild(spoolRow);
          }
        }
        let spoolAlertBox = document.getElementById('clusterSpoolAlert');
        if (!spoolAlertBox) {
          spoolAlertBox = document.createElement('div');
          spoolAlertBox.id = 'clusterSpoolAlert';
          spoolAlertBox.className = 'confirm-warn-box hidden';
          spoolAlertBox.addEventListener('click', (e) => {
            if (!e.target.closest('#clusterSpoolGoDlqBtn')) return;
            window.switchTab('ops');
            if (typeof H.switchOpsTab === 'function') H.switchOpsTab('sim');
            setTimeout(() => {
              const card = document.getElementById('mqttSpoolDlqCard');
              if (card && typeof card.scrollIntoView === 'function') {
                card.scrollIntoView({ behavior: 'smooth', block: 'start' });
              }
            }, 80);
          });
          clCard.appendChild(spoolAlertBox);
        }
        const spoolEl = document.getElementById('clusterSpoolStats');
        const effectiveSpool = spoolAgg || spool;
        if (spoolRow && spoolEl) {
          if (!effectiveSpool) {
            spoolRow.classList.add('hidden');
            spoolEl.textContent = '-';
            htmlSnapshotCache.delete(spoolEl);
            renderClusterAlerts(spoolAlertBox, null);
          } else {
            spoolRow.classList.remove('hidden');
            const isAgg = !!(spoolAgg && Number(spoolAgg.replica_count || 0) > 1);
            const spoolMode = String((spool && spool.mode) || 'failover').trim() || 'failover';
            const modeTag = spoolMode === 'always'
              ? '<span class="badge info">mode: always</span>'
              : `<span class="badge neutral">mode: ${esc(spoolMode)}</span>`;
            let storeBadge;
            if (isAgg) {
              storeBadge = `<span class="badge info">Cluster total (${fmtNum(spoolAgg.replica_count)} replicas)</span>`;
            } else if (spool && spool.enabled === false) {
              storeBadge = '<span class="badge neutral">Disabled</span>';
            } else if (spool && spool.durable) {
              storeBadge = '<span class="badge ok">Disk WAL durable</span>';
            } else if (!spool && Number(spoolAgg.durable_replicas || 0) > 0) {
              storeBadge = '<span class="badge ok">Disk WAL durable</span>';
            } else {
              storeBadge = '<span class="badge warn">In-memory spool</span>';
            }
            const pendingNum = Number(effectiveSpool.pending_events || 0);
            const pendingBytes = Number(effectiveSpool.pending_bytes || 0);
            const oldestAgeSec = Number(effectiveSpool.oldest_pending_age_sec || 0);
            const withheldAckNum = Number(effectiveSpool.withheld_ack_total || 0);
            const dlqEvents = Number(effectiveSpool.dead_letter_events || 0);
            const dlqBytes = Number(effectiveSpool.dead_letter_bytes || 0);
            const bpAlert = effectiveSpool.backpressure_alert === true;
            const droppedNum = Number(effectiveSpool.dropped_total || 0);

            const warnBadges = [];
            if (bpAlert) {
              warnBadges.push('<span class="badge err">Backpressure · ACK withheld</span>');
            }
            if (dlqEvents > 0) {
              warnBadges.push(`<span class="badge err">DLQ ${fmtNum(dlqEvents)}</span>`);
            }

            const withheldHTML = withheldAckNum > 0
              ? `<span class="text-warn">ACK withheld ${fmtNum(withheldAckNum)}</span>`
              : `ACK withheld ${fmtNum(withheldAckNum)}`;
            const dlqHTML = dlqEvents > 0
              ? `<span class="text-err">DLQ ${fmtNum(dlqEvents)} (${esc(fmtBytes(dlqBytes))})</span>`
              : `DLQ ${fmtNum(dlqEvents)}`;
            const droppedHTML = droppedNum > 0
              ? `<span class="text-err">Dropped ${fmtNum(droppedNum)}</span>`
              : `Dropped ${fmtNum(droppedNum)}`;
            let diskText = '';
            if (spool) {
              const diskFreeBytes = Number(spool.disk_free_bytes || 0);
              const minFreeBytes = Number(spool.min_free_bytes || 0);
              diskText = minFreeBytes > 0
                ? ` · Local disk free ${esc(fmtBytes(diskFreeBytes))} / threshold ${esc(fmtBytes(minFreeBytes))}`
                : ` · Local disk free ${esc(fmtBytes(diskFreeBytes))}`;
            }
            const lastErr = String((spool && spool.last_error) || '').trim();
            const errHTML = lastErr
              ? ` · <span class="text-err" title="${esc(lastErr)}">Error: ${esc(lastErr.length > 40 ? lastErr.slice(0, 40) + '...' : lastErr)}</span>`
              : '';
            const dirTip = (spool && spool.spool_dir) ? ` title="WAL dir: ${esc(spool.spool_dir)}"` : '';

            setHTMLIfChanged(
              spoolEl,
              `${storeBadge} ${modeTag}${warnBadges.length ? ' ' + warnBadges.join(' ') : ''}` +
              ` <span class="muted"${dirTip}>Pending ${fmtNum(pendingNum)} (${esc(fmtBytes(pendingBytes))}) · Oldest ${esc(fmtAgeSec(oldestAgeSec))} · Replayed ${fmtNum(effectiveSpool.replayed_total)} · ${withheldHTML} · ${dlqHTML} · ${droppedHTML}${diskText}${errHTML}</span>`
            );

            renderClusterAlerts(spoolAlertBox, {
              bpAlert,
              dlqEvents,
              dlqBytes,
              pendingNum,
              withheldAckNum,
              replicas
            });
          }
        }

        const businessAck = cl && cl.business_ack && typeof cl.business_ack === 'object' ? cl.business_ack : null;
        const ackAgg = cl && cl.business_ack_aggregate && typeof cl.business_ack_aggregate === 'object' ? cl.business_ack_aggregate : null;
        let ackRow = document.getElementById('clusterBusinessAckRow');
        if (!ackRow) {
          const kvList = clCard.querySelector('.kv-list');
          if (kvList) {
            ackRow = document.createElement('div');
            ackRow.id = 'clusterBusinessAckRow';
            ackRow.className = 'kv-row hidden';
            ackRow.innerHTML = '<span>Device Business ACK</span><span id="clusterBusinessAckStats">-</span>';
            kvList.appendChild(ackRow);
          }
        }
        const ackEl = document.getElementById('clusterBusinessAckStats');
        const effectiveAck = ackAgg || businessAck;
        if (ackRow && ackEl) {
          if (!effectiveAck) {
            ackRow.classList.add('hidden');
            ackEl.textContent = '-';
          } else {
            ackRow.classList.remove('hidden');
            const isAckAgg = !!(ackAgg && Number(ackAgg.replica_count || 0) > 1);
            const ackEnabled = (businessAck && businessAck.enabled === true) || (ackAgg && Number(ackAgg.enabled_replicas || 0) > 0);
            const modeBadge = ackEnabled
              ? '<span class="badge ok">Enabled globally</span>'
              : '<span class="badge info">Per product</span>';
            const aggTag = isAckAgg ? ` <span class="badge neutral">Cluster ${fmtNum(ackAgg.replica_count)} replicas total</span>` : '';
            const batchWindowMs = Number((businessAck && businessAck.batch_window_ms) || 0);
            const qosVal = Number((businessAck && businessAck.qos) || 0);
            const sentTotal = Number(effectiveAck.sent_total || 0);
            const ackedEventsTotal = Number(effectiveAck.acked_events_total || 0);
            const batchFlushesTotal = Number(effectiveAck.batch_flushes_total || 0);
            const dedupAckedTotal = Number(effectiveAck.dedup_acked_total || 0);
            const failedTotal = Number(effectiveAck.failed_total || 0);
            const droppedTotal = Number(effectiveAck.dropped_total || 0);

            const failedHTML = failedTotal > 0
              ? `<span class="text-err">Failed ${esc(fmtNum(failedTotal))}</span>`
              : `Failed ${esc(fmtNum(failedTotal))}`;
            const droppedHTML = droppedTotal > 0
              ? `<span class="text-err">Dropped ${esc(fmtNum(droppedTotal))}</span>`
              : `Dropped ${esc(fmtNum(droppedTotal))}`;

            setHTMLIfChanged(
              ackEl,
              `${modeBadge}${aggTag}` +
              ` <span class="muted">Window ${esc(fmtNum(batchWindowMs))}ms · QoS ${esc(fmtNum(qosVal))} · Sent ${esc(fmtNum(sentTotal))} (flushes ${esc(fmtNum(batchFlushesTotal))}) · Acked events ${esc(fmtNum(ackedEventsTotal))} · Dedup acked ${esc(fmtNum(dedupAckedTotal))} · ${failedHTML} · ${droppedHTML}</span>`
            );
          }
        }

        let replicasRow = document.getElementById('clusterReplicasRow');
        if (!replicasRow) {
          const kvList = clCard.querySelector('.kv-list');
          if (kvList) {
            replicasRow = document.createElement('div');
            replicasRow.id = 'clusterReplicasRow';
            replicasRow.className = 'kv-row hidden';
            replicasRow.innerHTML = '<span>Active replicas</span><span id="clusterReplicasStats">-</span>';
            kvList.appendChild(replicasRow);
          }
        }
        const replicasEl = document.getElementById('clusterReplicasStats');
        if (replicasRow && replicasEl) {
          if (!replicas.length) {
            replicasRow.classList.add('hidden');
            replicasEl.textContent = '-';
            htmlSnapshotCache.delete(replicasEl);
          } else {
            replicasRow.classList.remove('hidden');
            const replicasHTML = replicas.map((rep) => {
              const id = String(rep.instance_id || '-');
              const isCur = id === String(cl.instance_id || '');
              const sp = rep.spool || {};
              const ack = rep.business_ack || {};
              const parts = [];
              if (rep.spool) {
                parts.push(`Pending ${fmtNum(sp.pending_events)}`);
                if (Number(sp.dead_letter_events || 0) > 0) {
                  parts.push(`<span class="text-err">DLQ ${fmtNum(sp.dead_letter_events)}</span>`);
                } else {
                  parts.push(`DLQ 0`);
                }
                if (sp.backpressure_alert) parts.push('<span class="text-err">Backpressure</span>');
              }
              if (rep.business_ack) {
                parts.push(`ACK ${fmtNum(ack.acked_events_total)}`);
              }
              const connDot = rep.connected ? 'ok' : (rep.enabled ? 'warn' : 'neutral');
              return `<span class="badge ${connDot}" style="margin:2px 4px 2px 0;" title="Last heartbeat: ${esc(fmtTime(rep.updated_at))}">${esc(id)}${isCur ? ' (current)' : ''}${parts.length ? ' · ' + parts.join(' / ') : ''}</span>`;
            }).join('');
            setHTMLIfChanged(replicasEl, replicasHTML);
          }
        }
      }
    }
  }

  function renderClusterAlerts(spoolAlertBox, info) {
    if (!spoolAlertBox) return;
    if (!info || (!info.bpAlert && !(info.dlqEvents > 0))) {
      spoolAlertBox.classList.add('hidden');
      setHTMLIfChanged(spoolAlertBox, '');
      return;
    }
    const { bpAlert, dlqEvents, dlqBytes, pendingNum, withheldAckNum, replicas } = info;
    const reasons = [];
    if (bpAlert) {
      const bpReps = replicas.filter((r) => r.spool && r.spool.backpressure_alert).map((r) => r.instance_id);
      const repHint = bpReps.length ? ` [Replicas: ${bpReps.join(', ')}]` : '';
      reasons.push(`Queue or disk watermark backpressure protection triggered${repHint} (${fmtNum(pendingNum)} pending, ${fmtNum(withheldAckNum)} ACKs withheld total); PUBACK to Broker paused until downstream recovers`);
    }
    if (dlqEvents > 0) {
      const dlqReps = replicas.filter((r) => r.spool && Number(r.spool.dead_letter_events || 0) > 0)
        .map((r) => `${r.instance_id}:${fmtNum(r.spool.dead_letter_events)}`);
      const repHint = dlqReps.length ? ` [Replicas: ${dlqReps.join(', ')}]` : '';
      reasons.push(`${fmtNum(dlqEvents)} permanently failed dead-letter record(s) (${fmtBytes(dlqBytes)})${repHint}. Go to "Ops & Monitoring -> External MQTT Spool DLQ" to replay or purge`);
    }
    const icon = (SVG && SVG.warn) ? SVG.warn : '';
    const nextHTML =
      `${icon}<div style="flex:1;min-width:0;"><strong>External MQTT Spool Alert</strong>: ${esc(reasons.join('; '))}</div>` +
      (dlqEvents > 0 ? '<button type="button" class="btn btn-warn btn-xs" id="clusterSpoolGoDlqBtn">View DLQ →</button>' : '');
    spoolAlertBox.classList.remove('hidden');
    setHTMLIfChanged(spoolAlertBox, nextHTML);
  }

  async function loadOverview(opts) {
    if (opts && opts.fromPoll && state.overviewInFlight) return false;
    const seq = ++state.overviewSeq;
    state.overviewInFlight = true;
    try {
      const data = await api('/api/v1/admin/overview');
      if (seq !== state.overviewSeq) return false;
      state.overview = data;
      const stats = data.stats || {};
      const tls = data.tls || {};

      const totalProds = Number(data.products_count || 0);
      const localPgProds = Number(data.local_pg_products_count || 0);
      const extRoutes = Number(data.active_external_routes_count || 0);
      const legacyActiveRoutes = Number(data.legacy_local_pg_active_routes_count || 0);
      const legacySinks = Number(data.legacy_local_pg_sinks_count || 0);
      const isLegacyMode = data.storage_mode === 'legacy_pg_primary';

      // Three-state cards (Gateway Ingress -> Local PG Direct + External Forwarding Outbox)
      document.getElementById('statGatewayReceived').textContent = fmtNum(stats.gateway_received);
      document.getElementById('statUnroutedEvents').textContent = fmtNum(stats.unrouted_events);
      document.getElementById('statRejectedTotal').textContent = fmtNum((stats.rejected_backpressure || 0) + (stats.rejected_persist_error || 0));

      document.getElementById('statPrimaryPersisted').textContent = fmtNum(stats.primary_db_persisted);
      const localPgProdEl = document.getElementById('statLocalPgProducts');
      if (localPgProdEl) localPgProdEl.textContent = fmtNum(localPgProds) + ' / ' + fmtNum(totalProds);
      const dedupEl = document.getElementById('statDedupSkipped');
      if (dedupEl) dedupEl.textContent = fmtNum(stats.dedup_skipped);

      document.getElementById('statOutboxDelivered').textContent = fmtNum(stats.outbox_delivered);
      document.getElementById('statOutboxPending').textContent = fmtNum((stats.outbox_pending || 0) + (stats.outbox_retrying || 0) + (stats.outbox_processing || 0));
      document.getElementById('statOutboxBuffered').textContent = fmtNum(stats.outbox_buffered);
      document.getElementById('statOutboxDead').textContent = fmtNum(stats.outbox_dead_letter);
      document.getElementById('statOutboxCleaned').textContent = fmtNum(stats.outbox_cleaned);

      document.getElementById('statP95').textContent = (Number(stats.persist_latency_p95_ms || 0)).toFixed(2) + ' ms';
      document.getElementById('statP99').textContent = (Number(stats.persist_latency_p99_ms || 0)).toFixed(2) + ' ms';
      document.getElementById('statProductsCount').textContent = fmtNum(totalProds);
      document.getElementById('statDevicesCount').textContent = fmtNum(data.devices_count) + ' / ' + fmtNum(data.online_devices_count);

      document.getElementById('statAuthDenied').textContent = fmtNum(stats.auth_denied);
      document.getElementById('statACLDenied').textContent = fmtNum(stats.acl_denied);
      document.getElementById('statScannerDropped').textContent = fmtNum(stats.scanner_dropped);

      document.getElementById('tlsSubject').textContent = tls.subject || (tls.enabled ? 'Loaded' : 'Disabled');
      document.getElementById('tlsFingerprint').textContent = tls.fingerprint_sha256 ? tls.fingerprint_sha256.slice(0, 32) + '...' : '-';
      document.getElementById('tlsFingerprint').title = tls.fingerprint_sha256 || '';
      document.getElementById('tlsNotAfter').textContent = fmtTime(tls.not_after);
      setHTMLIfChanged(
        document.getElementById('tlsPqcStatus'),
        tls.pqc_enabled
          ? '<span class="badge ok">Enabled X25519MLKEM768</span>'
          : '<span class="badge neutral">Classical ECDHE only</span>'
      );
      setHTMLIfChanged(
        document.getElementById('tlsFallback'),
        tls.pqc_fallback
          ? '<span class="badge info">Allow fallback to X25519 / P256</span>'
          : '<span class="badge warn">Strict PQC only</span>'
      );
      document.getElementById('tlsPqcHandshakes').textContent = fmtNum(tls.pqc_handshakes) + ' / Classical ' + fmtNum(tls.classical_handshakes);

      // Top bar status and multi-product storage mode summary
      const versionEl = document.getElementById('sidebarVersion');
      if (versionEl) {
        if (data.version) versionEl.textContent = data.version;
        const tipParts = [];
        if (data.version) tipParts.push('Version: ' + data.version);
        if (data.git_commit) tipParts.push('Commit: ' + data.git_commit);
        if (data.build_time) tipParts.push('Built: ' + data.build_time);
        if (tipParts.length) {
          versionEl.title = tipParts.join(' · ');
        } else {
          versionEl.removeAttribute('title');
        }
      }
      const mqttMode = data.mqtt_mode || 'embedded';
      let topbarSummary;
      let modeBadgeText;
      let modeBadgeCls = 'badge info';
      if (isLegacyMode) {
        topbarSummary = `Legacy primary DB mode · Local PG all enabled · External routes ${fmtNum(extRoutes)}`;
        modeBadgeText = 'Legacy primary DB mode';
        modeBadgeCls = 'badge warn';
      } else if (localPgProds === 0 && extRoutes === 0) {
        topbarSummary = 'Shadow-only debug mode (local PG and external forwarding disabled)';
        modeBadgeText = 'Debug (shadow only)';
        modeBadgeCls = 'badge warn';
      } else {
        topbarSummary = `Local PG products ${fmtNum(localPgProds)}/${fmtNum(totalProds)} · External routes ${fmtNum(extRoutes)}`;
        if (localPgProds > 0 && extRoutes > 0) {
          modeBadgeText = 'Hybrid (local PG + external forwarding)';
          modeBadgeCls = 'badge purple';
        } else if (localPgProds > 0) {
          modeBadgeText = 'Local PG direct mode';
          modeBadgeCls = 'badge ok';
        } else {
          modeBadgeText = 'External forwarding only';
          modeBadgeCls = 'badge info';
        }
      }
      document.getElementById('topbarMeta').textContent = `MQTT: ${mqttMode} · ${topbarSummary}`;
      const instHintEl = document.getElementById('overviewInstanceHint');
      if (instHintEl) {
        const cl = data && data.cluster && typeof data.cluster === 'object' ? data.cluster : null;
        if (cl && cl.enabled) {
          const instId = String(cl.instance_id || '').trim() || 'unknown';
          instHintEl.textContent = `Live metrics from current instance (${instId})`;
          instHintEl.title = `Multi-instance cluster mode enabled; P95/P99 and gateway received counts reflect live in-memory metrics from replica ${instId}`;
          instHintEl.classList.remove('hidden');
        } else {
          instHintEl.textContent = '';
          instHintEl.classList.add('hidden');
        }
      }
      const modeBadgeEl = document.getElementById('overviewModeBadge');
      modeBadgeEl.className = modeBadgeCls;
      modeBadgeEl.textContent = modeBadgeText;

      const healthEl = document.getElementById('healthIndicator');
      if (data.db_ok === false) {
        healthEl.className = 'health-pill err';
        setHTMLIfChanged(healthEl, '<i class="dot err"></i><span>Storage error</span>');
      } else {
        healthEl.className = 'health-pill';
        setHTMLIfChanged(healthEl, '<i class="dot ok"></i><span>Healthy</span>');
      }

      // Unrouted active devices warning banner (strictly keyed on unrouted_devices_count > 0 to avoid stale historical unrouted_events)
      const unroutedDevs = Number(data.unrouted_devices_count || 0);
      const unroutedList = Array.isArray(data.unrouted_devices) ? data.unrouted_devices : [];
      const banner = document.getElementById('unroutedAlertBanner');
      if (unroutedDevs > 0) {
        const preview = unroutedList.slice(0, 3).join(', ');
        const previewText = preview
          ? ` (${preview}${unroutedList.length > 3 ? ` and ${fmtNum(unroutedDevs)} total` : ''})`
          : '';
        document.getElementById('unroutedAlertText').textContent =
          `${fmtNum(unroutedDevs)} active device(s)${previewText} have neither local PG storage nor an active external forwarding rule enabled: device shadows and the last 20 trace entries are updated, but history is not persisted.`;
        banner.classList.remove('hidden');
      } else {
        banner.classList.add('hidden');
      }

      // Phase 2: TimescaleDB & multi-instance cluster status cards (hidden automatically if omitted)
      renderPhase2RuntimeCards(data);

      // Sync products page summary badge, legacy pg_local_wide banners, and ops query state
      if (typeof H.updateProductsSummaryBadge === 'function') {
        H.updateProductsSummaryBadge();
      }

      const legacyActiveBanner = document.getElementById('legacyLocalPgActiveBanner');
      const legacyActiveText = document.getElementById('legacyLocalPgActiveText');
      const legacyInfoBanner = document.getElementById('legacyLocalPgInfoBanner');
      const legacyInfoText = document.getElementById('legacyLocalPgInfoText');
      if (legacyActiveBanner) {
        if (legacyActiveRoutes > 0) {
          if (legacyActiveText) {
            legacyActiveText.textContent =
              `${fmtNum(legacyActiveRoutes)} legacy "Local Built-in PG Wide Table" forwarding rule(s) are still running. This feature is now a per-product toggle; enable it on the corresponding products and disable/delete the legacy rules (the backend automatically deduplicates to prevent double writes).`;
          }
          legacyActiveBanner.classList.remove('hidden');
        } else {
          legacyActiveBanner.classList.add('hidden');
        }
      }
      if (legacyInfoBanner) {
        if (legacyActiveRoutes === 0 && legacySinks > 0 && !state.dismissedLegacyInfo) {
          if (legacyInfoText) {
            legacyInfoText.textContent =
              `Upgrade automatically migrated legacy "Local PG Wide Table" rules to per-product toggles and disabled old channels (${fmtNum(legacySinks)} legacy target(s) remaining). Click the button on the right to safely clean them up.`;
          }
          legacyInfoBanner.classList.remove('hidden');
        } else {
          legacyInfoBanner.classList.add('hidden');
        }
      }

      if (typeof H.updateOpsQueryState === 'function') {
        H.updateOpsQueryState();
      }
      if (typeof H.renderMQTTSpoolStatusSummary === 'function') {
        H.renderMQTTSpoolStatusSummary();
      }

      const retBadge = document.getElementById('outboxRetentionBadge');
      if (retBadge && data.outbox_delivered_retention) {
        retBadge.textContent = `Delivered entries are retained for ${data.outbox_delivered_retention} by default before auto-cleanup; buffered and failed entries are kept indefinitely`;
      }

      const sinkBody = document.getElementById('overviewSinkStatsBody');
      const sinkStats = data.sink_stats || [];
      if (!sinkStats.length) {
        setHTMLIfChanged(sinkBody, '<tr><td colspan="5" class="empty-cell">No external forwarding targets configured (products with local PG enabled write directly without going through the Outbox queue)</td></tr>');
      } else {
        const nextSinkHTML = sinkStats.map((s) => `
          <tr>
            <td>
              <strong>${esc(s.sink_id)}</strong>
              <span class="badge ${isLocalPGWideSinkType(s.type) ? 'warn' : 'neutral'}">${esc(sinkTypeLabel(s.type || ''))}${isLocalPGWideSinkType(s.type) ? ' · Legacy' : ''}</span>
              ${sinkLifecycleBadgeHTML(s.lifecycle_status)}
            </td>
            <td>${fmtNum(s.pending)}</td>
            <td>${fmtNum(s.retrying)}</td>
            <td class="text-ok"><strong>${fmtNum(s.delivered)}</strong></td>
            <td class="${s.dead_letter > 0 ? 'text-err' : ''}"><strong>${fmtNum(s.dead_letter)}</strong></td>
          </tr>
        `).join('');
        setHTMLIfChanged(sinkBody, nextSinkHTML);
      }
      return true;
    } finally {
      state.overviewInFlight = false;
    }
  }

  function initOverview() {
    document.getElementById('unroutedProductsBtn').addEventListener('click', () => {
      window.switchTab('products');
    });
    document.getElementById('unroutedConfigBtn').addEventListener('click', async () => {
      await window.switchTab('forwarding');
      if (typeof H.openForwardingWizardModal === 'function') {
        H.openForwardingWizardModal({ sinkType: 'pg_external', scopeType: 'all' });
      }
    });
    document.querySelectorAll('.guide-step').forEach((stepBtn) => {
      stepBtn.addEventListener('click', () => {
        const s = stepBtn.dataset.step;
        if (s === 'product') window.switchTab('products');
        else if (s === 'device') window.switchTab('devices');
        else if (s === 'simulate') window.switchTab('ops');
        else if (s === 'forward') window.switchTab('forwarding');
      });
    });

    document.getElementById('reloadTlsBtn').addEventListener('click', async () => {
      try {
        await api('/api/v1/admin/tls/reload', { method: 'POST' });
        toast('TLS certificate reloaded', 'ok');
        await loadOverview();
      } catch (err) { toast(err.message, 'err'); }
    });
  }

  Object.assign(H, {
    renderPhase2RuntimeCards,
    loadOverview,
    initOverview
  });
})();
