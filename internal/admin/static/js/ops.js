/* IoT-Hub Ops Console — Tab 5: Simulator, Live Traces, Local Wide-Table Query & Audit Logs */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});
  const {
    state, SVG, api, esc, fmtNum, fmtTime, toast, formatApiError, openModal, openConfirmModal,
    findCachedDevice, getProductById, effectiveDeviceProtocol,
    buildProtocolOptionsHTML, fetchDevicePickerOptions,
    formatExternalSinksSummary, traceStatusBadgeHTML
  } = H;

  const DLQ_FIELDS_PREVIEW_MAX = 512;
  const htmlSnapshotCache = new WeakMap();
  function setHTMLIfChanged(el, nextHTML) {
    if (!el) return false;
    if (htmlSnapshotCache.get(el) === nextHTML) return false;
    htmlSnapshotCache.set(el, nextHTML);
    el.innerHTML = nextHTML;
    return true;
  }

  const dlqState = {
    items: [],
    selected: new Set(),
    inFlight: false,
    actionInFlight: false,
    seq: 0,
    total: 0,
    truncated: false,
    instanceId: ''
  };
  let lastDlqItemsSig = '';
  let lastSimDeviceId = '';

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

  function normalizeDlqEntry(entry) {
    const raw = entry && typeof entry === 'object' ? entry : {};
    const ev = (raw.event && typeof raw.event === 'object')
      ? raw.event
      : ((raw.Event && typeof raw.Event === 'object') ? raw.Event : {});
    return {
      id: String(raw.id !== undefined ? raw.id : (raw.ID !== undefined ? raw.ID : '')),
      failedAt: raw.failed_at || raw.FailedAt || '',
      error: String(raw.error !== undefined ? raw.error : (raw.Error !== undefined ? raw.Error : '')),
      attempts: Number(raw.attempts !== undefined ? raw.attempts : (raw.Attempts || 0)),
      deviceId: String(ev.device_id !== undefined ? ev.device_id : (ev.DeviceID || '')),
      productId: String(ev.product_id !== undefined ? ev.product_id : (ev.ProductID || '')),
      msgId: String(ev.msg_id !== undefined ? ev.msg_id : (ev.MsgID || '')),
      protocol: String(ev.protocol !== undefined ? ev.protocol : (ev.Protocol || '')),
      fields: (ev.fields && typeof ev.fields === 'object')
        ? ev.fields
        : ((ev.Fields && typeof ev.Fields === 'object') ? ev.Fields : {})
    };
  }

  function updateSimulatorModeHint() {
    const hintEl = document.getElementById('simDeviceModeHint');
    if (!hintEl) return;
    const devId = document.getElementById('simDeviceSelect')?.value || '';
    const dev = findCachedDevice(devId);
    const prod = dev ? getProductById(dev.product_id) : null;
    if (!dev || !prod) {
      hintEl.classList.add('hidden');
      hintEl.innerHTML = '';
      return;
    }
    const localOn = !!prod.local_pg_enabled || (state.overview && state.overview.storage_mode === 'legacy_pg_primary');
    const extCnt = Number(prod.external_route_count || 0);
    const sinksTip = formatExternalSinksSummary(prod.external_sinks);
    const isScopedOnly = extCnt > 0 && !prod.has_full_external_coverage;
    let html;
    if (localOn && extCnt > 0) {
      html = `<span class="badge purple">Mode 3 · Local PG + External</span><span>Writes directly to wide table <code>${esc(prod.table_name)}</code> and queues to Outbox${sinksTip ? ' (' + esc(sinksTip) + (isScopedOnly ? ', scoped rules match by group/device' : '') + ')' : ''}</span>`;
    } else if (localOn) {
      html = `<span class="badge ok">Mode 1 · Local PG Only</span><span>Writes directly to wide table <code>${esc(prod.table_name)}</code> and read-only view <code>${esc(prod.view_name)}</code>, bypassing Outbox</span>`;
    } else if (extCnt > 0) {
      html = `<span class="badge info">Mode 2 · External Only${isScopedOnly ? ' (Scoped)' : ''}</span><span>No local wide-table writes; matched rules forward via Outbox to ${esc(sinksTip || 'external targets')}${isScopedOnly ? ' (devices not matching scoped rules remain shadow-only)' : ''}</span>`;
    } else {
      html = '<span class="badge warn">Debug · Shadow Only</span><span>Updates device shadow and last 20 in-memory traces only; no history persisted</span>';
    }
    hintEl.innerHTML = html;
    hintEl.classList.remove('hidden');
  }

  function ensureSimDeviceSearchInput() {
    let inp = document.getElementById('simDeviceSearchInput');
    if (inp) return inp;
    const devSel = document.getElementById('simDeviceSelect');
    if (!devSel || !devSel.parentNode) return null;
    inp = document.createElement('input');
    inp.type = 'text';
    inp.id = 'simDeviceSearchInput';
    inp.placeholder = 'Search device ID / name / product (max 50)...';
    inp.style.marginBottom = '6px';
    devSel.parentNode.insertBefore(inp, devSel);
    inp.addEventListener('input', () => {
      if (state.simSearchTimer) clearTimeout(state.simSearchTimer);
      state.simSearchTimer = setTimeout(async () => {
        const curId = document.getElementById('simDeviceSelect')?.value || '';
        const items = await fetchDevicePickerOptions(inp.value, 50, curId).catch(() => []);
        state.simDevices = items;
        populateSimulatorSelectors();
      }, 250);
    });
    return inp;
  }

  function populateSimulatorSelectors() {
    ensureSimDeviceSearchInput();
    const devSel = document.getElementById('simDeviceSelect');
    const protoSel = document.getElementById('simProtocolSelect');
    const prevDev = state.preselectSimDevice || devSel.value;
    state.preselectSimDevice = '';

    const pool = (state.simDevices.length ? state.simDevices : state.devices).slice(0, 50);
    devSel.innerHTML = pool.map((d) =>
      `<option value="${esc(d.id)}">${esc(d.id)} (${esc(d.product_id)} · ${esc(d.status)})</option>`
    ).join('') || '<option value="">Please register a device first</option>';
    if (prevDev && pool.some((d) => d.id === prevDev)) {
      devSel.value = prevDev;
    } else if (!devSel.value && pool[0]) {
      devSel.value = pool[0].id;
    }
    const resolvedId = devSel.value || '';
    const fieldsEl = document.getElementById('simFieldsInput');
    const deviceChanged = resolvedId !== '' && resolvedId !== lastSimDeviceId;
    if (deviceChanged || (resolvedId && fieldsEl && !fieldsEl.value.trim())) {
      fillSimulatorSample();
    }
    lastSimDeviceId = resolvedId;

    const selectedDev = findCachedDevice(devSel.value);
    protoSel.innerHTML = buildProtocolOptionsHTML(selectedDev ? effectiveDeviceProtocol(selectedDev) : 'mqtt_std', false);
    updateSimulatorModeHint();
  }

  function fillSimulatorSample() {
    const devId = document.getElementById('simDeviceSelect').value;
    const dev = findCachedDevice(devId);
    const prod = dev ? state.products.find((p) => p.id === dev.product_id) : null;
    if (dev) {
      const protoSel = document.getElementById('simProtocolSelect');
      protoSel.innerHTML = buildProtocolOptionsHTML(effectiveDeviceProtocol(dev), false);
    }
    const sample = {};
    if (prod && prod.properties && prod.properties.length) {
      prod.properties.forEach((pr, idx) => {
        if (pr.data_type === 'bool') sample[pr.identifier] = true;
        else if (pr.data_type === 'string') sample[pr.identifier] = 'ok';
        else if (pr.data_type === 'int') sample[pr.identifier] = 100 + idx;
        else sample[pr.identifier] = Number((22.5 + idx * 3.1).toFixed(2));
      });
    } else if (prod && prod.fixed_columns && prod.fixed_columns.length) {
      prod.fixed_columns.forEach((c, idx) => {
        const key = c.source_field || c.name;
        if (c.type === 'BOOLEAN') sample[key] = true;
        else if (c.type === 'TEXT') sample[key] = 'ok';
        else if (c.type === 'BIGINT') sample[key] = 100 + idx;
        else sample[key] = Number((22.5 + idx * 3.1).toFixed(2));
      });
    } else {
      sample.temp = 26.5;
      sample.humidity = 58.2;
    }
    document.getElementById('simFieldsInput').value = JSON.stringify(sample, null, 2);
  }

  async function runSimulateIngest() {
    const devId = document.getElementById('simDeviceSelect').value;
    if (!devId) { toast('Please select a device first', 'warn'); return; }
    let fields = {};
    try {
      fields = JSON.parse(document.getElementById('simFieldsInput').value || '{}');
    } catch (err) {
      toast('Invalid payload JSON: ' + err.message, 'err');
      return;
    }
    const protocol = document.getElementById('simProtocolSelect').value;
    const outEl = document.getElementById('simResultOutput');
    const pillsEl = document.getElementById('simStatusPills');
    outEl.textContent = 'Running simulated ingest...';

    try {
      const res = await api('/api/v1/admin/devices/' + encodeURIComponent(devId) + '/simulate', {
        method: 'POST',
        body: { fields, protocol }
      });
      const ir = res.ingest_result || {};
      const st = String(ir.status || '');
      const matched = Array.isArray(ir.matched_sinks) ? ir.matched_sinks : [];
      const localHit = !!ir.local_pg_persisted || st === 'persisted' || st === 'persisted_and_routed' || Number(ir.persisted || 0) > 0;
      const extHit = matched.length > 0 || st === 'routed' || st === 'persisted_and_routed';
      const deduped = Number(ir.dedup_skipped || 0) > 0;

      let localPill;
      if (localHit && deduped && !(Number(ir.persisted || 0) > 0)) {
        localPill = '<span class="badge info">Local PG Direct: Dedup skipped</span>';
      } else if (localHit) {
        localPill = `<span class="badge ok">Local PG Direct: Persisted ${fmtNum(ir.persisted || 1)}</span>`;
      } else {
        localPill = '<span class="badge neutral">Local PG Direct: Off</span>';
      }

      let extPill;
      if (extHit) {
        extPill = `<span class="badge purple">External Outbox: Queued ${fmtNum(ir.outbox_queued)} → ${esc(matched.join(', ') || 'external')}</span>`;
      } else if (!localHit) {
        extPill = '<span class="badge warn">Result: Shadow only (Mode 0)</span>';
      } else {
        extPill = '<span class="badge neutral">External Outbox: None (Local PG only)</span>';
      }

      pillsEl.innerHTML = `
        <span class="badge info">Gateway Accepted: ${fmtNum(ir.accepted)}</span>
        <span class="badge ok">Device Shadow: Updated</span>
        ${localPill}
        ${extPill}
      `;
      outEl.textContent = JSON.stringify(res, null, 2);
      const toastMsg = localHit && extHit
        ? 'Simulated ingest persisted to local PG and queued to external Outbox (Mode 3)'
        : (localHit ? 'Simulated ingest persisted directly to local PG wide table (Mode 1)' : (extHit ? 'Simulated ingest updated shadow and queued to external Outbox (Mode 2)' : 'Simulated ingest updated device shadow and last 20 traces (debug mode)'));
      toast(toastMsg, 'ok');
      await Promise.all([loadTraces(), H.loadOverview(), H.loadProducts()]);
    } catch (err) {
      pillsEl.innerHTML = `<span class="badge err">Execution failed: ${esc(err.message)}</span>`;
      outEl.textContent = 'Failed: ' + err.message;
      toast(err.message, 'err');
    }
  }

  function updateTracesClusterHint() {
    const cl = state.overview && state.overview.cluster && typeof state.overview.cluster === 'object'
      ? state.overview.cluster
      : null;
    let hintEl = document.getElementById('opsTracesClusterHint');
    if (!hintEl) {
      const filterEl = document.getElementById('traceDeviceFilter');
      const actionsRow = filterEl && filterEl.parentNode;
      if (!actionsRow) return;
      hintEl = document.createElement('span');
      hintEl.id = 'opsTracesClusterHint';
      hintEl.className = 'badge neutral hidden';
      actionsRow.insertBefore(hintEl, filterEl);
    }
    if (cl && cl.enabled) {
      const instId = String(cl.instance_id || '').trim() || 'unknown';
      hintEl.textContent = `Replica in-memory traces (${instId})`;
      hintEl.title = `Multi-instance cluster mode is enabled; live message tracing only reflects the last 20 in-memory ring-buffer traces on responding replica ${instId}`;
      hintEl.classList.remove('hidden');
    } else {
      hintEl.textContent = '';
      hintEl.removeAttribute('title');
      hintEl.classList.add('hidden');
    }
  }

  async function loadTraces(opts) {
    if (opts && opts.fromPoll && state.tracesInFlight) return;
    const seq = ++state.tracesSeq;
    state.tracesInFlight = true;
    ensureMQTTSpoolDLQSection();
    renderMQTTSpoolStatusSummary();
    loadMQTTSpoolDLQ(opts).catch((err) => {
      if (!opts || !opts.fromPoll) {
        toast(formatApiError(err, 'Failed to load external MQTT DLQ'), 'err');
      }
    });
    try {
      const devFilter = (document.getElementById('traceDeviceFilter')?.value || '').trim();
      const qs = new URLSearchParams({ limit: '20' });
      if (devFilter) qs.set('device_id', devFilter);
      const res = await api('/api/v1/admin/traces?' + qs.toString());
      if (seq !== state.tracesSeq) return;
      updateTracesClusterHint();
      state.traces = res.items || [];
      const tbody = document.getElementById('tracesTableBody');
      if (!state.traces.length) {
        setHTMLIfChanged(tbody, '<tr><td colspan="6" class="empty-cell">No ingest traces yet. Wait for device telemetry or click "Simulate Ingest" above.</td></tr>');
        return;
      }
      const nextHTML = state.traces.map((t) => `
        <tr>
          <td class="ts-nowrap">${fmtTime(t.recv_ts)}</td>
          <td><code>${esc(t.device_id)}</code></td>
          <td><span class="badge neutral">${esc(t.product_id)}</span></td>
          <td><span class="badge info">${esc(t.protocol)}</span></td>
          <td>${traceStatusBadgeHTML(t)}</td>
          <td><code class="trace-payload" title="${esc(JSON.stringify(t.fields || {}))}">${esc(JSON.stringify(t.fields || {}))}</code></td>
        </tr>
      `).join('');
      setHTMLIfChanged(tbody, nextHTML);
    } finally {
      state.tracesInFlight = false;
    }
  }

  function getQueryableProducts() {
    const isLegacyMode = !!(state.overview && state.overview.storage_mode === 'legacy_pg_primary');
    return state.products.filter((p) => p.local_pg_enabled || p.has_local_table || isLegacyMode);
  }

  function updateReadonlyGuideExamples(prod, queryableCount) {
    const badgeEl = document.getElementById('readonlyTablesCountBadge');
    const lockedEl = document.getElementById('readonlyLockedHint');
    const bodyEl = document.getElementById('readonlyGuideBody');
    const pgCodeEl = document.getElementById('pgReaderGuideCode');
    const httpCodeEl = document.getElementById('httpReadonlyGuideCode');

    if (queryableCount <= 0) {
      if (badgeEl) {
        badgeEl.className = 'badge neutral';
        badgeEl.textContent = 'No views exposed yet';
      }
      if (lockedEl) lockedEl.classList.remove('hidden');
      if (bodyEl) bodyEl.classList.add('hidden');
      return;
    }

    if (badgeEl) {
      badgeEl.className = 'badge ok';
      badgeEl.textContent = `Strict Read-Only Isolation · ${fmtNum(queryableCount)} product view(s) exposed`;
    }
    if (lockedEl) lockedEl.classList.add('hidden');
    if (bodyEl) bodyEl.classList.remove('hidden');

    const viewName = (prod && prod.view_name) || 'v_dtu_temperature';
    const fixedCols = (prod && Array.isArray(prod.fixed_columns) ? prod.fixed_columns : []).map((c) => c.name).filter(Boolean);
    const selectCols = ['device_id', 'device_ts', 'recv_ts', 'protocol'].concat(fixedCols.slice(0, 4)).concat(['extra']);
    const host = window.location.hostname || '<HOST>';

    if (pgCodeEl) {
      pgCodeEl.textContent =
        `SELECT ${selectCols.join(', ')}\n` +
        `FROM ${viewName}\n` +
        `ORDER BY device_ts DESC\n` +
        `LIMIT 100;`;
    }
    const origin = (window.location && window.location.origin && window.location.origin !== 'null')
      ? window.location.origin
      : `http://${host}:8088`;
    if (httpCodeEl) {
      httpCodeEl.textContent =
        `curl -H "X-Readonly-Token: <READONLY_API_TOKEN>" \\\n` +
        `  "${origin}/api/v1/readonly/tables"\n\n` +
        `curl -H "Authorization: Bearer <READONLY_API_TOKEN>" \\\n` +
        `  "${origin}/api/v1/readonly/query?table=${viewName}&limit=50"`;
    }
  }

  function updateOpsQueryState() {
    const sel = document.getElementById('telemetryTableSelect');
    const queryBtn = document.getElementById('queryTelemetryBtn');
    const schemaBtn = document.getElementById('opsWideSchemaBtn');
    const opsAlert = document.getElementById('opsLocalPgAlert');
    const roNotice = document.getElementById('opsProductReadonlyNotice');
    const roNoticeText = document.getElementById('opsProductReadonlyNoticeText');

    const isLegacyMode = !!(state.overview && state.overview.storage_mode === 'legacy_pg_primary');
    const queryable = getQueryableProducts();
    const hasAny = queryable.length > 0;

    if (opsAlert) opsAlert.classList.toggle('hidden', hasAny);
    if (sel) sel.disabled = !hasAny;
    if (queryBtn) queryBtn.disabled = !hasAny;

    if (!hasAny) {
      if (schemaBtn) {
        schemaBtn.disabled = true;
        schemaBtn.title = 'No product currently has local PG storage enabled';
      }
      if (roNotice) roNotice.classList.add('hidden');
      updateReadonlyGuideExamples(null, 0);
      return;
    }

    const selTbl = sel ? sel.value : '';
    const prod = queryable.find((p) => p.view_name === selTbl || p.table_name === selTbl) || queryable[0];
    const localOn = !!(prod && (prod.local_pg_enabled || isLegacyMode));
    const hasTable = !!(prod && prod.has_local_table);

    if (roNotice && roNoticeText) {
      if (prod && !localOn && hasTable) {
        roNoticeText.textContent = `Product "${prod.name}" has disabled local PG historical storage. Only historical archive data retained prior to disabling is available read-only; new telemetry will not be written here and wide-table column governance is disabled.`;
        roNotice.classList.remove('hidden');
      } else if (prod && localOn && !hasTable) {
        roNoticeText.textContent = `Product "${prod.name}" has local PG storage enabled, and its physical wide table is pending initialization (it will be created automatically on the first telemetry message or save).`;
        roNotice.classList.remove('hidden');
      } else {
        roNotice.classList.add('hidden');
      }
    }

    if (schemaBtn) {
      schemaBtn.disabled = !localOn;
      schemaBtn.title = localOn
        ? 'View strongly typed wide-table columns and lock-free column promotion'
        : 'Local PG storage is disabled for this product; column promotion is disallowed on historical read-only tables. Re-enable it in Products first.';
    }
    updateReadonlyGuideExamples(prod, queryable.length);
  }

  function populateTelemetryTableSelect() {
    const sel = document.getElementById('telemetryTableSelect');
    if (!sel) return;
    const current = sel.value;
    const queryable = getQueryableProducts();
    const isLegacyMode = !!(state.overview && state.overview.storage_mode === 'legacy_pg_primary');
    const opts = [];
    queryable.forEach((p) => {
      const localOn = !!p.local_pg_enabled || isLegacyMode;
      const statusTag = localOn
        ? (p.has_local_table ? 'Active writes' : 'Pending table')
        : 'Write stopped · Read-only';
      if (p.view_name) {
        opts.push(`<option value="${esc(p.view_name)}">${esc(p.view_name)} (Read-only view · ${esc(p.name)} · ${statusTag})</option>`);
      }
      if (p.table_name) {
        opts.push(`<option value="${esc(p.table_name)}">${esc(p.table_name)} (Wide table · ${statusTag})</option>`);
      }
    });
    sel.innerHTML = opts.join('') || '<option value="">No local wide tables available (enable on the Products page first)</option>';
    if (current && Array.from(sel.options).some((o) => o.value === current)) {
      sel.value = current;
    }
    updateOpsQueryState();
  }

  async function queryTelemetry() {
    const table = document.getElementById('telemetryTableSelect').value;
    if (!table) {
      toast('No local wide table available to query. Enable local PG storage on the Products page first.', 'warn');
      return;
    }
    const deviceId = document.getElementById('telemetryDeviceInput').value.trim();
    const limit = document.getElementById('telemetryLimitSelect').value;
    const qs = new URLSearchParams({ table, limit });
    if (deviceId) qs.set('device_id', deviceId);

    const res = await api('/api/v1/admin/telemetry?' + qs.toString());
    const rows = res.items || [];
    const cols = res.columns || (rows.length ? Object.keys(rows[0]) : ['device_id', 'device_ts', 'recv_ts', 'protocol', 'extra']);

    document.getElementById('telemetryTableHead').innerHTML = '<tr>' + cols.map((c) => `<th>${esc(c)}</th>`).join('') + '</tr>';
    const tbody = document.getElementById('telemetryTableBody');
    if (!rows.length) {
      tbody.innerHTML = `<tr><td colspan="${cols.length}" class="empty-cell">No local historical telemetry found (if local PG storage was just enabled, trigger a device upload or simulate ingest first)</td></tr>`;
      return;
    }
    tbody.innerHTML = rows.map((r) => {
      return '<tr>' + cols.map((c) => {
        const v = r[c];
        if (c === 'device_ts' || c === 'recv_ts') return `<td class="ts-nowrap">${fmtTime(v)}</td>`;
        if (c === 'extra' || (v && typeof v === 'object')) return `<td><code>${esc(JSON.stringify(v))}</code></td>`;
        return `<td>${esc(v === null || v === undefined ? '-' : v)}</td>`;
      }).join('') + '</tr>';
    }).join('');
  }

  async function loadAuditLogs() {
    const res = await api('/api/v1/admin/audit?limit=40');
    state.auditLogs = res.items || [];
    const tbody = document.getElementById('auditLogsBody');
    if (!state.auditLogs.length) {
      setHTMLIfChanged(tbody, '<tr><td colspan="5" class="empty-cell">No audit logs yet</td></tr>');
      return;
    }
    const nextHTML = state.auditLogs.map((a) => `
      <tr>
        <td class="ts-nowrap">${fmtTime(a.created_at)}</td>
        <td>${esc(a.actor)}</td>
        <td><code>${esc(a.action)}</code></td>
        <td>${esc(a.target_type)}:${esc(a.target_id)}</td>
        <td><span class="badge ${a.result === 'ok' ? 'ok' : 'err'}">${esc(a.result)}</span></td>
      </tr>
    `).join('');
    setHTMLIfChanged(tbody, nextHTML);
  }

  function initOps() {
    document.querySelectorAll('[data-opstab]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (typeof H.switchOpsTab === 'function') H.switchOpsTab(btn.dataset.opstab);
        if (btn.dataset.opstab === 'query') updateOpsQueryState();
      });
    });
    document.getElementById('enableLocalPgBtn').addEventListener('click', () => {
      window.switchTab('products');
    });
    document.getElementById('simDeviceSelect').addEventListener('change', () => {
      lastSimDeviceId = document.getElementById('simDeviceSelect').value || '';
      fillSimulatorSample();
      updateSimulatorModeHint();
    });
    document.getElementById('simFillSampleBtn').addEventListener('click', fillSimulatorSample);
    document.getElementById('simSubmitBtn').addEventListener('click', runSimulateIngest);
    document.getElementById('refreshTracesBtn').addEventListener('click', () => loadTraces().catch((err) => toast(err.message, 'err')));
    document.getElementById('traceDeviceFilter').addEventListener('change', () => loadTraces().catch(() => {}));
    document.getElementById('telemetryTableSelect').addEventListener('change', updateOpsQueryState);
    document.getElementById('queryTelemetryBtn').addEventListener('click', () => queryTelemetry().catch((err) => toast(err.message, 'err')));
    document.getElementById('opsWideSchemaBtn').addEventListener('click', () => {
      const selTbl = document.getElementById('telemetryTableSelect').value;
      const prod = state.products.find((p) => p.view_name === selTbl || p.table_name === selTbl);
      if (!prod) { toast('Please select a product wide table with local PG storage enabled first', 'warn'); return; }
      const isLegacyMode = !!(state.overview && state.overview.storage_mode === 'legacy_pg_primary');
      if (!prod.local_pg_enabled && !isLegacyMode) {
        toast('Local PG storage is disabled for this product; column promotion is disallowed on historical read-only tables. Re-enable it on the Products page first.', 'warn', 5000);
        return;
      }
      if (typeof H.openProductSchemaModal === 'function') {
        H.openProductSchemaModal(prod.id);
      }
    });
    document.getElementById('refreshAuditBtn').addEventListener('click', () => loadAuditLogs().catch((err) => toast(err.message, 'err')));
    ensureMQTTSpoolDLQSection();
  }

  function renderMQTTSpoolStatusSummary() {
    const bar = document.getElementById('mqttSpoolStatusSummary');
    if (!bar) return;
    const cl = state.overview && state.overview.cluster && typeof state.overview.cluster === 'object'
      ? state.overview.cluster
      : null;
    const spool = cl && cl.spool && typeof cl.spool === 'object' ? cl.spool : null;
    if (!spool) {
      const mqttMode = (state.overview && state.overview.mqtt_mode) || 'embedded';
      setHTMLIfChanged(bar, `<span class="badge neutral">MQTT: ${esc(mqttMode)}</span><span class="muted">External MQTT durable spool queue is not enabled (persistence and DLQ records are only generated in external Broker mode with WAL enabled)</span>`);
      return;
    }

    const mode = String(spool.mode || 'failover');
    const bpAlert = spool.backpressure_alert === true;
    const dlqEvents = Number(spool.dead_letter_events || 0);
    const dlqBytes = Number(spool.dead_letter_bytes || 0);
    const pendingEvents = Number(spool.pending_events || 0);
    const pendingBytes = Number(spool.pending_bytes || 0);
    const oldestAge = Number(spool.oldest_pending_age_sec || 0);
    const diskFree = Number(spool.disk_free_bytes || 0);
    const minFree = Number(spool.min_free_bytes || 0);
    const enqueued = Number(spool.enqueued_total || 0);
    const replayed = Number(spool.replayed_total || 0);
    const dropped = Number(spool.dropped_total || 0);
    const withheld = Number(spool.withheld_ack_total || 0);
    const spoolDir = String(spool.spool_dir || '').trim();
    const lastErr = String(spool.last_error || '').trim();

    const badges = [
      spool.enabled === false
        ? '<span class="badge neutral">Spool disabled</span>'
        : (spool.durable ? '<span class="badge ok">Disk WAL Durable</span>' : '<span class="badge warn">In-memory Buffer</span>'),
      mode === 'always'
        ? '<span class="badge info">mode: always</span>'
        : `<span class="badge neutral">mode: ${esc(mode)}</span>`
    ];
    if (bpAlert) badges.push('<span class="badge err">Backpressure · ACK paused</span>');
    if (dlqEvents > 0) badges.push(`<span class="badge err">DLQ ${fmtNum(dlqEvents)} (${esc(fmtBytes(dlqBytes))})</span>`);

    const metrics = [
      `Pending ${fmtNum(pendingEvents)} (${esc(fmtBytes(pendingBytes))})`,
      `Oldest ${esc(fmtAgeSec(oldestAge))}`,
      `Enqueued ${fmtNum(enqueued)} / Replayed ${fmtNum(replayed)}`,
      `Withheld ACK ${fmtNum(withheld)} / Dropped ${fmtNum(dropped)}`,
      minFree > 0
        ? `Disk free ${esc(fmtBytes(diskFree))} (threshold ${esc(fmtBytes(minFree))})`
        : `Disk free ${esc(fmtBytes(diskFree))}`
    ];
    if (spoolDir) metrics.push(`Dir: <code>${esc(spoolDir)}</code>`);
    if (lastErr) metrics.push(`<span class="text-err" title="${esc(lastErr)}">Last error: ${esc(lastErr)}</span>`);

    setHTMLIfChanged(bar, `${badges.join(' ')} <span class="muted">${metrics.join(' · ')}</span>`);
  }

  function syncDlqActionButtons() {
    const selectAll = document.getElementById('mqttSpoolDlqSelectAll');
    const replaySelBtn = document.getElementById('replaySelectedMqttSpoolDlqBtn');
    const replayAllBtn = document.getElementById('replayAllMqttSpoolDlqBtn');
    const delSelBtn = document.getElementById('deleteSelectedMqttSpoolDlqBtn');
    const clearAllBtn = document.getElementById('clearAllMqttSpoolDlqBtn');
    const badgeEl = document.getElementById('mqttSpoolDlqBadge');

    const loaded = dlqState.items.length;
    const total = Math.max(loaded, Number(dlqState.total || 0));
    const locked = !!dlqState.actionInFlight;
    const validIds = new Set(dlqState.items.map((it) => it.id).filter(Boolean));
    dlqState.selected.forEach((id) => {
      if (!validIds.has(id)) dlqState.selected.delete(id);
    });
    const selCount = dlqState.selected.size;

    if (selectAll) {
      selectAll.disabled = locked || loaded === 0;
      selectAll.checked = loaded > 0 && selCount === loaded;
      selectAll.indeterminate = selCount > 0 && selCount < loaded;
    }
    if (replaySelBtn) {
      replaySelBtn.disabled = locked || selCount === 0;
      replaySelBtn.textContent = selCount > 0 ? `Replay Selected (${selCount})` : 'Replay Selected';
    }
    if (delSelBtn) {
      delSelBtn.disabled = locked || selCount === 0;
      delSelBtn.textContent = selCount > 0 ? `Delete Selected (${selCount})` : 'Delete Selected';
    }
    if (replayAllBtn) replayAllBtn.disabled = locked || total === 0;
    if (clearAllBtn) clearAllBtn.disabled = locked || total === 0;
    document.querySelectorAll('.mqtt-spool-dlq-replay-one, .mqtt-spool-dlq-del-one').forEach((btn) => {
      btn.disabled = locked;
    });
    if (badgeEl) {
      const instSuffix = dlqState.instanceId ? ` · Instance ${dlqState.instanceId}` : '';
      badgeEl.className = total > 0 ? 'badge err' : 'badge ok';
      if (total > 0) {
        const truncSuffix = (dlqState.truncated || total > loaded) ? ` (showing ${fmtNum(loaded)})` : '';
        badgeEl.textContent = `Pending DLQ: ${fmtNum(total)}${truncSuffix}${instSuffix}`;
      } else {
        badgeEl.textContent = `Queue healthy · 0 DLQ${instSuffix}`;
      }
    }
  }

  function openDlqPayloadModal(entry) {
    const modalFn = typeof openModal === 'function' ? openModal : H.openModal;
    if (typeof modalFn !== 'function' || !entry) return;
    const pretty = JSON.stringify(entry.fields || {}, null, 2);
    const payloadBlock = typeof H.codeBlockHTML === 'function'
      ? H.codeBlockHTML(pretty)
      : `<pre class="code-block" style="max-height:420px;overflow:auto;">${esc(pretty)}</pre>`;
    modalFn(
      'DLQ Full Payload · ' + (entry.deviceId || entry.id || ''),
      `
        <div class="kv-list" style="margin-bottom:12px;">
          <div class="kv-row"><span>DLQ ID</span><code>${esc(entry.id || '-')}</code></div>
          <div class="kv-row"><span>Device / Product</span><span><code>${esc(entry.deviceId || '-')}</code>${entry.productId ? ` · <span class="badge neutral">${esc(entry.productId)}</span>` : ''}</span></div>
          <div class="kv-row"><span>MsgID / Protocol</span><span><code>${esc(entry.msgId || '-')}</code>${entry.protocol ? ` · <span class="badge info">${esc(entry.protocol)}</span>` : ''}</span></div>
          <div class="kv-row"><span>Error Reason</span><span class="text-err">${esc(entry.error || '-')}</span></div>
        </div>
        ${payloadBlock}
      `,
      null,
      true
    );
  }

  function renderMQTTSpoolDLQ() {
    const tbody = document.getElementById('mqttSpoolDlqBody');
    if (!tbody) return;
    syncDlqActionButtons();
    if (!dlqState.items.length) {
      lastDlqItemsSig = '';
      setHTMLIfChanged(tbody, '<tr><td colspan="8" class="empty-cell">No external MQTT durable queue DLQ records</td></tr>');
      return;
    }
    const itemsSig = JSON.stringify(dlqState.items);
    if (itemsSig === lastDlqItemsSig && tbody.querySelector('.mqtt-spool-dlq-check')) {
      tbody.querySelectorAll('.mqtt-spool-dlq-check').forEach((cb) => {
        cb.checked = dlqState.selected.has(cb.dataset.id || '');
      });
      return;
    }
    const nextHTML = dlqState.items.map((item) => {
      const checked = dlqState.selected.has(item.id) ? 'checked' : '';
      const fieldsText = JSON.stringify(item.fields || {});
      const isLongFields = fieldsText.length > DLQ_FIELDS_PREVIEW_MAX;
      const previewText = isLongFields ? (fieldsText.slice(0, DLQ_FIELDS_PREVIEW_MAX) + '...') : fieldsText;
      const fieldsTitle = isLongFields ? (previewText + ' (click to view full payload)') : fieldsText;
      const metaParts = [];
      if (item.productId) metaParts.push(`<span class="badge neutral">${esc(item.productId)}</span>`);
      if (item.protocol) metaParts.push(`<span class="badge info">${esc(item.protocol)}</span>`);
      if (item.msgId) metaParts.push(`<span class="muted">msg_id: <code>${esc(item.msgId)}</code></span>`);
      return `
        <tr>
          <td><input type="checkbox" class="mqtt-spool-dlq-check" data-id="${esc(item.id)}" ${checked} /></td>
          <td><code title="${esc(item.id)}">${esc(item.id)}</code></td>
          <td class="ts-nowrap">${fmtTime(item.failedAt)}</td>
          <td>
            <div><code>${esc(item.deviceId || '-')}</code></div>
            ${metaParts.length ? `<div style="margin-top:3px;display:flex;gap:4px;flex-wrap:wrap;align-items:center;">${metaParts.join('')}</div>` : ''}
          </td>
          <td>${fmtNum(item.attempts)}</td>
          <td class="text-err"><span title="${esc(item.error)}">${esc(item.error || '-')}</span></td>
          <td>
            <code class="trace-payload" title="${esc(fieldsTitle)}">${esc(previewText)}</code>
            ${isLongFields ? `<button type="button" class="btn btn-ghost btn-xs mqtt-spool-dlq-view-payload" data-id="${esc(item.id)}" style="margin-left:4px;">View full (${fmtNum(fieldsText.length)} chars)</button>` : ''}
          </td>
          <td>
            <div class="actions-row" style="flex-wrap:nowrap;">
              <button type="button" class="btn btn-warn btn-xs mqtt-spool-dlq-replay-one" data-id="${esc(item.id)}">Replay</button>
              <button type="button" class="btn btn-danger btn-xs mqtt-spool-dlq-del-one" data-id="${esc(item.id)}">Delete</button>
            </div>
          </td>
        </tr>
      `;
    }).join('');
    setHTMLIfChanged(tbody, nextHTML);
    lastDlqItemsSig = itemsSig;
  }

  function formatDLQActionError(err, prefix, partialKey, partialLabel) {
    if (err && err.status === 409 && err.code === 'instance_mismatch' && err.data) {
      const exp = err.data.expected_instance_id || '-';
      const act = err.data.actual_instance_id || '-';
      return `${prefix}: request landed on instance ${act} (expected ${exp}). Refresh the DLQ list and retry.`;
    }
    const base = formatApiError(err, prefix);
    const partial = err && err.data ? Number(err.data[partialKey] || 0) : 0;
    if (partial > 0) {
      return `${base} (partially ${partialLabel} ${fmtNum(partial)} record(s))`;
    }
    return base;
  }

  async function loadMQTTSpoolDLQ(opts) {
    if (opts && opts.fromPoll && dlqState.inFlight) return;
    const seq = ++dlqState.seq;
    dlqState.inFlight = true;
    try {
      const res = await api('/api/v1/admin/mqtt-spool/dlq?limit=100');
      if (seq !== dlqState.seq) return;
      const rawItems = Array.isArray(res && res.items) ? res.items : [];
      dlqState.instanceId = String((res && res.instance_id) || '').trim();
      dlqState.items = rawItems.map(normalizeDlqEntry).filter((it) => it.id !== '');
      dlqState.total = Number(res && res.total !== undefined ? res.total : dlqState.items.length);
      dlqState.truncated = Boolean(res && res.truncated);
      if (res && res.spool && typeof res.spool === 'object') {
        if (!state.overview || typeof state.overview !== 'object') {
          state.overview = {};
        }
        if (!state.overview.cluster || typeof state.overview.cluster !== 'object') {
          state.overview.cluster = {};
        }
        state.overview.cluster.spool = res.spool;
        if (dlqState.instanceId && !state.overview.cluster.instance_id) {
          state.overview.cluster.instance_id = dlqState.instanceId;
        }
      }
      renderMQTTSpoolStatusSummary();
      renderMQTTSpoolDLQ();
    } catch (err) {
      if (seq !== dlqState.seq) return;
      const tbody = document.getElementById('mqttSpoolDlqBody');
      if (tbody && (!opts || !opts.fromPoll)) {
        lastDlqItemsSig = '';
        setHTMLIfChanged(tbody, `<tr><td colspan="8" class="empty-cell text-err">${esc(formatApiError(err, 'Failed to load DLQ'))}</td></tr>`);
      }
      throw err;
    } finally {
      dlqState.inFlight = false;
    }
  }

  async function replayMQTTSpoolDLQ(ids) {
    if (dlqState.actionInFlight) return;
    const targetIds = Array.isArray(ids) ? ids.filter(Boolean) : [];
    const isAll = targetIds.length === 0;
    const totalCount = Math.max(dlqState.items.length, Number(dlqState.total || 0));

    const executeReplay = async () => {
      if (dlqState.actionInFlight) return;
      dlqState.actionInFlight = true;
      syncDlqActionButtons();
      try {
        const body = isAll ? {} : { ids: targetIds };
        if (dlqState.instanceId) {
          body.expected_instance_id = dlqState.instanceId;
        }
        const res = await api('/api/v1/admin/mqtt-spool/dlq/replay', {
          method: 'POST',
          body
        });
        const requeued = Number((res && res.requeued) || 0);
        if (targetIds.length) {
          targetIds.forEach((id) => dlqState.selected.delete(id));
        } else {
          dlqState.selected.clear();
        }
        toast(`Requeued ${fmtNum(requeued)} DLQ record(s) for replay`, 'ok');
        await Promise.all([loadMQTTSpoolDLQ(), H.loadOverview()]);
      } catch (err) {
        const msg = formatDLQActionError(err, 'Failed to replay DLQ', 'requeued', 'replayed');
        loadMQTTSpoolDLQ().catch(() => {});
        if (isAll && typeof openConfirmModal === 'function') {
          throw new Error(msg);
        }
        toast(msg, 'err');
      } finally {
        dlqState.actionInFlight = false;
        syncDlqActionButtons();
      }
    };

    if (isAll && typeof openConfirmModal === 'function') {
      const instTip = dlqState.instanceId ? ` (current instance: ${dlqState.instanceId})` : '';
      openConfirmModal({
        title: 'Replay All External MQTT DLQ Records',
        message: `Requeue all ${fmtNum(totalCount)} dead-letter record(s) on instance ${dlqState.instanceId || 'current node'} for replay?`,
        warning: `Records will be written back one by one subject to WAL queue capacity and backpressure protection${instTip}; if downstream remains unavailable or disk space is low, some records may stay in the DLQ.`,
        confirmText: 'Confirm Replay All',
        danger: false,
        onConfirm: executeReplay
      });
      return;
    }
    return executeReplay();
  }

  function deleteMQTTSpoolDLQ(ids) {
    if (dlqState.actionInFlight) return;
    const targetIds = Array.isArray(ids) ? ids.filter(Boolean) : [];
    const isAll = targetIds.length === 0;
    const totalCount = Math.max(dlqState.items.length, Number(dlqState.total || 0));
    const executeDelete = async () => {
      if (dlqState.actionInFlight) return;
      dlqState.actionInFlight = true;
      syncDlqActionButtons();
      try {
        const body = isAll ? {} : { ids: targetIds };
        if (dlqState.instanceId) {
          body.expected_instance_id = dlqState.instanceId;
        }
        const res = await api('/api/v1/admin/mqtt-spool/dlq', {
          method: 'DELETE',
          body
        });
        const deleted = Number((res && res.deleted) || 0);
        if (isAll) {
          dlqState.selected.clear();
        } else {
          targetIds.forEach((id) => dlqState.selected.delete(id));
        }
        toast(`Cleaned up ${fmtNum(deleted)} DLQ record(s)`, 'ok');
        await Promise.all([loadMQTTSpoolDLQ(), H.loadOverview()]);
      } catch (err) {
        const msg = formatDLQActionError(err, 'Failed to clean up DLQ', 'deleted', 'deleted');
        loadMQTTSpoolDLQ().catch(() => {});
        throw new Error(msg);
      } finally {
        dlqState.actionInFlight = false;
        syncDlqActionButtons();
      }
    };

    if (typeof openConfirmModal === 'function') {
      const instTip = dlqState.instanceId ? ` (instance: ${dlqState.instanceId})` : '';
      openConfirmModal({
        title: isAll ? 'Clear All External MQTT DLQ Records' : 'Delete Selected DLQ Records',
        message: isAll
          ? `Permanently delete all ${fmtNum(totalCount)} external MQTT dead-letter record(s)${instTip}?`
          : `Permanently delete the ${fmtNum(targetIds.length)} selected external MQTT dead-letter record(s)${instTip}?`,
        items: isAll ? [] : targetIds.slice(0, 12),
        warning: 'Deleted failed messages are permanently removed from the local disk DLQ directory and cannot be replayed.',
        confirmText: isAll ? 'Confirm Clear All' : 'Confirm Delete',
        danger: true,
        onConfirm: executeDelete
      });
      return;
    }
    executeDelete().catch((err) => toast(err.message || 'Failed to clean up DLQ', 'err'));
  }

  function ensureMQTTSpoolDLQSection() {
    if (document.getElementById('mqttSpoolDlqCard')) return;
    const simTab = document.getElementById('opstab-sim');
    if (!simTab) return;

    const card = document.createElement('div');
    card.id = 'mqttSpoolDlqCard';
    card.className = 'card';
    card.innerHTML = `
      <div class="card-header">
        <div>
          <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
            <h3>External MQTT Durable Queue Failures (DLQ)</h3>
            <span class="badge ok" id="mqttSpoolDlqBadge">Queue healthy · 0 DLQ</span>
          </div>
          <p class="muted">Records quarantined when the external MQTT compensation queue (WAL) encounters unrecoverable errors. Supports refresh, single/batch/all replay, and cleanup.</p>
        </div>
        <div class="actions-row">
          <button type="button" class="btn btn-secondary btn-sm" id="refreshMqttSpoolDlqBtn">Refresh List</button>
          <button type="button" class="btn btn-secondary btn-sm" id="replaySelectedMqttSpoolDlqBtn" disabled>Replay Selected</button>
          <button type="button" class="btn btn-warn btn-sm" id="replayAllMqttSpoolDlqBtn" disabled>Replay All</button>
          <button type="button" class="btn btn-danger btn-sm" id="deleteSelectedMqttSpoolDlqBtn" disabled>Delete Selected</button>
          <button type="button" class="btn btn-danger btn-sm" id="clearAllMqttSpoolDlqBtn" disabled>Clear All</button>
        </div>
      </div>
      <div id="mqttSpoolStatusSummary" class="sim-mode-bar" style="margin-bottom:12px;"></div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th style="width:32px;"><input type="checkbox" id="mqttSpoolDlqSelectAll" disabled /></th>
              <th>DLQ ID</th>
              <th style="width:160px;">Failed At</th>
              <th>Device / Product / MsgID</th>
              <th style="width:82px;">Attempts</th>
              <th>Error Reason</th>
              <th>Payload Summary (Fields)</th>
              <th style="width:126px;">Actions</th>
            </tr>
          </thead>
          <tbody id="mqttSpoolDlqBody">
            <tr><td colspan="8" class="empty-cell">No external MQTT durable queue DLQ records</td></tr>
          </tbody>
        </table>
      </div>
    `;
    simTab.appendChild(card);

    document.getElementById('refreshMqttSpoolDlqBtn').addEventListener('click', () => {
      loadMQTTSpoolDLQ().catch((err) => toast(formatApiError(err, 'Failed to refresh DLQ'), 'err'));
    });
    document.getElementById('replaySelectedMqttSpoolDlqBtn').addEventListener('click', () => {
      const ids = Array.from(dlqState.selected);
      if (!ids.length) { toast('Please select DLQ records to replay first', 'warn'); return; }
      replayMQTTSpoolDLQ(ids);
    });
    document.getElementById('replayAllMqttSpoolDlqBtn').addEventListener('click', () => {
      if (!dlqState.items.length) return;
      replayMQTTSpoolDLQ([]);
    });
    document.getElementById('deleteSelectedMqttSpoolDlqBtn').addEventListener('click', () => {
      const ids = Array.from(dlqState.selected);
      if (!ids.length) { toast('Please select DLQ records to delete first', 'warn'); return; }
      deleteMQTTSpoolDLQ(ids);
    });
    document.getElementById('clearAllMqttSpoolDlqBtn').addEventListener('click', () => {
      if (!dlqState.items.length) return;
      deleteMQTTSpoolDLQ([]);
    });
    document.getElementById('mqttSpoolDlqSelectAll').addEventListener('change', (e) => {
      if (e.target.checked) {
        dlqState.items.forEach((it) => { if (it.id) dlqState.selected.add(it.id); });
      } else {
        dlqState.selected.clear();
      }
      renderMQTTSpoolDLQ();
    });
    document.getElementById('mqttSpoolDlqBody').addEventListener('change', (e) => {
      const cb = e.target.closest('.mqtt-spool-dlq-check');
      if (!cb) return;
      const id = cb.dataset.id || '';
      if (!id) return;
      if (cb.checked) dlqState.selected.add(id);
      else dlqState.selected.delete(id);
      syncDlqActionButtons();
    });
    document.getElementById('mqttSpoolDlqBody').addEventListener('click', (e) => {
      const viewBtn = e.target.closest('.mqtt-spool-dlq-view-payload');
      if (viewBtn) {
        const id = viewBtn.dataset.id || '';
        const entry = dlqState.items.find((it) => it.id === id);
        if (entry) openDlqPayloadModal(entry);
        return;
      }
      const replayBtn = e.target.closest('.mqtt-spool-dlq-replay-one');
      if (replayBtn) {
        const id = replayBtn.dataset.id || '';
        if (id) replayMQTTSpoolDLQ([id]);
        return;
      }
      const delBtn = e.target.closest('.mqtt-spool-dlq-del-one');
      if (delBtn) {
        const id = delBtn.dataset.id || '';
        if (id) deleteMQTTSpoolDLQ([id]);
      }
    });

    renderMQTTSpoolStatusSummary();
  }

  Object.assign(H, {
    updateSimulatorModeHint,
    ensureSimDeviceSearchInput,
    populateSimulatorSelectors,
    fillSimulatorSample,
    runSimulateIngest,
    loadTraces,
    getQueryableProducts,
    updateReadonlyGuideExamples,
    updateOpsQueryState,
    populateTelemetryTableSelect,
    queryTelemetry,
    loadAuditLogs,
    loadMQTTSpoolDLQ,
    renderMQTTSpoolStatusSummary,
    initOps
  });
})();
