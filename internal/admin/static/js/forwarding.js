/* IoT-Hub Ops Console — Tab 4: Data Forwarding Rules, 3-Step Wizard, 9 External Sinks, Schema Inspect & Outbox */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});
  const {
    state, SVG,
    api, esc, fmtTime, fmtNum, toast,
    openModal, closeModal, openConfirmModal, applyBatchDeleteResult,
    findCachedDevice, getProductById, buildProtocolOptionsHTML, fetchDevicePickerOptions,
    isLocalPGWideSinkType, sinkTypeLabel, sinkLifecycleBadgeHTML
  } = H;

  async function loadSinks() {
    const res = await api('/api/v1/admin/sinks');
    state.sinks = res.items || [];
  }


  function formatOrphanSinkFeedback(res) {
    res = res || {};
    const cleaned = Array.isArray(res.cleaned_sinks) ? res.cleaned_sinks : [];
    const draining = Array.isArray(res.draining_sinks) ? res.draining_sinks : [];
    const archived = Array.isArray(res.archived_sinks) ? res.archived_sinks : [];
    const parts = [];
    if (cleaned.length) parts.push(`Automatically cleaned up ${fmtNum(cleaned.length)} orphaned target(s)`);
    if (draining.length) parts.push(`${fmtNum(draining.length)} target(s) still have pending backlog and were moved to "Draining" to continue delivery`);
    if (archived.length) parts.push(`${fmtNum(archived.length)} target(s) contain failed delivery records and were moved to "Archived" for troubleshooting`);
    return {
      text: parts.join('; '),
      hasNotice: draining.length > 0 || archived.length > 0
    };
  }

  async function cleanupLegacyLocalSinks(candidateSinkIds) {
    const uniqueIds = Array.from(new Set((candidateSinkIds || []).filter(Boolean)));
    if (!uniqueIds.length) return 0;
    const stillReferenced = new Set(state.routes.map((r) => r.sink_id).filter(Boolean));
    let cleaned = 0;
    for (const sid of uniqueIds) {
      if (stillReferenced.has(sid)) continue;
      try {
        await api('/api/v1/admin/sinks/' + encodeURIComponent(sid), { method: 'DELETE' });
        cleaned++;
      } catch (_err) {
        // Ignore if guarded (409 sink_in_use / sink_has_backlog) or already removed
      }
    }
    return cleaned;
  }

  async function loadRoutes() {
    const res = await api('/api/v1/admin/routes');
    state.routes = res.items || [];
    renderForwardingRules();
  }

  async function loadOutbox(opts) {
    if (opts && opts.fromPoll && state.outboxInFlight) return;
    const seq = ++state.outboxSeq;
    state.outboxInFlight = true;
    try {
      const st = document.getElementById('outboxStatusFilter').value;
      const res = await api('/api/v1/admin/outbox' + (st ? '?status=' + encodeURIComponent(st) : ''));
      if (seq !== state.outboxSeq) return;
      state.outbox = res.items || [];
      renderOutbox();
    } finally {
      state.outboxInFlight = false;
    }
  }


  function syncRuleSelectAllCheckbox() {
    const selectAll = document.getElementById('ruleSelectAll');
    if (!selectAll) return;
    if (!state.routes.length) {
      selectAll.checked = false;
      selectAll.indeterminate = false;
      selectAll.disabled = true;
      return;
    }
    selectAll.disabled = false;
    const checkedCount = state.routes.filter((r) => state.selectedRoutes.has(r.id)).length;
    selectAll.checked = checkedCount === state.routes.length;
    selectAll.indeterminate = checkedCount > 0 && checkedCount < state.routes.length;
  }

  function updateBatchRuleButton() {
    const btn = document.getElementById('batchDeleteRulesBtn');
    if (!btn) return;
    const n = state.selectedRoutes.size;
    btn.disabled = n === 0;
    btn.textContent = n > 0 ? `Delete Selected Rules (${n})` : 'Delete Selected Rules';
  }

  function renderForwardingRules() {
    const validIds = new Set(state.routes.map((r) => r.id));
    state.selectedRoutes.forEach((id) => {
      if (!validIds.has(id)) state.selectedRoutes.delete(id);
    });

    const tbody = document.getElementById('forwardingRulesBody');
    if (!state.routes.length) {
      tbody.innerHTML = '<tr><td colspan="7" class="empty-cell">No forwarding rules yet. Click "+ Create Forwarding Rule" in the top-right corner to configure one with the 3-step wizard.</td></tr>';
      syncRuleSelectAllCheckbox();
      updateBatchRuleButton();
      return;
    }
    const sinkMap = {};
    state.sinks.forEach((s) => { sinkMap[s.id] = s; });
    const statMap = {};
    ((state.overview && state.overview.sink_stats) || []).forEach((st) => { statMap[st.sink_id] = st; });

    tbody.innerHTML = state.routes.map((r) => {
      const sk = sinkMap[r.sink_id];
      const st = statMap[r.sink_id] || {};
      const isLegacyLocal = sk && isLocalPGWideSinkType(sk.type);
      const scopes = [];
      if (r.product_id && r.product_id !== '*') scopes.push('Product=' + r.product_id);
      if (r.group_id && r.group_id !== '*') scopes.push('Group=' + H.groupNameById(r.group_id));
      if (r.device_id && r.device_id !== '*') scopes.push('Device=' + r.device_id);
      if (r.protocol && r.protocol !== '*') scopes.push('Protocol=' + r.protocol);
      const scopeText = scopes.length ? scopes.join(' · ') : 'All devices (*)';
      const checked = state.selectedRoutes.has(r.id) ? 'checked' : '';
      const toggleDisabled = (isLegacyLocal && !r.enabled)
        ? 'disabled title="Legacy channel cannot be re-enabled. Enable local PG storage on the Products page instead."'
        : '';
      const switchTitle = (isLegacyLocal && !r.enabled)
        ? 'Legacy channel cannot be re-enabled. Enable local PG storage on the Products page instead.'
        : 'Enable/disable forwarding rule';

      return `
        <tr>
          <td><input type="checkbox" class="rule-check" data-id="${esc(r.id)}" ${checked} /></td>
          <td><strong>${esc(r.name)}</strong><br/><span class="muted">ID: <code>${esc(r.id)}</code></span></td>
          <td>
            <label class="switch" title="${esc(switchTitle)}">
              <input type="checkbox" class="rule-toggle-cb" data-id="${esc(r.id)}" ${r.enabled ? 'checked' : ''} ${toggleDisabled} />
              <span class="slider"></span>
            </label>
          </td>
          <td><span class="badge info">${esc(scopeText)}</span></td>
          <td>
            <strong>${esc(sk ? sk.name : r.sink_id)}</strong>
            ${isLegacyLocal ? ' <span class="badge warn">Legacy · Use product toggle instead</span>' : ''}
            ${sinkLifecycleBadgeHTML(sk)}
            <br/><span class="muted">${esc(sk ? sinkTypeLabel(sk.type) : '')} (<code>${esc(r.sink_id)}</code>)</span>
          </td>
          <td>
            <span>Pending ${fmtNum((st.pending || 0) + (st.retrying || 0))}</span> ·
            <span class="text-ok">Delivered ${fmtNum(st.delivered || 0)}</span> ·
            <span class="${(st.dead_letter || 0) > 0 ? 'text-err' : 'muted'}">Failed ${fmtNum(st.dead_letter || 0)}</span>
          </td>
          <td>
            <div class="actions-row" style="flex-wrap:nowrap;">
              <button type="button" class="btn btn-secondary btn-xs rule-edit-btn" data-id="${esc(r.id)}">Edit</button>
              <button type="button" class="btn btn-secondary btn-xs sink-test-btn" data-id="${esc(r.sink_id)}">Test Connection</button>
              <button type="button" class="btn btn-danger btn-xs route-del-btn" data-id="${esc(r.id)}">Delete</button>
            </div>
          </td>
        </tr>
      `;
    }).join('');

    syncRuleSelectAllCheckbox();
    updateBatchRuleButton();
  }

  function renderOutbox() {
    const tbody = document.getElementById('outboxTableBody');
    if (!state.outbox.length) {
      tbody.innerHTML = '<tr><td colspan="9" class="empty-cell">No Outbox queue records match the current filter</td></tr>';
      return;
    }
    const sinkMap = {};
    state.sinks.forEach((s) => { sinkMap[s.id] = s; });
    const stMap = {
      pending: '<span class="badge info">pending</span>',
      processing: '<span class="badge purple">processing</span>',
      retrying: '<span class="badge warn">retrying</span>',
      delivered: '<span class="badge ok">delivered</span>',
      dead_letter: '<span class="badge err">Failed</span>'
    };
    tbody.innerHTML = state.outbox.map((o) => {
      const sk = sinkMap[o.sink_id];
      return `
      <tr>
        <td>${o.id}</td>
        <td><code>${esc(o.sink_id)}</code>${sinkLifecycleBadgeHTML(sk)}</td>
        <td><code>${esc(o.device_id)}</code></td>
        <td><code title="${esc(o.dedup_key)}">${esc(String(o.dedup_key || '').slice(0, 16))}...</code></td>
        <td>${stMap[o.status] || esc(o.status)}</td>
        <td>${o.retry_count} / ${o.max_retries}</td>
        <td class="text-err">${esc(o.last_error || '-')}</td>
        <td class="ts-nowrap">${fmtTime(o.expire_at)}</td>
        <td>
          ${o.status === 'dead_letter'
            ? `<button class="btn btn-warn btn-xs replay-one-btn" data-id="${o.id}">Retry</button>`
            : '-'
          }
        </td>
      </tr>
    `;
    }).join('');
  }

  // ==================== 9 External Forwarding Target Cards & 1-to-1 Field Mapping ====================
  const TARGET_CARDS = [
    {
      type: 'pg_external', title: 'External PostgreSQL', desc: 'Standalone PG DB · Table inspect & mapping',
      bg: '#EFF6FF', color: '#1D4ED8',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5"/><line x1="12" y1="12" x2="21" y2="12"/></svg>'
    },
    {
      type: 'mysql_compat', title: 'MySQL (Legacy)', desc: 'Existing business tables · Field mapping',
      bg: '#FFFBEB', color: '#D97706',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="4" width="18" height="16" rx="2"/><line x1="3" y1="10" x2="21" y2="10"/><line x1="9" y1="4" x2="9" y2="20"/></svg>'
    },
    {
      type: 'webhook', title: 'HTTP / HTTPS Push', desc: 'Standard JSON + HMAC signature',
      bg: '#EFF6FF', color: '#2563EB',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="10"/><line x1="2" y1="12" x2="22" y2="12"/><path d="M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1-4-10 15.3 15.3 0 0 1 4-10z"/></svg>'
    },
    {
      type: 'mqtt_external', title: 'External MQTT', desc: 'Forward to external broker topic',
      bg: '#ECFDF5', color: '#059669',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 11a9 9 0 0 1 9 9"/><path d="M4 4a16 16 0 0 1 16 16"/><circle cx="5" cy="19" r="1"/></svg>'
    },
    {
      type: 'influx_optional', title: 'InfluxDB 2.7', desc: 'Optional sidecar time-series DB write',
      bg: '#F5F3FF', color: '#7C3AED',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>'
    },
    {
      type: 'kafka', title: 'Kafka Queue', desc: 'SASL / TLS high-throughput bus',
      bg: '#EEF2FF', color: '#4338CA',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="4" width="7" height="7" rx="1"/><rect x="14" y="4" width="7" height="7" rx="1"/><rect x="8.5" y="13" width="7" height="7" rx="1"/></svg>'
    },
    {
      type: 's3_object', title: 'S3 Object Storage', desc: 'OBS / OSS / MinIO archival',
      bg: '#ECFEFF', color: '#0891B2',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 16V8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16z"/></svg>'
    },
    {
      type: 'amqp', title: 'AMQP / RabbitMQ', desc: 'Exchange + RoutingKey',
      bg: '#FFF7ED', color: '#EA580C',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><line x1="22" y1="2" x2="11" y2="13"/><polygon points="22 2 15 22 11 13 2 9 22 2"/></svg>'
    },
    {
      type: 'rocketmq', title: 'RocketMQ', desc: 'NameServer TCP / HTTP',
      bg: '#FEF2F2', color: '#DC2626',
      svg: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M13 2L3 14h9l-1 8 10-12h-9l1-8z"/></svg>'
    }
  ];

  const SYSTEM_MAPPING_TOKENS = [
    { value: '$device_id', label: '$device_id (Device ID)' },
    { value: '$device_ts', label: '$device_ts (Device Time)' },
    { value: '$recv_ts', label: '$recv_ts (Platform Receive Time)' },
    { value: '$protocol', label: '$protocol (Protocol)' },
    { value: '$product_id', label: '$product_id (Product ID)' },
    { value: '$dedup_key', label: '$dedup_key (Dedup Key)' },
    { value: '$raw_hex', label: '$raw_hex (Raw Frame HEX)' },
    { value: '$fields_json', label: '$fields_json (Full Fields JSON)' }
  ];

  function getThingModelPropsForScope(productId) {
    const out = [];
    const seen = new Set();
    const list = productId
      ? state.products.filter((p) => p.id === productId)
      : state.products;
    list.forEach((p) => {
      (p.properties || []).forEach((pr) => {
        if (!pr.identifier || seen.has(pr.identifier)) return;
        seen.add(pr.identifier);
        out.push(pr);
      });
    });
    return out;
  }

  function autoMatchFieldSource(col, prodProps) {
    if (col && col.auto_increment) return '';
    const cName = String((col && col.name) || col || '').trim();
    const cl = cName.toLowerCase();
    if (!cl) return '';

    if (['device_id', 'dev_id', 'sn', 'device_code', 'dev_code'].includes(cl)) return '$device_id';
    if (['product_id', 'prod_id'].includes(cl)) return '$product_id';
    if (cl === 'protocol') return '$protocol';
    if (['dedup_key', 'msg_id'].includes(cl)) return '$dedup_key';
    if (['device_ts', 'ts', 'event_time', 'collect_time', 'create_time'].includes(cl)) return '$device_ts';
    if (['recv_ts', 'receive_time', 'ingest_time'].includes(cl)) return '$recv_ts';
    if (['raw_hex', 'raw'].includes(cl)) return '$raw_hex';
    if (['extra', 'fields_json', 'payload', 'ext_json'].includes(cl)) return '$fields_json';

    for (let i = 0; i < prodProps.length; i++) {
      if (prodProps[i].identifier === cName) return prodProps[i].identifier;
    }
    for (let i = 0; i < prodProps.length; i++) {
      if (prodProps[i].identifier.toLowerCase() === cl) return prodProps[i].identifier;
    }
    const clCompact = cl.replace(/_/g, '');
    for (let i = 0; i < prodProps.length; i++) {
      const id = prodProps[i].identifier;
      const il = id.toLowerCase();
      if (il.replace(/_/g, '') === clCompact || il.endsWith('_' + cl) || cl.endsWith('_' + il)) {
        return id;
      }
      if ((cl === 'temp' && il.includes('temp')) || (cl === 'temperature' && il.includes('temp'))) {
        return id;
      }
      if (cl === 'current' && il.includes('current')) {
        return id;
      }
    }
    return '';
  }

  function buildSourceSelectHTML(selectedSource, prodProps) {
    const sel = String(selectedSource || '');
    const sysKnown = new Set(SYSTEM_MAPPING_TOKENS.map((t) => t.value));
    const propKnown = new Set(prodProps.map((p) => p.identifier));

    let html = '<option value="">(Skip / Default)</option>';
    html += '<optgroup label="System Built-in Fields">';
    SYSTEM_MAPPING_TOKENS.forEach((t) => {
      html += `<option value="${esc(t.value)}"${sel === t.value ? ' selected' : ''}>${esc(t.label)}</option>`;
    });
    html += '</optgroup>';

    if (prodProps.length) {
      html += '<optgroup label="Product Thing-Model Properties">';
      prodProps.forEach((pr) => {
        const label = pr.identifier + ' · ' + (pr.name || pr.identifier) + (pr.unit ? ' (' + pr.unit + ')' : '');
        html += `<option value="${esc(pr.identifier)}"${sel === pr.identifier ? ' selected' : ''}>${esc(label)}</option>`;
      });
      html += '</optgroup>';
    }
    if (sel && !sysKnown.has(sel) && !propKnown.has(sel)) {
      html += `<option value="${esc(sel)}" selected>${esc(sel)} (Custom property)</option>`;
    }
    return html;
  }

  function renderMappingTableHTML(cols, mappings, prodProps) {
    if (!cols || !cols.length) {
      return '<div class="muted" style="padding:4px 0;">Enter connection details, click "List Tables" to choose an existing table, then click "Load Columns & Map" to visually map target columns 1-to-1 to thing-model properties.</div>';
    }
    const mapByCol = {};
    (mappings || []).forEach((m) => {
      if (m && m.target_column) mapByCol[m.target_column.toLowerCase()] = m.source || '';
    });
    return `
      <div class="inspect-toolbar">
        <button type="button" class="btn btn-secondary btn-xs" id="wizAutoMatchBtn">Auto-Match by Name</button>
        <button type="button" class="btn btn-secondary btn-xs" id="wizClearMatchBtn">Clear Mappings</button>
        <span class="muted">${cols.length} column(s) · Only selected sources are written to target columns</span>
      </div>
      <div class="mapping-table-wrap">
        <table class="mapping-table">
          <thead>
            <tr>
              <th style="width:42%;">Target Column (Data Type)</th>
              <th style="width:32px;text-align:center;">⇄</th>
              <th>Data Source (System Field / Thing-Model Property)</th>
            </tr>
          </thead>
          <tbody>
            ${cols.map((col) => {
              const curSrc = Object.prototype.hasOwnProperty.call(mapByCol, col.name.toLowerCase())
                ? mapByCol[col.name.toLowerCase()]
                : '';
              const badge = col.auto_increment
                ? '<span class="badge info">Auto-Inc PK</span>'
                : (!col.nullable ? '<span class="badge warn">NOT NULL</span>' : '');
              return `
                <tr>
                  <td>
                    <code>${esc(col.name)}</code>
                    <span class="badge neutral">${esc(col.data_type || 'any')}</span>
                    ${badge}
                  </td>
                  <td class="mapping-arrow">⇄</td>
                  <td>
                    <select class="mapping-source-sel" data-col="${esc(col.name)}">
                      ${buildSourceSelectHTML(curSrc, prodProps)}
                    </select>
                  </td>
                </tr>
              `;
            }).join('')}
          </tbody>
        </table>
      </div>
    `;
  }

  function buildRelationalInspectorHTML(cfg, relCtx) {
    relCtx = relCtx || {};
    const tableVal = cfg.table_name || cfg.default_table || (cfg.table_mapping && cfg.table_mapping['*']) || '';
    const tables = relCtx.inspectedTables || [];
    const cols = relCtx.inspectedCols || [];
    const mappings = relCtx.fieldMappings || cfg.field_mappings || [];
    const prodProps = getThingModelPropsForScope(relCtx.productId || '');
    const savedBannerHTML = (!cols.length && mappings.length)
      ? `<div class="saved-mappings-banner">${SVG.info}<span>Retaining <strong>${mappings.length}</strong> current field mapping(s); preserved as-is unless re-inspected</span></div>`
      : '';

    return `
      <div class="inspect-box">
        <div class="inspect-head">
          <div class="inspect-head-left">
            <span class="inspect-head-title">Target Table Inspection & 1-to-1 Field Mapping</span>
            <button type="button" class="btn btn-secondary btn-xs" id="wizInspectTablesBtn">List Tables</button>
            <button type="button" class="btn btn-primary btn-xs" id="wizInspectColsBtn">Load Columns & Map</button>
          </div>
          <span id="wizInspectStatus" class="muted"></span>
        </div>
        <div class="form-row">
          <div class="form-group" style="margin-bottom:4px;">
            <label>Target Table Name (pick inspected table or enter manually)</label>
            <input id="wizRelTable" type="text" value="${esc(tableVal)}" placeholder="e.g. t_device_data (leave blank for default rule)" />
          </div>
          <div class="form-group" style="margin-bottom:4px;">
            <label>Select Table from Target DB</label>
            <select id="wizRelTableSelect">
              ${tables.length
                ? '<option value="">-- Select an inspected table --</option>' + tables.map((t) => `<option value="${esc(t)}"${t === tableVal ? ' selected' : ''}>${esc(t)}</option>`).join('')
                : '<option value="">Click "List Tables" above to load</option>'}
            </select>
          </div>
        </div>
        <div id="wizMappingWrap">${savedBannerHTML}${renderMappingTableHTML(cols, mappings, prodProps)}</div>
      </div>
    `;
  }

  function renderTargetCardsHTML(activeType) {
    return '<div class="target-cards">' + TARGET_CARDS.map((c) => `
      <button type="button" class="target-card ${activeType === c.type ? 'active' : ''}" data-stype="${esc(c.type)}">
        <span class="target-card-check">${SVG.checkCircle}</span>
        <span class="target-card-icon" style="background:${c.bg};color:${c.color};">${c.svg}</span>
        <div class="target-card-body">
          <div class="target-card-title">${esc(c.title)}</div>
          <div class="target-card-desc" title="${esc(c.desc)}">${esc(c.desc)}</div>
        </div>
      </button>
    `).join('') + '</div>';
  }

  function buildTargetFormHTML(sinkType, cfg, relCtx) {
    cfg = cfg || {};
    if (isLocalPGWideSinkType(sinkType)) {
      return `
        <div class="confirm-warn-box" style="margin-top:0;">
          ${SVG.warn}
          <span><strong>Legacy channel replaced by product-level toggle:</strong> "Built-in Local PG Wide Table" has been upgraded to a product-level switch in Products (synchronous direct write, bypassing Outbox). Choose one of the 9 external forwarding targets above to migrate, or return to the list to disable/delete this legacy entry.</span>
        </div>`;
    }
    if (sinkType === 'pg_external') {
      const ssl = cfg.ssl_mode || 'disable';
      return `
        <div class="form-row-4">
          <div class="form-group"><label>PostgreSQL Host</label><input id="wizPgHost" type="text" value="${esc(cfg.host || '127.0.0.1')}" /></div>
          <div class="form-group"><label>Port</label><input id="wizPgPort" type="number" value="${esc(cfg.port || 5432)}" /></div>
          <div class="form-group"><label>Database</label><input id="wizPgDb" type="text" value="${esc(cfg.database || 'iot_external')}" /></div>
          <div class="form-group"><label>Schema</label><input id="wizPgSchema" type="text" value="${esc(cfg.schema || 'public')}" /></div>
        </div>
        <div class="form-row-5">
          <div class="form-group"><label>Username</label><input id="wizPgUser" type="text" value="${esc(cfg.user || 'postgres')}" /></div>
          <div class="form-group"><label>Password</label><input id="wizPgPass" type="password" value="${esc(cfg.password || '')}" /></div>
          <div class="form-group">
            <label>SSL Mode</label>
            <select id="wizPgSSL">
              <option value="disable" ${ssl === 'disable' ? 'selected' : ''}>disable (internal plaintext)</option>
              <option value="require" ${ssl === 'require' ? 'selected' : ''}>require (TLS encrypted)</option>
              <option value="verify-full" ${ssl === 'verify-full' ? 'selected' : ''}>verify-full (strict cert verify)</option>
            </select>
          </div>
          <div class="form-group"><label>Timezone</label><input id="wizPgTz" type="text" value="${esc(cfg.timezone || 'Asia/Shanghai')}" /></div>
          <div class="form-group"><label>Conflict Column (optional)</label><input id="wizPgConflict" type="text" value="${esc(cfg.conflict_column || '')}" placeholder="e.g. dedup_key" /></div>
        </div>
        ${buildRelationalInspectorHTML(cfg, relCtx)}`;
    }
    if (sinkType === 'webhook') {
      return `
        <div class="form-row">
          <div class="form-group">
            <label>Target URL (HTTP / HTTPS)</label>
            <input id="wizSinkWebhookUrl" type="text" value="${esc(cfg.url || '')}" placeholder="e.g. https://api.example.com/iot/webhook" />
          </div>
          <div class="form-group">
            <label>HMAC-SHA256 Signing Secret (optional, sends X-IoTHub-Signature)</label>
            <input id="wizSinkWebhookSecret" type="text" value="${esc(cfg.secret || '')}" placeholder="Leave blank to disable signing" />
          </div>
        </div>`;
    }
    if (sinkType === 'mysql_compat') {
      return `
        <div class="form-row-4">
          <div class="form-group"><label>MySQL Host</label><input id="wizMyHost" type="text" value="${esc(cfg.host || '127.0.0.1')}" /></div>
          <div class="form-group"><label>Port</label><input id="wizMyPort" type="number" value="${esc(cfg.port || 3306)}" /></div>
          <div class="form-group"><label>Database</label><input id="wizMyDb" type="text" value="${esc(cfg.database || 'legacy_iot')}" /></div>
          <div class="form-group"><label>Username</label><input id="wizMyUser" type="text" value="${esc(cfg.user || 'root')}" /></div>
        </div>
        <div class="form-row-3">
          <div class="form-group"><label>Password</label><input id="wizMyPass" type="password" value="${esc(cfg.password || '')}" /></div>
          <div class="form-group">
            <label>Time Precision</label>
            <select id="wizMyPrec">
              <option value="ms" ${cfg.time_precision !== 's' ? 'selected' : ''}>Millisecond DATETIME(3)</option>
              <option value="s" ${cfg.time_precision === 's' ? 'selected' : ''}>Second DATETIME</option>
            </select>
          </div>
          <div class="form-group"><label>Timezone</label><input id="wizMyTz" type="text" value="${esc(cfg.timezone || 'Asia/Shanghai')}" /></div>
        </div>
        ${buildRelationalInspectorHTML(cfg, relCtx)}`;
    }
    if (sinkType === 'mqtt_external') {
      return `
        <div class="form-row-4">
          <div class="form-group"><label>External Broker URL</label><input id="wizMqttBroker" type="text" value="${esc(cfg.broker || 'tcp://127.0.0.1:1883')}" /></div>
          <div class="form-group"><label>Forward Topic Template</label><input id="wizMqttTopic" type="text" value="${esc(cfg.topic_template || 'forward/{{.ProductID}}/{{.DeviceID}}')}" /></div>
          <div class="form-group"><label>Username (optional)</label><input id="wizMqttUser" type="text" value="${esc(cfg.username || '')}" /></div>
          <div class="form-group"><label>Password (optional)</label><input id="wizMqttPass" type="password" value="${esc(cfg.password || '')}" /></div>
        </div>`;
    }
    if (sinkType === 'kafka') {
      const sasl = cfg.sasl_mechanism || 'none';
      return `
        <div class="form-row-3">
          <div class="form-group"><label>Broker Address (comma-separated)</label><input id="wizKafkaBrokers" type="text" value="${esc(Array.isArray(cfg.brokers) ? cfg.brokers.join(',') : (cfg.brokers || 'kafka:9092'))}" placeholder="e.g. kafka:9092" /></div>
          <div class="form-group"><label>Topic ({table} / {product_id})</label><input id="wizKafkaTopic" type="text" value="${esc(cfg.topic || 'iot.{table}')}" /></div>
          <div class="form-group">
            <label>SASL Mechanism</label>
            <select id="wizKafkaSasl">
              <option value="none" ${sasl === 'none' ? 'selected' : ''}>none (no auth)</option>
              <option value="plain" ${sasl === 'plain' ? 'selected' : ''}>plain</option>
              <option value="scram-sha256" ${sasl === 'scram-sha256' ? 'selected' : ''}>scram-sha256</option>
              <option value="scram-sha512" ${sasl === 'scram-sha512' ? 'selected' : ''}>scram-sha512</option>
            </select>
          </div>
        </div>
        <div class="form-row-3">
          <div class="form-group"><label>Username (required for SASL)</label><input id="wizKafkaUser" type="text" value="${esc(cfg.username || '')}" /></div>
          <div class="form-group"><label>Password (required for SASL)</label><input id="wizKafkaPass" type="password" value="${esc(cfg.password || '')}" /></div>
          <div class="form-group" style="justify-content:flex-end;">
            <div class="checkbox-row"><label><input type="checkbox" id="wizKafkaTLS" ${cfg.tls_enabled ? 'checked' : ''} /> Enable TLS encryption</label></div>
          </div>
        </div>`;
    }
    if (sinkType === 's3_object') {
      const pathStyle = cfg.path_style !== false;
      return `
        <div class="preset-bar">
          <span class="tpl-label">Quick-fill presets:</span>
          <button type="button" class="btn btn-secondary btn-xs s3-preset-btn" data-preset="minio">Internal MinIO</button>
          <button type="button" class="btn btn-secondary btn-xs s3-preset-btn" data-preset="obs">Huawei Cloud OBS</button>
          <button type="button" class="btn btn-secondary btn-xs s3-preset-btn" data-preset="oss">Alibaba Cloud OSS</button>
        </div>
        <div class="form-row-4">
          <div class="form-group"><label>Endpoint URL</label><input id="wizS3Endpoint" type="text" value="${esc(cfg.endpoint || 'http://minio:9000')}" placeholder="https://obs.cn-east-3.myhuaweicloud.com" /></div>
          <div class="form-group"><label>Region</label><input id="wizS3Region" type="text" value="${esc(cfg.region || 'cn-east-3')}" /></div>
          <div class="form-group"><label>Bucket Name</label><input id="wizS3Bucket" type="text" value="${esc(cfg.bucket || '')}" placeholder="e.g. iot-telemetry" /></div>
          <div class="form-group"><label>Key Prefix</label><input id="wizS3Prefix" type="text" value="${esc(cfg.prefix !== undefined ? cfg.prefix : 'iot-hub')}" /></div>
        </div>
        <div class="form-row-4">
          <div class="form-group"><label>Access Key</label><input id="wizS3AK" type="text" value="${esc(cfg.access_key || '')}" /></div>
          <div class="form-group"><label>Secret Key</label><input id="wizS3SK" type="password" value="${esc(cfg.secret_key || '')}" /></div>
          <div class="form-group">
            <label>Archive Format</label>
            <select id="wizS3Format">
              <option value="jsonl" ${cfg.format !== 'csv' ? 'selected' : ''}>JSONL (one JSON per line)</option>
              <option value="csv" ${cfg.format === 'csv' ? 'selected' : ''}>CSV</option>
            </select>
          </div>
          <div class="form-group" style="justify-content:flex-end;">
            <div class="checkbox-row">
              <label><input type="checkbox" id="wizS3Gzip" ${cfg.gzip ? 'checked' : ''} /> Gzip</label>
              <label><input type="checkbox" id="wizS3PathStyle" ${pathStyle ? 'checked' : ''} /> Path-Style</label>
            </div>
          </div>
        </div>`;
    }
    if (sinkType === 'amqp') {
      const exType = cfg.exchange_type || 'topic';
      return `
        <div class="form-row-4">
          <div class="form-group"><label>RabbitMQ / AMQP Host</label><input id="wizAmqpHost" type="text" value="${esc(cfg.host || 'rabbitmq')}" /></div>
          <div class="form-group"><label>Port</label><input id="wizAmqpPort" type="number" value="${esc(cfg.port || 5672)}" /></div>
          <div class="form-group"><label>VHost</label><input id="wizAmqpVHost" type="text" value="${esc(cfg.vhost || '/')}" /></div>
          <div class="form-group"><label>Exchange</label><input id="wizAmqpExchange" type="text" value="${esc(cfg.exchange || 'iot.telemetry')}" /></div>
        </div>
        <div class="form-row-4">
          <div class="form-group">
            <label>Exchange Type</label>
            <select id="wizAmqpExType">
              <option value="topic" ${exType === 'topic' ? 'selected' : ''}>topic</option>
              <option value="direct" ${exType === 'direct' ? 'selected' : ''}>direct</option>
              <option value="fanout" ${exType === 'fanout' ? 'selected' : ''}>fanout</option>
            </select>
          </div>
          <div class="form-group"><label>Routing Key Template</label><input id="wizAmqpRK" type="text" value="${esc(cfg.routing_key || 'iot.{table}.{device_id}')}" /></div>
          <div class="form-group"><label>Username</label><input id="wizAmqpUser" type="text" value="${esc(cfg.username || 'guest')}" /></div>
          <div class="form-group"><label>Password</label><input id="wizAmqpPass" type="password" value="${esc(cfg.password || '')}" /></div>
        </div>
        <div class="checkbox-row" style="height:26px;">
          <label><input type="checkbox" id="wizAmqpTLS" ${cfg.tls_enabled ? 'checked' : ''} /> Enable AMQPS (TLS)</label>
        </div>`;
    }
    if (sinkType === 'rocketmq') {
      const mode = cfg.mode || 'remoting';
      const addr = mode === 'http' ? (cfg.endpoint || '') : (cfg.namesrv_addr || '');
      return `
        <div class="form-row-4">
          <div class="form-group">
            <label>Access Mode</label>
            <select id="wizRmqMode">
              <option value="remoting" ${mode === 'remoting' ? 'selected' : ''}>NameServer TCP (4.x / 5.x)</option>
              <option value="http" ${mode === 'http' ? 'selected' : ''}>HTTP Proxy Gateway</option>
            </select>
          </div>
          <div class="form-group">
            <label id="wizRmqAddrLabel">${mode === 'http' ? 'HTTP Proxy Gateway URL' : 'NameServer Address'}</label>
            <input id="wizRmqAddr" type="text" value="${esc(addr)}" placeholder="${mode === 'http' ? 'http://rocketmq-proxy:8080/message' : 'rocketmq-namesrv:9876'}" />
          </div>
          <div class="form-group"><label>Topic</label><input id="wizRmqTopic" type="text" value="${esc(cfg.topic || 'iot_telemetry')}" /></div>
          <div class="form-group"><label>Tag Template</label><input id="wizRmqTag" type="text" value="${esc(cfg.tag || '{table}')}" /></div>
        </div>
        <div class="form-row-3">
          <div class="form-group"><label>Producer Group</label><input id="wizRmqGroup" type="text" value="${esc(cfg.producer_group || 'iot_hub_producer')}" /></div>
          <div class="form-group"><label>AccessKey (ACL optional)</label><input id="wizRmqAK" type="text" value="${esc(cfg.access_key || '')}" /></div>
          <div class="form-group"><label>SecretKey (ACL optional)</label><input id="wizRmqSK" type="password" value="${esc(cfg.secret_key || '')}" /></div>
        </div>`;
    }
    return `
      <div class="form-row-4">
        <div class="form-group"><label>InfluxDB 2.7 URL</label><input id="wizInfUrl" type="text" value="${esc(cfg.url || 'http://influxdb:8086')}" /></div>
        <div class="form-group"><label>Organization (Org)</label><input id="wizInfOrg" type="text" value="${esc(cfg.org || 'iot')}" /></div>
        <div class="form-group"><label>Bucket</label><input id="wizInfBucket" type="text" value="${esc(cfg.bucket || 'telemetry')}" /></div>
        <div class="form-group"><label>API Token</label><input id="wizInfToken" type="password" value="${esc(cfg.token || '')}" /></div>
      </div>`;
  }

  function collectFieldMappingsFromDOM(container) {
    const list = [];
    if (!container) return list;
    container.querySelectorAll('.mapping-source-sel').forEach((sel) => {
      const src = (sel.value || '').trim();
      const col = sel.dataset.col;
      if (col && src) list.push({ target_column: col, source: src });
    });
    return list;
  }

  const TARGET_SECRET_BINDINGS = {
    pg_external: { targets: ['#wizPgHost', '#wizPgPort'], secrets: ['#wizPgPass'] },
    webhook: { targets: ['#wizSinkWebhookUrl'], secrets: ['#wizSinkWebhookSecret'] },
    mysql_compat: { targets: ['#wizMyHost', '#wizMyPort'], secrets: ['#wizMyPass'] },
    mqtt_external: { targets: ['#wizMqttBroker'], secrets: ['#wizMqttPass'] },
    kafka: { targets: ['#wizKafkaBrokers'], secrets: ['#wizKafkaPass'] },
    s3_object: { targets: ['#wizS3Endpoint'], secrets: ['#wizS3SK'] },
    amqp: { targets: ['#wizAmqpHost', '#wizAmqpPort'], secrets: ['#wizAmqpPass'] },
    rocketmq: { targets: ['#wizRmqMode', '#wizRmqAddr'], secrets: ['#wizRmqSK'] },
    influx_optional: { targets: ['#wizInfUrl'], secrets: ['#wizInfToken'] }
  };

  function bindTargetFormInteractions(container, sinkType, relCtx) {
    relCtx = relCtx || {};
    const binding = TARGET_SECRET_BINDINGS[sinkType];
    let resetMaskedSecretsOnTargetChange = () => {};
    if (binding && container) {
      const initialTargetVals = {};
      binding.targets.forEach((sel) => {
        const el = container.querySelector(sel);
        if (el) initialTargetVals[sel] = String(el.value || '').trim();
      });
      resetMaskedSecretsOnTargetChange = () => {
        const modified = binding.targets.some((sel) => {
          const el = container.querySelector(sel);
          return el && String(el.value || '').trim() !== initialTargetVals[sel];
        });
        if (!modified) return;
        binding.secrets.forEach((secSel) => {
          const secEl = container.querySelector(secSel);
          if (secEl && String(secEl.value || '').trim() === '***') {
            secEl.value = '';
            secEl.placeholder = 'Target changed; please re-enter credentials (leave blank if optional)';
          }
        });
      };
      binding.targets.forEach((sel) => {
        const el = container.querySelector(sel);
        if (!el) return;
        el.addEventListener('input', resetMaskedSecretsOnTargetChange);
        el.addEventListener('change', resetMaskedSecretsOnTargetChange);
      });
    }
    if (sinkType === 'mysql_compat' || sinkType === 'pg_external') {
      const tblInp = container.querySelector('#wizRelTable');
      const tblSel = container.querySelector('#wizRelTableSelect');
      const statusEl = container.querySelector('#wizInspectStatus');
      const mapWrap = container.querySelector('#wizMappingWrap');
      const prodProps = getThingModelPropsForScope(relCtx.productId || '');

      if (tblSel && tblInp) {
        tblSel.addEventListener('change', () => {
          if (tblSel.value) tblInp.value = tblSel.value;
        });
      }

      function attachMappingHandlers() {
        if (!mapWrap) return;
        const autoBtn = mapWrap.querySelector('#wizAutoMatchBtn');
        const clearBtn = mapWrap.querySelector('#wizClearMatchBtn');
        if (autoBtn) {
          autoBtn.addEventListener('click', () => {
            const cols = relCtx.inspectedCols || [];
            relCtx.fieldMappings = cols.map((c) => ({
              target_column: c.name,
              source: autoMatchFieldSource(c, prodProps)
            })).filter((m) => m.source);
            mapWrap.innerHTML = renderMappingTableHTML(cols, relCtx.fieldMappings, prodProps);
            attachMappingHandlers();
            toast(`Auto-matched ${relCtx.fieldMappings.length} field(s)`, 'ok');
          });
        }
        if (clearBtn) {
          clearBtn.addEventListener('click', () => {
            relCtx.fieldMappings = [];
            mapWrap.innerHTML = renderMappingTableHTML(relCtx.inspectedCols || [], [], prodProps);
            attachMappingHandlers();
          });
        }
        mapWrap.querySelectorAll('.mapping-source-sel').forEach((sel) => {
          sel.addEventListener('change', () => {
            relCtx.fieldMappings = collectFieldMappingsFromDOM(container);
          });
        });
      }
      attachMappingHandlers();

      const inspectTablesBtn = container.querySelector('#wizInspectTablesBtn');
      if (inspectTablesBtn) {
        inspectTablesBtn.addEventListener('click', async () => {
          if (statusEl) statusEl.textContent = 'Loading table list...';
          try {
            const cfg = extractTargetConfig(container, sinkType, relCtx);
            const res = await api('/api/v1/admin/sinks/inspect-schema', {
              method: 'POST',
              body: { type: sinkType, sink_id: relCtx.sinkId || '', config: cfg, table: '' }
            });
            const tables = res.tables || [];
            relCtx.inspectedTables = tables;
            if (tblSel) {
              tblSel.innerHTML = tables.length
                ? '<option value="">-- Select an inspected table --</option>' + tables.map((t) => `<option value="${esc(t)}">${esc(t)}</option>`).join('')
                : '<option value="">No base tables in target DB</option>';
              if (tables.length && tblInp) {
                if (!tblInp.value.trim()) {
                  tblInp.value = tables[0];
                  tblSel.value = tables[0];
                } else if (tables.includes(tblInp.value.trim())) {
                  tblSel.value = tblInp.value.trim();
                }
              }
            }
            if (statusEl) statusEl.innerHTML = `<span class="text-ok">${SVG.ok} Found ${tables.length} table(s)</span>`;
          } catch (err) {
            if (statusEl) statusEl.innerHTML = `<span class="text-err">${SVG.err} ${esc(err.message)}</span>`;
            toast('Failed to list database tables: ' + err.message, 'err');
          }
        });
      }

      const inspectColsBtn = container.querySelector('#wizInspectColsBtn');
      if (inspectColsBtn) {
        inspectColsBtn.addEventListener('click', async () => {
          const table = ((tblInp && tblInp.value) || (tblSel && tblSel.value) || '').trim();
          if (!table) { toast('Please select or enter a target table name first', 'warn'); return; }
          if (statusEl) statusEl.textContent = 'Inspecting table schema...';
          try {
            const cfg = extractTargetConfig(container, sinkType, relCtx);
            const res = await api('/api/v1/admin/sinks/inspect-schema', {
              method: 'POST',
              body: { type: sinkType, sink_id: relCtx.sinkId || '', config: cfg, table }
            });
            const cols = res.columns || [];
            relCtx.inspectedCols = cols;
            const prevMap = {};
            (relCtx.fieldMappings || []).forEach((m) => {
              if (m && m.target_column && m.source) prevMap[m.target_column.toLowerCase()] = m.source;
            });
            relCtx.fieldMappings = cols.map((c) => ({
              target_column: c.name,
              source: prevMap[c.name.toLowerCase()] || autoMatchFieldSource(c, prodProps)
            })).filter((m) => m.source);
            if (mapWrap) {
              mapWrap.innerHTML = renderMappingTableHTML(cols, relCtx.fieldMappings, prodProps);
              attachMappingHandlers();
            }
            if (statusEl) statusEl.innerHTML = `<span class="text-ok">${SVG.ok} Loaded ${cols.length} column(s) and auto-matched ${relCtx.fieldMappings.length}</span>`;
          } catch (err) {
            if (statusEl) statusEl.innerHTML = `<span class="text-err">${SVG.err} ${esc(err.message)}</span>`;
            toast('Failed to inspect table columns: ' + err.message, 'err');
          }
        });
      }
      return;
    }
    if (sinkType === 's3_object') {
      const presets = {
        minio: { endpoint: 'http://minio:9000', region: 'us-east-1', pathStyle: true },
        obs: { endpoint: 'https://obs.cn-east-3.myhuaweicloud.com', region: 'cn-east-3', pathStyle: false },
        oss: { endpoint: 'https://oss-cn-hangzhou.aliyuncs.com', region: 'cn-hangzhou', pathStyle: false }
      };
      container.querySelectorAll('.s3-preset-btn').forEach((btn) => {
        btn.addEventListener('click', () => {
          const p = presets[btn.dataset.preset];
          if (!p) return;
          container.querySelector('#wizS3Endpoint').value = p.endpoint;
          container.querySelector('#wizS3Region').value = p.region;
          container.querySelector('#wizS3PathStyle').checked = p.pathStyle;
          resetMaskedSecretsOnTargetChange();
        });
      });
    } else if (sinkType === 'rocketmq') {
      const modeSel = container.querySelector('#wizRmqMode');
      if (modeSel) {
        modeSel.addEventListener('change', (e) => {
          const isHTTP = e.target.value === 'http';
          const lbl = container.querySelector('#wizRmqAddrLabel');
          const inp = container.querySelector('#wizRmqAddr');
          if (lbl) lbl.textContent = isHTTP ? 'HTTP Proxy Gateway URL' : 'NameServer Address (comma-separated)';
          if (inp) inp.placeholder = isHTTP ? 'http://rocketmq-proxy:8080/message' : 'rocketmq-namesrv:9876';
        });
      }
    }
  }

  function extractTargetConfig(root, sinkType, relCtx, baseConfig) {
    if (isLocalPGWideSinkType(sinkType)) {
      return {};
    }
    const base = (baseConfig && typeof baseConfig === 'object')
      ? JSON.parse(JSON.stringify(baseConfig))
      : {};
    const mergeWithBase = (extracted, manageOpts) => {
      const merged = Object.assign({}, base, extracted);
      if (manageOpts && manageOpts.clearMappingsIfEmpty && (!extracted.field_mappings || !extracted.field_mappings.length)) {
        delete merged.field_mappings;
      }
      if (manageOpts && manageOpts.manageMySqlTableMapping) {
        const prevMap = (base.table_mapping && typeof base.table_mapping === 'object')
          ? Object.assign({}, base.table_mapping)
          : {};
        if (manageOpts.mysqlTable) {
          prevMap['*'] = manageOpts.mysqlTable;
          merged.table_mapping = prevMap;
        } else {
          delete prevMap['*'];
          if (Object.keys(prevMap).length) merged.table_mapping = prevMap;
          else delete merged.table_mapping;
        }
      }
      if (manageOpts && manageOpts.rocketmqMode) {
        if (manageOpts.rocketmqMode === 'http') delete merged.namesrv_addr;
        else delete merged.endpoint;
      }
      return merged;
    };
    if (sinkType === 'pg_external') {
      const tbl = (root.querySelector('#wizRelTable')?.value || '').trim();
      const domMappings = collectFieldMappingsFromDOM(root);
      const mappings = domMappings.length
        ? domMappings
        : ((relCtx && Array.isArray(relCtx.fieldMappings)) ? relCtx.fieldMappings : []);
      const cfg = {
        host: (root.querySelector('#wizPgHost')?.value || '').trim(),
        port: Number(root.querySelector('#wizPgPort')?.value || 5432),
        database: (root.querySelector('#wizPgDb')?.value || '').trim(),
        user: (root.querySelector('#wizPgUser')?.value || '').trim(),
        password: root.querySelector('#wizPgPass')?.value || '',
        ssl_mode: root.querySelector('#wizPgSSL')?.value || 'disable',
        schema: (root.querySelector('#wizPgSchema')?.value || 'public').trim() || 'public',
        table_name: tbl,
        conflict_column: (root.querySelector('#wizPgConflict')?.value || '').trim(),
        timezone: (root.querySelector('#wizPgTz')?.value || 'Asia/Shanghai').trim()
      };
      if (mappings.length) cfg.field_mappings = mappings;
      return mergeWithBase(cfg, { clearMappingsIfEmpty: true });
    }
    if (sinkType === 'webhook') {
      return mergeWithBase({
        url: (root.querySelector('#wizSinkWebhookUrl')?.value || '').trim(),
        secret: (root.querySelector('#wizSinkWebhookSecret')?.value || '').trim()
      });
    }
    if (sinkType === 'mysql_compat') {
      const tbl = (root.querySelector('#wizRelTable')?.value || '').trim();
      const domMappings = collectFieldMappingsFromDOM(root);
      const mappings = domMappings.length
        ? domMappings
        : ((relCtx && Array.isArray(relCtx.fieldMappings)) ? relCtx.fieldMappings : []);
      const cfg = {
        host: (root.querySelector('#wizMyHost')?.value || '').trim(),
        port: Number(root.querySelector('#wizMyPort')?.value || 3306),
        database: (root.querySelector('#wizMyDb')?.value || '').trim(),
        user: (root.querySelector('#wizMyUser')?.value || '').trim(),
        password: root.querySelector('#wizMyPass')?.value || '',
        time_column: base.time_column || 'ts',
        time_precision: root.querySelector('#wizMyPrec')?.value || 'ms',
        timezone: (root.querySelector('#wizMyTz')?.value || 'Asia/Shanghai').trim(),
        auto_create_table: !mappings.length
      };
      if (mappings.length) cfg.field_mappings = mappings;
      return mergeWithBase(cfg, {
        clearMappingsIfEmpty: true,
        manageMySqlTableMapping: true,
        mysqlTable: tbl
      });
    }
    if (sinkType === 'mqtt_external') {
      return mergeWithBase({
        broker: (root.querySelector('#wizMqttBroker')?.value || '').trim(),
        topic_template: (root.querySelector('#wizMqttTopic')?.value || '').trim(),
        username: (root.querySelector('#wizMqttUser')?.value || '').trim(),
        password: root.querySelector('#wizMqttPass')?.value || ''
      });
    }
    if (sinkType === 'kafka') {
      return mergeWithBase({
        brokers: (root.querySelector('#wizKafkaBrokers')?.value || '').trim(),
        topic: (root.querySelector('#wizKafkaTopic')?.value || 'iot.{table}').trim(),
        sasl_mechanism: root.querySelector('#wizKafkaSasl')?.value || 'none',
        username: (root.querySelector('#wizKafkaUser')?.value || '').trim(),
        password: root.querySelector('#wizKafkaPass')?.value || '',
        tls_enabled: !!root.querySelector('#wizKafkaTLS')?.checked
      });
    }
    if (sinkType === 's3_object') {
      return mergeWithBase({
        endpoint: (root.querySelector('#wizS3Endpoint')?.value || '').trim(),
        region: (root.querySelector('#wizS3Region')?.value || 'cn-east-3').trim(),
        bucket: (root.querySelector('#wizS3Bucket')?.value || '').trim(),
        access_key: (root.querySelector('#wizS3AK')?.value || '').trim(),
        secret_key: root.querySelector('#wizS3SK')?.value || '',
        prefix: (root.querySelector('#wizS3Prefix')?.value || 'iot-hub').trim(),
        format: root.querySelector('#wizS3Format')?.value || 'jsonl',
        gzip: !!root.querySelector('#wizS3Gzip')?.checked,
        path_style: !!root.querySelector('#wizS3PathStyle')?.checked
      });
    }
    if (sinkType === 'amqp') {
      return mergeWithBase({
        host: (root.querySelector('#wizAmqpHost')?.value || '').trim(),
        port: Number(root.querySelector('#wizAmqpPort')?.value || 5672),
        vhost: (root.querySelector('#wizAmqpVHost')?.value || '/').trim(),
        username: (root.querySelector('#wizAmqpUser')?.value || '').trim(),
        password: root.querySelector('#wizAmqpPass')?.value || '',
        exchange: (root.querySelector('#wizAmqpExchange')?.value || 'iot.telemetry').trim(),
        exchange_type: root.querySelector('#wizAmqpExType')?.value || 'topic',
        routing_key: (root.querySelector('#wizAmqpRK')?.value || 'iot.{table}.{device_id}').trim(),
        declare_exchange: base.declare_exchange !== undefined ? base.declare_exchange : true,
        tls_enabled: !!root.querySelector('#wizAmqpTLS')?.checked
      });
    }
    if (sinkType === 'rocketmq') {
      const mode = root.querySelector('#wizRmqMode')?.value || 'remoting';
      const addr = (root.querySelector('#wizRmqAddr')?.value || '').trim();
      const cfg = {
        mode,
        topic: (root.querySelector('#wizRmqTopic')?.value || '').trim(),
        tag: (root.querySelector('#wizRmqTag')?.value || '{table}').trim(),
        producer_group: (root.querySelector('#wizRmqGroup')?.value || 'iot_hub_producer').trim(),
        access_key: (root.querySelector('#wizRmqAK')?.value || '').trim(),
        secret_key: root.querySelector('#wizRmqSK')?.value || ''
      };
      if (mode === 'http') cfg.endpoint = addr;
      else cfg.namesrv_addr = addr;
      return mergeWithBase(cfg, { rocketmqMode: mode });
    }
    return mergeWithBase({
      url: (root.querySelector('#wizInfUrl')?.value || '').trim(),
      org: (root.querySelector('#wizInfOrg')?.value || '').trim(),
      bucket: (root.querySelector('#wizInfBucket')?.value || '').trim(),
      token: (root.querySelector('#wizInfToken')?.value || '').trim()
    });
  }

  function openForwardingWizardModal(presetOpts) {
    presetOpts = presetOpts || {};
    const editRoute = presetOpts.editRouteId ? state.routes.find((r) => r.id === presetOpts.editRouteId) : null;
    if (presetOpts.editRouteId && !editRoute) {
      toast('Forwarding rule not found', 'err');
      return;
    }
    const isEdit = !!editRoute;
    const linkedSink = isEdit ? state.sinks.find((s) => s.id === editRoute.sink_id) : null;
    const initScopeMode = isEdit
      ? ((editRoute.device_id && editRoute.device_id !== '*') ? 'device' : 'combo')
      : (presetOpts.scopeType === 'device' ? 'device' : 'combo');
    const initProductId = isEdit
      ? (editRoute.product_id && editRoute.product_id !== '*' ? editRoute.product_id : '')
      : (presetOpts.productId || '');
    const initGroupId = isEdit
      ? (editRoute.group_id && editRoute.group_id !== '*' ? editRoute.group_id : '')
      : (presetOpts.groupId || '');
    const seedDevices = state.wizDevices.length ? state.wizDevices : state.devices.slice(0, 50);
    const initDeviceId = isEdit
      ? (editRoute.device_id && editRoute.device_id !== '*' ? editRoute.device_id : (seedDevices[0] ? seedDevices[0].id : ''))
      : (presetOpts.deviceId || (seedDevices[0] ? seedDevices[0].id : ''));
    const initProtocol = isEdit
      ? (editRoute.protocol && editRoute.protocol !== '*' ? editRoute.protocol : '')
      : (presetOpts.protocol || '');
    const externalSinks = state.sinks.filter((s) =>
      !isLocalPGWideSinkType(s.type) &&
      (!s.lifecycle_status || s.lifecycle_status === 'active')
    );
    const isLinkedLegacy = !!(linkedSink && isLocalPGWideSinkType(linkedSink.type));
    const initTargetMode = (isEdit && linkedSink)
      ? 'edit_current'
      : (isEdit && externalSinks.length ? 'existing' : 'new');

    const safePresetType = (presetOpts.sinkType && !isLocalPGWideSinkType(presetOpts.sinkType))
      ? presetOpts.sinkType
      : 'pg_external';

    const newDraft = {
      sinkId: '',
      sinkType: safePresetType,
      sinkName: '',
      sinkConfig: {},
      maxBacklogCount: 500000,
      ttlSeconds: 259200,
      overflowPolicy: 'dead_letter',
      inspectedTables: [],
      inspectedCols: [],
      fieldMappings: []
    };

    const editDraft = linkedSink ? {
      sinkId: linkedSink.id,
      sinkType: linkedSink.type || 'pg_external',
      sinkName: linkedSink.name || '',
      sinkConfig: linkedSink.config ? JSON.parse(JSON.stringify(linkedSink.config)) : {},
      maxBacklogCount: linkedSink.max_backlog_count || 500000,
      ttlSeconds: linkedSink.ttl_seconds || 259200,
      overflowPolicy: linkedSink.overflow_policy || 'dead_letter',
      inspectedTables: [],
      inspectedCols: [],
      fieldMappings: Array.isArray(linkedSink.config && linkedSink.config.field_mappings)
        ? linkedSink.config.field_mappings.map((m) => Object.assign({}, m))
        : []
    } : null;

    const activeDraft = initTargetMode === 'edit_current' && editDraft ? editDraft : newDraft;

    const wiz = {
      isEdit,
      editRouteId: isEdit ? editRoute.id : '',
      linkedSink,
      isLinkedLegacy,
      editSinkId: linkedSink ? linkedSink.id : '',
      step: 1,
      ruleName: isEdit ? (editRoute.name || editRoute.id) : ('Rule-' + Math.floor(Date.now() / 1000).toString().slice(-4)),
      scopeMode: initScopeMode,
      productId: initProductId,
      groupId: initGroupId,
      deviceId: initDeviceId,
      protocol: initProtocol,
      targetMode: initTargetMode,
      existingSinkId: (linkedSink && !isLinkedLegacy && linkedSink.id) || (externalSinks[0] ? externalSinks[0].id : ''),
      sinkType: activeDraft.sinkType,
      sinkName: activeDraft.sinkName,
      sinkConfig: activeDraft.sinkConfig,
      maxBacklogCount: activeDraft.maxBacklogCount,
      ttlSeconds: activeDraft.ttlSeconds,
      overflowPolicy: activeDraft.overflowPolicy,
      startImmediately: isEdit ? (isLinkedLegacy ? false : !!editRoute.enabled) : true,
      relCtx: {
        productId: initProductId,
        sinkId: activeDraft.sinkId,
        inspectedTables: activeDraft.inspectedTables,
        inspectedCols: activeDraft.inspectedCols,
        fieldMappings: activeDraft.fieldMappings
      },
      _drafts: {
        edit_current: editDraft,
        new: newDraft
      }
    };

    function saveDraftFromWiz(root, mode) {
      if (mode !== 'edit_current' && mode !== 'new') return;
      if (root && root.querySelector('#wizTargetFields')) {
        wiz.sinkName = (root.querySelector('#wizSinkName')?.value || '').trim();
        const baseCfg = (mode === 'edit_current' && wiz.linkedSink && wiz.linkedSink.type === wiz.sinkType)
          ? (wiz.sinkConfig && Object.keys(wiz.sinkConfig).length ? wiz.sinkConfig : wiz.linkedSink.config)
          : null;
        wiz.sinkConfig = extractTargetConfig(root, wiz.sinkType, wiz.relCtx, baseCfg);
        wiz.maxBacklogCount = Number(root.querySelector('#wizBacklog')?.value || wiz.maxBacklogCount || 500000);
        wiz.ttlSeconds = Number(root.querySelector('#wizTTL')?.value || wiz.ttlSeconds || 259200);
        wiz.overflowPolicy = root.querySelector('#wizOverflow')?.value || wiz.overflowPolicy || 'dead_letter';
      }
      wiz._drafts[mode] = {
        sinkId: mode === 'edit_current' ? wiz.editSinkId : '',
        sinkType: wiz.sinkType,
        sinkName: wiz.sinkName,
        sinkConfig: wiz.sinkConfig,
        maxBacklogCount: wiz.maxBacklogCount,
        ttlSeconds: wiz.ttlSeconds,
        overflowPolicy: wiz.overflowPolicy,
        inspectedTables: wiz.relCtx.inspectedTables,
        inspectedCols: wiz.relCtx.inspectedCols,
        fieldMappings: wiz.relCtx.fieldMappings
      };
    }

    function loadDraftIntoWiz(mode) {
      const d = wiz._drafts[mode];
      if (!d) return;
      wiz.sinkType = d.sinkType;
      wiz.sinkName = d.sinkName;
      wiz.sinkConfig = d.sinkConfig;
      wiz.maxBacklogCount = d.maxBacklogCount;
      wiz.ttlSeconds = d.ttlSeconds;
      wiz.overflowPolicy = d.overflowPolicy;
      wiz.relCtx.sinkId = d.sinkId || '';
      wiz.relCtx.inspectedTables = d.inspectedTables || [];
      wiz.relCtx.inspectedCols = d.inspectedCols || [];
      wiz.relCtx.fieldMappings = d.fieldMappings || [];
    }

    function syncRelCtxProduct() {
      wiz.relCtx.productId = wiz.scopeMode === 'combo'
        ? wiz.productId
        : ((findCachedDevice(wiz.deviceId) || {}).product_id || '');
    }

    function computeSQLPreview() {
      const conds = [];
      if (wiz.scopeMode === 'device') {
        if (wiz.deviceId) conds.push(`device_id = '${wiz.deviceId}'`);
      } else {
        if (wiz.productId) conds.push(`product_id = '${wiz.productId}'`);
        if (wiz.groupId) conds.push(`group_id = '${wiz.groupId}'`);
      }
      if (wiz.protocol) conds.push(`protocol = '${wiz.protocol}'`);
      return `SELECT device_id, device_ts, fields\nFROM DEVICE_TELEMETRY` +
        (conds.length ? `\nWHERE ${conds.join('\n  AND ')}` : '\n/* Matches all device telemetry messages (*); combine Product x Group x Protocol on the left */');
    }

    function computeModePreviewHTML() {
      let targetProd = null;
      if (wiz.scopeMode === 'device') {
        const dev = findCachedDevice(wiz.deviceId);
        if (dev) targetProd = getProductById(dev.product_id);
      } else if (wiz.productId) {
        targetProd = getProductById(wiz.productId);
      }
      const isScoped = wiz.scopeMode === 'device' || !!wiz.groupId || !!wiz.protocol;
      if (targetProd) {
        if (targetProd.local_pg_enabled) {
          return `Effective flow preview: Product "<strong>${esc(targetProd.name)}</strong>" has local PG storage enabled. Once saved and enabled, it will run in <strong>Mode 3 (Local PG direct write + external forwarding)</strong>${isScoped ? ' (only devices matching the scoped filter are forwarded)' : ''}.`;
        }
        return `Effective flow preview: Product "<strong>${esc(targetProd.name)}</strong>" does not have local PG storage enabled. Once saved and enabled, it will run in <strong>Mode 2 (External forwarding only, no local wide table)</strong>${isScoped ? ' (devices not matching the scoped filter remain shadow-only)' : ''}.`;
      }
      return 'Effective flow preview: All-products external rule — products with local PG enabled run in <strong>Mode 3 (Dual path)</strong>; others run in <strong>Mode 2 (External forwarding only)</strong>.';
    }

    function stepBadgeHTML(num, label) {
      const cls = wiz.step === num ? 'active' : (wiz.step > num ? 'done' : '');
      const inner = wiz.step > num ? SVG.ok : String(num);
      return `<div class="wiz-step ${cls}"><span class="wiz-step-circle">${inner}</span><span>${label}</span></div>`;
    }

    function renderWizard(root) {
      const prodOpts = '<option value="">All products (*)</option>' +
        state.products.map((p) => `<option value="${esc(p.id)}" ${wiz.productId === p.id ? 'selected' : ''}>${esc(p.name)} (${esc(p.id)})${p.local_pg_enabled ? ' · Local PG on' : ''}</option>`).join('');
      const groupOpts = '<option value="">All groups (*)</option>' +
        state.groups.map((g) => `<option value="${esc(g.id)}" ${wiz.groupId === g.id ? 'selected' : ''}>${esc(g.name)} (${esc(g.id)})</option>`).join('');
      const wizPool = (state.wizDevices.length ? state.wizDevices : state.devices).slice(0, 50);
      const hasDevInList = !wiz.deviceId || wizPool.some((d) => d.id === wiz.deviceId);
      const missingDevOpt = !hasDevInList
        ? `<option value="${esc(wiz.deviceId)}" selected>${esc(wiz.deviceId)} (Previously bound device)</option>`
        : '';
      const devOpts = missingDevOpt + (wizPool.map((d) => `<option value="${esc(d.id)}" ${wiz.deviceId === d.id ? 'selected' : ''}>${esc(d.id)} (${esc(d.name || d.product_id)})</option>`).join('') || (hasDevInList ? '<option value="">No matching devices</option>' : ''));
      const sinkOpts = externalSinks.map((s) => `<option value="${esc(s.id)}" ${wiz.existingSinkId === s.id ? 'selected' : ''}>${esc(s.name)} (${esc(sinkTypeLabel(s.type))})</option>`).join('');

      let bodyHTML = `
        <div class="wizard-steps">
          ${stepBadgeHTML(1, 'Configure Data Filter')}
          <div class="wiz-line ${wiz.step > 1 ? 'done' : ''}"></div>
          ${stepBadgeHTML(2, 'Configure Target')}
          <div class="wiz-line ${wiz.step > 2 ? 'done' : ''}"></div>
          ${stepBadgeHTML(3, isEdit ? 'Save Rule' : 'Activate Rule')}
        </div>
      `;

      if (wiz.step === 1) {
        bodyHTML += `
          <div class="wiz-grid">
            <div>
              <div class="form-group">
                <label>Rule Name</label>
                <input id="wizRuleName" type="text" value="${esc(wiz.ruleName)}" placeholder="e.g. Workshop A Temp/Humidity to Kafka" />
              </div>
              <div class="form-group">
                <label>Match Scope (supports routing by group or single device within the same product)</label>
                <div class="scope-radios">
                  <label class="scope-radio ${wiz.scopeMode === 'combo' ? 'active' : ''}"><input type="radio" name="wizScopeMode" value="combo" ${wiz.scopeMode === 'combo' ? 'checked' : ''}/> By Product x Group</label>
                  <label class="scope-radio ${wiz.scopeMode === 'device' ? 'active' : ''}"><input type="radio" name="wizScopeMode" value="device" ${wiz.scopeMode === 'device' ? 'checked' : ''}/> By Specific Device</label>
                </div>
              </div>
              ${wiz.scopeMode === 'combo' ? `
                <div class="form-group">
                  <label>Product (select "All products" for no restriction)</label>
                  <select id="wizProductFilter">${prodOpts}</select>
                </div>
                <div class="form-group">
                  <label>Device Group (can be combined with product to target a specific customer/workshop)</label>
                  <select id="wizGroupFilter">${groupOpts}</select>
                </div>
              ` : `
                <div class="form-group">
                  <label>Specific Device (forward telemetry from this device only)</label>
                  <input type="text" id="wizDeviceSearchInput" value="${esc(wiz.deviceSearch || '')}" placeholder="Filter by device ID / name / product (max 50)..." style="margin-bottom:6px;" />
                  <select id="wizDeviceFilter">${devOpts}</select>
                </div>
              `}
              <div class="form-group">
                <label>Access Protocol Filter (optional)</label>
                <select id="wizProtocol">${buildProtocolOptionsHTML(wiz.protocol, true)}</select>
              </div>
            </div>
            <div class="sql-preview-panel">
              <div class="panel-label">Rule Data Filter Preview (Read-only)</div>
              <pre id="wizSqlPreview">${esc(computeSQLPreview())}</pre>
              <div id="wizModePreview" class="wiz-mode-hint">${computeModePreviewHTML()}</div>
            </div>
          </div>
          <div class="modal-footer">
            <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
            <button type="button" class="btn btn-primary" id="wizNextBtn">Next: Configure Target →</button>
          </div>
        `;
      } else if (wiz.step === 2) {
        const pillsHTML = (isEdit && linkedSink)
          ? `
            <div class="mode-pills">
              <button type="button" class="mode-pill ${wiz.targetMode === 'edit_current' ? 'active' : ''}" data-mode="edit_current">Edit Current Target</button>
              <button type="button" class="mode-pill ${wiz.targetMode === 'existing' ? 'active' : ''}" data-mode="existing" ${!externalSinks.length ? 'disabled' : ''}>Switch Existing Target (${externalSinks.length})</button>
              <button type="button" class="mode-pill ${wiz.targetMode === 'new' ? 'active' : ''}" data-mode="new">New External Target</button>
            </div>
          `
          : `
            <div class="mode-pills">
              <button type="button" class="mode-pill ${wiz.targetMode === 'new' ? 'active' : ''}" data-mode="new">New External Target</button>
              <button type="button" class="mode-pill ${wiz.targetMode === 'existing' ? 'active' : ''}" data-mode="existing" ${!externalSinks.length ? 'disabled' : ''}>Reuse Existing Target (${externalSinks.length})</button>
            </div>
          `;
        const isEditingSinkForm = wiz.targetMode === 'edit_current';
        const idFieldHTML = isEditingSinkForm
          ? `<div class="form-group"><label>Current Target ID</label><input type="text" readonly value="${esc(wiz.editSinkId)}" /></div>`
          : `<div class="form-group"><label>Target ID (auto-generated)</label><input type="text" readonly disabled value="UUID auto-generated on save" /></div>`;

        bodyHTML += `
          ${pillsHTML}
          ${wiz.targetMode === 'existing' ? `
            <div class="form-group">
              <label>Select Existing External Target</label>
              <select id="wizExistingSink">${sinkOpts}</select>
            </div>
            <div class="actions-row">
              <button type="button" class="btn btn-secondary btn-sm" id="wizTestExistingBtn">Test Connection</button>
              <span id="wizTestResult" class="muted"></span>
            </div>
          ` : `
            <div class="muted" style="margin-bottom:6px;">Below are the <strong>9 external forwarding targets</strong> (to write into the local PG wide table, enable it per product in Products).</div>
            ${renderTargetCardsHTML(wiz.sinkType)}
            <div class="form-row">
              ${idFieldHTML}
              <div class="form-group"><label>Target Name (optional)</label><input id="wizSinkName" type="text" value="${esc(wiz.sinkName)}" placeholder="e.g. Prod External PostgreSQL / Prod Kafka" /></div>
            </div>
            <div id="wizTargetFields">${buildTargetFormHTML(wiz.sinkType, wiz.sinkConfig, (syncRelCtxProduct(), wiz.relCtx))}</div>
            <div class="actions-row" style="margin-top:6px;">
              <button type="button" class="btn btn-secondary btn-sm" id="wizTestRawBtn">Test Connection</button>
              <span id="wizTestResult" class="muted"></span>
            </div>
            <details class="adv-box">
              <summary>Advanced Reliability Settings (preconfigured with best practices)</summary>
              <div class="form-row">
                <div class="form-group"><label>Max Backlog Count (max_backlog_count)</label><input id="wizBacklog" type="number" value="${wiz.maxBacklogCount}" min="1" /></div>
                <div class="form-group"><label>Retry TTL (seconds, default 72h)</label><input id="wizTTL" type="number" value="${wiz.ttlSeconds}" min="1" /></div>
              </div>
              <div class="form-group">
                <label>Backlog Overflow Policy</label>
                <select id="wizOverflow">
                  <option value="dead_letter" ${wiz.overflowPolicy === 'dead_letter' ? 'selected' : ''}>Mark as failed and alert (do not block primary DB writes)</option>
                  <option value="reject" ${wiz.overflowPolicy === 'reject' ? 'selected' : ''}>Reject ingest</option>
                </select>
              </div>
            </details>
          `}
          <div class="modal-footer">
            <button type="button" class="btn btn-secondary" id="wizPrevBtn">← Previous</button>
            <button type="button" class="btn btn-primary" id="wizNext2Btn">Next: ${isEdit ? 'Review & Save' : 'Review & Activate'} →</button>
          </div>
        `;
      } else {
        let targetSummary;
        if (wiz.targetMode === 'existing') {
          targetSummary = `Reuse existing target (${wiz.existingSinkId})`;
        } else if (wiz.targetMode === 'edit_current') {
          targetSummary = `Update current target ${sinkTypeLabel(wiz.sinkType)} · ${wiz.sinkName || wiz.editSinkId}`;
        } else {
          targetSummary = `New ${sinkTypeLabel(wiz.sinkType)} · ${wiz.sinkName || 'auto-named'}`;
        }
        bodyHTML += `
          <div class="card" style="background:var(--bg-subtle);margin-bottom:12px;">
            <div class="kv-list">
              <div class="kv-row"><span>Rule Name</span><strong>${esc(wiz.ruleName)}</strong></div>
              <div class="kv-row"><span>Data Filter SQL</span><code>${esc(computeSQLPreview().replace(/\n/g, ' '))}</code></div>
              <div class="kv-row"><span>Forwarding Target</span><strong>${esc(targetSummary)}</strong></div>
              <div class="kv-row"><span>Reliability</span><span>Max backlog ${fmtNum(wiz.maxBacklogCount)} · TTL ${fmtNum(wiz.ttlSeconds)}s · Overflow ${esc(wiz.overflowPolicy)}</span></div>
            </div>
          </div>
          <label class="toggle-label">
            <input type="checkbox" id="wizStartNow" ${wiz.startImmediately ? 'checked' : ''} />
            <span><strong>${isEdit ? 'Enable this forwarding rule' : 'Activate rule immediately after saving'}</strong> (automatically applies route and wakes Outbox delivery workers)</span>
          </label>
          <div class="modal-footer">
            <button type="button" class="btn btn-secondary" id="wizPrev2Btn">← Previous</button>
            <button type="button" class="btn btn-primary" id="wizFinishBtn">${isEdit ? 'Save Changes' : 'Finish & Activate'}</button>
          </div>
        `;
      }

      root.innerHTML = bodyHTML;
      bindWizardStepEvents(root);
    }

    function bindWizardStepEvents(root) {
      if (wiz.step === 1) {
        root.querySelector('#wizRuleName').addEventListener('input', (e) => { wiz.ruleName = e.target.value; });
        root.querySelectorAll('input[name="wizScopeMode"]').forEach((r) => {
          r.addEventListener('change', (e) => {
            wiz.scopeMode = e.target.value;
            renderWizard(root);
          });
        });
        const refreshStep1Preview = () => {
          const sqlEl = root.querySelector('#wizSqlPreview');
          if (sqlEl) sqlEl.textContent = computeSQLPreview();
          const modeEl = root.querySelector('#wizModePreview');
          if (modeEl) modeEl.innerHTML = computeModePreviewHTML();
        };
        const pf = root.querySelector('#wizProductFilter');
        if (pf) {
          pf.addEventListener('change', (e) => {
            wiz.productId = e.target.value;
            refreshStep1Preview();
          });
        }
        const gf = root.querySelector('#wizGroupFilter');
        if (gf) {
          gf.addEventListener('change', (e) => {
            wiz.groupId = e.target.value;
            refreshStep1Preview();
          });
        }
        const refreshWizDeviceSelect = async (qStr) => {
          const items = await fetchDevicePickerOptions(qStr, 50, wiz.deviceId).catch(() => []);
          state.wizDevices = items;
          const dfEl = root.querySelector('#wizDeviceFilter');
          if (!dfEl) return;
          if (!wiz.deviceId && items[0]) wiz.deviceId = items[0].id;
          const hasCur = !wiz.deviceId || items.some((d) => d.id === wiz.deviceId);
          const missOpt = !hasCur
            ? `<option value="${esc(wiz.deviceId)}" selected>${esc(wiz.deviceId)} (Previously bound device)</option>`
            : '';
          dfEl.innerHTML = missOpt + (items.map((d) => `<option value="${esc(d.id)}" ${wiz.deviceId === d.id ? 'selected' : ''}>${esc(d.id)} (${esc(d.name || d.product_id)})</option>`).join('') || (hasCur ? '<option value="">No matching devices</option>' : ''));
          refreshStep1Preview();
        };
        const df = root.querySelector('#wizDeviceFilter');
        if (df) {
          df.addEventListener('change', (e) => {
            wiz.deviceId = e.target.value;
            refreshStep1Preview();
          });
          if (!state.wizDevices.length) {
            refreshWizDeviceSelect(wiz.deviceSearch || '');
          }
        }
        const dSearch = root.querySelector('#wizDeviceSearchInput');
        if (dSearch) {
          dSearch.addEventListener('input', (e) => {
            wiz.deviceSearch = e.target.value;
            if (state.wizSearchTimer) clearTimeout(state.wizSearchTimer);
            state.wizSearchTimer = setTimeout(() => {
              refreshWizDeviceSelect(wiz.deviceSearch || '');
            }, 250);
          });
        }
        root.querySelector('#wizProtocol').addEventListener('change', (e) => {
          wiz.protocol = e.target.value;
          refreshStep1Preview();
        });
        root.querySelector('#wizNextBtn').addEventListener('click', () => {
          wiz.ruleName = root.querySelector('#wizRuleName').value.trim() || wiz.ruleName;
          wiz.step = 2;
          renderWizard(root);
        });
      } else if (wiz.step === 2) {
        root.querySelectorAll('.mode-pill').forEach((p) => {
          p.addEventListener('click', () => {
            if (p.disabled) return;
            const nextMode = p.dataset.mode;
            if (nextMode === wiz.targetMode) return;
            saveDraftFromWiz(root, wiz.targetMode);
            if (wiz.targetMode === 'existing') {
              wiz.existingSinkId = root.querySelector('#wizExistingSink')?.value || wiz.existingSinkId;
            }
            wiz.targetMode = nextMode;
            if (nextMode === 'edit_current' || nextMode === 'new') {
              loadDraftIntoWiz(nextMode);
            }
            renderWizard(root);
          });
        });
        if (wiz.targetMode === 'existing') {
          root.querySelector('#wizExistingSink').addEventListener('change', (e) => { wiz.existingSinkId = e.target.value; });
          root.querySelector('#wizTestExistingBtn').addEventListener('click', async () => {
            const resEl = root.querySelector('#wizTestResult');
            resEl.textContent = 'Testing...';
            try {
              await api('/api/v1/admin/sinks/' + encodeURIComponent(wiz.existingSinkId) + '/test', { method: 'POST' });
              resEl.innerHTML = `<span class="text-ok">${SVG.ok} Connected successfully</span>`;
            } catch (err) {
              resEl.innerHTML = `<span class="text-err">${SVG.err} ${esc(err.message)}</span>`;
            }
          });
        } else {
          root.querySelectorAll('.target-card').forEach((c) => {
            c.addEventListener('click', () => {
              if (c.dataset.stype === wiz.sinkType) return;
              wiz.sinkType = c.dataset.stype;
              wiz.sinkConfig = {};
              wiz.relCtx.inspectedTables = [];
              wiz.relCtx.inspectedCols = [];
              wiz.relCtx.fieldMappings = [];
              renderWizard(root);
            });
          });
          syncRelCtxProduct();
          wiz.relCtx.sinkId = wiz.targetMode === 'edit_current' ? (wiz.editSinkId || '') : '';
          bindTargetFormInteractions(root.querySelector('#wizTargetFields'), wiz.sinkType, wiz.relCtx);
          root.querySelector('#wizTestRawBtn').addEventListener('click', async () => {
            const baseCfg = (wiz.targetMode === 'edit_current' && wiz.linkedSink && wiz.linkedSink.type === wiz.sinkType)
              ? (wiz.sinkConfig && Object.keys(wiz.sinkConfig).length ? wiz.sinkConfig : wiz.linkedSink.config)
              : null;
            wiz.sinkConfig = extractTargetConfig(root, wiz.sinkType, wiz.relCtx, baseCfg);
            const resEl = root.querySelector('#wizTestResult');
            resEl.textContent = 'Testing...';
            try {
              await api('/api/v1/admin/sinks/test-raw', {
                method: 'POST',
                body: {
                  type: wiz.sinkType,
                  sink_id: wiz.targetMode === 'edit_current' ? (wiz.editSinkId || '') : '',
                  config: wiz.sinkConfig
                }
              });
              resEl.innerHTML = `<span class="text-ok">${SVG.ok} Connected successfully</span>`;
            } catch (err) {
              resEl.innerHTML = `<span class="text-err">${SVG.err} ${esc(err.message)}</span>`;
            }
          });
        }
        root.querySelector('#wizPrevBtn').addEventListener('click', () => {
          saveDraftFromWiz(root, wiz.targetMode);
          wiz.step = 1;
          renderWizard(root);
        });
        root.querySelector('#wizNext2Btn').addEventListener('click', () => {
          if (wiz.targetMode === 'new' || wiz.targetMode === 'edit_current') {
            saveDraftFromWiz(root, wiz.targetMode);
          } else {
            wiz.existingSinkId = root.querySelector('#wizExistingSink')?.value || wiz.existingSinkId;
          }
          wiz.step = 3;
          renderWizard(root);
        });
      } else {
        root.querySelector('#wizStartNow').addEventListener('change', (e) => { wiz.startImmediately = e.target.checked; });
        root.querySelector('#wizPrev2Btn').addEventListener('click', () => { wiz.step = 2; renderWizard(root); });
        root.querySelector('#wizFinishBtn').addEventListener('click', async () => {
          if (wiz.targetMode !== 'existing' && isLocalPGWideSinkType(wiz.sinkType) && wiz.startImmediately) {
            toast('Legacy "Built-in Local PG Wide Table" channel cannot be created or re-enabled. Choose one of the 9 external targets, or enable local PG storage on the Products page.', 'warn', 6000);
            return;
          }
          const payload = {
            name: wiz.ruleName,
            product_id: wiz.scopeMode === 'combo' ? wiz.productId : '',
            group_id: wiz.scopeMode === 'combo' ? wiz.groupId : '',
            device_id: wiz.scopeMode === 'device' ? wiz.deviceId : '',
            protocol: wiz.protocol,
            enabled: wiz.startImmediately
          };
          if (wiz.targetMode === 'existing') {
            payload.existing_sink_id = wiz.existingSinkId;
          } else if (wiz.targetMode === 'edit_current') {
            const sinkEnabled = isLocalPGWideSinkType(wiz.sinkType)
              ? false
              : ((linkedSink && !isLocalPGWideSinkType(linkedSink.type))
                ? (linkedSink.enabled !== false || !!wiz.startImmediately)
                : true);
            payload.update_sink = {
              id: wiz.editSinkId,
              name: wiz.sinkName || (wiz.ruleName + '-target'),
              type: wiz.sinkType,
              enabled: sinkEnabled,
              config: wiz.sinkConfig,
              max_backlog_count: wiz.maxBacklogCount,
              ttl_seconds: wiz.ttlSeconds,
              overflow_policy: wiz.overflowPolicy
            };
          } else {
            payload.new_sink = {
              name: wiz.sinkName || (wiz.ruleName + '-target'),
              type: wiz.sinkType,
              enabled: true,
              config: wiz.sinkConfig,
              max_backlog_count: wiz.maxBacklogCount,
              ttl_seconds: wiz.ttlSeconds,
              overflow_policy: wiz.overflowPolicy
            };
          }
          try {
            if (isEdit) {
              await api('/api/v1/admin/forwarding-rules/' + encodeURIComponent(wiz.editRouteId), { method: 'PUT', body: payload });
              toast('Forwarding rule updated', 'ok');
            } else {
              await api('/api/v1/admin/forwarding-rules', { method: 'POST', body: payload });
              toast('Forwarding rule and target configured', 'ok');
            }
            closeModal();
            await Promise.all([H.loadOverview(), H.loadProducts(), loadSinks(), loadRoutes()]);
          } catch (err) { toast(err.message, 'err'); }
        });
      }
    }

    const modalTitle = isEdit ? ('Edit Forwarding Rule · ' + editRoute.name) : 'Create Forwarding Rule (3-Step Wizard)';
    openModal(modalTitle, '<div id="wizHost"></div>', (root) => {
      renderWizard(root.querySelector('#wizHost'));
    }, true);
  }


  // Guardrail 3 helper: detect products without local PG that would lose all persistence after disabling/deleting external rules or targets
  function findProductsLosingAllPersistence(removingRouteIds, removingSinkIds) {
    const rmRoutes = new Set(removingRouteIds || []);
    const rmSinks = new Set(removingSinkIds || []);
    const sinkMap = {};
    state.sinks.forEach((s) => { sinkMap[s.id] = s; });

    const isActiveExternalRoute = (r) => {
      if (!r || !r.enabled) return false;
      const sk = sinkMap[r.sink_id];
      if (!sk || !sk.enabled || isLocalPGWideSinkType(sk.type)) return false;
      return true;
    };
    const routeCoversProduct = (r, pid) => {
      return !r.product_id || r.product_id === '*' || r.product_id === pid;
    };
    const isFullScopeRoute = (r) => {
      const g = !r.group_id || r.group_id === '*';
      const d = !r.device_id || r.device_id === '*';
      const p = !r.protocol || r.protocol === '*';
      return g && d && p;
    };

    const affected = [];
    state.products.forEach((p) => {
      if (p.local_pg_enabled) return;
      const before = state.routes.filter((r) => isActiveExternalRoute(r) && routeCoversProduct(r, p.id));
      if (!before.length) return;
      const after = before.filter((r) => !rmRoutes.has(r.id) && !rmSinks.has(r.sink_id));
      if (!after.length) {
        affected.push(`${p.name} (${p.id})`);
        return;
      }
      const hadFull = before.some(isFullScopeRoute);
      const stillFull = after.some(isFullScopeRoute);
      if (hadFull && !stillFull) {
        affected.push(`${p.name} (${p.id} · only scoped rules left)`);
      }
    });
    return affected;
  }


  function initForwarding() {
    // Tab 4 (Forwarding)
    document.getElementById('forwardingGoProductsBtn').addEventListener('click', () => window.switchTab('products'));
    document.getElementById('legacyLocalPgGoProductsBtn').addEventListener('click', () => window.switchTab('products'));
    document.getElementById('cleanupLegacyLocalPgSinksBtn')?.addEventListener('click', async () => {
      try {
        await Promise.all([loadRoutes(), loadSinks()]);
        const legacyIds = state.sinks.filter((s) => isLocalPGWideSinkType(s.type)).map((s) => s.id);
        const cleaned = await cleanupLegacyLocalSinks(legacyIds);
        if (cleaned > 0) {
          toast(`Cleaned up ${fmtNum(cleaned)} unreferenced legacy forwarding target(s)`, 'ok');
        } else {
          toast('No unreferenced legacy targets to clean up (delete any rules still referencing them first)', 'warn', 5000);
        }
        await Promise.all([H.loadOverview(), loadSinks(), loadRoutes(), loadOutbox()]);
      } catch (err) {
        toast('Failed to clean up legacy targets: ' + err.message, 'err');
      }
    });
    document.getElementById('dismissLegacyLocalPgInfoBtn').addEventListener('click', () => {
      state.dismissedLegacyInfo = true;
      document.getElementById('legacyLocalPgInfoBanner')?.classList.add('hidden');
    });
    document.querySelectorAll('[data-subtab]').forEach((btn) => {
      btn.addEventListener('click', () => H.switchSubtab(btn.dataset.subtab));
    });
    document.getElementById('newForwardingRuleBtn').addEventListener('click', () => openForwardingWizardModal());
    document.getElementById('ruleSelectAll').addEventListener('change', (e) => {
      const checked = e.target.checked;
      e.target.indeterminate = false;
      document.querySelectorAll('#forwardingRulesBody .rule-check').forEach((cb) => {
        cb.checked = checked;
        if (checked) state.selectedRoutes.add(cb.dataset.id);
        else state.selectedRoutes.delete(cb.dataset.id);
      });
      updateBatchRuleButton();
    });
    document.getElementById('batchDeleteRulesBtn').addEventListener('click', () => {
      const ids = Array.from(state.selectedRoutes);
      if (!ids.length) return;
      const items = ids.map((id) => {
        const r = state.routes.find((x) => x.id === id);
        return r && r.name ? `${r.name} (${id})` : id;
      });
      const affected = findProductsLosingAllPersistence(ids, []);
      const extraWarn = affected.length
        ? `\n\nHigh-risk warning: After deletion, the following products without local PG storage will lose all persistence channels and only retain device shadows and the last 20 traces: ${affected.join(', ')}.`
        : '';
      openConfirmModal({
        title: 'Batch Delete Forwarding Rules',
        message: `Delete the following ${ids.length} forwarding rule(s)?`,
        items,
        warning: 'Matching device data will stop forwarding to their targets. If a bound target is no longer referenced by other rules: targets with no pending or failed records will be cleaned up automatically, targets with pending backlog will move to "Draining" to continue delivery, and targets with only failed records will move to "Archived" for troubleshooting.' + extraWarn,
        confirmText: `Confirm Delete (${ids.length})`,
        danger: true,
        onConfirm: async () => {
          const res = await api('/api/v1/admin/routes/batch-delete', {
            method: 'POST',
            body: { ids }
          });
          applyBatchDeleteResult(res, ids, state.selectedRoutes, 'forwarding rule(s)');
          const orphanInfo = formatOrphanSinkFeedback(res);
          if (orphanInfo.text) {
            toast(orphanInfo.text, orphanInfo.hasNotice ? 'info' : 'ok', orphanInfo.hasNotice ? 5500 : 3500);
          }
          await Promise.all([H.loadOverview(), H.loadProducts(), loadSinks(), loadRoutes(), loadOutbox()]);
        }
      });
    });
    document.getElementById('outboxStatusFilter').addEventListener('change', () => loadOutbox().catch((err) => toast(err.message, 'err')));

    document.getElementById('cleanupOutboxBtn').addEventListener('click', async () => {
      try {
        const res = await api('/api/v1/admin/outbox/cleanup', { method: 'POST', body: {} });
        toast('Cleaned up ' + fmtNum(res.deleted) + ' expired delivered record(s)', 'ok');
        await Promise.all([H.loadOverview(), loadOutbox()]);
      } catch (err) { toast(err.message, 'err'); }
    });

    document.getElementById('forwardingRulesBody').addEventListener('change', async (e) => {
      const toggle = e.target.closest('.rule-toggle-cb');
      if (!toggle) return;
      const routeId = toggle.dataset.id;
      const wantEnabled = toggle.checked;
      const execToggle = async () => {
        await api('/api/v1/admin/routes/' + encodeURIComponent(routeId) + '/toggle', {
          method: 'POST',
          body: { enabled: wantEnabled }
        });
        toast(wantEnabled ? 'Forwarding rule enabled' : 'Forwarding rule disabled', 'ok');
        await Promise.all([H.loadOverview(), H.loadProducts(), loadRoutes()]);
      };

      if (!wantEnabled) {
        const affected = findProductsLosingAllPersistence([routeId], []);
        if (affected.length) {
          toggle.checked = true;
          const route = state.routes.find((r) => r.id === routeId);
          openConfirmModal({
            title: 'Disable Last Forwarding Rule?',
            message: `Disabling rule "${route ? (route.name || route.id) : routeId}" will leave the following products without local PG storage with no persistence channels:`,
            items: affected,
            warning: 'After disabling, new telemetry for these products will only retain device shadows and the last 20 traces (debug mode) and trigger an unpersisted alert on the Overview page. To keep historical data, enable local PG storage on the Products page or activate another external rule first.',
            confirmText: 'Confirm Disable',
            cancelText: 'Cancel (Keep Enabled)',
            danger: true,
            onConfirm: execToggle
          });
          return;
        }
      }
      try {
        await execToggle();
      } catch (err) {
        toggle.checked = !wantEnabled;
        toast(err.message, 'err');
      }
    });

    document.getElementById('forwardingRulesBody').addEventListener('click', async (e) => {
      const cb = e.target.closest('.rule-check');
      if (cb) {
        if (cb.checked) state.selectedRoutes.add(cb.dataset.id);
        else state.selectedRoutes.delete(cb.dataset.id);
        syncRuleSelectAllCheckbox();
        updateBatchRuleButton();
        return;
      }
      const editBtn = e.target.closest('.rule-edit-btn');
      if (editBtn) {
        openForwardingWizardModal({ editRouteId: editBtn.dataset.id });
        return;
      }
      const testBtn = e.target.closest('.sink-test-btn');
      if (testBtn) {
        try {
          await api('/api/v1/admin/sinks/' + encodeURIComponent(testBtn.dataset.id) + '/test', { method: 'POST' });
          toast('Target connectivity ping succeeded', 'ok');
        } catch (err) { toast('Connectivity test failed: ' + err.message, 'err'); }
        return;
      }
      const delBtn = e.target.closest('.route-del-btn');
      if (delBtn) {
        const id = delBtn.dataset.id;
        const route = state.routes.find((r) => r.id === id);
        const affected = findProductsLosingAllPersistence([id], []);
        const extraWarn = affected.length
          ? `\n\nHigh-risk warning: After deletion, the following products without local PG storage will lose all persistence channels and only retain device shadows and the last 20 traces: ${affected.join(', ')}.`
          : '';
        openConfirmModal({
          title: 'Delete Forwarding Rule',
          message: `Delete forwarding rule "${route ? (route.name || route.id) : id}" (${id})?`,
          items: [route && route.name ? `${route.name} (${id})` : id],
          warning: 'Matching device data will stop forwarding. If the bound target is no longer referenced by other rules: targets with no pending or failed records will be cleaned up automatically, targets with pending backlog will move to "Draining" to continue delivery, and targets with only failed records will move to "Archived" for troubleshooting.' + extraWarn,
          confirmText: 'Confirm Delete',
          danger: true,
          onConfirm: async () => {
            const res = await api('/api/v1/admin/routes/' + encodeURIComponent(id), { method: 'DELETE' });
            state.selectedRoutes.delete(id);
            const orphanInfo = formatOrphanSinkFeedback(res);
            const msg = orphanInfo.text ? ('Forwarding rule deleted; ' + orphanInfo.text) : 'Forwarding rule deleted';
            toast(msg, orphanInfo.hasNotice ? 'info' : 'ok', orphanInfo.hasNotice ? 5500 : 3500);
            await Promise.all([H.loadOverview(), H.loadProducts(), loadSinks(), loadRoutes(), loadOutbox()]);
          }
        });
      }
    });

    document.getElementById('replayAllDeadBtn').addEventListener('click', async () => {
      try {
        const res = await api('/api/v1/admin/outbox/replay', { method: 'POST', body: {} });
        toast('Requeued ' + fmtNum(res.replayed) + ' failed record(s)', 'ok');
        await Promise.all([H.loadOverview(), loadOutbox()]);
      } catch (err) { toast(err.message, 'err'); }
    });

    document.getElementById('outboxTableBody').addEventListener('click', async (e) => {
      const repBtn = e.target.closest('.replay-one-btn');
      if (!repBtn) return;
      try {
        const res = await api('/api/v1/admin/outbox/replay', { method: 'POST', body: { ids: [Number(repBtn.dataset.id)] } });
        toast('Retried ' + fmtNum(res.replayed) + ' record(s)', 'ok');
        await Promise.all([H.loadOverview(), loadOutbox()]);
      } catch (err) { toast(err.message, 'err'); }
    });

  }

  Object.assign(H, {
    TARGET_CARDS,
    SYSTEM_MAPPING_TOKENS,
    loadSinks,
    formatOrphanSinkFeedback,
    cleanupLegacyLocalSinks,
    loadRoutes,
    loadOutbox,
    syncRuleSelectAllCheckbox,
    updateBatchRuleButton,
    renderForwardingRules,
    renderOutbox,
    getThingModelPropsForScope,
    autoMatchFieldSource,
    buildSourceSelectHTML,
    renderMappingTableHTML,
    buildRelationalInspectorHTML,
    renderTargetCardsHTML,
    buildTargetFormHTML,
    collectFieldMappingsFromDOM,
    bindTargetFormInteractions,
    extractTargetConfig,
    openForwardingWizardModal,
    findProductsLosingAllPersistence,
    initForwarding
  });
})();
