/* IoT-Hub Ops Console — Core Module (state, API/auth, UI primitives, shared metadata) */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});

  const PAGE_SIZE = 15;

  const THEME = {
    mode: 'light',
    name: 'cloud-console-light'
  };

  function getTheme() {
    return THEME.mode;
  }

  function applyTheme(mode) {
    THEME.mode = mode === 'light' ? 'light' : 'light';
    if (document.documentElement) {
      document.documentElement.dataset.theme = THEME.mode;
    }
    return THEME.mode;
  }

  const state = {
    activeTab: 'overview',
    activeSubtab: 'rules',
    activeDevtab: 'list',
    activeOpstab: 'sim',
    activeGroupFilter: '__all__',
    devicePage: 1,
    deviceTotal: 0,
    deviceServerPaged: true,
    deviceLoadSeq: 0,
    tabLoadSeq: 0,
    overviewSeq: 0,
    outboxSeq: 0,
    tracesSeq: 0,
    overviewInFlight: false,
    outboxInFlight: false,
    tracesInFlight: false,
    preselectSimDevice: '',
    selectedProducts: new Set(),
    selectedDevices: new Set(),
    selectedRoutes: new Set(),
    overview: null,
    products: [],
    groups: [],
    groupSummary: { ungrouped_count: 0, total_count: 0 },
    devices: [],
    simDevices: [],
    wizDevices: [],
    claimTokens: [],
    sinks: [],
    routes: [],
    outbox: [],
    traces: [],
    auditLogs: [],
    dismissedLegacyInfo: false,
    pendingTelemetryJump: null,
    autoTimer: null,
    deviceSearchTimer: null,
    simSearchTimer: null,
    wizSearchTimer: null,
    visibilityBound: false
  };

  const SVG = {
    info: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" style="flex-shrink:0;"><circle cx="12" cy="12" r="10"/><line x1="12" y1="16" x2="12" y2="12"/><line x1="12" y1="8" x2="12.01" y2="8"/></svg>',
    ok: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" style="vertical-align:-2px;"><polyline points="20 6 9 17 4 12"/></svg>',
    err: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" style="vertical-align:-2px;"><line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/></svg>',
    folder: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" style="flex-shrink:0;"><path d="M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h5l2 3h9a2 2 0 0 1 2 2z"/></svg>',
    checkCircle: '<svg width="15" height="15" viewBox="0 0 24 24" fill="currentColor"><path d="M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm-2 15l-5-5 1.41-1.41L10 14.17l7.59-7.59L19 8l-9 9z"/></svg>',
    warn: '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" style="flex-shrink:0;margin-top:1px;"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>'
  };

  const TAB_META = {
    overview: { title: 'Overview & Link Monitoring', sub: 'Gateway ingestion -> Local PG direct storage + External Forwarding (Outbox) end-to-end status and security posture' },
    products: { title: 'Products', sub: 'Define device ingestion protocols, product-level local PG storage toggle, and thing model (property dictionary); combine with Forwarding for three routing modes' },
    devices: { title: 'Devices', sub: 'Device groups, per-device credentials, anti-spoofing ACL, live device shadow, last 20 message traces, and mass-production provisioning' },
    forwarding: { title: 'Forwarding & Outbox', sub: 'Three-step wizard to configure rules and 9 external forwarding targets, backed by transactional Outbox for reliable delivery and offline catch-up' },
    ops: { title: 'Operations', sub: 'Virtual device simulator, live message trace, local wide-table queries & read-only integration, and security audit logs' }
  };

  const PROTOCOL_GROUPS = [
    {
      label: 'Standard Ingestion Protocols',
      items: [
        { value: 'mqtt_std', label: 'MQTT (Standard · :1883/:8883)' },
        { value: 'http', label: 'HTTP / HTTPS JSON (:8090/:8443)' },
        { value: 'tcp_client', label: 'TCP Client / DevelopLink-NEW-TCP (:9001)' },
        { value: 'udp_client', label: 'UDP Client (:9002)' }
      ]
    },
    {
      label: 'Cloud & Ecosystem Compatible Protocols',
      items: [
        { value: 'huaweicloud', label: 'HuaWeiYun (Huawei Cloud IoTDA)' },
        { value: 'aliyun', label: 'Aliyun (Alibaba Cloud Thing Model)' },
        { value: 'onenet', label: 'OneNET (China Mobile)' },
        { value: 'txiot', label: 'TxIOT (Tencent Cloud IoT)' },
        { value: 'thingsboard', label: 'ThingsBoard' },
        { value: 'ctwing', label: 'CTWing (China Telecom)' },
        { value: 'jetlinks', label: 'JetLinks' },
        { value: 'smartiot', label: 'SmartIOT' },
        { value: 'unilink', label: 'UniLINK' },
        { value: 'developlink', label: 'DevelopLink / DevelopLink-IOT-NEW' }
      ]
    },
    {
      label: 'Industry & Industrial Protocols',
      items: [
        { value: 'jt808', label: 'JT808 (Commercial Vehicle Binary · :6207)' },
        { value: 'ntrip', label: 'Ntrip (RTK Differential Positioning · :2101)' },
        { value: 'opcua', label: 'OPCUA (via edge gateway to MQTT)' }
      ]
    }
  ];

  const RESERVED_SYS_KEYS = new Set(['id', 'device_id', 'device_ts', 'recv_ts', 'protocol', 'dedup_key', 'extra']);
  const PROP_IDENT_RE = /^[a-zA-Z][a-zA-Z0-9_]{0,63}$/;
  const PG_IDENT_RE = /^[a-z][a-z0-9_]{0,62}$/;

  // ==================== HTTP / Auth / CSRF ====================
  async function api(path, options) {
    const rawOpts = options || {};
    const headers = Object.assign(
      {
        'Content-Type': 'application/json',
        'X-Requested-With': 'XMLHttpRequest'
      },
      rawOpts.headers || {}
    );
    const opts = Object.assign(
      { credentials: 'same-origin' },
      rawOpts,
      { headers }
    );
    if (opts.body && typeof opts.body !== 'string') {
      opts.body = JSON.stringify(opts.body);
    }
    const resp = await fetch(path, opts);
    if (resp.status === 401) {
      showLogin();
      throw new Error('Session expired or unauthorized');
    }
    const text = await resp.text();
    let data = {};
    try { data = text ? JSON.parse(text) : {}; } catch (_) { data = { raw: text }; }
    if (!resp.ok) {
      const err = new Error(data.error || data.message || ('Request failed (' + resp.status + ')'));
      err.status = resp.status;
      err.code = data.code || '';
      err.data = data;
      throw err;
    }
    return data;
  }

  function clearSensitiveState() {
    state.overview = null;
    state.products = [];
    state.groups = [];
    state.groupSummary = { ungrouped_count: 0, total_count: 0 };
    state.devices = [];
    state.simDevices = [];
    state.wizDevices = [];
    state.claimTokens = [];
    state.sinks = [];
    state.routes = [];
    state.outbox = [];
    state.traces = [];
    state.auditLogs = [];
    state.pendingTelemetryJump = null;
    state.preselectSimDevice = '';
    state.selectedProducts.clear();
    state.selectedDevices.clear();
    state.selectedRoutes.clear();
  }

  function showLogin() {
    if (state.autoTimer) { clearInterval(state.autoTimer); state.autoTimer = null; }
    closeModal();
    clearSensitiveState();
    const pwdEl = document.getElementById('loginPassword');
    if (pwdEl) pwdEl.value = '';
    const errEl = document.getElementById('loginError');
    if (errEl) {
      errEl.textContent = '';
      errEl.classList.add('hidden');
    }
    document.getElementById('appView').classList.add('hidden');
    document.getElementById('loginView').classList.remove('hidden');
  }

  function showApp() {
    document.getElementById('loginView').classList.add('hidden');
    document.getElementById('appView').classList.remove('hidden');
    if (typeof H.startAutoRefresh === 'function') {
      H.startAutoRefresh();
    }
  }

  // ==================== Formatting & Common UI Helpers ====================
  function esc(v) {
    if (v === null || v === undefined) return '';
    return String(v)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function fmtTime(v) {
    if (!v) return '-';
    const d = new Date(v);
    if (isNaN(d.getTime())) return esc(String(v));
    const pad = (n) => String(n).padStart(2, '0');
    return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()) + ' ' +
      pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  }

  function fmtNum(v) {
    const n = Number(v || 0);
    return isNaN(n) ? '0' : n.toLocaleString('en-US');
  }

  function toast(msg, type, durationMs) {
    const el = document.createElement('div');
    el.className = 'toast ' + (type || 'info');
    el.textContent = msg;
    document.getElementById('toastContainer').appendChild(el);
    setTimeout(() => { el.remove(); }, Number(durationMs) > 0 ? Number(durationMs) : 3500);
  }

  function showSyncWarnings(warnings) {
    if (!Array.isArray(warnings) || !warnings.length) return;
    toast('Local wide-table column sync notice: ' + warnings.join('; '), 'warn', 7000);
  }

  function formatApiError(err, fallbackPrefix) {
    const msg = (err && err.message) ? String(err.message) : 'Operation failed';
    const isLockTimeout = Boolean(
      err && (
        err.code === 'ddl_lock_timeout' ||
        (err.status === 503 && /lock_timeout|55P03/i.test(msg))
      )
    );
    if (isLockTimeout) {
      return /lock|busy/i.test(msg)
        ? msg
        : ('Database table lock busy (lock_timeout=2s), please retry later: ' + msg);
    }
    return fallbackPrefix ? (fallbackPrefix + ': ' + msg) : msg;
  }

  function copyText(text) {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(
        () => toast('Copied to clipboard', 'ok'),
        () => fallbackCopy(text)
      );
    } else {
      fallbackCopy(text);
    }
  }

  function fallbackCopy(text) {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand('copy');
      toast('Copied to clipboard', 'ok');
    } catch (_) {
      toast('Copy failed, please select and copy manually', 'warn');
    }
    ta.remove();
  }

  function codeBlockHTML(text, idAttr) {
    const idStr = idAttr ? ` id="${esc(idAttr)}"` : '';
    return `<div class="code-wrap"><button type="button" class="copy-btn">Copy</button><pre class="code-block"${idStr}>${esc(text)}</pre></div>`;
  }

  function strToUpperHex(str) {
    const bytes = new TextEncoder().encode(String(str || ''));
    let hex = '';
    for (let i = 0; i < bytes.length; i++) {
      hex += bytes[i].toString(16).padStart(2, '0').toUpperCase();
    }
    return hex;
  }

  function inlineCopyValHTML(val, displayAsCode) {
    const v = val === null || val === undefined ? '' : String(val);
    const content = displayAsCode === false ? `<span>${esc(v)}</span>` : `<code>${esc(v)}</code>`;
    return `${content}<button type="button" class="inline-copy-btn" data-copy-val="${esc(v)}">Copy</button>`;
  }

  // ==================== Common Modal & Confirmation Dialog ====================
  function openModal(title, html, onMount, wide) {
    document.getElementById('modalTitle').textContent = title;
    const dlg = document.getElementById('modalDialog');
    dlg.classList.toggle('wide', !!wide);
    const body = document.getElementById('modalBody');
    body.innerHTML = html;
    document.getElementById('modalBackdrop').classList.remove('hidden');
    if (onMount) onMount(body);
  }

  function closeModal() {
    document.getElementById('modalBackdrop').classList.add('hidden');
    document.getElementById('modalDialog').classList.remove('wide');
    document.getElementById('modalBody').innerHTML = '';
  }

  function openConfirmModal(opts) {
    opts = opts || {};
    const title = opts.title || 'Confirm Action';
    const message = opts.message || '';
    const items = Array.isArray(opts.items) ? opts.items : [];
    const warning = opts.warning || '';
    const confirmText = opts.confirmText || 'Confirm';
    const cancelText = opts.cancelText || 'Cancel';
    const danger = !!opts.danger;
    const onConfirm = opts.onConfirm;

    const itemsHTML = items.length
      ? `<div class="confirm-items-list">${items.map((it) => `<span class="confirm-item-chip" title="${esc(it)}">${esc(it)}</span>`).join('')}</div>`
      : '';
    const warnHTML = warning
      ? `<div class="confirm-warn-box">${SVG.warn}<span>${esc(warning)}</span></div>`
      : '';

    openModal(title, `
      <div>
        ${message ? `<p style="margin:0 0 8px;">${esc(message)}</p>` : ''}
        ${itemsHTML}
        ${warnHTML}
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" id="confirmCancelBtn">${esc(cancelText)}</button>
          <button type="button" class="btn ${danger ? 'btn-danger' : 'btn-primary'}" id="confirmOkBtn">${esc(confirmText)}</button>
        </div>
      </div>
    `, (root) => {
      const cancelBtn = root.querySelector('#confirmCancelBtn');
      const okBtn = root.querySelector('#confirmOkBtn');
      cancelBtn.addEventListener('click', closeModal);
      okBtn.addEventListener('click', async () => {
        if (okBtn.disabled) return;
        okBtn.disabled = true;
        cancelBtn.disabled = true;
        try {
          if (onConfirm) await onConfirm();
          closeModal();
        } catch (err) {
          toast(err.message || 'Operation failed', 'err');
          okBtn.disabled = false;
          cancelBtn.disabled = false;
        }
      });
    });
  }

  function applyBatchDeleteResult(res, requestedIds, selectedSet, noun) {
    res = res || {};
    const failed = Array.isArray(res.failed) ? res.failed : [];
    const failedIds = new Set(failed.map((f) => (typeof f === 'string' ? f : (f.id || f.device_id || ''))).filter(Boolean));
    let deletedIds = [];
    if (Array.isArray(res.deleted)) {
      deletedIds = res.deleted;
    } else if (Array.isArray(res.deleted_ids)) {
      deletedIds = res.deleted_ids;
    } else {
      deletedIds = requestedIds.filter((id) => !failedIds.has(id));
    }
    deletedIds.forEach((id) => selectedSet.delete(id));
    const deletedCount = typeof res.deleted === 'number' ? res.deleted : deletedIds.length;

    if (failed.length > 0) {
      const reasons = failed.map((f) => {
        if (typeof f === 'string') return f;
        const fid = f.id || f.device_id || '';
        const msg = f.error || f.reason || 'Delete failed';
        return fid ? `${fid}: ${msg}` : msg;
      }).join('; ');
      toast(`Deleted ${deletedCount} ${noun}, ${failed.length} failed: ${reasons}`, deletedCount > 0 ? 'warn' : 'err');
    } else {
      toast(`Successfully deleted ${deletedCount} ${noun}`, 'ok');
    }
  }

  // ==================== Shared Protocol / Sink / Asset Helpers ====================
  function findCachedDevice(deviceId) {
    if (!deviceId) return null;
    return state.devices.find((d) => d.id === deviceId) ||
      state.simDevices.find((d) => d.id === deviceId) ||
      state.wizDevices.find((d) => d.id === deviceId) ||
      null;
  }

  function getProductById(pid) {
    if (!pid) return null;
    return state.products.find((p) => p.id === pid) || null;
  }

  function getProductDeviceCount(p) {
    if (p && p.device_count !== undefined && p.device_count !== null) {
      return Number(p.device_count) || 0;
    }
    const pid = p ? p.id : '';
    return state.devices.filter((d) => d.product_id === pid).length;
  }

  function protocolDisplayName(code) {
    for (const grp of PROTOCOL_GROUPS) {
      for (const it of grp.items) {
        if (it.value === code) return it.label.split(' (')[0];
      }
    }
    return code || 'mqtt_std';
  }

  function effectiveDeviceProtocol(dev) {
    if (!dev) return 'mqtt_std';
    const prod = getProductById(dev.product_id);
    return (prod && prod.default_codec) || dev.protocol || 'mqtt_std';
  }

  function buildProtocolOptionsHTML(selected, includeAllOption) {
    let html = includeAllOption ? '<option value="">All Protocols (*)</option>' : '';
    for (const grp of PROTOCOL_GROUPS) {
      html += `<optgroup label="${esc(grp.label)}">`;
      for (const it of grp.items) {
        const sel = selected === it.value ? ' selected' : '';
        html += `<option value="${esc(it.value)}"${sel}>${esc(it.label)}</option>`;
      }
      html += '</optgroup>';
    }
    return html;
  }

  async function fetchDevicePickerOptions(query, limit, ensureId) {
    const cap = Math.max(1, Math.min(Number(limit) || 50, 50));
    const qs = new URLSearchParams({ page: '1', page_size: String(cap) });
    const q = String(query || '').trim();
    if (q) qs.set('q', q);
    const res = await api('/api/v1/admin/devices?' + qs.toString());
    const items = Array.isArray(res && res.items) ? res.items.slice(0, cap) : [];
    const targetId = String(ensureId || '').trim();
    if (targetId && !items.some((d) => d.id === targetId)) {
      const existing = findCachedDevice(targetId);
      if (existing) {
        items.unshift(existing);
      } else {
        try {
          const exactQs = new URLSearchParams({ page: '1', page_size: '20', q: targetId });
          const exactRes = await api('/api/v1/admin/devices?' + exactQs.toString());
          const match = (exactRes && Array.isArray(exactRes.items))
            ? exactRes.items.find((d) => d.id === targetId)
            : null;
          if (match) items.unshift(match);
        } catch (_) {}
      }
    }
    return items.slice(0, cap);
  }

  function isLocalPGWideSinkType(t) {
    const n = String(t || '').trim().toLowerCase();
    return n === 'pg_local_wide' || n === 'pg_local' || n === 'local_pg';
  }

  function sinkTypeLabel(t) {
    const map = {
      pg_local_wide: 'Local Built-in PG Wide Table',
      pg_local: 'Local Built-in PG Wide Table',
      local_pg: 'Local Built-in PG Wide Table',
      pg_external: 'External PostgreSQL',
      postgres_external: 'External PostgreSQL',
      postgresql: 'External PostgreSQL',
      webhook: 'HTTP / HTTPS Webhook',
      mysql_compat: 'MySQL Database (Legacy)',
      mqtt_external: 'External MQTT',
      influx_optional: 'InfluxDB 2.7',
      kafka: 'Kafka Message Queue',
      s3_object: 'S3 Object Storage (OBS/OSS/MinIO)',
      s3: 'S3 Object Storage (OBS/OSS/MinIO)',
      obs: 'Huawei Cloud OBS',
      oss: 'Alibaba Cloud OSS',
      minio: 'Private MinIO',
      amqp: 'AMQP / RabbitMQ Queue',
      rabbitmq: 'AMQP / RabbitMQ Queue',
      rocketmq: 'RocketMQ Message Queue'
    };
    return map[t] || t;
  }

  function sinkLifecycleBadgeHTML(sinkOrStatus) {
    const st = typeof sinkOrStatus === 'string'
      ? sinkOrStatus
      : ((sinkOrStatus && sinkOrStatus.lifecycle_status) || 'active');
    if (st === 'draining') {
      return ' <span class="badge warn" title="Associated rule deleted; draining remaining Outbox pending queue">Draining</span>';
    }
    if (st === 'archived') {
      return ' <span class="badge neutral" title="Associated rule deleted; retaining failed records for replay or cleanup">Archived</span>';
    }
    return '';
  }

  function formatExternalSinksSummary(sinks) {
    if (!Array.isArray(sinks) || !sinks.length) return '';
    return sinks.map((s) => `${s.name || s.id} (${sinkTypeLabel(s.type || '')})`).join(', ');
  }

  function traceStatusBadgeHTML(t) {
    const st = String((t && t.route_status) || '').trim();
    const sinks = Array.isArray(t && t.matched_sinks) ? t.matched_sinks : [];
    const targetNames = sinks.join(', ');
    if (st === 'local_pg_and_routed') {
      return `<span class="badge purple">Local PG + Forwarded -> ${esc(targetNames || 'sink')}</span>`;
    }
    if (st === 'local_pg_only' || st === 'legacy_persisted') {
      return '<span class="badge ok">Stored in Local PG</span>';
    }
    if (st === 'routed' || (!st && sinks.length > 0)) {
      if (t && t.local_pg_persisted) {
        return `<span class="badge purple">Local PG + Forwarded -> ${esc(targetNames || 'sink')}</span>`;
      }
      return `<span class="badge info">Forwarded -> ${esc(targetNames || 'sink')}</span>`;
    }
    if (t && t.local_pg_persisted) {
      return '<span class="badge ok">Stored in Local PG</span>';
    }
    return '<span class="badge warn">Not Persisted · Shadow Only</span>';
  }

  function normalizePropTypeJS(dt) {
    const s = String(dt || '').trim().toLowerCase();
    if (['decimal', 'float', 'float32', 'float64', 'double', 'double precision', 'numeric', 'number'].includes(s)) return 'decimal';
    if (['int', 'int32', 'int64', 'integer', 'bigint', 'long', 'smallint'].includes(s)) return 'int';
    if (['bool', 'boolean'].includes(s)) return 'bool';
    if (s === 'string' || s === 'text' || s.startsWith('varchar') || s.startsWith('char(')) return 'string';
    return 'decimal';
  }

  function inferPropTypeJS(v) {
    if (typeof v === 'boolean') return 'bool';
    if (typeof v === 'number') return Number.isInteger(v) ? 'int' : 'decimal';
    return 'string';
  }

  applyTheme('light');

  Object.assign(H, {
    PAGE_SIZE,
    THEME,
    getTheme,
    applyTheme,
    state,
    SVG,
    TAB_META,
    PROTOCOL_GROUPS,
    RESERVED_SYS_KEYS,
    PROP_IDENT_RE,
    PG_IDENT_RE,
    api,
    showLogin,
    showApp,
    esc,
    fmtTime,
    fmtNum,
    toast,
    showSyncWarnings,
    formatApiError,
    copyText,
    fallbackCopy,
    codeBlockHTML,
    strToUpperHex,
    inlineCopyValHTML,
    openModal,
    closeModal,
    openConfirmModal,
    applyBatchDeleteResult,
    findCachedDevice,
    getProductById,
    getProductDeviceCount,
    protocolDisplayName,
    effectiveDeviceProtocol,
    buildProtocolOptionsHTML,
    fetchDevicePickerOptions,
    isLocalPGWideSinkType,
    sinkTypeLabel,
    sinkLifecycleBadgeHTML,
    formatExternalSinksSummary,
    traceStatusBadgeHTML,
    normalizePropTypeJS,
    inferPropTypeJS
  });
})();
