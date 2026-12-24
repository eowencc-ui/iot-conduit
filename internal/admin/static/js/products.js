/* IoT-Hub Ops Console — Tab 2: Products, Thing Model (with PG column_name), Local PG Table Config & Schema Governance */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});
  const {
    state, SVG, RESERVED_SYS_KEYS, PROP_IDENT_RE, PG_IDENT_RE,
    api, esc, fmtNum, toast, showSyncWarnings, formatApiError,
    codeBlockHTML, openModal, closeModal, openConfirmModal, applyBatchDeleteResult,
    getProductDeviceCount, protocolDisplayName, buildProtocolOptionsHTML,
    formatExternalSinksSummary, normalizePropTypeJS, inferPropTypeJS
  } = H;

  function validatePgTableName(name) {
    const val = String(name || '').trim();
    if (!val) return '';
    if (!PG_IDENT_RE.test(val)) {
      return 'Invalid local table name: must start with a lowercase letter and contain only lowercase letters, digits, and underscores (^[a-z][a-z0-9_]{0,62}$)';
    }
    if (val.startsWith('sys_')) {
      return 'Local table name cannot use the reserved prefix sys_';
    }
    if (val.length > 49) {
      return 'Local table name cannot exceed 49 characters (to ensure idx_' + val + '_device_ts stays within the PostgreSQL 63-byte limit)';
    }
    if (!PG_IDENT_RE.test('v_' + val)) {
      return 'Read-only view name v_' + val + ' exceeds the PostgreSQL 63-character limit; please shorten the table name to 49 characters or fewer';
    }
    return '';
  }

  function quotePgIdent(ident) {
    return '"' + String(ident || '').replace(/"/g, '""') + '"';
  }

  function validatePgColumnName(name) {
    const val = String(name || '').trim();
    if (!val) return '';
    if (!PG_IDENT_RE.test(val)) {
      return 'Must start with a lowercase letter and contain only lowercase letters, digits, and underscores (^[a-z][a-z0-9_]{0,62}$)';
    }
    if (RESERVED_SYS_KEYS.has(val)) {
      return 'Conflicts with reserved system wide-table columns (id/device_id/device_ts/recv_ts/protocol/dedup_key/extra)';
    }
    return '';
  }

  function parseHuaweiThingModelJSON(rawText) {
    const obj = JSON.parse(rawText);
    const out = [];
    const seen = new Set();

    function pushProp(ident, name, dt, unit, desc, colName) {
      const id = String(ident || '').trim();
      if (!id || !PROP_IDENT_RE.test(id) || RESERVED_SYS_KEYS.has(id.toLowerCase()) || seen.has(id)) return;
      seen.add(id);
      out.push({
        identifier: id,
        name: String(name || id).trim() || id,
        data_type: normalizePropTypeJS(dt),
        unit: String(unit || '').trim(),
        column_name: String(colName || '').trim(),
        access_mode: 'rw',
        description: String(desc || '').trim()
      });
    }

    function consumePropArray(arr) {
      arr.forEach((item) => {
        if (!item || typeof item !== 'object') return;
        const ident = item.identifier || item.property_name || item.code || item.id || item.name;
        const name = item.name || item.display_name || item.description || ident;
        const dt = item.data_type || item.type || 'decimal';
        pushProp(ident, name, dt, item.unit, item.description, item.column_name);
      });
    }

    function consumeKeyValueMap(kv) {
      Object.keys(kv).forEach((k) => {
        pushProp(k, k, inferPropTypeJS(kv[k]), '', '', '');
      });
    }

    if (Array.isArray(obj)) {
      consumePropArray(obj);
    } else if (obj && typeof obj === 'object') {
      if (Array.isArray(obj.services)) {
        obj.services.forEach((svc) => {
          if (!svc || typeof svc !== 'object') return;
          if (Array.isArray(svc.properties)) consumePropArray(svc.properties);
          else if (svc.properties && typeof svc.properties === 'object') consumeKeyValueMap(svc.properties);
        });
      } else if (Array.isArray(obj.properties)) {
        consumePropArray(obj.properties);
      } else if (obj.fields && typeof obj.fields === 'object' && !Array.isArray(obj.fields)) {
        consumeKeyValueMap(obj.fields);
      } else {
        consumeKeyValueMap(obj);
      }
    }
    return out;
  }

  function updateProductsSummaryBadge() {
    const prodPgBadge = document.getElementById('productsLocalPgBadge');
    if (!prodPgBadge) return;
    const ov = state.overview || {};
    const totalProds = state.products.length || Number(ov.products_count || 0);
    let localPgProds = 0;
    let extCoveredProds = 0;
    if (state.products.length) {
      state.products.forEach((p) => {
        if (p.local_pg_enabled) localPgProds++;
        if (Number(p.external_route_count || 0) > 0) extCoveredProds++;
      });
    } else {
      localPgProds = Number(ov.local_pg_products_count || 0);
      const dist = ov.storage_distribution || {};
      extCoveredProds = Number(dist.external_only || 0) + Number(dist.local_pg_and_external || 0);
    }
    prodPgBadge.className = localPgProds > 0 ? 'badge ok' : (extCoveredProds > 0 ? 'badge info' : 'badge neutral');
    prodPgBadge.textContent = `Local PG enabled: ${fmtNum(localPgProds)}/${fmtNum(totalProds)} products · External forwarding coverage: ${fmtNum(extCoveredProds)}`;
  }

  async function loadProducts() {
    const res = await api('/api/v1/admin/products');
    state.products = res.items || [];
    renderProducts();
    if (typeof H.populateTelemetryTableSelect === 'function') {
      H.populateTelemetryTableSelect();
    }
  }

  function syncProductSelectAllCheckbox() {
    const selectAll = document.getElementById('productSelectAll');
    if (!selectAll) return;
    const selectable = state.products.filter((p) => p.id !== 'device_telemetry');
    if (!selectable.length) {
      selectAll.checked = false;
      selectAll.indeterminate = false;
      selectAll.disabled = true;
      return;
    }
    selectAll.disabled = false;
    const checkedCount = selectable.filter((p) => state.selectedProducts.has(p.id)).length;
    selectAll.checked = checkedCount === selectable.length;
    selectAll.indeterminate = checkedCount > 0 && checkedCount < selectable.length;
  }

  function updateBatchProductButton() {
    const btn = document.getElementById('batchDeleteProductsBtn');
    if (!btn) return;
    const n = state.selectedProducts.size;
    btn.disabled = n === 0;
    btn.textContent = n > 0 ? `Batch Delete (${n})` : 'Batch Delete';
  }

  function renderProductStorageBadgeHTML(p, devCount) {
    const localOn = !!p.local_pg_enabled;
    const hasTable = !!p.has_local_table;
    const extCnt = Number(p.external_route_count || 0);
    const fullExt = !!p.has_full_external_coverage;
    const isScopedOnly = extCnt > 0 && (!fullExt || !!p.has_scoped_only_routes);
    const sinksTip = formatExternalSinksSummary(p.external_sinks);
    const tblName = p.table_name || p.id;
    const viewName = p.view_name || ('v_' + tblName);

    let mainHTML;
    let extraHint = '';
    if (localOn && extCnt > 0) {
      if (isScopedOnly) {
        const tip = `Local wide table: ${tblName} / ${viewName}; Scoped external forwarding (${extCnt}): ${sinksTip || 'external target'} (devices not matching scoped rules write only to local PG)`;
        mainHTML = `<span class="badge purple" title="${esc(tip)}">Local PG + Ext (${fmtNum(extCnt)} · scoped)</span>`;
      } else {
        const tip = `Local wide table: ${tblName} / ${viewName}; External forwarding (${extCnt}): ${sinksTip || 'external target'}`;
        mainHTML = `<span class="badge purple" title="${esc(tip)}">Local PG + Ext (${fmtNum(extCnt)})</span>`;
      }
    } else if (localOn) {
      const tip = `Direct write to local wide table ${tblName} / read-only view ${viewName}`;
      mainHTML = `<span class="badge ok" title="${esc(tip)}">Local PG only</span>`;
    } else if (extCnt > 0) {
      if (isScopedOnly) {
        const tip = `Covers only specific groups/devices/protocols (${extCnt}): ${sinksTip || 'external target'}; unmatched devices remain shadow-only`;
        mainHTML = `<span class="badge info" title="${esc(tip)}">External (${fmtNum(extCnt)} · scoped)</span>`;
        extraHint = '<div class="mode-sub-hint warn">Scoped rule · some devices shadow-only</div>';
      } else {
        const tip = `Full external forwarding (${extCnt}): ${sinksTip || 'external target'} (no local history table created)`;
        mainHTML = `<span class="badge info" title="${esc(tip)}">External only (${fmtNum(extCnt)})</span>`;
      }
    } else if (devCount > 0) {
      mainHTML = '<span class="badge warn" title="Neither local PG storage nor external forwarding is enabled; only device shadow and last 20 trace entries are kept">Shadow only (not persisted)</span>';
    } else {
      mainHTML = '<span class="badge neutral" title="Local PG and external forwarding are not configured yet; connected devices will only retain shadow and trace">No storage configured</span>';
    }

    const archiveHint = (!localOn && hasTable)
      ? `<div class="mode-sub-hint" title="Historical wide table ${esc(tblName)} is retained and can be read in Ops & Monitoring">Read-only archive table</div>`
      : '';

    return `<div class="mode-cell">${mainHTML}${extraHint}${archiveHint}</div>`;
  }

  function renderLocalPgToggleDetails(tableName, viewName, checked, isEdit, wasEnabled, hasLocalTable) {
    const tbl = tableName || 'prod_xxxxxxxx';
    const vw = viewName || ('v_' + tbl);
    if (checked) {
      if (isEdit && !wasEnabled && hasLocalTable) {
        return `<div class="pg-toggle-preview">After saving, the <strong>existing historical wide table</strong> <code>${esc(tbl)}</code> will be reused to resume writes, and Thing Model properties matching PG lowercase naming rules (or mapped via <code>column_name</code>) will be incrementally synced as typed columns; remaining properties are stored in <code>extra JSONB</code> without affecting external forwarding rules.</div>`;
      }
      return `<div class="pg-toggle-preview">Upon saving, local wide table <code>${esc(tbl)}</code> and read-only view <code>${esc(vw)}</code> are automatically initialized/aligned (with <code>iot_reader</code> granted SELECT); Thing Model properties matching PG lowercase naming rules (or mapped via <code>column_name</code>) are synced as typed columns, and remaining properties are stored in <code>extra JSONB</code>.</div>`;
    }
    if (isEdit && wasEnabled) {
      return `<div class="pg-toggle-preview warn">About to disable local PG history writes: new telemetry will no longer be written to <code>${esc(tbl)}</code>, while existing historical data is <strong>fully preserved and remains readable</strong> (a confirmation dialog will appear when clicking "Save Changes").</div>`;
    }
    return `<div class="pg-toggle-desc">Disabled: only live device shadow and the last 20 in-memory trace entries are kept (no wide table created). To forward data to external databases/MQ/Webhooks, configure external rules under "Data Forwarding" (Mode 2).</div>`;
  }

  function buildLocalPgToggleCardHTML(opts) {
    opts = opts || {};
    const checked = !!opts.checked;
    const isEdit = !!opts.isEdit;
    const wasEnabled = !!opts.wasEnabled;
    const hasLocalTable = !!opts.hasLocalTable;
    const allowCustomTableName = !!opts.allowCustomTableName;
    const cardCls = checked ? 'checked' : (isEdit && wasEnabled ? 'turning-off' : '');
    const tableNameBoxHTML = allowCustomTableName ? `
        <div id="newProdTableNameWrap" class="pg-table-name-box">
          <label for="newProdTableNameInput">Local Table Name (<code>table_name</code>, optional, defaults to product ID)</label>
          <input type="text" name="table_name" id="newProdTableNameInput" placeholder="Leave blank to use product ID (e.g. prod_xxxxxxxx)" maxlength="49" autocomplete="off" />
          <div class="pg-table-name-meta">
            <span id="newProdViewPreview">Read-only view preview: <code>v_prod_xxxxxxxx</code></span>
            <span id="newProdTableNameErr" class="pg-field-err hidden"></span>
          </div>
          <div class="pg-table-name-hint">Must start with a lowercase letter and contain only lowercase letters/digits/underscores (max 49 chars so <code>idx_&lt;table_name&gt;_device_ts</code> stays within the PostgreSQL 63-byte limit); <code>sys_</code> prefix is forbidden.</div>
        </div>
    ` : '';
    return `
      <div class="pg-toggle-card ${cardCls}" id="prodLocalPgCard">
        <label class="pg-toggle-header">
          <input type="checkbox" name="local_pg_enabled" id="prodLocalPgCheck" ${checked ? 'checked' : ''} />
          <span>Enable local PostgreSQL history storage (auto-maintain wide table &amp; read-only view)</span>
        </label>
        ${tableNameBoxHTML}
        <div id="prodLocalPgDesc">${renderLocalPgToggleDetails(opts.tableName, opts.viewName, checked, isEdit, wasEnabled, hasLocalTable)}</div>
      </div>
    `;
  }

  function isGlobalBusinessAckEnabled() {
    const cl = state.overview && state.overview.cluster && typeof state.overview.cluster === 'object'
      ? state.overview.cluster
      : null;
    return !!(cl && cl.business_ack && cl.business_ack.enabled === true);
  }

  function buildBusinessAckToggleCardHTML(checked) {
    const on = !!checked;
    const globalOn = isGlobalBusinessAckEnabled();
    const overrideHint = globalOn
      ? '<div class="pg-toggle-preview warn">Global override active: <code>IOT_BUSINESS_ACK_ENABLED=true</code> is enabled on this instance, so Business ACK is forced on for all products regardless of this checkbox.</div>'
      : '<div class="pg-toggle-desc">Sends an ACK back to the device only after PG/Outbox transaction commit. Disabled by default for legacy device compatibility (controlled globally by <code>IOT_BUSINESS_ACK_ENABLED</code>).</div>';
    return `
      <div class="pg-toggle-card ${on ? 'checked' : ''}" id="prodBusinessAckCard">
        <label class="pg-toggle-header">
          <input type="checkbox" name="business_ack_enabled" id="prodBusinessAckCheck" ${on ? 'checked' : ''} />
          <span>Enable device Business ACK</span>
        </label>
        ${overrideHint}
      </div>
    `;
  }

  function renderProducts() {
    const validIds = new Set(state.products.filter((p) => p.id !== 'device_telemetry').map((p) => p.id));
    state.selectedProducts.forEach((id) => {
      if (!validIds.has(id)) state.selectedProducts.delete(id);
    });

    const tbody = document.getElementById('productsTableBody');
    if (!state.products.length) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No products defined yet. Click "+ New Product" in the top right to create one.</td></tr>';
      syncProductSelectAllCheckbox();
      updateBatchProductButton();
      updateProductsSummaryBadge();
      return;
    }

    tbody.innerHTML = state.products.map((p) => {
      const cnt = getProductDeviceCount(p);
      const propCount = (p.properties || []).length;
      const isBuiltin = p.id === 'device_telemetry';
      const checked = !isBuiltin && state.selectedProducts.has(p.id) ? 'checked' : '';
      const disAttr = isBuiltin ? 'disabled title="Built-in fallback product cannot be deleted"' : '';
      const globalAckOn = isGlobalBusinessAckEnabled();
      const ackBadge = p.business_ack_enabled
        ? ' <span class="badge ok" style="margin-left:4px;" title="Device Business ACK enabled (sent only after PG/Outbox commit)">Business ACK</span>'
        : (globalAckOn
          ? ' <span class="badge info" style="margin-left:4px;" title="Overridden by global env var IOT_BUSINESS_ACK_ENABLED=true">Global ACK</span>'
          : '');
      return `
        <tr>
          <td><input type="checkbox" class="prod-check" data-pid="${esc(p.id)}" ${checked} ${disAttr} /></td>
          <td>
            <strong>${esc(p.name)}</strong> <code style="margin-left:4px;">${esc(p.id)}</code>${ackBadge}
            ${p.description ? `<div class="muted">${esc(p.description)}</div>` : ''}
          </td>
          <td><span class="badge info">${esc(protocolDisplayName(p.default_codec))}</span></td>
          <td>${renderProductStorageBadgeHTML(p, cnt)}</td>
          <td><strong>${fmtNum(cnt)}</strong></td>
          <td>
            <div class="actions-row" style="flex-wrap:nowrap;">
              <button type="button" class="btn btn-secondary btn-xs prod-edit-btn" data-pid="${esc(p.id)}">Edit</button>
              <button type="button" class="btn btn-secondary btn-xs prod-devices-btn" data-pid="${esc(p.id)}">Devices</button>
              <button type="button" class="btn btn-primary btn-xs prod-model-btn" data-pid="${esc(p.id)}">Model (${propCount})</button>
              <button type="button" class="btn btn-danger btn-xs prod-del-btn" data-pid="${esc(p.id)}" ${disAttr}>Delete</button>
            </div>
          </td>
        </tr>
      `;
    }).join('');

    syncProductSelectAllCheckbox();
    updateBatchProductButton();
    updateProductsSummaryBadge();
  }

  function openEditProductModal(pid) {
    const p = state.products.find((x) => x.id === pid);
    if (!p) return;
    const wasEnabled = !!p.local_pg_enabled;
    const hasLocalTable = !!p.has_local_table;
    openModal('Edit Product · ' + p.name, `
      <form id="editProductForm">
        <div class="form-group">
          <label>Product ID</label>
          <input type="text" name="id" value="${esc(p.id)}" readonly />
        </div>
        <div class="form-group">
          <label>Product Name <span class="text-err">*</span></label>
          <input type="text" name="name" value="${esc(p.name)}" required placeholder="e.g. Smart Temp & Humidity Sensor" />
        </div>
        <div class="form-group">
          <label>Protocol <span class="text-err">*</span></label>
          <select name="default_codec">${buildProtocolOptionsHTML(p.default_codec || 'mqtt_std', false)}</select>
        </div>
        ${buildLocalPgToggleCardHTML({
          checked: wasEnabled,
          tableName: p.table_name || p.id,
          viewName: p.view_name || ('v_' + (p.table_name || p.id)),
          hasLocalTable,
          isEdit: true,
          wasEnabled,
          allowCustomTableName: !hasLocalTable
        })}
        ${buildBusinessAckToggleCardHTML(!!p.business_ack_enabled)}
        <div class="form-group">
          <label>Description (optional)</label>
          <input type="text" name="description" value="${esc(p.description || '')}" placeholder="Hardware model or firmware notes" />
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Save Changes</button>
        </div>
      </form>
    `, (root) => {
      const pgCheck = root.querySelector('#prodLocalPgCheck');
      const pgCard = root.querySelector('#prodLocalPgCard');
      const pgDesc = root.querySelector('#prodLocalPgDesc');
      const ackCheck = root.querySelector('#prodBusinessAckCheck');
      const ackCard = root.querySelector('#prodBusinessAckCard');
      const tblWrap = root.querySelector('#newProdTableNameWrap');
      const tblInp = root.querySelector('#newProdTableNameInput');
      const viewPrev = root.querySelector('#newProdViewPreview');
      const tblErr = root.querySelector('#newProdTableNameErr');

      if (!hasLocalTable && tblInp) {
        tblInp.value = p.table_name || '';
      }

      const refreshEditPreview = () => {
        if (!pgCheck || !pgCard || !pgDesc) return;
        const on = pgCheck.checked;
        if (tblWrap) tblWrap.classList.toggle('hidden', hasLocalTable);

        const typedTbl = (!hasLocalTable && tblInp && tblInp.value) ? tblInp.value.trim() : '';
        const effectiveTbl = typedTbl || p.table_name || p.id;
        const effectiveView = (!hasLocalTable && typedTbl)
          ? ('v_' + typedTbl)
          : (p.view_name || ('v_' + effectiveTbl));

        if (viewPrev) {
          viewPrev.innerHTML = `Read-only view preview: <code>${esc(effectiveView)}</code>`;
        }

        const errMsg = (!hasLocalTable && typedTbl) ? validatePgTableName(typedTbl) : '';
        if (tblInp) tblInp.classList.toggle('input-invalid', !!errMsg);
        if (tblErr) {
          if (errMsg) {
            tblErr.textContent = errMsg;
            tblErr.classList.remove('hidden');
          } else {
            tblErr.textContent = '';
            tblErr.classList.add('hidden');
          }
        }

        pgCard.classList.toggle('checked', on);
        pgCard.classList.toggle('turning-off', !on && wasEnabled);
        pgDesc.innerHTML = renderLocalPgToggleDetails(effectiveTbl, effectiveView, on, true, wasEnabled, hasLocalTable);
      };

      if (pgCheck) pgCheck.addEventListener('change', refreshEditPreview);
      if (ackCheck && ackCard) {
        ackCheck.addEventListener('change', () => {
          ackCard.classList.toggle('checked', ackCheck.checked);
        });
      }
      if (!hasLocalTable && tblInp) tblInp.addEventListener('input', refreshEditPreview);
      refreshEditPreview();

      root.querySelector('#editProductForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        const name = String(fd.get('name') || '').trim();
        if (!name) { toast('Please enter a product name', 'warn'); return; }
        const nextLocalPG = !!pgCheck?.checked;
        const rawTableName = (!hasLocalTable && tblInp) ? tblInp.value.trim() : '';
        if (!hasLocalTable && rawTableName) {
          const errMsg = validatePgTableName(rawTableName);
          if (errMsg) {
            toast(errMsg, 'err');
            if (tblInp) tblInp.focus();
            return;
          }
        }
        const payload = {
          name,
          default_codec: fd.get('default_codec'),
          description: String(fd.get('description') || '').trim(),
          local_pg_enabled: nextLocalPG,
          business_ack_enabled: !!ackCheck?.checked
        };
        if (!hasLocalTable && rawTableName) {
          payload.table_name = rawTableName;
        }

        const doSave = async () => {
          const res = await api('/api/v1/admin/products/' + encodeURIComponent(pid), {
            method: 'PUT',
            body: payload
          });
          toast('Product updated', 'ok');
          showSyncWarnings(res && res.sync_warnings);
          closeModal();
          await Promise.all([H.loadOverview(), loadProducts()]);
        };

        // Guard 1 & 2: tiered confirmation when disabling local PG storage
        if (wasEnabled && !nextLocalPG) {
          const devCount = getProductDeviceCount(p);
          const extCnt = Number(p.external_route_count || 0);
          const fullExt = !!p.has_full_external_coverage;
          const sinksText = formatExternalSinksSummary(p.external_sinks);
          const tbl = p.table_name || p.id;

          if (!fullExt) {
            const isScopedOnly = extCnt > 0;
            openConfirmModal({
              title: isScopedOnly ? 'Warning: only scoped external forwarding rules exist' : 'Disable local PostgreSQL history storage?',
              message: isScopedOnly
                ? `Product "${p.name}" (${p.id}) has ${fmtNum(devCount)} device(s) and only ${fmtNum(extCnt)} scoped external forwarding rule(s) filtered by group/device/protocol${sinksText ? ' (targets: ' + sinksText + ')' : ''}, which do not cover all devices.`
                : `Product "${p.name}" (${p.id}) currently has ${fmtNum(devCount)} device(s) and no active external forwarding rules.`,
              warning: isScopedOnly
                ? `After disabling local PG storage, new telemetry from devices not matched by scoped rules will fall back to "shadow + last 20 trace entries" debug mode without history, triggering an unrouted alert on Overview.\n\nHistorical data guarantee: existing rows in local wide table (${tbl}) will NOT be deleted and remain readable in "Ops & Monitoring -> Local Wide Table Query".`
                : `After disabling, new telemetry for this product will not be persisted to any history database (falling back to "device shadow + last 20 trace entries" debug mode) and will trigger an unrouted alert on Overview.\n\nHistorical data guarantee: existing rows in local wide table (${tbl}) will NOT be deleted and remain readable in "Ops & Monitoring -> Local Wide Table Query". If migrating to an external database, configure forwarding rules under "Data Forwarding" first.`,
              confirmText: isScopedOnly ? 'Disable local PG' : 'Disable, keep shadow only',
              cancelText: 'Cancel (keep enabled)',
              danger: true,
              onConfirm: doSave
            });
            return;
          }

          openConfirmModal({
            title: 'Switch to "External forwarding only" mode?',
            message: `Product "${p.name}" has full-coverage external forwarding rules configured (${fmtNum(extCnt)} total${sinksText ? ', targets: ' + sinksText : ''}). After disabling local PG storage, new telemetry will only be delivered to external targets and no longer written to the local wide table.`,
            warning: `Historical data guarantee: existing rows in local wide table (${tbl}) will be fully preserved and never deleted. They remain readable under "Ops & Monitoring -> Local Wide Table Query", and you can re-enable local PG at any time to resume writes.`,
            confirmText: 'Switch to external only',
            cancelText: 'Cancel',
            danger: false,
            onConfirm: doSave
          });
          return;
        }

        try {
          await doSave();
        } catch (err) { toast(formatApiError(err, 'Failed to update product'), 'err'); }
      });
    });
  }

  function openNewProductModal() {
    openModal('New Product', `
      <form id="newProductForm">
        <div class="form-group">
          <label>Product Name <span class="text-err">*</span></label>
          <input type="text" name="name" required placeholder="e.g. Smart Temp & Humidity Sensor" />
        </div>
        <div class="form-group">
          <label>Protocol <span class="text-err">*</span></label>
          <select name="default_codec">${buildProtocolOptionsHTML('mqtt_std', false)}</select>
        </div>
        ${buildLocalPgToggleCardHTML({
          checked: false,
          tableName: 'prod_xxxxxxxx',
          viewName: 'v_prod_xxxxxxxx',
          hasLocalTable: false,
          isEdit: false,
          wasEnabled: false,
          allowCustomTableName: true
        })}
        ${buildBusinessAckToggleCardHTML(false)}
        <div class="form-group">
          <label>Description (optional)</label>
          <input type="text" name="description" placeholder="Hardware model or firmware notes" />
        </div>
        <details class="adv-box">
          <summary>Advanced options (custom product ID; auto-generated if blank)</summary>
          <div class="form-group" style="margin-bottom:0;">
            <label>Product ID (lowercase letters, digits, underscores only)</label>
            <input type="text" name="id" id="newProdCustomIdInput" placeholder="Leave blank to auto-generate prod_xxxxxxxx" pattern="[a-z][a-z0-9_]{1,48}" />
          </div>
        </details>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Create Product</button>
        </div>
      </form>
    `, (root) => {
      const pgCheck = root.querySelector('#prodLocalPgCheck');
      const pgCard = root.querySelector('#prodLocalPgCard');
      const pgDesc = root.querySelector('#prodLocalPgDesc');
      const ackCheck = root.querySelector('#prodBusinessAckCheck');
      const ackCard = root.querySelector('#prodBusinessAckCard');
      const idInp = root.querySelector('#newProdCustomIdInput');
      const tblWrap = root.querySelector('#newProdTableNameWrap');
      const tblInp = root.querySelector('#newProdTableNameInput');
      const viewPrev = root.querySelector('#newProdViewPreview');
      const tblErr = root.querySelector('#newProdTableNameErr');

      let tableNameManuallyEdited = false;

      const refreshPreview = () => {
        if (!pgCheck || !pgCard || !pgDesc) return;
        const on = pgCheck.checked;
        const customId = idInp && idInp.value ? idInp.value.trim() : '';

        if (tblWrap) tblWrap.classList.remove('hidden');

        if (tblInp && !tableNameManuallyEdited) {
          tblInp.value = customId;
        }

        const typedTbl = tblInp && tblInp.value ? tblInp.value.trim() : '';
        const effectiveTbl = typedTbl || customId || 'prod_xxxxxxxx';
        const effectiveView = 'v_' + effectiveTbl;

        if (viewPrev) {
          viewPrev.innerHTML = `Read-only view preview: <code>${esc(effectiveView)}</code>`;
        }

        const errMsg = typedTbl ? validatePgTableName(typedTbl) : '';
        if (tblInp) tblInp.classList.toggle('input-invalid', !!errMsg);
        if (tblErr) {
          if (errMsg) {
            tblErr.textContent = errMsg;
            tblErr.classList.remove('hidden');
          } else {
            tblErr.textContent = '';
            tblErr.classList.add('hidden');
          }
        }

        pgCard.classList.toggle('checked', on);
        pgDesc.innerHTML = renderLocalPgToggleDetails(effectiveTbl, effectiveView, on, false, false, false);
      };

      if (pgCheck) pgCheck.addEventListener('change', refreshPreview);
      if (ackCheck && ackCard) {
        ackCheck.addEventListener('change', () => {
          ackCard.classList.toggle('checked', ackCheck.checked);
        });
      }
      if (idInp) idInp.addEventListener('input', refreshPreview);
      if (tblInp) {
        tblInp.addEventListener('input', () => {
          const typed = tblInp.value.trim();
          const customId = idInp && idInp.value ? idInp.value.trim() : '';
          tableNameManuallyEdited = typed.length > 0 && typed !== customId;
          refreshPreview();
        });
      }

      root.querySelector('#newProductForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        const localPgEnabled = !!pgCheck?.checked;
        const customId = String(fd.get('id') || '').trim();
        const rawTableName = String(fd.get('table_name') || '').trim();

        if (rawTableName) {
          const errMsg = validatePgTableName(rawTableName);
          if (errMsg) {
            toast(errMsg, 'err');
            if (tblInp) tblInp.focus();
            return;
          }
        }

        const body = {
          id: customId,
          name: String(fd.get('name') || '').trim(),
          default_codec: fd.get('default_codec'),
          description: String(fd.get('description') || '').trim(),
          local_pg_enabled: localPgEnabled,
          business_ack_enabled: !!ackCheck?.checked
        };
        if (rawTableName) {
          body.table_name = rawTableName;
        }

        try {
          const res = await api('/api/v1/admin/products', {
            method: 'POST',
            body
          });
          toast('Product created', 'ok');
          showSyncWarnings(res && res.sync_warnings);
          closeModal();
          await Promise.all([H.loadOverview(), loadProducts()]);
        } catch (err) { toast(formatApiError(err, 'Failed to create product'), 'err'); }
      });
    });
  }

  function openThingModelModal(pid) {
    const p = state.products.find((x) => x.id === pid);
    if (!p) return;

    const props = (p.properties || []).map((it) => ({
      identifier: it.identifier || '',
      name: it.name || it.identifier || '',
      data_type: normalizePropTypeJS(it.data_type || 'decimal'),
      unit: it.unit || '',
      column_name: it.column_name || '',
      access_mode: it.access_mode || 'rw',
      description: it.description || ''
    }));

    function syncRowsFromDOM(root) {
      root.querySelectorAll('#tmPropsBody tr[data-idx]').forEach((tr) => {
        const idx = Number(tr.dataset.idx);
        if (!props[idx]) return;
        props[idx].identifier = tr.querySelector('.tm-ident').value.trim();
        props[idx].name = tr.querySelector('.tm-name').value.trim();
        props[idx].data_type = tr.querySelector('.tm-dtype').value;
        props[idx].unit = tr.querySelector('.tm-unit').value.trim();
        const colInp = tr.querySelector('.tm-colname');
        props[idx].column_name = colInp ? colInp.value.trim() : '';
      });
    }

    function renderPropRows(root) {
      const tbody = root.querySelector('#tmPropsBody');
      const cntEl = root.querySelector('#tmPropCount');
      if (cntEl) cntEl.textContent = String(props.length);
      if (!props.length) {
        tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No Thing Model properties defined yet. Click "+ Add Property", "Auto-extract from Device Reports", or "Import Huawei Cloud JSON".</td></tr>';
        return;
      }
      tbody.innerHTML = props.map((pr, idx) => {
        const colErr = pr.column_name ? validatePgColumnName(pr.column_name) : '';
        return `
        <tr data-idx="${idx}">
          <td><input type="text" class="tm-ident" value="${esc(pr.identifier)}" placeholder="e.g. Dev_Temperature" /></td>
          <td><input type="text" class="tm-name" value="${esc(pr.name)}" placeholder="e.g. Device Temperature" /></td>
          <td>
            <select class="tm-dtype">
              <option value="decimal" ${pr.data_type === 'decimal' ? 'selected' : ''}>Decimal (decimal)</option>
              <option value="int" ${pr.data_type === 'int' ? 'selected' : ''}>Integer (int)</option>
              <option value="string" ${pr.data_type === 'string' ? 'selected' : ''}>String (string)</option>
              <option value="bool" ${pr.data_type === 'bool' ? 'selected' : ''}>Boolean (bool)</option>
            </select>
          </td>
          <td><input type="text" class="tm-unit" value="${esc(pr.unit)}" placeholder="°C / % / A" /></td>
          <td><input type="text" class="tm-colname ${colErr ? 'input-invalid' : ''}" value="${esc(pr.column_name || '')}" placeholder="Leave blank to use identifier" title="${esc(colErr || 'Optional: map a mixed-case identifier to a lowercase local PG column name, e.g. Dev_Temperature → temperature')}" /></td>
          <td><button type="button" class="btn btn-danger btn-xs tm-row-del" data-idx="${idx}">Delete</button></td>
        </tr>
      `;
      }).join('');
    }

    openModal('Thing Model · ' + p.name, `
      <div class="tm-toolbar">
        <div class="actions-row">
          <button type="button" class="btn btn-primary btn-sm" id="tmAddPropBtn">+ Add Property</button>
          <button type="button" class="btn btn-secondary btn-sm" id="tmAutoExtractBtn">Auto-extract from Device Reports</button>
          <button type="button" class="btn btn-secondary btn-sm" id="tmToggleImportBtn">Import Huawei Cloud JSON</button>
        </div>
        <span class="muted"><strong id="tmPropCount">${props.length}</strong> properties configured · ${p.local_pg_enabled
          ? 'Local PG enabled: lowercase-compliant properties or those with a PG column_name are auto-synced as typed columns (old columns are kept); others go to extra JSONB'
          : 'Decoupled from history database; used for device shadow display and external DB field mapping'}</span>
      </div>

      <div class="tm-col-hint">
        ${SVG.info}
        <span><strong>Local PG column name (<code>column_name</code>) mapping:</strong> leave blank to reuse the property identifier. If a reported field contains uppercase letters (e.g. <code>Dev_Temperature</code>), specify a lowercase PG column name (e.g. <code>temperature</code>, matching <code>^[a-z][a-z0-9_]{0,62}$</code>) to store it in a dedicated typed column without duplicating it into <code>extra JSONB</code>.</span>
      </div>

      <div id="tmImportBox" class="tm-import-box hidden">
        <div class="form-group" style="margin-bottom:8px;">
          <label>Paste a Huawei Cloud IoTDA Thing Model JSON or sample device payload JSON (e.g. <code>{"Dev_Temperature": 25.4, "A_current": 1.2}</code>)</label>
          <textarea id="tmImportText" rows="4" placeholder='{"services":[{"service_id":"sensor","properties":[{"property_name":"Dev_Temperature","data_type":"decimal","unit":"°C"}]}]}'></textarea>
        </div>
        <div class="actions-row">
          <button type="button" class="btn btn-primary btn-xs" id="tmParseImportBtn">Parse &amp; Append Properties</button>
          <button type="button" class="btn btn-secondary btn-xs" id="tmCloseImportBtn">Collapse</button>
        </div>
      </div>

      <div class="tm-table-scroll">
        <table class="tm-table">
          <thead>
            <tr>
              <th style="min-width:155px;">Identifier (case-sensitive)</th>
              <th style="min-width:140px;">Property Name</th>
              <th style="width:135px;">Data Type</th>
              <th style="width:88px;">Unit</th>
              <th style="min-width:175px;">Local PG Column (column_name)</th>
              <th style="width:68px;">Action</th>
            </tr>
          </thead>
          <tbody id="tmPropsBody"></tbody>
        </table>
      </div>

      <div class="modal-footer">
        <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
        <button type="button" class="btn btn-primary" id="tmSaveBtn">Save Thing Model</button>
      </div>
    `, (root) => {
      renderPropRows(root);

      root.querySelector('#tmAddPropBtn').addEventListener('click', () => {
        syncRowsFromDOM(root);
        props.push({ identifier: '', name: '', data_type: 'decimal', unit: '', column_name: '', access_mode: 'rw', description: '' });
        renderPropRows(root);
        const inputs = root.querySelectorAll('#tmPropsBody .tm-ident');
        if (inputs.length) inputs[inputs.length - 1].focus();
      });

      root.querySelector('#tmToggleImportBtn').addEventListener('click', () => {
        root.querySelector('#tmImportBox').classList.toggle('hidden');
      });
      root.querySelector('#tmCloseImportBtn').addEventListener('click', () => {
        root.querySelector('#tmImportBox').classList.add('hidden');
      });

      root.querySelector('#tmParseImportBtn').addEventListener('click', () => {
        syncRowsFromDOM(root);
        const raw = (root.querySelector('#tmImportText').value || '').trim();
        if (!raw) { toast('Please paste JSON content first', 'warn'); return; }
        try {
          const parsed = parseHuaweiThingModelJSON(raw);
          if (!parsed.length) { toast('No valid Thing Model properties found', 'warn'); return; }
          const exist = new Set(props.map((x) => x.identifier).filter(Boolean));
          let added = 0;
          parsed.forEach((np) => {
            if (!exist.has(np.identifier)) {
              props.push(np);
              exist.add(np.identifier);
              added++;
            }
          });
          renderPropRows(root);
          root.querySelector('#tmImportBox').classList.add('hidden');
          toast(added > 0 ? `Parsed and appended ${added} property(ies)` : 'All parsed properties already exist in the current list', added > 0 ? 'ok' : 'info');
        } catch (err) {
          toast('JSON parse failed: ' + err.message, 'err');
        }
      });

      root.querySelector('#tmAutoExtractBtn').addEventListener('click', async () => {
        syncRowsFromDOM(root);
        try {
          const res = await api('/api/v1/admin/products/' + encodeURIComponent(pid) + '/observed-properties');
          const observed = res.items || [];
          const exist = new Set(props.map((x) => x.identifier).filter(Boolean));
          let added = 0;
          observed.forEach((obs) => {
            const id = String(obs.identifier || '').trim();
            if (!id || !PROP_IDENT_RE.test(id) || exist.has(id)) return;
            props.push({
              identifier: id,
              name: id,
              data_type: normalizePropTypeJS(obs.inferred_type || 'decimal'),
              unit: '',
              column_name: '',
              access_mode: 'rw',
              description: ''
            });
            exist.add(id);
            added++;
          });
          renderPropRows(root);
          toast(added > 0 ? `Auto-extracted ${added} new property(ies) from device reports` : 'No new unmodeled reported properties found', added > 0 ? 'ok' : 'info');
        } catch (err) { toast('Auto-extract failed: ' + err.message, 'err'); }
      });

      root.querySelector('#tmPropsBody').addEventListener('input', (e) => {
        const colInp = e.target.closest('.tm-colname');
        if (!colInp) return;
        const val = colInp.value.trim();
        const errMsg = val ? validatePgColumnName(val) : '';
        colInp.classList.toggle('input-invalid', !!errMsg);
        colInp.title = errMsg || 'Optional: map a mixed-case identifier to a lowercase local PG column name, e.g. Dev_Temperature → temperature';
      });

      root.querySelector('#tmPropsBody').addEventListener('click', (e) => {
        const delBtn = e.target.closest('.tm-row-del');
        if (!delBtn) return;
        syncRowsFromDOM(root);
        props.splice(Number(delBtn.dataset.idx), 1);
        renderPropRows(root);
      });

      root.querySelector('#tmSaveBtn').addEventListener('click', async () => {
        syncRowsFromDOM(root);
        const clean = [];
        const seen = new Set();
        const seenTargetCols = new Set();

        for (let i = 0; i < props.length; i++) {
          const row = props[i];
          if (!row.identifier && !row.name && !row.unit && !row.column_name) continue;
          if (!PROP_IDENT_RE.test(row.identifier)) {
            toast(`Row ${i + 1} identifier "${row.identifier}" is invalid (must start with a letter and contain only letters, digits, and underscores)`, 'err');
            return;
          }
          if (seen.has(row.identifier)) {
            toast(`Duplicate identifier "${row.identifier}"; please merge before saving`, 'err');
            return;
          }
          seen.add(row.identifier);

          const colName = String(row.column_name || '').trim();
          if (colName) {
            const colErr = validatePgColumnName(colName);
            if (colErr) {
              toast(`Row ${i + 1} local PG column name "${colName}" is invalid: ${colErr}`, 'err');
              const badInp = root.querySelector(`#tmPropsBody tr[data-idx="${i}"] .tm-colname`);
              if (badInp) {
                badInp.classList.add('input-invalid');
                badInp.focus();
              }
              return;
            }
          }

          let effectiveCol = '';
          if (colName) {
            effectiveCol = colName;
          } else if (PG_IDENT_RE.test(row.identifier) && !RESERVED_SYS_KEYS.has(row.identifier)) {
            effectiveCol = row.identifier;
          }
          if (effectiveCol) {
            if (seenTargetCols.has(effectiveCol)) {
              toast(`Row ${i + 1} target local PG column name "${effectiveCol}" conflicts with another property; please adjust before saving`, 'err');
              return;
            }
            seenTargetCols.add(effectiveCol);
          }

          const item = {
            identifier: row.identifier,
            name: row.name || row.identifier,
            data_type: normalizePropTypeJS(row.data_type),
            unit: row.unit || '',
            access_mode: row.access_mode || 'rw',
            description: row.description || ''
          };
          if (colName) {
            item.column_name = colName;
          }
          clean.push(item);
        }

        try {
          const res = await api('/api/v1/admin/products/' + encodeURIComponent(pid) + '/properties', {
            method: 'PUT',
            body: { properties: clean }
          });
          toast('Thing Model saved', 'ok');
          showSyncWarnings(res && res.sync_warnings);
          closeModal();
          await loadProducts();
        } catch (err) { toast(formatApiError(err, 'Save failed'), 'err'); }
      });
    }, true);
  }

  function openProductSchemaModal(pid) {
    const p = state.products.find((x) => x.id === pid);
    if (!p) return;

    const canPromote = !!p.local_pg_enabled || (state.overview && state.overview.storage_mode === 'legacy_pg_primary');
    const fixed = p.fixed_columns || [];
    const cands = p.candidate_fields || [];
    const fixedHtml = fixed.length
      ? '<div class="col-pills-wrap">' + fixed.map((c) => {
          const srcTag = c.source_field && c.source_field !== c.name ? ` ← ${c.source_field}` : '';
          return `<span class="col-chip">${esc(c.name)}${esc(srcTag)} : ${esc(c.type)}${c.unit ? ' (' + esc(c.unit) + ')' : ''}</span>`;
        }).join('') + '</div>'
      : '<span class="muted">No fixed columns yet (all reported metrics are stored in extra JSONB; lowercase-compliant Thing Model properties, properties mapped to a PG column_name, or manually promoted columns automatically become typed columns)</span>';

    const candHtml = cands.length
      ? '<div class="candidate-wrap">' + cands.map((cf) => `
          <span class="candidate-chip">
            <span>${esc(cf.name)} (${esc(cf.inferred_type)}, ${fmtNum(cf.seen_count)}×)</span>
            ${canPromote
              ? `<button type="button" class="promote-link-btn modal-promote-btn" data-pid="${esc(p.id)}" data-col="${esc(cf.name)}" data-type="${esc(cf.inferred_type)}" data-unit="${esc(cf.unit || '')}">Promote Column</button>`
              : '<span class="muted" style="font-size:11px;">(Read-only)</span>'}
          </span>
        `).join('') + '</div>'
      : '<span class="badge ok">No pending candidate fields</span>';

    const qTable = quotePgIdent(p.table_name);
    const qView = quotePgIdent(p.view_name);
    const fixedLines = fixed.map((c) => {
      const srcNote = c.source_field && c.source_field !== c.name ? `source: ${c.source_field}, ` : '';
      return `  ${quotePgIdent(c.name)} ${c.type}, -- ${srcNote}unit: ${c.unit || '-'}`;
    });
    const viewCols = ['id', 'device_id', 'device_ts', 'recv_ts', 'protocol', 'dedup_key']
      .concat(fixed.map((c) => c.name))
      .concat(['extra'])
      .map(quotePgIdent);
    const sql = `-- Lock-free business wide table (${p.table_name})\n` +
      `CREATE TABLE IF NOT EXISTS ${qTable} (\n` +
      `  "id" BIGSERIAL,\n` +
      `  "device_id" VARCHAR(64) NOT NULL,\n` +
      `  "device_ts" TIMESTAMPTZ NOT NULL,\n` +
      `  "recv_ts" TIMESTAMPTZ NOT NULL DEFAULT NOW(),\n` +
      `  "protocol" VARCHAR(32) NOT NULL,\n` +
      `  "dedup_key" VARCHAR(64) NOT NULL,\n` +
      (fixedLines.length ? fixedLines.join('\n') + '\n' : '') +
      `  "extra" JSONB NOT NULL DEFAULT '{}'::jsonb,\n` +
      `  PRIMARY KEY ("id", "device_ts"),\n` +
      `  UNIQUE ("dedup_key", "device_ts")\n` +
      `);\n\n` +
      `-- Downstream read-only view (${p.view_name}, granted SELECT to iot_reader)\n` +
      `CREATE OR REPLACE VIEW ${qView} AS\n` +
      `SELECT ${viewCols.join(', ')}\nFROM ${qTable};`;

    const readonlyBannerHTML = !canPromote
      ? `<div class="alert-banner info" style="margin-bottom:12px;"><div class="alert-banner-left">${SVG.info}<span>Local PG history storage is disabled for product "${esc(p.name)}". This wide table is in read-only archive mode and column promotion DDL is disabled; re-enable it under "Products" first to promote columns.</span></div></div>`
      : '';

    openModal('Wide Table Schema & Lock-Free Evolution · ' + p.name, `
      ${readonlyBannerHTML}
      <div class="kv-list" style="margin-bottom:14px;">
        <div class="kv-row"><span>Product ID</span><code>${esc(p.id)}</code></div>
        <div class="kv-row"><span>Wide Table / Read-Only View</span><span><code>${esc(p.table_name)}</code> / <code>${esc(p.view_name)}</code></span></div>
      </div>
      <div class="form-group">
        <label>Fixed Typed Columns</label>
        ${fixedHtml}
      </div>
      <div class="form-group">
        <div style="display:flex;justify-content:space-between;align-items:center;">
          <label>JSONB Candidate Extension Fields (supports lock_timeout=2s lock-free promotion)</label>
          <button type="button" class="btn btn-secondary btn-xs" id="modalManualPromoteBtn" ${canPromote ? '' : 'disabled title="Local PG storage disabled; column promotion is not allowed"'}>+ Manual Promote</button>
        </div>
        <div style="margin-top:6px;">${candHtml}</div>
      </div>
      <div class="form-group">
        <label>Wide Table &amp; Read-Only View SQL Preview</label>
        ${codeBlockHTML(sql)}
      </div>
      <div class="modal-footer"><button type="button" class="btn btn-primary" onclick="document.getElementById('modalCloseBtn').click()">Close</button></div>
    `, (root) => {
      const manualBtn = root.querySelector('#modalManualPromoteBtn');
      if (manualBtn && canPromote) {
        manualBtn.addEventListener('click', () => {
          openPromoteModal(p.id, '', 'DOUBLE PRECISION', '');
        });
      }
      if (canPromote) {
        root.querySelectorAll('.modal-promote-btn').forEach((btn) => {
          btn.addEventListener('click', () => {
            openPromoteModal(btn.dataset.pid, btn.dataset.col, btn.dataset.type, btn.dataset.unit);
          });
        });
      }
    }, true);
  }

  function openPromoteModal(pid, colName, colType, unit) {
    openModal('Promote JSONB Candidate Field to Typed Column', `
      <form id="promoteForm">
        <p class="muted" style="margin-bottom:12px;">Executes <code>SET LOCAL lock_timeout = '2s'</code> inside a transaction, adds a typed column to the wide table, and refreshes the <code>v_*</code> read-only view. <strong>Subsequent reports</strong> will automatically write to the dedicated column, while existing rows remain in <code>extra JSONB</code> (lock-free and compatible with compressed TimescaleDB hypertables).</p>
        <div class="form-group">
          <label>Target Product</label>
          <input type="text" name="product_id" value="${esc(pid)}" readonly />
        </div>
        <div class="form-row">
          <div class="form-group">
            <label>Column Name (lowercase letters/digits/underscores)</label>
            <input type="text" name="column_name" value="${esc(colName || '')}" required pattern="[a-z][a-z0-9_]{0,62}" />
          </div>
          <div class="form-group">
            <label>Data Type</label>
            <select name="column_type">
              <option value="DOUBLE PRECISION" ${colType === 'DOUBLE PRECISION' ? 'selected' : ''}>Double (DOUBLE PRECISION)</option>
              <option value="BIGINT" ${colType === 'BIGINT' ? 'selected' : ''}>Integer (BIGINT)</option>
              <option value="TEXT" ${colType === 'TEXT' ? 'selected' : ''}>Text (TEXT)</option>
              <option value="BOOLEAN" ${colType === 'BOOLEAN' ? 'selected' : ''}>Boolean (BOOLEAN)</option>
            </select>
          </div>
        </div>
        <div class="form-group">
          <label>Unit</label>
          <input type="text" name="unit" value="${esc(unit || '')}" placeholder="e.g. °C / % / V" />
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Confirm Promote (lock_timeout=2s)</button>
        </div>
      </form>
    `, (root) => {
      root.querySelector('#promoteForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        try {
          await api('/api/v1/admin/products/' + encodeURIComponent(pid) + '/promote-column', {
            method: 'POST',
            body: {
              column_name: fd.get('column_name'),
              column_type: fd.get('column_type'),
              unit: fd.get('unit')
            }
          });
          toast('Field promoted to typed column and read-only view refreshed', 'ok');
          closeModal();
          await loadProducts();
        } catch (err) { toast(formatApiError(err, 'Column promotion failed'), 'err'); }
      });
    });
  }

  function initProducts() {
    document.getElementById('newProductBtn').addEventListener('click', openNewProductModal);
    document.getElementById('productSelectAll').addEventListener('change', (e) => {
      const checked = e.target.checked;
      e.target.indeterminate = false;
      document.querySelectorAll('#productsTableBody .prod-check:not(:disabled)').forEach((cb) => {
        cb.checked = checked;
        if (checked) state.selectedProducts.add(cb.dataset.pid);
        else state.selectedProducts.delete(cb.dataset.pid);
      });
      updateBatchProductButton();
    });

    document.getElementById('batchDeleteProductsBtn').addEventListener('click', () => {
      const ids = Array.from(state.selectedProducts).filter((id) => id !== 'device_telemetry');
      if (!ids.length) return;
      let hasDevices = false;
      const items = ids.map((id) => {
        const p = state.products.find((x) => x.id === id);
        const cnt = getProductDeviceCount(p || { id });
        if (cnt > 0) hasDevices = true;
        const base = p ? `${p.name} (${id})` : id;
        return cnt > 0 ? `${base} · ${cnt} device(s)` : base;
      });
      const warning = hasDevices
        ? 'Some selected products still have devices and will be rejected. Deleting empty products does not drop historical wide tables, but removes associated activation credentials and product-specific forwarding rules.'
        : 'Deleting products does not drop existing historical wide tables, but removes associated activation credentials and product-specific forwarding rules.';
      openConfirmModal({
        title: 'Batch Delete Products',
        message: `Delete the following ${ids.length} product(s)?`,
        items,
        warning,
        confirmText: `Confirm Delete (${ids.length})`,
        danger: true,
        onConfirm: async () => {
          const res = await api('/api/v1/admin/products/batch-delete', {
            method: 'POST',
            body: { ids }
          });
          applyBatchDeleteResult(res, ids, state.selectedProducts, 'products');
          await Promise.all([H.loadOverview(), loadProducts(), H.loadRoutes()]);
        }
      });
    });

    document.getElementById('productsTableBody').addEventListener('click', (e) => {
      const cb = e.target.closest('.prod-check');
      if (cb) {
        if (cb.checked) state.selectedProducts.add(cb.dataset.pid);
        else state.selectedProducts.delete(cb.dataset.pid);
        syncProductSelectAllCheckbox();
        updateBatchProductButton();
        return;
      }
      const editBtn = e.target.closest('.prod-edit-btn');
      if (editBtn) {
        openEditProductModal(editBtn.dataset.pid);
        return;
      }
      const devBtn = e.target.closest('.prod-devices-btn');
      if (devBtn) {
        document.getElementById('deviceSearchInput').value = devBtn.dataset.pid;
        state.activeGroupFilter = '__all__';
        state.devicePage = 1;
        if (typeof H.switchDevTab === 'function') H.switchDevTab('list');
        window.switchTab('devices');
        return;
      }
      const modelBtn = e.target.closest('.prod-model-btn');
      if (modelBtn) {
        openThingModelModal(modelBtn.dataset.pid);
        return;
      }
      const delBtn = e.target.closest('.prod-del-btn');
      if (delBtn && !delBtn.disabled) {
        const pid = delBtn.dataset.pid;
        const p = state.products.find((x) => x.id === pid);
        if (!p || p.id === 'device_telemetry') return;
        const cnt = getProductDeviceCount(p);
        if (cnt > 0) {
          toast(`Product "${p.name}" still has ${cnt} device(s); delete or migrate them before deleting the product`, 'warn');
          return;
        }
        openConfirmModal({
          title: 'Delete Product',
          message: `Delete product "${p.name}" (${p.id})?`,
          items: [`${p.name} (${p.id})`],
          warning: 'Deleting a product does not drop existing historical wide tables, but removes associated activation credentials and product-specific forwarding rules.',
          confirmText: 'Confirm Delete',
          danger: true,
          onConfirm: async () => {
            await api('/api/v1/admin/products/' + encodeURIComponent(pid), { method: 'DELETE' });
            state.selectedProducts.delete(pid);
            toast('Product deleted', 'ok');
            await Promise.all([H.loadOverview(), loadProducts(), H.loadRoutes()]);
          }
        });
      }
    });
  }

  Object.assign(H, {
    validatePgTableName,
    validatePgColumnName,
    parseHuaweiThingModelJSON,
    updateProductsSummaryBadge,
    loadProducts,
    renderProducts,
    syncProductSelectAllCheckbox,
    updateBatchProductButton,
    renderProductStorageBadgeHTML,
    renderLocalPgToggleDetails,
    buildLocalPgToggleCardHTML,
    buildBusinessAckToggleCardHTML,
    openEditProductModal,
    openNewProductModal,
    openThingModelModal,
    openProductSchemaModal,
    openPromoteModal,
    initProducts
  });
})();
