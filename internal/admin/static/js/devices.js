/* IoT-Hub Ops Console — Tab 3: Devices, Groups, Pagination, Shadow Drawer, Onboarding Plan, Claim Tokens & Certs */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});
  const {
    state, PAGE_SIZE, SVG, RESERVED_SYS_KEYS, PROP_IDENT_RE,
    api, esc, fmtTime, fmtNum, toast, showSyncWarnings, formatApiError,
    copyText, codeBlockHTML, inlineCopyValHTML, strToUpperHex,
    openModal, closeModal, openConfirmModal, applyBatchDeleteResult,
    findCachedDevice, getProductById, effectiveDeviceProtocol,
    protocolDisplayName, traceStatusBadgeHTML, inferPropTypeJS
  } = H;

  async function loadGroups() {
    const res = await api('/api/v1/admin/groups');
    state.groups = res.groups || [];
    state.groupSummary = {
      ungrouped_count: res.ungrouped_count || 0,
      total_count: res.total_count || 0
    };
    renderGroupSidebar();
  }

  async function loadDevices() {
    const seq = ++state.deviceLoadSeq;
    const q = (document.getElementById('deviceSearchInput')?.value || '').trim();
    const st = document.getElementById('deviceStatusFilter')?.value || '';
    const gf = state.activeGroupFilter || '__all__';
    const qs = new URLSearchParams();
    qs.set('page', String(Math.max(1, state.devicePage || 1)));
    qs.set('page_size', String(PAGE_SIZE));
    if (q) qs.set('q', q);
    if (st) qs.set('status', st);
    if (gf && gf !== '__all__') qs.set('group_id', gf);

    const res = await api('/api/v1/admin/devices?' + qs.toString());
    if (seq !== state.deviceLoadSeq) return;
    const items = res.items || [];
    const total = res.total !== undefined ? Number(res.total) : items.length;
    const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE));
    if (res.total !== undefined && state.devicePage > totalPages) {
      state.devicePage = totalPages;
      return loadDevices();
    }
    state.devices = items;
    state.deviceTotal = total;
    state.deviceServerPaged = res.total !== undefined;
    renderDevices();
  }

  async function loadClaimTokens() {
    const res = await api('/api/v1/admin/claim-tokens');
    state.claimTokens = res.items || [];
    renderClaimTokens();
  }

  function groupNameById(gid) {
    if (!gid) return 'Ungrouped';
    const g = state.groups.find((x) => x.id === gid);
    return g ? g.name : gid;
  }

  function renderGroupSidebar() {
    const listEl = document.getElementById('groupSidebarList');
    const customHTML = state.groups.map((g) => `
      <div class="group-item ${state.activeGroupFilter === g.id ? 'active' : ''}" data-group="${esc(g.id)}">
        <span class="group-item-left">${SVG.folder}<span title="${esc(g.name)}">${esc(g.name)}</span></span>
        <span class="group-item-right">
          <span class="group-count">${fmtNum(g.device_count)}</span>
          <button type="button" class="group-del-btn" data-gid="${esc(g.id)}" title="Delete group">&times;</button>
        </span>
      </div>
    `).join('');

    listEl.innerHTML = `
      <button class="group-item ${state.activeGroupFilter === '__all__' ? 'active' : ''}" data-group="__all__">
        <span class="group-item-left">${SVG.folder}<span>All Devices</span></span>
        <span class="group-count">${fmtNum(state.groupSummary.total_count)}</span>
      </button>
      <button class="group-item ${state.activeGroupFilter === '__ungrouped__' ? 'active' : ''}" data-group="__ungrouped__">
        <span class="group-item-left">${SVG.folder}<span>Ungrouped</span></span>
        <span class="group-count">${fmtNum(state.groupSummary.ungrouped_count)}</span>
      </button>
      ${customHTML}
    `;
  }

  function statusBadge(st) {
    const map = {
      active: '<span class="badge ok">Active</span>',
      provisioned: '<span class="badge info">Pending Activation</span>',
      disabled: '<span class="badge err">Disabled</span>',
      revoked: '<span class="badge neutral">Revoked</span>'
    };
    return map[st] || `<span class="badge neutral">${esc(st)}</span>`;
  }

  function syncDeviceSelectAllCheckbox(pageItems) {
    const selectAll = document.getElementById('deviceSelectAll');
    if (!selectAll) return;
    if (!pageItems || !pageItems.length) {
      selectAll.checked = false;
      selectAll.indeterminate = false;
      selectAll.disabled = true;
      return;
    }
    selectAll.disabled = false;
    const checkedCount = pageItems.filter((d) => state.selectedDevices.has(d.id)).length;
    selectAll.checked = checkedCount === pageItems.length;
    selectAll.indeterminate = checkedCount > 0 && checkedCount < pageItems.length;
  }

  function renderDevices() {
    let pageItems;
    let totalCount;
    let totalPages;
    if (state.deviceServerPaged) {
      pageItems = state.devices;
      totalCount = Number(state.deviceTotal || 0);
      totalPages = Math.max(1, Math.ceil(totalCount / PAGE_SIZE));
      if (state.devicePage > totalPages) state.devicePage = totalPages;
      if (state.devicePage < 1) state.devicePage = 1;
    } else {
      const q = (document.getElementById('deviceSearchInput').value || '').trim().toLowerCase();
      const st = document.getElementById('deviceStatusFilter').value;
      const gf = state.activeGroupFilter;

      const filtered = state.devices.filter((d) => {
        if (gf === '__ungrouped__' && d.group_id) return false;
        if (gf !== '__all__' && gf !== '__ungrouped__' && d.group_id !== gf) return false;
        if (st && d.status !== st) return false;
        if (q && !(d.id + ' ' + d.name + ' ' + d.product_id + ' ' + (d.group_id || '')).toLowerCase().includes(q)) return false;
        return true;
      });
      totalCount = filtered.length;
      totalPages = Math.max(1, Math.ceil(totalCount / PAGE_SIZE));
      if (state.devicePage > totalPages) state.devicePage = totalPages;
      if (state.devicePage < 1) state.devicePage = 1;
      const startIdx = (state.devicePage - 1) * PAGE_SIZE;
      pageItems = filtered.slice(startIdx, startIdx + PAGE_SIZE);
    }

    const tbody = document.getElementById('devicesTableBody');
    if (!pageItems.length) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No matching devices for the current group or filter</td></tr>';
    } else {
      tbody.innerHTML = pageItems.map((d) => {
        const isDisabled = d.status === 'disabled' || d.status === 'revoked';
        const checked = state.selectedDevices.has(d.id) ? 'checked' : '';
        const effProto = effectiveDeviceProtocol(d);
        return `
          <tr>
            <td><input type="checkbox" class="dev-check" data-id="${esc(d.id)}" ${checked} /></td>
            <td>
              <code class="dev-id-cell" title="${esc(d.id)}">${esc(d.id)}</code>
              <span class="muted dev-id-cell" title="${esc(d.name || '-')}">${esc(d.name || '-')}</span>
            </td>
            <td>
              <div><span class="badge neutral">${esc(d.product_id)}</span></div>
              <div style="margin-top:3px;"><span class="badge ${d.group_id ? 'info' : 'neutral'}">${esc(groupNameById(d.group_id))}</span></div>
            </td>
            <td><span class="badge info" title="${esc(effProto)}">${esc(protocolDisplayName(effProto))}</span></td>
            <td>
              <div style="display:flex;align-items:center;gap:4px;flex-wrap:nowrap;">
                ${statusBadge(d.status)}
                ${d.online ? '<span class="badge ok">Online</span>' : '<span class="badge neutral">Offline</span>'}
              </div>
              <div class="ts-nowrap" style="margin-top:3px;">${fmtTime(d.last_seen_at)}</div>
            </td>
            <td>
              <div class="dev-actions-row">
                <button type="button" class="btn btn-primary btn-xs dev-guide-btn" data-id="${esc(d.id)}">Onboarding Plan</button>
                <button type="button" class="btn btn-secondary btn-xs dev-shadow-btn" data-id="${esc(d.id)}">Shadow / Traces</button>
                <button type="button" class="btn btn-secondary btn-xs dev-edit-btn" data-id="${esc(d.id)}">Edit</button>
                <button type="button" class="btn btn-danger btn-xs dev-del-btn" data-id="${esc(d.id)}">Delete</button>
                <div class="action-menu">
                  <button type="button" class="btn btn-secondary btn-xs dev-more-btn" data-id="${esc(d.id)}">More ▾</button>
                  <div class="action-menu-dropdown hidden">
                    <button type="button" class="action-menu-item dev-sim-jump-btn" data-id="${esc(d.id)}">Simulate Uplink</button>
                    <button type="button" class="action-menu-item dev-rotate-btn" data-id="${esc(d.id)}">Rotate Secret</button>
                    <button type="button" class="action-menu-item dev-cert-btn" data-id="${esc(d.id)}">Issue X.509 Cert</button>
                    ${isDisabled
                      ? `<button type="button" class="action-menu-item dev-status-btn" data-id="${esc(d.id)}" data-status="active">Enable Device</button>`
                      : `<button type="button" class="action-menu-item danger dev-status-btn" data-id="${esc(d.id)}" data-status="disabled">Disable & Kick</button>`
                    }
                  </div>
                </div>
              </div>
            </td>
          </tr>
        `;
      }).join('');
    }

    document.getElementById('devicesPageInfo').textContent =
      `${fmtNum(totalCount)} devices · Page ${state.devicePage} / ${totalPages}`;

    const ctrl = document.getElementById('devicesPageControls');
    if (totalPages <= 1) {
      ctrl.innerHTML = '';
    } else {
      let btns = `<button type="button" class="btn btn-secondary btn-xs dev-page-btn" data-page="${state.devicePage - 1}" ${state.devicePage <= 1 ? 'disabled' : ''}>Previous</button>`;
      for (let p = 1; p <= totalPages; p++) {
        if (totalPages > 7 && Math.abs(p - state.devicePage) > 2 && p !== 1 && p !== totalPages) {
          if (p === 2 || p === totalPages - 1) btns += '<span class="muted">...</span>';
          continue;
        }
        btns += `<button type="button" class="btn ${p === state.devicePage ? 'btn-primary' : 'btn-secondary'} btn-xs dev-page-btn" data-page="${p}">${p}</button>`;
      }
      btns += `<button type="button" class="btn btn-secondary btn-xs dev-page-btn" data-page="${state.devicePage + 1}" ${state.devicePage >= totalPages ? 'disabled' : ''}>Next</button>`;
      ctrl.innerHTML = btns;
    }

    syncDeviceSelectAllCheckbox(pageItems);
    updateBatchDeviceButtons();
  }

  function closeAllActionMenus() {
    document.querySelectorAll('.action-menu-dropdown').forEach((m) => m.classList.add('hidden'));
  }

  function updateBatchDeviceButtons() {
    const n = state.selectedDevices.size;
    const grpBtn = document.getElementById('batchGroupBtn');
    if (grpBtn) {
      grpBtn.disabled = n === 0;
      grpBtn.textContent = n > 0 ? `Move Group (${n})` : 'Move Group';
    }
    const delBtn = document.getElementById('batchDeleteDevicesBtn');
    if (delBtn) {
      delBtn.disabled = n === 0;
      delBtn.textContent = n > 0 ? `Batch Delete (${n})` : 'Batch Delete';
    }
  }

  function renderClaimTokens() {
    const tbody = document.getElementById('claimTokensTableBody');
    if (!state.claimTokens.length) {
      tbody.innerHTML = '<tr><td colspan="6" class="empty-cell">No one-time claim tokens</td></tr>';
      return;
    }
    tbody.innerHTML = state.claimTokens.map((t) => {
      const stBadge = t.status === 'unused' ? '<span class="badge ok">Unused</span>'
        : (t.status === 'claimed' ? '<span class="badge info">Claimed</span>'
        : '<span class="badge neutral">' + esc(t.status) + '</span>');
      return `
        <tr>
          <td><code>${esc(t.token_prefix)}...</code></td>
          <td>${esc(t.product_id)}</td>
          <td><code class="claim-dev-cell" title="${esc(t.device_id || '*')}">${esc(t.device_id || '*')}</code></td>
          <td>${stBadge}</td>
          <td class="ts-nowrap">${fmtTime(t.expires_at)}</td>
          <td class="ts-nowrap">${t.claimed_at ? fmtTime(t.claimed_at) + ' (' + esc(t.claimed_ip || '-') + ')' : '-'}</td>
        </tr>
      `;
    }).join('');
  }

  function openNewGroupModal() {
    openModal('New Device Group', `
      <form id="newGroupForm">
        <div class="form-row">
          <div class="form-group">
            <label>Group ID (lowercase letters/digits/hyphens/underscores)</label>
            <input type="text" name="id" required placeholder="e.g. workshop_a" pattern="[a-z0-9][a-z0-9_-]{1,48}" />
          </div>
          <div class="form-group">
            <label>Group Name</label>
            <input type="text" name="name" required placeholder="e.g. Workshop A" />
          </div>
        </div>
        <div class="form-group">
          <label>Description</label>
          <input type="text" name="description" placeholder="Area or production line notes" />
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Create Group</button>
        </div>
      </form>
    `, (root) => {
      root.querySelector('#newGroupForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        try {
          await api('/api/v1/admin/groups', {
            method: 'POST',
            body: { id: fd.get('id'), name: fd.get('name'), description: fd.get('description') }
          });
          toast('Group created successfully', 'ok');
          closeModal();
          await loadGroups();
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  function openBatchGroupModal() {
    const ids = Array.from(state.selectedDevices);
    const groupOpts = '<option value="">Remove from group (set as Ungrouped)</option>' +
      state.groups.map((g) => `<option value="${esc(g.id)}">${esc(g.name)} (${esc(g.id)})</option>`).join('');
    openModal('Batch Move Devices to Group', `
      <form id="batchGroupForm">
        <p class="muted" style="margin-bottom:12px;">Selected <strong>${ids.length}</strong> device(s): <code>${esc(ids.join(', '))}</code></p>
        <div class="form-group">
          <label>Target Group</label>
          <select name="group_id">${groupOpts}</select>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Confirm Move</button>
        </div>
      </form>
    `, (root) => {
      root.querySelector('#batchGroupForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        try {
          await api('/api/v1/admin/devices/batch-group', {
            method: 'POST',
            body: { device_ids: ids, group_id: fd.get('group_id') }
          });
          state.selectedDevices.clear();
          toast('Device groups updated', 'ok');
          closeModal();
          await Promise.all([loadGroups(), loadDevices()]);
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  function renderProtoInheritBox(boxEl, productId, hintText, fallbackProto) {
    if (!boxEl) return;
    const prod = getProductById(productId);
    const code = (prod && prod.default_codec) || fallbackProto || 'mqtt_std';
    const name = protocolDisplayName(code);
    boxEl.innerHTML = `
      <div class="proto-inherit-main">
        <span class="badge info">${esc(name)}</span>
        <code>${esc(code)}</code>
      </div>
      <div class="proto-inherit-hint">${esc(hintText)}</div>
    `;
  }

  function openNewDeviceModal() {
    const prodOpts = state.products.map((p) => `<option value="${esc(p.id)}">${esc(p.name)} (${esc(p.id)})</option>`).join('');
    const defaultGid = (state.activeGroupFilter !== '__all__' && state.activeGroupFilter !== '__ungrouped__') ? state.activeGroupFilter : '';
    const groupOpts = '<option value="">Ungrouped</option>' +
      state.groups.map((g) => `<option value="${esc(g.id)}" ${g.id === defaultGid ? 'selected' : ''}>${esc(g.name)}</option>`).join('');

    openModal('Register New Device (Per-Device Secret)', `
      <form id="newDeviceForm">
        <div class="form-row">
          <div class="form-group">
            <label>Device ID (device_id)</label>
            <input type="text" name="id" required placeholder="e.g. dtu-001" />
          </div>
          <div class="form-group">
            <label>Device Name</label>
            <input type="text" name="name" placeholder="e.g. Workshop 1 Temp/Humidity DTU" />
          </div>
        </div>
        <div class="form-row">
          <div class="form-group">
            <label>Product</label>
            <select name="product_id">${prodOpts}</select>
          </div>
          <div class="form-group">
            <label>Group</label>
            <select name="group_id">${groupOpts}</select>
          </div>
        </div>
        <div class="form-row">
          <div class="form-group">
            <label>Protocol (inherited from product)</label>
            <div class="proto-inherit-box" id="newDevProtoDisplay"></div>
          </div>
          <div class="form-group">
            <label>Initial DeviceSecret (leave blank to auto-generate 32-char secret)</label>
            <input type="text" name="secret" placeholder="Leave blank to auto-generate" />
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Save Device</button>
        </div>
      </form>
    `, (root) => {
      const prodSel = root.querySelector('select[name="product_id"]');
      const protoBox = root.querySelector('#newDevProtoDisplay');
      const syncProtoFromProduct = () => {
        renderProtoInheritBox(
          protoBox,
          prodSel ? prodSel.value : '',
          'No manual selection needed; onboarding plan is generated from the product protocol after saving',
          'mqtt_std'
        );
      };
      syncProtoFromProduct();
      if (prodSel) {
        prodSel.addEventListener('change', syncProtoFromProduct);
      }
      root.querySelector('#newDeviceForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        const rawId = String(fd.get('id') || '').trim();
        const manualSecret = String(fd.get('secret') || '').trim();
        try {
          const res = await api('/api/v1/admin/devices', {
            method: 'POST',
            body: {
              id: rawId,
              name: String(fd.get('name') || '').trim(),
              product_id: fd.get('product_id'),
              group_id: fd.get('group_id'),
              secret: manualSecret
            }
          });
          toast('Device registered successfully', 'ok');
          const devIdVal = (res.device && res.device.id) ? res.device.id : rawId;
          await Promise.all([H.loadOverview(), loadGroups(), loadDevices()]);
          await openOnboardingPlanModal(devIdVal, {
            justCreated: true,
            fallbackSecret: res.device_secret || manualSecret
          });
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  function openEditDeviceModal(deviceId) {
    const dev = findCachedDevice(deviceId);
    if (!dev) { toast('Device not found', 'err'); return; }
    const hasProd = state.products.some((p) => p.id === dev.product_id);
    const prodOpts = (hasProd ? '' : `<option value="${esc(dev.product_id)}" selected>${esc(dev.product_id)}</option>`) +
      state.products.map((p) => `<option value="${esc(p.id)}" ${p.id === dev.product_id ? 'selected' : ''}>${esc(p.name)} (${esc(p.id)})</option>`).join('');
    const hasGroup = !dev.group_id || state.groups.some((g) => g.id === dev.group_id);
    const groupOpts = '<option value="">Ungrouped</option>' +
      (hasGroup ? '' : `<option value="${esc(dev.group_id)}" selected>${esc(dev.group_id)}</option>`) +
      state.groups.map((g) => `<option value="${esc(g.id)}" ${g.id === dev.group_id ? 'selected' : ''}>${esc(g.name)}</option>`).join('');

    openModal('Edit Device · ' + dev.id, `
      <form id="editDeviceForm">
        <div class="form-row">
          <div class="form-group">
            <label>Device ID (device_id)</label>
            <input type="text" name="id" value="${esc(dev.id)}" readonly />
          </div>
          <div class="form-group">
            <label>Device Name</label>
            <input type="text" name="name" value="${esc(dev.name || '')}" placeholder="e.g. Workshop 1 Temp/Humidity DTU" />
          </div>
        </div>
        <div class="form-row">
          <div class="form-group">
            <label>Product</label>
            <select name="product_id">${prodOpts}</select>
          </div>
          <div class="form-group">
            <label>Group</label>
            <select name="group_id">${groupOpts}</select>
          </div>
        </div>
        <div class="form-row">
          <div class="form-group">
            <label>Protocol (inherited from product)</label>
            <div class="proto-inherit-box" id="editDevProtoDisplay"></div>
          </div>
          <div class="form-group">
            <label>ProductKey (optional)</label>
            <input type="text" name="product_key" value="${esc(dev.product_key || '')}" placeholder="Optional for Aliyun / OneNET / Tencent Cloud protocols" />
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Save Changes</button>
        </div>
      </form>
    `, (root) => {
      const prodSel = root.querySelector('select[name="product_id"]');
      const protoBox = root.querySelector('#editDevProtoDisplay');
      const syncEditProto = () => {
        renderProtoInheritBox(
          protoBox,
          prodSel ? prodSel.value : dev.product_id,
          'Automatically follows the product protocol and syncs when saved after changing products',
          dev.protocol || 'mqtt_std'
        );
      };
      syncEditProto();
      if (prodSel) {
        prodSel.addEventListener('change', syncEditProto);
      }
      root.querySelector('#editDeviceForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        try {
          await api('/api/v1/admin/devices/' + encodeURIComponent(deviceId), {
            method: 'PUT',
            body: {
              name: String(fd.get('name') || '').trim(),
              product_id: fd.get('product_id'),
              group_id: fd.get('group_id'),
              product_key: String(fd.get('product_key') || '').trim()
            }
          });
          toast('Device updated successfully', 'ok');
          closeModal();
          await Promise.all([H.loadOverview(), loadGroups(), loadDevices()]);
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  function buildSampleFieldsFallback(prod) {
    const out = {};
    if (prod && Array.isArray(prod.properties) && prod.properties.length) {
      prod.properties.forEach((pr, idx) => {
        if (!pr || !pr.identifier) return;
        if (pr.data_type === 'bool') out[pr.identifier] = true;
        else if (pr.data_type === 'string') out[pr.identifier] = 'ok';
        else if (pr.data_type === 'int') out[pr.identifier] = 100 + idx;
        else out[pr.identifier] = Number((25.6 + idx * 1.2).toFixed(2));
      });
    } else if (prod && Array.isArray(prod.fixed_columns) && prod.fixed_columns.length) {
      prod.fixed_columns.forEach((c, idx) => {
        if (!c || !c.name) return;
        if (c.type === 'BOOLEAN') out[c.name] = true;
        else if (c.type === 'TEXT') out[c.name] = 'ok';
        else if (c.type === 'BIGINT') out[c.name] = 100 + idx;
        else out[c.name] = Number((25.6 + idx * 1.2).toFixed(2));
      });
    }
    if (Object.keys(out).length === 0) {
      out.temp = 25.6;
      out.humidity = 58.2;
    }
    return out;
  }

  function normalizeOnboardingGuideData(apiData, deviceId, opts) {
    opts = opts || {};
    const localDev = findCachedDevice(deviceId) || { id: deviceId, product_id: 'device_telemetry', protocol: 'mqtt_std' };
    const dev = (apiData && apiData.device) ? apiData.device : localDev;
    const prod = (apiData && apiData.product)
      ? apiData.product
      : (getProductById(dev.product_id) || {
        id: dev.product_id || 'device_telemetry',
        name: dev.product_id || 'Default Product',
        default_codec: dev.protocol || 'mqtt_std',
        properties: []
      });
    const proto = String((apiData && apiData.protocol) || (prod && prod.default_codec) || dev.protocol || 'mqtt_std').trim() || 'mqtt_std';
    const secret = String((apiData && apiData.device_secret) || opts.fallbackSecret || '');
    const host = String((apiData && apiData.server_host) || window.location.hostname || '127.0.0.1');
    const ports = Object.assign({
      mqtt: '1883',
      mqtt_tls: '8883',
      mqtt_ws: '8083',
      http: '8090',
      https: '8443',
      tcp: '9001',
      tcp_tls: '9443',
      udp: '9002',
      jt808: '6207',
      ntrip: '2101'
    }, (apiData && apiData.ports) || {});

    const secretForCmd = secret || '<DeviceSecret>';
    const rawDerived = (apiData && apiData.derived) || {};
    const tcpRegText = rawDerived.tcp_reg_text || (`REG:${dev.id}:${secretForCmd}`);
    const tcpRegHex = rawDerived.tcp_reg_hex || strToUpperHex(tcpRegText);
    const hwTs = rawDerived.huawei_timestamp || '2026120810';
    const aliPk = rawDerived.aliyun_product_key || dev.product_key || 'pk_default';
    const aliTs = rawDerived.aliyun_timestamp || '1700000000';
    const txPk = rawDerived.txiot_product_key || dev.product_key || prod.id || 'default';
    const txUser = rawDerived.txiot_username || (`${txPk}${dev.id};12010126;12345;1893456000`);
    let ntripBasic = rawDerived.ntrip_basic_auth || '';
    if (!ntripBasic) {
      if (secret) {
        try { ntripBasic = btoa(unescape(encodeURIComponent(`${dev.id}:${secret}`))); } catch (_) { ntripBasic = ''; }
      }
      if (!ntripBasic) ntripBasic = '<Base64(device_id:device_secret)>';
    }

    const derived = {
      tcp_reg_text: tcpRegText,
      tcp_reg_hex: tcpRegHex,
      tcp_hb_text: rawDerived.tcp_hb_text || 'www.usr.cn',
      tcp_hb_hex: rawDerived.tcp_hb_hex || '7777772E7573722E636E',
      huawei_timestamp: hwTs,
      huawei_client_id: rawDerived.huawei_client_id || (`${dev.id}_0_0_${hwTs}`),
      huawei_password_hmac: rawDerived.huawei_password_hmac || '',
      aliyun_product_key: aliPk,
      aliyun_timestamp: aliTs,
      aliyun_client_id: rawDerived.aliyun_client_id || (`${dev.id}|securemode=3,signmethod=hmacsha256,timestamp=${aliTs}|`),
      aliyun_username: rawDerived.aliyun_username || (`${dev.id}&${aliPk}`),
      aliyun_password_hmac: rawDerived.aliyun_password_hmac || '',
      txiot_product_key: txPk,
      txiot_client_id: rawDerived.txiot_client_id || (`${txPk}${dev.id}`),
      txiot_username: txUser,
      txiot_password_hmac: rawDerived.txiot_password_hmac || '',
      ntrip_basic_auth: ntripBasic
    };

    const apiSample = apiData && apiData.sample_fields && typeof apiData.sample_fields === 'object' ? apiData.sample_fields : null;
    const sampleFields = (apiSample && Object.keys(apiSample).length > 0) ? apiSample : buildSampleFieldsFallback(prod);

    return {
      device: dev,
      product: prod,
      protocol: proto,
      device_secret: secret,
      server_host: host,
      ports,
      derived,
      sample_fields: sampleFields
    };
  }

  function protocolPortSummary(proto, ports) {
    const p = String(proto || 'mqtt_std').toLowerCase();
    if (p === 'tcp_client' || p === 'tcp' || p === 'developlink-new-tcp') {
      return `${ports.tcp || '9001'} (TCP Passthrough)`;
    }
    if (p === 'udp_client' || p === 'udp') {
      return `${ports.udp || '9002'} (UDP)`;
    }
    if (p === 'http' || p === 'https') {
      return `${ports.http || '8090'} (HTTP) / ${ports.https || '8443'} (HTTPS)`;
    }
    if (p === 'jt808') {
      return `${ports.jt808 || '6207'} (TCP Binary)`;
    }
    if (p === 'ntrip') {
      return `${ports.ntrip || '2101'} (TCP NTRIP)`;
    }
    if (p === 'opcua') {
      return `${ports.mqtt || '1883'} (MQTT Northbound) / TLS :${ports.mqtt_tls || '8883'}`;
    }
    return `${ports.mqtt || '1883'} (MQTT) / TLS :${ports.mqtt_tls || '8883'}`;
  }

  function buildMqttPlanSection(cfg) {
    const {
      protoTitle, host, mqttPort, mqttTlsPort, mqttWsPort,
      clientId, username, password, passwordExtra, topic,
      samplePayloadStr, stepNotes, extraNotice
    } = cfg;
    const mosquittoCmd = `mosquitto_pub -h ${host} -p ${mqttPort} \\\n  -i "${clientId}" \\\n  -u "${username}" \\\n  -P "${password}" \\\n  -t "${topic}" \\\n  -m '${samplePayloadStr}'`;

    const html = `
      <div class="plan-section">
        <div class="plan-section-title">
          <span>Option A: ${esc(protoTitle)} Connection Credentials & Device/DTU Setup Steps</span>
          <span class="badge info">MQTT :${esc(mqttPort)} / TLS :${esc(mqttTlsPort)}</span>
        </div>
        <ol class="plan-steps">
          <li><strong>Host & Port</strong>: Set host to ${inlineCopyValHTML(host)}, TCP port to ${inlineCopyValHTML(mqttPort)} (TLS port ${inlineCopyValHTML(mqttTlsPort)}, WebSocket port ${inlineCopyValHTML(mqttWsPort || '8083')}).</li>
          <li><strong>ClientID</strong>: Set to ${inlineCopyValHTML(clientId)}.</li>
          <li><strong>Username</strong>: Set to ${inlineCopyValHTML(username)}.</li>
          <li><strong>Password (Secret/Signature)</strong>: Set to ${inlineCopyValHTML(password)}${passwordExtra ? `; ${passwordExtra}` : ''}.</li>
          <li><strong>Publish Topic (Telemetry Uplink)</strong>: Set to ${inlineCopyValHTML(topic)}, QoS <code>0</code> or <code>1</code>, recommended KeepAlive <code>30~60</code> seconds.</li>
          ${stepNotes ? `<li>${stepNotes}</li>` : ''}
        </ol>
        ${extraNotice ? `<div class="muted" style="margin-top:8px;">${extraNotice}</div>` : ''}
      </div>
      <div class="plan-section">
        <div class="plan-section-title">
          <span>Option B: Standard Thing-Model Payload & Verification Command</span>
          <span class="badge ok">Ready to Copy</span>
        </div>
        <p class="muted" style="margin:0 0 8px;">The payload below is generated automatically from the product's thing model:</p>
        ${codeBlockHTML(samplePayloadStr)}
        <p class="muted" style="margin:10px 0 8px;">Run <code>mosquitto_pub</code> in a terminal to simulate authentication and uplink reporting (with per-device anti-spoofing ACL enabled, only this device ID is permitted):</p>
        ${codeBlockHTML(mosquittoCmd)}
      </div>
    `;

    const markdown = [
      `## Option A: ${protoTitle} Connection Credentials & Setup Steps`,
      `- Server Host: \`${host}\` (MQTT port \`${mqttPort}\` / TLS \`${mqttTlsPort}\` / WS \`${mqttWsPort || '8083'}\`)`,
      `- ClientID: \`${clientId}\``,
      `- Username: \`${username}\``,
      `- Password: \`${password}\``,
      `- Publish Topic: \`${topic}\``,
      '',
      `## Option B: Standard Payload & Verification Command`,
      '```json',
      samplePayloadStr,
      '```',
      '',
      '```bash',
      mosquittoCmd,
      '```'
    ].join('\n');

    return { html, markdown };
  }

  function buildDetailedOnboardingPlan(guideData) {
    const dev = guideData.device || {};
    const prod = guideData.product || {};
    const proto = String(guideData.protocol || 'mqtt_std').toLowerCase();
    const id = dev.id || '<device_id>';
    const prodId = prod.id || dev.product_id || 'device_telemetry';
    const prodName = prod.name || prodId;
    const host = guideData.server_host || '127.0.0.1';
    const ports = guideData.ports || {};
    const d = guideData.derived || {};
    const secret = guideData.device_secret || '';
    const secretDisplay = secret || '<DeviceSecret>';
    const sampleFields = guideData.sample_fields || { temp: 25.6, humidity: 58.2 };
    const sampleJSON = JSON.stringify(sampleFields);
    const samplePrettyJSON = JSON.stringify(sampleFields, null, 2);
    const mqttPort = ports.mqtt || '1883';
    const mqttTlsPort = ports.mqtt_tls || '8883';
    const mqttWsPort = ports.mqtt_ws || '8083';

    const headerMd = [
      `# Device Onboarding Plan · ${id}`,
      `- Device ID: \`${id}\``,
      `- Product: ${prodName} (\`${prodId}\`)`,
      `- Protocol: ${protocolDisplayName(proto)} (\`${proto}\`)`,
      `- Server Host: \`${host}\``,
      `- Service Port: \`${protocolPortSummary(proto, ports)}\``,
      `- DeviceSecret: \`${secretDisplay}\``,
      ''
    ].join('\n');

    // 1. TCP Client / DevelopLink-NEW-TCP
    if (proto === 'tcp_client' || proto === 'tcp' || proto === 'developlink-new-tcp') {
      const tcpPort = ports.tcp || '9001';
      const regText = d.tcp_reg_text || (`REG:${id}:${secretDisplay}`);
      const regHex = d.tcp_reg_hex || strToUpperHex(regText);
      const hbText = d.tcp_hb_text || 'www.usr.cn';
      const hbHex = d.tcp_hb_hex || '7777772E7573722E636E';
      const atCommands = [
        'AT+WKMOD=NET',
        'AT+SOCKAEN=ON',
        `AT+SOCKA=TCP,${host},${tcpPort}`,
        'AT+SOCKASL=LONG',
        'AT+REGEN=ON',
        'AT+REGTP=USER',
        'AT+REGSND=LINK',
        `AT+REGDT=${regHex}`,
        'AT+HEARTEN=ON',
        'AT+HEARTTM=30',
        'AT+HEARTTP=NET',
        `AT+HEARTDT=${hbHex}`,
        'AT+S'
      ].join('\n');

      const pyScript = [
        'import socket, time',
        '',
        `HOST, PORT = "${host}", ${Number(tcpPort) || 9001}`,
        `REG_FRAME = b"${regText}\\n"`,
        `DATA_FRAME = b'${sampleJSON}\\n'`,
        '',
        'with socket.create_connection((HOST, PORT), timeout=10) as s:',
        '    s.sendall(REG_FRAME)',
        '    print("REG reply:", s.recv(1024).decode().strip())   # Expected: REG_OK',
        '    s.sendall(DATA_FRAME)',
        '    print("DATA reply:", s.recv(1024).decode().strip())  # Expected: OK',
        '    time.sleep(1)',
        `    s.sendall(b"${hbText}\\n")`,
        '    print("HB reply:", s.recv(1024).decode().strip())    # Expected: OK'
      ].join('\n');

      const html = `
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option A: Configure via USR Setup Software / DTU Config Tool UI</span>
            <span class="badge info">TCP Persistent Passthrough · :${esc(tcpPort)}</span>
          </div>
          <ol class="plan-steps">
            <li><strong>Connect via Serial & Read Params</strong>: Connect the DTU to your PC with a USB-to-RS485/RS232 adapter, open the config tool, select and open the serial port -> click <strong>"Enter Config Mode"</strong> -> click <strong>"Read Current Parameters"</strong>.</li>
            <li><strong>Work Mode</strong>: Select <strong>"Network Passthrough Mode"</strong> (NET).</li>
            <li><strong>Server A Connection (Enable)</strong>:
              <ul class="plan-sublist">
                <li>Server Host / Domain: ${inlineCopyValHTML(host)}</li>
                <li>Server Port: ${inlineCopyValHTML(tcpPort)}</li>
                <li>Connection Type: Select <strong>TCP, Long Connection</strong> (CLIENT / LONG)</li>
              </ul>
            </li>
            <li><strong>Enable Registration Packet (Required)</strong>:
              <ul class="plan-sublist">
                <li>Send Mode: <strong>Send once when connected to server</strong></li>
                <li>Data Type: <strong>Custom Data</strong></li>
                <li>Custom Data (choose one):
                  <br/>• <strong>If Hex is unchecked</strong>: enter ${inlineCopyValHTML(regText)}
                  <br/>• <strong>If Hex is checked</strong> (recommended to avoid space/newline truncation): enter uppercase hex ${inlineCopyValHTML(regHex)}
                </li>
              </ul>
            </li>
            <li><strong>Enable Heartbeat Packet (Recommended, keep defaults)</strong>:
              <ul class="plan-sublist">
                <li>Interval: <code>30</code> seconds; Send Mode: <strong>Send heartbeat to server</strong></li>
                <li>Content: Keep default ${inlineCopyValHTML(hbText)} (Hex: ${inlineCopyValHTML(hbHex)}). Natively recognized by the platform (<code>PING</code> / <code>HB</code> are also accepted).</li>
              </ul>
            </li>
            <li><strong>Save & Verify Serial Reply</strong>: Click <strong>"Save All Parameters"</strong>. After the module restarts and connects, the serial monitor will receive <code>REG_OK</code>; each subsequent heartbeat will receive <code>OK</code>.</li>
          </ol>
        </div>

        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option B: Configure Directly via AT Commands</span>
            <span class="badge ok">Copy & Paste Ready</span>
          </div>
          <p class="muted" style="margin:0 0 8px;">After entering AT command mode over serial, send the following commands in order (<code>AT+S</code> saves and reboots):</p>
          ${codeBlockHTML(atCommands)}
        </div>

        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option C: Sample Telemetry Payload, Python Test Script & Reply Codes</span>
            <span class="badge neutral">Generated from Thing Model</span>
          </div>
          <p class="muted" style="margin:0 0 6px;">Once registered, send the following single-line JSON from your serial device/PLC (terminated with <code>\\n</code> or as a single packet):</p>
          ${codeBlockHTML(sampleJSON)}
          <p class="muted" style="margin:10px 0 6px;">Python socket verification script (test registration, telemetry uplink, and heartbeat locally):</p>
          ${codeBlockHTML(pyScript)}
          <ul class="plan-sublist" style="margin-top:10px;">
            <li><code>REG_OK</code>: Initial <code>REG:&lt;id&gt;:&lt;secret&gt;</code> frame authenticated; connection is bound to this device identity.</li>
            <li><code>OK</code>: Heartbeat acknowledged or telemetry frame parsed and queued/persisted.</li>
            <li><code>ERR_AUTH</code>: Device not found, disabled, or <code>DeviceSecret</code> mismatch (platform closes connection).</li>
            <li><code>ERR_DECODE</code>: Payload is not valid JSON or contains no valid thing-model fields.</li>
            <li><code>ERR_BUSY</code>: Ingest queue is full (backpressure throttling); back off and retry.</li>
            <li><code>ERR_PERSIST</code>: Primary storage write error; buffer locally and retransmit later.</li>
          </ul>
        </div>
      `;

      const markdown = headerMd + [
        '## Option A: Configure via USR Setup Software / DTU Config Tool UI',
        '1. Connect via serial and open the port -> click "Enter Config Mode" -> "Read Current Parameters".',
        '2. Work Mode: select "Network Passthrough Mode".',
        `3. Server A (enabled): host \`${host}\`, port \`${tcpPort}\`, type \`TCP, Long Connection\`.`,
        `4. Enable Registration Packet: send mode \`Send once when connected\`, type \`Custom Data\`:`,
        `   - Hex unchecked: \`${regText}\``,
        `   - Hex checked: \`${regHex}\``,
        `5. Enable Heartbeat Packet: interval \`30\` seconds, mode \`Send heartbeat to server\`, default content \`${hbText}\` (Hex \`${hbHex}\`).`,
        '6. Click "Save All Parameters". After reboot and connect, expect `REG_OK` on registration and `OK` on heartbeats.',
        '',
        '## Option B: Configure Directly via AT Commands',
        '```text',
        atCommands,
        '```',
        '',
        '## Option C: Sample Telemetry Payload & Verification',
        '```json',
        sampleJSON,
        '```',
        '```python',
        pyScript,
        '```',
        '- Reply codes: `REG_OK` registered | `OK` heartbeat/uplink accepted | `ERR_AUTH` auth failed | `ERR_DECODE` decode failed | `ERR_BUSY` throttled | `ERR_PERSIST` storage error'
      ].join('\n');

      return { html, markdown };
    }

    // 2. HuaWeiCloud
    if (proto === 'huaweicloud' || proto === 'huawei' || proto === 'huaweiyun') {
      const hwClientId = d.huawei_client_id || `${id}_0_0_2026120810`;
      const hwPass = d.huawei_password_hmac || secretDisplay;
      const hwTopic = `$oc/devices/${id}/sys/properties/report`;
      const hwPayload = JSON.stringify({
        services: [{ service_id: 'sensor', properties: sampleFields }]
      });
      return (() => {
        const res = buildMqttPlanSection({
          protoTitle: 'Huawei Cloud IoTDA Compatible Protocol',
          host, mqttPort, mqttTlsPort, mqttWsPort,
          clientId: hwClientId,
          username: id,
          password: hwPass,
          passwordExtra: secret ? `(plaintext secret ${inlineCopyValHTML(secret)} is also accepted)` : '',
          topic: hwTopic,
          samplePayloadStr: hwPayload,
          stepNotes: `<strong>Verification</strong>: The Huawei Cloud IoTDA compatible gateway recognizes the <code>${esc(hwTopic)}</code> topic and <code>services[].properties</code> structure. Check the latest properties under "Shadow / Traces" after reporting.`,
          extraNotice: 'Note: The timestamp suffix in ClientID (e.g. _0_0_2026120810) and HMAC signature are generated dynamically by the server for this device.'
        });
        return { html: res.html, markdown: headerMd + res.markdown };
      })();
    }

    // 3. Aliyun
    if (proto === 'aliyun') {
      const pk = d.aliyun_product_key || dev.product_key || 'pk_default';
      const clientId = d.aliyun_client_id || `${id}|securemode=3,signmethod=hmacsha256,timestamp=1700000000|`;
      const username = d.aliyun_username || `${id}&${pk}`;
      const password = d.aliyun_password_hmac || secretDisplay;
      const topic = `/sys/${pk}/${id}/thing/event/property/post`;
      const payload = JSON.stringify({
        id: '1',
        version: '1.0',
        method: 'thing.event.property.post',
        params: sampleFields
      });
      const res = buildMqttPlanSection({
        protoTitle: 'Alibaba Cloud IoT Thing-Model Protocol (Alink JSON)',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId, username, password,
        passwordExtra: secret ? `(if the module cannot compute HMAC, plaintext secret ${inlineCopyValHTML(secret)} is also accepted)` : '',
        topic,
        samplePayloadStr: payload,
        stepNotes: `<strong>ProductKey</strong>: Currently using ProductKey <code>${esc(pk)}</code> (editable in "Edit Device").`
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 4. OneNET
    if (proto === 'onenet') {
      const pk = dev.product_key || prodId;
      const topic = `$sys/${pk}/${id}/dp/post/json`;
      const payload = JSON.stringify({ id: 1, dp: Object.keys(sampleFields).reduce((acc, k) => { acc[k] = [{ v: sampleFields[k] }]; return acc; }, {}) });
      const res = buildMqttPlanSection({
        protoTitle: 'China Mobile OneNET Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: pk,
        password: secretDisplay,
        topic,
        samplePayloadStr: payload,
        stepNotes: `<strong>Compatible Topics</strong>: Also supports <code>$sys/${esc(pk)}/${esc(id)}/thing/property/post</code> and <code>$dp</code>.`
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 5. TxIOT
    if (proto === 'txiot' || proto === 'tencent' || proto === 'qcloud') {
      const pk = d.txiot_product_key || dev.product_key || prodId;
      const clientId = d.txiot_client_id || `${pk}${id}`;
      const username = d.txiot_username || `${pk}${id};12010126;12345;1893456000`;
      const password = d.txiot_password_hmac || secretDisplay;
      const topic = `$thing/up/property/${pk}/${id}`;
      const payload = JSON.stringify({ method: 'report', clientToken: '1', params: sampleFields });
      const res = buildMqttPlanSection({
        protoTitle: 'Tencent Cloud TxIOT Thing-Model Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId, username, password,
        passwordExtra: secret ? `(plaintext secret ${inlineCopyValHTML(secret)} is also accepted)` : '',
        topic,
        samplePayloadStr: payload
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 6. ThingsBoard
    if (proto === 'thingsboard' || proto === 'tb') {
      const payload = JSON.stringify({ ts: 1700000000000, values: sampleFields });
      const res = buildMqttPlanSection({
        protoTitle: 'ThingsBoard Compatible Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: `${id}:${secretDisplay}`,
        password: secretDisplay,
        passwordExtra: `(if Username is already set to <code>${esc(id)}:${esc(secretDisplay)}</code>, Password may be left blank or set to the secret)`,
        topic: 'v1/devices/me/telemetry',
        samplePayloadStr: payload
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 7. CTWing
    if (proto === 'ctwing' || proto === 'aep') {
      const payload = JSON.stringify({ deviceId: id, payload: sampleFields });
      const res = buildMqttPlanSection({
        protoTitle: 'China Telecom CTWing / AEP Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: id,
        password: secretDisplay,
        topic: `ctwing/${id}/up/data`,
        samplePayloadStr: payload,
        stepNotes: `<strong>Compatible Topics</strong>: Also supports <code>aep/${esc(id)}/up/data</code> and <code>devices/${esc(id)}/telemetry</code>.`
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 8. JetLinks
    if (proto === 'jetlinks') {
      const payload = JSON.stringify({
        deviceId: id,
        messageId: 'msg_001',
        timestamp: 1700000000000,
        properties: sampleFields
      });
      const res = buildMqttPlanSection({
        protoTitle: 'JetLinks Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: id,
        password: secretDisplay,
        topic: `devices/${id}/telemetry`,
        samplePayloadStr: payload,
        stepNotes: '<strong>Payload Structure</strong>: Uses the standard JetLinks <code>properties</code> object to wrap thing-model property fields.'
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 9. SmartIOT
    if (proto === 'smartiot') {
      const payload = JSON.stringify({
        devId: id,
        ts: 1700000000,
        data: sampleFields
      });
      const res = buildMqttPlanSection({
        protoTitle: 'SmartIOT Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: id,
        password: secretDisplay,
        topic: `devices/${id}/telemetry`,
        samplePayloadStr: payload,
        stepNotes: '<strong>Payload Structure</strong>: Uses <code>devId</code> + <code>data</code> object (or metrics array) to report thing-model properties.'
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 10. UniLINK
    if (proto === 'unilink') {
      const payload = JSON.stringify({
        sn: id,
        ts: 1700000000,
        metrics: sampleFields
      });
      const res = buildMqttPlanSection({
        protoTitle: 'UniLINK Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: id,
        password: secretDisplay,
        topic: `devices/${id}/telemetry`,
        samplePayloadStr: payload,
        stepNotes: '<strong>Payload Structure</strong>: Uses <code>sn</code> + <code>metrics</code> object to report telemetry metrics.'
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 11. DevelopLink
    if (proto === 'developlink' || proto === 'developlink-iot-new') {
      const payload = JSON.stringify({
        deviceId: id,
        msgId: '1',
        timestamp: 1700000000000,
        data: sampleFields
      });
      const res = buildMqttPlanSection({
        protoTitle: 'DevelopLink / DevelopLink-IOT-NEW Protocol',
        host, mqttPort, mqttTlsPort, mqttWsPort,
        clientId: id,
        username: id,
        password: secretDisplay,
        topic: `devices/${id}/telemetry`,
        samplePayloadStr: payload,
        stepNotes: '<strong>Payload Structure</strong>: Supports nested <code>data</code> / <code>payload</code> / <code>fields</code> / <code>properties</code> objects or flat fields.'
      });
      return { html: res.html, markdown: headerMd + res.markdown };
    }

    // 12. HTTP / HTTPS
    if (proto === 'http' || proto === 'https') {
      const httpPort = ports.http || '8090';
      const httpsPort = ports.https || '8443';
      const httpUrl = `http://${host}:${httpPort}/api/v1/ingest`;
      const httpsUrl = `https://${host}:${httpsPort}/api/v1/ingest`;
      const bodyObj = { device_id: id, product_id: prodId, fields: sampleFields };
      const bodyStr = JSON.stringify(bodyObj, null, 2);
      const bodyCompact = JSON.stringify(bodyObj);
      const curlCmd = `curl -X POST "${httpUrl}" \\\n  -H "Content-Type: application/json" \\\n  -H "X-Device-Secret: ${secretDisplay}" \\\n  -d '${bodyCompact}'`;
      const pyScript = [
        'import json, urllib.request',
        '',
        `url = "${httpUrl}"`,
        `payload = ${JSON.stringify(bodyObj)}`,
        'req = urllib.request.Request(',
        '    url,',
        '    data=json.dumps(payload).encode("utf-8"),',
        '    headers={',
        '        "Content-Type": "application/json",',
        `        "X-Device-Secret": "${secretDisplay}",`,
        '    },',
        '    method="POST",',
        ')',
        'with urllib.request.urlopen(req, timeout=10) as resp:',
        '    print(resp.status, resp.read().decode())'
      ].join('\n');

      const html = `
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option A: HTTP / HTTPS JSON Ingest Parameters & Headers</span>
            <span class="badge info">HTTP :${esc(httpPort)} / HTTPS :${esc(httpsPort)}</span>
          </div>
          <ol class="plan-steps">
            <li><strong>Endpoint URL (Method: POST)</strong>: Use ${inlineCopyValHTML(httpUrl)} for HTTP; use ${inlineCopyValHTML(httpsUrl)} for HTTPS when TLS is enabled.</li>
            <li><strong>Auth Header</strong>: Add <code>Content-Type: application/json</code> and set <code>X-Device-Secret</code> to ${inlineCopyValHTML(secretDisplay)}.</li>
            <li><strong>JSON Body</strong>: Construct the payload from the product's thing model (supports nested <code>fields</code> object or flat fields):</li>
          </ol>
          <div style="margin-top:8px;">${codeBlockHTML(bodyStr)}</div>
        </div>
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option B: curl / Python Verification & HTTP Status Codes</span>
            <span class="badge ok">Sync Queue/Persist Ack</span>
          </div>
          ${codeBlockHTML(curlCmd)}
          <div style="margin-top:8px;">${codeBlockHTML(pyScript)}</div>
          <ul class="plan-sublist" style="margin-top:10px;">
            <li><code>200 OK</code>: Returns <code>{"ok":true,"accepted":1}</code>, indicating decode and transactional persistence succeeded.</li>
            <li><code>401 Unauthorized</code>: Invalid <code>X-Device-Secret</code>, or device is not active/disabled.</li>
            <li><code>429 Too Many Requests</code>: Ingest queue backpressure throttling; back off and retry.</li>
            <li><code>503 Service Unavailable</code>: Primary storage error; retain data locally and retry later.</li>
          </ul>
        </div>
      `;
      const markdown = headerMd + [
        '## Option A: HTTP / HTTPS Request Parameters',
        `- HTTP URL: \`POST ${httpUrl}\``,
        `- HTTPS URL: \`POST ${httpsUrl}\``,
        `- Header: \`X-Device-Secret: ${secretDisplay}\``,
        '',
        '```json',
        bodyStr,
        '```',
        '',
        '## Option B: curl & Python Verification Scripts',
        '```bash',
        curlCmd,
        '```',
        '```python',
        pyScript,
        '```'
      ].join('\n');
      return { html, markdown };
    }

    // 13. UDP Client
    if (proto === 'udp_client' || proto === 'udp') {
      const udpPort = ports.udp || '9002';
      const udpDatagram = `REG:${id}:${secretDisplay}|${sampleJSON}`;
      const udpHb = `REG:${id}:${secretDisplay}|PING`;
      const atCmds = [
        'AT+WKMOD=NET',
        'AT+SOCKAEN=ON',
        `AT+SOCKA=UDP,${host},${udpPort}`,
        'AT+S'
      ].join('\n');
      const pyScript = [
        'import socket',
        '',
        `ADDR = ("${host}", ${Number(udpPort) || 9002})`,
        `PKT = b'${udpDatagram}'`,
        'sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)',
        'sock.settimeout(5)',
        'sock.sendto(PKT, ADDR)',
        'data, _ = sock.recvfrom(1024)',
        'print("UDP reply:", data.decode().strip())  # Expected: OK'
      ].join('\n');

      const html = `
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option A: Stateless UDP Packet Format & DTU AT Config</span>
            <span class="badge info">UDP :${esc(udpPort)}</span>
          </div>
          <ol class="plan-steps">
            <li><strong>Destination Host & Port</strong>: Send datagrams to ${inlineCopyValHTML(host)} on UDP port ${inlineCopyValHTML(udpPort)}.</li>
            <li><strong>Single-Packet Auth + Data</strong>: Because UDP is stateless, every datagram must include the auth prefix: ${inlineCopyValHTML(udpDatagram)}.</li>
            <li><strong>Heartbeat Keepalive</strong>: Send ${inlineCopyValHTML(udpHb)} periodically; the platform responds with <code>OK</code>.</li>
          </ol>
          <p class="muted" style="margin:8px 0 6px;">Reference AT commands for configuring a DTU in UDP client mode:</p>
          ${codeBlockHTML(atCmds)}
        </div>
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option B: Python UDP Verification Script</span>
            <span class="badge ok">Platform Replies OK</span>
          </div>
          ${codeBlockHTML(pyScript)}
        </div>
      `;
      const markdown = headerMd + [
        '## Option A: UDP Packet Format & AT Config',
        `- UDP Address: \`${host}:${udpPort}\``,
        `- Data Datagram: \`${udpDatagram}\``,
        `- Heartbeat Datagram: \`${udpHb}\``,
        '```text',
        atCmds,
        '```',
        '',
        '## Option B: Python UDP Verification Script',
        '```python',
        pyScript,
        '```'
      ].join('\n');
      return { html, markdown };
    }

    // 14. JT808
    if (proto === 'jt808') {
      const jtPort = ports.jt808 || '6207';
      const phoneBCD = id.replace(/\D/g, '').padStart(12, '0').slice(-12);
      const html = `
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option A: JT/T 808 Vehicle Terminal Onboarding Config</span>
            <span class="badge info">TCP Binary · :${esc(jtPort)}</span>
          </div>
          <ol class="plan-steps">
            <li><strong>Primary Server</strong>: Set IP/domain to ${inlineCopyValHTML(host)} and TCP port to ${inlineCopyValHTML(jtPort)}.</li>
            <li><strong>Terminal Phone Number (6-byte BCD Mapping)</strong>: The 6-byte BCD phone number in the frame header (12 digits, left-padded with <code>0</code>, e.g. <code>${esc(phoneBCD)}</code>) maps automatically to device ID ${inlineCopyValHTML(id)} (leading zeros are stripped automatically when matching).</li>
            <li><strong>Terminal Auth (0x0102)</strong>: After connecting, send a <code>0x0102</code> auth frame with the auth code set to this device's secret ${inlineCopyValHTML(secretDisplay)}.</li>
            <li><strong>Heartbeat & Location Reports</strong>: Supports <code>0x0100</code> (registration), <code>0x0002</code> (heartbeat), and <code>0x0200</code> (location report: lat/lon/speed/heading/altitude/timestamp decoded automatically).</li>
          </ol>
        </div>
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option B: Platform General Ack (0x8001) & Troubleshooting</span>
            <span class="badge neutral">Standard JT/T 808 Ack</span>
          </div>
          <ul class="plan-sublist">
            <li>The platform automatically replies with <code>0x8001</code> to <code>0x0102</code>, <code>0x0100</code>, <code>0x0002</code>, and <code>0x0200</code>:</li>
            <li>Result code <code>0</code>: Success/Confirmed (auth passed or location persisted);</li>
            <li>Result code <code>1</code>: Failure (in strict mode, secret mismatch or disabled device triggers disconnect);</li>
            <li>Result code <code>2</code>: Malformed message (frame check/decode error).</li>
          </ul>
        </div>
      `;
      const markdown = headerMd + [
        '## Option A: JT/T 808 Terminal Onboarding Config',
        `- Server Address: \`${host}:${jtPort}\` (TCP)`,
        `- Terminal Phone (6-byte BCD, 12 digits): maps to device ID \`${id}\` (sample \`${phoneBCD}\`; leading zeros stripped automatically)`,
        `- 0x0102 Auth Code: \`${secretDisplay}\``,
        '- Supported frames: `0x0100` register, `0x0102` auth, `0x0002` heartbeat, `0x0200` location report',
        '',
        '## Option B: Platform Ack Codes',
        '- Platform sends `0x8001` general ack: `0=success`, `1=auth/process failed`, `2=decode failed`.'
      ].join('\n');
      return { html, markdown };
    }

    // 15. NTRIP
    if (proto === 'ntrip') {
      const ntripPort = ports.ntrip || '2101';
      const basicAuth = d.ntrip_basic_auth || '<Base64(device_id:device_secret)>';
      const regLine = `REG:${id}:${secretDisplay}`;
      const sampleGGA = '$GPGGA,081520.00,3113.3456,N,12128.4567,E,4,12,0.8,15.4,M,11.2,M,1.0,0000*4B';
      const casterHandshake = `GET /RTK HTTP/1.1\r\nHost: ${host}:${ntripPort}\r\nAuthorization: Basic ${basicAuth}\r\n\r\n${sampleGGA}`;
      const regHandshake = `${regLine}\n${sampleGGA}`;

      const html = `
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option A: NTRIP Caster Standard Basic Auth (RTK Receiver/Controller)</span>
            <span class="badge info">TCP :${esc(ntripPort)}</span>
          </div>
          <ol class="plan-steps">
            <li><strong>Caster Host & Port</strong>: Set IP/domain to ${inlineCopyValHTML(host)}, port to ${inlineCopyValHTML(ntripPort)}, and mountpoint to any valid name (e.g. <code>RTK</code>).</li>
            <li><strong>NTRIP Credentials</strong>: Set username to device ID ${inlineCopyValHTML(id)} and password to device secret ${inlineCopyValHTML(secretDisplay)}.</li>
            <li><strong>HTTP Basic Auth Header</strong>: <code>Authorization: Basic ${esc(basicAuth)}</code> ${inlineCopyValHTML(`Authorization: Basic ${basicAuth}`)}. On success, the platform returns <code>ICY 200 OK</code> (on failure: <code>HTTP/1.0 401 Unauthorized</code>).</li>
          </ol>
          <div style="margin-top:8px;">${codeBlockHTML(casterHandshake)}</div>
        </div>
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option B: DTU Passthrough REG: Auth & $GPGGA Reporting</span>
            <span class="badge ok">NMEA-0183 $GPGGA</span>
          </div>
          <p class="muted" style="margin:0 0 8px;">When forwarding RTK positioning data through a serial DTU, send registration line ${inlineCopyValHTML(regLine)} first (expect <code>REG_OK</code>), then stream <code>$GPGGA</code> / <code>$GNGGA</code> sentences periodically:</p>
          ${codeBlockHTML(regHandshake)}
        </div>
      `;
      const markdown = headerMd + [
        '## Option A: NTRIP Caster Basic Auth Onboarding',
        `- Host & Port: \`${host}:${ntripPort}\``,
        `- Username / Password: \`${id}\` / \`${secretDisplay}\``,
        `- Header: \`Authorization: Basic ${basicAuth}\``,
        '- Success response: `ICY 200 OK`; failure: `HTTP/1.0 401 Unauthorized`',
        '',
        '## Option B: REG: Passthrough Auth & $GPGGA Reporting',
        '```text',
        regHandshake,
        '```'
      ].join('\n');
      return { html, markdown };
    }

    // 16. OPC UA (via NeuronEX edge gateway -> MQTT)
    if (proto === 'opcua') {
      const topic = `devices/${id}/telemetry`;
      const payload = JSON.stringify({ device_id: id, ts: 1700000000, fields: sampleFields });
      const mosquittoCmd = `mosquitto_pub -h ${host} -p ${mqttPort} \\\n  -i "${id}" -u "${id}" -P "${secretDisplay}" \\\n  -t "${topic}" -m '${payload}'`;
      const html = `
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option A: NeuronEX Edge Gateway for Industrial OPC UA / PLC -> MQTT Northbound</span>
            <span class="badge info">Northbound MQTT :${esc(mqttPort)} / TLS :${esc(mqttTlsPort)}</span>
          </div>
          <ol class="plan-steps">
            <li><strong>Southbound Device (OPC UA)</strong>: In the NeuronEX console under "Southbound Devices", add an <code>OPC UA</code> driver node pointing to the PLC/SCADA endpoint <code>opc.tcp://&lt;PLC_IP&gt;:4840</code>, configure security policy and tag groups (tag names should match the product's thing-model properties).</li>
            <li><strong>Northbound App (MQTT)</strong>: Under "Northbound Apps", add an <code>MQTT</code> plugin node with this device's credentials:
              <ul class="plan-sublist">
                <li>Broker Host: ${inlineCopyValHTML(host)}, Port: ${inlineCopyValHTML(mqttPort)} (TLS: ${inlineCopyValHTML(mqttTlsPort)})</li>
                <li>ClientID: ${inlineCopyValHTML(id)}; Username: ${inlineCopyValHTML(id)}; Password: ${inlineCopyValHTML(secretDisplay)}</li>
                <li>Publish Topic: ${inlineCopyValHTML(topic)}</li>
              </ul>
            </li>
            <li><strong>Subscription & Format</strong>: Subscribe the northbound MQTT node to the southbound OPC UA tag group with JSON format (default or custom template outputting a <code>fields</code> object). Save to start streaming to IoT-Hub.</li>
          </ol>
        </div>
        <div class="plan-section">
          <div class="plan-section-title">
            <span>Option B: Northbound JSON Example & Local Verification Command</span>
            <span class="badge ok">Simulate Gateway Uplink</span>
          </div>
          ${codeBlockHTML(payload)}
          <div style="margin-top:8px;">${codeBlockHTML(mosquittoCmd)}</div>
        </div>
      `;
      const markdown = headerMd + [
        '## Option A: NeuronEX Edge Gateway OPC UA -> MQTT Setup',
        '1. Southbound device: Add an OPC UA driver in NeuronEX pointing to the PLC and create tag groups.',
        `2. Northbound app: Add an MQTT node with Broker \`${host}:${mqttPort}\` (TLS \`${mqttTlsPort}\`), ClientID/Username \`${id}\`, Password \`${secretDisplay}\`, Topic \`${topic}\`.`,
        '3. Bind the northbound node subscription to the southbound OPC UA tag group.',
        '',
        '## Option B: Northbound JSON Example & Verification Command',
        '```json',
        payload,
        '```',
        '```bash',
        mosquittoCmd,
        '```'
      ].join('\n');
      return { html, markdown };
    }

    // 17. Standard MQTT (mqtt_std and any fallback)
    const stdTopic = `devices/${id}/telemetry`;
    const stdPayload = JSON.stringify({
      device_id: id,
      ts: 1700000000,
      fields: sampleFields
    });
    const res = buildMqttPlanSection({
      protoTitle: 'Standard MQTT Protocol',
      host, mqttPort, mqttTlsPort, mqttWsPort,
      clientId: id,
      username: id,
      password: secretDisplay,
      topic: stdTopic,
      samplePayloadStr: stdPayload,
      stepNotes: `<strong>Anti-Spoofing ACL</strong>: Per-device secret identity binding is enabled; once connected, only data for this device (<code>${esc(id)}</code>) is permitted.`
    });
    return { html: res.html, markdown: headerMd + res.markdown };
  }

  async function openOnboardingPlanModal(deviceId, opts) {
    opts = opts || {};
    let apiData = null;
    let degraded = false;
    try {
      apiData = await api('/api/v1/admin/devices/' + encodeURIComponent(deviceId) + '/onboarding-guide');
    } catch (err) {
      degraded = true;
      const hasLocal = state.devices.some((d) => d.id === deviceId);
      if (!hasLocal && !opts.fallbackSecret) {
        toast('Failed to load device onboarding plan: ' + err.message, 'err');
        return;
      }
    }

    const guideData = normalizeOnboardingGuideData(apiData, deviceId, opts);
    const dev = guideData.device;
    const prod = guideData.product;
    const proto = guideData.protocol;
    const protoName = protocolDisplayName(proto);
    const host = guideData.server_host;
    const portText = protocolPortSummary(proto, guideData.ports);
    const secret = guideData.device_secret;
    const plan = buildDetailedOnboardingPlan(guideData);

    const bannerHTML = opts.justCreated ? `
      <div class="plan-banner">
        ${SVG.checkCircle}
        <div>
          <strong>Device registered successfully!</strong> A detailed onboarding plan has been generated for the protocol of product "<strong>${esc(prod.name || prod.id)}</strong>". This plan is <strong>not one-time only</strong> — you can reopen it anytime from the device list via the <strong>"Onboarding Plan"</strong> button.
        </div>
      </div>
    ` : '';

    const degradedHTML = degraded ? `
      <div class="confirm-warn-box" style="margin-top:0;margin-bottom:12px;">
        ${SVG.warn}
        <span>Backend onboarding guide API is temporarily unavailable; displaying a fallback guide built from cached product/device info.</span>
      </div>
    ` : '';

    const secretCellHTML = secret
      ? inlineCopyValHTML(secret)
      : '<span class="muted">Plaintext secret unavailable (use "Rotate Secret" to regenerate and sync automatically)</span>';

    openModal('Device Onboarding Plan · ' + dev.id, `
      ${bannerHTML}
      ${degradedHTML}
      <div class="plan-toolbar">
        <div class="plan-toolbar-meta">
          <span>Device ID: <code>${esc(dev.id)}</code></span>
          <span>Product: <strong>${esc(prod.name || prod.id)}</strong> (<code>${esc(prod.id)}</code>)</span>
          <span>Protocol: <span class="badge info" title="${esc(proto)}">${esc(protoName)}</span> <code>${esc(proto)}</code></span>
        </div>
        <button type="button" class="btn btn-primary btn-sm" id="copyFullPlanMdBtn">Copy Full Plan (Markdown)</button>
      </div>

      <div class="plan-cred-grid">
        <div class="plan-cred-item">
          <div class="plan-cred-label">Server Host</div>
          <div class="plan-cred-val">${inlineCopyValHTML(host, false)}</div>
        </div>
        <div class="plan-cred-item">
          <div class="plan-cred-label">Service Port</div>
          <div class="plan-cred-val"><span>${esc(portText)}</span></div>
        </div>
        <div class="plan-cred-item">
          <div class="plan-cred-label">Device ID (device_id)</div>
          <div class="plan-cred-val">${inlineCopyValHTML(dev.id, false)}</div>
        </div>
        <div class="plan-cred-item">
          <div class="plan-cred-label">DeviceSecret</div>
          <div class="plan-cred-val">${secretCellHTML}</div>
        </div>
        <div class="plan-cred-item">
          <div class="plan-cred-label">Product</div>
          <div class="plan-cred-val"><span>${esc(prod.name || prod.id)}</span></div>
        </div>
        <div class="plan-cred-item">
          <div class="plan-cred-label">Protocol</div>
          <div class="plan-cred-val"><span>${esc(protoName)} (${esc(proto)})</span></div>
        </div>
      </div>

      ${plan.html}

      <div class="modal-footer">
        <button type="button" class="btn btn-secondary" id="planGoSimBtn">Simulate Uplink</button>
        <button type="button" class="btn btn-secondary" id="planOpenShadowBtn">View Shadow / Traces</button>
        <button type="button" class="btn btn-primary" onclick="document.getElementById('modalCloseBtn').click()">Close</button>
      </div>
    `, (root) => {
      const copyMdBtn = root.querySelector('#copyFullPlanMdBtn');
      if (copyMdBtn) {
        copyMdBtn.addEventListener('click', () => copyText(plan.markdown));
      }
      const goSimBtn = root.querySelector('#planGoSimBtn');
      if (goSimBtn) {
        goSimBtn.addEventListener('click', () => {
          closeModal();
          H.switchOpsTab('sim');
          window.switchTab('ops', dev.id);
        });
      }
      const shadowBtn = root.querySelector('#planOpenShadowBtn');
      if (shadowBtn) {
        shadowBtn.addEventListener('click', () => openDeviceShadowModal(dev.id));
      }
    }, true);
  }

  function jumpToLocalTelemetry(tableOrView, deviceId) {
    state.pendingTelemetryJump = { table: tableOrView || '', deviceId: deviceId || '' };
    closeModal();
    H.switchOpsTab('query');
    window.switchTab('ops');
  }


  function lookupShadowField(shadow, ident) {
    if (!shadow || typeof shadow !== 'object') return { found: false, key: '', value: undefined };
    if (Object.prototype.hasOwnProperty.call(shadow, ident)) {
      return { found: true, key: ident, value: shadow[ident] };
    }
    const lower = String(ident || '').toLowerCase();
    const keys = Object.keys(shadow);
    for (let i = 0; i < keys.length; i++) {
      if (keys[i].toLowerCase() === lower) {
        return { found: true, key: keys[i], value: shadow[keys[i]] };
      }
    }
    return { found: false, key: '', value: undefined };
  }

  async function openDeviceShadowModal(deviceId) {
    try {
      const data = await api('/api/v1/admin/devices/' + encodeURIComponent(deviceId) + '/shadow');
      const dev = data.device || {};
      const prod = data.product || {};
      const shadow = data.shadow_reported || {};
      const shadowUpdatedAt = data.shadow_updated_at || null;
      const traces = data.traces || [];
      const recentOutbox = data.recent_outbox || [];
      const tmProps = Array.isArray(prod.properties) ? prod.properties : [];

      const matchedShadowKeys = new Set();
      const cardsData = tmProps.map((pr) => {
        const hit = lookupShadowField(shadow, pr.identifier);
        if (hit.found) matchedShadowKeys.add(hit.key);
        const valText = !hit.found || hit.value === null || hit.value === undefined
          ? '-'
          : (typeof hit.value === 'object' ? JSON.stringify(hit.value) : String(hit.value));
        return {
          identifier: pr.identifier,
          name: pr.name || pr.identifier,
          unit: pr.unit || '',
          valText
        };
      });

      const unmodeledKeys = Object.keys(shadow).filter((k) =>
        !matchedShadowKeys.has(k) && !RESERVED_SYS_KEYS.has(k.toLowerCase())
      );

      function buildCardsGridHTML(keyword) {
        if (!cardsData.length) {
          return '<div class="muted" style="margin-bottom:8px;">No thing-model properties defined for this product yet. Click "+ Add to Model" on an extra field below, or define properties under "Products" -> "Thing Model".</div>';
        }
        const q = String(keyword || '').trim().toLowerCase();
        const filtered = q
          ? cardsData.filter((c) => c.identifier.toLowerCase().includes(q) || c.name.toLowerCase().includes(q))
          : cardsData;
        if (!filtered.length) {
          return '<div class="muted" style="margin-bottom:8px;">No matching thing-model properties</div>';
        }
        return '<div class="tm-cards-grid">' + filtered.map((c) => `
          <div class="tm-card">
            <div class="tm-card-top">
              <span class="tm-card-ident" title="${esc(c.identifier)}">${esc(c.identifier)}</span>
              ${c.unit ? `<span class="tm-card-unit">(unit: ${esc(c.unit)})</span>` : ''}
            </div>
            <div class="tm-card-name" title="${esc(c.name)}">${esc(c.name)}</div>
            <div class="tm-card-val" title="${esc(c.valText)}">${esc(c.valText)}</div>
          </div>
        `).join('') + '</div>';
      }

      const unmodeledHTML = unmodeledKeys.length ? `
        <div class="unmodeled-box">
          <div class="unmodeled-title">Extra Fields Not in Thing Model (received and retained)</div>
          <div class="unmodeled-chips">
            ${unmodeledKeys.map((k) => {
              const v = shadow[k];
              const valStr = typeof v === 'object' ? JSON.stringify(v) : String(v);
              const dt = inferPropTypeJS(v);
              return `
                <span class="unmodeled-chip">
                  <code>${esc(k)}</code>
                  <span>= <strong>${esc(valStr)}</strong></span>
                  <button type="button" class="promote-link-btn add-unmodeled-prop-btn" data-key="${esc(k)}" data-dtype="${esc(dt)}">+ Add to Model</button>
                </span>
              `;
            }).join('')}
          </div>
        </div>
      ` : '';

      const groupOpts = '<option value="">Ungrouped</option>' +
        state.groups.map((g) => `<option value="${esc(g.id)}" ${dev.group_id === g.id ? 'selected' : ''}>${esc(g.name)}</option>`).join('');

      const tracesHTML = traces.length ? traces.map((t) => `
        <tr>
          <td class="ts-nowrap">${fmtTime(t.recv_ts)}</td>
          <td><span class="badge info">${esc(t.protocol)}</span></td>
          <td>${traceStatusBadgeHTML(t)}</td>
          <td><code class="trace-payload" title="${esc(JSON.stringify(t.fields || {}))}">${esc(JSON.stringify(t.fields || {}))}</code></td>
        </tr>
      `).join('') : '<tr><td colspan="4" class="empty-cell">No recent uplink traces (last 20)</td></tr>';

      const localPGOn = (typeof prod.local_pg_enabled === 'boolean')
        ? prod.local_pg_enabled
        : !!data.local_pg_wide_enabled;
      const hasLocalTable = (typeof data.has_local_table === 'boolean')
        ? data.has_local_table
        : !!prod.has_local_table;
      const matchedExtSinks = Array.isArray(data.matched_external_sinks) ? data.matched_external_sinks : [];
      const extSinkLabels = matchedExtSinks.map((s) => (typeof s === 'string' ? s : (s.name || s.id))).filter(Boolean);
      const effMode = data.effective_mode || (
        localPGOn
          ? (extSinkLabels.length ? 'local_pg_and_external' : 'local_pg_only')
          : (extSinkLabels.length ? 'external_only' : 'shadow_only')
      );

      let effModeBadgeHTML;
      if (effMode === 'local_pg_and_external') {
        effModeBadgeHTML = `<span class="badge purple">Mode 3 · Local PG + External Forwarding</span>${extSinkLabels.length ? ` <span class="muted">(${esc(extSinkLabels.join(', '))})</span>` : ''}`;
      } else if (effMode === 'local_pg_only') {
        effModeBadgeHTML = '<span class="badge ok">Mode 1 · Local PG Only</span>';
      } else if (effMode === 'external_only') {
        effModeBadgeHTML = `<span class="badge info">Mode 2 · External Forwarding Only</span>${extSinkLabels.length ? ` <span class="muted">(${esc(extSinkLabels.join(', '))})</span>` : ''}`;
      } else {
        effModeBadgeHTML = '<span class="badge warn">Debug · Shadow Only (Not Persisted)</span>';
      }

      const jumpTargetTable = prod.view_name || prod.table_name || '';
      let historyActionHTML = '';
      if (localPGOn && hasLocalTable) {
        historyActionHTML = `<button type="button" class="btn btn-primary btn-xs" id="shadowJumpTelemetryBtn">View Local History -></button>`;
      } else if (localPGOn && !hasLocalTable) {
        historyActionHTML = `<span class="badge info">Local PG Enabled (table pending init)</span><button type="button" class="btn btn-secondary btn-xs" id="shadowJumpTelemetryBtn">View Local History -></button>`;
      } else if (!localPGOn && hasLocalTable) {
        historyActionHTML = `<span class="badge neutral">Local Storage Off (history read-only)</span><button type="button" class="btn btn-secondary btn-xs" id="shadowJumpTelemetryBtn">View Archive -></button>`;
      } else if (effMode === 'external_only') {
        historyActionHTML = '<span class="muted">External-only mode (no local wide table; see Outbox log below)</span>';
      } else {
        historyActionHTML = `<button type="button" class="btn btn-secondary btn-xs" id="shadowGoProductPgBtn">Enable Local PG in Products</button><button type="button" class="btn btn-warn btn-xs" id="shadowGoForwardBtn">Configure Forwarding</button>`;
      }

      const emptyOutboxMsg = effMode === 'local_pg_only'
        ? 'This device uses "Local PG Only" mode; data writes synchronously without the Outbox queue'
        : (effMode === 'shadow_only' ? 'No external forwarding rules match; no Outbox delivery records' : 'No Outbox forwarding delivery records');

      const outboxHTML = recentOutbox.length ? recentOutbox.map((o) => `
        <tr>
          <td>${o.id}</td>
          <td><code>${esc(o.sink_id)}</code></td>
          <td><span class="badge ${o.status === 'delivered' ? 'ok' : (o.status === 'dead_letter' ? 'err' : 'warn')}">${esc(o.status === 'dead_letter' ? 'Dead Letter' : o.status)}</span></td>
          <td>${o.retry_count}</td>
          <td class="text-err">${esc(o.last_error || '-')}</td>
          <td class="ts-nowrap">${fmtTime(o.updated_at)}</td>
        </tr>
      `).join('') : `<tr><td colspan="6" class="empty-cell">${esc(emptyOutboxMsg)}</td></tr>`;

      const effProto = (prod && prod.default_codec) || effectiveDeviceProtocol(dev);
      const cl = state.overview && state.overview.cluster && typeof state.overview.cluster === 'object'
        ? state.overview.cluster
        : null;
      const replicaHintBadge = (cl && cl.enabled)
        ? (() => {
            const instId = String(cl.instance_id || '').trim() || 'unknown';
            const tip = `Multi-instance cluster mode is enabled: real-time ingest traces and unflushed shadow deltas reflect only the in-memory state of the responding replica (${instId})`;
            return `<span class="badge neutral" id="shadowReplicaHint" title="${esc(tip)}">Replica Memory Traces (${esc(instId)})</span>`;
          })()
        : '';

      openModal('Device Details, Thing Model & Last 20 Traces · ' + dev.id, `
        <div class="kv-list" style="margin-bottom:14px;">
          <div class="kv-row"><span>Device Name / ID</span><strong>${esc(dev.name || '-')} (<code>${esc(dev.id)}</code>)</strong></div>
          <div class="kv-row"><span>Product / Protocol</span><span>${esc(prod.name || dev.product_id)} · <span class="badge info" title="${esc(effProto)}">${esc(protocolDisplayName(effProto))}</span></span></div>
          <div class="kv-row"><span>Status / Online</span><span>${statusBadge(dev.status)} ${dev.online ? '<span class="badge ok">Online</span>' : '<span class="badge neutral">Offline</span>'}</span></div>
          <div class="kv-row">
            <span>Storage & Routing Mode</span>
            <span class="actions-row" style="justify-content:flex-end;">
              <span>${effModeBadgeHTML}</span>
              ${historyActionHTML}
            </span>
          </div>
          <div class="kv-row">
            <span>Group</span>
            <span class="actions-row">
              <select id="shadowGroupSelect" class="select-sm">${groupOpts}</select>
              <button type="button" class="btn btn-secondary btn-xs" id="shadowSaveGroupBtn">Save Group</button>
            </span>
          </div>
        </div>

        <div class="tm-cards-header">
          <h4>Thing-Model Data (Latest Reported Properties)</h4>
          <div class="tm-cards-controls">
            <span class="muted">Updated: <strong>${fmtTime(shadowUpdatedAt)}</strong></span>
            <input type="text" id="shadowFilterInput" class="input-sm" placeholder="Filter by identifier or name..." style="width:200px !important;" />
          </div>
        </div>
        <div id="shadowCardsContainer">${buildCardsGridHTML('')}</div>
        ${unmodeledHTML}

        <div style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin:16px 0 8px;">
          <h4 style="margin:0;">Message Traces (Last 20 Ingest Records)</h4>
          ${replicaHintBadge}
        </div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Received At</th><th>Protocol</th><th>Route Status</th><th>Payload (Fields)</th></tr></thead>
            <tbody>${tracesHTML}</tbody>
          </table>
        </div>

        <h4 style="margin:16px 0 8px;">Protocol Onboarding & DTU Setup Plan</h4>
        <div class="plan-toolbar" style="margin-bottom:4px;">
          <div class="plan-toolbar-meta">
            <span>Protocol: <span class="badge info" title="${esc(effProto)}">${esc(protocolDisplayName(effProto))}</span> <code>${esc(effProto)}</code></span>
            <span class="muted">Includes real DeviceSecret, DTU setup steps, AT commands & verification scripts</span>
          </div>
          <button type="button" class="btn btn-primary btn-sm" id="shadowOpenPlanBtn">Open Full Plan (with Secret & Steps)</button>
        </div>

        <h4 style="margin:16px 0 8px;">Last 10 Outbox Forwarding Records</h4>
        <div class="table-wrap">
          <table>
            <thead><tr><th>ID</th><th>Target Sink</th><th>Status</th><th>Retries</th><th>Last Error</th><th>Updated At</th></tr></thead>
            <tbody>${outboxHTML}</tbody>
          </table>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" id="shadowEditDeviceBtn">Edit Device</button>
          <button type="button" class="btn btn-primary" onclick="document.getElementById('modalCloseBtn').click()">Close</button>
        </div>
      `, (root) => {
        const jumpTelBtn = root.querySelector('#shadowJumpTelemetryBtn');
        if (jumpTelBtn) {
          jumpTelBtn.addEventListener('click', () => jumpToLocalTelemetry(jumpTargetTable, dev.id));
        }
        const goProdBtn = root.querySelector('#shadowGoProductPgBtn');
        if (goProdBtn) {
          goProdBtn.addEventListener('click', () => {
            closeModal();
            window.switchTab('products');
          });
        }
        const goFwdBtn = root.querySelector('#shadowGoForwardBtn');
        if (goFwdBtn) {
          goFwdBtn.addEventListener('click', async () => {
            closeModal();
            await window.switchTab('forwarding');
            H.openForwardingWizardModal({ productId: prod.id || dev.product_id, sinkType: 'pg_external' });
          });
        }
        const openPlanBtn = root.querySelector('#shadowOpenPlanBtn');
        if (openPlanBtn) {
          openPlanBtn.addEventListener('click', () => openOnboardingPlanModal(dev.id, {}));
        }
        const editDevBtn = root.querySelector('#shadowEditDeviceBtn');
        if (editDevBtn) {
          editDevBtn.addEventListener('click', () => openEditDeviceModal(dev.id));
        }
        const filterInp = root.querySelector('#shadowFilterInput');
        if (filterInp) {
          filterInp.addEventListener('input', () => {
            root.querySelector('#shadowCardsContainer').innerHTML = buildCardsGridHTML(filterInp.value);
          });
        }
        root.querySelectorAll('.add-unmodeled-prop-btn').forEach((btn) => {
          btn.addEventListener('click', async () => {
            const key = btn.dataset.key;
            const dtype = btn.dataset.dtype || 'decimal';
            if (!prod.id || !PROP_IDENT_RE.test(key)) {
              toast('Field identifier cannot be added directly to thing model: ' + key, 'err');
              return;
            }
            const nextProps = tmProps.concat([{
              identifier: key,
              name: key,
              data_type: dtype,
              unit: '',
              access_mode: 'rw',
              description: ''
            }]);
            try {
              const res = await api('/api/v1/admin/products/' + encodeURIComponent(prod.id) + '/properties', {
                method: 'PUT',
                body: { properties: nextProps }
              });
              toast(`Added "${key}" to the product thing model`, 'ok');
              showSyncWarnings(res && res.sync_warnings);
              await H.loadProducts();
              await openDeviceShadowModal(dev.id);
            } catch (err) { toast(formatApiError(err, 'Failed to add property to thing model'), 'err'); }
          });
        });
        root.querySelector('#shadowSaveGroupBtn').addEventListener('click', async () => {
          const gid = root.querySelector('#shadowGroupSelect').value;
          try {
            await api('/api/v1/admin/devices/' + encodeURIComponent(dev.id) + '/group', {
              method: 'POST',
              body: { group_id: gid }
            });
            toast('Device group updated', 'ok');
            await Promise.all([loadGroups(), loadDevices()]);
          } catch (err) { toast(err.message, 'err'); }
        });
      }, true);
    } catch (err) {
      toast('Failed to load device shadow: ' + err.message, 'err');
    }
  }

  function openRotateSecretModal(deviceId) {
    openModal('Dual-Secret Smooth Rotation', `
      <form id="rotateForm">
        <p class="muted" style="margin-bottom:12px;">Generates a new <code>DeviceSecret</code> while keeping the previous secret valid during the grace window so field devices do not disconnect abruptly.</p>
        <div class="form-group"><label>Device ID</label><input type="text" value="${esc(deviceId)}" readonly /></div>
        <div class="form-group">
          <label>Old Secret Grace Window (seconds)</label>
          <input name="grace_seconds" type="number" value="3600" min="0" max="604800" />
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Rotate Secret & Start Grace Window</button>
        </div>
      </form>
    `, (root) => {
      root.querySelector('#rotateForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        try {
          const res = await api('/api/v1/admin/devices/' + encodeURIComponent(deviceId) + '/rotate-secret', {
            method: 'POST',
            body: { grace_seconds: Number(fd.get('grace_seconds') || 3600) }
          });
          toast('Secret rotated successfully', 'ok');
          openModal('New Secret Active', `
            <p style="margin-top:0;">New secret for device <code>${esc(deviceId)}</code> is active. Previous secret expires at: <strong>${fmtTime(res.prev_secret_expires_at)}</strong></p>
            <p class="muted" style="margin:0 0 10px;">The new secret has been synced to the device onboarding plan. Please update field device configs promptly.</p>
            ${codeBlockHTML('new_device_secret: ' + res.device_secret)}
            <div class="modal-footer">
              <button type="button" class="btn btn-secondary" id="rotateOpenPlanBtn">View Latest Onboarding Plan</button>
              <button type="button" class="btn btn-primary" onclick="document.getElementById('modalCloseBtn').click()">Close</button>
            </div>
          `, (resRoot) => {
            const openPlanBtn = resRoot.querySelector('#rotateOpenPlanBtn');
            if (openPlanBtn) {
              openPlanBtn.addEventListener('click', () => openOnboardingPlanModal(deviceId, { fallbackSecret: res.device_secret || '' }));
            }
          });
          await loadDevices();
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  function openClaimTokenModal() {
    const prodOpts = state.products.map((p) => `<option value="${esc(p.id)}">${esc(p.name)} (${esc(p.id)})</option>`).join('');
    openModal('Generate One-Time Factory Claim Token', `
      <form id="claimForm">
        <div class="form-row">
          <div class="form-group"><label>Product</label><select name="product_id">${prodOpts}</select></div>
          <div class="form-group"><label>Device ID</label><input type="text" name="device_id" required placeholder="e.g. dev-factory-001" /></div>
        </div>
        <div class="form-row">
          <div class="form-group"><label>Validity (hours)</label><input name="ttl_hours" type="number" value="24" min="1" max="8760" /></div>
          <div class="form-group">
            <label>Issue X.509 certificate upon claim</label>
            <select name="issue_cert">
              <option value="true" selected>Yes (issue per-device certificate)</option>
              <option value="false">No (DeviceSecret only)</option>
            </select>
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="document.getElementById('modalCloseBtn').click()">Cancel</button>
          <button type="submit" class="btn btn-primary">Generate Claim Token</button>
        </div>
      </form>
    `, (root) => {
      root.querySelector('#claimForm').addEventListener('submit', async (e) => {
        e.preventDefault();
        const fd = new FormData(e.target);
        try {
          const res = await api('/api/v1/admin/claim-tokens', {
            method: 'POST',
            body: {
              product_id: fd.get('product_id'),
              device_id: fd.get('device_id'),
              ttl_hours: Number(fd.get('ttl_hours') || 24),
              issue_cert: fd.get('issue_cert') === 'true'
            }
          });
          toast('Claim token generated', 'ok');
          const host = window.location.hostname || '<HOST>';
          const origin = (window.location && window.location.origin && window.location.origin !== 'null')
            ? window.location.origin
            : `http://${host}:8090`;
          const claimBase = (window.location && window.location.port === '8088')
            ? `${window.location.protocol || 'http:'}//${host}:8090`
            : origin;
          const devIdVal = fd.get('device_id');
          openModal('One-Time Claim Token (Shown Once)', `
            <p style="margin-top:0;">On first boot, the device calls <code>POST ${esc(claimBase)}/api/v1/provision/claim</code> to exchange this token for its <code>DeviceSecret</code> (invalidated immediately after claiming):</p>
            ${codeBlockHTML(`claim_token: ${res.claim_token}\n\ncurl -X POST ${claimBase}/api/v1/provision/claim \\\n  -H "Content-Type: application/json" \\\n  -d '{"claim_token":"${res.claim_token}","device_id":"${devIdVal}"}'`)}
            <div class="modal-footer"><button type="button" class="btn btn-primary" onclick="document.getElementById('modalCloseBtn').click()">Close</button></div>
          `, null, true);
          await loadClaimTokens();
        } catch (err) { toast(err.message, 'err'); }
      });
    });
  }

  function showOnboardingSnippets(deviceId) {
    return openOnboardingPlanModal(deviceId, {});
  }


  function initDevices() {
    // Tab 3 (Devices subtabs, groups, pagination)
    document.querySelectorAll('[data-devtab]').forEach((btn) => {
      btn.addEventListener('click', () => H.switchDevTab(btn.dataset.devtab));
    });
    document.getElementById('newGroupBtn').addEventListener('click', openNewGroupModal);
    document.getElementById('groupSidebarList').addEventListener('click', (e) => {
      const delBtn = e.target.closest('.group-del-btn');
      if (delBtn) {
        e.stopPropagation();
        const gid = delBtn.dataset.gid;
        const grp = state.groups.find((g) => g.id === gid);
        openConfirmModal({
          title: 'Confirm Group Deletion',
          message: `Delete device group "${grp ? grp.name : gid}" (${gid})?`,
          items: [grp ? `${grp.name} (${gid})` : gid],
          warning: 'Devices in this group will not be deleted; they will automatically move to "Ungrouped".',
          confirmText: 'Confirm Delete',
          danger: true,
          onConfirm: async () => {
            await api('/api/v1/admin/groups/' + encodeURIComponent(gid), { method: 'DELETE' });
            if (state.activeGroupFilter === gid) state.activeGroupFilter = '__all__';
            state.devicePage = 1;
            toast('Group deleted', 'ok');
            await Promise.all([loadGroups(), loadDevices()]);
          }
        });
        return;
      }
      const item = e.target.closest('.group-item');
      if (item) {
        state.activeGroupFilter = item.dataset.group;
        state.devicePage = 1;
        renderGroupSidebar();
        loadDevices().catch((err) => toast(err.message, 'err'));
      }
    });

    document.getElementById('devicesPageControls').addEventListener('click', (e) => {
      const btn = e.target.closest('.dev-page-btn');
      if (!btn || btn.disabled) return;
      state.devicePage = Number(btn.dataset.page || 1);
      loadDevices().catch((err) => toast(err.message, 'err'));
    });

    document.getElementById('deviceSelectAll').addEventListener('change', (e) => {
      const checked = e.target.checked;
      e.target.indeterminate = false;
      document.querySelectorAll('#devicesTableBody .dev-check').forEach((cb) => {
        cb.checked = checked;
        if (checked) state.selectedDevices.add(cb.dataset.id);
        else state.selectedDevices.delete(cb.dataset.id);
      });
      updateBatchDeviceButtons();
    });
    document.getElementById('batchGroupBtn').addEventListener('click', openBatchGroupModal);
    document.getElementById('batchDeleteDevicesBtn').addEventListener('click', () => {
      const ids = Array.from(state.selectedDevices);
      if (!ids.length) return;
      const items = ids.map((id) => {
        const d = findCachedDevice(id);
        return d && d.name ? `${d.name} (${id})` : id;
      });
      openConfirmModal({
        title: 'Batch Delete Devices',
        message: `Delete the following ${ids.length} device(s)?`,
        items,
        warning: 'Active connections will be kicked, and unused claim tokens, device-specific forwarding rules, and Outbox backlog will be cleaned up. Existing historical wide tables will not be deleted.',
        confirmText: `Confirm Delete (${ids.length})`,
        danger: true,
        onConfirm: async () => {
          const res = await api('/api/v1/admin/devices/batch-delete', {
            method: 'POST',
            body: { device_ids: ids }
          });
          applyBatchDeleteResult(res, ids, state.selectedDevices, 'device(s)');
          await Promise.all([H.loadOverview(), loadGroups(), loadDevices(), loadClaimTokens(), H.loadRoutes()]);
        }
      });
    });
    document.getElementById('newDeviceBtn').addEventListener('click', openNewDeviceModal);
    document.getElementById('claimTokensBtn').addEventListener('click', openClaimTokenModal);
    document.getElementById('createClaimTokenBtn').addEventListener('click', openClaimTokenModal);
    document.getElementById('deviceSearchInput').addEventListener('input', () => {
      if (state.deviceSearchTimer) clearTimeout(state.deviceSearchTimer);
      state.deviceSearchTimer = setTimeout(() => {
        state.devicePage = 1;
        loadDevices().catch((err) => toast(err.message, 'err'));
      }, 250);
    });
    document.getElementById('deviceStatusFilter').addEventListener('change', () => {
      state.devicePage = 1;
      loadDevices().catch((err) => toast(err.message, 'err'));
    });

    document.getElementById('devicesTableBody').addEventListener('click', async (e) => {
      const cb = e.target.closest('.dev-check');
      if (cb) {
        if (cb.checked) state.selectedDevices.add(cb.dataset.id);
        else state.selectedDevices.delete(cb.dataset.id);
        const pageCbs = Array.from(document.querySelectorAll('#devicesTableBody .dev-check'));
        const selectAll = document.getElementById('deviceSelectAll');
        if (selectAll && pageCbs.length) {
          const cnt = pageCbs.filter((x) => x.checked).length;
          selectAll.checked = cnt === pageCbs.length;
          selectAll.indeterminate = cnt > 0 && cnt < pageCbs.length;
        }
        updateBatchDeviceButtons();
        return;
      }
      const moreBtn = e.target.closest('.dev-more-btn');
      if (moreBtn) {
        e.stopPropagation();
        const menu = moreBtn.nextElementSibling;
        const wasHidden = menu.classList.contains('hidden');
        closeAllActionMenus();
        if (wasHidden) menu.classList.remove('hidden');
        return;
      }
      const simJumpBtn = e.target.closest('.dev-sim-jump-btn');
      if (simJumpBtn) {
        closeAllActionMenus();
        H.switchOpsTab('sim');
        window.switchTab('ops', simJumpBtn.dataset.id);
        return;
      }
      const shadowBtn = e.target.closest('.dev-shadow-btn');
      if (shadowBtn) { openDeviceShadowModal(shadowBtn.dataset.id); return; }

      const editBtn = e.target.closest('.dev-edit-btn');
      if (editBtn) { openEditDeviceModal(editBtn.dataset.id); return; }

      const delBtn = e.target.closest('.dev-del-btn');
      if (delBtn) {
        const id = delBtn.dataset.id;
        const dev = findCachedDevice(id);
        openConfirmModal({
          title: 'Confirm Device Deletion',
          message: `Delete device "${dev ? (dev.name || dev.id) : id}" (${id})?`,
          items: [dev && dev.name ? `${dev.name} (${id})` : id],
          warning: 'Active connections will be kicked, and unused claim tokens, device-specific forwarding rules, and Outbox backlog will be cleaned up. Existing historical wide tables will not be deleted.',
          confirmText: 'Confirm Delete',
          danger: true,
          onConfirm: async () => {
            await api('/api/v1/admin/devices/' + encodeURIComponent(id), { method: 'DELETE' });
            state.selectedDevices.delete(id);
            toast('Device deleted', 'ok');
            await Promise.all([H.loadOverview(), loadGroups(), loadDevices(), loadClaimTokens(), H.loadRoutes()]);
          }
        });
        return;
      }

      const guideBtn = e.target.closest('.dev-guide-btn');
      if (guideBtn) { closeAllActionMenus(); showOnboardingSnippets(guideBtn.dataset.id); return; }

      const stBtn = e.target.closest('.dev-status-btn');
      if (stBtn) {
        closeAllActionMenus();
        try {
          const res = await api('/api/v1/admin/devices/' + encodeURIComponent(stBtn.dataset.id) + '/status', {
            method: 'POST',
            body: { status: stBtn.dataset.status }
          });
          toast('Device status updated to ' + stBtn.dataset.status + (res.kicked ? ' (kicked ' + res.kicked + ' active connection(s))' : ''), 'ok');
          await loadDevices();
        } catch (err) { toast(err.message, 'err'); }
        return;
      }
      const rotBtn = e.target.closest('.dev-rotate-btn');
      if (rotBtn) { closeAllActionMenus(); openRotateSecretModal(rotBtn.dataset.id); return; }
      const certBtn = e.target.closest('.dev-cert-btn');
      if (certBtn) {
        closeAllActionMenus();
        try {
          const res = await api('/api/v1/admin/devices/' + encodeURIComponent(certBtn.dataset.id) + '/cert', { method: 'POST' });
          toast('X.509 device certificate issued', 'ok');
          openModal('Device X.509 Certificate & Private Key', `
            <p style="margin-top:0;">Serial: <code>${esc(res.cert ? res.cert.serial : '')}</code> · Fingerprint: <code>${esc(res.cert ? res.cert.fingerprint_sha256 : '')}</code></p>
            ${codeBlockHTML((res.cert ? res.cert.cert_pem : '') + '\n' + (res.private_key_pem || ''))}
            <div class="modal-footer"><button type="button" class="btn btn-primary" onclick="document.getElementById('modalCloseBtn').click()">Close</button></div>
          `, null, true);
        } catch (err) { toast(err.message, 'err'); }
      }
    });
  }

  Object.assign(H, {
    loadGroups,
    loadDevices,
    loadClaimTokens,
    groupNameById,
    renderGroupSidebar,
    statusBadge,
    syncDeviceSelectAllCheckbox,
    renderDevices,
    closeAllActionMenus,
    updateBatchDeviceButtons,
    renderClaimTokens,
    openNewGroupModal,
    openBatchGroupModal,
    renderProtoInheritBox,
    openNewDeviceModal,
    openEditDeviceModal,
    buildSampleFieldsFallback,
    normalizeOnboardingGuideData,
    protocolPortSummary,
    buildMqttPlanSection,
    buildDetailedOnboardingPlan,
    openOnboardingPlanModal,
    jumpToLocalTelemetry,
    lookupShadowField,
    openDeviceShadowModal,
    openRotateSecretModal,
    openClaimTokenModal,
    showOnboardingSnippets,
    initDevices
  });
})();
