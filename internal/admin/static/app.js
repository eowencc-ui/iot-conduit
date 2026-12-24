/* ==========================================================================
 * IoT-Hub Ops Console — Thin Bootstrap & Router Entry (/app.js)
 * --------------------------------------------------------------------------
 * Pure offline vanilla JavaScript entry point embedded via //go:embed static/*.
 * Loads after /js/core.js, /js/overview.js, /js/products.js, /js/devices.js,
 * /js/forwarding.js, and /js/ops.js on the shared window.IoTHub namespace.
 *
 * Responsibilities:
 *   1. Verify offline module registration & declare supported external sink
 *      adapter capabilities for console routing and diagnostics.
 *   2. Register top-level tab router (window.switchTab) & sub-tab switchers.
 *   3. Coordinate 5-second Page-Visibility-aware auto-refresh polling.
 *   4. Bind global login/logout, modal/backdrop, copy delegation & keyboard
 *      shortcuts (Esc, Alt+1..5).
 *   5. Invoke domain module initializers and bootstrap session state.
 * ========================================================================== */
(function () {
  'use strict';

  const H = (window.IoTHub = window.IoTHub || {});
  const {
    state,
    TAB_META,
    api,
    toast,
    copyText,
    closeModal,
    showLogin,
    showApp,
    fetchDevicePickerOptions
  } = H;

  /**
   * Offline domain modules expected on window.IoTHub before bootstrap runs.
   * Each module attaches its initializer and tab loader to window.IoTHub.
   */
  const REQUIRED_MODULES = [
    { id: 'core',       script: '/js/core.js',       check: 'api' },
    { id: 'overview',   script: '/js/overview.js',   check: 'initOverview' },
    { id: 'products',   script: '/js/products.js',   check: 'initProducts' },
    { id: 'devices',    script: '/js/devices.js',    check: 'initDevices' },
    { id: 'forwarding', script: '/js/forwarding.js', check: 'initForwarding' },
    { id: 'ops',        script: '/js/ops.js',        check: 'initOps' }
  ];

  /**
   * Canonical external forwarding adapter registry (9 external sinks).
   * Mirrors backend Outbox dispatchers and /js/forwarding.js target cards so
   * console diagnostics and capability checks share a single declarative map.
   */
  const CONSOLE_CAPABILITIES = {
    version: 'v2.2.0',
    offlineMode: true,
    primaryTabs: ['overview', 'products', 'devices', 'forwarding', 'ops'],
    externalSinks: [
      { type: 'pg_external',     category: 'database', label: 'External PostgreSQL',          supportsSchemaInspect: true },
      { type: 'mysql_compat',    category: 'database', label: 'MySQL Database (Legacy)',      supportsSchemaInspect: true },
      { type: 'influx_optional', category: 'tsdb',     label: 'InfluxDB 2.7',                 supportsSchemaInspect: false },
      { type: 'webhook',         category: 'http',     label: 'HTTP / HTTPS Webhook',         supportsSchemaInspect: false },
      { type: 'mqtt_external',   category: 'broker',   label: 'External MQTT',                supportsSchemaInspect: false },
      { type: 'kafka',           category: 'mq',       label: 'Kafka Message Queue',          supportsSchemaInspect: false },
      { type: 'amqp',            category: 'mq',       label: 'AMQP / RabbitMQ Queue',        supportsSchemaInspect: false },
      { type: 'rocketmq',        category: 'mq',       label: 'RocketMQ Message Queue',       supportsSchemaInspect: false },
      { type: 's3_object',       category: 'storage',  label: 'S3 Object Storage (OBS/OSS/MinIO)', supportsSchemaInspect: false }
    ],
    shortcuts: [
      { key: 'Escape', desc: 'Close current modal or dropdown menu' },
      { key: 'Alt+1',  tab: 'overview',   desc: 'Switch to Overview & Link Monitoring' },
      { key: 'Alt+2',  tab: 'products',   desc: 'Switch to Products' },
      { key: 'Alt+3',  tab: 'devices',    desc: 'Switch to Devices' },
      { key: 'Alt+4',  tab: 'forwarding', desc: 'Switch to Forwarding & Outbox' },
      { key: 'Alt+5',  tab: 'ops',        desc: 'Switch to Operations' }
    ]
  };

  /**
   * Validates that every expected offline module script executed cleanly.
   * Returns an array of missing module descriptors (empty when healthy).
   */
  function verifyLoadedModules() {
    const missing = [];
    for (let i = 0; i < REQUIRED_MODULES.length; i++) {
      const mod = REQUIRED_MODULES[i];
      if (typeof H[mod.check] !== 'function') {
        missing.push(mod);
      }
    }
    return missing;
  }

  // ==================== Primary Navigation & Sub-Tab Routing ====================

  function switchTab(tabName, preselectDeviceId) {
    const targetTab = TAB_META && TAB_META[tabName] ? tabName : 'overview';
    state.activeTab = targetTab;
    if (preselectDeviceId) {
      state.preselectSimDevice = preselectDeviceId;
    }

    document.querySelectorAll('.side-nav-item').forEach((btn) => {
      const active = btn.dataset.tab === targetTab;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-selected', active ? 'true' : 'false');
    });

    document.querySelectorAll('.tab-panel').forEach((panel) => {
      panel.classList.toggle('active', panel.id === 'tab-' + targetTab);
    });

    const meta = (TAB_META && TAB_META[targetTab]) || {
      title: 'Overview & Link Monitoring',
      sub: 'Gateway ingestion -> Local PG direct storage + External Forwarding (Outbox) end-to-end status and security posture'
    };
    const titleEl = document.getElementById('pageTitle');
    const subEl = document.getElementById('pageSub');
    if (titleEl) titleEl.textContent = meta.title;
    if (subEl) subEl.textContent = meta.sub;

    return loadTab(targetTab);
  }

  // Preserve global window.switchTab for inline onclick handlers in index.html
  window.switchTab = switchTab;

  function switchSubtab(subName) {
    const targetSub = ['rules', 'outbox'].includes(subName) ? subName : 'rules';
    state.activeSubtab = targetSub;
    document.querySelectorAll('[data-subtab]').forEach((btn) => {
      btn.classList.toggle('active', btn.dataset.subtab === targetSub);
    });
    ['rules', 'outbox'].forEach((name) => {
      const panel = document.getElementById('subtab-' + name);
      if (panel) panel.classList.toggle('active', name === targetSub);
    });
    const batchDelRulesBtn = document.getElementById('batchDeleteRulesBtn');
    if (batchDelRulesBtn) {
      batchDelRulesBtn.classList.toggle('hidden', targetSub !== 'rules');
    }
  }

  function switchDevTab(devTabName) {
    const targetDevTab = ['list', 'tokens'].includes(devTabName) ? devTabName : 'list';
    state.activeDevtab = targetDevTab;
    document.querySelectorAll('[data-devtab]').forEach((btn) => {
      btn.classList.toggle('active', btn.dataset.devtab === targetDevTab);
    });
    ['list', 'tokens'].forEach((name) => {
      const panel = document.getElementById('devtab-' + name);
      if (panel) panel.classList.toggle('active', name === targetDevTab);
    });
  }

  function switchOpsTab(opsTabName) {
    const targetOpsTab = ['sim', 'query', 'audit'].includes(opsTabName) ? opsTabName : 'sim';
    state.activeOpstab = targetOpsTab;
    document.querySelectorAll('[data-opstab]').forEach((btn) => {
      btn.classList.toggle('active', btn.dataset.opstab === targetOpsTab);
    });
    ['sim', 'query', 'audit'].forEach((name) => {
      const panel = document.getElementById('opstab-' + name);
      if (panel) panel.classList.toggle('active', name === targetOpsTab);
    });
  }

  // ==================== On-Demand Tab Data Loading ====================

  async function loadTab(tabName) {
    const seq = ++state.tabLoadSeq;
    try {
      if (tabName === 'overview') {
        await H.loadOverview();
      } else if (tabName === 'products') {
        await Promise.all([H.loadOverview(), H.loadProducts()]);
        if (seq !== state.tabLoadSeq) return;
        H.renderProducts();
      } else if (tabName === 'devices') {
        await Promise.all([
          H.loadProducts(),
          H.loadGroups(),
          H.loadDevices(),
          H.loadClaimTokens()
        ]);
      } else if (tabName === 'forwarding') {
        await Promise.all([
          H.loadOverview(),
          H.loadProducts(),
          H.loadGroups(),
          H.loadSinks(),
          H.loadRoutes(),
          H.loadOutbox()
        ]);
      } else if (tabName === 'ops') {
        const simSel = document.getElementById('simDeviceSelect');
        const simSearch = document.getElementById('simDeviceSearchInput');
        const preId = state.preselectSimDevice || (simSel ? simSel.value : '');
        const simQuery = simSearch ? simSearch.value.trim() : '';

        const [, , simItems] = await Promise.all([
          H.loadOverview(),
          H.loadProducts(),
          fetchDevicePickerOptions(simQuery, 50, preId).catch(() => []),
          H.loadTraces(),
          H.loadAuditLogs()
        ]);
        if (seq !== state.tabLoadSeq) return;

        state.simDevices = simItems;
        H.populateSimulatorSelectors();
        H.populateTelemetryTableSelect();

        if (state.pendingTelemetryJump) {
          const jump = state.pendingTelemetryJump;
          state.pendingTelemetryJump = null;
          const sel = document.getElementById('telemetryTableSelect');
          const devInp = document.getElementById('telemetryDeviceInput');
          if (sel && jump.table && Array.from(sel.options).some((o) => o.value === jump.table)) {
            sel.value = jump.table;
          }
          if (devInp && jump.deviceId !== undefined) {
            devInp.value = jump.deviceId || '';
          }
          H.updateOpsQueryState();
          if (sel && sel.value) {
            H.queryTelemetry().catch((e) => toast(e.message, 'err'));
          }
        }
      }
    } catch (err) {
      if (seq === state.tabLoadSeq) {
        toast(err.message || 'Failed to load page data', 'err');
      }
    }
  }

  // ==================== 5-Second Auto-Refresh Scheduler ====================

  function runAutoRefreshTick() {
    if (document.hidden || !isAppVisible()) return;
    const toggle = document.getElementById('autoRefreshToggle');
    if (!toggle || !toggle.checked) return;

    if (state.activeTab === 'overview') {
      H.loadOverview({ fromPoll: true }).catch(() => {});
    } else if (state.activeTab === 'forwarding') {
      H.loadOverview({ fromPoll: true })
        .then((updated) => {
          if (updated && state.activeTab === 'forwarding') {
            H.renderForwardingRules();
          }
        })
        .catch(() => {});
      if (state.activeSubtab === 'outbox') {
        H.loadOutbox({ fromPoll: true }).catch(() => {});
      }
    } else if (state.activeTab === 'ops' && state.activeOpstab === 'sim') {
      H.loadTraces({ fromPoll: true }).catch(() => {});
    }
  }

  function startAutoRefresh() {
    if (state.autoTimer) clearInterval(state.autoTimer);
    if (!state.visibilityBound) {
      state.visibilityBound = true;
      document.addEventListener('visibilitychange', () => {
        if (!isAppVisible()) return;
        if (!document.hidden) runAutoRefreshTick();
      });
    }
    state.autoTimer = setInterval(runAutoRefreshTick, 5000);
  }

  // ==================== Global Event Delegation, Login & Shortcuts ====================

  function isEditableTarget(el) {
    if (!el) return false;
    const tag = String(el.tagName || '').toUpperCase();
    return tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || !!el.isContentEditable;
  }

  function isAppVisible() {
    const appEl = document.getElementById('appView');
    return !!appEl && !appEl.classList.contains('hidden');
  }

  function bindGlobalEvents() {
    // Global click delegation: inline copy, code block copy, action menu dismissal
    document.addEventListener('click', (e) => {
      const inlineCopyBtn = e.target.closest('.inline-copy-btn');
      if (inlineCopyBtn) {
        copyText(inlineCopyBtn.dataset.copyVal || '');
        return;
      }
      const copyBtn = e.target.closest('.copy-btn');
      if (copyBtn) {
        const targetSel = copyBtn.dataset.copyTarget;
        const pre = targetSel
          ? document.querySelector(targetSel)
          : copyBtn.closest('.code-wrap')?.querySelector('pre');
        if (pre) copyText(pre.textContent || '');
        return;
      }
      if (!e.target.closest('.action-menu') && typeof H.closeAllActionMenus === 'function') {
        H.closeAllActionMenus();
      }
    });

    // Login form submission
    const loginForm = document.getElementById('loginForm');
    if (loginForm) {
      loginForm.addEventListener('submit', async (e) => {
        e.preventDefault();
        const errEl = document.getElementById('loginError');
        if (errEl) errEl.classList.add('hidden');
        try {
          await api('/api/v1/admin/login', {
            method: 'POST',
            body: {
              username: document.getElementById('loginUsername').value.trim(),
              password: document.getElementById('loginPassword').value
            }
          });
          const pwdEl = document.getElementById('loginPassword');
          if (pwdEl) pwdEl.value = '';
          closeModal();
          showApp();
          switchTab('overview');
        } catch (err) {
          if (errEl) {
            errEl.textContent = err.message;
            errEl.classList.remove('hidden');
          }
        }
      });
    }

    // Logout button
    const logoutBtn = document.getElementById('logoutBtn');
    if (logoutBtn) {
      logoutBtn.addEventListener('click', async () => {
        await fetch('/api/v1/admin/logout', { method: 'POST', credentials: 'same-origin' }).catch(() => {});
        showLogin();
      });
    }

    // Topbar refresh & sidebar navigation
    const refreshBtn = document.getElementById('refreshBtn');
    if (refreshBtn) {
      refreshBtn.addEventListener('click', () => loadTab(state.activeTab));
    }
    document.querySelectorAll('.side-nav-item').forEach((btn) => {
      btn.addEventListener('click', () => switchTab(btn.dataset.tab));
    });

    // Modal close button & backdrop dismissal
    const modalCloseBtn = document.getElementById('modalCloseBtn');
    if (modalCloseBtn) {
      modalCloseBtn.addEventListener('click', closeModal);
    }
    const modalBackdrop = document.getElementById('modalBackdrop');
    if (modalBackdrop) {
      modalBackdrop.addEventListener('click', (e) => {
        if (e.target.id === 'modalBackdrop') closeModal();
      });
    }

    // Keyboard shortcuts: Esc closes modal/menus; Alt+1..5 switches primary tabs
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') {
        const backdrop = document.getElementById('modalBackdrop');
        if (backdrop && !backdrop.classList.contains('hidden')) {
          closeModal();
          return;
        }
        if (typeof H.closeAllActionMenus === 'function') {
          H.closeAllActionMenus();
        }
        return;
      }

      if (e.altKey && !e.ctrlKey && !e.metaKey && isAppVisible() && !isEditableTarget(e.target)) {
        const idx = Number(e.key) - 1;
        if (idx >= 0 && idx < CONSOLE_CAPABILITIES.primaryTabs.length) {
          e.preventDefault();
          switchTab(CONSOLE_CAPABILITIES.primaryTabs[idx]);
        }
      }
    });
  }

  // ==================== Module Initialization & Session Check ====================

  function bootstrapConsole() {
    const missing = verifyLoadedModules();
    if (missing.length > 0) {
      const names = missing.map((m) => m.script).join(', ');
      if (typeof toast === 'function') {
        toast('Console static modules failed to load completely: ' + names, 'err', 8000);
      }
      return;
    }

    bindGlobalEvents();
    H.initOverview();
    H.initProducts();
    H.initDevices();
    H.initForwarding();
    H.initOps();

    api('/api/v1/admin/overview')
      .then(() => {
        showApp();
        switchTab('overview');
      })
      .catch(() => {
        showLogin();
      });
  }

  Object.assign(H, {
    CONSOLE_CAPABILITIES,
    verifyLoadedModules,
    switchTab,
    switchSubtab,
    switchDevTab,
    switchOpsTab,
    loadTab,
    runAutoRefreshTick,
    startAutoRefresh,
    bootstrapConsole
  });

  bootstrapConsole();
})();
