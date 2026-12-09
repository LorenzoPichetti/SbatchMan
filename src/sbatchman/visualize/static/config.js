// config.js — turning a node/tab's live UI state into a saved config object
// (and back), and the workspace-level JSON import/export this all serves.
//
// This module is patched more heavily by the addon files than any other
// split so far: axis_addon.js wraps window.getNodeConfig/applyNodeConfig to
// carry its axis-range/y2/error-bar fields; grid_addon.js wraps
// window.getTabConfig/applyTabConfig to carry share_x/share_y/panel-labels/
// legend; style_addon.js wraps window.download/applyWorkspace to carry the
// global style. Every internal call site below that could reach one of
// those six functions goes through window.* rather than a local reference —
// see plotting.js and grid.js's module headers for the fuller reasoning
// behind this rule; getting it wrong here is exactly how three class of
// regression already slipped into earlier chunks before being caught.
import { G, getState, toArray } from './state.js';
import { api, clientLog } from './log.js';
import './builder.js';
import './tabs.js';
import './grid.js';

let SCRIPT_PATHS = [];
let loadedWorkspaceHandle = null;

async function mergeScriptPaths(paths = SCRIPT_PATHS) {
  const result = await api('POST', '/api/script_paths/merge', { paths });
  if (result.error || !result.ok) throw new Error(result.error || 'Could not save Python script paths.');
  SCRIPT_PATHS = result.paths || [];
  return SCRIPT_PATHS;
}

async function loadScriptPaths() {
  const result = await api('GET', '/api/script_paths');
  if (result.error) throw new Error(result.error);
  SCRIPT_PATHS = result.paths || [];
  return result;
}

function isEmptyVal(v) {
  return v === '' || v === null || v === undefined ||
    (Array.isArray(v) && v.length === 0) ||
    (typeof v === 'object' && !Array.isArray(v) && Object.keys(v).length === 0);
}

function pruneConfig(obj, alwaysKeep) {
  const out = {};
  for (const [k, v] of Object.entries(obj)) {
    if (alwaysKeep.includes(k)) { out[k] = v; continue; }
    if (isEmptyVal(v)) continue;
    out[k] = v;
  }
  return out;
}

export function getNodeConfig(id) {
  const st = getState(id);
  if (!st) return null;
  const pt = G.plotTypes[st.plotType] || {};
  const extra = {};
  for (const [key, defVal] of Object.entries(pt.defaults || {})) {
    const inp = document.getElementById(`extra-${id}-${key}`);
    if (!inp) continue;
    const val = isNaN(inp.value) ? inp.value : Number(inp.value);
    if (String(val) !== String(defVal)) extra[key] = val; // only non-default values
  }
  for (const field of G.plotFields[st.plotType] || []) {
    const input = document.getElementById(`plot-field-${id}-${field.name}`);
    if (!input) continue;
    const val = input.type === 'checkbox' ? input.checked
      : input.type === 'number' ? (input.value === '' ? '' : Number(input.value)) : input.value;
    const defaultValue = input.type === 'checkbox' ? field.default === 'true'
      : input.type === 'number' && field.default !== '' ? Number(field.default) : field.default || '';
    if (val !== defaultValue) extra[field.name] = val;
  }
  const raw = {
    database: window.currentDb ? window.currentDb(id) : (G.singleDb ? G.defaultDb : document.getElementById(`db-select-${id}`)?.value) || '',
    sql: document.getElementById(`sql-input-${id}`)?.value || '',
    plotType: st.plotType,
    chartTitle: document.getElementById(`chart-title-${id}`)?.value || '',
    x: st.xCols?.[0] || document.getElementById(`x-col-${id}`)?.value || '',
    xCols: st.xCols || [],
    xSortDirections: st.xSortDirections || {},
    ySortDirections: st.ySortDirections || {},
    y: st.yCols,
    group: st.groupCols,
    markerBy: st.markerBy,
    dashBy: st.dashBy,
    z: document.getElementById(`plot-field-${id}-z`)?.value || st.z || '',
    xLabel: document.getElementById(`x-label-${id}`)?.value || '',
    yLabel: document.getElementById(`y-label-${id}`)?.value || '',
    xLabelHidden: !!document.getElementById(`x-label-hidden-${id}`)?.checked,
    yLabelHidden: !!document.getElementById(`y-label-hidden-${id}`)?.checked,
    xScale: (document.getElementById(`x-scale-${id}`)?.value || 'linear') === 'linear' ? '' : document.getElementById(`x-scale-${id}`).value,
    yScale: (document.getElementById(`y-scale-${id}`)?.value || 'linear') === 'linear' ? '' : document.getElementById(`y-scale-${id}`).value,
    xTickFmt: document.getElementById(`x-tickfmt-${id}`)?.value || '',
    yTickFmt: document.getElementById(`y-tickfmt-${id}`)?.value || '',
    tickFormatter: document.getElementById(`tick-formatter-${id}`)?.value || '',
    legendPosition: (document.getElementById(`legend-position-${id}`)?.value || 'right') === 'right' ? '' : document.getElementById(`legend-position-${id}`).value,
    legendTitle: document.getElementById(`legend-title-${id}`)?.value || '',
    legendFieldSeparator: document.getElementById(`legend-field-separator-${id}`)?.value ?? ' | ',
    legendFieldFormat: document.getElementById(`legend-field-format-${id}`)?.value || '{column}={value}',
    legendOrientation: document.getElementById(`legend-orientation-${id}`)?.value || '',
    legendRows: document.getElementById(`legend-rows-${id}`)?.value ? Number(document.getElementById(`legend-rows-${id}`).value) : '',
    legendColumns: document.getElementById(`legend-columns-${id}`)?.value ? Number(document.getElementById(`legend-columns-${id}`).value) : '',
    legendMarkerSize: document.getElementById(`legend-marker-size-${id}`)?.value ? Number(document.getElementById(`legend-marker-size-${id}`).value) : '',
    showLegend: document.getElementById(`show-legend-${id}`)?.checked !== false,
    shortLegend: !!document.getElementById(`short-legend-${id}`)?.checked,
    shortLegendLabels: {
      color: document.getElementById(`short-legend-color-label-${id}`)?.checked !== false,
      linestyle: document.getElementById(`short-legend-linestyle-label-${id}`)?.checked !== false,
      marker: document.getElementById(`short-legend-marker-label-${id}`)?.checked !== false,
    },
    extra,
    customScript: document.getElementById(`script-${id}`)?.value || '',
    transformScript: document.getElementById(`transform-${id}`)?.value || '',
    layoutScript: document.getElementById(`layout-script-${id}`)?.value || '',
  };
  return pruneConfig(raw, ['database', 'sql', 'plotType']);
}

export function applyNodeConfig(id, cfg) {
  const st = getState(id);
  if (!st || !cfg) return;
  const f = (sid, val) => { const el = document.getElementById(`${sid}-${id}`); if (el && val !== undefined) el.value = val; };
  f('db-select', cfg.database);
  f('sql-input', cfg.sql);
  f('chart-title', cfg.chartTitle || '');
  f('x-label', cfg.xLabel || '');
  f('y-label', cfg.yLabel || '');
  { const el = document.getElementById(`x-label-hidden-${id}`); if (el) el.checked = !!cfg.xLabelHidden; }
  { const el = document.getElementById(`y-label-hidden-${id}`); if (el) el.checked = !!cfg.yLabelHidden; }
  f('x-scale', cfg.xScale || 'linear');
  f('y-scale', cfg.yScale || 'linear');
  f('x-tickfmt', cfg.xTickFmt || '');
  f('y-tickfmt', cfg.yTickFmt || '');
  f('tick-formatter', cfg.tickFormatter || '');
  f('legend-position', cfg.legendPosition || 'right');
  f('legend-title', cfg.legendTitle || '');
  f('legend-field-separator', cfg.legendFieldSeparator ?? ' | ');
  f('legend-field-format', cfg.legendFieldFormat || '{column}={value}');
  f('legend-orientation', cfg.legendOrientation || '');
  f('legend-rows', cfg.legendRows ?? '');
  f('legend-columns', cfg.legendColumns ?? '');
  f('legend-marker-size', cfg.legendMarkerSize ?? '');
  { const el = document.getElementById(`show-legend-${id}`); if (el) el.checked = cfg.showLegend !== false; }
  { const el = document.getElementById(`short-legend-${id}`); if (el) el.checked = !!cfg.shortLegend; }
  { const labels = cfg.shortLegendLabels || {}; for (const category of ['color', 'linestyle', 'marker']) {
    const el = document.getElementById(`short-legend-${category}-label-${id}`);
    if (el) el.checked = labels[category] !== false;
  } }
  f('script', cfg.customScript || '');
  f('transform', cfg.transformScript || '');
  f('layout-script', cfg.layoutScript || '');
  // Configuration import assigns textarea values programmatically, so refresh
  // the visual layer explicitly. This does not alter any editor value.
  window.enhanceCodeEditors?.(document.getElementById(`builder-inner-${id}`) || document);

  st.database = cfg.database || st.database;
  st.plotType = cfg.plotType || 'line';
  st.columns = toArray(cfg.columns);
  st.x = cfg.x || '';
  st.xCols = toArray(cfg.xCols).length ? toArray(cfg.xCols) : (st.x ? [st.x] : []);
  st.xSortDirections = cfg.xSortDirections || {};
  st.ySortDirections = cfg.ySortDirections || {};
  st.z = cfg.z || '';
  st.yCols = toArray(cfg.y);
  st.groupCols = toArray(cfg.group);
  // Keep column-dependent selections in state while the imported SQL runs;
  // their <select> options do not exist yet at this point.
  st.markerBy = toArray(cfg.markerBy);
  st.dashBy = toArray(cfg.dashBy);
  st.extra = cfg.extra || {};
  if (cfg.z && st.extra.z === undefined) st.extra.z = cfg.z;
  st.customScript = cfg.customScript || '';
  st.transformScript = cfg.transformScript || '';
  st.layoutScript = cfg.layoutScript || '';

  // window.*, not local: axis_addon.js doesn't wrap these two, but they DO
  // need to reflect st.plotType having just changed above, and staying
  // consistent with the window.* rule here avoids relying on load-order
  // subtleties if a future addon ever does wrap them.
  window.renderPlotChips(id);
  window.renderExtraOpts(id);
  window.renderPlotSpecificFields(id);
  if (st.columns.length) {
    window.updateAxisControls(id, st.columns);
    window.updateFacetGroupColumns?.(id, st.columns);
  }
  f('x-col', st.x);
  for (const [key, val] of Object.entries(cfg.extra || {})) {
    const inp = document.getElementById(`extra-${id}-${key}`);
    if (inp) inp.value = val;
  }

  if (cfg.sql && cfg.sql.trim()) {
    // window.runShow: axis_addon.js wraps it to restore its own
    // error-y/-low/-high selects once this query actually resolves (see
    // builder.js's wireBuilderColumns for the fuller version of this
    // comment — this is the other call site that reasoning applies to).
    setTimeout(() => window.runShow(id).then(() => {
      setTimeout(() => {
        f('x-col', cfg.x || '');
      }, 0);
    }), 0);
  }
}

export function getTabConfig(tabId) {
  const tab = G.tabs.find(t => t.id === tabId);
  if (!tab) return null;
  const mode = tab.state.mode === 'facet' ? 'facet' : 'grid';
  const cfg = { version: 3, label: tab.label, mode,
    rendererBackend: tab.state.rendererBackend || 'matplotlib' };
  // Retain the tab-level builder config for compatibility and to avoid
  // dropping values from workspaces created before the grid conversion.
  cfg.single = window.getNodeConfig(tabId);
  if (tab.state.grid) {
    cfg.grid = {
      rows: tab.state.grid.rows, cols: tab.state.grid.cols,
      activePanelIndex: Math.max(0, tab.state.grid.panelIds.indexOf(tab.state.grid.activePanel)),
      // window.getNodeConfig: axis_addon.js wraps it to add xMin/y2Cols/
      // errorY/etc; a local call here would silently export plain configs
      // with none of that for every panel.
      panels: tab.state.grid.panelIds.map(pid => window.getNodeConfig(pid)),
    };
  }
  return cfg;
}

function restoreGridConfig(tabId, grid, mode) {
  const tab = G.tabs.find(t => t.id === tabId);
  if (!tab || !grid) return;
  // Construct panels through the wrapped API so addon controls are wired for
  // every imported grid, including a grid saved before the mode conversion.
  window.setFigureMode(tabId, mode === 'facet' ? 'facet' : 'grid');
  document.getElementById(`grid-rows-${tabId}`).value = grid.rows || 1;
  document.getElementById(`grid-cols-${tabId}`).value = grid.cols || 1;
  window.applyGrid(tabId);
  tab.state.grid.panelIds.forEach((pid, i) => {
    if (grid.panels?.[i]) window.applyNodeConfig(pid, grid.panels[i]);
  });
  const activeIndex = Math.min(tab.state.grid.panelIds.length - 1,
    Math.max(0, Number(grid.activePanelIndex) || 0));
  if (tab.state.grid.panelIds[activeIndex]) window.showBuilderFor(tabId, tab.state.grid.panelIds[activeIndex]);
}

export function applyTabConfig(tabId, cfg) {
  if (!cfg || cfg.version < 2) { alert('Invalid or incompatible config (expected version 2 or later).'); return; }
  if (cfg.script_paths?.length) {
    mergeScriptPaths(cfg.script_paths).catch(e => {
      clientLog(`Could not register config Python paths: ${e.message}`, 'error');
    });
  }
  const tab = G.tabs.find(t => t.id === tabId);
  if (!tab) return;
  tab.label = cfg.label || tab.label;
  tab.state.rendererBackend = cfg.rendererBackend === 'plotly' ? 'plotly' : 'matplotlib';
  const backendEl = document.getElementById(`renderer-backend-${tabId}`);
  if (backendEl) backendEl.value = tab.state.rendererBackend;
  const lbl = document.querySelector(`#tabbtn-${tabId} .tab-label`);
  if (lbl) lbl.textContent = tab.label;

  // Legacy exports used mode="single" with the node config at the root.
  // Load these as a one-panel static grid so their settings remain intact.
  const mode = cfg.mode === 'facet' ? 'facet' : 'grid';
  if (cfg.grid) restoreGridConfig(tabId, cfg.grid, mode);
  else {
    window.setFigureMode(tabId, 'grid');
    const firstPanel = G.tabs.find(t => t.id === tabId)?.state.grid?.panelIds?.[0];
    if (firstPanel) window.applyNodeConfig(firstPanel, cfg.single || cfg);
  }
  const radios = document.getElementsByName(`mode-${tabId}`);
  radios.forEach(r => { r.checked = (r.value === mode); });
  if (cfg.grid && cfg.single) window.applyNodeConfig(tabId, cfg.single);
  window.setStatus(tabId, 'Config loaded — click Run to render', 'warn');
  clientLog(`Config imported into tab "${tab.label}"`);
}

export function applyWorkspace(ws, sourceLabel) {
  if (!ws?.tabs?.length) { alert('Invalid workspace file.'); return; }
  if (ws.script_paths?.length) {
    mergeScriptPaths(ws.script_paths).catch(e => {
      clientLog(`Could not register workspace Python paths: ${e.message}`, 'error');
    });
  }
  [...G.tabs].forEach(t => window.closeTab(t.id));
  G.tabs = [];
  document.querySelectorAll('.plot-tab').forEach(el => el.remove());
  document.querySelectorAll('.workspace').forEach(el => el.remove());
  ws.tabs.forEach(cfg => {
    const newId = window.createTab(cfg.label || `Plot ${G.nextTabId}`, {});
    // window.applyTabConfig: grid_addon.js wraps it to restore its own
    // grid-level settings — same reasoning as applyNodeConfig above.
    window.applyTabConfig(newId, cfg);
  });
  const activeIndex = Math.min(ws.tabs.length - 1,
    Math.max(0, Number(ws.activeTabIndex) || 0));
  if (G.tabs[activeIndex]) window.activateTab(G.tabs[activeIndex].id);
  clientLog(`Workspace ${sourceLabel}: ${ws.tabs.length} tab(s)`);
}

// --- small utilities shared with export_image.js's PNG/SVG export (chunk 9) --
export function download(text, filename) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([text], { type: 'application/json' }));
  a.download = filename; a.click(); URL.revokeObjectURL(a.href);
}

export function readJson(file, cb) {
  const r = new FileReader();
  r.onload = ev => {
    try {
      Promise.resolve(cb(JSON.parse(ev.target.result)))
        .catch(e => alert('Could not load JSON: ' + e.message));
    } catch (e) { alert('Could not parse JSON: ' + e.message); }
  };
  r.readAsText(file);
}

async function copyText(text) {
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(text);
      return;
    }
  } catch (e) { /* try the textarea fallback below */ }
  const field = document.createElement('textarea');
  field.value = text;
  field.setAttribute('readonly', '');
  field.style.cssText = 'position:fixed;left:-9999px;top:0';
  document.body.appendChild(field);
  field.select();
  const copied = document.execCommand('copy');
  field.remove();
  if (!copied) throw new Error('Clipboard access was denied by the browser.');
}

function openWorkspaceExportMenu(button, json, filename) {
  if (button._workspaceExportClose) {
    button._workspaceExportClose();
    return;
  }
  const menu = document.createElement('div');
  menu.setAttribute('role', 'menu');
  menu.style.cssText = 'position:fixed;z-index:1000;display:flex;flex-direction:column;gap:4px;padding:6px;background:var(--bg2);border:1px solid var(--border2);border-radius:6px;box-shadow:0 8px 24px rgba(0,0,0,.35);min-width:190px';
  const rect = button.getBoundingClientRect();
  menu.style.left = `${Math.max(8, Math.min(rect.left, window.innerWidth - 205))}px`;
  menu.style.top = `${rect.bottom + 4}px`;

  const close = () => {
    menu.remove();
    button.setAttribute('aria-expanded', 'false');
    delete button._workspaceExportClose;
    document.removeEventListener('pointerdown', dismiss);
    document.removeEventListener('keydown', onKey);
  };
  const dismiss = e => { if (!menu.contains(e.target) && e.target !== button) close(); };
  const onKey = e => { if (e.key === 'Escape') close(); };
  const addChoice = (label, action) => {
    const choice = document.createElement('button');
    choice.type = 'button'; choice.className = 'btn'; choice.textContent = label;
    choice.setAttribute('role', 'menuitem');
    choice.style.cssText = 'justify-content:flex-start;width:100%;padding:7px 9px';
    choice.addEventListener('click', async () => {
      close();
      try { await action(); }
      catch (e) { clientLog(`Workspace export failed: ${e.message}`, 'error'); alert(`Could not export workspace: ${e.message}`); }
    });
    menu.appendChild(choice);
  };
  addChoice('Download JSON file', () => {
    window.download(json, filename);
    clientLog('Workspace JSON downloaded.');
  });
  addChoice('Copy JSON to clipboard', async () => {
    await copyText(json);
    clientLog('Workspace JSON copied to clipboard.');
  });
  if (loadedWorkspaceHandle || window.initialWorkspaceSaveAvailable) {
    addChoice('Overwrite loaded JSON file', async () => {
      if (loadedWorkspaceHandle) {
        const writable = await loadedWorkspaceHandle.createWritable();
        await writable.write(json);
        await writable.close();
        const message = `Workspace JSON overwritten successfully: ${loadedWorkspaceHandle.name}`;
        clientLog(message);
        alert(message);
      } else {
        const result = await api('POST', '/api/save_workspace', {workspace: JSON.parse(json)});
        if (result.error || !result.ok) throw new Error(result.error || 'Could not overwrite the loaded workspace file.');
        const message = `Workspace JSON overwritten successfully: ${result.path}`;
        clientLog(message);
        alert(message);
      }
    });
  }

  document.body.appendChild(menu);
  button.setAttribute('aria-expanded', 'true');
  button._workspaceExportClose = close;
  document.addEventListener('pointerdown', dismiss);
  document.addEventListener('keydown', onKey);
}

export function wireConfigControls() {
  const pathsDialog = document.getElementById('script-paths-dialog');
  const pathsInput = document.getElementById('script-paths-input');
  const pathsFile = document.getElementById('script-paths-file');
  document.getElementById('btn-script-paths').addEventListener('click', async () => {
    try {
      const result = await loadScriptPaths();
      pathsInput.value = SCRIPT_PATHS.join('\n');
      pathsFile.textContent = `Saved in ${result.config_file}`;
      pathsDialog.showModal();
    } catch (e) {
      clientLog(`Could not load Python script paths: ${e.message}`, 'error');
      alert(`Could not load Python script paths: ${e.message}`);
    }
  });
  document.getElementById('script-paths-cancel').addEventListener('click', () => pathsDialog.close());
  document.getElementById('script-paths-save').addEventListener('click', async () => {
    const paths = pathsInput.value.split(/\r?\n/).map(path => path.trim()).filter(Boolean);
    try {
      const result = await api('POST', '/api/script_paths', { paths });
      if (result.error || !result.ok) throw new Error(result.error || 'unknown error');
      SCRIPT_PATHS = result.paths || [];
      pathsFile.textContent = `Saved in ${result.config_file}`;
      pathsDialog.close();
      clientLog(`Saved ${SCRIPT_PATHS.length} Python script path(s).`);
    } catch (e) { alert(`Could not save Python script paths: ${e.message}`); }
  });
  loadScriptPaths().catch(e => clientLog(`Could not load Python script paths: ${e.message}`, 'warn'));

  document.getElementById('btn-export-config').addEventListener('click', async () => {
    // Include the global style with a standalone tab config; workspace
    // exports carry the same style at the workspace level.
    const cfg = window.getTabConfig(G.activeTab);
    if (!cfg) return;
    try { cfg.script_paths = await mergeScriptPaths(); }
    catch (e) { alert(`Could not save Python script paths: ${e.message}`); return; }
    cfg.style = window.G_STYLE || {};
    window.download(JSON.stringify(cfg, null, 2), `plot-config-${cfg.label.replace(/\s+/g, '-')}.json`);
    clientLog(`Config exported for tab "${cfg.label}"`);
  });
  document.getElementById('btn-import-config').addEventListener('click', () => document.getElementById('import-file-input').click());
  document.getElementById('import-file-input').addEventListener('change', e => {
    const f = e.target.files[0]; if (!f) return;
    readJson(f, async cfg => {
      if (cfg.script_paths?.length) await mergeScriptPaths(cfg.script_paths);
      window.applyTabConfig(G.activeTab, cfg);
    });
    e.target.value = '';
  });

  document.getElementById('btn-export-all').addEventListener('click', async event => {
    const exportButton = event.currentTarget;
    // window.getTabConfig here too, and for the same reason: this is a
    // *workspace* export, exactly the shape style_addon.js's window.download
    // wrap looks for to inject the global style.
    const ws = { version: 3,
      activeTabIndex: Math.max(0, G.tabs.findIndex(t => t.id === G.activeTab)),
      tabs: G.tabs.map(t => window.getTabConfig(t.id)), style: window.G_STYLE || {} };
    try { ws.script_paths = await mergeScriptPaths(); }
    catch (e) {
      clientLog(`Workspace export failed: ${e.message}`, 'error');
      alert(`Could not save Python script paths: ${e.message}`);
      return;
    }
    const json = JSON.stringify(ws, null, 2);
    openWorkspaceExportMenu(exportButton, json, `workspace-${Date.now()}.json`);
  });
  document.getElementById('btn-import-all').addEventListener('click', async () => {
    if (window.showOpenFilePicker) {
      try {
        const [handle] = await window.showOpenFilePicker({
          multiple: false,
          types: [{description: 'Workspace JSON', accept: {'application/json': ['.json']}}],
        });
        const file = await handle.getFile();
        const workspace = JSON.parse(await file.text());
        if (!workspace?.tabs?.length) throw new Error('Invalid workspace file.');
        if (workspace.script_paths?.length) await mergeScriptPaths(workspace.script_paths);
        window.applyWorkspace(workspace, `imported from ${file.name}`);
        loadedWorkspaceHandle = handle;
        window.initialWorkspaceSaveAvailable = false;
      } catch (e) {
        if (e.name !== 'AbortError') alert(`Could not load workspace JSON: ${e.message}`);
      }
      return;
    }
    loadedWorkspaceHandle = null;
    window.initialWorkspaceSaveAvailable = false;
    document.getElementById('import-ws-file-input').click();
  });
  document.getElementById('import-ws-file-input').addEventListener('change', e => {
    const f = e.target.files[0]; if (!f) return;
    // window.applyWorkspace: style_addon.js wraps it to restore G_STYLE.
    readJson(f, async ws => {
      if (ws.script_paths?.length) await mergeScriptPaths(ws.script_paths);
      window.applyWorkspace(ws, 'imported');
      loadedWorkspaceHandle = null;
      window.initialWorkspaceSaveAvailable = false;
    });
    e.target.value = '';
  });
}

Object.assign(window, {
  getNodeConfig, applyNodeConfig, getTabConfig, applyTabConfig, applyWorkspace,
  download, readJson, wireConfigControls,
});
