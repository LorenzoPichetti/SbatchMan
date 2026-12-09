// builder.js — the per-node (tab or grid panel) query/plot-type/axis
// builder: the plot-type chip picker, the SQL + transform script boxes, the
// axis/column controls, the inline data preview, and runShow (the single
// "Run & show" entry point that replaced the old separate load-columns /
// test-transform buttons).
import { G, getState, tabEl, currentDb, toArray, escHtml } from './state.js';
import { api, addLogEntries, clientLog } from './log.js';

// --- Data preview table (shared renderer) ----------------------------
export function renderDataTable(container, dfData, emptyMsg) {
  if (!dfData || !dfData.columns || !dfData.columns.length) {
    container.innerHTML = `<span style="color:var(--text3);font-size:10px;padding:8px;display:block">${emptyMsg || 'No data yet'}</span>`;
    return;
  }
  let html = '<table class="data-table"><thead><tr>';
  dfData.columns.forEach((c, i) => html += `<th>${escHtml(c)}${i === 0 ? ' <button type="button" class="btn sm csv-copy" title="Copy the full query result as CSV">CSV</button>' : ''}</th>`);
  html += '</tr></thead><tbody>';
  for (const row of dfData.rows) {
    html += '<tr>' + row.map(v => `<td>${v === null || v === undefined ? '' : escHtml(v)}</td>`).join('') + '</tr>';
  }
  html += '</tbody></table>';
  if (dfData.truncated) html += `<div style="font-size:9px;color:var(--text3);padding:4px 8px">Preview truncated — showing first ${dfData.rows.length} row(s)</div>`;
  container.innerHTML = html;
  container.querySelector('.csv-copy')?.addEventListener('click', async event => {
    const button = event.currentTarget;
    const payload = container._csvExportPayload;
    if (!payload) { clientLog('CSV export is unavailable for this table.', 'warn'); return; }
    button.disabled = true;
    try {
      const res = await api('POST', '/api/preview', {...payload, full: true});
      if (!res.ok) throw new Error(res.error || 'Could not retrieve full table data');
      const cell = value => {
        const text = value === null || value === undefined ? '' : String(value);
        return /[",\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
      };
      const csv = [res.preview.columns, ...res.preview.rows].map(row => row.map(cell).join(',')).join('\r\n');
      if (navigator.clipboard?.writeText) await navigator.clipboard.writeText(csv);
      else {
        const field = document.createElement('textarea');
        field.value = csv;
        field.style.cssText = 'position:fixed;left:-9999px;top:0';
        document.body.appendChild(field);
        field.select();
        const copied = document.execCommand('copy');
        field.remove();
        if (!copied) throw new Error('Clipboard access was denied by the browser.');
      }
      button.textContent = 'Copied';
      clientLog(`Copied ${res.preview.rows.length} row(s) as CSV.`);
      setTimeout(() => { if (button.isConnected) button.textContent = 'CSV'; }, 1300);
    } catch (error) {
      clientLog(`CSV export failed: ${error.message}`, 'error');
    } finally { button.disabled = false; }
  });
}

export function renderMultiPreview(container, labeledTables) {
  container.replaceChildren();
  labeledTables.forEach(({ label, df, exportPayload }, index) => {
    const lbl = document.createElement('button');
    lbl.type = 'button';
    lbl.className = 'preview-section-label';
    lbl.textContent = label;
    const box = document.createElement('div');
    box._csvExportPayload = exportPayload;
    box.hidden = index !== 0;
    let rendered = false;
    const render = () => {
      if (rendered) return;
      renderDataTable(box, df);
      rendered = true;
    };
    lbl.setAttribute('aria-expanded', String(index === 0));
    lbl.addEventListener('click', () => {
      const open = box.hidden;
      box.hidden = !open;
      lbl.setAttribute('aria-expanded', String(open));
      if (open) render();
    });
    container.append(lbl, box);
    if (index === 0) render();
  });
}

export function deferDataPreview(container, render) {
  if (!container) return;
  container._pendingPreviewRender = render;
  container.replaceChildren();
  if (container.classList.contains('open')) renderPendingDataPreview(container);
}

export function renderPendingDataPreview(container) {
  if (!container?._pendingPreviewRender) return;
  const render = container._pendingPreviewRender;
  container._pendingPreviewRender = null;
  render();
}

// --- Plot type chips / extra options ----------------------------------
const BUILTIN_PLOT_HELP = {
  line: 'Plots Y against X and connects points in X order. Select several Y columns for several series; Colour by splits rows into separate series. Marker by and Linestyle by add visual distinctions. Error columns can show whiskers or a shaded band.',
  bar: 'Compares Y values across categorical X ticks. Several Y columns and Colour by create separate series. Choose grouped, stacked, or relative stack above. Grouped stacked (Matplotlib) makes a side-by-side bar for each Colour by category and stacks the selected Y columns within each bar. Plotly supports grouped/stacked/relative modes; its grouped stacked option falls back to grouped.',
  scatter: 'Plots each row as a point at X,Y. Select several Y columns or use Colour by to create separate series. Marker by assigns marker shapes to categories.',
  histogram: 'Shows the distribution of one numeric X column as counts per bin. The bin count defaults to 30 and can be changed in the options.',
  box: 'Summarizes the distribution of each Y column with median, quartiles, whiskers, and outliers. Set X to compare distributions across categories; without X, each Y column is a distribution.',
  violin: 'Shows each Y distribution as a density shape, with a box and mean line inside. Set X to compare categories; without X, each Y column is a distribution.',
  heatmap: 'Shows a matrix: X and Y define cell coordinates, and the plot-specific Z column supplies each cell’s color/value. Select one row per X/Y pair for an unambiguous cell.',
  pie: 'Shows each row’s Y value as a slice labeled by X. Set the hole option above 0 for a donut chart.'
};

function renderPlotHelp(id) {
  const help = document.getElementById(`plot-help-${id}`);
  const st = getState(id);
  if (!help || !st) return;
  const pt = G.plotTypes[st.plotType];
  help.textContent = BUILTIN_PLOT_HELP[st.plotType] || pt?.description || '';
}

function updateMappingControls(id) {
  const st = getState(id);
  if (!st) return;
  const type = st.plotType;
  const builtins = ['line', 'bar', 'scatter', 'histogram', 'box', 'violin', 'heatmap', 'pie'];
  const plugin = !builtins.includes(type);
  const show = (name, visible) => {
    const element = document.getElementById(`mapping-${name}-${id}`);
    if (element) element.hidden = !visible;
  };
  const usesY = !['histogram'].includes(type);
  const singleY = ['heatmap', 'pie'].includes(type);
  show('y', usesY);
  show('group', plugin || ['line', 'scatter', 'bar'].includes(type));
  show('marker', plugin || ['line', 'scatter'].includes(type));
  show('dash', plugin || type === 'line');
  const yLabel = document.getElementById(`mapping-y-label-${id}`);
  if (yLabel) yLabel.textContent = type === 'heatmap' ? 'Y coordinate (one column)' : type === 'pie' ? 'Values (one column)' : 'Y column(s)';
  const xLabel = document.getElementById(`mapping-x-label-${id}`);
  if (xLabel) xLabel.textContent = type === 'histogram' ? 'Values (X column)' : type === 'pie' ? 'Slice labels (X column)' : 'X column';
  const mappingHint = document.getElementById(`mapping-hint-${id}`);
  if (mappingHint) {
    mappingHint.textContent = type === 'heatmap' ? 'Heatmap uses X, one Y coordinate, and the Z column below Plot type.'
      : type === 'pie' ? 'Pie uses X for slice labels and one Y column for values.'
      : type === 'histogram' ? 'Histogram uses the selected X column; Y and grouping are not used.'
      : type === 'box' || type === 'violin' ? 'Each selected Y column is a distribution; X optionally splits each distribution by category.'
      : plugin ? (G.plotTypes[type]?.description || 'Mappings are passed to this plot plugin.')
      : 'Colour by creates a separate series for each category combination.';
  }
  if (singleY && st.yCols.length > 1) {
    st.yCols = [st.yCols[0]];
    const columns = st.columns || [];
    const host = document.getElementById(`y-pills-${id}`);
    host?.querySelectorAll('.col-pill').forEach(pill => pill.classList.toggle('selected', st.yCols.includes(pill.dataset.col)));
  }
}

export function renderPlotChips(id) {
  const wrap = document.getElementById(`chips-${id}`);
  if (!wrap) return;
  wrap.innerHTML = '';
  const st = getState(id);
  if (!st) return;
  for (const [key, pt] of Object.entries(G.plotTypes)) {
    const ch = document.createElement('div');
    ch.className = 'plot-chip' + (pt.is_plugin ? ' plugin' : '') + (key === st.plotType ? ' active' : '');
    ch.textContent = pt.label;
    ch.title = pt.description;
    ch.dataset.type = key;
    ch.addEventListener('click', () => {
      st.plotType = key;
      wrap.querySelectorAll('.plot-chip').forEach(c => c.classList.toggle('active', c.dataset.type === key));
      renderPlotHelp(id);
      updateMappingControls(id);
      renderExtraOpts(id);
      window.updateAxisControls?.(id, st.columns || []);
      renderPlotSpecificFields(id);
    });
    wrap.appendChild(ch);
  }
  renderPlotHelp(id);
}

export function renderExtraOpts(id) {
  const st = getState(id);
  const area = document.getElementById(`extra-opts-${id}`);
  if (!st || !area) return;
  area.innerHTML = '';
  const pt = G.plotTypes[st.plotType];
  if (!pt) return;
  for (const [key, val] of Object.entries(pt.defaults || {})) {
    const wrap = document.createElement('div');
    const lbl = document.createElement('label'); lbl.textContent = key;
    if (key === 'barmode') {
      const inp = document.createElement('select');
      inp.id = `extra-${id}-${key}`;
      for (const [value, label] of [['group', 'grouped'], ['stack', 'stacked'], ['relative', 'relative stack'], ['grouped_stack', 'grouped stacked (Matplotlib)']]) {
        const option = document.createElement('option'); option.value = value; option.textContent = label;
        inp.appendChild(option);
      }
      inp.value = st.extra?.[key] ?? val;
      inp.title = 'Grouped stacked bars are supported by the Matplotlib backend.';
      inp.addEventListener('change', () => {
        const current = getState(id);
        if (!current.extra) current.extra = {};
        current.extra[key] = inp.value;
      });
      wrap.append(lbl, inp);
      area.appendChild(wrap);
      continue;
    }
    if (key === 'mode') {
      lbl.title = 'For line charts: choose lines, markers, or both. Supported by Plotly and Matplotlib.';
    }
    const inp = document.createElement('input');
    inp.id = `extra-${id}-${key}`;
    inp.value = st.extra?.[key] ?? val;
    inp.type = typeof val === 'number' ? 'number' : 'text';
    wrap.appendChild(lbl); wrap.appendChild(inp);
    if (key === 'mode') {
      const hint = document.createElement('small');
      hint.textContent = 'Line, markers, or both (Plotly and Matplotlib)';
      hint.style.cssText = 'display:block;color:var(--text3);font-size:9px';
      wrap.appendChild(hint);
    }
    area.appendChild(wrap);
  }
}

export function renderPlotSpecificFields(id) {
  const panel = document.getElementById(`plot-specific-fields-${id}`);
  const controls = document.getElementById(`plot-field-controls-${id}`);
  const st = getState(id);
  if (!panel || !controls || !st) return;
  const fields = G.plotFields[st.plotType] || [];
  panel.hidden = fields.length === 0;
  controls.replaceChildren();

  for (const field of fields) {
    const wrap = document.createElement('div');
    wrap.className = 'plot-specific-field';
    const label = document.createElement('label');
    label.htmlFor = `plot-field-${id}-${field.name}`;
    label.textContent = `${field.label}${field.required ? ' *' : ''}`;
    if (field.help) label.title = field.help;
    wrap.appendChild(label);

    let input;
    if (field.type === 'column' || field.type === 'select') {
      input = document.createElement('select');
      const empty = document.createElement('option');
      empty.value = '';
      empty.textContent = field.required ? '— select a column —' : '— none —';
      input.appendChild(empty);
      const options = field.type === 'column'
        ? (st.columns || []).map(value => ({value, label: value}))
        : field.options;
      options.forEach(option => {
        const el = document.createElement('option');
        el.value = option.value;
        el.textContent = option.label;
        input.appendChild(el);
      });
    } else if (field.type === 'textarea') {
      input = document.createElement('textarea');
    } else {
      input = document.createElement('input');
      input.type = field.type === 'number' ? 'number' : field.type === 'checkbox' ? 'checkbox' : 'text';
      if (field.min !== null) input.min = field.min;
      if (field.max !== null) input.max = field.max;
      if (field.step !== null) input.step = field.step;
    }
    input.id = `plot-field-${id}-${field.name}`;
    input.required = !!field.required;
    if (field.placeholder && input.type !== 'checkbox') input.placeholder = field.placeholder;
    const legacyValue = field.name === 'z' ? st.z : undefined;
    const value = st.extra?.[field.name] ?? legacyValue ?? field.default ?? '';
    if (input.type === 'checkbox') input.checked = value === true || value === 'true';
    else input.value = value;
    input.addEventListener('change', () => {
      const current = getState(id);
      if (!current.extra) current.extra = {};
      current.extra[field.name] = input.type === 'checkbox' ? input.checked
        : input.type === 'number' ? (input.value === '' ? '' : Number(input.value)) : input.value;
      if (field.name === 'z') current.z = input.value;
    });
    wrap.appendChild(input);
    controls.appendChild(wrap);
  }
}

// --- Axis / column controls --------------------------------------------
export function updateAxisControls(id, columns) {
  const st = getState(id);
  if (!st) return;
  st.columns = columns;
  if (!Array.isArray(st.xCols)) st.xCols = st.x ? [st.x] : [];
  st.xCols = st.xCols.filter(c => columns.includes(c));
  if (!st.xCols.length && st.x && columns.includes(st.x)) st.xCols = [st.x];
  st.yCols = toArray(st.yCols).filter(c => columns.includes(c));
  st.groupCols = toArray(st.groupCols).filter(c => columns.includes(c));
  st.markerBy = toArray(st.markerBy).filter(c => columns.includes(c));
  st.dashBy = toArray(st.dashBy).filter(c => columns.includes(c));
  renderPlotSpecificFields(id);
  updateMappingControls(id);

  const xSel = tabEl(id, 'x-col');
  const markerPills = document.getElementById(`marker-pills-${id}`);
  const dashPills = document.getElementById(`dash-pills-${id}`);
  const yPills = document.getElementById(`y-pills-${id}`);
  const xOrderPills = document.getElementById(`x-order-pills-${id}`);
  const grpPills = document.getElementById(`group-pills-${id}`);
  if (!xSel || !yPills) return;

  const prevX = xSel.value;
  const mkOpt = (v, sel) => { const o = document.createElement('option'); o.value = v; o.textContent = v; if (v === sel) o.selected = true; return o; };

  xSel.innerHTML = '<option value="">— x column —</option>';
  yPills.innerHTML = '';
  if (xOrderPills) xOrderPills.innerHTML = '';
  if (grpPills) grpPills.innerHTML = '';
  if (markerPills) markerPills.innerHTML = '';
  if (dashPills) dashPills.innerHTML = '';
  const discreteY = tabEl(id, 'y-scale')?.value === 'category';

  for (const col of columns) {
    xSel.appendChild(mkOpt(col, prevX || st.x));

    if (xOrderPills) {
      const xPill = document.createElement('button'); xPill.type = 'button'; xPill.className = 'col-pill';
      const xOrder = st.xCols.indexOf(col);
      if (xOrder >= 0) {
        const badge = document.createElement('span'); badge.className = 'facet-order-badge'; badge.textContent = xOrder + 1; xPill.appendChild(badge);
        const sort = document.createElement('span'); sort.className = 'facet-sort-badge';
        sort.textContent = st.xSortDirections[col] === 'desc' ? '↓' : '↑';
        sort.title = `Sort ${col} ${st.xSortDirections[col] === 'desc' ? 'descending' : 'ascending'}; click to reverse`;
        sort.addEventListener('click', event => { event.stopPropagation(); st.xSortDirections[col] = st.xSortDirections[col] === 'desc' ? 'asc' : 'desc'; window.updateAxisControls(id, columns); });
        xPill.appendChild(sort);
      }
      xPill.appendChild(document.createTextNode(col));
      xPill.classList.toggle('selected', xOrder >= 0);
      xPill.addEventListener('click', () => {
        st.xCols = xOrder >= 0 ? st.xCols.filter(c => c !== col) : [...st.xCols, col];
        st.x = st.xCols[0] || '';
        xSel.value = st.x;
        window.updateAxisControls(id, columns);
      });
      xOrderPills.appendChild(xPill);
    }

    const yPill = document.createElement('button'); yPill.type = 'button';
    yPill.className = 'col-pill' + (st.yCols.includes(col) ? ' selected' : '');
    const yOrder = st.yCols.indexOf(col);
    if (yOrder >= 0 && discreteY) {
      const orderBadge = document.createElement('span'); orderBadge.className = 'facet-order-badge';
      orderBadge.textContent = yOrder + 1; yPill.appendChild(orderBadge);
      const sort = document.createElement('span'); sort.className = 'facet-sort-badge';
      sort.textContent = st.ySortDirections[col] === 'desc' ? '↓' : '↑';
      sort.title = `Sort ${col} ${st.ySortDirections[col] === 'desc' ? 'descending' : 'ascending'}; click to reverse`;
      sort.addEventListener('click', event => { event.stopPropagation(); st.ySortDirections[col] = st.ySortDirections[col] === 'desc' ? 'asc' : 'desc'; window.updateAxisControls(id, columns); });
      yPill.appendChild(sort);
    }
    yPill.appendChild(document.createTextNode(col)); yPill.dataset.col = col;
    yPill.addEventListener('click', () => {
      const singleY = ['heatmap', 'pie'].includes(st.plotType);
      st.yCols = st.yCols.includes(col) ? st.yCols.filter(c => c !== col)
        : singleY ? [col] : [...st.yCols, col];
      window.updateAxisControls(id, columns);
    });
    yPills.appendChild(yPill);

    if (grpPills) {
      const gPill = document.createElement('div');
      gPill.className = 'col-pill' + (st.groupCols.includes(col) ? ' selected' : '');
      gPill.textContent = col; gPill.dataset.col = col;
      gPill.addEventListener('click', () => {
        if (st.groupCols.includes(col)) { st.groupCols = st.groupCols.filter(c => c !== col); gPill.classList.remove('selected'); }
        else { st.groupCols.push(col); gPill.classList.add('selected'); }
      });
      grpPills.appendChild(gPill);
    }
    for (const [host, field] of [[markerPills, 'markerBy'], [dashPills, 'dashBy']]) {
      if (!host) continue;
      const selected = st[field].includes(col);
      const pill = document.createElement('div');
      pill.className = 'col-pill' + (selected ? ' selected' : '');
      pill.textContent = col; pill.dataset.col = col;
      pill.addEventListener('click', () => {
        if (st[field].includes(col)) st[field] = st[field].filter(value => value !== col);
        else st[field] = [...st[field], col];
        pill.classList.toggle('selected', st[field].includes(col));
      });
      host.appendChild(pill);
    }
  }
  const discreteX = tabEl(id, 'x-scale')?.value === 'category' || ['bar', 'box', 'violin', 'heatmap'].includes(st.plotType);
  const orderWrap = document.getElementById(`x-order-wrap-${id}`);
  const singleWrap = document.getElementById(`x-single-wrap-${id}`);
  if (orderWrap) orderWrap.style.display = discreteX ? '' : 'none';
  if (singleWrap) singleWrap.style.display = discreteX ? 'none' : '';
  xSel.onchange = () => {
    st.x = xSel.value;
    st.xCols = xSel.value ? [xSel.value] : [];
  };
  const tickFormat = tabEl(id, 'x-tickfmt');
  if (tickFormat) {
    tickFormat.placeholder = discreteX ? '{0} - {1}' : '.2f';
    tickFormat.title = discreteX ? 'Python string format for category labels; default joins values with " - "' : 'Plotly tick format, e.g. .2f or %Y-%m';
  }
  const yTickFormat = tabEl(id, 'y-tickfmt');
  if (yTickFormat) {
    yTickFormat.placeholder = discreteY ? '{0}' : '.2f';
    yTickFormat.title = discreteY ? 'Python string format for category labels, e.g. {0}' : 'Plotly tick format, e.g. .2f or %Y-%m';
  }
}

// --- Builder markup (shared by tabs in "single" mode and by grid panels) --
export function builderColumnsHTML(id) {
  const dbOpts = Object.keys(G.databases).map(n => `<option value="${n}">${n}</option>`).join('');
  return `
    <div class="b-col" style="grid-column:1 / -1;min-width:240px;flex:1.2">
      <div class="b-col-title">Data source</div>
      <div id="db-select-wrap-${id}" style="margin-bottom:5px">
        <select id="db-select-${id}">${dbOpts}</select>
      </div>
      <textarea id="sql-input-${id}" class="code-editor sql-editor" spellcheck="false" aria-label="SQL query" placeholder="SELECT * FROM results"></textarea>

      <div style="margin-top:8px">
        <div class="script-toggle" id="transform-toggle-${id}" data-tip="Modify the query result with pandas before it's plotted">
          <svg width="10" height="10" viewBox="0 0 16 16" fill="currentColor"><path d="M2 2h5v5H2V2zm7 0h5v5H9V2zM2 9h5v5H2V9zm7 0h5v5H9V9z"/></svg>
          Data transform (pandas)
          <svg id="transform-arrow-${id}" width="9" height="9" viewBox="0 0 16 16" fill="currentColor" style="margin-left:auto;transition:transform .2s"><path d="M4 6l4 4 4-4"/></svg>
        </div>
        <div class="script-box" id="transform-box-${id}">
          <div class="script-hint">Runs after the SQL query. <b>df</b> is a pandas DataFrame containing exactly the query's selected columns, including <code>AS</code> aliases. Modify <code>df</code> in place or reassign it (for example, <code>df = df.assign(...)</code>); the final DataFrame is plotted. Source tables remain available in <code>data</code> for lookups, but source columns omitted from SQL are removed before plotting; select any original fields you want to plot. New transform columns that are not existing source-table fields are kept. <b>agg</b> exposes summarize()/speedup()/efficiency() for collapsing repeated runs into mean+error rows (example: "df = agg.summarize(df, 'job_id', 'gflops')"). Call <b>log(msg)</b> to print to the Logs panel while you iterate.</div>
          <textarea id="transform-${id}" class="code-editor python-editor" spellcheck="false" aria-label="Python pandas transform" placeholder="df['new_column'] = df['existing_column'].astype(str).str.lower()&#10;df = df[df['ncpus'] > 1]"></textarea>
        </div>
      </div>

      <div style="display:flex;gap:6px;margin-top:8px;align-items:center">
        <button class="btn sm" id="run-show-${id}" data-tip="Run the SQL query + transform and show the resulting table below">Run &amp; show</button>
        <span id="preview-status-${id}" style="font-size:9px;color:var(--text3)"></span>
      </div>
      <div class="data-preview" id="inline-preview-${id}" style="margin-top:5px;border:1px solid var(--border);border-radius:var(--radius)"></div>
    </div>

    <div class="b-col" style="grid-column:1 / -1;min-width:200px;max-width:240px">
      <div class="b-col-title" data-tip="Choose how data is rendered">Plot type</div>
      <div class="plot-type-grid" id="chips-${id}"></div>
      <div class="plot-help" id="plot-help-${id}" aria-live="polite"></div>
      <div style="margin-top:6px">
        <div class="script-toggle" id="script-toggle-${id}" data-tip="Define a custom plot() function in Python — overrides the plot type above">
          <svg width="10" height="10" viewBox="0 0 16 16" fill="currentColor"><path d="M9.5 2l4 6-4 6h-3l4-6-4-6h3zm-6 0l4 6-4 6H0l4-6L0 2h3.5z"/></svg>
          Custom plot script
          <svg id="script-arrow-${id}" width="9" height="9" viewBox="0 0 16 16" fill="currentColor" style="margin-left:auto;transition:transform .2s"><path d="M4 6l4 4 4-4"/></svg>
        </div>
        <div class="script-box" id="script-box-${id}">
          <div class="script-hint">Define <code>plot(df_data, config)</code> to return Plotly traces, or <code>plot_matplotlib(ax, df_data, config)</code> to draw directly with Matplotlib. You can define both; each backend uses its matching function. <code>df_data</code> has <code>columns</code> and <code>rows</code>.</div>
          <textarea id="script-${id}" class="code-editor python-editor" spellcheck="false" aria-label="Custom Python plot script" placeholder="def plot_matplotlib(ax, df_data, config):&#10;    x = df_data['columns'].index(config['x'])&#10;    y = df_data['columns'].index(config['y'][0])&#10;    ax.scatter([r[x] for r in df_data['rows']],&#10;               [r[y] for r in df_data['rows']])"></textarea>
        </div>
      </div>
      <div class="extra-opts" id="extra-opts-${id}"></div>
      <div class="plot-specific-fields" id="plot-specific-fields-${id}" hidden>
        <div class="b-col-title">Plot-specific fields</div>
        <div id="plot-field-controls-${id}"></div>
      </div>
    </div>

    <div class="b-col" style="min-width:180px">
      <div class="b-col-title">Data mappings</div>
      <div id="mapping-hint-${id}" style="font-size:9px;line-height:1.4;color:var(--text3)"></div>
      <div id="x-single-wrap-${id}">
        <label id="mapping-x-label-${id}" data-tip="Horizontal position, category, sampled value, or pie-slice label depending on plot type">X column</label>
        <select id="x-col-${id}"><option value="">— x column —</option></select>
      </div>
      <div id="x-order-wrap-${id}" style="display:none">
        <div style="font-size:9px;color:var(--text3);margin:3px 0">Discrete X tick columns, in sort priority order</div>
        <div class="multi-col-list" id="x-order-pills-${id}"></div>
      </div>
      <div id="mapping-y-${id}">
        <label id="mapping-y-label-${id}" style="margin-top:5px" data-tip="Value columns; some plot types use only one">Y column(s)</label>
        <div class="multi-col-list" id="y-pills-${id}"></div>
      </div>
      <div id="mapping-group-${id}">
        <label style="margin-top:5px" data-tip="Split rows by category combinations into separate series; for bars these become separate bars at each X tick">Colour by</label>
        <div class="multi-col-list" id="group-pills-${id}"></div>
      </div>
      <div id="mapping-marker-${id}">
        <label style="margin-top:5px" data-tip="Assign marker shapes to category values">Marker by</label>
        <div class="multi-col-list" id="marker-pills-${id}"></div>
      </div>
      <div id="mapping-dash-${id}">
        <label style="margin-top:5px" data-tip="Assign line styles to category values">Linestyle by</label>
        <div class="multi-col-list" id="dash-pills-${id}"></div>
      </div>
    </div>

    <div class="b-col" style="min-width:180px">
      <div class="b-col-title">Appearance &amp; legend</div>
      <label>Chart / subplot title</label>
      <input type="text" id="chart-title-${id}" placeholder="My benchmark">
      <label style="margin-top:5px">X axis label</label>
      <input type="text" id="x-label-${id}" placeholder="(auto from column)">
      <label><input type="checkbox" id="x-label-hidden-${id}" style="width:auto;margin:0"> Hide X axis label</label>
      <label style="margin-top:5px">Y axis label</label>
      <input type="text" id="y-label-${id}" placeholder="(auto from column)">
      <label><input type="checkbox" id="y-label-hidden-${id}" style="width:auto;margin:0"> Hide Y axis label</label>
      <label style="margin-top:5px" data-tip="linear, log (base 10), log2 (base 2), date, category">X scale</label>
      <select id="x-scale-${id}">
        <option value="linear">linear</option><option value="log">log10</option><option value="log2">log2</option>
        <option value="date">date</option><option value="category">category</option>
      </select>
      <label style="margin-top:5px" data-tip="linear, log (base 10), log2 (base 2), date, category">Y scale</label>
      <select id="y-scale-${id}">
        <option value="linear">linear</option><option value="log">log10</option><option value="log2">log2</option>
        <option value="date">date</option><option value="category">category</option>
      </select>
      <label style="margin-top:5px" data-tip="Plotly d3 tick format string, e.g. .2f or %Y-%m">X tick format</label>
      <input type="text" id="x-tickfmt-${id}" placeholder=".2f">
      <label style="margin-top:5px">Y tick format</label>
      <input type="text" id="y-tickfmt-${id}" placeholder=".2f">
      <label style="margin-top:7px" data-tip="Optional Python formatter. When set, it takes precedence over the X/Y tick format strings above.">Custom tick formatter (Python)</label>
      <textarea id="tick-formatter-${id}" class="tick-formatter-editor code-editor python-editor" spellcheck="false" aria-label="Python tick formatter" placeholder="def format_tick(value, axis, index=None):&#10;    return f'{value:g}'"></textarea>
      <div class="script-hint">Define <code>format_tick(value, axis)</code>; optionally accept a third <code>index</code> argument for the tick position. <code>axis</code> is <code>'x'</code> or <code>'y'</code>. Return the label as a string. It is used for both plotting backends.</div>
      <label style="margin-top:5px" data-tip="Where the legend sits. The 'inside' options give the compact, journal-figure look when there's an empty corner to put it in.">Legend position</label>
      <select id="legend-position-${id}">
        <option value="right">outside right</option>
        <option value="top">top (horizontal)</option>
        <option value="bottom">bottom (horizontal)</option>
        <option value="inside-top-right">inside — top right</option>
        <option value="inside-top-left">inside — top left</option>
        <option value="inside-bottom-right">inside — bottom right</option>
        <option value="inside-bottom-left">inside — bottom left</option>
      </select>
      <label style="margin-top:5px">Legend title</label>
      <input type="text" id="legend-title-${id}" placeholder="(none)">
      <label style="margin-top:5px" data-tip="Join multiple selected fields in color, linestyle, and marker legend labels">Legend field separator</label>
      <input type="text" id="legend-field-separator-${id}" value=" | " placeholder=" | ">
      <label style="margin-top:5px" data-tip="Placeholders: {column} and {value}">Legend field format</label>
      <input type="text" id="legend-field-format-${id}" value="{column}={value}" placeholder="{column}={value}">
      <label style="margin-top:5px" data-tip="Override the global legend layout for this panel. In a grid, explicit layout settings give this panel its own legend.">Panel legend orientation</label>
      <select id="legend-orientation-${id}">
        <option value="">inherit global</option><option value="auto">auto</option>
        <option value="vertical">vertical</option><option value="horizontal">horizontal</option>
      </select>
      <div style="display:flex;gap:5px;margin-top:5px">
        <div style="flex:1"><label data-tip="Horizontal legend rows; 0 means automatic">Rows</label><input type="number" min="0" step="1" id="legend-rows-${id}" placeholder="auto"></div>
        <div style="flex:1"><label data-tip="Horizontal legend columns; 0 means automatic">Columns</label><input type="number" min="0" step="1" id="legend-columns-${id}" placeholder="auto"></div>
      </div>
      <label style="margin-top:5px" data-tip="Optional marker size override for this panel, in pixels">Panel marker size</label>
      <input type="number" min="1" step="1" id="legend-marker-size-${id}" placeholder="global">
      <label style="margin-top:5px;display:flex;align-items:center;gap:6px">
        <input type="checkbox" id="show-legend-${id}" checked style="width:auto;margin:0"> Show legend
      </label>
      <label style="display:flex;align-items:center;gap:6px">
        <input type="checkbox" id="short-legend-${id}" style="width:auto;margin:0"> Short legend (by category)
      </label>
      <div style="display:flex;gap:8px;flex-wrap:wrap;margin:2px 0 0 18px;font-size:9px;color:var(--text2)">
        <label><input type="checkbox" id="short-legend-color-label-${id}" checked style="width:auto;margin:0"> Color label</label>
        <label><input type="checkbox" id="short-legend-linestyle-label-${id}" checked style="width:auto;margin:0"> Linestyle label</label>
        <label><input type="checkbox" id="short-legend-marker-label-${id}" checked style="width:auto;margin:0"> Marker label</label>
      </div>

      <div style="margin-top:8px">
        <div class="script-toggle" id="layout-toggle-${id}" data-tip="Customize layout and build data-driven legends with Python">
          <svg width="10" height="10" viewBox="0 0 16 16" fill="currentColor"><path d="M8 1l1.8 3.6L14 5.2l-3 2.9.7 4.1L8 10.3l-3.7 1.9.7-4.1-3-2.9 4.2-.6z"/></svg>
          Layout script
          <svg id="layout-arrow-${id}" width="9" height="9" viewBox="0 0 16 16" fill="currentColor" style="margin-left:auto;transition:transform .2s"><path d="M4 6l4 4 4-4"/></svg>
        </div>
        <div class="script-box" id="layout-box-${id}">
          <div class="script-hint">
            <b>Data-aware legend controls:</b> the script receives <code>df_data</code> (columns/rows), <code>df</code> (a pandas DataFrame), and <code>traces</code> (Plotly-style trace dictionaries). Use these to rename, rank, group, or hide legend entries.<br>
            <b>Plotly:</b> edit <code>layout['legend']</code> and trace fields such as <code>name</code>, <code>legendrank</code>, <code>legendgroup</code>, and <code>showlegend</code>.<br>
            <b>Matplotlib:</b> define <code>customize_matplotlib(fig, ax, config)</code> to edit an axes legend or call the built-in <code>add_zoom_inset(ax, zoom_region, inset_position)</code> helper. It is also available in custom plot scripts. For a custom shared grid legend, define <code>customize_matplotlib_legend(fig, axes, config, panel_data)</code> in Panel 1's script. See <a href="/docs#data-driven-legends" target="_blank" rel="noopener">data-driven legend examples</a> and the <a href="/docs#zoom-insets" target="_blank" rel="noopener">zoom inset example</a>. <code>log(msg)</code> writes to the Logs panel.
          </div>
          <textarea id="layout-script-${id}" class="code-editor python-editor" spellcheck="false" aria-label="Python layout script" placeholder="layout['xaxis']['tickangle'] = 45&#10;&#10;def customize_matplotlib(fig, ax, config):&#10;    ax.grid(True, alpha=0.25)&#10;    add_zoom_inset(ax, (1, 2, 3, 4), inset_position=(0.58, 0.58, 0.35, 0.35))"></textarea>
        </div>
      </div>
    </div>`;
}

// Render syntax colors in a separate, inert layer. The textarea remains the
// only editable/source value; this code never assigns to editor.value.
const PY_KEYWORDS = new Set(('and as assert async await break class continue def del elif else except finally for from global if import in is lambda nonlocal not or pass raise return try while with yield True False None').split(' '));
const PY_BUILTINS = new Set(('abs all any ascii bin bool bytearray bytes callable chr classmethod compile complex dict dir divmod enumerate eval filter float format frozenset getattr hasattr hash help hex id input int isinstance issubclass iter len list map max memoryview min next object oct open ord pow print property range repr reversed round set setattr slice sorted staticmethod str sum super tuple type vars zip').split(' '));
const SQL_KEYWORDS = new Set(('select from where group by order having limit offset as distinct all and or not null is like ilike in between exists case when then else end join inner left right full outer cross on using union intersect except insert into values update set delete create table drop alter add column index view with recursive asc desc nulls first last count sum avg min max cast coalesce').split(' '));
const PY_TOKEN = /#[^\n]*|(?:"""[\s\S]*?"""|'''[\s\S]*?'''|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')|\b\d+(?:\.\d+)?(?:[eE][+-]?\d+)?\b|\b[A-Za-z_]\w*\b/g;
const SQL_TOKEN = /--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|\b\d+(?:\.\d+)?\b|\b[A-Za-z_]\w*\b/gi;
function escapeCodeHTML(text) {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}
function highlightCode(text, language) {
  const regex = language === 'sql' ? SQL_TOKEN : PY_TOKEN;
  const chunks = [];
  let cursor = 0;
  for (const match of text.matchAll(regex)) {
    const token = match[0];
    const start = match.index;
    chunks.push(escapeCodeHTML(text.slice(cursor, start)));
    let kind = '';
    if (language === 'sql') {
      if (token.startsWith('--') || token.startsWith('/*')) kind = 'comment';
      else if (token.startsWith("'") || token.startsWith('"')) kind = 'string';
      else if (/^\d/.test(token)) kind = 'number';
      else if (SQL_KEYWORDS.has(token.toLowerCase())) kind = 'keyword';
      else kind = 'identifier';
    } else {
      if (token.startsWith('#')) kind = 'comment';
      else if (token.startsWith("'") || token.startsWith('"')) kind = 'string';
      else if (/^\d/.test(token)) kind = 'number';
      else if (PY_KEYWORDS.has(token)) kind = 'keyword';
      else if (PY_BUILTINS.has(token)) kind = 'builtin';
      else if (/\b[A-Za-z_]\w*\b/.test(token) && /^\s*\(/.test(text.slice(start + token.length))) kind = 'function';
      else kind = 'identifier';
    }
    chunks.push(`<span class="tok-${kind}">${escapeCodeHTML(token)}</span>`);
    cursor = start + token.length;
  }
  chunks.push(escapeCodeHTML(text.slice(cursor)));
  // Preserve the final line box when the editor ends with a newline.
  return chunks.join('') + (text.endsWith('\n') ? ' ' : '');
}
export function enhanceCodeEditors(root = document) {
  const editors = root.matches?.('textarea.code-editor') ? [root] : root.querySelectorAll?.('textarea.code-editor') || [];
  for (const editor of editors) {
    let layer = editor._codeHighlightLayer;
    if (!layer) {
      const wrapper = document.createElement('div');
      wrapper.className = 'code-editor-wrap';
      if (editor.classList.contains('tick-formatter-editor')) wrapper.classList.add('tick-formatter-wrap');
      editor.parentNode.insertBefore(wrapper, editor);
      wrapper.appendChild(editor);
      layer = document.createElement('pre');
      layer.className = 'code-highlight';
      layer.setAttribute('aria-hidden', 'true');
      wrapper.insertBefore(layer, editor);
      editor._codeHighlightLayer = layer;
      editor.classList.add('highlight-ready');
      editor.addEventListener('input', () => {
        if (editor._highlightFrame) return;
        editor._highlightFrame = requestAnimationFrame(() => {
          editor._highlightFrame = 0;
          enhanceCodeEditors(editor);
        });
      });
      editor.addEventListener('scroll', () => {
        layer.scrollTop = editor.scrollTop;
        layer.scrollLeft = editor.scrollLeft;
      }, { passive: true });
    }
    layer.innerHTML = highlightCode(editor.value, editor.classList.contains('sql-editor') ? 'sql' : 'python');
    layer.scrollTop = editor.scrollTop;
    layer.scrollLeft = editor.scrollLeft;
  }
}

// --- Wire up a single builder's controls (shared by tabs and panels) -----
export function wireBuilderColumns(id) {
  const st = getState(id);
  if (!st) return;

  renderPlotChips(id);
  renderExtraOpts(id);
  renderPlotSpecificFields(id);

  const f = (sid, val) => { const el = document.getElementById(sid); if (el && val !== undefined) el.value = val; };
  f(`db-select-${id}`, st.database);
  f(`sql-input-${id}`, st.sql);
  f(`chart-title-${id}`, st.chartTitle);
  f(`x-label-${id}`, st.xLabel);
  f(`y-label-${id}`, st.yLabel);
  f(`x-scale-${id}`, st.xScale);
  f(`y-scale-${id}`, st.yScale);
  f(`x-tickfmt-${id}`, st.xTickFmt);
  f(`y-tickfmt-${id}`, st.yTickFmt);
  f(`tick-formatter-${id}`, st.tickFormatter);
  f(`legend-position-${id}`, st.legendPosition || 'right');
  f(`legend-title-${id}`, st.legendTitle);
  f(`legend-orientation-${id}`, st.legendOrientation || '');
  f(`legend-rows-${id}`, st.legendRows);
  f(`legend-columns-${id}`, st.legendColumns);
  f(`legend-marker-size-${id}`, st.legendMarkerSize);
  { const el = document.getElementById(`show-legend-${id}`); if (el) el.checked = st.showLegend !== false; }
  f(`script-${id}`, st.customScript);
  f(`transform-${id}`, st.transformScript);
  f(`layout-script-${id}`, st.layoutScript);
  enhanceCodeEditors(document.getElementById(`builder-inner-${id}`) || document);

  const dbWrap = document.getElementById(`db-select-wrap-${id}`);
  if (dbWrap) dbWrap.style.display = G.singleDb ? 'none' : 'block';
  if (G.singleDb && G.defaultDb) {
    const sel = tabEl(id, 'db-select');
    if (sel) sel.value = G.defaultDb;
    st.database = G.defaultDb;
  }

  // window.updateAxisControls (see the fuller comment in runShow below): this
  // re-syncs a node's axis-dependent selects from state it already has (e.g.
  // a cloned tab, or a grid panel just created with a database already set),
  // not from a fresh query — same reasoning applies.
  if (st.columns && st.columns.length) window.updateAxisControls(id, st.columns);

  const bindToggle = (toggleId, boxId, arrowId) => {
    const t = document.getElementById(toggleId);
    if (!t) return;
    t.addEventListener('click', () => {
      const box = document.getElementById(boxId);
      const arrow = document.getElementById(arrowId);
      const open = box.classList.toggle('open');
      if (arrow) arrow.style.transform = open ? 'rotate(180deg)' : '';
    });
  };
  bindToggle(`script-toggle-${id}`, `script-box-${id}`, `script-arrow-${id}`);
  bindToggle(`transform-toggle-${id}`, `transform-box-${id}`, `transform-arrow-${id}`);
  bindToggle(`layout-toggle-${id}`, `layout-box-${id}`, `layout-arrow-${id}`);

  for (const axis of ['x', 'y']) {
    const scale = tabEl(id, `${axis}-scale`);
    if (scale) scale.addEventListener('change', () => {
      st[`${axis}Scale`] = scale.value;
      if (axis === 'x') window.updateAxisControls?.(id, st.columns || []);
    });
  }

  // window.runShow, not the local import: axis_addon.js wraps it to restore
  // the error-y/-low/-high selects once a post-import query actually
  // resolves (see axis_addon.js's runShow wrap and its comment). Calling the
  // bare import here would make that restore unreachable from real clicks.
  const runShowBtn = document.getElementById(`run-show-${id}`);
  if (runShowBtn) runShowBtn.addEventListener('click', () => window.runShow(id));
  const sqlBox = document.getElementById(`sql-input-${id}`);
  if (sqlBox) sqlBox.addEventListener('blur', () => { if (sqlBox.value.trim()) window.runShow(id); });
}

// --- Run & show (SQL + transform preview) --------------------------------
export async function runShow(id) {
  const db = currentDb(id);
  const sql = tabEl(id, 'sql-input')?.value.trim();
  const transformScript = tabEl(id, 'transform')?.value || '';
  const statusEl = document.getElementById(`preview-status-${id}`);
  const previewEl = document.getElementById(`inline-preview-${id}`);
  if (!db || !sql) { if (statusEl) statusEl.textContent = 'Set a database and SQL query first'; return; }
  if (statusEl) statusEl.textContent = 'Running…';
  if (previewEl) previewEl.classList.add('open');
  try {
    const res = await api('POST', '/api/preview', { database: db, sql, transform_script: transformScript });
    addLogEntries(res.log_entries);
    if (!res.ok) {
      if (statusEl) statusEl.textContent = res.error || 'Failed';
      if (previewEl) renderDataTable(previewEl, null, 'Query/transform failed — see Logs');
      return;
    }
    // window.updateAxisControls, not the local import: axis_addon.js wraps
    // it to refresh the y2/error-column selects whenever fresh columns come
    // back from a query — this is the one call site that actually drives
    // that refresh on an ordinary run (not just a post-import run).
    window.updateAxisControls(id, res.columns);
    window.updateFacetGroupColumns?.(id, res.columns);
    if (statusEl) statusEl.textContent = `OK — ${res.preview.rows.length} row(s), ${res.columns.length} column(s)`;
    if (previewEl) { previewEl._csvExportPayload = {database: db, sql, transform_script: transformScript}; renderDataTable(previewEl, res.preview); }
    clientLog(`Run & show: ${res.preview.rows.length} row(s)`);
  } catch (e) {
    if (statusEl) statusEl.textContent = e.message;
    clientLog(e.message, 'error');
  }
}

// Keep Tab inside code editors and insert real indentation. This listener is
// delegated because grid panels create their textareas dynamically.
document.addEventListener('keydown', event => {
  const editor = event.target.closest?.('textarea.code-editor');
  if (!editor || event.key !== 'Tab') return;
  event.preventDefault();
  const start = editor.selectionStart;
  const end = editor.selectionEnd;
  const value = editor.value;
  const lineStart = value.lastIndexOf('\n', Math.max(0, start - 1)) + 1;
  const lineEndAt = value.indexOf('\n', end);
  const lineEnd = lineEndAt < 0 ? value.length : lineEndAt;

  if (event.shiftKey && start === end) {
    const currentLine = value.slice(lineStart, lineEnd);
    const spaces = currentLine.match(/^ {1,4}/)?.[0].length || 0;
    if (spaces) editor.setRangeText('', lineStart, lineStart + spaces, 'end');
    if (spaces && start > lineStart + spaces) editor.setSelectionRange(start - spaces, start - spaces);
    enhanceCodeEditors(editor);
    return;
  }

  if (!event.shiftKey && start === end) {
    editor.setRangeText('    ', start, end, 'end');
    enhanceCodeEditors(editor);
    return;
  }

  const selectedLines = value.slice(lineStart, lineEnd).split('\n');
  if (!event.shiftKey) {
    const indented = selectedLines.map(line => `    ${line}`).join('\n');
    editor.setRangeText(indented, lineStart, lineEnd, 'select');
    editor.setSelectionRange(start + 4, end + selectedLines.length * 4);
    enhanceCodeEditors(editor);
    return;
  }

  let removedBeforeStart = 0;
  let removedBeforeEnd = 0;
  let cursor = lineStart;
  const unindented = selectedLines.map(line => {
    const spaces = line.match(/^ {1,4}/)?.[0].length || 0;
    if (cursor < start) removedBeforeStart += spaces;
    if (cursor < end) removedBeforeEnd += spaces;
    cursor += line.length + 1;
    return line.slice(spaces);
  }).join('\n');
  editor.setRangeText(unindented, lineStart, lineEnd, 'select');
  editor.setSelectionRange(Math.max(lineStart, start - removedBeforeStart), Math.max(lineStart, end - removedBeforeEnd));
  enhanceCodeEditors(editor);
});

Object.assign(window, {
  renderDataTable, renderMultiPreview, deferDataPreview, renderPendingDataPreview,
  renderPlotChips, renderExtraOpts, renderPlotSpecificFields,
  updateAxisControls, builderColumnsHTML, wireBuilderColumns, runShow, enhanceCodeEditors,
});
