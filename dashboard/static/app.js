/* LogInsight AI dashboard — vanilla JS, no external dependencies. */

const $ = (id) => document.getElementById(id);
const fmt = (n) => (n == null ? "–" : Number(n).toLocaleString("fr-FR"));
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const arr = (v) => (Array.isArray(v) ? v : []);
const obj = (v) => (v && typeof v === "object" && !Array.isArray(v) ? v : {});

/* Percentage formatting: never collapse a non-zero count to "0.00 %",
   and never let rounding display "100 %" for a value strictly below 100. */
function pctStr(part, total) {
  if (!total) return "–";
  const p = (part / total) * 100;
  if (part > 0 && p < 0.01) return "< 0,01 %";
  if (part < total && p > 99.9) {
    return p.toLocaleString("fr-FR", { maximumFractionDigits: 4 }) + " %";
  }
  return p.toLocaleString("fr-FR", { maximumFractionDigits: 2 }) + " %";
}
function rateStr(rate) {
  if (rate == null) return "–";
  // keep up to 3 decimals so 99.998 % is not displayed as 100 %
  return Number(rate).toLocaleString("fr-FR", { maximumFractionDigits: 3 }) + " %";
}

/* Event time stored as « 2005-06-03-15.42.50.363779 » → « 2005-06-03 15:42:50 ». */
function fmtEventTime(t) {
  const m = String(t ?? "").match(/^(\d{4}-\d{2}-\d{2})-(\d{2})\.(\d{2})\.(\d{2})/);
  return m ? `${m[1]} ${m[2]}:${m[3]}:${m[4]}` : String(t ?? "");
}
const fmtDec = (v, d = 2) => (v == null ? "–" :
  Number(v).toLocaleString("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d }));

/* Référentiel des niveaux BGL (même liste que le backend). */
const BGL_LEVELS = ["INFO", "WARNING", "SEVERE", "ERROR", "FATAL", "FAILURE"];

/* Libellés lisibles pour les valeurs spéciales des répartitions. */
function catLabel(name) {
  if (name === "<null>" || name === "<non parsé>") return "absent (ligne non parsée)";
  if (name === "NULL") return "NULL (texte du log)";
  if (name === "<non étiqueté>") return "non étiqueté (« - »)";
  return name;
}

const PALETTE = ["#7651E8", "#79A9F5", "#2FA97C", "#F2A93B", "#E0604F", "#9B8AFB", "#56C6D8", "#E58BB1"];
const SEV_COLOR = { INFO: "#2FA97C", WARNING: "#F2A93B", ERROR: "#E58BB1", FATAL: "#E0604F" };

/* ---------------- global state ---------------- */

const state = {
  filters: { table: "bgl.logs_full", q: "", level: "", component: "", type: "",
             node: "", label: "", parsed: "", from: "", to: "", efrom: "", eto: "" },
  view: "overview",
  page: 1, size: 50, sort: "time", dir: "desc",
  ovInterval: "day", anInterval: "day", anSplit: "total", anHidden: new Set(),
};

function filterQS(extra = {}) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(state.filters)) if (v) p.set(k, v);
  for (const [k, v] of Object.entries(extra)) if (v !== undefined && v !== "") p.set(k, v);
  return p.toString();
}

async function api(path, params = {}) {
  const qs = typeof params === "string" ? params : filterQS(params);
  const sep = path.includes("?") ? "&" : "?";
  const url = qs ? path + sep + qs : path;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 120000);
  try {
    const r = await fetch(url, { signal: ctrl.signal });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const ck = r.headers.get("X-Cache");
    const note = $("cache-note");
    if (note) note.hidden = ck !== "hit";
    return await r.json();
  } finally { clearTimeout(timer); }
}

function toast(msg, ok = false) {
  const t = $("toast");
  t.textContent = msg;
  t.className = "toast" + (ok ? " ok" : "");
  t.hidden = false;
  setTimeout(() => { t.hidden = true; }, 4500);
}

function stateMsg(el, loading, error, empty, emptyText = "Aucun résultat pour ces filtres.") {
  if (!el) return;
  if (loading) {
    el.className = "state show";
    el.innerHTML = `<div class="spinner"></div>Chargement…`;
  } else {
    el.className = "state" + (error || empty ? " show" : "") + (error ? " error" : "");
    el.innerHTML = error ? `Erreur : ${esc(error)}` : empty ? esc(emptyText) : "";
  }
}

/* ---------- loading / error / empty overlays ---------- */

function boxOf(canvasId) {
  const c = $(canvasId);
  return c ? (c.closest(".chart-box") || c.parentElement) : null;
}

/* Show a loading/error/empty overlay inside a .chart-box. mode:
   "loading" | "error" | "empty" | null (remove). */
function chartState(canvasId, mode, errorMsg, retryFn) {
  const box = boxOf(canvasId);
  if (!box) return;
  let ov = box.querySelector(".chart-state");
  if (!mode) { if (ov) ov.remove(); return; }
  if (!ov) {
    ov = document.createElement("div");
    box.appendChild(ov);
  }
  ov.className = "chart-state" + (mode === "error" ? " error" : "");
  if (mode === "loading") {
    ov.innerHTML = `<div class="spinner"></div>Chargement…`;
  } else if (mode === "error") {
    ov.innerHTML = `Erreur : ${esc(errorMsg || "requête impossible")}` +
      (retryFn ? `<br><button class="retry">Réessayer</button>` : "");
    const btn = ov.querySelector(".retry");
    if (btn && retryFn) btn.onclick = retryFn;
  } else {
    ov.innerHTML = esc(errorMsg || "Aucune donnée pour ces filtres.");
  }
}

/* Skeleton placeholders for the six KPI values. */
function kpiLoading() {
  ["kpi-total", "kpi-parsed", "kpi-errors", "kpi-rate", "kpi-nodes", "kpi-components"]
    .forEach((id) => { const el = $(id); if (el) { el.innerHTML = `<span class="skel"></span>`; el.classList.add("kpi-skel"); } });
}
function kpiDone() {
  document.querySelectorAll(".kpi-value.kpi-skel").forEach((el) => el.classList.remove("kpi-skel"));
}

/* Skeleton bars inside an .hbars container. */
function hbarsLoading(elId, rows = 5) {
  const el = $(elId);
  if (!el) return;
  el.innerHTML = `<div class="hbars-skel">` +
    Array.from({ length: rows }, (_, i) =>
      `<div class="skel-bar" style="width:${88 - i * 9}%"></div>`).join("") + `</div>`;
}

/* Generic block loading inside a plain container div. */
function blockLoading(elId) {
  const el = $(elId);
  if (el) el.innerHTML = `<div class="state show"><div class="spinner"></div>Chargement…</div>`;
}

/* Explorer: skeleton rows while fetching. */
function exSkeleton() {
  const tb = document.querySelector("#logs-table tbody");
  if (tb) tb.innerHTML = Array.from({ length: 8 }, () =>
    `<tr><td><span class="skel"></span></td><td><span class="skel"></span></td><td><span class="skel"></span></td><td><span class="skel"></span></td><td><span class="skel"></span></td><td><span class="skel"></span></td><td><span class="skel"></span></td></tr>`).join("");
}

/* ---------------- health / meta ---------------- */

async function loadHealth() {
  try {
    const h = obj(await api("/api/health", { table: state.filters.table }));
    const pill = $("health-pill");
    pill.textContent = `● Impala connecté — ${fmt(h.rows)} lignes`;
    pill.className = "sidebar-foot ok";
  } catch (e) {
    const pill = $("health-pill");
    pill.textContent = `● Impala injoignable (${e.message})`;
    pill.className = "sidebar-foot err";
  }
}

async function loadMeta() {
  try {
    const m = obj(await api("/api/meta"));
    const tables = obj(m.tables);
    const sel = $("f-table");
    sel.innerHTML = Object.entries(tables).map(([k]) =>
      `<option value="${esc(k)}" ${k === state.filters.table ? "selected" : ""}>${esc(k)}</option>`).join("");
    state.filters.table = sel.value;
  } catch (e) { toast("Métadonnées indisponibles : " + e.message); }
}

async function loadOptions() {
  try {
    const d = obj(await api("/api/filter-options"));
    const fill = (id, key, firstLabel) => {
      const sel = $(id);
      if (!sel || !Array.isArray(d[key])) return;
      const cur = sel.value;
      sel.innerHTML = `<option value="">${firstLabel}</option>` +
        d[key].map((v) => `<option value="${esc(v)}" ${v === cur ? "selected" : ""}>${esc(v)}</option>`).join("");
      sel.value = cur;
    };
    fill("f-level", "level", "Tous niveaux");
    fill("f-component", "component", "Tous composants");
    fill("f-type", "type", "Tous types");
    const lsel = $("f-label");
    if (lsel && Array.isArray(d.label)) {
      lsel.innerHTML = `<option value="">Toutes étiquettes</option><option value="unlabeled">Non étiquetées (-)</option>` +
        d.label.filter((v) => v !== "-").map((v) => `<option value="${esc(v)}">${esc(v)}</option>`).join("");
      if (state.filters.label) lsel.value = state.filters.label;
    }
  } catch (e) {
    // never leave silently-empty selects: offer an explicit retry option
    toast("Options de filtres indisponibles : " + e.message);
    ["f-level", "f-component", "f-type", "f-label"].forEach((id) => {
      const sel = $(id);
      if (sel) sel.innerHTML =
        `<option value="__retry">⚠ chargement impossible — sélectionner pour réessayer</option>`;
    });
  }
}

/* ---------------- charts (stable .chart-box containers) ---------------- */

/* Measure the fixed-size .chart-box wrapper; canvas is absolute inset:0.
   Never writes layout-affecting styles → no resize loops, stable height. */
function chartCtx(canvas) {
  const box = canvas.closest(".chart-box") || canvas.parentElement;
  const w = box.clientWidth, h = box.clientHeight;
  if (w <= 0 || h <= 0) return null; // view hidden — caller must retry on show
  const dpr = window.devicePixelRatio || 1;
  if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
    canvas.width = Math.round(w * dpr);
    canvas.height = Math.round(h * dpr);
  }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  return { ctx, w, h };
}

/* Bucket labels for the volume charts: « 2005-07-01 » → « 01/07 »,
   « 2005-07-01 13:00 » → « 01/07 13h ». Tooltip keeps the raw value. */
function fmtBucket(x) {
  const s = String(x ?? "");
  const m = s.match(/^(\d{4})-(\d{2})-(\d{2})(?:\s+(\d{2}):00)?$/);
  if (!m) return s;
  return `${m[3]}/${m[2]}` + (m[4] ? ` ${m[4]}h` : "");
}

function niceMax(v) {
  if (!isFinite(v) || v <= 0) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v)));
  const n = v / p;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 5 ? 5 : 10) * p;
}

function getTip(canvas) {
  let tip = canvas._tip;
  if (!tip) {
    tip = document.createElement("div");
    tip.className = "chart-tip";
    canvas.parentElement.appendChild(tip);
    canvas._tip = tip;
  }
  return tip;
}

function drawGrid(ctx, w, h, padL, padR, padT, padB, max) {
  const ih = h - padT - padB;
  ctx.font = "10.5px Inter, Segoe UI, sans-serif";
  ctx.lineWidth = 1;
  ctx.fillStyle = "#67718F";
  for (let g = 0; g <= 4; g++) {
    const gy = padT + (ih * g) / 4;
    ctx.strokeStyle = "#EDF0F8";
    ctx.beginPath(); ctx.moveTo(padL, gy); ctx.lineTo(w - padR, gy); ctx.stroke();
    const v = max * (1 - g / 4);
    // petites échelles : décimales, pour ne pas afficher « 1, 1, 1, 0, 0 »
    const digits = max >= 20 ? 0 : max >= 2 ? 1 : 2;
    ctx.fillText(v.toLocaleString("fr-FR", { maximumFractionDigits: digits }), 6, gy + 3.5);
  }
}

/* Line/area chart. labelFn (optional) shortens axis labels; the tooltip
   always shows the full bucket value. */
function drawLine(canvas, points, labelFn) {
  const m = chartCtx(canvas);
  if (!m) return false;
  const { ctx, w, h } = m;
  const tip = getTip(canvas);
  ctx.clearRect(0, 0, w, h);
  if (!points.length) { tip.style.display = "none"; return true; }
  const padL = 52, padR = 14, padT = 14, padB = 34;
  const iw = w - padL - padR, ih = h - padT - padB;
  const max = niceMax(Math.max(...points.map((p) => p.count || 0), 1));
  const n = points.length;
  const x = (i) => padL + (n <= 1 ? iw / 2 : (i / (n - 1)) * iw);
  const y = (v) => padT + ih - (v / max) * ih;
  const path = () => {
    ctx.beginPath();
    ctx.moveTo(x(0), y(points[0].count));
    for (let i = 1; i < n; i++) {
      const xc = (x(i - 1) + x(i)) / 2;
      ctx.bezierCurveTo(xc, y(points[i - 1].count), xc, y(points[i].count), x(i), y(points[i].count));
    }
  };
  drawGrid(ctx, w, h, padL, padR, padT, padB, max);
  const step = Math.max(1, Math.ceil(n / 9));
  ctx.fillStyle = "#67718F";
  for (let i = 0; i < n; i += step) {
    const lbl = String(labelFn ? labelFn(points[i].bucket) : (points[i].bucket ?? ""));
    ctx.save();
    ctx.translate(x(i), h - 12); ctx.rotate(-0.6);
    ctx.fillText(lbl.length > 14 ? lbl.slice(5) : lbl, 0, 0);
    ctx.restore();
  }
  const grad = ctx.createLinearGradient(0, padT, 0, h - padB);
  grad.addColorStop(0, "rgba(118,81,232,.20)");
  grad.addColorStop(1, "rgba(118,81,232,0)");
  path();
  ctx.lineTo(x(n - 1), padT + ih); ctx.lineTo(x(0), padT + ih); ctx.closePath();
  ctx.fillStyle = grad; ctx.fill();
  path();
  ctx.strokeStyle = "#7651E8"; ctx.lineWidth = 2.2; ctx.lineJoin = "round"; ctx.stroke();

  const render = (idx) => {
    ctx.clearRect(0, 0, w, h);
    drawGrid(ctx, w, h, padL, padR, padT, padB, max);
    const step2 = Math.max(1, Math.ceil(n / 9));
    ctx.fillStyle = "#67718F";
    for (let i = 0; i < n; i += step2) {
      const lbl = String(labelFn ? labelFn(points[i].bucket) : (points[i].bucket ?? ""));
      ctx.save(); ctx.translate(x(i), h - 12); ctx.rotate(-0.6);
      ctx.fillText(lbl.length > 14 ? lbl.slice(5) : lbl, 0, 0); ctx.restore();
    }
    const g2 = ctx.createLinearGradient(0, padT, 0, h - padB);
    g2.addColorStop(0, "rgba(118,81,232,.20)"); g2.addColorStop(1, "rgba(118,81,232,0)");
    path();
    ctx.lineTo(x(n - 1), padT + ih); ctx.lineTo(x(0), padT + ih); ctx.closePath();
    ctx.fillStyle = g2; ctx.fill();
    path(); ctx.strokeStyle = "#7651E8"; ctx.lineWidth = 2.2; ctx.stroke();
    if (idx != null) {
      ctx.beginPath(); ctx.arc(x(idx), y(points[idx].count), 4.5, 0, Math.PI * 2);
      ctx.fillStyle = "#fff"; ctx.fill();
      ctx.strokeStyle = "#7651E8"; ctx.lineWidth = 2.5; ctx.stroke();
    }
  };
  canvas.onmousemove = (e) => {
    const rect = canvas.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    let best = 0, bd = Infinity;
    for (let i = 0; i < n; i++) { const d = Math.abs(x(i) - mx); if (d < bd) { bd = d; best = i; } }
    render(best);
    tip.style.display = "block";
    tip.style.left = Math.min(Math.max(x(best) - 40, 4), w - 170) + "px";
    tip.style.top = "8px";
    tip.innerHTML = `<b>${esc(points[best].bucket)}</b><br>${fmt(points[best].count)} logs`;
  };
  canvas.onmouseleave = () => { tip.style.display = "none"; render(null); };
  return true;
}

/* Horizontal bars. opts.total → % column ; opts.color(row, i) → bar colour ;
   row.display / row.note override the visible name ; row.pick=false → not clickable. */
function renderHBars(elId, rows, onPick, opts = {}) {
  const el = $(elId);
  if (!el) return;
  rows = arr(rows);
  if (!rows.length) {
    el.innerHTML = `<div class="empty-note">Aucune donnée pour ces filtres.</div>`;
    return;
  }
  const max = Math.max(...rows.map((r) => r.count || 0), 1);
  el.innerHTML = rows.map((r, i) => {
    const shown = r.display ?? catLabel(r.name);
    const color = opts.color ? opts.color(r, i) : PALETTE[i % PALETTE.length];
    const pickable = onPick && r.pick !== false;
    return `
    <div class="hbar" data-name="${esc(r.name)}" ${pickable ? 'data-pick="1" tabindex="0" role="button"' : ""} title="${esc(shown)} — ${fmt(r.count)} lignes${pickable ? " — cliquer pour voir ces logs" : ""}">
      <div class="name">${esc(shown)}${r.note ? ` <small>${esc(r.note)}</small>` : ""}</div>
      <div class="track"><div class="fill" style="width:${Math.max(((r.count || 0) / max) * 100, r.count ? 0.4 : 0)}%;background:${color}"></div></div>
      <div class="cnt">${fmt(r.count)}</div>
      ${opts.total ? `<div class="pct">${pctStr(r.count || 0, opts.total)}</div>` : ""}
    </div>`;
  }).join("");
  if (onPick) {
    el.querySelectorAll(".hbar[data-pick]").forEach((row) => {
      row.addEventListener("click", () => onPick(row.dataset.name));
      row.addEventListener("keydown", (e) => { if (e.key === "Enter") onPick(row.dataset.name); });
    });
  }
}

/* ---------------- chart render with retry-when-visible ---------------- */

function drawWhenReady(canvasId, drawFn, data, emptyMsg) {
  const canvas = $(canvasId);
  if (!canvas) return;
  chartState(canvasId, "loading");
  const attempt = (n) => {
    const ok = drawFn(canvas, data);
    if (!ok && n > 0) { requestAnimationFrame(() => attempt(n - 1)); return; }
    if (ok) chartState(canvasId, arr(data).length ? null : "empty",
                     emptyMsg || "Aucune donnée pour ces filtres.");
  };
  requestAnimationFrame(() => attempt(6));
}

/* Répartition par niveau : barres horizontales lisibles (INFO écrase les
   autres niveaux sur un histogramme vertical) ; valeurs hors référentiel BGL
   signalées comme lignes aux champs décalés. */
function renderSeverity(elId, sev) {
  const rows = arr(sev).map((d) => ({ name: d.level, count: d.count || 0 }));
  const total = rows.reduce((a, r) => a + r.count, 0);
  rows.forEach((r) => {
    if (r.name !== "<non parsé>" && !BGL_LEVELS.includes(r.name)) {
      r.note = "hors référentiel";
    }
  });
  renderHBars(elId, rows, (name) => filterAndGoExplorer((f) => {
    if (name === "<non parsé>") { f.parsed = "false"; f.level = ""; }
    else { f.level = name; f.parsed = ""; }
  }), { total, color: (r, i) => SEV_COLOR[r.name] || (r.note ? "#B7BED3" : PALETTE[i % PALETTE.length]) });
}

/* Filtre correspondant à une catégorie d'une répartition (même colonne). */
function pickCategory(col, name, f) {
  if (name === "Autres") return false;
  if (name === "<null>" || name === "<non parsé>") { f.parsed = "false"; return true; }
  if (col === "label" && name === "<non étiqueté>") { f.label = "unlabeled"; return true; }
  f[col] = name;
  return true;
}

/* ---------------- filter → explorer navigation ---------------- */

function filterAndGoExplorer(assign) {
  assign(state.filters);
  syncFilterInputs();
  renderChips();
  state.page = 1;
  switchView("explorer");
}

function syncFilterInputs() {
  $("f-level").value = state.filters.level;
  $("f-component").value = state.filters.component;
  $("f-type").value = state.filters.type;
  $("f-node").value = state.filters.node;
  $("f-label").value = state.filters.label;
  $("f-parsed").value = state.filters.parsed;
  $("f-q").value = state.filters.q;
  // API uses YYYY.MM.DD; inputs need YYYY-MM-DD
  $("f-from").value = (state.filters.from || "").replaceAll(".", "-");
  $("f-to").value = (state.filters.to || "").replaceAll(".", "-");
}

/* ---------------- view loaders ---------------- */

async function loadOverview() {
  kpiLoading();
  chartState("ov-chart-volume", "loading");
  hbarsLoading("ov-severity");
  ["ov-quality", "ov-stream", "ov-period-info"].forEach(blockLoading);
  try {
    const o = obj(await api("/api/overview"));
    $("kpi-total").textContent = fmt(o.total);
    $("kpi-parsed").textContent = fmt(o.parsed);
    $("kpi-errors").textContent = fmt(o.parse_errors);
    $("kpi-rate").textContent = rateStr(o.parse_rate);
    $("kpi-nodes").textContent = fmt(o.nodes);
    $("kpi-components").textContent = fmt(o.components);
    kpiDone();
    const nf = Object.keys(obj(o.filters)).length;
    const other = (o.parse_errors || 0) - (o.unparsed_empty_message || 0);
    $("ov-quality").innerHTML = [
      `<div class="qrow"><span class="k">Taux de parsing</span><span class="v">${rateStr(o.parse_rate)}</span></div>`,
      `<div class="qrow"><span class="k">Non parsées : message vide</span><span class="v">${fmt(o.unparsed_empty_message)}</span></div>`,
      other > 0 ? `<div class="qrow"><span class="k">Non parsées : autre format</span><span class="v">${fmt(other)}</span></div>` : "",
      `<div class="qrow"><span class="k">Parsées aux champs décalés</span><span class="v">${fmt(o.parsed_shifted_fields)}</span></div>`,
      `<div class="qrow"><span class="k">Lignes avec étiquette d'alerte</span><span class="v">${fmt(o.alert_lines)} (${pctStr(o.alert_lines, o.total)})</span></div>`,
    ].join("");
    $("ov-period-info").innerHTML = `
      <div class="qrow"><span class="k">Période des événements</span><span class="v">${esc(o.first_event || "–")} → ${esc(o.last_event || "–")}</span></div>
      <div class="qrow"><span class="k">Étiquettes d'alerte distinctes</span><span class="v">${fmt(o.alert_labels)}</span></div>
      <div class="qrow"><span class="k">Source</span><span class="v">${esc(state.filters.table)}</span></div>
      <div class="qrow"><span class="k">Filtres actifs</span><span class="v">${nf}</span></div>`;
  } catch (e) {
    kpiDone();
    ["ov-quality", "ov-period-info"].forEach((id) => {
      $(id).innerHTML = `<div class="state show error">Erreur : ${esc(e.message)}</div>`;
    });
    toast("Vue d'ensemble : " + e.message);
  }
  // les blocs se chargent indépendamment : une panne n'efface pas les autres
  api("/api/volume", { interval: state.ovInterval }).then((vol) => {
    const volPts = arr(vol).map((d) => ({ bucket: d.bucket, count: d.count || 0 }));
    drawWhenReady("ov-chart-volume", (c, d) => drawLine(c, d, fmtBucket), volPts);
  }).catch((e) => chartState("ov-chart-volume", "error", e.message, loadOverview));
  api("/api/severity").then((sev) => renderSeverity("ov-severity", sev))
    .catch((e) => { $("ov-severity").innerHTML = `<div class="state show error">Erreur : ${esc(e.message)}</div>`; });
  api("/api/streaming/status", "").then((d) => {
    const persisted = obj(d.persisted), kafka = obj(d.kafka);
    const ck = obj(obj(d.hdfs).checkpoint);
    const label = { RUNNING: ["en cours", "run"], STOPPED: ["arrêté", "stop"],
                    UNKNOWN: ["inconnu", "unk"] }[d.consumer_status] || ["inconnu", "unk"];
    const done = persisted.lag_estimate === 0;
    $("ov-stream").innerHTML = [
      `<div class="qrow"><span class="k">Consumer Spark</span><span class="v"><span class="badge ${label[1]}">${label[0]}</span></span></div>`,
      `<div class="qrow"><span class="k">Messages Kafka</span><span class="v">${kafka.reachable ? fmt(kafka.total_end_offset) : "indisponible"}</span></div>`,
      `<div class="qrow"><span class="k">Lignes persistées</span><span class="v">${persisted.rows != null ? fmt(persisted.rows) : "indisponible"}</span></div>`,
      `<div class="qrow"><span class="k">Lag estimé</span><span class="v">${persisted.lag_estimate != null ? fmt(persisted.lag_estimate) : "indisponible"}</span></div>`,
      `<div class="qrow"><span class="k">Dernier commit</span><span class="v">${esc((ck.last_commit_at || "–").replace("T", " ").slice(0, 16))}</span></div>`,
      `<p class="note">${done ? "Rejeu historique entièrement persisté (lag 0)." : "Rejeu historique du dataset BGL."}` +
        `${d.consumer_status === "STOPPED" && done ? " Le consumer n'est pas lancé : aucun message en attente, ce n'est pas une panne." : ""}</p>`,
    ].join("");
  }).catch((e) => { $("ov-stream").innerHTML = `<div class="state show error">Streaming indisponible : ${esc(e.message)}</div>`; });
}

/* Évolution temporelle : total, ou une courbe par niveau (comparaison des
   tendances). Un clic sur la légende masque/affiche une série. */
const LEVEL_SERIES_COLOR = { INFO: "#2FA97C", FATAL: "#E0604F", ERROR: "#E58BB1",
  WARNING: "#F2A93B", SEVERE: "#7651E8", FAILURE: "#56C6D8" };

async function loadAnalyticsVolume() {
  const legend = $("an-volume-legend");
  chartState("an-chart-volume", "loading");
  try {
    if (state.anSplit !== "level") {
      legend.innerHTML = "";
      const vol = await api("/api/volume", { interval: state.anInterval });
      const pts = arr(vol).map((d) => ({ bucket: d.bucket, count: d.count || 0 }));
      drawWhenReady("an-chart-volume", (c, d) => drawLine(c, d, fmtBucket), pts);
      return;
    }
    const rows = arr(await api("/api/volume", { interval: state.anInterval, by: "level" }));
    const buckets = [...new Set(rows.map((r) => r.bucket))].sort();
    const idx = new Map(buckets.map((b, i) => [b, i]));
    const totals = {};
    const series = {};
    for (const r of rows) {
      if (!BGL_LEVELS.includes(r.level)) continue;   // hors référentiel (champs décalés)
      series[r.level] = series[r.level] || new Array(buckets.length).fill(0);
      series[r.level][idx.get(r.bucket)] = r.count || 0;
      totals[r.level] = (totals[r.level] || 0) + (r.count || 0);
    }
    const levels = Object.keys(series).sort((a, b) => totals[b] - totals[a]);
    legend.innerHTML = levels.map((lv) => {
      const off = state.anHidden.has(lv);
      return `<button class="link-btn legend-item${off ? " off" : ""}" data-lv="${esc(lv)}" aria-pressed="${!off}">` +
        `<i style="background:${LEVEL_SERIES_COLOR[lv] || "#999"}"></i>${esc(lv)} <span class="muted">${fmt(totals[lv])}</span></button>`;
    }).join("") + `<span class="muted">cliquer sur un niveau pour le masquer (l'échelle s'adapte)</span>`;
    legend.querySelectorAll("[data-lv]").forEach((b) => b.addEventListener("click", () => {
      const lv = b.dataset.lv;
      if (state.anHidden.has(lv)) state.anHidden.delete(lv); else state.anHidden.add(lv);
      loadAnalyticsVolume();
    }));
    const visible = levels.filter((lv) => !state.anHidden.has(lv))
      .map((lv) => ({ name: lv, color: LEVEL_SERIES_COLOR[lv] || "#999", values: series[lv] }));
    drawWhenReady("an-chart-volume", (c) => drawMultiLine(c, buckets, visible, fmtBucket),
      visible.length ? buckets : [], "Toutes les séries sont masquées.");
  } catch (e) {
    anChartErr("an-chart-volume", e);
  }
}

function drawMultiLine(canvas, buckets, series, labelFn) {
  const m = chartCtx(canvas);
  if (!m) return false;
  const { ctx, w, h } = m;
  const tip = getTip(canvas);
  ctx.clearRect(0, 0, w, h);
  if (!buckets.length || !series.length) { tip.style.display = "none"; return true; }
  const padL = 52, padR = 14, padT = 14, padB = 34;
  const iw = w - padL - padR, ih = h - padT - padB;
  const max = niceMax(Math.max(1, ...series.flatMap((s) => s.values)));
  const n = buckets.length;
  const x = (i) => padL + (n <= 1 ? iw / 2 : (i / (n - 1)) * iw);
  const y = (v) => padT + ih - (v / max) * ih;
  const render = (hi) => {
    ctx.clearRect(0, 0, w, h);
    drawGrid(ctx, w, h, padL, padR, padT, padB, max);
    ctx.fillStyle = "#67718F";
    const step = Math.max(1, Math.ceil(n / 9));
    for (let i = 0; i < n; i += step) {
      const lbl = String(labelFn ? labelFn(buckets[i]) : buckets[i]);
      ctx.save(); ctx.translate(x(i), h - 12); ctx.rotate(-0.6); ctx.fillText(lbl, 0, 0); ctx.restore();
    }
    for (const s of series) {
      ctx.beginPath();
      s.values.forEach((v, i) => (i ? ctx.lineTo(x(i), y(v)) : ctx.moveTo(x(i), y(v))));
      ctx.strokeStyle = s.color; ctx.lineWidth = 1.8; ctx.lineJoin = "round"; ctx.stroke();
    }
    if (hi != null) {
      ctx.strokeStyle = "#B7BED3"; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(x(hi), padT); ctx.lineTo(x(hi), padT + ih); ctx.stroke();
    }
  };
  render(null);
  canvas.onmousemove = (e) => {
    const mx = e.clientX - canvas.getBoundingClientRect().left;
    const i = Math.max(0, Math.min(n - 1, Math.round(((mx - padL) / iw) * (n - 1))));
    render(i);
    tip.style.display = "block";
    tip.style.left = Math.min(Math.max(x(i) - 40, 4), w - 190) + "px";
    tip.style.top = "8px";
    tip.innerHTML = `<b>${esc(buckets[i])}</b><br>` + series.map((s) =>
      `<span style="color:${s.color}">■</span> ${esc(s.name)} : ${fmt(s.values[i])}`).join("<br>");
  };
  canvas.onmouseleave = () => { tip.style.display = "none"; render(null); };
  return true;
}

function anChartErr(canvasId, e) {
  chartState(canvasId, "error", e.message, loadAnalytics);
}
function anBarsErr(elId, e) {
  const el = $(elId);
  if (el) el.innerHTML = `<div class="state show error">Erreur : ${esc(e.message)}</div>`;
}

async function loadAnalytics() {
  ["an-severity", "an-components", "an-nodes", "an-labels", "an-types"].forEach((id) => hbarsLoading(id));

  const volP = loadAnalyticsVolume();

  const sevP = api("/api/severity").then((sev) => renderSeverity("an-severity", sev))
    .catch((e) => anBarsErr("an-severity", e));

  // un clic sur une catégorie ouvre l'Explorateur filtré sur cette même
  // colonne : le nombre de résultats correspond à la barre cliquée
  const breakdown = (path, elId, col) => api(path).then((rows) => {
    const data = arr(rows).map((d) => ({ name: d.name, count: d.count || 0,
                                         pick: d.name !== "Autres" }));
    renderHBars(elId, data, (name) => filterAndGoExplorer((f) => { pickCategory(col, name, f); }));
  }).catch((e) => anBarsErr(elId, e));

  const compP = breakdown("/api/components", "an-components", "component");
  const nodesP = breakdown("/api/nodes", "an-nodes", "node");
  const typesP = breakdown("/api/types", "an-types", "type");
  const labelsP = breakdown("/api/labels", "an-labels", "label");

  await Promise.allSettled([volP, sevP, compP, nodesP, labelsP, typesP]);
}

async function loadExplorer() {
  const st = $("ex-state");
  const tb = document.querySelector("#logs-table tbody");
  stateMsg(st, true);
  exSkeleton();
  try {
    const p = filterQS({ page: state.page, size: state.size, sort: state.sort, dir: state.dir });
    const data = obj(await api("/api/logs", p));
    const records = arr(data.records);
    const total = data.total ?? 0;
    const pages = data.pages ?? 1;
    if (!records.length) {
      tb.innerHTML = "";
      stateMsg(st, false, null, true,
        "Aucun log ne correspond aux filtres actifs. Retirer un filtre (étiquettes ci-dessus) ou cliquer sur Réinitialiser.");
    } else {
      stateMsg(st, false);
      tb.innerHTML = records.map((r, i) => {
        const r2 = obj(r);
        const labelBadge = r2.label && r2.label !== "-"
          ? `<span class="badge lbl">${esc(r2.label)}</span>`
          : `<span class="badge dim">-</span>`;
        const parsedBadge = r2.is_parsed
          ? `<span class="badge info">parsé</span>`
          : `<span class="badge warn" title="enregistrement sans message : le parseur exige 10 champs">non parsé</span>`;
        return `<tr data-i="${i}">
          <td title="${esc(r2.time)}">${esc(fmtEventTime(r2.time)) || "–"}</td>
          <td>${lvlBadge(r2.level)}</td>
          <td>${esc(r2.component) || "–"}</td>
          <td class="node-cell" title="${esc(r2.node)}">${esc(r2.node) || "–"}</td>
          <td>${labelBadge}</td>
          <td class="content-cell">${esc(String(r2.content || r2.raw_log || "").slice(0, 140))}</td>
          <td>${parsedBadge}</td>
        </tr>`;
      }).join("");
      tb.querySelectorAll("tr").forEach((tr, i) => {
        tr.onclick = () => openModal(records[i]);
      });
    }
    $("ex-count").textContent = `— ${fmt(total)} résultats`;
    $("ex-epoch-note").hidden = !state.filters.efrom;
    $("pg-info").textContent = `Page ${data.page ?? state.page} / ${pages}`;
    $("pg-prev").disabled = (data.page ?? state.page) <= 1;
    $("pg-next").disabled = (data.page ?? state.page) >= pages;
  } catch (e) {
    stateMsg(st, false, e.message);
  }
}

function lvlBadge(level) {
  if (!level) return "–";
  const cls = level === "INFO" ? "info" : level === "WARNING" ? "warn" : "err";
  return `<span class="badge ${cls}">${esc(level)}</span>`;
}

function openModal(r) {
  const body = $("modal-body");
  const rec = obj(r);
  if (!Object.keys(rec).length) {
    body.innerHTML = `<div class="empty-note">Aucune donnée disponible pour cet élément.</div>`;
    $("modal").hidden = false;
    return;
  }
  const kv = [
    ["log_id (clé Kafka)", rec.log_id],
    ["Horodatage Kafka", rec.kafka_timestamp],
    ["Temps événement", rec.time],
    ["Date", rec.date],
    ["Niveau", rec.level],
    ["Composant", rec.component],
    ["Nœud", rec.node],
    ["Type", rec.type],
    ["Étiquette", rec.label],
    ["État parsing", rec.is_parsed === false
      ? "non parsé — enregistrement sans message (9 champs, le parseur en exige 10)" : "parsé"],
    ["Epoch", rec.epoch],
    ["node_repeat", rec.node_repeat],
  ];
  body.innerHTML =
    `<div class="kv">${kv.map(([k, v]) => `<div class="k">${esc(k)}</div><div class="v">${esc(v ?? "–")}</div>`).join("")}</div>` +
    `<h4>Contenu</h4><div class="raw-log">${esc(rec.content || "(vide)")}</div>` +
    `<h4>Ligne brute</h4><div class="raw-log">${esc(rec.raw_log || "(vide)")}</div>`;
  $("modal").hidden = false;
}

function closeModal() { $("modal").hidden = true; }

function metricsRows(m) {
  return `
    <div class="qrow"><span class="k">Total lignes</span><span class="v">${fmt(m.total)}</span></div>
    <div class="qrow"><span class="k">Lignes parsées</span><span class="v">${fmt(m.parsed)} (${pctStr(m.parsed, m.total)})</span></div>
    <div class="qrow"><span class="k">Lignes non parsées</span><span class="v">${fmt(m.parse_errors)} (${pctStr(m.parse_errors, m.total)})</span></div>
    <div class="qrow"><span class="k">Taux de parsing</span><span class="v">${rateStr(m.parse_rate)}</span></div>`;
}

function nullsTable(nulls, total) {
  return Object.entries(obj(nulls)).map(([c, n]) => `
    <tr><td>${esc(c)}</td><td>${fmt(n)}</td><td>${pctStr(n, total)}</td></tr>`).join("");
}

async function loadQuality() {
  blockLoading("q-parse");
  blockLoading("q-period");
  blockLoading("q-invalid");
  blockLoading("q-schema");
  blockLoading("q-filtered");
  const qnTb = document.querySelector("#q-nulls tbody");
  if (qnTb) qnTb.innerHTML = Array.from({ length: 6 }, () =>
    `<tr><td><span class="skel"></span></td><td><span class="skel"></span></td><td><span class="skel"></span></td></tr>`).join("");
  const quTb = document.querySelector("#q-unparsed tbody");
  if (quTb) quTb.innerHTML = `<tr><td colspan="2"><span class="skel"></span></td></tr>`;
  try {
    const [q, meta] = await Promise.all([api("/api/quality"), api("/api/meta")]);
    const qq = obj(q);
    const src = obj(qq.source);
    const filt = obj(qq.filtered);
    const total = src.total || 0;

    // ---- source complète (indépendante des filtres) ----
    $("q-parse").innerHTML = metricsRows(src) + `
      <div class="qrow"><span class="k">Table interrogée</span><span class="v">${esc(qq.table)}</span></div>
      <div class="qrow"><span class="k">Description</span><span class="v" style="font-weight:400">${esc(qq.table_description)}</span></div>`;

    const ep = obj(meta.event_period), iw = obj(meta.ingest_window);
    $("q-period").innerHTML = `
      <div class="qrow"><span class="k">Premier événement</span><span class="v">${esc(ep.first_time || "–")}</span></div>
      <div class="qrow"><span class="k">Dernier événement</span><span class="v">${esc(ep.last_time || "–")}</span></div>
      <div class="qrow"><span class="k">Jours couverts</span><span class="v">${esc(ep.first_event || "–")} → ${esc(ep.last_event || "–")}</span></div>
      <div class="qrow"><span class="k">Premier ingest Kafka</span><span class="v">${esc(iw.first_ingest || "–")}</span></div>
      <div class="qrow"><span class="k">Dernier ingest Kafka</span><span class="v">${esc(iw.last_ingest || "–")}</span></div>
      <div class="qrow"><span class="k">Source dataset</span><span class="v" style="font-weight:400">BGL.log (LogHub) — 4 747 963 lignes, ~709 Mo, rejeu historique via Kafka</span></div>`;

    const cat = obj(qq.categories);
    $("q-cat-scope").textContent = qq.filters_active ? "— périmètre filtré" : "— source complète";
    const shiftedVals = arr(cat.shifted_level_values).map((v) => `${esc(v.value)} (${fmt(v.count)})`).join(", ");
    $("q-categories").innerHTML = [
      `<div class="qrow"><span class="k">Non parsées : enregistrement sans message (9 champs)</span><span class="v">${fmt(cat.unparsed_empty_message)}</span></div>`,
      `<div class="qrow"><span class="k">Non parsées : autre format</span><span class="v">${fmt(cat.unparsed_other)}</span></div>`,
      `<div class="qrow"><span class="k">Parsées aux champs décalés (niveau hors référentiel)</span><span class="v">${fmt(cat.parsed_shifted_fields)}</span></div>`,
      shiftedVals ? `<div class="qrow"><span class="k">Valeurs de niveau observées</span><span class="v" style="font-weight:400">${shiftedVals}</span></div>` : "",
      `<div class="qrow"><span class="k">Référentiel des niveaux</span><span class="v" style="font-weight:400">${esc(arr(cat.reference_levels).join(", "))}</span></div>`,
    ].join("");

    if (qnTb) qnTb.innerHTML = nullsTable(src.null_counts, total) ||
      `<tr><td colspan="3" class="empty-note">Aucune valeur nulle.</td></tr>`;

    $("q-invalid").innerHTML = `
      <div class="qrow"><span class="k">Dates invalides (lignes parsées)</span><span class="v">${fmt(src.invalid_dates)}</span></div>
      <div class="qrow"><span class="k">Heures invalides/courtes (parsées)</span><span class="v">${fmt(src.invalid_times)}</span></div>
      <div class="qrow"><span class="k">Note</span><span class="v" style="font-weight:400">les valeurs nulles correspondent aux lignes non parsées</span></div>`;

    // ---- qualité du résultat filtré (uniquement si filtres actifs) ----
    const fcard = $("q-filtered-card");
    if (qq.filters_active && fcard) {
      fcard.hidden = false;
      const fm = Object.entries(obj(qq.filter_meta)).map(([k, v]) => `${k}=${v}`).join(", ");
      $("q-filtered-meta").textContent = `— filtres : ${fm}`;
      const nonNull = Object.entries(obj(filt.null_counts)).filter(([, n]) => n > 0);
      $("q-filtered").innerHTML = `
        <div class="quality-block">${metricsRows(filt)}
          <div class="qrow"><span class="k">Dates invalides</span><span class="v">${fmt(filt.invalid_dates)}</span></div>
          <div class="qrow"><span class="k">Heures invalides</span><span class="v">${fmt(filt.invalid_times)}</span></div>
        </div>
        ${nonNull.length ? `<div class="table-wrap" style="max-height:none;margin-top:10px;"><table><thead><tr><th>Colonne</th><th>NULL</th><th>%</th></tr></thead><tbody>${nullsTable(Object.fromEntries(nonNull), filt.total)}</tbody></table></div>`
                        : `<div class="empty-note">Aucune valeur nulle dans le résultat filtré.</div>`}`;
    } else if (fcard) {
      fcard.hidden = true;
      $("q-filtered").innerHTML = "";
    }

    const samples = arr(qq.unparsed_samples);
    if (quTb) quTb.innerHTML = samples.length
      ? samples.map((r) => { const rr = obj(r); return `<tr><td>${esc(rr.log_id ?? "–")}</td><td class="content-cell">${esc(rr.raw_log)}</td></tr>`; }).join("")
      : `<tr><td colspan="2" class="empty-note">Aucune ligne non parsée.</td></tr>`;

    const schema = arr(qq.schema);
    $("q-schema").innerHTML = `<table>${schema.map((s) => { const ss = obj(s); return `<tr><td>${esc(ss.column)}</td><td>${esc(ss.type)}</td></tr>`; }).join("")}</table>`;
  } catch (e) {
    ["q-parse", "q-period", "q-invalid", "q-schema", "q-filtered"].forEach((id) => {
      const el = $(id); if (el) el.innerHTML = `<div class="state show error">Erreur : ${esc(e.message)}</div>`;
    });
    if (qnTb) qnTb.innerHTML = `<tr><td colspan="3" class="state show error">Erreur : ${esc(e.message)}</td></tr>`;
    if (quTb) quTb.innerHTML = `<tr><td colspan="2" class="state show error">Erreur : ${esc(e.message)}</td></tr>`;
    toast("Qualité : " + e.message);
  }
}

/* ---------------- filters / chips ---------------- */

/* Retry escape hatch: if loadOptions() failed, the selects contain a single
   "__retry" option — choosing it reloads the filter options. */
["f-level", "f-component", "f-type", "f-label"].forEach((id) =>
  $(id).addEventListener("change", (e) => {
    if (e.target.value === "__retry") loadOptions();
  }));

function readFilterInputs() {
  const clean = (v) => (v === "__retry" ? "" : v);
  state.filters.q = $("f-q").value.trim();
  state.filters.level = clean($("f-level").value);
  state.filters.component = clean($("f-component").value);
  state.filters.type = clean($("f-type").value);
  state.filters.node = $("f-node").value.trim();
  state.filters.label = clean($("f-label").value);
  state.filters.parsed = $("f-parsed").value;
  state.filters.from = $("f-from").value.replaceAll("-", ".");
  state.filters.to = $("f-to").value.replaceAll("-", ".");
  state.filters.table = $("f-table").value;
}

function renderChips() {
  const labels = { q: "Recherche", level: "Niveau", component: "Composant", type: "Type",
                   node: "Nœud", label: "Étiquette", parsed: "Parsing", from: "Du", to: "Au",
                   efrom: "Epoch ≥", eto: "Epoch <" };
  const show = (k, v) => {
    if (v === "unlabeled") return "non étiquetées";
    if (k === "parsed") return v === "true" ? "parsés" : "non parsés";
    if (k === "efrom" || k === "eto") return new Date(Number(v) * 1000).toISOString().slice(0, 16).replace("T", " ") + " UTC";
    return v;
  };
  const chips = Object.entries(state.filters)
    .filter(([k, v]) => v && k !== "table")
    .map(([k, v]) => `<button class="chip" data-k="${k}" title="Retirer ce filtre"><b>${labels[k]}</b>&nbsp;: ${esc(show(k, v))} ✕</button>`);
  if (state.filters.table !== "bgl.logs_full")
    chips.unshift(`<span class="chip"><b>Source</b>&nbsp;: ${esc(state.filters.table)}</span>`);
  const box = $("active-chips");
  box.innerHTML = chips.join("");
  box.querySelectorAll(".chip[data-k]").forEach((c) =>
    c.addEventListener("click", () => {
      state.filters[c.dataset.k] = "";
      syncFilterInputs();
      renderChips();
      state.page = 1;
      loadCurrentView();
    }));
}

function applyFilters() {
  readFilterInputs();
  renderChips();
  state.page = 1;
  loadHealth();
  loadCurrentView();
}

function resetFilters() {
  $("f-q").value = "";
  $("f-node").value = "";
  ["f-level", "f-component", "f-type", "f-label", "f-parsed"].forEach((id) => { $(id).selectedIndex = 0; });
  $("f-from").value = ""; $("f-to").value = "";
  state.filters.efrom = ""; state.filters.eto = "";
  applyFilters();
}

/* ---------------- streaming monitor ---------------- */

const sm = {
  series: [],          // {t, batches, bytes, offset} — cumul observé depuis l'ouverture
  timer: null,
  logsTimer: null,
  metric: "batches",
  loading: false,
  prevCommits: undefined, // detect idle: RUNNING but counters not moving
};

function fmtBytes(n) {
  if (n == null) return "–";
  const u = ["o", "Ko", "Mo", "Go", "To"];
  let v = n, i = 0;
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return v.toLocaleString("fr-FR", { maximumFractionDigits: 1 }) + " " + u[i];
}

function fmtDur(ms) {
  if (ms == null) return "–";
  const s = Math.floor(ms / 1000);
  if (s < 60) return s + " s";
  const m = Math.floor(s / 60);
  if (m < 60) return m + " min " + (s % 60) + " s";
  return Math.floor(m / 60) + " h " + (m % 60) + " min";
}

function smUnavailable(v) { return v == null ? "indisponible" : fmt(v); }

function smQRow(k, v) {
  return `<div class="qrow"><span class="k">${esc(k)}</span><span class="v">${v}</span></div>`;
}

function smStatusBadge(status) {
  const b = $("sm-state-badge");
  if (!b) return;
  const map = {
    RUNNING: ["EN COURS", "badge run"],
    STOPPED: ["ARRÊTÉ", "badge stop"],
    UNKNOWN: ["INCONNU", "badge unk"],
  };
  const [label, cls] = map[status] || map.UNKNOWN;
  b.textContent = label;
  b.className = cls;
}

function smRenderSpark(spark) {
  const el = $("sm-spark");
  if (!el) return;
  if (!spark || !spark.reachable) {
    el.innerHTML = `<div class="state show error">Spark master indisponible${spark && spark.error ? " : " + esc(spark.error) : ""}</div>`;
    return;
  }
  const appFound = spark.app_found;
  el.innerHTML = [
    smQRow("État application", appFound
      ? `<span class="badge ${String(spark.state).toUpperCase() === "RUNNING" ? "run" : "stop"}">${esc(spark.state || "?")}</span>`
      : `<span class="badge dim">non enregistrée</span>`),
    smQRow("Application", esc(spark.app_id || "–")),
    smQRow("Nom", esc(STREAM_APP_FALLBACK)),
    smQRow("Démarrée le", esc(spark.started_at || "–")),
    smQRow("Durée", esc(fmtDur(spark.duration_ms))),
    smQRow("Cœurs alloués", esc(spark.cores ?? "–")),
    smQRow("Utilisateur", esc(spark.user || "–")),
    smQRow("Workers vivants", esc(spark.workers_alive ?? "–")),
    smQRow("Cœurs worker", `${esc(spark.worker_cores_used ?? "–")} / ${esc(spark.worker_cores ?? "–")} utilisés`),
  ].join("");
}

// app name is fixed server-side; keep a label without hardcoding config here
const STREAM_APP_FALLBACK = "BGL-Log-Streaming";

function smRenderHdfs(hdfs) {
  const el = $("sm-hdfs");
  if (!el) return;
  const ck = obj(hdfs.checkpoint), out = obj(hdfs.output);
  const ckErr = ck.error, outErr = out.error;
  const rows = [];
  if (ckErr) rows.push(smQRow("Checkpoint", `<span class="err-text">${esc(ck.path || "")} — erreur : ${esc(ckErr)}</span>`));
  else rows.push(
    smQRow("Checkpoint", esc(ck.path || "–")),
    smQRow("Micro-batches commités", esc(ck.commits ?? "–")),
    smQRow("Dernier batch", ck.last_batch_id != null ? `#${ck.last_batch_id}` : "–"),
    smQRow("Commit du", esc((ck.last_commit_at || "–").replace("T", " ").slice(0, 23))),
  );
  if (outErr) rows.push(smQRow("Sortie Parquet", `<span class="err-text">${esc(out.path || "")} — erreur : ${esc(outErr)}</span>`));
  else rows.push(
    smQRow("Sortie Parquet", esc(out.path || "–")),
    smQRow("Fichiers", esc(out.files ?? "–")),
    smQRow("Taille totale", esc(fmtBytes(out.bytes))),
    smQRow("Dernière écriture", esc((out.last_write_at || "–").replace("T", " ").slice(0, 23))),
  );
  el.innerHTML = rows.join("");
}

function smRenderOffsets(kafka) {
  const tb = document.querySelector("#sm-offsets tbody");
  const note = $("sm-offsets-note");
  if (!tb) return;
  if (!kafka || !kafka.reachable) {
    tb.innerHTML = "";
    if (note) note.innerHTML = `<div class="state show error">Kafka indisponible${kafka && kafka.error ? " : " + esc(kafka.error) : ""}</div>`;
    return;
  }
  if (note) note.innerHTML = "";
  tb.innerHTML = arr(kafka.partitions).map((p) => {
    const pp = obj(p);
    return `<tr><td>P${esc(pp.partition)}</td><td>${fmt(pp.end_offset)}</td></tr>`;
  }).join("") +
    `<tr><td><b>Total</b></td><td><b>${fmt(kafka.total_end_offset)}</b></td></tr>`;
}

function smDrawChart() {
  const canvas = $("sm-chart");
  if (!canvas) return;
  const pts = sm.series
    .map((s) => ({ bucket: s.t, count: s[sm.metric] }))
    .filter((p) => p.count != null);
  drawWhenReady("sm-chart", drawLine, pts,
    "En attente de données — le pipeline est peut-être inactif (aucun nouveau message).");
}

async function loadStreaming() {
  if (sm.loading) return;
  sm.loading = true;
  try {
    const d = obj(await api("/api/streaming/status"));
    const kafka = obj(d.kafka), hdfs = obj(d.hdfs), ck = obj(hdfs.checkpoint),
          out = obj(hdfs.output), persisted = obj(d.persisted);

    smStatusBadge(d.consumer_status);
    $("sm-app-id").textContent = d.spark && d.spark.app_id ? d.spark.app_id : "";
    const ts = d.checked_at ? new Date(d.checked_at) : new Date();
    $("sm-last-refresh").textContent =
      "actualisation : " + ts.toLocaleTimeString("fr-FR") +
      " — " + ts.toLocaleDateString("fr-FR");

    $("sm-kpi-produced").textContent = kafka.reachable ? fmt(kafka.total_end_offset) : "indisponible";
    $("sm-kpi-persisted").textContent = persisted.rows != null ? fmt(persisted.rows) : "indisponible";
    $("sm-kpi-lag").textContent = persisted.lag_estimate != null ? fmt(persisted.lag_estimate) : "indisponible";
    $("sm-kpi-lag").title = persisted.lag_note || "";
    $("sm-kpi-batches").textContent = ck.commits != null ? fmt(ck.commits) : "indisponible";
    $("sm-kpi-lastbatch").textContent = ck.last_batch_id != null ? "#" + ck.last_batch_id : "–";
    $("sm-kpi-files").textContent = out.files != null ? fmt(out.files) : "indisponible";

    smRenderSpark(obj(d.spark));
    smRenderHdfs(hdfs);
    smRenderOffsets(kafka);

    // Idle detection: consumer RUNNING + lag 0 + no new committed batch since
    // the previous poll → it is alive but waiting for new Kafka messages.
    const idleNote = $("sm-idle-note");
    if (idleNote) {
      const commits = ck.commits;
      const lag = persisted.lag_estimate;
      const running = d.consumer_status === "RUNNING";
      const unchanged = sm.prevCommits !== undefined && commits != null &&
                        commits === sm.prevCommits;
      if (running && lag === 0 && unchanged) {
        idleNote.hidden = false;
        idleNote.textContent =
          "Consumer RUNNING mais inactif : rejeu terminé, en attente de nouveaux " +
          "messages Kafka. Les compteurs ci-dessous sont cumulés et n'évoluent plus.";
      } else if (d.consumer_status === "STOPPED" && lag === 0) {
        idleNote.hidden = false;
        idleNote.textContent =
          "Consumer arrêté, rejeu entièrement persisté (lag 0) : aucun message en " +
          "attente. Ce n'est pas une panne ; les compteurs ci-dessous sont définitifs.";
      } else {
        idleNote.hidden = true;
        idleNote.textContent = "";
      }
      if (commits != null) sm.prevCommits = commits;
    }

    sm.series.push({
      t: ts.toLocaleTimeString("fr-FR", { hour12: false }),
      batches: ck.commits ?? null,
      bytes: out.bytes ?? null,
      offset: kafka.total_end_offset ?? null,
    });
    if (sm.series.length > 240) sm.series.splice(0, sm.series.length - 240);
    smDrawChart();
  } catch (e) {
    smStatusBadge("UNKNOWN");
    $("sm-last-refresh").textContent = "actualisation : erreur — " + e.message;
  } finally {
    sm.loading = false;
  }
}

async function loadStreamingLogs() {
  const st = $("sm-logs-state");
  const tb = document.querySelector("#sm-logs tbody");
  stateMsg(st, true);
  try {
    const d = obj(await api("/api/streaming/recent-logs"));
    const recs = arr(d.records);
    if (d.ok === false) { stateMsg(st, false, d.error || "indisponible"); return; }
    $("sm-logs-age").textContent = d.last_ingest_at
      ? "dernier ingest : " + String(d.last_ingest_at).replace("T", " ").slice(0, 23)
      : "";
    if (!recs.length) {
      tb.innerHTML = "";
      stateMsg(st, false, null, true,
        "Aucun log dans la fenêtre récente — le consumer est en attente de nouveaux messages.");
      return;
    }
    stateMsg(st, false);
    tb.innerHTML = recs.map((r) => {
      const rr = obj(r);
      const kt = rr.kafka_timestamp ? String(rr.kafka_timestamp).replace("T", " ").slice(0, 23) : "–";
      return `<tr>
        <td>${esc(kt)}</td>
        <td>${lvlBadge(rr.level)}</td>
        <td>${esc(rr.component) || "–"}</td>
        <td>${rr.label && rr.label !== "-" ? `<span class="badge lbl">${esc(rr.label)}</span>` : `<span class="badge dim">-</span>`}</td>
        <td class="content-cell">${esc(String(rr.content || "").slice(0, 140))}</td>
      </tr>`;
    }).join("");
  } catch (e) {
    stateMsg(st, false, e.message);
  }
}

function startSmPolling() {
  if (sm.timer) return;
  loadStreaming().catch(() => {});
  loadStreamingLogs().catch(() => {});
  sm.timer = setInterval(() => loadStreaming().catch(() => {}), 8000);
  sm.logsTimer = setInterval(() => loadStreamingLogs().catch(() => {}), 30000);
}

function stopSmPolling() {
  if (sm.timer) { clearInterval(sm.timer); sm.timer = null; }
  if (sm.logsTimer) { clearInterval(sm.logsTimer); sm.logsTimer = null; }
}

/* ---------------- view switching ---------------- */

const loaders = {
  overview: loadOverview,
  analytics: loadAnalytics,
  explorer: loadExplorer,
  quality: loadQuality,
  streaming: loadStreaming,
};

function loadCurrentView() {
  return Promise.resolve(loaders[state.view]()).catch((e) => toast(e.message));
}

function switchView(name) {
  state.view = name;
  document.querySelectorAll(".nav-btn").forEach((b) => b.classList.toggle("active", b.dataset.view === name));
  document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === "view-" + name));
  // la barre de filtres n'agit ni sur le Streaming Monitor ni sur la vue IA
  document.body.classList.toggle("no-filterbar", name === "ia" || name === "streaming");
  if (name === "streaming") startSmPolling(); else stopSmPolling();
  // redraw after the view becomes visible (clientWidth > 0)
  requestAnimationFrame(() => loadCurrentView());
}

/* ---------------- wiring ---------------- */

document.querySelectorAll(".nav-btn").forEach((b) =>
  b.addEventListener("click", () => switchView(b.dataset.view)));

$("f-apply").addEventListener("click", applyFilters);
$("f-reset").addEventListener("click", resetFilters);
$("f-q").addEventListener("keydown", (e) => { if (e.key === "Enter") applyFilters(); });
$("f-node").addEventListener("keydown", (e) => { if (e.key === "Enter") applyFilters(); });
$("f-table").addEventListener("change", applyFilters);

/* Segmented toggle: data-<attr> value → state[stateKey], then reload. */
function toggleHandler(id, attr, stateKey, reload) {
  $(id).addEventListener("click", (e) => {
    const btn = e.target.closest("button");
    if (!btn || !btn.dataset[attr]) return;
    state[stateKey] = btn.dataset[attr];
    $(id).querySelectorAll("button").forEach((b) => {
      b.classList.toggle("active", b === btn);
      b.setAttribute("aria-pressed", b === btn);
    });
    reload();
  });
}
toggleHandler("ov-interval", "i", "ovInterval", loadCurrentView);
toggleHandler("an-interval", "i", "anInterval", loadAnalyticsVolume);
toggleHandler("an-split", "s", "anSplit", loadAnalyticsVolume);

document.querySelectorAll("[data-goto]").forEach((b) =>
  b.addEventListener("click", () => switchView(b.dataset.goto)));

$("sm-metric").addEventListener("click", (e) => {
  if (!e.target.dataset.m) return;
  sm.metric = e.target.dataset.m;
  document.querySelectorAll("#sm-metric button").forEach((b) =>
    b.classList.toggle("active", b === e.target));
  smDrawChart();
});

$("pg-prev").addEventListener("click", () => { if (state.page > 1) { state.page--; loadExplorer(); } });
$("pg-next").addEventListener("click", () => { state.page++; loadExplorer(); });
$("pg-size").addEventListener("change", () => { state.size = +$("pg-size").value; state.page = 1; loadExplorer(); });
$("ex-sort").addEventListener("change", () => { state.sort = $("ex-sort").value; state.page = 1; loadExplorer(); });
$("ex-dir").addEventListener("click", () => {
  state.dir = state.dir === "desc" ? "asc" : "desc";
  $("ex-dir").textContent = state.dir === "desc" ? "▼" : "▲";
  state.page = 1; loadExplorer();
});

$("modal-close").addEventListener("click", closeModal);
$("modal").addEventListener("click", (e) => { if (e.target.id === "modal") closeModal(); });
document.addEventListener("keydown", (e) => { if (e.key === "Escape" && !$("modal").hidden) closeModal(); });

/* Debounced resize: redraw charts only, no loops (canvas is not layout-sized). */
let resizeTimer = null;
window.addEventListener("resize", () => {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(() => {
    if (state.view === "overview") loadOverview().catch(() => {});
    else if (state.view === "analytics") loadAnalyticsVolume().catch(() => {});
    else if (state.view === "ia" && ia.tab === "anomalies") iaDrawChart();
  }, 200);
});

/* ---------------- init ---------------- */

(async function init() {
  await Promise.allSettled([loadMeta(), loadOptions(), loadHealth()]);
  syncFilterInputs();
  const h = (location.hash || "").slice(1);
  const [hv, ht, hd, hm] = h.split("/");
  if (hv === "ia") {
    window.__iaTab = ht;
    // lien direct : #ia/anomalies/AAAA-MM-JJ[/HH:MM]
    if (/^\d{4}-\d{2}-\d{2}$/.test(hd || "")) {
      ia.mode = "minutes"; ia.day = hd;
      if (/^\d{2}:\d{2}$/.test(hm || "")) window.__iaMinute = `${hd}T${hm}:00`;
    }
    switchView("ia");
  } else if (hv) {
    switchView(hv);
  } else {
    await loadOverview();
  }
})();

/* ---------------- IA view ---------------- */

const ia = { tab: "anomalies", mode: "days", day: null, days: null, points: [],
  threshold: null, famData: null, famLoaded: false };

const IA_ALERT_COLOR = { none: "#D7DCEF", fatal: "#E0604F", if: "#F2A93B", both: "#9B8AFB" };
const IA_ALERT_LABEL = { none: "—", fatal: "FATAL", if: "IF", both: "les deux" };

const IA_TABS = ["anomalies", "incidents", "families", "assistant", "eval"];

function loadIA() {
  if (window.__iaTab && IA_TABS.includes(window.__iaTab)) {
    ia.tab = window.__iaTab;
    window.__iaTab = null;
  }
  history.replaceState(null, "", "#ia/" + ia.tab +
    (ia.tab === "anomalies" && ia.mode === "minutes" && ia.day ? "/" + ia.day : ""));
  document.querySelectorAll(".ia-tab").forEach((b) =>
    b.classList.toggle("active", b.dataset.it === ia.tab));
  document.querySelectorAll(".ia-pane").forEach((p) =>
    p.hidden = p.id !== "ia-pane-" + ia.tab);
  return Promise.resolve(({ anomalies: iaLoadAnomalies, incidents: iaLoadIncidents,
     families: iaLoadFamilies, assistant: iaLoadAssistant,
     eval: iaLoadEval })[ia.tab]()).catch((e) => toast(e.message));
}

/* ---- passerelle IA → Explorateur ----
   Les fenêtres IA sont en UTC (epoch BGL) : le filtre porte sur l'epoch,
   les autres filtres sont retirés pour montrer toutes les lignes. */
function iaOpenLogs(startIso, endIso) {
  const ef = Math.floor(Date.parse(String(startIso).slice(0, 19) + "Z") / 1000);
  const et = Math.floor(Date.parse(String(endIso).slice(0, 19) + "Z") / 1000);
  if (!isFinite(ef) || !isFinite(et) || et <= ef) return;
  const table = state.filters.table;
  for (const k of Object.keys(state.filters)) state.filters[k] = "";
  state.filters.table = table;
  state.filters.efrom = String(ef);
  state.filters.eto = String(et);
  state.sort = "time"; state.dir = "asc";
  $("ex-sort").value = "time"; $("ex-dir").textContent = "▲";
  syncFilterInputs();
  renderChips();
  state.page = 1;
  switchView("explorer");
}
const plusMinutes = (iso, n) =>
  new Date(Date.parse(String(iso).slice(0, 19) + "Z") + n * 60000).toISOString().slice(0, 19);

/* ---- anomalies : frise par jour -> minutes d'un jour -> détail ---- */

const IA_DAY_MS = 86400000;

function iaDayKey(ms) { return new Date(ms).toISOString().slice(0, 10); }
function iaFmtDay(d) { const [y, m, j] = String(d).split("-"); return `${j}/${m}/${y}`; }
function iaScore(v) { return v == null ? "–" : Number(v).toFixed(2); }

async function iaLoadAnomalies() {
  if (ia.mode === "minutes" && ia.day) return iaOpenDay(ia.day);
  return iaLoadDays();
}

async function iaLoadDays() {
  ia.mode = "days"; ia.day = null;
  if (ia.tab === "anomalies") history.replaceState(null, "", "#ia/anomalies");
  iaSyncHeader();
  const params = {};
  const f = $("ia-from").value, t = $("ia-to").value;
  if (f) params.from = f;
  if (t) params.to = t;
  chartState("ia-chart", "loading");
  try {
    const d = obj(await api("/api/ia/daily", params));
    ia.days = arr(d.days);
    ia.threshold = d.threshold;
    iaDrawChart();
    if (!ia.days.length)
      chartState("ia-chart", "empty", "Aucune minute active sur cette période.");
  } catch (e) {
    chartState("ia-chart", "error", e.message, iaLoadDays);
  }
}

async function iaOpenDay(day) {
  ia.mode = "minutes"; ia.day = day;
  history.replaceState(null, "", "#ia/anomalies/" + day);
  iaSyncHeader();
  chartState("ia-chart", "loading");
  try {
    const d = obj(await api("/api/ia/minutes", { day }));
    ia.points = arr(d.points);
    if (d.threshold != null) ia.threshold = d.threshold;
    iaDrawChart();
    if (!ia.points.length)
      chartState("ia-chart", "empty", "Aucune minute active ce jour-là.");
    if (window.__iaMinute) { const m = window.__iaMinute; window.__iaMinute = null; iaShowMinute(m); }
  } catch (e) {
    chartState("ia-chart", "error", e.message, () => iaOpenDay(day));
  }
}

function iaBackToDays() {
  $("ia-minute-card").hidden = true;
  if (ia.days && ia.days.length) {
    ia.mode = "days"; ia.day = null;
    history.replaceState(null, "", "#ia/anomalies");
    iaSyncHeader();
    iaDrawChart();
  } else {
    iaLoadDays();
  }
}

function iaSyncHeader() {
  const minutes = ia.mode === "minutes";
  $("ia-back").hidden = !minutes;
  $("ia-chart-sub").textContent = minutes
    ? `— minutes actives du ${iaFmtDay(ia.day)} UTC (anomaly_score par minute)`
    : "— anomaly_score maximal par jour UTC (IsolationForest, expérimental)";
  $("ia-chart-hint").textContent = minutes
    ? "Cliquer sur une minute pour afficher son détail et le top 5 des templates."
    : "Cliquer sur un jour pour afficher ses minutes.";
}

/* Barres sur un axe temporel continu : jours (vue par défaut) ou
   minutes d'un jour (zoom). Axe Y à 2 décimales, ligne de seuil IF. */
function iaDrawChart() {
  const canvas = $("ia-chart");
  const m = chartCtx(canvas);
  if (!m) { requestAnimationFrame(iaDrawChart); return; }
  const { ctx, w, h } = m;
  ctx.clearRect(0, 0, w, h);
  const minutes = ia.mode === "minutes";
  const items = minutes
    ? ia.points.map((p) => ({ x: Date.parse(p.t + "Z"), score: p.score || 0, alert: p.alert, src: p }))
    : (ia.days || []).map((d) => ({ x: Date.parse(d.d + "T00:00:00Z"), score: d.max_score || 0, alert: d.alert, src: d }));
  if (!items.length) { chartState("ia-chart", "empty"); return; }
  chartState("ia-chart", null);

  const padL = 52, padR = 16, padT = 16, padB = 34;
  const iw = w - padL - padR, ih = h - padT - padB;
  const thr = ia.threshold;
  const top = Math.max(...items.map((i) => i.score), thr || 0, 0.01);
  const max = Math.ceil(top / 0.2 + 1e-9) * 0.2;  // graduations tous les 0,20

  // domaine X : 24 h du jour zoomé, ou du premier au dernier jour
  let x0, x1, unit;
  if (minutes) {
    x0 = Date.parse(ia.day + "T00:00:00Z"); x1 = x0 + IA_DAY_MS; unit = 60000;
  } else {
    x0 = Math.min(...items.map((i) => i.x)); x1 = Math.max(...items.map((i) => i.x)) + IA_DAY_MS; unit = IA_DAY_MS;
  }
  const nSlots = Math.max(1, Math.round((x1 - x0) / unit));
  const slot = iw / nSlots;
  const bw = Math.max(minutes ? 1.5 : 2, slot * (minutes ? 1 : 0.75));
  const px = (x) => padL + ((x - x0) / unit) * slot;
  const py = (v) => padT + ih - (v / max) * ih;

  // grille + axe Y (2 décimales)
  ctx.font = "10.5px Inter, Segoe UI, sans-serif";
  ctx.lineWidth = 1;
  const nTicks = Math.round(max / 0.2);
  for (let g = 0; g <= nTicks; g++) {
    const v = max * (1 - g / nTicks);
    const gy = py(v);
    ctx.strokeStyle = "#EDF0F8";
    ctx.beginPath(); ctx.moveTo(padL, gy); ctx.lineTo(w - padR, gy); ctx.stroke();
    ctx.fillStyle = "#67718F";
    ctx.fillText(v.toFixed(2).replace(".", ","), 10, gy + 3.5);
  }

  // axe X
  ctx.fillStyle = "#67718F";
  if (minutes) {
    for (let hh = 0; hh <= 24; hh += 3) {
      const x = padL + (hh * 60) * slot;
      ctx.fillText(String(hh).padStart(2, "0") + "h", Math.min(x - 8, w - padR - 20), h - 12);
    }
  } else {
    const step = Math.max(1, Math.ceil(nSlots / 10));
    for (let i = 0; i < nSlots; i += step) {
      const lbl = iaFmtDay(iaDayKey(x0 + i * unit)).slice(0, 5);
      ctx.fillText(lbl, padL + i * slot, h - 12);
    }
  }

  // barres
  items.forEach((it) => {
    const x = px(it.x) + (minutes ? 0 : (slot - bw) / 2);
    const y = py(it.score);
    ctx.fillStyle = IA_ALERT_COLOR[it.alert] || IA_ALERT_COLOR.none;
    ctx.fillRect(x, y, bw, Math.max(padT + ih - y, 1));
  });

  // seuil IF
  if (thr != null) {
    const ty = py(thr);
    ctx.save();
    ctx.strokeStyle = "#3B4766"; ctx.setLineDash([5, 4]); ctx.lineWidth = 1.2;
    ctx.beginPath(); ctx.moveTo(padL, ty); ctx.lineTo(w - padR, ty); ctx.stroke();
    ctx.restore();
  }
  $("ia-thr-label").textContent = thr != null
    ? `seuil IF (${iaScore(thr).replace(".", ",")})` : "seuil IF indisponible";

  // survol / clic : élément le plus proche dans un rayon de 6 px
  const pick = (e) => {
    const rect = canvas.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    let best = null, bd = Infinity;
    for (const it of items) {
      const cx = px(it.x) + (minutes ? bw / 2 : slot / 2);
      const dd = Math.abs(cx - mx);
      if (dd < bd) { bd = dd; best = it; }
    }
    return bd <= Math.max(6, slot / 2) ? best : null;
  };
  const tip = getTip(canvas);
  canvas.onmousemove = (e) => {
    const it = pick(e);
    if (!it) { tip.style.display = "none"; canvas.style.cursor = "default"; return; }
    const s = it.src;
    tip.style.display = "block";
    tip.style.left = Math.min(Math.max(px(it.x) - 60, 0), w - 220) + "px";
    tip.style.top = "8px";
    tip.innerHTML = minutes
      ? `<b>${esc(String(s.t).slice(0, 16).replace("T", " "))}</b><br>` +
        `score ${iaScore(s.score)} — ${IA_ALERT_LABEL[s.alert]}<br>${fmt(s.total)} lignes`
      : `<b>${esc(iaFmtDay(s.d))}</b><br>score max ${iaScore(s.max_score)} — ${IA_ALERT_LABEL[s.alert]}<br>` +
        `${fmt(s.minutes)} minutes actives, ${fmt(s.alert_minutes)} en alerte<br>${fmt(s.lines)} lignes`;
    canvas.style.cursor = "pointer";
  };
  canvas.onclick = (e) => {
    const it = pick(e);
    if (!it) return;
    tip.style.display = "none";
    if (minutes) iaShowMinute(it.src.t);
    else { $("ia-minute-card").hidden = true; iaOpenDay(it.src.d); }
  };
  canvas.onmouseleave = () => { tip.style.display = "none"; };
}

async function iaShowMinute(ts) {
  const card = $("ia-minute-card");
  card.hidden = false;
  $("ia-minute-ts").textContent = String(ts).slice(0, 16).replace("T", " ") + " UTC";
  $("ia-minute-info").innerHTML =
    `<div class="state show"><div class="spinner"></div>Chargement…</div>`;
  const tb = document.querySelector("#ia-minute-tpl tbody");
  tb.innerHTML = "";
  try {
    const d = obj(await api("/api/ia/minute", { ts }));
    const alertBadge = {
      fatal: `<span class="badge err">règle FATAL</span>`,
      if: `<span class="badge warn">IF seule</span>`,
      both: `<span class="badge lbl">les deux</span>`,
      none: `<span class="badge dim">aucune</span>`,
    }[d.alert] || "";
    $("ia-minute-info").innerHTML = [
      `<div class="qrow"><span class="k">Alerte</span><span class="v">${alertBadge}</span></div>`,
      `<div class="qrow"><span class="k">Total lignes</span><span class="v">${fmt(d.total)}</span></div>`,
      `<div class="qrow"><span class="k">Part FATAL</span><span class="v">${rateStr((d.fatal_part || 0) * 100)}</span></div>`,
      `<div class="qrow"><span class="k">Part ERROR</span><span class="v">${rateStr((d.error_part || 0) * 100)}</span></div>`,
      `<div class="qrow"><span class="k">anomaly_score</span><span class="v">${fmtDec(d.anomaly_score, 4)}` +
        (d.threshold != null ? ` <span class="muted">(seuil ${fmtDec(d.threshold, 4)})</span>` : "") + `</span></div>`,
      `<div class="qrow"><span class="k">Split</span><span class="v">${esc(d.split || "–")}</span></div>`,
      `<div class="qrow"><span class="k">Événement étiqueté</span><span class="v">${d.has_label_event ? "oui" : "non"}</span></div>`,
    ].join("");
    $("ia-minute-logs").onclick = () => iaOpenLogs(d.window_start, plusMinutes(d.window_start, 1));
    const tpls = arr(d.top_templates);
    tb.innerHTML = tpls.length ? tpls.map((t) => {
      const tt = obj(t);
      return `<tr><td class="content-cell">${esc(tt.template)}</td>` +
        `<td>${esc(tt.component)}</td><td>${fmt(tt.cnt)}</td>` +
        `<td>${esc(tt.family || "–")}</td></tr>`;
    }).join("") : `<tr><td colspan="4" class="empty-note">Aucun template pour cette minute.</td></tr>`;
    card.scrollIntoView({ behavior: "smooth", block: "nearest" });
  } catch (e) {
    $("ia-minute-info").innerHTML =
      `<div class="state show error">Erreur : ${esc(e.message)}</div>`;
  }
}

/* ---- incidents ---- */

async function iaLoadIncidents() {
  const st = $("ia-inc-state");
  const tb = document.querySelector("#ia-inc-table tbody");
  stateMsg(st, true);
  tb.innerHTML = "";
  try {
    const d = obj(await api("/api/ia/incidents"));
    const inc = arr(d.incidents);
    if (!inc.length) { stateMsg(st, false, null, true, "Aucun incident."); return; }
    stateMsg(st, false);
    const srcBadge = { fatal: `<span class="badge err">règle FATAL</span>`,
                       if: `<span class="badge warn">IF seule</span>`,
                       both: `<span class="badge lbl">les deux</span>` };
    tb.innerHTML = inc.map((i) => {
      const ii = obj(i);
      return `<tr><td>${esc(String(ii.start || "").slice(0, 19).replace("T", " "))}</td>` +
        `<td>${esc(String(ii.end || "").slice(0, 19).replace("T", " "))}</td>` +
        `<td>${fmt(ii.minutes)}</td><td>${fmt(ii.total_lines)}</td>` +
        `<td>${srcBadge[ii.source] || esc(ii.source)}</td>` +
        `<td>${esc(ii.dominant_family || "–")}</td>` +
        `<td><button class="link-btn" data-s="${esc(ii.start)}" data-e="${esc(ii.end)}">Voir les logs</button></td></tr>`;
    }).join("");
    tb.querySelectorAll("button[data-s]").forEach((b) => b.addEventListener("click", () =>
      iaOpenLogs(b.dataset.s, plusMinutes(b.dataset.e, 1))));
  } catch (e) { stateMsg(st, false, e.message); }
}

/* ---- explorateur familles ---- */

async function iaLoadFamilies() {
  const st = $("ia-fam-state");
  const tree = $("ia-fam-tree");
  if (!ia.famLoaded) {
    stateMsg(st, true);
    tree.innerHTML = "";
    try {
      const d = obj(await api("/api/ia/families"));
      ia.famData = arr(d.families);
      ia.famLoaded = true;
      $("ia-fam-count").textContent =
        `— ${ia.famData.length} familles, ` +
        `${ia.famData.reduce((a, f) => a + (f.n_templates || 0), 0)} templates`;
    } catch (e) {
      stateMsg(st, false, e.message);
      return;
    }
  }
  stateMsg(st, false);
  iaRenderFamilies($("ia-fam-q").value.trim().toLowerCase());
}

function iaRenderFamilies(q) {
  const tree = $("ia-fam-tree");
  const fams = ia.famData || [];
  const html = [];
  for (const f of fams) {
    const fo = obj(f);
    const famName = (fo.family_name || "").toLowerCase();
    const famLabel = (fo.family_label || "").toLowerCase();
    const clusters = arr(fo.clusters).map((c) => {
      const co = obj(c);
      const all = arr(co.templates);
      const tpls = all.filter((t) => {
        if (!q) return true;
        const tt = obj(t);
        return (tt.template || "").toLowerCase().includes(q) ||
               famName.includes(q) || famLabel.includes(q) ||
               (co.top_terms || "").toLowerCase().includes(q);
      });
      if (q && !tpls.length &&
          !(famName.includes(q) || famLabel.includes(q))) return "";
      const shown = q ? tpls : all;
      const rows = shown.map((t) => {
        const tt = obj(t);
        const lab = tt.labeled_cnt
          ? pctStr(tt.labeled_cnt, tt.cnt) : "–";
        const frag = templateFragment(tt.template);
        return `<tr><td class="content-cell">${esc(tt.template)}</td>` +
          `<td>${esc(tt.component)}</td><td>${fmt(tt.cnt)}</td>` +
          `<td>${esc(tt.top_label || "–")}</td><td>${lab}</td>` +
          `<td>${frag ? `<button class="link-btn" data-frag="${esc(frag)}" title="Recherche textuelle « ${esc(frag)} » dans l'Explorateur (approchée : peut inclure d'autres messages contenant ce texte)">Logs</button>` : "–"}</td></tr>`;
      }).join("");
      return `<details class="ia-cluster"><summary>` +
        `cluster ${esc(co.cluster_id)} — ${esc(co.top_terms || "")} ` +
        `<span class="muted">(${all.length} templates)</span></summary>` +
        `<table><thead><tr><th>Template</th><th>Composant</th>` +
        `<th>Lignes</th><th>Label</th><th>% étiqueté</th><th></th></tr></thead>` +
        `<tbody>${rows}</tbody></table></details>`;
    }).filter(Boolean).join("");
    if (q && !clusters) continue;
    html.push(`<details class="ia-family" open>` +
      `<summary><b>${esc(fo.family_name || "")}</b> ` +
      `<span class="muted">${fmt(fo.total_cnt)} lignes — ` +
      `${fo.n_templates} templates</span></summary>` +
      `<div class="ia-family-desc muted">${esc(fo.family_label || "")}</div>` +
      clusters + `</details>`);
  }
  tree.innerHTML = html.join("") ||
    `<div class="empty-note">Aucun résultat pour « ${esc(q)} ».</div>`;
  tree.querySelectorAll("button[data-frag]").forEach((b) => b.addEventListener("click", (e) => {
    e.preventDefault();
    const table = state.filters.table;
    for (const k of Object.keys(state.filters)) state.filters[k] = "";
    state.filters.table = table;
    state.filters.q = b.dataset.frag;
    filterAndGoExplorer(() => {});
  }));
}

/* Plus long fragment littéral d'un template Drain3 (sans <*>, <NUM>…),
   utilisé comme recherche textuelle vers l'Explorateur. */
function templateFragment(tpl) {
  const parts = String(tpl || "").split(/<[^>]*>/).map((p) => p.trim())
    .filter((p) => p.length >= 4);
  parts.sort((a, b) => b.length - a.length);
  return parts.length ? parts[0].slice(0, 80) : "";
}

/* ---- assistant ---- */

async function iaAsk() {
  const q = $("ia-q").value.trim();
  if (!q) return;
  const btn = $("ia-ask");
  const box = $("ia-answer");
  btn.disabled = true;
  box.hidden = false;
  box.innerHTML = `<div class="state show"><div class="spinner"></div>` +
    `Question en cours — retrieval + SQL + réponse (peut prendre ~30 s)…</div>`;
  try {
    const r = await fetch("/api/assistant", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question: q }),
    });
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || ("HTTP " + r.status));
    const badge = d.verified
      ? `<span class="badge run">vérifié</span>`
      : `<span class="badge err">non vérifié</span>`;
    box.innerHTML =
      `<div class="ia-answer-text">${esc(d.answer || "")}</div>` +
      `<div class="ia-answer-meta">${badge} ` +
      `<span class="muted">${esc(d.elapsed_s)} s — modèle ${esc(d.model || "?")}</span></div>` +
      (d.sql ? `<div class="ia-sql"><span class="muted">SQL exécuté :</span><br>` +
        `<code>${esc(d.sql)}</code></div>` : "") +
      (d.sql_error ? `<div class="state show error">${esc(d.sql_error)}</div>` : "");
  } catch (e) {
    const msg = /429|rate.?limit/i.test(e.message)
      ? "Limite de requêtes Groq atteinte — réessayez dans quelques instants."
      : "Erreur : " + e.message;
    box.innerHTML = `<div class="state show error">${esc(msg)}</div>`;
  } finally {
    btn.disabled = false;
  }
}

function iaLoadAssistant() { /* rien à charger avant la question */ }

/* ---- évaluation ---- */

async function iaLoadEval() {
  const cards = $("ia-eval-cards");
  cards.innerHTML = `<div class="card"><div class="state show">` +
    `<div class="spinner"></div>Chargement des métriques…</div></div>`;
  try {
    const d = obj(await api("/api/ia/eval"));
    const html = [];
    const an = obj(d.anomaly);
    if (Object.keys(an).length) {
      const ifm = obj(an.isolation_forest);
      const te = obj(ifm.test_metrics || ifm);
      const hyb = obj(an.hybrid);
      const cfg = obj(an.config);
      const bl = obj(an.baselines);
      const blFatal = obj(bl.fatal_ratio_gt_0);
      html.push(`<div class="card"><h2>IsolationForest <span class="muted">— expérimental</span></h2>
        <div class="qrow"><span class="k">Précision (test)</span><span class="v">${fmtPct(te.precision)}</span></div>
        <div class="qrow"><span class="k">Rappel (test)</span><span class="v">${fmtPct(te.recall)}</span></div>
        <div class="qrow"><span class="k">F1 (test)</span><span class="v">${fmtPct(te.f1)}</span></div>
        <div class="qrow"><span class="k">ROC-AUC</span><span class="v">${fmtNum(te.roc_auc)}</span></div>
        <div class="qrow"><span class="k">PR-AUC</span><span class="v">${fmtNum(te.pr_auc)}</span></div>
        <div class="qrow"><span class="k">P@50 / P@100</span><span class="v">${fmtPct(te.precision_at_50)} / ${fmtPct(te.precision_at_100)}</span></div>
        <div class="qrow"><span class="k">Seuil F1 (validation)</span><span class="v">${fmtNum(cfg.threshold)}</span></div>
        <div class="qrow"><span class="k">Hybride F1</span><span class="v">${fmtPct(hyb.f1)}</span></div>
        <div class="qrow"><span class="k">Baseline fatal_ratio F1</span><span class="v">${fmtPct(blFatal.f1)}</span></div>
        <div class="muted" style="margin-top:8px">Vérité terrain = labels BGL (bruités) — pas une validation production.</div></div>`);
    }
    const cl = obj(d.clustering);
    if (Object.keys(cl).length) {
      const le = obj(cl.labeled_eval);
      html.push(`<div class="card"><h2>Templates &amp; clusters <span class="muted">— Drain3 + KMeans</span></h2>
        <div class="qrow"><span class="k">Templates</span><span class="v">${fmt(cl.n_templates)}</span></div>
        <div class="qrow"><span class="k">k retenu / silhouette</span><span class="v">${fmt(cl.k_selected)} / ${fmtNum(cl.silhouette)}</span></div>
        <div class="qrow"><span class="k">Pureté (lignes étiquetées)</span><span class="v">${fmtPct(le.purity_weighted)}</span></div>
        <div class="qrow"><span class="k">NMI</span><span class="v">${fmtNum(le.nmi)}</span></div></div>`);
    }
    const ae = obj(d.assistant_eval);
    const ah = obj(d.assistant_holdout);
    if (Object.keys(ae).length || Object.keys(ah).length) {
      html.push(`<div class="card"><h2>Assistant <span class="muted">— évaluation réelle</span></h2>
        <div class="qrow"><span class="k">Exactitude (jeu initial)</span><span class="v">${fmtPct(ae.exact_accuracy)}</span></div>
        <div class="qrow"><span class="k">Non vérifiées</span><span class="v">${fmt(ae.unverified_count)}</span></div>
        <div class="qrow"><span class="k">Holdout — exactitude moyenne</span><span class="v">${fmtPct(ah.mean_exact_accuracy)}</span></div>
        <div class="qrow"><span class="k">Holdout — 3/3 justes</span><span class="v">${fmt(ah.questions_exact_3of3)} / ${fmt(ah.n_questions)}</span></div>
        <div class="qrow"><span class="k">Holdout — non vérifiées</span><span class="v">${fmt(ah.unverified_answers)} / ${fmt((ah.n_questions || 0) * (ah.reps || 1))}</span></div></div>`);
    }
    cards.innerHTML = html.join("") ||
      `<div class="card"><div class="empty-note">Aucune métrique disponible.</div></div>`;
  } catch (e) {
    cards.innerHTML = `<div class="card"><div class="state show error">` +
      `Erreur : ${esc(e.message)}</div></div>`;
  }
}

function fmtPct(v) {
  if (v == null) return "–";
  return (Number(v) * 100).toLocaleString("fr-FR",
    { maximumFractionDigits: 4 }) + " %";
}
function fmtNum(v) {
  if (v == null) return "–";
  return Number(v).toLocaleString("fr-FR", { maximumFractionDigits: 4 });
}

/* ---- wiring ---- */

document.querySelectorAll(".ia-tab").forEach((b) =>
  b.addEventListener("click", () => { ia.tab = b.dataset.it; loadIA(); }));
$("ia-apply").addEventListener("click", () => { $("ia-minute-card").hidden = true; iaLoadDays(); });
$("ia-back").addEventListener("click", iaBackToDays);
$("ia-inc-reload").addEventListener("click", iaLoadIncidents);
$("ia-fam-q").addEventListener("input", () =>
  iaRenderFamilies($("ia-fam-q").value.trim().toLowerCase()));
$("ia-ask").addEventListener("click", iaAsk);
$("ia-q").addEventListener("keydown", (e) => { if (e.key === "Enter") iaAsk(); });
loaders.ia = loadIA;
