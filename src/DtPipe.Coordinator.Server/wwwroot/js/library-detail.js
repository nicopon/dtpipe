// A library pipeline's page: unified read-only Studio canvas with node/runner placement envelopes,
// edge protection and row-count overlays, contextual inspector (brick modes, SQL, transformers, on-demand preview),
// and tabbed lower panels for launch parameters, recent runs, cursors, YAML/fragments, and versions.
import { $, ROWS_CROSSED_HINT, api, apiPage, causeKindChip, causeLine, csvTable, cursorOrigin, cursorProblems, cursorQuery, deploymentOf, duration, esc, fmt, info, isActive, lastRunOf, nodeColor, plural, rowsCrossed, runHref, runStateLabel, store, tagOf, toast, valuesLine } from "./core.js";
import { crumbs } from "./crumbs.js";
import { CARD_H, CARD_W, autoLayoutSteps, renderGraphCanvas, renderTransformerChain } from "./pipeline-canvas.js";
import { deploymentChip, statusChip } from "./pipeline-status.js";
import { drawLanes, edgeProtectionMark, fragmentJobs, legendFor, planProblems } from "./placement.js";

let host = null;
let id = null;
let doc = null;
let plan = null;
let design = null;       // DesignModel decomposed by the server from doc.yaml
let armable = false;
let runner = null;
let edgeProtections = [];
let missingFlows = [];
let brickOfUnit = {};
let offers = {};
let draft = {};
let busy = false;
let journaled = null;
let journalError = "";
let cursors = null;
let cursorError = "";
let cursorReads = 0;
let cursorDraft = {};
let launchValues = {};
let asking = 0;
let commits = null;
let versionsError = "";
let shown = null;
let reading = 0;
let showing = 0;
let reads = 0;
let visit = 0;
let planTimer = null;

// Canvas & inspector state
let selectedAlias = null;
let zoomStep = null;
let selectedTransformerIdx = 0;
let canvasScale = 1;
let cachedLayout = null;
let cachedLayoutKey = "";
let lowerTab = "";
let brickPreview = { key: "", loading: false, html: "" };
let previewSeq = 0;
let keyHandler = null;

export function mount(el, params) {
  host = el;
  id = params[0];
  reads++; visit++;
  clearTimeout(planTimer);
  busy = false;
  doc = null; plan = null; design = null; edgeProtections = []; missingFlows = [];
  draft = {}; taken = sorted(draft);
  journaled = null; journalError = "";
  cursors = null; cursorError = ""; cursorDraft = {}; launchValues = {};
  commits = null; versionsError = ""; shown = null;
  selectedAlias = null; zoomStep = null; selectedTransformerIdx = 0; canvasScale = 1;
  cachedLayout = null; cachedLayoutKey = ""; lowerTab = "";
  brickPreview = { key: "", loading: false, html: "" };
  previewSeq++;
  host.addEventListener("click", onClick);
  host.addEventListener("dblclick", onDblClick);
  host.addEventListener("change", onChange);
  host.addEventListener("input", onInput);
  keyHandler = (e) => {
    if (!host?.isConnected) return;
    if (e.key === "Escape" && zoomStep) {
      zoomStep = null;
      render();
      return;
    }
    if ((e.key === "Enter" || e.key === " ") && host.contains(e.target)) {
      if (e.target.matches?.(".dcard")) {
        e.preventDefault();
        selectedAlias = e.target.dataset.alias;
        render();
      } else if (e.target.matches?.(".chain-item")) {
        e.preventDefault();
        selectedTransformerIdx = Number(e.target.dataset.t);
        render();
      }
    }
  };
  document.addEventListener("keydown", keyHandler);
  load();
  loadRecent();
  loadCursors();
}

export function leave() {
  reads++; asking++; reading++; showing++; cursorReads++; visit++; previewSeq++;
  clearTimeout(planTimer);
  if (keyHandler) document.removeEventListener("keydown", keyHandler);
  keyHandler = null;
  host = null;
}

export function update(kind) {
  if (kind === "library") load();
  else if (kind === "rights" && doc) loadPlan(id, reads).then((kept) => kept && render(), (e) => toast(e.message));
  else if (kind === "journal") { loadRecent(); loadCursors(); }
  else if (kind === "cursors") loadCursors();
  else if (kind === "nodes") { render(); if (doc) readPlanSoon(); }
  else if (["deployments", "runs", "all", "health"].includes(kind)) render();
}

const PLAN_DELAY = 300;
function readPlanSoon() {
  clearTimeout(planTimer);
  planTimer = setTimeout(() => {
    if (host && doc) loadPlan(id, reads).then((kept) => kept && render(), (e) => toast(e.message));
  }, PLAN_DELAY);
}

async function load() {
  const pipeline = id;
  const mine = ++reads;
  try {
    const read = await api(`/api/library/${encodeURIComponent(pipeline)}`);
    if (mine !== reads) return;
    doc = read;
    if (!(await loadPlan(pipeline, mine))) return;
    takeBindings();
  } catch (e) {
    if (mine === reads && host) host.innerHTML = `<p class="mismatch">${esc(e.message)}</p>`;
    return;
  }
  if (lowerTab === "versions") await readCommits(++reading);
  if (mine === reads) render();
}

async function loadPlan(pipeline, mine) {
  if (mine !== reads) return false;
  clearTimeout(planTimer);
  let answer;
  try {
    answer = await api(`/api/library/${encodeURIComponent(pipeline)}/plan`);
  } catch (e) {
    if (mine !== reads) return false;
    throw e;
  }
  if (mine !== reads) return false;
  plan = answer.plan;
  design = answer.design || null;
  armable = !!answer.armable;
  runner = answer.runner;
  edgeProtections = Array.isArray(answer.edgeProtections) ? answer.edgeProtections : [];
  missingFlows = Array.isArray(answer.missingFlows) ? answer.missingFlows : [];
  brickOfUnit = answer.bricks || {};
  offers = answer.offers || {};
  return true;
}

const MODES = [
  ["strict", "Branch must match the checked brick exactly"],
  ["contract", "Brick may change if its schema stays the same"],
  ["compatible", "Brick may change if consumers still work"],
  ["tolerant", "Brick may change freely"],
];
// A binding the library holds without a mode is strict: the default of a new binding is written there when it is born.
const draftOf = (bindings) => Object.fromEntries(Object.entries(bindings || {}).map(([alias, b]) => [alias, { node: b.node, mode: b.mode || "strict" }]));
const sorted = (o) => JSON.stringify(Object.entries(o).filter(([, v]) => v?.node).map(([a, v]) => [a, v.node, v.mode]).sort(([a], [b]) => (a < b ? -1 : 1)));
const bindingsDirty = () => sorted(draft) !== sorted(draftOf(doc.bindings));

let taken = sorted({});
function takeBindings() {
  const server = draftOf(doc.bindings);
  if (sorted(draft) === taken) draft = server;
  taken = sorted(server);
}

function bindingOf(alias, { node, mode }) {
  const kept = doc.bindings?.[alias];
  const brick = mode !== "strict" && kept?.node === node ? kept.brick : undefined;
  return { node, mode, ...(brick ? { brick } : {}) };
}

function modeControl(alias) {
  if (!offers[alias]) return "";
  const mode = draft[alias]?.mode || "strict";
  const kept = doc.bindings?.[alias]?.mode || "strict";
  const pin = doc.bindings?.[alias]?.pin;
  const why = MODES.find(([m]) => m === mode)[1];
  const title = `${why}. ${pin ? `Checked at brick ${pin.version.slice(0, 12)}.` : "No check has pinned this brick yet."}`;
  const options = MODES.map(([m, hint]) => `<option value="${m}" title="${esc(hint)}" ${m === mode ? "selected" : ""}>${m}</option>`).join("");
  const problems = (doc.bindingProblems || []).filter((p) => p.alias === alias).map((p) => `<div class="mismatch">${esc(p.message)}</div>`).join("");
  return `<div class="unit-mode ${mode !== kept ? "changed" : ""}"><label>mode <select data-needs="designer" data-mode-alias="${esc(alias)}" title="${esc(title)}" ${busy ? "disabled" : ""}>${options}</select></label>${problems}</div>`;
}

function strayBindings() {
  const stray = Object.keys(draft).filter((a) => !offers[a]).sort();
  if (!stray.length) return "";
  const problems = doc.bindingProblems || [];
  const rows = stray.map((a) => `<li><span class="mono">${esc(a)}</span> binding kept for no brick branch of the job. ${problems.filter((p) => p.alias === a).map((p) => esc(p.message)).join(" ")}
    <button class="small ghost" data-needs="designer" data-drop="${esc(a)}" ${busy ? "disabled" : ""}>Remove</button></li>`).join("");
  return `<ul class="msgs">${rows}</ul>`;
}

function onChange(e) {
  const alias = e.target?.dataset?.modeAlias;
  if (alias === undefined || !offers[alias]) return;
  const mode = e.target.value;
  // Every choice is written, strict too: a binding sent without its mode takes the one the coordinator gives.
  draft[alias] = { node: offers[alias][0], mode };
  render();
}

// ------------------------------------------------------------------ canvas & inspector

function isRunnerFragment(f) {
  if (!f) return false;
  if (runner && f.node === runner) return true;
  const node = store.nodes.find((x) => x.name === f.node);
  return node?.role === "Runner";
}

function ensureLayout(steps, fragOfStep) {
  const key = JSON.stringify(steps.map((s) => [s.alias, s.from || [], s.ref || [], fragOfStep.get(s.alias)?.name || ""]));
  if (cachedLayout && cachedLayoutKey === key) return cachedLayout;
  cachedLayoutKey = key;
  cachedLayout = autoLayoutSteps(steps, { groupKey: (s) => fragOfStep.get(s.alias)?.name || "" });
  return cachedLayout;
}

function stepToFragmentMap() {
  const unitToFrag = new Map();
  for (const f of plan.fragments || []) {
    for (const u of f.units || []) unitToFrag.set(u, f);
  }
  const map = new Map();
  for (const s of design?.steps || []) {
    // Source/sink bricks keep their own alias as unit id; chained local steps belong to their branch or runner fragment.
    let frag = unitToFrag.get(s.alias);
    if (!frag && s.brick) {
      const nodeName = s.brick.split("/")[0];
      frag = (plan.fragments || []).find((f) => f.node === nodeName);
    }
    if (!frag && !s.brick) {
      frag = (plan.fragments || []).find(isRunnerFragment);
    }
    if (frag) map.set(s.alias, frag);
  }
  return map;
}

function computeEnvelopes(steps, layout, fragOfStep) {
  const grouped = new Map();
  for (const s of steps) {
    const f = fragOfStep.get(s.alias);
    if (!f) continue;
    if (!grouped.has(f.name)) grouped.set(f.name, { frag: f, steps: [] });
    grouped.get(f.name).steps.push(s);
  }
  const out = [];
  for (const { frag, steps: members } of grouped.values()) {
    let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
    for (const s of members) {
      const pos = layout[s.alias];
      if (!pos) continue;
      minX = Math.min(minX, pos.x);
      minY = Math.min(minY, pos.y);
      maxX = Math.max(maxX, pos.x + CARD_W);
      maxY = Math.max(maxY, pos.y + CARD_H);
    }
    if (!Number.isFinite(minX)) continue;
    const isRunner = isRunnerFragment(frag);
    out.push({
      x: minX - 18,
      y: minY - 30,
      w: maxX - minX + 36,
      h: maxY - minY + 46,
      label: isRunner ? `runner · ${frag.node}` : frag.node,
      sub: frag.groups.join(" + "),
      color: nodeColor(frag.node),
      runner: isRunner,
      title: `Fragment ${frag.name}`,
    });
  }
  return out;
}

function describeDesignCard(step, fragOfStep) {
  const brick = step.brick ? store.bricks.find((b) => b.key === step.brick) : null;
  const frag = fragOfStep.get(step.alias);
  let subtitle = "";
  if (brick) subtitle = `${brick.title || brick.id} · ${brick.node}`;
  else if (step.brick) subtitle = step.brick;
  else if (step.kind === "sql") subtitle = (step.query || "").replace(/\s+/g, " ").slice(0, 60);
  else if (step.kind === "transform") subtitle = step.transformers?.length ? step.transformers.map((t) => t.type).join(" → ") : "passes rows through";
  else if (step.kind === "merge") subtitle = `UNION ALL of ${plural((step.from || []).length, "input")}`;
  else subtitle = "branch, as written";

  const hasOffer = !!offers[step.alias];
  const mode = hasOffer ? (draft[step.alias]?.mode || "strict") : null;
  const kept = hasOffer ? (doc.bindings?.[step.alias]?.mode || "strict") : null;
  const hasProblems = (doc.bindingProblems || []).some((p) => p.alias === step.alias);

  return {
    subtitle,
    branch: frag ? `on ${frag.node}` : "",
    brick,
    color: frag ? nodeColor(frag.node) : null,
    modeChip: mode,
    modeDirty: hasOffer && mode !== kept,
    runnerRefusal: hasProblems ? "Binding has a problem" : null,
  };
}

function edgeOverlayBuilder(fragOfStep, run, running, runMatches) {
  const counts = runMatches ? (run?.result?.edgeCounts || []) : [];
  const protByPair = new Map();
  for (const j of edgeProtections || []) {
    if (j) protByPair.set(`${j.producerFragment}|${j.consumerFragment}`, j);
  }
  return (fromAlias, toAlias) => {
    const fa = fragOfStep.get(fromAlias);
    const fb = fragOfStep.get(toAlias);
    if (!fa || !fb || fa.name === fb.name) return null;
    const planEdge = (plan.edges || []).find((e) => e.producerFragment === fa.name && e.producerAlias === fromAlias && e.consumerFragment === fb.name)
      || (plan.edges || []).find((e) => e.producerFragment === fa.name && e.consumerFragment === fb.name);
    if (!planEdge) return null;
    if (!planEdge.allowed) {
      return { cls: "forbidden", badge: "refused", badgeTone: "bad", title: "Refused by the flow matrix" };
    }
    const mark = edgeProtectionMark(protByPair.get(`${fa.name}|${fb.name}`));
    if (mark?.kind === "broken") {
      return { cls: "broken", badge: mark.word, badgeTone: "bad", title: mark.title };
    }
    const c = counts.find((x) => x.producerFragment === fa.name && x.producerAlias === fromAlias && x.consumerFragment === fb.name)
      || counts.find((x) => x.producerFragment === fa.name && x.consumerFragment === fb.name);
    const countText = c ? `${fmt(c.sent)} → ${fmt(c.received)}` : "";
    const protLabel = mark ? (mark.kind === "sealed" ? `🔒 ${countText || mark.word}` : (countText ? `${mark.word} · ${countText}` : mark.word)) : countText;
    const title = [mark?.title || "", countText ? `Last run: ${countText}` : ""].filter(Boolean).join(" · ");
    return {
      cls: `network${running ? " flowing" : ""}`,
      badge: protLabel || null,
      badgeTone: c ? (c.sent === c.received ? "ok" : "bad") : "",
      title: title || "Network edge between nodes",
    };
  };
}

function applyCanvasScale() {
  const inner = $("p-inner");
  if (!inner) return;
  inner.style.transform = canvasScale === 1 ? "" : `scale(${canvasScale})`;
  inner.style.minWidth = canvasScale === 1 ? "" : `${100 / canvasScale}%`;
  inner.style.minHeight = canvasScale === 1 ? "" : `${100 / canvasScale}%`;
  const val = $("p-scale-val");
  if (val) val.textContent = `${Math.round(canvasScale * 100)}%`;
}

function fitPipelineCanvas() {
  const canvas = $("p-canvas");
  if (!canvas || !design?.steps?.length) return;
  const layout = ensureLayout(design.steps, stepToFragmentMap());
  let right = 0, bottom = 0;
  for (const s of design.steps) {
    const pos = layout[s.alias];
    if (!pos) continue;
    right = Math.max(right, pos.x + CARD_W + 40);
    bottom = Math.max(bottom, pos.y + CARD_H + 40);
  }
  if (!right) { canvasScale = 1; applyCanvasScale(); return; }
  canvasScale = Math.max(0.45, Math.min(1, canvas.clientWidth / right, canvas.clientHeight / bottom));
  applyCanvasScale();
}

function renderInspector() {
  if (!design?.steps?.length) {
    return `<div class="pipe-insp-body"><p class="hint">Placement view only: this job did not decompose into cards.</p>${strayBindings()}</div>`;
  }
  if (zoomStep) {
    const step = design.steps.find((s) => s.alias === zoomStep);
    const t = step?.transformers?.[selectedTransformerIdx];
    return `
      <div class="pipe-insp-body">
        <div class="card-head"><h3>${t ? `Transformer ${selectedTransformerIdx + 1}: <code>${esc(t.type)}</code>` : "Transformers"}</h3><span class="chip">read only</span></div>
        ${t ? `
          ${t.mappings ? `<h4>Mappings</h4><pre>${esc(JSON.stringify(t.mappings, null, 2))}</pre>` : ""}
          ${t.options && Object.keys(t.options).length ? `<h4>Options</h4><pre>${esc(JSON.stringify(t.options, null, 2))}</pre>` : ""}
        ` : `<p class="hint">Select a transformer in the chain to inspect it.</p>`}
      </div>`;
  }

  const step = selectedAlias ? design.steps.find((s) => s.alias === selectedAlias) : null;
  if (!step) {
    return `
      <div class="pipe-insp-body">
        <div class="card-head"><h3>Pipeline</h3><span class="chip">read only</span></div>
        <div class="kv"><span class="hint">steps</span><span>${design.steps.length}</span></div>
        <div class="kv"><span class="hint">commit</span><code>${esc((doc.commit || "").slice(0, 8))}</code></div>
        <div class="kv"><span class="hint">runner</span><span>${esc(runner || "auto at launch")}</span></div>
        ${design.header ? `<h4>Comments</h4><pre class="wrap">${esc(design.header)}</pre>` : ""}
        ${strayBindings()}
        <p class="hint">Select a card to inspect its binding mode, query, transformers or preview rows.</p>
      </div>`;
  }

  const frag = stepToFragmentMap().get(step.alias);
  const brick = step.brick ? store.bricks.find((b) => b.key === step.brick) : null;
  const inputs = [...(step.from || []).map((a) => `<code>${esc(a)}</code>`), ...(step.ref || []).map((a) => `<code>${esc(a)}</code> <span class="chip">ref</span>`)];

  if (step.brick || offers[step.alias]) {
    const [nodeName, brickId] = (step.brick || `${offers[step.alias]?.[0] || ""}/`).split("/");
    const pin = doc.bindings?.[step.alias]?.pin;
    const params = brick?.parameters ?? [];
    const pv = brickPreview.key === step.brick ? brickPreview : null;
    return `
      <div class="pipe-insp-body">
        <div class="card-head"><h3><code>${esc(step.alias)}</code></h3><span class="chip">${esc(step.kind)} brick</span></div>
        <div class="kv"><span class="hint">node</span><span style="color:${nodeColor(nodeName)}" class="strong">${esc(nodeName)}</span></div>
        ${step.brick ? `<div class="kv"><span class="hint">brick</span><a class="mono" href="#/nodes/${encodeURIComponent(nodeName)}/${encodeURIComponent(brickId)}">${esc(step.brick)}</a></div>` : ""}
        ${frag ? `<div class="kv"><span class="hint">fragment</span><code class="mono">${esc(frag.name)}</code></div>` : ""}
        ${pin?.version ? `<div class="kv"><span class="hint">pinned</span><code>${esc(pin.version.slice(0, 12))}</code></div>` : ""}
        ${modeControl(step.alias)}
        ${params.length ? `<h4>Parameters (${params.length})</h4><ul class="msgs">${params.map((p) => `<li><code>${esc(p.name)}</code> <span class="hint">${esc(p.type)}${p.default != null ? ` · default ${esc(p.default)}` : ""}${p.cursor ? ` · cursor ${esc(p.cursor)}` : ""}</span></li>`).join("")}</ul>` : ""}
        ${step.brick ? `<div style="margin-top:10px">
          <button type="button" class="small" data-needs="designer" data-insp-preview="${esc(step.brick)}" ${pv?.loading ? "disabled" : ""}>${pv?.loading ? "Reading…" : pv ? "Read rows again" : "Preview rows"}</button>
          ${pv?.html ? `<div style="margin-top:6px">${pv.html}</div>` : ""}
        </div>` : ""}
      </div>`;
  }

  if (step.kind === "sql") {
    return `
      <div class="pipe-insp-body">
        <div class="card-head"><h3><code>${esc(step.alias)}</code></h3><span class="chip">sql</span></div>
        ${inputs.length ? `<p class="hint">Inputs: ${inputs.join(" ")}</p>` : ""}
        <h4>DuckDB query</h4>
        <pre>${esc(step.query || "")}</pre>
      </div>`;
  }

  if (step.kind === "transform") {
    const list = step.transformers || [];
    return `
      <div class="pipe-insp-body">
        <div class="card-head"><h3><code>${esc(step.alias)}</code></h3><button type="button" class="small ghost" data-zoom-step="${esc(step.alias)}">⌕ Zoom chain</button></div>
        ${inputs.length ? `<p class="hint">Input: ${inputs.join(" ")}</p>` : ""}
        <h4>Transformers (${list.length})</h4>
        ${list.length ? `<ol class="msgs">${list.map((t) => `<li><b>${esc(t.type)}</b> <span class="hint mono">${esc(JSON.stringify(t.mappings || t.options || {}))}</span></li>`).join("")}</ol>` : `<p class="hint">No transformer: passes rows through.</p>`}
      </div>`;
  }

  return `
    <div class="pipe-insp-body">
      <div class="card-head"><h3><code>${esc(step.alias)}</code></h3><span class="chip">${esc(step.kind)}</span></div>
      ${inputs.length ? `<p class="hint">Inputs: ${inputs.join(" ")}</p>` : ""}
      ${step.yaml ? `<pre>${esc(step.yaml)}</pre>` : ""}
    </div>`;
}

function drawPipelineCanvas(run, running, runMatches) {
  if (!design?.steps?.length) {
    const lanes = $("x-lanes");
    if (lanes) drawLanes(lanes, plan, brickOfUnit, { run, running, current: runMatches, extra: modeControl, edgeProtections });
    return;
  }

  if (zoomStep) {
    const chainEl = $("p-chain");
    const step = design.steps.find((s) => s.alias === zoomStep);
    if (chainEl && step) {
      renderTransformerChain(chainEl, { step, crumbRootLabel: id, selectedIndex: selectedTransformerIdx, readOnly: true });
    }
    return;
  }

  const inner = $("p-inner");
  const svgEl = $("p-svg");
  if (!inner || !svgEl) return;
  const fragOfStep = stepToFragmentMap();
  const layout = ensureLayout(design.steps, fragOfStep);
  const envelopes = computeEnvelopes(design.steps, layout, fragOfStep);
  const problems = new Set((doc.bindingProblems || []).map((p) => p.alias));

  renderGraphCanvas(inner, svgEl, {
    steps: design.steps,
    layout,
    selectedAlias,
    problems,
    readOnly: true,
    envelopes,
    describeCard: (step) => describeDesignCard(step, fragOfStep),
    edgeMeta: edgeOverlayBuilder(fragOfStep, run, running, runMatches),
    minWidth: 720,
    minHeight: 360,
  });
  applyCanvasScale();
}

// ------------------------------------------------------------------ main render

function render() {
  if (!host || !doc || !plan) return;
  const deployment = deploymentOf(id);
  const current = deployment && deployment.commit === doc.commit;
  const run = lastRunOf(id);
  const running = run?.state === "running";
  const edgeKey = (e) => `${e.producerFragment}|${e.producerAlias}|${e.consumerFragment}|${e.consumerAlias}`;
  const planEdges = new Set(plan.edges.map(edgeKey));
  const runMatches = !!run?.result && run.result.edgeCounts.length === planEdges.size && run.result.edgeCounts.every((e) => planEdges.has(edgeKey(e)));
  const canDeploy = armable && !isActive(run);
  const canRun = !!deployment && deployment.state !== "failed";
  const dirty = bindingsDirty();
  const upToDate = canRun && current && !dirty;
  const deployTitle = !armable ? "The plan cannot be deployed now"
    : isActive(run) ? "A run of this pipeline is queued or running"
    : dirty ? "Saves the modes, then deploys the version the library holds"
    : "Deploys the version the library holds";
  const entry = { ...doc, id };
  const firstLine = (doc.yaml || "").split(/\r?\n/, 1)[0];
  const title = firstLine.startsWith("#") ? firstLine.replace(/^#+\s*/, "").trim() : "";
  const crumbHtml = title ? `${esc(title)} <span class="mono muted">${esc(id)}</span>` : `<span class="mono">${esc(id)}</span>`;
  const active = host.contains(document.activeElement) ? document.activeElement : null;
  const typing = active?.dataset?.cursorValue;
  const typingParam = active?.dataset?.paramValue;
  const focusedCardAlias = active?.matches?.(".dcard") ? active.dataset.alias : null;
  const focusedChainIdx = active?.matches?.(".chain-item") ? active.dataset.t : null;
  const prevCanvas = $("p-canvas");
  const canvasScroll = prevCanvas ? [prevCanvas.scrollLeft, prevCanvas.scrollTop] : null;

  const hasParams = (plan.parameters ?? []).length > 0;
  const hasCursors = !!(cursors?.length || cursorError);
  if (!lowerTab || (lowerTab === "launch" && !hasParams) || (lowerTab === "cursors" && !hasCursors)) {
    lowerTab = hasParams ? "launch" : "runs";
  }

  const hasDesign = !!(design?.steps?.length);
  const canvasSection = hasDesign ? `
    <div class="pipe-split">
      <div class="pc-canvas pipe-canvas-pane" id="p-canvas">
        <div class="canvas-inner" id="p-inner" ${zoomStep ? "hidden" : ""}><svg id="p-svg"></svg></div>
        <div class="chain-view" id="p-chain" ${zoomStep ? "" : "hidden"}></div>
      </div>
      <aside class="pipe-inspector" id="p-inspector">${renderInspector()}</aside>
    </div>` : `
    <div class="lanes-scroll">
      <div class="lanes-head"><span>sources</span><span>runner</span><span>sinks</span></div>
      <div class="lanes" id="x-lanes"></div>
    </div>
    ${strayBindings()}`;

  const lowerTabs = [
    hasParams ? ["launch", `Launch values (${plan.parameters.length})`] : null,
    ["runs", "Recent runs"],
    hasCursors ? ["cursors", `Cursors${cursors?.length ? ` (${cursors.length})` : ""}`] : null,
    ["yaml", "YAML & Fragments"],
    ["versions", "Versions"],
  ].filter(Boolean);

  host.innerHTML = `
    <div class="view-head">
      ${crumbs([{ html: "Library", href: "#/library" }, { html: crumbHtml }])}
      <p class="hint">Planned at each launch. ${plan.deployable ? `Would run${runner ? ` on ${esc(runner)}` : ""} now.` : armable ? "Refused until Deploy pins the bricks." : "Would be refused now."} ${info("Bricks run on their node, every other step on a runner chosen at launch. A source wired straight into an output crosses no runner.")}</p>
    </div>
    ${planProblems(plan).length ? `<section class="card"><ul class="msgs errors">${planProblems(plan).map((e) => `<li>${esc(e)}</li>`).join("")}</ul></section>` : ""}
    ${missingEdgesCard()}
    <section class="card">
      <div class="card-head"><div class="card-title"><h2>Pipeline</h2>${deploymentChip(entry)} ${statusChip(entry)}</div>
        <span class="actions">
          ${dirty ? `<span class="chip warn" title="Deploy saves the modes you changed">modes changed</span>
          <button data-needs="designer" id="x-modes-reset" class="ghost" ${busy ? "disabled" : ""}>Reset</button>` : ""}
          ${deployment ? `<button data-needs="designer" id="x-undeploy" class="ghost danger" ${isActive(run) || busy ? "disabled" : ""}>Undeploy</button>` : ""}
          <button data-needs="designer" id="x-deploy" class="${upToDate ? "" : "primary"}" ${canDeploy && !busy ? "" : "disabled"} title="${esc(deployTitle)}">Deploy</button>
          <button data-needs="designer" id="x-run" class="${upToDate ? "primary" : ""}" ${canRun && !busy ? "" : "disabled"}>Run</button>
        </span></div>
      <div class="card-sub">
        ${legendFor(plan, edgeProtections)}
        ${hasDesign && !zoomStep ? `<span class="actions">
          <button type="button" class="small ghost" id="p-zoom-out" title="Zoom out">−</button>
          <span class="mono hint" id="p-scale-val">${Math.round(canvasScale * 100)}%</span>
          <button type="button" class="small ghost" id="p-zoom-in" title="Zoom in">+</button>
          <button type="button" class="small ghost" id="p-zoom-fit" title="Fit pipeline">Fit</button>
        </span>` : ""}
      </div>
      ${canvasSection}
      ${run?.result && !runMatches ? `<p class="hint">Row counts hidden: the last run used other edges.</p>` : ""}
    </section>

    <section class="card pipe-lower">
      <div class="pipe-lower-tabs" role="tablist">
        ${lowerTabs.map(([key, label]) => `<button type="button" role="tab" aria-selected="${lowerTab === key}" class="${lowerTab === key ? "active" : ""}" data-lower-tab="${key}">${esc(label)}</button>`).join("")}
      </div>
      <div class="pipe-lower-body">${renderLowerTab()}</div>
    </section>`;

  drawPipelineCanvas(run, running, runMatches);
  const nextCanvas = $("p-canvas");
  if (nextCanvas && canvasScroll) { nextCanvas.scrollLeft = canvasScroll[0]; nextCanvas.scrollTop = canvasScroll[1]; }
  const paramInput = typingParam === undefined ? null : [...host.querySelectorAll("[data-param-value]")].find((i) => i.dataset.paramValue === typingParam);
  if (paramInput?.tagName === "INPUT") { paramInput.focus(); paramInput.setSelectionRange(paramInput.value.length, paramInput.value.length); }
  const input = typing === undefined ? null : [...host.querySelectorAll("input[data-cursor-value]")].find((i) => i.dataset.cursorValue === typing);
  if (input) { input.focus(); input.setSelectionRange(input.value.length, input.value.length); }
  else if (focusedCardAlias) host.querySelector(`.dcard[data-alias="${CSS.escape(focusedCardAlias)}"]`)?.focus({ preventScroll: true });
  else if (focusedChainIdx !== null) host.querySelector(`.chain-item[data-t="${CSS.escape(focusedChainIdx)}"]`)?.focus({ preventScroll: true });
}

function renderLowerTab() {
  if (lowerTab === "launch") return parametersBody();
  if (lowerTab === "runs") return recentRunsBody();
  if (lowerTab === "cursors") return cursorsBody();
  if (lowerTab === "yaml") return yamlAndFragmentsBody();
  return versionsBody();
}

function missingEdges() {
  return missingFlows.map(({ from, to }) => ({ from, to }));
}

function missingEdgesCard() {
  const edges = missingEdges();
  if (!edges.length) return "";
  const admin = store.me?.roles?.includes("admin");
  return `<section class="card"><div class="card-head"><h2>Missing in the flow matrix</h2>
      ${admin ? `<span class="actions"><button id="x-allow-edges" class="primary" ${busy ? "disabled" : ""}>Allow ${edges.length > 1 ? "these edges" : "this edge"}</button></span>` : ""}</div>
    <ul class="msgs">${edges.map((e) => `<li><span class="mono">${esc(e.from)}</span> → <span class="mono">${esc(e.to)}</span></li>`).join("")}</ul>
    <p class="hint">${admin ? "Adds the edges to the matrix; revokes nothing; audited." : "An admin allows them here or in Flows."}</p></section>`;
}

const RECENT = 5;

export function recentRuns(inFlight, over) {
  const seen = new Set();
  return [...inFlight, ...(over ?? [])].filter((r) => !seen.has(r.runId) && seen.add(r.runId)).slice(0, RECENT);
}

async function loadRecent() {
  const mine = ++asking;
  try {
    const answer = await apiPage(`/api/runs?pipeline=${encodeURIComponent(id)}&limit=${RECENT}`);
    if (mine !== asking) return;
    journaled = answer.items;
    journalError = "";
  } catch (err) {
    if (mine !== asking) return;
    journalError = err.message;
  }
  render();
}

function recentRow(r) {
  const rows = rowsCrossed(r);
  const at = r.state === "queued" ? r.queuedAt : r.startedAt;
  const href = esc(runHref(r.runId));
  return `<tr><td><a href="${href}"><code>${esc(r.runId)}</code></a></td>
    <td><span class="outcome-chip ${esc(r.state)}">${esc(runStateLabel(r.state))}</span></td>
    <td title="${esc(at ?? "")}">${at ? esc(new Date(at).toLocaleString()) : ""}</td>
    <td class="num">${esc(duration(r))}</td><td class="num">${rows ? fmt(rows) : ""}</td>
    <td class="wrap">${causeKindChip(r)}${esc(causeLine(r))}</td></tr>`;
}

function recentRunsBody() {
  const rows = recentRuns(store.queue.filter((r) => r.pipelineId === id), journaled);
  const waiting = journaled === null && !journalError;
  return `<div class="card-head"><h3>Recent runs</h3><a href="#/runs?pipeline=${esc(encodeURIComponent(id))}">all runs →</a></div>
    ${rows.length ? `<table class="journal">
      <tr><th>run</th><th>outcome</th><th>started</th><th class="num">duration</th><th class="num" title="${esc(ROWS_CROSSED_HINT)}">rows moved</th><th>cause</th></tr>
      ${rows.map(recentRow).join("")}</table>` : `<p class="hint">${waiting ? "Reading the runs…" : "No run yet."}</p>`}
    ${journalError ? `<p class="mismatch">${esc(journalError)}</p>` : ""}`;
}

async function loadCursors() {
  const pipeline = id;
  const mine = ++cursorReads;
  try {
    const list = await api(`/api/library/${encodeURIComponent(pipeline)}/cursors`);
    if (mine !== cursorReads) return;
    cursors = list;
    cursorError = "";
  } catch (err) {
    if (mine !== cursorReads) return;
    cursorError = err.message;
  }
  render();
}

const cursorId = (c) => c.alias + cursorQuery(c.key);

function cursorRow(c, why) {
  const problems = cursorProblems(id, c.alias, c.key);
  const alias = esc(c.alias);
  const query = esc(cursorQuery(c.key));
  const rowId = esc(cursorId(c));
  const label = esc(cursorId(c));
  const off = why || busy ? "disabled" : "";
  const resetHint = c.key && Object.keys(c.key).length
    ? "Forgets this entry only: the next run of this key starts from the default of the source's token."
    : "Forgets every entry of this branch, whatever its key: the next run starts from the default of the source's token.";
  return `<tr><td><span class="mono">${alias}</span></td><td>${c.key && Object.keys(c.key).length ? `<code>${esc(valuesLine(c.key))}</code>` : ""}</td><td><code>${esc(c.value)}</code></td><td>${esc(c.type)}</td>
    <td>${c.column ? `<code>${esc(c.column)}</code>` : ""}</td><td>${c.parameters ? `<code>${esc(valuesLine(c.parameters))}</code>` : ""}</td><td>${cursorOrigin(c)}</td>
    <td title="${esc(c.updatedAt)}">${esc(new Date(c.updatedAt).toLocaleString())}</td>
    <td class="wrap">${problems.map((p) => `<span class="mismatch">${esc(p.message)}</span>`).join(" ")}</td>
    <td><span class="actions"><input class="mono narrow" data-cursor-value="${rowId}" value="${esc(cursorDraft[cursorId(c)] ?? "")}" placeholder="new ${esc(c.type)} value" autocomplete="off" aria-label="New value of the cursor ${label}">
      <button class="small" data-needs="designer" data-cursor-set="${alias}" data-cursor-key="${query}" ${off} title="${esc(why || `Sets the cursor, keeping its type (${c.type}); the next run of this key starts from this value.`)}">Set value</button>
      <button class="small ghost danger" data-needs="designer" data-cursor-reset="${alias}" data-cursor-key="${query}" ${off} title="${esc(why || resetHint)}">Reset</button></span></td></tr>`;
}

function cursorsBody() {
  const why = store.queue.some((r) => r.pipelineId === id && isActive(r)) ? "A run of this pipeline is queued or running" : "";
  return `${cursors?.length ? `<table class="journal">
      <tr><th>branch</th><th>key</th><th>value</th><th>type</th><th>column</th><th>parameters</th><th>kept by</th><th>updated</th><th>problem</th><th></th></tr>
      ${cursors.map((c) => cursorRow(c, why)).join("")}</table>
    <p class="hint">Where the next run of each branch starts, for each value of the parameters that key it. Set value keeps the cursor's type and Reset forgets one entry.</p>` : ""}
    ${cursorError ? `<p class="mismatch">${esc(cursorError)}</p>` : ""}`;
}

function yamlAndFragmentsBody() {
  return `<div class="grid2">
      <div><div class="card-head"><h3>Job</h3><span class="hint">Read only: write it with <code>dtpipe studio</code> and publish it.</span></div><pre id="x-job">${esc(doc.yaml)}</pre></div>
      <div><h3>Fragment jobs</h3>${fragmentJobs(plan)}</div>
    </div>`;
}

function onInput(e) {
  const entry = e.target.dataset?.cursorValue;
  if (entry !== undefined) cursorDraft[entry] = e.target.value;
  const name = e.target.dataset?.paramValue;
  if (name !== undefined) launchValues[name] = e.target.value;
}

function keptValue(p) {
  const seen = new Set();
  for (const c of cursors ?? []) {
    const v = c.key?.[p.name] ?? c.parameters?.[p.name];
    if (v !== undefined && v !== null) seen.add(String(v));
  }
  const [only] = seen;
  return seen.size === 1 && (p.type !== "enum" || (p.values ?? []).includes(only)) ? only : undefined;
}

function launchValue(p) {
  return launchValues[p.name] ?? keptValue(p) ?? "";
}

function parametersBody() {
  const declared = plan.parameters ?? [];
  const rows = declared.map((p) => {
    const aria = `Value of ${esc(p.name)}`;
    const value = launchValue(p), kept = keptValue(p);
    const control = p.type === "enum"
      ? `<select data-needs="designer" data-param-value="${esc(p.name)}" aria-label="${aria}">
          <option value="" ${value === "" ? "selected" : ""}>${p.default ? `the default (${esc(p.default)})` : "choose a value"}</option>
          ${(p.values ?? []).map((v) => `<option value="${esc(v)}" ${value === v ? "selected" : ""}>${esc(v)}${v === kept ? " (last used)" : ""}</option>`).join("")}</select>`
      : `<input data-needs="designer" class="mono" data-param-value="${esc(p.name)}" value="${esc(value)}" placeholder="${esc(p.default ?? p.type)}" autocomplete="off" aria-label="${aria}"${kept !== undefined && value === kept ? ` title="The value of the last run, which the cursor was kept under"` : ""}>`;
    return `<tr><td><code>${esc(p.name)}</code></td><td>${esc(p.type)}</td><td>${p.default ? `<code>${esc(p.default)}</code>` : `<span class="hint">none</span>`}</td><td>${control}</td></tr>`;
  });
  return `<table class="journal"><tr><th>parameter</th><th>type</th><th>default</th><th>value for the next run</th></tr>${rows.join("")}</table>
    <p class="hint">A parameter left empty takes its default; one a cursor was kept under starts on that value (last used). Values are public: a secret is never a parameter.</p>`;
}

async function onCursor(b) {
  const alias = b.dataset.cursorSet ?? b.dataset.cursorReset;
  const query = b.dataset.cursorKey ?? "";
  const row = cursors?.find((c) => c.alias === alias && cursorQuery(c.key) === query);
  if (!row) return;
  const named = cursorId(row);
  const keyed = query !== "";
  const setting = b.dataset.cursorSet !== undefined;
  const value = (cursorDraft[named] ?? "").trim();
  if (setting && !value) { toast(`Type the value ${named} starts from.`, "info"); return; }
  if (!setting && !confirm(keyed
    ? `Reset the entry ${named}? The next run of this key starts from the default of the source's token, not from ${row.value}.`
    : `Reset the cursor of ${alias}? This forgets every entry of ${alias}, whatever its key, and the next run starts from the default of the source's token, not from ${row.value}.`)) return;
  const pipeline = id, page = visit;
  busy = true;
  render();
  try {
    const route = `/api/library/${encodeURIComponent(pipeline)}/cursors/${encodeURIComponent(alias)}${query}`;
    if (setting) {
      await api(route, { type: row.type, value }, "PUT");
      delete cursorDraft[named];
    } else {
      await api(route, undefined, "DELETE");
    }
    if (page === visit) await loadCursors();
    toast(setting ? `${named}: cursor set to ${value}.` : `${named}: cursor reset.`, "info");
  } catch (err) {
    toast(err.message);
  }
  if (page !== visit) return;
  busy = false;
  render();
}

function diffHtml(diff) {
  return esc(diff || "(no change to this pipeline)").split("\n").map((l) =>
    l.startsWith("+") && !l.startsWith("+++") ? `<span class="add">${l}</span>` : l.startsWith("-") && !l.startsWith("---") ? `<span class="del">${l}</span>` : l).join("\n");
}

function versionsBody() {
  const list = (commits || []).map((c) => `
    <div class="commit ${shown?.commit === c.hash ? "active" : ""}">
      <code>${esc(c.hash.slice(0, 8))}</code> <span>${esc(c.message)}</span> <span class="hint">${esc(new Date(c.date).toLocaleString())}</span>
      <span class="actions"><button class="small ghost" data-show="${esc(c.hash)}">show</button>
      <button class="small ghost" data-needs="designer" data-restore="${esc(c.hash)}" ${busy ? "disabled" : ""}>restore</button></span>
    </div>`).join("");
  if (versionsError) return `<p class="mismatch">${esc(versionsError)}</p>`;
  if (commits === null) return `<p class="hint">Reading the versions…</p>`;
  return `<div class="history-panel"><div>${list || `<p class="hint">No commit.</p>`}</div>
    ${shown ? `<div class="grid2"><div><h3>Change</h3><pre class="diff">${diffHtml(shown.diff)}</pre></div><div><h3>Job at ${esc(shown.commit.slice(0, 8))}</h3><pre>${esc(shown.yaml)}</pre></div></div>` : ""}</div>`;
}

async function readCommits(mine) {
  try {
    const list = await api(`/api/library/${encodeURIComponent(id)}/history`);
    if (mine !== reading) return;
    commits = list;
    versionsError = "";
  } catch (err) {
    if (mine !== reading) return;
    versionsError = err.message;
  }
  render();
}

async function previewBrickRows(key) {
  const [node, brickId] = key.split("/");
  if (!node || !brickId) return;
  const mine = ++previewSeq;
  brickPreview = { key, loading: true, html: "" };
  render();
  let html;
  try {
    const { csv, columns } = await api(`/api/bricks/${encodeURIComponent(node)}/${encodeURIComponent(brickId)}/preview`, {});
    html = csvTable(csv, 20, columns);
  } catch (err) {
    html = `<p class="mismatch">${esc(err.message)}</p>`;
  }
  if (mine !== previewSeq) return;
  brickPreview = { key, loading: false, html };
  render();
}

async function saveBindings(pipeline, page) {
  const bindings = Object.fromEntries(Object.entries(draft).filter(([, v]) => v?.node).map(([alias, v]) => [alias, bindingOf(alias, v)]));
  const saved = await api(`/api/library/${encodeURIComponent(pipeline)}/bindings`, { bindings, message: `Bind ${pipeline}` }, "PUT");
  if (page === visit) {
    taken = sorted(draft);
    await load();
  }
  return saved;
}

function onDblClick(e) {
  const card = e.target.closest(".dcard");
  if (card && design?.steps?.find((s) => s.alias === card.dataset.alias)?.kind === "transform") {
    zoomStep = card.dataset.alias;
    selectedTransformerIdx = 0;
    render();
  }
}

async function onClick(e) {
  // Handle canvas card / chain selection even when clicking non-button divs
  if (e.target.closest("[data-crumb]")) { e.preventDefault(); zoomStep = null; render(); return; }
  const chainItem = e.target.closest(".chain-item");
  if (chainItem) { selectedTransformerIdx = Number(chainItem.dataset.t); render(); return; }
  const zoomBtn = e.target.closest(".dcard-zoom, [data-zoom-step]");
  if (zoomBtn) {
    zoomStep = zoomBtn.dataset.zoomStep || zoomBtn.closest(".dcard")?.dataset.alias || null;
    selectedTransformerIdx = 0;
    render();
    return;
  }
  const card = e.target.closest(".dcard");
  if (card && !e.target.closest("button, select, input")) {
    selectedAlias = card.dataset.alias;
    render();
    return;
  }
  if (e.target.id === "p-inner" || e.target.id === "p-svg") {
    selectedAlias = null;
    render();
    return;
  }

  const b = e.target.closest("button");
  if (!b || b.disabled) return;
  if (b.id === "p-zoom-out") { canvasScale = Math.max(0.45, +(canvasScale - 0.1).toFixed(2)); applyCanvasScale(); return; }
  if (b.id === "p-zoom-in") { canvasScale = Math.min(1.25, +(canvasScale + 0.1).toFixed(2)); applyCanvasScale(); return; }
  if (b.id === "p-zoom-fit") { fitPipelineCanvas(); return; }
  if (b.dataset.lowerTab) {
    lowerTab = b.dataset.lowerTab;
    render();
    if (lowerTab === "versions" && commits === null) await readCommits(++reading);
    return;
  }
  if (b.dataset.show) {
    try {
      const commit = b.dataset.show;
      const mine = ++showing;
      const at = await api(`/api/library/${encodeURIComponent(id)}/at/${encodeURIComponent(commit)}`);
      if (mine !== showing) return;
      shown = { commit, ...at };
      render();
    } catch (err) { toast(err.message); }
    return;
  }
  if (b.dataset.inspPreview) { return previewBrickRows(b.dataset.inspPreview); }
  if (b.dataset.cursorSet !== undefined || b.dataset.cursorReset !== undefined) return onCursor(b);
  if (b.id === "x-modes-reset") {
    draft = draftOf(doc.bindings);
    taken = sorted(draft);
    render();
    return;
  }
  const pipeline = id, mine = reads, page = visit;
  busy = true;
  render();
  try {
    if (b.dataset.drop) {
      delete draft[b.dataset.drop];
      const saved = await saveBindings(pipeline, page);
      toast(saved.problems?.length ? "Binding removed: some others do not hold yet." : "Binding removed.", "info");
    } else if (b.id === "x-deploy") {
      if (bindingsDirty()) await saveBindings(pipeline, page);
      toast(`Deploying ${pipeline}…`, "info");
      await api(`/api/library/${encodeURIComponent(pipeline)}/deploy`, {});
      toast(`${pipeline} deployed: every fragment registered.`, "info");
      const read = await api(`/api/library/${encodeURIComponent(pipeline)}`);
      if (mine === reads) doc = read;
    } else if (b.id === "x-allow-edges") {
      const edges = missingEdges();
      await api("/api/rights/matrix/edges", { edges });
      toast(`Allowed in the flow matrix: ${edges.map((e) => `${e.from} → ${e.to}`).join(", ")}.`, "info");
      await loadPlan(pipeline, mine);
    } else if (b.id === "x-run") {
      const given = Object.fromEntries((plan.parameters ?? []).map((p) => [p.name, launchValue(p)]).filter(([, v]) => v !== ""));
      const run = await api("/api/runs", Object.keys(given).length ? { pipelineId: pipeline, parameters: given } : { pipelineId: pipeline });
      toast(`${run.runId} ${runStateLabel(run.state)}.`, "info");
    } else if (b.id === "x-undeploy") {
      await api(`/api/deployments/${encodeURIComponent(pipeline)}`, undefined, "DELETE");
    } else if (b.dataset.restore) {
      const commit = b.dataset.restore;
      const at = await api(`/api/library/${encodeURIComponent(pipeline)}/at/${encodeURIComponent(commit)}`);
      await api(`/api/library/${encodeURIComponent(pipeline)}`, { yaml: at.yaml, message: `Restore ${commit.slice(0, 8)}` }, "PUT");
      toast(`${pipeline} restored to ${commit.slice(0, 8)}.`, "info");
      if (page === visit) {
        shown = null;
        await load();
      }
    }
  } catch (err) {
    toast(err.message);
    if (b.id === "x-deploy") await loadPlan(pipeline, mine).catch(() => {});
  }
  if (page !== visit) return;
  busy = false;
  render();
}
