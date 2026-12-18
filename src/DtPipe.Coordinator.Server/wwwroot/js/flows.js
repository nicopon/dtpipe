// Flows: group-to-group flow rules enforced by the hub on every transfer and planned by the coordinator.
// Readable by any signed-in role; edited by administrators through three synchronized views:
// By group (master-detail), Rules (edge list), and Matrix (sticky headers + crosshair).
import { api, can, esc, info, isFlowAudit, plural, toast } from "./core.js";

let host = null;
let rights = null;
let matrixDraft = null;    // Map<string, Set<string>> when edited
let viewMode = "by-group"; // "by-group" | "rules" | "matrix"
let selectedGroup = "";
let groupSearch = "";
let targetFilter = "";
let ruleSearch = "";
let ruleGroupFilter = "";
let addFrom = "*";
let addTo = "";
let matrixRowFilter = "";
let matrixColFilter = "";
let hideRunners = true;
let modifiedOnly = false;
let hoverCell = null;      // { from, to }
let visit = 0;

export function mount(el, _params, query) {
  host = el;
  visit++;
  rights = null;
  matrixDraft = null;
  const reqView = query?.get("view");
  viewMode = ["by-group", "rules", "matrix"].includes(reqView) ? reqView : "by-group";
  selectedGroup = query?.get("group") || "";
  groupSearch = "";
  targetFilter = "";
  ruleSearch = "";
  ruleGroupFilter = "";
  matrixRowFilter = "";
  matrixColFilter = "";
  hideRunners = true;
  modifiedOnly = false;
  hoverCell = null;

  host.addEventListener("click", onClick);
  host.addEventListener("change", onChange);
  host.addEventListener("input", onInput);
  host.addEventListener("mouseover", onMouseOver);
  host.addEventListener("mouseleave", onMouseLeave);
  load();
}

export function update(kind) {
  if (kind === "rights") load();
}

export const dirty = () => hasDiff();

export function leave() {
  if (hasDiff() && !confirm("Unsaved flow matrix changes will be lost. Leave anyway?")) return false;
  visit++;
  host = null;
  return true;
}

async function load() {
  const page = visit;
  try {
    const read = await api("/api/rights");
    if (page !== visit) return;
    const hadChanges = hasDiff();
    rights = read;
    if (matrixDraft) {
      // Keep any newly added groups from the server so applying the draft never drops them silently.
      for (const g of allGroups()) {
        if (!matrixDraft.has(g)) matrixDraft.set(g, new Set(rights.matrix[g] || []));
      }
      if (hadChanges) toast("Flow rules changed on the server while you were editing; review your changes before applying.", "info");
    }
    if (!selectedGroup) selectedGroup = rights.groups[0] || "*";
    if (!addTo) addTo = rights.groups.find((g) => !(rights.runnerGroups || []).includes(g)) || rights.groups[0] || "*";
  } catch (e) {
    if (page === visit) toast(e.message);
    return;
  }
  if (page === visit) render();
}

const isRunnerGroup = (g) => (rights?.runnerGroups || []).includes(g);
const dataGroups = () => (rights?.groups || []).filter((g) => !isRunnerGroup(g));
const allGroups = () => ["*", ...(rights?.groups || [])];

function hasSaved(from, to) {
  return (rights?.matrix?.[from] || []).includes(to);
}

function hasEdge(from, to) {
  if (matrixDraft) return matrixDraft.get(from)?.has(to) || false;
  return hasSaved(from, to);
}

function ensureDraft() {
  if (matrixDraft) return;
  matrixDraft = new Map();
  for (const g of allGroups()) matrixDraft.set(g, new Set(rights.matrix[g] || []));
}

function toggleEdge(from, to, force = null) {
  if (!can("admin")) return;
  if (from === "*" && to === "*") return;
  if (isRunnerGroup(from) || isRunnerGroup(to)) return;
  ensureDraft();
  const row = matrixDraft.get(from) || new Set();
  matrixDraft.set(from, row);
  const next = force === null ? !row.has(to) : force;
  if (next) row.add(to); else row.delete(to);
  render();
}

function matrixDiff() {
  if (!matrixDraft || !rights) return { added: [], removed: [] };
  const groups = ["*", ...dataGroups()];
  const added = [];
  const removed = [];
  for (const f of groups) {
    for (const t of groups) {
      if (f === "*" && t === "*") continue;
      const was = hasSaved(f, t);
      const now = hasEdge(f, t);
      if (!was && now) added.push([f, t]);
      else if (was && !now) removed.push([f, t]);
    }
  }
  return { added, removed };
}

function hasDiff() {
  const { added, removed } = matrixDiff();
  return added.length > 0 || removed.length > 0;
}

function membersOf(group) {
  if (!rights || group === "*") return [];
  return rights.identities.filter((i) => i.kind === "node" && (i.groups || []).includes(group));
}

function renderByGroup() {
  const groups = allGroups();
  const q = groupSearch.trim().toLowerCase();
  const shownGroups = groups.filter((g) => !q || g.toLowerCase().includes(q));
  if (!groups.includes(selectedGroup)) selectedGroup = groups[0] || "*";
  const sel = selectedGroup;
  const runner = isRunnerGroup(sel);
  const members = membersOf(sel);
  const tf = targetFilter.trim().toLowerCase();
  const targets = ["*", ...dataGroups()].filter((t) => !(sel === "*" && t === "*") && (!tf || t.toLowerCase().includes(tf)));
  const admin = can("admin");
  const dataCount = dataGroups().length;

  const outCount = (g) => (isRunnerGroup(g) ? dataCount : ["*", ...dataGroups()].filter((t) => !(g === "*" && t === "*") && hasEdge(g, t)).length);
  const inCount = (g) => (isRunnerGroup(g) ? dataCount : ["*", ...dataGroups()].filter((f) => !(f === "*" && g === "*") && hasEdge(f, g)).length);

  return `
    <div class="flows-split">
      <section class="card flows-list-card">
        <div class="flows-list-head">
          <h2>Groups <span class="hint">${groups.length}</span></h2>
          <input id="f-group-search" type="search" value="${esc(groupSearch)}" placeholder="Filter groups…" aria-label="Filter groups" autocomplete="off">
        </div>
        <div class="flows-group-list">
          ${shownGroups.map((g) => {
            const cnt = g === "*" ? "any" : plural(membersOf(g).length, "node");
            return `<button type="button" class="flows-group-item ${g === sel ? "active" : ""}" data-select-group="${esc(g)}">
              <span class="flows-group-main">
                <span class="mono strong">${g === "*" ? "* (any group)" : esc(g)}</span>
                <span class="hint">${esc(cnt)}${isRunnerGroup(g) ? " · runner open" : ""}</span>
              </span>
              <span class="mono hint">→${outCount(g)} · ←${inCount(g)}</span>
            </button>`;
          }).join("") || `<p class="hint" style="padding:10px 12px">No group matches.</p>`}
        </div>
      </section>

      <section class="card flows-detail-card">
        <div class="card-head">
          <div>
            <h2><span class="mono">${sel === "*" ? "* (any group)" : esc(sel)}</span>${runner ? ` <span class="chip open">runner open</span>` : ""}</h2>
            <div class="chips-wrap" style="margin-top:6px">
              ${sel === "*" ? `<span class="hint">Wildcard matching any group.</span>`
                : members.length ? members.map((m) => `<a class="chip mono" href="#/nodes/${encodeURIComponent(m.name)}">${esc(m.name)}</a>`).join(" ")
                : `<span class="hint">No node assigned directly to this group.</span>`}
            </div>
          </div>
          <input id="f-target-filter" type="search" value="${esc(targetFilter)}" placeholder="Filter targets / sources…" aria-label="Filter targets or sources" autocomplete="off">
        </div>
        ${runner ? `<p class="hint">A runner group is open without a matrix row: it exchanges with every group.</p>` : `
          <div class="flows-dir-grid">
            <div>
              <div class="card-head">
                <h3>Can send to (→)</h3>
                ${admin ? `<button type="button" class="small ghost danger" data-clear-out="${esc(sel)}">Clear outbound</button>` : ""}
              </div>
              <div class="flows-check-list">
                ${targets.map((to) => {
                  const on = hasEdge(sel, to);
                  const was = hasSaved(sel, to);
                  const mod = on !== was;
                  return `<label class="flows-check-row ${mod ? "modified" : ""}">
                    <span><input type="checkbox" data-needs="admin" data-edge-from="${esc(sel)}" data-edge-to="${esc(to)}" ${on ? "checked" : ""}>
                      <span class="mono ${on ? "strong" : "muted"}">${to === "*" ? "* (any)" : esc(to)}</span></span>
                    ${mod ? `<span class="chip warn">${on ? "+ added" : "− removed"}</span>` : ""}
                  </label>`;
                }).join("")}
              </div>
            </div>
            <div>
              <div class="card-head"><h3>Can receive from (←)</h3></div>
              <div class="flows-check-list">
                ${targets.map((from) => {
                  const on = hasEdge(from, sel);
                  const was = hasSaved(from, sel);
                  const mod = on !== was;
                  return `<label class="flows-check-row ${mod ? "modified" : ""}">
                    <span><input type="checkbox" data-needs="admin" data-edge-from="${esc(from)}" data-edge-to="${esc(sel)}" ${on ? "checked" : ""}>
                      <span class="mono ${on ? "strong" : "muted"}">${from === "*" ? "* (any)" : esc(from)}</span></span>
                    ${mod ? `<span class="chip warn">${on ? "+ added" : "− removed"}</span>` : ""}
                  </label>`;
                }).join("")}
              </div>
            </div>
          </div>
        `}
      </section>
    </div>
  `;
}

function renderRules() {
  const groups = ["*", ...dataGroups()];
  const allRules = [];
  for (const f of groups) {
    for (const t of groups) {
      if (f === "*" && t === "*") continue;
      const now = hasEdge(f, t);
      const was = hasSaved(f, t);
      if (now || was) {
        allRules.push({ from: f, to: t, active: now, status: !was && now ? "added" : was && !now ? "removed" : "kept" });
      }
    }
  }
  const q = ruleSearch.trim().toLowerCase();
  const shown = allRules.filter((r) => (!q || r.from.toLowerCase().includes(q) || r.to.toLowerCase().includes(q))
    && (!ruleGroupFilter || r.from === ruleGroupFilter || r.to === ruleGroupFilter));
  const runners = rights.runnerGroups || [];

  return `
    <section class="card">
      <div class="flows-toolbar">
        <div class="row">
          <span class="hint">Add rule:</span>
          <select id="f-add-from" data-needs="admin" aria-label="Source group">${groups.map((g) => `<option value="${esc(g)}" ${g === addFrom ? "selected" : ""}>${esc(g)}</option>`).join("")}</select>
          <span>→</span>
          <select id="f-add-to" data-needs="admin" aria-label="Target group">${groups.map((g) => `<option value="${esc(g)}" ${g === addTo ? "selected" : ""}>${esc(g)}</option>`).join("")}</select>
          <button type="button" id="f-add-rule" data-needs="admin" class="primary small">Allow rule</button>
        </div>
        <div class="row">
          <input id="f-rule-search" type="search" value="${esc(ruleSearch)}" placeholder="Search rules…" aria-label="Search rules" autocomplete="off">
          <select id="f-rule-group" aria-label="Filter by group">
            <option value="">All groups</option>
            ${groups.map((g) => `<option value="${esc(g)}" ${g === ruleGroupFilter ? "selected" : ""}>${esc(g)}</option>`).join("")}
          </select>
        </div>
      </div>
      ${runners.length ? `<p class="hint">Open runner groups (no rule needed): ${runners.map((r) => `<code>${esc(r)}</code>`).join(", ")}.</p>` : ""}
      <div class="table-wrap">
        <table>
          <tr><th>from (sender)</th><th>to (receiver)</th><th>state</th><th></th></tr>
          ${shown.map((r) => `<tr class="${r.status !== "kept" ? "row-modified" : ""}">
            <td class="mono">${esc(r.from)}</td>
            <td class="mono">${esc(r.to)}</td>
            <td>${r.status === "added" ? `<span class="chip warn">+ added</span>` : r.status === "removed" ? `<span class="chip bad">− removed</span>` : `<span class="chip ok">allowed</span>`}</td>
            <td class="actions-cell">
              <button type="button" data-needs="admin" class="small ${r.active ? "ghost danger" : ""}" data-toggle-rule-from="${esc(r.from)}" data-toggle-rule-to="${esc(r.to)}">${r.active ? "Revoke" : "Restore"}</button>
            </td>
          </tr>`).join("") || `<tr><td colspan="4" class="hint">${allRules.length ? "No rule matches." : "No explicit flow rule configured yet."}</td></tr>`}
        </table>
      </div>
    </section>
  `;
}

function hoverText(cell) {
  if (!cell) return "Hover a cell to inspect its coordinates (from → to)";
  const { from, to } = cell;
  if (from === "*" && to === "*") return "* → * · N/A";
  if (isRunnerGroup(from) || isRunnerGroup(to)) return `${from} → ${to} · open (runner)`;
  return `${from} → ${to} · ${hasEdge(from, to) ? "allowed" : "denied"}`;
}

function renderMatrix() {
  const base = hideRunners ? ["*", ...dataGroups()] : allGroups();
  const rf = matrixRowFilter.trim().toLowerCase();
  const cf = matrixColFilter.trim().toLowerCase();
  let rows = base.filter((g) => !rf || g.toLowerCase().includes(rf));
  let cols = base.filter((g) => !cf || g.toLowerCase().includes(cf));
  if (modifiedOnly) {
    const changed = new Set();
    for (const f of base) {
      for (const t of base) {
        if (hasSaved(f, t) !== hasEdge(f, t)) { changed.add(f); changed.add(t); }
      }
    }
    rows = rows.filter((g) => changed.has(g));
    cols = cols.filter((g) => changed.has(g));
  }
  const hasRunners = (rights.runnerGroups || []).length > 0;
  const h = hoverCell;

  return `
    <section class="card">
      <div class="flows-toolbar">
        <div class="row">
          <input id="f-m-row" type="search" value="${esc(matrixRowFilter)}" placeholder="Filter rows (from)…" aria-label="Filter rows" autocomplete="off">
          <input id="f-m-col" type="search" value="${esc(matrixColFilter)}" placeholder="Filter columns (to)…" aria-label="Filter columns" autocomplete="off">
          ${hasRunners ? `<label class="check"><input id="f-hide-runners" type="checkbox" ${hideRunners ? "checked" : ""}> Hide runner groups</label>` : ""}
          <label class="check"><input id="f-mod-only" type="checkbox" ${modifiedOnly ? "checked" : ""}> Modified only</label>
        </div>
        <span id="f-hover-readout" class="chip mono">${esc(hoverText(h))}</span>
      </div>
      <div class="matrix-scroll">
        ${rows.length && cols.length ? `<table class="matrix edit sticky-matrix">
          <thead>
            <tr>
              <th class="corner">from \\ to</th>
              ${cols.map((c) => `<th class="col-angled${h?.to === c ? " crosshair-hl" : ""}" data-mcol="${esc(c)}" title="${c === "*" ? "Any group" : esc(c)}"><div>${esc(c)}</div></th>`).join("")}
            </tr>
          </thead>
          <tbody>
            ${rows.map((r) => `<tr data-mrow="${esc(r)}">
              <th class="${h?.from === r ? "crosshair-hl" : ""}" title="${r === "*" ? "Any group" : esc(r)}">${esc(r)}</th>
              ${cols.map((c) => {
                const hl = h && (h.from === r || h.to === c) ? " crosshair-hl" : "";
                if (r === "*" && c === "*") return `<td class="no${hl}" data-cell-from="${esc(r)}" data-cell-to="${esc(c)}" title="Each group-to-group flow is declared on its own row and column">—</td>`;
                if (isRunnerGroup(r) || isRunnerGroup(c)) return `<td class="yes${hl}" data-cell-from="${esc(r)}" data-cell-to="${esc(c)}" title="A runner's groups are open: no row is needed">open</td>`;
                const on = hasEdge(r, c);
                const mod = on !== hasSaved(r, c);
                return `<td class="${on ? "yes" : "no"}${hl}${mod ? " cell-modified" : ""}" data-cell-from="${esc(r)}" data-cell-to="${esc(c)}">
                  <input type="checkbox" data-needs="admin" data-edge-from="${esc(r)}" data-edge-to="${esc(c)}" ${on ? "checked" : ""} aria-label="${esc(r === "*" ? "any group" : r)} may send to ${esc(c === "*" ? "any group" : c)}">
                </td>`;
              }).join("")}
            </tr>`).join("")}
          </tbody>
        </table>` : `<p class="hint" style="padding:12px">No matrix cells match the current filters.</p>`}
      </div>
    </section>
  `;
}

function render() {
  if (!host || !rights) return;
  const focused = host.contains(document.activeElement) ? document.activeElement : null;
  const focusId = focused?.id || null;
  const caret = focused && typeof focused.selectionStart === "number" ? [focused.selectionStart, focused.selectionEnd] : null;
  const scrollWrap = host.querySelector(".matrix-scroll");
  const prevScroll = scrollWrap ? [scrollWrap.scrollLeft, scrollWrap.scrollTop] : null;

  const { added, removed } = matrixDiff();
  const dirtyCount = added.length + removed.length;
  const flowAudit = (rights.audit || []).filter(isFlowAudit).slice(0, 30);

  let body = "";
  if (viewMode === "by-group") body = renderByGroup();
  else if (viewMode === "rules") body = renderRules();
  else body = renderMatrix();

  const viewTabs = [
    ["by-group", "By group"],
    ["rules", "Rules"],
    ["matrix", "Matrix"],
  ];

  host.innerHTML = `
    <div class="view-head">
      <div class="card-head">
        <h1>Flows</h1>
        <div class="modes">
          ${viewTabs.map(([id, label]) => `<button type="button" class="${viewMode === id ? "on" : ""}" data-flow-view="${id}" aria-pressed="${viewMode === id}">${label}</button>`).join("")}
        </div>
      </div>
      <p class="hint">Group-to-group flow policy enforced by the hub on every transfer and launch plan. ${info("A node sends to another only if every group of the sender may send to every group of the receiver. Runners are open to every group and need no matrix row.")} ${can("admin") ? `<a href="#/identities">Manage identities →</a>` : ""}</p>
    </div>

    ${body}

    ${dirtyCount ? `<div class="flows-dirty-bar">
      <span><span class="chip warn">unsaved changes</span> <span class="mono">+${added.length} added · −${removed.length} removed</span></span>
      <span class="actions">
        <button type="button" class="ghost" data-matrix-reset>Discard</button>
        <button type="button" class="primary" data-needs="admin" data-matrix-save>Apply</button>
      </span>
    </div>` : ""}

    <section class="card"><h2>Flow audit</h2>
      ${flowAudit.map((a) => `<div class="audit"><span class="hint">${esc(new Date(a.at).toLocaleString())}${a.by ? ` · ${esc(a.by)}` : ""}</span> ${esc(a.change)}</div>`).join("") || `<p class="hint">No flow change yet.</p>`}
    </section>`;

  const newScroll = host.querySelector(".matrix-scroll");
  if (newScroll && prevScroll) { newScroll.scrollLeft = prevScroll[0]; newScroll.scrollTop = prevScroll[1]; }
  if (focusId) {
    const again = document.getElementById(focusId);
    again?.focus({ preventScroll: true });
    if (again && caret) try { again.setSelectionRange(caret[0], caret[1]); } catch { /* ignore */ }
  }
}

function onInput(e) {
  const t = e.target;
  if (t.id === "f-group-search") { groupSearch = t.value; render(); }
  else if (t.id === "f-target-filter") { targetFilter = t.value; render(); }
  else if (t.id === "f-rule-search") { ruleSearch = t.value; render(); }
  else if (t.id === "f-m-row") { matrixRowFilter = t.value; render(); }
  else if (t.id === "f-m-col") { matrixColFilter = t.value; render(); }
}

function onChange(e) {
  const t = e.target;
  if (t.dataset.edgeFrom !== undefined) {
    toggleEdge(t.dataset.edgeFrom, t.dataset.edgeTo, t.checked);
  } else if (t.id === "f-add-from") addFrom = t.value;
  else if (t.id === "f-add-to") addTo = t.value;
  else if (t.id === "f-rule-group") { ruleGroupFilter = t.value; render(); }
  else if (t.id === "f-hide-runners") { hideRunners = t.checked; render(); }
  else if (t.id === "f-mod-only") { modifiedOnly = t.checked; render(); }
}

function onMouseOver(e) {
  if (viewMode !== "matrix" || !host) return;
  const cell = e.target instanceof Element ? e.target.closest("[data-cell-from]") : null;
  if (!cell) return;
  const from = cell.dataset.cellFrom;
  const to = cell.dataset.cellTo;
  if (hoverCell?.from === from && hoverCell?.to === to) return;
  hoverCell = { from, to };
  for (const el of host.querySelectorAll(".crosshair-hl")) el.classList.remove("crosshair-hl");
  for (const el of host.querySelectorAll(`table.sticky-matrix tr[data-mrow="${CSS.escape(from)}"] > *`)) el.classList.add("crosshair-hl");
  for (const el of host.querySelectorAll(`table.sticky-matrix [data-mcol="${CSS.escape(to)}"], table.sticky-matrix [data-cell-to="${CSS.escape(to)}"]`)) el.classList.add("crosshair-hl");
  const ro = host.querySelector("#f-hover-readout");
  if (ro) ro.textContent = hoverText(hoverCell);
}

function onMouseLeave() {
  if (viewMode !== "matrix" || !host || !hoverCell) return;
  hoverCell = null;
  for (const el of host.querySelectorAll(".crosshair-hl")) el.classList.remove("crosshair-hl");
  const ro = host.querySelector("#f-hover-readout");
  if (ro) ro.textContent = hoverText(null);
}

async function onClick(e) {
  const b = e.target.closest("button");
  if (!b || b.disabled) return;
  const page = visit;
  try {
    if (b.dataset.flowView) {
      viewMode = b.dataset.flowView;
      render();
      return;
    }
    if (b.dataset.selectGroup !== undefined) {
      selectedGroup = b.dataset.selectGroup;
      render();
      return;
    }
    if (b.dataset.clearOut !== undefined) {
      if (!can("admin")) return;
      ensureDraft();
      matrixDraft.set(b.dataset.clearOut, new Set());
      render();
      return;
    }
    if (b.dataset.toggleRuleFrom !== undefined) {
      toggleEdge(b.dataset.toggleRuleFrom, b.dataset.toggleRuleTo);
      return;
    }
    if (b.id === "f-add-rule") {
      if (!can("admin")) return;
      if (addFrom === "*" && addTo === "*") { toast("* → * is not a valid rule."); return; }
      toggleEdge(addFrom, addTo, true);
      toast(`Rule ${addFrom} → ${addTo} staged.`, "info");
      return;
    }
    if (b.dataset.matrixReset !== undefined) {
      matrixDraft = null;
      render();
      return;
    }
    if (b.dataset.matrixSave !== undefined) {
      const payload = Object.fromEntries([...matrixDraft.entries()].map(([g, s]) => [g, [...s]]));
      await api("/api/rights/matrix", { matrix: payload }, "PUT");
      if (page === visit) matrixDraft = null;
      toast("Flow matrix applied: the hub uses it from the next transfer.", "info");
      if (page === visit) await load();
    }
  } catch (err) {
    toast(err.message);
  }
}
