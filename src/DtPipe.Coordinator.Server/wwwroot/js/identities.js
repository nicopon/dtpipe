// Identities: who connects to this coordinator. Verified by a key this coordinator makes or by the IdP it trusts,
// a node's name and groups, a person's role, keys, pending hosts waiting for approval, and the identity audit.
import { api, can, esc, info, plural, store, toast } from "./core.js";

let host = null;
let rights = null;
let adding = false;
let editing = null;          // the client id of the identity whose panel is open, when one is
let activeTab = null;        // node, launcher, monitor, person
let idSearch = "";           // text filter for the active identity table
let pipelineIds = [];        // the library's pipelines, offered to a launcher's form; empty when the library cannot be read
const openKeys = new Set();  // the identities whose keys are listed
let keysOf = {};             // client id -> its keys as GET …/keys lists them: ids, last characters and dates, never a key
// The visit on screen: `mount` and a `leave` that lets the person go are the only ones to advance it. A click and a read of the
// rights keep the visit they began on, and once their request answers they write the page's state and draw only while that visit is
// still on screen.
let visit = 0;

export function mount(el) {
  host = el;
  visit++;
  rights = null;
  adding = false;
  editing = null;
  activeTab = null;
  idSearch = "";
  pipelineIds = [];
  openKeys.clear();
  keysOf = {};
  if (!can("admin")) {
    host.innerHTML = `<h2>Identities</h2><p>Administrators only. Your role: ${esc(store.me?.roles?.[0] || "none")}.</p>`;
    return;
  }
  host.addEventListener("click", onClick);
  host.addEventListener("change", onChange);
  host.addEventListener("input", onInput);
  host.addEventListener("submit", onSubmit);
  host.addEventListener("keydown", onKeyDown);
  load();
}

export function update(kind) {
  if (!can("admin")) return;
  if (kind === "rights") load();
  else if (kind === "library") refreshPipelines();
  else if (kind === "nodes") render();
}

export const dirty = () => hasUnsavedForm();

export function leave() {
  if (hasUnsavedForm() && !confirm("Unsaved identity changes will be lost. Leave anyway?")) return false;
  visit++;
  return true;
}

async function load() {
  const page = visit;
  try {
    const [read, list] = await Promise.all([
      api("/api/rights"),
      api("/api/library").catch(() => null),
    ]);
    if (page !== visit) return;
    rights = read;
    store.pendingCount = Array.isArray(read.pending) ? read.pending.length : 0;
    if (Array.isArray(list)) pipelineIds = list.map((p) => p.id).sort();
    await Promise.all([...openKeys].map(listKeys));
  } catch (e) { toast(e.message); return; }
  if (page !== visit) return;
  render();
}

async function refreshPipelines() {
  const page = visit;
  const list = await api("/api/library").catch(() => null);
  if (page !== visit || !Array.isArray(list)) return;
  pipelineIds = list.map((p) => p.id).sort();
  if (activeTab === "launcher" && (adding || editing)) render();
}

async function listKeys(id) {
  if (!rights.identities.some((i) => i.clientId === id)) { openKeys.delete(id); return; }
  keysOf[id] = await api(`/api/rights/identities/${encodeURIComponent(id)}/keys`);
}

const ROLES = ["reader", "designer", "admin"];
const KINDS = [
  { id: "node", label: "Nodes", desc: "Hosts pipeline fragments and exchanges data. " + info("A node sends to another only if every group of the sender may send to every group of the receiver in Flows. A runner has no data, serves every group and needs no matrix row.") },
  { id: "launcher", label: "Launchers", desc: "Scheduler or CI identity: starts the listed pipelines and reads <code>/service/runs</code>. None listed, none launched." },
  { id: "monitor", label: "Monitors", desc: "Supervisor identity: reads <code>/health</code> only." },
  { id: "person", label: "Persons", desc: "Signs in to these pages and the studio with a role (<code>reader</code>, <code>designer</code>, <code>admin</code>). An IdP account (email by default) or a key." },
];
const groupsOf = (text) => text.split(",").map((g) => g.trim()).filter(Boolean);
const when = (date) => (date ? new Date(date).toLocaleString() : "");

// The first group named after the node that no identity or matrix entry holds yet: a node accepted alone in a group of its own.
function freeGroup(name) {
  let group = name;
  for (let n = 2; rights.groups.includes(group); n++) group = `${name}-${n}`;
  return group;
}

function verification(i) {
  if (i.auth !== "key") return `<span class="chip" title="The identity provider verifies it">idp</span>`;
  return `${i.hasKey ? `<span class="chip ok" title="Verified by a key this coordinator made">key</span>` : `<span class="chip warn" title="No live key: cannot connect">no live key</span>`}
    <button class="small ghost" data-keys>${openKeys.has(i.clientId) ? "Hide keys" : "Keys"}</button>`;
}

function keysRow(i, colspan = 8) {
  const answer = keysOf[i.clientId];
  if (!openKeys.has(i.clientId) || !answer) return "";
  const rows = answer.keys.map((k) => `
    <tr><td class="mono">${esc(k.id)}</td><td class="mono">…${esc(k.hint)}</td><td>${esc(k.label ?? "")}</td><td>${esc(when(k.created))}</td>
      <td>${k.expires ? esc(when(k.expires)) : `<span class="hint">never</span>`}</td>
      <td>${k.revoked ? `<span class="chip">revoked ${esc(when(k.revoked))}</span>` : k.live ? `<span class="chip ok">live</span>` : `<span class="chip warn">expired</span>`}</td>
      <td>${k.revoked ? "" : `<button class="small ghost danger" data-revoke-key="${esc(k.id)}">Revoke</button>`}</td></tr>`).join("");
  return `<tr class="keys-row" data-keys-of="${esc(i.clientId)}"><td colspan="${colspan}">
    <table><tr><th>key</th><th>ends in</th><th>label</th><th>made</th><th>expires</th><th>state</th><th></th></tr>${rows || `<tr><td colspan="7" class="hint">No key yet.</td></tr>`}</table>
    <div class="row"><input data-key-label placeholder="label (optional)" aria-label="Label of the next key of ${esc(i.clientId)}">
      <label class="check">expires <input type="datetime-local" data-key-expires aria-label="When the next key of ${esc(i.clientId)} expires (optional)"></label>
      <button class="small" data-make-key>${answer.hasKey ? "Rotate: make a second key" : "Make a key"}</button></div>
    <p class="hint">A key is shown once; only its hash is kept. ${info("A second key starts a rotation: both work until the old one is revoked; a third is refused. Revoking disconnects the identity's hosts and ends a person's session.")}</p>
  </td></tr>`;
}

function matchesIdentity(i, q) {
  if (!q) return true;
  const hay = [i.clientId, i.name, i.account, i.description, i.role, ...(i.groups ?? []), ...(i.pipelines ?? [])]
    .filter(Boolean).join("\n").toLowerCase();
  return hay.includes(q);
}

// The identities of a kind, read only: a change is made in the panel `Edit` opens, which is the form that adds one.
function renderIdentityTable(kind, items) {
  const tokens = (list, none) => list.length ? list.map((t) => `<span class="chip">${esc(t)}</span>`).join(" ") : `<span class="hint">${none}</span>`;
  const summary = {
    node: { heads: ["node name", "groups"], cells: (i) => [`<code>${esc(i.name)}</code>`, tokens(i.groups, "none")] },
    launcher: { heads: ["pipelines it may launch"], cells: (i) => [tokens(i.pipelines ?? [], "none: it launches nothing")] },
    monitor: { heads: [], cells: () => [] },
    person: { heads: ["role"], cells: (i) => [esc(i.role ?? "")] },
  }[kind];
  if (!summary) return "";
  const stateOf = (i) => [
    i.enabled ? "" : `<span class="chip warn" title="Refused everywhere">disabled</span>`,
    kind === "node" && i.runner ? `<span class="chip" title="No data, serves every group, needs no matrix row. Host runs with --runner.">runner</span>` : "",
    kind === "node" ? (i.connected ? `<span class="chip ok">connected</span>` : `<span class="chip">offline</span>`) : "",
  ].filter(Boolean).join(" ");
  const columns = 5 + summary.heads.length;
  const q = idSearch.trim().toLowerCase();
  const filtered = items.filter((i) => matchesIdentity(i, q));
  const rows = filtered.map((i) => `
      <tr data-identity="${esc(i.clientId)}" class="${i.clientId === editing ? "editing" : ""}">
        <td><code>${esc(i.clientId)}</code>${i.account ? `<div class="hint">${esc(i.account)}</div>` : ""}</td>
        <td>${verification(i)}</td>
        ${summary.cells(i).map((cell) => `<td class="wrap">${cell}</td>`).join("")}
        <td class="wrap">${esc(i.description)}</td>
        <td>${stateOf(i)}</td>
        <td class="actions-cell">
          <button class="small" data-edit-identity>Edit</button>
          ${kind === "node" ? `<button class="small ghost" data-reconnect ${i.connected ? "" : "disabled"} title="Drop its control connection: its host connects again, under its current groups">Reconnect</button>` : ""}
          <button class="small ghost danger" data-remove-identity>Remove</button>
        </td>
      </tr>${keysRow(i, columns)}`).join("");
  return `<table><tr><th>client</th><th>verified by</th>${summary.heads.map((h) => `<th>${h}</th>`).join("")}<th>description</th><th>state</th><th></th></tr>
      ${rows || `<tr><td colspan="${columns}" class="hint">${items.length ? "No matching identity." : `No ${kind} configured yet.`}</td></tr>`}</table>`;
}

function isFlowAudit(entry) {
  return /\bmatrix\b|\bflow\b|\bedges?\b/i.test(entry.change || "");
}

function render() {
  if (!host || !rights) return;
  const groups = rights.groups;

  if (!activeTab) {
    const firstWithItems = KINDS.find((k) => rights.identities.some((i) => i.kind === k.id));
    activeTab = firstWithItems ? firstWithItems.id : "node";
  }
  const currentKind = KINDS.find((k) => k.id === activeTab) || KINDS[0];
  const items = rights.identities.filter((i) => i.kind === currentKind.id);
  const edited = editing ? rights.identities.find((i) => i.clientId === editing) : null;
  if (editing && !edited) editing = null;
  const panel = edited ? addForm(KINDS.find((k) => k.id === edited.kind) || currentKind, edited) : adding ? addForm(currentKind) : "";
  const tabs = KINDS.map((k) => {
    const count = rights.identities.filter((i) => i.kind === k.id).length;
    return `<button class="${k.id === currentKind.id ? "active" : ""}" data-kind-tab="${k.id}">${k.label} <span class="hint">${count}</span></button>`;
  }).join("");

  // What a host proposes for itself is untrusted text: shown escaped, and the administrator decides every field.
  const nameFrom = (proposed) => proposed.toLowerCase().replace(/[^a-z0-9-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 63);
  const pending = (rights.pending || []).map((p) => {
    const name = nameFrom(p.proposedName || p.subject);
    return `
    <tr data-pending="${esc(p.subject)}">
      <td><code>${esc(p.subject)}</code>${Object.entries(p.labels || {}).map(([k, v]) => `<div class="hint">${esc(k)}: ${esc(v)}</div>`).join("")}</td>
      <td class="wrap">${esc(p.proposedName)}<div class="hint">${esc(p.description)}</div></td>
      <td class="hint wrap">${p.bricks.length ? p.bricks.map(esc).join(", ") : "no brick"}</td>
      <td><input class="mono narrow" data-field="name" value="${esc(name)}" aria-label="Node name for ${esc(p.subject)}"></td>
      <td><input class="mono" data-field="groups" value="${esc(freeGroup(name))}" placeholder="groups, separated by commas" list="groups-list" aria-label="Groups for ${esc(p.subject)}, separated by commas"></td>
      <td class="actions-cell">
        <button class="small primary" data-accept>Accept</button>
        <button class="small ghost" data-ignore title="Snooze 24 h">Ignore for 24 h</button>
      </td>
    </tr>`;
  }).join("");

  const identityAudit = (rights.audit || []).filter((a) => !isFlowAudit(a)).slice(0, 30);
  const kept = typed();
  const focused = focusOf();
  host.innerHTML = `
    <div class="view-head"><h1>Identities</h1>
      <p class="hint">Who connects to this coordinator: nodes, launchers, monitors and persons. ${info("Identities are verified by a key this coordinator makes or by a trusted identity provider. The coordinator sets the name, groups and role, never the token or the node.")} <a href="#/flows">Flow matrix in Flows →</a></p></div>

    ${rights.idp ? `<section class="card">
      <h2>Identity provider</h2>
      <p class="hint">External OpenID Connect provider: trusted for <code>${esc(rights.idp.grant)}</code> tokens for this audience. A token names its client (<code>sub</code>) only.</p>
      <table class="kv-table">
        <tr><th>issuer</th><td><code>${esc(rights.idp.issuer)}</code></td></tr>
        <tr><th>audience</th><td><code>${esc(rights.idp.audience)}</code></td></tr>
      </table>
      <p class="hint">A node host presents its token on the control channel and gives its pipeline node a token provider for the data hub.</p>
    </section>` : `<section class="card">
      <h2>Identity provider</h2>
      <p class="hint">None: identities are verified by keys this coordinator makes.</p>
    </section>`}

    ${pending ? `<section class="card">
      <h2>Waiting for approval <span class="hint">${rights.pending.length}</span></h2>
      <p class="hint">Valid provider token, unknown identity. It only <i>proposes</i> its name and bricks; you set node name and groups. ${info("Nothing runs on it and it has no group until you accept it.")}</p>
      <table><tr><th>client</th><th>proposes</th><th>bricks</th><th>node name</th><th>groups</th><th></th></tr>${pending}</table>
    </section>` : ""}

    <section class="card">
      <div class="card-head"><h2>Identities <span class="hint">who</span></h2>${edited ? "" : `<button data-add>${adding ? "Cancel" : "Add an identity"}</button>`}</div>
      ${panel}
      <datalist id="groups-list">${groups.map((g) => `<option>${esc(g)}</option>`).join("")}</datalist>
      <div class="kind-tabs-bar">
        <div class="kind-tabs">${tabs}</div>
        <input id="id-search" type="search" value="${esc(idSearch)}" placeholder="Filter identities…" aria-label="Filter identities" autocomplete="off">
      </div>
      ${renderIdentityTable(currentKind.id, items)}
      <p class="hint">${currentKind.desc}</p>
    </section>

    <section class="card"><h2>Identity audit</h2>
      ${identityAudit.map((a) => `<div class="audit"><span class="hint">${esc(new Date(a.at).toLocaleString())}${a.by ? ` · ${esc(a.by)}` : ""}</span> ${esc(a.change)}</div>`).join("") || `<p class="hint">No identity change yet.</p>`}
    </section>`;
  restore(kept, focused);
  shapeForm();
  syncChips();
}

function addForm(kind, identity = null) {
  const edit = identity !== null;
  const val = (text) => (edit ? ` value="${esc(text ?? "")}"` : "");
  const field = (id, label, control, hint, extra = "") =>
    `<div class="field ${extra}"><div class="flabel"><label for="${id}">${label}</label>${hint ? info(hint) : ""}</div>${control}</div>`;
  const fixed = (label, text, hint) => `<div class="field"><div class="flabel"><span>${label}</span>${info(hint)}</div><span class="static">${text}</span></div>`;
  const check = (id, label, hint, on) => `<span class="check-tip"><label class="check"><input type="checkbox" id="${id}"${on ? " checked" : ""}> ${label}</label>${info(hint)}</span>`;
  const chips = (into, tokens, runnerGroups = []) => tokens.length
    ? `<div class="chips">${tokens.map((t) => `<button type="button" class="chip-toggle" data-into="${into}" data-toggle-token="${esc(t)}"${runnerGroups.includes(t) ? ` data-runner-group="1"` : ""}>${esc(t)}</button>`).join("")}</div>`
    : "";
  const parts = edit
    ? [
      fixed("Client id", `<code>${esc(identity.clientId)}</code>`, "An identity keeps its id: remove it and add another to change it."),
      fixed("Verified by", identity.auth === "key" ? "A key this coordinator makes" : "The identity provider", "Fixed when the identity is added. Keys are made and revoked from its row."),
      `<input type="hidden" id="a-auth" value="${esc(identity.auth)}">`,
    ]
    : [
      field("a-id", "Client id", `<input id="a-id" class="mono" autocomplete="off">`, "Unique among every identity. It names this one in the audit and in the run history."),
      rights.idp
        ? field("a-auth", "Verified by", `<select id="a-auth"><option value="key">A key this coordinator makes</option><option value="idp" selected>The identity provider</option></select>`,
          "A key is shown once, when you create the identity.")
        : `<input type="hidden" id="a-auth" value="key">`,
    ];
  const checks = [];
  if (kind.id === "node") {
    parts.push(
      field("a-name", "Name in jobs", `<input id="a-name" class="mono" autocomplete="off"${edit ? val(identity.name) : ` placeholder="same as the client id"`}>`,
        `What a job writes in brick:<name>/<brick>. Lowercase letters, digits and “-”.${edit ? " Changing it cuts the node's connections: its host announces again under the new name." : ""}`),
      field("a-groups", "Groups", `<input id="a-groups" class="mono" autocomplete="off"${val(identity?.groups.join(", "))}>${chips("a-groups", rights.groups, rights.runnerGroups || [])}`,
        `Separated by commas. Flows says what a group may send to another.${edit ? " A change cuts the node's connections." : ""}`, "wide"));
    checks.push(check("a-runner", "Runner", "Hosts no data. It serves every group and needs no row of the matrix. Its host starts with --runner.", edit && identity.runner));
  } else if (kind.id === "launcher") {
    parts.push(field("a-pipelines", "Pipelines it may launch", `<input id="a-pipelines" class="mono" autocomplete="off"${val((identity?.pipelines ?? []).join(", "))}>${chips("a-pipelines", pipelineIds)}`,
      "Separated by commas. None listed, none launched.", "wide"));
  } else if (kind.id === "person") {
    parts.push(
      field("a-role", "Role", `<select id="a-role">${ROLES.map((r) => `<option${edit && r === identity.role ? " selected" : ""}>${r}</option>`).join("")}</select>`,
        "Cumulative: an admin is also a designer and a reader."),
      `<div class="field" data-for="person-idp"><div class="flabel"><label for="a-account">Account at the provider</label>${info("Its value for the roles claim, an email by default; compared without case.")}</div><input id="a-account" class="mono" autocomplete="off"${val(identity?.account)}></div>`);
  }
  if (edit) checks.push(check("a-enabled", "Enabled", "A disabled identity is refused everywhere, and its replicas are cut at once.", identity.enabled));
  parts.push(field("a-description", "Description (optional)", `<input id="a-description"${val(identity?.description)}>`, "", "wide"));
  if (checks.length) parts.push(`<div class="field wide checks">${checks.join("")}</div>`);
  return `<form class="add-identity"${edit ? ` data-editing="${esc(identity.clientId)}"` : ""}>
      <input type="hidden" id="a-kind" value="${kind.id}">
      <h3>${edit ? `Edit ${kind.id} <code>${esc(identity.clientId)}</code>` : `New ${kind.id}`}</h3>
      <div class="form-grid">${parts.join("")}</div>
      <div class="row">${edit
        ? `<button type="submit" class="primary" data-save-edit>Save</button><button type="button" class="ghost" data-cancel-edit>Cancel</button>`
        : `<button type="submit" class="primary" data-create>Create</button><button type="button" class="ghost" data-add>Cancel</button>`}</div>
    </form>`;
}

function toggleToken(chip) {
  const input = document.getElementById(chip.dataset.into);
  if (!input) return;
  const list = groupsOf(input.value);
  const at = list.indexOf(chip.dataset.toggleToken);
  if (at >= 0) list.splice(at, 1); else list.push(chip.dataset.toggleToken);
  input.value = list.join(", ");
  syncChips();
}

function syncChips() {
  for (const chip of host.querySelectorAll("[data-toggle-token]"))
    chip.classList.toggle("on", groupsOf(document.getElementById(chip.dataset.into)?.value ?? "").includes(chip.dataset.toggleToken));
}

function slotOf(el) {
  if (el.id === "id-search") return JSON.stringify(["search"]);
  const owner = el.closest("[data-pending], [data-identity], [data-keys-of], .add-identity");
  if (!owner) return null;
  const who = owner.matches(".add-identity") ? ["add", owner.dataset.editing ?? ""] : owner.matches("[data-pending]") ? ["pending", owner.dataset.pending]
    : owner.matches("[data-identity]") ? ["identity", owner.dataset.identity] : ["keys", owner.dataset.keysOf];
  const field = el.dataset.field ?? (el.hasAttribute("data-key-label") ? "label" : el.hasAttribute("data-key-expires") ? "expires" : el.id);
  return field ? JSON.stringify([...who, field]) : null;
}

const fieldsOf = (scope) => scope.querySelectorAll("input, select");
const baseline = (el) => el.type === "checkbox" ? el.defaultChecked : el.tagName === "SELECT" ? ([...el.options].find((o) => o.defaultSelected) ?? el.options[0])?.value : el.defaultValue;
const current = (el) => (el.type === "checkbox" ? el.checked : el.value);
const put = (el, value) => { if (el.type === "checkbox") el.checked = value; else el.value = value; };

function typed() {
  const kept = new Map();
  for (const el of fieldsOf(host)) {
    const slot = slotOf(el);
    if (slot && current(el) !== baseline(el)) kept.set(slot, { value: current(el), proposed: el.dataset.proposed });
  }
  return kept;
}

function focusOf() {
  const el = document.activeElement;
  if (!el || !host.contains(el) || !el.matches("input, select")) return null;
  let start = null, end = null;
  try { start = el.selectionStart; end = el.selectionEnd; } catch { /* a field with no caret */ }
  return { slot: slotOf(el), start, end };
}

function restore(kept, focused) {
  for (const el of fieldsOf(host)) {
    const slot = slotOf(el);
    const text = kept.get(slot);
    if (text && (el.tagName !== "SELECT" || [...el.options].some((o) => o.value === text.value))) put(el, text.value);
    if (text?.proposed !== undefined) el.dataset.proposed = text.proposed;
    if (focused && slot && slot === focused.slot) {
      el.focus({ preventScroll: true });
      if (focused.start !== null) try { el.setSelectionRange(focused.start, focused.end); } catch { /* a field with no caret */ }
    }
  }
}

const slotsIn = (scope) => new Set([...fieldsOf(scope)].map(slotOf).filter(Boolean));
function settle(sent) {
  for (const el of fieldsOf(host)) if (sent.has(slotOf(el))) put(el, baseline(el));
}

function hasUnsavedForm() {
  const form = host?.querySelector(".add-identity");
  if (!form) return false;
  for (const el of fieldsOf(form)) {
    const slot = slotOf(el);
    if (slot && current(el) !== baseline(el)) return true;
  }
  return false;
}

const discardUnsaved = () => !hasUnsavedForm() || confirm("Unsaved identity changes will be lost. Continue?");

function focusForm() {
  const form = host.querySelector(".add-identity");
  form?.scrollIntoView({ block: "nearest" });
  form?.querySelector("input:not([type=hidden]):not(:disabled), select:not(:disabled)")?.focus({ preventScroll: true });
}

function shapeForm() {
  const kind = document.getElementById("a-kind")?.value;
  if (!kind) return;
  const auth = document.getElementById("a-auth").value;
  for (const el of host.querySelectorAll(".add-identity [data-for]"))
    el.hidden = el.dataset.for !== kind && !(el.dataset.for === "person-idp" && kind === "person" && auth === "idp");
  if (kind === "node") {
    const isRunner = document.getElementById("a-runner")?.checked ?? false;
    for (const chip of host.querySelectorAll('.add-identity [data-into="a-groups"]'))
      chip.hidden = (chip.dataset.runnerGroup === "1") !== isRunner;
  }
}

function onInput(e) {
  if (e.target.id === "id-search") { idSearch = e.target.value; render(); return; }
  if (e.target.id === "a-groups" || e.target.id === "a-pipelines") syncChips();
}

function onSubmit(e) {
  const form = e.target.closest?.(".add-identity");
  if (!form) return;
  e.preventDefault();
  const submit = form.querySelector("[data-create], [data-save-edit]");
  if (submit && !submit.disabled) submit.click();
}

function onKeyDown(e) {
  const { key: pressed } = e;
  if (pressed !== "Escape" || !e.target.closest?.(".add-identity")) return;
  if (!discardUnsaved()) return;
  editing = null;
  adding = false;
  render();
}

function onChange(e) {
  const t = e.target;
  if (t.id === "a-auth" || t.id === "a-runner") shapeForm();
  else if ((t.id === "a-id" || t.id === "a-name") && !document.querySelector(".add-identity[data-editing]")) {
    const groups = document.getElementById("a-groups");
    const name = document.getElementById("a-name")?.value.trim() || document.getElementById("a-id").value.trim();
    if (groups && (!groups.value || groups.dataset.proposed === groups.value) && name) {
      groups.value = groups.dataset.proposed = freeGroup(name);
      syncChips();
    }
  }
}

function usageOf(identity) {
  const origin = location.origin;
  if (identity.kind === "node") return [
    "Put the key in the node's environment, never on its command line:",
    "  export DTPIPE_NODE_KEY=…   (paste the key after the =)",
    "Then start the node:",
    `  dtpipe node --name ${identity.clientId} --coordinator ${origin} --client-secret '\${{DTPIPE_NODE_KEY}}'`,
    "Or keep it in the keyring: --client-secret keyring://<alias>.",
  ].join("\n");
  if (identity.kind === "person") return [
    `Sign in at ${origin}/account/login with it, or open the studio with the key in a variable:`,
    "  export DTPIPE_KEY=…   (paste the key after the =)",
    `  dtpipe studio --coordinator ${origin} --key '\${{DTPIPE_KEY}}'`,
  ].join("\n");
  return [
    `A ${identity.kind} exchanges it for a token: POST ${origin}/connect/token with grant_type=client_credentials,`,
    `client_id=${identity.clientId} and the key as client_secret, read from its environment or a secret store, never from a command line.`,
  ].join("\n");
}

function showKey(identity, made, usage) {
  const dialog = document.createElement("dialog");
  dialog.className = "key-window";
  dialog.innerHTML = `
    <h2>Key ${esc(made.id)} of <code>${esc(identity.clientId)}</code></h2>
    <p class="hint">Shown once; ends in …${esc(made.hint)}. Closing this window forgets it.</p>
    <code class="mono key-secret" data-key-secret></code>
    <div class="row"><button class="primary" data-copy-key>Copy the key</button></div>
    <div class="key-scroll"><h3>How to use it</h3>
    <pre class="usage">${esc(usage)}</pre></div>
    <div class="row"><button data-close-key>Close</button></div>`;
  const secret = dialog.querySelector("[data-key-secret]");
  secret.textContent = made.key;
  const close = () => { secret.textContent = ""; dialog.remove(); };
  dialog.addEventListener("close", close);
  dialog.querySelector("[data-close-key]").addEventListener("click", () => dialog.close());
  dialog.querySelector("[data-copy-key]").addEventListener("click", () =>
    navigator.clipboard.writeText(secret.textContent).then(() => toast("Key copied.", "info"), () => toast("The browser refused to copy: select the key and copy it.")));
  document.body.append(dialog);
  dialog.showModal();
}

async function makeKey(identity, usage, label, expires) {
  showKey(identity, await api(`/api/rights/identities/${encodeURIComponent(identity.clientId)}/keys`, { label: label || null, expires: expires || null }), usage);
}

async function onClick(e) {
  const b = e.target.closest("button");
  if (!b || b.disabled) return;
  const row = b.closest("[data-identity]");
  const keys = b.closest("[data-keys-of]");
  const waiting = b.closest("[data-pending]");
  const page = visit;
  try {
    if (b.dataset.toggleToken !== undefined) {
      toggleToken(b);
      return;
    } else if (b.dataset.kindTab !== undefined) {
      if (b.dataset.kindTab !== activeTab && !discardUnsaved()) return;
      activeTab = b.dataset.kindTab;
      editing = null;
      render();
      return;
    } else if (b.dataset.accept !== undefined) {
      const subject = waiting.dataset.pending;
      await api(`/api/rights/pending/${encodeURIComponent(subject)}/accept`, {
        name: waiting.querySelector('[data-field="name"]').value.trim(),
        groups: groupsOf(waiting.querySelector('[data-field="groups"]').value),
      });
      if (page === visit) activeTab = "node";
      toast(`${subject} accepted: its host joins on its next attempt.`, "info");
    } else if (b.dataset.ignore !== undefined) {
      await api(`/api/rights/pending/${encodeURIComponent(waiting.dataset.pending)}/ignore`, {});
      toast(`${waiting.dataset.pending} set aside for 24 hours.`, "info");
    } else if (b.dataset.add !== undefined) {
      if (!discardUnsaved()) return;
      adding = editing !== null || !adding;
      editing = null;
      render();
      if (adding) focusForm();
      return;
    } else if (b.dataset.editIdentity !== undefined) {
      if ((editing !== row.dataset.identity || adding) && !discardUnsaved()) return;
      editing = row.dataset.identity;
      adding = false;
      render();
      focusForm();
      return;
    } else if (b.dataset.cancelEdit !== undefined) {
      editing = null;
      render();
      return;
    } else if (b.dataset.create !== undefined) {
      b.disabled = true;
      try {
        const v = (id) => document.getElementById(id).value.trim();
        const identity = { clientId: v("a-id"), description: v("a-description"), kind: v("a-kind"), auth: v("a-auth") };
        if (identity.kind === "node") Object.assign(identity, { name: v("a-name") || null, groups: groupsOf(v("a-groups")), runner: document.getElementById("a-runner").checked });
        if (identity.kind === "launcher") identity.pipelines = groupsOf(v("a-pipelines"));
        if (identity.kind === "person") Object.assign(identity, { role: v("a-role"), account: identity.auth === "idp" ? v("a-account") : null });
        const usage = usageOf(identity);
        await api("/api/rights/identities", identity);
        if (page === visit) { activeTab = identity.kind; adding = false; }
        if (identity.auth === "key") {
          if (page === visit) openKeys.add(identity.clientId);
          await makeKey(identity, usage);
        } else toast(`${identity.clientId} created: the identity provider verifies it.`, "info");
      } finally {
        if (b.isConnected) b.disabled = false;
      }
    } else if (b.dataset.keys !== undefined) {
      const id = row.dataset.identity;
      if (openKeys.delete(id)) { render(); return; }
      openKeys.add(id);
      await listKeys(id);
      if (page === visit) render();
      return;
    } else if (b.dataset.makeKey !== undefined) {
      const id = keys.dataset.keysOf;
      const expires = keys.querySelector("[data-key-expires]").value;
      const sent = slotsIn(keys);
      const identity = rights.identities.find((i) => i.clientId === id);
      await makeKey(identity, usageOf(identity), keys.querySelector("[data-key-label]").value.trim(), expires ? new Date(expires).toISOString() : null);
      if (page === visit) settle(sent);
    } else if (b.dataset.revokeKey !== undefined) {
      const id = keys.dataset.keysOf;
      if (!confirm(`Revoke key ${b.dataset.revokeKey} of ${id}? Its hosts disconnect and its sessions end.`)) return;
      await api(`/api/rights/identities/${encodeURIComponent(id)}/keys/${encodeURIComponent(b.dataset.revokeKey)}/revoke`, {});
      toast(`Key ${b.dataset.revokeKey} of ${id} revoked.`, "info");
    } else if (b.dataset.saveEdit !== undefined) {
      const id = editing;
      const identity = rights.identities.find((i) => i.clientId === id);
      if (!identity) {
        editing = null;
        render();
        toast(`${id} no longer exists.`);
        return;
      }
      b.disabled = true;
      try {
        const v = (name) => document.getElementById(name).value.trim();
        const body = { clientId: id, description: document.getElementById("a-description").value, enabled: document.getElementById("a-enabled").checked };
        if (identity.kind === "node") Object.assign(body, { name: v("a-name"), groups: groupsOf(v("a-groups")), runner: document.getElementById("a-runner").checked });
        if (identity.kind === "launcher") body.pipelines = groupsOf(v("a-pipelines"));
        if (identity.kind === "person") Object.assign(body, { role: v("a-role"), account: identity.auth === "idp" ? v("a-account") : undefined });
        if (identity.kind === "node" && identity.connected && identity.enabled && !body.enabled
          && !confirm(`Disable ${id}? Its hosts are cut at once and refused when they connect again, and the runs placed on them end.`)) return;
        await api(`/api/rights/identities/${encodeURIComponent(id)}`, body, "PUT");
        if (page === visit) { editing = null; render(); }
        toast(`${id} saved.`, "info");
      } finally {
        if (b.isConnected) b.disabled = false;
      }
    } else if (b.dataset.reconnect !== undefined) {
      const { disconnected } = await api(`/api/rights/identities/${encodeURIComponent(row.dataset.identity)}/reconnect`, {});
      toast(`${plural(disconnected, "control connection")} dropped: the host reconnects with a new token.`, "info");
    } else if (b.dataset.removeIdentity !== undefined) {
      const id = row.dataset.identity;
      if (!confirm(`Remove ${id}? It obtains no more tokens, and its node is disconnected.`)) return;
      await api(`/api/rights/identities/${encodeURIComponent(id)}`, undefined, "DELETE");
      if (page === visit) openKeys.delete(id);
    }
    if (page !== visit) return;
    await load();
  } catch (err) {
    toast(err.message);
  }
}
