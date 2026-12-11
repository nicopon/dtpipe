// Nodes: every node and runner by the group its identity holds, the bricks each offers by the reference a job makes to them,
// a preview and a brick's text read by the node itself when asked, and what each replica announces. What the page filters, shows
// and selects (a node, a brick of that node, the tab of the brick, the mode) is in its address, written without a navigation: a
// `hashchange` would draw the view again from the top.
import { api, can, csvTable, cursorOrigin, esc, icon, info, plural, protectionOf, protectionWord, store, tagOf, valuesLine } from "./core.js";

const SMALL_PAGE = 12;   // up to this many nodes the groups and the nodes are open as the page opens
const PAGE = 80;         // the rows of the bricks table before "more"
const SORTS = ["kind", "brick", "node", "groups", "parameters", "cursor", "version", "state"];
const FACETS_OF_BRICKS = ["params", "cursor"];
const STRIP_ALERTS = 8;
const NO_GROUP = "";
const TABS = [["overview", "Overview"], ["parameters", "Parameters"], ["cursor", "Cursor"], ["yaml", "YAML"], ["replicas", "Replicas"], ["preview", "Preview"]];
const VALUES_SHOWN = 8;    // the values of an enum a parameter lists before "+N more"
const FILTER_ABOVE = 50;   // the parameters of a brick beyond which the tab offers a filter
const CAPABILITY_TITLES = {
  "raw-fragments": "Accepts fragments that are not its own bricks (set by its owner).",
  "brick-cursors": "Says what each of its bricks does with a cursor.",
};
const ANY = "*";         // the matrix's word for every group, drawn as the pseudo zone "any group"
const YAML_WORDS = new Set(["true", "false", "null", "yes", "no", "on", "off", "y", "n", "~"]);

let host = null;
let parts = null;        // the containers of the shell, by name
let by = null;           // the bricks of the render in hand, by node, and the nodes by name
let readSeq = 0;         // the read of the drawer's Preview in hand: an answer that is not the latest is dropped
let useSeq = 0;          // the same for the read of where the brick is used
let textSeq = 0;         // the same for the read of the brick's text from its node
let drawn = [];          // the matrix rows the Map draws as arrows: [from, to] among the zones it shows
const S = fresh();
const previews = {};         // brick key -> html, the row shortcut that reads with no value

function fresh() {
  return {
    view: "groups", q: "", group: "", has: new Set(), kind: "", state: "", sel: "", sort: "brick", desc: false, by: "", limit: PAGE,
    roomy: true,                  // whether the page is small enough to open every group and node
    toggled: new Map(),           // "g:<group>" and "n:<node>@<group>" -> whether the person opened it
    brick: "", tab: "overview",   // the brick of the node `sel` the drawer shows, and its tab
    ...freshBrick(),
  };
}

// What the drawer of a brick holds besides its address, which a render the stream asks for must not lose.
function freshBrick() {
  return {
    pfilter: "",                  // the filter of the Parameters tab
    more: new Set(),              // the parameters whose every value is listed
    values: new Map(),            // the Preview's chosen values, name -> text (an empty text is no value)
    pv: { key: "", html: "" },    // the Preview's last read: the brick it was for, and what it said
    use: { key: "", data: null, error: "" },   // where the brick is used, read when its drawer opens: the brick it was for, the answer or its refusal
    tx: { key: "", html: "" },    // the brick's text, read from its node when a designer asks: the brick it was for, the text or the refusal
  };
}

export function mount(el, params = [], query = new URLSearchParams()) {
  host = el;
  parts = null;
  Object.assign(S, fresh());
  readSeq++;
  useSeq++;
  textSeq++;
  for (const key of Object.keys(previews)) delete previews[key];
  S.roomy = store.nodes.length <= SMALL_PAGE;
  S.view = ["bricks", "map"].includes(query.get("view")) ? query.get("view") : "groups";
  S.q = query.get("q") ?? "";
  S.group = query.get("group") ?? "";
  S.has = new Set((query.get("has") ?? "").split(",").filter((w) => FACETS_OF_BRICKS.includes(w)));
  S.kind = ["source", "sink"].includes(query.get("kind")) ? query.get("kind") : "";
  S.state = ["problems", "offline"].includes(query.get("state")) ? query.get("state") : "";
  S.sort = SORTS.includes(query.get("sort")) ? query.get("sort") : "brick";
  S.desc = query.get("dir") === "desc";
  S.by = ["node", "group"].includes(query.get("by")) ? query.get("by") : "";
  S.sel = params[0] ?? "";
  S.brick = S.sel ? params[1] ?? "" : "";
  S.tab = TABS.some(([id]) => id === query.get("tab")) ? query.get("tab") : "overview";
  host.innerHTML = `
    <div class="view-head"><h1>Nodes</h1><p class="hint">What each node offers, by group. ${info("A brick is a read or a write its owner preconfigured. dtpipe studio assembles pipelines from bricks.")}${can("admin") ? ` <a href="#/access">Flow matrix in Access →</a>` : ""}</p></div>
    <div class="nodes-bar">
      <div class="nodes-search"><input type="search" id="nodes-q" placeholder="Search nodes, bricks, parameters, values" aria-label="Search nodes, bricks, parameters and values" autocomplete="off"><span id="nodes-modes"></span></div>
      <div id="nodes-facets" class="facets"></div>
      <div id="nodes-strip" class="strip"></div>
    </div>
    <div id="nodes-body" class="nodes-layout"></div>`;
  parts = { modes: host.querySelector("#nodes-modes"), facets: host.querySelector("#nodes-facets"), strip: host.querySelector("#nodes-strip"), body: host.querySelector("#nodes-body") };
  host.querySelector("#nodes-q").value = S.q;
  host.addEventListener("click", onClick);
  host.addEventListener("input", onInput);
  host.addEventListener("change", onChange);
  host.addEventListener("mouseover", (e) => lightArrows(e.target instanceof Element ? e.target.closest(".map-zone") : null));
  host.addEventListener("focusin", (e) => lightArrows(e.target instanceof Element ? e.target.closest(".map-zone") : null));
  host.addEventListener("mouseleave", () => lightArrows(null));
  render();
}

export function update(kind) {
  if (["all", "nodes", "bricks", "deployments", "rights"].includes(kind)) render();
}

// ------------------------------------------------------------------ the address

// The address says what the page shows: the node of the drawer after the view, then its brick, the rest in its query (the tab of
// a brick among it). The bare address shows every group, as the page opens.
function writeAddress() {
  const query = new URLSearchParams();
  if (S.view !== "groups") query.set("view", S.view);
  if (S.q.trim()) query.set("q", S.q.trim());
  if (S.group) query.set("group", S.group);
  if (S.has.size) query.set("has", [...S.has].join(","));
  if (S.kind) query.set("kind", S.kind);
  if (S.state) query.set("state", S.state);
  if (S.sel && S.brick && S.tab !== "overview") query.set("tab", S.tab);
  if (S.view === "bricks") {
    if (S.sort !== "brick") query.set("sort", S.sort);
    if (S.desc) query.set("dir", "desc");
    if (S.by) query.set("by", S.by);
  }
  const text = query.toString().replace(/%2C/g, ",");
  const where = S.sel ? `/${encodeURIComponent(S.sel)}${S.brick ? `/${encodeURIComponent(S.brick)}` : ""}` : "";
  history.replaceState(null, "", `#/nodes${where}${text ? `?${text}` : ""}`);
}

function change() {
  writeAddress();
  render();
}

// ------------------------------------------------------------------ what matches

const needle = () => S.q.trim().toLowerCase();
const bricksOf = (n) => by.bricks.get(n.name) ?? [];
const paramsOf = (b) => b.parameters ?? [];
const isRunner = (n) => n.role === "Runner";
const hasBrickFilter = () => !!(needle() || S.kind || S.has.size);
const filtering = () => hasBrickFilter() || !!S.group || !!S.state;

/** What a node's own flags say is amiss, as the server reads it: a line each, never a judgement of the page. */
function alertsOf(n) {
  const out = [];
  if (!n.online) out.push({ id: "offline", level: "bad", text: "offline" });
  if (n.replicasDisagree) out.push({ id: "bricks", level: "warn", text: "replicas differ in bricks" });
  if (n.replicasDisagreeOnProtection) out.push({ id: "protection", level: "warn", text: "replicas differ in protection" });
  const below = n.replicas.filter((r) => r.belowRequiredProtection === true).length;
  if (below) out.push({ id: "below", level: "warn", text: `${plural(below, "replica")} below the minimum`, short: "replicas below the minimum" });
  return out;
}

function brickMatches(b) {
  if (S.kind && b.kind.toLowerCase() !== S.kind) return false;
  if (S.has.has("params") && !paramsOf(b).length) return false;
  if (S.has.has("cursor") && !hasCursor(b)) return false;
  const q = needle();
  if (!q) return true;
  const hay = [b.title, b.id, b.node, ...paramsOf(b).map((p) => p.name), ...paramsOf(b).flatMap((p) => p.values ?? [])].join("\n").toLowerCase();
  return hay.includes(q);
}

// The facets about the node itself: its group and what is amiss.
function nodeFits(n) {
  if (S.group && !n.groups.includes(S.group)) return false;
  if (S.state === "problems" && !alertsOf(n).length) return false;
  if (S.state === "offline" && n.online) return false;
  return true;
}

function nodeMatches(n) {
  if (!nodeFits(n)) return false;
  if (!hasBrickFilter()) return true;
  const q = needle();
  if (q && !S.kind && !S.has.size && n.name.toLowerCase().includes(q)) return true;
  return bricksOf(n).some(brickMatches);
}

const inGroup = (n, g) => (g === NO_GROUP ? n.groups.length === 0 : n.groups.includes(g));

function groupNames() {
  const names = [...new Set(store.nodes.flatMap((n) => n.groups))].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return store.nodes.some((n) => n.groups.length === 0) ? [...names, NO_GROUP] : names;
}

const groupLabel = (g) => (g === NO_GROUP ? "no group" : g);

// A group's row of the flow matrix as the rights write it, for a reader who cannot open Access: nothing is computed from it.
function matrixLine(g) {
  if (g === NO_GROUP) return "";
  const row = store.matrix?.[g];
  if (!Array.isArray(row)) return "no row in the flow matrix";
  return row.length ? `sends to ${row.join(", ")}` : "sends to nobody";
}

// ------------------------------------------------------------------ small pieces

/** `text` escaped, with what the search matches marked. */
function mark(text) {
  const s = String(text ?? "");
  const q = needle();
  const low = s.toLowerCase();
  if (!q || low.length !== s.length) return esc(s);
  let out = "", at = 0, i;
  while ((i = low.indexOf(q, at)) !== -1) {
    out += `${esc(s.slice(at, i))}<mark>${esc(s.slice(i, i + q.length))}</mark>`;
    at = i + q.length;
  }
  return out + esc(s.slice(at));
}

const fk = (...parts) => esc(parts.join("|"));

function paramsTitle(list) {
  return list.map((p) => {
    const values = p.values?.length ? ` (${p.values.length > 6 ? `${p.values.slice(0, 6).join("|")}|… ${p.values.length}` : p.values.join("|")})` : "";
    return `${p.name}: ${p.type}${values}${p.default != null ? ` · default ${p.default}` : ""}${p.cursor ? ` · cursor ${p.cursor}` : ""}`;
  }).join("\n");
}

/** The sliders and their number: `count` parameters of one brick, or the bricks of a set that declare some. */
function paramMark(count, label, title) {
  return count ? `<span class="pmark" title="${esc(title)}">${icon("sliders", label)}<span class="n">${count}</span></span>` : "";
}

const brickParamMark = (b) => {
  const list = paramsOf(b);
  return paramMark(list.length, plural(list.length, "parameter"), paramsTitle(list));
};

const setParamMark = (bricks) => {
  const n = bricks.filter((b) => paramsOf(b).length).length;
  return paramMark(n, `${plural(n, "brick")} with parameters`, `${plural(n, "brick")} declare parameters`);
};

// What a node announced of a brick's cursor, as the server wrote it: `keeps` (a sink, with its column), `reads` (a source, with the default
// of its token), `none`, or `unknown` for a node that does not say. An absent state, or a word this page does not know, is unknown, never none:
// a mark is drawn for what was announced and for nothing the parameters suggest.
const cursorState = (b) => {
  const state = b.cursorUse?.state;
  return state === "none" || state === "keeps" || state === "reads" ? state : "unknown";
};
const hasCursor = (b) => cursorState(b) === "keeps" || cursorState(b) === "reads";
// The parameters the brick declares `per-value`: they key the cursor the coordinator keeps, and say nothing when the brick has none.
const perValueOf = (b) => paramsOf(b).filter((p) => p.cursor === "per-value").map((p) => p.name);

function cursorWords(b) {
  const use = b.cursorUse ?? {};
  const per = perValueOf(b);
  return [cursorState(b) === "keeps" ? `keeps${use.column ? ` ${use.column}` : ""}` : "reads", per.length ? `per ${per.join(", ")}` : ""].filter(Boolean).join(" · ");
}

function cursorTitle(b) {
  const use = b.cursorUse ?? {};
  const per = perValueOf(b);
  const what = cursorState(b) === "keeps"
    ? `Keeps the highest value of ${use.column ?? "its column"}`
    : `Reads \${{cursor://|${use.default ?? ""}}}`;
  return `${what}${per.length ? `; one cursor per value of ${per.join(", ")}` : ""}`;
}

const UNKNOWN_CURSOR = "This node does not say whether the brick keeps or reads a cursor";

/** The bookmark of one brick: one mark whether it keeps or reads, the dashed one with a question mark for a node that does not say, none for none. */
function brickCursorMark(b) {
  const state = cursorState(b);
  if (state === "none") return "";
  if (state === "unknown") return `<span class="cmark unknown" title="${esc(UNKNOWN_CURSOR)}">${icon("bookmark-unknown", "cursor unknown")}</span>`;
  return `<span class="cmark" title="${esc(cursorTitle(b))}">${icon("bookmark", state === "keeps" ? "keeps a cursor" : "reads a cursor")}<span class="ctext">${esc(cursorWords(b))}</span></span>`;
}

/** The bookmarks of a set of bricks and their number: those that keep or read a cursor, then those whose node does not say. */
function setCursorMark(bricks) {
  const known = bricks.filter(hasCursor).length;
  const unknown = bricks.filter((b) => cursorState(b) === "unknown").length;
  const mark = (n, name, label, title) => (n ? `<span class="cmark ${name}" title="${esc(title)}">${icon(name === "unknown" ? "bookmark-unknown" : "bookmark", label)}<span class="n">${n}</span></span>` : "");
  return mark(known, "", `${plural(known, "brick")} with a cursor`, `${plural(known, "brick")} keep or read a cursor`)
    + mark(unknown, "unknown", `${plural(unknown, "brick")} with a cursor unknown`, `${plural(unknown, "brick")} on nodes that do not say whether they keep a cursor`);
}

function replicaDots(n) {
  const connected = n.replicas.filter((r) => r.connected).length;
  const dots = n.replicas.slice(0, 8).map((r) => `<span class="r ${r.connected ? (r.belowRequiredProtection === true ? "low" : "") : "off"}">●</span>`).join("");
  const more = n.replicas.length > 8 ? `<span class="hint">+${n.replicas.length - 8}</span>` : "";
  return `<span class="reps" role="img" aria-label="${connected} of ${plural(n.replicas.length, "replica")} connected" title="${connected} of ${plural(n.replicas.length, "replica")} connected">${dots}${more}<span class="hint">${connected}/${n.replicas.length}</span></span>`;
}

const alertChips = (n) => alertsOf(n).map((a) => `<span class="chip ${a.level}">${esc(a.text)}</span>`).join(" ");

const dotOf = (n) => (!n.online ? "" : alertsOf(n).length ? "warn" : "on");

// ------------------------------------------------------------------ the bar

function modes() {
  const button = (view, label) => `<button type="button" class="${S.view === view ? "on" : ""}" data-mode="${view}" aria-pressed="${S.view === view}" data-fk="${fk("m", view)}">${label}</button>`;
  const groupBy = S.view === "bricks"
    ? ` <label class="check">group by <select data-by aria-label="Group the bricks by">${[["", "none"], ["node", "node"], ["group", "group"]].map(([v, l]) => `<option value="${v}"${S.by === v ? " selected" : ""}>${l}</option>`).join("")}</select></label>`
    : "";
  return `<span class="modes">${button("groups", "Groups")}${button("bricks", "Bricks")}${button("map", "Map")}</span>${groupBy}`;
}

function facets() {
  const chip = (attr, value, on, label, extra = "") => `<button type="button" class="chip btn ${on ? "on" : ""}" ${attr}="${esc(value)}" aria-pressed="${on}" data-fk="${fk(attr, value)}">${extra}${label}</button>`;
  const groups = groupNames().filter((g) => g !== NO_GROUP).map((g) => chip("data-group", g, S.group === g, `${esc(g)} <span class="hint">${store.nodes.filter((n) => inGroup(n, g)).length}</span>`)).join("");
  return `${groups ? `<span class="hint">group</span> ${groups}` : ""}
    <span class="hint lead">bricks</span>
    ${chip("data-has", "params", S.has.has("params"), "with parameters", `${icon("sliders", "parameters")} `)}
    ${chip("data-has", "cursor", S.has.has("cursor"), "with cursor", `${icon("bookmark", "cursor")} `)}
    ${chip("data-kind", "source", S.kind === "source", "sources")}${chip("data-kind", "sink", S.kind === "sink", "sinks")}
    <span class="hint lead">nodes</span>
    ${chip("data-state", "problems", S.state === "problems", "need attention")}${chip("data-state", "offline", S.state === "offline", "offline")}
    ${filtering() ? `<button type="button" class="chip btn" data-clear data-fk="clear">clear ✕</button>` : ""}`;
}

function strip() {
  const nodes = store.nodes;
  const online = nodes.filter((n) => n.online).length;
  const runners = nodes.filter(isRunner).length;
  const alerts = nodes.flatMap((n) => alertsOf(n).map((a) => ({ n, a })));
  const shownNodes = nodes.filter(nodeMatches);
  const shownBricks = shownNodes.flatMap(bricksOf).filter(brickMatches);
  return `
    <span><span class="big">${online}/${nodes.length}</span> <span class="hint">nodes online</span></span>
    <span><span class="big">${nodes.length - runners}</span> <span class="hint">data ·</span> <span class="big">${runners}</span> <span class="hint">runners</span></span>
    <span><span class="big">${store.bricks.length}</span> <span class="hint">bricks</span> ${setParamMark(store.bricks)}${setCursorMark(store.bricks)}</span>
    ${alerts.length ? `<span class="hint">|</span>` : ""}
    ${alerts.slice(0, STRIP_ALERTS).map(({ n, a }) => `<button type="button" class="chip btn ${a.level}" data-select="${esc(n.name)}" title="Open ${esc(n.name)}" data-fk="${fk("alert", n.name, a.text)}">${esc(n.name)}: ${esc(a.text)}</button>`).join("")}
    ${alerts.length > STRIP_ALERTS ? `<button type="button" class="chip btn" data-state="problems" data-fk="more-alerts">+${alerts.length - STRIP_ALERTS} more</button>` : ""}
    ${filtering() ? `<span class="hint shown">shown: ${plural(shownNodes.length, "node")} · ${plural(shownBricks.length, "brick")}</span>` : ""}`;
}

// ------------------------------------------------------------------ the groups

const blockOpen = (g, shown) => {
  const key = `g:${g}`;
  if (S.toggled.has(key)) return S.toggled.get(key);
  return filtering() ? shown > 0 : S.roomy;
};

const nodeOpen = (n, g) => {
  const key = `n:${n.name}@${g}`;
  if (S.toggled.has(key)) return S.toggled.get(key);
  return hasBrickFilter() ? bricksOf(n).some(brickMatches) : S.roomy;
};

const isOpen = (b) => S.sel === b.node && S.brick === b.id;

// The title of a brick, which opens its drawer.
const brickLink = (b) => `<button type="button" class="link brick-title" data-open-brick="${esc(b.key)}" title="Open ${esc(b.title)}" data-fk="${fk("o", b.key)}">${mark(b.title)}</button>`;

function brickLine(b, withActions) {
  const dim = hasBrickFilter() && !brickMatches(b);
  return `
    <div class="brick brick-row ${b.kind.toLowerCase()} ${dim ? "dim" : ""} ${isOpen(b) ? "sel" : ""}" data-key="${esc(b.key)}">
      <span class="kind-badge ${b.kind.toLowerCase()}">${b.kind === "Source" ? "source" : "sink"}</span>
      <span class="t" title="${esc(b.description ?? "")}">${brickLink(b)} <code class="muted" title="id · version: the hash of what the node runs">${mark(b.id)} · ${esc(tagOf(b.version))}</code></span>
      ${brickParamMark(b)}${brickCursorMark(b)}
      ${withActions ? `<span class="actions"><button type="button" class="small ghost" data-open-brick="${esc(b.key)}" data-fk="${fk("d", b.key)}">details</button><button type="button" class="small ghost" data-needs="designer" data-preview="${esc(b.key)}" data-fk="${fk("p", b.key)}">preview</button></span>` : ""}
      ${withActions && previews[b.key] ? `<div class="brick-preview">${previews[b.key]}</div>` : ""}
    </div>`;
}

function nodeRow(n, g) {
  const bricks = bricksOf(n);
  const open = nodeOpen(n, g);
  const runner = isRunner(n);
  const sources = bricks.filter((b) => b.kind === "Source").length;
  const shownBricks = hasBrickFilter() ? bricks.filter(brickMatches) : bricks;
  const others = n.groups.filter((x) => x !== g);
  return `
    <div class="node-row ${S.sel === n.name ? "sel" : ""} ${n.online ? "" : "offline"}" data-node="${esc(n.name)}">
      ${bricks.length ? `<button type="button" class="fold" data-fold="${esc(`${n.name}@${g}`)}" aria-expanded="${open}" aria-label="${open ? "Hide" : "Show"} the bricks of ${esc(n.name)}" data-fk="${fk("f", n.name, g)}">${open ? "▾" : "▸"}</button>` : `<span></span>`}
      <span class="nm"><span class="dot ${dotOf(n)}"></span><button type="button" class="link" data-select="${esc(n.name)}" title="Open ${esc(n.name)}" data-fk="${fk("s", n.name, g)}">${mark(n.name)}</button>${others.map((o) => ` <span class="also" title="Also listed under ${esc(o)}">+${esc(o)}</span>`).join("")}</span>
      <span class="chip">${runner ? "runner" : "data"}</span>
      <span>${replicaDots(n)}</span>
      <span class="hint">${runner ? "—" : `${plural(bricks.length, "brick")} · ${sources} src · ${bricks.length - sources} sink`}</span>
      <span class="marks">${setParamMark(bricks)}${setCursorMark(bricks)}</span>
      <span class="alerts">${alertChips(n)}</span>
    </div>
    ${open && bricks.length ? `<div class="node-bricks">${hasBrickFilter() ? `<p class="hint">${shownBricks.length} of ${plural(bricks.length, "brick")} match.</p>` : ""}${shownBricks.map((b) => brickLine(b, true)).join("")}</div>` : ""}
    ${!bricks.length && !runner && open ? `<p class="hint pad">No brick offered.</p>` : ""}`;
}

function groupBlock(g) {
  const members = store.nodes.filter((n) => inGroup(n, g));
  const shown = members.filter(nodeMatches);
  if (filtering() && !shown.length) return "";
  if (S.group && g !== S.group) return "";
  const bricks = members.flatMap(bricksOf);
  const open = blockOpen(g, shown.length);
  // Per kind of alert, how many nodes of the group have it.
  const tally = new Map();
  for (const a of members.flatMap(alertsOf)) {
    const seen = tally.get(a.id) ?? { a, count: 0 };
    seen.count++;
    tally.set(a.id, seen);
  }
  const chips = [...tally.values()].map(({ a, count }) => `<span class="chip ${a.level}">${esc(a.short ?? a.text)} · ${count}</span>`).join(" ");
  const line = matrixLine(g);
  const rows = (filtering() ? shown : members).map((n) => nodeRow(n, g)).join("");
  return `
    <section class="grp">
      <div class="grp-head">
        <button type="button" class="grp-toggle" data-toggle-group="${esc(g)}" aria-expanded="${open}" data-fk="${fk("tg", g)}"><span class="caret" aria-hidden="true">${open ? "▾" : "▸"}</span><span class="name">${esc(groupLabel(g))}</span></button>
        <span class="chip">${members.filter((n) => n.online).length}/${members.length} online</span>
        <span class="chip">${plural(bricks.length, "brick")}</span> ${setParamMark(bricks)}${setCursorMark(bricks)}
        ${chips}
        ${line ? `<span class="hint matrix-line" title="This group's row of the flow matrix, as the rights write it">${esc(line)}</span>` : ""}
      </div>
      ${open ? `<div class="grp-body">${rows}</div>` : ""}
    </section>`;
}

function groupsView() {
  const sections = groupNames().map(groupBlock).join("");
  return sections || `<p class="hint">${store.nodes.length ? "Nothing matches." : "No node connected yet."}</p>`;
}

// ------------------------------------------------------------------ the map

// The home of a node is the first group its identity lists; under each other group it holds, a ghost stands for it, so a node is one
// tile and is counted once. The arrows are the rows of the flow matrix as the rights write them, among the zones shown: nothing is
// computed from them, and a row naming a group no zone shows is counted aside, never drawn.
const mapTile = (n, g) => {
  const ghost = n.groups[0] !== undefined && n.groups[0] !== g;
  const kind = isRunner(n) ? "runner" : "data";
  return `<button type="button" class="map-tile ${ghost ? "ghost" : ""} ${n.online ? "" : "offline"} ${S.sel === n.name ? "sel" : ""}" data-select="${esc(n.name)}" data-fk="${fk("mt", n.name, g)}" title="${esc(n.name)} (${kind})${ghost ? `: listed under ${esc(n.groups[0])}` : ""}"><span class="dot ${dotOf(n)}"></span><span class="tn">${mark(n.name)}</span>${ghost ? `<span class="gh" aria-label="also in ${esc(n.groups[0])}">↗</span>` : `<span class="tk">${kind}</span>`}</button>`;
};

function mapZone(g, open) {
  const members = store.nodes.filter((n) => inGroup(n, g));
  const shown = filtering() ? members.filter(nodeMatches) : members;
  if (filtering() && !shown.length) return null;
  const line = matrixLine(g);
  return `
    <section class="map-zone ${open.has(g) ? "open" : ""}" data-zone="${esc(g)}">
      <div class="map-head">
        <button type="button" class="map-name" data-zone-group="${esc(g)}" data-fk="${fk("mz", g)}" title="${esc(`Show ${groupLabel(g)} in the Groups view${line ? `. ${line}` : ""}`)}">${esc(groupLabel(g))}</button>
        <span class="chip">${members.filter((n) => n.online).length}/${members.length}</span>
        ${open.has(g) ? `<span class="chip open" title="A group of a runner: flows to and from it are allowed without a row of the flow matrix">open</span>` : ""}
      </div>
      <div class="map-tiles">${shown.map((n) => mapTile(n, g)).join("")}</div>
    </section>`;
}

function mapView() {
  const open = new Set(store.runnerGroups);
  const rows = Object.entries(store.matrix ?? {}).flatMap(([from, targets]) => (Array.isArray(targets) ? targets : []).map((to) => [from, to]));
  const zones = groupNames().filter((g) => !S.group || g === S.group).map((g) => [g, mapZone(g, open)]).filter(([, html]) => html);
  const present = new Set(zones.filter(([g]) => g !== NO_GROUP).map(([g]) => g.toLowerCase()));
  const hasAny = rows.some(([from, to]) => from === ANY || to === ANY);
  const key = (g) => (g === ANY ? ANY : g.toLowerCase());
  const here = (g) => g === ANY ? hasAny : present.has(key(g));
  drawn = rows.filter(([from, to]) => key(from) !== key(to) && here(from) && here(to));
  const loops = rows.filter(([from, to]) => key(from) === key(to) && from !== ANY).length;
  const aside = rows.length - drawn.length - rows.filter(([from, to]) => key(from) === key(to)).length;
  if (!zones.length) return `<p class="hint">${store.nodes.length ? "Nothing matches." : "No node connected yet."}</p>`;
  return `
    <div class="map" id="map">
      <div class="map-zones">
        ${zones.map(([, html]) => html).join("")}
        ${hasAny ? `<section class="map-zone any" data-zone="${ANY}"><div class="map-head"><span class="map-name" title="The matrix's *: every group">any group</span></div></section>` : ""}
      </div>
    </div>
    <p class="hint map-note">Arrows are the rows of the flow matrix as the rights write them, from the group that sends to the group it may send to.${loops ? ` ${plural(loops, "row")} send within their own group.` : ""}${aside > 0 ? ` ${plural(aside, "row")} name a group this map does not show.` : ""}</p>`;
}

const SVG = "http://www.w3.org/2000/svg";

/** The arrows of the matrix, drawn behind the zones once they are laid out: they show in the gaps and end on a zone's border. */
function drawArrows() {
  const map = host?.querySelector("#map");
  if (!map) return;
  map.querySelector(":scope > svg.map-arrows")?.remove();
  const zones = new Map([...map.querySelectorAll(".map-zone")].map((z) => [z.dataset.zone === ANY ? ANY : z.dataset.zone.toLowerCase(), z]));
  const svg = document.createElementNS(SVG, "svg");
  svg.setAttribute("class", "map-arrows");
  svg.setAttribute("aria-hidden", "true");
  const where = map.getBoundingClientRect();
  svg.setAttribute("width", String(map.scrollWidth));
  svg.setAttribute("height", String(map.scrollHeight));
  svg.innerHTML = `<defs><marker id="map-head" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="currentColor"/></marker></defs>`;
  const box = (el) => {
    const r = el.getBoundingClientRect();
    return { x: r.left - where.left + map.scrollLeft + r.width / 2, y: r.top - where.top + map.scrollTop + r.height / 2, w: r.width / 2, h: r.height / 2 };
  };
  // Where the line from a box's centre to a point leaves the box.
  const edge = (b, to) => {
    const dx = to.x - b.x, dy = to.y - b.y;
    const t = Math.min(dx ? b.w / Math.abs(dx) : Infinity, dy ? b.h / Math.abs(dy) : Infinity, 1);
    return { x: b.x + dx * t, y: b.y + dy * t };
  };
  for (const [from, to] of drawn) {
    const a = zones.get(from === ANY ? ANY : from.toLowerCase());
    const b = zones.get(to === ANY ? ANY : to.toLowerCase());
    if (!a || !b) continue;
    const [ba, bb] = [box(a), box(b)];
    const len = Math.hypot(bb.x - ba.x, bb.y - ba.y) || 1;
    // A bend to one side, so that the rows A to B and B to A are two lines; the longer the arrow, the wider the bend.
    const bend = Math.min(60, Math.max(22, len * 0.1));
    const mid = { x: (ba.x + bb.x) / 2 - ((bb.y - ba.y) / len) * bend, y: (ba.y + bb.y) / 2 + ((bb.x - ba.x) / len) * bend };
    const [p, q] = [edge(ba, mid), edge(bb, mid)];
    const path = document.createElementNS(SVG, "path");
    path.setAttribute("d", `M${p.x.toFixed(1)} ${p.y.toFixed(1)} Q${mid.x.toFixed(1)} ${mid.y.toFixed(1)} ${q.x.toFixed(1)} ${q.y.toFixed(1)}`);
    path.setAttribute("marker-end", "url(#map-head)");
    path.dataset.from = from;
    path.dataset.to = to;
    const title = document.createElementNS(SVG, "title");
    title.textContent = `${from === ANY ? "any group" : from} sends to ${to === ANY ? "any group" : to}`;
    path.append(title);
    svg.append(path);
  }
  map.append(svg);
}

/** The arrows that leave or reach a zone stand out; none with no zone. */
function lightArrows(zone) {
  const name = zone?.dataset.zone?.toLowerCase();
  for (const path of host?.querySelectorAll("svg.map-arrows > path") ?? []) {
    const hot = name !== undefined && (path.dataset.from.toLowerCase() === name || path.dataset.to.toLowerCase() === name);
    path.classList.toggle("hot", hot);
    path.classList.toggle("quiet", name !== undefined && !hot);
  }
}

window.addEventListener("resize", () => requestAnimationFrame(drawArrows));

// ------------------------------------------------------------------ the bricks

function sortKey(b) {
  const n = by.nodes.get(b.node);
  switch (S.sort) {
    case "kind": return b.kind;
    case "node": return b.node.toLowerCase();
    case "groups": return (n?.groups ?? []).join(" + ").toLowerCase();
    case "parameters": return paramsOf(b).length;
    case "cursor": return ["keeps", "reads", "none", "unknown"].indexOf(cursorState(b));
    case "version": return b.version;
    case "state": return b.online ? 1 : 0;
    default: return b.title.toLowerCase();
  }
}

const compare = (a, b) => (a < b ? -1 : a > b ? 1 : 0);

function groupKey(b) {
  if (S.by === "node") return b.node;
  if (S.by === "group") return (by.nodes.get(b.node)?.groups ?? []).join(" + ") || groupLabel(NO_GROUP);
  return "";
}

function paramCell(b) {
  const q = needle();
  return paramsOf(b).map((p) => {
    const hits = q ? (p.values ?? []).filter((v) => String(v).toLowerCase().includes(q)).slice(0, 3) : [];
    const title = `${p.type}${p.values?.length ? `: ${p.values.join(", ")}` : ""}${p.default != null ? ` · default ${p.default}` : ""}${p.cursor ? ` · cursor ${p.cursor}` : ""}`;
    return `<span class="pn" title="${esc(title)}">${mark(p.name)}${p.values?.length ? `<span class="hint">(${p.values.length})</span>` : ""}${hits.length ? `<span class="hint">= ${hits.map(mark).join(", ")}</span>` : ""}</span>`;
  }).join(" ");
}

function bricksView() {
  const shown = store.bricks.filter((b) => {
    const n = by.nodes.get(b.node);
    return (!n || nodeFits(n)) && brickMatches(b);
  });
  const sign = S.desc ? -1 : 1;
  const sorted = [...shown].sort((a, b) => compare(groupKey(a), groupKey(b)) || sign * compare(sortKey(a), sortKey(b)) || compare(a.title.toLowerCase(), b.title.toLowerCase()) || compare(a.key, b.key));
  const counts = new Map();
  for (const b of sorted) counts.set(groupKey(b), (counts.get(groupKey(b)) ?? 0) + 1);
  let rows = "", last = null;
  for (const b of sorted.slice(0, S.limit)) {
    const k = groupKey(b);
    if (S.by && k !== last) { last = k; rows += `<tr class="gh"><td colspan="8">${esc(k)} <span class="hint">· ${counts.get(k)}</span></td></tr>`; }
    const n = by.nodes.get(b.node);
    rows += `<tr class="brick-row ${isOpen(b) ? "sel" : ""}" data-key="${esc(b.key)}">
      <td><span class="kind-badge ${b.kind.toLowerCase()}">${b.kind === "Source" ? "source" : "sink"}</span></td>
      <td class="wrap">${brickLink(b)} <code class="muted">${mark(b.id)}</code></td>
      <td><span class="dot ${n?.online ? "on" : ""}"></span><button type="button" class="link" data-select="${esc(b.node)}" data-fk="${fk("s", b.key)}">${mark(b.node)}</button></td>
      <td class="wrap">${(n?.groups ?? []).map((g) => `<span class="chip">${esc(g)}</span>`).join(" ")}</td>
      <td class="wrap">${paramCell(b)}</td>
      <td class="wrap">${brickCursorMark(b)}</td>
      <td><code class="muted" title="${esc(b.version)}">${esc(tagOf(b.version))}</code></td>
      <td>${b.online ? `<span class="chip ok">online</span>` : `<span class="chip bad">offline</span>`}</td></tr>`;
  }
  const head = [["kind", "kind"], ["brick", "brick"], ["node", "node"], ["groups", "groups"], ["parameters", "parameters"], ["cursor", "cursor"], ["version", "version"], ["state", "state"]]
    .map(([id, label]) => `<th aria-sort="${S.sort === id ? (S.desc ? "descending" : "ascending") : "none"}"><button type="button" class="sort" data-sort="${id}" data-fk="${fk("sort", id)}">${label}${S.sort === id ? (S.desc ? " ▼" : " ▲") : ""}</button></th>`).join("");
  return `
    <div class="table-wrap"><table class="cat"><thead><tr>${head}</tr></thead><tbody>${rows || `<tr><td colspan="8" class="hint">Nothing matches.</td></tr>`}</tbody></table></div>
    ${shown.length > S.limit ? `<p class="hint">Showing ${S.limit} of ${shown.length} · <button type="button" class="small" data-more data-fk="more">more</button></p>` : `<p class="hint">${plural(shown.length, "brick")}</p>`}`;
}

// ------------------------------------------------------------------ the drawer

// How a replica protects the data plane, as the server reads its announcement: a chip with the level, and its key's fingerprint cut
// short when it has one. None given is unknown, said so, never "in clear". A replica under the deployment's minimum says so, with the
// minimum the server names (`required`): it stays listed and runs no fragment.
function protectionChips(r, required) {
  const level = protectionOf(r.dataPlaneProtection);
  const title = level
    ? `Data-plane protection of this replica.${level.keyed && r.keyId ? ` Key fingerprint: ${r.keyId}.` : ""}`
    : "No data-plane protection known for this replica.";
  const chip = `<span class="chip ${level?.sealed ? "ok" : ""}" title="${esc(title)}">${esc(level ? protectionWord(r.dataPlaneProtection, r.keyId) : "protection unknown")}</span>`;
  const below = r.belowRequiredProtection === true
    ? ` <span class="chip bad" title="${esc(`This replica protects the data plane less than this deployment requires${required ? ` (${required})` : ""}: it stays connected and listed, and runs no fragment.`)}">${esc(`below the minimum${required ? `, requires ${required}` : ""}`)}</span>`
    : "";
  return ` ${chip}${below}`;
}

// The replicas of a node as its drawers show them: how many are connected, what differs among them, one line each.
function replicasBlock(n) {
  const connected = n.replicas.filter((r) => r.connected).length;
  return n.replicas.length ? `<h3 title="A replica is one host with this node's identity. Runs go to one that can run the fragment; its chip shows data-plane protection.">Replicas (${connected}/${n.replicas.length})</h3>
        ${n.replicasDisagree ? `<p class="hint mismatch">⚠ Replicas differ in bricks (rolling update?). Runs go to one that fits the plan.</p>` : ""}
        ${n.replicasDisagreeOnProtection ? `<p class="hint mismatch">⚠ Replicas differ in protection (rolling update?). Runs go to matching ones.</p>` : ""}
        ${n.replicas.map((r) => `
          <div class="frag-line" title="${esc(r.origin ?? "")}"><span><code>${esc(r.id)}</code>${r.dtpipeVersion ? ` <span class="chip" title="${esc(r.dtpipeVersion)}">dtpipe ${esc(tagOf(r.dtpipeVersion))}</span>` : ""}${protectionChips(r, n.requiredProtection)} <span class="hint">${esc(r.origin ?? "")}</span></span>
          <span class="state ${r.connected ? "Registered" : "Failed"}">${r.connected ? "connected" : "away"}${r.runs ? ` · ${r.runs} run${r.runs > 1 ? "s" : ""}` : ""}</span></div>`).join("")}`
    : `<p class="hint">No replica of this node has announced itself.</p>`;
}

function drawer() {
  const n = by.nodes.get(S.sel);
  const close = `<button type="button" class="small ghost" data-close aria-label="Close the node" data-fk="close">✕</button>`;
  if (!n) {
    return `<aside class="drawer" aria-label="Node"><div class="head"><h2>${esc(S.sel)}</h2>${close}</div><div class="body"><p class="hint">No node by this name is known.</p></div></aside>`;
  }
  const bricks = bricksOf(n);
  const runner = isRunner(n);
  return `
    <aside class="drawer" aria-label="Node ${esc(n.name)}">
      <div class="head">
        <div class="head-line"><h2><span class="dot ${dotOf(n)}"></span>${esc(n.name)}</h2>${close}</div>
        <div class="hint"><span class="chip">${runner ? "runner" : "data"}</span> ${n.groups.map((g) => `<span class="chip">${esc(g)}</span>`).join(" ") || `<span class="chip">no group</span>`}${n.dtpipeVersion ? ` <span class="chip" title="${esc(n.dtpipeVersion)}">dtpipe ${esc(tagOf(n.dtpipeVersion))}</span>` : ""}</div>
        <div class="hint"><a href="#/events?node=${esc(encodeURIComponent(n.name))}" title="This node's log lines, in Events">events →</a></div>
      </div>
      <div class="body">
        ${n.description ? `<p class="hint">${esc(n.description)}</p>` : ""}
        ${alertsOf(n).length ? `<p>${alertChips(n)}</p>` : ""}
        ${n.datasets.map((d) => `<div class="dataset"><code>\${{${esc(d.variable)}}}</code> ${esc(d.description)}</div>`).join("")}
        ${n.capabilities.length ? `<h3>Capabilities</h3><p>${n.capabilities.map((c) => `<span class="chip"${CAPABILITY_TITLES[c] ? ` title="${esc(CAPABILITY_TITLES[c])}"` : ""}>${esc(c)}</span>`).join(" ")}</p>` : ""}
        ${runner ? `<p class="hint">Carries every step between the bricks: transformers, SQL, merges.</p>` : ""}
        ${bricks.length ? `<h3>Bricks <span class="hint">· ${plural(bricks.length, "brick")} ${setParamMark(bricks)}${setCursorMark(bricks)}</span></h3>${bricks.map((b) => brickLine(b, false)).join("")}` : runner ? "" : `<p class="hint">No brick offered.</p>`}
        ${replicasBlock(n)}
      </div>
    </aside>`;
}

// ------------------------------------------------------------------ the drawer of a brick

// A word for a YAML file: bare when it can only read as the text it is, else quoted. What a node announces is written, never trusted.
const yamlText = (value, type = "") => {
  const text = String(value);
  if (type === "integer" && /^\d{1,18}$/.test(text)) return text;
  return /^[A-Za-z_][A-Za-z0-9_.-]*$/.test(text) && !YAML_WORDS.has(text.toLowerCase()) && type !== "date" && type !== "instant" ? text : JSON.stringify(text);
};

/** The `parameters:` of a branch, in the syntax of the reference, written from what the node announced of the brick. */
function paramsYaml(list) {
  const line = (p) => {
    const keys = [`type: ${yamlText(p.type)}`];
    if (p.values?.length) keys.push(`values: [${p.values.map((v) => yamlText(v)).join(", ")}]`);
    if (p.default != null) keys.push(`default: ${yamlText(p.default, p.type)}`);
    if (p.cursor) keys.push(`cursor: ${yamlText(p.cursor)}`);
    return `  ${yamlText(p.name)}: { ${keys.join(", ")} }`;
  };
  return `parameters:\n${list.map(line).join("\n")}`;
}

const noParameters = `<p class="hint">This brick declares no parameter.</p>`;

function overviewTab(b, n) {
  const row = (label, html) => `<div class="kv"><span class="hint">${label}</span><span>${html}</span></div>`;
  const groups = n ? n.groups.map((g) => `<span class="chip">${esc(g)}</span>`).join(" ") || `<span class="chip">no group</span>` : `<span class="hint">node not known</span>`;
  return `
    ${b.description ? `<p class="hint">${esc(b.description)}</p>` : ""}
    ${row("kind", `<span class="kind-badge ${b.kind.toLowerCase()}">${b.kind === "Source" ? "source" : "sink"}</span>`)}
    ${row("title", esc(b.title))}
    ${row("id", `<code>${esc(b.id)}</code>`)}
    ${row("node", `<button type="button" class="link" data-select="${esc(b.node)}" data-fk="${fk("on", b.key)}">${esc(b.node)}</button>`)}
    ${row("groups", groups)}
    ${row("version", `<code title="${esc(b.version)}">${esc(tagOf(b.version))}</code>`)}
    ${row("state", b.online ? `<span class="chip ok">online</span>` : `<span class="chip bad">offline</span>`)}
    ${row("parameters", paramsOf(b).length ? brickParamMark(b) : "none")}
    ${row("cursor", cursorState(b) === "none" ? "none" : cursorState(b) === "unknown" ? `${brickCursorMark(b)} <span class="hint">not said by the node</span>` : brickCursorMark(b))}
    <h3>Reference</h3>
    <p class="hint">Jobs reference this brick as below.</p>
    <pre>${esc(b.yaml)}</pre>
    <h3>Pipelines</h3>
    ${usedBy(b, pipelinesOf)}`;
}

// Where the brick is used is read from the coordinator when the drawer opens, never with the catalog: the pipelines of the library as
// they are now that reference it, and the cursors kept on it. The page lists what the answer says and judges none of it.
const useRow = (label, html) => `<div class="kv"><span>${label}</span><span>${html}</span></div>`;
const pipelineLink = (id) => `<a class="mono" href="#/library/${esc(encodeURIComponent(id))}" title="This pipeline's page">${esc(id)}</a>`;

function usedBy(b, draw) {
  const u = S.use;
  if (u.key !== `${b.node}/${b.id}`) return "";
  if (u.error) return `<p class="mismatch refusal">${esc(u.error)}</p>`;
  if (!u.data) return `<p class="hint">Reading where this brick is used…</p>`;
  return draw(u.data);
}

function pipelinesOf(data) {
  if (!data.pipelines?.length) return `<p class="hint">No pipeline of the library references this brick.</p>`;
  return `${data.pipelines.map((p) => useRow(
    `${pipelineLink(p.id)}${p.header ? ` <span class="hint" title="${esc(p.header)}">${esc(p.header.split("\n")[0])}</span>` : ""}`,
    `${(p.references ?? []).map((r) => `<code>${esc(r.alias)}</code> <span class="chip">${esc(r.direction)}</span>`).join(" ")} ${p.armed ? `<span class="chip ok" title="This pipeline is armed.">armed</span>` : ""}`)).join("")}
    <p class="hint">The pipelines as the library holds them now. A pipeline armed at an older version may not reference this brick.</p>`;
}

function entriesOf(data) {
  if (!data.cursors?.length) return `<p class="hint">No cursor is kept on this brick.</p>`;
  return `${data.cursors.map((c) => useRow(
    `${c.inLibrary ? pipelineLink(c.pipeline) : `<span class="mono">${esc(c.pipeline)}</span> <span class="chip warn">${c.orphan ? "orphan" : "not in the library"}</span>`}`,
    `<code>${esc(c.alias)}</code>${Object.keys(c.key ?? {}).length ? ` <code>${esc(valuesLine(c.key))}</code>` : ""} <code>${esc(c.value)}</code> <span class="hint">${cursorOrigin(c)}</span>`)).join("")}
    <p class="hint">Set and Reset are on the page of the pipeline.</p>`;
}

/** Reads where the brick of the open drawer is used, once each time the drawer opens on it: an event the stream tells draws again, and asks nothing. */
function startUse() {
  const key = `${S.sel}/${S.brick}`;
  if (S.use.key === key) return;
  const mine = ++useSeq;
  S.use = { key, data: null, error: "" };
  api(`/api/bricks/${encodeURIComponent(S.sel)}/${encodeURIComponent(S.brick)}/usage`).then(
    (data) => ({ data }), (err) => ({ error: err.message })).then((answer) => {
    if (mine !== useSeq || S.use.key !== key) return;
    S.use = { key, data: null, error: "", ...answer };
    render();
  });
}

function parametersTab(b) {
  const list = paramsOf(b);
  if (!list.length) return noParameters;
  const f = S.pfilter.trim().toLowerCase();
  const shown = f ? list.filter((p) => [p.name, p.type, ...(p.values ?? [])].join("\n").toLowerCase().includes(f)) : list;
  const values = (p) => {
    const all = p.values ?? [];
    if (!all.length) return "";
    const more = !S.more.has(p.name) && all.length > VALUES_SHOWN;
    const listed = more ? all.slice(0, VALUES_SHOWN) : all;
    return `<div class="pvals">${listed.map((v) => `<code>${esc(v)}</code>`).join(" ")}${more ? ` <button type="button" class="chip btn" data-more-values="${esc(p.name)}" data-fk="${fk("mv", p.name)}">+${all.length - VALUES_SHOWN} more</button>` : ""}</div>`;
  };
  return `
    <p class="hint">${icon("sliders", "parameters")} ${plural(list.length, "parameter")}, as the node declares them.</p>
    ${list.length > FILTER_ABOVE ? `<input type="search" class="pfilter" data-pfilter value="${esc(S.pfilter)}" placeholder="Filter parameters" aria-label="Filter the parameters of this brick" autocomplete="off" data-fk="pfilter">` : ""}
    ${shown.map((p) => `
      <div class="param">
        <div><span class="pn">${esc(p.name)}</span> <span class="chip">${esc(p.type)}</span>${p.cursor ? ` <span class="chip" title="The cursor marker this parameter declares">cursor ${esc(p.cursor)}</span>` : ""}${p.default != null ? ` <span class="hint">default <code>${esc(p.default)}</code></span>` : ""}</div>
        ${values(p)}
      </div>`).join("") || `<p class="hint">No parameter matches.</p>`}
    ${f && shown.length ? `<p class="hint">${shown.length} of ${list.length}.</p>` : ""}`;
}

// What the node announced of the brick's cursor, and nothing else: the coordinator's entries are on the pipeline's page. An unknown state is
// said as it is, since a node that does not say is neither a cursor nor the lack of one.
function cursorTab(b) {
  return `${cursorAnnounced(b)}<h3>Entries</h3>${usedBy(b, entriesOf)}`;
}

function cursorAnnounced(b) {
  const state = cursorState(b);
  const use = b.cursorUse ?? {};
  const row = (label, html) => `<div class="kv"><span class="hint">${label}</span><span>${html}</span></div>`;
  if (state === "unknown") {
    return `<p class="hint">${icon("bookmark-unknown", "cursor unknown")} ${esc(UNKNOWN_CURSOR)}: its host is of a release that does not announce it. This is neither a cursor nor the lack of one.</p>`;
  }
  if (state === "none") return `<p class="hint">This brick keeps no cursor and reads none, as its node announces it.</p>`;
  const per = perValueOf(b);
  const keyed = per.length
    ? `${per.map((name) => `<code class="per">${esc(name)}</code>`).join(", ")} <span class="hint">(declared <i>per-value</i>)</span>`
    : `<span class="hint">no parameter: one cursor for the brick</span>`;
  if (state === "keeps") {
    return `
      ${row("role", `${icon("bookmark", "keeps a cursor")} keeps a cursor: tracks the highest value of its column`)}
      ${row("column", use.column ? `<code>${esc(use.column)}</code>` : `<span class="hint">not announced</span>`)}
      ${row("keyed by", keyed)}
      <p class="hint">The coordinator keeps the value, at the verdict of a run. Its entries are on the page of the pipeline that writes through this brick.</p>`;
  }
  return `
    ${row("role", `${icon("bookmark", "reads a cursor")} reads a cursor: its query is filtered by <code>\${{cursor://|${esc(use.default ?? "")}}}</code>`)}
    ${row("starts at", use.default != null ? `<code>${esc(use.default)}</code> <span class="hint">when the coordinator keeps no entry</span>` : `<span class="hint">no default announced</span>`)}
    ${row("keyed by", keyed)}
    <p class="hint">The coordinator gives the run the value it kept. Its entries are on the page of the pipeline that reads this brick.</p>`;
}

// The brick's text is the node's: read when a designer asks, never at an event, and shown as the node sent it or with its refusal whole.
function yamlTab(b) {
  const list = paramsOf(b);
  return `
    <p class="hint">Jobs reference this brick as below.</p>
    <pre>${esc(b.yaml)}</pre>
    ${list.length
      ? `<p class="hint">Reconstructed from the node's announcement, not the brick's text.</p><pre>${esc(paramsYaml(list))}</pre>`
      : noParameters}
    <h3>Declaration on the node</h3>
    <p><button type="button" class="small" data-needs="designer" data-read-text data-fk="read-text">Read from ${esc(b.node)}</button></p>
    ${S.tx.key === b.key ? S.tx.html : `<p class="hint">The text stays on ${esc(b.node)}: a node sends it only when its host allows it, and each read is logged under your name.</p>`}`;
}

function replicasTab(b, n) {
  return `
    ${n ? replicasBlock(n) : `<p class="hint">This node is not known.</p>`}
    <p class="hint">These are the replicas of ${esc(b.node)}. The version of this brick on each one is not served.</p>`;
}

// One control per parameter, a list for an enum and a field for the rest, the declared default as a hint: what is chosen is what the
// node reads with, and with nothing chosen the node reads the defaults. The node judges every value.
function previewTab(b) {
  const list = paramsOf(b);
  const chosen = [...S.values.values()].some((v) => v !== "");
  const control = (p) => {
    const value = S.values.get(p.name) ?? "";
    const hint = p.default != null ? `default ${p.default}` : p.type;
    const field = p.values?.length
      ? `<select data-needs="designer" data-pv="${esc(p.name)}" aria-label="${esc(p.name)}" data-fk="${fk("pv", p.name)}"><option value="">${esc(hint)}</option>${p.values.map((v) => `<option value="${esc(v)}"${value === v ? " selected" : ""}>${esc(v)}</option>`).join("")}</select>`
      : `<input data-needs="designer" class="mono" data-pv="${esc(p.name)}" value="${esc(value)}" placeholder="${esc(hint)}" aria-label="${esc(p.name)}" autocomplete="off" data-fk="${fk("pv", p.name)}">`;
    return `<label class="pv-control"><span class="pn">${esc(p.name)}</span> <span class="hint">${esc(p.type)}</span>${field}</label>`;
  };
  return `
    ${list.length ? `<div class="pv-controls">${list.map(control).join("")}</div>` : ""}
    <p class="hint">${chosen ? "The node reads with the values chosen, the others at their defaults." : "No value chosen: the node reads the defaults."}</p>
    <p><button type="button" class="small" data-needs="designer" data-read data-fk="read">Read the first rows</button></p>
    ${S.pv.key === b.key ? `<div class="brick-preview">${S.pv.html}</div>` : ""}`;
}

function brickDrawer() {
  const n = by.nodes.get(S.sel);
  const b = store.bricks.find((x) => x.node === S.sel && x.id === S.brick);
  const back = `<button type="button" class="small ghost" data-back aria-label="Back to the node ${esc(S.sel)}" data-fk="back">← ${esc(S.sel)}</button>`;
  const close = `<button type="button" class="small ghost" data-close aria-label="Close the brick" data-fk="close">✕</button>`;
  if (!b) {
    return `<aside class="drawer" aria-label="Brick"><div class="head"><div class="head-line"><h2>${esc(S.brick)}</h2>${close}</div><div class="hint">${back}</div></div><div class="body"><p class="hint">No brick by this id is offered by ${esc(S.sel)}.</p></div></aside>`;
  }
  const panels = { overview: overviewTab, parameters: parametersTab, cursor: cursorTab, yaml: yamlTab, replicas: replicasTab, preview: previewTab };
  const tabs = TABS.map(([id, label]) => `<button type="button" role="tab" class="tab ${S.tab === id ? "on" : ""}" aria-selected="${S.tab === id}" data-tab="${id}" data-fk="${fk("tab", id)}">${label}${id === "parameters" && paramsOf(b).length ? ` <span class="hint">${paramsOf(b).length}</span>` : ""}</button>`).join("");
  return `
    <aside class="drawer brick-drawer" aria-label="Brick ${esc(b.title)}">
      <div class="head">
        <div class="head-line"><h2><span class="kind-badge ${b.kind.toLowerCase()}">${b.kind === "Source" ? "source" : "sink"}</span> ${esc(b.title)}</h2>${close}</div>
        <div class="hint"><code>${esc(b.id)}</code> · ${back}</div>
        <div class="tabs" role="tablist" aria-label="Brick ${esc(b.title)}">${tabs}</div>
      </div>
      <div class="body" role="tabpanel">${panels[S.tab](b, n)}</div>
    </aside>`;
}

// ------------------------------------------------------------------ drawing

function setHtml(el, html) {
  if (el._html === html) return;
  el._html = html;
  el.innerHTML = html;
}

function render() {
  if (!host?.isConnected || !parts) return;
  by = {
    bricks: Map.groupBy(store.bricks, (b) => b.node),
    nodes: new Map(store.nodes.map((n) => [n.name, n])),
  };
  // What the person was on stays on it: a control is found again by the key it was drawn with.
  const focused = host.contains(document.activeElement) ? document.activeElement : null;
  const active = focused?.dataset?.fk ?? null;
  const caret = focused && typeof focused.selectionStart === "number" ? [focused.selectionStart, focused.selectionEnd] : null;
  setHtml(parts.modes, modes());
  setHtml(parts.facets, facets());
  setHtml(parts.strip, strip());
  parts.body.classList.toggle("with-drawer", !!S.sel);
  if (S.sel && S.brick) startUse();
  setHtml(parts.body, `<div class="nodes-main">${S.view === "bricks" ? bricksView() : S.view === "map" ? mapView() : groupsView()}</div>${S.sel ? (S.brick ? brickDrawer() : drawer()) : ""}`);
  if (S.view === "map") drawArrows();
  const again = active ? host.querySelector(`[data-fk="${CSS.escape(active)}"]`) : null;
  again?.focus({ preventScroll: true });
  if (again && caret) try { again.setSelectionRange(...caret); } catch { /* a control with no caret */ }
}

// ------------------------------------------------------------------ what the person does

function toggleOf(set, value) {
  set.has(value) ? set.delete(value) : set.add(value);
}

const flip = (current, value) => (current === value ? "" : value);

function onInput(e) {
  const t = e.target;
  if (t.id === "nodes-q") {
    S.q = t.value;
    S.limit = PAGE;
    return change();
  }
  if (t.matches("[data-pfilter]")) { S.pfilter = t.value; return render(); }
  if (t.matches("[data-pv]")) S.values.set(t.dataset.pv, t.value);
}

function onChange(e) {
  const t = e.target;
  if (t.matches("[data-pv]")) return void S.values.set(t.dataset.pv, t.value);
  if (!t.matches("[data-by]")) return;
  S.by = t.value;
  S.limit = PAGE;
  change();
}

async function onClick(e) {
  const t = e.target instanceof Element ? e.target : null;
  if (!t) return;
  const at = (selector) => t.closest(selector);
  let el;
  if ((el = at("[data-mode]"))) { S.view = el.dataset.mode; S.limit = PAGE; return change(); }
  if ((el = at("[data-zone-group]"))) {
    S.view = "groups";
    S.group = el.dataset.zoneGroup;
    S.limit = PAGE;
    return change();
  }
  if ((el = at("[data-group]"))) { S.group = flip(S.group, el.dataset.group); S.limit = PAGE; return change(); }
  if ((el = at("[data-has]"))) { toggleOf(S.has, el.dataset.has); S.limit = PAGE; return change(); }
  if ((el = at("[data-kind]"))) { S.kind = flip(S.kind, el.dataset.kind); S.limit = PAGE; return change(); }
  if ((el = at("[data-state]"))) { S.state = flip(S.state, el.dataset.state); S.limit = PAGE; return change(); }
  if (at("[data-clear]")) {
    Object.assign(S, { q: "", group: "", kind: "", state: "", has: new Set(), limit: PAGE });
    host.querySelector("#nodes-q").value = "";
    return change();
  }
  if ((el = at("[data-toggle-group]"))) {
    const key = `g:${el.dataset.toggleGroup}`;
    const g = el.dataset.toggleGroup;
    const shown = store.nodes.filter((n) => inGroup(n, g) && nodeMatches(n)).length;
    S.toggled.set(key, !blockOpen(g, shown));
    return render();
  }
  if ((el = at("[data-fold]"))) {
    const [name, g] = splitFold(el.dataset.fold);
    const n = by.nodes.get(name);
    if (n) S.toggled.set(`n:${name}@${g}`, !nodeOpen(n, g));
    return render();
  }
  if ((el = at("[data-select]"))) { Object.assign(S, { sel: el.dataset.select, brick: "", tab: "overview", ...freshBrick() }); return change(); }
  if ((el = at("[data-open-brick]"))) {
    const brick = store.bricks.find((b) => b.key === el.dataset.openBrick);
    if (brick) Object.assign(S, { sel: brick.node, brick: brick.id, tab: "overview", ...freshBrick() });
    return change();
  }
  if (at("[data-back]")) { Object.assign(S, { brick: "", tab: "overview", ...freshBrick() }); return change(); }
  if (at("[data-close]")) { Object.assign(S, { sel: "", brick: "", tab: "overview", ...freshBrick() }); return change(); }
  if ((el = at("[data-tab]"))) { S.tab = el.dataset.tab; return change(); }
  if ((el = at("[data-more-values]"))) { S.more.add(el.dataset.moreValues); return render(); }
  if (at("[data-read]")) {
    const brick = store.bricks.find((b) => b.node === S.sel && b.id === S.brick);
    return brick ? readBrick(brick) : undefined;
  }
  if (at("[data-read-text]")) {
    const brick = store.bricks.find((b) => b.node === S.sel && b.id === S.brick);
    return brick ? readText(brick) : undefined;
  }
  if ((el = at("[data-sort]"))) {
    const id = el.dataset.sort;
    S.desc = S.sort === id ? !S.desc : false;
    S.sort = id;
    return change();
  }
  if (at("[data-more]")) { S.limit += PAGE; return render(); }
  if ((el = at("[data-preview]"))) return preview(el.dataset.preview);
}

// "node@group": a node name may hold an "@", the group is what follows the last one.
function splitFold(value) {
  const i = value.lastIndexOf("@");
  return [value.slice(0, i), value.slice(i + 1)];
}

/** The drawer's read: the values chosen go to the node in a body, none chosen the body of the row's shortcut. The node's refusal is shown whole. */
async function readBrick(brick) {
  const chosen = [...S.values].filter(([, value]) => value !== "");
  const body = chosen.length ? { parameters: Object.fromEntries(chosen) } : {};
  const mine = ++readSeq;
  S.pv = { key: brick.key, html: `<p class="hint">Reading on ${esc(brick.node)}…</p>` };
  render();
  let html;
  try {
    const { csv, columns } = await api(`/api/bricks/${encodeURIComponent(brick.node)}/${encodeURIComponent(brick.id)}/preview`, body);
    html = csvTable(csv, 200, columns) + `<p class="hint">First rows, read by ${esc(brick.node)} through the brick's declared branch${chosen.length ? `, with ${chosen.map(([name, value]) => `${esc(name)}=${esc(value)}`).join(", ")}` : ""}.</p>`;
  } catch (err) {
    html = `<p class="mismatch refusal">${esc(err.message)}</p>`;
  }
  if (mine !== readSeq || S.pv.key !== brick.key) return;
  S.pv = { key: brick.key, html };
  render();
}

/** The brick's text, asked of its node by the coordinator: the page keeps it while the drawer shows the brick, the coordinator never. */
async function readText(brick) {
  const mine = ++textSeq;
  S.tx = { key: brick.key, html: `<p class="hint">Reading on ${esc(brick.node)}…</p>` };
  render();
  let html;
  try {
    const { text } = await api(`/api/bricks/${encodeURIComponent(brick.node)}/${encodeURIComponent(brick.id)}/text`);
    html = `<pre class="brick-text">${esc(text)}</pre><p class="hint">Read from ${esc(brick.node)} just now, logged under your name; the coordinator keeps nothing.</p>`;
  } catch (err) {
    html = `<p class="mismatch refusal">${esc(err.message)}</p>`;
  }
  if (mine !== textSeq || S.tx.key !== brick.key) return;
  S.tx = { key: brick.key, html };
  render();
}

async function preview(key) {
  const brick = store.bricks.find((b) => b.key === key);
  if (!brick) return;
  if (previews[key]) { delete previews[key]; return render(); }
  previews[key] = `<p class="hint">Reading on ${esc(brick.node)}…</p>`;
  render();
  try {
    const { csv, columns } = await api(`/api/bricks/${encodeURIComponent(brick.node)}/${encodeURIComponent(brick.id)}/preview`, {});
    previews[key] = csvTable(csv, 200, columns) + `<p class="hint">First rows, read by ${esc(brick.node)} through the brick's declared branch.</p>`;
  } catch (err) {
    previews[key] = `<p class="mismatch">${esc(err.message)}</p>`;
  }
  render();
}
