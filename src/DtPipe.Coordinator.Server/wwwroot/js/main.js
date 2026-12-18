// The coordinator's page: a hash router over its views, and the status pills of the top bar.
import { $, addLog, esc, gate, parseAddress, start, store, subscribe, tagOf, toast, unseenLogs } from "./core.js";
import * as nodes from "./nodes.js";
import * as library from "./library.js";
import * as runs from "./runs.js";
import * as cursors from "./cursors.js";
import * as events from "./events.js";
import * as identities from "./identities.js";
import * as flows from "./flows.js";

const views = { nodes, library, runs, cursors, events, identities, flows };

let current = null;
let activeHash = "";

function route() {
  // The segments after the view are its parameters; a `?…` ending the address is its query.
  const { name, params, query } = parseAddress(location.hash);
  // An address that names no view says so: the library is the page of an empty address only.
  // #/access redirects cleanly to Identities.
  const resolved = name === "access" ? "identities" : name;
  const known = Object.hasOwn(views, resolved);
  const unknown = resolved && !known;
  const view = known ? resolved : "library";
  if (current?.leave && current.leave() === false) {
    if (activeHash) history.replaceState(null, "", activeHash);
    return;
  }
  activeHash = location.hash || `#/${view}`;
  // A fresh element per visit: a view's listeners never outlive it.
  const host = document.createElement("div");
  host.className = `view-body view-${view}`;
  $("view").replaceChildren(host);
  for (const a of document.querySelectorAll("#nav a[data-view]")) a.classList.toggle("active", !unknown && a.dataset.view === view);
  if (unknown) {
    current = null;
    host.innerHTML = `<h2>No such page</h2><p><code>#/${esc(name)}</code> · <a href="#/library">← Library</a></p>`;
  } else {
    current = views[view];
    current.mount(host, params, query);
  }
  window.scrollTo(0, 0);
  renderBadge();
  renderPendingBadge();
}

function renderPendingBadge() {
  const el = $("pending-badge");
  if (!el) return;
  const n = store.pendingCount || 0;
  el.hidden = n === 0;
  el.textContent = n > 99 ? "99+" : String(n);
  el.title = `${n} host${n === 1 ? "" : "s"} waiting for approval`;
}

// The Events tab counts the errors and the warnings that arrived since the view was last open; the view marks them seen while it is.
// What the server replayed to the page's first connection is not counted: `unseenLogs` holds the rule.
function renderBadge() {
  const { errors, warnings } = unseenLogs();
  const el = $("events-badge");
  const total = errors + warnings;
  el.hidden = total === 0;
  el.textContent = total > 99 ? "99+" : String(total);
  el.className = `count ${errors ? "bad" : "warn"}`;
  el.title = `${errors} ✕ · ${warnings} ⚠ since Events was last open`;
}

function renderPills() {
  $("conn").textContent = store.connected ? "live" : store.streamBlocked ? "no live updates" : "reconnecting…";
  $("conn").className = `pill ${store.connected ? "on" : "off"}`;
  $("conn").title = store.streamBlocked
    ? "Signed in, but the live stream (/api/events) does not open: a proxy in front may pass no WebSocket. The page keeps trying."
    : "";
  const online = store.nodes.filter((n) => n.online).length;
  $("nodes-pill").textContent = `${online}/${store.nodes.length} nodes`;
  $("nodes-pill").className = `pill ${online === store.nodes.length && online > 0 ? "on" : "off"}`;
  // Runs on disjoint data nodes are in flight together: one names its pipeline, several are counted.
  const running = store.queue.filter((r) => r.state === "running");
  const queued = store.queue.filter((r) => r.state === "queued").length;
  const inFlight = running.length === 1 ? `${running[0].pipelineId} running` : running.length ? `${running.length} running` : "";
  $("runs-pill").textContent = [inFlight, queued ? `${queued} queued` : ""].filter(Boolean).join(" · ") || "no run";
  $("runs-pill").title = running.map((r) => r.pipelineId).join(", ");
  $("runs-pill").className = `pill ${running.length || queued ? "busy" : ""}`;
}

subscribe((kind) => {
  renderPills();
  current?.update?.(kind);
  renderBadge();
  renderPendingBadge();
});

// What the person's role does not allow is disabled as a view draws it, and says so.
new MutationObserver(() => gate($("view"))).observe($("view"), { childList: true, subtree: true });

window.addEventListener("hashchange", route);
window.addEventListener("beforeunload", (e) => { if (current?.dirty?.()) { e.preventDefault(); e.returnValue = ""; } });
window.addEventListener("error", (e) => addLog({ node: "coordinator", level: "Error", message: `page: ${e.message}` }));
window.addEventListener("unhandledrejection", (e) => addLog({ node: "coordinator", level: "Error", message: `page: ${e.reason?.stack || e.reason}` }));

start().then(() => {
  $("http-keys-banner").hidden = !store.httpKeys;
  const ver = tagOf(store.version);
  if ($("version")) {
    $("version").textContent = ver ? `v${ver}` : "";
    if (store.version && store.version !== ver) $("version").title = `Coordinator v${store.version}`;
  }
  $("me").textContent = `${store.me.email || store.me.name} · ${store.me.roles[0] || "no role"}`;
  renderPills();
  renderPendingBadge();
  route();
}).catch((e) => toast(`The page failed to start: ${e.message}`));
