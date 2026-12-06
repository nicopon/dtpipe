// Cursors: what the coordinator keeps for every pipeline, in one list. A pipeline of the library has its cursors on its own page, where
// they are set and reset; this view links there. A cursor whose pipeline has left the library has no page that reaches it, so its row
// carries the reset. The server says whether a pipeline is in the library and whether anything still reads its cursor, and the page
// infers neither. The problem on a row is the health's `cursor` cause for its alias and its key, shown as the server wrote it.
import { $, api, cursorOrigin, cursorProblems, cursorQuery, esc, info, isActive, store, toast, valuesLine } from "./core.js";

let host = null;
let list = null;          // what the server last listed; null until the first read answers
let failure = "";         // what a read that failed said
let asking = 0;           // the newest read: an older answer, or one that outlives the view, is dropped
let resetting = "";       // the cursor a reset is in flight for, `pipeline/alias`

export function mount(el) {
  host = el;
  list = null;
  failure = "";
  resetting = "";
  host.innerHTML = `
    <div class="view-head"><h1>Cursors</h1>
      <p class="hint">Where the next run of each pipeline's sinks starts. ${info("A pipeline of the library keeps its cursors on its own page, where a value is set or a cursor reset. A pipeline that has left the library has no such page: reset its cursors here. A cursor is kept for each value of the parameters that key it, and belongs to the other parameters of the run that kept it: a launch with others is refused until a value is set or the cursor reset.")}</p></div>
    <section class="card" id="cu-body"></section>`;
  host.addEventListener("click", onClick);
  draw();
  load();
}

export function leave() {
  asking++;
  host = null;
}

export function update(kind) {
  if (!host) return;
  if (["cursors", "library", "deployments"].includes(kind)) load();
  else if (["all", "runs", "health"].includes(kind)) draw();
}

async function load() {
  const mine = ++asking;
  try {
    const answer = await api("/api/cursors");
    if (mine !== asking || !host) return;
    list = answer;
    failure = "";
  } catch (err) {
    if (mine !== asking || !host) return;
    failure = err.message;
  }
  draw();
}

const key = (c) => `${c.pipeline}/${c.alias}${cursorQuery(c.key)}`;

function pipelineCell(c) {
  if (c.inLibrary) return `<a class="mono" href="#/library/${esc(encodeURIComponent(c.pipeline))}" title="This pipeline's page, where its cursors are set and reset">${esc(c.pipeline)}</a>`;
  const [label, title] = c.orphan
    ? ["orphan", "No version in the library and no deployment reads this cursor."]
    : ["not in the library", "Deleted from the library, but its deployment still reads this cursor."];
  return `<span class="mono">${esc(c.pipeline)}</span> <span class="chip warn" title="${esc(title)}">${label}</span>`;
}

const keyed = (c) => Object.keys(c.key ?? {}).length > 0;

const resetHint = (c) => keyed(c)
  ? "Forgets this entry only: the next run of this key starts from the default of the source's token."
  : "Forgets every entry of this branch, whatever its key: the next run starts from the default of the source's token.";

function actionCell(c) {
  if (c.inLibrary) return "";
  const why = store.queue.some((r) => r.pipelineId === c.pipeline && isActive(r)) ? "A run of this pipeline is queued or running" : "";
  const off = why || resetting ? "disabled" : "";
  return `<span class="actions"><button class="small ghost danger" data-needs="designer" data-cursor-reset="${esc(key(c))}" ${off} title="${esc(why || resetHint(c))}">Reset</button></span>`;
}

function row(c) {
  const problems = cursorProblems(c.pipeline, c.alias, c.key);
  return `<tr><td>${pipelineCell(c)}</td><td><span class="mono">${esc(c.alias)}</span></td><td>${keyed(c) ? `<code>${esc(valuesLine(c.key))}</code>` : ""}</td><td><code>${esc(c.value)}</code></td><td>${esc(c.type)}</td>
    <td>${c.column ? `<code>${esc(c.column)}</code>` : ""}</td><td>${c.parameters ? `<code>${esc(valuesLine(c.parameters))}</code>` : ""}</td><td>${cursorOrigin(c)}</td>
    <td title="${esc(c.updatedAt)}">${esc(new Date(c.updatedAt).toLocaleString())}</td>
    <td class="wrap">${problems.map((p) => `<span class="mismatch">${esc(p.message)}</span>`).join(" ")}</td>
    <td>${actionCell(c)}</td></tr>`;
}

function draw() {
  const body = $("cu-body");
  if (!body) return;
  if (failure) { body.innerHTML = `<p class="mismatch">${esc(failure)}</p>`; return; }
  if (!list) { body.innerHTML = `<p class="hint">Reading the cursors…</p>`; return; }
  body.innerHTML = list.length
    ? `<table class="journal">
        <tr><th>pipeline</th><th>branch</th><th>key</th><th>value</th><th>type</th><th>column</th><th>parameters</th><th>kept by</th><th>updated</th><th>problem</th><th></th></tr>
        ${list.map(row).join("")}</table>`
    : `<p class="hint">No pipeline keeps a cursor.</p>`;
}

// The reset is the pipeline's own route, the one its page uses. The server refuses a run in flight and its sentence is shown as it is.
async function onClick(e) {
  const b = e.target.closest?.("[data-cursor-reset]");
  if (!b) return;
  const row = list?.find((c) => key(c) === b.dataset.cursorReset);
  if (!row) return;
  if (!confirm(keyed(row)
    ? `Reset the entry ${row.alias} for ${valuesLine(row.key)} of ${row.pipeline}? The next run of this key starts from the default of the source's token, not from ${row.value}.`
    : `Reset the cursor of ${row.alias} of ${row.pipeline}? This forgets every entry of ${row.alias}, whatever its key, and the next run starts from the default of the source's token, not from ${row.value}.`)) return;
  resetting = key(row);
  draw();
  try {
    await api(`/api/library/${encodeURIComponent(row.pipeline)}/cursors/${encodeURIComponent(row.alias)}${cursorQuery(row.key)}`, undefined, "DELETE");
    toast(`${row.alias}${keyed(row) ? ` for ${valuesLine(row.key)}` : ""}: cursor reset.`, "info");
  } catch (err) {
    toast(err.message);
  }
  if (!host) return;
  resetting = "";
  load();
}
