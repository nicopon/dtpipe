#!/usr/bin/env node
// Plays the studio's page in headless Chrome over the DevTools protocol and checks what a person sees:
// opening a job, Preview, a click on each card, pins, an edit while a preview or a run holds the engine,
// Save then Run for real…, review before writing, Write and Abandon from a sink, a run left suspended by an earlier
// session, Forget pins, typing in the inspector; the agent's panel against a scripted endpoint that speaks Ollama's API (a
// save refused then accepted, a run, a question, an answer in Markdown, a plan put on the cards, a job holding a credential, Stop, a reload mid-turn, an
// edit made while a save waits, the person's save over the file the agent saved, a turn that fails); Undo of a deleted card and of
// a plan, and the cards a plan names; a preview stopped
// a model connected from the page with no flag, and read back by a studio started again; another folder opened from the page,
// refused while changes are unsaved, then discarded or saved first;
// while its source is still answering; Tab to a card, a wire made and undone from the keyboard, every control named,
// the text at 4.5:1 in both themes; the drawer's actions in view at its smallest and tallest and in a short window.
//
// Local only: it needs Node 22+ (native WebSocket, no dependency), Chrome, and a built dtpipe. CI never
// runs it. The page is embedded in the DLL, so build before playing it.
//
//   dotnet build src/DtPipe/DtPipe.csproj && node tests/studio/page_smoke.mjs [scenario...]
//
// DTPIPE_SMOKE_CHROME  Chrome's (or Chromium's, or Edge's) executable; default: the first one found for the platform
//                      (macOS, Windows and Linux are searched)
// DTPIPE_SMOKE_DLL     the built DtPipe.dll (default: src/DtPipe/bin/Debug/net10.0/DtPipe.dll)
// DTPIPE_SMOKE_BIN     a dtpipe executable, used instead of the DLL
// DTPIPE_SMOKE_SHOTS   a folder: the agent's scenario saves screenshots of the page there
// Exit code 1 on any FAIL and on any script error the page raises.

import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const repo = path.resolve(here, "../..");

// The first Chromium-family browser the platform has: an executable path, or a name found on the PATH.
function findChrome() {
  if (process.env.DTPIPE_SMOKE_CHROME) return process.env.DTPIPE_SMOKE_CHROME;
  const env = process.env;
  const windows = ["PROGRAMFILES", "PROGRAMFILES(X86)", "LOCALAPPDATA"].filter((v) => env[v]).flatMap((v) => [
    path.join(env[v], "Google", "Chrome", "Application", "chrome.exe"),
    path.join(env[v], "Microsoft", "Edge", "Application", "msedge.exe"),
  ]);
  const mac = ["Google Chrome", "Chromium", "Microsoft Edge"].map((n) => `/Applications/${n}.app/Contents/MacOS/${n}`);
  const names = ["google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome", "microsoft-edge"];
  const onPath = (env.PATH || "").split(path.delimiter).filter(Boolean).flatMap((dir) => names.map((n) => path.join(dir, n)));
  const found = [...(process.platform === "win32" ? windows : process.platform === "darwin" ? mac : []), ...onPath].find((c) => fs.existsSync(c));
  if (!found) { console.error("no Chrome, Chromium or Edge found: set DTPIPE_SMOKE_CHROME to its executable"); process.exit(2); }
  return found;
}

const CHROME = findChrome();
// The studio is started in the job's folder, so a path given relatively is resolved here, once; a bare command name stays one for the PATH.
const DLL = path.resolve(process.env.DTPIPE_SMOKE_DLL || path.join(repo, "src/DtPipe/bin/Debug/net10.0/DtPipe.dll"));
const BIN = process.env.DTPIPE_SMOKE_BIN ? (/[\\/]/.test(process.env.DTPIPE_SMOKE_BIN) ? path.resolve(process.env.DTPIPE_SMOKE_BIN) : process.env.DTPIPE_SMOKE_BIN) : null;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const freePort = () => new Promise((resolve, reject) => {
  const server = net.createServer();
  server.listen(0, "127.0.0.1", () => { const { port } = server.address(); server.close(() => resolve(port)); });
  server.on("error", reject);
});

let pass = 0;
let fail = 0;
const check = (name, ok, extra = "") => {
  if (ok) pass++; else fail++;
  console.log(`${ok ? "PASS" : "FAIL"} ${name}${ok ? "" : ` :: ${extra}`}`);
};

// ---------------------------------------------------------------- the studio and the browser

// A process and what it started: Windows leaves the children of a killed parent running.
function kill(child) {
  // Waited for: the folder of the run is removed right after, and a process still holding it keeps it on Windows.
  if (process.platform === "win32" && child.pid) spawnSync("taskkill", ["/pid", String(child.pid), "/T", "/F"], { stdio: "ignore" });
  else child.kill("SIGKILL");
}

async function startStudio(folder, extra = []) {
  const [command, args] = BIN ? [BIN, ["studio", folder, ...extra]] : ["dotnet", [DLL, "studio", folder, ...extra]];
  // Started in the job's folder: a job that writes a relative path writes there, never into the directory the test was run from.
  // What the studio remembers is kept in the folder's own hidden directory, so a scenario never reads or writes the person's.
  const env = { ...process.env, DTPIPE_STATE_HOME: path.join(folder, ".smoke-state") };
  const child = spawn(command, args, { stdio: ["ignore", "pipe", "pipe"], cwd: folder, env });
  let out = "";
  let err = "";
  child.stderr.on("data", (d) => { err += d; });
  const url = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`the studio printed no address: ${err}`)), 30000);
    child.stdout.on("data", (d) => {
      out += d;
      const found = /(http:\/\/127\.0\.0\.1:\d+\/\S*)/.exec(out);
      if (found) { clearTimeout(timer); resolve(found[1]); }
    });
    child.on("exit", (code) => reject(new Error(`the studio exited with ${code}: ${err}`)));
  });
  return { url, stop: () => kill(child) };
}

async function startChrome() {
  const port = await freePort();
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), "dtpipe-smoke-chrome-"));
  const child = spawn(CHROME, ["--headless=new", `--remote-debugging-port=${port}`, `--user-data-dir=${profile}`,
    "--window-size=1600,1000", "--no-first-run", "--no-default-browser-check",
    // A container runs as root, where Chrome's sandbox refuses to start.
    ...(process.getuid?.() === 0 ? ["--no-sandbox"] : []), "about:blank"], { stdio: "ignore" });
  let target = null;
  for (let i = 0; i < 100 && !target; i++) {
    try { target = (await (await fetch(`http://127.0.0.1:${port}/json`)).json()).find((t) => t.type === "page"); } catch { /* not up yet */ }
    if (!target) await sleep(200);
  }
  if (!target) { kill(child); throw new Error("Chrome did not open a page"); }
  const ws = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => { ws.onopen = resolve; ws.onerror = reject; });
  return { ws, stop: () => { try { ws.close(); } catch { /* closed */ } kill(child); try { fs.rmSync(profile, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 }); } catch { /* Chrome still flushing: the system cleans the temp folder */ } } };
}

// A DevTools session: evaluation, real mouse clicks, typing, the requests the page made, and one response
// held back on demand.
function session(ws) {
  let id = 0;
  const pending = new Map();
  const s = { logs: [], seen: [], hold: { armed: false, requestId: null } };
  const send = (method, params = {}) => new Promise((resolve) => { const i = ++id; pending.set(i, resolve); ws.send(JSON.stringify({ id: i, method, params })); });
  ws.onmessage = (m) => {
    const d = JSON.parse(m.data);
    if (d.id && pending.has(d.id)) { pending.get(d.id)(d); pending.delete(d.id); return; }
    const p = d.params;
    if (d.method === "Page.javascriptDialogOpening") send("Page.handleJavaScriptDialog", { accept: true });
    else if (d.method === "Runtime.exceptionThrown") s.logs.push(`exception ${p.exceptionDetails.exception?.description || p.exceptionDetails.text}`);
    else if (d.method === "Runtime.consoleAPICalled" && p.type === "error") s.logs.push(`console.error ${p.args.map((a) => a.value ?? a.description).join(" ")}`);
    else if (d.method === "Network.responseReceived") s.seen.push(new URL(p.response.url).pathname);
    else if (d.method === "Fetch.requestPaused") {
      if (s.hold.armed && !s.hold.requestId) s.hold.requestId = p.requestId;
      else send("Fetch.continueResponse", { requestId: p.requestId });
    }
  };

  s.send = send;
  s.ev = async (expression) => {
    const r = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true });
    if (r.result.exceptionDetails) throw new Error(JSON.stringify(r.result.exceptionDetails.exception?.description || r.result.exceptionDetails));
    return r.result.result.value;
  };
  // A button found by its text and clicked as a person would: the panels name their choices in words.
  s.clickText = async (selector, text) => {
    const found = await s.until(`[...document.querySelectorAll(${JSON.stringify(selector)})].some((e) => e.textContent.trim() === ${JSON.stringify(text)})`, 20000);
    if (!found) throw new Error(`no ${selector} reading ${text}`);
    const at = await s.ev(`(() => { const e = [...document.querySelectorAll(${JSON.stringify(selector)})].find((e) => e.textContent.trim() === ${JSON.stringify(text)});
      e.scrollIntoView({ block: "center", inline: "center" }); const b = e.getBoundingClientRect(); return [b.x + b.width / 2, b.y + b.height / 2]; })()`);
    for (const type of ["mouseMoved", "mousePressed", "mouseReleased"]) {
      await send("Input.dispatchMouseEvent", { type, x: at[0], y: at[1], button: "left", clickCount: 1, buttons: type === "mousePressed" ? 1 : 0 });
    }
    await s.frame();
  };
  s.shot = async (name) => {
    if (!process.env.DTPIPE_SMOKE_SHOTS) return;
    fs.mkdirSync(process.env.DTPIPE_SMOKE_SHOTS, { recursive: true });
    const { result } = await send("Page.captureScreenshot", { format: "png" });
    fs.writeFileSync(path.join(process.env.DTPIPE_SMOKE_SHOTS, `${name}.png`), Buffer.from(result.data, "base64"));
  };
  // Polls a page expression until it is truthy; the last value tells a failure what it saw.
  s.until = async (expression, ms = 20000) => {
    const start = Date.now();
    while (Date.now() - start < ms) {
      try { if (await s.ev(expression)) return true; } catch { /* the page is between two renders */ }
      await sleep(100);
    }
    return false;
  };
  s.frame = () => s.ev("new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))");
  s.click = async (selector) => {
    const at = await s.ev(`(() => { const e = document.querySelector(${JSON.stringify(selector)}); if (!e) return null;
      e.scrollIntoView({ block: "center", inline: "center" }); const b = e.getBoundingClientRect(); return [b.x + b.width / 2, b.y + b.height / 2]; })()`);
    if (!at) throw new Error(`no element ${selector}`);
    for (const type of ["mouseMoved", "mousePressed", "mouseReleased"]) {
      await send("Input.dispatchMouseEvent", { type, x: at[0], y: at[1], button: "left", clickCount: 1, buttons: type === "mousePressed" ? 1 : 0 });
    }
    await s.frame();
  };
  // Types at the end of a field, a few characters at a time, slowly enough for the page's own timers to fire between them.
  s.type = async (selector, text, pause = 90) => {
    await s.ev(`(() => { const e = document.querySelector(${JSON.stringify(selector)}); e.focus(); e.setSelectionRange(e.value.length, e.value.length); })()`);
    for (const ch of text) { await send("Input.insertText", { text: ch }); await sleep(pause); }
  };
  s.waitSeen = async (pathname, since, ms = 15000) => {
    const start = Date.now();
    while (Date.now() - start < ms) { if (s.seen.slice(since).includes(pathname)) return true; await sleep(50); }
    return false;
  };
  // Holds back the first response to a request for `endpoint`: the server has answered, the page has not heard yet.
  s.armHold = async (endpoint = "/api/debug") => {
    s.hold = { armed: true, requestId: null };
    await send("Fetch.enable", { patterns: [{ urlPattern: `*${endpoint}`, requestStage: "Response" }] });
  };
  s.held = async (ms = 15000) => {
    const start = Date.now();
    while (Date.now() - start < ms) { if (s.hold.requestId) return true; await sleep(50); }
    return false;
  };
  s.release = async () => {
    const { requestId } = s.hold;
    s.hold = { armed: false, requestId: null };
    await send("Fetch.continueResponse", { requestId });
    await send("Fetch.disable");
  };

  // What a person reads.
  s.status = () => s.ev(`document.querySelector("#status")?.textContent ?? ""`);
  s.badges = () => s.ev(`Object.fromEntries([...document.querySelectorAll(".dcard")].map((c) => [c.dataset.alias, c.querySelector(".dcard-badge")?.textContent ?? null]))`);
  s.state = (alias) => s.ev(`document.querySelector('.dcard[data-alias="${alias}"] .dcard-badge')?.dataset.cardState ?? null`);
  s.pinned = (alias) => s.ev(`document.querySelector('.dcard[data-alias="${alias}"] [data-card-tool="pin"]')?.getAttribute("aria-pressed") ?? null`);
  s.drawerText = () => s.ev(`document.querySelector("#d-drawer .drawer-body")?.innerText ?? ""`);
  s.dialogText = () => s.ev(`document.querySelector("#d-run-dialog")?.innerText ?? ""`);
  s.tab = () => s.ev(`document.querySelector("#d-drawer .tabs button.active")?.dataset.tab ?? null`);
  s.visible = (selector) => s.ev(`(() => { const e = document.querySelector(${JSON.stringify(selector)}); return !!e && !e.hidden; })()`);
  // A reload takes a moment to replace the document: a job asked for before it would be asked of the old page.
  s.reload = async () => { await send("Page.reload"); await sleep(800); };
  s.cardTool = (alias, name) => s.click(`.dcard[data-alias="${alias}"] [data-card-tool="${name}"]`);
  s.disabled = (selector) => s.ev(`document.querySelector(${JSON.stringify(selector)})?.disabled ?? null`);
  s.pick = (alias) => s.click(`.dcard[data-alias="${alias}"] .dcard-head`);
  s.waitStatus = (pattern, ms) => s.until(`${pattern}.test(document.querySelector("#status")?.textContent ?? "")`, ms);
  // Found and clicked in one evaluation: the list of jobs is drawn again at any moment, and a button found is not one still there.
  s.key = async (key, code, vk, text) => {
    const base = { key, code, windowsVirtualKeyCode: vk };
    await send("Input.dispatchKeyEvent", { type: text ? "keyDown" : "rawKeyDown", ...base, ...(text ? { text } : {}) });
    await send("Input.dispatchKeyEvent", { type: "keyUp", ...base });
    await s.frame();
  };
  s.tabKey = () => s.key("Tab", "Tab", 9);
  s.enterKey = () => s.key("Enter", "Enter", 13, "\r");
  s.escapeKey = () => s.key("Escape", "Escape", 27);
  // A drag with the mouse from the centre of one element to the centre of another: the pointer's path, which the keyboard's must not replace.
  s.drag = async (from, to) => {
    const centre = (selector) => s.ev(`(() => { const e = document.querySelector(${JSON.stringify(selector)}); if (!e) return null; const b = e.getBoundingClientRect(); return [b.x + b.width / 2, b.y + b.height / 2]; })()`);
    const a = await centre(from);
    const b = await centre(to);
    if (!a || !b) throw new Error(`no element ${a ? to : from}`);
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: a[0], y: a[1], button: "none", buttons: 0 });
    await send("Input.dispatchMouseEvent", { type: "mousePressed", x: a[0], y: a[1], button: "left", clickCount: 1, buttons: 1 });
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: (a[0] + b[0]) / 2, y: (a[1] + b[1]) / 2, button: "left", buttons: 1 });
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: b[0], y: b[1], button: "left", buttons: 1 });
    await send("Input.dispatchMouseEvent", { type: "mouseReleased", x: b[0], y: b[1], button: "left", clickCount: 1, buttons: 0 });
    await s.frame();
  };
  s.theme = async (name) => {
    await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: name }] });
    await s.frame();
  };
  // Every control the accessibility tree holds with no name a person could be read: none, or one that is only
  // a symbol ("+", "×") or only the tooltip or the placeholder, which are neither a label nor a name Chrome
  // reads the same everywhere. Chrome computes the names, so this is the page as a screen reader gets it.
  s.unnamed = async () => {
    await send("DOM.enable");
    await send("Accessibility.enable");
    const tree = (await send("Accessibility.getFullAXTree")).result.nodes;
    const controls = new Set(["button", "textbox", "combobox", "checkbox", "radio", "searchbox", "spinbutton", "slider", "switch", "listbox", "tab", "link", "menuitem", "option"]);
    const found = [];
    for (const n of tree) {
      if (n.ignored || !controls.has(n.role?.value)) continue;
      const name = String(n.name?.value ?? "").trim();
      const used = (n.name?.sources ?? []).find((x) => x.value && !x.superseded && x.value.value);
      const weak = !name || !/[\p{L}\p{N}]/u.test(name) || (used?.type === "attribute" && used.attribute !== "aria-label") || used?.type === "placeholder";
      if (!weak) continue;
      const described = (await send("DOM.describeNode", { backendNodeId: n.backendDOMNodeId })).result?.node;
      const attrs = Object.fromEntries((described?.attributes ?? []).reduce((acc, v, i, a) => (i % 2 ? acc : [...acc, [v, a[i + 1]]]), []));
      found.push(`${described?.localName}${attrs.id ? `#${attrs.id}` : ""}${attrs.class ? `.${attrs.class.split(" ").join(".")}` : ""} [${name}]`);
    }
    return found;
  };
  // The text the page draws against its background, as WCAG measures it: relative luminance of the colour and of
  // what is behind it, both read as drawn (the canvas resolves any colour the CSS writes, color-mix included).
  // Inactive (disabled) controls are exempt. Answers the worst pairs, each once.
  s.contrast = (minimum = 4.5) => s.ev(`(() => {
    const ctx = document.createElement("canvas").getContext("2d", { willReadFrequently: true });
    const rgba = (css) => { ctx.clearRect(0, 0, 1, 1); ctx.fillStyle = "#000"; ctx.fillStyle = css; ctx.fillRect(0, 0, 1, 1); const d = ctx.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255]; };
    const over = (top, bottom) => { const a = top[3] + bottom[3] * (1 - top[3]); return a ? [0, 1, 2].map((i) => (top[i] * top[3] + bottom[i] * bottom[3] * (1 - top[3])) / a).concat(a) : [0, 0, 0, 0]; };
    const lum = (c) => { const f = (v) => { v /= 255; return v <= .03928 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4; }; return .2126 * f(c[0]) + .7152 * f(c[1]) + .0722 * f(c[2]); };
    const ratio = (a, b) => { const [x, y] = [lum(a), lum(b)].sort((p, q) => q - p); return (x + .05) / (y + .05); };
    const behind = (e) => { let bg = [0, 0, 0, 0]; for (let n = e; n; n = n.parentElement) bg = over(bg, rgba(getComputedStyle(n).backgroundColor)); return over(bg, rgba(getComputedStyle(document.documentElement).backgroundColor)); };
    const opacityOf = (e) => { let o = 1; for (let n = e; n; n = n.parentElement) o *= Number(getComputedStyle(n).opacity); return o; };
    const worst = new Map();
    for (const e of document.querySelectorAll("body *")) {
      if (![...e.childNodes].some((n) => n.nodeType === 3 && n.textContent.trim())) continue;
      if (e.closest("[hidden], [disabled]") || !e.getClientRects().length) continue;
      const style = getComputedStyle(e);
      if (style.visibility === "hidden") continue;
      const bg = behind(e);
      let fg = rgba(style.color);
      fg = over([fg[0], fg[1], fg[2], fg[3] * opacityOf(e)], bg);
      const r = ratio(fg, bg);
      if (r >= ${minimum}) continue;
      const key = e.tagName.toLowerCase() + (e.className && typeof e.className === "string" ? "." + e.className.trim().split(/\\s+/).join(".") : "") + " " + style.color + " on " + style.backgroundColor;
      if (!worst.has(key) || worst.get(key).r > r) worst.set(key, { r: Math.round(r * 100) / 100, text: e.textContent.trim().slice(0, 24) });
    }
    return [...worst].map(([k, v]) => k + " = " + v.r + " (" + v.text + ")");
  })()`);
  s.openJob = async (name) => {
    await s.until(`(() => { const b = [...document.querySelectorAll("#jobs button.job")].find((b) => b.textContent === ${JSON.stringify(name)}); if (!b) return false; b.click(); return true; })()`);
    return s.until(`document.querySelectorAll(".dcard").length >= 2 && !!document.querySelector("#d-drawer .tabs")`);
  };
  return s;
}

// ---------------------------------------------------------------- a model that follows a script

// Speaks the part of Ollama's API the agent uses: /api/tags, and /api/chat streamed as JSON lines. What it answers
// depends on the conversation it is sent: after a tool's answer it closes the turn quoting it, after a person's message
// it does what a keyword asks. "slow" streams words that never repeat (the agent ends a turn that loops) until the call
// is abandoned. `seen` keeps every system message.
const AGENT_JOB = 'main:\n  input: "generate:5"\n  output: "csv:agent-out.csv"\n';
const PLAN_JOB = 'main:\n  input: "generate:7"\n  output: "csv:plan-out.csv"\n';
const REFUSED_PLAN = 'main:\n  input: [\n';
// An answer in Markdown: what the panel draws as nodes, a link it must not open and markup it must leave as text.
const MARKDOWN_REPLY = [
  "## Summary", "", "The job reads **orders** and writes `out.csv`:", "", "- one branch", "- one *sink*", "",
  "```yaml", "main:", "  input: x", "```", "", "| column | rows |", "|---|--:|", "| id | 5 |", "",
  "See [the docs](https://example.com/docs) or [this](javascript:alert(1)).", "",
  "<script>window.injected = 1</script> and password=***",
].join("\n");

function startFakeLlm() {
  const llm = { seen: [], open: 0 };
  const call = (name, args) => ({ role: "assistant", content: "", tool_calls: [{ function: { name, arguments: args } }] });
  const server = http.createServer((req, res) => {
    if (req.url === "/api/tags") { res.end(JSON.stringify({ models: [{ name: "fake:1" }, { name: "fake:2" }] })); return; }
    let body = "";
    req.on("data", (d) => { body += d; });
    req.on("end", () => {
      const { messages } = JSON.parse(body);
      llm.seen.push(messages[0]?.content ?? "");
      const last = messages[messages.length - 1];
      const line = (o) => res.write(JSON.stringify(o) + "\n");
      if (last.role !== "tool" && /fail/.test(String(last.content))) { res.writeHead(500); res.end("the model is down"); return; }
      res.writeHead(200, { "Content-Type": "application/x-ndjson" });
      if (last.role === "tool") { line({ message: { role: "assistant", content: `done: ${String(last.content).slice(0, 60)}` }, done: true }); res.end(); return; }
      const text = String(last.content);
      const job = /<open-job>\n/.test(messages[0]?.content ?? "") ? "job seen" : "no job seen";
      const reply = /save/.test(text) ? call("save-job", { path: "agent.yaml", yamlContent: AGENT_JOB })
        : /overwrite/.test(text) ? call("save-job", { path: "chain.yaml", yamlContent: /again/.test(text) ? PLAN_JOB : AGENT_JOB })
        : /ask/.test(text) ? call("ask-user", { question: "Which target?", options: ["a.csv", "b.csv"] })
        : /refused plan/.test(text) ? call("validate-yaml-job", { yamlContent: REFUSED_PLAN })
        : /plan/.test(text) ? call("validate-yaml-job", { yamlContent: PLAN_JOB })
        : /secret/.test(text) ? { role: "assistant", content: job }
        : /markdown/.test(text) ? { role: "assistant", content: MARKDOWN_REPLY }
        : null;
      if (reply) { line({ message: reply, done: false }); line({ done: true }); res.end(); return; }
      if (/slow/.test(text)) {
        llm.open++;
        const timer = setInterval(() => line({ message: { role: "assistant", content: `${Math.random().toString(36).slice(2)} ` }, done: false }), 150);
        res.on("close", () => { clearInterval(timer); llm.open--; });
        return;
      }
      line({ message: { role: "assistant", content: `ok: ${text}` }, done: true });
      res.end();
    });
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve({ llm, url: `http://127.0.0.1:${server.address().port}`, stop: () => server.close() })));
}

const fakeLlm = await startFakeLlm();

// ---------------------------------------------------------------- scenarios

const KEY_OF_B = '#d-inspector .transformer[data-index="0"] .kv[data-section="mappings"] input[data-kv="key"]';
const stateFile = (folder, job) => path.join(folder, ".dtpipe/studio", `${job}-debug.json`);

const scenarios = {
  // The agent's panel: every write waits for a card, a refusal writes nothing, the open job reaches the model unless it
  // holds a credential the person keeps here, Stop ends a turn, a reload finds the conversation again.
  async agent({ page: p, folder }) {
    const send = async (text) => {
      await p.ev(`(() => { const t = document.querySelector("#agent-prompt"); t.value = ${JSON.stringify(text)}; })()`);
      await p.click("#agent-send");
    };
    const idle = () => p.until(`document.querySelector("#agent-stop").hidden && !document.querySelector("#agent-now .agent-card button")`, 30000);
    const verdicts = () => p.ev(`document.querySelectorAll("#agent-log .verdict").length`);
    const lastText = () => p.ev(`[...document.querySelectorAll("#agent-log .msg.agent")].pop()?.textContent ?? ""`);

    check("the panel shows", await p.until(`!document.querySelector("#agent-pane").hidden && !!document.querySelector("#agent-prompt")`));
    check("the model is the one the server lists", await p.until(`document.querySelector("#agent-model")?.value === "fake:1"`));
    check("a local model raises no warning", (await p.ev(`document.querySelector("#agent-warning").hidden`)) === true);
    check("the header shows the provider and the address, read only", await p.ev(`document.querySelector("#agent-endpoint")?.textContent === "ollama · ${fakeLlm.url}" && !document.querySelector("#agent-endpoint input")`));
    await p.shot("1-panel");
    const width = () => p.ev(`document.querySelector("#agent-pane").getBoundingClientRect().width`);
    const before0 = await width();
    await p.ev(`document.querySelector('.split[data-split="agent"]').focus()`);
    await p.send("Input.dispatchKeyEvent", { type: "keyDown", key: "ArrowLeft", code: "ArrowLeft", windowsVirtualKeyCode: 37 });
    await p.send("Input.dispatchKeyEvent", { type: "keyUp", key: "ArrowLeft", code: "ArrowLeft", windowsVirtualKeyCode: 37 });
    check("the agent's panel resizes like the others", await p.until(`document.querySelector("#agent-pane").getBoundingClientRect().width > ${before0 + 8}`), String(await width()));

    await send("please save it");
    check("a save waits on a card", await p.until(`/asks to save agent.yaml/.test(document.querySelector("#agent-now")?.textContent ?? "")`));
    check("the card shows the text the studio composed", /generate:5/.test(await p.ev(`document.querySelector("#agent-now pre")?.textContent ?? ""`)));
    check("nothing is written before the answer", !fs.existsSync(path.join(folder, "agent.yaml")));
    await p.shot("2-save-card");
    await p.clickText("#agent-now button", "Refuse");
    check("a refused save ends the turn", await idle());
    check("the meter counts the turn and its steps", await p.until(`/^turn 1 · \\d+ steps?/.test(document.querySelector("#agent-meter").textContent)`), await p.ev(`document.querySelector("#agent-meter").textContent`));
    check("a refused save writes nothing", !fs.existsSync(path.join(folder, "agent.yaml")));
    check("the model reads the refusal", /refused/.test(await lastText()), await lastText());

    await send("please save it");
    await p.clickText("#agent-now button", "Save");
    check("an accepted save ends the turn", await idle());
    check("an accepted save writes the job", fs.existsSync(path.join(folder, "agent.yaml")));
    check("the folder lists the saved job", await p.until(`[...document.querySelectorAll("#jobs button.job")].some((b) => b.textContent === "agent.yaml")`));

    // The agent has no tool that writes a target: what it says of a run is text.
    await send("now run it");
    check("a request to run writes no target and waits on no card", await idle() && !fs.existsSync(path.join(folder, "agent-out.csv")));

    await send("ask me");
    check("a question shows its choices", await p.until(`[...document.querySelectorAll("#agent-now button")].some((b) => b.textContent === "b.csv")`));
    await p.shot("4-question");
    await p.clickText("#agent-now button", "b.csv");
    check("a choice is the next message", await p.until(`[...document.querySelectorAll("#agent-log .msg.user")].pop()?.textContent === "b.csv"`));
    check("the answer comes back", await p.until(`/ok: b\.csv/.test([...document.querySelectorAll("#agent-log .msg.agent")].pop()?.textContent ?? "")`));

    await send("answer in markdown");
    const md = (expr) => p.ev(`(() => { const m = [...document.querySelectorAll("#agent-log .msg.agent")].pop(); return ${expr}; })()`);
    check("an answer's Markdown is drawn as nodes", await p.until(`(() => { const m = [...document.querySelectorAll("#agent-log .msg.agent")].pop();
      return m?.querySelector("h4")?.textContent === "Summary" && m.querySelector("strong")?.textContent === "orders"
        && m.querySelector("p > code")?.textContent === "out.csv" && m.querySelectorAll("li").length === 2 && !!m.querySelector("li em")
        && m.querySelector("pre code")?.textContent === "main:\\n  input: x"
        && m.querySelectorAll("th").length === 2 && m.querySelector("td.md-right")?.textContent === "5"; })()`), String(await md("m?.innerText")));
    check("a link opens only an http address, in another tab", await md(`m.querySelectorAll("a").length === 1
      && m.querySelector("a").getAttribute("href") === "https://example.com/docs" && m.querySelector("a").target === "_blank"
      && /noopener/.test(m.querySelector("a").rel) && m.textContent.includes("[this](javascript:alert(1))")`));
    check("markup the model writes stays text, and so does a mask", await md(`!m.querySelector("script") && window.injected === undefined
      && m.textContent.includes("<script>") && m.textContent.includes("password=***")`));
    await p.shot("4b-markdown");
    check("the Markdown turn ends", await idle());

    check("a job opens", await p.openJob("chain.yaml"));
    await send("make a plan");
    check("the plan shows once the turn ends", await p.until(`!!document.querySelector("#agent-now .agent-plan")`, 30000));
    await p.ev(`document.querySelector("#agent-now .agent-plan").open = true`);
    await p.shot("5-plan");
    check("the plan is on the steps", await p.waitStatus(/plan is on the steps/, 15000), await p.status());
    check("the cards are the plan's", await p.until(`document.querySelectorAll(".dcard").length === 2`), JSON.stringify(await p.badges()));
    check("the job is still the one open", (await p.ev(`document.querySelector("#job-name").textContent`)).startsWith("chain.yaml"));

    fs.writeFileSync(path.join(folder, "secret.yaml"), 'main:\n  input: "pg:Host=h;Username=u;Password=abc"\n  output: "csv:s.csv"\n');
    await p.reload();
    check("the conversation survives a reload", await p.until(`document.querySelectorAll("#agent-log .msg.user").length >= 5`), String(await p.ev(`document.querySelectorAll("#agent-log .msg.user").length`)));
    check("the secret job opens", await p.openJob("secret.yaml") || await p.until(`/secret\.yaml/.test(document.querySelector("#job-name").textContent)`));
    await send("look at this secret");
    check("a credential in the open job waits on a card", await p.until(`/main\.input/.test(document.querySelector("#agent-now .agent-card")?.textContent ?? "")`));
    check("the card never shows the value", !/abc/.test(await p.ev(`document.querySelector("#agent-now").textContent`)));
    await p.shot("6-secret-card");
    const calls = fakeLlm.llm.seen.length;
    check("the model is not called before the answer", fakeLlm.llm.seen.length === calls);
    check("the card offers no way to leave the job out", !(await p.ev(`[...document.querySelectorAll("#agent-now button")].some((b) => /without/i.test(b.textContent))`)));
    await p.clickText("#agent-now button", "Stop the turn");
    check("a stopped turn calls no model", await idle() && fakeLlm.llm.seen.length === calls);
    check("the credential never reached the model", fakeLlm.llm.seen.every((m) => !/Password=abc/.test(m)));
    await send("one more secret");
    check("the job holds every turn that carries it", await p.until(`/main\.input/.test(document.querySelector("#agent-now .agent-card")?.textContent ?? "")`));
    check("the last message stays in sight above the card", await p.ev(`(() => { const log = document.querySelector("#agent-log"); const m = [...log.querySelectorAll(".msg.user")].pop();
      return m.textContent === "one more secret" && m.getBoundingClientRect().bottom <= log.getBoundingClientRect().bottom + 1; })()`));
    await p.clickText("#agent-now button", "Stop the turn");
    check("a second stopped turn calls no model", await idle() && fakeLlm.llm.seen.length === calls);
    check("the panel has no way to leave the job out", await p.ev(`!document.querySelector("#agent-attach")`));
    await p.openJob("chain.yaml");

    const before = await verdicts();
    await send("slow down");
    check("a turn shows what the model streams", await p.until(`/answering/.test(document.querySelector("#agent-now")?.textContent ?? "")`));
    await p.shot("7-streaming");
    await p.reload();
    check("a reload mid-turn finds the turn running", await p.until(`!document.querySelector("#agent-stop").hidden`));
    await p.click("#agent-stop");
    check("Stop ends the turn", await idle());
    check("Stop leaves a verdict", await p.until(`document.querySelectorAll("#agent-log .verdict").length === ${before + 1}`));
    const lastVerdict = () => p.ev(`[...document.querySelectorAll("#agent-log .verdict")].pop()?.textContent ?? ""`);
    check("a turn the person stopped says stopped", /^stopped\b/.test(await lastVerdict()), await lastVerdict());
    check("Stop abandons the model call", await p.until(`${fakeLlm.llm.open} === 0`) && fakeLlm.llm.open === 0);
    await p.shot("8-stopped");
  },

  // What the person changed is never replaced without a word: an edit made while a save card waits survives the save, which
  // waits behind the notice's Apply; Apply clears the notice; a turn that fails gives the text typed back.
  async "agent-edit"({ page: p, folder }) {
    const send = async (text) => {
      await p.ev(`(() => { const t = document.querySelector("#agent-prompt"); t.value = ${JSON.stringify(text)}; })()`);
      await p.click("#agent-send");
    };
    const idle = () => p.until(`document.querySelector("#agent-stop").hidden && !document.querySelector("#agent-now .agent-card button")`, 30000);

    check("the job opens", await p.openJob("chain.yaml"));
    // At 1280 px with the agent's panel open, the canvas still shows a whole step: a card is 210 px wide at x = 30.
    await p.send("Emulation.setDeviceMetricsOverride", { width: 1280, height: 800, deviceScaleFactor: 1, mobile: false });
    const canvas = () => p.ev(`Math.round(document.querySelector("#d-canvas").getBoundingClientRect().width)`);
    check("at 1280 px beside the agent the canvas holds a whole step", await p.until(`document.querySelector("#d-canvas").getBoundingClientRect().width >= 260`), String(await canvas()));
    await p.send("Emulation.clearDeviceMetricsOverride");
    await p.frame();
    await send("overwrite it");
    check("a save over the open job waits on a card", await p.until(`/asks to save chain\\.yaml/.test(document.querySelector("#agent-now")?.textContent ?? "")`));
    const cards = await p.ev(`document.querySelectorAll(".dcard").length`);
    await p.pick("b");
    const since = p.seen.length;
    await p.type(KEY_OF_B, " && true");
    check("the edit is composed while the card waits", await p.waitSeen("/api/design/compose", since));
    await p.clickText("#agent-now button", "Save");
    check("the save ends the turn", await idle());
    check("the save writes the file the person approved", /generate:5/.test(fs.readFileSync(path.join(folder, "chain.yaml"), "utf8")));
    check("the notice says the saved file waits", await p.until(`!document.querySelector("#agent-behind").hidden`));
    check("the edit made while the card waited survives the save",
      await p.ev(`document.querySelectorAll(".dcard").length === ${cards} && (document.querySelector(${JSON.stringify(KEY_OF_B)})?.value ?? "").endsWith("&& true")`),
      String(await p.ev(`document.querySelectorAll(".dcard").length`)));
    check("Apply is in sight with the notice", await p.ev(`(document.querySelector("#agent-behind button")?.offsetWidth ?? 0) > 0`));
    await p.clickText("#agent-behind button", "Apply");
    check("Apply puts the saved file on the cards", await p.until(`document.querySelectorAll(".dcard").length === 2`));
    check("Apply clears the notice", await p.until(`document.querySelector("#agent-behind").hidden`));

    await send("overwrite it again");
    check("a second save waits on a card", await p.until(`/asks to save chain\\.yaml/.test(document.querySelector("#agent-now")?.textContent ?? "")`));
    const before = p.seen.length;
    await p.type("#i-header", " kept");
    check("the header comment is composed while the card waits", await p.waitSeen("/api/design/compose", before));
    await p.clickText("#agent-now button", "Save");
    check("the second save ends the turn", await idle());
    check("the notice says the saved file waits again", await p.until(`!document.querySelector("#agent-behind").hidden`));
    check("the agent's second save is on disk", /generate:7/.test(fs.readFileSync(path.join(folder, "chain.yaml"), "utf8")));
    await p.click("#d-save");
    check("Save replaces the agent's file once the person agrees", await p.waitStatus(/^saved$/, 15000), await p.status());
    const saved = fs.readFileSync(path.join(folder, "chain.yaml"), "utf8");
    check("the file holds the person's cards", /kept/.test(saved) && /generate:5/.test(saved), saved);
    check("the replaced file leaves no notice to apply", await p.until(`document.querySelector("#agent-behind").hidden`));

    await send("fail now");
    check("a failed turn ends", await idle() && await p.until(`[...document.querySelectorAll("#agent-log .verdict")].length > 1`));
    check("a failed turn gives the text typed back", await p.until(`document.querySelector("#agent-prompt").value === "fail now"`), await p.ev(`document.querySelector("#agent-prompt").value`));

    await send("a refused plan");
    check("a plan the check refused neither replaces the steps nor opens, and says why", await idle() && await p.until(`(() => {
      const buttons = [...document.querySelectorAll("#agent-now button")];
      const apply = buttons.find((b) => b.textContent === "Apply to the open job");
      const open = buttons.find((b) => b.textContent === "Open as a new job");
      return !!apply?.disabled && !!open?.disabled && /refused this plan/.test(document.querySelector("#agent-plan-refused")?.textContent ?? "");
    })()`), await p.ev(`document.querySelector("#agent-now")?.textContent ?? ""`));
  },

  // What removes or replaces cards is undone: a configured card deleted comes back with what it held, and so do the cards an
  // agent's plan replaced, which the plan names; undone back to the file, the job is saved again; another job has nothing to undo.
  async undo({ page: p }) {
    const send = async (text) => {
      await p.ev(`(() => { const t = document.querySelector("#agent-prompt"); t.value = ${JSON.stringify(text)}; })()`);
      await p.click("#agent-send");
    };
    const keyOfB = () => p.ev(`document.querySelector(${JSON.stringify(KEY_OF_B)})?.value ?? null`);
    const hasB = `!!document.querySelector('.dcard[data-alias="b"]')`;

    check("the job opens", await p.openJob("chain.yaml"));
    check("a job opens with nothing to undo", (await p.disabled("#d-undo")) === true);
    await p.pick("b");
    check("the card holds a mapping", await p.until(`!!document.querySelector(${JSON.stringify(KEY_OF_B)})?.value`));
    check("the page says step, never card", await p.ev(`(() => { const attrs = [...document.querySelectorAll("[title], [aria-label]")].map((e) => e.title + " " + (e.getAttribute("aria-label") ?? "")); return !/\\bcards?\\b/i.test([document.body.innerText, ...attrs].join("\\n")); })()`));
    const key = await keyOfB();
    await p.clickText("#d-inspector button", "Delete step");
    check("Delete step removes the step", await p.until(`document.querySelectorAll(".dcard").length === 2 && !${hasB}`));
    await p.click("#d-undo");
    check("Undo brings the deleted card back", await p.until(`document.querySelectorAll(".dcard").length === 3 && ${hasB}`));
    await p.pick("b");
    check("the card comes back with what it held", await p.until(`(document.querySelector(${JSON.stringify(KEY_OF_B)})?.value ?? null) === ${JSON.stringify(key)}`), String(await keyOfB()));
    check("undone back to the file, the job is not unsaved", await p.until(`document.querySelector("#d-dirty").hidden`));

    await send("make a plan");
    check("the plan names the cards it changes", await p.until(`/b removed/.test(document.querySelector("#agent-now .plan-marks")?.textContent ?? "")`, 30000),
      await p.ev(`document.querySelector("#agent-now")?.textContent ?? ""`));
    check("the plan is on the steps", await p.until(`document.querySelectorAll(".dcard").length === 2 && !${hasB}`));
    await p.click("#d-undo");
    check("Undo brings back the cards the plan replaced", await p.until(`document.querySelectorAll(".dcard").length === 3 && ${hasB}`));

    await p.click('#d-drawer button[data-tab="yaml"]');
    await p.until(`!!document.querySelector("#d-edit")`);
    await p.ev(`(() => { const t = document.querySelector("#d-edit"); t.value = ${JSON.stringify('a:\n  input: generate:20\nc:\n  from: a\n  output: "null:"\n')}; t.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await send("look at it");
    check("a message waits for the YAML text to be applied", await p.waitStatus(/not applied/, 5000), await p.status());
    await p.click("#d-drawer button[data-apply]");
    check("Apply puts the text on the steps", await p.until(`document.querySelectorAll(".dcard").length === 2 && !${hasB}`));
    await p.click("#d-undo");
    check("Undo brings back the cards the YAML replaced", await p.until(`document.querySelectorAll(".dcard").length === 3 && ${hasB}`));

    check("another job opens", await p.openJob("whole.yaml"));
    check("another job has nothing to undo", await p.until(`document.querySelector("#d-undo")?.disabled === true`));
  },

  // The panel draws the server's last answer: a conversation the server reset (new, or another model) leaves
  // no entry of the old one, and the next turn is drawn.
  async "agent-reset"({ page: p }) {
    const send = async (text) => {
      await p.ev(`(() => { const t = document.querySelector("#agent-prompt"); t.value = ${JSON.stringify(text)}; })()`);
      await p.click("#agent-send");
    };
    const idle = () => p.until(`document.querySelector("#agent-stop").hidden && !document.querySelector("#agent-now .agent-card button")`, 30000);
    const users = () => p.ev(`[...document.querySelectorAll("#agent-log .msg.user")].map((e) => e.textContent)`);
    const quiet = async () => !/bad/.test(await p.ev(`document.querySelector("#status").className`));

    check("the panel shows", await p.until(`!document.querySelector("#agent-pane").hidden && document.querySelector("#agent-model")?.value === "fake:1"`));
    await send("first");
    check("a turn is drawn", await p.until(`/ok: first/.test(document.querySelector("#agent-log")?.textContent ?? "")`) && await idle());

    await p.clickText("#agent-pane .agent-head button", "new");
    check("new empties the log", await p.until(`document.querySelectorAll("#agent-log .turn").length === 0`));
    check("new raises nothing in the status line", await quiet(), await p.status());
    await send("second");
    check("the turn after new is drawn", await p.until(`/ok: second/.test(document.querySelector("#agent-log")?.textContent ?? "")`), JSON.stringify(await users()));
    check("the log holds the new conversation only", (await users()).join() === "second", JSON.stringify(await users()));
    await idle();

    await p.ev(`(() => { const s = document.querySelector("#agent-model"); s.value = "fake:2"; s.dispatchEvent(new Event("change")); })()`);
    check("another model empties the log like new", await p.until(`document.querySelectorAll("#agent-log .turn").length === 0`));
    await send("third");
    check("the turn after another model is drawn", await p.until(`/ok: third/.test(document.querySelector("#agent-log")?.textContent ?? "")`), JSON.stringify(await users()));
    check("the log holds the new conversation only, again", (await users()).join() === "third", JSON.stringify(await users()));
    check("the status line stays quiet", await quiet(), await p.status());
    check("the last turn can end and be followed", await idle());
  },

  // Opening, Preview, a click on each card, pin, ▶ that pins nothing, an edit, ▶ on the pin, Save then Run, unpin.
  async journey({ page: p, folder }) {
    const file = stateFile(folder, "chain.yaml");
    check("the job opens as cards", await p.openJob("chain.yaml"));
    let b = await p.badges();
    const aliases = Object.keys(b);
    check("every card has a badge", aliases.every((a) => b[a]), JSON.stringify(b));
    check("no card has a preview yet", aliases.every((a) => /no preview/.test(b[a])), JSON.stringify(b));
    check("a job nobody pins leaves no state file", !fs.existsSync(file));
    check("the bar has no debug switch, step or continue", await p.ev(`!document.querySelector("#d-mode, #d-step, #d-continue, #d-watch-reset")`));
    check("the bar has Preview", await p.visible("#d-preview"));

    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview (done|failed)/, 30000));
    check("Preview succeeds", /preview done/.test(await p.status()), await p.status());
    b = await p.badges();
    check("every card but the sink shows n rows · m col", aliases.filter((a) => !/sink|^c$/.test(a)).every((a) => /rows · \d+ col/.test(b[a])), JSON.stringify(b));
    check("the drawer is on Preview", (await p.tab()) === "preview");

    for (const a of aliases) {
      await p.pick(a);
      const text = await p.drawerText();
      const sink = a === aliases[aliases.length - 1];
      check(`a click on ${a} shows its ${sink ? "absence of rows" : "rows"}`, sink ? /is an output/.test(text) : /rows delivered/.test(text), text.slice(0, 120));
    }

    const mid = aliases.includes("b") ? "b" : aliases[1];
    await p.click(`.dcard[data-alias="${mid}"] [data-card-tool="pin"]`);
    check("the pin is on", await p.until(`document.querySelector('.dcard[data-alias="${mid}"] [data-card-tool="pin"]')?.getAttribute("aria-pressed") === "true"`));
    check("the badge shows the pin", /📌/.test((await p.badges())[mid]));
    check("Forget pins shows", await p.visible("#d-forget-pins"));
    check("the state file holds the pin", fs.existsSync(file) && JSON.parse(fs.readFileSync(file)).watch.length === 1);

    const other = aliases.find((a) => a !== mid);
    await p.click(`.dcard[data-alias="${other}"] [data-card-tool="play"]`);
    check("▶ finishes", await p.waitStatus(/ran up to/, 30000));
    check("▶ on another card pins nothing", JSON.parse(fs.readFileSync(file)).watch.length === 1, fs.readFileSync(file, "utf8"));

    await p.click('#d-drawer button[data-tab="yaml"]');
    await p.until(`!!document.querySelector("#d-edit")`);
    await p.ev(`(() => { const t = document.querySelector("#d-edit"); t.value = t.value.replace("% 2 == 0", "% 3 == 0"); t.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    check("a YAML text not applied holds the steps", await p.ev(`document.querySelector("#d-canvas").inert && /not applied/.test(document.querySelector("#d-yaml-tab").getAttribute("aria-label"))`));
    await p.click("#d-drawer button[data-apply]");
    check("an edit through YAML marks the cards it touches", await p.until(`[...document.querySelectorAll(".dcard-badge")].some((e) => /edited since preview/.test(e.textContent))`), JSON.stringify(await p.badges()));

    await p.click("#d-preview");
    check("a second Preview finishes", await p.waitStatus(/preview done/, 30000));
    b = await p.badges();
    check("the cards are fresh again", Object.values(b).filter((t) => /rows · \d+ col/.test(t)).length >= 2, JSON.stringify(b));
    const held = JSON.parse(fs.readFileSync(file));
    check("the pin holds a checkpoint after Preview", held.levels.length === 1, JSON.stringify(held));
    const key = held.levels[0]?.key;

    await p.click(`.dcard[data-alias="${mid}"] [data-card-tool="play"]`);
    check("▶ on the pin finishes", await p.waitStatus(/ran up to/, 30000));
    b = await p.badges();
    check("▶ on the pin reads its checkpoint back", JSON.parse(fs.readFileSync(file)).levels[0]?.key === key);
    // Applying the YAML recomposes the job, so the cards carry new names: the first one is the source.
    check("the card upstream keeps its rows", /20 rows/.test(b[Object.keys(b)[0]]), JSON.stringify(b));
    check("the pinned card reads 7 rows", /7 rows/.test(b[mid]), JSON.stringify(b));

    await p.click("#d-save");
    check("Save writes the job", await p.waitStatus(/saved/, 15000), await p.status());
    await p.click("#d-run");
    check("Run opens its confirmation", await p.until(`!!document.querySelector("#d-run-dialog[open]")`));
    const text = await p.dialogText();
    check("Run is the plain real run", /REAL: outputs are written/.test(text) && !/stops at/.test(text), text.slice(0, 200));
    await p.click("#d-run-cancel");

    await p.click(`.dcard[data-alias="${mid}"] [data-card-tool="pin"]`);
    check("unpinning removes the pin and the state file", await p.until(`document.querySelector('.dcard[data-alias="${mid}"] [data-card-tool="pin"]')?.getAttribute("aria-pressed") === "false"`) && !fs.existsSync(file));
  },

  // A real run left suspended by an earlier session: the bar says so, Preview and the verb that writes are held back, the
  // sink writes or abandons it, and the pin survives.
  async "real-state"({ page: p, folder }) {
    const file = stateFile(folder, "chain.yaml");
    check("the job opens", await p.openJob("chain.yaml"));
    check("the bar says a run is suspended", await p.until(`!document.querySelector("#d-suspended")?.hidden`));
    check("the bar has no Abandon and no Continue", await p.ev(`!document.querySelector("#d-abandon, #d-continue")`));
    check("Preview is held back", await p.until(`document.querySelector("#d-preview")?.disabled === true`));
    check("the verb that writes is held back", (await p.disabled("#d-run")) === true);
    check("the verb that writes is named Run for real…", (await p.ev(`document.querySelector("#d-run")?.textContent`)) === "Run for real…");
    check("the sink says the run waits on it", await p.until(`/⏸/.test(document.querySelector('.dcard[data-alias="c"] .dcard-badge')?.textContent ?? "")`), JSON.stringify(await p.badges()));
    check("the sink that holds no rows offers Abandon and no Write", await p.ev(`!document.querySelector('.dcard[data-alias="c"] [data-card-tool="write"]') && !!document.querySelector('.dcard[data-alias="c"] [data-card-tool="abandon"]')`));
    check("a card that is no sink offers neither", await p.ev(`!document.querySelector('.dcard[data-alias="b"] [data-card-tool="write"], .dcard[data-alias="b"] [data-card-tool="abandon"]')`));
    await p.cardTool("c", "abandon");
    check("Abandon hands the page back", await p.until(`document.querySelector("#d-suspended").hidden && document.querySelector("#d-run").disabled === false && document.querySelector("#d-preview").disabled === false`));
    await p.click("#d-preview");
    check("Preview works after Abandon", await p.waitStatus(/preview done/, 30000), await p.status());
    check("the pin survives Abandon", (await p.pinned("b")) === "true");
    check("Forget pins shows", await p.visible("#d-forget-pins"));
    await p.click("#d-forget-pins");
    check("Forget pins unpins and hides itself", await p.until(`document.querySelector("#d-forget-pins").hidden`) && (await p.pinned("b")) === "false");
    check("Forget pins leaves no state file", !fs.existsSync(file));
  },

  // Run for real… without the case ticked writes at once, after the confirmation, to every sink.
  async "write-plain"({ page: p, folder }) {
    check("the job opens", await p.openJob("review.yaml"));
    await p.click("#d-run");
    check("the confirmation opens", await p.until(`!!document.querySelector("#d-run-confirm")`));
    check("the case is not ticked", (await p.ev(`document.querySelector("#d-review")?.checked`)) === false);
    check("the confirmation says the targets are written", /last stage writes|REAL: outputs are written/.test(await p.dialogText()), (await p.dialogText()).slice(0, 200));
    check("nothing is written before the confirmation", !fs.existsSync(path.join(folder, "c.csv")) && !fs.existsSync(path.join(folder, "e.csv")));
    await p.click("#d-run-confirm");
    check("the run succeeds", await p.waitStatus(/run succeeded/, 30000), await p.status());
    check("both targets are written", fs.existsSync(path.join(folder, "c.csv")) && fs.existsSync(path.join(folder, "e.csv")));
    check("no sink is left waiting", await p.ev(`document.querySelector("#d-suspended").hidden && !document.querySelector("[data-card-tool='write']")`));
  },

  // Run for real… with a target unticked writes the others only, and the confirmation names the number it writes.
  async "write-choose"({ page: p, folder }) {
    check("the job opens", await p.openJob("review.yaml"));
    await p.click("#d-run");
    check("the confirmation lists both targets", await p.until(`!!document.querySelector("#d-target-c") && !!document.querySelector("#d-target-e")`));
    check("it offers to write both", /Write 2 outputs/.test(await p.ev(`document.querySelector("#d-run-confirm")?.innerText ?? ""`)));
    await p.click("#d-target-e");
    check("the choice re-prepares for one target", await p.until(`/Write 1 output$/.test(document.querySelector("#d-run-confirm")?.innerText ?? "")`));
    check("the target ticked keeps its box", (await p.ev(`document.querySelector("#d-target-c")?.checked`)) === true && (await p.ev(`document.querySelector("#d-target-e")?.checked`)) === false);
    await p.click("#d-run-confirm");
    check("the run succeeds", await p.waitStatus(/run succeeded/, 30000), await p.status());
    check("only the chosen target is written", fs.existsSync(path.join(folder, "c.csv")) && !fs.existsSync(path.join(folder, "e.csv")));
  },

  // Review first: nothing is written, every sink says what waits, a sink writes the whole run.
  async "review-write"({ page: p, folder }) {
    const files = () => ["c.csv", "e.csv"].map((f) => fs.existsSync(path.join(folder, f)));
    check("the job opens", await p.openJob("review.yaml"));
    await p.click("#d-run");
    check("the confirmation opens", await p.until(`!!document.querySelector("#d-review")`));
    await p.click("#d-review");
    check("the case re-prepares the run as a review", await p.until(`/stops before every writer/.test(document.querySelector("#d-run-dialog")?.innerText ?? "")`), (await p.drawerText()).slice(0, 200));
    check("the case stays ticked", (await p.ev(`document.querySelector("#d-review")?.checked`)) === true);
    await p.click("#d-run-confirm");
    check("the review ends", await p.waitStatus(/run succeeded/, 30000), await p.status());
    check("nothing is written", files().every((f) => !f), JSON.stringify(files()));
    check("the sinks say what waits", await p.until(`/⏸ 10 rows queued/.test(document.querySelector('.dcard[data-alias="c"] .dcard-badge')?.textContent ?? "") && /⏸ 20 rows queued/.test(document.querySelector('.dcard[data-alias="e"] .dcard-badge')?.textContent ?? "")`), JSON.stringify(await p.badges()));
    check("the bar says a run is suspended", await p.visible("#d-suspended"));
    check("Preview and Run for real… are held back", (await p.disabled("#d-preview")) === true && (await p.disabled("#d-run")) === true);
    const held = JSON.parse(fs.readFileSync(stateFile(folder, "review.yaml"), "utf8"));
    check("the review pinned nothing", held.watch.length === 0 && held.levels.length === 2, JSON.stringify(held));
    await p.pick("c");
    check("a click on the sink shows the rows that wait", await p.until(`/10 rows queued/.test(document.querySelector("#d-drawer .drawer-body")?.innerText ?? "") && !!document.querySelector("#d-drawer .drawer-body table")`), (await p.drawerText()).slice(0, 200));
    await p.cardTool("c", "write");
    check("Write opens the confirmation of the continuation", await p.until(`!!document.querySelector("#d-run-confirm")`));
    check("the continuation has no case", await p.ev(`!document.querySelector("#d-review")`));
    check("the continuation reads the held rows", /Held from before/.test(await p.dialogText()), (await p.dialogText()).slice(0, 300));
    check("nothing is written before the confirmation", files().every((f) => !f));
    await p.click("#d-run-confirm");
    check("the continuation succeeds", await p.waitStatus(/run succeeded/, 30000), await p.status());
    check("only the sink that was written is written", files()[0] === true && files()[1] === false, JSON.stringify(files()));
    check("the other sink still waits", await p.until(`!!document.querySelector('.dcard[data-alias="e"] [data-card-tool="write"]') && !document.querySelector("#d-suspended").hidden`));
    await p.cardTool("e", "write");
    await p.until(`!!document.querySelector("#d-run-confirm")`);
    await p.click("#d-run-confirm");
    for (let i = 0; i < 150 && !files()[1]; i++) await new Promise((r) => setTimeout(r, 200));
    check("both targets are written", files().every(Boolean), JSON.stringify(files()));
    check("the targets hold the reviewed rows", fs.readFileSync(path.join(folder, "c.csv"), "utf8").trim().split("\n").length === 11 && fs.readFileSync(path.join(folder, "e.csv"), "utf8").trim().split("\n").length === 21);
    check("the page is handed back", await p.until(`document.querySelector("#d-suspended").hidden && document.querySelector("#d-run").disabled === false && !document.querySelector("[data-card-tool='write']")`));
    check("the state file is gone", !fs.existsSync(stateFile(folder, "review.yaml")));
  },

  // Review first, then abandon from a sink: nothing is written and the page is free again.
  async "review-abandon"({ page: p, folder }) {
    check("the job opens", await p.openJob("review.yaml"));
    await p.click("#d-run");
    await p.until(`!!document.querySelector("#d-review")`);
    await p.click("#d-review");
    await p.until(`/stops before every writer/.test(document.querySelector("#d-run-dialog")?.innerText ?? "")`);
    await p.click("#d-run-confirm");
    check("the review ends", await p.waitStatus(/run succeeded/, 30000), await p.status());
    check("the sinks wait", await p.until(`document.querySelectorAll("[data-card-tool='abandon']").length === 2`));
    await p.cardTool("e", "abandon");
    check("Abandon frees the page", await p.until(`document.querySelector("#d-suspended").hidden && document.querySelector("#d-run").disabled === false && !document.querySelector("[data-card-tool='abandon']")`));
    check("nothing was written", !fs.existsSync(path.join(folder, "c.csv")) && !fs.existsSync(path.join(folder, "e.csv")));
    check("the state file is gone", !fs.existsSync(stateFile(folder, "review.yaml")));
    check("the case keeps its choice for the job", await p.until(`true`) && JSON.parse(fs.readFileSync(path.join(folder, ".dtpipe/studio/view.json"), "utf8")).jobs?.["review.yaml"]?.review === true);
  },

  // A reload while the run is suspended: the sinks still wait, with their rows, and Write finishes the run.
  async "review-reload"({ page: p, folder }) {
    check("the job opens", await p.openJob("review.yaml"));
    await p.click("#d-run");
    await p.until(`!!document.querySelector("#d-review")`);
    await p.click("#d-review");
    await p.until(`/stops before every writer/.test(document.querySelector("#d-run-dialog")?.innerText ?? "")`);
    await p.click("#d-run-confirm");
    check("the review ends", await p.waitStatus(/run succeeded/, 30000), await p.status());
    await p.until(`!!document.querySelector("[data-card-tool='write']")`);
    await p.reload();
    check("the job opens again", await p.until(`document.querySelector("#job-name")?.textContent === "review.yaml" && document.querySelectorAll(".dcard").length >= 2 && !!document.querySelector("#d-drawer .tabs")`));
    check("the sinks still wait, with their rows", await p.until(`/⏸ 10 rows queued/.test(document.querySelector('.dcard[data-alias="c"] .dcard-badge')?.textContent ?? "") && /⏸ 20 rows queued/.test(document.querySelector('.dcard[data-alias="e"] .dcard-badge')?.textContent ?? "")`), JSON.stringify(await p.badges()));
    check("the bar says a run is suspended", await p.until(`!document.querySelector("#d-suspended")?.hidden`));
    check("the rows that wait are shown on a sink", await p.until(`!!document.querySelector("#d-drawer .drawer-body table")`), (await p.drawerText()).slice(0, 200));
    check("the case is ticked as it was left", await p.until(`true`));
    await p.cardTool("e", "write");
    await p.until(`!!document.querySelector("#d-run-confirm")`);
    await p.click("#d-run-confirm");
    check("Write finishes the run of that target", await p.waitStatus(/run succeeded/, 30000), await p.status());
    check("that target is written and the other still waits", fs.existsSync(path.join(folder, "e.csv")) && !fs.existsSync(path.join(folder, "c.csv"))
      && await p.until(`!!document.querySelector('.dcard[data-alias="c"] [data-card-tool="write"]')`));
    await p.cardTool("c", "write");
    await p.until(`!!document.querySelector("#d-run-confirm")`);
    await p.click("#d-run-confirm");
    for (let i = 0; i < 150 && !fs.existsSync(path.join(folder, "c.csv")); i++) await new Promise((r) => setTimeout(r, 200));
    check("both targets are written", fs.existsSync(path.join(folder, "c.csv")) && fs.existsSync(path.join(folder, "e.csv")));
  },

  // A branch that runs whole (a stream processor): its inside is not cuttable.
  async "whole-branch"({ page: p }) {
    check("the job opens", await p.openJob("whole.yaml"));
    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview (done|failed)/, 30000));
    check("Preview succeeds", /preview done/.test(await p.status()), await p.status());
    const b = await p.badges();
    check("the end of the branch shows its rows", /rows · \d+ col/.test(b.b ?? "") || /rows · \d+ col/.test(b.a ?? ""), JSON.stringify(b));
    check("the source a processor reads shows its rows and can be pinned", /20 rows/.test(b.a ?? "") && !(await p.ev(`document.querySelector('.dcard[data-alias="a"] [data-card-tool="pin"]')?.getAttribute("aria-disabled")`)), JSON.stringify(b));
    check("the processor's end shows only its own rows", /5 rows/.test(b.b ?? ""), JSON.stringify(b));
  },

  // The canvas scaled out stays usable (a card dragged follows the pointer, Fit shows every card, 100% restores the page as drawn),
  // and a SQL step lists the columns its inputs deliver once they are previewed, and puts one in its query when it is clicked.
  async "scale-and-columns"({ page: p }) {
    check("the job opens", await p.openJob("sql.yaml"));
    const centre = (selector) => p.ev(`(() => { const b = document.querySelector(${JSON.stringify(selector)}).getBoundingClientRect(); return [b.x + b.width / 2, b.y + b.height / 2]; })()`);
    const transform = () => p.ev(`document.querySelector("#d-inner").style.transform`);

    check("the page opens at 100%", (await p.ev(`document.querySelector("#d-scale-value").textContent`)) === "100%" && (await transform()) === "");
    check("the scale buttons have names", await p.ev(`["d-scale-out", "d-scale-in", "d-scale-value", "d-scale-fit"].every((id) => !!document.getElementById(id).textContent.trim() && (document.getElementById(id).getAttribute("aria-label") || document.getElementById(id).textContent.trim()).length > 1)`));
    await p.click("#d-scale-out");
    await p.click("#d-scale-out");
    check("zooming out scales the canvas", /^scale\(0\.[0-9]+\)$/.test(await transform()), await transform());
    check("the scale is said", /^\d+%$/.test(await p.ev(`document.querySelector("#d-scale-value").textContent`)) && (await p.ev(`document.querySelector("#d-scale-value").textContent`)) !== "100%");
    check("the scaled canvas still covers the whole viewport", await p.ev(`(() => { const canvas = document.querySelector("#d-canvas"); const c = canvas.getBoundingClientRect(); const i = document.querySelector("#d-inner").getBoundingClientRect(); return i.right >= c.left + canvas.clientLeft + canvas.clientWidth - 1 && i.bottom >= c.top + canvas.clientTop + canvas.clientHeight - 1; })()`));

    // A card dragged by 60 × 40 pixels of the screen ends 60 × 40 pixels from where it was, whatever the scale.
    const head = '.dcard[data-alias="a"] .dcard-head';
    const [x0, y0] = await centre(head);
    await p.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: x0, y: y0, button: "none", buttons: 0 });
    await p.send("Input.dispatchMouseEvent", { type: "mousePressed", x: x0, y: y0, button: "left", clickCount: 1, buttons: 1 });
    await p.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: x0 + 30, y: y0 + 20, button: "left", buttons: 1 });
    await p.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: x0 + 60, y: y0 + 40, button: "left", buttons: 1 });
    await p.send("Input.dispatchMouseEvent", { type: "mouseReleased", x: x0 + 60, y: y0 + 40, button: "left", clickCount: 1, buttons: 0 });
    await p.frame();
    const [x1, y1] = await centre(head);
    check("a card dragged on the scaled canvas follows the pointer", Math.abs(x1 - x0 - 60) <= 4 && Math.abs(y1 - y0 - 40) <= 4, JSON.stringify([x1 - x0, y1 - y0]));

    await p.click("#d-scale-fit");
    check("Fit shows every card", await p.ev(`(() => { const c = document.querySelector("#d-canvas").getBoundingClientRect(); return [...document.querySelectorAll(".dcard")].every((d) => { const r = d.getBoundingClientRect(); return r.left >= c.left - 1 && r.right <= c.right + 1 && r.top >= c.top - 1 && r.bottom <= c.bottom + 1; }); })()`));
    await p.click("#d-scale-value");
    check("the scale button brings back 100%", (await transform()) === "" && (await p.ev(`document.querySelector("#d-scale-value").textContent`)) === "100%");

    // The columns of a SQL step's input.
    await p.pick("q");
    check("a SQL step shows its query", await p.until(`!!document.querySelector("#i-query")`));
    check("before a preview its inputs say their columns are not known", await p.ev(`/previewed/.test(document.querySelector("#i-columns").textContent)`), await p.ev(`document.querySelector("#i-columns").textContent`));
    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview (done|failed)/, 30000));
    check("the inspector still shows the SQL step", await p.ev(`!!document.querySelector("#i-query")`));
    check("the columns of the input show once previewed", await p.until(`[...document.querySelectorAll("#i-columns .col-chip")].some((b) => b.textContent === "GenerateIndex")`), await p.ev(`document.querySelector("#i-columns").textContent`));
    await p.ev(`(() => { const t = document.querySelector("#i-query"); t.focus(); t.setSelectionRange(t.value.length, t.value.length); })()`);
    await p.clickText("#i-columns .col-chip", "GenerateIndex");
    check("a click puts the column at the caret", await p.ev(`document.querySelector("#i-query").value.endsWith("GenerateIndex")`), await p.ev(`document.querySelector("#i-query").value`));
    check("the step takes it as typed", await p.ev(`!document.querySelector("#d-dirty").hidden`));
  },

  // An edit made while Preview's answer is held back: the rows taken must be judged against the new text.
  async "edit-during-preview"({ page: p }) {
    check("the job opens", await p.openJob("chain.yaml"));
    await p.pick("b");
    await p.armHold();
    await p.click("#d-preview");
    check("the engine answered and the page is still waiting", await p.held());
    check("the page says it is running", (await p.state("a")) === "running", await p.state("a"));
    const since = p.seen.length;
    await p.type(KEY_OF_B, " && true");
    check("the edit is composed while the preview runs", await p.waitSeen("/api/design/compose", since));
    check("the edit is planned while the preview runs", await p.waitSeen("/api/debug/plan", since));
    await p.release();
    check("Preview ends", await p.waitStatus(/preview (done|failed)/, 30000));
    check("the card that was edited says so", await p.until(`document.querySelector('.dcard[data-alias="b"] .dcard-badge')?.dataset.cardState === "edited"`), JSON.stringify(await p.badges()));
    const b = await p.badges();
    check("the card before it takes its rows", /rows · \d+ col/.test(b.a), JSON.stringify(b));
  },

  // An edit made while a real run holds the engine: judged at once, and Stop ends the run with 130.
  async "edit-during-run"({ page: p }) {
    check("the job opens", await p.openJob("slow.yaml"));
    await p.ev(`(() => { const e = document.querySelector("#d-watch-rows"); e.value = "5"; e.dispatchEvent(new Event("change")); })()`);
    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview done/, 30000), await p.status());
    check("the card has rows", /rows · \d+ col/.test((await p.badges()).b));
    await p.click("#d-save");
    check("Save writes the job", await p.waitStatus(/saved/, 15000), await p.status());
    await p.click("#d-run");
    check("Run opens its confirmation", await p.until(`!!document.querySelector("#d-run-confirm")`));
    await p.click("#d-run-confirm");
    check("the run is going", await p.until(`!!document.querySelector("#d-run-stop")`));
    await p.pick("b");
    const since = p.seen.length;
    await p.type(KEY_OF_B, " && true");
    check("the edit is composed during the run", await p.waitSeen("/api/design/compose", since));
    check("the edit is planned during the run", await p.waitSeen("/api/debug/plan", since));
    check("the card that was edited says so while the run goes on", await p.until(`document.querySelector('.dcard[data-alias="b"] .dcard-badge')?.dataset.cardState === "edited"`), JSON.stringify(await p.badges()));
    check("the run is still going", await p.visible("#d-run-stop"));
    await p.click("#d-run-stop");
    check("Stop ends the run as stopped", await p.waitStatus(/run stopped/, 30000), await p.status());
  },

  // Two jobs asked for in a row, the first one's cards arriving last: only the last one asked for is shown.
  async "open-race"({ page: p }) {
    await p.until(`document.querySelectorAll("#jobs button.job").length === 2`);
    await p.armHold("/api/design/decompose");
    const open = (name) => p.ev(`[...document.querySelectorAll("#jobs button.job")].find((b) => b.textContent === ${JSON.stringify(name)}).click()`);
    await open("chain.yaml");
    check("the first job's cards are held back", await p.held());
    await open("whole.yaml");
    check("the second job opens", await p.until(`document.querySelectorAll(".dcard").length === 2 && document.querySelector("#job-name")?.textContent === "whole.yaml"`));
    await p.release();
    await sleep(800);
    const shown = await p.ev(`({ cards: document.querySelectorAll(".dcard").length, job: document.querySelector("#job-name")?.textContent })`);
    check("the first job's late cards are dropped", shown.cards === 2 && shown.job === "whole.yaml", JSON.stringify(shown));
  },

  // How the page was left (tab, card, rows, pane sizes) comes back after a reload, kept by the studio and not by the browser.
  async "view-kept"({ page: p, folder }) {
    const file = path.join(folder, ".dtpipe/studio/view.json");
    check("the job opens", await p.openJob("chain.yaml"));
    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview done/, 30000));
    await p.pick("b");
    await p.ev(`(() => { const e = document.querySelector("#d-watch-rows"); e.value = "7"; e.dispatchEvent(new Event("change")); })()`);
    await p.ev(`document.querySelector('.split[data-split="pal"]').focus()`);
    await p.send("Input.dispatchKeyEvent", { type: "keyDown", key: "ArrowRight", code: "ArrowRight", windowsVirtualKeyCode: 39 });
    await p.send("Input.dispatchKeyEvent", { type: "keyUp", key: "ArrowRight", code: "ArrowRight", windowsVirtualKeyCode: 39 });
    const kept = () => (fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, "utf8")) : {});
    for (let i = 0; i < 100 && !(kept().jobs?.["chain.yaml"]?.rows === 7 && kept().sizes?.pal === 236); i++) await sleep(100);
    const view = kept();
    check("the studio kept the tab, the card and the rows", view.jobs?.["chain.yaml"]?.tab === "preview" && view.jobs["chain.yaml"].card === "b" && view.jobs["chain.yaml"].rows === 7, JSON.stringify(view));
    check("the studio kept the pane's size", view.sizes?.pal === 236, JSON.stringify(view));
    check("the browser kept nothing", (await p.ev(`localStorage.length`)) === 0);

    await p.reload();
    check("the studio kept the job open", kept().open === "chain.yaml", JSON.stringify(kept()));
    check("the job opens again by itself", await p.until(`document.querySelector("#job-name")?.textContent === "chain.yaml" && document.querySelectorAll(".dcard").length >= 2 && !!document.querySelector("#d-drawer .tabs")`));
    check("the tab is the one left", (await p.tab()) === "preview", await p.tab());
    check("the card is the one left", await p.ev(`document.querySelector('.dcard[data-alias="b"]')?.classList.contains("selected")`));
    check("the rows are the ones asked", (await p.ev(`document.querySelector("#d-watch-rows")?.value`)) === "7");
    check("the pane has the size it was left at", (await p.ev(`document.querySelector("main").style.getPropertyValue("--pal-w")`)) === "236px", await p.ev(`document.querySelector("main").style.getPropertyValue("--pal-w")`));
  },

  // A preview over a source that answers one row at a time slowly: Stop abandons the request, the page is free again at
  // once and says so, and the engine stops at its next batch instead of reading the thousand rows.
  async "cancel-preview"({ page: p }) {
    check("the job opens", await p.openJob("cancel.yaml"));
    check("Stop is hidden while nothing runs", !(await p.visible("#d-preview-cancel")));
    await p.click("#d-preview");
    check("Stop shows while the preview runs", await p.until(`!document.querySelector("#d-preview-cancel").hidden`));
    await p.click("#d-preview-cancel");
    check("the preview says it was stopped", await p.waitStatus(/preview stopped/, 15000), await p.status());
    check("Preview is available again and Stop is gone", await p.until(`!document.querySelector("#d-preview").disabled && document.querySelector("#d-preview-cancel").hidden`));
  },

  // Typing in the inspector across the page's own timers: the field keeps its focus, its text and its caret.
  async typing({ page: p }) {
    check("the job opens", await p.openJob("chain.yaml"));
    await p.pick("a");
    check("the inspector shows the source's YAML", await p.until(`!!document.querySelector("#i-yaml")`));
    const since = p.seen.length;
    await p.type("#i-yaml", "\n# note");
    check("the text composed while typing", await p.waitSeen("/api/design/compose", since));
    await p.frame();
    const field = await p.ev(`(() => { const e = document.querySelector("#i-yaml"); return { focused: document.activeElement === e, tail: e?.value.slice(-6), caret: e?.selectionStart === e?.value.length }; })()`);
    check("the field keeps its focus", field.focused, JSON.stringify(field));
    check("the field keeps what was typed", field.tail === "# note", JSON.stringify(field));
    check("the caret stays at the end", field.caret, JSON.stringify(field));
  },

  // No action of the drawer leaves the screen: whatever tab is open, at the drawer's smallest and tallest and in a short window,
  // each button of the action bar lies inside the drawer and the window, with no scrolling to reach it.
  async "drawer-actions"({ page: p }) {
    check("the job opens", await p.openJob("chain.yaml"));
    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview (done|failed)/, 30000));
    await p.pick("b");
    const tabs = await p.ev(`[...document.querySelectorAll("#d-drawer .tabs button")].map((b) => b.dataset.tab)`);
    // The handle's own keys, as a person moves it: each press is 16 px, and the layout bounds the result.
    const press = (key, times) => p.ev(`(() => { const h = document.querySelector('.split-row'); for (let i = 0; i < ${times}; i++) h.dispatchEvent(new KeyboardEvent("keydown", { key: ${JSON.stringify(key)}, bubbles: true, cancelable: true })); })()`);
    const lost = () => p.ev(`(() => {
      const drawer = document.querySelector("#d-drawer").getBoundingClientRect();
      const bar = document.querySelector("#d-drawer .drawer-actions");
      const out = [];
      if (bar) for (const b of bar.querySelectorAll("button")) {
        const r = b.getBoundingClientRect();
        if (r.width === 0 || r.top < drawer.top - 0.5 || r.bottom > drawer.bottom + 0.5 || r.top < 0 || r.bottom > innerHeight) out.push(b.textContent);
      }
      const body = document.querySelector("#d-drawer .drawer-body");
      const edit = document.querySelector("#d-edit");
      if (edit && bar && edit.getBoundingClientRect().bottom > bar.getBoundingClientRect().top + 0.5) out.push("the editor overlaps the bar");
      if (edit && edit.getBoundingClientRect().height < 40) out.push("the editor is " + Math.round(edit.getBoundingClientRect().height) + " px");
      for (const t of document.querySelectorAll("#d-drawer .drawer-body.fill > .scroll")) if (t.getBoundingClientRect().bottom > body.getBoundingClientRect().bottom + 0.5) out.push("a table leaves the body");
      if (document.querySelector("#d-drawer .tabs").getBoundingClientRect().height > 50) out.push("the tabs wrap");
      return out.join(", ");
    })()`);
    const geometry = () => p.ev(`(() => { const r = (s) => Math.round(document.querySelector(s).getBoundingClientRect().height); return { drawer: r("#d-drawer"), canvas: r("#d-canvas") }; })()`);
    const everyTab = async (when) => {
      for (const tab of tabs) {
        await p.click(`#d-drawer .tabs button[data-tab="${tab}"]`);
        check(`${when}: no action leaves the ${tab} tab`, (await lost()) === "", `${await lost()} ${JSON.stringify(await geometry())}`);
      }
    };
    const hasBar = async (tab) => { await p.click(`#d-drawer .tabs button[data-tab="${tab}"]`); return p.ev(`document.querySelectorAll("#d-drawer .drawer-actions button").length`); };
    check("the YAML tab has Copy, Apply and Revert in its bar", (await hasBar("yaml")) === 3);
    check("the Publish tab has its button in its bar", (await hasBar("publish")) === 1);

    await everyTab("at the default size");
    await press("ArrowDown", 40);
    await p.frame();
    const small = await geometry();
    check("the drawer stops at its floor", small.drawer >= 210 && small.drawer <= 230, JSON.stringify(small));
    await everyTab("at the drawer's smallest");

    await press("ArrowUp", 60);
    await p.frame();
    const tall = await geometry();
    check("the drawer leaves the canvas its floor", tall.canvas >= 120, JSON.stringify(tall));
    await everyTab("at the drawer's tallest");

    // A window too short for the size kept: the layout shrinks the drawer, and what was asked stays for a taller window.
    await p.send("Emulation.setDeviceMetricsOverride", { width: 1280, height: 520, deviceScaleFactor: 1, mobile: false });
    await p.frame();
    const short = await geometry();
    check("in a short window the canvas keeps its floor", short.canvas >= 120 && short.drawer >= 210, JSON.stringify(short));
    await everyTab("in a short window");
    await press("ArrowUp", 60);
    await p.frame();
    check("in a short window the drawer cannot be dragged over the canvas", (await geometry()).canvas >= 120, JSON.stringify(await geometry()));
    await everyTab("in a short window, drawer asked tallest");
    await p.send("Emulation.clearDeviceMetricsOverride");
    await p.frame();
  },

  // No action of a dialog leaves the screen: its head and its body are apart, the body scrolls, and the buttons that end the body
  // stay at its foot, whatever the window's height.
  async "dialog-actions"({ page: p }) {
    check("the job opens", await p.openJob("chain.yaml"));
    const lost = () => p.ev(`(() => {
      const d = document.querySelector(".studio-dialog[open], #d-run-dialog[open]");
      if (!d) return "no dialog";
      const box = d.getBoundingClientRect();
      const out = [];
      if (box.top < -0.5 || box.bottom > innerHeight + 0.5) out.push("the dialog leaves the window");
      for (const b of d.querySelectorAll(".dialog-actions button, .run-actions button, [aria-label='Close dialog']")) {
        if (!b.offsetParent) continue;
        const r = b.getBoundingClientRect();
        const limit = (b.closest(".dialog-body, .run-body") ?? d).getBoundingClientRect();
        if (r.top < Math.max(0, limit.top) - 0.5 || r.bottom > Math.min(innerHeight, limit.bottom) + 0.5) out.push((b.textContent.trim() || b.getAttribute("aria-label")) + " " + Math.round(r.top) + ".." + Math.round(r.bottom) + " of " + Math.round(limit.top) + ".." + Math.round(limit.bottom));
      }
      return out.join(", ");
    })()`);
    const opened = (selector) => p.until(`!!document.querySelector(${JSON.stringify(selector)})`);
    const dialogs = {
      "Connect a model": async () => { await p.click("#agent-link"); return opened(".studio-dialog[open] #d-agent-submit"); },
      "Connect a coordinator": async () => { await p.click('#d-drawer .tabs button[data-tab="publish"]'); await p.click("#publish-connect"); return opened("#d-coordinator-dialog[open]"); },
      "Open a folder": async () => { await p.click("#folder"); return opened("#d-workspace-dialog[open]"); },
      "New job from CLI": async () => { if (await p.ev(`document.querySelector("#side-jobs-view").hidden`)) await p.click("#side-jobs"); await p.click("#new-job-trigger"); await p.click("#new-from-cli"); return opened("#d-cli-dialog[open]"); },
      "Run for real": async () => {
        await p.click("#d-run");
        if (!(await opened("#d-run-dialog[open]"))) return false;
        await p.ev(`(() => { const r = document.querySelector("#d-review"); if (r) { r.checked = true; r.dispatchEvent(new Event("change")); } })()`);
        return p.until(`/stops before every writer|holds every row/.test(document.querySelector("#d-run-dialog")?.innerText ?? "")`);
      },
    };
    const closeAll = async () => {
      await p.ev(`document.querySelector("#d-run-cancel")?.click(); document.querySelector(".studio-dialog[open] [aria-label='Close dialog']")?.click()`);
      await p.until(`!document.querySelector("dialog[open]")`);
    };
    for (const height of [700, 520, 420, 360]) {
      await p.send("Emulation.setDeviceMetricsOverride", { width: 1280, height, deviceScaleFactor: 1, mobile: false });
      await p.frame();
      for (const [name, open] of Object.entries(dialogs)) {
        check(`${height} px: ${name} opens`, await open());
        check(`${height} px: no action of ${name} leaves the screen`, (await lost()) === "", await lost());
        await closeAll();
      }
    }
    await p.send("Emulation.clearDeviceMetricsOverride");
    await p.frame();
  },

  // The agent's panel keeps its input in view down to a short window, and what a card or a plan waits for stays at the foot of the
  // log, however far the person has scrolled up.
  async "agent-actions"({ page: p }) {
    const idle = () => p.until(`document.querySelector("#agent-stop").hidden && !document.querySelector("#agent-now .agent-card button")`, 30000);
    check("the job opens", await p.openJob("chain.yaml"));
    await p.send("Emulation.setDeviceMetricsOverride", { width: 1280, height: 420, deviceScaleFactor: 1, mobile: false });
    await p.frame();
    const sendLost = () => p.ev(`(() => { const r = document.querySelector("#agent-send").getBoundingClientRect(); const pane = document.querySelector("#agent-pane").getBoundingClientRect();
      return r.top < pane.top || r.bottom > Math.min(innerHeight, pane.bottom) + 0.5 ? "Send " + Math.round(r.top) + ".." + Math.round(r.bottom) + " of " + Math.round(pane.top) + ".." + Math.round(pane.bottom) : ""; })()`);
    check("in a window of 420 px Send is in view", (await sendLost()) === "", await sendLost());
    await p.ev(`(() => { const t = document.querySelector("#agent-prompt"); t.value = "overwrite it"; })()`);
    await p.click("#agent-send");
    check("a save over the open job waits on a card", await p.until(`/asks to save chain\\.yaml/.test(document.querySelector("#agent-now")?.textContent ?? "")`));
    await p.ev(`document.querySelector("#agent-log").scrollTop = 0`);
    await p.frame();
    const choicesLost = () => p.ev(`(() => { const log = document.querySelector("#agent-log").getBoundingClientRect(); const out = [];
      for (const b of document.querySelectorAll("#agent-now .agent-card .agent-actions button")) { const r = b.getBoundingClientRect(); if (r.top < log.top - 0.5 || r.bottom > Math.min(innerHeight, log.bottom) + 0.5) out.push(b.textContent); }
      return out.join(","); })()`);
    check("the card's choices are in view with the log scrolled to its top", (await choicesLost()) === "" && await p.ev(`document.querySelectorAll("#agent-now .agent-card .agent-actions button").length > 0`), await choicesLost());
    await p.clickText("#agent-now button", "Save");
    check("the save ends the turn", await idle());
    await p.send("Emulation.clearDeviceMetricsOverride");
    await p.frame();
  },

  // What a pointer does, the keyboard does: Tab reaches every card, a card is chosen with Enter, and a wire is undone and
  // made again from its inspector; the drag of a wire still works. Every control has a name, and the text reads at 4.5:1
  // in both themes, across the screens a person opens.
  async keyboard({ page: p }) {
    const wires = () => p.ev(`[...document.querySelectorAll(".dedge-hit")].map((e) => e.dataset.from + ">" + e.dataset.to).sort().join(",")`);
    const focused = () => p.ev(`(() => { const e = document.activeElement; return e?.classList?.contains("dcard") ? e.dataset.alias : null; })()`);
    const wired = (from, to) => p.until(`[...document.querySelectorAll(".dedge-hit")].some((e) => e.dataset.from === "${from}" && e.dataset.to === "${to}")`);
    const unwired = (to) => p.until(`[...document.querySelectorAll(".dedge-hit")].every((e) => e.dataset.to !== "${to}")`);
    check("the job opens", await p.openJob("chain.yaml"));
    check("the cards are wired a, b, c", (await wires()) === "a>b,b>c", await wires());
    await p.click("#d-preview");
    check("Preview finishes", await p.waitStatus(/preview (done|failed)/, 30000));

    // The screens a person opens, visited once per question: the designer, each card, the zoom into a step, each tab of the drawer.
    const visit = async (look) => {
      const tabs = await p.ev(`[...document.querySelectorAll("#d-drawer .tabs button")].map((b) => b.dataset.tab)`);
      for (const card of ["a", "b", "c"]) {
        await p.pick(card);
        for (const tab of tabs) { await p.click(`#d-drawer .tabs button[data-tab="${tab}"]`); await look(); }
      }
      await p.ev(`document.querySelector("#d-inner").click()`);
      await look();
      await p.ev(`document.querySelector('.dcard[data-alias="b"] .dcard-zoom').click()`);
      await p.until(`!document.querySelector("#d-chain").hidden`);
      await p.ev(`document.querySelector("#d-chain .chain-item")?.click()`);
      await p.frame();
      await look();
      await p.ev(`document.querySelector("[data-crumb]")?.click()`);
      await p.until(`!document.querySelector("#d-inner").hidden`);
    };

    // Every control has a name.
    const unnamed = new Set();
    await visit(async () => { for (const u of await p.unnamed()) unnamed.add(u); });
    check("the page's controls all have a name", unnamed.size === 0, [...unnamed].join(" | "));

    // The text reads at 4.5:1 in each theme.
    for (const theme of ["light", "dark"]) {
      await p.theme(theme);
      const low = new Set();
      await visit(async () => { for (const line of await p.contrast()) low.add(line); });
      check(`the text reads at 4.5:1 in the ${theme} theme`, low.size === 0, [...low].join(" | "));
    }
    await p.theme("light");

    // Tab alone reaches each card.
    await p.ev(`document.activeElement?.blur()`);
    const reached = new Set();
    for (let i = 0; i < 120 && reached.size < 3; i++) {
      await p.tabKey();
      const at = await focused();
      if (at) reached.add(at);
    }
    check("Tab reaches every card", ["a", "b", "c"].every((a) => reached.has(a)), [...reached].join(","));

    // Choose c, then unwire and wire it again, with keys alone.
    await p.ev(`document.querySelector("#d-inner").click()`);
    await p.ev(`document.querySelector('.dcard[data-alias="c"]')?.focus()`);
    check("a focused card shows where the focus is", (await focused()) === "c" && await p.ev(`(() => { const s = getComputedStyle(document.activeElement); return s.outlineStyle !== "none" && parseFloat(s.outlineWidth) > 0; })()`));
    await p.enterKey();
    check("Enter chooses the card", await p.until(`document.querySelector('.dcard[data-alias="c"]')?.classList.contains("selected") && !!document.querySelector("#d-inspector [data-unwire]")`));
    await p.ev(`document.querySelector('#d-inspector [data-unwire="b"]')?.focus()`);
    await p.enterKey();
    check("a wire is undone from the inspector", await unwired("c"), await wires());
    check("the status says so", /removed/i.test(await p.status()) && /b/.test(await p.status()) && /c/.test(await p.status()), await p.status());
    await p.until(`!!document.querySelector("#i-connect-from")`);
    await p.ev(`(() => { const s = document.querySelector("#i-connect-from"); s.focus(); s.value = "in:a"; s.dispatchEvent(new Event("change", { bubbles: true })); })()`);
    await p.ev(`document.querySelector("#i-connect")?.focus()`);
    await p.enterKey();
    check("a wire is made from the inspector", await wired("a", "c"), await wires());
    check("the status says so too", /wired/i.test(await p.status()) && /a/.test(await p.status()), await p.status());
    check("the focus stays in the inspector", await p.until(`document.activeElement?.closest("#d-inspector") !== null`));

    // The pointer's drag is still there: b's output onto c's input.
    await p.ev(`document.querySelector('#d-inspector [data-unwire="a"]')?.click()`);
    check("the wire is undone", await unwired("c"), await wires());

    // A card with no input is a problem the page counts and colours: those read at 4.5:1 too.
    check("the problem is counted", await p.until(`!!document.querySelector("#d-drawer .tabs .count")`));
    for (const theme of ["light", "dark"]) {
      await p.theme(theme);
      const low = new Set();
      for (const tab of ["problems", "yaml"]) {
        await p.click(`#d-drawer .tabs button[data-tab="${tab}"]`);
        for (const line of await p.contrast()) low.add(line);
      }
      check(`a job with a problem reads at 4.5:1 in the ${theme} theme`, low.size === 0, [...low].join(" | "));
    }
    await p.theme("light");
    await p.drag('.dcard[data-alias="b"] .port.out', '.dcard[data-alias="c"] .port.in');
    check("a drag still wires two cards", await wired("b", "c"), await wires());
  },

  // A model connected from the page, with no flag: the empty panel offers it, Test lists the models, Connect opens the
  // conversation, and a studio started again reads the remembered connection back, which holds no secret; the list leaves out the
  // model in place, and a disconnected model is deleted by its ×.
  async "agent-connect"({ page: p, folder, studio }) {
    check("the empty panel offers to connect a model", await p.until(`!document.querySelector("#agent-pane").hidden && !!document.querySelector("#agent-connect") && document.querySelector("#agent-body").hidden`));
    check("the header says there is no agent", await p.ev(`document.querySelector("#agent-link").textContent.includes("no agent")`));
    await p.shot("connect-1-empty");
    await p.click("#agent-connect");
    check("the dialog opens on Ollama", await p.until(`document.querySelector("#d-agent-provider")?.value === "ollama" && document.querySelector("#d-agent-key").parentElement.hidden`));
    check("the dialog offers Ollama and a compatible server only, and the context size at its default",
      await p.ev(`[...document.querySelectorAll("#d-agent-provider option")].map((o) => o.value).join() === "ollama,compatible" && document.querySelector("#d-agent-numctx").value === "32768" && !document.querySelector("#d-agent-numctx").parentElement.hidden`));
    await p.ev(`(() => { const u = document.querySelector("#d-agent-url"); u.value = ${JSON.stringify(fakeLlm.url)}; u.dispatchEvent(new Event("input")); document.querySelector("#d-agent-numctx").value = "16384"; })()`);
    await p.click("#d-agent-test");
    check("Test lists the models of the server", await p.until(`[...document.querySelectorAll("#d-agent-model option")].map((o) => o.value).join() === "fake:1,fake:2"`));
    await p.shot("connect-2-dialog");
    await p.click("#d-agent-submit");
    check("Connect opens the conversation", await p.until(`!document.querySelector("#d-agent-dialog") && !document.querySelector("#agent-body").hidden && document.querySelector("#agent-model")?.value === "fake:1"`));
    check("the header names the model and its provider", await p.until(`/fake:1 · ollama/.test(document.querySelector("#agent-link").textContent)`), await p.ev(`document.querySelector("#agent-link").textContent`));
    await p.ev(`document.querySelector("#agent-prompt").value = "hello"`);
    await p.click("#agent-send");
    check("the agent answers", await p.until(`/ok: hello/.test(document.querySelector("#agent-log")?.textContent ?? "")`, 30000));
    const file = path.join(folder, ".smoke-state", "studio.json");
    const written = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
    check("the settings are remembered, with the context size and no key", written.includes(fakeLlm.url) && /"numCtx": 16384/.test(written) && !/"key"/i.test(written), written || "no file");

    studio.stop();
    await sleep(500);
    const again = await startStudio(folder);
    try {
      await p.send("Page.navigate", { url: again.url });
      check("a studio started without a flag reads the connection back", await p.until(`!document.querySelector("#agent-body")?.hidden && document.querySelector("#agent-model")?.value === "fake:1"`, 30000));
      check("the header says the model", await p.until(`/fake:1 · ollama/.test(document.querySelector("#agent-link").textContent)`));
      await p.click("#agent-link");
      check("the dialog reads the context size back and offers to disconnect, and no button forgets what is remembered",
        await p.until(`document.querySelector("#d-agent-numctx")?.value === "16384" && !!document.querySelector("#d-agent-disconnect") && !document.querySelector("#d-agent-forget")`));
      check("the list leaves out the model in place, says where forgetting is, and the file still holds it",
        await p.until(`document.querySelectorAll("#d-agent-recents li").length === 0 && /No other model is remembered/.test(document.querySelector("#d-agent-recents").textContent) && /× forgets one/.test(document.querySelector("#d-agent-recents").textContent)`)
        && JSON.parse(fs.readFileSync(file, "utf8")).agents?.length === 1);
      await p.click("#d-agent-disconnect");
      check("Disconnect closes the agent and keeps what is remembered",
        await p.until(`!document.querySelector("#d-agent-dialog") && document.querySelector("#agent-body").hidden && document.querySelector("#agent-link").textContent.includes("no agent")`)
        && !!JSON.parse(fs.readFileSync(file, "utf8")).agent);
      await p.click("#agent-link");
      check("the dialog lists the model once disconnected, and the file holds it with no key",
        await p.until(`document.querySelectorAll("#d-agent-recents li").length === 1 && document.querySelector("#d-agent-recents .pick").title.includes(${JSON.stringify(new URL(fakeLlm.url).host)})`)
        && JSON.parse(fs.readFileSync(file, "utf8")).agents?.length === 1 && !/"key"/i.test(fs.readFileSync(file, "utf8")));
      await p.ev(`(() => { const u = document.querySelector("#d-agent-url"); u.value = "http://elsewhere.example.com"; u.dispatchEvent(new Event("input")); document.querySelector("#d-agent-numctx").value = "8192"; })()`);
      await p.click("#d-agent-recents .pick");
      check("a click on a recent model fills the form and connects nothing",
        await p.ev(`document.querySelector("#d-agent-url").value.includes(${JSON.stringify(new URL(fakeLlm.url).host)}) && document.querySelector("#d-agent-numctx").value === "16384" && document.querySelector("#d-agent-model").value === "fake:1" && !!document.querySelector("#d-agent-dialog[open]") && document.querySelector("#agent-body").hidden && document.querySelector("#agent-link").textContent.includes("no agent")`));
      await p.click("#d-agent-recents .forget");
      check("deleting the entry of the disconnected model empties the list without closing the dialog, and the file forgets the agent and its entry",
        await p.until(`!!document.querySelector("#d-agent-dialog[open]") && document.querySelectorAll("#d-agent-recents li").length === 0 && /No other model is remembered/.test(document.querySelector("#d-agent-recents").textContent)`)
        && await p.ev(`document.activeElement?.id === "d-agent-url"`)
        && JSON.parse(fs.readFileSync(file, "utf8")).agents?.length === 0 && !JSON.parse(fs.readFileSync(file, "utf8")).agent);
    } finally {
      again.stop();
    }
  },

  // A folder opened from the page: the header names it, Test counts its jobs, unsaved changes refuse the change by name and the
  // person chooses (discard there, save here), the page reads the new folder whole, and the folders opened join the recent ones.
  async "workspace-switch"({ page: p, folder }) {
    const other = fs.mkdtempSync(path.join(os.tmpdir(), "dtpipe-smoke-other-"));
    try {
      fs.copyFileSync(path.join(here, "fixtures", "chain.yaml"), path.join(other, "other.yaml"));
      const file = path.join(folder, ".smoke-state", "studio.json");
      const header = `(document.querySelector("#folder")?.textContent ?? "")`;
      const jobs = `[...document.querySelectorAll("#jobs button.job")].map((b) => b.textContent).join()`;
      const unsavedEdit = async (job) => {
        check(`${job} opens`, await p.openJob(job));
        await p.pick("b");
        await p.clickText("#d-inspector button", "Delete step");
        check(`${job} holds an unsaved change`, await p.until(`!document.querySelector("#d-dirty").hidden`));
      };
      const viewOf = (dir) => { const f = path.join(dir, ".dtpipe", "studio", "view.json"); return fs.existsSync(f) ? fs.readFileSync(f, "utf8") : ""; };
      const refusedForChanges = () => p.until(`/not saved/.test(document.querySelector("#d-workspace-error")?.textContent ?? "") && !document.querySelector("#d-workspace-unsaved").hidden`);

      check("the header names the folder, as a button", await p.until(`${header} === ${JSON.stringify(path.basename(folder))} && document.querySelector("#folder").tagName === "BUTTON"`), await p.ev(header));
      check("the folder's full path is its tooltip", await p.ev(`document.querySelector("#folder").title === ${JSON.stringify(folder)}`), await p.ev(`document.querySelector("#folder").title`));
      const beforeUnsaved = p.seen.length;
      await unsavedEdit("chain.yaml");
      await p.click("#folder");
      check("the dialog opens on the folder in place", await p.until(`document.querySelector("#d-workspace-path")?.value === ${JSON.stringify(folder)}`));
      await p.ev(`(() => { const i = document.querySelector("#d-workspace-path"); i.value = ${JSON.stringify(other)}; i.dispatchEvent(new Event("input")); })()`);
      await p.click("#d-workspace-test");
      check("Test counts the folder's jobs", await p.until(`/holds 1 job/.test(document.querySelector("#d-workspace-note")?.textContent ?? "")`), await p.ev(`document.querySelector("#d-workspace-note")?.textContent`));
      await p.click("#d-workspace-submit");
      check("unsaved changes refuse the change by name, and the dialog offers to save or discard them", await refusedForChanges());
      await p.send("Emulation.setDeviceMetricsOverride", { width: 1280, height: 420, deviceScaleFactor: 1, mobile: false });
      await p.frame();
      const unsavedLayout = await p.ev(`(() => {
        const body = document.querySelector("#d-workspace-dialog .dialog-body");
        body.scrollTop = body.scrollHeight;
        const unsaved = document.querySelector("#d-workspace-unsaved");
        const actions = document.querySelector("#d-workspace-dialog .dialog-actions");
        const ur = unsaved.getBoundingClientRect();
        const ar = actions.getBoundingClientRect();
        return {
          hasActionsClass: unsaved.classList.contains("dialog-actions"),
          sticky: getComputedStyle(unsaved).position === "sticky",
          overlaps: ur.bottom > ar.top + 0.5,
        };
      })()`);
      check("unsaved choices do not form a second sticky bar or overlap Cancel/Open",
        !unsavedLayout.hasActionsClass && !unsavedLayout.sticky && !unsavedLayout.overlaps, JSON.stringify(unsavedLayout));
      await p.send("Emulation.clearDeviceMetricsOverride");
      await p.frame();
      check("nothing changed meanwhile", await p.ev(`${header} === ${JSON.stringify(path.basename(folder))} && ${jobs} === "chain.yaml"`));
      await p.waitSeen("/api/debug/state", beforeUnsaved);
      // The page reloads at once: a click that waits for the next frame would find the page gone.
      await p.ev(`document.querySelector("#d-workspace-discard").click()`);
      check("discarding opens the new folder, read again whole", await p.until(`${header} === ${JSON.stringify(path.basename(other))} && ${jobs} === "other.yaml" && !document.querySelector("#d-workspace-dialog")`, 30000), await p.ev(`${jobs} + " | " + (document.querySelector("#d-workspace-error")?.textContent ?? "no dialog")`));
      check("the folder opened keeps no view of the folder left", !viewOf(other).includes("chain.yaml"), viewOf(other));
      check("the job left keeps its file as it was", fs.readFileSync(path.join(folder, "chain.yaml"), "utf8") === fs.readFileSync(path.join(here, "fixtures", "chain.yaml"), "utf8"));
      check("the folder opened joins the recent ones, the start folder does not", JSON.stringify(JSON.parse(fs.readFileSync(file, "utf8")).folders) === JSON.stringify([other]), fs.readFileSync(file, "utf8"));
      await p.shot("workspace-1-switched");

      await unsavedEdit("other.yaml");
      await p.click("#folder");
      check("the folder the studio started on is offered", await p.until(`[...document.querySelectorAll("#d-workspace-recents button")].some((b) => b.title === ${JSON.stringify(folder)})`));
      await p.ev(`[...document.querySelectorAll("#d-workspace-recents button")].find((b) => b.title === ${JSON.stringify(folder)}).click()`);
      await p.click("#d-workspace-submit");
      check("unsaved changes refuse again", await refusedForChanges());
      await p.ev(`document.querySelector("#d-workspace-save").click()`);
      check("Save, then open: the start folder is open again", await p.until(`${header} === ${JSON.stringify(path.basename(folder))} && ${jobs} === "chain.yaml"`, 30000), await p.ev(header));
      check("the start folder keeps no view of the folder left", !viewOf(folder).includes("other.yaml"), viewOf(folder));
      check("the job was saved first", fs.readFileSync(path.join(other, "other.yaml"), "utf8") !== fs.readFileSync(path.join(here, "fixtures", "chain.yaml"), "utf8"));
      check("both folders are recent now, the last opened first", JSON.stringify(JSON.parse(fs.readFileSync(file, "utf8")).folders) === JSON.stringify([folder, other]), fs.readFileSync(file, "utf8"));
      await p.click("#folder");
      check("the dialog lists the other folder, with a way to delete it", await p.until(`document.querySelectorAll("#d-workspace-recents li").length === 1 && document.querySelector("#d-workspace-recents .pick").title === ${JSON.stringify(other)} && !!document.querySelector("#d-workspace-recents .forget")`));
      await p.click("#d-workspace-recents .forget");
      check("deleting it empties the list without closing the dialog, and the file keeps the other folder only",
        await p.until(`!!document.querySelector("#d-workspace-dialog[open]") && document.querySelectorAll("#d-workspace-recents li").length === 0 && /No other folder is remembered/.test(document.querySelector("#d-workspace-recents").textContent)`)
        && await p.ev(`document.activeElement?.id === "d-workspace-path"`)
        && JSON.stringify(JSON.parse(fs.readFileSync(file, "utf8")).folders) === JSON.stringify([folder]), fs.readFileSync(file, "utf8"));
      check("the remembered current folder can be removed from recents in place",
        await p.until(`!document.querySelector("#d-workspace-current-recent")?.hidden && !!document.querySelector("#d-workspace-forget-current")`));
      await p.click("#d-workspace-forget-current");
      check("forgetting the current folder clears it from studio.json without leaving or reloading",
        await p.until(`!!document.querySelector("#d-workspace-dialog[open]") && document.querySelector("#d-workspace-current-recent").hidden`)
        && await p.ev(`${header} === ${JSON.stringify(path.basename(folder))}`)
        && JSON.parse(fs.readFileSync(file, "utf8")).folders?.length === 0, fs.readFileSync(file, "utf8"));
    } finally {
      fs.rmSync(other, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
    }
  },

  // A coordinator connected from the page, with no flag: the pill offers it, a key signs in for the session, another connection
  // is remembered with no key, a studio started again reads it back, the list leaves out the one in place, and a disconnected
  // coordinator is deleted by its ×. Nothing here writes the keyring: a key is typed without *Remember*, and deleting only asks it to delete.
  async "coordinator-connect"({ page: p, folder, studio }) {
    const file = path.join(folder, ".smoke-state", "studio.json");
    const pill = `document.querySelector("#coordinator")?.textContent ?? ""`;
    check("the zone says no coordinator is connected and is the button that connects one", await p.until(`/no coordinator/.test(${pill}) && !!document.querySelector("#coordinator-link")`), await p.ev(pill));
    check("the library and the publication are not offered", await p.ev(`document.querySelector("#side-library").hidden`));
    await p.click("#coordinator-link");
    check("the dialog opens", await p.until(`!!document.querySelector("#d-coordinator-origin") && document.querySelector("#d-coordinator-key").parentElement.hidden`));
    await p.ev(`(() => {
      const set = (id, value) => { const n = document.querySelector(id); n.value = value; n.dispatchEvent(new Event("input")); n.dispatchEvent(new Event("change")); };
      set("#d-coordinator-origin", ${JSON.stringify(fakeCoordinators.get(folder).url)});
      set("#d-coordinator-auth", "key");
      set("#d-coordinator-key", "dtp_alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEFG");
      document.querySelector("#d-coordinator-remember").checked = false;
    })()`);
    await p.click("#d-coordinator-test");
    check("Test says the key signs in", await p.until(`/signs in as alice@test.local/.test(document.querySelector("#d-coordinator-note")?.textContent ?? "")`), await p.ev(`document.querySelector("#d-coordinator-note")?.textContent ?? ""`));
    await p.click("#d-coordinator-submit");
    check("Connect signs the person in with the key", await p.until(`!document.querySelector("#d-coordinator-dialog") && /alice@test.local/.test(${pill})`, 20000), await p.ev(pill));
    check("the library is offered once a coordinator is connected", await p.until(`!document.querySelector("#side-library").hidden`));
    check("nothing is remembered when the box is not ticked", !fs.existsSync(file));
    await p.shot("coordinator-1-connected");

    await p.click("#coordinator-link");
    check("the dialog reads the connection back", await p.until(`document.querySelector("#d-coordinator-auth")?.value === "key" && !document.querySelector("#d-coordinator-forget")`));
    await p.ev(`(() => { const a = document.querySelector("#d-coordinator-auth"); a.value = "browser"; a.dispatchEvent(new Event("change")); })()`);
    await p.click("#d-coordinator-submit");
    check("Connect replaces the link: signed out, to sign in through the browser", await p.until(`!document.querySelector("#d-coordinator-dialog") && /Sign in/.test(${pill}) && !/alice@test.local/.test(${pill})`), await p.ev(pill));
    const written = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
    check("the coordinator is remembered, with no key", written.includes(fakeCoordinators.get(folder).url) && !/dtp_/.test(written), written || "no file");

    await p.click("#coordinator-link");
    check("the dialog offers to disconnect", await p.until(`!!document.querySelector("#d-coordinator-disconnect")`));
    await p.click("#d-coordinator-disconnect");
    check("Disconnect closes the link and keeps what is remembered",
      await p.until(`!document.querySelector("#d-coordinator-dialog") && /no coordinator/.test(${pill})`) && fs.readFileSync(file, "utf8").includes(fakeCoordinators.get(folder).url));

    studio.stop();
    await sleep(500);
    const again = await startStudio(folder);
    try {
      await p.send("Page.navigate", { url: again.url });
      check("a studio started without a flag connects the remembered coordinator", await p.until(`/127.0.0.1/.test(${pill}) && !!document.querySelector("#coordinator-link")`, 30000), await p.ev(pill));
      await p.click("#coordinator-link");
      check("the list leaves out the coordinator in place, says where forgetting is, and the file still holds it",
        await p.until(`document.querySelectorAll("#d-coordinator-recents li").length === 0 && /No other coordinator is remembered/.test(document.querySelector("#d-coordinator-recents").textContent) && /× forgets one/.test(document.querySelector("#d-coordinator-recents").textContent)`)
        && JSON.parse(fs.readFileSync(file, "utf8")).coordinators?.length === 1);
      await p.click("#d-coordinator-disconnect");
      check("Disconnect closes the link", await p.until(`!document.querySelector("#d-coordinator-dialog") && /no coordinator/.test(${pill})`));
      await p.click("#coordinator-link");
      check("the dialog lists the coordinator once disconnected, with how the person signs in",
        await p.until(`document.querySelectorAll("#d-coordinator-recents li").length === 1 && /through the browser/.test(document.querySelector("#d-coordinator-recents li").textContent)`)
        && JSON.parse(fs.readFileSync(file, "utf8")).coordinators?.length === 1);
      await p.ev(`(() => { const o = document.querySelector("#d-coordinator-origin"); o.value = "http://elsewhere.example.com"; o.dispatchEvent(new Event("input")); const a = document.querySelector("#d-coordinator-auth"); a.value = "key"; a.dispatchEvent(new Event("change")); })()`);
      await p.click("#d-coordinator-recents .pick");
      check("a click on a recent coordinator fills the address and the sign-in and changes nothing",
        await p.ev(`document.querySelector("#d-coordinator-origin").value.includes("127.0.0.1") && document.querySelector("#d-coordinator-auth").value === "browser" && !!document.querySelector("#d-coordinator-dialog[open]") && /no coordinator/.test(${pill})`));
      await p.click("#d-coordinator-recents .forget");
      check("deleting the entry of the disconnected coordinator empties the list without closing the dialog and removes it from the file",
        await p.until(`!!document.querySelector("#d-coordinator-dialog[open]") && document.querySelectorAll("#d-coordinator-recents li").length === 0 && /No other coordinator is remembered/.test(document.querySelector("#d-coordinator-recents").textContent)`)
        && await p.ev(`document.activeElement?.id === "d-coordinator-origin"`)
        && /no coordinator/.test(await p.ev(pill)) && JSON.parse(fs.readFileSync(file, "utf8")).coordinators?.length === 0 && !JSON.parse(fs.readFileSync(file, "utf8")).coordinator);
    } finally {
      again.stop();
    }
  },

  // The header says each link and why: a studio that stops is never a problem of the cards, and a save is not offered anyway.
  async "link-studio"({ page: p, studio }) {
    check("the job opens", await p.openJob("chain.yaml"));
    check("the header says there is no agent and the studio answers", await p.ev(`document.querySelector("#agent-link")?.textContent.includes("no agent") && document.querySelector("#studio-link").hidden`));
    await p.ev(`(() => { window.__asked = []; window.confirm = (m) => { window.__asked.push(m); return true; }; })()`);
    studio.stop();
    await sleep(500);
    await p.click("#d-save");
    check("Save says the studio does not answer", await p.waitStatus(/studio does not answer/, 15000), await p.status());
    check("the header keeps saying it", await p.ev(`!document.querySelector("#studio-link").hidden && /not answering/.test(document.querySelector("#studio-link").textContent)`));
    check("no question of saving anyway is asked", (await p.ev(`window.__asked.length`)) === 0, await p.ev(`JSON.stringify(window.__asked)`));
    check("no problem is laid on the cards", (await p.ev(`document.querySelector("#d-drawer")?.textContent.includes("Failed to fetch") ?? false`)) === false);
  },

  // A coordinator the command line names that does not answer: the header says so from the opening, not "not signed in".
  async "link-coordinator"({ page: p }) {
    check("the header names the coordinator and that it does not answer", await p.until(`/unreachable: .*does not answer/.test(document.querySelector("#coordinator")?.textContent ?? "")`, 20000), await p.ev(`document.querySelector("#coordinator")?.textContent ?? "none"`));
    check("it no longer says the person is not signed in", !/not signed in/.test(await p.ev(`document.querySelector("#coordinator").textContent`)));
  },

  // Workspace file lifecycle: + New menu (blank, multi-line CLI with inline 422, YAML paste), Save as…, Rename…, Filter, Delete…, and a11y/contrast.
  async "workspace-files"({ page: p, folder }) {
    await p.until(`document.querySelectorAll("#jobs button.job").length >= 1`);
    // 1. Blank job with collision check & auto-.yaml
    await p.click("#new-job-trigger");
    await p.click("#new-blank");
    check("New blank job dialog opens", await p.until(`!!document.querySelector("#d-new-dialog[open]")`));
    await p.ev(`(() => { const e = document.querySelector("#d-new-name"); e.value = "chain"; e.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    check("Collision disables Create and explains why", await p.until(`document.querySelector("#d-new-submit").disabled && /already exists/.test(document.querySelector("#d-new-dialog").innerText)`));
    await p.ev(`(() => { const e = document.querySelector("#d-new-name"); e.value = "fresh"; e.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    check("Auto-adds .yaml extension and enables Create", await p.until(`!document.querySelector("#d-new-submit").disabled && /Path: fresh\\.yaml/.test(document.querySelector("#d-new-dialog").innerText)`));
    await p.click("#d-new-submit");
    check("Blank job opens as unsaved draft in Workspace", await p.until(`document.querySelector("#job-name")?.textContent === "fresh.yaml (new)"`));
    await p.click("#d-save");
    check("Saving writes fresh.yaml", await p.waitStatus(/^saved$/, 15000) && fs.existsSync(path.join(folder, "fresh.yaml")));

    // 2. From CLI command: inline 422 error keeps typed command, then multi-line command succeeds
    if (await p.ev(`document.querySelector("#side-jobs-view").hidden`)) await p.click("#side-jobs");
    await p.click("#new-job-trigger");
    await p.click("#new-from-cli");
    check("From CLI dialog opens", await p.until(`!!document.querySelector("#d-cli-dialog[open]")`));
    const badCli = "dtpipe --input generate:5 --output csv:cli.csv --bind-input main=/tmp/x";
    await p.ev(`(() => { const t = document.querySelector("#d-cli-command"); t.value = ${JSON.stringify(badCli)}; t.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await p.click("#d-cli-submit");
    check("Invalid CLI keeps dialog open and preserves command", await p.until(`/--bind-input|does not make a job/.test(document.querySelector("#d-cli-error")?.textContent ?? "")`)
      && await p.ev(`!!document.querySelector("#d-cli-dialog[open]") && document.querySelector("#d-cli-command").value === ${JSON.stringify(badCli)}`));
    const cliCmd = "dtpipe --input generate:5 \\\n  --output csv:cli.csv";
    await p.ev(`(() => {
      const t = document.querySelector("#d-cli-command"); t.value = ${JSON.stringify(cliCmd)}; t.dispatchEvent(new Event("input", { bubbles: true }));
      const n = document.querySelector("#d-cli-name"); n.value = "from-cli"; n.dispatchEvent(new Event("input", { bubbles: true }));
    })()`);
    await p.click("#d-cli-submit");
    check("Multi-line CLI imports steps as draft", await p.until(`document.querySelector("#job-name")?.textContent === "from-cli.yaml (new)" && document.querySelectorAll(".dcard").length >= 1 && /generate:5/.test(document.querySelector("#d-edit")?.value ?? "") && /csv:cli\\.csv/.test(document.querySelector("#d-edit")?.value ?? "")`));

    // 3. Save as…
    await p.click("#d-save-as");
    check("Save as dialog opens", await p.until(`!!document.querySelector("#d-save-as-dialog[open]")`));
    await p.ev(`(() => { const n = document.querySelector("#d-save-as-name"); n.value = "fresh"; n.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    check("Save as refuses existing target", await p.until(`document.querySelector("#d-save-as-submit").disabled && /already exists/.test(document.querySelector("#d-save-as-dialog").innerText)`));
    await p.ev(`(() => { const n = document.querySelector("#d-save-as-name"); n.value = "cli-saved"; n.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await p.click("#d-save-as-submit");
    check("Save as creates cli-saved.yaml", await p.until(`document.querySelector("#job-name")?.textContent === "cli-saved.yaml"`) && fs.existsSync(path.join(folder, "cli-saved.yaml")));

    // 4. Import YAML file into subfolder
    await p.click("#new-job-trigger");
    await p.click("#new-from-yaml");
    check("Import YAML dialog opens", await p.until(`!!document.querySelector("#d-yaml-import-dialog[open]")`));
    await p.ev(`(() => {
      const t = document.querySelector("#d-yaml-import-text"); t.value = "main:\\n  input: generate:3\\n  output: csv:yml.csv\\n"; t.dispatchEvent(new Event("input", { bubbles: true }));
      const f = document.querySelector("#d-yaml-import-folder"); f.value = "sub"; f.dispatchEvent(new Event("change", { bubbles: true }));
      const n = document.querySelector("#d-yaml-import-name"); n.value = "imported-yml"; n.dispatchEvent(new Event("input", { bubbles: true }));
    })()`);
    await p.click("#d-yaml-import-submit");
    check("Imported YAML opens under sub/", await p.until(`document.querySelector("#job-name")?.textContent === "sub/imported-yml.yaml (new)" && document.querySelectorAll(".dcard").length === 2`));
    await p.click("#d-save");
    check("Subfolder file saves and Workspace groups under sub/", await p.waitStatus(/^saved$/, 15000)
      && fs.existsSync(path.join(folder, "sub/imported-yml.yaml"))
      && await p.until(`[...document.querySelectorAll(".folder-group summary")].some((s) => s.textContent.includes("sub/"))`));

    // 5. Rename cli-saved.yaml -> cli-renamed.yaml via context menu
    await p.openJob("cli-saved.yaml");
    if (await p.ev(`document.querySelector("#side-jobs-view").hidden`)) await p.click("#side-jobs");
    await p.click(`summary[aria-label="Actions for cli-saved.yaml"]`);
    await p.clickText(`.job-row details.menu[open] .menu-pop button`, "Rename…");
    check("Rename dialog opens", await p.until(`!!document.querySelector("#d-rename-dialog[open]")`));
    await p.ev(`(() => { const n = document.querySelector("#d-rename-name"); n.value = "cli-renamed"; n.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await p.click("#d-rename-submit");
    check("Rename moves file on disk and updates header", await p.until(`document.querySelector("#job-name")?.textContent === "cli-renamed.yaml"`)
      && !fs.existsSync(path.join(folder, "cli-saved.yaml")) && fs.existsSync(path.join(folder, "cli-renamed.yaml")));

    // 6. Filter workspace files preserves input focus and narrows list
    await p.type("#jobs-filter", "renamed", 20);
    check("Filter narrows list while keeping input focus", await p.until(`document.querySelectorAll("#jobs button.job").length === 1 && document.querySelector("#jobs button.job").textContent === "cli-renamed.yaml"`)
      && await p.ev(`document.activeElement?.id === "jobs-filter"`));
    await p.ev(`(() => { const f = document.querySelector("#jobs-filter"); f.value = ""; f.dispatchEvent(new Event("input", { bubbles: true })); })()`);
    await p.until(`document.querySelectorAll("#jobs button.job").length >= 3`);

    // Check accessible names and WCAG contrast on Workspace panel
    check("Workspace controls all have accessible names", (await p.unnamed()).length === 0, (await p.unnamed()).join(" | "));
    for (const theme of ["light", "dark"]) {
      await p.theme(theme);
      const low = await p.contrast();
      check(`Workspace reads at 4.5:1 in ${theme} theme`, low.length === 0, low.join(" | "));
    }
    await p.theme("light");

    // 7. Delete cli-renamed.yaml
    await p.click(`summary[aria-label="Actions for cli-renamed.yaml"]`);
    await p.clickText(`.job-row details.menu[open] .menu-pop button`, "Delete…");
    check("Delete dialog opens", await p.until(`!!document.querySelector("#d-delete-dialog[open]")`));
    await p.click("#d-delete-submit");
    check("Delete removes file and closes open designer", await p.until(`document.querySelector("#job-name")?.textContent === ""`)
      && !fs.existsSync(path.join(folder, "cli-renamed.yaml")));
  },

  // Library panel & coordinator sync: signed-out gate, read-only Preview, Pull…, sync states, Publish modal + 412 conflict resolution.
  async "library-sync"({ page: p, folder }) {
    const coord = fakeCoordinators.get(folder);
    check("Library icon is visible in the activity bar", await p.until(`!document.querySelector("#side-library").hidden`));
    await p.click("#side-library");
    check("Library lists coordinator pipelines after startup key sign-in", await p.until(`document.querySelectorAll("#library .lib-entry").length === 2`, 20000));

    // Sign out -> signed-out gate -> sign back in via gate button
    await p.clickText("#coordinator button", "Sign out");
    check("Signed-out Library shows Sign in gate", await p.until(`!document.querySelector("#library-gate").hidden && /Sign in with the key/.test(document.querySelector("#library-gate").innerText)`));
    await p.click("#library-gate button");
    check("Signing in from gate restores Library pipelines", await p.until(`document.querySelectorAll("#library .lib-entry").length === 2`, 20000));

    // Read-only Preview writes nothing to disk
    await p.clickText("#library .lib-entry button", "Preview");
    check("Preview dialog displays remote YAML without writing file", await p.until(`!!document.querySelector("#d-library-inspect-dialog[open]") && /brick:n1\\/orders/.test(document.querySelector("#d-library-inspect-dialog").innerText)`)
      && !fs.existsSync(path.join(folder, "orders-pipeline.yaml")));
    await p.clickText("#d-library-inspect-dialog button", "Close");

    // Pull pipeline to workspace
    await p.clickText("#library .lib-entry button", "Pull…");
    check("Pull dialog opens with default path", await p.until(`!!document.querySelector("#d-pull-dialog[open]") && document.querySelector("#d-pull-name").value === "orders-pipeline.yaml"`));
    await p.click("#d-pull-submit");
    check("Pull writes orders-pipeline.yaml, opens it, and shows in sync", await p.until(`document.querySelector("#job-name")?.textContent === "orders-pipeline.yaml" && /in sync/.test(document.querySelector("#job-sync")?.innerText ?? "")`)
      && fs.existsSync(path.join(folder, "orders-pipeline.yaml")));

    // Local edit -> modified (including header and step comments)
    await p.type("#i-header", " edited", 15);
    await p.click('.dcard[data-alias="orders"]');
    await p.until(`!!document.querySelector("#i-comment")`);
    await p.type("#i-comment", "branch note", 15);
    await p.click("#d-save");
    check("Local save marks job as modified and writes comments", await p.until(`/modified/.test(document.querySelector("#job-sync")?.innerText ?? "")`, 15000)
      && /edited/.test(fs.readFileSync(path.join(folder, "orders-pipeline.yaml"), "utf8"))
      && /# branch note/.test(fs.readFileSync(path.join(folder, "orders-pipeline.yaml"), "utf8")));

    // Remote advances -> diverged + update badge on Library icon
    coord.library.set("orders-pipeline", {
      id: "orders-pipeline",
      header: "Orders export\nMoves orders from shop to archive",
      yaml: "# Orders export v2\norders:\n  input: brick:n1/orders\narchive:\n  from: orders\n  output: brick:n1/archive\n",
      commit: "bbbb2222bbbb2222",
    });
    await p.click("#library-refresh");
    check("Remote update marks diverged and flags Library icon", await p.until(`/diverged/.test(document.querySelector("#job-sync")?.innerText ?? "") && document.querySelector("#side-library").classList.contains("has-updates")`));

    // Publish -> 412 conflict dialog -> diff + Pull remote first
    await p.click("#d-publish");
    check("Publish dialog opens and passes dry-run check", await p.until(`!!document.querySelector("#d-publish-dialog[open]") && !document.querySelector("#d-publish-submit")?.disabled`, 30000));
    await p.click("#d-publish-submit");
    check("412 conflict renders diff and Pull remote first", await p.until(`!!document.querySelector(".dialog-conflict .diff-box") && !document.querySelector("#d-publish-overwrite").disabled`, 15000));

    // Check accessible names and contrast on conflict diff dialog in both themes
    check("Publish conflict dialog controls have names", (await p.unnamed()).length === 0, (await p.unnamed()).join(" | "));
    for (const theme of ["light", "dark"]) {
      await p.theme(theme);
      const low = await p.contrast();
      check(`Publish conflict dialog reads at 4.5:1 in ${theme} theme`, low.length === 0, low.join(" | "));
    }
    await p.theme("light");

    await p.clickText("#d-publish-dialog button", "Pull remote first");
    check("Pull update dialog opens with diff", await p.until(`!!document.querySelector("#d-pull-dialog[open]") && !!document.querySelector("#d-pull-dialog .diff-box")`, 15000));
    await p.click("#d-pull-submit");
    check("Pulling remote resolves divergence back to in sync", await p.until(`/in sync/.test(document.querySelector("#job-sync")?.innerText ?? "") && !document.querySelector("#side-library").classList.contains("has-updates")`, 15000));
    check("Workspace contains remote v2 content", fs.readFileSync(path.join(folder, "orders-pipeline.yaml"), "utf8").includes("Orders export v2"));
  },

  // The agent's provider does not answer, or lacks the configured model: said at the opening, in the header and the panel's warning.
  async "link-agent-down"({ page: p }) {
    check("the header says the model's server does not answer", await p.until(`/model's server not answering/.test(document.querySelector("#agent-link")?.textContent ?? "")`, 20000), await p.ev(`document.querySelector("#agent-link")?.textContent ?? "none"`));
    check("the panel's warning says why", await p.ev(`!document.querySelector("#agent-warning").hidden && /did not list its models/.test(document.querySelector("#agent-warning").textContent)`));
  },
  async "link-agent-model"({ page: p }) {
    check("the header says the model is not listed", await p.until(`/model not listed/.test(document.querySelector("#agent-link")?.textContent ?? "")`, 20000), await p.ev(`document.querySelector("#agent-link")?.textContent ?? "none"`));
    check("the panel's warning names the model", await p.ev(`/absent:9/.test(document.querySelector("#agent-warning").textContent)`));
  },

  // P1b UX & accessibility: CLI flag Remember default, settingsWarning + server warning visibility, and WCAG 1.4.13 tooltips.
  async "p1b-ux"({ page: p, folder }) {
    await p.until(`!document.querySelector("#agent-body")?.hidden && !!document.querySelector("#coordinator-link")`, 20000);

    // 1. source === "flag": Remember is unchecked by default in Agent & Coordinator dialogs
    await p.click("#agent-link");
    check("Agent dialog unchecks Remember when source is flag and shows CLI note",
      await p.until(`!!document.querySelector("#d-agent-dialog[open]")`)
      && await p.ev(`!document.querySelector("#d-agent-remember").checked && /Set by the command line/.test(document.querySelector("#d-agent-note").textContent)`));
    await p.clickText("#d-agent-dialog button", "Cancel");
    await p.until(`!document.querySelector("#d-agent-dialog")`);

    await p.click("#coordinator-link");
    check("Coordinator dialog unchecks Remember when source is flag and shows CLI note",
      await p.until(`!!document.querySelector("#d-coordinator-dialog[open]")`)
      && await p.ev(`!document.querySelector("#d-coordinator-remember").checked && /Set by the command line/.test(document.querySelector("#d-coordinator-note").textContent)`));
    await p.clickText("#d-coordinator-dialog button", "Cancel");
    await p.until(`!document.querySelector("#d-coordinator-dialog")`);

    // 2. settingsWarning shown alongside CLI flag note and preserved across Test
    const stateDir = path.join(folder, ".smoke-state");
    const stateFile = path.join(stateDir, "studio.json");
    fs.mkdirSync(stateDir, { recursive: true });
    fs.writeFileSync(stateFile, "{corrupt");
    await p.click("#agent-link");
    check("Agent dialog shows settingsWarning together with CLI flag note",
      await p.until(`!!document.querySelector("#d-agent-dialog[open]")`)
      && await p.ev(`/Set by the command line/.test(document.querySelector("#d-agent-note").textContent) && /ignored/.test(document.querySelector("#d-agent-note").textContent)`),
      await p.ev(`document.querySelector("#d-agent-note")?.textContent`));
    await p.click("#d-agent-test");
    check("Test updates model count without overwriting connectionNote",
      await p.until(`/models listed/.test(document.querySelector("#d-agent-note")?.textContent ?? "")`)
      && await p.ev(`/Set by the command line/.test(document.querySelector("#d-agent-note").textContent) && /ignored/.test(document.querySelector("#d-agent-note").textContent)`),
      await p.ev(`document.querySelector("#d-agent-note")?.textContent`));
    await p.clickText("#d-agent-dialog button", "Cancel");
    await p.until(`!document.querySelector("#d-agent-dialog")`);

    // 3. Server warning from PUT /api/agent/connection is surfaced in #status as warn
    fs.rmSync(stateFile, { force: true });
    fs.mkdirSync(stateFile, { recursive: true });
    await p.click("#agent-link");
    await p.until(`!!document.querySelector("#d-agent-dialog[open]")`);
    await p.ev(`(() => { const r = document.querySelector("#d-agent-remember"); r.checked = true; })()`);
    await p.click("#d-agent-submit");
    check("Server warning appears in #status with warn class",
      await p.waitStatus(/cannot be written/, 15000)
      && await p.ev(`document.querySelector("#status").classList.contains("warn")`),
      `${await p.status()} | ${await p.ev(`document.querySelector("#status").className`)}`);

    // 4. Keyboard navigation & WCAG 1.4.13 on .info / Escape / scroll
    check("chain.yaml opens", await p.openJob("chain.yaml"));
    if (await p.ev(`document.querySelector("#side-steps-view").hidden`)) await p.click("#side-steps");
    const infoCheck = await p.ev(`(() => {
      const btn = document.querySelector("#side-steps-view .info");
      if (!btn) return null;
      const tipId = btn.getAttribute("aria-describedby");
      const tip = tipId ? document.getElementById(tipId) : null;
      const r = btn.getBoundingClientRect();
      return {
        labelLen: (btn.getAttribute("aria-label") || "").length,
        expanded: btn.getAttribute("aria-expanded"),
        role: tip?.getAttribute("role"),
        width: r.width,
        height: r.height,
      };
    })()`);
    check(".info has short aria-label, aria-describedby -> role=tooltip, and >= 24x24 target",
      !!infoCheck && infoCheck.labelLen > 0 && infoCheck.labelLen < 40 && infoCheck.expanded === "false"
      && infoCheck.role === "tooltip" && infoCheck.width >= 24 && infoCheck.height >= 24,
      JSON.stringify(infoCheck));

    await p.ev(`document.querySelector("#side-steps-view .info").focus()`);
    await p.frame();
    check("Focusing .info opens its tooltip",
      await p.ev(`(() => {
        const btn = document.querySelector("#side-steps-view .info");
        const tip = document.getElementById(btn.getAttribute("aria-describedby"));
        return btn.getAttribute("aria-expanded") === "true" && getComputedStyle(tip).visibility === "visible";
      })()`));

    await p.escapeKey();
    check("Escape dismisses tooltip while keeping focus on .info",
      await p.ev(`(() => {
        const btn = document.querySelector("#side-steps-view .info");
        const tip = document.getElementById(btn.getAttribute("aria-describedby"));
        return btn.getAttribute("aria-expanded") === "false" && getComputedStyle(tip).visibility === "hidden" && document.activeElement === btn;
      })()`));

    await p.enterKey();
    check("Enter toggles tooltip open",
      await p.ev(`document.querySelector("#side-steps-view .info").getAttribute("aria-expanded") === "true"`));
    await p.enterKey();
    check("Enter again toggles tooltip closed",
      await p.ev(`document.querySelector("#side-steps-view .info").getAttribute("aria-expanded") === "false"`));

    await p.enterKey();
    await p.ev(`document.querySelector("#side-steps-view").dispatchEvent(new Event("scroll"))`);
    await p.frame();
    check("Scroll closes open tooltip",
      await p.ev(`document.querySelector("#side-steps-view .info").getAttribute("aria-expanded") === "false"`));

    check("Controls have accessible names", (await p.unnamed()).length === 0, (await p.unnamed()).join(" | "));
    for (const theme of ["light", "dark"]) {
      await p.theme(theme);
      const low = await p.contrast();
      check(`Reads at 4.5:1 in ${theme} theme`, low.length === 0, low.join(" | "));
    }
    await p.theme("light");
  },
};

// ---------------------------------------------------------------- the runner

const fakeCoordinators = new Map();

function startFakeCoordinator(sampleArrow) {
  let seq = 2;
  const library = new Map([
    ["orders-pipeline", {
      id: "orders-pipeline",
      header: "Orders export\nMoves orders from shop to archive",
      yaml: "# Orders export\norders:\n  input: brick:n1/orders\narchive:\n  from: orders\n  output: brick:n1/archive\n",
      commit: "aaaa1111aaaa1111",
    }],
    ["unlinked-pipeline", {
      id: "unlinked-pipeline",
      header: "Unlinked report\nAnother pipeline in the library",
      yaml: "# Unlinked\norders:\n  input: brick:n1/orders\narchive:\n  from: orders\n  output: brick:n1/archive\n",
      commit: "cccc3333cccc3333",
    }],
  ]);
  const server = http.createServer((req, res) => {
    const host = req.headers.host;
    const baseUrl = `http://${host}`;
    const urlPath = req.url.split("?")[0];
    let body = "";
    req.on("data", (d) => { body += d; });
    req.on("end", () => {
      const json = (code, data) => { res.writeHead(code, { "Content-Type": "application/json" }); res.end(JSON.stringify(data)); };
      if (urlPath === "/.well-known/oauth-protected-resource") {
        json(200, { resource: baseUrl, authorization_servers: [baseUrl], bearer_methods_supported: ["header"], dtpipe_contract: 13, dtpipe_studio_client_id: "studio", dtpipe_auth: ["idp", "key"] });
      } else if (urlPath === "/.well-known/openid-configuration") {
        json(200, { issuer: baseUrl, authorization_endpoint: `${baseUrl}/authorize`, token_endpoint: `${baseUrl}/connect/token` });
      } else if (urlPath === "/connect/token") {
        json(200, { access_token: "fake-smoke-token", expires_in: 600, token_type: "Bearer" });
      } else if (urlPath === "/api/me") {
        json(200, { name: "alice", email: "alice@test.local", roles: ["designer", "reader"] });
      } else if (urlPath === "/api/catalog") {
        json(200, {
          nodes: [{ name: "n1", online: true, role: "data", dtpipeVersion: "1.0.0" }],
          bricks: [
            { key: "n1/orders", node: "n1", id: "orders", kind: "source", title: "Orders", description: "", version: "aaaaaaaaaaaa", online: true },
            { key: "n1/archive", node: "n1", id: "archive", kind: "sink", title: "Archive", description: "", version: "bbbbbbbbbbbb", online: true },
          ],
        });
      } else if (urlPath === "/api/bricks/recognize") {
        json(200, { branches: { orders: { match: "n1/orders" }, archive: { match: "n1/archive" } } });
      } else if (urlPath === "/api/edges/protections") {
        json(200, { deployable: true, refusal: null, edgeProtections: [] });
      } else if (urlPath === "/api/bricks/n1/orders/sample") {
        res.writeHead(200, { "Content-Type": "application/vnd.apache.arrow.stream" });
        res.end(sampleArrow);
      } else if (urlPath === "/api/library") {
        json(200, [...library.values()].map((p) => ({ id: p.id, header: p.header, commit: p.commit })));
      } else if (urlPath.startsWith("/api/library/")) {
        const id = decodeURIComponent(urlPath.slice("/api/library/".length));
        if (req.method === "GET") {
          const item = library.get(id);
          if (!item) json(404, { error: "Not found" });
          else json(200, { id: item.id, yaml: item.yaml, commit: item.commit });
        } else if (req.method === "PUT") {
          const existing = library.get(id);
          const ifNone = req.headers["if-none-match"] === "*";
          const ifMatch = (req.headers["if-match"] || "").replace(/^"|"$/g, "");
          if ((ifNone && existing) || (ifMatch && (!existing || existing.commit !== ifMatch))) {
            json(412, { error: `The library holds ${id} at ${existing?.commit?.slice(0, 8) || "nothing"}.`, commit: existing?.commit ?? null });
            return;
          }
          const save = JSON.parse(body);
          const commit = `commit-${++seq}`.padEnd(16, "0");
          library.set(id, { id, header: null, yaml: save.yaml, commit });
          json(200, { id, commit, deployed: false });
        } else json(405, { error: "Method not allowed" });
      } else {
        json(404, { error: "Not found" });
      }
    });
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve({ library, url: `http://127.0.0.1:${server.address().port}`, stop: () => server.close() })));
}

async function seed(name, folder) {
  if (name === "workspace-files") {
    fs.mkdirSync(path.join(folder, "sub"), { recursive: true });
  }
  if (name === "p1b-ux") {
    fakeCoordinators.set(folder, await startFakeCoordinator(Buffer.alloc(0)));
  }
  if (name === "library-sync" || name === "coordinator-connect") {
    const keyPath = path.join(folder, "studio.key");
    fs.writeFileSync(keyPath, "dtp_alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEFG\n");
    const arrowPath = path.join(folder, "sample.arrows");
    const [cmd, args] = BIN ? [BIN, ["-i", "generate:1", "-o", `arrow:${arrowPath}`]] : ["dotnet", [DLL, "-i", "generate:1", "-o", `arrow:${arrowPath}`]];
    const res = spawnSync(cmd, args, { cwd: folder });
    if (res.status !== 0) throw new Error(`Failed to generate arrow sample: ${res.stderr}`);
    const arrowBytes = fs.readFileSync(arrowPath);
    fs.unlinkSync(arrowPath);
    fs.unlinkSync(path.join(folder, "chain.yaml"));
    fakeCoordinators.set(folder, await startFakeCoordinator(arrowBytes));
  }
  if (name === "cancel-preview") {
    const { DatabaseSync } = await import("node:sqlite");
    const db = new DatabaseSync(path.join(folder, "slow.db"));
    db.exec("create table t(a integer)");
    db.close();
  }
  if (name === "real-state") {
    fs.mkdirSync(path.join(folder, ".dtpipe/studio"), { recursive: true });
    fs.writeFileSync(stateFile(folder, "chain.yaml"), JSON.stringify({
      session: "studio-debug", real: true, watch: [{ branch: "b", at: "end", card: "b" }], levels: [{ branch: "b", level: 2, digest: "x", key: "deadbeefdeadbeef" }],
    }));
  }
}

const closedUrl = async () => `http://127.0.0.1:${await freePort()}`;
const argsOf = {
  "link-coordinator": async () => ["--coordinator", await closedUrl()],
  "library-sync": (folder) => ["--coordinator", fakeCoordinators.get(folder).url, "--key", `@${path.join(folder, "studio.key")}`],
  "link-agent-down": async () => ["--llm-provider", "ollama", "--llm-url", await closedUrl()],
  "link-agent-model": () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url, "--llm-model", "absent:9"],
  agent: () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  "agent-reset": () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  "agent-edit": () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  undo: () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  keyboard: () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  "dialog-actions": () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  "agent-actions": () => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url],
  "p1b-ux": (folder) => ["--llm-provider", "ollama", "--llm-url", fakeLlm.url, "--coordinator", fakeCoordinators.get(folder).url],
};

const fixturesOf = {
  undo: ["chain.yaml", "whole.yaml"],
  "whole-branch": ["whole.yaml"], "scale-and-columns": ["sql.yaml"], "edit-during-run": ["slow.yaml"], "open-race": ["chain.yaml", "whole.yaml"],
  "cancel-preview": ["cancel.yaml"],
  "write-plain": ["review.yaml"], "write-choose": ["review.yaml"], "review-write": ["review.yaml"], "review-abandon": ["review.yaml"], "review-reload": ["review.yaml"],
};

const wanted = process.argv.slice(2);
const names = wanted.length ? wanted : Object.keys(scenarios);
const unknown = names.filter((n) => !scenarios[n]);
if (unknown.length) { console.error(`unknown scenario: ${unknown.join(", ")} (known: ${Object.keys(scenarios).join(", ")})`); process.exit(2); }
if (!BIN && !fs.existsSync(DLL)) { console.error(`no built dtpipe at ${DLL}: build it, or set DTPIPE_SMOKE_DLL`); process.exit(2); }

const chrome = await startChrome();
const page = session(chrome.ws);
await page.send("Runtime.enable");
await page.send("Page.enable");
await page.send("Network.enable");

for (const name of names) {
  console.log(`\n== ${name}`);
  const folder = fs.mkdtempSync(path.join(os.tmpdir(), "dtpipe-smoke-"));
  for (const file of fixturesOf[name] || ["chain.yaml"]) fs.copyFileSync(path.join(here, "fixtures", file), path.join(folder, file));
  let studio = null;
  const logsBefore = page.logs.length;
  try {
    await seed(name, folder);
    studio = await startStudio(folder, (await argsOf[name]?.(folder)) ?? []);
    await page.send("Page.navigate", { url: studio.url });
    await scenarios[name]({ page, folder, studio });
  } catch (e) {
    check(`${name} runs to its end`, false, e.stack || String(e));
  } finally {
    studio?.stop();
    fakeCoordinators.get(folder)?.stop();
    fakeCoordinators.delete(folder);
    try { fs.rmSync(folder, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 }); } catch { /* still held: the system cleans the temp folder */ }
  }
  const logs = page.logs.slice(logsBefore);
  check(`${name}: the page raised no script error`, logs.length === 0, logs.join(" ; "));
}

chrome.stop();
fakeLlm.stop();
console.log(`\n${pass} PASS, ${fail} FAIL`);
process.exit(fail ? 1 : 0);
