// @ts-check
// The Variables tab: the ${{…}} the composed job reads, and what the studio launches it with.

import { api, el, status } from "./dom.js";
import { brickBranches, compose, forgetBrickRows } from "./designer.js";
import { invalidate } from "./render.js";
import { sequence, state } from "./state.js";

const loading = sequence();

/** Reads the variables of a composed job. @param {{ yaml?: string } | null} result */
export async function loadVariables(result) {
  const ticket = loading.begin();
  // Until the server answers, an empty list says it is reading, never that the job reads no variable: the answer can
  // wait on the keyring.
  state.vars = { variables: state.vars.variables, aliases: state.vars.aliases, pending: true };
  invalidate("drawer");
  try {
    const answer = await api("/api/variables", { path: state.job?.path || null, yaml: result?.yaml || "", bricks: brickBranches() });
    if (loading.stale(ticket)) return;
    state.vars = answer;
  } catch (e) {
    if (!loading.stale(ticket)) state.vars = { variables: [], aliases: [], error: e.message };
  }
  // A brick's card shows the value chosen here for each of its parameters.
  invalidate("drawer", ...(brickBranches().length ? ["canvas"] : []));
}

/** How many variables the job cannot run without. */
export const unreadyCount = () => state.vars.variables.filter((v) => !v.ready).length;

// A launch value is kept under the variable's expression: the name of an environment variable, `param://name` for a parameter.
const launchOf = () => Object.fromEntries(state.vars.variables.filter((v) => (v.kind === "env" || v.kind === "param") && v.override).map((v) => [v.expression, v.override]));

/** What follows a change of launch values: the rows held depend on them, so the places are asked again. @type {() => void} */
let afterLaunch = () => {};

/** @param {() => void} fn */
export function onLaunchChanged(fn) { afterLaunch = fn; }

/** @param {string} name @param {any} chosen */
async function launch(name, chosen) {
  const overrides = launchOf();
  if (chosen) overrides[name] = chosen; else delete overrides[name];
  try {
    await api("/api/launch", { path: state.job?.path, overrides }, "PUT");
    forgetBrickRows();
    await loadVariables(await compose());
    afterLaunch();
  } catch (e) { status(e.message, "bad"); }
}

function describe(v) {
  if (v.kind === "param") {
    const p = v.parameter;
    if (!p) return "no branch of the job declares this parameter";
    const shape = p.type === "enum" ? `one of ${p.values.join(", ")}` : p.type;
    const chosen = v.override ? `launched with ${v.override.value}` : p.default !== null && p.default !== undefined ? `default ${p.default}` : "no default: choose a value";
    // A brick reads its parameters on its node, which is given the value chosen here for a preview, a sample and a trial run, and the default for a check of a save.
    const bricks = p.bricks?.length ? `; ${p.bricks.join(", ")} reads it${v.override ? "" : " (its default)"} in a preview and a sample, and a check of a save reads the default` : "";
    return `${shape}; ${chosen}${bricks}`;
  }
  if (v.kind === "keyring") return v.defined ? "in the keyring" : `not in the keyring: dtpipe secret set ${v.name}`;
  if (v.kind === "cursor") return "a cursor's state file: the run resolves it";
  if (v.override?.keyring) return `launched with the keyring alias ${v.override.keyring}${v.ready ? "" : " (missing)"}`;
  if (v.override) return "launched with a text typed here";
  return v.defined ? "set in the environment" : "not set: choose a value";
}

function variableRow(v) {
  const state_ = v.ready ? (v.kind === "cursor" ? "info" : "good") : "bad";
  const control = [];
  if (v.kind === "env") {
    const choice = v.override?.keyring ? `keyring:${v.override.keyring}` : v.override ? "text" : "";
    const select = el("select", { "aria-label": `Launch ${v.name} with` },
      el("option", { value: "", selected: choice === "" }, v.defined ? "the environment" : "nothing yet"),
      el("option", { value: "text", selected: choice === "text" }, "a text…"),
      state.vars.aliases.map((a) => el("option", { value: `keyring:${a}`, selected: choice === `keyring:${a}` }, `keyring: ${a}`)));
    const text = el("input", { type: "password", class: "mono", value: v.override?.value ?? "", placeholder: "value", hidden: choice !== "text", "aria-label": `Value of ${v.name}` });
    const reveal = el("button", { class: "small ghost", hidden: choice !== "text", title: "Show or hide the text" }, "show");
    select.addEventListener("change", () => {
      if (select.value === "text") { text.hidden = false; reveal.hidden = false; text.focus(); return; }
      launch(v.name, select.value ? { keyring: select.value.slice("keyring:".length) } : null);
    });
    text.addEventListener("change", () => launch(v.name, { value: text.value }));
    reveal.addEventListener("click", () => { text.type = text.type === "password" ? "text" : "password"; reveal.textContent = text.type === "password" ? "show" : "hide"; });
    control.push(select, text, reveal);
  }
  if (v.kind === "param" && v.parameter) {
    const p = v.parameter;
    const given = v.override?.value ?? "";
    // The server judges the value when the job runs; the page offers the declared choices and sends what was typed.
    if (p.type === "enum") {
      const select = el("select", { "aria-label": `Value of ${v.name}` },
        el("option", { value: "", selected: given === "" }, p.default ? `the default (${p.default})` : "nothing yet"),
        p.values.map((x) => el("option", { value: x, selected: given === x }, x)));
      select.addEventListener("change", () => launch(v.expression, select.value ? { value: select.value } : null));
      control.push(select);
    } else {
      const text = el("input", { type: "text", class: "mono", value: given, placeholder: p.default ?? p.type, "aria-label": `Value of ${v.name}` });
      text.addEventListener("change", () => launch(v.expression, text.value ? { value: text.value } : null));
      control.push(text);
    }
  }
  return el("tr", {},
    el("td", {}, el("span", { class: `dot ${state_}` }), " ", el("code", {}, `\${{${v.expression}}}`)),
    el("td", { class: "wrap" }, describe(v)),
    el("td", {}, el("div", { class: "row" }, control)));
}

export function variablesView() {
  const vars = state.vars;
  if (vars.error) return el("p", { class: "bad" }, vars.error);
  if (vars.pending && !vars.variables.length) return el("p", { class: "hint" }, "Reading ${{…}} variables… (the keyring may take a few seconds)");
  if (!vars.variables.length) return el("p", { class: "hint" }, "This job reads no ${{…}} variable.");
  return [
    el("p", { class: "hint" }, "Values stay local (.dtpipe/, not in git). Keyring values are never shown."),
    state.job ? null : el("p", { class: "warn" }, "Open or create a job to keep launch values."),
    el("table", { class: "vars" }, el("tbody", {}, vars.variables.map(variableRow))),
  ];
}
