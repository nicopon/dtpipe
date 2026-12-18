// Shared pipeline DAG canvas and transformer-chain renderer for dtpipe studio and the coordinator.
// Builds DOM and SVG nodes directly without HTML string sinks or inline style attributes.

export const CARD_W = 210;
export const CARD_H = 114;
export const PORT_IN_Y = 4 + 27 + 7;
export const PORT_REF_Y = 4 + 59 + 7;
export const KIND_LABEL = { source: "source", sink: "output", transform: "transform", sql: "sql", merge: "merge", branch: "branch" };

const SVG_NS = "http://www.w3.org/2000/svg";

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "class") node.className = v;
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v === true ? "" : String(v));
  }
  append(node, children);
  return node;
}

function svg(tag, attrs = {}, ...children) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v !== undefined && v !== null && v !== false) node.setAttribute(k, String(v));
  }
  append(node, children);
  return node;
}

function append(node, children) {
  for (const c of children.flat(Infinity)) {
    if (c != null && c !== false) node.append(c instanceof Node ? c : String(c));
  }
}

function fill(node, ...children) {
  node.replaceChildren();
  append(node, children);
  return node;
}

export function autoLayoutSteps(steps, { groupKey = null } = {}) {
  const byAlias = Object.fromEntries(steps.map((s) => [s.alias, s]));
  const depth = {};
  const depthOf = (s, seen = new Set()) => {
    if (depth[s.alias] !== undefined) return depth[s.alias];
    if (seen.has(s.alias)) return 0;
    seen.add(s.alias);
    const d = [...(s.from || []), ...(s.ref || [])]
      .filter((a) => byAlias[a])
      .reduce((m, a) => Math.max(m, depthOf(byAlias[a], seen) + 1), 0);
    return (depth[s.alias] = d);
  };
  steps.forEach((s) => depthOf(s));
  const columns = new Map();
  for (const s of steps) {
    const d = depth[s.alias];
    if (!columns.has(d)) columns.set(d, []);
    columns.get(d).push(s);
  }
  const layout = {};
  for (const [d, col] of columns.entries()) {
    if (groupKey) {
      // Keep steps of one placement fragment contiguous so an envelope never wraps another node's card.
      const order = new Map();
      for (const s of col) {
        const k = groupKey(s) ?? "";
        if (!order.has(k)) order.set(k, order.size);
      }
      col.sort((a, b) => order.get(groupKey(a) ?? "") - order.get(groupKey(b) ?? ""));
    }
    col.forEach((s, row) => {
      layout[s.alias] = { x: 30 + d * (CARD_W + 76), y: 34 + row * (CARD_H + 40) };
    });
  }
  return layout;
}

export function portPoint(layout, alias, port) {
  const pos = layout?.[alias] || { x: 0, y: 0 };
  if (port === "out") return { x: pos.x + CARD_W, y: pos.y + PORT_IN_Y };
  return { x: pos.x, y: pos.y + (port === "ref" ? PORT_REF_Y : PORT_IN_Y) };
}

export function edgeCurve(a, b) {
  const m = Math.max(40, (b.x - a.x) / 2);
  return `M${a.x},${a.y} C${a.x + m},${a.y} ${b.x - m},${b.y} ${b.x},${b.y}`;
}

/**
 * Renders step cards, optional placement envelopes, and SVG edges into `inner` and `svgEl`.
 */
export function renderGraphCanvas(inner, svgEl, {
  steps = [],
  layout = {},
  selectedAlias = null,
  selectedEdge = null,
  problems = new Set(),
  readOnly = false,
  envelopes = [],
  describeCard = null,
  extraLines = null,
  cardTools = null,
  cardBadge = null,
  edgeMeta = null,
  tempEdge = null,
  emptyHint = "",
  minWidth = 900,
  minHeight = 460,
} = {}) {
  const byAlias = new Set(steps.map((s) => s.alias));
  inner.querySelectorAll(".dcard, .canvas-empty, .pc-envelope").forEach((n) => n.remove());

  let width = minWidth;
  let height = minHeight;

  for (const env of envelopes) {
    const frame = el("div", {
      class: `pc-envelope${env.runner ? " runner" : ""}`,
      title: env.title || null,
    },
      el("div", { class: "pc-envelope-head" },
        el("span", { class: "pc-envelope-name" }, env.label),
        env.sub ? el("span", { class: "pc-envelope-sub" }, env.sub) : null));
    frame.style.left = `${env.x}px`;
    frame.style.top = `${env.y}px`;
    frame.style.width = `${env.w}px`;
    frame.style.height = `${env.h}px`;
    if (env.color) frame.style.setProperty("--pc-env-color", env.color);
    inner.appendChild(frame);
    width = Math.max(width, env.x + env.w + 40);
    height = Math.max(height, env.y + env.h + 40);
  }

  for (const step of steps) {
    const pos = layout[step.alias] || { x: 20, y: 20 };
    const info = describeCard ? describeCard(step) : { subtitle: "", branch: "", runnerRefusal: null, brick: null, color: null };
    const isSel = selectedAlias === step.alias;
    const card = el("div", {
      class: `dcard kind-${step.kind} ${isSel ? "selected" : ""} ${problems.has(step.alias) ? "problem" : ""} ${info.runnerRefusal ? "runner-refusal" : ""}${readOnly ? " readonly" : ""}`,
      title: info.runnerRefusal || null,
      "aria-description": info.runnerRefusal || null,
      "data-alias": step.alias,
      tabindex: "0",
      role: "group",
      "aria-label": `${KIND_LABEL[step.kind] || step.kind} ${step.alias}`,
      "aria-current": isSel ? "true" : null,
    },
      el("div", { class: "dcard-head" },
        el("span", { class: "kind" }, KIND_LABEL[step.kind] || step.kind),
        el("span", { class: "alias" }, step.alias),
        info.modeChip ? el("span", { class: `pc-mode-chip${info.modeDirty ? " changed" : ""}` }, info.modeChip) : null),
      step.kind === "transform"
        ? el("button", { type: "button", class: "dcard-zoom", title: "Zoom into the transformers (or double-click the step)", "aria-label": `Zoom into ${step.alias}` }, "⌕")
        : null,
      cardTools ? cardTools(step.alias) : null,
      el("div", { class: `dcard-sub${info.brick ? " one-line" : ""}`, title: info.brick ? info.subtitle : null }, info.subtitle),
      extraLines ? extraLines(step, info) : null,
      cardBadge ? cardBadge(step.alias) : null,
      el("div", { class: "dcard-branch", title: info.branch || null }, info.branch || ""),
      step.kind !== "source" ? el("span", { class: "port in", "data-port": "in", title: step.kind === "merge" ? "inputs (several)" : "input" }) : null,
      step.kind === "sql" ? [el("span", { class: "port ref", "data-port": "ref", title: "joined inputs (ref)" }), el("span", { class: "port-label ref" }, "ref")] : null,
      step.kind !== "sink" ? el("span", { class: "port out", "data-port": "out", title: readOnly ? "output" : "output: drag to an input" }) : null);
    card.style.left = `${pos.x}px`;
    card.style.top = `${pos.y}px`;
    if (info.color) card.style.setProperty("--kind", info.color);
    inner.appendChild(card);
    width = Math.max(width, pos.x + CARD_W + 200);
    height = Math.max(height, pos.y + CARD_H + 160);
  }

  inner.style.width = `${width}px`;
  inner.style.height = `${height}px`;

  if (svgEl) {
    drawGraphEdges(svgEl, inner, { steps, layout, byAlias, selectedEdge, readOnly, edgeMeta, tempEdge });
  }
  if (!steps.length && emptyHint) {
    inner.appendChild(el("p", { class: "canvas-empty hint" }, emptyHint));
  }
}

export function drawGraphEdges(svgEl, inner, {
  steps = [],
  layout = {},
  byAlias = new Set(steps.map((s) => s.alias)),
  selectedEdge = null,
  readOnly = false,
  edgeMeta = null,
  tempEdge = null,
} = {}) {
  svgEl.setAttribute("width", String(inner.offsetWidth || parseInt(inner.style.width, 10) || 900));
  svgEl.setAttribute("height", String(inner.offsetHeight || parseInt(inner.style.height, 10) || 460));
  const parts = [];
  let selectedHit = null;

  for (const step of steps) {
    for (const [port, list] of [["in", step.from || []], ["ref", step.ref || []]]) {
      for (const from of list) {
        if (!byAlias.has(from)) continue;
        const isSel = selectedEdge && selectedEdge.from === from && selectedEdge.to === step.alias && selectedEdge.port === port;
        const a = portPoint(layout, from, "out");
        const b = portPoint(layout, step.alias, port);
        const d = edgeCurve(a, b);
        const meta = edgeMeta ? edgeMeta(from, step.alias, port) : null;
        const cls = `dedge ${port}${isSel ? " selected" : ""}${meta?.cls ? ` ${meta.cls}` : ""}`;
        const pathNode = svg("path", { class: cls, d });
        if (meta?.title) pathNode.appendChild(svg("title", {}, meta.title));
        parts.push(pathNode);

        if (!readOnly) {
          const hit = svg("path", { class: "dedge-hit", "data-from": from, "data-to": step.alias, "data-port": port, d });
          parts.push(hit);
          if (isSel) selectedHit = hit;
        }

        if (meta?.badge) {
          const midX = (a.x + b.x) / 2;
          const midY = (a.y + b.y) / 2;
          const badgeText = meta.badge;
          const bw = Math.max(54, badgeText.length * 6.8 + 16);
          const group = svg("g", { class: `pc-edge-badge ${meta.badgeTone || ""}`, transform: `translate(${midX - bw / 2}, ${midY - 11})` },
            meta.title ? svg("title", {}, meta.title) : null,
            svg("rect", { width: bw, height: 22, rx: 11 }),
            svg("text", { x: bw / 2, y: 15, "text-anchor": "middle" }, badgeText));
          parts.push(group);
        }
      }
    }
  }

  if (tempEdge) {
    parts.push(svg("path", { class: "dedge temp", d: edgeCurve(tempEdge.a, tempEdge.b) }));
  }
  fill(svgEl, ...parts);

  inner.querySelector(".edge-delete")?.remove();
  if (!readOnly && selectedHit && !tempEdge) {
    const mid = selectedHit.getPointAtLength(selectedHit.getTotalLength() / 2);
    const button = el("button", { type: "button", class: "edge-delete", "aria-label": "Remove this wire", title: "Remove this wire (Delete)" }, "×");
    button.style.left = `${mid.x}px`;
    button.style.top = `${mid.y}px`;
    inner.appendChild(button);
  }
}

function summarizeTransformer(t) {
  const parts = [...Object.keys(t.mappings || {}), ...Object.entries(t.options || {}).map(([k, v]) => `${k}: ${v ?? ""}`)];
  return parts.join(", ").slice(0, 70) || "nothing set yet";
}

export function renderTransformerChain(view, {
  step,
  crumbRootLabel = "Job",
  selectedIndex = null,
  readOnly = false,
} = {}) {
  if (!view || !step) return;
  const link = () => el("span", { class: "chain-link" });
  const items = (step.transformers || []).flatMap((t, i) => [
    link(),
    el("div", {
      class: `chain-item ${selectedIndex === i ? "selected" : ""}`,
      "data-t": i,
      tabindex: "0",
      title: readOnly ? "Select to inspect it" : "Select to edit it in the inspector",
    },
      el("div", { class: "chain-type" }, el("span", { class: "idx" }, String(i + 1)), t.type),
      el("div", { class: "chain-sub" }, summarizeTransformer(t))),
  ]);

  fill(view,
    el("nav", { class: "crumbs" },
      el("a", { href: "#", "data-crumb": true, title: "Back to the job (Esc)" }, crumbRootLabel),
      el("span", { class: "sep" }, "›"),
      el("b", {}, step.alias)),
    el("div", { class: "chain" },
      el("div", { class: "chain-end" },
        el("span", { class: "kind" }, "input"),
        step.from?.length ? step.from.map((a) => el("code", {}, a)) : el("span", { class: "hint" }, "not wired")),
      items,
      !readOnly ? [link(), el("button", { type: "button", class: "chain-add", "data-chain-add": true, title: "Add a transformer at the end of the chain" }, "+ transformer")] : null,
      link(),
      el("div", { class: "chain-end" }, el("span", { class: "kind" }, "output"), el("code", {}, step.alias))),
    step.transformers?.length ? null : el("p", { class: "hint" }, "No transformer yet: the step passes its input through unchanged."));
}
