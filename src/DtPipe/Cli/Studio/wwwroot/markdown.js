// @ts-check
// The model's words drawn from the Markdown it writes, as nodes and never as HTML: every piece of its text reaches the page as a
// text node through `el`, so a `<script>` it writes is read as text. The subset is what a model's answer uses: paragraphs (a line
// break kept), headings, rules, quotes, lists, fenced code, tables, and inline code, bold, italic, struck text and links. A link
// opens only an http(s) address, in another tab and with no referrer; any other is left as it was written. A run of three
// asterisks or more stays text, since it is the mask `AgentTrace.Safe` writes over a credential. What the subset does not know,
// or a block still open while the answer streams in, is drawn as text or as a block that runs to the end.

import { el } from "./dom.js";

const FENCE = /^\s{0,3}(`{3,}|~{3,})\s*([^`\s]*)[^`]*$/;
const HEADING = /^\s{0,3}(#{1,6})\s+(.*?)\s*#*\s*$/;
const RULE = /^\s{0,3}([-*_])(\s*\1){2,}\s*$/;
const QUOTE = /^\s{0,3}>\s?/;
const ITEM = /^(\s*)([-*+]|\d{1,9}[.)])\s+(.*)$/;
const DELIMITER = /^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/;

/** The nodes of `text` read as Markdown. @param {string} text @returns {Node[]} */
export function markdown(text) {
  return blocks(String(text ?? "").replace(/\r\n?/g, "\n").split("\n"));
}

/** @param {string[]} lines @returns {Node[]} */
function blocks(lines) {
  /** @type {Node[]} */
  const out = [];
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (!line.trim()) { i++; continue; }
    const fence = FENCE.exec(line);
    if (fence) {
      const close = new RegExp(`^\\s{0,3}${fence[1][0] === "`" ? "`" : "~"}{${fence[1].length},}\\s*$`);
      const body = [];
      for (i++; i < lines.length && !close.test(lines[i]); i++) body.push(lines[i]);
      i++;
      out.push(el("pre", { class: "md-code", "data-lang": fence[2] || null }, el("code", {}, body.join("\n"))));
      continue;
    }
    const heading = HEADING.exec(line);
    if (heading) {
      out.push(el(`h${Math.min(6, heading[1].length + 2)}`, { class: "md-h" }, inline(heading[2])));
      i++;
      continue;
    }
    if (RULE.test(line)) { out.push(el("hr")); i++; continue; }
    if (QUOTE.test(line)) {
      const body = [];
      for (; i < lines.length && QUOTE.test(lines[i]); i++) body.push(lines[i].replace(QUOTE, ""));
      out.push(el("blockquote", {}, blocks(body)));
      continue;
    }
    if (ITEM.test(line)) { i = list(lines, i, out); continue; }
    if (line.includes("|") && i + 1 < lines.length && DELIMITER.test(lines[i + 1]) && lines[i + 1].includes("-")) {
      i = table(lines, i, out);
      continue;
    }
    const body = [];
    for (; i < lines.length && lines[i].trim() && !startsBlock(lines, i); i++) body.push(lines[i].trim());
    out.push(el("p", {}, body.flatMap((l, n) => (n ? [el("br"), ...inline(l)] : inline(l)))));
  }
  return out;
}

/** Whether line `i` opens a block, which ends the paragraph above it. @param {string[]} lines @param {number} i */
function startsBlock(lines, i) {
  const line = lines[i];
  return FENCE.test(line) || HEADING.test(line) || RULE.test(line) || QUOTE.test(line) || ITEM.test(line)
    || (line.includes("|") && i + 1 < lines.length && DELIMITER.test(lines[i + 1]) && lines[i + 1].includes("-"));
}

/**
 * A list from line `start`: an item is a line at the list's indent with a marker of its kind, and the lines indented under it
 * (a nested list, a second paragraph) are its own. An item of one paragraph holds its text without the paragraph.
 * @param {string[]} lines @param {number} start @param {Node[]} out @returns {number} the line after the list
 */
function list(lines, start, out) {
  const first = /** @type {RegExpExecArray} */ (ITEM.exec(lines[start]));
  const indent = first[1].length;
  const ordered = /\d/.test(first[2]);
  /** @type {string[][]} */
  const items = [];
  let i = start;
  while (i < lines.length) {
    const item = ITEM.exec(lines[i]);
    if (item && item[1].length === indent && /\d/.test(item[2]) === ordered) {
      items.push([item[3]]);
      i++;
      continue;
    }
    if (!items.length) break;
    if (!lines[i].trim()) {
      const next = lines.slice(i + 1).find((l) => l.trim());
      if (next === undefined || indentOf(next) <= indent && !(ITEM.exec(next)?.[1].length === indent)) break;
      items[items.length - 1].push("");
      i++;
      continue;
    }
    if (indentOf(lines[i]) > indent) { items[items.length - 1].push(lines[i].slice(Math.min(indentOf(lines[i]), indent + 2))); i++; continue; }
    break;
  }
  const number = ordered ? parseInt(first[2], 10) : 1;
  out.push(el(ordered ? "ol" : "ul", { start: ordered && number !== 1 ? String(number) : null }, items.map((body) => {
    const nodes = blocks(body);
    return el("li", {}, nodes.length === 1 && nodes[0].nodeName === "P" ? [...nodes[0].childNodes] : nodes);
  })));
  return i;
}

/** @param {string} line */
const indentOf = (line) => line.length - line.trimStart().length;

/** A table from line `start`, whose next line holds the delimiters and their alignments. @param {string[]} lines @param {number} start @param {Node[]} out */
function table(lines, start, out) {
  const head = cells(lines[start]);
  const align = cells(lines[start + 1]).map((c) => (c.startsWith(":") && c.endsWith(":") ? "md-center" : c.endsWith(":") ? "md-right" : null));
  let i = start + 2;
  const rows = [];
  for (; i < lines.length && lines[i].trim() && lines[i].includes("|"); i++) rows.push(cells(lines[i]));
  out.push(el("div", { class: "md-table" }, el("table", {},
    el("thead", {}, el("tr", {}, head.map((c, n) => el("th", { class: align[n] }, inline(c))))),
    el("tbody", {}, rows.map((row) => el("tr", {}, head.map((_, n) => el("td", { class: align[n] }, inline(row[n] ?? "")))))))));
  return i;
}

/** The cells of a table's line: split on every `|` that no backslash escapes, the outer pipes dropped. @param {string} line */
function cells(line) {
  const trimmed = line.trim().replace(/^\|/, "").replace(/(?<!\\)\|$/, "");
  return trimmed.split(/(?<!\\)\|/).map((c) => c.trim().replace(/\\\|/g, "|"));
}

/** @typedef {{ re: RegExp, make: (m: RegExpExecArray, inLink: boolean) => Node | Node[] | string, link?: boolean }} Rule */

/** @param {string} url */
function safeUrl(url) {
  try { return /^https?:$/.test(new URL(url).protocol) ? url : null; } catch { return null; }
}

/** @param {string} url @param {Node[]} children */
const anchor = (url, children) => el("a", { href: url, target: "_blank", rel: "noopener noreferrer" }, children);

/** The inline rules, the first one that matches earliest wins. @type {Rule[]} */
const RULES = [
  { re: /(`+)([\s\S]*?[^`])\1(?!`)/g, make: (m) => el("code", {}, m[2].replace(/^ ([\s\S]*) $/, "$1")) },
  { re: /\\([\\`*_{}[\]()#+\-.!|~>])/g, make: (m) => m[1] },
  { re: /\*{3,}/g, make: (m) => m[0] },
  { re: /\[([^\]\n]+)\]\(\s*<?([^)\s>]+)>?(?:\s+"[^"]*")?\s*\)/g, link: true,
    make: (m) => { const url = safeUrl(m[2]); return url ? anchor(url, inline(m[1], true)) : m[0]; } },
  { re: /<(https?:\/\/[^>\s]+)>/g, link: true, make: (m) => { const url = safeUrl(m[1]); return url ? anchor(url, [m[1]]) : m[0]; } },
  { re: /\bhttps?:\/\/[^\s<>()]*[^\s<>().,;:!?'"*_~]/g, link: true, make: (m) => { const url = safeUrl(m[0]); return url ? anchor(url, [m[0]]) : m[0]; } },
  { re: /\*\*(?=\S)([\s\S]*?\S)\*\*|(?<!\w)__(?=\S)([\s\S]*?\S)__(?!\w)/g, make: (m, inLink) => el("strong", {}, inline(m[1] ?? m[2], inLink)) },
  { re: /~~(?=\S)([\s\S]*?\S)~~/g, make: (m, inLink) => el("del", {}, inline(m[1], inLink)) },
  { re: /\*(?=[^\s*])([\s\S]*?[^\s*])\*(?!\*)|(?<!\w)_(?=[^\s_])([\s\S]*?[^\s_])_(?!\w)/g, make: (m, inLink) => el("em", {}, inline(m[1] ?? m[2], inLink)) },
];

/** The nodes of one line or cell; inside a link's text no other link is read. @param {string} text @param {boolean} [inLink] @returns {Node[]} */
function inline(text, inLink = false) {
  /** @type {(Node | string)[]} */
  const out = [];
  let at = 0;
  while (at < text.length) {
    /** @type {{ m: RegExpExecArray, rule: Rule } | null} */
    let best = null;
    for (const rule of RULES) {
      if (inLink && rule.link) continue;
      rule.re.lastIndex = at;
      const m = rule.re.exec(text);
      if (m && (!best || m.index < best.m.index)) best = { m, rule };
    }
    if (!best) break;
    if (best.m.index > at) out.push(text.slice(at, best.m.index));
    out.push(...[best.rule.make(best.m, inLink)].flat());
    at = best.m.index + best.m[0].length;
  }
  if (at < text.length) out.push(text.slice(at));
  return out.map((n) => (typeof n === "string" ? document.createTextNode(n) : n));
}
