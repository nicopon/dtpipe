#!/usr/bin/env python3
"""Drives the lab's pages in headless Chrome and checks what they render, with no page error.
Writes one screenshot per step.

  0. Sign in: the coordinator's page sends the browser to the IdP's form, filled and submitted as
     the lab's admin, and comes back naming them with the admin role.
  1. Lab view: every catalog pipeline selected in turn, its graph and plan drawn.
  2. Coordinator: each view rendered (nodes, with its node rows, their brick rows and no flow matrix, then the drawer of a
     brick opened by its address, with its six tabs; the bookmarks of the bricks and the Cursor tab; the YAML tab's "Read from"
     showing the text of a brick of the node whose host sends it and, on another node, the refusal that names it; the Map, showing
     the node topology from /api/nodes/topology in logical and physical modes with ego-centric focus; library, a
     pipeline's page with its read-only graph canvas and tabbed lower panels for runs, YAML and versions, runs, the page of the
     latest run when there is one, events, identities and flows).
  2b. Library: the row actions agree with the plans and deployments, and Open shows the pipeline's page.
  2c. Cursors: a value set through the API on a sink branch of a pipeline that keeps none and does not run is listed by
      the pipeline's Cursors card, with its value and its Set value and Reset buttons, and by the Cursors view, with the pipeline's
      link and no Reset; the cursor is reset afterwards.
  3. No designer: no Designer entry in the navigation, no Design button, and no New or Import on the library.
  4. Waiting for approval: a host the rights do not know proposes a name and a description made of HTML;
     the card shows them as text and runs none of it.

Usage: ui_check.py [lab-url] [out-dir]     (defaults: http://127.0.0.1:5180, .state/ui)
The lab must be up. Exits 1 if any step fails.
"""
import json, os, sys, time, urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cdp import Browser
from enroll_host import CLIENT, UnknownHost, forget
from lab_session import ADMIN, ApiError, Session

URL = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5180").rstrip("/")
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(__file__), "..", ".state", "ui")
os.makedirs(OUT, exist_ok=True)
failed = False
# The tool's own calls sign in through the IdP; the browser signs in through the IdP's form.
SESSION = Session(URL)
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATE = os.environ.get("LAB_STATE", os.path.join(LAB, ".state"))
DTPIPE = os.environ.get("DTPIPE", os.path.join(LAB, "..", "dist", "release", "dtpipe"))


def report(ok, name, detail, shot):
    global failed
    failed |= not ok
    print(f"{'PASS' if ok else 'FAIL'}  {name:34} {detail}  {shot}")


def page_errors(browser):
    toasts = browser.js("[...document.querySelectorAll('.toast.error')].filter(t => !t.hidden).map(t => t.textContent)") or []
    return toasts + [c for c in browser.console if c.startswith("EXCEPTION")]


def lab_view(browser):
    catalog = SESSION.call("/api/pipelines")
    browser.goto(URL + "/lab/", 1)
    for entry in catalog:
        pid = json.dumps(entry["id"])
        browser.js(f"{{ const s = document.getElementById('pipeline-select'); s.value = {pid};"
                   " s.dispatchEvent(new Event('change')); }")
        # The page's own state: the plan drawn must be this pipeline's, fully rendered.
        rendered = browser.wait_for(
            f"state.plan && state.plan.pipelineId === {pid}"
            " && document.querySelectorAll('.unit').length === state.plan.units.length"
            " && document.querySelectorAll('#plan .frag-card, #plan .msgs').length > 0", 30)
        # The page's own errors only: the log also replays node faults, which a run may cause on purpose.
        errors = browser.js("[...document.querySelectorAll('#log .Error')].filter(e => e.querySelector('.n')?.textContent === 'lab')"
                            ".map(e => e.textContent)") or []
        shot = browser.shot(os.path.join(OUT, "lab-" + entry["id"] + ".png"))
        units = browser.js("document.querySelectorAll('.unit').length")
        report(rendered and not errors, "lab " + entry["id"], f"{units} units" + (f"  errors: {errors}" if errors else ""), shot)


def path_of(run):
    # A run of a library pipeline sits under it in the path; one of a plan fixed by hand under Runs.
    return f"Library>{run['pipelineId']}>Run {run['runId']}" if run.get("pipelineId") else f"Runs>Run {run['runId']}"


def coordinator_views(browser):
    library = SESSION.call("/api/library")
    pid = library[0]["id"] if library else ""
    last = SESSION.call("/api/runs/last")
    bricks = SESSION.call("/api/bricks")
    brick_view = "nodes/" + "/".join(urllib.parse.quote(part, safe="") for part in (bricks[0]["node"], bricks[0]["id"])) if bricks else ""
    checks = [
        ("nodes", "document.querySelectorAll('.node-row').length > 0 && document.querySelectorAll('.node-bricks .brick-row').length > 0"
                 " && !document.querySelector('table.matrix') && !!document.getElementById('nodes-strip')"),
        *([(brick_view, "document.querySelectorAll('.brick-drawer [role=tab]').length === 6 && !!document.querySelector('.brick-drawer [role=tabpanel] pre')")] if bricks else []),
        ("library", f"document.querySelectorAll('.lib-item').length === {len(library)}"),
        (f"library/{pid}", "((document.querySelectorAll('#p-canvas .dcard').length > 0 && (document.querySelectorAll('#p-svg path').length > 0 || document.querySelectorAll('ul.msgs.errors li').length > 0))"
                           " || (document.querySelectorAll('.xbox').length > 0 && (document.querySelectorAll('.lanes svg path').length > 0 || document.querySelectorAll('ul.msgs.errors li').length > 0)))"
                           " && !!document.querySelector('[data-lower-tab=\"runs\"]')"
                           " && !!document.querySelector('[data-lower-tab=\"yaml\"]')"
                           " && !!document.querySelector('[data-lower-tab=\"versions\"]')"
                           " && document.querySelector('h1.crumbs a')?.textContent === 'Library' && !document.querySelector('a.button[href=\"#/library\"]')"),
        ("runs", "!!document.getElementById('r-journal') && !!document.getElementById('r-queue')"),
        *([(f"runs/{last[0]['runId']}", "!!document.getElementById('run-head') && !!document.querySelector('#run-report .run-report')"
                                                   " && [...document.querySelectorAll('#run-head h1.crumbs > a, #run-head h1.crumbs > .here')].map(e => e.textContent).join('>')"
                                                   f" === {json.dumps(path_of(last[0]))}")] if last else []),
        ("events", "!!document.getElementById('ev-log') && !!document.getElementById('ev-node')"),
        ("identities", "document.querySelectorAll('[data-identity]').length > 0"),
        ("flows?view=matrix", "document.querySelectorAll('table.matrix.edit input').length > 0"),
    ]
    browser.goto(URL + "/#/nodes", 1)
    for view, predicate in checks:
        browser.console.clear()
        browser.js(f"location.hash = {json.dumps('#/' + view)}")
        rendered = browser.wait_for(predicate, 20)
        errors = page_errors(browser)
        base = view.split("?")[0]
        shot = browser.shot(os.path.join(OUT, "app-" + base.split("/")[0] + ("-detail" if "/" in base else "") + ".png"))
        report(rendered and not errors, "view " + view, "rendered" if rendered else "not rendered" + (f"  errors: {errors}" if errors else ""), shot)


def cursor_marks(browser):
    """The bookmarks follow what the nodes announce: one per brick that keeps or reads a cursor, the dashed one for a node that does not
    say, and the Cursor tab of a brick that has one says its role."""
    bricks = SESSION.call("/api/bricks")
    state = lambda b: (b.get("cursorUse") or {}).get("state")
    kept = [b for b in bricks if state(b) in ("keeps", "reads")]
    unknown = [b for b in bricks if state(b) not in ("none", "keeps", "reads")]
    browser.console.clear()
    browser.js("location.hash = '#/nodes?view=bricks'")
    listed = browser.wait_for(f"document.querySelectorAll('table.cat tr.brick-row').length === {len(bricks)}", 20)
    marks = browser.js("document.querySelectorAll('table.cat tr.brick-row .cmark:not(.unknown)').length")
    dashed = browser.js("document.querySelectorAll('table.cat tr.brick-row .cmark.unknown').length")
    shot = browser.shot(os.path.join(OUT, "app-nodes-cursors.png"))
    report(listed and marks == len(kept) and dashed == len(unknown) and not page_errors(browser), "cursor marks",
           f"{marks} of {len(bricks)} bricks show a bookmark ({len([b for b in kept if state(b) == 'keeps'])} sinks keep, "
           f"{len([b for b in kept if state(b) == 'reads'])} sources read), {dashed} dashed", shot)
    if not kept:
        return
    brick = kept[0]
    where = "/".join(urllib.parse.quote(part, safe="") for part in (brick["node"], brick["id"]))
    browser.js(f"location.hash = {json.dumps('#/nodes/' + where + '?tab=cursor')}")
    shown = browser.wait_for("!!document.querySelector('.brick-drawer [role=tabpanel] .kv')", 20)
    text = browser.js("(document.querySelector('.brick-drawer [role=tabpanel]')?.textContent || '').replace(/\\s+/g, ' ').trim()")
    shot = browser.shot(os.path.join(OUT, "app-nodes-cursor-tab.png"))
    report(shown and not page_errors(browser) and ("keeps a cursor" if state(brick) == "keeps" else "reads a cursor") in text, "cursor tab", text[:160], shot)


def brick_usage(browser):
    """The drawer of a brick says where it is used, as the coordinator answers: the pipelines that reference it in the Overview, the
    cursors kept on it in the Cursor tab, each linking to the page of its pipeline."""
    bricks = SESSION.call("/api/bricks")
    usage = {}
    for brick in bricks:
        where = "/".join(urllib.parse.quote(part, safe="") for part in (brick["node"], brick["id"]))
        usage[where] = SESSION.call(f"/api/bricks/{where}/usage")
    piped = [w for w, u in usage.items() if u["pipelines"]]
    cursored = [w for w, u in usage.items() if u["cursors"]]
    links = "document.querySelectorAll('.brick-drawer [role=tabpanel] a[href^=\"#/library/\"]').length"
    ok, detail, shot = True, f"{len(piped)} of {len(bricks)} bricks show a pipeline, {len(cursored)} a cursor entry", None
    for tab, found, key in (("overview", piped, "pipelines"), ("cursor", cursored, "cursors")):
        if not found:
            continue
        browser.js(f"location.hash = {json.dumps('#/nodes/' + found[0] + '?tab=' + tab)}")
        want = len([e for e in usage[found[0]][key] if key == "pipelines" or e["inLibrary"]])
        shown = browser.wait_for(f"{links} === {want}", 20)
        shot = browser.shot(os.path.join(OUT, f"app-nodes-usage-{tab}.png"))
        ok = ok and shown and not page_errors(browser)
    report(ok, "brick usage", detail, shot)


def brick_text(browser):
    """A designer reads a brick's text from its node in the YAML tab of the drawer: the node whose host sends it (the capability
    brick-texts) shows the text the route answers, and a node whose host does not shows the refusal that names it."""
    nodes = [n for n in SESSION.call("/api/nodes") if n["online"]]
    bricks = SESSION.call("/api/bricks")
    sends = lambda n: "brick-texts" in (n.get("capabilities") or [])
    serving = [n["name"] for n in nodes if sends(n) and any(b["node"] == n["name"] for b in bricks)]
    keeping = [n["name"] for n in nodes if not sends(n) and any(b["node"] == n["name"] for b in bricks)]
    if not serving or not keeping:
        report(False, "brick text", f"a node that sends its text {serving} and one that does not {keeping} are both needed", "")
        return
    ok, said, shot = True, [], None
    for node, sent in ((serving[0], True), (keeping[0], False)):
        brick = next(b for b in bricks if b["node"] == node)
        where = "/".join(urllib.parse.quote(part, safe="") for part in (node, brick["id"]))
        try:
            text, status = SESSION.call(f"/api/bricks/{where}/text")["text"], 200
        except ApiError as e:
            text, status = None, e.status
        browser.console.clear()
        browser.js(f"location.hash = {json.dumps('#/nodes/' + where + '?tab=yaml')}")
        ready = browser.wait_for("!!document.querySelector('.brick-drawer [data-read-text]:not([disabled])')", 20)
        browser.js("document.querySelector('.brick-drawer [data-read-text]')?.click()")
        if sent:
            shown = browser.wait_for(f"document.querySelector('.brick-drawer pre.brick-text')?.textContent === {json.dumps(text)}", 20)
        else:
            shown = browser.wait_for("(document.querySelector('.brick-drawer .refusal')?.textContent || '')"
                                     f".includes({json.dumps(node + ' does not send the text of its bricks')})", 20)
        shot = browser.shot(os.path.join(OUT, f"app-nodes-text-{'sent' if sent else 'refused'}.png"))
        ok = ok and ready and shown and status == (200 if sent else 409) and (text is not None) == sent and not page_errors(browser)
        said.append(f"{node}/{brick['id']} {'text of ' + str(len(text or '')) + ' chars' if sent else 'refused'} ({status})")
    report(ok, "brick text", ", ".join(said), shot)


def map_view(browser):
    """The Map draws what /api/nodes/topology reports: one card per node, one edge per logical link with pipelines,
    switchable to physical (via runners) mode and focusable on a single node."""
    nodes = SESSION.call("/api/nodes")
    topo = SESSION.call("/api/nodes/topology")
    names = {n["name"] for n in nodes}
    expected_edges = len([e for e in topo["edges"] if e["from"] in names and e["to"] in names and e.get("pipelines")])
    browser.console.clear()
    browser.js("location.hash = '#/nodes?view=map'")
    count = lambda sel: browser.js(f"document.querySelectorAll({json.dumps(sel)}).length")
    drawn = browser.wait_for(f"!!document.getElementById('map-stage') && document.querySelectorAll('.map-node-card').length === {len(nodes)}"
                             f" && document.querySelectorAll('#map-topo-edges .map-edge-g').length === {expected_edges}", 20)
    cards, shown = count(".map-node-card"), count("#map-topo-edges .map-edge-g")
    shot = browser.shot(os.path.join(OUT, "app-nodes-map.png"))
    ok = drawn and cards == len(nodes) and shown == expected_edges and not page_errors(browser)
    phys = 0
    if ok:
        browser.js("document.querySelector('[data-link-mode=\"physical\"]')?.click()")
        ok = browser.wait_for("document.querySelector('[data-link-mode=\"physical\"]')?.getAttribute('aria-pressed') === 'true'", 10)
        phys = count("#map-topo-edges .map-edge-g")
        browser.js("document.querySelector('[data-link-mode=\"logical\"]')?.click()")
        ok = ok and browser.wait_for("document.querySelector('[data-link-mode=\"logical\"]')?.getAttribute('aria-pressed') === 'true'", 10)
    if ok and nodes:
        browser.js("document.querySelector('.map-node-card')?.click()")
        focused = browser.wait_for("!!document.querySelector('.map-node-card.focus') && !!document.querySelector('[data-map-reset]')", 10)
        browser.js("document.querySelector('[data-map-reset]')?.click()")
        reset = browser.wait_for("!document.querySelector('.map-node-card.focus')", 10)
        ok = ok and focused and reset and not page_errors(browser)
    report(ok, "map", f"{cards} nodes, {shown} logical links, {phys} physical links", shot)


def library_page(browser):
    # The list's row actions agree with the library's and the deployments' state, and Open leads to the pipeline's page.
    entries = SESSION.call("/api/library")
    deployments = {d["pipelineId"]: d for d in SESSION.call("/api/deployments")}
    queue = SESSION.call("/api/runs/queue")
    health = {h["id"]: h for h in SESSION.call("/api/health")["pipelines"]}
    browser.console.clear()
    browser.js("location.hash = '#/library'")
    browser.wait_for(f"document.querySelectorAll('.lib-list [data-run]').length === {len(entries)}", 20)
    wrong = []
    for e in entries:
        deployment = deployments.get(e["id"])
        run_off = browser.js(f"document.querySelector('[data-run={json.dumps(e['id'])}]').disabled")
        h = health.get(e["id"])
        if run_off != (not deployment or deployment["state"] != "ready" or bool(h and h["status"] == "critical")):
            wrong.append(f"{e['id']} run disabled={run_off}")
        delete_sel = json.dumps(f'.lib-list .menu-pop [data-delete={json.dumps(e["id"])}]')
        if not browser.js(f"!!document.querySelector({delete_sel})"):
            wrong.append(f"{e['id']} missing Delete in menu")
    # Deploying and undeploying are the pipeline page's alone: the list offers neither, so never one without the other.
    if browser.js("!!document.querySelector('.lib-list [data-deploy], .lib-list [data-undeploy]')"):
        wrong.append("the library list offers Deploy or Undeploy")
    # An armed pipeline's row carries the health chip, with the status /api/health gives; a pipeline not armed carries none.
    probe = entries[0]["id"]
    armed_here = probe not in deployments
    if armed_here:
        SESSION.call(f"/api/library/{probe}/deploy", {})
    try:
        chips = ("Object.fromEntries([...document.querySelectorAll('.lib-item')]"
                 ".map(r => [r.querySelector('.lib-title .mono').textContent, r.querySelector('[data-health]')?.dataset.health ?? null]))")
        browser.js("location.hash = '#/library'")
        shown = {}
        for _ in range(60):
            # A status moves when the nodes have said what the bricks produce, and the page follows.
            armed = {h["id"]: h["status"] for h in SESSION.call("/api/health")["pipelines"]}
            shown = browser.js(chips) or {}
            if probe in armed and shown and all(status == armed.get(i) for i, status in shown.items()):
                break
            time.sleep(0.5)
        wrong += [f"{i} health chip {shown.get(i)!r}, health {armed.get(i)!r}" for i in shown if shown[i] != armed.get(i)]
        if probe not in armed:
            wrong.append(f"{probe} was armed and /api/health does not list it")
    finally:
        if armed_here:
            SESSION.call(f"/api/deployments/{probe}", None, "DELETE")
    pid = entries[0]["id"]
    browser.js(f"document.querySelector('.lib-list a[href=\"#/library/{pid}\"]').click()")
    opened = browser.wait_for("(document.querySelectorAll('#p-canvas .dcard').length > 0 || document.querySelectorAll('.xbox').length > 0) && !!document.getElementById('x-run') && !!document.getElementById('x-deploy') && document.getElementById('x-deploy').closest('.card').contains(document.getElementById('p-canvas') || document.getElementById('x-lanes'))", 20)
    gone = browser.js("!document.querySelector('#nav a[data-view=\"distribution\"]')")
    errors = page_errors(browser)
    report(not wrong and opened and gone and not errors, "library row actions and page",
           f"rows={len(entries)} opened={opened} no distribution entry={gone}" + (f"  wrong: {wrong}" if wrong else "") + (f"  errors: {errors}" if errors else ""), "")


def cursors_card(browser):
    # A cursor is set by the API, as a person's PUT does, on the sink branch of a pipeline that keeps none and has no run in flight;
    # the page lists what the server keeps, and the cursor is reset in any case, since one left would serialise that pipeline's launches.
    queue = {r["pipelineId"] for r in SESSION.call("/api/runs/queue")}
    probe = None
    for entry in SESSION.call("/api/library"):
        if entry["id"] in queue or SESSION.call(f"/api/library/{entry['id']}/cursors"):
            continue
        sinks = [u["branch"]["alias"] for u in SESSION.call(f"/api/library/{entry['id']}/plan")["plan"]["units"] if u["branch"].get("output")]
        if sinks:
            probe = (entry["id"], sinks[0])
            break
    if probe is None:
        report(False, "cursors card", "no pipeline without a cursor or a run has a sink branch", "")
        return
    pid, alias = probe
    route = f"/api/library/{pid}/cursors/{alias}"
    try:
        SESSION.call(route, {"type": "integer", "value": "4242"}, "PUT")
        browser.console.clear()
        browser.js(f"location.hash = {json.dumps('#/library/' + pid)}")
        tab_ready = browser.wait_for("!!document.querySelector('[data-lower-tab=\"cursors\"]')", 20)
        if tab_ready:
            browser.js("document.querySelector('[data-lower-tab=\"cursors\"]').click()")
        card = ("(() => { const body = document.querySelector('.pipe-lower-body'); const row = body && body"
                f".querySelector('tr:has([data-cursor-set={json.dumps(alias)}])'); return !!row && row.textContent.includes('4242')"
                f" && !!row.querySelector('[data-cursor-set={json.dumps(alias)}]:not([disabled])')"
                f" && !!row.querySelector('[data-cursor-reset={json.dumps(alias)}]:not([disabled])'); }})()")
        listed = tab_ready and browser.wait_for(card, 20)
        errors = page_errors(browser)
        shot = browser.shot(os.path.join(OUT, "app-library-cursors.png"))
        report(listed and not errors, "cursors card", f"{pid}/{alias} listed with its value, Set value and Reset" if listed else
               f"{pid}/{alias} not listed" + (f"  errors: {errors}" if errors else ""), shot)
        # The Cursors view lists the same cursor, links the pipeline's page, and carries no Reset on a pipeline of the library.
        browser.console.clear()
        browser.js("location.hash = '#/cursors'")
        row = (f"[...document.querySelectorAll('#cu-body tr')].find(r => r.querySelector('a[href=\"#/library/{pid}\"]')"
               f" && r.textContent.includes({json.dumps(alias)}) && r.textContent.includes('4242'))")
        seen = browser.wait_for(f"(() => {{ const r = {row}; return !!r && !r.querySelector('[data-cursor-reset]'); }})()", 20)
        errors = page_errors(browser)
        shot = browser.shot(os.path.join(OUT, "app-cursors.png"))
        report(seen and not errors, "cursors view", f"{pid}/{alias} listed, linked, no Reset" if seen else
               f"{pid}/{alias} not listed as expected" + (f"  errors: {errors}" if errors else ""), shot)
    finally:
        try:
            SESSION.call(route, None, "DELETE")
        except Exception as e:
            report(False, "cursors clean-up", f"{pid}/{alias} cursor left behind: {e}", "")


def no_designer(browser):
    # The coordinator writes no job: the person writes it with dtpipe studio and publishes it.
    entries = SESSION.call("/api/library")
    browser.console.clear()
    browser.js("location.hash = '#/library'")
    browser.wait_for(f"document.querySelectorAll('.lib-list [data-run]').length === {len(entries)}", 20)
    on_list = browser.js("({nav: !!document.querySelector('#nav a[data-view=\"designer\"]'),"
                         " design: !![...document.querySelectorAll('a, button')].find(e => /^design$/i.test(e.textContent.trim())),"
                         " creation: !!document.querySelector('[data-new], [data-import]')})")
    browser.js(f"location.hash = '#/library/{entries[0]['id']}'")
    yaml_tab = browser.wait_for("!!document.querySelector('[data-lower-tab=\"yaml\"]')", 20)
    if yaml_tab:
        browser.js("document.querySelector('[data-lower-tab=\"yaml\"]').click()")
    yaml_ready = yaml_tab and browser.wait_for("!!document.getElementById('x-job')", 20)
    on_page = browser.js("({design: !![...document.querySelectorAll('a, button')].find(e => /^design$/i.test(e.textContent.trim())),"
                         " editable: !!document.querySelector('#x-job')?.closest('textarea')})") if yaml_ready else {"missing_yaml": True}
    browser.js("location.hash = '#/designer'")
    time.sleep(0.5)
    # An address that names no view is unknown to the page: its title says so and no navigation entry is active.
    unknown = browser.js("({title: document.querySelector('#view .view-body h2')?.textContent,"
                         " active: document.querySelectorAll('#nav a.active').length})")
    errors = page_errors(browser)
    gone = (not any(on_list.values()) and not any(on_page.values())
            and unknown["title"] == "No such page" and unknown["active"] == 0)
    report(gone and not errors, "no designer", f"list={on_list} page={on_page} #/designer -> {unknown}" + (f"  errors: {errors}" if errors else ""), "")


def waiting_card(browser):
    # What an unknown host proposes is its own text, and nothing it says is an authority: the page shows it as text.
    name, description = "<b>node-2</b>", '<img src=x onerror="window.__enrolled=1"> proposes'
    issuer = SESSION.call("/api/rights")["idp"]["issuer"]
    try:
        with UnknownHost(STATE, issuer, URL, DTPIPE, name=name, description=description):
            seen = False
            for _ in range(120):
                seen = any(p["subject"] == CLIENT for p in SESSION.call("/api/rights")["pending"])
                if seen:
                    break
                time.sleep(0.5)
            browser.console.clear()
            browser.js("location.hash = '#/nodes'")
            browser.js("location.hash = '#/identities'")
            row = f"document.querySelector('[data-pending={json.dumps(CLIENT)}]')"
            shown = seen and browser.wait_for(f"!!{row}", 20)
            # #/access stays an alias to Identities.
            browser.js("location.hash = '#/access'")
            alias_ok = shown and browser.wait_for(f"!!{row}", 20)
            card = browser.js(f"({{heading: [...document.querySelectorAll('h2')].some(h => h.textContent.startsWith('Waiting for approval')),"
                              f" text: ({row}?.textContent || '').includes({json.dumps(name)}) && ({row}?.textContent || '').includes({json.dumps(description)}),"
                              f" markup: {row}?.querySelectorAll('b, img').length ?? -1, ran: window.__enrolled === 1}})") if alias_ok else {}
            shot = browser.shot(os.path.join(OUT, "app-waiting.png"))
            errors = page_errors(browser)
            ok = bool(alias_ok) and card.get("heading") and card.get("text") and card.get("markup") == 0 and not card.get("ran") and not errors
            report(ok, "waiting for approval", f"host seen={seen} card={card}" + (f"  errors: {errors}" if errors else ""), shot)
    finally:
        forget(SESSION.call)


def sign_in(browser):
    browser.goto(URL + "/", 2)
    # Where people may also hold a key, the coordinator's own form comes first: the IdP is the link beside it.
    browser.wait_for("!!document.querySelector('form input[name=password], form input[name=key]')", 20)
    if browser.js("!!document.querySelector('form input[name=key]')"):
        browser.goto(URL + "/account/login/idp?returnUrl=%2F", 2)
    on_form = browser.wait_for("!!document.querySelector('form input[name=password]')", 20)
    if on_form:
        browser.js(f"(() => {{ const f = document.querySelector('form'); f.user.value = {json.dumps(ADMIN)};"
                   f" f.password.value = {json.dumps(ADMIN + 'pwd')}; f.submit(); }})()")
    back = browser.wait_for(f"location.origin === {json.dumps(URL)} && (document.getElementById('me')?.textContent || '').includes('admin')", 30)
    who = browser.js("document.getElementById('me')?.textContent || location.href")
    shot = browser.shot(os.path.join(OUT, "sign-in.png"))
    report(on_form and back and not page_errors(browser), "sign in through the IdP", who, shot)


browser = Browser(height=1200)
try:
    sign_in(browser)
    lab_view(browser)
    coordinator_views(browser)
    cursor_marks(browser)
    brick_usage(browser)
    brick_text(browser)
    map_view(browser)
    library_page(browser)
    cursors_card(browser)
    no_designer(browser)
    waiting_card(browser)
finally:
    browser.close()
sys.exit(1 if failed else 0)
