#!/usr/bin/env python3
"""Drives `dtpipe studio` against the running lab in headless Chrome and checks what a person sees.
One screenshot per step. Not run by CI: it needs the lab up and the release binary built.

  1. Sign in to the coordinator, as the lab's designer, through the IdP's own form.
  2. Open from library: the Library pane's Pull dialog saves a pipeline as a new file of the folder, and never writes over one.
  2b. Palette: the Steps pane lists the bricks the coordinator's nodes announce (`/api/bricks`), folded by group then by node,
     each brick with its sliders when it declares parameters and its bookmark by what its node says of its cursor; the
     counts on the page agree with the catalog's. No job of the lab reads a brick that declares parameters, so no card's
     `name=value` chips are checked here.
  3. Preview a job that reads a source brick and writes a sink brick, with a transformer between: every
     step shows a badge, and the transformer's rows show in the Preview panel.
  4. Pin the transformer, then the source brick, and run up to the transformer with its ▶: the run starts
     from what the pins kept and pins nothing more. Forget pins unpins every step.
  5. Import a command line, save it, run it after confirming what it writes, and stop a long run: the
     run ends with 130 and the studio does not quit while it goes on.
  6. Publish: a job the coordinator accepts is created, a job its check refuses is shown with its
     report and is not saved.
  7. No error reached the page's console.
  8. Ctrl+C during a run: the run stops and the studio exits 130.

Usage: studio_check.py [lab-url] [dtpipe-binary] [out-dir]
       (defaults: http://127.0.0.1:5180, dist/release/dtpipe, .state/studio)
Exits 1 if any step fails. The check names no key, but the studio opens the person's own settings file (`studio.json` under the
state root, which `DTPIPE_STATE_HOME` moves) and reads the keyring when that file holds a remembered model that needs a key, and
when the page asks for the connection history (the keyring's aliases are listed for each recent coordinator or model but the
one in place). On macOS the Keychain may then hold a headless run until it is answered; with no such entry, nothing is read.
"""
import json, os, re, shutil, subprocess, sys, tempfile, time, urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cdp import Browser
from lab_session import ApiError, Session

HERE = os.path.dirname(os.path.abspath(__file__))
LAB = os.path.dirname(HERE)
URL = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5180").rstrip("/")
DTPIPE = sys.argv[2] if len(sys.argv) > 2 else os.path.join(LAB, "..", "dist", "release", "dtpipe")
OUT = sys.argv[3] if len(sys.argv) > 3 else os.path.join(LAB, ".state", "studio")
os.makedirs(OUT, exist_ok=True)
ADMIN = Session(URL)
failed = False


def report(ok, name, detail="", shot=""):
    global failed
    failed |= not ok
    print(f"{'PASS' if ok else 'FAIL'}  {name:34} {detail}  {shot}")


def click(browser, selector):
    """A real mouse click: a script's .click() is no gesture, and window.open refuses it."""
    point = browser.center(selector)
    if not point:
        raise RuntimeError(f"nothing matches {selector}")
    browser.mouse("mouseMoved", *point)
    browser.mouse("mousePressed", *point)
    browser.mouse("mouseReleased", *point)


def click_text(browser, selector, label):
    """A real click on the first element matching selector whose text is label."""
    point = browser.js(f"(() => {{ const e = [...document.querySelectorAll({json.dumps(selector)})].find(b => b.textContent.trim() === {json.dumps(label)});"
                       " if (!e) return null; e.scrollIntoView({block: 'nearest'}); const r = e.getBoundingClientRect(); return [r.left + r.width / 2, r.top + r.height / 2]; })()")
    if not point:
        seen = browser.js(f"[...document.querySelectorAll({json.dumps(selector)})].map(b => b.textContent.trim())")
        raise RuntimeError(f"no {selector} reads {label!r}; they read {seen}")
    browser.mouse("mouseMoved", *point)
    browser.mouse("mousePressed", *point)
    browser.mouse("mouseReleased", *point)


def show_side(browser, name):
    """Opens a pane of the side panel (jobs, library or steps) unless it is the one showing: its button toggles the panel shut."""
    if browser.js(f"document.getElementById('side-{name}')?.getAttribute('aria-pressed')") != "true":
        click(browser, f"#side-{name}")
    browser.wait_for(f"!document.getElementById('side-{name}-view')?.hidden", 20)


def open_job(browser, path):
    """Opens a file of the workspace from its list and waits until the page names it: the page may still hold the job it restored."""
    show_side(browser, "jobs")
    browser.wait_for(f"[...document.querySelectorAll('#jobs button.job')].some(b => b.textContent.trim() === {json.dumps(path)})", 20)
    click_text(browser, "#jobs button.job", path)
    browser.wait_for(f"document.getElementById('job-name')?.textContent.startsWith({json.dumps(path)})", 20)
    browser.wait_for("document.querySelectorAll('.dcard').length > 0", 20)


def publish_dialog(browser, pipeline_id):
    """Opens the Publish dialog, waits for its pre-publication checks to end, and names the pipeline: the submit button is then
    enabled unless a check refused the job."""
    click(browser, "#d-publish")
    browser.wait_for("!!document.getElementById('d-publish-dialog')", 30)
    browser.wait_for("!(document.querySelector('#d-publish-dialog .dialog-checks')?.textContent || '').includes('Running pre-publication')", 120)
    if not browser.js("!!document.getElementById('d-publish-id')"):  # a job pulled from the library offers to update its pipeline
        click_text(browser, "#d-publish-dialog button", "Change ID…")
    browser.js(f"(() => {{ const e = document.getElementById('d-publish-id'); e.value = {json.dumps(pipeline_id)};"
               " e.dispatchEvent(new Event('input', {bubbles: true})); })()")


def text(browser, selector):
    return browser.js(f"document.querySelector({json.dumps(selector)})?.textContent || ''") or ""


def shot(browser, name):
    return browser.shot(os.path.join(OUT, name + ".png"))


def stub_dialogs(browser, answers=()):
    """prompt() answers from a queue, then its default; confirm() says yes. A headless page would wait forever."""
    browser.js(f"window.__answers = {json.dumps(list(answers))};"
               " window.prompt = (message, fallback) => window.__answers.length ? window.__answers.shift() : fallback;"
               " window.confirm = () => true;")


def studio_api(browser, token, method, path, body=None):
    return browser.js(
        f"fetch({json.dumps(path)}, {{method: {json.dumps(method)}, headers: {{'X-Dtpipe-Studio': {json.dumps(token)}, 'Content-Type': 'application/json'}},"
        f" body: {json.dumps(json.dumps(body)) if body is not None else 'undefined'}}}).then(async r => ({{status: r.status, body: await r.text()}}))")


def sign_in(browser, address, token):
    login = studio_api(browser, token, "POST", "/api/coordinator/login", {})
    url = json.loads(login["body"])["url"]
    browser.goto(url, 2)
    form = browser.wait_for("!!document.querySelector('form input[name=password]')", 20)
    if form:
        browser.js("(() => { const f = document.querySelector('form'); f.user.value = 'labdesigner';"
                   " f.password.value = 'labdesignerpwd'; f.submit(); })()")
    browser.wait_for("location.pathname === '/callback'", 20)
    browser.goto(address, 2)
    ok = browser.wait_for("(document.getElementById('coordinator')?.textContent || '').includes('@')", 20)
    report(form and ok, "sign in to the coordinator", text(browser, "#coordinator").strip(), shot(browser, "signed-in"))


def main():
    folder = tempfile.mkdtemp(prefix="studio-check-")
    published = []
    studio = subprocess.Popen([DTPIPE, "studio", folder, "--coordinator", URL], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=folder)
    browser = None
    try:
        address = studio.stdout.readline().strip()
        token = address.split("#", 1)[1]
        browser = Browser(height=1300)
        browser.goto(address, 2)
        sign_in(browser, address, token)
        stub_dialogs(browser)

        # 2. Open from library
        target = "customers-anonymized"
        show_side(browser, "library")
        entry = f"#library li.lib-entry:has(.lib-title[title={json.dumps(target)}])"
        browser.wait_for(f"!!document.querySelector('{entry}')", 20)
        click(browser, f"{entry} .lib-actions button.primary")
        browser.wait_for("!!document.querySelector('#d-pull-submit:not([disabled])')", 20)
        click(browser, "#d-pull-submit")
        opened = browser.wait_for(f"document.getElementById('job-name')?.textContent === {json.dumps(target + '.yaml')}", 20)
        written = os.path.exists(os.path.join(folder, target + ".yaml"))
        report(opened and written, "open from library", f"{target}.yaml written={written}", shot(browser, "opened"))
        again = studio_api(browser, token, "POST", "/api/library/open", {"id": target})
        report(again["status"] == 409, "a library file is not overwritten", f"HTTP {again['status']}")

        # 2b. Palette: the bricks the studio read from the coordinator, as the Steps pane draws them
        show_side(browser, "steps")
        catalog = json.loads(studio_api(browser, token, "GET", "/api/bricks")["body"])
        bricks, nodes = catalog["bricks"], [n for n in catalog["nodes"] if any(b["node"] == n["name"] for b in catalog["bricks"])]
        browser.wait_for(f"document.querySelectorAll('#d-palette .pal-item[data-brick]').length >= {len(bricks)}", 20)
        folds = browser.js("[...document.querySelectorAll('#d-palette .pal-fold')].map(f => ({key: f.dataset.fold, open: f.getAttribute('aria-expanded') === 'true',"
                           " count: Number(f.querySelector('.hint').textContent), items: f.parentElement.querySelectorAll('.pal-item[data-brick]').length}))")
        shown = browser.js("({items: document.querySelectorAll('#d-palette .pal-item[data-brick]').length,"
                           " sliders: document.querySelectorAll('#d-palette .pal-item[data-brick] .pmark').length,"
                           " bookmarks: document.querySelectorAll('#d-palette .pal-item[data-brick] .cmark:not(.unknown)').length,"
                           " unknown: document.querySelectorAll('#d-palette .pal-item[data-brick] .cmark.unknown').length})")
        # A node of two groups is listed under each, with its bricks.
        groups = sorted({g for n in nodes for g in n.get("groups") or []})
        orphans = any(not n.get("groups") for n in nodes)
        listings = {n["name"]: max(len(n.get("groups") or []), 1) for n in nodes}
        cursor_of = lambda b: (b.get("cursorUse") or {}).get("state")
        expected = {"items": sum(listings[b["node"]] for b in bricks),
                    "sliders": sum(listings[b["node"]] for b in bricks if b.get("parameters")),
                    "bookmarks": sum(listings[b["node"]] for b in bricks if cursor_of(b) in ("keeps", "reads")),
                    "unknown": sum(listings[b["node"]] for b in bricks if cursor_of(b) not in ("keeps", "reads", "none"))}
        group_folds = [f for f in folds if f["key"].startswith("g:")]
        node_folds = [f for f in folds if f["key"].startswith("n:")]
        expected_groups = len(groups) + orphans if groups else 0
        agree = bool(bricks) and len(group_folds) == expected_groups and len(node_folds) == sum(listings.values()) \
            and all(f["open"] and f["count"] == f["items"] for f in folds) and shown == expected
        report(agree, "the palette lists the coordinator's bricks",
               f"{len(group_folds)} groups, {len(node_folds)} nodes, {shown['items']} bricks of {len(bricks)}, {shown['sliders']} with sliders, "
               f"{shown['bookmarks']} bookmarks, {shown['unknown']} unknown", shot(browser, "palette"))

        # 3. Preview: every step has rows and a badge, the transformer's rows show in the panel
        browser.wait_for("document.querySelectorAll('.dcard').length > 0", 20)
        step, source = ".dcard.kind-transform", ".dcard.kind-source"
        browser.js("document.getElementById('status').textContent = ''")
        click(browser, "#d-preview")
        browser.wait_for("/preview (done|failed)/.test(document.getElementById('status').textContent)", 120)
        done = text(browser, "#status").strip() == "preview done"
        badges = browser.js("[...document.querySelectorAll('.dcard-badge')].map(b => b.textContent).join(' | ')")
        report(done and "rows" in badges, "preview the whole job", badges, shot(browser, "preview"))
        click(browser, f"{step} .dcard-head")
        rows = browser.wait_for("document.querySelectorAll('#d-drawer table tbody tr').length > 0", 20)
        report(rows, "click a step to see its rows", "the transformer's rows are in the Preview panel", shot(browser, "card"))

        # 4. Pin the step and the source brick: ▶ starts from what the pins kept and pins nothing more
        click(browser, f"{step} [data-card-tool=pin]")
        browser.wait_for(f"document.querySelector('{step} [data-card-tool=pin]')?.getAttribute('aria-pressed') === 'true'", 20)
        click(browser, f"{source} [data-card-tool=pin]")
        browser.wait_for(f"document.querySelector('{source} [data-card-tool=pin]')?.getAttribute('aria-pressed') === 'true'", 20)
        browser.js("document.getElementById('status').textContent = ''")
        click(browser, "#d-preview")
        browser.wait_for("/preview (done|failed)/.test(document.getElementById('status').textContent)", 120)
        browser.js("document.getElementById('status').textContent = ''")
        click(browser, f"{step} [data-card-tool=play]")
        browser.wait_for("/(ran up to|failed)/.test(document.getElementById('status').textContent)", 120)
        again = text(browser, "#status").strip().startswith("ran up to")
        pins = browser.js("document.querySelectorAll('.dcard [data-card-tool=pin][aria-pressed=true]').length")
        report(again and pins == 2, "run up to a step from the pins", f"{text(browser, '#status').strip()}; {pins} pinned", shot(browser, "resumed"))
        click(browser, "#d-forget-pins")
        off = browser.wait_for("document.querySelectorAll('.dcard [data-card-tool=pin][aria-pressed=true]').length === 0", 20)
        report(off, "forget the pins", "no step is pinned")

        # 5. Import, save, run, stop
        stub_dialogs(browser)
        show_side(browser, "jobs")
        click(browser, "#new-job-trigger")
        click(browser, "#new-from-cli")
        browser.wait_for("!!document.getElementById('d-cli-command')", 20)
        browser.js("(() => { for (const [id, value] of [['d-cli-command', 'dtpipe --input generate:2000000000 --output null:'], ['d-cli-name', 'long.yaml']]) {"
                   " const e = document.getElementById(id); e.value = value; e.dispatchEvent(new Event('input', {bubbles: true})); } })()")
        browser.wait_for("!document.getElementById('d-cli-submit')?.disabled", 20)
        click(browser, "#d-cli-submit")
        imported = browser.wait_for("document.getElementById('job-name')?.textContent === 'long.yaml (new)'", 30)
        click(browser, "#d-save")
        saved = browser.wait_for("document.getElementById('job-name')?.textContent === 'long.yaml'", 30)
        report(imported and saved, "import a command line", text(browser, "#job-name"), shot(browser, "imported"))
        click(browser, "#d-run")
        confirm_shown = browser.wait_for("!!document.getElementById('d-run-confirm')", 30)
        shot(browser, "run-confirm")
        browser.js("document.getElementById('d-run-confirm').click()")  # no window.open here: a script click is enough
        running = browser.wait_for("!!document.getElementById('d-run-stop')", 30)
        if not running:
            print("run did not start; status:", text(browser, "#status"), "|", shot(browser, "run-not-started"), "| console:", browser.console[-4:])
        time.sleep(1.5)
        state_now = studio_api(browser, token, "GET", "/api/run")["body"]
        if '"running":true' not in state_now.replace(" ", ""):
            print("run state before quit:", state_now[:400])
        quit_answer = studio_api(browser, token, "POST", "/api/quit", {})
        # The tab redraws every second: ask again if the button was between two draws.
        for _ in range(10):
            try:
                browser.js("document.getElementById('d-run-stop').click()")
                break
            except RuntimeError:
                time.sleep(0.2)
        else:
            print("run state:", studio_api(browser, token, "GET", "/api/run")["body"][:300])
        stopped = browser.wait_for("(document.getElementById('d-drawer')?.textContent || '').includes('stopped')", 60)
        verdict = json.loads(studio_api(browser, token, "GET", "/api/run")["body"])
        report(confirm_shown and running and stopped and verdict["code"] == 130 and quit_answer["status"] == 409,
               "run, quit refused, stop", f"code {verdict['code']}, quit HTTP {quit_answer['status']}", shot(browser, "run-stopped"))

        # 5b. A run of a job that reads a source brick is a sample: a real output is refused (409) and the page says so
        real = open(os.path.join(LAB, "library-seed", "customers-anonymized.yaml")).read().replace(
            "output: brick:node-4/dim-customers", "output: csv:sample-refused.csv")
        with open(os.path.join(folder, "sample-refused.yaml"), "w") as f:
            f.write(real)
        browser.js("location.reload()")  # the address alone only changes the hash: the list of jobs is read again on a load
        time.sleep(2)
        stub_dialogs(browser)
        open_job(browser, "sample-refused.yaml")
        browser.js("(() => { window.__prepare = null; const f = window.fetch; window.fetch = async (...a) => { const r = await f(...a);"
                   " if (String(a[0]).includes('/api/run/prepare')) window.__prepare = r.status; return r; }; })()")
        browser.js("document.getElementById('status').textContent = ''")
        click(browser, "#d-run")
        said = browser.wait_for("(document.getElementById('status')?.textContent || '').includes('it is a sample')", 30)
        prepare = browser.js("window.__prepare")
        no_confirm = not browser.js("!!document.getElementById('d-run-confirm')")
        report(said and prepare == 409 and no_confirm and not os.path.exists(os.path.join(folder, "sample-refused.csv")),
               "a source brick with a real output is refused", f"HTTP {prepare}; {text(browser, '#status').strip()[:90]}", shot(browser, "sample-refused"))

        # 6. Publish: accepted, then refused with its report
        bad = open(os.path.join(LAB, "library-seed", "revenue-by-country.yaml")).read().replace(
            "output: brick:node-4/revenue-by-country", "output: brick:node-4/customers-mirror")
        with open(os.path.join(folder, "refused.yaml"), "w") as f:
            f.write(bad)
        browser.goto(address, 2)
        stub_dialogs(browser)
        open_job(browser, target + ".yaml")
        publish_dialog(browser, "studio-check-copy")
        published.append("studio-check-copy")
        click(browser, "#d-publish-submit")
        ok_publish = browser.wait_for("(document.getElementById('d-drawer')?.textContent || '').includes('published at')", 60)
        report(ok_publish, "publish a pipeline", text(browser, "#d-drawer")[-60:], shot(browser, "published"))
        open_job(browser, "refused.yaml")
        publish_dialog(browser, "studio-check-refused")
        if browser.js("!document.getElementById('d-publish-submit')?.disabled"):
            click(browser, "#d-publish-submit")
        refused = browser.wait_for("(document.getElementById('d-drawer')?.textContent || '').includes('was not published')", 60)
        report_text = text(browser, "#d-drawer")
        try:
            ADMIN.call("/api/library/studio-check-refused")
            written = True
        except ApiError:
            written = False
        report(refused and "node-4/customers-mirror" in report_text and not written, "publish a refused pipeline",
               f"saved={written}", shot(browser, "refused"))

        # 7. Console
        errors = [c for c in browser.console if c.startswith("EXCEPTION")]
        report(not errors, "no error in the console", f"{errors[:1]}" if errors else "none")
    finally:
        if browser:
            browser.close()
        studio.terminate()
        try:
            studio.wait(timeout=10)
        except subprocess.TimeoutExpired:
            studio.kill()
        for pid in published:
            try:
                ADMIN.call(f"/api/library/{pid}", None, "DELETE")
            except ApiError:
                pass
        shutil.rmtree(folder, ignore_errors=True)


def ctrl_c():
    """Ctrl+C during a run stops it and the studio exits 130: JobService holds its own CancelKeyPress handler."""
    import signal, urllib.request
    folder = tempfile.mkdtemp(prefix="studio-ctrlc-")
    with open(os.path.join(folder, "long.yaml"), "w") as f:
        f.write('main:\n  input: "generate:2000000000"\n  output: "null:"\n')
    # A job started in the background has SIGINT ignored, and the child inherits that: the studio would never see the Ctrl+C.
    proc = subprocess.Popen([DTPIPE, "studio", folder], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=folder,
                            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
    try:
        address = proc.stdout.readline().strip()
        base, token = address.split("#")[0].rstrip("/"), address.split("#")[1]

        def call(method, path, body=None):
            req = urllib.request.Request(base + path, json.dumps(body).encode() if body is not None else None,
                                         {"X-Dtpipe-Studio": token, "Content-Type": "application/json"}, method=method)
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read() or b"{}")

        digest = call("POST", "/api/run/prepare", {"path": "long.yaml", "hash": call("GET", "/api/job?path=long.yaml")["hash"]})["digest"]
        call("POST", "/api/run", {"path": "long.yaml", "hash": call("GET", "/api/job?path=long.yaml")["hash"], "digest": digest})
        time.sleep(2.5)
        running = call("GET", "/api/run").get("running")
        proc.send_signal(signal.SIGINT)
        try:
            code = proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            code = None
        report(running and code == 130, "Ctrl+C during a run", f"running={running}, exit code {code}")
    finally:
        if proc.poll() is None:
            proc.kill()
        shutil.rmtree(folder, ignore_errors=True)


main()
ctrl_c()
sys.exit(1 if failed else 0)
