#!/usr/bin/env python3
"""End-to-end check of the lab: every pipeline, distributed, against its monolithic witness.

Eight passes by default and four more, named. The Lab view's: each pipelines/*.yaml with its catalog layout, deployed and run one
after the other. The library's: each library pipeline planned automatically, then all of them deployed at once and their runs queued together, as the page does: runs
that share a data node must never be in flight together. A pipeline that appends to a SQLite table is then published and launched twice.
The rights': the embedded IDP, people's sessions and the studio's bearer tokens, the flow matrix refusing a plan and then, edited under a deployed
pipeline and, edited under a deployed pipeline, a transfer at run time; a host of another identity that announces itself is placed
no fragment of other nodes and speaks for no run it was not placed on; a data plane client of another identity is never announced;
a disabled identity is refused and its host drops its data plane client, then takes a run once enabled; every edit is undone.
The faults': a run cancelled while a fully wired fragment's child has nothing to write, whose
verdict must come within the grace period.
The bricks': on strict nodes, a fragment whose branch is not a brick the plan names by id is refused by the node at once and
leaves nothing deployed; the same wiring built from the bricks by id deploys, relays included. The studio's routes give
the catalog, what a job's branches are and a brick's Arrow sample. A library job names its bricks by reference, and the
witness runs it with the text its nodes declare (tools/lab_bricks.py).
The cursor's: an incremental pipeline (a source brick that filters with `${{cursor://|0}}`, a sink brick that follows `order_id`) run
four times: the second run reads only the orders added since; a launch beside a run is refused by name; a run that fails advances nothing;
a reset starts again from the default. The coordinator keeps the cursor, read through /api/library/{id}/cursors.
The drift's: a source that moves under a brick whose declaration stands still, with library pipelines, which alone are observed and
held. A lost column turns `/health/pipelines` critical and refuses the launch, or, when it goes after the brick was observed, fails the
run with the cause `contract-drift`; an added one and an emptied table stay `ok`; a new JSONL key fails one run, named in the node's log, then passes; a brick
that hides columns lets no hidden value out of its node and is held to nothing. Each case makes its own source (what the probe bricks of
node-1 read) and leaves the source, the library and the warehouse as it found them, its failure included.
The sandbox': on sandbox nodes any reader or writer is accepted, but a join or a processor on a data
node is refused all the same: a data node only reads and writes. Runs on disjoint data nodes are in
flight together, the runner they share notwithstanding.
The lab and sandbox passes need sandbox nodes and every other pass strict ones: `lab.sh smoke`
switches the node hosts between them.
For every pipeline of the first two:
  1. the witness: the unsplit job run by dtpipe alone, writing a separate warehouse file;
  2. the lab: the distributed run, through the coordinator;
  3. the verdict: outcome Succeeded, every edge's two row counts equal, and the job's
     `# lab-check:` query returning the same row on both warehouses, or, where the check names one
     (`iceberg:<table> | <query>`), on that table of both lakes.

The replicas': node-4 carried by two hosts (LAB_REPLICAS=node-4=2), played only when named: a run names the replica
it ran on; a replica that stops says so, is gone at once and removes its directory; one that is cut is listed disconnected,
then lost once its grace has run out, and the next run goes to the other; a replica announcing another declaration of a brick is passed over for a plan made from
the first one, and when none is left the run is refused, until the pipeline is deployed again. Local lab only.
The keys': played only when named, on a coordinator that exchanges keys (its metadata's dtpipe_auth names `key`: Coordinator:PublicUrl,
over HTTPS or with Coordinator:Auth:AllowHttpKeys, which the stack sets: `lab.sh stack smoke keys`): a node verified by a key gets its token from the
coordinator and its announcement is taken; a person verified by a key reads /api/me with hers; revoking each key refuses the next
exchange, cuts the node's connection and turns the person's token away at the next request; both identities are removed.
The restart's: the stack's coordinator ended and started again (`lab.sh stack restart-check [restore]`, which gives the command in
LAB_COORDINATOR_RESTART), played only when named: what the coordinator kept comes back as it was, on whichever store it runs: a rights
edit, an armed pipeline, a journaled run, the ids that follow, and a session cookie that is not signed in again.
The e2e's: the sealed stack's data plane (`LAB_STACK_E2E=1 lab.sh stack up`, then `lab.sh stack smoke e2e`), played only when named: every
replica, the runner's too, announces encrypted-psk under one key id and /api/nodes never carries the key; a pipeline's plan and its run say
encrypted-psk at both ends of each edge; a throwaway host of node-4's identity with no key is listed beside the sealed replica, which takes the run;
once no sealed replica of node-4 is left the plan and the arming refuse the edge, with the coordinator's own sentence, and keep nothing. The
host in the clear is stopped and node-4 started again. The deployment's required protection is the coordinator's setting, which the stack does
not change: its floor is not played.
Usage: smoke.py <lab-url> <dtpipe> <state-dir> [lab|library|rights|faults|bricks|cursor|drift|sandbox|replicas|restart|keys|e2e] [pipeline-id-substring ...]
A leading pass name runs that pass alone.
Against the compose stack (`lab.sh stack smoke`, LAB_TARGET=stack) the state directory is `.stack/`: the
witness reads the databases the nodes seeded there and the lake through the proxy, the library is the coordinator's own directory, its
log is the container's, and the enrollment check's host is a throwaway container of the stack's `node` image.
Exits 0 when every selected pipeline passes, 1 otherwise. Standard library only.
"""
import base64, contextlib, csv, glob, io, itertools, json, os, re, signal, sqlite3, subprocess, sys, time, urllib.error, urllib.parse, urllib.request, uuid
from datetime import datetime

URL, DTPIPE, STATE = sys.argv[1].rstrip("/"), sys.argv[2], sys.argv[3]
PASSES = {"lab", "library", "rights", "faults", "bricks", "cursor", "drift", "sandbox", "replicas", "restart", "keys", "e2e"}
ONLY = sys.argv[4] if len(sys.argv) > 4 and sys.argv[4] in PASSES else None
SELECTED = sys.argv[5:] if ONLY else sys.argv[4:]
RUN_TIMEOUT = 180
LAB_DIR = os.path.dirname(os.path.abspath(__file__))
STACK = os.environ.get("LAB_TARGET") == "stack"


# /api serves people: smoke signs in as the lab's admin, through the IdP, as a browser would.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools"))
import campaign_security as sec  # noqa: E402
from enroll_host import UnknownHost  # noqa: E402
from lab_bricks import expand, references  # noqa: E402
from lab_session import ApiError, Session, studio_tokens  # noqa: E402
SESSION = Session(URL, timeout=RUN_TIMEOUT)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def call(path, body=None, method=None):
    return SESSION.call(path, body, method)


def bearer(token, path, body=None, method="GET", csrf=True, headers=None):
    """(status, body bytes, headers) of one call with a person's bearer token, as dtpipe studio makes it."""
    sent = {"Authorization": "Bearer " + token, "Content-Type": "application/json", **(headers or {})}
    if csrf:
        sent["X-Dtpipe-Csrf"] = "1"
    req = urllib.request.Request(URL + path, None if body is None else json.dumps(body).encode(), sent, method=method)
    try:
        with urllib.request.build_opener(_NoRedirect).open(req, timeout=60) as r:
            return r.status, r.read(), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read(), e.headers


def service_log(name):
    """Everything a service has logged so far: its file on the local lab, its container's output on the stack."""
    if STACK:
        out = subprocess.run(["docker", "compose", "-f", os.path.join(LAB_DIR, "compose.yaml"), "logs", "--no-color", name],
                             capture_output=True, text=True, check=True)
        return out.stdout
    with open(os.path.join(STATE, "logs", f"{name}.log"), errors="replace") as f:
        return f.read()


def coordinator_log():
    """The log of the coordinator that serves: LAB_COORDINATOR_SERVICE names it once the stack's standby took over."""
    return service_log(os.environ.get("LAB_COORDINATOR_SERVICE", "coordinator"))


def until(predicate, timeout, what):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.3)
    raise RuntimeError(f"timed out waiting for {what}")


NO_DATA_PLANE_CLIENT = "it announced no data plane client"


def deploy_library(pipeline, timeout=30):
    """Deploys a library pipeline. A replica that has just reconnected is online before it announces its data plane client, and
    /api/nodes does not tell the two apart, so a refusal that says a replica announced no client is tried again until the
    timeout and then raised as it was last given. Any other refusal is raised at once."""
    deadline = time.time() + timeout
    while True:
        try:
            return call(f"/api/library/{pipeline}/deploy", {})
        except ApiError as e:
            if NO_DATA_PLANE_CLIENT not in str(e) or time.time() >= deadline:
                raise
            time.sleep(0.3)


def query(connection, sql):
    out = subprocess.run([DTPIPE, "--input", connection, "--query", sql, "--output", "csv:-", "--no-stats"],
                         capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError(f"query on {connection} failed: {out.stderr.strip().splitlines()[-1:]}")
    return list(csv.reader(io.StringIO(out.stdout)))


def duck_run(database, sql):
    out = subprocess.run([DTPIPE, "-i", f"duck:{database}", "--duck-init", sql, "--query", "SELECT 1 AS x", "-o", "csv:-", "--no-stats"],
                         capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError(f"{sql}: {out.stderr.strip().splitlines()[-1:]}")


def check_of(yaml):
    for line in yaml.splitlines():
        if not line.startswith("#"):
            break
        text = line.lstrip("#").strip()
        if text.startswith("lab-check:"):
            return text[len("lab-check:"):].strip()
    return None


def seeded_databases():
    """Every node database as seed.sh wrote it on this machine, by variable: what the witness reads.
    The node files say where; the coordinator never knows."""
    databases = {}
    for name in sorted(os.listdir(os.path.join(LAB_DIR, "nodes"))):
        with open(os.path.join(LAB_DIR, "nodes", name)) as f:
            node = json.load(f)
        for d in node.get("datasets", []):
            databases[d["variable"]] = os.path.join(STATE, node["name"], d["file"])
        for setting in node.get("settings", []):
            databases[setting["variable"]] = ""
    return databases


def lake_of(databases):
    """The variables that reach the lake node-4 writes: its directory, or on the stack its catalog, as the
    proxy names it for this machine (compose.yaml). The catalog hands out the keys of its store."""
    lake = {v: value for v, value in databases.items() if v.startswith("LAB_LAKE")}
    if STACK:
        port = urllib.parse.urlsplit(URL).port
        suffix = f":{port}" if port else ""
        lake.update(LAB_LAKE=f"http://lake.localtest.me{suffix}/catalog", LAB_LAKE_WAREHOUSE="lakehouse",
                    LAB_LAKE_OAUTH_URI=f"http://idp.localtest.me{suffix}/connect/token",
                    LAB_LAKE_CREDENTIAL="lake-client:lake-client-lab-secret")
    return lake


class Context:
    def __init__(self):
        self.databases = seeded_databases()
        self.warehouse = next(v for v in self.databases if "WAREHOUSE" in v)
        self.witness_db = os.path.join(STATE, "witness", "warehouse.duckdb")
        self.lake = lake_of(self.databases)
        self.witness_lake = {**dict.fromkeys(self.lake, ""), "LAB_LAKE": os.path.join(STATE, "witness", "lake")}
        os.makedirs(os.path.dirname(self.witness_db), exist_ok=True)

    def witness(self, name, yaml):
        """The same job, unsplit, on this machine; only the warehouse and the lake differ. Returns its check query."""
        check = check_of(yaml)
        if not check:
            raise RuntimeError("no `# lab-check:` query in the job header")
        yaml = expand(yaml)  # the engine never reads brick:, and the witness has no coordinator: the owners' own declarations
        env = {**os.environ, **self.databases, **self.witness_lake}
        env[self.warehouse] = self.witness_db
        job = os.path.join(STATE, "witness", name + ".yaml")
        with open(job, "w") as f:
            f.write(yaml)
        out = subprocess.run([DTPIPE, "--job", job, "--no-stats"], capture_output=True, text=True, env=env)
        if out.returncode != 0:
            raise RuntimeError(f"witness failed: {out.stderr.strip().splitlines()[-3:]}")
        return check

    def verdict(self, final, check):
        if final["state"] != "succeeded":
            raise RuntimeError(f"{final['runId']} {final['state']}: {final.get('refusal') or final.get('description')}")
        bad = [e for e in final["result"]["edgeCounts"] if e["sent"] is None or e["sent"] != e["received"]]
        if bad:
            raise RuntimeError(f"edge counts disagree: {bad}")
        expected = self.read(check, self.witness_db, self.witness_lake)
        actual = self.read(check, self.databases[self.warehouse], self.lake)
        if expected != actual:
            raise RuntimeError(f"check differs\n    witness: {expected}\n    lab:     {actual}")
        rows = sum(e["received"] for e in final["result"]["edgeCounts"])
        return rows, actual[1]

    @staticmethod
    def read(check, warehouse, lake):
        """What a check answers: on a warehouse, or on the table of a lake it names, whose last part is its name in the query."""
        if not check.startswith("iceberg:"):
            return query(f"duck:{warehouse}", check)
        table, sql = check.split(" | ", 1)
        name = table.rsplit(".", 1)[-1]
        out = subprocess.run(
            [DTPIPE, "-i", table, "--iceberg-catalog", lake["LAB_LAKE"], "--iceberg-warehouse", lake["LAB_LAKE_WAREHOUSE"],
             "--iceberg-oauth-uri", lake["LAB_LAKE_OAUTH_URI"], "--iceberg-credential", lake["LAB_LAKE_CREDENTIAL"], "--alias", name,
             "--from", name, "--sql", sql, "-o", "csv:-", "--no-stats"], capture_output=True, text=True)
        if out.returncode != 0:
            raise RuntimeError(f"query on {table} failed: {out.stderr.strip().splitlines()[-3:]}")
        return list(csv.reader(io.StringIO(out.stdout)))


def selected(name):
    return not SELECTED or any(s in name for s in SELECTED)


def catalog_pass(ctx):
    failures = 0
    for entry in call("/api/pipelines"):
        if not selected(entry["id"]):
            continue
        started = time.time()
        try:
            check = ctx.witness(entry["id"], entry["yaml"])
            body = {"pipelineId": entry["id"], "yaml": entry["yaml"], "placement": entry["placement"]}
            plan = call("/api/deploy", body)
            run = call("/api/runs", {"pipelineId": plan["pipelineId"]})
            final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, f"{run['runId']} to finish")
            rows, row = ctx.verdict(final, check)
            print(f"PASS  lab      {entry['id']:28} {len(plan['fragments'])} fragments, {len(plan['edges'])} edges, "
                  f"{rows:,} rows crossed  {row}  ({time.time() - started:.1f}s)")
        except Exception as e:
            failures += 1
            print(f"FAIL  lab      {entry['id']:28} {e}")
    return failures


def library_pass(ctx):
    failures = 0
    queued = []
    for entry in call("/api/library"):
        pid = entry["id"]
        if not selected(pid):
            continue
        try:
            doc = call(f"/api/library/{pid}")
            if check_of(doc["yaml"]) == "none":
                continue  # `# lab-check: none`: a witness cannot run an incremental job, which needs the file that holds its cursor
            check = ctx.witness("library-" + pid, doc["yaml"])
            # Arming checks and pins the bricks a seed references; the plan a launch makes is read once they are pinned.
            call(f"/api/library/{pid}/deploy", {})
            plan = call(f"/api/library/{pid}/plan")["plan"]
            queued.append((pid, plan, check))
        except Exception as e:
            failures += 1
            print(f"FAIL  library  {pid:28} {e}")

    # Every run queued at once: runs that share a data node start one at a time, in the order they came.
    runs = [(pid, plan, check, call("/api/runs", {"pipelineId": pid})) for pid, plan, check in queued]
    # The warehouse is one DuckDB file, locked by whichever run writes it: judge once all are over.
    finals = {}
    for pid, _, _, run in runs:
        try:
            finals[pid] = until(lambda: _finished(run["runId"]), RUN_TIMEOUT * len(runs), f"{run['runId']} to finish")
        except Exception as e:
            finals[pid] = e
    for pid, plan, check, run in runs:
        try:
            if isinstance(finals[pid], Exception):
                raise finals[pid]
            rows, row = ctx.verdict(finals[pid], check)
            placed = ", ".join(sorted({f["node"] for f in plan["fragments"]}))
            print(f"PASS  library  {pid:28} {len(plan['fragments'])} fragments on {placed}, {len(plan['edges'])} edges, "
                  f"{rows:,} rows crossed  {row}")
        except Exception as e:
            failures += 1
            print(f"FAIL  library  {pid:28} {e}")

    try:
        print(f"PASS  library  {'a shared node, in turn':28} {shared_in_turn(runs, finals)}")
    except Exception as e:
        failures += 1
        print(f"FAIL  library  {'a shared node, in turn':28} {e}")

    try:
        print(f"PASS  library  {'a studio publishes':28} {studio_publishes([pid for pid, _, _ in queued])}")
    except Exception as e:
        failures += 1
        print(f"FAIL  library  {'a studio publishes':28} {e}")

    try:
        print(f"PASS  library  {'a table appended to twice':28} {appends_twice(ctx.databases['LAB_APPEND_DB'])}")
    except Exception as e:
        failures += 1
        print(f"FAIL  library  {'a table appended to twice':28} {e}")
    return failures


def appends_twice(database):
    """The first run of an Append makes its table, and SQLite keeps no type of a date, a boolean or a decimal: the second publication
    and the second launch are judged on that table. A launch takes what was last read of a brick under the same contract, so the
    second job hands the sink one column less, under a contract nothing has read yet."""
    pid, mark = "smoke-append", "m" + uuid.uuid4().hex[:10]

    def drop():
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            db.execute("DROP TABLE IF EXISTS smoke_append")

    def play(extra):
        call(f"/api/library/{pid}", {"yaml": "# Append probe\ncustomers:\n  input: brick:node-1/customers\n"
             "typed:\n  from: customers\n  provider-options:\n    sql:\n      query: >-\n"
             "        SELECT customer_id AS id, CAST(signup_date AS DATE) AS day, country = 'FR' AS french,\n"
             f"        CAST(customer_id / 4.0 AS DECIMAL(10,2)) AS {mark}{extra}\n        FROM customers WHERE customer_id <= 100\n"
             "load:\n  from: typed\n  output: brick:node-4/append-probe\n", "message": "smoke: append"}, "PUT")
        deploy_library(pid)
        run = call("/api/runs", {"pipelineId": pid})["runId"]
        final = until(lambda: _finished(run), RUN_TIMEOUT, f"{run} to finish")
        if final["state"] != "succeeded":
            raise RuntimeError(f"{run} {final['state']}: {final.get('refusal') or final.get('reason') or final.get('description')}")

    drop()  # what a play that was killed left
    try:
        play(", 'x' AS extra")
        play("")
        with contextlib.closing(sqlite3.connect(database)) as db:
            rows, ids, alike = db.execute(
                f"SELECT sum(n), count(*), sum(n = 2) FROM (SELECT count(*) AS n FROM smoke_append GROUP BY id, day, french, {mark})").fetchone()
        if (rows, ids, alike) != (200, 100, 100):
            raise RuntimeError(f"{rows} rows for {ids} customers, {alike} of them written twice alike: 200, 100 and 100 expected")
        return "a date, a boolean and a decimal: published and launched again on the table the first run made, 200 rows"
    finally:
        undeploy(pid)
        try:
            call(f"/api/library/{pid}", None, "DELETE")
        except ApiError:
            pass
        drop()


def studio_publishes(deployed):
    """dtpipe studio publishes with a person's bearer token and says which version it read: a new id only
    while absent, a replacement only of the job's commit it names (412 otherwise, with the commit in
    place). Publishing over a deployed pipeline says the deployment still runs the version before; the
    text is then put back as it was, and the deployment is the current version again."""
    token = studio_tokens(URL, "labdesigner")["access_token"]

    def publish(pid, yaml, **headers):
        status, body, _ = bearer(token, f"/api/library/{pid}", {"yaml": yaml, "message": "smoke: studio"}, "PUT", headers=headers)
        return status, json.loads(body or b"null")

    pid = "smoke-studio-publish"
    # A source brick into a sink brick: a branch that names no brick runs on the runner, which reads and writes its
    # arrow: edges and nothing else, so the designer's check refuses a job of plain endpoints before anything is saved.
    job = ("# Studio publication\ncustomers:\n  input: brick:node-1/customers\n"
           "mirror:\n  from: customers\n  output: brick:node-4/customers-mirror\n")
    try:
        status, first = publish(pid, job, **{"If-None-Match": "*"})
        if status != 200:
            raise RuntimeError(f"creation -> {status} {first}")
        status, again = publish(pid, job, **{"If-None-Match": "*"})
        status_stale, stale = publish(pid, job + "# b\n", **{"If-Match": '"0000000"'})
        if (status, again["commit"], status_stale, stale["commit"]) != (412, first["commit"], 412, first["commit"]):
            raise RuntimeError(f"created again -> {status} {again}; stale If-Match -> {status_stale} {stale}")
        status, replaced = publish(pid, job + "# b\n", **{"If-Match": f'"{first["commit"]}"'})
        if status != 200 or replaced["commit"] == first["commit"]:
            raise RuntimeError(f"replacing the version read -> {status} {replaced}")
    finally:
        try:
            call(f"/api/library/{pid}", None, "DELETE")
        except ApiError:
            pass

    if not deployed:
        raise RuntimeError("no library pipeline was deployed: the deployed message is not checked")
    target = deployed[0]
    original = call(f"/api/library/{target}")["yaml"]
    status, changed = publish(target, original + "# published from a studio\n")
    status_back, back = publish(target, original)
    if status != 200 or not changed["deployed"]:
        raise RuntimeError(f"publishing over {target} -> {status} {changed}: deployed expected")
    if status_back != 200 or back["deployed"]:
        raise RuntimeError(f"putting {target} back -> {status_back} {back}: the deployment is the current version again")
    return (f"created only while absent, replaced only at the commit read (412 otherwise); over {target}: "
            "deployed, then the current version again once put back")


def data_nodes(plan):
    """The nodes a run holds: its fragments' nodes, runners excepted."""
    runners = {n["name"] for n in call("/api/nodes") if n["role"] == "Runner"}
    return {f["node"] for f in plan["fragments"]} - runners


def instant(text):
    """A timestamp as the coordinator writes it. Its fraction of a second loses its trailing zeros, and
    `fromisoformat` of Python 3.9 reads only three or six digits: pad it to six."""
    return datetime.fromisoformat(re.sub(r"\.(\d+)", lambda m: "." + m.group(1)[:6].ljust(6, "0"), text))


def span(final):
    return instant(final["startedAt"]), instant(final["finishedAt"])


def overlap(a, b):
    (a0, a1), (b0, b1) = span(a), span(b)
    return a0 < b1 and b0 < a1


def shared_in_turn(runs, finals):
    """Runs that share a data node never overlap: each starts once the one before it has finished."""
    if len(runs) < 2:
        return "one run selected, nothing to compare"
    pairs = []
    for (pa, plan_a, _, _), (pb, plan_b, _, _) in itertools.combinations(runs, 2):
        shared = data_nodes(plan_a) & data_nodes(plan_b)
        if not shared:
            continue
        a, b = finals[pa], finals[pb]
        if isinstance(a, Exception) or isinstance(b, Exception):
            raise RuntimeError(f"{pa} or {pb} did not finish")
        if overlap(a, b):
            raise RuntimeError(f"{pa} and {pb} share {', '.join(sorted(shared))} but were in flight together: {span(a)} {span(b)}")
        pairs.append(f"{pa}/{pb}")
    if not pairs:
        raise RuntimeError("no two runs share a data node: the check proves nothing")
    return f"{len(pairs)} pairs sharing a data node, none in flight together"


def token(issuer, client_id, secret):
    form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": client_id, "client_secret": secret}).encode()
    try:
        answer = json.loads(urllib.request.urlopen(urllib.request.Request(issuer.rstrip("/") + "/connect/token", form), timeout=20).read())
    except urllib.error.HTTPError as e:
        return None, e.code
    payload = answer["access_token"].split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))), 200


def rights_pass():
    failures = 0
    rights = call("/api/rights")
    matrix = rights["matrix"]
    revoked = {g: [t for t in targets if not (g == "crm" and t == "runner")] for g, targets in matrix.items()}

    def check(name, test):
        nonlocal failures
        started = time.time()
        try:
            detail = test()
            print(f"PASS  rights   {name:28} {detail}  ({time.time() - started:.1f}s)")
        except Exception as e:
            failures += 1
            print(f"FAIL  rights   {name:28} {e}")

    def idp():
        # The IdP says who: the token names node-1 and grants no group. The coordinator says what:
        # node-1 belongs to crm because its identity does.
        issuer = rights["idp"]["issuer"]
        _, refused = token(issuer, "node-1", "not-the-secret")
        claims, _ = token(issuer, "node-1", "node-1-lab-secret")
        if refused == 200 or not claims or claims.get("sub") != "node-1" or "transportr:group:" in str(claims.get("scope", "")):
            raise RuntimeError(f"wrong secret -> {refused}, claims {claims}")
        groups = next((n["groups"] for n in call("/api/nodes") if n["name"] == "node-1"), None)
        if groups != ["crm"]:
            raise RuntimeError(f"node-1 is in groups {groups!r}, its identity says crm")
        return f"wrong secret refused ({refused}); node-1's token names it and grants nothing, the coordinator puts it in crm"

    def matrix_plan():
        try:
            call("/api/rights/matrix", {"matrix": revoked}, "PUT")
            plan = call("/api/library/customers-anonymized/plan")["plan"]
            if plan["deployable"] or "crm -> runner" not in (plan.get("flowRejection") or ""):
                raise RuntimeError(f"plan not refused: {plan.get('flowRejection')}")
            return "crm -> runner revoked: plan refused"
        finally:
            call("/api/rights/matrix", {"matrix": matrix}, "PUT")

    def matrix_runtime():
        # Deployed under the full matrix, then run with crm -> runner revoked: the hub refuses the transfer.
        call("/api/library/revenue-by-country/deploy", {})
        try:
            call("/api/rights/matrix", {"matrix": revoked}, "PUT")
            refused = call("/api/runs", {"pipelineId": "revenue-by-country"})
            refused = until(lambda: _finished(refused["runId"]), RUN_TIMEOUT, "the refused run")
        finally:
            call("/api/rights/matrix", {"matrix": matrix}, "PUT")
        ok = call("/api/runs", {"pipelineId": "revenue-by-country"})
        ok = until(lambda: _finished(ok["runId"]), RUN_TIMEOUT, "the run after restoring")
        if refused["state"] == "succeeded" or ok["state"] != "succeeded":
            raise RuntimeError(f"revoked -> {refused['state']}, restored -> {ok['state']}")
        return f"revoked at run time -> {refused['state']}; restored -> {ok['state']}"

    def stranger_token():
        node = json.load(open(os.path.join(LAB_DIR, "nodes", "node-2.json")))
        status, access = sec.token_for(rights["idp"]["issuer"], node["clientId"], node["secret"])
        if not access:
            raise RuntimeError(f"no token for node-2 (HTTP {status})")
        return access

    def announce_as_a_replica_of_node_2(access, origin):
        # A host of node-2's identity that is none of node-2's replicas: it announces what node-2 announces (the node shows
        # its most recently arrived replica, so an announcement of its own would show on the catalog), under an instance
        # of its own.
        view = next(n for n in call("/api/nodes") if n["name"] == "node-2")
        kinds, roles = {"Source": 0, "Sink": 1}, {"Data": 0, "Runner": 1}
        hub = sec.LongPollingHub(URL, sec.LAB_HUB, access).open()
        answer = hub.invoke("Announce", {
            "name": view["name"], "description": view["description"], "datasets": view["datasets"], "role": roles[view["role"]],
            "bricks": [{**b, "kind": kinds[b["kind"]]} for b in view["bricks"]], "capabilities": view["capabilities"],
            "dtpipeVersion": view["dtpipeVersion"], "instanceId": str(uuid.uuid4()), "origin": origin})
        if "error" in answer:
            hub.close()
            raise RuntimeError(f"the announcement was refused, so the check proves nothing: {answer['error']}")
        return hub

    def exited_forged(hub, run_id, fragment):
        answer = hub.invoke("Exited", {"runId": run_id, "fragment": fragment, "exitCode": 1, "origin": "Local",
                                       "firstFault": "a report forged by a stranger", "rowCounts": {}})
        return answer.get("result", answer.get("error"))

    def foreign_replica():
        # A host of another identity (node-2's) announces itself and keeps its connection for the whole run of a pipeline
        # of node-1 and node-4. A run is placed on the replicas of its fragments' own nodes: the stranger is never launched,
        # and the run succeeds on the legitimate nodes.
        access = stranger_token()
        pipeline = "customers-mirror"
        hub = None
        try:
            call(f"/api/library/{pipeline}/deploy", {})
            hub = announce_as_a_replica_of_node_2(access, "smoke:foreign-replica")
            run = call("/api/runs", {"pipelineId": pipeline})
            final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run beside a stranger's replica")
            if final["state"] != "succeeded":
                raise RuntimeError(f"a stranger announced as node-2 -> {final['state']}: {final.get('refusal') or final.get('description')}")
            if any(m.get("type") == 1 and m.get("target") == "Launch" for m in hub.messages):
                raise RuntimeError("the stranger was launched a fragment of another node")
            # A closed long-polling connection answers nothing: this one held for the whole run.
            if "error" in hub.invoke("Leave"):
                raise RuntimeError("the stranger's connection did not hold for the whole run")
        finally:
            if hub is not None:
                hub.close()
            undeploy(pipeline)
        return "a host of node-2's identity held its connection for the whole run: the run on node-1 and node-4 succeeded, nothing launched on it"

    def foreign_report():
        # The same host, while a slow run of node-4's fragment is in flight, reports that the fragment exited with a local
        # fault. It is not the replica the run placed the fragment on and it cannot know the launch's token: the coordinator
        # answers that it did not admit the report, and the run ends on what the real fragments say. Which of the two rules
        # refused it is the unit tests' to show.
        access = stranger_token()
        with open(os.path.join(LAB_DIR, "library-seed", "sensor-stream.yaml")) as f:
            yaml = expand(f.read())
        placement = {"readings": "node-1", "enrich": "runner-1", "customers": "node-1", "load": "node-4"}
        pipeline = "smoke-foreign-report"
        hub = None
        try:
            call("/api/deploy", {"pipelineId": pipeline, "yaml": yaml, "placement": placement,
                                   "bricks": {"readings": "sensor-feed", "customers": "customer-countries", "load": "sensor-readings"}})
            fragment = f"{pipeline}@node-4"
            hub = announce_as_a_replica_of_node_2(access, "smoke:foreign-report")
            run = call("/api/runs", {"pipelineId": pipeline})
            until(lambda: any(r["runId"] == run["runId"] and r["state"] == "running" for r in call("/api/runs/queue")), 60, "the run to start")
            time.sleep(3)
            answered = exited_forged(hub, run["runId"], fragment)
            final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run beside a forged report")
            if answered != "NotAdmitted":
                raise RuntimeError(f"the forged report was answered {answered!r}, not NotAdmitted")
            if final["state"] != "succeeded":
                raise RuntimeError(f"a stranger reported {fragment} exited -> {final['state']}: {final.get('refusal') or final.get('description')}")
            if "error" in hub.invoke("Leave"):
                raise RuntimeError("the stranger's connection did not hold for the whole run")
        finally:
            if hub is not None:
                hub.close()
            undeploy(pipeline)
        return f"node-2's host reported {fragment} exited with a local fault in the middle of a run: NotAdmitted, and the verdict stayed the real fragments' (succeeded)"

    def stolen_data_plane_client():
        # A host announces the TransportR client of another identity. The client is registered under node-2's subject; the
        # host connects as node-1: its announcement is refused, so it is never one of node-1's replicas, and no transfer of
        # node-2's reaches it.
        access = stranger_token()
        client = str(uuid.uuid4())
        node1 = json.load(open(os.path.join(LAB_DIR, "nodes", "node-1.json")))
        status, thief = sec.token_for(rights["idp"]["issuer"], node1["clientId"], node1["secret"])
        if not thief:
            raise RuntimeError(f"no token for node-1 (HTTP {status})")
        owner = sec.ClientRegistration(URL, access, client)
        claimant = None
        try:
            if not owner.registered():
                raise RuntimeError(f"node-2's client registered nothing (HTTP {owner.status}), so the check proves nothing")
            claimant = sec.LongPollingHub(URL, sec.LAB_HUB, thief).open()
            try:
                claimant.invoke("Announce", {"name": "node-1", "description": "", "datasets": [], "role": 0, "bricks": [],
                                             "instanceId": str(uuid.uuid4()), "origin": "smoke:stolen-client", "dataPlaneClientId": client})
            except RuntimeError:
                pass  # the coordinator closes the connection of a refused announcement before it answers
            time.sleep(1)
            replicas = next(n["replicas"] for n in call("/api/nodes") if n["name"] == "node-1")
            if any(r["origin"] == "smoke:stolen-client" for r in replicas):
                raise RuntimeError("a host announcing node-2's data plane client became a replica of node-1")
        finally:
            if claimant is not None:
                claimant.close()
            owner.close()
        return "node-1's token announcing a client registered under node-2's subject: refused, no replica of node-1"

    def several_groups():
        # A node in several groups sends to another only if every group of the sender may send to every group of
        # the receiver. runner-1 joins `audit`: crm -> runner then needs crm -> audit, and runner -> warehouse needs
        # audit -> warehouse too. Each is added in turn, in the plan and then at run time; the identity, the
        # matrix and the deployment are restored.
        runner = next(i for i in call("/api/rights")["identities"] if i["clientId"] == "runner-1")

        def put_identity(groups):
            call("/api/rights/identities/runner-1", {"clientId": "runner-1", "name": runner["name"], "description": runner["description"],
                                                    "groups": groups, "enabled": True}, "PUT")
            call("/api/rights/identities/runner-1/reconnect", {})
            until(lambda: next((n["groups"] == sorted(groups) and n["online"] for n in call("/api/nodes") if n["name"] == "runner-1"), False),
                  60, f"runner-1 online in {groups}")

        def plan():
            return call("/api/library/customers-anonymized/plan")["plan"]

        def allowing(*edges):
            edited = {g: list(t) for g, t in matrix.items()}
            for sender, receiver in edges:
                edited.setdefault(sender, []).append(receiver)
            call("/api/rights/matrix", {"matrix": edited}, "PUT")

        try:
            for deployment in call("/api/deployments"):
                call(f"/api/deployments/{deployment['pipelineId']}", None, "DELETE")
            put_identity(["runner", "audit"])
            # Nothing was saved of the plan: the next plan names the groups the rights give runner-1 now, with no
            # redistribution, and the matrix judges it under them.
            refused = plan()
            held = [sorted(f["groups"]) for f in refused["fragments"] if f["node"] == "runner-1"]
            if held != [["audit", "runner"]]:
                raise RuntimeError(f"runner-1 holds runner+audit now, and the plan names {held}")
            if refused["deployable"] or "audit" not in (refused.get("flowRejection") or ""):
                raise RuntimeError(f"runner+audit with no matrix entry for audit: {refused.get('flowRejection')}")
            allowing(("crm", "audit"))
            half = plan()
            if half["deployable"] or "audit+runner -> warehouse" not in (half.get("flowRejection") or ""):
                raise RuntimeError(f"crm -> audit alone must still refuse audit+runner -> warehouse: {half.get('flowRejection')}")
            allowing(("crm", "audit"), ("audit", "warehouse"))
            if not plan()["deployable"]:
                raise RuntimeError(f"every group allowed, still refused: {plan().get('flowRejection')}")
            # The hub enforces the same rule on every transfer: deployed and run with both groups allowed it
            # succeeds; with audit -> warehouse revoked under the deployment, the transfer is refused.
            call("/api/library/customers-anonymized/deploy", {})
            run = call("/api/runs", {"pipelineId": "customers-anonymized"})
            allowed = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run with every group allowed")
            allowing(("crm", "audit"))
            run = call("/api/runs", {"pipelineId": "customers-anonymized"})
            refused = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run with audit -> warehouse revoked")
            if allowed["state"] != "succeeded" or refused["state"] == "succeeded":
                raise RuntimeError(f"every group allowed -> {allowed['state']}, audit -> warehouse revoked -> {refused['state']}")
        finally:
            call("/api/rights/matrix", {"matrix": matrix}, "PUT")
            for deployment in call("/api/deployments"):
                call(f"/api/deployments/{deployment['pipelineId']}", None, "DELETE")
            put_identity(runner["groups"])
        return "runner-1 in runner+audit: refused until crm -> audit and audit -> warehouse are both allowed; the run succeeds, and fails once audit -> warehouse is revoked"

    def enrollment():
        # A host whose token the rights do not know waits for an administrator: it proposes a name, which
        # authorises nothing. It is not a node, and no name it proposes (here node-2's) takes anyone's place.
        # Accepted under another name and a group, it comes online as what the rights say.
        def waiting():
            return next((p for p in call("/api/rights")["pending"] if p["subject"] == "node-enroll"), None)

        def node(name):
            return next((n for n in call("/api/nodes") if n["name"] == name), None)
        try:
            with UnknownHost(STATE, rights["idp"]["issuer"], URL, DTPIPE, STACK):
                pending = until(waiting, 60, "the unknown host to wait for approval")
                if pending["proposedName"] != "node-2" or "node-enroll" in {i["clientId"] for i in call("/api/rights")["identities"]}:
                    raise RuntimeError(f"pending {pending}")
                node2 = node("node-2")
                if not node2 or not node2["online"] or node2["groups"] != ["sales"]:
                    raise RuntimeError(f"node-2 after the proposal: {node2}")
                if node("enrolled-node"):
                    raise RuntimeError("a host waiting for approval is listed as a node")
                call("/api/rights/pending/node-enroll/accept", {"name": "enrolled-node", "groups": ["crm"]})
                until(lambda: (node("enrolled-node") or {}).get("online"), 60, "the accepted host to come online")
                enrolled = node("enrolled-node")
                if enrolled["groups"] != ["crm"] or waiting() or (node("node-2") or {}).get("groups") != ["sales"]:
                    raise RuntimeError(f"enrolled {enrolled}, still waiting {waiting()}, node-2 {node('node-2')}")
        finally:
            if "node-enroll" in {i["clientId"] for i in call("/api/rights")["identities"]}:
                call("/api/rights/identities/node-enroll", None, "DELETE")
        until(lambda: node("enrolled-node") is None, 30, "the removed identity's node to leave the inventory")
        return "node-enroll proposing node-2: waits, node-2 untouched; accepted as enrolled-node in crm: online; removed: gone"

    def disabled():
        # The coordinator decides what an identity may do: disabling it drops its host's connection with no
        # reconnect asked for, node-3 is then refused when it connects again, whatever token the IdP still
        # issues it, and its host drops the data plane client the hub would otherwise keep with the groups it
        # had; enabled again, it comes back on its own, and a run through it succeeds.
        def update(enabled):
            node3 = next(i for i in call("/api/rights")["identities"] if i["clientId"] == "node-3")
            call("/api/rights/identities/node-3", {"clientId": "node-3", "name": node3["name"], "description": node3["description"],
                                                  "groups": node3["groups"], "enabled": enabled}, "PUT")

        def online():
            return next((n["online"] for n in call("/api/nodes") if n["name"] == "node-3"), False)

        seen, seen_host = len(coordinator_log()), len(service_log("node-3"))
        try:
            update(False)

            def refused():
                return "Announcement of node-3 refused: 'node-3' is disabled" in coordinator_log()[seen:]
            until(refused, 30, "node-3's refusal while disabled")

            def dropped():
                return "dropping its data plane client" in service_log("node-3")[seen_host:]
            until(dropped, 30, "node-3's host dropping its data plane client")
            if online():
                raise RuntimeError("node-3 is online while its identity is disabled")
        finally:
            update(True)
        until(online, 30, "node-3 back online once enabled")
        pipeline = "revenue-by-country"
        deploy_library(pipeline)
        try:
            run = call("/api/runs", {"pipelineId": pipeline})
            final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run through node-3, enabled again")
        finally:
            undeploy(pipeline)
        if final["state"] != "succeeded":
            raise RuntimeError(f"a run through node-3 once enabled again -> {final['state']}: {final.get('refusal') or final.get('description')}")
        return "disabled: node-3 refused when it connects again, its host dropped its data plane client; enabled: back online, and a run through it succeeded"

    def roles():
        # A person's rights are the coordinator's configuration: labreader reads, labdesigner also
        # changes pipelines, labadmin also the rights; anyone else holds nothing. A change needs the
        # CSRF header; a service's token opens no page and no /api route; an anonymous call is told
        # 401, never sent to the IdP. A page refuses with a way out: a reader is offered to sign out of
        # the Lab view, and a person with no role is signed out here and at the IdP, so the next
        # sign-in can be someone else.
        def status(fn):
            try:
                fn()
                return 200
            except ApiError as e:
                return e.status

        def raw(path, headers=None, data=None, method=None):
            req = urllib.request.Request(URL + path, data, headers or {}, method=method)
            opener = urllib.request.build_opener(_NoRedirect)
            try:
                return opener.open(req, timeout=20).status
            except urllib.error.HTTPError as e:
                return e.code

        reader, designer, nobody = Session(URL, "labreader"), Session(URL, "labdesigner"), Session(URL, "toto")

        def navigate(session, path):
            """Where a browser opening path ends, redirects followed: (url, status, body)."""
            try:
                with session._opener.open(URL + path, timeout=30) as r:
                    return r.geturl(), r.status, r.read().decode(errors="replace")
            except urllib.error.HTTPError as e:
                return e.geturl(), e.code, e.read().decode(errors="replace")

        def lab_refusal():
            _, code, body = navigate(reader, "/lab/")
            return code, 'href="/account/logout"' in body

        def signed_out():
            # Ends on the denied page, without the session, and the IdP asks for a password again.
            url, code, _ = navigate(nobody, "/")
            _, me, _ = navigate(nobody, "/api/me")
            again, _, _ = navigate(nobody, "/")
            if again.startswith(URL + "/account/login"):  # the coordinator's key form: the IdP is the link beside it
                again, _, _ = navigate(nobody, "/account/login/idp?returnUrl=/")
            return urllib.parse.urlparse(url).path, code, me, "/account/login" in again and not again.startswith(URL)
        policy = call("/api/rights")["matrix"]
        expected = {
            "reader GET /api/library": (status(lambda: reader.call("/api/library")), 200),
            "reader PUT /api/rights/matrix": (status(lambda: reader.call("/api/rights/matrix", {"matrix": policy}, "PUT")), 403),
            "reader GET /api/library/{id}/plan": (status(lambda: reader.call("/api/library/customers-mirror/plan")), 200),
            "reader POST /api/library/{id}/deploy": (status(lambda: reader.call("/api/library/customers-mirror/deploy", {})), 403),
            "designer PUT /api/rights/matrix": (status(lambda: designer.call("/api/rights/matrix", {"matrix": policy}, "PUT")), 403),
            "designer GET /api/pipelines (lab mode)": (status(lambda: designer.call("/api/pipelines")), 403),
            "no role GET /api/nodes": (status(lambda: nobody.call("/api/nodes")), 403),
            "no role GET /api/me": (status(lambda: nobody.call("/api/me")), 200),
            "reader opens the Lab view": (lab_refusal(), (403, True)),
            "no role opens a page": (signed_out(), ("/account/denied", 200, 401, True)),
            "anonymous GET /api/nodes": (raw("/api/nodes"), 401),
            "anonymous GET /": (raw("/"), 302),
            "service token GET /api/nodes": (raw("/api/nodes", {"Authorization": "Bearer " + service_token()}), 401),
            "anonymous node channel": (raw("/node-channel/negotiate?negotiateVersion=1", method="POST", data=b""), 401),
            "admin POST without CSRF header": (raw_session("/api/runs/cancel", b"{}"), 403),
            # A person's session never reaches the data plane: only a service's token opens it.
            "admin session on the node channel": (raw_session("/node-channel/negotiate?negotiateVersion=1", b""), 401),
            "admin session on TransportR's control plane": (raw_session(sec.events_path(uuid.uuid4()), None, "GET", {"Accept": "text/event-stream"}), 401),
            "admin session on a stream": (raw_session(f"{sec.DATA_PLANE_PREFIX}/api/stream/{STREAM}/send", b""), 401),
            "anonymous stream": (raw(f"{sec.DATA_PLANE_PREFIX}/api/stream/{STREAM}/send", data=b"", method="POST"), 401),
        }
        wrong = {k: v for k, v in expected.items() if v[0] != v[1]}
        if wrong:
            raise RuntimeError("; ".join(f"{k}: {got} (expected {want})" for k, (got, want) in wrong.items()))
        return f"{len(expected)} access rules hold: reader, designer, admin, no role, anonymous, service token, CSRF, data plane"

    STREAM = "00000000-0000-0000-0000-000000000000"

    def service_token():
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": "node-1", "client_secret": "node-1-lab-secret"}).encode()
        return json.loads(urllib.request.urlopen(urllib.request.Request(rights["idp"]["issuer"] + "/connect/token", form), timeout=20).read())["access_token"]

    def raw_session(path, data, method="POST", headers=None):
        req = urllib.request.Request(URL + path, data, {"Content-Type": "application/json", **(headers or {})}, method=method)
        try:
            return SESSION._opener.open(req, timeout=20).status
        except urllib.error.HTTPError as e:
            return e.code

    def studio():
        # dtpipe studio signs a person in through its own public client and calls /api with their
        # bearer token: the roles are the same configuration's, a change still needs the CSRF header,
        # and the token reaches no part of the data plane.
        designer = studio_tokens(URL, "labdesigner")["access_token"]
        reader = studio_tokens(URL, "labreader")["access_token"]
        me = bearer(designer, "/api/me")
        me = (me[0], json.loads(me[1]) if me[0] == 200 else None)
        save = {"yaml": "a:\n  input: x\n", "message": "smoke: refused"}
        expected = {
            "designer bearer GET /api/me": ((me[0], (me[1] or {}).get("roles")), (200, ["designer", "reader"])),
            "reader bearer PUT /api/library": (bearer(reader, "/api/library/smoke-refused", save, "PUT")[0], 403),
            "designer bearer PUT without CSRF": (bearer(designer, "/api/library/smoke-refused", save, "PUT", csrf=False)[0], 403),
            "service token GET /api/me": (bearer(service_token(), "/api/me")[0], 401),
            "designer bearer on the node channel": (bearer(designer, "/node-channel/negotiate?negotiateVersion=1", {}, "POST")[0], 401),
            "designer bearer on TransportR's control plane": (sec.events_status(URL, designer, uuid.uuid4()), 401),
        }
        wrong = {k: v for k, v in expected.items() if v[0] != v[1]}
        if wrong:
            raise RuntimeError("; ".join(f"{k}: {got} (expected {want})" for k, (got, want) in wrong.items()))
        if any(p["subject"] in ("labdesigner", "labreader") for p in call("/api/rights")["pending"]):
            raise RuntimeError("a person's token was taken for a host waiting for approval")
        return f"{len(expected)} rules hold for the studio's bearer: roles, CSRF, no service on /api, no person on the data plane"

    def status():
        # `lab.sh status` reads the coordinator's node table: every node the API lists is on a line with its groups and replicas.
        command = [os.path.join(LAB_DIR, "lab.sh")] + (["stack"] if STACK else []) + ["status"]
        shown = subprocess.run(command, capture_output=True, text=True, timeout=120)
        if shown.returncode != 0:
            raise RuntimeError(f"{' '.join(command)} -> {shown.returncode}: {shown.stderr[-300:]}")
        nodes = call("/api/nodes")
        for n in nodes:
            line = next((l for l in shown.stdout.splitlines() if l.split()[:1] == [n["name"]] and " replicas " in l), None)
            connected = sum(1 for r in n["replicas"] if r["connected"])
            expected = f"{'online ' if n['online'] else 'offline'} {'+'.join(n['groups'])}"
            if line is None or expected not in line or f"replicas {connected}/{len(n['replicas'])}" not in line:
                raise RuntimeError(f"{n['name']}: expected '{expected}' with {connected}/{len(n['replicas'])} replicas, status says {line!r}")
        return f"{len(nodes)} nodes, each with its groups and replicas on a line of `lab.sh status`"

    check("identity provider", idp)
    check("lab.sh status", status)
    check("roles and sessions", roles)
    check("studio bearer", studio)
    check("enrollment", enrollment)
    check("identity, disabled", disabled)
    check("flow matrix, plan", matrix_plan)
    check("flow matrix, run time", matrix_runtime)
    check("a foreign replica", foreign_replica)
    check("a foreign report", foreign_report)
    check("a stolen data plane client", stolen_data_plane_client)
    check("flow matrix, several groups", several_groups)
    return failures


LIBRARY_SEED = os.path.join(os.path.dirname(os.path.abspath(__file__)), "library-seed")

# One source brick feeding a sink brick on another node and, through a runner step, a second sink brick:
# the source's node relays the same branch onto two edges.
RELAY_JOB = expand("""customers:
  input: brick:node-1/customers
mirror:
  from: customers
  output: brick:node-4/customers-mirror
copy:
  from: customers
  transformers:
  - type: project
    options:
      drop: first_name
dim:
  from: copy
  output: brick:node-4/dim-customers
""")
RELAY_PLACEMENT = {"customers": "node-1", "mirror": "node-4", "copy": "runner-1", "dim": "node-4"}
RELAY_BRICKS = {"customers": "customers", "mirror": "customers-mirror", "dim": "dim-customers"}


def left_behind(prefix):
    """What a refused deployment left: a deployment is the coordinator's and a refused one is not kept, and no replica runs
    anything the refusal started."""
    kept = [f["name"] for d in call("/api/deployments") for f in d["fragments"] if f["name"].startswith(prefix)]
    running = [f"{n['name']}/{r['id']}" for n in call("/api/nodes") for r in n["replicas"] if r["runs"]]
    return kept + running


def undeploy(pipeline):
    try:
        call(f"/api/deployments/{pipeline}", method="DELETE")
    except RuntimeError:
        pass


def refused(pipeline, yaml, placement, alias, node, why):
    """A deployment through the Lab view's own path (a job, a placement) that `node` must refuse at
    once, naming `alias` and saying `why`, and that leaves nothing deployed."""
    started = time.time()
    try:
        call("/api/deploy", {"pipelineId": pipeline, "yaml": yaml, "placement": placement})
    except RuntimeError as e:
        elapsed = time.time() - started
        said = str(e)
        if f"refused by {node}" not in said or f"'{alias}'" not in said or why not in said:
            raise RuntimeError(f"refused, but not by {node} naming '{alias}' ({why}): {said}")
        if elapsed > 15:
            raise RuntimeError(f"refused after {elapsed:.1f}s, so by the registration timeout rather than by the node: {said}")
        # The other hosts undeploy what did register as they get to the command.
        try:
            until(lambda: not left_behind(pipeline + "@"), 10, "the undeploy")
        except RuntimeError:
            raise RuntimeError(f"refused, but still deployed: {', '.join(left_behind(pipeline + '@'))}") from None
        return f"{node} refused '{alias}' in {elapsed:.1f}s, nothing left deployed"
    finally:
        undeploy(pipeline)
    raise RuntimeError("the deployment was accepted")


def planned_refusal(pipeline, yaml, placement, alias, why, bricks=None):
    """A deployment through the Lab view's own path to strict nodes. A data node runs only the bricks its owner
    declared, by id (`bricks`: the id each alias is composed from), so a branch that is none is refused by the planner,
    naming `alias` and saying `why`, before anything is sent to a node, and nothing of that deployment exists."""
    try:
        call("/api/deploy", {"pipelineId": pipeline, "yaml": yaml, "placement": placement, "bricks": bricks})
    except RuntimeError as e:
        said = str(e)
        if "This plan cannot be deployed" not in said or f"'{alias}'" not in said or why not in said:
            raise RuntimeError(f"refused, but not by the planner naming '{alias}' ({why}): {said}")
        if left_behind(pipeline + "@"):
            raise RuntimeError(f"refused, but still deployed: {', '.join(left_behind(pipeline + '@'))}")
        return f"the planner refused '{alias}' before any node was asked, nothing deployed"
    finally:
        undeploy(pipeline)
    raise RuntimeError("the deployment was accepted")


def accepted(pipeline, yaml, placement, bricks=None):
    try:
        return call("/api/deploy", {"pipelineId": pipeline, "yaml": yaml, "placement": placement, "bricks": bricks})
    finally:
        undeploy(pipeline)


def checker(name, counter):
    def check(label, test):
        started = time.time()
        try:
            detail = test()
            print(f"PASS  {name:8} {label:28} {detail}  ({time.time() - started:.1f}s)")
        except Exception as e:
            counter[0] += 1
            print(f"FAIL  {name:8} {label:28} {e}")
    return check


def mirror_jobs():
    """customers-mirror as the engine sees it (the text of the bricks it references), then the same text reading
    other columns and writing another table."""
    mirror = expand(open(os.path.join(LIBRARY_SEED, "customers-mirror.yaml")).read())
    narrower = mirror.replace("SELECT customer_id, first_name, last_name, email, city, country, signup_date FROM customers",
                              "SELECT customer_id, email FROM customers")
    elsewhere = mirror.replace('"table": "customers_mirror"', '"table": "customers_elsewhere"')
    if narrower == mirror or elsewhere == mirror:
        raise RuntimeError("the bricks of library-seed/customers-mirror.yaml no longer have the query and table this pass alters")
    return mirror, narrower, elsewhere


def monitor_token():
    """The token of the lab's supervisor, whose identity is added when the rights predate the seed (a stack keeps its rights across restarts)."""
    rights = call("/api/rights")
    if not any(i["clientId"] == "monitor-1" for i in rights["identities"]):
        call("/api/rights/identities", {"clientId": "monitor-1", "description": "Supervisor", "kind": "monitor"})
    status, monitor = sec.token_for(rights["idp"]["issuer"], "monitor-1", "monitor-1-lab-secret")
    if status != 200:
        raise RuntimeError(f"the IdP gave no token to monitor-1: {status}")
    return monitor


MIRROR_PLACEMENT = {"customers": "node-1", "mirror": "node-4"}
MIRROR_BRICKS = {"customers": "customers", "mirror": "customers-mirror"}


def bricks_pass():
    """On strict nodes a fragment is run only if each branch is one of the node's bricks, which the node
    composes by id from its own declarations. Deployed through the Lab view's own path (a job and a
    placement), anything else is refused by the planner, before any node is asked, and nothing of that
    deployment stays behind."""
    failures = [0]
    check = checker("bricks", failures)
    mirror, narrower, elsewhere = mirror_jobs()

    def strict():
        loose = [n["name"] for n in call("/api/nodes") if "raw-fragments" in n["capabilities"]]
        if loose:
            raise RuntimeError(f"still in sandbox mode: {', '.join(loose)}")
        return "every node host announces itself strict"

    def no_brick():
        # A file the node's owner never offered: the sink is a declared brick, so only the read is refused.
        job = mirror.replace("sqlite:${{LAB_CRM_DB}}", "csv:/etc/hosts")
        if job == mirror:
            raise RuntimeError("the customers brick no longer reads sqlite:${{LAB_CRM_DB}}")
        return planned_refusal("bricks-probe", job, MIRROR_PLACEMENT, "customers", "not one of this node's bricks")

    def named_by_id():
        # A brick is the id its node declares: the bricks are accepted when the plan names them, and the same text, said as text, is
        # none, whether it is the declared one or a narrower read or another table of the same brick.
        accepted("bricks-probe", mirror, MIRROR_PLACEMENT, MIRROR_BRICKS)
        detail = planned_refusal("bricks-probe", mirror, MIRROR_PLACEMENT, "customers", "not one of this node's bricks")
        planned_refusal("bricks-probe", narrower, MIRROR_PLACEMENT, "customers", "not one of this node's bricks")
        planned_refusal("bricks-probe", elsewhere, MIRROR_PLACEMENT, "mirror", "not one of this node's bricks")
        return "the bricks named by id deploy; as text, the declared one, a narrower read and another table are refused: " + detail

    def relays():
        plan = accepted("bricks-relay", RELAY_JOB, RELAY_PLACEMENT, RELAY_BRICKS)
        relays_on_source = next(f["yaml"] for f in plan["fragments"] if f["node"] == "node-1").count("__to__")
        if relays_on_source < 2:
            raise RuntimeError(f"node-1 relays onto {relays_on_source} edge(s), expected 2")
        return f"a source brick feeding two nodes: {relays_on_source} relays on node-1, every branch accepted"

    check("strict nodes", strict)
    check("a read that is no brick", no_brick)
    def library_save_check():
        # Every save into the library is checked, the studio's and the pages' alike. The server opens no node
        # database and runs no dtpipe: each source brick's node sends one row, a runner dry-runs the job over
        # them, and each sink brick's node judges its own target. Each seed, sent as its file holds it under a
        # probe id, is accepted.
        token = studio_tokens(URL, "labdesigner")["access_token"]
        names = sorted(n for n in os.listdir(LIBRARY_SEED) if n.endswith(".yaml"))
        for name in names:
            pid = "smoke-seed-" + name[:-len(".yaml")]
            status, body, _ = bearer(token, f"/api/library/{pid}", {"yaml": open(os.path.join(LIBRARY_SEED, name)).read(),
                                                                   "message": "smoke: a seed as written"}, "PUT")
            try:
                if status != 200:
                    raise RuntimeError(f"{name}: HTTP {status} {body[:300]!r}")
            finally:
                try:
                    call(f"/api/library/{pid}", None, "DELETE")
                except ApiError:
                    pass
        return f"{len(names)} library pipelines accepted as written"

    def sink_refuses():
        yaml = open(os.path.join(LIBRARY_SEED, "revenue-by-country.yaml")).read()
        wrong = yaml.replace("output: brick:node-4/revenue-by-country", "output: brick:node-4/customers-mirror")
        if wrong == yaml:
            raise RuntimeError("library-seed/revenue-by-country.yaml no longer writes brick:node-4/revenue-by-country")
        token = studio_tokens(URL, "labdesigner")["access_token"]
        pid = "smoke-refused-probe"
        status, body, _ = bearer(token, f"/api/library/{pid}", {"yaml": wrong, "message": "smoke: refused"}, "PUT")
        answer = json.loads(body or b"null") or {}
        if status != 422 or "node-4/customers-mirror" not in (answer.get("report") or ""):
            raise RuntimeError(f"node-4 should refuse the save: {status} {body[:400]!r}")
        try:
            call(f"/api/library/{pid}")
        except ApiError as e:
            if e.status != 404:
                raise
        else:
            raise RuntimeError("a refused save was written into the library")
        return "node-4 refuses revenue rows for customers_mirror: 422, and nothing is saved"

    def binding_modes():
        # The check pins what it saw of each brick, by the nodes' own reads: a source's contract is the one its sample produced
        # (dtpipe's `contract-save`), a sink's the one the runner's dry-run hands it. A binding is pinned by a save and by a bindings
        # save alike, in every mode; the bindings sent without a mode keep the library's.
        token = studio_tokens(URL, "labdesigner")["access_token"]
        yaml = open(os.path.join(LIBRARY_SEED, "customers-mirror.yaml")).read()
        # A reference names its node and its brick; a request still names a node for each entry, and the job's reference wins.
        seeded = {a: {"node": key.split("/")[0]} for a, key in references(yaml).items()}
        pid = "smoke-modes-probe"

        def pinned(binding):
            pin = binding.get("pin") or {}
            return pin.get("version") and pin.get("hash") and f'"hash": "{pin["hash"]}"' in (pin.get("contract") or "")

        wanted = {a: {**b, "mode": "compatible"} for a, b in seeded.items()}
        try:
            status, body, _ = bearer(token, f"/api/library/{pid}", {"yaml": yaml, "message": "smoke: modes", "bindings": wanted}, "PUT")
            if status != 200:
                raise RuntimeError(f"a save in mode compatible: HTTP {status} {body[:300]!r}")
            held = json.loads(bearer(token, f"/api/library/{pid}")[1])
            for alias, binding in held["bindings"].items():
                if binding["mode"] != "compatible" or not pinned(binding):
                    raise RuntimeError(f"'{alias}' was not pinned with its contract: {binding}")
            if any(p["cause"] == "unchecked" for p in held["bindingProblems"]):
                raise RuntimeError(f"a pinned binding is still unchecked: {held['bindingProblems']}")
            # A save that names no mode keeps the library's, as a studio's does.
            plain = {a: {"node": b["node"]} for a, b in seeded.items()}
            status, body, _ = bearer(token, f"/api/library/{pid}", {"yaml": yaml, "message": "smoke: no mode", "bindings": plain}, "PUT")
            again = json.loads(bearer(token, f"/api/library/{pid}")[1])
            if status != 200 or any(b["mode"] != "compatible" for b in again["bindings"].values()):
                raise RuntimeError(f"a save with no mode changed the modes: {status} {again['bindings']}")
            loose = {a: {**b, "mode": "tolerant"} for a, b in seeded.items()}
            status, body, _ = bearer(token, f"/api/library/{pid}/bindings", {"bindings": loose, "message": "smoke: tolerant"}, "PUT")
            tolerant = json.loads(bearer(token, f"/api/library/{pid}")[1])
            if status != 200 or any(b["mode"] != "tolerant" or not pinned(b) for b in tolerant["bindings"].values()):
                raise RuntimeError(f"tolerant bindings: {status} {tolerant['bindings']}")
            exact = {a: {**b, "mode": "strict"} for a, b in seeded.items()}
            status, body, _ = bearer(token, f"/api/library/{pid}/bindings", {"bindings": exact, "message": "smoke: strict"}, "PUT")
            strict = json.loads(bearer(token, f"/api/library/{pid}")[1])
            if status != 200 or any(b["mode"] != "strict" or not pinned(b) for b in strict["bindings"].values()):
                raise RuntimeError(f"strict bindings: {status} {strict['bindings']}")
        finally:
            try:
                call(f"/api/library/{pid}", None, "DELETE")
            except ApiError:
                pass
        return "a save pins each brick's contract from the node's own read; no mode keeps the mode; every mode keeps the version and the contract"

    def health():
        # A supervisor reads /health with a service token whose identity the rights grant the kind monitor, and nothing else: the
        # health of the pipelines and the runs, among them one the launcher of the case starts. The identities are added here when the
        # rights predate the seed (a stack keeps its rights across restarts); the IdP clients are in idp-clients.json. The pipeline is
        # armed for the check and undone after it.
        pid = "customers-mirror"
        monitor = monitor_token()
        identities = call("/api/rights")["identities"]
        mine = next((i for i in identities if i["clientId"] == "launcher-1"), None)
        if mine is None:
            call("/api/rights/identities", {"clientId": "launcher-1", "description": "Scheduler", "kind": "launcher", "pipelines": [pid]})
        elif pid not in mine["pipelines"]:
            call("/api/rights/identities/launcher-1", {"pipelines": [*mine["pipelines"], pid]}, "PUT")
        issuer = call("/api/rights")["idp"]["issuer"]
        status_node, node = sec.token_for(issuer, "node-1", "node-1-lab-secret")
        status_launcher, launcher = sec.token_for(issuer, "launcher-1", "launcher-1-lab-secret")
        if status_node != 200 or status_launcher != 200:
            raise RuntimeError(f"the IdP gave no token: node {status_node}, launcher {status_launcher}")

        def read(path, token=monitor):
            code, body, _ = bearer(token, path, csrf=False)
            return code, (json.loads(body) if code == 200 else body[:200])

        call(f"/api/library/{pid}/deploy", {})
        try:
            # The first read asks the nodes what the bricks produce, and answers a warning until they have said it.
            for _ in range(60):
                code, report = read("/health/pipelines")
                armed = next((p for p in report["pipelines"] if p["id"] == pid), None) if code == 200 else None
                if armed is None or not any(c["code"] == "verdict-pending" for c in armed["causes"]):
                    break
                time.sleep(1)
            if armed is None or armed["status"] != "ok":
                raise RuntimeError(f"/health/pipelines {code}: {report if armed is None else (armed['status'], [c['code'] for c in armed['causes']])}")
            code_one, one = read(f"/health/pipelines/{pid}")
            if code_one != 200 or one["pipelines"][0]["status"] != "ok" or len(one["pipelines"][0]["fragments"]) < 2:
                raise RuntimeError(f"/health/pipelines/{pid} {code_one}: {one}")
            pages = call("/api/health")
            if next(p for p in pages["pipelines"] if p["id"] == pid)["status"] != "ok":
                raise RuntimeError(f"/api/health disagrees with /health: {pages}")
            # The launcher starts a run and the monitor reads it, on the list and by its id, as a projection that names the run's
            # parts and none of the launcher's, the key's, the values' or the replicas'.
            code_start, raw_start, _ = bearer(launcher, "/service/runs", {"pipelineId": pid}, "POST", csrf=False)
            if code_start != 202:
                raise RuntimeError(f"the launcher started no run: {code_start} {raw_start[:200]!r}")
            run_id = json.loads(raw_start)["runId"]
            final = until(lambda: (lambda r: r[1] if r[0] == 200 and r[1]["state"] in ("succeeded", "failed", "refused", "error", "cancelled") else None)(
                read(f"/health/runs/{run_id}")), RUN_TIMEOUT, f"{run_id} to finish on /health/runs")
            forbidden = {"launchedBy", "idempotencyKey", "parameters", "cursors", "replicas", "result"}
            edges = final.get("edgeCounts") or []
            if final["state"] != "succeeded" or forbidden & set(final) or len(final["plan"]["fragments"]) < 2 or not edges \
                    or any(e["sent"] is None or e["sent"] != e["received"] for e in edges) or any(r["exitCode"] != 0 for r in final["reports"]):
                raise RuntimeError(f"/health/runs/{run_id}: {final}")
            code_list, raw_list, headers = bearer(monitor, f"/health/runs?pipeline={pid}", csrf=False)
            listed = json.loads(raw_list) if code_list == 200 else []
            if code_list != 200 or run_id not in [r["runId"] for r in listed] or int(headers.get("X-Total-Count", -1)) < len(listed):
                raise RuntimeError(f"/health/runs?pipeline={pid}: {code_list} {raw_list[:200]!r} total {headers.get('X-Total-Count')}")
            tokens = {"monitor": monitor, "node": node, "launcher": launcher, "forged": "not-a-token"}
            expected = {
                ("/api/me", "monitor"): 401, ("/api/health", "monitor"): 401, ("/api/runs", "monitor"): 401,
                ("/health/pipelines", "node"): 403, ("/health/pipelines", "forged"): 401,
                ("/health/runs", "node"): 403, ("/health/runs", "launcher"): 403, ("/health/runs", "forged"): 401,
                (f"/health/runs/{run_id}", "launcher"): 403, ("/health/runs?state=paused", "monitor"): 400,
            }
            got = {k: bearer(tokens[k[1]], k[0], csrf=False)[0] for k in expected}
            if got != expected:
                raise RuntimeError(f"a monitor reaches /api, a node or a launcher /health, a forgery /health: {got}")
        finally:
            try:
                call(f"/api/deployments/{pid}", None, "DELETE")
            except ApiError:
                pass
        code_gone, gone = read(f"/health/pipelines/{pid}")
        cause = gone["pipelines"][0]["causes"][0]["code"] if code_gone == 200 else None
        if code_gone != 200 or gone["status"] != "critical" or cause != "not-armed":
            raise RuntimeError(f"a pipeline no longer armed: {code_gone} {gone}")
        return f"armed {pid}: ok, {len(one['pipelines'][0]['fragments'])} fragments; the monitor reaches /health alone and reads {run_id}, started by launcher-1, without its launcher, key or values; undeployed: critical, not armed"

    def launch():
        # A scheduler starts a run with a service token whose identity the rights grant the kind launcher, for the pipelines the
        # identity lists, and nothing else. The identity is created here, or its list completed, when the rights predate the seed
        # (a stack keeps its rights across restarts); the IdP client is in idp-clients.json.
        pid = "customers-mirror"
        mine = next((i for i in call("/api/rights")["identities"] if i["clientId"] == "launcher-1"), None)
        if mine is None:
            call("/api/rights/identities", {"clientId": "launcher-1", "description": "Scheduler", "kind": "launcher", "pipelines": [pid]})
        elif pid not in mine["pipelines"]:
            call("/api/rights/identities/launcher-1", {"pipelines": [*mine["pipelines"], pid]}, "PUT")
        issuer = call("/api/rights")["idp"]["issuer"]
        tokens = {}
        for client in ("launcher-1", "monitor-1", "node-1"):
            status, tokens[client] = sec.token_for(issuer, client, f"{client}-lab-secret")
            if status != 200:
                raise RuntimeError(f"the IdP gave no token to {client}: {status}")
        key = "smoke-" + uuid.uuid4().hex[:12]

        def service(path, client="launcher-1", body=None, key=None):
            code, raw, _ = bearer(tokens[client], path, body, "POST" if body is not None else "GET", csrf=False,
                                  headers={"Idempotency-Key": key} if key else None)
            return code, (json.loads(raw) if raw[:1] in (b"{", b"[") else raw[:200])

        call(f"/api/library/{pid}/deploy", {})
        try:
            code, first = service("/service/runs", body={"pipelineId": pid}, key=key)
            code_again, again = service("/service/runs", body={"pipelineId": pid}, key=key)
            if (code, code_again) != (202, 200) or again["runId"] != first["runId"]:
                raise RuntimeError(f"one key, two requests: {code} {first}, {code_again} {again}")
            # Behind the first run on the same data nodes, a second one of the launcher waits and is cancelled by it (the cancellation of a
            # waiting run is complete when the call answers); a run a person started is not the launcher's to cancel.
            code_b, second = service("/service/runs", body={"pipelineId": pid}, key=key + "-b")
            third = call("/api/runs", {"pipelineId": pid})
            code_cancel, cancelled = service(f"/service/runs/{second['runId']}/cancel", body={})
            code_foreign, _ = service(f"/service/runs/{third['runId']}/cancel", body={})
            call("/api/runs/cancel", {"runId": third["runId"]})
            if (code_b, code_cancel, code_foreign) != (202, 202, 404) or cancelled["state"] != "cancelled":
                raise RuntimeError(f"cancel: queued {code_b}, own {code_cancel} {cancelled}, a person's {code_foreign}")
            final = until(lambda: (lambda r: r if r[1].get("state") in ("succeeded", "failed", "refused", "error", "cancelled") else None)(
                service(f"/service/runs/{first['runId']}")), RUN_TIMEOUT, f"{first['runId']} to finish")[1]
            if final["state"] != "succeeded" or final["launchedBy"] != "launcher-1":
                raise RuntimeError(f"the launched run: {final}")
            code_over, over = service(f"/service/runs/{first['runId']}/cancel", body={})
            if code_over != 200 or over["state"] != "succeeded":
                raise RuntimeError(f"cancelling a run that is over: {code_over} {over}")
            journaled = [r for r in call("/api/runs") if r.get("idempotencyKey") == key]
            if [(r["runId"], r["launchedBy"]) for r in journaled] != [(first["runId"], "launcher-1")]:
                raise RuntimeError(f"the journal holds {[(r['runId'], r.get('launchedBy')) for r in journaled]} for one key")
            expected = {
                ("POST", "/service/runs", "launcher-1", "revenue-by-country"): 403,
                ("POST", "/service/runs", "monitor-1", pid): 403,
                ("POST", "/service/runs", "node-1", pid): 403,
                ("GET", "/service/runs/" + first["runId"], "monitor-1", None): 403,
                ("POST", "/service/runs/" + first["runId"] + "/cancel", "monitor-1", None): 403,
                ("GET", "/health/pipelines", "launcher-1", None): 403,
                ("GET", "/api/me", "launcher-1", None): 401,
                ("GET", "/api/runs", "launcher-1", None): 401,
            }
            got = {k: bearer(tokens[k[2]], k[1], {"pipelineId": k[3]} if k[0] == "POST" and k[3] else {} if k[0] == "POST" else None, k[0], csrf=False)[0] for k in expected}
            if got != expected:
                raise RuntimeError(f"a launcher reaches only its own routes, and only its pipelines: {got}")
        finally:
            undeploy(pid)
        # Undeployed, the pipeline is refused (409), and a retry of the key that ran still answers that run.
        code_gone, _ = service("/service/runs", body={"pipelineId": pid}, key="smoke-" + uuid.uuid4().hex[:12])
        code_replay, replay = service("/service/runs", body={"pipelineId": pid}, key=key)
        if (code_gone, code_replay) != (409, 200) or replay["runId"] != first["runId"]:
            raise RuntimeError(f"after undeploy: {code_gone}; the key again: {code_replay} {replay}")
        return f"{first['runId']} launched by launcher-1, once for two requests of one key, succeeded; cancelled a waiting run of its own, not a person\'s; refused for a pipeline off its list, a monitor, a node; 409 once undeployed"

    def studio_routes():
        # dtpipe studio's view of the bricks, through a person's bearer token: the catalog, what a library
        # job's branches are (the coordinator decides), and a source brick's sample as Arrow, which dtpipe reads.
        token = studio_tokens(URL, "labdesigner")["access_token"]
        status, body, _ = bearer(token, "/api/catalog")
        catalog = json.loads(body)
        brick = next((b for b in catalog["bricks"] if b["key"] == "node-1/customers"), None)
        if status != 200 or not brick or brick["kind"] != "source" or "branch" in brick:
            raise RuntimeError(f"the catalog has no source node-1/customers: {status} {body[:300]!r}")
        if not any(n["name"] == "runner-1" and n["role"] == "runner" for n in catalog["nodes"]):
            raise RuntimeError(f"the catalog lists no runner: {catalog['nodes']}")
        reference = open(os.path.join(LIBRARY_SEED, "customers-mirror.yaml")).read()
        status, body, _ = bearer(token, "/api/bricks/recognize", {"job": reference}, "POST")
        found = {r["match"] for r in json.loads(body)["branches"].values() if r["match"]}
        if status != 200 or not {"node-1/customers", "node-4/customers-mirror"} <= found:
            raise RuntimeError(f"recognition of customers-mirror: {status} {body[:300]!r}")
        status, arrow, headers = bearer(token, "/api/bricks/node-1/customers/sample?rows=7", None, "POST")
        if status != 200 or headers.get("Content-Type") != "application/vnd.apache.arrow.stream":
            raise RuntimeError(f"sample -> {status} {headers.get('Content-Type')} {arrow[:200]!r}")
        folder = os.path.join(STATE, "studio-sample")
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, "customers.arrows")
        with open(path, "wb") as f:
            f.write(arrow)
        out = subprocess.run([DTPIPE, "--input", "arrow:" + path, "--output", "csv:-", "--no-stats"], capture_output=True, text=True, timeout=60)
        rows = [line for line in out.stdout.splitlines() if line.strip()]
        if out.returncode != 0 or len(rows) != 8:
            raise RuntimeError(f"dtpipe read {len(rows)} line(s) of the sample: {out.stderr[-300:]}")
        status, body, _ = bearer(token, "/api/library")
        entry = next((e for e in json.loads(body) if e["id"] == "customers-mirror"), None)
        status_doc, body_doc, _ = bearer(token, "/api/library/customers-mirror")
        doc = json.loads(body_doc)
        if status != 200 or not entry or status_doc != 200 or not entry["commit"] or doc["commit"] != entry["commit"] or "yaml" not in doc:
            raise RuntimeError(f"library listing {status}, customers-mirror {status_doc}: {entry} {str(doc)[:200]}")
        return (f"catalog, recognition of customers-mirror's bricks, a 7-row Arrow sample read back by dtpipe ({len(arrow):,} bytes), "
                "the library listed and a job read at the version of its file")

    def brick_preview():
        # A source's preview is its declared branch's sample: the columns carry the Arrow's own types, and the
        # first values are those of the sample Arrow, read back by dtpipe.
        token = studio_tokens(URL, "labdesigner")["access_token"]
        status, arrow, _ = bearer(token, "/api/bricks/node-1/customers/sample?rows=5", None, "POST")
        if status != 200:
            raise RuntimeError(f"sample -> {status}")
        folder = os.path.join(STATE, "studio-sample")
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, "customers-preview.arrows")
        with open(path, "wb") as f:
            f.write(arrow)
        out = subprocess.run([DTPIPE, "--input", "arrow:" + path, "--output", "csv:-", "--no-stats"], capture_output=True, text=True, timeout=60)
        expected = [line for line in out.stdout.splitlines() if line.strip()]
        preview = call("/api/bricks/node-1/customers/preview", {})
        shown = [line for line in preview["csv"].splitlines() if line.strip()]
        names = [c["name"] for c in preview.get("columns") or []]
        if out.returncode != 0 or not expected or shown[:len(expected)] != expected:
            raise RuntimeError(f"preview {shown[:3]} does not start with the sample's {expected[:3]}")
        if names != expected[0].split(",") or not all(c["type"] for c in preview["columns"]):
            raise RuntimeError(f"preview columns {preview.get('columns')} are not the sample's header {expected[0]}")
        return f"{len(names)} typed columns and the first {len(expected) - 1} rows are the sample's"

    def versions():
        # Every node host announces what its dtpipe binary says of itself. Locally, the release binary's. On the
        # stack, the binary of each node's own image, built from the tree without its git metadata: it must say
        # the commit HEAD names, as must the revision label of every image the stack runs.
        nodes = call("/api/catalog")["nodes"]
        if not nodes:
            raise RuntimeError("no node")
        if STACK:
            head = subprocess.run(["git", "-C", LAB_DIR, "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30).stdout.strip()
            wrong = {n["name"]: n["dtpipeVersion"] for n in nodes if not n["dtpipeVersion"].endswith("+" + head)}
            labels = {}
            for image in ("coordinator-lab", "runner", "node"):
                shown = subprocess.run(["docker", "image", "inspect", "dtpipe-lab-stack/" + image, "--format", '{{index .Config.Labels "org.opencontainers.image.revision"}}'],
                                       capture_output=True, text=True, timeout=30).stdout.strip()
                if shown != head:
                    labels[image] = shown or "none"
            if wrong or labels:
                raise RuntimeError(f"the stack must run commit {head}: nodes announce {wrong or 'it'}, images labelled {labels or 'it'}")
            return f"{len(nodes)} nodes announce dtpipe at {head[:12]}, as do the stack's images"

        def says(name):
            return subprocess.run([DTPIPE, "--version"], capture_output=True, text=True, timeout=30).stdout.split()[1]

        expected = {n["name"]: says(n["name"]) for n in nodes}
        wrong = {n["name"]: n["dtpipeVersion"] for n in nodes if n["dtpipeVersion"] != expected[n["name"]]}
        if wrong:
            raise RuntimeError(f"expected {expected} of the nodes: {wrong}")
        return f"{len(nodes)} nodes announce dtpipe {', '.join(sorted(set(expected.values())))}"

    check("versions", versions)
    check("the studio's routes", studio_routes)
    check("a brick's preview", brick_preview)
    check("a brick named by id", named_by_id)
    check("relays", relays)
    check("a library save's check", library_save_check)
    check("a sink that refuses", sink_refuses)
    check("binding modes", binding_modes)
    check("health", health)
    check("a service launches a run", launch)
    return failures[0]


CURSOR_PIPELINE = """# Orders, loaded incrementally
# A source brick filtered by the pipeline's cursor, a runner step, and a sink brick that follows order_id.
src:
  input: brick:node-2/orders-incremental
step:
  from: src
  provider-options:
    sql:
      query: SELECT * FROM src
load:
  from: step
  output: brick:node-4/orders-incremental
"""


def cursor_pass():
    """The cursor of an incremental pipeline is the coordinator's: read when a run starts, kept when the whole run has
    succeeded. Four runs of one pipeline, with orders added to the source between them."""
    failures = [0]
    check = checker("cursor", failures)
    pid = "smoke-cursor"
    databases = seeded_databases()
    sales, warehouse = databases["LAB_SALES_DB"], databases["LAB_WAREHOUSE_DB"]
    token = studio_tokens(URL, "labdesigner")["access_token"]
    state = {}

    def sink_rows():
        return int(query(f"duck:{warehouse}", "SELECT COUNT(*) FROM orders_incremental")[1][0])

    def source_max():
        return int(query(f"duck:{sales}", "SELECT MAX(order_id) FROM orders")[1][0])

    def add_orders(count):
        first = source_max() + 1
        out = subprocess.run(
            [DTPIPE, "-i", f"generate:{count}", "--alias", "g", "--from", "g", "--sql",
             f"SELECT {first} + GenerateIndex AS order_id, 1 AS customer_id, 1 AS product_id, 1 AS quantity, "
             f"TIMESTAMP '2025-01-01 00:00:00' AS order_date, 'paid' AS status FROM g",
             "-o", f"duck:{sales}", "--table", "orders", "--no-stats"], capture_output=True, text=True)
        if out.returncode != 0:
            raise RuntimeError(f"could not add orders: {out.stderr.strip().splitlines()[-1:]}")

    def cursor_of():
        found = [c for c in call(f"/api/library/{pid}/cursors") if c["alias"] == "load"]
        return found[0] if found else None

    def run_to_end():
        run = call("/api/runs", {"pipelineId": pid})
        return until(lambda: _finished(run["runId"]), RUN_TIMEOUT, f"{run['runId']} to finish")

    def crossed(final):
        counts = [e["received"] for e in final["result"]["edgeCounts"] if e["consumerAlias"] == "step"]
        return counts[0] if counts else None

    def armed():
        status, body, _ = bearer(token, f"/api/library/{pid}", {"yaml": CURSOR_PIPELINE, "message": "smoke: cursor"}, "PUT")
        if status != 200:
            raise RuntimeError(f"saving the pipeline: HTTP {status} {body[:300]!r}")
        call(f"/api/library/{pid}/deploy", {})
        return "the incremental pipeline is saved, checked and armed"

    def first_run():
        everything = int(query(f"duck:{sales}", "SELECT COUNT(*) FROM orders")[1][0])
        final = run_to_end()
        if final["state"] != "succeeded":
            raise RuntimeError(f"{final['state']}: {final.get('refusal') or final.get('description')}")
        kept = cursor_of()
        if kept is None or int(kept["value"]) != source_max() or kept["type"] != "integer":
            raise RuntimeError(f"the cursor after the first run is {kept}, the source's highest id is {source_max()}")
        if sink_rows() != everything or crossed(final) != everything:
            raise RuntimeError(f"{everything} orders in the source, {sink_rows()} in the sink, {crossed(final)} crossed")
        state["kept"] = int(kept["value"])
        return f"{everything:,} orders read from the default, the coordinator kept order_id {kept['value']}"

    def second_run():
        before = sink_rows()
        add_orders(3)
        final = run_to_end()
        if final["state"] != "succeeded":
            raise RuntimeError(f"{final['state']}: {final.get('refusal') or final.get('description')}")
        if crossed(final) != 3 or sink_rows() != before + 3:
            raise RuntimeError(f"3 orders were added: {crossed(final)} crossed, the sink holds {sink_rows()} after {before}")
        kept = cursor_of()
        if int(kept["value"]) != source_max() or int(kept["value"]) <= state["kept"]:
            raise RuntimeError(f"the cursor is {kept['value']}, the source's highest id is {source_max()}")
        state["kept"] = int(kept["value"])
        outcome = (final.get("cursors") or [{}])[0]
        if not outcome.get("kept"):
            raise RuntimeError(f"the run does not say its cursor was kept: {final.get('cursors')}")
        return f"only the 3 new orders crossed; the cursor moved to {kept['value']} and the run says so"

    def launch_beside_a_run():
        add_orders(1)
        run = call("/api/runs", {"pipelineId": pid})
        try:
            call("/api/runs", {"pipelineId": pid})
        except RuntimeError as e:
            if "409" not in str(e) or run["runId"] not in str(e) or "advances its cursor" not in str(e):
                raise RuntimeError(f"refused, but not by name: {e}") from None
            refused = str(e)
        else:
            raise RuntimeError("a second launch was accepted beside a run")
        final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, f"{run['runId']} to finish")
        if final["state"] != "succeeded" or int(cursor_of()["value"]) != source_max():
            raise RuntimeError(f"the run beside which the launch was refused: {final['state']}, cursor {cursor_of()}")
        state["kept"] = int(cursor_of()["value"])
        return "refused with the run's id and not queued: " + refused.split(":", 1)[-1].strip()[:90]

    def failed_run_advances_nothing():
        # The sink's table is swapped for one whose constraint no order meets, so the database refuses what it is sent: a failure
        # that does not depend on timing and leaves the cursor's own value alone.
        before = cursor_of()["value"]
        add_orders(2)
        duck_run(warehouse, "DROP TABLE orders_incremental; CREATE TABLE orders_incremental (order_id BIGINT PRIMARY KEY CHECK (order_id < 0))")
        try:
            final = run_to_end()
            kept = cursor_of()
        finally:
            duck_run(warehouse, "DROP TABLE orders_incremental")
        if final["state"] == "succeeded":
            raise RuntimeError("the run succeeded into a table that cannot take its rows")
        if kept["value"] != before or final.get("cursors"):
            raise RuntimeError(f"a failed run changed the cursor: {kept['value']!r} after {before!r}, {final.get('cursors')}")
        return f"the run {final['state']}; the cursor stayed at {before}"

    def reset_starts_over():
        everything = int(query(f"duck:{sales}", "SELECT COUNT(*) FROM orders")[1][0])
        call(f"/api/library/{pid}/cursors/load", None, "DELETE")
        if cursor_of() is not None:
            raise RuntimeError("the cursor is still there after the reset")
        final = run_to_end()
        if final["state"] != "succeeded" or crossed(final) != everything or sink_rows() != everything:
            raise RuntimeError(f"{final['state']}: {crossed(final)} crossed of {everything}, the sink holds {sink_rows()}")
        if int(cursor_of()["value"]) != source_max():
            raise RuntimeError(f"the cursor is {cursor_of()['value']}, the source's highest id is {source_max()}")
        return f"read from the default again ({everything:,} orders, the sink upserts), cursor {cursor_of()['value']}"

    try:
        check("save and arm", armed)
        if failures[0] == 0:
            check("first run", first_run)
            check("second run", second_run)
            check("a launch beside a run", launch_beside_a_run)
            check("a run that fails", failed_run_advances_nothing)
            check("a reset", reset_starts_over)
    finally:
        try:
            undeploy(pid)
            try:
                call(f"/api/library/{pid}/cursors/load", None, "DELETE")
            except ApiError as e:
                if e.status != 404:
                    raise
            call(f"/api/library/{pid}", None, "DELETE")
        except Exception as e:
            failures[0] += 1
            print(f"FAIL  cursor   {'clean-up':28} {e}")
    return failures[0]


DRIFT_PIPELINE = "smoke-drift"


@contextlib.contextmanager
def as_found(path):
    """Puts the file back as it was, or away when there was none, whatever happens in between."""
    before = None
    if os.path.exists(path):
        with open(path, "rb") as f:
            before = f.read()
    try:
        yield
    finally:
        if before is not None:
            with open(path, "wb") as f:
                f.write(before)
        elif os.path.exists(path):
            os.remove(path)


def drift_pass():
    """A source moves under a brick whose declaration stands still. Each case publishes and arms one library pipeline over a source of its
    own, whose columns carry a mark of that case: its pin is then one the coordinator never observed, so the first health read or launch
    reads the brick, and what an earlier play observed counts for nothing here."""
    failures = [0]
    check = checker("drift", failures)
    databases = seeded_databases()
    crm, events, warehouse = databases["LAB_CRM_DB"], databases["LAB_PROBE_EVENTS"], databases["LAB_WAREHOUSE_DB"]
    monitor = monitor_token()

    def source(*statements, rows=()):
        """The table the probe bricks read, changed in place: the node's database is never replaced, which other bricks read."""
        with contextlib.closing(sqlite3.connect(crm)) as db, db:
            db.execute("PRAGMA secure_delete = ON")
            for statement in statements:
                db.execute(statement)
            if rows:
                db.executemany(f"INSERT INTO smoke_probe VALUES ({', '.join('?' * len(rows[0]))})", rows)

    def write_events(records):
        with open(events, "w") as f:
            f.writelines(json.dumps(r) + "\n" for r in records)

    def publish(brick, step=""):
        """Publishes and arms source -> drift_probe, by reference; the bindings name no mode, so they take the default one."""
        call(f"/api/library/{DRIFT_PIPELINE}", {"yaml": f"# Drift probe\nprobe:\n  input: brick:node-1/{brick}\n{step}load:\n"
             f"  from: {'step' if step else 'probe'}\n  output: brick:node-4/drift-probe\n", "message": "smoke: drift"}, "PUT")
        deploy_library(DRIFT_PIPELINE)
        binding = call(f"/api/library/{DRIFT_PIPELINE}")["bindings"]["probe"]
        if binding["mode"] != "compatible" or not (binding.get("pin") or {}).get("contract"):
            raise RuntimeError(f"the new binding is not compatible and pinned with its contract: {binding}")

    def health():
        """(status, causes of the source) as the monitor reads them, once the node has said what its bricks produce."""
        def settled():
            code, body, _ = bearer(monitor, f"/health/pipelines/{DRIFT_PIPELINE}", csrf=False)
            if code != 200:
                raise RuntimeError(f"/health/pipelines/{DRIFT_PIPELINE}: {code} {body[:200]!r}")
            view = json.loads(body)["pipelines"][0]
            return None if any(c["code"] == "verdict-pending" for c in view["causes"]) else view
        view = until(settled, 90, "the bricks to be observed")
        return view["status"], [c for c in view["causes"] if c.get("alias") == "probe"]

    def healthy():
        status, causes = health()
        if status != "ok" or causes:
            raise RuntimeError(f"the health before the source moves: {status} {causes}")

    def critical(column):
        """The last verdict holds while the brick is read again, so a read that starts that reading still answers it: ask until it moves."""
        def named():
            status, causes = health()
            return status == "critical" and any(c["code"] == "contract-drift" and c["severity"] == "critical" and column in c["message"] for c in causes)
        try:
            until(named, 60, column)
        except RuntimeError:
            raise RuntimeError(f"the health should be critical, contract-drift, naming {column}: {health()}") from None

    def launch():
        """The run, over, and whether its node held the source to a contract: the line it logs when it starts the fragment."""
        run = call("/api/runs", {"pipelineId": DRIFT_PIPELINE})["runId"]
        final = until(lambda: _finished(run), RUN_TIMEOUT, f"{run} to finish")
        started = [line for line in service_log("node-1").splitlines() if f" of {run} (" in line and "Running " in line]
        return final, any("holding probe to the contract observed last" in line for line in started) if started else None

    def succeeded(rows, held=True):
        final, holding = launch()
        if final["state"] != "succeeded":
            raise RuntimeError(f"{final['runId']} {final['state']}: {final.get('refusal') or final.get('reason') or final.get('description')}")
        crossed = {(e["sent"], e["received"]) for e in final["result"]["edgeCounts"]}
        if crossed != {(rows, rows)} or holding is not held:
            raise RuntimeError(f"{final['runId']}: {crossed} crossed for {rows} rows, held to its contract: {holding}, expected {held}")
        return final

    def refused_launch(column):
        final, started = launch()
        if final["state"] != "refused" or column not in (final.get("refusal") or "") or started is not None:
            raise RuntimeError(f"the launch should be refused, naming {column}: {final['state']} {final.get('refusal') or final.get('reason')}")
        return final["runId"]

    def target(columns):
        return query(f"duck:{warehouse}", f"SELECT {columns} FROM drift_probe ORDER BY id")[1:]

    def lost_before(mark):
        source(f"CREATE TABLE smoke_probe (id INTEGER PRIMARY KEY, name TEXT NOT NULL, {mark} TEXT)", rows=[(1, "a", "x"), (2, "b", "y")])
        publish("probe-table")
        source(f"ALTER TABLE smoke_probe DROP COLUMN {mark}")
        critical(mark)
        return f"critical, contract-drift; {refused_launch(mark)} refused, both naming the column"

    def lost_after(mark):
        source(f"CREATE TABLE smoke_probe (id INTEGER PRIMARY KEY, name TEXT NOT NULL, {mark} TEXT)", rows=[(1, "a", "x"), (2, "b", "y")])
        publish("probe-table")
        succeeded(2)
        healthy()
        source(f"ALTER TABLE smoke_probe DROP COLUMN {mark}", "UPDATE smoke_probe SET name = 'moved'")
        final, held = launch()
        if (final["state"], final["result"]["causeKind"], held) != ("failed", "contract-drift", True) or mark not in (final.get("reason") or ""):
            raise RuntimeError(f"{final['state']} {final.get('result')}, held {held}: {final.get('reason')}")
        if target(f"name, {mark}") != [["a", "x"], ["b", "y"]]:
            raise RuntimeError(f"the target moved with a run that was refused its source: {target('*')}")
        critical(mark)
        return f"{final['runId']} failed, contract-drift, naming the column, the target as it was; then critical, and {refused_launch(mark)} refused"

    def added(mark):
        source(f"CREATE TABLE smoke_probe (id INTEGER PRIMARY KEY, base_{mark} TEXT)", rows=[(1, "a"), (2, "b")])
        publish("probe-table")
        source(f"ALTER TABLE smoke_probe ADD COLUMN {mark} TEXT DEFAULT 'new'")
        status, causes = health()
        if status != "ok" or [(c["code"], c["severity"]) for c in causes] != [("contract-drift", "info")] or mark not in causes[0]["message"]:
            raise RuntimeError(f"an added column should be told and stay ok: {status} {causes}")
        final = succeeded(2)
        if target(mark) != [["new"], ["new"]]:
            raise RuntimeError(f"the added column did not arrive: {target('*')}")
        return f"ok, told as info; {final['runId']} held to the contract with the column, which arrived"

    def emptied(mark):
        source(f"CREATE TABLE smoke_probe (id INTEGER PRIMARY KEY, {mark} TEXT NOT NULL)", rows=[(1, "a"), (2, "b")])
        publish("probe-table")
        source("DELETE FROM smoke_probe")
        healthy()
        return f"ok, no cause; {succeeded(0)['runId']} succeeded on no row, held to its contract"

    def new_key(mark):
        records = [{"id": 1, "base_" + mark: "a"}, {"id": 2, "base_" + mark: "b"}]
        write_events(records)
        publish("probe-events")
        healthy()
        write_events([*records, {"id": 3, "base_" + mark: "c", mark: "new"}])
        final, held = launch()
        if (final["state"], held) != ("failed", True) or f"key '{mark}'" not in service_log("node-1"):
            raise RuntimeError(f"the first run should fail naming {mark}: {final['state']}, held {held}: {final.get('reason')}")
        again = succeeded(3)
        if target(f"id, {mark}") != [["1", ""], ["2", ""], ["3", "new"]]:
            raise RuntimeError(f"the new key did not arrive: {target('*')}")
        return f"{final['runId']} failed, the key named in its node's log; {again['runId']} passed, held to the contract with it"

    def protected(mark):
        source("CREATE TABLE smoke_probe (id INTEGER PRIMARY KEY, email TEXT, note TEXT)",
               rows=[(i, f"{mark}@corp.test", f"note {mark}") for i in range(1, 4)])
        publish("probe-protected", "step:\n  from: probe\n  provider-options:\n    sql:\n      query: SELECT * FROM probe\n")
        healthy()
        final = succeeded(3, held=False)
        rows = target("*")
        if rows != [[str(i), "hidden"] for i in range(1, 4)]:
            raise RuntimeError(f"the target should hold the ids and what replaced the emails, alone: {rows}")
        token = studio_tokens(URL, "labdesigner")["access_token"]
        said = {"the target": json.dumps(rows), "the run": json.dumps(final), "the runs": json.dumps(call("/api/runs")),
                "the library": json.dumps(call(f"/api/library/{DRIFT_PIPELINE}")),
                "the preview": json.dumps(call("/api/bricks/node-1/probe-protected/preview", {})),
                "the sample": bearer(token, "/api/bricks/node-1/probe-protected/sample?rows=5", None, "POST")[1].decode("latin-1"),
                **{f"the log of {n}": service_log(n) for n in ("coordinator", "node-1", "node-2", "node-3", "node-4", "runner-1")}}
        found = [where for where, text in said.items() if mark in text]
        # What the lab keeps on disk, one directory for each service: the source's own must hold the value, or its absence elsewhere says nothing.
        listed = subprocess.run(["grep", "-rlaF", mark, STATE], capture_output=True, text=True).stdout.split("\n")
        places = {os.path.relpath(p, STATE).split(os.sep)[0] for p in listed if p}
        if STACK:
            for name in ("coordinator", "node-4", "runner-1"):
                inside = subprocess.run(["docker", "compose", "-f", os.path.join(LAB_DIR, "compose.yaml"), "exec", "-T", name, "grep", "-rlaF", mark, "/tmp", "/var", "/run", "/home"],
                                        capture_output=True, text=True).stdout.split()
                found += [f"{name}:{p}" for p in inside]
        if found or places != {"node-1"}:
            raise RuntimeError(f"the value hidden on node-1 is in {found} and in the directories of {sorted(places)}")
        return f"{final['runId']} carried 3 rows, held to nothing; the value is in node-1's directory and in none of {len(said)} other places read"

    def alone(case):
        """The case, on a source, a library and a warehouse put back as they were found."""
        def test():
            with as_found(events):
                source("DROP TABLE IF EXISTS smoke_probe")  # what a play that was killed left
                try:
                    return case("m" + uuid.uuid4().hex[:10])
                finally:
                    undeploy(DRIFT_PIPELINE)
                    try:
                        if any(p["id"] == DRIFT_PIPELINE for p in call("/api/library")):
                            call(f"/api/library/{DRIFT_PIPELINE}", None, "DELETE")
                    finally:
                        source("DROP TABLE IF EXISTS smoke_probe")
                        duck_run(warehouse, "DROP TABLE IF EXISTS drift_probe")
        return test

    check("a lost column", alone(lost_before))
    check("lost once observed", alone(lost_after))
    check("an added column", alone(added))
    check("an emptied table", alone(emptied))
    check("a new JSONL key", alone(new_key))
    check("a brick that hides", alone(protected))
    return failures[0]


def sandbox_pass():
    """On sandbox nodes any reader or writer is run, but a data node still only reads and writes: compute
    goes to the runner, and the node refuses it."""
    failures = [0]
    check = checker("sandbox", failures)
    _, narrower, _ = mirror_jobs()

    def loose():
        # A runner runs any fragment in either mode: only data nodes announce one.
        strict_nodes = [n["name"] for n in call("/api/nodes") if "raw-fragments" not in n["capabilities"] and n["role"] != "Runner"]
        if strict_nodes:
            raise RuntimeError(f"still strict: {', '.join(strict_nodes)}")
        return "every data node host announces itself sandbox"

    def any_reader():
        accepted("sandbox-probe", narrower, MIRROR_PLACEMENT)
        return "a read no brick declares is accepted"

    def compute():
        entry = next(e for e in call("/api/pipelines") if e["id"].startswith("02-"))
        placement = {**entry["placement"], "revenue": "node-3"}
        return refused(entry["id"], entry["yaml"], placement, "revenue", "node-3", "does more than read or write")

    def processor():
        job = "a:\n  input: generate:10\nb:\n  from: a\n  provider-options:\n    sql:\n      query: SELECT * FROM a\nc:\n  from: b\n  output: duck:${{LAB_WAREHOUSE_DB}}\n"
        return refused("sandbox-probe", job, {"a": "node-2", "b": "node-2", "c": "node-4"}, "b", "node-2", "sql processor")

    def disjoint_together():
        # Three raw pipelines, a slow source each, queued together, each through runner-1 to a sink on a data node (a
        # runner reads and writes its edges only): P1 and P2 share only the runner, which never counts, so they are in
        # flight together; P3 reads node-1 like P1, so it starts once P1 is over. Nothing is written anywhere: every sink
        # is null. runner -> catalog is granted for the scenario, P1's sink being node-3's, and the matrix put back after.
        job = lambda: ("gen:\n  input: generate:15000\n  provider-options:\n    generate:\n      rows-per-second: 1000\n"
                       "mid:\n  from: gen\n"
                       "sink:\n  from: mid\n  output: \"null:\"\n")
        shapes = {"smoke-par-1": ("node-1", "node-3"), "smoke-par-2": ("node-2", "node-4"), "smoke-par-3": ("node-1", "node-3")}
        matrix = call("/api/rights")["matrix"]
        widened = {g: list(t) for g, t in matrix.items()}
        widened["runner"] = sorted(set(widened.get("runner", [])) | {"catalog"})
        runs = {}
        try:
            call("/api/rights/matrix", {"matrix": widened}, "PUT")
            for pid, (source, sink) in shapes.items():
                call("/api/deploy", {"pipelineId": pid, "yaml": job(), "placement": {"gen": source, "mid": "runner-1", "sink": sink}})
            for pid in shapes:
                runs[pid] = call("/api/runs", {"pipelineId": pid})["runId"]
            finals = {pid: until(lambda: _finished(rid), RUN_TIMEOUT, f"{rid} to finish") for pid, rid in runs.items()}
            bad = {pid: f"{f['state']} {f.get('refusal') or ''}" for pid, f in finals.items() if f["state"] != "succeeded"}
            if bad:
                raise RuntimeError(f"not every run succeeded: {bad}")
            p1, p2, p3 = (finals[p] for p in shapes)
            if not overlap(p1, p2):
                raise RuntimeError(f"P1 and P2 share only the runner but ran in turn: {span(p1)} {span(p2)}")
            if span(p3)[0] < span(p1)[1]:
                raise RuntimeError(f"P3 started before P1, which holds node-1, finished: {span(p1)} {span(p3)}")
            together = (min(span(p1)[1], span(p2)[1]) - max(span(p1)[0], span(p2)[0])).total_seconds()
            return f"P1 and P2 in flight together for {together:.1f}s through runner-1; P3 waited for node-1"
        finally:
            for rid in runs.values():
                if not _finished(rid):
                    call("/api/runs/cancel", {"runId": rid})
            for rid in runs.values():
                until(lambda: _finished(rid), RUN_TIMEOUT, f"{rid} to end")
            for pid in shapes:
                undeploy(pid)
            call("/api/rights/matrix", {"matrix": matrix}, "PUT")
            try:
                until(lambda: not left_behind("smoke-par-"), 10, "the undeploy")
            except RuntimeError:
                raise RuntimeError(f"still deployed: {', '.join(left_behind('smoke-par-'))}") from None

    check("sandbox nodes", loose)
    check("disjoint nodes, together", disjoint_together)
    check("any reader or writer", any_reader)
    check("a join on a data node", compute)
    check("a processor on a data node", processor)
    return failures[0]


def faults_pass():
    """The seed of sensor-stream, deployed on its own: the runner's child joins a slow source node-1
    generates and writes nothing until that source ends. Read from library-seed/, not from the
    library, whose copy anyone may have edited."""
    started = time.time()
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "library-seed", "sensor-stream.yaml")) as f:
            yaml = expand(f.read())
        placement = {"readings": "node-1", "enrich": "runner-1", "customers": "node-1", "load": "node-4"}
        bricks = {"readings": "sensor-feed", "customers": "customer-countries", "load": "sensor-readings"}
        plan = call("/api/deploy", {"pipelineId": "smoke-faults", "yaml": yaml, "placement": placement, "bricks": bricks})
        run = call("/api/runs", {"pipelineId": plan["pipelineId"]})
        until(lambda: any(r["runId"] == run["runId"] and r["state"] == "running" for r in call("/api/runs/queue")), 60, "the run to start")
        time.sleep(3)
        cancelled_at = time.time()
        call("/api/runs/cancel", {"runId": run["runId"]})
        final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the cancelled run")
        elapsed = time.time() - cancelled_at
        runner = next((r for f, r in (final["result"] or {}).get("reports", {}).items() if f.endswith("@runner-1")), None)
        if final["state"] != "cancelled" or elapsed > 6 or runner is None or runner["origin"] != "Remote":
            raise RuntimeError(f"{final['state']} after {elapsed:.1f}s, runner report {runner}")
        print(f"PASS  faults   {'cancel, silent fragment':28} cancelled in {elapsed:.1f}s, runner: {runner['origin']} "
              f"'{runner['firstFault']}'  ({time.time() - started:.1f}s)")
        return 0
    except Exception as e:
        print(f"FAIL  faults   {'cancel, silent fragment':28} {e}")
        return 1


REPLICA_PROBE = "replicas-probe"
REPLICA_NODE = "node-4"
_hosts = {}  # the processes this script started, by the name lab.sh gives them: kept to be reaped


def node_replicas(node=REPLICA_NODE):
    return next(n for n in call("/api/nodes") if n["name"] == node)["replicas"]


def replica_pid(replica):
    """A host announces where it runs as `machine:pid`."""
    return int(replica["origin"].rsplit(":", 1)[1])


def host_name(pid):
    """The name lab.sh gave the process with this pid (node-4, node-4.r2), from the pid files."""
    run = os.path.join(STATE, "run")
    for file in os.listdir(run):
        if file.endswith(".pid") and open(os.path.join(run, file)).read().strip() == str(pid):
            return file[:-len(".pid")]
    raise RuntimeError(f"no pid file names process {pid}")


def host_exited(pid):
    child = next((c for c in _hosts.values() if c.pid == pid), None)
    if child is not None:
        return child.poll() is not None
    try:
        os.kill(pid, 0)
        return False
    except ProcessLookupError:
        return True


def signal_host(pid, sig):
    """Sends `sig` to a host and returns once the process is gone."""
    os.kill(pid, sig)
    until(lambda: host_exited(pid), 30, f"process {pid} to exit")


def start_host(name, node_file=None):
    """Starts the host `name` the way lab.sh does, on the node file given (another declaration of its bricks) or its own."""
    env = {**os.environ, "DTPIPE": DTPIPE, "LAB_STATE": STATE}
    env.pop("LAB_NODE_SANDBOX", None)
    env.pop("LAB_NODE_FILE", None)
    if node_file:
        env["LAB_NODE_FILE"] = node_file
    with open(os.path.join(STATE, "logs", name + ".log"), "w") as log:
        child = subprocess.Popen([os.path.join(LAB_DIR, "lab.sh"), "exec-node", re.sub(r"\.r\d+$", "", name), URL],
                                 env=env, stdout=log, stderr=log, start_new_session=True)
    with open(os.path.join(STATE, "run", name + ".pid"), "w") as f:
        f.write(str(child.pid))
    _hosts[name] = child


def await_replicas(count, what, timeout=90):
    """Exactly `count` replicas of the node, all connected: the replicas of a host that is gone are listed until its grace is out."""
    def ready():
        replicas = node_replicas()
        return replicas if len(replicas) == count and all(r["connected"] for r in replicas) else None
    return until(ready, timeout, what)


def host_pid(name):
    with open(os.path.join(STATE, "run", name + ".pid")) as f:
        return int(f.read())


def declared_apart():
    """The node file of a replica that declares `customers-mirror` over another table than the lab's."""
    node = json.load(open(os.path.join(LAB_DIR, "nodes", REPLICA_NODE + ".json")))
    brick = next(b for b in node["bricks"] if b["id"] == "customers-mirror")
    brick["branch"]["provider-options"]["duck-writer"]["table"] = "customers_elsewhere"
    os.makedirs(os.path.join(STATE, "replicas"), exist_ok=True)
    path = os.path.join(STATE, "replicas", REPLICA_NODE + ".json")
    with open(path, "w") as f:
        json.dump(node, f)
    return path


def replicas_pass():
    """node-4 carried by two hosts, and the replica model played against them: the replica a run goes to is named in its
    journal; a host that stops says so, is gone at once and removes its directory; a host that is cut is listed disconnected, then
    lost once its grace has run out, and the next run goes to the other; a replica that announces another declaration of a brick is out for a plan made from the first, and with
    none left the run is refused, naming the brick, until the pipeline is deployed again. The pipeline is deployed under
    its own id and no plan is saved; the hosts are started again as the lab starts them when the pass ends."""
    failures = [0]
    check = checker("replicas", failures)
    if STACK:
        print(f"FAIL  replicas {'setup':28} the compose stack runs one host per node: this pass needs the local lab")
        return 1
    mirror, _, elsewhere = mirror_jobs()
    fragment = f"{REPLICA_PROBE}@{REPLICA_NODE}"
    declared = {}  # host -> "lab" or "apart": which declaration of its bricks the host was last started with
    hosts = []

    def run_probe():
        """One run of the probe, to its verdict: the final record, whose result names the replica of each fragment."""
        run = call("/api/runs", {"pipelineId": REPLICA_PROBE})
        return until(lambda: _finished(run["runId"]), RUN_TIMEOUT, f"{run['runId']} to finish")

    def ran_on(final):
        """The host a succeeded run's fragment on the node ran on."""
        if final["state"] != "succeeded":
            raise RuntimeError(f"{final['runId']} {final['state']}: {final.get('refusal') or final.get('description')}")
        bad = [e for e in final["result"]["edgeCounts"] if e["sent"] is None or e["sent"] != e["received"]]
        if bad:
            raise RuntimeError(f"edge counts disagree: {bad}")
        pid = replica_pid(final["result"]["replicas"][fragment])
        if pid not in [host_pid(h) for h in hosts]:
            raise RuntimeError(f"the journal names process {pid}, which is none of the node's hosts")
        return host_name(pid)

    def deployed_on():
        """How many replicas of the node could run the deployed fragment now, as the deployment reports it."""
        return next(f["replicas"] for d in call("/api/deployments") if d["pipelineId"] == REPLICA_PROBE
                    for f in d["fragments"] if f["name"] == fragment)

    def disagree():
        return next(n for n in call("/api/nodes") if n["name"] == REPLICA_NODE)["replicasDisagree"]

    def launch(name, node_file=None):
        start_host(name, node_file)
        declared[name] = "apart" if node_file else "lab"

    def restart(name, node_file=None):
        """The host `name` stopped if it runs, then started on `node_file` (its own declaration by default)."""
        pid = host_pid(name)
        if not host_exited(pid):
            signal_host(pid, signal.SIGTERM)
        until(lambda: all(replica_pid(r) != pid for r in node_replicas()), 30, f"{name} to leave the registry")
        launch(name, node_file)
        await_replicas(2, f"{name} to be back")

    try:
        replicas = node_replicas()
        if len(replicas) != 2 or not all(r["connected"] for r in replicas):
            raise RuntimeError(f"{REPLICA_NODE} must be carried by two connected hosts (LAB_REPLICAS={REPLICA_NODE}=2), "
                               f"it has {[(r['id'], r['connected']) for r in replicas]}")
        hosts.extend(sorted(host_name(replica_pid(r)) for r in replicas))
        declared.update({h: "lab" for h in hosts})
        apart = declared_apart()
        call("/api/deploy", {"pipelineId": REPLICA_PROBE, "yaml": mirror, "placement": MIRROR_PLACEMENT, "bricks": MIRROR_BRICKS})
        first = []  # the host of the first run, then the other

        def named():
            first.append(ran_on(run_probe()))
            first.append(next(h for h in hosts if h != first[0]))
            return f"ran on {first[0]} (pid {host_pid(first[0])}); the deployment counts {deployed_on()} replicas"
        check("a run names its replica", named)
        if not first:
            raise RuntimeError("no run to build on")
        x, y = first

        def process_directory(host):
            """The directory a host makes for its process under the node's: named by the instance id, which the replica id prefixes."""
            replica = next(r for r in node_replicas() if replica_pid(r) == host_pid(host))
            return glob.glob(os.path.join(STATE, REPLICA_NODE, replica["id"] + "*"))

        def stopped():
            if not process_directory(x):
                raise RuntimeError(f"{x} has no process directory under {REPLICA_NODE}/ while it runs")
            directory = process_directory(x)
            stopped_at = time.time()
            signal_host(host_pid(x), signal.SIGTERM)
            until(lambda: len(node_replicas()) == 1, 20, f"{x} to leave the registry")
            left = time.time() - stopped_at
            if any(os.path.exists(d) for d in directory):
                raise RuntimeError(f"{x} stopped in order and left its process directory {directory}")
            on = ran_on(run_probe())
            if on != y:
                raise RuntimeError(f"the next run went to {on}, not to {y}")
            return f"{x} stopped, gone from the registry in {left:.1f}s with no grace waited, its directory removed; the next run ran on {y}"
        check("a stopped replica leaves", stopped)

        def cut():
            launch(x)
            await_replicas(2, f"{x} to be back")
            os.kill(host_pid(y), signal.SIGKILL)
            until(lambda: host_exited(host_pid(y)), 10, f"{y} to die")
            until(lambda: any(not r["connected"] for r in node_replicas()), 30, f"{y} to be seen cut")
            cut_at = time.time()
            until(lambda: len(node_replicas()) == 1, 120, f"{y} to be lost")
            lost_after = time.time() - cut_at
            on = ran_on(run_probe())
            if on != x:
                raise RuntimeError(f"the next run went to {on}, not to {x}")
            return (f"{y} cut, listed disconnected, lost {lost_after:.0f}s later, once its grace had run out; the next run ran on {x}, "
                    f"which came after the deployment")
        check("a cut replica is lost", cut)

        def one_apart():
            launch(y)
            await_replicas(2, f"{y} to be back")
            if deployed_on() != 2:
                raise RuntimeError(f"the deployment counts {deployed_on()} replicas before the update")
            restart(x, apart)
            until(disagree, 30, "the replicas to disagree")
            if deployed_on() != 1:
                raise RuntimeError(f"the deployment counts {deployed_on()} replicas with one of two updated")
            ran = [ran_on(run_probe()) for _ in range(3)]
            if set(ran) != {y}:
                raise RuntimeError(f"runs went to {ran}; only {y} composes the plan")
            return f"{x} announces another declaration of the brick; 3 runs of the plan as made all ran on {y}"
        check("an updated replica is passed over", one_apart)

        def none_left():
            restart(y, apart)
            until(lambda: not disagree(), 30, "the replicas to agree")
            if deployed_on() != 0:
                raise RuntimeError(f"the deployment counts {deployed_on()} replicas with both updated")
            started = time.time()
            final = run_probe()
            said = final.get("refusal") or final.get("description") or ""
            if final["state"] == "succeeded" or "changed since the plan was made" not in said:
                raise RuntimeError(f"expected a refusal naming the changed brick, got {final['state']}: {said}")
            held = [f"{n['name']}/{r['id']}" for n in call("/api/nodes") for r in n["replicas"] if r["runs"]]
            if held:
                raise RuntimeError(f"replicas still hold runs after the refusal: {held}")
            return f"refused after {time.time() - started:.1f}s: {said[:110]}"
        check("none left composes the plan", none_left)

        def deployed_again():
            undeploy(REPLICA_PROBE)
            call("/api/deploy", {"pipelineId": REPLICA_PROBE, "yaml": elsewhere, "placement": MIRROR_PLACEMENT, "bricks": MIRROR_BRICKS})
            return f"deployed again from the declaration now announced, ran on {ran_on(run_probe())}"
        check("deployed again, it runs", deployed_again)
    except Exception as e:
        failures[0] += 1
        print(f"FAIL  replicas {'setup':28} {e}")
    finally:
        undeploy(REPLICA_PROBE)
        try:
            for name in hosts:
                if declared[name] != "lab" or host_exited(host_pid(name)):
                    restart(name)
            await_replicas(2, "both hosts to be back as the lab starts them")
        except Exception as e:
            failures[0] += 1
            print(f"FAIL  replicas {'restore':28} the hosts are not back as the lab starts them: {e}")
    return failures[0]


def restart_pass():
    """The coordinator is ended and started again by LAB_COORDINATOR_RESTART, and everything it must read back is read back: a
    rights edit, an armed pipeline, a run that is over, the id of the next run, and the session cookie signed in before, sent
    again as it was: no sign-in follows, so a store that lost the session keys fails here and not as a silent new login."""
    import shlex
    failures = 0
    command = os.environ.get("LAB_COORDINATOR_RESTART")
    if not STACK or not command:
        print("FAIL  restart  needs the compose stack and the command that restarts its coordinator: lab.sh stack restart-check")
        return 1
    pipeline, probe = "customers-mirror", "restart-probe"
    kept = {}

    def check(name, test):
        nonlocal failures
        started = time.time()
        try:
            print(f"PASS  restart  {name:28} {test()}  ({time.time() - started:.1f}s)")
        except Exception as e:
            failures += 1
            print(f"FAIL  restart  {name:28} {e}")

    def raw_me():
        """The status of /api/me for the cookie as the browser holds it, never signing in again."""
        cookie = "; ".join(f"{c.name}={c.value}" for c in SESSION.jar if c.domain.startswith("coordinator"))
        request = urllib.request.Request(URL + "/api/me", headers={"Cookie": kept.setdefault("cookie", cookie)})
        try:
            with urllib.request.build_opener(_NoRedirect).open(request, timeout=30) as r:
                return r.status
        except urllib.error.HTTPError as e:
            return e.code

    def number(run_id):
        return int(run_id.rsplit("-", 1)[1])

    def identities():
        return {i["clientId"]: {k: v for k, v in i.items() if k != "connected"} for i in call("/api/rights")["identities"]}

    def before():
        call("/api/me")
        if raw_me() != 200 or not kept["cookie"]:
            raise RuntimeError(f"the session cookie is not accepted before the restart: {raw_me()}")
        call("/api/rights/identities", {"clientId": probe, "description": "Restart probe", "kind": "monitor"})
        kept["identity"] = identities()[probe]
        # A library of seeds reads back the same commits after a restart that lost it, so the library holds a save of its own.
        saved = call(f"/api/library/{probe}", {"yaml": call(f"/api/library/{pipeline}")["yaml"] + "# restart probe\n", "message": "smoke: restart"}, "PUT")
        kept["library"] = call(f"/api/library/{probe}")
        call(f"/api/library/{pipeline}/deploy", {})
        kept["deployment"] = next(d for d in call("/api/deployments") if d["pipelineId"] == pipeline)
        run = call("/api/runs", {"pipelineId": pipeline})
        final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run before the restart")
        if final["state"] != "succeeded":
            raise RuntimeError(f"the run before the restart: {final['state']}")
        kept["run"] = final
        return f"{probe} added and saved at {kept['library'].get('commit')}, {pipeline} armed at {kept['deployment'].get('commit')}, {final['runId']} journaled, cookie held"

    def restarted():
        subprocess.run(shlex.split(command), check=True, capture_output=True, text=True)
        return "the coordinator and its hosts are back"

    def rights():
        now = identities().get(probe)
        if now != kept["identity"]:
            raise RuntimeError(f"{probe} was {kept['identity']}, now {now}")
        return f"{probe} as it was"

    def library():
        now = call(f"/api/library/{probe}")
        if (now.get("commit"), now.get("yaml")) != (kept["library"].get("commit"), kept["library"].get("yaml")):
            raise RuntimeError(f"the save {probe} was at {kept['library'].get('commit')}, now {now.get('commit')}")
        return f"the save {probe} is at {now.get('commit')}"

    def armed():
        now = next((d for d in call("/api/deployments") if d["pipelineId"] == pipeline), None)
        if now is None or (now["state"], now.get("commit")) != (kept["deployment"]["state"], kept["deployment"].get("commit")):
            raise RuntimeError(f"{pipeline} was {kept['deployment']['state']} at {kept['deployment'].get('commit')}, now {now and (now['state'], now.get('commit'))}")
        return f"{pipeline} still {now['state']} at {now.get('commit')}"

    def journal():
        now = next((r for r in call("/api/runs") if r["runId"] == kept["run"]["runId"]), None)
        if now is None or now["state"] != "succeeded" or now["startedAt"] != kept["run"]["startedAt"]:
            raise RuntimeError(f"{kept['run']['runId']} was succeeded, now {now and now['state']}")
        # A host is online before its data plane client is registered again: a run in that gap is refused by name, and is asked again.
        deadline = time.time() + 60
        while True:
            run = call("/api/runs", {"pipelineId": pipeline})
            final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, "the run after the restart")
            if final["state"] == "succeeded" or "is not registered" not in (final.get("refusal") or "") or time.time() > deadline:
                break
            time.sleep(2)
        if final["state"] != "succeeded" or number(final["runId"]) <= number(kept["run"]["runId"]):
            raise RuntimeError(f"the run after the restart: {final['state']} {final['runId']} after {kept['run']['runId']}: {final.get('refusal') or final.get('description')}")
        return f"{kept['run']['runId']} still journaled; the next run is {final['runId']} and succeeded"

    def session():
        status = raw_me()
        if status != 200:
            raise RuntimeError(f"the cookie held before the restart is answered {status}")
        return "the cookie held before the restart is still accepted"

    try:
        check("state before", before)
        check("restart", restarted)
        check("rights", rights)
        check("library", library)
        check("armed pipeline", armed)
        check("journal and ids", journal)
        check("session cookie", session)
    finally:
        try:
            undeploy(pipeline)
            call(f"/api/rights/identities/{probe}", None, "DELETE")
            call(f"/api/library/{probe}", None, "DELETE")
        except Exception as e:
            failures += 1
            print(f"FAIL  restart  {'clean-up':28} {e}")
    return failures


def keys_pass():
    """Identities verified by a key the coordinator makes: a node and a person, each through its whole life (made, used, revoked,
    removed), against the coordinator's own issuer at the lab's address. The key is read once from the answer that makes it and
    kept in this process only."""
    failures = 0
    metadata = json.loads(urllib.request.urlopen(URL + "/.well-known/oauth-protected-resource", timeout=20).read())
    if "key" not in (metadata.get("dtpipe_auth") or []):
        print("FAIL  keys     needs a coordinator that exchanges keys: Coordinator:PublicUrl, over HTTPS or with Coordinator:Auth:AllowHttpKeys")
        return 1
    node, person = "smoke-key-node", "smoke-key-person"
    kept = {}

    def check(name, test):
        nonlocal failures
        started = time.time()
        try:
            print(f"PASS  keys     {name:28} {test()}  ({time.time() - started:.1f}s)")
        except Exception as e:
            failures += 1
            print(f"FAIL  keys     {name:28} {e}")

    def claims_of(access):
        payload = access.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))

    def identity_with_a_key(body):
        call("/api/rights/identities", {**body, "auth": "key"})
        made = call(f"/api/rights/identities/{body['clientId']}/keys", {"label": "smoke"})
        if not made["key"].startswith(f"dtp_{body['clientId']}_") or not made["key"].endswith(made["hint"]):
            raise RuntimeError(f"the key does not have the shape dtp_<id>_<secret> ending in its hint ({made['hint']})")
        if any(made["key"] in json.dumps(i) for i in call("/api/rights")["identities"]):
            raise RuntimeError("the rights list the key")
        return made

    def node_key():
        made = identity_with_a_key({"clientId": node, "name": node, "groups": ["smoke-keys"], "description": "smoke keys"})
        kept["node"] = made
        status, access = sec.token_for(URL, node, made["key"])
        claims = claims_of(access) if access else {}
        if not access or claims.get("sub") != node or claims.get("client_id") != node or claims.get("iss", "").rstrip("/") != URL:
            raise RuntimeError(f"the exchange gave HTTP {status}, claims {claims}")
        hub = sec.LongPollingHub(URL, sec.LAB_HUB, access).open()
        answer = hub.invoke("Announce", {"name": "proposed", "description": "", "datasets": [], "role": 0, "bricks": [],
                                         "capabilities": [], "instanceId": str(uuid.uuid4()), "origin": "smoke:keys"})
        if "error" in answer:
            hub.close()
            raise RuntimeError(f"the announcement was refused: {answer['error']}")
        kept["hub"] = hub
        until(lambda: any(n["name"] == node and n["online"] for n in call("/api/nodes")), 20, f"{node} online")
        return f"{node}'s key exchanged at the coordinator (sub = client_id = {node}, iss = its address); its announcement taken, filed as {node}"

    def person_key():
        made = identity_with_a_key({"clientId": person, "kind": "person", "role": "reader"})
        kept["person"] = made
        status, access = sec.token_for(URL, person, made["key"])
        claims = claims_of(access) if access else {}
        if not access or claims.get("sub") != person or claims.get("client_id") == person:
            raise RuntimeError(f"the exchange gave HTTP {status}, claims {claims}")
        kept["person-token"] = access
        status, body, _ = bearer(access, "/api/me")
        roles = json.loads(body).get("roles", []) if status == 200 else []
        if status != 200 or roles != ["reader"]:
            raise RuntimeError(f"/api/me with the person's token -> {status}, roles {roles}")
        return f"{person}'s key exchanged for a person's token (client_id {claims.get('client_id')}); /api/me reads its role, reader"

    def revoked():
        if "node" not in kept or "person" not in kept:
            raise RuntimeError("nothing to revoke: an earlier check failed")
        call(f"/api/rights/identities/{node}/keys/{kept['node']['id']}/revoke", {})
        call(f"/api/rights/identities/{person}/keys/{kept['person']['id']}/revoke", {})
        node_again, _ = sec.token_for(URL, node, kept["node"]["key"])
        person_again, _ = sec.token_for(URL, person, kept["person"]["key"])
        me, _, _ = bearer(kept["person-token"], "/api/me")
        try:
            cut = "error" in kept["hub"].invoke("Leave")
        except RuntimeError:
            cut = True
        if node_again == 200 or person_again == 200 or me != 401 or not cut:
            raise RuntimeError(f"after revoking: node exchange {node_again}, person exchange {person_again}, /api/me {me}, node connection cut {cut}")
        return f"both keys revoked: exchanges refused ({node_again}, {person_again}), the person's token turned away (401), the node's connection cut"

    try:
        check("node — key, token, announce", node_key)
        check("person — key, token, /api/me", person_key)
        check("revoked — both closed", revoked)
    finally:
        if "hub" in kept:
            kept["hub"].close()
        for identity in (node, person):
            try:
                call(f"/api/rights/identities/{identity}", None, "DELETE")
            except ApiError as e:
                if e.status != 409:
                    failures += 1
                    print(f"FAIL  keys     {'clean-up':28} {e}")
    return failures


def e2e_pass():
    failures = 0
    pipeline, edges_pipeline = "customers-mirror", "customers-anonymized"
    producer, consumer = f"{pipeline}@node-1", f"{pipeline}@node-4"
    sealed_container, clear_host = "dtpipe-lab-stack-node-4-1", "lab-e2e-clear-host"
    state = os.path.abspath(STATE)

    def check(name, test):
        nonlocal failures
        started = time.time()
        try:
            detail = test()
            print(f"PASS  e2e      {name:28} {detail}  ({time.time() - started:.1f}s)")
            return True
        except Exception as e:
            failures += 1
            print(f"FAIL  e2e      {name:28} {e}")
            return False

    def key():
        try:
            with open(os.path.join(state, "e2e", "key")) as f:
                return f.read().strip()
        except OSError:
            raise RuntimeError("the stack is not sealed: .stack/e2e/key is missing (LAB_STACK_E2E=1 lab.sh stack up)")

    def carries_key(value):
        return key() in json.dumps(value)

    def node4():
        return next(n for n in call("/api/nodes") if n["name"] == "node-4")

    def connected(replicas, level=None):
        return [r for r in replicas if r["connected"] and (level is None or r["dataPlaneProtection"] == level)]

    def announcements():
        # Every replica says it seals and under which key: the fingerprint of one key, the same for all, never the key.
        nodes = call("/api/nodes")
        replicas = [(n["name"], r) for n in nodes for r in n["replicas"]]
        unsealed = [f"{name}/{r['id']}: {r['dataPlaneProtection']}" for name, r in replicas if r["dataPlaneProtection"] != "encrypted-psk"]
        ids = {r["keyId"] for _, r in replicas}
        if unsealed or len(ids) != 1 or None in ids:
            raise RuntimeError(f"not sealed under one key: {unsealed or ''} key ids {sorted(ids, key=str)}")
        if any(n["replicasDisagreeOnProtection"] for n in nodes):
            raise RuntimeError("replicas of one node disagree on their protection")
        if carries_key(nodes):
            raise RuntimeError("/api/nodes carries the key")
        return f"{len(replicas)} replicas of {len(nodes)} nodes (the runner's too) announce encrypted-psk under key id {ids.pop()}, never the key"

    def run_sealed(name):
        # The plan names each edge's protection before the run, the run reports it at both ends of each edge.
        call(f"/api/library/{name}/deploy", {})
        try:
            plan = call(f"/api/library/{name}/plan")
            run = call("/api/runs", {"pipelineId": name})
            final = until(lambda: _finished(run["runId"]), RUN_TIMEOUT, f"the run of {name}")
            detail = call(f"/api/runs/{run['runId']}")
        finally:
            undeploy(name)
        if final["state"] != "succeeded":
            raise RuntimeError(f"{name} -> {final['state']}: {final.get('refusal') or final.get('description')}")
        planned = [e["protection"] for e in plan["edgeProtections"]]
        ends = [(e["producerProtection"], e["consumerProtection"], e["agrees"], e["sent"] == e["received"]) for e in detail["result"]["edgeCounts"]]
        if not ends or set(planned) != {"encrypted-psk"} or set(ends) != {("encrypted-psk", "encrypted-psk", True, True)}:
            raise RuntimeError(f"{name}: planned {planned}, run's two ends {ends}")
        if carries_key([plan, detail]):
            raise RuntimeError(f"the plan or the run of {name} carries the key")
        return detail, len(ends)

    def edges():
        detail, count = run_sealed(edges_pipeline)
        return f"{edges_pipeline}: {count} edges planned and run encrypted-psk at both ends, rows sent = received, the runner's among them"

    def clear_host_joins():
        # A host of node-4's identity set otherwise: a throwaway container of the stack's node image, with no key.
        issuer = call("/api/rights")["idp"]["issuer"]
        known = {r["id"] for r in node4()["replicas"]}
        subprocess.run(["docker", "rm", "-f", clear_host], capture_output=True)
        subprocess.Popen(["docker", "run", "--rm", "--init", "--name", clear_host, "--network", "dtpipe-lab-stack_default",
                          "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp", "-v", f"{os.path.join(state, 'node-4')}:/lab/state/node-4",
                          "--entrypoint", "dotnet", "dtpipe-lab-stack/node", "/app/Lab.NodeHost.dll", "--config", "/lab/nodes/node-4.json",
                          "--state", "/lab/state", "--coordinator", "http://coordinator:8080", "--idp", issuer, "--dtpipe", "/usr/local/bin/dtpipe"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        until(lambda: any(r["id"] not in known for r in connected(node4()["replicas"], "none")), 90,
              "the host in the clear to announce itself as a new replica of node-4")
        return "a new replica of node-4, started with no key, announced itself as sending in clear"

    def beside():
        # A rolling update: while one replica of a node still seals, the edge joins through it. The page shows the difference,
        # nothing is refused, and the run goes to the sealed replica.
        node = node4()
        levels = sorted(r["dataPlaneProtection"] for r in connected(node["replicas"]))
        if levels != ["encrypted-psk", "none"] or not node["replicasDisagreeOnProtection"]:
            raise RuntimeError(f"/api/nodes: node-4's replicas {levels}, replicasDisagreeOnProtection {node['replicasDisagreeOnProtection']}")
        sealed = connected(node["replicas"], "encrypted-psk")[0]["id"]
        detail, _ = run_sealed(pipeline)
        placed = detail["result"]["replicas"][consumer]["id"]
        if placed != sealed:
            raise RuntimeError(f"{consumer} ran on replica {placed}, not on the sealed {sealed}")
        return f"node-4 lists encrypted-psk and none side by side (replicasDisagreeOnProtection); the run went to the sealed replica {sealed}, both ends encrypted-psk"

    def only_clear():
        # No sealed replica of node-4 is left: the edge cannot join. The coordinator names it, in the plan and when arming, and keeps nothing.
        subprocess.run(["docker", "stop", sealed_container], capture_output=True, check=True)
        until(lambda: not connected(node4()["replicas"], "encrypted-psk"), 60, "node-4's sealed replica to leave")
        plan = call(f"/api/library/{pipeline}/plan")
        refusal = next((e["refusal"] for e in plan["edgeProtections"] if e["producerFragment"] == producer and e["consumerFragment"] == consumer), None)
        if plan["armable"] or not refusal:
            raise RuntimeError(f"the plan of {pipeline} with node-4 in the clear: armable {plan['armable']}, edge refusal {refusal!r}")
        for part in (f"edge {producer} -> {consumer}", f"{producer} seals with key ", f"{consumer} sends in clear"):
            if part not in refusal:
                raise RuntimeError(f"the refusal does not say {part!r}: {refusal}")
        try:
            call(f"/api/library/{pipeline}/deploy", {})
            raise RuntimeError("the deployment of an edge with no joinable ends was accepted")
        except ApiError as e:
            if e.status != 409 or refusal not in str(e):
                raise RuntimeError(f"arming answered {e}, not 409 with the plan's sentence") from None
        if left_behind(pipeline):
            raise RuntimeError(f"the refusal left {left_behind(pipeline)}")
        return f"plan and arming (409) refuse with the coordinator's sentence: {refusal}"

    def undone():
        # Whatever the checks left: the host in the clear leaves (a clean stop, so its replica is gone and not waiting out a grace),
        # node-4 starts again and seals, and nothing stays deployed.
        subprocess.run(["docker", "stop", "-t", "20", clear_host], capture_output=True)
        subprocess.run(["docker", "rm", "-f", clear_host], capture_output=True)
        subprocess.run(["docker", "start", sealed_container], capture_output=True)
        undeploy(pipeline)
        until(lambda: (lambda n: n["online"] and len(connected(n["replicas"])) == 1 and connected(n["replicas"], "encrypted-psk")
                       and not any(r["dataPlaneProtection"] == "none" for r in n["replicas"]))(node4()),
              120, "node-4 to be sealed again, alone")
        return "the host in the clear stopped, node-4 started again and seals, nothing deployed"

    check("replicas announce the key id", announcements)
    check("edges sealed at both ends", edges)
    try:
        # The next two act on node-4 only once the host in the clear is there to be judged.
        if check("a host set otherwise", clear_host_joins):
            check("beside the sealed replicas", beside)
            check("no sealed replica left", only_clear)
    finally:
        check("undone", undone)
    return failures


def main():
    ctx = Context()
    failures = (catalog_pass(ctx) if ONLY in (None, "lab") else 0) + (library_pass(ctx) if ONLY in (None, "library") else 0) \
        + (rights_pass() if ONLY in (None, "rights") else 0) + (faults_pass() if ONLY in (None, "faults") else 0) \
        + (bricks_pass() if ONLY in (None, "bricks") else 0) + (cursor_pass() if ONLY in (None, "cursor") else 0) + (drift_pass() if ONLY in (None, "drift") else 0) \
        + (sandbox_pass() if ONLY in (None, "sandbox") else 0) \
        + (replicas_pass() if ONLY == "replicas" else 0) + (restart_pass() if ONLY == "restart" else 0) + (keys_pass() if ONLY == "keys" else 0) \
        + (e2e_pass() if ONLY == "e2e" else 0)
    return 1 if failures else 0


def _finished(run_id):
    """A run is over once the journal holds it: the lab records a run when it ends."""
    return next((r for r in call("/api/runs") if r["runId"] == run_id), None)


if __name__ == "__main__":
    sys.exit(main())
