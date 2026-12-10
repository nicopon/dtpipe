"""Drives the clients example on a running lab: publishes its two pipelines, launches them with their
parameter, shows what each run carried and where each cursor stands.

    python3 tools/clients_demo.py publish        save both pipelines into the library and arm them
    python3 tools/clients_demo.py run [business|individual|all]
    python3 tools/clients_demo.py cursors

The pipelines are library-seed/clients-business.yaml and clients-individual.yaml: one source brick of
node-1 that takes `client_type`, one sink brick of node-3 per base. A store that already holds a
library takes no new seed, so `publish` is how they enter a lab that was running before.
The target is the compose stack by default; LAB_TARGET=local is the local lab. Standard library only.
"""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(__file__))
from lab_session import Session, studio_tokens  # noqa: E402

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TARGET = os.environ.get("LAB_TARGET", "stack")
if TARGET == "stack":
    port = os.environ.get("LAB_STACK_HTTP_PORT", "")
    URL = "http://coordinator.localtest.me" + (f":{port}" if port else "")
else:
    URL = f"http://127.0.0.1:{os.environ.get('LAB_PORT', '5180')}"

SEGMENTS = ("business", "individual")
pipeline = lambda segment: f"clients-{segment}"  # noqa: E731
session = Session(URL)


def publish():
    """Saves each pipeline as a designer would (the save is checked against the nodes' bricks), then arms it."""
    token = studio_tokens(URL, "labdesigner")["access_token"]
    for segment in SEGMENTS:
        pid = pipeline(segment)
        with open(f"{LAB}/library-seed/{pid}.yaml") as f, open(f"{LAB}/library-seed/{pid}.bindings.json") as b:
            text, modes = f.read(), json.load(b)
        # A save names the node of each branch's brick: `alias:` then `input|output: brick:<node>/<brick>`.
        nodes = dict(re.findall(r"^(\w+):\n(?:  from: .*\n)?  (?:input|output): brick:([^/\s]+)/", text, re.M))
        body = {"yaml": text, "message": "clients example",
                "bindings": {alias: {"node": node, **modes[alias]} for alias, node in nodes.items()}}
        request = urllib.request.Request(f"{URL}/api/library/{pid}", json.dumps(body).encode(), method="PUT", headers={
            "Authorization": f"Bearer {token}", "Content-Type": "application/json", "X-Dtpipe-Csrf": "1"})
        try:
            urllib.request.urlopen(request, timeout=120).read()
        except urllib.error.HTTPError as e:
            sys.exit(f"saving {pid}: HTTP {e.code} {e.read().decode(errors='replace')[:600]}")
        session.call(f"/api/library/{pid}/deploy", {})
        print(f"{pid}: saved, checked and armed")


def cursors(segment):
    return [(c["alias"], c.get("key"), c["value"]) for c in session.call(f"/api/library/{pipeline(segment)}/cursors")]


def run(segment):
    """A launch names the parameter: the source brick's default is business, so the other pipeline must say so."""
    started = session.call("/api/runs", {"pipelineId": pipeline(segment), "parameters": {"client_type": segment}})
    deadline = time.time() + 300
    while time.time() < deadline:
        final = next((r for r in session.call("/api/runs") if r["runId"] == started["runId"]), None)
        if final:
            break
        time.sleep(1)
    else:
        sys.exit(f"{pipeline(segment)}: the run did not end in 5 minutes")
    crossed = sum(e["received"] for e in (final.get("result") or {}).get("edgeCounts", []))
    why = "" if final["state"] == "succeeded" else final.get("refusal") or final.get("description") or ""
    print(f"{pipeline(segment)}: {final['state']}, {crossed} client(s) crossed {why}".rstrip())
    print(f"  cursor: {cursors(segment)}")
    if final["state"] != "succeeded":
        sys.exit(1)


def main():
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command == "publish":
        publish()
    elif command == "run":
        which = sys.argv[2] if len(sys.argv) > 2 else "all"
        if which not in (*SEGMENTS, "all"):
            sys.exit("run [business|individual|all]")
        for segment in SEGMENTS if which == "all" else (which,):
            run(segment)
    elif command == "cursors":
        for segment in SEGMENTS:
            print(f"{pipeline(segment)}: {cursors(segment)}")
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
