"""Plays an OPTIMIZE and a VACUUM of delta-rs (Python `deltalake`) on a Delta table while dtpipe writes into it.

Run inside a pinned image by maintenance_delta.sh, which owns the other half: a long dtpipe run appending to the table
under argv[1]. The two sides talk through marker files in argv[2]: this script writes `ready` once it is loaded, waits
for `go` (dtpipe has files in flight), compacts and vacuums, writes `done`, then waits for `verify` (dtpipe has
exited) and reads the table back. Exits 1 after the last check when any failed.
"""

import os
import sys
import time
from pathlib import Path

from deltalake import DeltaTable

TABLE = Path(sys.argv[1])
SIGNALS = Path(sys.argv[2])
BASE_ROWS = int(sys.argv[3])
RUN_ROWS = int(sys.argv[4])
FAILURES: list[str] = []


def check(what: str, actual, expected) -> None:
    if actual == expected:
        print(f"  ok   {what}")
    else:
        FAILURES.append(what)
        print(f"  FAIL {what}\n       expected {expected!r}\n       actual   {actual!r}")


def wait_for(name: str, seconds: int = 600) -> None:
    deadline = time.time() + seconds
    while not (SIGNALS / name).exists():
        if time.time() > deadline:
            print(f"  FAIL no '{name}' signal in {seconds}s")
            sys.stdout.flush()
            os._exit(1)
        time.sleep(0.1)


(SIGNALS / "ready").touch()
wait_for("go")

table = DeltaTable(str(TABLE))
before = table.version()
print(f"delta-rs: table at version {before}, files on disk {len(list(TABLE.glob('*.parquet')))}")
compacted = table.optimize.compact()
check("OPTIMIZE replaced the small files", (compacted["numFilesRemoved"] >= 2, compacted["numFilesAdded"]), (True, 1))
vacuumed = DeltaTable(str(TABLE)).vacuum(dry_run=False)
check("VACUUM at the default retention deletes nothing", vacuumed, [])
(SIGNALS / "done").touch()

wait_for("verify")
table = DeltaTable(str(TABLE))
ids = sorted(table.to_pyarrow_table().column("id").to_pylist())
check("rows: the base, the compacted ones and the run's, each once", ids, list(range(BASE_ROWS)) + list(range(1000, 1000 + RUN_ROWS)))
missing = [uri for uri in table.file_uris() if not Path(uri.removeprefix("file://")).exists()]
check("every active file is on disk", missing, [])
history = [h.get("operation") for h in table.history()]
check("the log holds the OPTIMIZE and the run's commit after it", history.index("OPTIMIZE") > history.index("WRITE"), True)

print(f"{len(FAILURES)} check(s) failed: " + "; ".join(FAILURES) if FAILURES else "delta-rs reads the table whole.")
sys.stdout.flush()
os._exit(1 if FAILURES else 0)
