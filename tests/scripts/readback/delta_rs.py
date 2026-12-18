"""Reads back, with delta-rs (Python `deltalake`), the Delta tables readback_delta.sh had dtpipe write under argv[1].

Run inside a pinned image by readback_delta.sh; never on the host. Each check names the table and what differs, and
the script exits 1 after the last one when any failed, 0 when none did.
"""

import datetime as dt
import decimal
import json
import os
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable

ROOT = Path(sys.argv[1])
UTC = dt.timezone.utc
FAILURES: list[str] = []


def check(table: str, what: str, actual, expected) -> None:
    if actual == expected:
        print(f"  ok   {table}: {what}")
    else:
        FAILURES.append(f"{table}: {what}")
        print(f"  FAIL {table}: {what}\n       expected {expected!r}\n       actual   {actual!r}")


def types_of(table: DeltaTable) -> dict:
    """Each column's Delta type as the schema spells it: a name, or the JSON object of an array."""
    return {f["name"]: f["type"] for f in json.loads(table.schema().to_json())["fields"]}


def rows(table: DeltaTable, order_by: str = "id", **kwargs) -> list[dict]:
    return sorted(table.to_pyarrow_dataset().to_table(**kwargs).to_pylist(), key=lambda r: r[order_by])


def protocol(table: DeltaTable) -> tuple:
    p = table.protocol()
    return p.min_reader_version, p.min_writer_version, sorted(p.reader_features or []), sorted(p.writer_features or [])


def first_rows() -> list[dict]:
    return [
        {
            "flag": True, "tiny": -5, "small": -300, "id": 1, "big": 5_000_000_000, "ratio": 1.5, "measure": 2.25,
            "amount": decimal.Decimal("12.34"), "precise": decimal.Decimal("1.234560000000000000"), "label": "héllo",
            "payload": b"\x00\x01", "day": dt.date(2024, 2, 29),
            "instant": dt.datetime(2024, 7, 2, 9, 0, 0, 123456, tzinfo=UTC),
            "local_at": dt.datetime(2024, 7, 2, 9, 0, 0, 123456),
            "scores": [1, 2], "prices": [decimal.Decimal("4.29")],
            "words": ["a", None, ""], "blobs": [b"\x00", None, b""],
        },
        {
            "flag": None, "tiny": None, "small": None, "id": 2, "big": None, "ratio": None, "measure": None,
            "amount": None, "precise": None, "label": None, "payload": None, "day": None, "instant": None, "local_at": None,
            "scores": None, "prices": None, "words": None, "blobs": None,
        },
    ]


def appended_rows() -> list[dict]:
    return [
        {
            "flag": False, "tiny": 127, "small": 32767, "id": 100, "big": -1, "ratio": -0.25, "measure": 1e10,
            "amount": decimal.Decimal("-0.01"), "precise": decimal.Decimal("-12345678901234567.891000000000000000"),
            "label": "z", "payload": b"\xff", "day": dt.date(1969, 12, 31),
            "instant": dt.datetime(1970, 1, 1, tzinfo=UTC), "local_at": dt.datetime(1969, 12, 31, 23, 59, 59, 999999),
            "scores": [], "prices": [None], "words": [], "blobs": [None],
        },
        {
            "flag": True, "tiny": -128, "small": -32768, "id": 101, "big": 9_223_372_036_854_775_807, "ratio": 0.5,
            "measure": -0.5, "amount": decimal.Decimal("99999999.99"), "precise": decimal.Decimal("0E-18"),
            "label": "", "payload": b"abc", "day": dt.date(9999, 12, 31),
            "instant": dt.datetime(2262, 4, 11, 23, 47, 16, 854775, tzinfo=UTC),
            "local_at": dt.datetime(1, 1, 1),
            "scores": [None, 3], "prices": [], "words": ["héllo", "b"], "blobs": [b"abc", b"\xff"],
        },
    ]


def check_types() -> None:
    """Every type the writer takes, created under --delta-wall-clock ntz, then a second Append."""
    name = "types"
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 1)
    check(name, "protocol", protocol(table), (3, 7, ["timestampNtz"], ["timestampNtz"]))
    check(name, "Delta types", types_of(table), {
        "flag": "boolean", "tiny": "byte", "small": "short", "id": "integer", "big": "long", "ratio": "float",
        "measure": "double", "amount": "decimal(10,2)", "precise": "decimal(38,18)", "label": "string",
        "payload": "binary", "day": "date", "instant": "timestamp", "local_at": "timestamp_ntz",
        "scores": {"type": "array", "elementType": "integer", "containsNull": True},
        "prices": {"type": "array", "elementType": "decimal(10,2)", "containsNull": True},
        "words": {"type": "array", "elementType": "string", "containsNull": True},
        "blobs": {"type": "array", "elementType": "binary", "containsNull": True},
    })
    check(name, "rows", rows(table), first_rows() + appended_rows())

    # A filter skips the files whose statistics exclude it: wrong bounds would skip rows that match.
    check(name, "rows the statistics keep for id >= 100", rows(table, filter=pc.field("id") >= 100), appended_rows())
    check(name, "rows the statistics keep for instant < 2000", [r["id"] for r in rows(
        table, filter=pc.field("instant") < dt.datetime(2000, 1, 1, tzinfo=UTC))], [100])
    check(name, "rows the statistics keep for local_at > 2024-07-02 09:00", [r["id"] for r in rows(
        table, filter=pc.field("local_at") > dt.datetime(2024, 7, 2, 9))], [1])

    actions = pa.record_batch(DeltaTable(str(ROOT / name)).get_add_actions(flatten=True)).to_pylist()
    bounds = sorted((a["num_records"], a["min.id"], a["max.id"], a["null_count.label"]) for a in actions)
    check(name, "statistics of each file (records, min id, max id, null labels)", bounds, [(2, 1, 2, 1), (2, 100, 101, 0)])

    history = table.history()
    check(name, "commit operations", [h.get("operation") for h in history], ["WRITE", "WRITE"])
    check(name, "engine", sorted({str(h.get("engineInfo", "")).split("/")[0] for h in history}), ["dtpipe"])


def upserted_row() -> dict:
    return {
        "flag": False, "tiny": 1, "small": 2, "id": 2, "big": 3, "ratio": 0.75, "measure": 0.125,
        "amount": decimal.Decimal("1.00"), "precise": decimal.Decimal("2.500000000000000000"), "label": "two",
        "payload": b"\x02", "day": dt.date(2024, 3, 1), "instant": dt.datetime(2024, 3, 1, tzinfo=UTC),
        "local_at": dt.datetime(2024, 3, 1), "scores": [2], "prices": [decimal.Decimal("2.00")],
        "words": ["two"], "blobs": [b"\x02"],
    }


def check_types_upserted() -> None:
    """The types table, then an Upsert of id 2, which rewrites the file of ids 1 and 2 and keeps row 1 whole."""
    name = "types-upserted"
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 2)
    check(name, "rows", rows(table), [first_rows()[0], upserted_row()] + appended_rows())
    check(name, "rows the statistics keep for id <= 2", rows(table, filter=pc.field("id") <= 2), [first_rows()[0], upserted_row()])

    actions = pa.record_batch(table.get_add_actions(flatten=True)).to_pylist()
    bounds = sorted((a["num_records"], a["min.id"], a["max.id"], a["null_count.label"]) for a in actions)
    check(name, "statistics of each file (records, min id, max id, null labels)", bounds,
          [(1, 1, 1, 0), (1, 2, 2, 0), (2, 100, 101, 0)])
    check(name, "commit operations", [h.get("operation") for h in table.history()], ["MERGE", "WRITE", "WRITE"])


def check_keyed() -> None:
    """An Upsert over a key held twice and a new one, then an Ignore of a key held and a new one."""
    name = "keyed"
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 3)
    check(name, "rows", [(r["id"], r["label"], r["amount"]) for r in rows(table)], [
        (1, "a", decimal.Decimal("10.00")), (2, "B", decimal.Decimal("22.00")), (3, "c", decimal.Decimal("30.00")),
        (4, "d", decimal.Decimal("40.00")), (5, "e", decimal.Decimal("50.00"))])
    check(name, "version 2, after the Upsert", [(r["id"], r["label"]) for r in rows(DeltaTable(str(ROOT / name), version=2))],
          [(1, "a"), (2, "B"), (3, "c"), (4, "d")])
    history = table.history()
    check(name, "commit operations", [h.get("operation") for h in history], ["MERGE", "MERGE", "WRITE", "WRITE"])
    check(name, "MERGE predicate", history[0].get("operationParameters", {}).get("predicate"), "target.id = source.id")

    name = "delete-insert"
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 1)
    check(name, "rows", rows(table), [{"id": 3, "label": "c"}])
    check(name, "active files", len(table.file_uris()), 1)


def check_utc() -> None:
    """A wall clock written under --delta-wall-clock utc: the same digits, as an instant in UTC."""
    name = "utc"
    table = DeltaTable(str(ROOT / name))
    check(name, "protocol", protocol(table), (1, 2, [], []))
    check(name, "Delta types", types_of(table), {"id": "integer", "local_at": "timestamp"})
    check(name, "rows", rows(table), [{"id": 1, "local_at": dt.datetime(2024, 7, 2, 9, 0, 0, 123456, tzinfo=UTC)}])


def check_replaced() -> None:
    """Created with three rows, truncated to two, then recreated with other columns."""
    name = "replaced"
    table = DeltaTable(str(ROOT / name), version=1)
    check(name, "version 1, after the Truncate", rows(table), [{"id": 4, "label": "d"}, {"id": 5, "label": "e"}])
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 2)
    check(name, "Delta types after the Recreate", types_of(table), {"code": "long"})
    check(name, "rows after the Recreate", rows(table, order_by="code"), [{"code": 7}])
    check(name, "active files", len(table.file_uris()), 1)


def check_empty() -> None:
    """A run with no row creates version 0 with no file; an Append with no row adds no version."""
    name = "empty"
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 0)
    check(name, "Delta types", types_of(table), {"id": "integer", "label": "string"})
    check(name, "rows", table.to_pyarrow_table().num_rows, 0)


def check_concurrent() -> None:
    """Four processes appending at once: one version each, no row lost."""
    name = "concurrent"
    table = DeltaTable(str(ROOT / name))
    check(name, "version", table.version(), 4)
    ids = table.to_pyarrow_table().column("id").to_pylist()
    check(name, "rows", sorted(ids), list(range(4001)))


def check_checkpoints() -> None:
    """Versions 10 and 20 are checkpointed, their earlier commits deleted: the checkpoint is all a reader has."""
    table = DeltaTable(str(ROOT / "checkpointed-10"))
    check("checkpointed-10", "version", table.version(), 10)
    check("checkpointed-10", "rows", [r["id"] for r in rows(table)], [100])
    check("checkpointed-10", "active files", len(table.file_uris()), 1)

    table = DeltaTable(str(ROOT / "checkpointed"))
    check("checkpointed", "version", table.version(), 20)
    check("checkpointed", "rows", [r["id"] for r in rows(table)], list(range(100, 111)))
    check("checkpointed", "active files", len(table.file_uris()), 11)
    check("checkpointed", "Delta types", types_of(table), {"id": "integer"})
    check("checkpointed", "protocol", protocol(table), (1, 2, [], []))
    last = json.loads((ROOT / "checkpointed" / "_delta_log" / "_last_checkpoint").read_text())
    check("checkpointed", "_last_checkpoint (version, active files)", (last["version"], last["numOfAddFiles"]), (20, 11))


for run in (check_types, check_types_upserted, check_utc, check_replaced, check_keyed, check_empty, check_checkpoints,
            check_concurrent):
    run()

if FAILURES:
    print(f"{len(FAILURES)} check(s) failed: " + "; ".join(FAILURES))
else:
    print("delta-rs reads back every table.")
sys.stdout.flush()
sys.stderr.flush()
# Leaves without the interpreter's shutdown, where Arrow's CPU thread pool, once a delta-rs dataset has run on it, can abort
# the process ("terminate called without an active exception").
os._exit(1 if FAILURES else 0)
