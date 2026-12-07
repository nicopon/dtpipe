"""Writes the Delta fixture tables that delta-rs produces, each under the directory given as argv[1].

Run by generate_delta_fixtures.sh inside a pinned image; never on the host. Every value is a literal, so
a second run writes the same rows: only the identifiers and timestamps a writer stamps differ.
"""

import datetime as dt
import decimal
import sys
from pathlib import Path

import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

OUT = Path(sys.argv[1])
UTC = dt.timezone.utc


def simple() -> None:
    """One commit holding every column type the type table accepts."""
    schema = pa.schema([
        ("flag", pa.bool_()),
        ("tiny", pa.int8()),
        ("small", pa.int16()),
        ("id", pa.int32()),
        ("big", pa.int64()),
        ("ratio", pa.float32()),
        ("measure", pa.float64()),
        ("amount", pa.decimal128(10, 2)),
        ("label", pa.string()),
        ("payload", pa.binary()),
        ("day", pa.date32()),
        ("at", pa.timestamp("us", tz="UTC")),
        ("scores", pa.list_(pa.int32())),
    ])
    rows = {
        "flag": [True, False, None],
        "tiny": [1, -2, None],
        "small": [300, -300, None],
        "id": [1, 2, 3],
        "big": [10_000_000_000, -1, None],
        "ratio": [1.5, -0.25, None],
        "measure": [3.25, 1e10, None],
        "amount": [decimal.Decimal("12.34"), decimal.Decimal("-0.01"), None],
        "label": ["alpha", "beta", None],
        "payload": [b"\x00\x01", b"", None],
        "day": [dt.date(2024, 2, 29), dt.date(1970, 1, 1), None],
        "at": [dt.datetime(2024, 2, 29, 12, 30, tzinfo=UTC), dt.datetime(1970, 1, 1, tzinfo=UTC), None],
        "scores": [[1, 2], [], None],
    }
    write_deltalake(OUT / "simple", pa.table(rows, schema=schema))


def checkpointed() -> None:
    """Twelve commits, a checkpoint at version 9, a DELETE after it, and one application transaction."""
    path = OUT / "checkpointed"
    schema = pa.schema([("id", pa.int64()), ("batch", pa.int32())])
    for version in range(10):
        rows = pa.table({"id": [version * 10 + i for i in range(5)], "batch": [version] * 5}, schema=schema)
        write_deltalake(
            path, rows, mode="append",
            commit_properties=CommitProperties(app_transactions=[Transaction(app_id="fixture-app", version=version)]))
    DeltaTable(path).create_checkpoint()
    write_deltalake(
        path, pa.table({"id": [100, 101], "batch": [10, 10]}, schema=schema), mode="append",
        commit_properties=CommitProperties(app_transactions=[Transaction(app_id="fixture-app", version=10)]))
    DeltaTable(path).delete("batch = 3")


def timestamp_ntz() -> None:
    """A wall-clock column, which needs the timestampNtz feature."""
    schema = pa.schema([("id", pa.int32()), ("local_at", pa.timestamp("us"))])
    rows = {"id": [1, 2], "local_at": [dt.datetime(2024, 3, 31, 2, 30), None]}
    write_deltalake(OUT / "timestamp_ntz", pa.table(rows, schema=schema))


def partitioned() -> None:
    """A table partitioned by a text column whose values need encoding in a path, and a null partition.

    The checkpoint at version 0 carries the partition columns and values; version 1 adds a file after it.
    """
    path = OUT / "partitioned"
    schema = pa.schema([("id", pa.int32()), ("region", pa.string())])
    rows = {"id": [1, 2, 3, 4], "region": ["north", "south east", "south east", None]}
    write_deltalake(path, pa.table(rows, schema=schema), partition_by=["region"])
    DeltaTable(path).create_checkpoint()
    write_deltalake(path, pa.table({"id": [5], "region": ["south east"]}, schema=schema), mode="append")


def append_only() -> None:
    """A table whose property delta.appendOnly is true."""
    schema = pa.schema([("id", pa.int32())])
    write_deltalake(
        OUT / "append_only", pa.table({"id": [1, 2]}, schema=schema),
        configuration={"delta.appendOnly": "true"})


simple()
checkpointed()
timestamp_ntz()
partitioned()
append_only()
