"""The third party of readback_iceberg.sh: pyiceberg and DuckDB, over the script's own catalog.

Run inside a pinned image by readback_iceberg.sh; never on the host. `prepare` writes the tables dtpipe reads,
`snapshot` prints the first snapshot of one of them, and `check` reads back the tables dtpipe wrote and judges what it
read into /work/read. Each check names the table and what differs, and `check` exits 1 after the last one when any failed.
"""

import datetime as dt
import decimal
import json
import re
import sys
import uuid
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import DateType, LongType, NestedField, StringType

UTC = dt.timezone.utc
READ = Path("/work/read")
FAILURES: list[str] = []
GUID = uuid.UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")

catalog = load_catalog("readback", **{
    "type": "rest", "uri": "http://store:8181", "warehouse": "s3://lakehouse", "credential": "readback:readback-secret",
    "s3.endpoint": "http://store:8333", "s3.access-key-id": "readback", "s3.secret-access-key": "readback-secret",
    "s3.region": "us-east-1",
})


def duck() -> duckdb.DuckDBPyConnection:
    """DuckDB with the catalog attached as `lake`."""
    connection = duckdb.connect()
    connection.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs; SET TimeZone = 'UTC'")
    connection.execute("""CREATE SECRET (TYPE s3, KEY_ID 'readback', SECRET 'readback-secret', ENDPOINT 'store:8333',
        URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    connection.execute("""CREATE SECRET catalog (TYPE iceberg, CLIENT_ID 'readback', CLIENT_SECRET 'readback-secret',
        OAUTH2_SERVER_URI 'http://store:8181/v1/oauth/tokens')""")
    connection.execute("""ATTACH 's3://lakehouse' AS lake (TYPE iceberg, ENDPOINT 'http://store:8181', SECRET catalog,
        ACCESS_DELEGATION_MODE 'none')""")
    return connection


def check(table: str, what: str, actual, expected) -> None:
    if actual == expected:
        print(f"  ok   {table}: {what}")
    else:
        FAILURES.append(f"{table}: {what}")
        print(f"  FAIL {table}: {what}\n       expected {expected!r}\n       actual   {actual!r}")


# ---- The tables dtpipe has no way to create ----------------------------------------------------------------------------

def prepare() -> None:
    catalog.create_namespace("readback")

    regions = Schema(NestedField(1, "id", LongType()), NestedField(2, "region", StringType()), NestedField(3, "day", DateType()))
    spec = PartitionSpec(PartitionField(2, 1000, IdentityTransform(), "region"), PartitionField(3, 1001, MonthTransform(), "day_month"))
    partitioned = catalog.create_table("readback.partitioned", regions, partition_spec=spec)
    partitioned.append(pa.table({
        "id": pa.array([1, 2, 3, 4], pa.int64()),
        "region": ["north", "south", None, "north"],
        "day": [dt.date(2024, 1, 5), dt.date(2024, 1, 6), dt.date(2024, 2, 7), dt.date(2024, 1, 8)],
    }))

    # A column renamed, one added and one widened after the first file: the file knows none of it.
    evolved = catalog.create_table("readback.evolved", pa.schema([("id", pa.int32()), ("name", pa.string()), ("gone", pa.string())]))
    evolved.append(pa.table({"id": pa.array([1, 2], pa.int32()), "name": ["a", "b"], "gone": ["x", "y"]}))
    with evolved.update_schema() as update:
        update.rename_column("name", "label")
        update.update_column("id", LongType())
        update.delete_column("gone")
        update.add_column("note", StringType())
    evolved.append(pa.table({"id": pa.array([3_000_000_000], pa.int64()), "label": ["c"], "note": ["new"]}))

    # DuckDB deletes rows by writing a file of positions beside the data file, which stays as it was.
    connection = duck()
    for name in ("deleted", "untouched"):
        table = catalog.create_table(f"readback.{name}", pa.schema([("id", pa.int64()), ("label", pa.string())]))
        table.append(pa.table({"id": pa.array(range(1, 11), pa.int64()), "label": [f"row {i}" for i in range(1, 11)]}))
        connection.execute(f"DELETE FROM lake.readback.{name} WHERE id IN (3, 4, 10)")
        summary = catalog.load_table(f"readback.{name}").current_snapshot().summary
        if summary["total-delete-files"] == "0":
            sys.exit(f"DuckDB deleted the rows of {name} without a delete file: the table tests nothing.")


# ---- What dtpipe wrote and read ----------------------------------------------------------------------------------------

def full_row(identifier: int, label: str) -> dict:
    return {
        "flag": True, "tiny": -5, "small": -300, "unsigned": 4_000_000_000, "id": identifier, "big": 5_000_000_000,
        "ratio": 1.5, "measure": 2.25, "amount": decimal.Decimal("12.34"), "precise": decimal.Decimal("1.234560000000000000"),
        "label": label, "payload": b"\x00\x01", "guid": GUID, "day": dt.date(2024, 2, 29),
        "instant": dt.datetime(2024, 7, 2, 9, 0, 0, 123456, tzinfo=UTC), "local_at": dt.datetime(2024, 7, 2, 9, 0, 0, 123456),
        "scores": [1, None, 2], "words": ["a", None, ""], "point": {"a": 1, "b": "x"}, "tags": {"k": 1}, "guids": [GUID],
    }


TYPES = {
    "flag": "boolean", "tiny": "int", "small": "int", "unsigned": "long", "id": "int", "big": "long", "ratio": "float",
    "measure": "double", "amount": "decimal(10, 2)", "precise": "decimal(38, 18)", "label": "string", "payload": "binary",
    "guid": "uuid", "day": "date", "instant": "timestamptz", "local_at": "timestamp", "scores": "list<int>",
    "words": "list<string>", "point": "struct<a: int, b: string>", "tags": "map<string, int>", "guids": "list<uuid>",
}

PARTITIONED = [
    (1, "north", dt.date(2024, 1, 9)), (2, "south", dt.date(2024, 1, 6)), (3, None, dt.date(2024, 2, 7)),
    (4, "north", dt.date(2024, 1, 8)), (5, "north", dt.date(2024, 3, 1)), (6, "west", dt.date(2024, 3, 2)),
]
KEPT = [(i, f"row {i}") for i in (1, 2, 5, 6, 7, 8, 9)]


def of_pyiceberg(name: str, order_by: str = "id") -> list[dict]:
    rows = catalog.load_table(f"readback.{name}").scan().to_arrow().to_pylist()
    for row in rows:
        # An Arrow map reads as pairs, and a UUID as its bytes when pyarrow has no such type.
        for column, value in row.items():
            if column == "tags" and value is not None: row[column] = dict(value)
            if column == "guid" and isinstance(value, bytes): row[column] = uuid.UUID(bytes=value)
            if column == "guids" and value is not None: row[column] = [v if isinstance(v, uuid.UUID) else uuid.UUID(bytes=v) for v in value]
            if column == "point" and value is not None: row[column] = dict(value)
    return sorted(rows, key=lambda r: r[order_by])


def read_by_dtpipe(name: str) -> list[dict]:
    return sorted((json.loads(line) for line in (READ / f"{name}.jsonl").read_text().splitlines()), key=lambda r: r["id"])


def judge() -> None:
    connection = duck()

    def of_duck(name: str, columns: str = "*", tail: str = "ORDER BY id") -> list[tuple]:
        return connection.execute(f"SELECT {columns} FROM lake.readback.{name} {tail}").fetchall()

    def both(name: str, what: str, expected: list[tuple], columns: list[str]) -> None:
        check(name, f"{what}, pyiceberg", [tuple(r[c] for c in columns) for r in of_pyiceberg(name, columns[0])], expected)
        check(name, f"{what}, DuckDB", of_duck(name, ", ".join(columns), f"ORDER BY {columns[0]}"), expected)

    types = catalog.load_table("readback.types")
    expected = [full_row(1, "héllo"), full_row(2, "two")]
    check("types", "columns", {f.name: re.sub(r"\d+: |optional ", "", str(f.field_type)) for f in types.schema().fields}, TYPES)
    check("types", "rows, pyiceberg", of_pyiceberg("types"), expected)
    check("types", "rows, DuckDB", [dict(zip(TYPES, row)) for row in of_duck("types", ", ".join(TYPES))], expected)
    first = types.scan(snapshot_id=types.history()[0].snapshot_id).to_arrow().sort_by("id").to_pylist()[1]
    check("types", "a row of nulls in the first snapshot", first, {c: 2 if c == "id" else None for c in TYPES})
    check("types", "a filter on a text, pyiceberg", types.scan(row_filter="label = 'two'").to_arrow().num_rows, 1)
    both("times", "a time of day", [(1, dt.time(10, 11, 12, 123456))], ["id", "tod"])

    digest = "count(*), count(DISTINCT label), sum(n)::BIGINT, min(label), max(payload), sum(ratio), sum(amount)"
    source = """(SELECT i AS id, i * 7 % 1000003 AS n, md5(i::VARCHAR) AS label, md5(i::VARCHAR)::BLOB AS payload, i / 8.0 AS ratio,
        (i % 100000 / 100.0)::DECIMAL(10,2) AS amount FROM range(500000) t(i))"""
    want = connection.execute(f"SELECT {digest} FROM {source}").fetchall()
    wide = catalog.load_table("readback.wide").scan().to_arrow()
    check("wide", "rows, DuckDB", of_duck("wide", digest, ""), want)
    check("wide", "rows, pyiceberg", duckdb.sql(f"SELECT {digest} FROM wide").fetchall(), want)
    check("wide", "a filter that skips files, DuckDB", of_duck("wide", "count(*)", "WHERE id >= 499990"), [(10,)])

    amount = decimal.Decimal
    both("keyed", "an Upsert, then an Ignore",
         [(1, "a", amount("10.00")), (2, "B", amount("22.00")), (3, "c", amount("30.00")), (4, "d", amount("40.00")), (5, "e", amount("50.00"))],
         ["id", "label", "amount"])
    both("replaced", "a Truncate", [(3, "c")], ["id", "label"])
    both("recreated", "a Recreate that gives a column another type", [(7,)], ["label"])
    recreated = catalog.load_table("readback.recreated")
    before = recreated.scan(snapshot_id=recreated.history()[0].snapshot_id).to_arrow().sort_by("id").to_pylist()
    check("recreated", "the snapshot before it", before, [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}])
    both("empty", "no row", [], ["id", "label"])

    both("partitioned", "rows added and replaced", PARTITIONED, ["id", "region", "day"])
    check("partitioned", "a filter on a partition, pyiceberg",
          catalog.load_table("readback.partitioned").scan(row_filter="region = 'north'").to_arrow().num_rows, 3)
    both("deleted", "an Upsert over a delete file", [(1, "row 1"), (2, "again")] + KEPT[2:], ["id", "label"])

    appended = [r["id"] for r in of_pyiceberg("concurrent")]
    check("concurrent", "every row of four runs at once", appended, list(range(4001)))
    check("concurrent", "snapshots", len(catalog.load_table("readback.concurrent").history()), 5)

    print("  what dtpipe read")
    check("evolved", "a column renamed, one widened, one added", read_by_dtpipe("evolved"), [
        {"id": 1, "label": "a", "note": None}, {"id": 2, "label": "b", "note": None}, {"id": 3_000_000_000, "label": "c", "note": "new"}])
    check("evolved", "its first snapshot", read_by_dtpipe("evolved-first"), [
        {"id": 1, "name": "a", "gone": "x"}, {"id": 2, "name": "b", "gone": "y"}])
    check("untouched", "no row a delete file deletes", read_by_dtpipe("untouched"), [{"id": i, "label": label} for i, label in KEPT])
    check("deleted", "the rows after the Upsert", [r["id"] for r in read_by_dtpipe("deleted")], [i for i, _ in KEPT])
    check("partitioned", "rows", read_by_dtpipe("partitioned"),
          [{"id": i, "region": region, "day": day.isoformat()} for i, region, day in PARTITIONED])
    if (READ / "spark_vectors.jsonl").exists():
        check("spark_vectors", "no row a deletion vector deletes", read_by_dtpipe("spark_vectors"),
              [{"id": i, "label": f"row {i}"} for i in range(100) if i % 3 != 0])


if sys.argv[1] == "prepare":
    prepare()
elif sys.argv[1] == "snapshot":
    print(catalog.load_table("readback.evolved").history()[0].snapshot_id)
else:
    judge()
    if FAILURES:
        sys.exit(f"{len(FAILURES)} check(s) failed: " + "; ".join(FAILURES))
