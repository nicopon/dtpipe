"""Reads back, with Spark and Delta Lake, the Delta tables readback_delta.sh had dtpipe write under argv[1].

Run through spark-submit inside a pinned image by readback_delta.sh --spark; never on the host. It checks what Spark
reads of each table against what delta_rs.py checks in full: the row count, the column types and a digest of the
rows. Exits 1 after the last check when any failed.
"""

import sys

from pyspark.sql import SparkSession

ROOT = sys.argv[1]
FAILURES: list[str] = []

spark = (
    SparkSession.builder.appName("dtpipe-delta-readback")
    .master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def check(table: str, what: str, actual, expected) -> None:
    if actual == expected:
        print(f"  ok   {table}: {what}")
    else:
        FAILURES.append(f"{table}: {what}")
        print(f"  FAIL {table}: {what}\n       expected {expected!r}\n       actual   {actual!r}")


def read(name: str):
    return spark.read.format("delta").load(f"{ROOT}/{name}")


types = read("types")
check("types", "rows", types.count(), 4)
check("types", "column types", [(f.name, f.dataType.simpleString()) for f in types.schema.fields], [
    ("flag", "boolean"), ("tiny", "tinyint"), ("small", "smallint"), ("id", "int"), ("big", "bigint"),
    ("ratio", "float"), ("measure", "double"), ("amount", "decimal(10,2)"), ("precise", "decimal(38,18)"),
    ("label", "string"), ("payload", "binary"), ("day", "date"), ("instant", "timestamp"), ("local_at", "timestamp_ntz"),
    ("scores", "array<int>"), ("prices", "array<decimal(10,2)>"), ("words", "array<string>"), ("blobs", "array<binary>"),
])
check("types", "lists of text and binary of row 1", [str(v) for v in types.where("id = 1").select("words", "blobs").first()], [
    "['a', None, '']", "[bytearray(b'\\x00'), None, bytearray(b'')]"])
check("types", "values of row 1", [str(v) for v in types.where("id = 1").select(
    "amount", "precise", "day", "instant", "local_at").first()], [
    "12.34", "1.234560000000000000", "2024-02-29", "2024-07-02 09:00:00.123456", "2024-07-02 09:00:00.123456"])
check("types", "rows the statistics keep for id >= 100", sorted(r.id for r in types.where("id >= 100").collect()), [100, 101])

upserted = read("types-upserted")
check("types-upserted", "rows", upserted.count(), 4)
check("types-upserted", "values of row 1, rewritten", [str(v) for v in upserted.where("id = 1").select(
    "flag", "tiny", "big", "amount", "precise", "label", "payload", "day", "instant", "local_at", "scores", "prices").first()], [
    "True", "-5", "5000000000", "12.34", "1.234560000000000000", "héllo", "bytearray(b'\\x00\\x01')", "2024-02-29",
    "2024-07-02 09:00:00.123456", "2024-07-02 09:00:00.123456", "[1, 2]", "[Decimal('4.29')]"])
check("types-upserted", "label of row 2", upserted.where("id = 2").first().label, "two")

keyed = read("keyed")
check("keyed", "rows", sorted((r.id, r.label, str(r.amount)) for r in keyed.collect()), [
    (1, "a", "10.00"), (2, "B", "22.00"), (3, "c", "30.00"), (4, "d", "40.00"), (5, "e", "50.00")])
check("delete-insert", "rows", [tuple(r) for r in read("delete-insert").collect()], [(3, "c")])

utc = read("utc")
check("utc", "column types", [(f.name, f.dataType.simpleString()) for f in utc.schema.fields], [("id", "int"), ("local_at", "timestamp")])
check("utc", "value", str(utc.first().local_at), "2024-07-02 09:00:00.123456")

replaced = read("replaced")
check("replaced", "rows after the Recreate", [tuple(r) for r in replaced.collect()], [(7,)])
check("empty", "rows", read("empty").count(), 0)
check("concurrent", "rows", read("concurrent").select("id").distinct().count(), 4001)

check("checkpointed-10", "rows", sorted(r.id for r in read("checkpointed-10").collect()), [100])
check("checkpointed", "rows", sorted(r.id for r in read("checkpointed").collect()), list(range(100, 111)))

if FAILURES:
    print(f"{len(FAILURES)} check(s) failed: " + "; ".join(FAILURES))
    sys.exit(1)
print("Spark reads back every table.")
