"""Reads back, with Spark and Iceberg, the tables readback_iceberg.sh had dtpipe write, and writes one it reads.

Run through spark-submit inside a pinned image by readback_iceberg.sh --spark; never on the host. Spark keeps its default
settings, vectorized reads included, since those are what a person's session has. Exits 1 after the last check when any
failed.
"""

import datetime as dt
import decimal
import sys

from pyspark.sql import SparkSession

FAILURES: list[str] = []
GUID = "6f9619ff-8b86-d011-b42d-00c04fc964ff"

builder = SparkSession.builder.appName("dtpipe-iceberg-readback").master("local[2]")
for key, value in {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lake.type": "rest",
    "spark.sql.catalog.lake.uri": "http://store:8181",
    "spark.sql.catalog.lake.warehouse": "s3://lakehouse",
    "spark.sql.catalog.lake.credential": "readback:readback-secret",
    "spark.sql.catalog.lake.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
    "spark.sql.catalog.lake.s3.endpoint": "http://store:8333",
    "spark.sql.catalog.lake.s3.path-style-access": "true",
    "spark.sql.catalog.lake.s3.access-key-id": "readback",
    "spark.sql.catalog.lake.s3.secret-access-key": "readback-secret",
    "spark.sql.catalog.lake.client.region": "us-east-1",
    "spark.sql.session.timeZone": "UTC",
    "spark.ui.enabled": "false",
}.items():
    builder = builder.config(key, value)
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def check(table: str, what: str, read, expected) -> None:
    try:
        actual = read()
    except Exception as error:  # noqa: BLE001 - a table Spark cannot read is a failed check, not the end of them
        actual = str(error).split("Caused by")[-1][:400]
    if actual == expected:
        print(f"  ok   {table}: {what}")
    else:
        FAILURES.append(f"{table}: {what}")
        print(f"  FAIL {table}: {what}\n       expected {expected!r}\n       actual   {actual!r}")


def rows(query: str) -> list[tuple]:
    return [tuple(row) for row in spark.sql(query).collect()]


first = dict(
    flag=True, tiny=-5, small=-300, unsigned=4_000_000_000, id=1, big=5_000_000_000, ratio=1.5, measure=2.25,
    amount=decimal.Decimal("12.34"), precise=decimal.Decimal("1.234560000000000000"), label="héllo", payload=bytearray(b"\x00\x01"),
    guid=GUID, day=dt.date(2024, 2, 29), instant=dt.datetime(2024, 7, 2, 9, 0, 0, 123456),
    local_at=dt.datetime(2024, 7, 2, 9, 0, 0, 123456), scores=[1, None, 2], words=["a", None, ""], point=(1, "x"), tags={"k": 1}, guids=[GUID],
)
for column, value in first.items():
    check("types", column, lambda c=column: rows(f"SELECT {c} FROM lake.readback.types WHERE id = 1"), [(value,)])

# One column at a time: a scan of several could hide the one Spark reads another way.
for column, digest in {
    "id": "sum(id)", "n": "sum(n)", "label": "count(DISTINCT label)", "payload": "count(DISTINCT payload)", "ratio": "sum(ratio)", "amount": "sum(amount)",
}.items():
    source = "SELECT id, id * 7 % 1000003 AS n, md5(CAST(id AS STRING)) AS label, md5(CAST(id AS STRING)) AS payload, " \
             "id / 8.0D AS ratio, CAST(id % 100000 / 100.0 AS DECIMAL(10, 2)) AS amount FROM range(500000)"
    check("wide", column, lambda d=digest: rows(f"SELECT {d} FROM lake.readback.wide"), rows(f"SELECT {digest} FROM ({source})"))

check("keyed", "rows", lambda: rows("SELECT id, label FROM lake.readback.keyed ORDER BY id"), [(1, "a"), (2, "B"), (3, "c"), (4, "d"), (5, "e")])
check("recreated", "rows", lambda: rows("SELECT label FROM lake.readback.recreated"), [(7,)])
check("empty", "rows", lambda: rows("SELECT * FROM lake.readback.empty"), [])

spark.sql("""CREATE TABLE lake.readback.spark_vectors (id BIGINT, label STRING) USING iceberg
             TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')""")
spark.sql("INSERT INTO lake.readback.spark_vectors SELECT id, concat('row ', id) FROM range(0, 100, 1, 1)")
spark.sql("DELETE FROM lake.readback.spark_vectors WHERE id % 3 = 0")
check("spark_vectors", "a delete file beside the data", lambda: rows("SELECT count(*) > 0 FROM lake.readback.spark_vectors.delete_files"), [(True,)])

if FAILURES:
    sys.exit(f"{len(FAILURES)} check(s) failed: " + "; ".join(FAILURES))
