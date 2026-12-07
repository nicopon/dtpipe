"""Writes the Delta fixture tables that Spark with Delta Lake produces, each under the directory given as argv[1].

Run by generate_delta_fixtures.sh through spark-submit inside a pinned image; never on the host. Every value is a
literal and each statement writes one file, so a second run writes the same rows: only the identifiers and
timestamps a writer stamps differ.
"""

import sys

from pyspark.sql import SparkSession

OUT = sys.argv[1]

spark = (
    SparkSession.builder.appName("dtpipe-delta-fixtures")
    .master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def table(name: str) -> str:
    return f"delta.`{OUT}/{name}`"


def sql(*statements: str) -> None:
    for statement in statements:
        spark.sql(statement)


# Two DELETEs on one file: the first gives it a deletion vector, the second replaces it with a wider one. The
# checkpoint at version 3 holds the first; the second is read from its commit.
dv = table("deletion_vectors")
sql(
    f"CREATE TABLE {dv} (id INT, label STRING) USING DELTA "
    "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true', 'delta.checkpointInterval' = '3')",
    f"INSERT INTO {dv} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (6, 'f')",
    f"INSERT INTO {dv} VALUES (7, 'g'), (8, 'h')",
    f"DELETE FROM {dv} WHERE id = 2",
    f"DELETE FROM {dv} WHERE id IN (4, 5)",
)

# Column mapping by name, with a column whose name only column mapping allows.
cm = table("column_mapping")
sql(
    f"CREATE TABLE {cm} (id INT, `display name` STRING) USING DELTA "
    "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')",
    f"INSERT INTO {cm} VALUES (1, 'x'), (2, 'y')",
)

check = table("check_constraint")
sql(
    f"CREATE TABLE {check} (id INT, qty INT) USING DELTA",
    f"INSERT INTO {check} VALUES (1, 10)",
    f"ALTER TABLE {check} ADD CONSTRAINT positive_qty CHECK (qty > 0)",
)

# Spark's DDL refuses a generated column under this catalog, so the table is created by the DeltaTable builder,
# and the DataFrame writer computes the generated value.
builder = spark._jvm.io.delta.tables.DeltaTable
(
    builder.create(spark._jsparkSession)
    .location(f"{OUT}/generated_column")
    .addColumn("id", "INT")
    .addColumn(builder.columnBuilder(spark._jsparkSession, "doubled").dataType("INT").generatedAlwaysAs("id * 2").build())
    .execute()
)
spark.createDataFrame([(1,), (2,)], "id INT").write.format("delta").mode("append").save(f"{OUT}/generated_column")

# Change data feed on, then an UPDATE, which writes a cdc action beside its add and remove.
cdf = table("change_data_feed")
sql(
    f"CREATE TABLE {cdf} (id INT, status STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')",
    f"INSERT INTO {cdf} VALUES (1, 'new'), (2, 'new')",
    f"UPDATE {cdf} SET status = 'done' WHERE id = 1",
)

# A checkpoint split in parts: one action per part, and a checkpoint at version 3.
spark.conf.set("spark.databricks.delta.checkpoint.partSize", "1")
mp = table("multipart_checkpoint")
sql(
    f"CREATE TABLE {mp} (id INT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval' = '3')",
    f"INSERT INTO {mp} VALUES (1)",
    f"INSERT INTO {mp} VALUES (2)",
    f"INSERT INTO {mp} VALUES (3)",
    f"INSERT INTO {mp} VALUES (4)",
)
spark.conf.unset("spark.databricks.delta.checkpoint.partSize")

# The v2 checkpoint policy: a UUID-named checkpoint at version 2.
v2 = table("v2_checkpoint")
sql(
    f"CREATE TABLE {v2} (id INT) USING DELTA "
    "TBLPROPERTIES ('delta.checkpointPolicy' = 'v2', 'delta.checkpointInterval' = '2')",
    f"INSERT INTO {v2} VALUES (1)",
    f"INSERT INTO {v2} VALUES (2)",
)

spark.stop()
