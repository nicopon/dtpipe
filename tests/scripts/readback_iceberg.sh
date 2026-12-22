#!/usr/bin/env bash
# readback_iceberg.sh [--spark] — a third party reads back the Iceberg tables dtpipe writes, and dtpipe those it writes.
#
# A SeaweedFS container of its own is the REST catalog, its OAuth2 server and the object store. pyiceberg and DuckDB
# first write tables dtpipe has no way to create (partitioned, evolved, with rows deleted by a delete file). dtpipe then
# writes every type its writer takes and every strategy, appends to the partitioned table and from four processes at once,
# and reads the tables it did not write. pyiceberg and DuckDB read back what dtpipe wrote and judge what it read. With
# --spark, Spark under its default settings reads the tables too, and deletes rows of one through deletion vectors.
#
# Local only, played by the dtpipe-prepush skill: it needs a container engine and the network to install pyiceberg,
# which build.yml's validators have neither of, so its name keeps it out of their validate_*.sh loop.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=lib/require.sh
source "$SCRIPT_DIR/lib/require.sh"
require_tools docker curl
require_container_engine
DTPIPE="${DTPIPE:-$ROOT_DIR/dist/release/dtpipe}"
require_dtpipe "$DTPIPE"

SPARK=false
case "${1:-}" in
    "") ;;
    --spark) SPARK=true ;;
    *) echo "usage: $0 [--spark]" >&2; exit 2 ;;
esac

SEAWEEDFS_IMAGE="docker.io/chrislusf/seaweedfs:4.59@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef"
PYTHON_IMAGE="docker.io/library/python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
SPARK_IMAGE="docker.io/apache/spark:3.5.10-scala2.12-java17-python3-ubuntu@sha256:0a9c7ca748a4fadc7285af922f23c8d2bd4d6df9d0b31f8cb396a0239396f66d"
ICEBERG_SPARK_PACKAGES="org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1,org.apache.iceberg:iceberg-aws-bundle:1.10.1"
PYICEBERG_VERSION="0.12.0"
PYARROW_VERSION="21.0.0"
DUCKDB_VERSION="2.0.1"

RUN="dtpipe-readback-iceberg-$$"
WORK="$(mktemp -d)"
cleanup() {
    docker rm -f "$RUN-store" "$RUN-python" >/dev/null 2>&1 || true
    docker network rm "$RUN" >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT
mkdir "$WORK/read"
export DTPIPE_NO_TUI=1

echo "SeaweedFS: starting the catalog and its store"
docker network create "$RUN" >/dev/null
docker run -d --name "$RUN-store" --network "$RUN" --network-alias store -p 127.0.0.1::8181 -p 127.0.0.1::8333 \
    -e AWS_ACCESS_KEY_ID=readback -e AWS_SECRET_ACCESS_KEY=readback-secret \
    "$SEAWEEDFS_IMAGE" mini -dir=/data -tableBucket=lakehouse -master.telemetry=false >/dev/null
CATALOG="http://$(docker port "$RUN-store" 8181/tcp | head -1)"
STORE="http://$(docker port "$RUN-store" 8333/tcp | head -1)"
for attempt in $(seq 1 60); do
    curl -sf -o /dev/null "$CATALOG/v1/config?warehouse=s3://lakehouse" -u readback:readback-secret \
        || [ "$(curl -s -o /dev/null -w '%{http_code}' "$CATALOG/v1/config?warehouse=s3://lakehouse")" = 401 ] && break
    [ "$attempt" -lt 60 ] || { docker logs --tail 20 "$RUN-store"; echo "The catalog did not start." >&2; exit 1; }
    sleep 1
done

docker run -d --name "$RUN-python" --network "$RUN" -v "$WORK:/work" -v "$SCRIPT_DIR/readback:/readback:ro" \
    "$PYTHON_IMAGE" sleep infinity >/dev/null
docker exec "$RUN-python" pip install --quiet --disable-pip-version-check --root-user-action=ignore \
    "pyiceberg[pyiceberg-core]==$PYICEBERG_VERSION" "pyarrow==$PYARROW_VERSION" "duckdb==$DUCKDB_VERSION"

echo "pyiceberg $PYICEBERG_VERSION, DuckDB $DUCKDB_VERSION: writing the tables dtpipe reads"
docker exec "$RUN-python" python3 /readback/iceberg_third_party.py prepare

ACCESS=(--iceberg-catalog "$CATALOG" --iceberg-warehouse s3://lakehouse --iceberg-credential readback:readback-secret
        --s3-endpoint "$STORE" --s3-access-key readback --s3-secret-key readback-secret)

# Writes the rows of a DuckDB query into the Iceberg table $1, with the writer options that follow the query.
write() {
    local table="$1" query="$2"
    shift 2
    "$DTPIPE" -i duck::memory: --query "$query" -o "iceberg:readback.$table" "${ACCESS[@]}" "$@" --no-stats > "$WORK/run.log" 2>&1 \
        || { cat "$WORK/run.log"; echo "dtpipe failed writing '$table'." >&2; exit 1; }
}

# Reads the Iceberg table $1 into read/<name>.jsonl, with the reader options that follow.
read_table() {
    local table="$1" name="$2"
    shift 2
    "$DTPIPE" -i "iceberg:readback.$table" "${ACCESS[@]}" "$@" -o "jsonl:$WORK/read/$name.jsonl" --no-stats > "$WORK/run.log" 2>&1 \
        || { cat "$WORK/run.log"; echo "dtpipe failed reading '$table'." >&2; exit 1; }
}

echo "dtpipe: writing its tables"
COLUMNS="flag, tiny, small, unsigned, id, big, ratio, measure, amount, precise, label, payload, guid, day, instant, local_at, scores, words, point, tags, guids"
FULL="(true, -5::TINYINT, -300::SMALLINT, 4000000000::UINTEGER, 1, 5000000000::BIGINT, 1.5::FLOAT, 2.25::DOUBLE, 12.34::DECIMAL(10,2),
     1.23456::DECIMAL(38,18), 'héllo', '\\x00\\x01'::BLOB, '6f9619ff-8b86-d011-b42d-00c04fc964ff'::UUID, DATE '2024-02-29',
     TIMESTAMPTZ '2024-07-02 09:00:00.123456+00', TIMESTAMP '2024-07-02 09:00:00.123456', [1, NULL, 2], ['a', NULL, ''],
     {'a': 1, 'b': 'x'}, MAP {'k': 1}, ['6f9619ff-8b86-d011-b42d-00c04fc964ff'::UUID])"
NONE="(NULL, NULL, NULL, NULL, 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL::BLOB, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
write types "SELECT * FROM (VALUES $FULL, $NONE) t($COLUMNS)"
# Id 2 is replaced by a row of values, and row 1 goes to a new file with every value it had.
write types "SELECT * REPLACE (2 AS id, 'two' AS label) FROM (VALUES $FULL) t($COLUMNS)" --strategy Upsert --key id
write times "SELECT 1 AS id, TIME '10:11:12.123456' AS tod"

# Enough distinct rows for every encoding the writer picks, across several row groups.
write wide "SELECT i AS id, i * 7 % 1000003 AS n, md5(i::VARCHAR) AS label, md5(i::VARCHAR)::BLOB AS payload, i / 8.0 AS ratio,
    (i % 100000 / 100.0)::DECIMAL(10,2) AS amount FROM range(500000) t(i)"

write keyed "SELECT * FROM (VALUES (1, 'a', 10.00::DECIMAL(10,2)), (2, 'b', 20.00), (3, 'c', 30.00)) t(id, label, amount)"
write keyed "SELECT * FROM (VALUES (2, 'B', 22.00::DECIMAL(10,2)), (4, 'd', 40.00)) t(id, label, amount)" --strategy Upsert --key id
write keyed "SELECT * FROM (VALUES (1, 'A', 11.00::DECIMAL(10,2)), (5, 'e', 50.00)) t(id, label, amount)" --strategy Ignore --key id

write replaced "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, label)"
write replaced "SELECT 3 AS id, 'c' AS label" --strategy Truncate
write recreated "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, label)"
write recreated "SELECT 7::BIGINT AS label" --strategy Recreate
write empty "SELECT 1 AS id, 'a' AS label WHERE false"

# Tables another engine made: a partitioned one takes rows of a new partition and an Upsert within an old one.
write partitioned "SELECT * FROM (VALUES (5::BIGINT, 'north', DATE '2024-03-01'), (6, 'west', DATE '2024-03-02')) t(id, region, day)"
write partitioned "SELECT 1::BIGINT AS id, 'north' AS region, DATE '2024-01-09' AS day" --strategy Upsert --key id
write deleted "SELECT 2::BIGINT AS id, 'again' AS label" --strategy Upsert --key id

write concurrent "SELECT 4000::BIGINT AS id"
pids=()
for k in 0 1 2 3; do
    "$DTPIPE" -i duck::memory: --query "SELECT range AS id FROM range($((k * 1000)), $(((k + 1) * 1000)))" \
        -o iceberg:readback.concurrent "${ACCESS[@]}" --no-stats > "$WORK/concurrent-$k.log" 2>&1 &
    pids+=($!)
done
for k in 0 1 2 3; do
    wait "${pids[$k]}" || { cat "$WORK/concurrent-$k.log"; echo "dtpipe failed appending at once ($k)." >&2; exit 1; }
done

if $SPARK; then
    echo "Spark: $ICEBERG_SPARK_PACKAGES"
    docker run --rm --network "$RUN" -v "$SCRIPT_DIR/readback:/readback:ro" "$SPARK_IMAGE" \
        /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages "$ICEBERG_SPARK_PACKAGES" \
        /readback/iceberg_spark.py
    read_table spark_vectors spark_vectors
fi

echo "dtpipe: reading the tables it did not write"
read_table evolved evolved
read_table deleted deleted
read_table untouched untouched
read_table partitioned partitioned
docker exec "$RUN-python" python3 /readback/iceberg_third_party.py snapshot > "$WORK/snapshot"
read_table evolved evolved-first --iceberg-snapshot "$(cat "$WORK/snapshot")"

echo "pyiceberg $PYICEBERG_VERSION, DuckDB $DUCKDB_VERSION: reading back"
docker exec "$RUN-python" python3 /readback/iceberg_third_party.py check

echo "All Iceberg read-back checks passed."
