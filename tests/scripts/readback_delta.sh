#!/usr/bin/env bash
# readback_delta.sh [--spark] [--pages V2|V1Plain] — a third party reads back the Delta tables dtpipe writes.
#
# dtpipe writes tables into a temporary directory: every type its writer takes, a wall clock under each option, a
# Truncate then a Recreate, a run with no row, an Upsert, an Ignore and a DeleteThenInsert, and four processes
# appending at once. delta-rs (Python `deltalake`, in
# the pinned image generate_delta_fixtures.sh uses) reads each one back: its version, protocol, types and rows, and a
# filter that skips files by their statistics. With --spark, Spark with Delta Lake reads them too.
#
# --pages writes the data files of every table in that profile (--parquet-pages); the default is the writer's own.
#
# Local only, played by the dtpipe-prepush skill: it needs a container engine and the network to install deltalake,
# which build.yml's validators have neither of, so its name keeps it out of their validate_*.sh loop.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=lib/require.sh
source "$SCRIPT_DIR/lib/require.sh"
require_tools docker
require_container_engine
DTPIPE="${DTPIPE:-$ROOT_DIR/dist/release/dtpipe}"
require_dtpipe "$DTPIPE"

SPARK=false
PAGES=()
while [ $# -gt 0 ]; do
    case "$1" in
        --spark) SPARK=true; shift ;;
        --pages) [ $# -ge 2 ] || { echo "usage: $0 [--spark] [--pages V2|V1Plain]" >&2; exit 2; }
                 PAGES=(--parquet-pages "$2"); shift 2 ;;
        *) echo "usage: $0 [--spark] [--pages V2|V1Plain]" >&2; exit 2 ;;
    esac
done

PYTHON_IMAGE="docker.io/library/python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
DELTALAKE_VERSION="1.2.1"
PYARROW_VERSION="21.0.0"
SPARK_IMAGE="docker.io/apache/spark:3.5.10-scala2.12-java17-python3-ubuntu@sha256:0a9c7ca748a4fadc7285af922f23c8d2bd4d6df9d0b31f8cb396a0239396f66d"
DELTA_SPARK_PACKAGE="io.delta:delta-spark_2.12:3.3.3"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
export DTPIPE_NO_TUI=1

# Writes the rows of a DuckDB query into the Delta table $1, with the writer options that follow the query.
write() {
    local table="$1" query="$2"
    shift 2
    "$DTPIPE" -i duck::memory: --query "$query" -o "delta:$WORK/$table" "$@" ${PAGES[@]+"${PAGES[@]}"} --no-stats > "$WORK/run.log" 2>&1 \
        || { cat "$WORK/run.log"; echo "dtpipe failed writing '$table'." >&2; exit 1; }
}

COLUMNS="flag, tiny, small, id, big, ratio, measure, amount, precise, label, payload, day, instant, local_at, scores, prices, words, blobs"

echo "dtpipe: writing the tables"
write types "SELECT * FROM (VALUES
    (true, -5::TINYINT, -300::SMALLINT, 1, 5000000000::BIGINT, 1.5::FLOAT, 2.25::DOUBLE, 12.34::DECIMAL(10,2),
     1.23456::DECIMAL(38,18), 'héllo', '\\x00\\x01'::BLOB, DATE '2024-02-29', TIMESTAMPTZ '2024-07-02 09:00:00.123456+00',
     TIMESTAMP '2024-07-02 09:00:00.123456', [1, 2], [4.29::DECIMAL(10,2)], ['a', NULL, ''], ['\\x00'::BLOB, NULL, ''::BLOB]),
    (NULL, NULL, NULL, 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL::BLOB, NULL, NULL, NULL, NULL, NULL, NULL::VARCHAR[], NULL::BLOB[])
) t($COLUMNS)" --delta-wall-clock ntz
write types "SELECT * FROM (VALUES
    (false, 127::TINYINT, 32767::SMALLINT, 100, -1::BIGINT, -0.25::FLOAT, 1e10::DOUBLE, -0.01::DECIMAL(10,2),
     -12345678901234567.891::DECIMAL(38,18), 'z', '\\xFF'::BLOB, DATE '1969-12-31', TIMESTAMPTZ '1970-01-01 00:00:00+00',
     TIMESTAMP '1969-12-31 23:59:59.999999', []::INTEGER[], [NULL]::DECIMAL(10,2)[], []::VARCHAR[], [NULL]::BLOB[]),
    (true, (-128)::TINYINT, (-32768)::SMALLINT, 101, 9223372036854775807::BIGINT, 0.5::FLOAT, -0.5::DOUBLE,
     99999999.99::DECIMAL(10,2), 0::DECIMAL(38,18), '', 'abc'::BLOB, DATE '9999-12-31',
     TIMESTAMPTZ '2262-04-11 23:47:16.854775+00', TIMESTAMP '0001-01-01 00:00:00', [NULL, 3], []::DECIMAL(10,2)[], ['héllo', 'b'], ['abc'::BLOB, '\\xFF'::BLOB])
) t($COLUMNS)"

# The same table, then an Upsert of id 2: the file of ids 1 and 2 is rewritten, and row 1 keeps every value.
cp -r "$WORK/types" "$WORK/types-upserted"
write types-upserted "SELECT * FROM (VALUES
    (false, 1::TINYINT, 2::SMALLINT, 2, 3::BIGINT, 0.75::FLOAT, 0.125::DOUBLE, 1.00::DECIMAL(10,2),
     2.5::DECIMAL(38,18), 'two', '\\x02'::BLOB, DATE '2024-03-01', TIMESTAMPTZ '2024-03-01 00:00:00+00',
     TIMESTAMP '2024-03-01 00:00:00', [2], [2.00::DECIMAL(10,2)], ['two'], ['\\x02'::BLOB])
) t($COLUMNS)" --strategy Upsert --key id

write utc "SELECT 1 AS id, TIMESTAMP '2024-07-02 09:00:00.123456' AS local_at" --delta-wall-clock utc

# An Upsert replaces both rows of a key the table holds twice and adds a new key; an Ignore adds only the key the
# table lacks. A DeleteThenInsert is a Truncate.
write keyed "SELECT * FROM (VALUES (1, 'a', 10.00::DECIMAL(10,2)), (2, 'b', 20.00), (3, 'c', 30.00)) t(id, label, amount)"
write keyed "SELECT 2 AS id, 'b again' AS label, 21.00::DECIMAL(10,2) AS amount"
write keyed "SELECT * FROM (VALUES (2, 'B', 22.00::DECIMAL(10,2)), (4, 'd', 40.00)) t(id, label, amount)" \
    --strategy Upsert --key id
write keyed "SELECT * FROM (VALUES (1, 'A', 11.00::DECIMAL(10,2)), (5, 'e', 50.00)) t(id, label, amount)" \
    --strategy Ignore --key id

write delete-insert "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, label)"
write delete-insert "SELECT 3 AS id, 'c' AS label" --strategy DeleteThenInsert

write replaced "SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) t(id, label)"
write replaced "SELECT * FROM (VALUES (4, 'd'), (5, 'e')) t(id, label)" --strategy Truncate
write replaced "SELECT 7::BIGINT AS code" --strategy Recreate

write empty "SELECT 1 AS id, 'a' AS label WHERE false"
write empty "SELECT 1 AS id, 'a' AS label WHERE false"

# Twenty versions: a checkpoint at 10, which a Truncate leaves tombstones in, and one at 20. The commits before each
# checkpoint are then deleted, as a log cleanup does, so that a reader that ignored the checkpoint finds no table.
for k in $(seq 0 9); do write checkpointed "SELECT $k AS id"; done
write checkpointed "SELECT 100 AS id" --strategy Truncate
cp -r "$WORK/checkpointed" "$WORK/checkpointed-10"
for k in $(seq 101 109); do write checkpointed "SELECT $k AS id"; done
write checkpointed "SELECT 110 AS id"
for v in $(seq 0 9); do rm "$WORK/checkpointed-10/_delta_log/$(printf '%020d' "$v").json"; done
for v in $(seq 0 19); do rm "$WORK/checkpointed/_delta_log/$(printf '%020d' "$v").json"; done

write concurrent "SELECT 4000::BIGINT AS id"
pids=()
for k in 0 1 2 3; do
    "$DTPIPE" -i duck::memory: --query "SELECT range AS id FROM range($((k * 1000)), $(((k + 1) * 1000)))" \
        -o "delta:$WORK/concurrent" ${PAGES[@]+"${PAGES[@]}"} --no-stats > "$WORK/concurrent-$k.log" 2>&1 &
    pids+=($!)
done
for k in 0 1 2 3; do
    wait "${pids[$k]}" || { cat "$WORK/concurrent-$k.log"; echo "dtpipe failed appending at once ($k)." >&2; exit 1; }
done

echo "delta-rs: deltalake $DELTALAKE_VERSION"
docker run --rm -v "$WORK:/tables:ro" -v "$SCRIPT_DIR/readback:/readback:ro" "$PYTHON_IMAGE" sh -c \
    "pip install --quiet --disable-pip-version-check --root-user-action=ignore \
        deltalake==$DELTALAKE_VERSION pyarrow==$PYARROW_VERSION \
     && python3 /readback/delta_rs.py /tables"

if $SPARK; then
    echo "Spark: $DELTA_SPARK_PACKAGE"
    # The image runs as a user of its own, which reads the tables only when everyone may.
    chmod -R a+rX "$WORK"
    docker run --rm -v "$WORK:/tables:ro" -v "$SCRIPT_DIR/readback:/readback:ro" "$SPARK_IMAGE" \
        /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages "$DELTA_SPARK_PACKAGE" \
        /readback/delta_spark.py /tables
fi

echo "All Delta read-back checks passed."
