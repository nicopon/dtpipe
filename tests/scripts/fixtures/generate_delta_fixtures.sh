#!/usr/bin/env bash
# generate_delta_fixtures.sh — writes the Delta tables under tests/DtPipe.Tests/Data/Source/delta/.
#
# Every table comes from a real engine in a pinned image: delta-rs (Python `deltalake`) and Spark with Delta Lake.
# None is written by hand: a replay test is worth what an engine wrote, never what its author believes the
# protocol says. The engines write inside their containers and the tables are copied out, so the files belong to
# whoever runs this, under a rootless engine or not. The tables are replaced whole.
#
# A second run writes the same tables, the same versions and the same rows. What an engine stamps differs: data
# file and deletion vector names (UUIDs), metaData.id, commitInfo's timestamp, txnId and timings,
# add.modificationTime, remove.deletionTimestamp and metaData.createdTime, the physical column names and the random
# directory prefix of the column-mapping table, the UUID of the v2 checkpoint and its sidecar, and the bytes of the
# files that hold any of these (data files, checkpoints, version checksums, _last_checkpoint).

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../../.." && pwd)"
# shellcheck source=../lib/require.sh
source "$SCRIPT_DIR/../lib/require.sh"
require_tools docker
require_container_engine

DEST="$ROOT_DIR/tests/DtPipe.Tests/Data/Source/delta"
GENERATORS="$SCRIPT_DIR/delta"

PYTHON_IMAGE="docker.io/library/python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
DELTALAKE_VERSION="1.2.1"
PYARROW_VERSION="21.0.0"
SPARK_IMAGE="docker.io/apache/spark:3.5.10-scala2.12-java17-python3-ubuntu@sha256:0a9c7ca748a4fadc7285af922f23c8d2bd4d6df9d0b31f8cb396a0239396f66d"
DELTA_SPARK_PACKAGE="io.delta:delta-spark_2.12:3.3.3"

WORK="$(mktemp -d)"
CONTAINERS=()
cleanup() {
    for name in "${CONTAINERS[@]}"; do docker rm -f "$name" >/dev/null 2>&1 || true; done
    rm -rf "$WORK"
}
trap cleanup EXIT

# Runs a generator in a container that writes its tables under /tmp/out, then copies them into $WORK.
generate() {
    local name="dtpipe-delta-fixtures-$1-$$" image="$2"
    shift 2
    CONTAINERS+=("$name")
    docker run --name "$name" -v "$GENERATORS:/fixtures:ro" "$image" sh -c "mkdir -p /tmp/out && $*"
    docker cp "$name:/tmp/out/." "$WORK/"
}

echo "delta-rs: deltalake $DELTALAKE_VERSION"
generate deltars "$PYTHON_IMAGE" \
    "pip install --quiet --disable-pip-version-check --root-user-action=ignore" \
    "deltalake==$DELTALAKE_VERSION pyarrow==$PYARROW_VERSION" \
    "&& python3 /fixtures/deltars_tables.py /tmp/out"

echo "Spark: $DELTA_SPARK_PACKAGE"
generate spark "$SPARK_IMAGE" \
    "/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages $DELTA_SPARK_PACKAGE" \
    "/fixtures/spark_tables.py /tmp/out"

# Hadoop's local file system writes a hidden checksum beside each file it writes; no Delta reader reads them.
find "$WORK" -name '.*.crc' -delete

rm -rf "$DEST"
mkdir -p "$DEST"
cp -R "$WORK/." "$DEST/"
echo "Tables written under ${DEST#"$ROOT_DIR"/}:"
(cd "$DEST" && for table in */; do echo "  ${table%/}"; done)
