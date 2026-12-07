#!/usr/bin/env bash
# maintenance_delta.sh — an OPTIMIZE and a VACUUM by another engine, while a dtpipe run writes into the table.
#
# dtpipe appends a long run to a Delta table of a few small files. Once the run has data files in flight and has not
# committed, delta-rs (Python `deltalake`, in the pinned image readback_delta.sh uses) compacts the table and vacuums it
# at the default retention. The run must exit 0, with its append retried after the OPTIMIZE's version, and delta-rs
# must then read every row of the table once, with every active file on disk.
#
# Local only, played by the dtpipe-prepush skill: it needs a container engine and the network to install deltalake, so
# its name keeps it out of the validate_*.sh loop of build.yml.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
# shellcheck source=lib/require.sh
source "$SCRIPT_DIR/lib/require.sh"
require_tools docker
require_container_engine
DTPIPE="${DTPIPE:-$ROOT_DIR/dist/release/dtpipe}"
require_dtpipe "$DTPIPE"

PYTHON_IMAGE="docker.io/library/python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
DELTALAKE_VERSION="1.2.1"
PYARROW_VERSION="21.0.0"
BASE_FILES=4
BASE_ROWS=40
RUN_ROWS="${RUN_ROWS:-30000000}"

WORK="$(mktemp -d)"
TABLE="$WORK/table"
SIGNALS="$WORK/signals"
mkdir "$SIGNALS"
container=""
cleanup() {
    [[ -n "$container" ]] && docker rm -f "$container" > /dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT
export DTPIPE_NO_TUI=1

echo "dtpipe: writing the table's $BASE_FILES small files"
for k in $(seq 0 $((BASE_FILES - 1))); do
    "$DTPIPE" -i duck::memory: --query "SELECT range::INTEGER AS id, 'base' AS label FROM range($((k * 10)), $(((k + 1) * 10)))" \
        -o "delta:$TABLE" --no-stats > "$WORK/base.log" 2>&1 || { cat "$WORK/base.log"; echo "dtpipe failed writing the base table." >&2; exit 1; }
done

echo "delta-rs: deltalake $DELTALAKE_VERSION, waiting for the run"
container="dtpipe-maintenance-$$"
docker run --rm --name "$container" -v "$WORK:/work" -v "$SCRIPT_DIR/readback:/readback:ro" "$PYTHON_IMAGE" sh -c \
    "pip install --quiet --disable-pip-version-check --root-user-action=ignore \
        deltalake==$DELTALAKE_VERSION pyarrow==$PYARROW_VERSION \
     && python3 /readback/maintenance_delta.py /work/table /work/signals $BASE_ROWS $RUN_ROWS" > "$WORK/maintenance.log" 2>&1 &
maintenance=$!
until [[ -e "$SIGNALS/ready" ]]; do
    kill -0 "$maintenance" 2> /dev/null || { cat "$WORK/maintenance.log"; echo "delta-rs did not start." >&2; exit 1; }
    sleep 0.2
done

echo "dtpipe: appending $RUN_ROWS rows"
"$DTPIPE" -i duck::memory: \
    --query "SELECT (1000 + range)::INTEGER AS id, md5(range::VARCHAR) || md5((range + 1)::VARCHAR) AS label FROM range($RUN_ROWS)" \
    -o "delta:$TABLE" --no-stats > "$WORK/run.log" 2>&1 &
run=$!
# The run has files in flight when the table holds data files beyond the base ones; it has not committed while it runs.
until [[ "$(find "$TABLE" -maxdepth 1 -name '*.parquet' | wc -l)" -gt $BASE_FILES ]]; do
    kill -0 "$run" 2> /dev/null || { cat "$WORK/run.log"; echo "The run ended before it had a file in flight: raise RUN_ROWS." >&2; exit 1; }
    sleep 0.1
done
kill -0 "$run" 2> /dev/null || { echo "The run ended before the maintenance: raise RUN_ROWS." >&2; exit 1; }
touch "$SIGNALS/go"
until [[ -e "$SIGNALS/done" ]]; do
    kill -0 "$maintenance" 2> /dev/null || { cat "$WORK/maintenance.log"; echo "delta-rs failed." >&2; exit 1; }
    sleep 0.1
done
if ! kill -0 "$run" 2> /dev/null; then
    echo "The run ended before the OPTIMIZE and the VACUUM finished: raise RUN_ROWS." >&2
    exit 1
fi

wait "$run" || { cat "$WORK/run.log"; echo "The run failed under the maintenance." >&2; exit 1; }
touch "$SIGNALS/verify"
wait "$maintenance" || { cat "$WORK/maintenance.log"; echo "delta-rs does not read the table whole." >&2; exit 1; }
cat "$WORK/maintenance.log"

echo "The Delta table survived an OPTIMIZE and a VACUUM during a run."
