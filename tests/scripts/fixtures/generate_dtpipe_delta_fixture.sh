#!/usr/bin/env bash
# generate_dtpipe_delta_fixture.sh — writes tests/DeltaLake.Tests/Data/dtpipe/checkpointed, a Delta table the release
# TAG of dtpipe wrote (default v1.26.0), checkpoint included.
#
# The table holds twelve versions: appends, an upsert and a truncate, so that the checkpoint at version 10 holds active
# files and tombstones, and a commit follows it. A checkpoint written by a later dtpipe must replay to the same state.
# The release is built from `git archive` in a temporary folder, outside the working tree, and removed afterwards.
# What a run stamps differs from one run to the next: data file names, modification times and checkpoint bytes.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../../.." && pwd)"
# shellcheck source=../lib/require.sh
source "$SCRIPT_DIR/../lib/require.sh"
require_tools dotnet git tar

TAG="${1:-v1.26.0}"
DEST="$ROOT_DIR/tests/DeltaLake.Tests/Data/dtpipe/checkpointed"

# The real path: MSBuild resolves a project reference through a symbolic link (macOS /var) to a second project.
WORK="$(cd "$(mktemp -d)" && pwd -P)"
trap 'rm -rf "$WORK"' EXIT

git -C "$ROOT_DIR" archive "$TAG" | tar -x -C "$WORK"
dotnet build "$WORK/src/DtPipe" -c Release --nologo -v quiet >/dev/null
DTPIPE="$WORK/src/DtPipe/bin/Release/net10.0/DtPipe.dll"

# Five rows per input: ids n*10 to n*10+4.
for n in 0 1 2 3 4 5 6 7; do
    {
        echo "id,name,amount"
        for ((i = n * 10; i < n * 10 + 5; i++)); do echo "$i,n$i,$i.25"; done
    } >"$WORK/in$n.csv"
done

TABLE="$WORK/table"
run() { dotnet "$DTPIPE" "$@" >/dev/null 2>&1; }

run -i "csv:$WORK/in0.csv" -o "delta:$TABLE" --strategy Recreate
for n in 1 2 3 4; do run -i "csv:$WORK/in$n.csv" -o "delta:$TABLE" --strategy Append; done
run -i "csv:$WORK/in2.csv" -o "delta:$TABLE" --strategy Upsert --key id
run -i "csv:$WORK/in5.csv" -o "delta:$TABLE" --strategy Append
run -i "csv:$WORK/in6.csv" -o "delta:$TABLE" --strategy Truncate
run -i "csv:$WORK/in7.csv" -o "delta:$TABLE" --strategy Append
run -i "csv:$WORK/in0.csv" -o "delta:$TABLE" --strategy Append
run -i "csv:$WORK/in1.csv" -o "delta:$TABLE" --strategy Append
run -i "csv:$WORK/in2.csv" -o "delta:$TABLE" --strategy Append

rm -rf "$DEST"
mkdir -p "$(dirname "$DEST")"
cp -R "$TABLE" "$DEST"
echo "Table written under ${DEST#"$ROOT_DIR"/}"
