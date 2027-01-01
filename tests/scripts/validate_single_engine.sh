#!/bin/bash
set -e

# validate_single_engine.sh
# One engine, not two.
#
# A dry-run is the real execution on a sample with the writer neutralised. A second engine
# that runs the steps itself disagrees with PipelineExecutor; this guard keeps one from being
# written.
#
# --------------------------------------------------------------------------
# Scope — this is a grep
# --------------------------------------------------------------------------
# It catches a second execution loop written in plain sight, or the rendering side reaching
# back to the source to fetch its own rows. It does NOT catch a call made by reflection, one
# routed through a helper, or an interface renamed around it.
#
# The behavioural guard is SampleModeEquivalenceTests (CI), which asserts that what a sample
# run reports is what a real run writes.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "  ${GREEN}OK: $1${NC}"; }
fail() { echo -e "  ${RED}FAIL: $1${NC}"; exit 1; }

echo "========================================"
echo "    DtPipe Single Engine Validation"
echo "========================================"

# 1. The deleted analyser stays deleted.
if [ -f "$PROJECT_ROOT/src/DtPipe/DryRun/DryRunAnalyzer.cs" ]; then
    fail "src/DtPipe/DryRun/DryRunAnalyzer.cs is back — the second engine was deleted, not disabled"
fi
pass "the second engine's file is absent"

# 2. Only the executor drives the steps.
#    The two members a step runs through have one caller. A second one is a second engine,
#    whatever it is called. The executor must call both: a renamed member would leave this check
#    looking for nothing.
EXECUTOR="$PROJECT_ROOT/src/DtPipe/Engine/PipelineExecutor.cs"
for MEMBER in TransformBatchAsync FlushBatchAsync; do
    grep -q "\.$MEMBER(" "$EXECUTOR" || fail "PipelineExecutor no longer calls $MEMBER — point this check at what it calls"
    HITS=$(grep -rn "\.$MEMBER(" "$PROJECT_ROOT/src/" --include="*.cs" 2>/dev/null \
        | grep -v "/obj/" | grep -v "/bin/" | grep -vF "$EXECUTOR:" || true)
    if [ -n "$HITS" ]; then
        echo "$HITS"
        fail "$MEMBER called outside PipelineExecutor — a second engine"
    fi
done
pass "the steps are driven from one place"

# 3. The reporting side never reads the source.
#    A renderer that fetches its own rows is how the two paths drifted apart the first time:
#    it read with different batching, no limit and no sampling, then reported the result as if
#    it were the run. Everything under DryRun/ must be handed a capture, never take one.
READ_HITS=$(grep -rn "ReadBatchesAsync(\|ReadRecordBatchesAsync(" \
        "$PROJECT_ROOT/src/DtPipe/DryRun/" "$PROJECT_ROOT/src/DtPipe/Cli/DryRun/" --include="*.cs" 2>/dev/null \
    | grep -v "/obj/" | grep -v "/bin/" || true)
if [ -n "$READ_HITS" ]; then
    echo "$READ_HITS"
    fail "the sample-report side reads the source directly — it must be handed the run's capture"
fi
pass "the reporting side consumes a capture, it does not produce one"

# 4. The observer contract says render, not run.
#    The old name (RunDryRunAsync) is what let an engine hide behind a display interface.
if grep -rn "RunDryRunAsync" "$PROJECT_ROOT/src/" --include="*.cs" 2>/dev/null \
    | grep -v "/obj/" | grep -v "/bin/" > /dev/null; then
    fail "RunDryRunAsync is back on the observer — that interface renders a report, it does not run one"
fi
pass "the observer contract renders rather than runs"

echo ""
echo -e "${GREEN}Single engine checks passed.${NC}"
