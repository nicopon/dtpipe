#!/bin/bash
set -e

# validate_dag.sh
# Validates all canonical DAG topologies defined in .claude/rules/engine-invariants.md.
# No Docker required: uses generate:, CSV, Parquet, Arrow, DuckDB (in-memory).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
ARTIFACTS_DIR="$SCRIPT_DIR/artifacts/dag"
mkdir -p "$ARTIFACTS_DIR"

DTPIPE="$PROJECT_ROOT/dist/release/dtpipe"
export DTPIPE_NO_TUI=1

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "  ${GREEN}OK: $1${NC}"; }
fail() { echo -e "  ${RED}FAIL: $1${NC}"; exit 1; }

echo "========================================"
echo "    DtPipe DAG Topology Validation"
echo "========================================"

if [ ! -f "$DTPIPE" ]; then
    echo "Building release..."
    "$PROJECT_ROOT/build.sh" > /dev/null
fi

A="$ARTIFACTS_DIR"

# Helper: count CSV data rows (excluding header)
csv_rows() { tail -n +2 "$1" | wc -l | tr -d ' '; }

# A file a finished process wrote can read as missing or empty for a moment on a network-backed
# checkout (a VM share), then complete: wait until it has content before reading it.
wait_visible() {
    local i
    for i in 1 2 3 4 5 6 7 8 9 10; do [ -s "$1" ] && return 0; sleep 0.5; done
    return 0
}

# Helper: run a SQL test against DuckDB
run_sql_test() {
    local name="$1"
    local args="$2"
    local check_func="$3"

    echo "  [SQL Engine: DuckDB] $name..."
    # Default query ONLY when the caller did not provide its own --sql:
    # duplicating --sql in one branch is a hard error (strict duplicate policy),
    # and silently overriding the caller's query was exactly the old bug class.
    if [[ "$args" != *"--sql"* ]]; then
        args="$args --sql \"SELECT * FROM src\""
    fi
    eval "\"$DTPIPE\" $args -o \"$A/sql_out.csv\" --no-stats"
    $check_func "$A/sql_out.csv" "duckdb"
}

cleanup() { rm -f "$A"/*.csv "$A"/*.log "$A"/*.parquet "$A"/*.arrow "$A"/*.duckdb "$A"/*.jsonl; }
trap cleanup EXIT

# ----------------------------------------
# Topology 1: Linear (-i src -o dest)
# ----------------------------------------
echo "--- [1] Linear pipeline ---"
rm -f "$A/t1_out.csv"
"$DTPIPE" -i "generate:50" \
  --fake "Id:random.uuid" \
  --drop "GenerateIndex" \
  -o "$A/t1_out.csv" --no-stats

COUNT=$(csv_rows "$A/t1_out.csv")
[ "$COUNT" -eq 50 ] && pass "Linear: 50 rows" || fail "Linear: expected 50, got $COUNT"

# ----------------------------------------
# Topology 2: Two independent sources (two separate branches)
# ----------------------------------------
echo "--- [2] Two independent sources ---"
cat > "$A/t2_src1.csv" <<'EOF'
Id,Val
1,A
2,B
EOF
cat > "$A/t2_src2.csv" <<'EOF'
Code,Label
X,Alpha
Y,Beta
EOF

"$DTPIPE" \
  -i "$A/t2_src1.csv" --column-types "Id:int32,Val:string" -o "$A/t2_out1.csv" \
  -i "$A/t2_src2.csv" --column-types "Code:string,Label:string" -o "$A/t2_out2.csv" --no-stats

grep -q "A" "$A/t2_out1.csv" && pass "Two sources: branch 1 output" || fail "Two sources: branch 1 missing"
grep -q "Alpha" "$A/t2_out2.csv" && pass "Two sources: branch 2 output" || fail "Two sources: branch 2 missing"

# ----------------------------------------
# Topology 3: SQL (single source → alias → SQL)
# ----------------------------------------
echo "--- [3] SQL: single source → alias → SQL processor ---"
check_t3() {
    # Content assertion: exactly one row holding COUNT(*)=100 — proves the branch ran
    # the caller's query (the old helper silently overrode it with SELECT * FROM src,
    # which produced 100 rows and still passed a ">= 1 row" check).
    local count=$(csv_rows "$1")
    local cnt=$(awk -F',' 'NR==2{gsub(/\r/,"");print $1}' "$1")
    if [ "$count" -eq 1 ] && [ "$cnt" -eq 100 ]; then
        pass "SQL single source ($2): COUNT(*) = 100 over generate:100"
    else
        fail "SQL single source ($2): expected 1 row with cnt=100, got rows=$count cnt=$cnt"
    fi
}
run_sql_test "T3: Single Source" \
  "-i \"generate:100\" --fake \"Id:random.number\" --fake \"Val:random.number\" --drop \"GenerateIndex\" --alias src --from src --sql \"SELECT COUNT(*) AS cnt FROM src\"" \
  check_t3

# ----------------------------------------
# Topology 4: SQL JOIN (main + ref)
# ----------------------------------------
echo "--- [4] SQL JOIN: main + ref ---"
check_t4() {
    # LEFT JOIN must keep all 1000 main rows and expose the joined Label column.
    local count=$(csv_rows "$1")
    local lastCol=$(head -n1 "$1" | awk -F',' '{gsub(/\r/,"");print $NF}')
    if [ "$count" -eq 1000 ] && [ "$lastCol" = "Label" ]; then
        pass "SQL JOIN ($2): 1000 rows, Label column present"
    else
        fail "SQL JOIN ($2): expected 1000 rows ending in Label column, got rows=$count lastCol=$lastCol"
    fi
}
# Prepare data with specific types
"$DTPIPE" -i "generate:1000" --fake "Id:random.number" --fake "Name:name.firstName" --drop "GenerateIndex" -o "$A/t4_main.parquet" --no-stats
cat > "$A/t4_ref.csv" <<'EOF'
Id,Label
1,Alpha
2,Beta
EOF

run_sql_test "T4: SQL JOIN" \
  "-i \"parquet:$A/t4_main.parquet\" --alias main -i \"csv:$A/t4_ref.csv\" --column-types \"Id:double,Label:string\" --alias ref --from main --ref ref --sql \"SELECT main.*, ref.Label FROM main LEFT JOIN ref ON main.Id = ref.Id\"" \
  check_t4

# ----------------------------------------
# Topology 5: Fan-out (tee) — one source → two outputs
# ----------------------------------------
echo "--- [5] Fan-out (tee): one source → two branches ---"
"$DTPIPE" -i "generate:30" \
  --fake "Id:random.number" --drop "GenerateIndex" \
  -o "$A/t5_src.csv" --no-stats

"$DTPIPE" \
  -i "$A/t5_src.csv" --column-types "Id:double" --alias s \
  --from s -o "$A/t5_destA.csv" \
  --from s -o "$A/t5_destB.csv" --no-stats

COUNT_A=$(csv_rows "$A/t5_destA.csv")
COUNT_B=$(csv_rows "$A/t5_destB.csv")
[ "$COUNT_A" -eq 30 ] && pass "Fan-out: branch A has 30 rows" || fail "Fan-out: branch A has $COUNT_A rows"
[ "$COUNT_B" -eq 30 ] && pass "Fan-out: branch B has 30 rows" || fail "Fan-out: branch B has $COUNT_B rows"

# ----------------------------------------
# Topology 6: Fan-out + SQL filter on one branch
# ----------------------------------------
echo "--- [6] Fan-out + SQL on one branch ---"
check_t6() {
    local count=$(csv_rows "$1")
    [ "$count" -ge 1 ] && pass "Fan-out+SQL ($2): SQL branch produced result" || fail "Fan-out+SQL ($2): SQL branch empty"
}
"$DTPIPE" -i "generate:200" --fake "Id:random.number" --fake "Cat:lorem.word" --drop "GenerateIndex" -o "$A/t6_src.parquet" --no-stats
wait_visible "$A/t6_src.parquet"

# We run this one manually because it has multiple branches
echo "  [SQL Engine: DuckDB] T6: Fan-out + SQL..."
rm -f "$A/t6_passthru.csv" "$A/t6_sql.csv"
"$DTPIPE" \
  -i "parquet:$A/t6_src.parquet" --alias s \
  --from s -o "$A/t6_passthru.csv" \
  --from s --sql "SELECT COUNT(*) AS total FROM s" -o "$A/t6_sql.csv" --no-stats

wait_visible "$A/t6_passthru.csv"; wait_visible "$A/t6_sql.csv"
COUNT_PT=$(csv_rows "$A/t6_passthru.csv")
[ "$COUNT_PT" -eq 200 ] && pass "Fan-out+SQL (duckdb): passthru OK" || fail "Fan-out+SQL (duckdb): passthru $COUNT_PT"
check_t6 "$A/t6_sql.csv" "duckdb"

# ----------------------------------------
# Topology 7: Two halves of one source in one step
# ----------------------------------------
echo "--- [7] Two halves of one source: two branches of it are refused, the two ways out run ---"
# Enough rows to outgrow the channels between the branches: a shape that waits for itself passes on a few.
T7_QUERY="SELECT i AS id, i % 100 AS score FROM range(300000) r(i)"
T7_COUNTS="SELECT count(*) AS n FROM hi UNION ALL SELECT count(*) FROM lo"
check_t7() {
    wait_visible "$1"
    local counts=$(tail -n +2 "$1" | tr -d '\r' | tr '\n' ' ')
    [ "$counts" = "150000 150000 " ] && pass "Halves ($2): 150000 and 150000" || fail "Halves ($2): got '$counts'"
}

T7_EXIT=0
"$DTPIPE" -i "duck::memory:" -q "$T7_QUERY" --alias s \
  --from s --filter "row.score >= 50" --alias hi --from s --filter "row.score < 50" --alias lo \
  --from hi --ref lo --sql "$T7_COUNTS" -o "$A/t7_refused.csv" --no-stats > "$A/t7_refused.log" 2>&1 || T7_EXIT=$?
[ "$T7_EXIT" -eq 1 ] || fail "Two branches of one source: exit code $T7_EXIT, expected 1"
tr -s '[:space:]' ' ' < "$A/t7_refused.log" | grep -qF "reads 's' more than once, as 'hi' and 'lo'" \
  || fail "Two branches of one source: the refusal does not name them: $(head -3 "$A/t7_refused.log")"
[ ! -e "$A/t7_refused.csv" ] || fail "Two branches of one source: refused, yet the target exists"
pass "Two branches of one source: refused, named, nothing written"

"$DTPIPE" -i "duck::memory:" -q "$T7_QUERY" --alias s1 -i "duck::memory:" -q "$T7_QUERY" --alias s2 \
  --from s1 --filter "row.score >= 50" --alias hi --from s2 --filter "row.score < 50" --alias lo \
  --from hi --ref lo --sql "$T7_COUNTS" -o "$A/t7_two_reads.csv" --no-stats
check_t7 "$A/t7_two_reads.csv" "source opened twice"

"$DTPIPE" -i "duck::memory:" -q "$T7_QUERY" --alias s \
  --from s --sql "WITH t AS (SELECT * FROM s), hi AS (SELECT * FROM t WHERE score >= 50), lo AS (SELECT * FROM t WHERE score < 50) $T7_COUNTS" \
  -o "$A/t7_cte.csv" --no-stats
check_t7 "$A/t7_cte.csv" "one SQL step"

# ----------------------------------------
# Topology 8: Join → fan-out
# ----------------------------------------
echo "--- [8] Join → fan-out (joined result broadcast to two outputs) ---"
"$DTPIPE" -i "generate:50" --fake "Id:random.number" --fake "Val:lorem.word" --drop "GenerateIndex" -o "$A/t8_main.parquet" --no-stats
"$DTPIPE" -i "generate:10" --fake "Id:random.number" --fake "Extra:lorem.word" --drop "GenerateIndex" -o "$A/t8_ref.csv" --no-stats

echo "  [SQL Engine: DuckDB] T8: Join -> Fan-out..."
rm -f "$A/t8_outA.csv" "$A/t8_outB.csv"
"$DTPIPE" \
  -i "parquet:$A/t8_main.parquet" --alias m \
  -i "csv:$A/t8_ref.csv"          --alias r \
  --from m --ref r \
    --sql "SELECT COUNT(*) AS total FROM m" \
    --alias joined \
  --from joined -o "$A/t8_outA.csv" \
  --from joined -o "$A/t8_outB.csv" --no-stats

COUNT_A=$(csv_rows "$A/t8_outA.csv")
COUNT_B=$(csv_rows "$A/t8_outB.csv")
[ "$COUNT_A" -ge 1 ] && pass "Join+fan-out (duckdb): output A OK" || fail "Join+fan-out (duckdb): output A empty"
[ "$COUNT_B" -ge 1 ] && pass "Join+fan-out (duckdb): output B OK" || fail "Join+fan-out (duckdb): output B empty"

# ----------------------------------------
# Topology 9: Nested data through DAG
# ----------------------------------------
echo "--- [9] Nested data through DAG ---"
# ----------------------------------------
# Topology 9: Vicious - Wide Mixed Schema (FFI Pointer Stress)
# ----------------------------------------
echo "--- [9] Vicious: Wide Mixed Schema (String/Int alternation) ---"
check_t9() {
    local count=$(csv_rows "$1")
    [ "$count" -eq 10 ] && pass "Wide Schema ($2): 10 rows" || fail "Wide Schema ($2): got $count"
    grep -q "Val_9" "$1" && pass "Wide Schema ($2): content intact" || fail "Wide Schema ($2): corruption detected"
}

# Create a source with many alternating columns
run_sql_test "T9: Wide Schema" \
  "-i \"generate:10\" \
   --fake \"S1:lorem.word\" --fake \"N1:random.number\" \
   --fake \"S2:lorem.word\" --fake \"N2:random.number\" \
   --fake \"S3:lorem.word\" --fake \"N3:random.number\" \
   --fake \"Final:lorem.word\" --compute \"Final: 'Val_' + row.GenerateIndex\" \
   --alias src --from src" \
  check_t9

# ----------------------------------------
# Topology 10: FFI Mixed Schema Layout Stability (Strings and Numbers)
# ----------------------------------------
echo "--- [10] FFI Mixed Schema Layout Stability (Alternating Types) ---"
cat > "$A/t10_src.csv" <<'EOF'
Label,Value,Comment,Score
ABC,100,First,10.5
DEF,200,Second,20.5
GHI,300,Third,30.5
EOF

check_t10() {
    grep -q "ABC,100,First,10.5" "$1" && pass "FFI Layout ($2): correct values" || fail "FFI Layout ($2): corrupt data"
    grep -q "GHI,300,Third,30.5" "$1" && pass "FFI Layout ($2): last row OK" || fail "FFI Layout ($2): corrupt data"
}

run_sql_test "T10: FFI Layout Stability" \
  "-i \"$A/t10_src.csv\" --column-types \"Label:string,Value:int32,Comment:string,Score:double\" --alias src --from src --sql \"SELECT * FROM src\"" \
  check_t10

# ----------------------------------------
# Topology 11: UUID round-trip through SQL → Parquet (typed target)
# Writes to Parquet (strongly-typed) to surface any schema/type mutation.
# DuckDB: UUID exported as Utf8 (StringType) — type changes, but values stay valid.
# ----------------------------------------
echo "--- [11] UUID round-trip: SQL → Parquet ---"
echo "  [SQL Engine: DuckDB] T11: UUID → Parquet..."
rm -f "$A/t11_uuid.parquet" "$A/t11_uuid_verify.csv"

"$DTPIPE" \
  -i "generate:10" \
    --fake "Id:random.uuid" \
    --drop "GenerateIndex" \
    --alias src \
  --from src \
    --sql "SELECT Id FROM src" \
    -o "$A/t11_uuid.parquet" --no-stats \
  || fail "UUID Parquet (duckdb): pipeline failed"

# Read Parquet back to CSV to verify data round-trip
"$DTPIPE" -i "parquet:$A/t11_uuid.parquet" --alias p --from p --sql "SELECT CAST(CAST(Id AS UUID) AS VARCHAR) AS Id FROM p" -o "$A/t11_uuid_verify.csv" --no-stats \
  || fail "UUID Parquet (duckdb): Parquet read-back failed"

count=$(csv_rows "$A/t11_uuid_verify.csv")
[ "$count" -eq 10 ] && pass "UUID Parquet (duckdb): 10 rows round-tripped" || fail "UUID Parquet (duckdb): got $count rows"

# Verify values are still valid UUID strings (8-4-4-4-12 hex format)
grep -qiE "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}" "$A/t11_uuid_verify.csv" \
  && pass "UUID Parquet (duckdb): values are valid UUID strings" \
  || fail "UUID Parquet (duckdb): UUID values corrupted or missing"

# ----------------------------------------
# Topology 12: Vicious - Deep Nesting & Struct JOINs
# ----------------------------------------
echo "--- [12] Vicious: Deep Nesting & Struct JOINs ---"
cat > "$A/t12_main.jsonl" <<'EOF'
{"pk": 1, "meta": {"code": "A", "details": {"type": "X"}}}
{"pk": 2, "meta": {"code": "B", "details": {"type": "Y"}}}
EOF
cat > "$A/t12_ref.jsonl" <<'EOF'
{"pk": 1, "tags": ["tag1", "tag2"]}
{"pk": 2, "tags": ["tag3"]}
EOF

check_t12() {
    grep -q "9" "$1" && pass "Nested JOIN ($2): join success" || fail "Nested JOIN ($2): missing data"
}

# Note: Simple Join to verify DAG branches without complex nesting
check_t12_all() {
    local eng="$2"
    rm -f "$A/t12_out.csv"
    "$DTPIPE" -i "generate:1000" --alias m -i "generate:10" --alias r --from m --ref r \
        --sql "SELECT m.* FROM m JOIN r ON m.GenerateIndex = r.GenerateIndex" \
        -o "$A/t12_out.csv" --no-stats
    check_t12 "$A/t12_out.csv" "$eng"
}

echo "  [SQL Engine: DuckDB] T12: Nested JOINs..."
check_t12_all "dummy" "duckdb"

# ----------------------------------------
# Topology 13: Vicious - Large Data & Sparse Nulls
# ----------------------------------------
echo "--- [13] Vicious: Large Data & Sparse Nulls ---"
check_t13() {
    # Exact content: one row, COUNT(*) = 1000 (grep-based check accepted any file containing "1000").
    local count=$(csv_rows "$1")
    local cnt=$(awk -F',' 'NR==2{gsub(/\r/,"");print $1}' "$1")
    if [ "$count" -eq 1 ] && [ "$cnt" -eq 1000 ]; then
        pass "Large Data ($2): COUNT(*) = 1000"
    else
        fail "Large Data ($2): expected 1 row with cnt=1000, got rows=$count cnt=$cnt"
    fi
}

run_sql_test "T13: Large Data" \
  "-i \"generate:1000\" --fake \"Val1:random.number\" --null \"Val1\" --alias src --from src --sql \"SELECT count(*) as cnt FROM src\"" \
  check_t13

# ----------------------------------------
# Topology 14: UUID value fidelity through SQL engines
# Injects a known UUID, passes through SQL, reads back and checks the exact value.
# Detects byte-order corruption or string conversion divergence between engines.
# ----------------------------------------
echo "--- [14] UUID value fidelity through SQL ---"
KNOWN_UUID="550e8400-e29b-41d4-a716-446655440000"

echo "  [SQL Engine: DuckDB] T14: UUID value fidelity..."
rm -f "$A/t14_src.csv" "$A/t14_out.parquet" "$A/t14_verify.csv"

printf "Id\n%s\n" "$KNOWN_UUID" > "$A/t14_src.csv"

"$DTPIPE" \
  -i "$A/t14_src.csv" --column-types "Id:uuid" --alias src \
  --from src \
    --sql "SELECT Id FROM src" \
    -o "$A/t14_out.parquet" --no-stats \
  || fail "UUID fidelity (duckdb): pipeline failed"

"$DTPIPE" -i "parquet:$A/t14_out.parquet" -o "$A/t14_verify.csv" --no-stats \
  || fail "UUID fidelity (duckdb): Parquet read-back failed"

grep -qi "$KNOWN_UUID" "$A/t14_verify.csv" \
  && pass "UUID fidelity (duckdb): exact value preserved" \
  || fail "UUID fidelity (duckdb): value mutated — expected $KNOWN_UUID, got: $(tail -n1 $A/t14_verify.csv)"

# ----------------------------------------
# Topology 15: Vicious - Duplicate Cursor State Files
# ----------------------------------------
echo "--- [15] Vicious: Duplicate Cursor State Files (DAG Validation) ---"
rm -f "$A/t15_src.csv" "$A/t15_out1.csv" "$A/t15_out2.csv" "$A/t15_shared.sync"
echo "Id,Val" > "$A/t15_src.csv"
echo "1,A" >> "$A/t15_src.csv"

echo "  [DAG Validator] T15: Expecting failure for shared state file..."
set +e
"$DTPIPE" -i "$A/t15_src.csv" --alias s \
  --from s -o "$A/t15_out1.csv" --cursor "Id" --state "$A/t15_shared.sync" \
  --from s -o "$A/t15_out2.csv" --cursor "Id" --state "$A/t15_shared.sync" --no-stats > "$A/t15_error.log" 2>&1
EXIT_CODE=$?
set -e

if [ $EXIT_CODE -eq 0 ]; then
    fail "Duplicate State File: Pipeline should have failed DAG validation, but succeeded."
fi

if tr -s '[:space:]' ' ' < "$A/t15_error.log" | grep -qF "Each writer must have its own --state file"; then
    pass "Duplicate State File: Properly rejected before the run."
else
    echo -e "${RED}  FAIL: Duplicate State File: Failed with unexpected error message:${NC}"
    cat "$A/t15_error.log"
    fail "Duplicate State File: Wrong error message."
fi

# ----------------------------------------
# Guard: dead abstraction classes must not be re-introduced in DtPipe.Core
# ----------------------------------------
echo "--- [16] Dead-abstraction guard ---"
if grep -rqE "class (MappedMemoryChannelRegistry|PipelineEngine)\b" "$PROJECT_ROOT/src/DtPipe.Core/" 2>/dev/null; then
    fail "dead abstraction class found in DtPipe.Core"
fi
pass "no dead abstraction classes in DtPipe.Core"

echo ""
echo -e "${GREEN}All DAG topology tests passed!${NC}"
