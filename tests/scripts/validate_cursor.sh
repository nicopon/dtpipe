#!/bin/bash
set -e

# validate_cursor.sh
# Tests --cursor, --state, and ${{cursor://...}} incremental loading.
# Uses SQLite as both source and target. No Docker required.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/require.sh
source "$SCRIPT_DIR/lib/require.sh"
require_tools sqlite3
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
ARTIFACTS_DIR="$SCRIPT_DIR/artifacts"
mkdir -p "$ARTIFACTS_DIR"

DTPIPE="$PROJECT_ROOT/dist/release/dtpipe"
export DTPIPE_NO_TUI=1

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "${GREEN}  OK: $1${NC}"; }
fail() { echo -e "${RED}  FAIL: $1${NC}"; exit 1; }

echo "========================================"
echo "    DtPipe Cursor Validation"
echo "========================================"

if [ ! -f "$DTPIPE" ]; then
    echo "Building release..."
    "$PROJECT_ROOT/build.sh" > /dev/null
fi

SRC_DB="$ARTIFACTS_DIR/cursor_src.db"
TGT_DB="$ARTIFACTS_DIR/cursor_tgt.db"
STATE_FILE="$ARTIFACTS_DIR/cursor_test.sync"

rm -f "$SRC_DB" "$TGT_DB" "$STATE_FILE"

# -------------------------------------------------------------
# Scenario 1: Full load (first run, no state file)
# -------------------------------------------------------------
echo "--- Scenario 1: Full load (no state file) ---"

# Create source table and insert 5 rows with increasing updated_at
sqlite3 "$SRC_DB" "CREATE TABLE source_table (id INTEGER PRIMARY KEY, name TEXT, updated_at TEXT);"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (1, 'Alice', '2026-06-16T10:00:00.000');"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (2, 'Bob', '2026-06-16T11:00:00.000');"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (3, 'Charlie', '2026-06-16T12:00:00.000');"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (4, 'David', '2026-06-16T13:00:00.000');"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (5, 'Eve', '2026-06-16T14:00:00.000');"

# Run dtpipe
"$DTPIPE" \
  -i "sqlite:Data Source=$SRC_DB" \
  --query "SELECT * FROM source_table WHERE updated_at >= '\${{cursor://$STATE_FILE|2026-06-16T00:00:00.000}}'" \
  -o "sqlite:Data Source=$TGT_DB" \
  --table "target_table" \
  --strategy Recreate \
  --key id \
  --cursor "updated_at" \
  --state "$STATE_FILE" \
  --no-stats

# Verify target has 5 rows
TGT_COUNT=$(sqlite3 "$TGT_DB" "SELECT COUNT(*) FROM target_table;")
[ "$TGT_COUNT" -eq 5 ] && pass "Scenario 1: target has 5 rows" || fail "Scenario 1: expected 5 rows, got $TGT_COUNT"

# Verify state file exists and has the correct value
[ -f "$STATE_FILE" ] && pass "Scenario 1: state file exists" || fail "Scenario 1: state file missing"
STATE_VAL=$(grep -o '"value": "[^"]*"' "$STATE_FILE" | head -n 1 | cut -d'"' -f4)
[ "$STATE_VAL" == "2026-06-16T14:00:00.000" ] && pass "Scenario 1: state file has correct max value" || fail "Scenario 1: expected 2026-06-16T14:00:00.000, got $STATE_VAL"

# -------------------------------------------------------------
# Scenario 2: Incremental load (second run)
# -------------------------------------------------------------
echo "--- Scenario 2: Incremental load ---"

# Add 3 new rows to source
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (6, 'Frank', '2026-06-16T15:00:00.000');"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (7, 'Grace', '2026-06-16T16:00:00.000');"
sqlite3 "$SRC_DB" "INSERT INTO source_table VALUES (8, 'Heidi', '2026-06-16T17:00:00.000');"

# Run dtpipe incremental (query uses cursor, strategy Upsert)
"$DTPIPE" \
  -i "sqlite:Data Source=$SRC_DB" \
  --query "SELECT * FROM source_table WHERE updated_at > '\${{cursor://$STATE_FILE}}'" \
  -o "sqlite:Data Source=$TGT_DB" \
  --table "target_table" \
  --strategy Upsert \
  --key id \
  --cursor "updated_at" \
  --state "$STATE_FILE" \
  --no-stats

# Verify target has 8 rows
TGT_COUNT=$(sqlite3 "$TGT_DB" "SELECT COUNT(*) FROM target_table;")
[ "$TGT_COUNT" -eq 8 ] && pass "Scenario 2: target has 8 rows" || fail "Scenario 2: expected 8 rows, got $TGT_COUNT"

# Verify state file has been updated to the new max value
STATE_VAL=$(grep -o '"value": "[^"]*"' "$STATE_FILE" | head -n 1 | cut -d'"' -f4)
[ "$STATE_VAL" == "2026-06-16T17:00:00.000" ] && pass "Scenario 2: state file updated to 2026-06-16T17:00:00.000" || fail "Scenario 2: expected 2026-06-16T17:00:00.000, got $STATE_VAL"

# -------------------------------------------------------------
# Scenario 3: Override with --cursor-from
# -------------------------------------------------------------
echo "--- Scenario 3: Override with --cursor-from ---"

# Override cursor value to 2026-06-16T14:30:00.000 using --cursor-from.
# This should select 6, 7, and 8 again. Since strategy is Upsert, target count stays 8.
"$DTPIPE" \
  -i "sqlite:Data Source=$SRC_DB" \
  --query "SELECT * FROM source_table WHERE updated_at > '\${{cursor://$STATE_FILE}}'" \
  -o "sqlite:Data Source=$TGT_DB" \
  --table "target_table" \
  --strategy Upsert \
  --key id \
  --cursor "updated_at" \
  --state "$STATE_FILE" \
  --cursor-from "2026-06-16T14:30:00.000" \
  --no-stats

TGT_COUNT=$(sqlite3 "$TGT_DB" "SELECT COUNT(*) FROM target_table;")
[ "$TGT_COUNT" -eq 8 ] && pass "Scenario 3: target still has 8 rows" || fail "Scenario 3: expected 8 rows, got $TGT_COUNT"

# Verify state file has been updated to the new max value
STATE_VAL=$(grep -o '"value": "[^"]*"' "$STATE_FILE" | head -n 1 | cut -d'"' -f4)
[ "$STATE_VAL" == "2026-06-16T17:00:00.000" ] && pass "Scenario 3: state file still has correct max value" || fail "Scenario 3: expected 2026-06-16T17:00:00.000, got $STATE_VAL"

# -------------------------------------------------------------
# Scenario 4: Missing cursor column -> error
# -------------------------------------------------------------
echo "--- Scenario 4: Missing cursor column ---"

# Run with nonexistent column. Expect failure.
set +e
"$DTPIPE" \
  -i "sqlite:Data Source=$SRC_DB" \
  --query "SELECT * FROM source_table" \
  -o "sqlite:Data Source=$TGT_DB" \
  --table "target_table" \
  --strategy Upsert \
  --key id \
  --cursor "nonexistent_col" \
  --state "$STATE_FILE" \
  --no-stats > "$ARTIFACTS_DIR/error.log" 2>&1
EXIT_CODE=$?
set -e

[ "$EXIT_CODE" -ne 0 ] && pass "Scenario 4: nonexistent column fails with non-zero exit code" || fail "Scenario 4: expected failure, got success"
grep -iq "nonexistent_col" "$ARTIFACTS_DIR/error.log" && pass "Scenario 4: error message references column name" || fail "Scenario 4: error message does not reference nonexistent_col"

# -------------------------------------------------------------
# Scenario 5: No data -> state file unchanged
# -------------------------------------------------------------
echo "--- Scenario 5: No data, state file unchanged ---"

# Save modified time of state file (BSD stat on macOS, GNU stat on Linux)
mtime_before=$(stat -f "%m" "$STATE_FILE" 2>/dev/null) || mtime_before=$(stat -c "%Y" "$STATE_FILE")
sleep 1.2 # wait to make sure mtime would change if written

# Run query that matches 0 rows (WHERE updated_at > Heidi's time)
"$DTPIPE" \
  -i "sqlite:Data Source=$SRC_DB" \
  --query "SELECT * FROM source_table WHERE updated_at > '\${{cursor://$STATE_FILE}}'" \
  -o "sqlite:Data Source=$TGT_DB" \
  --table "target_table" \
  --strategy Upsert \
  --key id \
  --cursor "updated_at" \
  --state "$STATE_FILE" \
  --no-stats

mtime_after=$(stat -f "%m" "$STATE_FILE" 2>/dev/null) || mtime_after=$(stat -c "%Y" "$STATE_FILE")
[ "$mtime_before" -eq "$mtime_after" ] && pass "Scenario 5: state file was not modified when 0 rows processed" || fail "Scenario 5: state file was modified on empty run"

# -------------------------------------------------------------
# Scenario 6: DATE cursor column -> ISO date, replayed by DuckDB
# -------------------------------------------------------------
echo "--- Scenario 6: DATE cursor column ---"

DUCK_DB="$ARTIFACTS_DIR/cursor_date.duckdb"
DATE_STATE="$ARTIFACTS_DIR/cursor_date.sync"
DATE_CSV="$ARTIFACTS_DIR/cursor_date.csv"
rm -f "$DUCK_DB" "$DATE_STATE" "$DATE_CSV"

"$DTPIPE" \
  -i "duck:$DUCK_DB" \
  --query "SELECT * FROM (VALUES (DATE '2024-01-02'), (DATE '2024-01-03')) t(n) WHERE n > '\${{cursor://$DATE_STATE|1900-01-01}}'" \
  -o "csv:$DATE_CSV" \
  --cursor n \
  --state "$DATE_STATE" \
  --no-stats

STATE_VAL=$(grep -o '"value": "[^"]*"' "$DATE_STATE" | head -n 1 | cut -d'"' -f4)
[ "$STATE_VAL" == "2024-01-03" ] && pass "Scenario 6: state file has the ISO date" || fail "Scenario 6: expected 2024-01-03, got $STATE_VAL"

"$DTPIPE" \
  -i "duck:$DUCK_DB" \
  --query "SELECT * FROM (VALUES (DATE '2024-01-02'), (DATE '2024-01-03'), (DATE '2024-02-15')) t(n) WHERE n > '\${{cursor://$DATE_STATE}}'" \
  -o "csv:$DATE_CSV" \
  --cursor n \
  --state "$DATE_STATE" \
  --no-stats \
  || fail "Scenario 6: second run failed"

DATE_ROWS=$(($(wc -l < "$DATE_CSV") - 1))
[ "$DATE_ROWS" -eq 1 ] && pass "Scenario 6: second run reads only the new row" || fail "Scenario 6: expected 1 row, got $DATE_ROWS"

rm -f "$DUCK_DB" "$DATE_STATE" "$DATE_CSV"

# -------------------------------------------------------------
# Scenario 7: TIME cursor column -> seconds and fraction kept, replayed by DuckDB
# -------------------------------------------------------------
echo "--- Scenario 7: TIME cursor column ---"

TIME_STATE="$ARTIFACTS_DIR/cursor_time.sync"
TIME_CSV="$ARTIFACTS_DIR/cursor_time.csv"
rm -f "$TIME_STATE" "$TIME_CSV"

"$DTPIPE" \
  -i "duck::memory:" \
  --query "SELECT * FROM (VALUES (TIME '09:30:00'), (TIME '13:45:10.5')) t(n) WHERE n > '\${{cursor://$TIME_STATE|00:00:00}}'" \
  -o "csv:$TIME_CSV" \
  --cursor n \
  --state "$TIME_STATE" \
  --no-stats

STATE_VAL=$(grep -o '"value": "[^"]*"' "$TIME_STATE" | head -n 1 | cut -d'"' -f4)
[ "$STATE_VAL" == "13:45:10.500" ] && pass "Scenario 7: state file keeps the seconds and fraction" || fail "Scenario 7: expected 13:45:10.500, got $STATE_VAL"

"$DTPIPE" \
  -i "duck::memory:" \
  --query "SELECT * FROM (VALUES (TIME '09:30:00'), (TIME '13:45:10.5')) t(n) WHERE n > '\${{cursor://$TIME_STATE}}'" \
  -o "csv:$TIME_CSV" \
  --cursor n \
  --state "$TIME_STATE" \
  --no-stats \
  || fail "Scenario 7: second run failed"

TIME_ROWS=$(tail -n +2 "$TIME_CSV" 2>/dev/null | wc -l | tr -d ' ')
[ "$TIME_ROWS" -eq 0 ] && pass "Scenario 7: second run re-reads no row" || fail "Scenario 7: expected 0 rows, got $TIME_ROWS"

rm -f "$TIME_STATE" "$TIME_CSV"

# Cleanup
rm -f "$SRC_DB" "$TGT_DB" "$STATE_FILE" "$ARTIFACTS_DIR/error.log"

echo ""
echo -e "${GREEN}Cursor validation complete!${NC}"
