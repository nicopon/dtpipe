#!/bin/bash
set -e

# smoke.sh — Golden smoke test (vicious edge cases + all DB drivers + 1M volume)
# Requires: Docker with dtpipe-integ-postgres, dtpipe-integ-mssql-tools, dtpipe-integ-oracle.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Test infrastructure endpoints. Sourcing this is what declares that this script
# needs tests/infra running (see lib/test_connections.sh).
# shellcheck source=lib/test_connections.sh
source "$SCRIPT_DIR/lib/test_connections.sh"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
INFRA_DIR="$PROJECT_ROOT/tests/infra"
INPUT_DIR="$SCRIPT_DIR/artifacts"
mkdir -p "$INPUT_DIR"

DTPIPE="$PROJECT_ROOT/dist/release/dtpipe"
export DTPIPE_NO_TUI=1

if [ ! -f "$DTPIPE" ]; then
    echo "Error: Binary not found at $DTPIPE. Run ./build.sh first."
    exit 1
fi

echo "=========================================="
echo "    DtPipe GOLDEN SMOKE TEST (VICIOUS)    "
echo "=========================================="

cleanup() {
    rm -f "$INPUT_DIR"/vicious_source.csv \
          "$INPUT_DIR"/vicious.parquet \
          "$INPUT_DIR"/vicious.db \
          "$INPUT_DIR"/query.sql \
          "$INPUT_DIR"/result_*.csv \
          "$INPUT_DIR"/high_volume.csv \
          "$INPUT_DIR"/high_volume.parquet \
          "$INPUT_DIR"/high_volume.db \
          "$INPUT_DIR"/composite_*.csv \
          "$INPUT_DIR"/comp_*.csv \
          "$INPUT_DIR"/vicious_inc.csv \
          "$INPUT_DIR"/composite.db \
          "$INPUT_DIR"/composite.duckdb
    # Drop typed tables from previous runs: Recreate preserves existing schema, so a stale
    # table with old column types must be purged when column types change across runs.
    docker exec dtpipe-integ-postgres psql -U postgres -d integration \
        -c "DROP TABLE IF EXISTS voldata, comp_users" 2>/dev/null || true
    docker exec dtpipe-integ-mssql-tools /opt/mssql-tools/bin/sqlcmd \
        -S localhost -U sa -P 'Password123!' \
        -Q "IF OBJECT_ID('VolData') IS NOT NULL DROP TABLE VolData; IF OBJECT_ID('CompUsers') IS NOT NULL DROP TABLE CompUsers;" \
        2>/dev/null || true
    # Oracle has no DROP TABLE IF EXISTS, and sqlplus prints ORA- diagnostics on stdout, so
    # redirecting stderr hides nothing: swallow ORA-00942 (table does not exist) in PL/SQL,
    # the same guard init_test_data.sh uses.
    printf "%s\n" \
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE VOL_DATA PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;" \
        "/" \
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE COMP_USERS PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;" \
        "/" \
        "EXIT" | \
        docker exec -i dtpipe-integ-oracle sqlplus -s system/password@FREEPDB1 >/dev/null 2>&1 || true
}
cleanup

# ----------------------------------------
# 1. Infrastructure
# ----------------------------------------
echo "[1/9] Starting Infrastructure (Postgres, MSSQL, Oracle)..."
"$INFRA_DIR/start_infra.sh"

MSSQL_CONN="mssql:Server=localhost,1434;Database=master;User Id=sa;Password=Password123!;TrustServerCertificate=True;Connect Timeout=${TEST_CONNECT_TIMEOUT}"
ORA_CONN="ora:Data Source=localhost:1522/FREEPDB1;User Id=system;Password=password;Pooling=false;Connection Timeout=${TEST_CONNECT_TIMEOUT}"

# ----------------------------------------
# 2. Generate VICIOUS source (CSV edge cases)
# ----------------------------------------
echo "[2/9] Generating Vicious Source Data..."
cat > "$INPUT_DIR/vicious_source.csv" <<'EOF'
Id,Name,Email,Details,Amount,IsActive,JoinDate
1,Alice,alice@example.com,"Standard User",100.50,true,2023-01-01
2,Bob O'Connor,bob@example.com,"Contains, Commas",200.00,false,2023-02-15
3,Charlie "The Boss",charlie@example.com,"Contains ""Quotes""",300.99,true,2023-03-20
4,D'Artagnan,darian@example.com,NULL,0,false,
5,Élise,elise@example.com,"UTF-8: Ümlaut",-50.5,true,2023-12-31
6,Frank,,Empty Email,,1,,2024-01-01
7,Robert'); DROP TABLE Students;--,hack@example.com,SQL Injection Attempt,9999,true,2023-01-01
EOF
echo "      Generated 7 rows with edge cases."

# ----------------------------------------
# 3. High volume (1M rows on all DBs)
# ----------------------------------------
echo "[3/9] Running High Volume Test (1,000,000 rows on all DBs)..."
echo "Id,Guid,Number" > "$INPUT_DIR/high_volume.csv"
awk 'BEGIN { for(i=1; i<=1000000; i++) print i ",uuid-" i "," rand() }' >> "$INPUT_DIR/high_volume.csv"

echo "      Converting CSV → Parquet..."
"$DTPIPE" -i "$INPUT_DIR/high_volume.csv" \
  --column-types "Id:int64" \
  -o "parquet:$INPUT_DIR/high_volume.parquet" --no-stats > /dev/null

"$DTPIPE" -i "parquet:$INPUT_DIR/high_volume.parquet" -o "$INPUT_DIR/result_vol.csv" --no-stats > /dev/null
VOL_LINES=$(wc -l < "$INPUT_DIR/result_vol.csv" | tr -d ' ')
[ "$VOL_LINES" = "1000001" ] && echo "✅ Parquet Volume Verified (1M rows)." \
  || { echo "❌ FAILED: Parquet Volume Mismatch (Expected 1000001, Got $VOL_LINES)"; exit 1; }
rm "$INPUT_DIR"/result_vol.csv

# SQLite (1M)
echo "      SQLite 1M..."
"$DTPIPE" -i "parquet:$INPUT_DIR/high_volume.parquet" -o "sqlite:$INPUT_DIR/high_volume.db" \
  --table "vol_data" --strategy Recreate --no-stats > /dev/null
"$DTPIPE" -i "sqlite:$INPUT_DIR/high_volume.db" --query "SELECT COUNT(*) FROM vol_data" \
  -o csv --no-stats > "$INPUT_DIR/result_vol_sqlite.csv"
COUNT=$(tail -n 1 "$INPUT_DIR/result_vol_sqlite.csv" | tr -d '\r' | sed 's/\.0*$//')
[ "$COUNT" = "1000000" ] && echo "✅ SQLite 1M Load Verified." \
  || { echo "❌ FAILED: SQLite Volume Mismatch ($COUNT)"; exit 1; }

# Postgres (1M)
echo "      Postgres 1M..."
"$DTPIPE" -i "parquet:$INPUT_DIR/high_volume.parquet" -o "$PG" \
  --table "voldata" --strategy Recreate --no-stats > /dev/null
"$DTPIPE" -i "$PG" --query "SELECT COUNT(*) FROM voldata" \
  -o csv --no-stats > "$INPUT_DIR/result_vol_pg.csv"
COUNT=$(tail -n 1 "$INPUT_DIR/result_vol_pg.csv" | tr -d '\r' | sed 's/\.0*$//')
[ "$COUNT" = "1000000" ] && echo "✅ Postgres 1M Load Verified." \
  || { echo "❌ FAILED: PG Volume Mismatch ($COUNT)"; exit 1; }

# MSSQL (1M)
echo "      MSSQL 1M..."
MSSQL_CONN_EXT="mssql:Server=localhost,1434;Database=master;User Id=sa;Password=Password123!;TrustServerCertificate=True;Encrypt=False;MultipleActiveResultSets=True;Connect Timeout=${TEST_CONNECT_TIMEOUT}"
"$DTPIPE" -i "parquet:$INPUT_DIR/high_volume.parquet" -o "$MSSQL_CONN_EXT" \
  --table "VolData" --strategy Recreate --no-stats > /dev/null
"$DTPIPE" -i "$MSSQL_CONN" --query "SELECT COUNT(*) AS total FROM VolData" \
  -o csv --no-stats > "$INPUT_DIR/result_vol_mssql.csv"
COUNT=$(tail -n 1 "$INPUT_DIR/result_vol_mssql.csv" | tr -d '\r' | sed 's/\.0*$//')
[ "$COUNT" = "1000000" ] && echo "✅ MSSQL 1M Load Verified." \
  || { echo "❌ FAILED: MSSQL Volume Mismatch ($COUNT)"; exit 1; }

# Oracle (1M)
echo "      Oracle 1M..."
"$DTPIPE" -i "parquet:$INPUT_DIR/high_volume.parquet" -o "$ORA_CONN" \
  --table "VOL_DATA" --strategy Recreate --no-stats > /dev/null
"$DTPIPE" -i "$ORA_CONN" --query "SELECT COUNT(*) FROM VOL_DATA" \
  -o csv --no-stats > "$INPUT_DIR/result_vol_ora.csv"
COUNT=$(tail -n 1 "$INPUT_DIR/result_vol_ora.csv" | tr -d '\r' | sed 's/\.0*$//')
[ "$COUNT" = "1000000" ] && echo "✅ Oracle 1M Load Verified." \
  || { echo "❌ FAILED: Oracle Volume Mismatch ($COUNT)"; exit 1; }

rm -f "$INPUT_DIR"/high_volume.* "$INPUT_DIR"/result_vol_*.csv

# ----------------------------------------
# 4. Pipeline 1: CSV → Parquet (anonymize + mask)
# ----------------------------------------
echo "[4/9] Pipeline 1: CSV → Parquet (Anonymize & Mask)..."
"$DTPIPE" -i "$INPUT_DIR/vicious_source.csv" \
  --fake "Email:internet.email" \
  --fake-seed-column "Id" \
  --null "Details" \
  --mask "Name:?************" \
  -o "parquet:$INPUT_DIR/vicious.parquet" \
  --no-stats > /dev/null

"$DTPIPE" -i "parquet:$INPUT_DIR/vicious.parquet" -o "$INPUT_DIR/result_step1.csv" --no-stats > /dev/null
# Verify headers
HEADER=$(head -n 1 "$INPUT_DIR/result_step1.csv" | tr -d '\r')
[ "$HEADER" = "Id,Name,Email,Details,Amount,IsActive,JoinDate" ] \
  || { echo "❌ FAILED: Header is incorrect: $HEADER"; exit 1; }

# Verify faked emails are generated and no original email leaks
grep -q "alice@example.com" "$INPUT_DIR/result_step1.csv" \
  && { echo "❌ FAILED: Anonymization failed (alice@example.com still present)"; exit 1; }
grep -q "@" "$INPUT_DIR/result_step1.csv" \
  || { echo "❌ FAILED: Faking failed (no @ in faked emails)"; exit 1; }

# Verify Details column is completely empty (nullified)
NON_EMPTY_DETAILS=$(tail -n +2 "$INPUT_DIR/result_step1.csv" | cut -d',' -f4 | grep -v -E '^$|^NULL$' | wc -l | tr -d ' ')
[ "$NON_EMPTY_DETAILS" -eq 0 ] \
  || { echo "❌ FAILED: Details column is not empty (found $NON_EMPTY_DETAILS values)"; exit 1; }

# Verify Name column is masked
grep -q "Alice" "$INPUT_DIR/result_step1.csv" \
  && { echo "❌ FAILED: Masking failed (Alice still present)"; exit 1; }
echo "✅ Anonymization and Masking Verified."

# ----------------------------------------
# 5. Pipeline 2: Parquet → SQLite
# ----------------------------------------
echo "[5/9] Pipeline 2: Parquet → SQLite..."
"$DTPIPE" -i "parquet:$INPUT_DIR/vicious.parquet" -o "sqlite:$INPUT_DIR/vicious.db" \
  --table "users" --strategy Recreate --no-stats > /dev/null
# Export SQLite users table and compare to source
"$DTPIPE" -i "sqlite:$INPUT_DIR/vicious.db" --query "SELECT Id, Name, Email, Details, Amount, IsActive, JoinDate FROM users ORDER BY Id" \
  -o "$INPUT_DIR/sqlite_users.csv" --no-stats > /dev/null

tr -d '\r' < "$INPUT_DIR/sqlite_users.csv" | tr '[:upper:]' '[:lower:]' > "$INPUT_DIR/sqlite_users.clean"
tr -d '\r' < "$INPUT_DIR/result_step1.csv" | tr '[:upper:]' '[:lower:]' > "$INPUT_DIR/result_step1.clean"

if diff -u "$INPUT_DIR/result_step1.clean" "$INPUT_DIR/sqlite_users.clean" >/dev/null; then
  echo "✅ SQLite Data Quality Verified."
  rm -f "$INPUT_DIR"/sqlite_users.csv "$INPUT_DIR"/sqlite_users.clean "$INPUT_DIR"/result_step1.clean
else
  echo "❌ FAILED: SQLite Data Quality Mismatch"
  diff -u "$INPUT_DIR/result_step1.clean" "$INPUT_DIR/sqlite_users.clean"
  exit 1
fi

# ----------------------------------------
# 6. Pipeline 3: SQLite → Postgres (Upsert)
# ----------------------------------------
echo "[6/9] Pipeline 3: SQLite → Postgres (Upsert)..."
"$DTPIPE" -i "sqlite:$INPUT_DIR/vicious.db" --query "SELECT * FROM users" \
  -o "$PG" --table "vicious_users" --strategy Recreate --key "Id" --no-stats > /dev/null

cat > "$INPUT_DIR/vicious_inc.csv" <<'EOF'
Id,Name,Email,Details,Amount,IsActive,JoinDate
1,Alice Updated,newalice@example.com,Updated,999,true,2023-01-01
8,New User,new@example.com,New,0,true,2024-01-01
EOF

"$DTPIPE" -i "$INPUT_DIR/vicious_inc.csv" -o "$PG" \
  --table "vicious_users" --strategy Upsert --key "Id" --no-stats > /dev/null
# Export and verify the entire table
"$DTPIPE" -i "$PG" --query "SELECT id, name, email, details, amount, isactive FROM vicious_users ORDER BY id" \
  -o "$INPUT_DIR/pg_users.csv" --no-stats > /dev/null
tr -d '\r' < "$INPUT_DIR/pg_users.csv" | tr '[:upper:]' '[:lower:]' > "$INPUT_DIR/pg_users.clean"

PG_COUNT=$(tail -n +2 "$INPUT_DIR/pg_users.clean" | wc -l | tr -d ' ')
[ "$PG_COUNT" -eq 8 ] || { echo "❌ FAILED: PG Table Count Mismatch ($PG_COUNT)"; exit 1; }

grep -q -F "1,alice updated,newalice@example.com,updated,999,true" "$INPUT_DIR/pg_users.clean" \
  || { echo "❌ FAILED: PG Upsert values for ID 1 incorrect"; cat "$INPUT_DIR/pg_users.clean"; exit 1; }
grep -q -F "8,new user,new@example.com,new,0,true" "$INPUT_DIR/pg_users.clean" \
  || { echo "❌ FAILED: PG Upsert values for ID 8 incorrect"; exit 1; }
echo "✅ Postgres Upsert Verified."
rm -f "$INPUT_DIR"/pg_users.csv "$INPUT_DIR"/pg_users.clean "$INPUT_DIR"/result_pg_check.csv

# ----------------------------------------
# 7. Query from file
# ----------------------------------------
echo "[7/9] Testing Query from File..."
echo "SELECT * FROM vicious_users WHERE CAST(NULLIF(amount, '') AS NUMERIC) > 100 ORDER BY id" \
  > "$INPUT_DIR/query.sql"
"$DTPIPE" -i "$PG" --query "@$INPUT_DIR/query.sql" \
  -o "$INPUT_DIR/result_final.csv" --no-stats > /dev/null
LINE_COUNT=$(wc -l < "$INPUT_DIR/result_final.csv" | tr -d ' ')
[ "$LINE_COUNT" = "5" ] || { echo "❌ FAILED: Query File Mismatch (Expected 5, Got $LINE_COUNT)"; exit 1; }
echo "✅ Query File Verified."

# ----------------------------------------
# 8. SQL Server
# ----------------------------------------
echo "[8/9] Testing SQL Server..."
"$DTPIPE" -i "$INPUT_DIR/vicious_source.csv" -o "$MSSQL_CONN" \
  --table "ViciousUsers" --strategy Recreate --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/vicious_inc.csv" -o "$MSSQL_CONN" \
  --table "ViciousUsers" --strategy Upsert --key "Id" --no-stats > /dev/null
# Export & Verify
"$DTPIPE" -i "$MSSQL_CONN" --query "SELECT Id, Name, Email, Details, Amount, IsActive FROM ViciousUsers ORDER BY Id" \
  -o "$INPUT_DIR/mssql_users.csv" --no-stats > /dev/null
tr -d '\r' < "$INPUT_DIR/mssql_users.csv" | tr '[:upper:]' '[:lower:]' > "$INPUT_DIR/mssql_users.clean"

MSSQL_COUNT=$(tail -n +2 "$INPUT_DIR/mssql_users.clean" | wc -l | tr -d ' ')
[ "$MSSQL_COUNT" -eq 8 ] || { echo "❌ FAILED: MSSQL Table Count Mismatch ($MSSQL_COUNT)"; exit 1; }

grep -q -F "1,alice updated,newalice@example.com,updated,999,true" "$INPUT_DIR/mssql_users.clean" \
  || { echo "❌ FAILED: MSSQL Upsert values for ID 1 incorrect"; exit 1; }
grep -q -F "8,new user,new@example.com,new,0,true" "$INPUT_DIR/mssql_users.clean" \
  || { echo "❌ FAILED: MSSQL Upsert values for ID 8 incorrect"; exit 1; }
echo "✅ SQL Server Upsert Verified."
rm -f "$INPUT_DIR"/mssql_users.csv "$INPUT_DIR"/mssql_users.clean "$INPUT_DIR"/result_mssql.csv "$INPUT_DIR"/result_mssql_check.csv

# ----------------------------------------
# 9. Oracle
# ----------------------------------------
echo "[9/9] Testing Oracle..."
"$DTPIPE" -i "parquet:$INPUT_DIR/vicious.parquet" -o "$ORA_CONN" \
  --table "VICIOUS_USERS" --strategy Recreate --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/vicious_inc.csv" -o "$ORA_CONN" \
  --table "VICIOUS_USERS" --strategy Upsert --key "Id" --no-stats > /dev/null
# Export & Verify
"$DTPIPE" -i "$ORA_CONN" --query "SELECT CAST(Id AS INT) AS Id, Name, Email, Details, CAST(Amount AS INT) AS Amount, IsActive FROM VICIOUS_USERS ORDER BY Id" \
  -o "$INPUT_DIR/ora_users.csv" --no-stats > /dev/null
tr -d '\r' < "$INPUT_DIR/ora_users.csv" | tr '[:upper:]' '[:lower:]' > "$INPUT_DIR/ora_users.clean"

ORA_COUNT=$(tail -n +2 "$INPUT_DIR/ora_users.clean" | wc -l | tr -d ' ')
[ "$ORA_COUNT" -eq 8 ] || { echo "❌ FAILED: Oracle Table Count Mismatch ($ORA_COUNT)"; exit 1; }

grep -q -E "1(\.0+)?,alice updated,newalice@example.com,updated,999(\.0+)?,true" "$INPUT_DIR/ora_users.clean" \
  || { echo "❌ FAILED: Oracle Upsert values for ID 1 incorrect"; cat "$INPUT_DIR/ora_users.clean"; exit 1; }
grep -q -E "8(\.0+)?,new user,new@example.com,new,0(\.0+)?,true" "$INPUT_DIR/ora_users.clean" \
  || { echo "❌ FAILED: Oracle Upsert values for ID 8 incorrect"; exit 1; }
echo "✅ Oracle Upsert Verified."
rm -f "$INPUT_DIR"/ora_users.csv "$INPUT_DIR"/ora_users.clean "$INPUT_DIR"/result_ora.csv "$INPUT_DIR"/result_ora_check.csv

# ----------------------------------------
# 10. Composite key upsert (all DBs)
# ----------------------------------------
echo "[10/10] Composite Key Upsert (Region, Branch)..."

cat > "$INPUT_DIR/composite_source.csv" <<'EOF'
Region,Branch,Target
EU,Paris,100
EU,Berlin,200
US,NY,500
EOF
cat > "$INPUT_DIR/composite_inc.csv" <<'EOF'
Region,Branch,Target
EU,Paris,150
EU,Madrid,300
EOF

verify_composite() {
    local file=$1 name=$2
    cat > "$INPUT_DIR/comp_expected.csv" <<'EOF'
region,branch,target
eu,berlin,200
eu,madrid,300
eu,paris,150
us,ny,500
EOF
    # Clean file: strip \r, make lowercase, and strip trailing decimal zeros
    tr -d '\r' < "$file" | tr '[:upper:]' '[:lower:]' | sed -E 's/\.0+(,|$)/\1/g' > "$file.clean"
    
    if diff -u "$INPUT_DIR/comp_expected.csv" "$file.clean" >/dev/null; then
        echo "✅ $name Composite Verified."
        rm -f "$file.clean" "$INPUT_DIR/comp_expected.csv"
    else
        echo "❌ FAILED: $name Composite Key Test Failed (mismatch)"
        diff -u "$INPUT_DIR/comp_expected.csv" "$file.clean"
        exit 1
    fi
}

echo "      DuckDB..."
"$DTPIPE" -i "$INPUT_DIR/composite_source.csv" --column-types "Target:int32" \
  -o "duck:$INPUT_DIR/composite.duckdb" \
  --table "comp_users" --strategy Recreate --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/composite_inc.csv" --column-types "Target:int32" \
  -o "duck:$INPUT_DIR/composite.duckdb" \
  --table "comp_users" --strategy Upsert   --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "duck:$INPUT_DIR/composite.duckdb" \
  --query "SELECT Region, Branch, CAST(Target AS INT) AS Target FROM comp_users ORDER BY Region, Branch" \
  -o "$INPUT_DIR/comp_duck.csv" --no-stats > /dev/null
verify_composite "$INPUT_DIR/comp_duck.csv" "DuckDB"

echo "      SQLite..."
"$DTPIPE" -i "$INPUT_DIR/composite_source.csv" --column-types "Target:int32" \
  -o "sqlite:$INPUT_DIR/composite.db" \
  --table "comp_users" --strategy Recreate --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/composite_inc.csv" --column-types "Target:int32" \
  -o "sqlite:$INPUT_DIR/composite.db" \
  --table "comp_users" --strategy Upsert   --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "sqlite:$INPUT_DIR/composite.db" \
  --query "SELECT Region, Branch, CAST(Target AS INT) AS Target FROM comp_users ORDER BY Region, Branch" \
  -o "$INPUT_DIR/comp_sqlite.csv" --no-stats > /dev/null
verify_composite "$INPUT_DIR/comp_sqlite.csv" "SQLite"

echo "      Postgres..."
"$DTPIPE" -i "$INPUT_DIR/composite_source.csv" --column-types "Target:int32" \
  -o "$PG" \
  --table "comp_users" --strategy Recreate --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/composite_inc.csv" --column-types "Target:int32" \
  -o "$PG" \
  --table "comp_users" --strategy Upsert   --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$PG" \
  --query "SELECT region, branch, CAST(target AS INT) AS target FROM comp_users ORDER BY region, branch" \
  -o "$INPUT_DIR/comp_pg.csv" --no-stats > /dev/null
verify_composite "$INPUT_DIR/comp_pg.csv" "Postgres"

echo "      MSSQL..."
"$DTPIPE" -i "$INPUT_DIR/composite_source.csv" --column-types "Target:int32" \
  -o "$MSSQL_CONN" \
  --table "CompUsers" --strategy Recreate --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/composite_inc.csv" --column-types "Target:int32" \
  -o "$MSSQL_CONN" \
  --table "CompUsers" --strategy Upsert   --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$MSSQL_CONN" \
  --query "SELECT Region, Branch, CAST(Target AS INT) AS Target FROM CompUsers ORDER BY Region, Branch" \
  -o "$INPUT_DIR/comp_mssql.csv" --no-stats > /dev/null
verify_composite "$INPUT_DIR/comp_mssql.csv" "MSSQL"

echo "      Oracle..."
"$DTPIPE" -i "$INPUT_DIR/composite_source.csv" --column-types "Target:int32" \
  -o "$ORA_CONN" \
  --table "COMP_USERS" --strategy Recreate --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$INPUT_DIR/composite_inc.csv" --column-types "Target:int32" \
  -o "$ORA_CONN" \
  --table "COMP_USERS" --strategy Upsert   --key "Region,Branch" --no-stats > /dev/null
"$DTPIPE" -i "$ORA_CONN" \
  --query "SELECT Region, Branch, CAST(Target AS INT) AS Target FROM COMP_USERS ORDER BY Region, Branch" \
  -o "$INPUT_DIR/comp_ora.csv" --no-stats > /dev/null
verify_composite "$INPUT_DIR/comp_ora.csv" "Oracle"

# ----------------------------------------
# 11. Incremental Loading (Postgres E2E)
# ----------------------------------------
echo "[11/11] Incremental Loading E2E (Postgres)..."

rm -f "$INPUT_DIR/smoke_cursor.sync"
cat > "$INPUT_DIR/inc_source_initial.csv" <<'EOF'
Id,EventDate,Status
1,2026-06-01T10:00:00,Pending
2,2026-06-02T10:00:00,Active
EOF

# 11.1 Full Load initial (cursor interpolation with default value)
"$DTPIPE" -i "csv:$INPUT_DIR/inc_source_initial.csv" \
  --column-types "Id:int32,EventDate:datetime,Status:string" \
  -o "$PG" --table "smoke_events" --strategy Recreate --key "Id" \
  --cursor "EventDate" --state "$INPUT_DIR/smoke_cursor.sync" --no-stats > /dev/null

# Verify that the cursor was created and contains 2026-06-02T10:00:00
if ! grep -q "2026-06-02T10:00:00" "$INPUT_DIR/smoke_cursor.sync"; then
    echo "❌ FAILED: Incremental Loading E2E - State file not properly initialized"
    cat "$INPUT_DIR/smoke_cursor.sync"
    exit 1
fi

# 11.2 Incremental Load (with persisted cursor)
cat > "$INPUT_DIR/inc_source_delta.csv" <<'EOF'
Id,EventDate,Status
2,2026-06-02T10:00:00,Active
3,2026-06-03T10:00:00,Processed
4,2026-06-04T10:00:00,Closed
EOF

# Using DuckDB direct mode to filter CSV via the state file
"$DTPIPE" -i "duck:" \
  --query "SELECT CAST(Id AS INT) AS Id, EventDate, Status FROM read_csv_auto('$INPUT_DIR/inc_source_delta.csv', types={'EventDate': 'TIMESTAMP'}) WHERE EventDate > '\${{cursor://$INPUT_DIR/smoke_cursor.sync}}'" \
  -o "$PG" --table "smoke_events" --strategy Upsert --key "Id" \
  --cursor "EventDate" --state "$INPUT_DIR/smoke_cursor.sync" --no-stats > /dev/null

# 11.3 Export and verify target
"$DTPIPE" -i "$PG" --query "SELECT Id, Status FROM smoke_events ORDER BY Id" \
  -o "$INPUT_DIR/smoke_events_final.csv" --no-stats > /dev/null

tr -d '\r' < "$INPUT_DIR/smoke_events_final.csv" > "$INPUT_DIR/smoke_events_final.clean"

EVENTS_COUNT=$(tail -n +2 "$INPUT_DIR/smoke_events_final.clean" | wc -l | tr -d ' ')
[ "$EVENTS_COUNT" -eq 4 ] || { echo "❌ FAILED: Incremental Loading E2E - Expected 4 rows in DB, got $EVENTS_COUNT"; exit 1; }

# Verify that the state was updated with MAX = 2026-06-04
if ! grep -q "2026-06-04T" "$INPUT_DIR/smoke_cursor.sync"; then
    echo "❌ FAILED: Incremental Loading E2E - State file not updated to max value"
    exit 1
fi

echo "✅ Incremental Loading (Postgres) Verified."
rm -f "$INPUT_DIR/inc_source_initial.csv" "$INPUT_DIR/inc_source_delta.csv" "$INPUT_DIR/smoke_events_final.csv" "$INPUT_DIR/smoke_events_final.clean" "$INPUT_DIR/smoke_cursor.sync"

echo "--------------------------------------------------"
echo "🎉 GOLDEN SMOKE TEST PASSED: All Systems Nominal"
echo "--------------------------------------------------"

cleanup
