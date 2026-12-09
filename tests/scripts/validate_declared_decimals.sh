#!/usr/bin/env bash
# validate_declared_decimals.sh — a decimal column the source declares a width for must reach the
# output at that width; one that declares none reads with no trailing zeros, on both paths.
#
# The ADO readers share one type resolver. A reader that dropped the declared precision wrote every
# NUMBER(p,s) / DECIMAL(p,s) with 18 decimals; Oracle also reads a small NUMBER(p,s) as a double.
# Each source is read straight to the writer, and again through a --compute step, which reads each cell
# of a batch and writes it back. Both stay columnar: the ADO readers' row path (ReadBatchesAsync), which no
# -i … -o … command reaches, is AdoRowPathDecimalTests'.
# Needs tests/infra (Oracle, MySQL) — sources lib/test_connections.sh.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/test_connections.sh
source "$SCRIPT_DIR/lib/test_connections.sh"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
DTPIPE="${DTPIPE:-$ROOT_DIR/src/DtPipe/bin/Debug/net10.0/DtPipe}"
[ -f "$DTPIPE" ] || DTPIPE="$ROOT_DIR/dist/release/dtpipe"
export DTPIPE_NO_TUI=1

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

GREEN='\033[0;32m' RED='\033[0;31m' NC='\033[0m'
FAILED=0
ok()   { echo -e "${GREEN}OK: $1${NC}"; }
fail() { echo -e "${RED}FAIL: $1${NC}"; FAILED=1; }

ORA_SYS="ora:Data Source=localhost:1522/FREEPDB1;User Id=system;Password=password;Connection Timeout=${TEST_CONNECT_TIMEOUT}"

docker exec -i dtpipe-integ-oracle sqlplus -s system/password@//localhost:1521/FREEPDB1 >/dev/null <<'SQL'
whenever sqlerror continue
drop table probe_declared_dec purge;
create table probe_declared_dec(id number(10) primary key, bare number, n385 number(38,5),
  n380 number(38,0), n102 number(10,2), n189 number(18,9), bd binary_double);
insert into probe_declared_dec values (1, 7, 12345.12345, 12345678901234567890, 12345678.12, 12345.123456789, 2.5);
commit;
SQL

docker exec -i dtpipe-integ-mysql mysql -utestuser -ppassword integration >/dev/null 2>&1 <<'SQL'
drop table if exists probe_declared_dec;
create table probe_declared_dec(id int primary key, d189 decimal(18,9), d102 decimal(10,2), d200 decimal(20,0));
insert into probe_declared_dec values (1, 12345.123456789, 12345678.12, 12345678901234567890);
SQL

MSSQL_SETUP="$TMP_DIR/mssql_setup.sql"
cat > "$MSSQL_SETUP" <<'SQL'
drop table if exists master.dbo.probe_declared_dec;
GO
create table master.dbo.probe_declared_dec(id int primary key, d189 decimal(18,9), d102 decimal(10,2), d200 decimal(20,0));
GO
insert into master.dbo.probe_declared_dec values (1, 12345.123456789, 12345678.12, 12345678901234567890);
GO
SQL
docker cp "$MSSQL_SETUP" dtpipe-integ-mssql-tools:/tmp/probe_declared_dec.sql >/dev/null
docker exec dtpipe-integ-mssql-tools bash -c '/opt/mssql-tools*/bin/sqlcmd -C -S dtpipe-integ-mssql -U sa -P "Password123!" -i /tmp/probe_declared_dec.sql' >/dev/null 2>&1

# SQL Server compiles a batch before running it, so each statement gets its own (GO): an INSERT in the
# same batch as the CREATE is compiled against the table the previous run left behind.
# expect <label> <connection> <expected CSV data row> [extra dtpipe args...]
expect() {
  local label="$1" conn="$2" want="$3"; shift 3
  local out="$TMP_DIR/out.csv"
  rm -f "$out"
  if ! "$DTPIPE" -i "$conn" --query "select * from probe_declared_dec" "$@" -o "csv:$out" --no-stats >/dev/null 2>&1; then
    fail "$label: dtpipe failed"; return
  fi
  local got
  got="$(sed -n 2p "$out" | tr -d '\r')"
  if [ "$got" = "$want" ]; then ok "$label"; else fail "$label: expected '$want', got '$got'"; fi
}

# BARE (NUMBER with no constraint) and BD (BINARY_DOUBLE) are not declared decimals: one that reads
# with no trailing zeros and a double respectively.
expect "oracle columnar" "$ORA_SYS" \
  "1,7,12345.12345,12345678901234567890,12345678.12,12345.123456789,2.5"
expect "oracle through a compute step" "$ORA_SYS" \
  "1,7,12345.12345,12345678901234567890,12345678.12,12345.123456789,2.5" --compute "ID:row.ID"

expect "sqlserver columnar" "$MSSQL" "1,12345.123456789,12345678.12,12345678901234567890"
expect "sqlserver through a compute step" "$MSSQL" "1,12345.123456789,12345678.12,12345678901234567890" --compute "id:row.id"

expect "mysql columnar" "$MYSQL" "1,12345.123456789,12345678.12,12345678901234567890"
expect "mysql through a compute step" "$MYSQL" "1,12345.123456789,12345678.12,12345678901234567890" --compute "id:row.id"

# Write side: a column declared DECIMAL(18,9) is created at that width on every fixed-point engine and
# reads back exact. SQLite stores a float whatever is declared, so it is not part of this check.
WRITE_Q="select 1 as id, 12345.123456789::DECIMAL(18,9) as d, 0.000000001::DECIMAL(18,9) as tiny"
for target in "postgres|$PG" "mysql|$MYSQL" "sqlserver|$MSSQL" "oracle|$ORA" "duckdb|duck:$TMP_DIR/w.duckdb"; do
  label="${target%%|*}"; conn="${target#*|}"
  out="$TMP_DIR/w_$label.csv"
  if ! "$DTPIPE" -i "duck::memory:" --query "$WRITE_Q" -o "$conn" --table probe_declared_dec_w --strategy Recreate --no-stats >/dev/null 2>&1 \
     || ! "$DTPIPE" -i "$conn" --query "select * from probe_declared_dec_w" -o "csv:$out" --no-stats >/dev/null 2>&1; then
    fail "$label write: dtpipe failed"; continue
  fi
  got="$(sed -n 2p "$out" | tr -d '\r')"
  want="1,12345.123456789,0.000000001"
  if [ "$got" = "$want" ]; then ok "$label write keeps the declared width"; else fail "$label write: expected '$want', got '$got'"; fi
done

# Through a DAG memory channel: a decimal that declared no width creates the width it travels at, as it
# does without a channel, and one that declared (10,2) keeps it. Read from MySQL's catalog.
mysql_shape() {
  docker exec dtpipe-integ-mysql mysql -N -utestuser -ppassword integration -e \
    "select concat(numeric_precision, ',', numeric_scale) from information_schema.columns where table_schema='integration' and table_name='$1' and column_name='amount'" 2>/dev/null
}
"$DTPIPE" -i "generate:2" --fake "amount:finance.amount" --fake-seed 1 --alias src --from src \
  -o "$MYSQL" --table probe_declared_dec_chan_none --strategy Recreate --no-stats >/dev/null 2>&1 || fail "channel undeclared: dtpipe failed"
"$DTPIPE" -i "duck::memory:" --query "select 1.25::DECIMAL(10,2) as amount" --alias src --from src \
  -o "$MYSQL" --table probe_declared_dec_chan_decl --strategy Recreate --no-stats >/dev/null 2>&1 || fail "channel declared: dtpipe failed"
got="$(mysql_shape probe_declared_dec_chan_none)"
if [ "$got" = "38,18" ]; then ok "channel: undeclared decimal takes the width it travels at"; else fail "channel undeclared: expected '38,18', got '$got'"; fi
got="$(mysql_shape probe_declared_dec_chan_decl)"
if [ "$got" = "10,2" ]; then ok "channel: declared decimal keeps its width"; else fail "channel declared: expected '10,2', got '$got'"; fi
docker exec dtpipe-integ-mysql mysql -utestuser -ppassword integration -e "drop table if exists probe_declared_dec_chan_none; drop table if exists probe_declared_dec_chan_decl" >/dev/null 2>&1 || true

# Through an `arrow:` hop: the reader returns the width the Arrow schema declares, so the CREATE TABLE
# built before the first batch matches a direct read. Each catalog reports the width its own way.
"$DTPIPE" -i "duck::memory:" --query "select 12.50::DECIMAL(10,2) as amount" -o "arrow:$TMP_DIR/hop.arrow" --no-stats >/dev/null 2>&1 \
  || fail "arrow hop: writing the file failed"
arrow_shape() {
  case "$1" in
    postgres) docker exec dtpipe-integ-postgres psql -U postgres -d integration -tAc \
      "select numeric_precision||','||numeric_scale from information_schema.columns where table_name='probe_arrow_dec'" ;;
    mysql) docker exec dtpipe-integ-mysql mysql -N -utestuser -ppassword integration -e \
      "select concat(numeric_precision, ',', numeric_scale) from information_schema.columns where table_schema='integration' and table_name='probe_arrow_dec'" 2>/dev/null ;;
    sqlserver) docker exec dtpipe-integ-mssql-tools bash -c "/opt/mssql-tools*/bin/sqlcmd -C -S dtpipe-integ-mssql -U sa -P 'Password123!' -h -1 -W -Q \"set nocount on; select cast(numeric_precision as varchar)+','+cast(numeric_scale as varchar) from master.information_schema.columns where table_name='probe_arrow_dec'\"" ;;
    oracle) docker exec -i dtpipe-integ-oracle sqlplus -s system/password@//localhost:1521/FREEPDB1 <<'SQL'
set heading off feedback off
select data_precision||','||data_scale from all_tab_columns where owner='TESTUSER' and table_name='PROBE_ARROW_DEC';
SQL
    ;;
  esac
}
for target in "postgres|$PG" "mysql|$MYSQL" "sqlserver|$MSSQL" "oracle|$ORA"; do
  label="${target%%|*}"; conn="${target#*|}"
  if ! "$DTPIPE" -i "arrow:$TMP_DIR/hop.arrow" -o "$conn" --table probe_arrow_dec --strategy Recreate --no-stats >/dev/null 2>&1; then
    fail "$label arrow hop: dtpipe failed"; continue
  fi
  got="$(arrow_shape "$label" | tr -d ' \r' | grep -v '^$' | head -1)"
  if [ "$got" = "10,2" ]; then ok "$label arrow hop keeps the declared width"; else fail "$label arrow hop: expected '10,2', got '$got'"; fi
done
docker exec dtpipe-integ-postgres psql -U postgres -d integration -c "drop table if exists probe_arrow_dec" >/dev/null 2>&1 || true
docker exec dtpipe-integ-mysql mysql -utestuser -ppassword integration -e "drop table if exists probe_arrow_dec" >/dev/null 2>&1 || true
docker exec dtpipe-integ-mssql-tools bash -c '/opt/mssql-tools*/bin/sqlcmd -C -S dtpipe-integ-mssql -U sa -P "Password123!" -Q "drop table if exists master.dbo.probe_arrow_dec"' >/dev/null 2>&1 || true
docker exec -i dtpipe-integ-oracle sqlplus -s system/password@//localhost:1521/FREEPDB1 >/dev/null 2>&1 <<'SQL' || true
drop table testuser.probe_arrow_dec purge;
SQL

docker exec dtpipe-integ-postgres psql -U postgres -d integration -c "drop table if exists probe_declared_dec_w" >/dev/null 2>&1 || true
docker exec dtpipe-integ-mysql mysql -utestuser -ppassword integration -e "drop table if exists probe_declared_dec_w" >/dev/null 2>&1 || true
docker exec dtpipe-integ-mssql-tools bash -c '/opt/mssql-tools*/bin/sqlcmd -C -S dtpipe-integ-mssql -U sa -P "Password123!" -Q "drop table if exists master.dbo.probe_declared_dec_w; drop table if exists master.dbo.probe_declared_dec"' >/dev/null 2>&1 || true
docker exec -i dtpipe-integ-oracle sqlplus -s system/password@//localhost:1521/FREEPDB1 >/dev/null 2>&1 <<'SQL' || true
drop table testuser.probe_declared_dec_w purge;
SQL

docker exec -i dtpipe-integ-oracle sqlplus -s system/password@//localhost:1521/FREEPDB1 >/dev/null <<'SQL' || true
drop table probe_declared_dec purge;
SQL
docker exec dtpipe-integ-mysql mysql -utestuser -ppassword integration -e "drop table if exists probe_declared_dec" >/dev/null 2>&1 || true

exit "$FAILED"
