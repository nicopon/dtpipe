#!/usr/bin/env bash
# Feeds the clients example: every INTERVAL seconds, a random number (1..MAX) of new clients of each
# type (business, individual) is appended to node-1's clients.sqlite, until stopped (Ctrl-C) or COUNT ticks.
#
#   tools/clients_feed.sh [feed]       the loop         COUNT=3 INTERVAL=1 for a short one
#   tools/clients_feed.sh counts       clients per type in the source, rows and last client_number per target base
#
# The target is the compose stack by default, `LAB_TARGET=local` the local lab (`lab.sh up`). The rows are
# written by dtpipe itself, in node-1's own container on the stack, and each base is read in its own node's
# (node-3): no file is shared across services nor written across the host/VM boundary.
# The table is created on the first tick; its client_number is assigned by the database, one writer.
set -euo pipefail

LAB="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="${LAB_TARGET:-stack}"
INTERVAL="${INTERVAL:-5}"
MAX="${MAX:-100}"
COUNT="${COUNT:-0}"   # 0: until stopped

case "$TARGET" in
    stack)
        # The stack's compose file is the lab's own; exec needs no other variable.
        run() { local node="$1"; shift; docker compose -f "$LAB/compose.yaml" exec -T "$node" /usr/local/bin/dtpipe "$@"; }
        DIR=/lab/state ;;
    local)
        run() { shift; "${DTPIPE:-$LAB/../dist/release/dtpipe}" "$@"; }
        DIR="${LAB_STATE:-$LAB/.state}" ;;
    *) echo "LAB_TARGET is stack or local, not '$TARGET'" >&2; exit 1 ;;
esac
SOURCE="$DIR/node-1/clients.sqlite"

DDL="CREATE TABLE IF NOT EXISTS clients (
  client_number INTEGER PRIMARY KEY AUTOINCREMENT,
  client_type TEXT NOT NULL CHECK (client_type IN ('business','individual')),
  name TEXT NOT NULL, email TEXT NOT NULL, city TEXT NOT NULL, created_at TEXT NOT NULL)"

# add <type> <count>: appends that many fake clients; the key is left to the database, so the table's
# client_number is not a column of the rows (hence no schema validation against the target).
add() {
    local out
    out="$(run node-1 -i "generate:$2" --fake "name:name.fullName" --fake "email:internet.email" --fake "city:address.city" \
        --fake-locale fr --alias g \
        --from g --sql "SELECT '$1' AS client_type, name, email, city, strftime(now(), '%Y-%m-%d %H:%M:%S') AS created_at FROM g" \
        -o "sqlite:$SOURCE" --table clients --strategy Append --pre-exec "$DDL" --no-schema-validation --no-stats 2>&1)" \
        || { echo "$out" >&2; return 1; }
}

# table <node> <db> <query>: the rows of a query on a node's database, as CSV.
table() { run "$1" -i "sqlite:$2" --query "$3" -o csv:/dev/stdout --no-stats 2>/dev/null | sed -n '/^[a-z_]*,/,$p'; }

counts() {
    echo "source  (node-1/clients.sqlite)"
    table node-1 "$SOURCE" "SELECT client_type, count(*) AS clients, max(client_number) AS last_number FROM clients GROUP BY 1 ORDER BY 1"
    for type in business individual; do
        echo "target  (node-3/clients-$type.sqlite)"
        table node-3 "$DIR/node-3/clients-$type.sqlite" "SELECT count(*) AS clients, max(client_number) AS last_number FROM clients" \
            || echo "  (nothing loaded yet)"
    done
}

feed() {
    local tick=0
    echo "Feeding $SOURCE every ${INTERVAL}s, 1..${MAX} clients of each type per tick (Ctrl-C to stop)"
    while :; do
        tick=$((tick + 1))
        local business=$((RANDOM % MAX + 1)) individual=$((RANDOM % MAX + 1))
        add business "$business"
        add individual "$individual"
        printf '%s  tick %d: +%d business, +%d individual\n' "$(date +%H:%M:%S)" "$tick" "$business" "$individual"
        [[ "$COUNT" -gt 0 && "$tick" -ge "$COUNT" ]] && break
        sleep "$INTERVAL"
    done
}

case "${1:-feed}" in
    feed) trap 'echo; echo stopped; exit 0' INT TERM; feed ;;
    counts) counts ;;
    *) echo "usage: $0 [feed|counts]" >&2; exit 1 ;;
esac
