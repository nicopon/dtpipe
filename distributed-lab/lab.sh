#!/usr/bin/env bash
# Starts, stops and inspects the distributed lab: one coordinator, four data-node hosts and a
# runner, as plain local processes. Everything the lab writes lives under .state/ (databases,
# fragments, library, the bare repository the library is pushed to, the coordinator's SQLite database, logs).
#
#   ./lab.sh up        build, seed if needed, start everything, print the page URL
#                      (LAB_NODE_SANDBOX=1 starts the nodes in sandbox mode: see "nodes";
#                      LAB_REPLICAS="node-4=2,runner-1=2" starts that many hosts for those nodes,
#                      all of one identity: the first is named for the node, the others <node>.r2, ...)
#   LAB_STATE=DIR      moves the state directory (an absolute path), for a throw-away run: a relative one would not
#                      match the absolute paths in the command lines of the hosts' children
#   ./lab.sh down      stop every lab process: those the pid files name, and any other whose command line names the state
#                      directory (a lab whose pid files were lost). It says "Lab stopped" only when none is left, and
#                      otherwise lists them and fails
#   ./lab.sh nodes M   restart the node hosts, M = strict (a data node runs only its own bricks,
#                      the default) or sandbox (it runs any reader or writer, whatever it reads or
#                      writes: the Lab view's mode; compute goes to the runner in both)
#   ./lab.sh status    which processes run (those no pid file names too), and what the coordinator sees
#   ./lab.sh seed      rebuild the four databases (LAB_SCALE multiplies the row counts)
#   ./lab.sh smoke     every pipeline, distributed, against its monolithic witness
#   ./lab.sh smoke replicas   the replica model against node-4 carried by two hosts (LAB_REPLICAS=node-4=2, local lab only)
#   ./lab.sh ui        both pages render, and the coordinator has no designer (headless Chrome)
#   ./lab.sh studio    dtpipe studio against the lab: library, debug (watch, play, reset), run and stop, publish (headless Chrome)
#   ./lab.sh logs      follow every log
#   ./lab.sh reset     down, then delete .state/
#   ./lab.sh stack C   the same lab as the compose stack (compose.yaml), C being
#                        up      build the images and start the services (LAB_NODE_SANDBOX=1: sandbox nodes)
#                        down    stop them; .stack/ keeps the data
#                        nodes M, status, smoke [pass], logs: as above, against the stack
#                        restart-check [restore|restore-alone]: ends the coordinator's process and starts it again and checks that its state came
#                            back, a session included. restore does it on a copy of the state directory, as deploy/README.md's backup; restore-alone
#                            also empties the library's remote. Named only
#                        failover-check: starts a passive second coordinator (the profile failover), kills the first, waits for the
#                            second to serve and runs smoke against it. PostgreSQL only; named only
#   LAB_STACK_STORE=sqlite  the stack's coordinator keeps its state in .stack/coordinator and the postgres service stays out
#                           (postgresql, the default, keeps it in that service, whose data is in .stack/postgres); a stack is made
#                           on one store, so purge .stack/ to change it. LAB_POSTGRES_SECRET sets the database's password
#   LAB_STACK_E2E=1         `stack up` seals the stack's data plane: it makes a key (openssl rand -base64 32) in .stack/e2e/key, mode 0400,
#                           and the four data nodes and the runner read it through DtPipeNode__EndToEndEncryption__PreSharedKey=@file; the
#                           coordinator is given neither the key nor the setting. A stack is made one way: once .stack/e2e/key exists every
#                           command of the stack seals the nodes it starts, with or without the variable; delete that file, then `stack up`,
#                           to seal no more. `stack smoke e2e` plays the sealed stack's pass, named only
set -euo pipefail

LAB="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$LAB/.." && pwd)"
STATE="${LAB_STATE:-$LAB/.state}"
PORT="${LAB_PORT:-5180}"
URL="http://127.0.0.1:$PORT"
IDP_URL="http://127.0.0.1:${LAB_IDP_PORT:-5190}"
DTPIPE="${DTPIPE:-$REPO/dist/release/dtpipe}"
STACK="$LAB/.stack"
# Port 80 is never spelled: the stack's issuer names a port only when the variable is set (compose.yaml).
[[ "${LAB_STACK_HTTP_PORT:-}" == 80 ]] && unset LAB_STACK_HTTP_PORT
STACK_PORT="${LAB_STACK_HTTP_PORT:-80}"
STACK_SUFFIX="$([[ "$STACK_PORT" == 80 ]] || echo ":$STACK_PORT")"
STACK_URL="http://coordinator.localtest.me$STACK_SUFFIX"
NODES=(node-1 node-2 node-3 node-4 runner-1)

# The processes that carry the nodes: one per node, and the extra replicas LAB_REPLICAS asks for ("node=count",
# comma-separated), each named <node>.r<n>. A count that is not a number is an error, never one replica.
PROCS=()
for node in "${NODES[@]}"; do
    count=1
    for entry in $(echo "${LAB_REPLICAS:-}" | tr ',' ' '); do
        if [[ "${entry%%=*}" == "$node" ]]; then
            count="${entry#*=}"
            [[ "$count" =~ ^[1-9][0-9]*$ ]] || { echo "LAB_REPLICAS: '$entry' is not node=count" >&2; exit 1; }
        fi
    done
    PROCS+=("$node")
    for ((n = 2; n <= count; n++)); do PROCS+=("$node.r$n"); done
done
# The node a process carries: <node>.r<n> carries <node>.
node_of() { echo "${1%.r[0-9]*}"; }

# What to stop and to show: the processes above, and every replica a pid file still records, which a run of this
# script without the LAB_REPLICAS that started it would not otherwise see and would leave running.
ALL_PROCS=("${PROCS[@]}")
for node in "${NODES[@]}"; do
    for file in "$STATE"/run/"$node".r[0-9]*.pid; do
        [[ -e "$file" ]] || continue
        name="$(basename "$file" .pid)"
        [[ " ${ALL_PROCS[*]} " == *" $name "* ]] || ALL_PROCS+=("$name")
    done
done

# What the host must hold (require_tools, require_dtpipe): the checks every script of the repository shares.
# shellcheck source=../tests/scripts/lib/require.sh
source "$REPO/tests/scripts/lib/require.sh"

build() {
    [[ "${LAB_NO_BUILD:-}" == 1 ]] && return 0
    echo "Building the lab"
    dotnet build "$LAB/Lab.Idp/Lab.Idp.csproj" -c Release -o "$STATE/bin/idp" -v q -nologo >"$STATE/logs/build.log" 2>&1 \
        || { cat "$STATE/logs/build.log" >&2; exit 1; }
    # Published, not built: the server serves the wwwroot published beside it, the Lab view's with the product's pages.
    dotnet publish "$LAB/Lab.Coordinator/Lab.Coordinator.csproj" -c Release -o "$STATE/bin/coordinator" -v q -nologo >>"$STATE/logs/build.log" 2>&1 \
        || { cat "$STATE/logs/build.log" >&2; exit 1; }
    dotnet build "$LAB/Lab.NodeHost/Lab.NodeHost.csproj" -c Release -o "$STATE/bin/node" -v q -nologo >>"$STATE/logs/build.log" 2>&1 \
        || { cat "$STATE/logs/build.log" >&2; exit 1; }
}

seed() {
    require_dtpipe "$DTPIPE"
    echo "Seeding the node databases"
    "$LAB/seed/seed.sh" "$DTPIPE" "$STATE" "${LAB_SCALE:-1}"
}

is_running() { [[ -f "$STATE/run/$1.pid" ]] && kill -0 "$(cat "$STATE/run/$1.pid")" 2>/dev/null; }

# Whether process $1, whose command line is $2, is a runner host of this lab: `dtpipe node --runner` names no path, so its state
# directory is read from its environment.
is_lab_runner() {
    [[ "$2" == *" node --runner" ]] && [[ "$(ps eww -o command= -p "$1" 2>/dev/null)" == *"DtPipeNode__StateDirectory=$STATE/"* ]]
}

# Every process of the lab, as "pid<TAB>command", except this script and its ancestors: those whose command line names the state
# directory, and the runner hosts whose environment does. The processes of a lab that no pid file records are found this way,
# and so are the dtpipe children a killed host left behind.
lab_processes() {
    local keep=" $$ " pid="$$" ppid args
    while pid="$(ps -o ppid= -p "$pid" 2>/dev/null | tr -d ' ')"; [[ -n "$pid" && "$pid" -gt 1 ]]; do keep+="$pid "; done
    while read -r pid ppid args; do
        [[ "$keep" == *" $pid "* ]] && continue
        if [[ "$args" == *"$STATE/"* ]] || is_lab_runner "$pid" "$args"; then printf '%s\t%s\n' "$pid" "$args"; fi
    done < <(ps -ww -eo pid=,ppid=,args=)
    return 0
}

# Whether $1 is a process a pid file records, or a descendant of one.
is_tracked() {
    local pid="$1" file
    while [[ -n "$pid" && "$pid" -gt 1 ]]; do
        for file in "$STATE"/run/*.pid; do
            [[ -e "$file" && "$(cat "$file")" == "$pid" ]] && return 0
        done
        pid="$(ps -o ppid= -p "$pid" 2>/dev/null | tr -d ' ')"
    done
    return 1
}

# The lab processes no pid file accounts for, as lab_processes prints them.
untracked_processes() {
    local pid args
    while IFS=$'\t' read -r pid args; do
        [[ -n "$pid" ]] && ! is_tracked "$pid" && printf '%s\t%s\n' "$pid" "$args"
    done < <(lab_processes)
    return 0
}

# Stops every lab process the pid files did not stop: TERM, a moment to end, then KILL. Prints what it stops.
sweep() {
    local found pid args
    found="$(lab_processes)"
    [[ -n "$found" ]] || return 0
    while IFS=$'\t' read -r pid args; do
        echo "  stopping pid $pid: ${args:0:110}"
        kill -TERM "$pid" 2>/dev/null || true
    done <<<"$found"
    for _ in $(seq 1 20); do [[ -z "$(lab_processes)" ]] && return 0; sleep 0.25; done
    while IFS=$'\t' read -r pid _; do kill -KILL "$pid" 2>/dev/null || true; done <<<"$(lab_processes)"
    for _ in $(seq 1 12); do [[ -z "$(lab_processes)" ]] && return 0; sleep 0.25; done
}

# Refuses to start over what an earlier lab left: a process of the lab no pid file names, or a port the coordinator or the
# IdP needs that something else holds. Both make the next start fail later, and without saying why.
require_clean_start() {
    local found port pid
    found="$(untracked_processes)"
    if [[ -n "$found" ]]; then
        echo "Processes of the lab that no pid file names are running; ./lab.sh down stops them:" >&2
        echo "$found" | cut -c1-150 | sed 's/^/  /' >&2
        exit 1
    fi
    command -v lsof >/dev/null 2>&1 || return 0
    for port in "$PORT" "${LAB_IDP_PORT:-5190}"; do
        for pid in $(lsof -nP -iTCP:"$port" -sTCP:LISTEN -t 2>/dev/null); do
            is_tracked "$pid" && continue
            echo "Port $port is held by pid $pid, which is not the lab's: $(ps -o args= -p "$pid" | cut -c1-110)" >&2
            exit 1
        done
    done
}

start() {
    local name="$1"; shift
    if is_running "$name"; then echo "  $name already running"; return; fi
    "$@" >"$STATE/logs/$name.log" 2>&1 &
    echo $! >"$STATE/run/$name.pid"
    echo "  $name started (pid $!)"
}

# The test IdP every token comes from: the nodes' client credentials, and the coordinator's trust.
# Its signing key lives in .state/idp/, so tokens survive its restart. Extra arguments are passed on
# (tools/campaign.py shortens the token lifetime with --Idp:AccessTokenLifetimeSeconds=20).
start_idp() {
    start idp dotnet "$STATE/bin/idp/Lab.Idp.dll" --urls "$IDP_URL" --Idp:Issuer="$IDP_URL" \
        --Idp:ClientsFile="$LAB/idp-clients.json" --Idp:SigningKeyFile="$STATE/idp/signing-key.pem" "$@"
    for _ in $(seq 1 60); do
        python3 -c 'import sys,urllib.request; urllib.request.urlopen(sys.argv[1] + "/healthz", timeout=2)' "$IDP_URL" 2>/dev/null && return
        sleep 0.5
    done
    echo "The IdP did not come up; see $STATE/logs/idp.log" >&2; exit 1
}

# The bare repository the coordinator's library is pushed to, beside the state so that a reset takes it too: with it
# the local library is a copy, which a restart reads back. A deployment points the coordinator at a git server instead.
library_remote() {
    [[ -f "$STATE/library.git/HEAD" ]] || git init -q --bare -b main "$STATE/library.git"
}

# Replaces this shell with the lab's coordinator (the server and the Lab view), on the lab's state and seeds. Extra
# arguments are passed on. The one way the server starts, for this script and for tools/campaign.py.
exec_coordinator() {
    library_remote
    exec dotnet "$STATE/bin/coordinator/Lab.Coordinator.dll" --urls "$URL" \
        --Coordinator:StateDirectory="$STATE" --Coordinator:Authority="$IDP_URL" \
        --Lab:Scenarios="$LAB/pipelines" \
        --Coordinator:LibrarySeed="$LAB/library-seed" --Coordinator:RightsSeed="$LAB/rights-seed.json" \
        --Coordinator:Library:Remote:Url="$STATE/library.git" \
        --Coordinator:Ui:ClientSecret=coordinator-ui-lab-secret --Coordinator:Studio:ClientId=dtpipe-studio \
        --Coordinator:Initialize=true \
        --Coordinator:Roles:Admin="${LAB_ADMIN:-labadmin}@dtpipe.test" \
        --Coordinator:Roles:Designer=labdesigner@dtpipe.test --Coordinator:Roles:Reader=labreader@dtpipe.test "$@"
}

# Replaces this shell with node $1's host, pointed at the coordinator $2: `dtpipe node --runner` for a
# node file whose role is runner, configured through its environment, else the lab's data node host.
# LAB_NODE_FILE names another declaration of the node (a replica at another version of a brick).
# The one way a node starts, for this script and for tools/campaign.py and smoke.py.
exec_node() {
    local node="$1" coordinator="$2" file="${LAB_NODE_FILE:-$LAB/nodes/$1.json}"
    if [[ "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("role", ""))' "$file")" == runner ]]; then
        local id secret description
        { read -r id; read -r secret; read -r description; } < <(python3 -c \
            'import json,sys; n=json.load(open(sys.argv[1])); print(n.get("clientId", n["name"])); print(n["secret"]); print(n.get("description", ""))' "$file")
        export DtPipeNode__Name="$node" DtPipeNode__Description="$description" DtPipeNode__CoordinatorUrl="$coordinator" \
            DtPipeNode__DtPipe="$DTPIPE" DtPipeNode__StateDirectory="$STATE/$node" DtPipeNode__Oidc__Authority="$IDP_URL" \
            DtPipeNode__Oidc__ClientId="$id" DtPipeNode__Oidc__ClientSecret="$secret" DtPipeNode__FaultInjection=true
        exec "$DTPIPE" node --runner
    fi
    exec dotnet "$STATE/bin/node/Lab.NodeHost.dll" --config "$file" --state "$STATE" --coordinator "$coordinator" --idp "$IDP_URL" --dtpipe "$DTPIPE"
}

# A data node holds its fragments to its bricks unless LAB_NODE_SANDBOX=1 is in its own environment;
# a strict host has the variable removed, whatever this shell exports. A runner runs any fragment.
# TEXT_NODE alone sends its bricks' text when a designer asks (DtPipeNode__ServeBrickText, every
# replica of it alike); every other host has the variable removed, so ui_check.py sees both answers.
# env reads its -u options before its assignments: both variables go, then come back where they apply.
TEXT_NODE=node-1
start_nodes() {
    local sandbox=()
    [[ "$1" == sandbox ]] && sandbox=(LAB_NODE_SANDBOX=1)
    for proc in "${PROCS[@]}"; do
        local node text=()
        node="$(node_of "$proc")"
        [[ "$node" == "$TEXT_NODE" ]] && text=(DtPipeNode__ServeBrickText=true)
        start "$proc" env -u LAB_NODE_SANDBOX -u DtPipeNode__ServeBrickText ${sandbox[@]+"${sandbox[@]}"} ${text[@]+"${text[@]}"} \
            "$LAB/lab.sh" exec-node "$node" "$URL"
    done
}

# Whether every node host of the coordinator at $1 announces the mode $2 (waiting up to $3 seconds):
# their own word is the only truth.
nodes_report() { python3 "$LAB/tools/nodes_report.py" "$1" "$2" "$3" "${#NODES[@]}"; }

# Undoes every deployment of the coordinator at $1: the fragments a node host holds go with it.
undeploy_all() {
    python3 - "$1" "$LAB/tools" <<'PY'
import sys
sys.path.insert(0, sys.argv[2])
from lab_session import Session
session = Session(sys.argv[1], timeout=60)
for d in session.call("/api/deployments"):
    try: session.call(f"/api/deployments/{d['pipelineId']}", method="DELETE")
    except Exception as e: print(f"  {d['pipelineId']}: not undeployed ({e})")
PY
}

# The nodes the coordinator at $1 sees, one line each.
nodes_table() {
    python3 "$LAB/tools/lab_session.py" "$1" /api/nodes | python3 -c "$(cat <<'EOF'
import json, sys
for n in json.load(sys.stdin):
    replicas = n["replicas"]
    connected = sum(1 for r in replicas if r["connected"])
    runs = sum(r["runs"] for r in replicas)
    state = "online " if n["online"] else "offline"
    print(f"  {n['name']:8} {state} {'+'.join(n['groups']):10} replicas {connected}/{len(replicas)}  runs {runs}")
EOF
)"
}

up() {
    require_tools dotnet python3 curl git
    require_dtpipe "$DTPIPE"
    require_clean_start
    mkdir -p "$STATE/logs" "$STATE/run"
    build
    [[ -f "$STATE/node-1/crm.sqlite" ]] || seed

    echo "Starting"
    start_idp
    start coordinator "$LAB/lab.sh" exec-coordinator

    for _ in $(seq 1 60); do
        curl -fs "$URL/healthz" >/dev/null 2>&1 && break
        sleep 0.5
    done
    curl -fs "$URL/healthz" >/dev/null || { echo "The coordinator did not come up; see $STATE/logs/coordinator.log" >&2; exit 1; }

    start_nodes "$([[ "${LAB_NODE_SANDBOX:-}" == 1 ]] && echo sandbox || echo strict)"

    echo
    echo "Lab ready: $URL"
}

# The fragments a node host holds go with it, so every deployment is undone first.
nodes_mode() {
    local mode="${1:-}"
    [[ "$mode" == strict || "$mode" == sandbox ]] || { echo "usage: $0 nodes strict|sandbox" >&2; exit 1; }
    if nodes_report "$URL" "$mode" 0; then return; fi

    echo "Nodes: $mode"
    undeploy_all "$URL"
    for proc in "${ALL_PROCS[@]}"; do
        if is_running "$proc"; then kill -TERM "$(cat "$STATE/run/$proc.pid")" 2>/dev/null || true; fi
    done
    for proc in "${ALL_PROCS[@]}"; do
        for _ in $(seq 1 20); do is_running "$proc" || break; sleep 0.25; done
        if is_running "$proc"; then kill -KILL "$(cat "$STATE/run/$proc.pid")" 2>/dev/null || true; fi
        rm -f "$STATE/run/$proc.pid"
    done
    start_nodes "$mode"
    nodes_report "$URL" "$mode" 90 || { echo "The node hosts did not come back in $mode mode." >&2; exit 1; }
}

# The passes of smoke.py, each on nodes in the mode it needs: the lab pass puts branches that are not
# bricks on data nodes, so it runs on sandbox nodes; every other pass runs on strict ones, which is
# what they prove. The replicas pass is played only when named, on a lab started with LAB_REPLICAS=node-4=2.
# $1 is the function that switches the node hosts, $2 and $3 the coordinator's URL
# and the state directory smoke.py reads; the rest are the caller's arguments.
smoke_passes() {
    local switch="$1" url="$2" state="$3"; shift 3
    local pass="${1:-}"
    case "$pass" in lab|library|rights|faults|bricks|cursor|sandbox|replicas|keys|e2e) shift ;; *) pass="" ;; esac
    local code=0
    run_pass() {
        local mode="$1" name="$2"; shift 2
        "$switch" "$mode"
        python3 -u "$LAB/smoke.py" "$url" "$DTPIPE" "$state" "$name" "$@" || code=1
    }
    if [[ -z "$pass" ]]; then
        run_pass sandbox lab "$@"
        run_pass sandbox sandbox
        run_pass strict library "$@"
        for name in rights faults bricks cursor; do run_pass strict "$name"; done
    elif [[ "$pass" == lab || "$pass" == sandbox ]]; then
        run_pass sandbox "$pass" "$@"
    else
        run_pass strict "$pass" "$@"
    fi
    return $code
}

down() {
    local names=(coordinator idp "${ALL_PROCS[@]}")
    # Nodes first, so each can tear down its own dtpipe children while the coordinator still answers.
    for name in "${ALL_PROCS[@]}" coordinator idp; do
        if is_running "$name"; then
            kill -TERM "$(cat "$STATE/run/$name.pid")" 2>/dev/null || true
        fi
    done
    for name in "${names[@]}"; do
        for _ in $(seq 1 20); do is_running "$name" || break; sleep 0.25; done
        if is_running "$name"; then kill -KILL "$(cat "$STATE/run/$name.pid")" 2>/dev/null || true; fi
        rm -f "$STATE/run/$name.pid"
    done
    sweep
    local left
    left="$(lab_processes)"
    if [[ -n "$left" ]]; then
        echo "The lab is NOT stopped: these processes of it are still running:" >&2
        echo "$left" | cut -c1-150 | sed 's/^/  /' >&2
        exit 1
    fi
    echo "Lab stopped"
}

status() {
    for name in idp coordinator "${ALL_PROCS[@]}"; do
        if is_running "$name"; then echo "  $name  running (pid $(cat "$STATE/run/$name.pid"))"; else echo "  $name  stopped"; fi
    done
    local pid args
    while IFS=$'\t' read -r pid args; do
        [[ -n "$pid" ]] && echo "  untracked  pid $pid: ${args:0:100}"
    done < <(untracked_processes)
    if curl -fs "$URL/healthz" >/dev/null 2>&1; then
        echo
        nodes_table "$URL"
    fi
}

# The compose stack: the same lab in containers, reached by the names its proxy answers to (never
# 127.0.0.1, which the local lab's cookies hold). smoke.py is the one the local lab runs, pointed at
# STACK_URL; LAB_TARGET=stack tells it where the stack differs.
# The images are built from the commit HEAD names, and the services that mount .stack/ run as the user who owns it.
# LAB_STACK_STORE=sqlite keeps the coordinator's state in its own directory and leaves the postgres service (a profile) out; the
# default is PostgreSQL. A stack is made on one store: purge .stack/ to change it. The connection string reaches the coordinator
# through its environment, as a secret does.
compose() {
    local store="${LAB_STACK_STORE:-postgresql}" secret="${LAB_POSTGRES_SECRET:-coordinator-db-lab-secret}"
    [[ "$store" == postgresql || "$store" == sqlite ]] || { echo "LAB_STACK_STORE is postgresql or sqlite, not '$store'" >&2; return 1; }
    # A sealed stack (.stack/e2e/key exists): the nodes and the runner are given the setting and the key's file, which the services
    # mount at /run/lab-e2e. Otherwise the two variables are absent, never empty, and compose passes nothing.
    local sealed=()
    [[ -s "$STACK/e2e/key" ]] && sealed=(DtPipeNode__EndToEndEncryption__Enabled=true DtPipeNode__EndToEndEncryption__PreSharedKey=@/run/lab-e2e/key)
    (cd "$LAB" \
        && env ${sealed[@]+"${sealed[@]}"} \
            SOURCE_REVISION="$(git rev-parse HEAD)" LAB_UID="$(id -u)" LAB_GID="$(id -g)" LAB_STACK_STORE="$store" LAB_POSTGRES_SECRET="$secret" \
            LAB_STACK_CONNECTION="$([[ "$store" == postgresql ]] && echo "Host=postgres;Username=postgres;Password=$secret;Database=coordinator")" \
            COMPOSE_PROFILES="$([[ "$store" == postgresql ]] && echo postgresql)" \
            docker compose "$@")
}

# The node services take their mode from LAB_NODE_SANDBOX, which compose reads from this shell.
stack_nodes_mode() {
    local mode="${1:-}"
    [[ "$mode" == strict || "$mode" == sandbox ]] || { echo "usage: $0 stack nodes strict|sandbox" >&2; exit 1; }
    if nodes_report "$STACK_URL" "$mode" 0; then return; fi

    echo "Stack nodes: $mode"
    undeploy_all "$STACK_URL"
    LAB_NODE_SANDBOX="$([[ "$mode" == sandbox ]] && echo 1 || true)" \
        compose up -d --no-deps --force-recreate node-1 node-2 node-3 node-4
    nodes_report "$STACK_URL" "$mode" 90 || { echo "The stack's node hosts did not come back in $mode mode." >&2; exit 1; }
}

# Ends the coordinator's process and starts it again on the state it left, the way a deployment would; smoke.py restart
# runs it between two reads. `restore` also takes the state directory as deploy/README.md says a backup does (stopped, the
# whole directory copied), empties it and puts the copy back; `restore-alone` also empties the library's remote, as a
# deployment with none would have it, so that the restored library/ is the only copy.
stack_cycle() {
    local how="${1:-}"
    [[ "$how" == restart || "$how" == restore || "$how" == restore-alone ]] || { echo "usage: $0 stack cycle restart|restore|restore-alone" >&2; exit 1; }
    if [[ "$how" != restart ]]; then
        local copy="$STACK/coordinator.backup"
        compose stop coordinator
        rm -rf "${copy:?}"
        cp -a "$STACK/coordinator" "$copy"
        find "${STACK:?}/coordinator" -mindepth 1 -delete
        [[ "$how" == restore-alone ]] && find "${STACK:?}/library.git" -mindepth 1 -delete
        cp -a "$copy/." "$STACK/coordinator/"
        rm -rf "${copy:?}"
        compose start coordinator
    else
        compose restart coordinator
    fi
    for _ in $(seq 1 90); do curl -fs "$STACK_URL/healthz" >/dev/null 2>&1 && break; sleep 1; done
    nodes_report "$STACK_URL" strict 90 || { echo "The stack's node hosts did not come back after the coordinator's $how." >&2; exit 1; }
}

# Two coordinators on the stack's database: the standby waits passive (/healthz 503, /livez 200) while the first holds it, takes it
# once the first is killed, and smoke then passes against it. The stack is left on the standby; down, then up, puts it back.
stack_failover() {
    [[ "${LAB_STACK_STORE:-postgresql}" == postgresql ]] || { echo "failover-check needs LAB_STACK_STORE=postgresql: SQLite has no standby" >&2; exit 1; }
    stack_nodes_mode strict
    mkdir -p "$STACK/coordinator-standby"
    compose --profile failover up -d --wait coordinator-standby
    [[ "$(compose exec -T coordinator-standby curl -s -o /dev/null -w '%{http_code}' http://localhost:8080/healthz)" == 503 ]] \
        || { echo "The standby is not passive while the first coordinator holds the database." >&2; exit 1; }
    compose kill coordinator
    for _ in $(seq 1 90); do
        [[ "$(compose exec -T coordinator-standby curl -s -o /dev/null -w '%{http_code}' http://localhost:8080/healthz)" == 200 ]] && break
        sleep 1
    done
    nodes_report "$STACK_URL" strict 90 || { echo "The stack's node hosts did not reach the standby." >&2; exit 1; }
    LAB_TARGET=stack LAB_COORDINATOR_SERVICE=coordinator-standby smoke_passes stack_nodes_mode "$STACK_URL" "$STACK"
}

stack() {
    local command="${1:-}"; [[ $# -gt 0 ]] && shift
    case "$command" in
        up)
            # Created here, by the user, so that docker does not create them as root.
            mkdir -p "$STACK"/{idp,coordinator,library.git,lake,node-1,node-2,node-3,node-4,e2e}
            [[ "${LAB_STACK_STORE:-postgresql}" == sqlite ]] || mkdir -p "$STACK/postgres"
            # The key is the user's, mode 0400: the nodes run as the user, the runner reads it as root before it drops its privileges.
            require_container_engine
            require_tools curl python3
            [[ "${LAB_STACK_E2E:-}" == 1 ]] && require_tools openssl
            if [[ "${LAB_STACK_E2E:-}" == 1 && ! -s "$STACK/e2e/key" ]]; then
                (umask 077 && openssl rand -base64 32 >"$STACK/e2e/key") && chmod 0400 "$STACK/e2e/key"
            fi
            compose up -d --build --wait
            nodes_report "$STACK_URL" "$([[ "${LAB_NODE_SANDBOX:-}" == 1 ]] && echo sandbox || echo strict)" 90 \
                || { echo "The stack's node hosts did not come online; see ./lab.sh stack logs" >&2; exit 1; }
            echo
            echo "Stack ready: $STACK_URL (home page: http://lab.localtest.me$STACK_SUFFIX)"
            [[ ! -s "$STACK/e2e/key" ]] || echo "Data plane sealed: the nodes and the runner hold the key of .stack/e2e/key." ;;
        down) compose --profile '*' down ;;
        nodes) stack_nodes_mode "${1:-}" ;;
        cycle) stack_cycle "${1:-}" ;;
        restart-check)
            local how="${1:-restart}"
            stack_nodes_mode strict
            LAB_TARGET=stack LAB_COORDINATOR_RESTART="$LAB/lab.sh stack cycle $how" python3 -u "$LAB/smoke.py" "$STACK_URL" "$DTPIPE" "$STACK" restart ;;
        failover-check) stack_failover ;;
        status)
            compose ps --format '  {{.Service}}  {{.Status}}'
            if curl -fs "$STACK_URL/healthz" >/dev/null 2>&1; then
                echo
                nodes_table "$STACK_URL"
            fi ;;
        smoke) LAB_TARGET=stack smoke_passes stack_nodes_mode "$STACK_URL" "$STACK" "$@" ;;
        logs) compose logs --tail 20 -f ;;
        *) echo "usage: $0 stack up|down|nodes M|status|smoke [pass]|restart-check [restore|restore-alone]|failover-check|logs" >&2; exit 1 ;;
    esac
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    status) status ;;
    seed) mkdir -p "$STATE"; seed ;;
    nodes) shift; nodes_mode "${1:-}" ;;
    exec-node) shift; exec_node "$@" ;;
    exec-coordinator) shift; exec_coordinator "$@" ;;
    idp) shift; mkdir -p "$STATE/logs" "$STATE/run"; start_idp "$@" ;;
    smoke) shift; smoke_passes nodes_mode "$URL" "$STATE" "$@" ;;
    stack) shift; stack "$@" ;;
    ui) python3 "$LAB/tools/ui_check.py" "$URL" "$STATE/ui" ;;
    studio) python3 "$LAB/tools/studio_check.py" "$URL" "$DTPIPE" "$STATE/studio" ;;
    logs) tail -n 20 -F "$STATE"/logs/*.log ;;
    reset) down; rm -rf "$STATE"; echo "Removed $STATE" ;;
    *) awk 'NR > 1 && !/^#/ { exit } NR > 1 { sub(/^# ?/, ""); print }' "$0"; exit 1 ;;
esac
