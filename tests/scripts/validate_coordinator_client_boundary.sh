#!/bin/bash
set -e

# validate_coordinator_client_boundary.sh
# Source-level boundary guard: the coordinator's client names neither of its hosts, and MCP names
# no part of the studio.
#
# src/DtPipe/Cli/Coordinator/ (the link, its flags, the read tools, a brick job's binding) serves
# `dtpipe studio` and `dtpipe mcp` alike, each through ICoordinatorReadHost and IBrickJobHost. The
# studio may name Cli/Mcp/: it hosts the agent over MCP's tools. The other direction is a cycle, and
# carries the studio's HTTP statuses into MCP's answers. A namespace is reached through a using, a
# qualified name, or a name relative to DtPipe.Cli (`Studio.X` from DtPipe.Cli.Mcp); the grep covers
# the three, and no global using names either namespace.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "  ${GREEN}OK: $1${NC}"; }
fail() { echo -e "  ${RED}FAIL: $1${NC}"; exit 1; }

echo "========================================"
echo " DtPipe Coordinator Client Boundary Validation"
echo "========================================"

MCP_DIR="src/DtPipe/Cli/Mcp"
CLIENT_DIR="src/DtPipe/Cli/Coordinator"

# The lines of .cs files under the directories given after the pattern that name the namespace it matches.
names() {
    local pattern="$1"; shift
    (cd "$PROJECT_ROOT" && grep -rnE "$pattern" "$@" --include="*.cs" 2>/dev/null \
        | grep -v "/obj/" | grep -v "/bin/" || true)
}

for dir in "$MCP_DIR" "$CLIENT_DIR"; do
    [ -d "$PROJECT_ROOT/$dir" ] || fail "${dir}/ does not exist: the guard checks nothing"
done

# 1. Neither MCP nor the coordinator's client names the studio.
offenders="$(names '(DtPipe\.Cli\.Studio\b|\bStudio\.[A-Z])' "$MCP_DIR" "$CLIENT_DIR")"
if [ -n "$offenders" ]; then
    echo "$offenders" | sed 's/^/    /'
    fail "the studio is named under ${MCP_DIR}/ or ${CLIENT_DIR}/"
fi
pass "${MCP_DIR}/ and ${CLIENT_DIR}/ name no part of the studio"

# 2. The coordinator's client names no part of MCP.
offenders="$(names '(DtPipe\.Cli\.Mcp\b|\bMcp\.[A-Z])' "$CLIENT_DIR")"
if [ -n "$offenders" ]; then
    echo "$offenders" | sed 's/^/    /'
    fail "MCP is named under ${CLIENT_DIR}/"
fi
pass "${CLIENT_DIR}/ names no part of MCP"

# 3. No global using brings either host into every file.
offenders="$(names 'global[[:space:]]+using[[:space:]]+(static[[:space:]]+)?DtPipe\.Cli\.(Studio|Mcp)\b' src/DtPipe)"
if [ -n "$offenders" ]; then
    echo "$offenders" | sed 's/^/    /'
    fail "a global using names the studio or MCP"
fi
offenders="$(cd "$PROJECT_ROOT" && grep -nE 'Using[[:space:]]+Include="DtPipe\.Cli\.(Studio|Mcp)' src/DtPipe/*.csproj 2>/dev/null || true)"
if [ -n "$offenders" ]; then
    echo "$offenders" | sed 's/^/    /'
    fail "the project's global usings name the studio or MCP"
fi
pass "no global using names the studio or MCP"

echo ""
echo -e "${GREEN}Coordinator client boundary intact.${NC}"
