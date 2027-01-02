#!/bin/bash
set -e

# validate_secret_redaction.sh
# A connection string reaches a message only through ConnectionStringSanitizer.Redact.
#
# Redact parses the string and shows only keys known to carry no credential; Sanitize
# only scans text that has no grammar, so handing it a connection is a silent
# downgrade. The weaker call is therefore refused by name, not merely discouraged.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

pass() { echo -e "  ${GREEN}OK: $1${NC}"; }
fail() { echo -e "  ${RED}FAIL: $1${NC}"; exit 1; }

echo "========================================"
echo "    DtPipe Secret Redaction Validation"
echo "========================================"

# Expressions that hold a connection string, by name.
# The \b on the property form matters: a bare "ConnectionString" also matches the
# sanitizer's own class name, and every call to it reports itself as an offender.
#
# A bare `input` is not listed: the name also holds a brick reference or an alias elsewhere in
# src/, so `{input}` would refuse messages that carry no connection. `inspect` renders its
# argument through Markup.Escape, and that exact shape is what names the connection there.
CONNECTION_EXPRESSIONS='job\.Input|job\.Output|branch\.Input|branch\.Output|b\.Input|b\.Output|j\.Input|w\.Output|connectionString|\.ConnectionString\b|Markup\.Escape\(input\)'

# Helpers allowed to stand in for a Redact call inside an interpolation. Each one is
# checked below to be defined over Redact, so renaming the body breaks the check
# rather than silently widening it.
ALLOWED_HELPERS='Safe'

# ----------------------------------------------------------------------------
# 1. No connection-valued expression interpolated outside a redaction.
#
#    Exempt, with reason:
#      Adapters/MemoryChannel/     the parameter is named connectionString by the router's
#                                  signature, but the value is a branch alias
# ----------------------------------------------------------------------------
OFFENDERS=""
while IFS= read -r line; do
    [ -n "$line" ] || continue
    file="${line%%:*}"
    case "$file" in
        */bin/*|*/obj/*) continue ;;
        */Adapters/MemoryChannel/*) continue ;;
    esac
    # A named helper, and only a named one — any identifier would let a helper that
    # redacts nothing through, which is the loophole this check exists to close.
    if echo "$line" | grep -qE "\{($ALLOWED_HELPERS)\("; then
        continue
    fi
    OFFENDERS="${OFFENDERS}${line}"$'\n'
done <<< "$(grep -rnE "\\\$\"[^\"]*\{[^}]*(${CONNECTION_EXPRESSIONS})" \
    "$PROJECT_ROOT/src" --include="*.cs" 2>/dev/null \
    | grep -vE 'ConnectionStringSanitizer\.Redact\(' || true)"

if [ -n "$OFFENDERS" ]; then
    echo "$OFFENDERS"
    fail "a connection string is interpolated into a message without Redact"
fi
pass "every interpolated connection string goes through Redact"

# ----------------------------------------------------------------------------
# 2. Each allowed helper really is a Redact call.
# ----------------------------------------------------------------------------
IFS='|' read -ra HELPERS <<< "$ALLOWED_HELPERS"
for helper in "${HELPERS[@]}"; do
    DEFS=$(grep -rlE "(string|var) +${helper}\(" "$PROJECT_ROOT/src" --include="*.cs" 2>/dev/null \
        | grep -v "/bin/" | grep -v "/obj/" || true)
    [ -n "$DEFS" ] || fail "allowed helper '${helper}' is not defined anywhere"
    # Read line by line: the repository path may contain spaces, which word splitting would cut.
    while IFS= read -r def; do
        grep -A3 -E "(string|var) +${helper}\(" "$def" \
            | grep -q "ConnectionStringSanitizer\.Redact(" \
            || fail "allowed helper '${helper}' in ${def#"$PROJECT_ROOT"/} is not defined over Redact"
    done <<< "$DEFS"
done
pass "every helper the check lets through is defined over Redact"

# ----------------------------------------------------------------------------
# 3. Sanitize receives prose, and only prose it has been declared to receive.
#
#    Listing the connection-shaped names instead would only move the hole: the first
#    miss found here was `Sanitize(connection ?? "")` in CheckpointKey, whose parameter
#    is named `connection` and matched no pattern. So this is the fail-closed direction,
#    the same one Redact itself takes — an argument nobody declared is refused.
#
#    Adding a name here is the moment to ask whether the value really has no grammar.
#    If it is a connection string, the answer is Redact.
#
#    `Fault` (`outcome.Fault` outside RunOutcome) is the exception a run threw: the same object an
#    `ex.Message` names where the caller catches it, so its message is prose too.
#
#    `unresolved` is not in the name list below: it is an unset variable token or missing keyring
#    reference, which only `NodeBricks.ReadSecretAsync` names that way, so the entry is scoped to
#    that one file rather than to the name everywhere it might appear in `src/`.
#
#    `ShownFailure.Of(reason)` and `ShownFailure.Of(failure)` word a failure's text or exception for a
#    person: the input is the prose or exception named above and the output is prose. `refusal.Message` is
#    the sentence a `StudioRefusal` carries. `OfFault` and `Reason` are the two local functions of
#    `RunOutcome.FailureText` that choose between that wording and the raw message, so they are scoped to
#    `JobRunner.cs` like `unresolved` is to its file.
# ----------------------------------------------------------------------------
PROSE_ARGUMENTS='ex\.Message|(outcome\.)?Fault\.Message|reason|text|kv\.Value|f\.Value|report\.SchemaInspectionError|JobYaml\.Serialize\(|WithFileContent\(|\$"|(DtPipe\.Jobs\.)?ShownFailure\.Of\((reason|failure)\)|refusal\.Message|forPerson \? (DtPipe\.Jobs\.)?ShownFailure\.Of\(ex\.Message\) : ex\.Message'

UNDECLARED=""
while IFS= read -r line; do
    [ -n "$line" ] || continue
    file="${line%%:*}"
    case "$file" in
        */bin/*|*/obj/*|*/Security/ConnectionStringSanitizer.cs) continue ;;
    esac
    arg=$(echo "$line" | sed 's/.*ConnectionStringSanitizer\.Sanitize(//')
    if echo "$arg" | grep -qE "^(${PROSE_ARGUMENTS})"; then continue; fi

    # 'unresolved' is prose only at the one site its reason holds for; elsewhere it is undeclared
    # like any other name, so a second variable of that name does not inherit the exemption.
    if echo "$arg" | grep -qE '^unresolved\b'; then
        case "$file" in
            */Cli/Node/NodeBricks.cs) continue ;;
        esac
    fi
    if echo "$arg" | grep -qE '^(OfFault\(Fault\)|Reason\(kv\.Value\))'; then
        case "$file" in
            */Cli/JobRunner.cs) continue ;;
        esac
    fi
    UNDECLARED="${UNDECLARED}${line}"$'\n'
done <<< "$(grep -rn 'ConnectionStringSanitizer\.Sanitize(' "$PROJECT_ROOT/src" --include="*.cs" 2>/dev/null || true)"

if [ -n "$UNDECLARED" ]; then
    echo "$UNDECLARED"
    fail "Sanitize receives an argument nobody declared as prose — if it is a connection, use Redact"
fi
pass "Sanitize receives only declared prose"

# ----------------------------------------------------------------------------
# 4. The word-boundary defect must not come back. \b breaks on neither '_' nor a
#    capital, so \b(secret)\b finds no boundary in s3_secret_access_key: four forms
#    the product builds itself passed through in the clear under that pattern.
# ----------------------------------------------------------------------------
VOCABULARY="$PROJECT_ROOT/src/shared/SecretText.cs"
[ -f "$VOCABULARY" ] || fail "the vocabulary of a credential is not at $VOCABULARY"
if grep -qE '\\b\(password' "$VOCABULARY"; then
    fail "the sensitive-key pattern is word-boundary anchored again (see SecretText)"
fi
pass "sensitive keys are matched without a word boundary"

# ----------------------------------------------------------------------------
# 5. A failing Azure write or read with a SAS token must never leak the signature.
# ----------------------------------------------------------------------------
DTPIPE="$PROJECT_ROOT/dist/release/dtpipe"
if [ -x "$DTPIPE" ]; then
    SAS_SENTINEL="SENTINEL_SAS_987654321"
    AZURE_STUB_DIR=$(mktemp -d)
    AZURE_STUB_PORT_FILE="$AZURE_STUB_DIR/port"
    python3 - "$AZURE_STUB_PORT_FILE" <<'PY' &
import http.server, sys, pathlib

port_file = pathlib.Path(sys.argv[1])

class Handler(http.server.BaseHTTPRequestHandler):
    def _send_404(self):
        body = b'<?xml version="1.0" encoding="utf-8"?><Error><Code>ContainerNotFound</Code><Message>The specified container does not exist.</Message></Error>'
        self.send_response(404)
        self.send_header("Content-Type", "application/xml")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
    def do_PUT(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            self.rfile.read(length)
        self._send_404()
    def do_GET(self):
        self._send_404()
    def do_HEAD(self):
        self._send_404()
    def log_message(self, format, *args):
        pass

server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
port_file.write_text(str(server.server_port))
server.serve_forever()
PY
    AZURE_STUB_PID=$!
    cleanup_azure_stub() {
        kill "$AZURE_STUB_PID" 2>/dev/null || true
        rm -rf "$AZURE_STUB_DIR"
    }
    trap cleanup_azure_stub EXIT

    for _ in $(seq 1 50); do
        [ -s "$AZURE_STUB_PORT_FILE" ] && break
        sleep 0.05
    done
    [ -s "$AZURE_STUB_PORT_FILE" ] || fail "failed to start local Azure 404 stub"
    AZURE_STUB_PORT=$(cat "$AZURE_STUB_PORT_FILE")

    set +e
    AZURE_WRITE_ERR=$("$DTPIPE" -i "generate:1" -o "az://missing-container/out.parquet" \
        --azure-endpoint "http://127.0.0.1:${AZURE_STUB_PORT}/devstoreaccount1" \
        --azure-sas "sv=2022-11-02&ss=b&srt=co&sp=rw&sig=${SAS_SENTINEL}" \
        --no-stats 2>&1)
    AZURE_WRITE_STATUS=$?
    AZURE_READ_ERR=$("$DTPIPE" -i "az://missing-container/in.parquet" -o "null:" \
        --azure-endpoint "http://127.0.0.1:${AZURE_STUB_PORT}/devstoreaccount1" \
        --azure-sas "sv=2022-11-02&ss=b&srt=co&sp=r&sig=${SAS_SENTINEL}" \
        --no-stats 2>&1)
    AZURE_READ_STATUS=$?
    set -e

    cleanup_azure_stub
    trap - EXIT

    [ "$AZURE_WRITE_STATUS" -ne 0 ] || fail "Azure write against 404 stub unexpectedly succeeded"
    if echo "$AZURE_WRITE_ERR" | grep -qF "$SAS_SENTINEL"; then
        echo "$AZURE_WRITE_ERR"
        fail "Azure SAS signature leaked in failing write output"
    fi
    pass "failing Azure SAS write redacts signature"

    [ "$AZURE_READ_STATUS" -ne 0 ] || fail "Azure read against 404 stub unexpectedly succeeded"
    if echo "$AZURE_READ_ERR" | grep -qF "$SAS_SENTINEL"; then
        echo "$AZURE_READ_ERR"
        fail "Azure SAS signature leaked in failing read output"
    fi
    pass "failing Azure SAS read redacts signature"
else
    echo "  SKIP: dist/release/dtpipe not built; skipping live Azure SAS failure check"
fi

# ----------------------------------------------------------------------------
# 6. A failing S3 or Iceberg write or read must never print a credential. The S3 secret key is never sent, so
#    the stub echoes what is: the session token and the Authorization header, which names the access key. Under
#    /v1/ it is an Iceberg REST catalog, which echoes the bearer token, or the client's secret in the body of a
#    token request. Under /exchange/ it issues a token first, and under /commit/ it opens a table whose store
#    takes files and refuses the commit alone. Each case also checks that the server's own words reached the
#    output, or an empty message would pass.
# ----------------------------------------------------------------------------
if [ -x "$DTPIPE" ]; then
    S3_ACCESS_SENTINEL="SENTINELACCESS123456"
    S3_SECRET_SENTINEL="SENTINEL_SECRET_987654321"
    S3_TOKEN_SENTINEL="SENTINEL_TOKEN_192837465"
    CATALOG_TOKEN_SENTINEL="SENTINEL_BEARER_564738291"
    CATALOG_SECRET_SENTINEL="SENTINEL_CLIENT_102938475"
    EXCHANGED_TOKEN_SENTINEL="SENTINEL_EXCHANGED_675849302"
    S3_STUB_DIR=$(mktemp -d)
    S3_STUB_PORT_FILE="$S3_STUB_DIR/port"
    python3 - "$S3_STUB_PORT_FILE" "$EXCHANGED_TOKEN_SENTINEL" <<'PY' &
import http.server, json, sys, pathlib
from xml.sax.saxutils import escape

port_file = pathlib.Path(sys.argv[1])
exchanged = {"access_token": sys.argv[2], "token_type": "bearer", "expires_in": 3600}
table = {"metadata-location": "s3://lake/t/metadata/v1.json", "metadata": {
    "format-version": 2, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1", "location": "s3://lake/t",
    "last-sequence-number": 0, "last-updated-ms": 1700000000000, "last-column-id": 1,
    "schemas": [{"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "GenerateIndex", "required": False, "type": "long"}]}], "current-schema-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0, "last-partition-id": 999,
    "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0}}

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _refuse(self):
        length = int(self.headers.get("Content-Length", "0"))
        sent = self.rfile.read(length).decode("utf-8", "replace") if length else ""
        if self.path == "/exchange/v1/oauth/tokens":
            self._answer("application/json", json.dumps(exchanged).encode(), 200)
            return
        if self.path.startswith("/commit/v1/config"):
            self._answer("application/json", b'{"defaults":{},"overrides":{}}', 200)
            return
        if self.path.startswith("/commit/v1/") and self.command == "GET":
            self._answer("application/json", json.dumps(table).encode(), 200)
            return
        if self.path.startswith("/lake/"):
            self._answer("application/xml", b"", 200)
            return
        if "/v1/" in self.path:
            status, kind = (409, "CommitFailedException") if self.path.startswith("/commit/") else (403, "ForbiddenException")
            # The token in a sentence: after its scheme or a name, a pattern would mask it by itself.
            said = "catalog-refusal of %s in %s" % (self.headers.get("Authorization", "").split(" ")[-1], sent)
            self._answer("application/json", json.dumps(
                {"error": {"message": said, "type": kind, "code": status}}).encode(), status)
            return
        echo = "token=%s auth=%s" % (self.headers.get("x-amz-security-token"), self.headers.get("Authorization"))
        body = ('<?xml version="1.0" encoding="UTF-8"?><Error><Code>SignatureDoesNotMatch</Code>'
                '<Message>stub-refusal %s</Message></Error>' % escape(echo)).encode()
        self._answer("application/xml", body)

    def _answer(self, content_type, body, status=403):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("ETag", '"stub"')
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_PUT = do_POST = do_DELETE = _refuse

    def do_HEAD(self):
        # An object whose head answers and whose bytes are refused, or one that is not there.
        missing = "missing" in self.path or self.path.startswith("/lake/")
        self.send_response(404 if missing else 200)
        self.send_header("Content-Length", "0" if missing else "100")
        if not missing:
            self.send_header("ETag", '"stub"')
        self.send_header("Connection", "close")
        self.end_headers()

    def log_message(self, format, *args):
        pass

server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
port_file.write_text(str(server.server_port))
server.serve_forever()
PY
    S3_STUB_PID=$!
    cleanup_s3_stub() {
        kill "$S3_STUB_PID" 2>/dev/null || true
        rm -rf "$S3_STUB_DIR"
    }
    trap cleanup_s3_stub EXIT

    for _ in $(seq 1 50); do
        [ -s "$S3_STUB_PORT_FILE" ] && break
        sleep 0.05
    done
    [ -s "$S3_STUB_PORT_FILE" ] || fail "failed to start local S3 stub"
    S3_STUB_PORT=$(cat "$S3_STUB_PORT_FILE")

    # An option binds the stage it follows, so each case places these after its S3 location.
    S3_FLAGS=(--s3-endpoint "http://127.0.0.1:${S3_STUB_PORT}"
        --s3-access-key "$S3_ACCESS_SENTINEL"
        --s3-secret-key "$S3_SECRET_SENTINEL"
        --s3-session-token "$S3_TOKEN_SENTINEL")

    # check_failure <label> <text the output must hold> <dtpipe arguments...>
    check_failure() {
        local label="$1" expected="$2" out status sentinel
        shift 2
        set +e
        out=$("$DTPIPE" "$@" --no-stats 2>&1)
        status=$?
        set -e

        [ "$status" -ne 0 ] || fail "$label against the stub unexpectedly succeeded"
        for sentinel in "$S3_ACCESS_SENTINEL" "$S3_SECRET_SENTINEL" "$S3_TOKEN_SENTINEL" \
            "$CATALOG_TOKEN_SENTINEL" "$CATALOG_SECRET_SENTINEL" "$EXCHANGED_TOKEN_SENTINEL"; do
            if echo "$out" | grep -qF "$sentinel"; then
                echo "$out"
                fail "a credential leaked in the output of the failing $label"
            fi
        done
        echo "$out" | grep -qF "$expected" || { echo "$out"; fail "$label did not report '$expected'"; }
        pass "failing $label redacts the credentials"
    }

    check_failure "S3 write" "stub-refusal" -i "generate:1" -o "s3://bucket/out.csv" "${S3_FLAGS[@]}"
    check_failure "S3 read" "stub-refusal" -i "s3://bucket/in.csv" "${S3_FLAGS[@]}" -o "null:"
    check_failure "S3 glob listing" "stub-refusal" -i "s3://bucket/in/*.csv" "${S3_FLAGS[@]}" -o "null:"
    check_failure "S3 read of a missing object" "does not exist" \
        -i "s3://bucket/missing.csv" "${S3_FLAGS[@]}" -o "null:"

    CATALOG=(--iceberg-catalog "http://127.0.0.1:${S3_STUB_PORT}")
    check_failure "Iceberg write with a token" "catalog-refusal" \
        -i "generate:1" -o "iceberg:s.t" "${CATALOG[@]}" --iceberg-token "$CATALOG_TOKEN_SENTINEL"
    check_failure "Iceberg read with a client credential" "catalog-refusal" \
        -i "iceberg:s.t" "${CATALOG[@]}" --iceberg-credential "client:$CATALOG_SECRET_SENTINEL" -o "null:"
    check_failure "Iceberg read with an exchanged token" "catalog-refusal" \
        -i "iceberg:s.t" --iceberg-catalog "http://127.0.0.1:${S3_STUB_PORT}/exchange" \
        --iceberg-credential "client:$CATALOG_SECRET_SENTINEL" -o "null:"
    check_failure "Iceberg commit another writer won" "catalog-refusal" \
        -i "generate:1" -o "iceberg:s.t" --iceberg-catalog "http://127.0.0.1:${S3_STUB_PORT}/commit" \
        --iceberg-token "$CATALOG_TOKEN_SENTINEL" "${S3_FLAGS[@]}" --s3-url-style path

    cleanup_s3_stub
    trap - EXIT
else
    echo "  SKIP: dist/release/dtpipe not built; skipping the live S3 and Iceberg failure checks"
fi

echo ""
echo -e "${GREEN}Secret redaction validation passed${NC}"
