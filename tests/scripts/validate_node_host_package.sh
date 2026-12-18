#!/bin/bash
set -e

# validate_node_host_package.sh
# Packs DtPipe.PipelineNode.Hosting, the one package of the distributed family, and checks what a consumer gets: the assemblies
# of the three projects it bundles in lib/, the targets file under build/ and buildTransitive/, and a nuspec that depends on the
# packages the bundled projects use and on none of the bundled projects themselves. Nothing is published.
#
#   tests/scripts/validate_node_host_package.sh [--release | --version <x.y.z[-suffix]>] [--out <dir>] [--publish]
#
# --release reads <Version> from Directory.Build.props directly without a -local.<time> suffix. By default, the version
# takes Directory.Build.props' with a -local.<time> suffix so a local build never takes the number of a release in the
# NuGet cache; --out defaults to dist/node-host, which is outside every pack glob of the release.
#
# --publish also packs the dtpipe tool at that version and publishes a consumer of both packages for this machine's RID,
# then checks the dtpipe/ folder the targets file copies: natives of that platform only, and a tool that starts from it.
# It needs nuget.org for the packages the consumer depends on, and leaves nothing in the NuGet cache. The release does
# not pass it.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/require.sh
source "$SCRIPT_DIR/lib/require.sh"
require_tools unzip
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'
pass() { echo -e "  ${GREEN}OK: $1${NC}"; }
fail() { echo -e "  ${RED}FAIL: $1${NC}"; exit 1; }

RELEASE=false
PUBLISH=false
VERSION=""
OUT="$PROJECT_ROOT/dist/node-host"
while [ $# -gt 0 ]; do
    case "$1" in
        --release) RELEASE=true; shift ;;
        --publish) PUBLISH=true; shift ;;
        --version) VERSION="$2"; shift 2 ;;
        --out) OUT="$(cd "$2" 2>/dev/null && pwd || echo "$2")"; shift 2 ;;
        *) fail "unknown argument: $1" ;;
    esac
done
if [ "$RELEASE" = true ] && [ -n "$VERSION" ]; then
    fail "--release and --version are mutually exclusive"
fi
if [ "$RELEASE" = true ]; then
    VERSION=$(sed -n 's|.*<Version>\(.*\)</Version>.*|\1|p' Directory.Build.props | head -1)
    [ -n "$VERSION" ] || fail "no <Version> found in Directory.Build.props"
elif [ -z "$VERSION" ]; then
    BASE=$(sed -n 's|.*<Version>\(.*\)</Version>.*|\1|p' Directory.Build.props | head -1)
    [ -n "$BASE" ] || fail "no version: pass --version"
    VERSION="$BASE-local.$(date +%s)"
fi

PROJECT=src/DtPipe.PipelineNode.Hosting/DtPipe.PipelineNode.Hosting.csproj
PACKAGE="$OUT/DtPipe.PipelineNode.Hosting.$VERSION.nupkg"

echo "========================================"
echo "  DtPipe node host package ($VERSION)"
echo "========================================"

mkdir -p "$OUT"
rm -f "$PACKAGE"
if [ "$RELEASE" = true ]; then
    dotnet pack "$PROJECT" -c Release -o "$OUT" -nologo -v q >/dev/null || fail "dotnet pack failed"
else
    dotnet pack "$PROJECT" -c Release -o "$OUT" -p:Version="$VERSION" -nologo -v q >/dev/null || fail "dotnet pack failed"
fi
[ -f "$PACKAGE" ] || fail "no package at $PACKAGE"
pass "packed $PACKAGE"

LIST=$(unzip -Z1 "$PACKAGE")
NUSPEC=$(unzip -p "$PACKAGE" DtPipe.PipelineNode.Hosting.nuspec)

for dll in DtPipe.PipelineNode.Hosting DtPipe.PipelineNode DtPipe.Coordinator.Contracts DtPipe.Jobs; do
    echo "$LIST" | grep -qx "lib/net10.0/$dll.dll" || fail "lib/net10.0/$dll.dll is not in the package"
done
pass "lib/net10.0 holds the host library and the three projects it bundles"

if echo "$LIST" | grep -E '^lib/' | grep -qiE 'TransportR|YamlDotNet|Apache\.Arrow'; then
    fail "a third-party assembly was bundled into lib/: it must be a dependency"
fi
pass "no third-party assembly in lib/"

for path in build/DtPipe.PipelineNode.Hosting.targets buildTransitive/DtPipe.PipelineNode.Hosting.targets; do
    echo "$LIST" | grep -qx "$path" || fail "$path is not in the package"
done
pass "the targets file ships under build/ and buildTransitive/"

for dep in TransportR TransportR.Client YamlDotNet Apache.Arrow Microsoft.AspNetCore.SignalR.Client; do
    echo "$NUSPEC" | grep -q "<dependency id=\"$dep\"" || fail "the nuspec does not depend on $dep"
done
pass "the nuspec depends on the packages the bundled projects use"

if echo "$NUSPEC" | grep -qE '<dependency id="DtPipe\.'; then
    fail "the nuspec depends on a DtPipe.* package: the three projects are bundled, never dependencies"
fi
pass "the nuspec depends on no DtPipe.* package"

if [ "$PUBLISH" = true ]; then
    RID=$(dotnet --info | sed -n 's/^ *RID: *//p' | head -1)
    [ -n "$RID" ] || fail "dotnet --info names no RID"
    WORK=$(mktemp -d)
    trap 'rm -rf "$WORK"' EXIT
    run() { local log="$WORK/$1.log"; shift; "$@" >"$log" 2>&1 || { tail -n 20 "$log"; return 1; }; }

    # The host package reaches no EngineeredWood; the dtpipe tool does.
    run engineered-wood bash tools/engineered-wood/pack_feed.sh || fail "tools/engineered-wood/pack_feed.sh failed"
    run pack-tool dotnet pack src/DtPipe/DtPipe.csproj -c Release -o "$WORK/feed" -p:Version="$VERSION" -nologo \
        || fail "dotnet pack of the dtpipe tool failed"
    cp "$PACKAGE" "$WORK/feed/"
    mkdir "$WORK/consumer"
    cat > "$WORK/consumer/nuget.config" <<EOF
<configuration>
  <packageSources>
    <clear />
    <add key="local" value="$WORK/feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
</configuration>
EOF
    cat > "$WORK/consumer/Consumer.csproj" <<EOF
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="DtPipe.PipelineNode.Hosting" Version="$VERSION" />
    <PackageDownload Include="dtpipe" Version="[$VERSION]" />
  </ItemGroup>
</Project>
EOF
    echo 'return 0;' > "$WORK/consumer/Program.cs"
    run publish env NUGET_PACKAGES="$WORK/packages" dotnet publish "$WORK/consumer/Consumer.csproj" -c Release -r "$RID" \
        --self-contained false -p:UseAppHost=false -o "$WORK/publish" -nologo || fail "dotnet publish of a consumer failed"

    TOOL="$WORK/publish/dtpipe"
    [ -f "$TOOL/DtPipe.dll" ] || fail "the publish holds no dtpipe/DtPipe.dll"
    pass "a consumer published for $RID carries the tool in dtpipe/"

    CARRIED=$(cd "$WORK/packages/dtpipe/$VERSION/tools"/*/any/runtimes && ls -d */ | tr -d /) \
        || fail "the dtpipe package carries no runtimes/ folder"
    KEPT=$(cd "$TOOL/runtimes" && ls -d */ | tr -d /) || fail "the publish holds no dtpipe/runtimes/ folder"
    for dir in $KEPT; do
        [ "$dir" = "$RID" ] || [ "$dir" = unix ] || [ "$dir" = any ] || [[ "$RID" == "$dir-"* ]] \
            || fail "dtpipe/runtimes/$dir is not a folder of $RID"
    done
    [ -n "$(ls -A "$TOOL/runtimes/$RID/native" 2>/dev/null)" ] || fail "dtpipe/runtimes/$RID/native is empty"
    [ "$(echo "$CARRIED" | wc -w)" -gt "$(echo "$KEPT" | wc -w)" ] || fail "the publish kept every native folder of the package"
    pass "dtpipe/runtimes keeps $(echo $KEPT) of the package's $(echo "$CARRIED" | wc -w | tr -d ' ') native folders"

    SAID=$(dotnet "$TOOL/DtPipe.dll" --version 2>&1) || fail "the published tool does not start: $SAID"
    echo "$SAID" | grep -qF "$VERSION" || fail "the published tool says '$SAID', not $VERSION"
    pass "the published tool starts and says $VERSION"
fi

echo ""
echo -e "${GREEN}Node host package checks passed.${NC} $PACKAGE"
