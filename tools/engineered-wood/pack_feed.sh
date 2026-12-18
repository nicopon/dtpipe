#!/usr/bin/env bash
# pack_feed.sh — builds the EngineeredWood packages dtpipe restores into artifacts/engineered-wood, the feed nuget.config
# maps EngineeredWood.* to, from the commit EngineeredWood.props pins.
#
#   tools/engineered-wood/pack_feed.sh [--from <clone or URL>]
#
# The commit is fetched alone into a temporary folder outside the repository, which is removed afterwards: inside it, MSBuild
# and NuGet would read this repository's nuget.config and build files. The packages are built from that commit and nothing
# else, never from a working tree, at the pinned version, with the versions Packages.props freezes. A feed that already
# holds that version is left as it is, so every build script can call this one first.
#
# --from fetches the commit from another clone or URL than the pinned repository, a local clone of EngineeredWood for
# instance, which may hold a commit not pushed yet; DTPIPE_ENGINEERED_WOOD_FROM does the same for the scripts that call
# this one. The commit must still be the pinned one.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
# shellcheck source=../../tests/scripts/lib/require.sh
source "$ROOT/tests/scripts/lib/require.sh"
require_tools git dotnet sed

PIN="$HERE/EngineeredWood.props"
FEED="$ROOT/artifacts/engineered-wood"
PACKAGES="EngineeredWood.Core EngineeredWood.Expressions EngineeredWood.Parquet"

fail() { echo "pack_feed.sh: $1" >&2; exit 1; }
pinned() { sed -n "s|.*<$1>\(.*\)</$1>.*|\1|p" "$PIN" | head -n 1; }
# A path as the .NET SDK reads it: on Windows, bash hands dotnet a POSIX path it cannot open.
native() { if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s' "$1"; fi; }

REPOSITORY="$(pinned EngineeredWoodRepository)"
COMMIT="$(pinned EngineeredWoodCommit)"
VERSION="$(pinned EngineeredWoodVersion)"
FROM="${DTPIPE_ENGINEERED_WOOD_FROM:-$REPOSITORY}"

while [ $# -gt 0 ]; do
    case "$1" in
        --from) [ $# -ge 2 ] || fail "--from needs a clone or a URL"; FROM="$2"; shift 2 ;;
        *) echo "usage: $0 [--from <clone or URL>]" >&2; exit 2 ;;
    esac
done

[[ "$COMMIT" =~ ^[0-9a-f]{40}$ ]] || fail "EngineeredWoodCommit in $PIN must be a full commit id, not '$COMMIT'"
[ -n "$VERSION" ] || fail "no EngineeredWoodVersion in $PIN"
[[ "$VERSION" == *".${COMMIT:0:7}" ]] \
    || fail "EngineeredWoodVersion $VERSION must end with .${COMMIT:0:7}, the commit's short id: a NuGet cache serves a version it has seen once, whatever commit it was built from"

up_to_date() {
    [ "$(cat "$FEED/.version" 2>/dev/null)" = "$VERSION" ] && [ -f "$FEED/LICENSE" ] || return 1
    local package
    for package in $PACKAGES; do [ -f "$FEED/$package.$VERSION.nupkg" ] || return 1; done
}

if up_to_date; then
    echo "EngineeredWood $VERSION: artifacts/engineered-wood is up to date."
    exit 0
fi

[ -d "$FROM" ] && FROM="$(cd "$FROM" && pwd)"
# The real path: through a symbolic link (macOS /var), MSBuild takes a project reference for a second project, and the
# Parquet package then depends on neither Core nor Expressions.
WORK="$(cd "$(mktemp -d)" && pwd -P)"
STAGE="$FEED.partial.$$"
trap 'rm -rf "$WORK" "$STAGE"' EXIT

echo "EngineeredWood $VERSION: building commit $COMMIT from $FROM..."
git -C "$WORK" init -q
# The pinned repository stays the clone's origin whatever the source, so the packages name it.
git -C "$WORK" remote add origin "$REPOSITORY"
GIT_TERMINAL_PROMPT=0 git -C "$WORK" fetch -q --depth 1 "$FROM" "$COMMIT" || fail "cannot fetch $COMMIT from $FROM"
git -C "$WORK" -c advice.detachedHead=false checkout -q FETCH_HEAD
[ "$(git -C "$WORK" rev-parse HEAD)" = "$COMMIT" ] || fail "the tree fetched from $FROM is not commit $COMMIT"

rm -rf "$STAGE"
mkdir -p "$STAGE"
for package in $PACKAGES; do
    log="$WORK/$package.log"
    # net10.0 alone: Core also targets a .NET the SDK may not know, and dtpipe uses none of the other targets.
    dotnet pack "$(native "$WORK/src/$package/$package.csproj")" -c Release -o "$(native "$STAGE")" -nologo \
        -p:TargetFrameworks=net10.0 -p:Version="$VERSION" -p:IncludeSymbols=false \
        -p:DirectoryPackagesPropsPath="$(native "$HERE/Packages.props")" >"$log" 2>&1 \
        || { tail -n 30 "$log" >&2; fail "dotnet pack of $package failed"; }
done
cp "$WORK/LICENSE" "$STAGE/LICENSE"
echo "$VERSION" >"$STAGE/.version"

rm -rf "$FEED"
mv "$STAGE" "$FEED"
echo "EngineeredWood $VERSION: packed into artifacts/engineered-wood."
