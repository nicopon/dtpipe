# shellcheck shell=bash
#
# require.sh — what a script needs of the host, checked before it starts.
#
# A script sources this file and declares the commands it runs on the host: `require_tools sqlite3 nc`.
# A tool it runs inside a container (`docker exec … psql`) is the container's and is never declared.
# Each check names everything missing at once, with the way to install it, and exits 1. prepush.sh
# reads the `require_tools` lines of the validators it is about to run, so a missing tool stops it
# before the infrastructure starts: found later, it fails as something else, a database "not
# reachable" when `nc` is absent.

# The package that provides a tool, for the package manager of this host, where it differs from the tool's name.
_require_package() {
    case "$1:$2" in
        apt:nc) echo netcat-openbsd ;;
        brew:sqlite3) echo sqlite ;;
        brew:nc) echo netcat ;;
        *) echo "$2" ;;
    esac
}

# Exits 1, naming every tool of "$@" that is not on the PATH and how to install it.
require_tools() {
    local missing=() packages=() manager="" tool
    for tool in "$@"; do command -v "$tool" >/dev/null 2>&1 || missing+=("$tool"); done
    [[ ${#missing[@]} -eq 0 ]] && return 0
    if [[ "$(uname -s)" == Darwin ]]; then manager=brew; elif command -v apt-get >/dev/null 2>&1; then manager=apt; fi
    echo "Missing on this host: ${missing[*]}" >&2
    for tool in "${missing[@]}"; do
        case "$tool" in
            dotnet) echo "  dotnet: the .NET SDK, https://dot.net/download" >&2 ;;
            docker) echo "  docker: Docker, or Podman with its docker command (podman-docker)" >&2 ;;
            *) packages+=("$(_require_package "$manager" "$tool")") ;;
        esac
    done
    if [[ ${#packages[@]} -gt 0 ]]; then
        case "$manager" in
            apt) echo "  sudo apt install ${packages[*]}" >&2 ;;
            brew) echo "  brew install ${packages[*]}" >&2 ;;
            *) echo "  install ${packages[*]} with this system's package manager" >&2 ;;
        esac
    fi
    exit 1
}

# Exits 1 unless the container engine answers `docker info` and the socket DOCKER_HOST names exists. The compose tool
# reads DOCKER_HOST where Podman's docker command does not, so `docker info` can answer while compose finds no socket;
# its error names neither the variable nor the way to start the socket.
require_container_engine() {
    require_tools docker
    if [[ "${DOCKER_HOST:-}" == unix://* && ! -S "${DOCKER_HOST#unix://}" ]]; then
        echo "DOCKER_HOST names ${DOCKER_HOST#unix://}, which does not exist: start the engine's socket" \
            "(Podman: systemctl --user start podman.socket)." >&2
        exit 1
    fi
    docker info >/dev/null 2>&1 && return 0
    echo "The container engine does not answer (docker info): start it." >&2
    exit 1
}

# Exits 1 on an arm64 Linux host with no emulator of amd64 registered with the kernel (binfmt_misc), naming "$1", what needs
# one. An amd64 image's container otherwise exits at once with "Exec format error", and a readiness check that waits on it
# gives up minutes later. Docker Desktop on macOS brings its own emulator.
require_amd64_emulation() {
    [[ "$(uname -s)" == Linux && "$(uname -m)" =~ ^(aarch64|arm64)$ ]] || return 0
    local entry
    for entry in /proc/sys/fs/binfmt_misc/*; do
        [[ "$(head -n 1 "$entry" 2>/dev/null)" == enabled ]] \
            && grep -q '^magic 7f454c4602010100000000000000000002003e00' "$entry" 2>/dev/null && return 0
    done
    echo "$1 runs an amd64 image, and this arm64 host has no amd64 emulator: enable Rosetta for Linux in the" \
        "virtual machine's settings and register it, or sudo apt install qemu-user-static." >&2
    exit 1
}

# Exits 1 unless the dtpipe binary "$1" exists and starts on this host. One built on another system (a folder a Mac shares
# with a Linux machine) otherwise fails at its first use, as "Exec format error" among the failures of whatever ran it.
# The way out names DTPIPE only to a script that reads it, which says so by passing the binary that variable names.
require_dtpipe() {
    local or=""
    [[ -n "${DTPIPE:-}" && "$DTPIPE" == "$1" ]] && or=" (or set DTPIPE)"
    if [[ ! -x "$1" ]]; then
        echo "dtpipe not found at $1: run ./build.sh at the repository root first$or." >&2
        exit 1
    fi
    if ! "$1" --version >/dev/null 2>&1; then
        echo "$1 does not start on this host, built for another system: run ./build.sh on this machine$or." >&2
        exit 1
    fi
}
