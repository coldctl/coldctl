#!/bin/sh
# Install the coldctl agent from GitHub Releases.
#
#   curl -fsSL https://raw.githubusercontent.com/coldctl/coldctl/main/scripts/install.sh | sh
#
# Or download it, read it, then run: sh install.sh
#
# What it does:
#   1. Detects your OS and CPU architecture.
#   2. Downloads the coldctl release archive and SHA256SUMS from
#      https://github.com/coldctl/coldctl/releases.
#   3. Checks the archive's SHA-256 against SHA256SUMS. Stops on any mismatch.
#   4. Downloads the connector registry root (root.json), checks it against
#      SHA256SUMS and the fingerprint pinned below, and saves it for
#      `coldctl connector registry`.
#   5. Installs the binary to ~/.local/bin (or $COLDCTL_INSTALL_DIR).
#
# It does not run coldctl, touch any database, or change your shell profile.
#
# Environment variables:
#   COLDCTL_VERSION      Version to install, e.g. 0.1.2 (default: latest stable).
#   COLDCTL_INSTALL_DIR  Where to put the binary (default: $HOME/.local/bin).
#   COLDCTL_ROOT_DIR     Where to save root.json
#                        (default: ${XDG_DATA_HOME:-$HOME/.local/share}/coldctl-install).
#   COLDCTL_REPO         GitHub repository (default: coldctl/coldctl).
#   COLDCTL_DOWNLOAD_BASE  Mirror base URL containing v<version>/<asset> paths
#                        (default: https://github.com/$COLDCTL_REPO/releases/download).
#                        Requires COLDCTL_VERSION.
#
# Prebuilt binaries: Linux x86_64 (glibc; built on Ubuntu 24.04) and Windows x64.
# Windows users: download coldctl-windows-x64.zip from the releases page.

set -eu

REPO="${COLDCTL_REPO:-coldctl/coldctl}"
INSTALL_DIR="${COLDCTL_INSTALL_DIR:-${HOME:?HOME is not set}/.local/bin}"
ROOT_DIR="${COLDCTL_ROOT_DIR:-${XDG_DATA_HOME:-$HOME/.local/share}/coldctl-install}"
# SHA-256 of the connector registry trust root committed at release/root.json.
# Update this only together with an intentional root rotation.
ROOT_SHA256="4d9385f1efc3899ebe52000e0d40961ba8788d2b290c2508c76faf395b2218c1"

say() { printf '%s\n' "$*"; }
err() { printf 'coldctl install: error: %s\n' "$*" >&2; exit 1; }

need() { command -v "$1" >/dev/null 2>&1 || err "'$1' is required but was not found in PATH"; }

# --- platform -------------------------------------------------------------

detect_target() {
    os="$(uname -s 2>/dev/null || echo unknown)"
    arch="$(uname -m 2>/dev/null || echo unknown)"
    case "$os" in
        Linux)
            case "$arch" in
                x86_64 | amd64) ;;
                *) unsupported "Linux $arch" ;;
            esac
            if ! (ldd --version 2>&1 || true) | grep -qi -e 'glibc' -e 'gnu libc'; then
                if [ -e /lib/ld-musl-x86_64.so.1 ] || (ldd --version 2>&1 || true) | grep -qi musl; then
                    unsupported "Linux x86_64 with musl libc (e.g. Alpine)"
                fi
            fi
            TARGET="x86_64-unknown-linux-gnu"
            EXT="tar.gz"
            ;;
        Darwin)
            err "macOS packages are not published yet. Run coldctl with Docker (https://github.com/$REPO/blob/main/DOCKER.md) or build it from source (https://github.com/$REPO/blob/main/CONTRIBUTING.md)."
            ;;
        MINGW* | MSYS* | CYGWIN* | Windows_NT)
            err "on Windows, download coldctl-windows-x64.zip from https://github.com/$REPO/releases/latest and verify it against SHA256SUMS"
            ;;
        *) unsupported "$os $arch" ;;
    esac
}

unsupported() {
    cat >&2 <<EOF
coldctl install: error: no prebuilt coldctl binary for $1.

Prebuilt binaries exist for Linux x86_64 (glibc) and Windows x64.
Options:
  - Run coldctl in Docker on Linux: https://github.com/$REPO/blob/main/DOCKER.md
  - Use a Linux x86_64 VM or CI runner.
Track other platforms at https://github.com/$REPO/issues
EOF
    exit 1
}

# --- download helpers -----------------------------------------------------

download() { # url dest
    if command -v curl >/dev/null 2>&1; then
        curl --proto '=https,file' --tlsv1.2 -fsSL --retry 3 -o "$2" "$1" || err "download failed: $1"
    elif command -v wget >/dev/null 2>&1; then
        wget -q -O "$2" "$1" || err "download failed: $1"
    else
        err "curl or wget is required"
    fi
}

latest_version() {
    # The /releases/latest page redirects to /releases/tag/v<version>.
    # Using the redirect avoids the GitHub API and its rate limits.
    url="https://github.com/$REPO/releases/latest"
    if command -v curl >/dev/null 2>&1; then
        final="$(curl --proto '=https' --tlsv1.2 -fsSLI -o /dev/null -w '%{url_effective}' "$url")" ||
            err "could not resolve the latest release from $url"
    else
        final="$(wget -q -S --spider "$url" 2>&1 | sed -n 's/^ *[Ll]ocation: *//p' | tail -n 1 | tr -d '\r')"
    fi
    tag="${final##*/}"
    case "$tag" in
        v[0-9]*) printf '%s\n' "${tag#v}" ;;
        *) err "could not determine the latest release (got '$final'); set COLDCTL_VERSION" ;;
    esac
}

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | cut -d ' ' -f 1
    elif command -v openssl >/dev/null 2>&1; then
        openssl dgst -sha256 "$1" | sed 's/^.*= *//'
    else
        err "sha256sum, shasum or openssl is required to verify the download"
    fi
}

verify() { # file name sums
    expected="$(awk -v n="$2" '$2 == n || $2 == "*" n { print $1; exit }' "$3")"
    [ -n "$expected" ] || err "$2 is not listed in SHA256SUMS; refusing to install"
    actual="$(sha256_of "$1")"
    [ "$expected" = "$actual" ] || err "checksum mismatch for $2 (expected $expected, got $actual); refusing to install"
}

# --- main -----------------------------------------------------------------

main() {
    need uname
    need tar
    need awk
    detect_target

    version="${COLDCTL_VERSION:-}"
    version="${version#v}"
    if [ -z "$version" ]; then
        [ -z "${COLDCTL_DOWNLOAD_BASE:-}" ] || err "COLDCTL_DOWNLOAD_BASE requires COLDCTL_VERSION"
        say "Finding the latest coldctl release..."
        version="$(latest_version)"
    fi
    case "$version" in
        *[!0-9A-Za-z.-]* | "") err "invalid version '$version'" ;;
    esac

    base="${COLDCTL_DOWNLOAD_BASE:-https://github.com/$REPO/releases/download}/v$version"
    stem="coldctl-$version-$TARGET"
    asset="$stem.$EXT"

    tmp="$(mktemp -d 2>/dev/null || mktemp -d -t coldctl-install)"
    trap 'rm -rf "$tmp"' EXIT
    trap 'exit 1' INT TERM

    say "Downloading coldctl $version for $TARGET..."
    download "$base/SHA256SUMS" "$tmp/SHA256SUMS"
    download "$base/$asset" "$tmp/$asset"
    verify "$tmp/$asset" "$asset" "$tmp/SHA256SUMS"
    say "Checksum verified: $asset"

    download "$base/root.json" "$tmp/root.json"
    verify "$tmp/root.json" "root.json" "$tmp/SHA256SUMS"
    [ "$(sha256_of "$tmp/root.json")" = "$ROOT_SHA256" ] ||
        err "root.json does not match the pinned registry root fingerprint; refusing to install"

    mkdir "$tmp/extract"
    tar -xzf "$tmp/$asset" -C "$tmp/extract" "$stem/coldctl" ||
        err "archive does not contain $stem/coldctl"
    [ -f "$tmp/extract/$stem/coldctl" ] || err "archive does not contain $stem/coldctl"

    mkdir -p "$INSTALL_DIR" || err "cannot create $INSTALL_DIR"
    cp "$tmp/extract/$stem/coldctl" "$INSTALL_DIR/.coldctl.new"
    chmod 0755 "$INSTALL_DIR/.coldctl.new"
    mv -f "$INSTALL_DIR/.coldctl.new" "$INSTALL_DIR/coldctl"

    mkdir -p "$ROOT_DIR"
    cp "$tmp/root.json" "$ROOT_DIR/root.json"

    installed="$("$INSTALL_DIR/coldctl" --version 2>/dev/null)" ||
        err "installed $INSTALL_DIR/coldctl but it failed to run; Linux builds need glibc from Ubuntu 24.04 or newer"

    say ""
    say "Installed $installed to $INSTALL_DIR/coldctl"
    case ":${PATH:-}:" in
        *":$INSTALL_DIR:"*) ;;
        *)
            say ""
            say "$INSTALL_DIR is not on your PATH. Add it with:"
            say "  export PATH=\"$INSTALL_DIR:\$PATH\""
            ;;
    esac

    cat <<EOF

Next steps:

  # 1. Create local state and install the PostgreSQL connector (signed).
  coldctl init
  coldctl connector registry --url https://github.com/$REPO/releases/latest/download/ \\
      --root "$ROOT_DIR/root.json" --root-sha256 $ROOT_SHA256
  coldctl connector install postgres --version $version

  # 2. Point it at a database. Only the variable name is saved, never the password.
  export PG_PASSWORD='...'
  coldctl source add postgres --name app \\
      --url 'postgres://reader@db.example.com:5432/app?sslmode=require' --password-env PG_PASSWORD

  # 3. See what you could archive. Read-only: no rows are scanned or changed.
  coldctl analyze app

Docs: https://www.coldctl.com/docs
EOF
}

main "$@"
