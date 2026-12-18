#!/bin/sh
set -eu

DEFAULT_BASE_URL="https://storage.googleapis.com/virtax-releases"
BASE_URL="${VIRTAX_BASE_URL:-$DEFAULT_BASE_URL}"
VERSION="${VIRTAX_VERSION:-}"
INSTALL_DIR="${VIRTAX_INSTALL_DIR:-$HOME/.local/bin}"

if [ -z "$BASE_URL" ]; then
    echo "VIRTAX_BASE_URL cannot be empty" >&2
    exit 1
fi

BASE_URL=${BASE_URL%/}

os=$(uname -s | tr '[:upper:]' '[:lower:]')
arch=$(uname -m)

case "$os" in
darwin | linux) ;;
*)
    echo "unsupported operating system: $os" >&2
    exit 1
    ;;
esac

# vx for Linux is built against the GNU C library and needs 2.34 or later (Ubuntu 22.04, Debian 12 and later).
if [ "$os" = linux ]; then
    glibc=$(getconf GNU_LIBC_VERSION 2>/dev/null | awk '{print $2}')
    if [ -z "$glibc" ] || [ "$(printf '%s\n' 2.34 "$glibc" | sort -V | head -n 1)" != 2.34 ]; then
        echo "vx needs the GNU C library 2.34 or later, and this computer has ${glibc:-none that getconf can tell}" >&2
        exit 1
    fi
fi

case "$arch" in
x86_64 | amd64) arch=x86_64 ;;
arm64 | aarch64) arch=arm64 ;;
*)
    echo "unsupported architecture: $arch" >&2
    exit 1
    ;;
esac

need() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "required command not found: $1" >&2
        exit 1
    fi
}

need curl
need tar

verify_sha256() {
    expected=$1
    file=$2
    if command -v sha256sum >/dev/null 2>&1; then
        actual=$(sha256sum "$file" | awk '{print $1}')
    elif command -v shasum >/dev/null 2>&1; then
        actual=$(shasum -a 256 "$file" | awk '{print $1}')
    else
        echo "neither sha256sum nor shasum is installed" >&2
        exit 1
    fi
    if [ "$actual" != "$expected" ]; then
        echo "checksum mismatch for $file (expected $expected, got $actual)" >&2
        exit 1
    fi
}

if [ -z "$VERSION" ]; then
    VERSION=$(curl -fsSL --retry 3 "$BASE_URL/releases/latest" | tr -d '[:space:]')
    if [ -z "$VERSION" ]; then
        echo "could not determine latest version from $BASE_URL/releases/latest" >&2
        exit 1
    fi
fi

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

release_url="$BASE_URL/releases/$VERSION"
archive="vx-$os-$arch.tar.gz"

printf 'Installing vx %s (%s-%s)...\n' "$VERSION" "$os" "$arch"
curl -fsSL --retry 3 -o "$scratch/SHA256SUMS" "$release_url/SHA256SUMS"

expected=$(awk -v file="$archive" '$2 == file || $2 == ("*" file) { print $1; exit }' "$scratch/SHA256SUMS")
if [ -z "$expected" ]; then
    echo "no prebuilt vx archive for $os-$arch in release $VERSION" >&2
    exit 1
fi

curl -fsSL --retry 3 -o "$scratch/$archive" "$release_url/$archive"
verify_sha256 "$expected" "$scratch/$archive"

tar -xzf "$scratch/$archive" -C "$scratch"
mkdir -p "$INSTALL_DIR"
install -m 0755 "$scratch/vx" "$INSTALL_DIR/vx.new"
mv -f "$INSTALL_DIR/vx.new" "$INSTALL_DIR/vx"

printf 'Installed vx to %s/vx\n' "$INSTALL_DIR"

# Only a release N.N.N is attested.
if printf '%s\n' "$VERSION" | grep -Eqx '[0-9]+\.[0-9]+\.[0-9]+'; then
    printf '\nThis script checks the archive against the release'"'"'s SHA256SUMS only. To check where it was built too, with the GitHub CLI:\n'
    printf '  curl -fsSLO %s/%s\n' "$release_url" "$archive"
    printf '  gh attestation verify %s --repo boxd-sh/virtax --signer-workflow boxd-sh/virtax/.github/workflows/release.yml --source-ref refs/heads/main\n' "$archive"
fi

case ":${PATH:-}:" in
*":$INSTALL_DIR:"*) ;;
*)
    printf '\nAdd %s to your PATH, for example:\n  export PATH="%s:$PATH"\n' "$INSTALL_DIR" "$INSTALL_DIR"
    ;;
esac

printf '\nEnable shell completions with:\n  vx completion --help\n'
