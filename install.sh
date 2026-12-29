#!/bin/sh
set -eu

REPO="cristicretu/gh-mount"
BIN="gh-mount"
INSTALL_DIR="${GH_MOUNT_INSTALL_DIR:-$HOME/.local/bin}"

os="$(uname -s)"
arch="$(uname -m)"

case "$os" in
  Darwin)
    case "$arch" in
      arm64|aarch64) target="aarch64-apple-darwin" ;;
      x86_64)        target="x86_64-apple-darwin" ;;
      *)
        echo "unsupported macOS architecture: $arch" >&2
        exit 1
        ;;
    esac
    ;;
  Linux)
    case "$arch" in
      arm64|aarch64) target="aarch64-unknown-linux-musl" ;;
      x86_64|amd64)  target="x86_64-unknown-linux-musl" ;;
      *)
        echo "unsupported Linux architecture: $arch" >&2
        exit 1
        ;;
    esac
    ;;
  *)
    echo "gh-mount supports macOS and Linux (detected: $os)" >&2
    exit 1
    ;;
esac

version="${GH_MOUNT_VERSION:-}"
if [ -z "$version" ]; then
  version="$(curl -fsSL "https://api.github.com/repos/$REPO/releases/latest" \
    | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' \
    | head -n 1)"
fi

if [ -z "$version" ]; then
  echo "failed to resolve latest release tag for $REPO" >&2
  exit 1
fi

archive="${BIN}-${version}-${target}.tar.gz"
base_url="https://github.com/$REPO/releases/download/$version"

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT INT TERM

echo "Downloading ${BIN} ${version} (${target})..."
curl -fsSL "${base_url}/${archive}" -o "${tmpdir}/${archive}"
curl -fsSL "${base_url}/checksums.txt" -o "${tmpdir}/checksums.txt"

expected="$(awk -v f="$archive" '$2 == f || $2 == ("*" f) { print $1 }' "${tmpdir}/checksums.txt")"
if [ -z "$expected" ]; then
  echo "checksum entry missing for ${archive}" >&2
  exit 1
fi
if command -v sha256sum >/dev/null 2>&1; then
  actual="$(sha256sum "${tmpdir}/${archive}" | awk '{ print $1 }')"
else
  actual="$(shasum -a 256 "${tmpdir}/${archive}" | awk '{ print $1 }')"
fi
if [ "$expected" != "$actual" ]; then
  echo "checksum mismatch for ${archive}" >&2
  echo "  expected: $expected" >&2
  echo "  actual:   $actual" >&2
  exit 1
fi

mkdir -p "$INSTALL_DIR"
tar -xzf "${tmpdir}/${archive}" -C "$tmpdir"
install -m 0755 "${tmpdir}/${BIN}" "${INSTALL_DIR}/${BIN}"

echo "Installed ${BIN} ${version} to ${INSTALL_DIR}/${BIN}"
case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo "Add ${INSTALL_DIR} to your PATH:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac
