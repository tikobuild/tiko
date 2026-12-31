#!/bin/bash
# Build Tiko PostgreSQL and its worker into target/pg-install.

set -euo pipefail

usage() {
    echo "Usage: $0 [--debug|--release] (default: --debug)"
}

if (( $# > 1 )); then
    usage >&2
    exit 2
fi
case "${1-debug}" in
    debug|--debug)
        profile=debug
        cargo_profile=dev
        pg_flags=(--enable-debug --enable-cassert)
        ;;
    release|--release)
        profile=release
        cargo_profile=release
        pg_flags=(--disable-debug --disable-cassert)
        ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
POSTGRES_DIR="${BASE_DIR}/postgres"
PG_INSTALL="${BASE_DIR}/target/pg-install"

# 1. Initialize the postgres git submodule if needed.
if [ ! -f "${POSTGRES_DIR}/configure" ]; then
    echo "Initializing postgres submodule..."
    git -C "${BASE_DIR}" submodule update --init postgres
fi

# 2. Install build dependencies.
OS="$(uname)"
SKIP_DEPS="${TIKO_SKIP_DEPS:-0}"

if [ "${SKIP_DEPS}" = "1" ]; then
    echo "Skipping build dependency installation (TIKO_SKIP_DEPS=1)"
else
    if [ "${OS}" = "Darwin" ]; then
        if ! command -v brew &>/dev/null; then
            echo "ERROR: Homebrew is not installed. Install from https://brew.sh" >&2
            exit 1
        fi
        if ! xcode-select -p &>/dev/null; then
            echo "ERROR: Xcode Command Line Tools are not installed. Run: xcode-select --install" >&2
            exit 1
        fi
        echo "Installing build dependencies (macOS)..."
        brew install flex bison readline zlib pkg-config ccache
        # macOS ships outdated flex/bison; prefer Homebrew's.
        export PATH="$(brew --prefix bison)/bin:$(brew --prefix flex)/bin:${PATH}"
        export PKG_CONFIG_PATH="$(brew --prefix readline)/lib/pkgconfig:$(brew --prefix zlib)/lib/pkgconfig${PKG_CONFIG_PATH:+:${PKG_CONFIG_PATH}}"
        # Pin deployment target to the SDK's major version so C deps built by the
        # Rust `cc` crate (zstd-sys in libtikosmgr.a) match clang's default floor —
        # otherwise ld warns "built for newer macOS version ... than being linked".
        export MACOSX_DEPLOYMENT_TARGET="$(xcrun --show-sdk-version | cut -d. -f1).0"
    elif [ "${OS}" = "Linux" ]; then
        if [ -f /etc/alpine-release ]; then
            echo "Installing build dependencies (Alpine)..."
            if [ "$(id -u)" -eq 0 ]; then
                SUDO=""
            elif command -v sudo &>/dev/null; then
                SUDO="sudo"
            else
                echo "ERROR: Root or sudo is required to install Alpine packages." >&2
                echo "Install them as root, then rerun with TIKO_SKIP_DEPS=1." >&2
                exit 1
            fi
            ${SUDO} apk add --no-cache \
                bash build-base linux-headers flex bison readline-dev zlib-dev \
                pkgconf perl ccache git util-linux-misc diffutils coreutils \
                ca-certificates rust cargo
        else
            echo "Installing build dependencies (Linux)..."
            sudo apt-get update
            sudo apt-get install -y \
                build-essential libreadline-dev zlib1g-dev flex bison \
                libxml2-dev libxslt-dev libssl-dev libxml2-utils xsltproc \
                ccache pkg-config
        fi
    else
        echo "ERROR: Unsupported OS: ${OS}" >&2
        exit 1
    fi
fi

# 3. Verify the toolchain (Rust 1.88+ is required by the workspace).
for tool in cargo rustc cc make flex bison; do
    if ! command -v "${tool}" &>/dev/null; then
        echo "ERROR: Required tool '${tool}' not found in PATH." >&2
        exit 1
    fi
done

RUSTC_VERSION="$(rustc --version | awk '{print $2}')"
RUSTC_MAJOR="${RUSTC_VERSION%%.*}"
RUSTC_MINOR="${RUSTC_VERSION#*.}"
RUSTC_MINOR="${RUSTC_MINOR%%.*}"
if [ "${RUSTC_MAJOR}" -lt 1 ] || { [ "${RUSTC_MAJOR}" -eq 1 ] && [ "${RUSTC_MINOR}" -lt 88 ]; }; then
    echo "ERROR: Rust 1.88+ is required (found ${RUSTC_VERSION})." >&2
    exit 1
fi

# 4. Configure.
echo "Configuring Tiko PostgreSQL ($profile)..."
cd "${POSTGRES_DIR}"
# Search the selected profile before the backend Makefile's hard-coded target/debug.
LDFLAGS="-L${BASE_DIR}/target/${profile} ${LDFLAGS:-}" \
./configure --prefix "${PG_INSTALL}" "${pg_flags[@]}" \
    --without-openssl \
    --without-systemd \
    --without-libxml \
    --without-libxslt \
    --without-llvm \
    --without-icu \
    --without-selinux

# 5. Build Tiko smgr (staticlib linked into postgres at make time).
echo "Building Tiko smgr..."
build_crate() {
    cargo build --locked --profile "$cargo_profile" --manifest-path "$BASE_DIR/Cargo.toml" -p "$1"
}
build_crate smgr
test -f "$BASE_DIR/target/$profile/libtikosmgr.a"

# 6. Build and install.
echo "Building and installing PostgreSQL..."
if [ "${OS}" = "Darwin" ]; then
    JOBS="$(sysctl -n hw.ncpu)"
else
    JOBS="$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"
fi
# The static archive is absent from the backend's make prerequisites.
rm -f src/backend/postgres
make -j"${JOBS}"
make install

build_crate worker
extension=so
if [[ "$OS" == Darwin ]]; then
    extension=dylib
fi
cp "$BASE_DIR/target/$profile/libtikoworker.$extension" "$PG_INSTALL/lib/postgresql/"
echo "Tiko ($profile) installed to $PG_INSTALL"
