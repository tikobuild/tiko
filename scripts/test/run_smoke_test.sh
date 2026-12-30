#!/bin/bash

# Build script for PostgreSQL with Rust S3 storage manager

set -e  # Exit on any error

if [ "$(id -u)" -eq 0 ]; then
    echo "ERROR: the smoke test must run as a non-root user (PostgreSQL refuses to run as root)." >&2
    exit 1
fi

export LC_ALL=C
export LANG=C

# Clean up orphaned System V shmem segments from previously killed postgres runs.
# macOS default limit is 32 (kern.sysv.shmmni); each unclean exit leaks one segment.
if command -v ipcs &>/dev/null && command -v ipcrm &>/dev/null; then
    ipcs -m | awk "/$(whoami)/"'{print $2}' | xargs ipcrm -m 2>/dev/null || true
fi

# Set environment variables for Tiko configuration
unset TIKO_STORAGE_ROOT TIKO_LOCAL_PATH
export TIKO_ORG_ID="12"
export TIKO_DB_ID="34"
export TIKO_PITR_INTERVAL_SECS="300"

# Pin the macOS deployment target to the SDK's major version (e.g. "26.0").
# Without this, the Rust `cc` crate (zstd-sys and other C deps compiled into
# libtikosmgr.a) defaults to the full SDK version (e.g. 26.5) while clang
# floors to the major (26.0), triggering ld warnings like "object file ... was
# built for newer 'macOS' version (26.5) than being linked (26.0)" when
# libtikosmgr.a is linked into postgres.
if [ "$(uname)" = "Darwin" ]; then
    export MACOSX_DEPLOYMENT_TARGET="$(xcrun --show-sdk-version | cut -d. -f1).0"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

TARGET_DIR="${BASE_DIR}/target"
TEST_DIR="${BASE_DIR}/postgres/src/test/modules/test_tiko"
POSTGRES_INSTALL="${TARGET_DIR}/pg-install"
EXTENSION_DIR="${POSTGRES_INSTALL}/share/postgresql/extension"
BUILD_LOG="${TARGET_DIR}/smoke-test.log"
mkdir -p "${TARGET_DIR}"
: > "${BUILD_LOG}"

run_logged() {
    local description="$1"
    shift
    echo "${description}"
    if ! "$@" >>"${BUILD_LOG}" 2>&1; then
        echo "${description} failed; last 100 lines of ${BUILD_LOG}:" >&2
        tail -n 100 "${BUILD_LOG}" >&2
        exit 1
    fi
}

run_logged "Building Tiko smgr..." cargo build --manifest-path "${BASE_DIR}/Cargo.toml" -p smgr

echo "Verifying Rust library exists..."
if [ ! -f "${TARGET_DIR}/debug/libtikosmgr.a" ]; then
    echo "ERROR: Rust library libtikosmgr.a not found!"
    exit 1
fi

echo "Building PostgreSQL..."
rm -f "${BASE_DIR}/postgres/src/backend/postgres"
run_logged "Building PostgreSQL..." make -C "${BASE_DIR}/postgres" -j4
run_logged "Installing PostgreSQL..." make -C "${BASE_DIR}/postgres" install

run_logged "Building Tiko Worker..." cargo build --manifest-path "${BASE_DIR}/Cargo.toml" -p worker

# Copy the compiled library to the test directory for use in tests.
# Shared library suffix is platform-dependent (.dylib on macOS, .so on Linux).
if [ "$(uname)" = "Darwin" ]; then
    WORKER_LIB="libtikoworker.dylib"
else
    WORKER_LIB="libtikoworker.so"
fi
if [ ! -f "${TARGET_DIR}/debug/${WORKER_LIB}" ]; then
    echo "ERROR: ${TARGET_DIR}/debug/${WORKER_LIB} not found" >&2
    exit 1
fi
echo "Copying Tiko Worker extension files ..."
mkdir -p "${TEST_DIR}/worker"
cp "${TARGET_DIR}/debug/${WORKER_LIB}" "${TEST_DIR}/worker"

run_logged "Running tests..." make -C "${BASE_DIR}/postgres/src/test/modules/test_tiko" check \
    PG_TEST_INITDB_EXTRA_OPTS='-c log_min_messages=debug1 -c shared_preload_libraries=libtikoworker -c shared_buffers=256kB'

echo
echo "All tests passed. 🎉"
echo
