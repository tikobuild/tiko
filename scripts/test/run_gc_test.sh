#!/bin/bash

# GC end-to-end test: accumulate base manifests + chunk garbage on a parent,
# branch it (COW pins the parent's chunk versions at the fork point), then run
# tiko_gc and verify:
#   - a dry run deletes nothing,
#   - --execute trims the parent to window+1 manifests and collects garbage,
#   - branch-pinned parent chunks survive (COW reads still work post-GC),
#   - both instances restart healthy and accept writes,
#   - a db marked deleted (db_meta.json) is reclaimed: non-chunk key families
#     purged, chunks kept only where a live branch pins them, marker retained
#     until the namespace is empty,
#   - the branch survives its parent's deletion (COW reads + writes),
#   - a childless deleted db drains completely, marker included.
# Post-PITR degraded-mode sweep is covered by core unit tests (cargo test -p core).

set -e  # Exit on any error

# Clean up orphaned System V shmem segments from previously killed postgres runs.
ipcs -m | awk "/$(whoami)/"'{print $2}' | xargs ipcrm -m 2>/dev/null || true

export TIKO_ORG_ID="12"
export TIKO_DB_ID="34"
# Fast compactor tick so manifests accumulate in seconds, not minutes.
export TIKO_COMPACT_INTERVAL_SECS="2"

# Pin the macOS deployment target to the SDK's major version (see run_branch_test.sh).
if [ "$(uname)" = "Darwin" ]; then
    export MACOSX_DEPLOYMENT_TARGET="$(xcrun --show-sdk-version | cut -d. -f1).0"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BASE_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

TARGET_DIR="${BASE_DIR}/target"
PG_BIN_DIR="${TARGET_DIR}/pg-install/bin"
PG_LIB_DIR="${TARGET_DIR}/pg-install/lib/postgresql"
TIKO_BIN_DIR="${TARGET_DIR}/debug"
TEST_WORK_DIR="${TARGET_DIR}/test/gc"
TEST_DIR="${TEST_WORK_DIR}/tt"
BRANCH_DIR="${TEST_WORK_DIR}/tt_branch"
PARENT_LOCAL_DIR="${TEST_WORK_DIR}/tt_local"
BRANCH_LOCAL_DIR="${TEST_WORK_DIR}/tt_branch_local"
LOG_FILE="${TEST_WORK_DIR}/log.log"

# GC window under test: 3 visible + 1 hidden watermark = 4 manifests retained.
GC_WINDOW="3"
GC_KEEP=$((GC_WINDOW + 1))

# Shared storage root OUTSIDE both PGDATAs so parent + branch share one tree
# (required for copy-on-write and for org-wide GC).
export TIKO_STORAGE_ROOT="${TEST_WORK_DIR}/tiko_root"

count_manifests() { # $1 = db_id
    find "${TIKO_STORAGE_ROOT}/s3sim/${TIKO_ORG_ID}/$1/bases" -name '*.manifest' -type f 2>/dev/null | wc -l | tr -d ' '
}
count_chunks() { # $1 = db_id
    find "${TIKO_STORAGE_ROOT}/s3sim/${TIKO_ORG_ID}/$1/chunks" -type f 2>/dev/null | wc -l | tr -d ' '
}

echo "Building Tiko smgr + worker + cli..."
if ! (cargo build --manifest-path "${BASE_DIR}/Cargo.toml" -p smgr -p worker -p cli) >/dev/null; then
  echo "Build failed" >&2; exit 1
fi

echo "Building PostgreSQL..."
rm -f "${BASE_DIR}/postgres/src/backend/postgres"
if ! (cd "${BASE_DIR}/postgres" && make -j4 && make install) >/dev/null; then
  echo "Postgres build/install failed" >&2; exit 1
fi

if [ -f "${TARGET_DIR}/debug/libtikoworker.dylib" ]; then
    cp "${TARGET_DIR}/debug/libtikoworker.dylib" "${PG_LIB_DIR}"
fi
if [ -f "${TARGET_DIR}/debug/libtikoworker.so" ]; then
    cp "${TARGET_DIR}/debug/libtikoworker.so" "${PG_LIB_DIR}"
fi

# Fresh parent cluster + fresh storage root.
TIKO_PACK="${TEST_WORK_DIR}/gc_pack.tar.zst"
rm -rf "${TEST_WORK_DIR}"
mkdir -p "${TEST_WORK_DIR}"
TIKO_LOCAL_PATH="${PARENT_LOCAL_DIR}" $PG_BIN_DIR/initdb -D "${TEST_DIR}" --auth=trust --no-instructions
cp "${SCRIPT_DIR}/postgresql.tiko.conf" "${TEST_DIR}/postgresql.tiko.conf"
echo "include_if_exists='postgresql.tiko.conf'" >> "${TEST_DIR}/postgresql.conf"

# Stop any postgres that might still own port 5432 / the tt data dir.
$PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" -l "${LOG_FILE}" stop -m fast -w 2>/dev/null || true

TIKO_LOCAL_PATH="${PARENT_LOCAL_DIR}" $PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" -l "${LOG_FILE}" start -w

# 1. Seed the parent, checkpoint so chunks land past the genesis prefix.
$PG_BIN_DIR/psql -d postgres -c "checkpoint;"
$PG_BIN_DIR/psql -d postgres -c \
  "create table gc_live(id int, data text); insert into gc_live select g, 'orig' from generate_series(1,200) g; checkpoint;"
sleep 2

# 2. Create the branch (db_id=35, port 5433) while the parent runs. The branch
#    pins the parent's chunk versions at the fork point — GC must not collect
#    below the merged minimum.
echo "--- tiko_branch backup ---"
TIKO_LOCAL_PATH="${PARENT_LOCAL_DIR}" "${TIKO_BIN_DIR}/tiko_branch" backup \
  --pack "${TIKO_PACK}" \
  --pg-basebackup "${PG_BIN_DIR}/pg_basebackup"

echo "--- tiko_branch restore ---"
TIKO_LOCAL_PATH="${BRANCH_LOCAL_DIR}" "${TIKO_BIN_DIR}/tiko_branch" restore \
  --pack "${TIKO_PACK}" \
  --parent-db-id 34 \
  --db-id 35 \
  --pgdata "${BRANCH_DIR}" --branch-port 5433 \
  --pg-ctl "${PG_BIN_DIR}/pg_ctl"

echo "--- tiko_branch restart ---"
TIKO_LOCAL_PATH="${BRANCH_LOCAL_DIR}" "${TIKO_BIN_DIR}/tiko_branch" restart \
  --db-id 35 \
  --pgdata "${BRANCH_DIR}" --branch-port 5433 \
  --pg-ctl "${PG_BIN_DIR}/pg_ctl"

# 3. Generate garbage on the parent:
#    - a create/drop cycle (tombstoned relfork chunks → R2 candidates),
#    - repeated UPDATEs rewriting gc_live pages (superseded versions → R1),
#    - one checkpoint per compactor tick to accumulate manifests.
echo "--- generating garbage + manifests on parent ---"
$PG_BIN_DIR/psql -d postgres -c \
  "create table gc_gone(id int); insert into gc_gone select g from generate_series(1,500) g; checkpoint;"
$PG_BIN_DIR/psql -d postgres -c "drop table gc_gone; checkpoint;"

MANIFESTS_BEFORE=0
for _ in $(seq 1 45); do
  $PG_BIN_DIR/psql -d postgres -c \
    "update gc_live set data=md5(random()::text) where id <= 100; checkpoint;" >/dev/null
  sleep 2
  MANIFESTS_BEFORE=$(count_manifests 34)
  [ "${MANIFESTS_BEFORE}" -ge $((GC_KEEP + 2)) ] && break
done
echo "parent manifests accumulated: ${MANIFESTS_BEFORE} (need >= $((GC_KEEP + 2)))"
if [ "${MANIFESTS_BEFORE}" -lt $((GC_KEEP + 2)) ]; then
  echo "GC FAILED: compactor never produced enough manifests" >&2
  $PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w 2>/dev/null || true
  $PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" stop -m fast -w 2>/dev/null || true
  exit 1
fi

# 4. Stop both instances so storage is quiescent and counts are deterministic.
$PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w
$PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" stop -m fast -w

MANIFESTS_BEFORE=$(count_manifests 34)
CHUNKS_BEFORE=$(count_chunks 34)
BRANCH_CHUNKS_BEFORE=$(count_chunks 35)
echo "pre-GC: parent manifests=${MANIFESTS_BEFORE} chunks=${CHUNKS_BEFORE}; branch chunks=${BRANCH_CHUNKS_BEFORE}"

# 5. Dry run: must report work but delete nothing.
echo "--- tiko_gc (dry run) ---"
"${TIKO_BIN_DIR}/tiko_gc" --org "${TIKO_ORG_ID}" --window "${GC_WINDOW}" | tee "${TEST_WORK_DIR}/gc_dryrun.out"
if ! grep -q "dry-run (nothing deleted)" "${TEST_WORK_DIR}/gc_dryrun.out"; then
  echo "GC FAILED: dry-run banner missing" >&2; exit 1
fi
if grep -q "^degraded:" "${TEST_WORK_DIR}/gc_dryrun.out"; then
  echo "GC FAILED: healthy parent/branch must not run degraded (post-PITR regression misfire)" >&2
  exit 1
fi
if [ "$(count_manifests 34)" != "${MANIFESTS_BEFORE}" ] || [ "$(count_chunks 34)" != "${CHUNKS_BEFORE}" ]; then
  echo "GC FAILED: dry run deleted objects" >&2; exit 1
fi

# 6. Execute: parent trimmed to window+1; garbage chunks collected.
echo "--- tiko_gc --execute ---"
"${TIKO_BIN_DIR}/tiko_gc" --org "${TIKO_ORG_ID}" --window "${GC_WINDOW}" --execute | tee "${TEST_WORK_DIR}/gc_exec.out"

MANIFESTS_AFTER=$(count_manifests 34)
CHUNKS_AFTER=$(count_chunks 34)
BRANCH_CHUNKS_AFTER=$(count_chunks 35)
echo "post-GC: parent manifests=${MANIFESTS_AFTER} chunks=${CHUNKS_AFTER}; branch chunks=${BRANCH_CHUNKS_AFTER}"
if [ "${MANIFESTS_AFTER}" != "${GC_KEEP}" ]; then
  echo "GC FAILED: expected ${GC_KEEP} parent manifests after trim, got ${MANIFESTS_AFTER}" >&2
  exit 1
fi
if [ "${CHUNKS_AFTER}" -ge "${CHUNKS_BEFORE}" ]; then
  echo "GC FAILED: expected chunk collection (${CHUNKS_BEFORE} -> ${CHUNKS_AFTER})" >&2
  exit 1
fi
# The branch wrote nothing after forking, so every one of its chunks is live.
if [ "${BRANCH_CHUNKS_AFTER}" != "${BRANCH_CHUNKS_BEFORE}" ]; then
  echo "GC FAILED: branch chunk count changed (${BRANCH_CHUNKS_BEFORE} -> ${BRANCH_CHUNKS_AFTER})" >&2
  exit 1
fi

# 7. Idempotency: an immediate second --execute run on quiescent storage
#    collects nothing.
echo "--- tiko_gc --execute (idempotency) ---"
"${TIKO_BIN_DIR}/tiko_gc" --org "${TIKO_ORG_ID}" --window "${GC_WINDOW}" --execute | tee "${TEST_WORK_DIR}/gc_second.out"
if ! grep -Eq "total: +0 manifest\(s\) trimmed, [0-9]+ chunk\(s\) scanned, 0 deleted" "${TEST_WORK_DIR}/gc_second.out"; then
  echo "GC FAILED: second run collected more objects (not idempotent)" >&2
  cat "${TEST_WORK_DIR}/gc_second.out" >&2
  exit 1
fi

# 8. Restart both; verify COW reads survived GC and both accept writes.
echo "--- verify parent + branch post-GC ---"
TIKO_LOCAL_PATH="${PARENT_LOCAL_DIR}" $PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" -l "${LOG_FILE}" start -w
TIKO_LOCAL_PATH="${BRANCH_LOCAL_DIR}" "${TIKO_BIN_DIR}/tiko_branch" restart \
  --db-id 35 \
  --pgdata "${BRANCH_DIR}" --branch-port 5433 \
  --pg-ctl "${PG_BIN_DIR}/pg_ctl"

PARENT_COUNT=$($PG_BIN_DIR/psql -d postgres -Atqc "select count(*) from gc_live")
BRANCH_COUNT=$($PG_BIN_DIR/psql -p 5433 -d postgres -Atqc "select count(*) from gc_live")
echo "gc_live rows: parent=${PARENT_COUNT} (expect 200), branch=${BRANCH_COUNT} (expect 200)"
if [ "${PARENT_COUNT}" != "200" ] || [ "${BRANCH_COUNT}" != "200" ]; then
  echo "GC FAILED: data lost or COW chunks collected" >&2
  $PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w 2>/dev/null || true
  $PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" stop -m fast -w 2>/dev/null || true
  exit 1
fi

$PG_BIN_DIR/psql -d postgres -c "insert into gc_live values(201,'post_gc_parent'); checkpoint;" >/dev/null
$PG_BIN_DIR/psql -p 5433 -d postgres -c "insert into gc_live values(202,'post_gc_branch'); checkpoint;" >/dev/null
PARENT_COUNT=$($PG_BIN_DIR/psql -d postgres -Atqc "select count(*) from gc_live")
BRANCH_COUNT=$($PG_BIN_DIR/psql -p 5433 -d postgres -Atqc "select count(*) from gc_live")
if [ "${PARENT_COUNT}" != "201" ] || [ "${BRANCH_COUNT}" != "201" ]; then
  echo "GC FAILED: post-GC writes broken (parent=${PARENT_COUNT}, branch=${BRANCH_COUNT})" >&2
  $PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w 2>/dev/null || true
  $PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" stop -m fast -w 2>/dev/null || true
  exit 1
fi

# 9. Deleted-db reclamation: mark the parent (db 34) deleted via its
#    db_meta.json (the control plane's job in a deployment; written directly
#    into the S3Sim tree here — .json objects are stored uncompressed), rerun
#    GC, and verify the parent's namespace is purged except the chunks the
#    branch still pins, with the marker retained.
echo "--- mark parent db deleted + tiko_gc --execute ---"
$PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w
$PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" stop -m fast -w

S3SIM_DB34="${TIKO_STORAGE_ROOT}/s3sim/${TIKO_ORG_ID}/34"
PARENT_META="${S3SIM_DB34}/db_meta.json"
PARENT_CHUNKS_PRE_DELETE=$(count_chunks 34)
echo '{"status":"deleted"}' > "${PARENT_META}"

"${TIKO_BIN_DIR}/tiko_gc" --org "${TIKO_ORG_ID}" --window "${GC_WINDOW}" --execute | tee "${TEST_WORK_DIR}/gc_deleted.out"

if ! grep -q "mode:.*deleted (reclaiming namespace)" "${TEST_WORK_DIR}/gc_deleted.out"; then
  echo "GC FAILED: db 34 not reported as deleted" >&2; exit 1
fi
if [ "$(count_manifests 34)" != "0" ]; then
  echo "GC FAILED: deleted parent's manifests not purged" >&2; exit 1
fi
for fam in timeline wal backup; do
  if find "${S3SIM_DB34}/${fam}" -type f 2>/dev/null | grep -q .; then
    echo "GC FAILED: deleted parent's ${fam}/ not purged" >&2; exit 1
  fi
done
PARENT_CHUNKS_AFTER_DELETE=$(count_chunks 34)
echo "parent chunks: ${PARENT_CHUNKS_PRE_DELETE} -> ${PARENT_CHUNKS_AFTER_DELETE} (branch-pinned survivors)"
if [ "${PARENT_CHUNKS_AFTER_DELETE}" -eq 0 ] || \
   [ "${PARENT_CHUNKS_AFTER_DELETE}" -ge "${PARENT_CHUNKS_PRE_DELETE}" ]; then
  echo "GC FAILED: expected fewer-but-nonzero parent chunks after deletion" >&2; exit 1
fi
# The branch still pins parent chunks, so the marker must stay.
if [ ! -f "${PARENT_META}" ]; then
  echo "GC FAILED: marker removed while branch-pinned chunks remain" >&2; exit 1
fi

# 10. The branch must survive its parent's deletion: COW reads of the pinned
#     parent chunks still work, and writes still land in its own namespace.
echo "--- verify branch survives parent deletion ---"
TIKO_LOCAL_PATH="${BRANCH_LOCAL_DIR}" "${TIKO_BIN_DIR}/tiko_branch" restart \
  --db-id 35 \
  --pgdata "${BRANCH_DIR}" --branch-port 5433 \
  --pg-ctl "${PG_BIN_DIR}/pg_ctl"

BRANCH_COUNT=$($PG_BIN_DIR/psql -p 5433 -d postgres -Atqc "select count(*) from gc_live")
echo "gc_live rows on branch after parent deletion: ${BRANCH_COUNT} (expect 201)"
if [ "${BRANCH_COUNT}" != "201" ]; then
  echo "GC FAILED: branch lost COW data when the parent was reclaimed" >&2
  $PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w 2>/dev/null || true
  exit 1
fi
$PG_BIN_DIR/psql -p 5433 -d postgres -c "insert into gc_live values(203,'post_delete_branch'); checkpoint;" >/dev/null
BRANCH_COUNT=$($PG_BIN_DIR/psql -p 5433 -d postgres -Atqc "select count(*) from gc_live")
if [ "${BRANCH_COUNT}" != "202" ]; then
  echo "GC FAILED: branch writes broken after parent deletion" >&2
  $PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w 2>/dev/null || true
  exit 1
fi
$PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w

# 11. A deleted db with no live pins drains completely, marker included.
echo "--- childless deleted db drains fully ---"
SYN="${TIKO_STORAGE_ROOT}/s3sim/${TIKO_ORG_ID}/99"
mkdir -p "${SYN}/chunks/00000001/0000000000000064/1663/5/2619.0" \
         "${SYN}/bases/00000001" "${SYN}/wal/00000001" "${SYN}/timeline"
echo x > "${SYN}/chunks/00000001/0000000000000064/1663/5/2619.0/42"
echo x > "${SYN}/bases/00000001/0000000000000064.manifest"
echo x > "${SYN}/wal/00000001/000000010000000000000001"
echo x > "${SYN}/timeline/fake.segment"
echo '{"status":"deleted"}' > "${SYN}/db_meta.json"

"${TIKO_BIN_DIR}/tiko_gc" --org "${TIKO_ORG_ID}" --window "${GC_WINDOW}" --execute >/dev/null
if find "${SYN}" -type f 2>/dev/null | grep -q .; then
  echo "GC FAILED: childless deleted db did not fully drain:" >&2
  find "${SYN}" >&2
  exit 1
fi

# Cleanup.
$PG_BIN_DIR/pg_ctl -D "${BRANCH_DIR}" stop -m fast -w 2>/dev/null || true
$PG_BIN_DIR/pg_ctl -D "${TEST_DIR}" stop -m fast -w 2>/dev/null || true
rm -f "${TIKO_PACK}"

echo
echo "GC test passed. ✅"
echo
