//! Garbage collection of base manifests and superseded chunk versions.
//!
//! Per-database base manifests accumulate without bound (one per compaction
//! tick, basebackup, and shutdown checkpoint), and chunk objects accumulate
//! every superseded or orphaned version — tombstoned relforks (`meta.deleted`)
//! drop out of manifests without their objects ever being deleted. [`run_gc`]
//! reclaims both, org-wide, in one pass:
//!
//! 1. **Manifest trim** — per db, keep the newest `window + 1` base manifests
//!    (`TIKO_GC_MANIFEST_WINDOW`, default 100). The `+1` is the *hidden
//!    watermark*: once retention is full, the earliest retained manifest is
//!    hidden from recovery anchoring (see `Store::newest_base_manifest_at_or_before`),
//!    giving in-flight recoveries a grace buffer before the watermark
//!    advances.
//!    `window = 0` is rejected: the single retained manifest would be both
//!    the watermark and visible to recovery anchoring — exactly the trim
//!    race the hidden watermark exists to prevent. (The same grace gap
//!    exists briefly for any db while it has only one manifest; it closes
//!    one compaction cycle earlier than usual, so small windows shorten it.)
//! 2. **Watermark map** — decode every db's watermark manifest and record
//!    `map[(owning db_id, ChunkTag)] = min version` across all of them, where
//!    a version is the chunk's full `Checkpoint` (`timeline_id, lsn`), not a
//!    bare LSN: `(timeline, lsn)` is the only correct "newer than" order
//!    across timelines (a new timeline's LSNs can sit below another
//!    timeline's, and relfilenodes are reused after PITR rewinds the OID
//!    counter). The min-merge is what keeps COW-safe: a branch's watermark
//!    pins the parent chunk versions it still references.
//! 3. **Chunk sweep** — for every chunk object under the org, comparing its
//!    `(timeline, lsn)` version (never a bare LSN):
//!    - **R1**: referenced in the map and `version < min` → delete (superseded
//!      below every watermark).
//!    - **R2**: absent from the map and `version ≤ owning db's watermark
//!      checkpoint` → delete (live-at-watermark chunks would be in the
//!      watermark manifest, so this is tombstone/crash garbage).
//!    - otherwise keep — critically, absent-but-newer-than-watermark chunks
//!      (in-flight writes, not-yet-compacted segment data) are kept.
//!
//! Safety properties (by construction):
//! - Unparseable keys are never deleted — warned about and kept.
//! - Databases with zero manifests (e.g. a branch mid-restore) are skipped.
//! - All deletes tolerate `is_not_found` (idempotent, re-runnable), and a
//!   stale watermark only ever deletes *less*, so concurrent
//!   GC/compaction/branch/PITR races are safe.
//! - A watermark manifest that cannot be decoded aborts the run: sweeping on
//!   a partial map could collect a version that manifest pins lower.
//!
//! Known v1 limitation: superseded versions *above* the watermark (chunk
//! rewritten between manifests, crash garbage newer than the watermark) are
//! never collected — the watermark scheme trades that for safety. Sealed WAL
//! and `backup/` tarballs are out of scope.
//!
//! # Post-PITR regression guard (safety net)
//!
//! `tiko_pitr recover` restarts a db at a LOWER LSN on a NEW timeline, and
//! prunes every base manifest above the recovery target (mirroring its
//! segment deletion), so a recovered db's sorted `bases/` list stays
//! monotone non-decreasing and the watermark logic above applies unchanged.
//!
//! The prune is best-effort, so this guard is the safety net for when it does
//! not run or does not finish: `tiko_pitr` killed between promotion and prune,
//! or individual manifest deletes failing (warning-only there). Such a db
//! keeps stale high-LSN old-timeline manifests, which sort ahead of the live
//! low-LSN new-timeline ones (`bases/` keys order by `(timeline, lsn)`). Its
//! earliest retained manifest is then stale, and a stale watermark poisons
//! the min-map: R1 would delete chunks the live history still references (an
//! inherited pre-fork chunk (1,30) vs a stale pin (1,600) loses under ANY
//! version ordering — the poison is WHICH manifest feeds the map, not how
//! versions compare). So any db whose sorted manifest LSNs are not
//! non-decreasing is REGRESSED and skipped entirely: no trim, no watermark,
//! and its whole chunk namespace is excluded from the sweep (other dbs'
//! watermarks may pin higher versions for chunks it owns, so map entries with
//! a regressed owner must not justify deletion either). It still CONTRIBUTES
//! to the min-map — a regressed branch reads parent chunks at fork-pinned
//! versions — via the earliest manifest of each of its timelines (the exact
//! per-tag minima for a linear chain), which can only lower other namespaces'
//! floors. Branches never regress: their LSNs continue past the fork point,
//! monotone.
//!
//! Collecting regressed namespaces instead of skipping them (v2) needs
//! watermark *selection* by timeline — feed the earliest manifest PER
//! TIMELINE into the min-merge, horizon = min over the set — plus a
//! per-timeline trim policy. The `Checkpoint`-valued version map above is a
//! prerequisite, not a sufficient fix.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use pgsys::timeline_id::TimelineId;
use serde::Serialize;

use crate::chunk::ChunkTag;
use crate::db::{DbNamespace, parse_chunk_key};
use crate::error::{Error, Result};
use crate::manifest::Manifest;
use crate::storage::ObjectStorage;
use crate::timeline::Checkpoint;

/// Inputs to [`run_gc`].
#[derive(Debug, Clone)]
pub struct GcConfig {
    pub org_id: u64,
    /// Number of *visible* base manifests retained per database; one extra
    /// hidden watermark manifest is kept below them (window+1 total).
    pub window: u64,
    /// Compute and report everything but perform no deletions.
    pub dry_run: bool,
}

/// Per-database outcome folded into [`GcReport::dbs`].
#[derive(Debug, Default, Serialize)]
pub struct DbGcReport {
    pub db_id: u64,
    /// Checkpoint of the earliest retained base manifest (the GC watermark);
    /// `None` when the db has no manifests and is skipped.
    pub watermark: Option<Checkpoint>,
    /// Other dbs whose chunks this db's watermark manifest still references —
    /// the branch hierarchy inferred from manifests (`db_meta.json` lineage
    /// fields are never populated).
    pub references: Vec<u64>,
    pub manifests_found: u64,
    /// Manifests deleted (or that would be deleted, when `dry_run`).
    pub manifests_trimmed: u64,
    pub chunks_scanned: u64,
    /// Chunk objects deleted (or that would be deleted, when `dry_run`).
    pub chunks_deleted: u64,
    pub chunks_kept: u64,
}

/// A database excluded from the pass for safety, with the reason.
#[derive(Debug, Serialize)]
pub struct SkippedDb {
    pub db_id: u64,
    pub reason: &'static str,
}

/// Skip reason recorded for post-PITR regressed databases (see module docs).
const SKIP_REASON_LSN_REGRESSION: &str =
    "LSN regression across timelines (post-PITR); skipped for safety";

/// Outcome of one [`run_gc`] pass. Deletion counters reflect what an
/// `--execute` run did (or what a dry run *would* do).
#[derive(Debug, Default, Serialize)]
pub struct GcReport {
    pub org_id: u64,
    pub window: u64,
    pub dry_run: bool,
    pub dbs: Vec<DbGcReport>,
    /// Databases skipped for safety (post-PITR LSN regression); nothing in
    /// their namespace was trimmed or swept.
    pub skipped_dbs: Vec<SkippedDb>,
    pub manifests_trimmed: u64,
    pub chunks_scanned: u64,
    pub chunks_deleted: u64,
    pub chunks_kept: u64,
    /// Non-fatal anomalies: unparseable keys kept, individual delete failures.
    pub warnings: Vec<String>,
}

/// Run one org-wide GC pass against `storage`. See the module docs for the
/// algorithm and safety rules.
pub fn run_gc(storage: &dyn ObjectStorage, cfg: &GcConfig) -> Result<GcReport> {
    // window=0 would keep exactly one manifest, which stays visible to
    // recovery anchoring (the earliest is hidden only when >1 exist) while
    // also being the watermark the next trim deletes — the race the hidden
    // watermark exists to prevent.
    if cfg.window == 0 {
        return Err(Error::other(
            "GC window must be >= 1 (window+1 manifests are retained, and the earliest \
             must stay hidden from recovery anchoring)",
        ));
    }
    let keys = storage.list_prefix(&format!("{}/", cfg.org_id))?;

    let mut report = GcReport {
        org_id: cfg.org_id,
        window: cfg.window,
        dry_run: cfg.dry_run,
        ..Default::default()
    };

    // db ids are the second path segment of every key under the org prefix.
    let db_ids: BTreeSet<u64> = keys
        .iter()
        .filter_map(|k| k.split('/').nth(1)?.parse().ok())
        .collect();

    // ── Manifest trim + watermark selection ─────────────────────────────
    let mut watermarks: HashMap<u64, Checkpoint> = HashMap::new();
    let mut regressed: HashSet<u64> = HashSet::new();
    // Manifests to decode into the min-map, per db: the single watermark for
    // healthy dbs, the earliest manifest of each timeline for regressed ones.
    let mut decode_sets: HashMap<u64, Vec<Checkpoint>> = HashMap::new();
    let mut dbs: BTreeMap<u64, DbGcReport> = BTreeMap::new();
    for db_id in db_ids {
        let ns = DbNamespace::new(cfg.org_id, db_id);
        let bases_dir = ns.bases_dir();
        let mut ckpts: Vec<Checkpoint> = keys
            .iter()
            .filter(|k| k.starts_with(&bases_dir))
            .filter_map(|k| ns.parse_base_manifest(k))
            .collect();
        ckpts.sort_unstable();
        ckpts.dedup();

        let mut db = DbGcReport {
            db_id,
            manifests_found: ckpts.len() as u64,
            ..Default::default()
        };

        // Post-PITR guard: checkpoints sort by (timeline, lsn), and within
        // one timeline manifest LSNs strictly increase (unique keys), so any
        // LSN drop across the sorted list is a timeline regression — the
        // signature of a PITR recovery whose abandoned-future manifest prune
        // did not run or finish (recover killed between promotion and prune,
        // or warning-only delete failures there). A regressed db's earliest
        // manifest is a stale old-timeline one whose watermark would poison
        // the min-map, so skip the db entirely (no trim, no watermark; the
        // sweep below also excludes its namespace). It still CONTRIBUTES to the
        // min-map: a regressed branch reads parent chunks at fork-pinned
        // versions, and without those pins R1 could collect versions it still
        // reads from a healthy owner's namespace. The earliest manifest per
        // timeline yields the exact per-tag minima (pins are non-decreasing
        // along a linear timeline), and merging can only lower floors —
        // strictly conservative.
        if ckpts.windows(2).any(|w| w[1].lsn < w[0].lsn) {
            regressed.insert(db_id);
            report.skipped_dbs.push(SkippedDb {
                db_id,
                reason: SKIP_REASON_LSN_REGRESSION,
            });
            let mut earliest_per_tl: BTreeMap<TimelineId, Checkpoint> = BTreeMap::new();
            for c in &ckpts {
                earliest_per_tl.entry(c.timeline_id).or_insert(*c);
            }
            decode_sets.insert(db_id, earliest_per_tl.into_values().collect());
            dbs.insert(db_id, db);
            continue;
        }

        // Trim oldest-first down to window+1. On a delete failure, stop and
        // leave the watermark at the earliest manifest that physically
        // remains — advancing past it would let the chunk sweep collect
        // versions that leftover manifest still references. Saturating math:
        // an absurd --window must mean "keep all", never overflow into a
        // full-list trim.
        let keep = usize::try_from(cfg.window.saturating_add(1)).unwrap_or(usize::MAX);
        let excess = ckpts.len().saturating_sub(keep);
        let mut trimmed = 0usize;
        for ckpt in ckpts.iter().take(excess) {
            if !cfg.dry_run {
                match storage.delete(&ns.base_manifest(ckpt)) {
                    Ok(()) => {}
                    Err(e) if e.is_not_found() => {}
                    Err(e) => {
                        report
                            .warnings
                            .push(format!("db {db_id}: failed to trim manifest {ckpt}: {e}"));
                        break;
                    }
                }
            }
            trimmed += 1;
        }
        db.manifests_trimmed = trimmed as u64;
        report.manifests_trimmed += db.manifests_trimmed;

        // Earliest retained manifest = the GC watermark. Databases with zero
        // manifests are skipped entirely (fresh branch mid-restore).
        if let Some(wm) = ckpts.get(trimmed) {
            db.watermark = Some(*wm);
            watermarks.insert(db_id, *wm);
            decode_sets.insert(db_id, vec![*wm]);
        }
        dbs.insert(db_id, db);
    }

    // ── Watermark decode → min-version map ──────────────────────────────
    let tmp = tempfile::tempdir()?;
    let mut min_versions: HashMap<(u64, ChunkTag), Checkpoint> = HashMap::new();
    for (db_id, db) in dbs.iter_mut() {
        let Some(manifest_ckpts) = decode_sets.get(db_id) else {
            continue;
        };
        let ns = DbNamespace::new(cfg.org_id, *db_id);
        let mut foreign = HashSet::new();
        for wm in manifest_ckpts {
            let bytes = storage.get(&ns.base_manifest(wm))?;
            let manifest =
                Manifest::from_bytes(&bytes, &tmp.path().join(format!("{db_id}-{wm}")))?;
            for (tag, cref) in manifest.read_all_entries()? {
                let version = Checkpoint::new(TimelineId::new(cref.timeline_id), cref.lsn);
                min_versions
                    .entry((cref.db_id, tag))
                    .and_modify(|v| *v = (*v).min(version))
                    .or_insert(version);
                if cref.db_id != *db_id {
                    foreign.insert(cref.db_id);
                }
            }
        }
        db.references = foreign.into_iter().collect();
    }

    // ── Chunk sweep: R1/R2 ──────────────────────────────────────────────
    for key in &keys {
        if key.split('/').nth(2) != Some("chunks") {
            continue;
        }
        report.chunks_scanned += 1;
        let Some(parts) = parse_chunk_key(key) else {
            report.warnings.push(format!("unparseable chunk key kept: {key}"));
            report.chunks_kept += 1;
            continue;
        };
        if let Some(db) = dbs.get_mut(&parts.db_id) {
            db.chunks_scanned += 1;
        }

        // Regressed (post-PITR) namespaces are never swept: other dbs'
        // watermarks may pin higher versions for chunks they own, so neither
        // R1 nor R2 can be trusted for them.
        if regressed.contains(&parts.db_id) {
            report.chunks_kept += 1;
            if let Some(db) = dbs.get_mut(&parts.db_id) {
                db.chunks_kept += 1;
            }
            continue;
        }

        let version = Checkpoint::new(parts.timeline_id, parts.lsn);
        let delete = match min_versions.get(&(parts.db_id, parts.tag)) {
            // R1: superseded below the minimum version any watermark pins.
            Some(min) => version < *min,
            // R2: unreferenced at/below the owning db's watermark checkpoint.
            None => watermarks
                .get(&parts.db_id)
                .is_some_and(|wm| version <= *wm),
        };

        let mut deleted = delete;
        if delete && !cfg.dry_run {
            match storage.delete(key) {
                Ok(()) => {}
                Err(e) if e.is_not_found() => {}
                Err(e) => {
                    report
                        .warnings
                        .push(format!("failed to delete chunk {key}: {e}"));
                    deleted = false;
                }
            }
        }
        if deleted {
            report.chunks_deleted += 1;
        } else {
            report.chunks_kept += 1;
        }
        if let Some(db) = dbs.get_mut(&parts.db_id) {
            if deleted {
                db.chunks_deleted += 1;
            } else {
                db.chunks_kept += 1;
            }
        }
    }

    report.dbs = dbs.into_values().collect();
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::ChunkRef;
    use crate::relfork::{RelFork, RelForkMeta};
    use crate::storage::Storage;
    use pgsys::lsn::Lsn;
    use tempfile::TempDir;

    const ORG: u64 = 12;

    fn ckpt(lsn: u64) -> Checkpoint {
        ckpt_tl(1, lsn)
    }

    fn ckpt_tl(tl: u32, lsn: u64) -> Checkpoint {
        Checkpoint::new(TimelineId::new(tl), Lsn::new(lsn))
    }

    fn tag(rel: u32, chunk_id: u32) -> ChunkTag {
        ChunkTag {
            spc_oid: 1663,
            db_oid: 5,
            rel_number: rel,
            fork_number: 0,
            chunk_id,
        }
    }

    fn cref(db_id: u64, lsn: u64) -> ChunkRef {
        cref_tl(db_id, 1, lsn)
    }

    fn cref_tl(db_id: u64, tl: u32, lsn: u64) -> ChunkRef {
        ChunkRef {
            db_id,
            timeline_id: tl,
            lsn: Lsn::new(lsn),
        }
    }

    // Base-manifest wire bytes at `at` referencing `entries` (msgpack 5-tuple,
    // empty relfork meta map — S3Sim applies zstd transparently on put/get).
    fn manifest_bytes(at: Checkpoint, entries: &[(ChunkTag, ChunkRef)]) -> Vec<u8> {
        let meta: HashMap<RelFork, RelForkMeta> = HashMap::new();
        rmp_serde::to_vec(&(at, at, 0i64, entries.to_vec(), meta)).unwrap()
    }

    struct Fixture {
        _dir: TempDir,
        storage: Storage,
    }

    fn fixture() -> Fixture {
        let dir = TempDir::new().unwrap();
        let storage = Storage::new(dir.path());
        Fixture {
            _dir: dir,
            storage,
        }
    }

    fn put_manifest(f: &Fixture, db: u64, at: Checkpoint, entries: &[(ChunkTag, ChunkRef)]) {
        let ns = DbNamespace::new(ORG, db);
        f.storage
            .put(&ns.base_manifest(&at), &manifest_bytes(at, entries))
            .unwrap();
    }

    fn put_chunk(f: &Fixture, db: u64, tag: &ChunkTag, at: &Checkpoint) {
        let ns = DbNamespace::new(ORG, db);
        f.storage.put(&ns.chunk(tag, at), b"x").unwrap();
    }

    fn manifest_exists(f: &Fixture, db: u64, at: Checkpoint) -> bool {
        let ns = DbNamespace::new(ORG, db);
        f.storage.get(&ns.base_manifest(&at)).is_ok()
    }

    fn chunk_exists(f: &Fixture, db: u64, tag: &ChunkTag, at: &Checkpoint) -> bool {
        let ns = DbNamespace::new(ORG, db);
        f.storage.get(&ns.chunk(tag, at)).is_ok()
    }

    fn cfg(window: u64, dry_run: bool) -> GcConfig {
        GcConfig {
            org_id: ORG,
            window,
            dry_run,
        }
    }

    fn db_report(report: &GcReport, db_id: u64) -> &DbGcReport {
        report.dbs.iter().find(|d| d.db_id == db_id).unwrap()
    }

    #[test]
    fn trims_manifests_to_window_plus_one() {
        let f = fixture();
        for lsn in [100, 200, 300, 400, 500] {
            put_manifest(&f, 5, ckpt(lsn), &[]);
        }

        let report = run_gc(&f.storage, &cfg(2, false)).unwrap();

        assert_eq!(report.manifests_trimmed, 2);
        assert!(!manifest_exists(&f, 5, ckpt(100)));
        assert!(!manifest_exists(&f, 5, ckpt(200)));
        for lsn in [300, 400, 500] {
            assert!(manifest_exists(&f, 5, ckpt(lsn)));
        }
        let db = db_report(&report, 5);
        assert_eq!(db.manifests_found, 5);
        assert_eq!(db.watermark, Some(ckpt(300)));
    }

    #[test]
    fn r1_deletes_versions_below_watermark_minimum() {
        let f = fixture();
        let t = tag(100, 0);
        put_manifest(&f, 5, ckpt(300), &[(t, cref(5, 150))]);
        put_chunk(&f, 5, &t, &ckpt(100)); // superseded below the pinned version
        put_chunk(&f, 5, &t, &ckpt(150)); // the pinned version itself
        put_chunk(&f, 5, &t, &ckpt(200)); // above-watermark garbage: kept by design

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(!chunk_exists(&f, 5, &t, &ckpt(100)));
        assert!(chunk_exists(&f, 5, &t, &ckpt(150)));
        assert!(chunk_exists(&f, 5, &t, &ckpt(200)));
        let db = db_report(&report, 5);
        assert_eq!(db.chunks_scanned, 3);
        assert_eq!(db.chunks_deleted, 1);
        assert_eq!(db.chunks_kept, 2);
    }

    #[test]
    fn branch_watermark_pins_parent_chunk_versions() {
        let f = fixture();
        let t = tag(100, 0);
        // Parent's watermark has advanced to version 300 of the chunk...
        put_manifest(&f, 5, ckpt(500), &[(t, cref(5, 300))]);
        // ...but the branch's watermark still references version 200, so the
        // merged minimum for (db 5, t) is 200, not 300.
        put_manifest(&f, 6, ckpt(500), &[(t, cref(5, 200))]);
        put_chunk(&f, 5, &t, &ckpt(100)); // below every pin → R1 delete
        put_chunk(&f, 5, &t, &ckpt(200)); // pinned by the branch → kept
        put_chunk(&f, 5, &t, &ckpt(250)); // above merged min (below parent's) → kept

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(!chunk_exists(&f, 5, &t, &ckpt(100)));
        assert!(chunk_exists(&f, 5, &t, &ckpt(200)));
        assert!(chunk_exists(&f, 5, &t, &ckpt(250)));
        assert_eq!(db_report(&report, 5).references, Vec::<u64>::new());
        assert_eq!(db_report(&report, 6).references, vec![5]);
    }

    #[test]
    fn r2_deletes_unreferenced_chunks_at_or_below_watermark() {
        let f = fixture();
        let live = tag(100, 0);
        let gone = tag(200, 0); // tombstoned fork: absent from every manifest
        put_manifest(&f, 5, ckpt(300), &[(live, cref(5, 250))]);
        put_chunk(&f, 5, &live, &ckpt(250));
        put_chunk(&f, 5, &gone, &ckpt(200)); // below watermark, unreferenced → R2 delete
        put_chunk(&f, 5, &gone, &ckpt(300)); // at watermark, unreferenced → R2 delete
        put_chunk(&f, 5, &gone, &ckpt(350)); // above watermark (in-flight) → kept

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(chunk_exists(&f, 5, &live, &ckpt(250)));
        assert!(!chunk_exists(&f, 5, &gone, &ckpt(200)));
        assert!(!chunk_exists(&f, 5, &gone, &ckpt(300)));
        assert!(chunk_exists(&f, 5, &gone, &ckpt(350)));
        let db = db_report(&report, 5);
        assert_eq!(db.chunks_deleted, 2);
        assert_eq!(db.chunks_kept, 2);
    }

    #[test]
    fn db_without_manifests_is_skipped() {
        let f = fixture();
        // Fresh branch mid-restore: chunk objects but no manifests yet. With
        // no watermark there is no R2 horizon, so everything is kept.
        put_chunk(&f, 7, &tag(100, 0), &ckpt(100));

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(chunk_exists(&f, 7, &tag(100, 0), &ckpt(100)));
        let db = db_report(&report, 7);
        assert_eq!(db.watermark, None);
        assert_eq!(db.chunks_deleted, 0);
        assert_eq!(db.chunks_kept, 1);
    }

    #[test]
    fn unparseable_chunk_keys_are_kept_with_warning() {
        let f = fixture();
        put_manifest(&f, 5, ckpt(300), &[]);
        let bad = format!("{ORG}/5/chunks/garbage");
        f.storage.put(&bad, b"x").unwrap();

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(f.storage.get(&bad).is_ok());
        assert_eq!(report.chunks_deleted, 0);
        assert_eq!(report.chunks_kept, 1);
        assert_eq!(report.warnings.len(), 1);
        assert!(report.warnings[0].contains(&bad));
    }

    #[test]
    fn dry_run_reports_without_deleting() {
        let f = fixture();
        let t = tag(100, 0);
        for lsn in [100, 200, 300] {
            put_manifest(&f, 5, ckpt(lsn), &[(t, cref(5, 50))]);
        }
        put_chunk(&f, 5, &t, &ckpt(10)); // R1 candidate (< 50)

        let report = run_gc(&f.storage, &cfg(1, true)).unwrap();

        assert!(report.dry_run);
        // window 1 → keep 2 manifests; watermark would advance to 200.
        assert_eq!(report.manifests_trimmed, 1);
        assert_eq!(db_report(&report, 5).watermark, Some(ckpt(200)));
        assert_eq!(report.chunks_deleted, 1);
        // ...but nothing was actually deleted.
        assert!(manifest_exists(&f, 5, ckpt(100)));
        assert!(chunk_exists(&f, 5, &t, &ckpt(10)));
    }

    #[test]
    fn window_zero_is_rejected() {
        let f = fixture();
        put_manifest(&f, 5, ckpt(100), &[]);
        put_manifest(&f, 5, ckpt(200), &[]);
        put_chunk(&f, 5, &tag(100, 0), &ckpt(50));

        assert!(run_gc(&f.storage, &cfg(0, false)).is_err());
        // Rejected before any trim or sweep.
        assert!(manifest_exists(&f, 5, ckpt(100)));
        assert!(chunk_exists(&f, 5, &tag(100, 0), &ckpt(50)));
    }

    #[test]
    fn corrupt_watermark_manifest_aborts_run() {
        let f = fixture();
        let ns = DbNamespace::new(ORG, 5);
        f.storage
            .put(&ns.base_manifest(&ckpt(300)), b"not a manifest")
            .unwrap();
        put_chunk(&f, 5, &tag(100, 0), &ckpt(100));

        assert!(run_gc(&f.storage, &cfg(100, false)).is_err());
        // Aborting before the chunk sweep is the safe failure mode.
        assert!(chunk_exists(&f, 5, &tag(100, 0), &ckpt(100)));
    }

    #[test]
    fn post_pitr_lsn_regression_skips_db() {
        let f = fixture();
        let t = tag(100, 0);
        // Unfinished post-PITR prune: stale old-timeline manifests at high
        // LSNs survive next to live new-timeline manifests at low LSNs.
        // Sorted by (timeline, lsn), the earliest is stale — a poisoned
        // watermark would delete the live new-timeline chunks below via
        // R1 and R2.
        put_manifest(&f, 5, ckpt_tl(1, 800), &[(t, cref_tl(5, 1, 700))]);
        put_manifest(&f, 5, ckpt_tl(1, 900), &[(t, cref_tl(5, 1, 800))]);
        put_manifest(&f, 5, ckpt_tl(2, 100), &[(t, cref_tl(5, 2, 50))]);
        put_manifest(&f, 5, ckpt_tl(2, 200), &[(t, cref_tl(5, 2, 90))]);
        put_chunk(&f, 5, &t, &ckpt_tl(2, 50)); // live, pinned by the tl-2 watermark
        put_chunk(&f, 5, &t, &ckpt_tl(2, 90));
        put_chunk(&f, 5, &t, &ckpt_tl(2, 150)); // live in-flight
        put_chunk(&f, 5, &t, &ckpt_tl(1, 700)); // stale old-timeline garbage

        // window 1 would trim 2 of 4 manifests if the db weren't skipped.
        let report = run_gc(&f.storage, &cfg(1, false)).unwrap();

        assert_eq!(report.skipped_dbs.len(), 1);
        assert_eq!(report.skipped_dbs[0].db_id, 5);
        assert!(report.skipped_dbs[0].reason.contains("post-PITR"));
        assert_eq!(report.manifests_trimmed, 0);
        assert_eq!(report.chunks_deleted, 0);
        assert_eq!(report.chunks_kept, 4);
        assert_eq!(db_report(&report, 5).watermark, None);
        for c in [
            ckpt_tl(2, 50),
            ckpt_tl(2, 90),
            ckpt_tl(2, 150),
            ckpt_tl(1, 700),
        ] {
            assert!(chunk_exists(&f, 5, &t, &c));
        }
        for c in [
            ckpt_tl(1, 800),
            ckpt_tl(1, 900),
            ckpt_tl(2, 100),
            ckpt_tl(2, 200),
        ] {
            assert!(manifest_exists(&f, 5, c));
        }
    }

    #[test]
    fn monotone_timeline_switch_still_collects() {
        let f = fixture();
        let t = tag(100, 0);
        let u = tag(200, 0);
        // Branch-style timeline switch: the new timeline's LSNs continue past
        // the fork point, so the sorted manifest list is non-decreasing and
        // the db is NOT regressed.
        put_manifest(&f, 5, ckpt_tl(1, 300), &[(t, cref_tl(5, 1, 250))]);
        put_manifest(&f, 5, ckpt_tl(1, 500), &[(t, cref_tl(5, 1, 450))]);
        put_manifest(&f, 5, ckpt_tl(2, 600), &[(t, cref_tl(5, 2, 550))]);
        put_chunk(&f, 5, &t, &ckpt_tl(1, 100)); // superseded → R1 delete
        put_chunk(&f, 5, &t, &ckpt_tl(1, 250)); // below post-trim pin → R1 delete
        put_chunk(&f, 5, &t, &ckpt_tl(1, 450)); // pinned by the watermark → kept
        put_chunk(&f, 5, &u, &ckpt_tl(1, 400)); // unreferenced ≤ watermark → R2 delete
        put_chunk(&f, 5, &u, &ckpt_tl(2, 550)); // in-flight on tl 2 → kept

        // window 1 → keep (1,500) and (2,600); watermark (1,500) pins t@450.
        let report = run_gc(&f.storage, &cfg(1, false)).unwrap();

        assert!(report.skipped_dbs.is_empty());
        assert_eq!(report.manifests_trimmed, 1);
        assert!(!manifest_exists(&f, 5, ckpt_tl(1, 300)));
        assert_eq!(db_report(&report, 5).watermark, Some(ckpt_tl(1, 500)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 100)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 250)));
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(1, 450)));
        assert!(!chunk_exists(&f, 5, &u, &ckpt_tl(1, 400)));
        assert!(chunk_exists(&f, 5, &u, &ckpt_tl(2, 550)));
        let db = db_report(&report, 5);
        assert_eq!(db.chunks_deleted, 3);
        assert_eq!(db.chunks_kept, 2);
    }

    #[test]
    fn cross_timeline_versions_order_timeline_first() {
        let f = fixture();
        let t = tag(100, 0);
        // Monotone (healthy) db: watermark pins t@(1,450). A chunk object at
        // (2,150) — a lower LSN on a higher timeline — is NEWER under the
        // (timeline, lsn) order and must be kept; a bare-LSN comparison
        // (150 < 450) would delete it. Such a key can't arise from this db's
        // own writes (its tl-2 LSNs start above 500), but the sweep compares
        // keys as found, and post-PITR relfilenode reuse makes cross-timeline
        // tag collisions realistic once the regression guard is lifted.
        put_manifest(&f, 5, ckpt_tl(1, 500), &[(t, cref_tl(5, 1, 450))]);
        put_manifest(&f, 5, ckpt_tl(2, 600), &[(t, cref_tl(5, 1, 450))]);
        put_chunk(&f, 5, &t, &ckpt_tl(2, 150));
        put_chunk(&f, 5, &t, &ckpt_tl(1, 100)); // genuinely old: (1,100) < (1,450)

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(2, 150)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 100)));
        assert_eq!(db_report(&report, 5).chunks_deleted, 1);
    }

    #[test]
    fn regressed_db_still_pins_foreign_chunks_it_reads() {
        let f = fixture();
        let t = tag(100, 0);
        // db 5 is regressed (unfinished post-PITR prune) and a branch of
        // db 6: its live tl-2 manifest pins db-6-owned chunk t@(1,300), its
        // stale tl-1 manifest pins t@(1,800). Without those pins in the min-map, db 6's
        // own watermark (pinning t@(1,450)) would let R1 delete t@(1,300)
        // while db 5 still reads it.
        put_manifest(&f, 5, ckpt_tl(1, 900), &[(t, cref_tl(6, 1, 800))]);
        put_manifest(&f, 5, ckpt_tl(2, 100), &[(t, cref_tl(6, 1, 300))]);
        put_manifest(&f, 6, ckpt_tl(1, 500), &[(t, cref_tl(6, 1, 450))]);
        put_chunk(&f, 6, &t, &ckpt_tl(1, 100)); // below every pin → R1 delete
        put_chunk(&f, 6, &t, &ckpt_tl(1, 300)); // pinned by regressed db 5 → kept
        put_chunk(&f, 6, &t, &ckpt_tl(1, 450)); // pinned by db 6 itself → kept

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert_eq!(report.skipped_dbs.len(), 1);
        assert!(!chunk_exists(&f, 6, &t, &ckpt_tl(1, 100)));
        assert!(chunk_exists(&f, 6, &t, &ckpt_tl(1, 300)));
        assert!(chunk_exists(&f, 6, &t, &ckpt_tl(1, 450)));
        assert_eq!(db_report(&report, 6).chunks_deleted, 1);
    }

    #[test]
    fn huge_window_keeps_everything() {
        let f = fixture();
        for lsn in [100, 200, 300] {
            put_manifest(&f, 5, ckpt(lsn), &[]);
        }

        // u64::MAX must saturate to "keep all", never overflow into a trim.
        let report = run_gc(&f.storage, &cfg(u64::MAX, false)).unwrap();

        assert_eq!(report.manifests_trimmed, 0);
        assert_eq!(db_report(&report, 5).watermark, Some(ckpt(100)));
        for lsn in [100, 200, 300] {
            assert!(manifest_exists(&f, 5, ckpt(lsn)));
        }
    }

    #[test]
    fn healthy_db_referencing_regressed_db_chunks_is_safe() {
        let f = fixture();
        let t = tag(100, 0);
        let u = tag(200, 0);
        // db 5 is post-PITR regressed; db 6 is a healthy branch seeded from
        // db 5 before the PITR, so its watermark pins db-5-owned chunk t@800 —
        // higher than db 5's live version t@50. Without the regressed-owner
        // skip, R1 would delete db 5's live chunk.
        put_manifest(&f, 5, ckpt_tl(1, 900), &[(t, cref_tl(5, 1, 800))]);
        put_manifest(&f, 5, ckpt_tl(2, 100), &[(t, cref_tl(5, 2, 50))]);
        put_manifest(&f, 6, ckpt(100), &[(t, cref_tl(5, 1, 800))]);
        put_chunk(&f, 5, &t, &ckpt_tl(2, 50)); // live in regressed db 5 → kept
        put_chunk(&f, 5, &t, &ckpt_tl(1, 800)); // pinned by db 6, but db 5 fully skipped
        put_chunk(&f, 6, &u, &ckpt(50)); // db 6 is healthy: R2 deletes this

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert_eq!(report.skipped_dbs.len(), 1);
        assert_eq!(report.skipped_dbs[0].db_id, 5);
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(2, 50)));
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(1, 800)));
        assert!(!chunk_exists(&f, 6, &u, &ckpt(50)));
        assert_eq!(db_report(&report, 6).chunks_deleted, 1);
    }
}
