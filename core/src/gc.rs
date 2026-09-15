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
//! - Databases with zero manifests (e.g. a branch mid-restore) are skipped
//!   — unless marked deleted (see below).
//! - All deletes tolerate `is_not_found` (idempotent, re-runnable), and a
//!   stale watermark only ever deletes *less*, so concurrent
//!   GC/compaction/branch/PITR races are safe.
//! - A watermark manifest that cannot be decoded aborts the run: sweeping on
//!   a partial map could collect a version that manifest pins lower.
//!
//! Known v1 limitation: superseded versions *above* the watermark (chunk
//! rewritten between manifests, crash garbage newer than the watermark) are
//! never collected — the watermark scheme trades that for safety. Sealed WAL
//! and `backup/` tarballs of LIVE dbs are out of scope (deleted dbs are
//! reclaimed wholesale — see below).
//!
//! # Post-PITR regression: degraded sweep
//!
//! `tiko_pitr recover` restarts a db at a LOWER LSN on a NEW timeline and
//! prunes every base manifest above the recovery target (fatal-with-retry,
//! and re-drivable afterwards via `tiko_pitr prune`), so a recovered db's
//! sorted `bases/` list stays monotone non-decreasing and the watermark
//! logic above applies unchanged.
//!
//! When a db is STILL found regressed — the prune was interrupted (recover
//! killed between promotion and prune) and never re-driven — GC does not
//! skip it. Stale high-LSN old-timeline manifests sort ahead of the live
//! low-LSN new-timeline ones (`bases/` keys order by `(timeline, lsn)`), so
//! the single-earliest watermark would be stale and poison the min-map (R1
//! deleting chunks the live history still references — an inherited
//! pre-fork chunk (1,30) vs a stale pin (1,600) loses under ANY version
//! ordering; the poison is WHICH manifest feeds the map, not how versions
//! compare). Instead the db runs DEGRADED:
//! - **no manifest trim** — the window rule sorts by `(timeline, lsn)` and
//!   would delete valid pre-branch ancestors before the stale entries.
//!   Manifest repair is `tiko_pitr prune`'s job ([`stale_manifests`]).
//! - **chunks are swept** against the earliest manifest of EACH timeline:
//!   pins are non-decreasing along a single timeline, so merging the
//!   per-timeline earliests yields exact per-tag minima, and the live
//!   timeline re-pins inherited low versions, dragging the merged floor
//!   back down to safety. The R2 horizon is the earliest manifest overall
//!   (always the min of the per-timeline set). Chunks referenced only by
//!   the stale manifests (the abandoned future's own data) stay pinned
//!   while the stale manifests exist.
//!
//! **Auto-repair** (default; `GcConfig::auto_repair`): instead of running
//! degraded, GC first deletes the stale manifests itself
//! ([`stale_manifests`]) and treats the db as healthy on the now-monotone
//! list. That is strictly better than the degraded sweep: the stale
//! manifests a new recovery could wrongly anchor on are gone, the
//! post-repair watermark sits LOWER than the degraded horizon (so R2
//! deletes less), and the abandoned-future chunks the stale manifests used
//! to pin become collectable. A repair delete failure falls back to the
//! degraded sweep for that db (a partially repaired list may still be
//! regressed); `tiko_pitr prune` remains the manual repair path. Branches
//! never regress: their LSNs continue past the fork point, monotone.
//!
//! # Deleted databases
//!
//! The control plane retires a database by writing `status: "deleted"` into
//! its `db_meta.json` (permanent, no undo; GC never writes the marker, it
//! only reclaims). A deleted db skips trim/watermark/decode entirely and is
//! reclaimed in one pass, in this order:
//!
//! 1. **Chunk sweep** — a chunk under a deleted namespace is kept iff its
//!    exact `(db_id, tag, version)` is pinned by a LIVE db's decoded
//!    watermark manifest (`pins_into_deleted`), else deleted. Deleted dbs
//!    are never decoded into the min-map: `ChunkRef.db_id` names the
//!    original writer, so every live descendant pins the owner directly and
//!    the deleted db's own pins are redundant. There is no watermark horizon
//!    either — a deleted db has no in-flight writes — so the v1 limitation
//!    above does not apply and above-watermark garbage drains too.
//! 2. **Family purge** — `bases/`, `timeline/`, `wal/`, `backup/` objects
//!    are deleted wholesale. `chunks/` is only ever removed by the pin-set
//!    sweep, never by prefix.
//! 3. **Marker last** — `db_meta.json` is deleted only when nothing else
//!    remains under the namespace: chunks still pinned by live branches,
//!    unknown-family keys, or a delete failure all keep it (with a warning),
//!    so an interrupted pass resumes idempotently on the next run. A
//!    namespace still serving live branches therefore drains gradually over
//!    successive passes as their watermarks advance past inherited refs.
//!
//! A `db_meta.json` that is missing, corrupt, or lacks a `status` field is
//! treated as live — a marker must never be imagined.
//!
//! **Control-plane contract** (also on `DbMetaInner`, the schema owner):
//! the marker is permanent once written, and it must NOT be written while
//! (a) a `tiko_branch restore` FROM this db is in flight — a zero-manifest
//! branch mid-restore contributes no pins, so the sweep would reclaim
//! parent chunks the branch is about to read — or (b) a PITR recovery of
//! this db is in flight. GC cannot see either race; sequencing those
//! operations is the control plane's duty.
//!
//! Dry-run simulates successful deletes: every deletion count in the report
//! (the marker included) assumes no delete fails, so an `--execute` run
//! that hits a delete failure may reclaim less than the dry run reported —
//! including keeping a marker the dry run counted as deleted.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use pgsys::lsn::Lsn;
use pgsys::timeline_id::TimelineId;
use serde::Serialize;

use crate::chunk::ChunkTag;
use crate::db::{DbNamespace, db_meta_is_deleted, parse_chunk_key};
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
    /// Delete stale manifests from post-PITR regressed dbs up front
    /// ([`stale_manifests`]) and treat them as healthy, instead of running
    /// them in degraded mode. A repair delete failure falls back to degraded
    /// mode for that db.
    pub auto_repair: bool,
}

/// How a database participated in the pass (see module docs).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum GcDbMode {
    /// Monotone manifest list: normal trim + single-watermark sweep.
    #[default]
    Healthy,
    /// LSN regression across timelines (interrupted post-PITR prune): no
    /// manifest trim; chunks swept against per-timeline watermarks.
    Degraded,
    /// `db_meta.json` carries `status: "deleted"` (control-plane written,
    /// permanent): no trim/watermark/decode — chunks swept against the
    /// exact live-pin set, other key families purged, marker deleted last.
    Deleted,
}

/// Per-database outcome folded into [`GcReport::dbs`].
#[derive(Debug, Default, Serialize)]
pub struct DbGcReport {
    pub db_id: u64,
    pub mode: GcDbMode,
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
    /// Stale manifests deleted by auto-repair (or that would be, when
    /// `dry_run`).
    pub manifests_repaired: u64,
    pub chunks_scanned: u64,
    /// Chunk objects deleted (or that would be deleted, when `dry_run`).
    pub chunks_deleted: u64,
    pub chunks_kept: u64,
    /// Non-chunk, non-manifest objects deleted under a deleted db's
    /// namespace (timeline segments, WAL objects, backups, the
    /// `db_meta.json` marker itself); zero for live dbs. Dry-run simulates
    /// successful deletes: a real run that hits a delete failure may delete
    /// fewer and keep the marker.
    pub objects_deleted: u64,
}

/// A database found post-PITR regressed at pass start (see module docs):
/// either auto-repaired and then treated as healthy, or run in degraded
/// mode (auto-repair disabled, or a repair delete failed).
#[derive(Debug, Serialize)]
pub struct DegradedDb {
    pub db_id: u64,
    pub reason: &'static str,
    /// True when auto-repair deleted this db's stale manifests this pass.
    pub repaired: bool,
}

/// Degraded-mode reason for post-PITR regressed databases (see module docs).
const DEGRADED_REASON_LSN_REGRESSION: &str = "LSN regression across timelines (interrupted post-PITR prune); chunks swept, manifests not \
     trimmed — run `tiko_pitr prune` to repair";

/// Outcome of one [`run_gc`] pass. Deletion counters reflect what an
/// `--execute` run did (or what a dry run *would* do).
#[derive(Debug, Default, Serialize)]
pub struct GcReport {
    pub org_id: u64,
    pub window: u64,
    pub dry_run: bool,
    pub dbs: Vec<DbGcReport>,
    /// Databases found regressed (post-PITR LSN regression) at pass start:
    /// auto-repaired when enabled, otherwise swept in degraded mode.
    pub degraded_dbs: Vec<DegradedDb>,
    pub manifests_trimmed: u64,
    /// Stale manifests deleted by auto-repair (or that would be, when
    /// `dry_run`).
    pub manifests_repaired: u64,
    pub chunks_scanned: u64,
    pub chunks_deleted: u64,
    pub chunks_kept: u64,
    /// Non-chunk objects purged from deleted dbs' namespaces (timeline
    /// segments, WAL, backups, `db_meta.json` markers).
    pub objects_deleted: u64,
    /// Non-fatal anomalies: unparseable keys kept, individual delete failures.
    pub warnings: Vec<String>,
}

/// True when a db's sorted base-manifest checkpoints are not non-decreasing
/// in LSN — the signature of an interrupted post-PITR prune (see module
/// docs). Within one timeline manifest LSNs strictly increase (unique keys),
/// so any drop straddles a timeline boundary.
pub fn is_regressed(ckpts: &[Checkpoint]) -> bool {
    ckpts.windows(2).any(|w| w[1].lsn < w[0].lsn)
}

/// The base manifests whose deletion restores a monotone list: every manifest
/// whose LSN exceeds the earliest manifest of the next timeline present.
/// Recover's prune deletes everything above the recovery target, and the next
/// timeline's earliest manifest sits at or after that target, so this is a
/// conservative subset — valid pre-branch ancestors are never deleted.
/// Stateless and idempotent; used both by GC auto-repair and by
/// `tiko_pitr prune` to re-drive an interrupted post-recover prune.
/// Empty iff the list is not regressed.
pub fn stale_manifests(ckpts: &[Checkpoint]) -> Vec<Checkpoint> {
    let mut earliest_per_tl: BTreeMap<TimelineId, Lsn> = BTreeMap::new();
    for c in ckpts {
        earliest_per_tl.entry(c.timeline_id).or_insert(c.lsn);
    }
    let tls: Vec<(TimelineId, Lsn)> = earliest_per_tl.into_iter().collect();
    ckpts
        .iter()
        .filter(|c| {
            tls.iter()
                .position(|(t, _)| *t == c.timeline_id)
                .and_then(|i| tls.get(i + 1))
                .is_some_and(|(_, next_earliest)| c.lsn > *next_earliest)
        })
        .copied()
        .collect()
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

    // ── Deleted-db detection ────────────────────────────────────────────
    // The control plane marks a db deleted by writing status="deleted" into
    // db_meta.json (permanent; GC never writes the marker). A missing or
    // corrupt marker is live: deletion must never be imagined.
    let mut deleted_dbs: HashSet<u64> = HashSet::new();
    for &db_id in &db_ids {
        let key = DbNamespace::new(cfg.org_id, db_id).db_meta();
        match storage.get(&key) {
            Ok(bytes) => match db_meta_is_deleted(&bytes) {
                Some(true) => {
                    deleted_dbs.insert(db_id);
                }
                Some(false) => {}
                None => report.warnings.push(format!(
                    "db {db_id}: unparseable db_meta.json; treated as live"
                )),
            },
            Err(e) if e.is_not_found() => {}
            Err(e) => report.warnings.push(format!(
                "db {db_id}: failed to read db_meta.json ({e}); treated as live"
            )),
        }
    }

    // ── Manifest trim + watermark selection ─────────────────────────────
    let mut watermarks: HashMap<u64, Checkpoint> = HashMap::new();
    // Manifests to decode into the min-map, per db: the single watermark for
    // healthy dbs, the earliest manifest of each timeline for degraded ones.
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

        // Deleted db (see module docs): reclaimed wholesale — no regression
        // check, no trim, no watermark, no decode. Chunks are swept against
        // the exact live-pin set in the sweep below; the remaining key
        // families and the marker are purged after it.
        if deleted_dbs.contains(&db_id) {
            db.mode = GcDbMode::Deleted;
            dbs.insert(db_id, db);
            continue;
        }

        // Post-PITR regression (see module docs): recover's manifest prune
        // was interrupted and never re-driven. With auto-repair, delete the
        // stale old-timeline manifests up front (`stale_manifests` — a
        // conservative subset of recover's prune) and fall through to the
        // healthy path on the now-monotone list: safer than the degraded
        // sweep, because repair removes the stale manifests a new recovery
        // could wrongly anchor on, and the post-repair watermark sits LOWER
        // than the degraded horizon, so R2 deletes strictly less. Any repair
        // delete failure leaves the db in degraded mode (a partially
        // repaired list may still be regressed). Degraded mode: no trim (the
        // window rule sorts by (timeline, lsn) and would delete valid
        // pre-branch ancestors before the stale entries; full repair is then
        // `tiko_pitr prune`'s job), but sweep chunks against the earliest
        // manifest of EACH timeline: pins are non-decreasing along one
        // timeline, so the merged per-timeline earliests give exact per-tag
        // minima, and the live timeline re-pins inherited low versions that
        // a stale single-earliest watermark would let R1 delete. The R2
        // horizon is the earliest manifest overall (the min of the set).
        if is_regressed(&ckpts) {
            let stale = stale_manifests(&ckpts);
            let mut repaired = cfg.auto_repair;
            // Manifests gone from storage (deleted by us or already absent) —
            // removed from the list either way so the sweep never reads them.
            let mut deleted: HashSet<Checkpoint> = HashSet::new();
            // Manifests actually deleted by this pass (`is_not_found` ones
            // were removed by someone else and don't count as repaired).
            let mut removed = 0u64;
            if cfg.auto_repair {
                for ckpt in &stale {
                    if cfg.dry_run {
                        deleted.insert(*ckpt);
                        removed += 1;
                        continue;
                    }
                    match storage.delete(&ns.base_manifest(ckpt)) {
                        Ok(()) => {
                            deleted.insert(*ckpt);
                            removed += 1;
                        }
                        Err(e) if e.is_not_found() => {
                            deleted.insert(*ckpt);
                        }
                        Err(e) => {
                            report.warnings.push(format!(
                                "db {db_id}: failed to auto-repair manifest {ckpt}: {e}"
                            ));
                            repaired = false;
                        }
                    }
                }
            }
            report.degraded_dbs.push(DegradedDb {
                db_id,
                reason: DEGRADED_REASON_LSN_REGRESSION,
                repaired,
            });
            if repaired {
                db.manifests_repaired = removed;
                report.manifests_repaired += db.manifests_repaired;
                ckpts.retain(|c| !deleted.contains(c));
            } else {
                // Drop the deletes that actually succeeded (or were already
                // gone) so the degraded sweep only reads manifests that
                // physically remain on storage.
                ckpts.retain(|c| !deleted.contains(c));
                db.mode = GcDbMode::Degraded;
                if let Some(wm) = ckpts.first() {
                    db.watermark = Some(*wm);
                    watermarks.insert(db_id, *wm);
                }
                let mut earliest_per_tl: BTreeMap<TimelineId, Checkpoint> = BTreeMap::new();
                for c in &ckpts {
                    earliest_per_tl.entry(c.timeline_id).or_insert(*c);
                }
                decode_sets.insert(db_id, earliest_per_tl.into_values().collect());
                dbs.insert(db_id, db);
                continue;
            }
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
    // Exact chunk versions that LIVE dbs pin inside deleted namespaces —
    // the only chunks surviving a deleted db's sweep. Deleted dbs are never
    // decoded themselves: their pins are redundant because ChunkRef.db_id
    // names the original writer, so live descendants pin the owner directly.
    let mut pins_into_deleted: HashSet<(u64, ChunkTag, Checkpoint)> = HashSet::new();
    for (db_id, db) in dbs.iter_mut() {
        let Some(manifest_ckpts) = decode_sets.get(db_id) else {
            continue;
        };
        let ns = DbNamespace::new(cfg.org_id, *db_id);
        let mut foreign = HashSet::new();
        for wm in manifest_ckpts {
            let bytes = storage.get(&ns.base_manifest(wm))?;
            let manifest = Manifest::from_bytes(&bytes, &tmp.path().join(format!("{db_id}-{wm}")))?;
            for (tag, cref) in manifest.read_all_entries()? {
                let version = Checkpoint::new(TimelineId::new(cref.timeline_id), cref.lsn);
                if deleted_dbs.contains(&cref.db_id) {
                    pins_into_deleted.insert((cref.db_id, tag, version));
                } else {
                    min_versions
                        .entry((cref.db_id, tag))
                        .and_modify(|v| *v = (*v).min(version))
                        .or_insert(version);
                }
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
            report
                .warnings
                .push(format!("unparseable chunk key kept: {key}"));
            report.chunks_kept += 1;
            // Per-db attribution matters for deleted dbs: a kept key blocks
            // their marker deletion.
            if let Some(db) = key
                .split('/')
                .nth(1)
                .and_then(|id| id.parse::<u64>().ok())
                .and_then(|id| dbs.get_mut(&id))
            {
                db.chunks_kept += 1;
            }
            continue;
        };
        if let Some(db) = dbs.get_mut(&parts.db_id) {
            db.chunks_scanned += 1;
        }

        let version = Checkpoint::new(parts.timeline_id, parts.lsn);
        let delete = if deleted_dbs.contains(&parts.db_id) {
            // Deleted db: keep only exact versions a live watermark pins —
            // there is no in-flight work, so no watermark horizon applies.
            !pins_into_deleted.contains(&(parts.db_id, parts.tag, version))
        } else {
            match min_versions.get(&(parts.db_id, parts.tag)) {
                // R1: superseded below the minimum version any watermark pins.
                Some(min) => version < *min,
                // R2: unreferenced at/below the owning db's watermark checkpoint.
                None => watermarks
                    .get(&parts.db_id)
                    .is_some_and(|wm| version <= *wm),
            }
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

    // ── Deleted-db purge: non-chunk families, then the marker ───────────
    // Driven by the pass-start listing — nothing writes to a deleted
    // namespace. The marker is deleted strictly last and only when the
    // namespace would be empty, so an interrupted pass resumes on the next
    // run; a namespace still serving live branches drains gradually as
    // their watermarks advance past inherited refs.
    for &db_id in &deleted_dbs {
        let ns = DbNamespace::new(cfg.org_id, db_id);
        let prefix = format!("{ns}/");
        let marker = ns.db_meta();
        let mut failed = false;
        let mut unknown = 0u64;
        let mut first_unknown: Option<&str> = None;
        let mut manifests = 0u64;
        let mut objects = 0u64;
        for key in keys
            .iter()
            .filter(|k| k.starts_with(&prefix) && **k != marker)
        {
            let family = key[prefix.len()..].split('/').next().unwrap_or("");
            match family {
                // Chunks are only ever removed by the pin-set sweep above.
                "chunks" => {}
                "bases" | "timeline" | "wal" | "backup" => {
                    let mut gone = true;
                    if !cfg.dry_run {
                        match storage.delete(key) {
                            Ok(()) => {}
                            Err(e) if e.is_not_found() => {}
                            Err(e) => {
                                report.warnings.push(format!("failed to delete {key}: {e}"));
                                gone = false;
                            }
                        }
                    }
                    if gone {
                        if family == "bases" {
                            manifests += 1;
                        } else {
                            objects += 1;
                        }
                    } else {
                        failed = true;
                    }
                }
                _ => {
                    unknown += 1;
                    if first_unknown.is_none() {
                        first_unknown = Some(key);
                    }
                }
            }
        }
        // Aggregated per db, not per key: unknown keys block the marker
        // forever, so a per-key warning would flood every pass.
        if let Some(first) = first_unknown {
            report.warnings.push(format!(
                "db {db_id}: {unknown} unknown key(s) kept, blocking marker deletion \
                 (e.g. {first}); manual cleanup required"
            ));
        }
        let db = dbs.get_mut(&db_id).expect("deleted db has a report entry");
        db.manifests_trimmed += manifests;
        db.objects_deleted += objects;
        report.manifests_trimmed += manifests;
        report.objects_deleted += objects;
        // Marker last, only when nothing else remains: live-pinned or
        // unparseable chunks (chunks_kept), unknown keys, failed deletes.
        if !failed && unknown == 0 && db.chunks_kept == 0 {
            let mut gone = true;
            if !cfg.dry_run {
                match storage.delete(&marker) {
                    Ok(()) => {}
                    Err(e) if e.is_not_found() => {}
                    Err(e) => {
                        report
                            .warnings
                            .push(format!("failed to delete {marker}: {e}"));
                        gone = false;
                    }
                }
            }
            if gone {
                db.objects_deleted += 1;
                report.objects_deleted += 1;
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
        Fixture { _dir: dir, storage }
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
            auto_repair: false,
        }
    }

    fn cfg_repair(window: u64, dry_run: bool) -> GcConfig {
        GcConfig {
            auto_repair: true,
            ..cfg(window, dry_run)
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
    fn post_pitr_regression_runs_degraded_sweep() {
        let f = fixture();
        let t = tag(100, 0);
        let u = tag(200, 0);
        // Interrupted post-PITR prune: stale old-timeline manifests at high
        // LSNs survive next to live new-timeline manifests at low LSNs. The
        // db runs degraded: no trim, sweep against the per-timeline earliests
        // (1,800) and (2,100) — map min for t = min((1,700), (2,50)) =
        // (1,700), R2 horizon = earliest manifest overall = (1,800).
        put_manifest(&f, 5, ckpt_tl(1, 800), &[(t, cref_tl(5, 1, 700))]);
        put_manifest(&f, 5, ckpt_tl(1, 900), &[(t, cref_tl(5, 1, 800))]);
        put_manifest(&f, 5, ckpt_tl(2, 100), &[(t, cref_tl(5, 2, 50))]);
        put_manifest(&f, 5, ckpt_tl(2, 200), &[(t, cref_tl(5, 2, 90))]);
        put_chunk(&f, 5, &t, &ckpt_tl(2, 50)); // live, pinned by the tl-2 earliest
        put_chunk(&f, 5, &t, &ckpt_tl(2, 90)); // above merged min → kept
        put_chunk(&f, 5, &t, &ckpt_tl(2, 150)); // live in-flight (> horizon) → kept
        put_chunk(&f, 5, &t, &ckpt_tl(1, 700)); // pinned only by a stale manifest → kept
        put_chunk(&f, 5, &t, &ckpt_tl(1, 600)); // abandoned-future garbage → R1 delete
        put_chunk(&f, 5, &u, &ckpt_tl(1, 750)); // unreferenced ≤ horizon → R2 delete
        put_chunk(&f, 5, &u, &ckpt_tl(2, 150)); // unreferenced but > horizon → kept

        // window 1 would trim 2 of 4 manifests if the db weren't degraded.
        let report = run_gc(&f.storage, &cfg(1, false)).unwrap();

        assert_eq!(report.degraded_dbs.len(), 1);
        assert_eq!(report.degraded_dbs[0].db_id, 5);
        assert!(report.degraded_dbs[0].reason.contains("post-PITR"));
        assert_eq!(report.manifests_trimmed, 0);
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Degraded);
        assert_eq!(db.watermark, Some(ckpt_tl(1, 800)));
        assert_eq!(db.chunks_deleted, 2);
        assert_eq!(db.chunks_kept, 5);
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 600)));
        assert!(!chunk_exists(&f, 5, &u, &ckpt_tl(1, 750)));
        for c in [
            ckpt_tl(2, 50),
            ckpt_tl(2, 90),
            ckpt_tl(2, 150),
            ckpt_tl(1, 700),
        ] {
            assert!(chunk_exists(&f, 5, &t, &c));
        }
        assert!(chunk_exists(&f, 5, &u, &ckpt_tl(2, 150)));
        for c in [
            ckpt_tl(1, 800),
            ckpt_tl(1, 900),
            ckpt_tl(2, 100),
            ckpt_tl(2, 200),
        ] {
            assert!(manifest_exists(&f, 5, c));
        }
    }

    /// Delete failures can be injected per key (auto-repair fallback test).
    struct FlakyStorage<'a> {
        inner: &'a Storage,
        fail_deletes: HashSet<String>,
    }

    impl ObjectStorage for FlakyStorage<'_> {
        fn put(&self, key: &str, data: &[u8]) -> Result<()> {
            self.inner.put(key, data)
        }
        fn get(&self, key: &str) -> Result<Vec<u8>> {
            self.inner.get(key)
        }
        fn delete(&self, key: &str) -> Result<()> {
            if self.fail_deletes.contains(key) {
                return Err(Error::other(format!("injected delete failure: {key}")));
            }
            self.inner.delete(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
    }

    /// Deletes succeed physically but report NotFound (as if a concurrent
    /// deleter got there first).
    struct VanishStorage<'a> {
        inner: &'a Storage,
        vanish_deletes: HashSet<String>,
    }

    impl ObjectStorage for VanishStorage<'_> {
        fn put(&self, key: &str, data: &[u8]) -> Result<()> {
            self.inner.put(key, data)
        }
        fn get(&self, key: &str) -> Result<Vec<u8>> {
            self.inner.get(key)
        }
        fn delete(&self, key: &str) -> Result<()> {
            if self.vanish_deletes.contains(key) {
                let _ = self.inner.delete(key);
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("vanished: {key}"),
                )));
            }
            self.inner.delete(key)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
    }

    fn regressed_fixture(f: &Fixture) -> (ChunkTag, ChunkTag) {
        let t = tag(100, 0);
        let u = tag(200, 0);
        put_manifest(f, 5, ckpt_tl(1, 800), &[(t, cref_tl(5, 1, 700))]);
        put_manifest(f, 5, ckpt_tl(1, 900), &[(t, cref_tl(5, 1, 800))]);
        put_manifest(f, 5, ckpt_tl(2, 100), &[(t, cref_tl(5, 2, 50))]);
        put_manifest(f, 5, ckpt_tl(2, 200), &[(t, cref_tl(5, 2, 90))]);
        put_chunk(f, 5, &t, &ckpt_tl(2, 50));
        put_chunk(f, 5, &t, &ckpt_tl(2, 90));
        put_chunk(f, 5, &t, &ckpt_tl(2, 150));
        put_chunk(f, 5, &t, &ckpt_tl(1, 700));
        put_chunk(f, 5, &t, &ckpt_tl(1, 600));
        put_chunk(f, 5, &u, &ckpt_tl(1, 750));
        put_chunk(f, 5, &u, &ckpt_tl(2, 150));
        (t, u)
    }

    #[test]
    fn auto_repair_restores_health_and_sweeps_normally() {
        let f = fixture();
        let (t, u) = regressed_fixture(&f);

        // Repair deletes the stale (1,800)/(1,900), leaving monotone
        // (2,100)/(2,200): healthy path, watermark (2,100) pins t@(2,50).
        // The abandoned-future chunks the stale manifests pinned become
        // collectable: t@(1,700)/t@(1,600) fall below the map min, u@(1,750)
        // is unreferenced at/below the watermark.
        let report = run_gc(&f.storage, &cfg_repair(1, false)).unwrap();

        assert_eq!(report.degraded_dbs.len(), 1);
        assert!(report.degraded_dbs[0].repaired);
        assert_eq!(report.manifests_repaired, 2);
        assert!(!manifest_exists(&f, 5, ckpt_tl(1, 800)));
        assert!(!manifest_exists(&f, 5, ckpt_tl(1, 900)));
        assert!(manifest_exists(&f, 5, ckpt_tl(2, 100)));
        assert!(manifest_exists(&f, 5, ckpt_tl(2, 200)));
        assert_eq!(report.manifests_trimmed, 0); // 2 left, window 1 keeps 2
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Healthy);
        assert_eq!(db.watermark, Some(ckpt_tl(2, 100)));
        assert_eq!(db.manifests_repaired, 2);
        assert_eq!(db.chunks_deleted, 3);
        assert_eq!(db.chunks_kept, 4);
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 700)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 600)));
        assert!(!chunk_exists(&f, 5, &u, &ckpt_tl(1, 750)));
        for c in [ckpt_tl(2, 50), ckpt_tl(2, 90), ckpt_tl(2, 150)] {
            assert!(chunk_exists(&f, 5, &t, &c));
        }
        assert!(chunk_exists(&f, 5, &u, &ckpt_tl(2, 150)));
    }

    #[test]
    fn auto_repair_dry_run_simulates_without_deleting() {
        let f = fixture();
        let (t, u) = regressed_fixture(&f);

        let report = run_gc(&f.storage, &cfg_repair(1, true)).unwrap();

        assert!(report.degraded_dbs[0].repaired);
        assert_eq!(report.manifests_repaired, 2);
        assert_eq!(report.chunks_deleted, 3);
        // ...but nothing was actually deleted.
        for c in [
            ckpt_tl(1, 800),
            ckpt_tl(1, 900),
            ckpt_tl(2, 100),
            ckpt_tl(2, 200),
        ] {
            assert!(manifest_exists(&f, 5, c));
        }
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(1, 600)));
        assert!(chunk_exists(&f, 5, &u, &ckpt_tl(1, 750)));
    }

    #[test]
    fn auto_repair_delete_failure_falls_back_to_degraded() {
        let f = fixture();
        let (t, u) = regressed_fixture(&f);
        let ns = DbNamespace::new(ORG, 5);
        let flaky = FlakyStorage {
            inner: &f.storage,
            fail_deletes: [
                ns.base_manifest(&ckpt_tl(1, 800)),
                ns.base_manifest(&ckpt_tl(1, 900)),
            ]
            .into_iter()
            .collect(),
        };

        let report = run_gc(&flaky, &cfg_repair(1, false)).unwrap();

        // A partially repaired list may still be regressed: degraded sweep,
        // stale manifests kept, warnings recorded.
        assert!(!report.degraded_dbs[0].repaired);
        assert_eq!(report.manifests_repaired, 0);
        assert_eq!(report.warnings.len(), 2);
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Degraded);
        assert_eq!(db.watermark, Some(ckpt_tl(1, 800)));
        assert_eq!(db.chunks_deleted, 2);
        assert!(manifest_exists(&f, 5, ckpt_tl(1, 800)));
        assert!(manifest_exists(&f, 5, ckpt_tl(1, 900)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 600)));
        assert!(!chunk_exists(&f, 5, &u, &ckpt_tl(1, 750)));
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(1, 700)));
    }

    #[test]
    fn auto_repair_partial_failure_sweeps_remaining_manifests() {
        let f = fixture();
        let (t, u) = regressed_fixture(&f);
        let ns = DbNamespace::new(ORG, 5);
        // Only the (1,900) delete fails; (1,800) is really gone. The degraded
        // sweep must read only what remains: watermark (1,900), per-timeline
        // earliests (1,900)/(2,100) — map min for t = (1,800), R2 horizon
        // (1,900). Without removing the succeeded delete from the list, the
        // decode of the deleted (1,800) would abort the run with NotFound.
        let flaky = FlakyStorage {
            inner: &f.storage,
            fail_deletes: [ns.base_manifest(&ckpt_tl(1, 900))].into_iter().collect(),
        };

        let report = run_gc(&flaky, &cfg_repair(1, false)).unwrap();

        assert!(!report.degraded_dbs[0].repaired);
        assert_eq!(report.manifests_repaired, 0);
        assert_eq!(report.warnings.len(), 1);
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Degraded);
        assert_eq!(db.watermark, Some(ckpt_tl(1, 900)));
        assert_eq!(db.chunks_deleted, 3);
        assert_eq!(db.chunks_kept, 4);
        assert!(!manifest_exists(&f, 5, ckpt_tl(1, 800)));
        assert!(manifest_exists(&f, 5, ckpt_tl(1, 900)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 600)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt_tl(1, 700)));
        assert!(!chunk_exists(&f, 5, &u, &ckpt_tl(1, 750)));
        for c in [ckpt_tl(2, 50), ckpt_tl(2, 90), ckpt_tl(2, 150)] {
            assert!(chunk_exists(&f, 5, &t, &c));
        }
        assert!(chunk_exists(&f, 5, &u, &ckpt_tl(2, 150)));
    }

    #[test]
    fn auto_repair_not_found_delete_counts_as_gone_not_repaired() {
        let f = fixture();
        let (t, _u) = regressed_fixture(&f);
        let ns = DbNamespace::new(ORG, 5);
        let vanish = VanishStorage {
            inner: &f.storage,
            vanish_deletes: [
                ns.base_manifest(&ckpt_tl(1, 800)),
                ns.base_manifest(&ckpt_tl(1, 900)),
            ]
            .into_iter()
            .collect(),
        };

        let report = run_gc(&vanish, &cfg_repair(1, false)).unwrap();

        // The manifests are physically gone, so the healthy path runs — but
        // is_not_found deletes were removed by someone else and don't count
        // as repaired.
        assert!(report.degraded_dbs[0].repaired);
        assert_eq!(report.manifests_repaired, 0);
        assert!(!manifest_exists(&f, 5, ckpt_tl(1, 800)));
        assert!(!manifest_exists(&f, 5, ckpt_tl(1, 900)));
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Healthy);
        assert_eq!(db.watermark, Some(ckpt_tl(2, 100)));
        assert_eq!(db.chunks_deleted, 3);
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(2, 50)));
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

        assert!(report.degraded_dbs.is_empty());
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
        // tag collisions realistic under the degraded sweep.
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

        assert_eq!(report.degraded_dbs.len(), 1);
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
        // higher than db 5's live version t@50. The merged per-timeline
        // watermarks keep db 5's sweep from deleting either.
        put_manifest(&f, 5, ckpt_tl(1, 900), &[(t, cref_tl(5, 1, 800))]);
        put_manifest(&f, 5, ckpt_tl(2, 100), &[(t, cref_tl(5, 2, 50))]);
        put_manifest(&f, 6, ckpt(100), &[(t, cref_tl(5, 1, 800))]);
        put_chunk(&f, 5, &t, &ckpt_tl(2, 50)); // live in regressed db 5 → kept
        put_chunk(&f, 5, &t, &ckpt_tl(1, 800)); // pinned by db 6 + db 5's stale manifest → kept
        put_chunk(&f, 6, &u, &ckpt(50)); // db 6 is healthy: R2 deletes this

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert_eq!(report.degraded_dbs.len(), 1);
        assert_eq!(report.degraded_dbs[0].db_id, 5);
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(2, 50)));
        assert!(chunk_exists(&f, 5, &t, &ckpt_tl(1, 800)));
        assert!(!chunk_exists(&f, 6, &u, &ckpt(50)));
        assert_eq!(db_report(&report, 6).chunks_deleted, 1);
    }

    #[test]
    fn stale_manifests_empty_when_monotone() {
        assert!(!is_regressed(&[]));
        assert!(stale_manifests(&[]).is_empty());
        let mono = [ckpt(100), ckpt(200), ckpt_tl(2, 300)];
        assert!(!is_regressed(&mono));
        assert!(stale_manifests(&mono).is_empty());
    }

    #[test]
    fn stale_manifests_marks_old_timeline_above_next_timeline() {
        let ckpts = [
            ckpt_tl(1, 100),
            ckpt_tl(1, 800),
            ckpt_tl(1, 900),
            ckpt_tl(2, 350),
            ckpt_tl(2, 500),
        ];
        assert!(is_regressed(&ckpts));
        assert_eq!(
            stale_manifests(&ckpts),
            vec![ckpt_tl(1, 800), ckpt_tl(1, 900)]
        );
    }

    #[test]
    fn stale_manifests_repair_restores_monotonicity() {
        // Two recoveries, both post-recover prunes interrupted.
        let ckpts = [
            ckpt_tl(1, 50),
            ckpt_tl(1, 800),
            ckpt_tl(2, 100),
            ckpt_tl(2, 900),
            ckpt_tl(3, 150),
        ];
        let stale: HashSet<_> = stale_manifests(&ckpts).into_iter().collect();
        assert_eq!(stale.len(), 2);
        let kept: Vec<_> = ckpts.into_iter().filter(|c| !stale.contains(c)).collect();
        assert!(!is_regressed(&kept));
        // The max (live) timeline's manifests are never marked stale.
        assert!(kept.contains(&ckpt_tl(3, 150)));
    }

    // ── Deleted databases ───────────────────────────────────────────────

    fn put_meta(f: &Fixture, db: u64, status: &str) {
        let ns = DbNamespace::new(ORG, db);
        let json = format!(r#"{{"status":"{status}"}}"#);
        f.storage.put(&ns.db_meta(), json.as_bytes()).unwrap();
    }

    fn put_key(f: &Fixture, key: &str) {
        f.storage.put(key, b"x").unwrap();
    }

    fn meta_exists(f: &Fixture, db: u64) -> bool {
        let ns = DbNamespace::new(ORG, db);
        f.storage.get(&ns.db_meta()).is_ok()
    }

    #[test]
    fn deleted_db_fully_drains() {
        let f = fixture();
        let t = tag(100, 0);
        put_manifest(&f, 5, ckpt(300), &[(t, cref(5, 250))]);
        put_chunk(&f, 5, &t, &ckpt(250));
        put_chunk(&f, 5, &t, &ckpt(100));
        put_key(
            &f,
            &format!("{ORG}/5/timeline/00000001-000000000000012C.segment"),
        );
        put_key(
            &f,
            &format!("{ORG}/5/wal/00000001/0000000100000000000000A1"),
        );
        put_key(
            &f,
            &format!("{ORG}/5/wal/00000001/0000000100000000000000A2.chunks/0000000000000000"),
        );
        put_key(&f, &format!("{ORG}/5/wal/00000002/00000002.history"));
        put_key(
            &f,
            &format!("{ORG}/5/backup/00000001/000000000000012C.tar.zst"),
        );
        put_key(
            &f,
            &format!("{ORG}/5/backup/00000001/000000000000012C.json"),
        );
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Deleted);
        assert_eq!(db.chunks_deleted, 2);
        assert_eq!(db.manifests_trimmed, 1);
        // timeline(1) + wal(3) + backup(2) + marker(1).
        assert_eq!(db.objects_deleted, 7);
        assert_eq!(report.objects_deleted, 7);
        let leftovers = f.storage.list_prefix(&format!("{ORG}/5/")).unwrap();
        assert!(leftovers.is_empty(), "leftover keys: {leftovers:?}");
    }

    #[test]
    fn deleted_db_shared_pins_keep_exact_live_versions() {
        let f = fixture();
        let t = tag(100, 0);
        // Deleted db 5's manifests pin t@200 and t@300; live branch 6 pins
        // exactly t@200 (inherited at the fork, never rewrote). Only t@200
        // may survive — a min-merge bump would either delete t@200 (if the
        // deleted db held the floor) or keep t@300 (above the floor).
        put_manifest(&f, 5, ckpt(400), &[(t, cref(5, 200))]);
        put_manifest(&f, 5, ckpt(500), &[(t, cref(5, 300))]);
        put_manifest(&f, 6, ckpt(450), &[(t, cref(5, 200))]);
        put_chunk(&f, 5, &t, &ckpt(100));
        put_chunk(&f, 5, &t, &ckpt(200));
        put_chunk(&f, 5, &t, &ckpt(250));
        put_chunk(&f, 5, &t, &ckpt(300));
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(chunk_exists(&f, 5, &t, &ckpt(200)));
        for c in [ckpt(100), ckpt(250), ckpt(300)] {
            assert!(!chunk_exists(&f, 5, &t, &c));
        }
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Deleted);
        assert_eq!(db.chunks_deleted, 3);
        assert_eq!(db.chunks_kept, 1);
        // Manifests purged, but the marker stays while a live-pinned chunk
        // remains under the namespace.
        assert!(!manifest_exists(&f, 5, ckpt(400)));
        assert!(!manifest_exists(&f, 5, ckpt(500)));
        assert!(meta_exists(&f, 5));
        assert_eq!(db_report(&report, 6).references, vec![5]);
    }

    #[test]
    fn deleted_db_reclaims_above_watermark_garbage() {
        let f = fixture();
        let t = tag(100, 0);
        // For a live db, t@600 (a post-watermark rewrite pinned only by a
        // newer manifest) would be kept by design; a deleted db has no
        // in-flight work, so it drains.
        put_manifest(&f, 5, ckpt(500), &[(t, cref(5, 450))]);
        put_chunk(&f, 5, &t, &ckpt(450));
        put_chunk(&f, 5, &t, &ckpt(600));
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(!chunk_exists(&f, 5, &t, &ckpt(450)));
        assert!(!chunk_exists(&f, 5, &t, &ckpt(600)));
        assert_eq!(db_report(&report, 5).chunks_deleted, 2);
        assert!(!meta_exists(&f, 5));
    }

    #[test]
    fn deleted_db_contributes_no_min_map_pins() {
        let f = fixture();
        let t = tag(100, 0);
        // Live parent 6 pins its own t@450. Deleted db 5's manifest pins the
        // parent's old t@300 — that must not hold it alive.
        put_manifest(&f, 6, ckpt(500), &[(t, cref(6, 450))]);
        put_manifest(&f, 5, ckpt(400), &[(t, cref(6, 300))]);
        put_chunk(&f, 6, &t, &ckpt(300));
        put_chunk(&f, 6, &t, &ckpt(450));
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(!chunk_exists(&f, 6, &t, &ckpt(300)));
        assert!(chunk_exists(&f, 6, &t, &ckpt(450)));
        assert_eq!(db_report(&report, 6).chunks_deleted, 1);
    }

    #[test]
    fn deleted_db_marker_removed_after_last_pin_drops() {
        let f = fixture();
        let t = tag(100, 0);
        put_manifest(&f, 5, ckpt(400), &[(t, cref(5, 200))]);
        put_manifest(&f, 6, ckpt(450), &[(t, cref(5, 200))]); // branch pins it
        put_chunk(&f, 5, &t, &ckpt(200));
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();
        assert_eq!(db_report(&report, 5).mode, GcDbMode::Deleted);
        assert!(chunk_exists(&f, 5, &t, &ckpt(200)));
        assert!(meta_exists(&f, 5));
        assert!(!manifest_exists(&f, 5, ckpt(400)));

        // The branch advances: window 1 trims its old watermark, and the new
        // one references only branch-owned chunks — the parent chunk is
        // unpinned and the namespace (marker included) drains.
        put_manifest(&f, 6, ckpt(500), &[(t, cref(6, 460))]);
        put_manifest(&f, 6, ckpt(550), &[(t, cref(6, 470))]);
        let report = run_gc(&f.storage, &cfg(1, false)).unwrap();

        assert!(!chunk_exists(&f, 5, &t, &ckpt(200)));
        assert!(!meta_exists(&f, 5));
        assert_eq!(db_report(&report, 6).watermark, Some(ckpt(500)));
        let leftovers = f.storage.list_prefix(&format!("{ORG}/5/")).unwrap();
        assert!(leftovers.is_empty(), "leftover keys: {leftovers:?}");
    }

    #[test]
    fn deleted_db_dry_run_reports_without_deleting() {
        let f = fixture();
        let t = tag(100, 0);
        put_manifest(&f, 5, ckpt(300), &[(t, cref(5, 250))]);
        put_chunk(&f, 5, &t, &ckpt(250));
        put_key(&f, &format!("{ORG}/5/timeline/seg"));
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, true)).unwrap();

        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Deleted);
        assert_eq!(db.chunks_deleted, 1);
        assert_eq!(db.manifests_trimmed, 1);
        assert_eq!(db.objects_deleted, 2); // timeline object + marker
        assert!(chunk_exists(&f, 5, &t, &ckpt(250)));
        assert!(manifest_exists(&f, 5, ckpt(300)));
        assert!(meta_exists(&f, 5));
    }

    #[test]
    fn corrupt_db_meta_treated_as_live() {
        let f = fixture();
        let t = tag(100, 0);
        for lsn in [100, 200, 300] {
            put_manifest(&f, 5, ckpt(lsn), &[(t, cref(5, 50))]);
        }
        put_chunk(&f, 5, &t, &ckpt(10));
        f.storage
            .put(&DbNamespace::new(ORG, 5).db_meta(), b"not json")
            .unwrap();

        let report = run_gc(&f.storage, &cfg(1, false)).unwrap();

        // Normal GC applies: window-1 trim + R1, warning recorded, the
        // marker object itself is never touched.
        let db = db_report(&report, 5);
        assert_eq!(db.mode, GcDbMode::Healthy);
        assert_eq!(db.manifests_trimmed, 1);
        assert_eq!(db.chunks_deleted, 1);
        assert!(report.warnings.iter().any(|w| w.contains("db_meta")));
        assert!(meta_exists(&f, 5));
    }

    #[test]
    fn deleted_db_unknown_keys_kept_and_block_marker() {
        let f = fixture();
        let t = tag(100, 0);
        put_manifest(&f, 5, ckpt(300), &[(t, cref(5, 250))]);
        put_chunk(&f, 5, &t, &ckpt(250));
        let weird = format!("{ORG}/5/strange/key");
        let weird2 = format!("{ORG}/5/zzz/other");
        put_key(&f, &weird);
        put_key(&f, &weird2);
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert!(!chunk_exists(&f, 5, &t, &ckpt(250)));
        assert!(!manifest_exists(&f, 5, ckpt(300)));
        assert!(f.storage.get(&weird).is_ok());
        assert!(f.storage.get(&weird2).is_ok());
        assert!(meta_exists(&f, 5));
        // Aggregated: one warning per db per pass, not one per key.
        let unknown_warnings: Vec<_> = report
            .warnings
            .iter()
            .filter(|w| w.contains("unknown key"))
            .collect();
        assert_eq!(unknown_warnings.len(), 1);
        assert!(unknown_warnings[0].contains("2 unknown key(s)"));
        // First key in sorted order is the example.
        assert!(unknown_warnings[0].contains(&weird));
    }

    #[test]
    fn deleted_db_without_manifests_still_drains() {
        let f = fixture();
        put_chunk(&f, 5, &tag(100, 0), &ckpt(100));
        put_meta(&f, 5, "deleted");

        let report = run_gc(&f.storage, &cfg(100, false)).unwrap();

        assert_eq!(db_report(&report, 5).mode, GcDbMode::Deleted);
        assert!(!chunk_exists(&f, 5, &tag(100, 0), &ckpt(100)));
        let leftovers = f.storage.list_prefix(&format!("{ORG}/5/")).unwrap();
        assert!(leftovers.is_empty(), "leftover keys: {leftovers:?}");
    }
}
