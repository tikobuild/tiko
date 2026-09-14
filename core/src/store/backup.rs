use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::Store;
use crate::{
    db::DbNamespace,
    env,
    error::{Error, Result},
    manifest::Manifest,
    timeline::{Checkpoint, CheckpointSummary},
};
use pgsys::{logging::pg_log_warning, lsn::Lsn, timeline_id::TimelineId};

/// One row returned by [`Store::list_checkpoints`] — a recovery-target
/// candidate flattened from the timeline segment files.
#[derive(Debug, Clone)]
pub struct CheckpointRow {
    pub ckpt: Checkpoint,
    pub redo_ckpt: Checkpoint,
    pub created_at: i64,
    pub n_chunks: usize,
}

impl From<&CheckpointSummary> for CheckpointRow {
    fn from(sc: &CheckpointSummary) -> Self {
        Self {
            ckpt: sc.ckpt,
            redo_ckpt: sc.redo_ckpt,
            created_at: sc.created_at,
            n_chunks: sc.chunks.len(),
        }
    }
}

/// One row returned by [`Store::list_backups`] — a base backup taken via
/// `pg_basebackup` and stored under the `backup/` prefix.
#[derive(Debug, Clone)]
pub struct BackupRow {
    pub ckpt: Checkpoint,
    pub redo_ckpt: Checkpoint,
    pub created_at: i64,
}

/// JSON sidecar stored next to each base-backup tarball (`{...}.json`) so that
/// time-based selection does not require downloading the tarball.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackupMeta {
    checkpoint: Checkpoint,
    redo_ckpt: Checkpoint,
    timeline_id: u32,
    created_at: i64,
}

/// The recoverable window reported by [`Store::recovery_window`], bounded by
/// archived-WAL coverage.
///
/// A single period `[earliest, latest_lsn]`: `earliest` is the oldest base
/// *backup* (a `pg_basebackup` tarball under `backup/`) whose recovery WAL
/// (`[redo, checkpoint]`) lies inside the contiguous archived-WAL run, and
/// `latest_lsn` is the end of that run (the WAL archiving head, T2). A PITR
/// target must fall within `[earliest_ckpt, latest_lsn]` (and
/// `[earliest_ts, latest_ts]`). Recovery selects the latest backup at or before
/// the target as the restore anchor.
#[derive(Debug, Clone)]
pub struct RecoveryWindow {
    pub earliest_ts: i64,
    pub earliest_ckpt: Checkpoint,
    pub latest_ts: i64,
    /// End of the contiguous archived-WAL run (highest recoverable LSN).
    pub latest_lsn: Lsn,
    pub timeline: TimelineId,
}

impl Store {
    /// Delete every timeline segment file on storage.
    ///
    /// Used by PITR recovery prep (`tiko_pitr recover`) after installing the
    /// backup's base manifest: the recovered instance anchors all reads on
    /// that manifest (+ WAL replay, then the new timeline's segments after
    /// promote). The pre-recovery segments hold the OLD timeline's history
    /// ABOVE the backup LSN — leaving them in place would let the read path's
    /// segment scan resolve "future" chunk versions after promote. Removing
    /// them makes recovery self-contained on the base manifest.
    pub fn delete_all_segments(&self) -> Result<()> {
        let ids = self.list_all_segments()?;
        for sid in ids {
            let key = self.ns.timeline_segment(&sid);
            match self.storage_delete(&key) {
                Ok(_) => {}
                Err(e) if e.is_not_found() => {}
                Err(e) => pg_log_warning(format!(
                    "tiko: failed to delete timeline segment {key}: {e}",
                )),
            }
        }
        Ok(())
    }

    /// Delete every base manifest with checkpoint strictly above `target` —
    /// the abandoned-future manifests left behind by a PITR recover, mirroring
    /// what [`Self::delete_all_segments`] does for timeline segments. Without
    /// this, stale high-LSN old-timeline manifests survive next to the live
    /// new-timeline ones, the sorted `bases/` list regresses, and `tiko_gc`
    /// must run the db in degraded mode (its earliest manifest would be a
    /// stale watermark). Pruning keeps the list monotone so the db stays
    /// fully GC-able. Returns the number of manifests deleted.
    pub fn delete_base_manifests_after(&self, target: Checkpoint) -> Result<u64> {
        let stale: Vec<Checkpoint> = self
            .base_manifest_checkpoints(&self.ns, false)?
            .into_iter()
            .filter(|c| *c > target)
            .collect();
        self.delete_manifests(&stale)
    }

    /// Repair a db left regressed by an interrupted post-recover prune:
    /// delete the old-timeline base manifests whose LSN exceeds the earliest
    /// manifest of the next timeline ([`crate::gc::stale_manifests`]) — the
    /// conservative subset of what recover's prune deletes. Stateless and
    /// idempotent, so it re-drives a prune that never ran or died midway.
    /// Returns the number of manifests deleted; zero when not regressed.
    pub fn prune_regressed_base_manifests(&self) -> Result<u64> {
        let stale = crate::gc::stale_manifests(&self.base_manifest_checkpoints(&self.ns, false)?);
        self.delete_manifests(&stale)
    }

    /// Delete the given base manifests, attempting every one even after
    /// failures; `is_not_found` is tolerated (re-runnable). Any other failure
    /// is collected and returned as one `Err` — a silently half-completed
    /// prune IS the regression these prunes exist to remove.
    fn delete_manifests(&self, ckpts: &[Checkpoint]) -> Result<u64> {
        let mut deleted = 0;
        let mut failures = Vec::new();
        for ckpt in ckpts {
            let key = self.ns.base_manifest(ckpt);
            match self.storage_delete(&key) {
                Ok(_) => deleted += 1,
                Err(e) if e.is_not_found() => {}
                Err(e) => failures.push(format!("{key}: {e}")),
            }
        }
        if failures.is_empty() {
            Ok(deleted)
        } else {
            Err(Error::other(format!(
                "failed to delete {} base manifest(s): {}",
                failures.len(),
                failures.join("; ")
            )))
        }
    }

    /// List every checkpoint recorded across all timeline segment files,
    /// flattened and sorted ascending by `(created_at, ckpt)`. Read-only;
    /// used by `tiko_pitr list` to present recovery targets.
    pub fn list_checkpoints(&self) -> Result<Vec<CheckpointRow>> {
        let segment_ids = self.list_all_segments()?;
        let mut rows: Vec<CheckpointRow> = Vec::new();
        for sid in &segment_ids {
            let seg = self.load_segment(sid)?;
            rows.extend(seg.checkpoints.iter().map(Into::into));
        }
        rows.sort_by_key(|r| (r.created_at, r.ckpt));
        Ok(rows)
    }

    // ── Base backups (pg_basebackup-based PITR anchors) ──────────────────

    /// Upload a base-backup tarball and its metadata sidecar to the `backup/`
    /// prefix. `tar_bytes` is the compressed (`tar.zst`) output of a
    /// `pg_basebackup` run whose checkpoint is `ckpt`.
    pub fn put_backup(
        &self,
        ckpt: Checkpoint,
        redo_ckpt: Checkpoint,
        created_at: i64,
        tar_bytes: &[u8],
    ) -> Result<()> {
        let tar_key = self.ns.backup_object(&ckpt);
        self.storage_put(&tar_key, tar_bytes)?;

        let meta = BackupMeta {
            checkpoint: ckpt,
            redo_ckpt,
            timeline_id: ckpt.timeline_id.as_u32(),
            created_at,
        };
        let meta_bytes = serde_json::to_vec(&meta)
            .map_err(|e| Error::other(format!("failed to serialize backup meta: {e}")))?;
        self.storage_put(&self.ns.backup_meta(&ckpt), &meta_bytes)?;
        Ok(())
    }

    /// List every base backup on storage, parsed into [`BackupRow`]s (read from
    /// the `.json` sidecars) and sorted ascending by checkpoint.
    pub fn list_backups(&self) -> Result<Vec<BackupRow>> {
        let prefix = self.ns.backup_dir();
        let keys = match self.storage_list_prefix(&prefix) {
            Ok(k) => k,
            Err(e) if e.is_not_found() => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut rows: Vec<BackupRow> = Vec::new();
        for key in &keys {
            // Only the `.json` sidecars carry metadata; skip the tarballs.
            let Some(rel) = key.strip_prefix(&prefix) else {
                continue;
            };
            if !rel.ends_with(".json") {
                continue;
            }
            let bytes = match self.storage_get(key) {
                Ok(b) => b,
                Err(e) if e.is_not_found() => continue,
                Err(e) => return Err(e),
            };
            let meta: BackupMeta = serde_json::from_slice(&bytes)
                .map_err(|e| Error::other(format!("failed to parse backup meta {key}: {e}")))?;
            rows.push(BackupRow {
                ckpt: meta.checkpoint,
                redo_ckpt: meta.redo_ckpt,
                created_at: meta.created_at,
            });
        }
        rows.sort_by_key(|r| r.ckpt);
        Ok(rows)
    }

    /// Select the newest base backup with `ckpt <= target` and return its
    /// `(checkpoint, tar_bytes)`. Standard PITR anchor: the closest backup at
    /// or before the target so the minimum WAL must be replayed.
    pub fn load_backup_at_or_before(&self, target: Checkpoint) -> Result<(Checkpoint, Vec<u8>)> {
        let ckpt = self
            .list_backups()?
            .into_iter()
            .filter(|r| r.ckpt <= target)
            .map(|r| r.ckpt)
            .max_by_key(|c| *c)
            .ok_or_else(|| {
                Error::other(format!("no base backup at or before checkpoint {target}"))
            })?;
        let bytes = self.storage_get(&self.ns.backup_object(&ckpt))?;
        Ok((ckpt, bytes))
    }

    /// Select the newest base backup with `created_at <= target_ts` that is on
    /// `timeline` or an ancestor of it, and return its `(checkpoint,
    /// tar_bytes)`.
    ///
    /// Ancestor-timeline backups (smaller `timeline_id`) are eligible: after a
    /// promotion the newest timeline may have no backup of its own yet, and
    /// PostgreSQL follows the timeline history from an ancestor base backup to
    /// the recovery target. This mirrors [`Self::load_backup_at_or_before`],
    /// which already admits ancestor backups via `Checkpoint`'s `(timeline_id,
    /// lsn)` order.
    pub fn load_backup_before_time(
        &self,
        target_ts: i64,
        timeline: TimelineId,
    ) -> Result<(Checkpoint, Vec<u8>)> {
        let ckpt = self
            .list_backups()?
            .into_iter()
            .filter(|r| r.ckpt.timeline_id <= timeline && r.created_at <= target_ts)
            .max_by_key(|r| (r.created_at, r.ckpt))
            .map(|r| r.ckpt)
            .ok_or_else(|| {
                Error::other(format!(
                    "no base backup at or before time {target_ts} on timeline {timeline}"
                ))
            })?;
        let bytes = self.storage_get(&self.ns.backup_object(&ckpt))?;
        Ok((ckpt, bytes))
    }

    /// Base-manifest checkpoints in `ns`, ascending. `visible_only` drops the
    /// earliest once retention is full (`len > TIKO_GC_MANIFEST_WINDOW`):
    /// `tiko_gc` trims to window+1 and treats the earliest as a hidden GC
    /// watermark. Anchoring a recovery at the watermark races the next trim
    /// (the watermark is deleted mid-recovery and the following chunk sweep
    /// can collect versions the anchor still points at), so recovery paths
    /// must not see it. Below the window the earliest is not a trim
    /// candidate — it survives the next GC run even if a new manifest
    /// appears — so it stays visible.
    fn base_manifest_checkpoints(
        &self,
        ns: &DbNamespace,
        visible_only: bool,
    ) -> Result<Vec<Checkpoint>> {
        let keys = self.storage_list_prefix(&ns.bases_dir())?;
        let mut ckpts: Vec<Checkpoint> = keys
            .iter()
            .filter_map(|k| ns.parse_base_manifest(k))
            .collect();
        ckpts.sort_unstable();
        ckpts.dedup();
        let window = env::read_u64_or(env::ENV_TIKO_GC_MANIFEST_WINDOW, 100);
        if visible_only && ckpts.len() as u64 > window {
            ckpts.remove(0);
        }
        Ok(ckpts)
    }

    // Newest base-manifest key `<= ckpt` in `ns`, or an error if none exists.
    fn newest_base_manifest_at_or_before(
        &self,
        ns: &DbNamespace,
        ckpt: Checkpoint,
        visible_only: bool,
    ) -> Result<Checkpoint> {
        let ckpts = self.base_manifest_checkpoints(ns, visible_only)?;
        if ckpts.is_empty() {
            return Err(Error::other(format!(
                "no base manifests in db_id={} to anchor recovery",
                ns.db_id
            )));
        }
        ckpts
            .into_iter()
            .filter(|c| *c <= ckpt)
            .max_by_key(|c| *c)
            .ok_or_else(|| {
                if visible_only {
                    Error::other(format!(
                        "no base manifest at or before {ckpt} in db_id={}: target is outside the \
                         recovery window (the earliest retained manifest is tiko_gc's hidden \
                         watermark and cannot anchor recovery)",
                        ns.db_id
                    ))
                } else {
                    Error::other(format!(
                        "no base manifest at or before {ckpt} in db_id={} to anchor recovery",
                        ns.db_id
                    ))
                }
            })
    }

    /// Install the live `$TIKO_ROOT/base_manifest.tikm` for recovering to
    /// `ckpt`: download the newest base manifest at or before `ckpt` and write
    /// it as the live TIKM cache file.
    ///
    /// The basebackup compaction folds through `ckpt` inclusive and keys the
    /// manifest at the highest folded checkpoint (`<= ckpt`, normally `ckpt`
    /// itself), so the newest manifest `<= ckpt` is the correct anchor: the
    /// recovering smgr seeds `base_ckpt` from it and resolves everything at
    /// the backup LSN from the manifest alone (pre-recovery segments are
    /// deleted — see [`Self::delete_all_segments`]). The atomic publish
    /// (per-PID tmp + rename inside [`Manifest::from_bytes`] → `write_tikm`)
    /// means a crash never leaves a partial file.
    ///
    /// The earliest retained manifest (tiko_gc's hidden watermark) is
    /// excluded from the selection: anchoring here races the next GC trim.
    pub fn materialize_base_manifest_at(&self, ckpt: Checkpoint) -> Result<()> {
        let target_base = self.newest_base_manifest_at_or_before(&self.ns, ckpt, true)?;
        let key = self.ns.base_manifest(&target_base);
        let bytes = self.storage_get(&key)?;
        // `from_bytes` writes the TIKM at `local_root/base_manifest.tikm`.
        let manifest = Manifest::from_bytes(&bytes, &self.local_root)?;
        // Keep this process's cached snapshot in sync (harmless in the CLI,
        // which exits after this call; required if ever called in-process).
        *self.base_manifest.lock()? = Arc::new(manifest);
        Ok(())
    }

    /// Seed a branch namespace by copying the parent database's newest base
    /// manifest at or before `ckpt` into the `branch_ns` namespace.
    ///
    /// `parent_db_id` identifies the parent database within this store's org
    /// (`self.ns.org_id`); the branch shares the org, so only `db_id` differs.
    ///
    /// The manifest bytes are copied as-is, so the branch's manifest carries
    /// `ChunkRef.db_id = parent_db_id` — which is exactly the copy-on-write
    /// invariant: the branch's smgr resolves those chunks against the parent's
    /// namespace (shared via `TIKO_STORAGE_ROOT`), and only materializes its own
    /// chunk versions (carrying `db_id = branch_db_id`) when it dirties them.
    ///
    /// `ckpt` is typically the `CHECKPOINT_CAUSE_BASEBACKUP` checkpoint; the
    /// manifest is keyed at the highest folded checkpoint `<= ckpt` (normally
    /// `ckpt` itself), and the "newest key `<= ckpt`" selection below resolves
    /// it either way.
    pub fn seed_branch_base_manifest(
        &self,
        parent_db_id: u64,
        branch_ns: DbNamespace,
        ckpt: Checkpoint,
    ) -> Result<()> {
        let parent_ns = self.ns.for_db(parent_db_id);
        // Branch seeding uses the unrestricted selection: the seeded manifest
        // is copied into the branch's own namespace, so a later trim of the
        // parent's watermark cannot invalidate it.
        let target_base = self.newest_base_manifest_at_or_before(&parent_ns, ckpt, false)?;

        let parent_key = parent_ns.base_manifest(&target_base);
        let bytes = self.storage_get(&parent_key)?;
        let branch_key = branch_ns.base_manifest(&target_base);
        self.storage_put(&branch_key, &bytes)
    }

    /// Compute the PITR-recoverable window bounded by archived-WAL coverage:
    /// `earliest` = the oldest base *backup* whose recovery WAL (`[redo,
    /// checkpoint]`) is archived on its own timeline (ancestors included);
    /// `latest_lsn` = the end of the newest timeline's contiguous archived run.
    /// Errors with a clear message when nothing is recoverable yet.
    pub fn recovery_window(&self) -> Result<RecoveryWindow> {
        // 1. Timeline = newest checkpoint's timeline.
        let rows = self.list_checkpoints()?;
        let newest = rows
            .last()
            .ok_or_else(|| Error::other("no checkpoints found; nothing is recoverable yet"))?;
        let timeline = newest.ckpt.timeline_id;

        // 2. Contiguous archived-WAL run for this timeline.
        let run = self.archived_wal_run(timeline)?;

        // 3. Earliest usable base backup: ascending by checkpoint, first whose
        //    recovery WAL is archived on its OWN timeline. Ancestor-timeline
        //    backups are eligible (PostgreSQL follows the timeline history from
        //    the anchor to the target), so a backup taken before a promotion
        //    stays usable. PITR anchors on pg_basebackup tarballs (`backup/`),
        //    not base manifests.
        let mut backups = self.list_backups()?;
        backups.retain(|b| b.ckpt.timeline_id <= timeline);
        // A backup older than the earliest *visible* base manifest can no
        // longer anchor a recovery (tiko_gc trimmed the manifests it would
        // pair with; the earliest retained one is the hidden GC watermark),
        // so it cannot lower the recoverable window either.
        if let Some(oldest_visible) = self
            .base_manifest_checkpoints(&self.ns, true)?
            .into_iter()
            .next()
        {
            backups.retain(|b| b.ckpt >= oldest_visible);
        }
        backups.sort_by_key(|b| b.ckpt);

        let mut chosen = None;
        for b in backups {
            let Ok(run_b) = self.archived_wal_run(b.ckpt.timeline_id) else {
                continue;
            };
            if run_b.covers(b.redo_ckpt.lsn, b.ckpt.lsn) {
                chosen = Some(b);
                break;
            }
        }
        let chosen = chosen.ok_or_else(|| {
            Error::other("no base backup's WAL is archived; nothing is recoverable yet")
        })?;
        let earliest_ckpt = chosen.ckpt;
        let earliest_ts = chosen.created_at;

        // 4. Latest: run end, and the newest checkpoint time within the run.
        //    If no checkpoint sits at/below run.hi the time window collapses to
        //    `earliest_ts` (never over-promises); the LSN window can still be
        //    wider than the time window in that edge.
        let latest_lsn = run.hi;
        let latest_ts = rows
            .iter()
            .filter(|r| r.ckpt.timeline_id == timeline && r.ckpt.lsn <= run.hi)
            .map(|r| r.created_at)
            .max()
            .unwrap_or(earliest_ts);

        Ok(RecoveryWindow {
            earliest_ts,
            earliest_ckpt,
            latest_ts,
            latest_lsn,
            timeline,
        })
    }
}
