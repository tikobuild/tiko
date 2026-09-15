//! `tiko_gc` — garbage-collect base manifests and superseded chunk versions.
//!
//! Dry-run by default: computes and prints the full report but performs no
//! deletions. Pass `--execute` to actually delete. See `core::gc` for the
//! algorithm (watermark rules R1/R2, window+1 manifest retention with a
//! hidden watermark manifest, auto-repair of post-PITR regressed manifest
//! lists — `--no-auto-repair` to disable). Databases the control plane has
//! marked deleted (`status` in `db_meta.json`) are reclaimed wholesale:
//! chunks not pinned by any live db, then `bases/`/`timeline/`/`wal/`/
//! `backup/`, then the marker itself.
//!
//! Storage is located via `TIKO_STORAGE_ROOT` (default `$PGDATA/tiko`); the
//! org comes from `--org` or `TIKO_ORG_ID`. Unlike `tiko_pitr`, this tool
//! needs no `TIKO_DB_ID`/`TIKO_LOCAL_PATH` — it operates org-wide and never
//! touches a live database's local state.

use std::process::exit;

use clap::Parser;

use core::env;
use core::error::{Error, Result};
use core::gc::{GcConfig, GcDbMode, GcReport, run_gc};
use core::storage::Storage;

// Standalone process (not loaded into the postmaster); `cli::pg_stubs` supplies
// the PG symbols that `core` transitively references. See `tiko_restore`.
extern crate cli;

#[derive(Parser)]
#[command(
    name = "tiko_gc",
    about = "Garbage-collect Tiko base manifests and superseded chunk versions"
)]
struct Args {
    /// Org id to GC. Defaults to TIKO_ORG_ID.
    #[arg(long)]
    org: Option<u64>,
    /// Visible base manifests retained per database; one extra hidden
    /// watermark manifest is kept below them. Must be >= 1. Defaults to
    /// TIKO_GC_MANIFEST_WINDOW or 100.
    #[arg(long)]
    window: Option<u64>,
    /// Actually delete objects. Default is a dry run: report only.
    #[arg(long)]
    execute: bool,
    /// Disable auto-repair: post-PITR regressed dbs run in degraded sweep
    /// mode instead of having their stale manifests deleted up front
    /// (`tiko_pitr prune` is the manual repair path).
    #[arg(long)]
    no_auto_repair: bool,
    /// Emit the report as a single JSON object instead of text.
    #[arg(long)]
    json: bool,
}

fn run(args: &Args) -> Result<()> {
    let org_id = match args.org {
        Some(id) => id,
        None => env::read_u64(env::ENV_ORG_ID)?,
    };
    let window = args
        .window
        .unwrap_or_else(|| env::read_u64_or(env::ENV_TIKO_GC_MANIFEST_WINDOW, 100));

    let storage = Storage::new(&core::storage_root_path());
    let report = run_gc(
        &storage,
        &GcConfig {
            org_id,
            window,
            dry_run: !args.execute,
            auto_repair: !args.no_auto_repair,
        },
    )?;

    if args.json {
        let s = serde_json::to_string_pretty(&report)
            .map_err(|e| Error::other(format!("json encode error: {e}")))?;
        println!("{s}");
    } else {
        print_human(&report);
    }
    Ok(())
}

fn print_human(report: &GcReport) {
    let trimmed = if report.dry_run {
        "would trim"
    } else {
        "trimmed"
    };
    let deleted = if report.dry_run {
        "would delete"
    } else {
        "deleted"
    };

    println!("org_id:     {}", report.org_id);
    println!(
        "window:     {} visible manifest(s) + 1 hidden watermark per db",
        report.window
    );
    println!(
        "mode:       {}",
        if report.dry_run {
            "dry-run (nothing deleted)"
        } else {
            "execute"
        }
    );
    for d in &report.degraded_dbs {
        let repair = if d.repaired {
            if report.dry_run {
                " (would auto-repair)"
            } else {
                " (auto-repaired)"
            }
        } else {
            ""
        };
        println!("degraded:   db {} — {}{repair}", d.db_id, d.reason);
    }

    for db in &report.dbs {
        println!();
        println!("db {}", db.db_id);
        if db.mode == GcDbMode::Deleted {
            println!("  mode:       deleted (reclaiming namespace)");
        }
        match db.watermark {
            Some(wm) => println!("  watermark:  {wm}"),
            None if db.mode == GcDbMode::Deleted => println!("  watermark:  none (deleted db)"),
            None => println!("  watermark:  none (no manifests — skipped)"),
        }
        if let Some(d) = report.degraded_dbs.iter().find(|d| d.db_id == db.db_id) {
            if d.repaired {
                println!(
                    "  mode:       auto-repaired ({} stale manifest(s) deleted)",
                    db.manifests_repaired
                );
            } else {
                println!("  mode:       degraded — {}", d.reason);
            }
        }
        if !db.references.is_empty() {
            println!("  references: {:?}", db.references);
        }
        let manifest_verb = if db.mode == GcDbMode::Deleted {
            if report.dry_run {
                "would purge"
            } else {
                "purged"
            }
        } else {
            trimmed
        };
        println!(
            "  manifests:  {} found, {} {}",
            db.manifests_found, db.manifests_trimmed, manifest_verb
        );
        println!(
            "  chunks:     {} scanned, {} {}, {} kept",
            db.chunks_scanned, db.chunks_deleted, deleted, db.chunks_kept
        );
        if db.objects_deleted > 0 {
            println!(
                "  objects:    {} {} (timeline/WAL/backup/marker)",
                db.objects_deleted, deleted
            );
        }
    }

    let repaired_seg = if report.manifests_repaired > 0 {
        let verb = if report.dry_run {
            "would be auto-repaired"
        } else {
            "auto-repaired"
        };
        format!(", {} stale manifest(s) {verb}", report.manifests_repaired)
    } else {
        String::new()
    };
    let objects_seg = if report.objects_deleted > 0 {
        format!(", {} object(s) {}", report.objects_deleted, deleted)
    } else {
        String::new()
    };
    println!();
    println!(
        "total:      {} manifest(s) {}, {} chunk(s) scanned, {} {}, {} kept{repaired_seg}{objects_seg}",
        report.manifests_trimmed,
        trimmed,
        report.chunks_scanned,
        report.chunks_deleted,
        deleted,
        report.chunks_kept
    );
    for w in &report.warnings {
        println!("warning:    {w}");
    }
}

fn main() {
    let args = Args::parse();
    if let Err(e) = run(&args) {
        eprintln!("tiko_gc: {e}");
        exit(1);
    }
}
