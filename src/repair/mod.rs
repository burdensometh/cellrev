//! Executable statistics repair for CellRev segments and catalogs.
//!
//! The verifier can only *plan* a statistics rebuild. This module performs
//! it with two scopes:
//!
//! - [`Repairer::repair_segment_file`] repairs a standalone native v2
//!   `.crs` file whose metadata and row payloads validate but whose derived
//!   statistics are damaged. The rebuilt envelope is staged in a temp sibling
//!   and committed with an atomic rename, so an interruption before the
//!   commit leaves the original file byte-for-byte judgeable by the
//!   verifier.
//! - [`Repairer::repair_catalog`] repairs the segment pinned by a catalog's
//!   current manifest without touching that file: a NEW deterministic
//!   segment file is written inside the catalog and a NEW manifest revision
//!   switches `CURRENT` to it, preserving every vector reference and the
//!   compaction watermark. The old segment and old manifest remain in place
//!   for already-pinned views and manifest history.
//!
//! In both scopes the repair gate ([`crate::segment::rebuild_statistics`])
//! fully decodes and schema-validates metadata and rows first. Any row
//! payload or schema failure rejects the repair; statistics boundary values
//! are never used to reconstruct data. Encoding is deterministic, so
//! repeated executions produce byte-identical artifacts and converge to
//! no-ops once healthy.

use crate::error::{CellRevError, Result};
use crate::segment::codec::{atomic_write, checksum, read_file, temporary_sibling};
use crate::segment::{rebuild_statistics, Segment, StatsDamage};
use crate::verify::IssueKind;
use crate::visibility::Catalog;
use crate::Scanner;
use crate::Verifier;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Injection points for crash/interruption semantics tests. All normal
/// callers use [`RepairFaultPoint::None`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RepairFaultPoint {
    #[default]
    None,
    /// Standalone segment repair: repaired bytes are durable in the temp
    /// sibling but the atomic rename over the target has not happened.
    BeforeSegmentCommit,
    /// Catalog repair: the new segment is written and reopened, but the
    /// manifest/`CURRENT` switch has not happened.
    AfterSegmentWriteBeforePublish,
    /// Catalog repair: the new manifest and `CURRENT` are durable; the call
    /// returns an injected failure afterwards (the repair is complete).
    AfterPublish,
}

/// Options controlling a repair run.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RepairOptions {
    /// Validate and compute the repaired artifacts but write nothing.
    pub dry_run: bool,
    /// Optional interruption point for resilience testing.
    pub fault_point: RepairFaultPoint,
}

/// Lifecycle status of a repair target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RepairStatus {
    /// Damaged statistics were rebuilt and committed.
    Repaired,
    /// The target already passed the full production reader; nothing changed.
    AlreadyHealthy,
    /// Validation succeeded but `dry_run` prevented writes.
    DryRun,
}

/// Report for a standalone segment-file repair.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentRepairReport {
    pub path: PathBuf,
    pub status: RepairStatus,
    pub rows: usize,
    pub pages: usize,
    pub page_size: u32,
    pub input_bytes: usize,
    pub output_bytes: usize,
    /// FNV-1a checksum of the committed (or would-be committed) bytes.
    pub repaired_checksum: u64,
    pub damage: Option<StatsDamage>,
}

/// Report for a catalog-aware repair.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogRepairReport {
    pub root: PathBuf,
    pub status: RepairStatus,
    pub previous_revision: u64,
    pub new_revision: Option<u64>,
    /// The segment file referenced by the previous current manifest; it is
    /// never modified by catalog repair.
    pub old_segment_path: PathBuf,
    pub new_segment_path: Option<PathBuf>,
    pub manifest_path: Option<PathBuf>,
    pub base_rows: usize,
    pub live_rows: usize,
    pub vectors: usize,
    /// A canonical staged segment from an interrupted attempt was reused.
    pub segment_reused: bool,
    /// The target manifest revision already existed and was reused.
    pub manifest_reused: bool,
    /// Unreferenced `*.tmp` siblings left by interrupted writes were removed
    /// during post-repair verification.
    pub removed_temporary_files: usize,
    pub dry_run: bool,
}

/// The result of [`Repairer::repair_path`], which auto-detects the scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RepairOutcome {
    Segment(SegmentRepairReport),
    Catalog(CatalogRepairReport),
}

/// Executes statistics repairs.
#[derive(Clone, Copy, Debug, Default)]
pub struct Repairer;

impl Repairer {
    /// Repair `path`, auto-detecting the scope: a directory containing a
    /// `CURRENT` pointer is treated as a catalog; anything else is treated
    /// as a standalone segment file.
    pub fn repair_path(path: impl AsRef<Path>, options: RepairOptions) -> Result<RepairOutcome> {
        let path = path.as_ref();
        if path.is_dir() {
            if path.join("CURRENT").is_file() {
                let catalog = Catalog::open(path)?;
                Ok(RepairOutcome::Catalog(Self::repair_catalog(
                    &catalog, options,
                )?))
            } else {
                Err(CellRevError::NotFound(format!(
                    "{} is a directory without a CURRENT catalog pointer",
                    path.display()
                )))
            }
        } else {
            Ok(RepairOutcome::Segment(Self::repair_segment_file(
                path, options,
            )?))
        }
    }

    /// Repair a standalone native v2 segment file in place via an atomic
    /// temp-sibling + rename commit. The original file remains intact until
    /// the single atomic commit point.
    pub fn repair_segment_file(
        path: impl AsRef<Path>,
        options: RepairOptions,
    ) -> Result<SegmentRepairReport> {
        let path = path.as_ref();
        let input_bytes = read_file(path)?;

        // Healthy fast path: the production reader already verifies every
        // section checksum and that persisted stats equal the row payload.
        // Repeated runs therefore leave the file untouched and byte-stable.
        if let Ok(segment) = Segment::open(path) {
            return Ok(SegmentRepairReport {
                path: path.to_path_buf(),
                status: RepairStatus::AlreadyHealthy,
                rows: segment.row_count(),
                pages: segment.pages().len(),
                page_size: segment.page_size(),
                input_bytes: input_bytes.len(),
                output_bytes: input_bytes.len(),
                repaired_checksum: checksum(&input_bytes),
                damage: None,
            });
        }

        // Strict validation/rebuild gate. Metadata/rows/schema failures
        // propagate before any write.
        let rebuilt = rebuild_statistics(path)?;

        if options.dry_run {
            return Ok(SegmentRepairReport {
                path: path.to_path_buf(),
                status: RepairStatus::DryRun,
                rows: rebuilt.rows.len(),
                pages: rebuilt.pages.len(),
                page_size: rebuilt.page_size,
                input_bytes: input_bytes.len(),
                output_bytes: rebuilt.repaired_bytes.len(),
                repaired_checksum: checksum(&rebuilt.repaired_bytes),
                damage: rebuilt.damage,
            });
        }

        commit_segment_atomic(path, &rebuilt.repaired_bytes, options.fault_point)?;

        // Prove the committed file is readable through the production
        // decoder and that its stats match the validated rows.
        let reopened = Segment::open(path)?;
        if reopened.rows() != rebuilt.rows || reopened.pages() != rebuilt.pages {
            return Err(CellRevError::InvalidFormat(
                "repaired segment failed post-repair round-trip verification".into(),
            ));
        }

        Ok(SegmentRepairReport {
            path: path.to_path_buf(),
            status: RepairStatus::Repaired,
            rows: rebuilt.rows.len(),
            pages: rebuilt.pages.len(),
            page_size: rebuilt.page_size,
            input_bytes: input_bytes.len(),
            output_bytes: rebuilt.repaired_bytes.len(),
            repaired_checksum: checksum(&rebuilt.repaired_bytes),
            damage: rebuilt.damage,
        })
    }

    /// Repair the current manifest's stats-damaged segment inside a catalog
    /// by publishing a new segment file and a new manifest revision. The
    /// segment file referenced by the previous manifest is never modified.
    pub fn repair_catalog(
        catalog: &Catalog,
        options: RepairOptions,
    ) -> Result<CatalogRepairReport> {
        let root = catalog.root().to_path_buf();
        let manifest = catalog.current_manifest()?;
        let old_segment_path = catalog.resolve_relative_path(&manifest.segment_path)?;

        // Healthy current segment: validate the whole pinned view (including
        // delta references) and report a no-op.
        if Segment::open(&old_segment_path).is_ok() {
            let view = catalog.pin()?;
            Verifier::compare_materialization(&view)?;
            let live_rows = Scanner::materialize_all(&view)?.len();
            return Ok(CatalogRepairReport {
                root,
                status: RepairStatus::AlreadyHealthy,
                previous_revision: manifest.revision,
                new_revision: None,
                old_segment_path,
                new_segment_path: None,
                manifest_path: None,
                base_rows: view.segment().row_count(),
                live_rows,
                vectors: view.vectors().len(),
                segment_reused: false,
                manifest_reused: false,
                removed_temporary_files: 0,
                dry_run: options.dry_run,
            });
        }

        // Gate against the exact segment the current manifest pins.
        let rebuilt = rebuild_statistics(&old_segment_path)?;

        let stem = old_segment_path
            .file_stem()
            .and_then(|name| name.to_str())
            .unwrap_or("segment");
        let new_revision = manifest.revision + 1;
        let new_file_name = format!("{stem}.stats-repaired-r{new_revision}.crs");
        let new_segment_path = root.join(&new_file_name);
        let new_manifest_path = root.join(format!("manifest-{new_revision:020}.crm"));

        if options.dry_run {
            return Ok(CatalogRepairReport {
                root,
                status: RepairStatus::DryRun,
                previous_revision: manifest.revision,
                new_revision: Some(new_revision),
                old_segment_path,
                new_segment_path: Some(new_segment_path),
                manifest_path: Some(new_manifest_path),
                base_rows: rebuilt.rows.len(),
                live_rows: 0,
                vectors: manifest.vectors.len(),
                segment_reused: false,
                manifest_reused: false,
                removed_temporary_files: 0,
                dry_run: true,
            });
        }

        // Stage the replacement at a deterministic name so interrupted
        // attempts converge. A matching canonical staging file is reused;
        // anything else is atomically overwritten.
        let mut segment_reused = false;
        if new_segment_path.exists() {
            let staged = read_file(&new_segment_path)?;
            if staged == rebuilt.repaired_bytes {
                segment_reused = true;
            } else {
                atomic_write(&new_segment_path, &rebuilt.repaired_bytes)?;
            }
        } else {
            atomic_write(&new_segment_path, &rebuilt.repaired_bytes)?;
        }

        let reopened = Segment::open(&new_segment_path)?;
        if reopened.rows() != rebuilt.rows || reopened.pages() != rebuilt.pages {
            return Err(CellRevError::InvalidFormat(
                "repaired catalog segment failed round-trip verification".into(),
            ));
        }

        if options.fault_point == RepairFaultPoint::AfterSegmentWriteBeforePublish {
            return Err(CellRevError::InjectedFailure(format!(
                "statistics repair staged {} but stopped before the manifest switch",
                new_segment_path.display()
            )));
        }

        // Idempotent manifest + CURRENT commit (recovers a crash between the
        // manifest write and the CURRENT pointer update).
        let receipt = catalog.commit_statistics_repair(manifest.revision, &new_segment_path)?;

        if options.fault_point == RepairFaultPoint::AfterPublish {
            return Err(CellRevError::InjectedFailure(format!(
                "statistics repair published revision {} before the injected stop",
                receipt.revision
            )));
        }

        // Reopen through the production catalog path, cross-check the
        // optimized scanner against the independent row interpreter, and
        // run the full catalog verifier (including history/orphan checks).
        let view = catalog.pin()?;
        Verifier::compare_materialization(&view)?;
        let live_rows = Scanner::materialize_all(&view)?.len();
        let mut removed_temporary_files = 0usize;
        let verification = Verifier::verify_catalog(catalog, true);
        if !verification.is_valid() {
            // The only tolerated residual issues are unreferenced `*.tmp`
            // siblings left by a write interrupted before its atomic rename.
            // Those are the verifier's recoverable temporary orphans; remove
            // exactly those and re-verify. Any other issue blocks the repair.
            let mut stale_temps = Vec::new();
            let mut blocking = Vec::new();
            for issue in &verification.issues {
                if issue.kind == IssueKind::OrphanFile && issue.recoverable {
                    if let Some(path) = &issue.path {
                        stale_temps.push(path.clone());
                    }
                } else {
                    blocking.push(issue.message.clone());
                }
            }
            if !blocking.is_empty() || stale_temps.is_empty() {
                return Err(CellRevError::Conflict(format!(
                    "catalog verification after repair found {} issue(s): {}",
                    verification.issues.len(),
                    blocking.join("; ")
                )));
            }
            for path in stale_temps {
                fs::remove_file(&path).map_err(|error| CellRevError::io(&path, error))?;
                removed_temporary_files += 1;
            }
            let recheck = Verifier::verify_catalog(catalog, true);
            if !recheck.is_valid() {
                return Err(CellRevError::Conflict(format!(
                    "catalog verification after temporary cleanup found {} issue(s): {}",
                    recheck.issues.len(),
                    recheck
                        .issues
                        .iter()
                        .map(|issue| issue.message.clone())
                        .collect::<Vec<_>>()
                        .join("; ")
                )));
            }
        }

        Ok(CatalogRepairReport {
            root,
            status: RepairStatus::Repaired,
            previous_revision: manifest.revision,
            new_revision: Some(receipt.revision),
            old_segment_path,
            new_segment_path: Some(new_segment_path),
            manifest_path: Some(receipt.manifest_path),
            base_rows: view.segment().row_count(),
            live_rows,
            vectors: view.vectors().len(),
            segment_reused,
            manifest_reused: receipt.idempotent,
            removed_temporary_files,
            dry_run: false,
        })
    }
}

/// Repair a standalone segment file with default options.
pub fn repair_segment_file(path: impl AsRef<Path>) -> Result<SegmentRepairReport> {
    Repairer::repair_segment_file(path, RepairOptions::default())
}

/// Repair the current catalog segment with default options.
pub fn repair_catalog(catalog: &Catalog) -> Result<CatalogRepairReport> {
    Repairer::repair_catalog(catalog, RepairOptions::default())
}

/// Auto-detect the repair scope for `path` with default options.
pub fn repair_path(path: impl AsRef<Path>) -> Result<RepairOutcome> {
    Repairer::repair_path(path, RepairOptions::default())
}

/// Durably write `bytes` to a fixed-name temp sibling and atomically rename
/// it over `target`. The target is not truncated or modified until the
/// rename, so a failure or injected stop before the commit leaves the
/// original file intact and still verifiable.
fn commit_segment_atomic(target: &Path, bytes: &[u8], fault: RepairFaultPoint) -> Result<()> {
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| CellRevError::io(parent, error))?;
    let temporary = temporary_sibling(target, "repair.tmp");
    {
        let mut file =
            File::create(&temporary).map_err(|error| CellRevError::io(&temporary, error))?;
        file.write_all(bytes)
            .map_err(|error| CellRevError::io(&temporary, error))?;
        file.sync_all()
            .map_err(|error| CellRevError::io(&temporary, error))?;
    }
    if fault == RepairFaultPoint::BeforeSegmentCommit {
        return Err(CellRevError::InjectedFailure(format!(
            "statistics repair stopped before atomic replace of {}",
            target.display()
        )));
    }
    fs::rename(&temporary, target).map_err(|error| CellRevError::io(target, error))?;
    if let Ok(directory) = File::open(parent) {
        let _ = directory.sync_all();
    }
    Ok(())
}
