use crate::error::{CellRevError, Result};
use crate::scan::{exact_rows_by_id, predicate_matches, Predicate, ScanMetrics};
use crate::segment::codec::{checksum, read_file, Decoder};
use crate::types::Row;
use crate::visibility::{Catalog, PinnedView};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

mod report;
mod snapshot;
mod workload;

pub use report::{ReportFormat, ReportRenderer};
pub use snapshot::{CellDifference, RowDifference, SnapshotComparison, SnapshotFingerprint};
pub use workload::{DifferentialCase, DifferentialRun, Workload, WorkloadSpec};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IssueKind {
    MissingFile,
    CorruptMetadata,
    CorruptRows,
    CorruptStatistics,
    ManifestMismatch,
    DeltaMismatch,
    OrphanFile,
    ResultMismatch,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issue {
    pub kind: IssueKind,
    pub path: Option<PathBuf>,
    pub message: String,
    pub recoverable: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RepairAction {
    RebuildStatistics { segment: PathBuf },
    RewriteCurrentPointer { revision: u64 },
    RemoveUnreferencedTemporary { path: PathBuf },
    RestoreFromSource { path: PathBuf, reason: String },
    NoAction,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepairPlan {
    pub safe_automatic_actions: Vec<RepairAction>,
    pub manual_actions: Vec<RepairAction>,
}

impl RepairPlan {
    pub fn is_empty(&self) -> bool {
        self.safe_automatic_actions.is_empty() && self.manual_actions.is_empty()
    }
}

#[derive(Clone, Debug, Default)]
pub struct VerificationReport {
    pub revision: Option<u64>,
    pub segment_rows: usize,
    pub live_rows: usize,
    pub vectors: usize,
    pub referenced_files: usize,
    pub issues: Vec<Issue>,
}

impl VerificationReport {
    pub fn is_valid(&self) -> bool {
        self.issues.is_empty()
    }
}

pub struct Verifier;

impl Verifier {
    pub fn verify_catalog(catalog: &Catalog, check_orphans: bool) -> VerificationReport {
        let mut report = VerificationReport::default();
        let manifest = match catalog.current_manifest() {
            Ok(manifest) => manifest,
            Err(error) => {
                report.issues.push(Issue {
                    kind: IssueKind::ManifestMismatch,
                    path: Some(catalog.root().join("CURRENT")),
                    message: error.to_string(),
                    recoverable: false,
                });
                return report;
            }
        };
        report.revision = Some(manifest.revision);
        report.vectors = manifest.vectors.len();
        let view = match catalog.pin() {
            Ok(view) => view,
            Err(error) => {
                report.issues.push(Issue {
                    kind: classify_open_error(&error),
                    path: None,
                    message: error.to_string(),
                    recoverable: matches!(error, CellRevError::ChecksumMismatch { ref section, .. } if section.contains("stats")),
                });
                return report;
            }
        };
        report.segment_rows = view.segment().row_count();
        match SlowInterpreter::materialize(&view) {
            Ok(rows) => report.live_rows = rows.len(),
            Err(error) => report.issues.push(Issue {
                kind: IssueKind::ResultMismatch,
                path: None,
                message: error.to_string(),
                recoverable: false,
            }),
        }
        match catalog.referenced_files(true) {
            Ok(files) => {
                report.referenced_files = files.len();
                for path in &files {
                    if !path.exists() {
                        report.issues.push(Issue {
                            kind: IssueKind::MissingFile,
                            path: Some(path.clone()),
                            message: "manifest history references a missing file".into(),
                            recoverable: false,
                        });
                    }
                }
                if check_orphans {
                    inspect_orphans(catalog.root(), &files, &mut report);
                }
            }
            Err(error) => report.issues.push(Issue {
                kind: IssueKind::ManifestMismatch,
                path: None,
                message: error.to_string(),
                recoverable: false,
            }),
        }
        report
    }

    pub fn compare_materialization(view: &PinnedView) -> Result<()> {
        let slow = SlowInterpreter::materialize(view)?;
        let fast = crate::scan::Scanner::materialize_all(view)?;
        if exact_rows_by_id(&slow) != exact_rows_by_id(&fast) {
            return Err(CellRevError::Conflict(
                "optimized scanner differs from independent row interpreter".into(),
            ));
        }
        Ok(())
    }

    /// Prove that summary-driven pruning is exact for one predicate: the
    /// optimized plan (which may skip pages purely from the persisted page
    /// summary) must return exactly the rows the slow row-by-row interpreter
    /// would return. Skipping a page must never hide a live matching row.
    pub fn compare_pruned_scan(view: &PinnedView, predicate: &Predicate) -> Result<()> {        let optimized = crate::scan::Scanner::scan(
            view,
            crate::scan::ScanOptions {
                predicate: predicate.clone(),
                ..crate::scan::ScanOptions::default()
            },
        )?;
        let materialized = SlowInterpreter::materialize(view)?;
        let expected: Vec<Row> = materialized
            .into_iter()
            .filter(|row| predicate_matches(predicate, &row.values))
            .collect();
        if optimized.rows != expected {
            return Err(CellRevError::Conflict(format!(
                "pruned scan disagrees with slow interpreter: {} vs {} rows",
                optimized.rows.len(),
                expected.len()
            )));
        }
        Ok(())
    }

    pub fn plan_segment_repair(path: impl AsRef<Path>) -> Result<RepairPlan> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        let sections = inspect_native_sections(&bytes)?;
        let mut safe = Vec::new();
        let mut manual = Vec::new();
        for (label, valid) in sections {
            if valid {
                continue;
            }
            if label == "stats" {
                safe.push(RepairAction::RebuildStatistics {
                    segment: path.to_path_buf(),
                });
            } else {
                manual.push(RepairAction::RestoreFromSource {
                    path: path.to_path_buf(),
                    reason: format!("{label} section checksum is invalid"),
                });
            }
        }
        if safe.is_empty() && manual.is_empty() {
            safe.push(RepairAction::NoAction);
        }
        Ok(RepairPlan {
            safe_automatic_actions: safe,
            manual_actions: manual,
        })
    }
}

pub struct SlowInterpreter;

impl SlowInterpreter {
    pub fn materialize(view: &PinnedView) -> Result<Vec<Row>> {
        let mut output = Vec::new();
        for base in view.segment().rows() {
            let mut cells = base.values.clone();
            let mut deleted_at: Option<u64> = None;
            for vector in view.vectors() {
                if vector.deletes().contains(&base.row_id) && deleted_at.is_none() {
                    deleted_at = Some(vector.generation());
                }
                if deleted_at.is_none() {
                    for column in 0..cells.len() {
                        if let Some(value) = vector.update_for(base.row_id, column) {
                            cells[column] = value.clone();
                        }
                    }
                }
            }
            if deleted_at.is_none() {
                view.segment().schema().validate_values(&cells)?;
                output.push(Row::new(base.row_id, cells));
            }
        }
        Ok(output)
    }

    pub fn with_metrics(view: &PinnedView) -> Result<(Vec<Row>, ScanMetrics)> {
        let rows = Self::materialize(view)?;
        let metrics = ScanMetrics {
            pages_considered: view.segment().pages().len() as u64,
            pages_skipped: 0,
            base_rows_considered: view.segment().row_count() as u64,
            rows_materialized: rows.len() as u64,
            rows_returned: rows.len() as u64,
            delta_vectors_consulted: (view.segment().row_count() * view.vectors().len()) as u64,
            delta_cells_applied: 0,
            deleted_rows_seen: (view.segment().row_count() - rows.len()) as u64,
            delta_pages_skipped_by_summary: 0,
        };
        Ok((rows, metrics))
    }
}

fn classify_open_error(error: &CellRevError) -> IssueKind {
    match error {
        CellRevError::ChecksumMismatch { section, .. } if section.contains("stats") => {
            IssueKind::CorruptStatistics
        }
        CellRevError::ChecksumMismatch { section, .. } if section.contains("row") => {
            IssueKind::CorruptRows
        }
        CellRevError::Delta(_) => IssueKind::DeltaMismatch,
        CellRevError::Manifest(_) => IssueKind::ManifestMismatch,
        _ => IssueKind::CorruptMetadata,
    }
}

fn inspect_orphans(root: &Path, referenced: &BTreeSet<PathBuf>, report: &mut VerificationReport) {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) => {
            report.issues.push(Issue {
                kind: IssueKind::ManifestMismatch,
                path: Some(root.to_path_buf()),
                message: error.to_string(),
                recoverable: false,
            });
            return;
        }
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        // `.cpi` page-delta summaries are derived, rebuildable caches that no
        // manifest references; they are never treated as orphans.
        let managed = name.ends_with(".crs")
            || name.ends_with(".crd")
            || name.ends_with(".crm")
            || name.ends_with(".tmp");
        if managed && !referenced.contains(&path) {
            report.issues.push(Issue {
                kind: IssueKind::OrphanFile,
                path: Some(path.clone()),
                message: "file is not referenced by retained manifest history".into(),
                recoverable: name.ends_with(".tmp"),
            });
        }
    }
}

fn inspect_native_sections(bytes: &[u8]) -> Result<BTreeMap<String, bool>> {
    let mut input = Decoder::new(bytes, "segment envelope");
    input.expect(b"CRSG")?;
    let version = input.u16()?;
    if version != 2 {
        return Err(CellRevError::UnsupportedVersion {
            kind: "segment",
            version,
        });
    }
    let mut output = BTreeMap::new();
    for _ in 0..3 {
        let label = input.string()?;
        let length = input.u64()? as usize;
        let expected = input.u64()?;
        let section = input.take(length)?;
        output.insert(label, expected == checksum(section));
    }
    input.finish()?;
    Ok(output)
}
