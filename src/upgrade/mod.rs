//! Interruptible migration of a real legacy v1 base segment to native v2.
//!
//! The upgrade is deliberately modelled as a small, resumable state machine
//! that never mutates the source manifest until the very last step:
//!
//! 1. pin the source view through the production readers and prove that the
//!    optimized scanner agrees with the independent slow interpreter;
//! 2. materialize all visible deltas once and stage a native v2 replacement at
//!    a deterministic path (the same path on every retry, so a retry can never
//!    produce a second valid replacement);
//! 3. durably write the replacement manifest without touching `CURRENT`, so
//!    old readers keep the legacy base while the new revision waits;
//! 4. atomically repoint `CURRENT` at the v2 manifest.
//!
//! Because staging always materializes from the *legacy* source view and the
//! publish manifest suppresses the already-applied vectors by advancing the
//! compaction watermark, a retry can never apply the same vectors twice. A
//! rollback simply rewrites `CURRENT` back to the original manifest file,
//! which was never modified.

use crate::error::{CellRevError, Result};
use crate::scan::{exact_rows_by_id, CompareOp, Predicate, ScanOptions, Scanner};
use crate::segment::{Segment, SegmentFormat};
use crate::types::{DataType, Row, Value};
use crate::verify::{SlowInterpreter, SnapshotComparison};
use crate::visibility::{Catalog, Manifest, PinnedView, VectorRef};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpgradeFaultPoint {
    None,
    /// Stop after the source view has been validated but before any replacement
    /// byte is written.
    BeforeReplacementWrite,
    /// Stop after the durable, reopened v2 replacement exists but before the
    /// new manifest has been staged.
    AfterReplacementWrite,
    /// Stop after the new manifest is durable but before `CURRENT` moves.
    AfterManifestWrite,
    /// Stop after `CURRENT` has been repointed at the v2 manifest.
    AfterPublish,
}

#[derive(Clone, Debug)]
pub struct UpgradeOptions {
    pub output_path: PathBuf,
    pub expected_revision: Option<u64>,
    pub fault_point: UpgradeFaultPoint,
}

impl UpgradeOptions {
    pub fn new(output_path: impl Into<PathBuf>) -> Self {
        Self {
            output_path: output_path.into(),
            expected_revision: None,
            fault_point: UpgradeFaultPoint::None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpgradeState {
    /// The catalog still has the legacy base; no replacement is staged.
    Pending,
    /// A v2 replacement exists at the deterministic path and matches the
    /// source materialization; the manifest is still the source revision.
    ReplacementStaged,
    /// The replacement manifest file is durable; `CURRENT` still points at the
    /// legacy revision.
    ManifestStaged,
    /// `CURRENT` points at the v2 revision.
    Published,
}

#[derive(Clone, Debug)]
pub struct UpgradePlan {
    pub source_revision: u64,
    pub source_segment_id: String,
    pub source_format: SegmentFormat,
    pub source_row_count: usize,
    pub source_live_rows: usize,
    pub source_vectors: usize,
    pub source_max_generation: u64,
    pub replacement_revision: u64,
    pub replacement_path: PathBuf,
    pub replacement_staged: bool,
    pub manifest_staged: bool,
    pub state: UpgradeState,
    pub already_upgraded: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpgradeVerification {
    /// Rows materialized from the pinned source view (base rows minus deletes).
    pub materialized_rows: usize,
    /// Logical row checksum of the source materialization.
    pub source_checksum: u64,
    /// Logical row checksum of the v2 view after publication.
    pub replacement_checksum: u64,
    /// The independent slow interpreter and the optimized scanner agree.
    pub slow_reference_equal: bool,
    /// The full before/after snapshot comparison is value-for-value equal.
    pub snapshot_equal: bool,
    /// Number of differential predicate cases compared value-for-value.
    pub predicate_cases: usize,
}

#[derive(Clone, Debug)]
pub struct UpgradeResult {
    pub previous_revision: u64,
    pub new_revision: u64,
    pub segment_id: String,
    pub source_format: SegmentFormat,
    pub replacement_format: SegmentFormat,
    /// Base rows in the legacy source segment.
    pub input_rows: usize,
    /// Live rows after all visible deltas were applied.
    pub live_rows: usize,
    pub input_vectors: usize,
    pub compacted_through: u64,
    pub replacement_path: PathBuf,
    pub manifest_path: PathBuf,
    /// True when the same upgrade had already been published and nothing was
    /// rewritten.
    pub idempotent: bool,
    pub verification: UpgradeVerification,
}

#[derive(Clone, Debug)]
pub struct RollbackResult {
    pub previous_revision: u64,
    pub restored_revision: u64,
    pub current_revision: u64,
    pub idempotent: bool,
}

pub struct Upgrader;

impl Upgrader {
    /// Deterministic default staging path for a given source revision. Retries
    /// pass the same path and therefore reuse the same replacement file.
    pub fn default_output_path(catalog: &Catalog, source_revision: u64) -> PathBuf {
        catalog
            .root()
            .join(format!("base-v2-r{}.crs", source_revision + 1))
    }

    pub fn plan(catalog: &Catalog, output_path: impl AsRef<Path>) -> Result<UpgradePlan> {
        let output = output_path.as_ref();
        let current = catalog.current_manifest()?;
        let current_segment = open_manifest_segment(catalog, &current)?;

        if current_segment.format() == SegmentFormat::NativeV2 {
            let upgraded = match detect_published_upgrade(catalog, &current)? {
                Some(upgraded) => upgraded,
                None => {
                    return Err(CellRevError::Conflict(format!(
                        "base segment {} is already native v2 and is not an upgrade of its parent",
                        current.segment_id
                    )))
                }
            };
            let source = catalog.manifest(upgraded)?;
            let source_view = pin_from(catalog, source.clone())?;
            let source_segment = open_manifest_segment(catalog, &source)?;
            let source_live_rows = materialize_checked(&source_view)?.len();
            let replacement_path = catalog.resolve_relative(&current.segment_path)?;
            return Ok(UpgradePlan {
                source_revision: source.revision,
                source_segment_id: source.segment_id.clone(),
                source_format: source_segment.format(),
                source_row_count: source_segment.row_count(),
                source_live_rows,
                source_vectors: source.vectors.len(),
                source_max_generation: source.max_generation(),
                replacement_revision: current.revision,
                replacement_path,
                replacement_staged: true,
                manifest_staged: catalog.manifest_path_for(current.revision).exists(),
                state: UpgradeState::Published,
                already_upgraded: true,
            });
        }

        if current_segment.format() != SegmentFormat::LegacyV1 {
            return Err(CellRevError::Conflict(format!(
                "base segment {} is neither legacy v1 nor a published v2 upgrade",
                current.segment_id
            )));
        }

        ensure_output_location(catalog, output)?;
        let source_view = pin_from(catalog, current.clone())?;
        let live_rows = materialize_checked(&source_view)?.len();
        let replacement_relative = if output.exists() {
            catalog.catalog_relative(output)?
        } else {
            // Deterministic catalog-relative name for a not-yet-written file.
            catalog.catalog_relative_target(output)?
        };
        let target = build_target_manifest(&current, replacement_relative)?;
        let replacement_staged =
            output.exists() && replacement_matches(output, &source_view, &target, false)?;
        let manifest_staged = catalog.manifest_path_for(target.revision).exists();
        let state = if manifest_staged {
            UpgradeState::ManifestStaged
        } else if replacement_staged {
            UpgradeState::ReplacementStaged
        } else {
            UpgradeState::Pending
        };
        Ok(UpgradePlan {
            source_revision: current.revision,
            source_segment_id: current.segment_id.clone(),
            source_format: current_segment.format(),
            source_row_count: current_segment.row_count(),
            source_live_rows: live_rows,
            source_vectors: current.vectors.len(),
            source_max_generation: current.max_generation(),
            replacement_revision: target.revision,
            replacement_path: output.to_path_buf(),
            replacement_staged,
            manifest_staged,
            state,
            already_upgraded: false,
        })
    }

    pub fn upgrade(catalog: &Catalog, options: UpgradeOptions) -> Result<UpgradeResult> {
        let current = catalog.current_manifest()?;
        let current_segment = open_manifest_segment(catalog, &current)?;

        if current_segment.format() == SegmentFormat::NativeV2 {
            return Self::resume_published(catalog, &current, &options);
        }
        if current_segment.format() != SegmentFormat::LegacyV1 {
            return Err(CellRevError::Conflict(format!(
                "base segment {} is not a legacy v1 segment",
                current.segment_id
            )));
        }
        if let Some(expected) = options.expected_revision {
            if expected != current.revision {
                return Err(CellRevError::Conflict(format!(
                    "expected revision {expected}, current is {}",
                    current.revision
                )));
            }
        }
        ensure_output_location(catalog, &options.output_path)?;

        // Materialize the legacy view exactly once. This is the only input to
        // the replacement, so retries cannot stack vectors on top of vectors.
        let source_view = pin_from(catalog, current.clone())?;
        let rows = materialize_checked(&source_view)?;
        let page_size = source_view.segment().page_size();
        let replacement = Segment::from_materialized(
            source_view.segment().segment_id(),
            source_view.segment().schema().clone(),
            rows,
            page_size,
        )?;
        if replacement.format() != SegmentFormat::NativeV2 {
            return Err(CellRevError::InvalidFormat(
                "upgrade replacement was not built as native v2".into(),
            ));
        }
        let replacement_relative = catalog.catalog_relative_target(&options.output_path)?;
        let target = build_target_manifest(&current, replacement_relative)?;

        self_check_replacement(&replacement)?;
        let staged_ok = replacement_matches(&options.output_path, &source_view, &target, false)?;

        if options.fault_point == UpgradeFaultPoint::BeforeReplacementWrite {
            return Err(CellRevError::InjectedFailure(
                "upgrade stopped before staging the v2 replacement".into(),
            ));
        }

        if !staged_ok {
            // A previous interrupted attempt may already have staged a valid
            // replacement (possibly at a different path). Refuse to create a
            // second one: the caller must retry at that same path.
            if let Some(existing) = staged_replacement_for(catalog, &source_view, &target)? {
                if !same_path(&existing, &options.output_path) {
                    return Err(CellRevError::Conflict(format!(
                        "an interruption already staged the replacement at {}; retry there",
                        existing.display()
                    )));
                }
            }
            ensure_output_unreferenced(catalog, &options.output_path, target.revision)?;
            replacement.write(&options.output_path)?;
        }
        // Reopen through the production reader and re-assert equality with the
        // freshly materialized source rows before anything becomes visible.
        if !replacement_matches(&options.output_path, &source_view, &target, true)? {
            return Err(CellRevError::InvalidFormat(
                "staged v2 replacement does not round-trip to the source view".into(),
            ));
        }
        if options.fault_point == UpgradeFaultPoint::AfterReplacementWrite {
            return Err(CellRevError::InjectedFailure(
                "upgrade stopped after the durable v2 replacement and before the manifest".into(),
            ));
        }

        let _ = catalog.ensure_manifest_file(&target)?;
        if !catalog.manifest_file_matches(&target)? {
            return Err(CellRevError::Conflict(format!(
                "manifest revision {} exists with different content",
                target.revision
            )));
        }
        if options.fault_point == UpgradeFaultPoint::AfterManifestWrite {
            return Err(CellRevError::InjectedFailure(format!(
                "upgrade staged manifest revision {} before the CURRENT swap",
                target.revision
            )));
        }

        // The publish step is the single atomic commit point. Everything the
        // pointer will reference is already durable and verified.
        catalog.point_current_to(&target)?;
        let after_view = pin_from(catalog, target.clone())?;
        let verification = verify_views(&source_view, &after_view)?;

        if options.fault_point == UpgradeFaultPoint::AfterPublish {
            return Err(CellRevError::InjectedFailure(format!(
                "upgrade published revision {} before injected stop",
                target.revision
            )));
        }

        Ok(UpgradeResult {
            previous_revision: current.revision,
            new_revision: target.revision,
            segment_id: target.segment_id.clone(),
            source_format: current_segment.format(),
            replacement_format: after_view.segment().format(),
            input_rows: current_segment.row_count(),
            live_rows: verification.materialized_rows,
            input_vectors: current.vectors.len(),
            compacted_through: target.compacted_through,
            replacement_path: options.output_path,
            manifest_path: catalog.manifest_path_for(target.revision),
            idempotent: false,
            verification,
        })
    }

    /// Restore `CURRENT` to the manifest that preceded the current revision.
    /// The original manifest file is never modified, so the rewritten pointer
    /// is byte-for-byte the original one.
    pub fn rollback(catalog: &Catalog, previous_revision: Option<u64>) -> Result<RollbackResult> {
        let current = catalog.current_manifest()?;
        let target_revision = match previous_revision {
            Some(revision) => revision,
            None => current.parent_revision.ok_or_else(|| {
                CellRevError::Manifest(format!(
                    "revision {} has no parent to roll back to",
                    current.revision
                ))
            })?,
        };
        if target_revision == current.revision {
            let manifest = catalog.manifest(target_revision)?;
            return Ok(RollbackResult {
                previous_revision: current.revision,
                restored_revision: target_revision,
                current_revision: manifest.revision,
                idempotent: true,
            });
        }
        if target_revision >= current.revision {
            return Err(CellRevError::Conflict(format!(
                "cannot roll back from revision {} to {target_revision}",
                current.revision
            )));
        }
        let target = catalog.manifest(target_revision)?;
        if current.parent_revision != Some(target_revision) {
            return Err(CellRevError::Conflict(format!(
                "only an immediate rollback is supported: revision {} has parent {:?}",
                current.revision, current.parent_revision
            )));
        }
        // The target must not silently point at a different segment lineage or
        // schema than the revision being rolled back.
        let target_segment = open_manifest_segment(catalog, &target)?;
        if target_segment.segment_id() != current.segment_id
            || target_segment.schema_fingerprint() != current.schema_fingerprint
        {
            return Err(CellRevError::Manifest(
                "rollback target changed the segment identity or schema".into(),
            ));
        }
        catalog.point_current_to_revision(target_revision)?;
        Ok(RollbackResult {
            previous_revision: current.revision,
            restored_revision: target_revision,
            current_revision: target_revision,
            idempotent: false,
        })
    }

    fn resume_published(
        catalog: &Catalog,
        current: &Manifest,
        options: &UpgradeOptions,
    ) -> Result<UpgradeResult> {
        let parent_revision = match detect_published_upgrade(catalog, current)? {
            Some(revision) => revision,
            None => {
                return Err(CellRevError::Conflict(format!(
                    "base segment {} is already native v2 and is not an upgrade of its parent",
                    current.segment_id
                )))
            }
        };
        if let Some(expected) = options.expected_revision {
            if expected != parent_revision && expected != current.revision {
                return Err(CellRevError::Conflict(format!(
                    "expected revision {expected}, catalog is already at upgrade revision {}",
                    current.revision
                )));
            }
        }
        let replacement_path = catalog.resolve_relative(&current.segment_path)?;
        let source = catalog.manifest(parent_revision)?;
        let source_view = pin_from(catalog, source.clone())?;
        let source_segment = source_view.segment();
        let after_view = pin_from(catalog, current.clone())?;
        let verification = verify_views(&source_view, &after_view)?;
        Ok(UpgradeResult {
            previous_revision: parent_revision,
            new_revision: current.revision,
            segment_id: current.segment_id.clone(),
            source_format: source_segment.format(),
            replacement_format: after_view.segment().format(),
            input_rows: source_segment.row_count(),
            live_rows: verification.materialized_rows,
            input_vectors: source.vectors.len(),
            compacted_through: current.compacted_through,
            replacement_path,
            manifest_path: catalog.manifest_path_for(current.revision),
            idempotent: true,
            verification,
        })
    }
}

fn build_target_manifest(source: &Manifest, replacement_relative: String) -> Result<Manifest> {
    let revision = source
        .revision
        .checked_add(1)
        .ok_or_else(|| CellRevError::Manifest("upgrade revision overflow".into()))?;
    let manifest = Manifest {
        revision,
        segment_id: source.segment_id.clone(),
        schema_fingerprint: source.schema_fingerprint,
        segment_path: replacement_relative,
        vectors: Vec::<VectorRef>::new(),
        compacted_through: source.max_generation(),
        parent_revision: Some(source.revision),
    };
    manifest.validate()?;
    Ok(manifest)
}

/// Recognizes the exact manifest an upgrade publishes: a legacy-v1 parent,
/// one newer revision, no visible vectors, the parent's generation watermark
/// as `compacted_through`, and the same segment identity/schema. The replacement
/// path is intentionally not part of the test, so a retry with a different
/// requested path still resolves to the published view instead of attempting a
/// second replacement.
fn detect_published_upgrade(catalog: &Catalog, current: &Manifest) -> Result<Option<u64>> {
    let Some(parent_revision) = current.parent_revision else {
        return Ok(None);
    };
    if parent_revision >= current.revision {
        return Ok(None);
    }
    let parent = match catalog.manifest(parent_revision) {
        Ok(parent) => parent,
        Err(_) => return Ok(None),
    };
    let parent_segment = match open_manifest_segment(catalog, &parent) {
        Ok(segment) => segment,
        Err(_) => return Ok(None),
    };
    if parent_segment.format() != SegmentFormat::LegacyV1 {
        return Ok(None);
    }
    if !current.vectors.is_empty() {
        return Ok(None);
    }
    if current.segment_id != parent.segment_id
        || current.schema_fingerprint != parent.schema_fingerprint
        || current.compacted_through != parent.max_generation()
    {
        return Ok(None);
    }
    let replacement = match catalog.resolve_relative(&current.segment_path) {
        Ok(path) => path,
        Err(_) => return Ok(None),
    };
    match Segment::open(&replacement) {
        Ok(segment) if segment.format() == SegmentFormat::NativeV2 => {}
        _ => return Ok(None),
    }
    Ok(Some(parent_revision))
}

fn pin_from(catalog: &Catalog, manifest: Manifest) -> Result<PinnedView> {
    if manifest.revision == catalog.current_manifest()?.revision {
        catalog.pin()
    } else {
        catalog.pin_revision(manifest.revision)
    }
}

/// Scans the catalog for an already-staged v2 replacement matching the source
/// view. Used to detect a prior interrupted attempt before writing a second
/// replacement.
fn staged_replacement_for(
    catalog: &Catalog,
    source: &PinnedView,
    target: &Manifest,
) -> Result<Option<PathBuf>> {
    // Check the deterministic default path and any `.crs` file that already
    // decodes to a matching v2 segment.
    let default = Upgrader::default_output_path(catalog, target.parent_revision.unwrap_or(0));
    if default.exists() && replacement_matches(&default, source, target, false)? {
        return Ok(Some(default));
    }
    for entry in
        fs::read_dir(catalog.root()).map_err(|error| CellRevError::io(catalog.root(), error))?
    {
        let entry = entry.map_err(CellRevError::io_unscoped)?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("crs") {
            continue;
        }
        if same_path(&path, &default) {
            continue;
        }
        if replacement_matches(&path, source, target, false)? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

fn open_manifest_segment(catalog: &Catalog, manifest: &Manifest) -> Result<Segment> {
    let path = catalog.resolve_relative(&manifest.segment_path)?;
    let segment = Segment::open(&path)?;
    if segment.segment_id() != manifest.segment_id {
        return Err(CellRevError::Manifest(format!(
            "manifest revision {} segment id mismatch",
            manifest.revision
        )));
    }
    if segment.schema_fingerprint() != manifest.schema_fingerprint {
        return Err(CellRevError::Manifest(format!(
            "manifest revision {} schema fingerprint mismatch",
            manifest.revision
        )));
    }
    Ok(segment)
}

fn materialize_checked(view: &PinnedView) -> Result<Vec<Row>> {
    let slow = SlowInterpreter::materialize(view)?;
    let fast = Scanner::materialize_all(view)?;
    if exact_rows_by_id(&slow) != exact_rows_by_id(&fast) {
        return Err(CellRevError::Conflict(
            "optimized scanner differs from the independent row interpreter".into(),
        ));
    }
    Ok(fast)
}

fn self_check_replacement(replacement: &Segment) -> Result<()> {
    if replacement.format() != SegmentFormat::NativeV2 {
        return Err(CellRevError::InvalidFormat(
            "replacement segment is not native v2".into(),
        ));
    }
    if replacement.pages().is_empty() && replacement.row_count() > 0 {
        return Err(CellRevError::InvalidFormat(
            "replacement segment is missing statistics".into(),
        ));
    }
    Ok(())
}

/// True when `path` holds exactly the v2 replacement derived from `source`
/// view. `verify_stats` additionally demands the page statistics to be exact.
fn replacement_matches(
    path: &Path,
    source: &PinnedView,
    target: &Manifest,
    require_exact_stats: bool,
) -> Result<bool> {
    if !path.exists() {
        return Ok(false);
    }
    let expected_rows = materialize_checked(source)?;
    let actual = match Segment::open(path) {
        Ok(segment) => segment,
        // A truncated or otherwise unreadable stage is simply rewritten.
        Err(_) => return Ok(false),
    };
    if actual.format() != SegmentFormat::NativeV2 {
        return Ok(false);
    }
    if actual.segment_id() != target.segment_id
        || actual.schema_fingerprint() != target.schema_fingerprint
    {
        return Ok(false);
    }
    if actual.schema() != source.segment().schema() {
        return Ok(false);
    }
    if actual.page_size() != source.segment().page_size() {
        return Ok(false);
    }
    if actual.rows() != expected_rows.as_slice() {
        return Ok(false);
    }
    if require_exact_stats {
        let rebuilt = Segment::from_materialized(
            target.segment_id.clone(),
            source.segment().schema().clone(),
            expected_rows,
            source.segment().page_size(),
        )?;
        if actual.pages() != rebuilt.pages() || actual.dictionaries() != rebuilt.dictionaries() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn ensure_output_location(catalog: &Catalog, output: &Path) -> Result<()> {
    let parent = output
        .parent()
        .ok_or_else(|| CellRevError::Manifest("upgrade output has no parent".into()))?;
    fs::create_dir_all(parent).map_err(|error| CellRevError::io(parent, error))?;
    let root = fs::canonicalize(catalog.root())
        .map_err(|error| CellRevError::io(catalog.root(), error))?;
    let parent = fs::canonicalize(parent).map_err(|error| CellRevError::io(parent, error))?;
    if !parent.starts_with(&root) {
        return Err(CellRevError::Manifest(format!(
            "upgrade output {} is outside catalog {}",
            output.display(),
            root.display()
        )));
    }
    let output_relative = catalog.catalog_relative_target(output)?;
    let current = catalog.current_manifest()?;
    if output_relative == current.segment_path {
        return Err(CellRevError::Conflict(
            "upgrade replacement cannot overwrite the legacy source segment".into(),
        ));
    }
    Ok(())
}

fn ensure_output_unreferenced(
    catalog: &Catalog,
    output: &Path,
    target_revision: u64,
) -> Result<()> {
    for revision in catalog.list_revisions()? {
        if revision == target_revision {
            continue;
        }
        let manifest = catalog.manifest(revision)?;
        let segment = catalog.resolve_relative(&manifest.segment_path)?;
        if same_path(&segment, output) {
            return Err(CellRevError::Conflict(format!(
                "upgrade output {} is already referenced by manifest revision {revision}",
                output.display()
            )));
        }
        for vector in &manifest.vectors {
            let path = catalog.resolve_relative(&vector.relative_path)?;
            if same_path(&path, output) {
                return Err(CellRevError::Conflict(format!(
                    "upgrade output {} is already referenced by a delta vector",
                    output.display()
                )));
            }
        }
    }
    Ok(())
}

fn same_path(left: &Path, right: &Path) -> bool {
    match (fs::canonicalize(left), fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

fn verify_views(before: &PinnedView, after: &PinnedView) -> Result<UpgradeVerification> {
    let before_rows = materialize_checked(before)?;
    let after_rows = materialize_checked(after)?;
    let comparison = SnapshotComparison::compare(before, after)?;
    if !comparison.is_equal() {
        return Err(CellRevError::Conflict(format!(
            "upgraded view differs from the legacy view in {} row(s)",
            comparison.differences.len()
        )));
    }
    let mut cases = 0;
    for predicate in differential_predicates(before) {
        cases += 1;
        let old = Scanner::scan(
            before,
            ScanOptions {
                predicate: predicate.clone(),
                ..ScanOptions::default()
            },
        )?;
        let new = Scanner::scan(
            after,
            ScanOptions {
                predicate: predicate.clone(),
                ..ScanOptions::default()
            },
        )?;
        if exact_rows_by_id(&old.rows) != exact_rows_by_id(&new.rows) {
            return Err(CellRevError::Conflict(format!(
                "pruned scan diverged across the upgrade for {predicate:?}"
            )));
        }
        let reference = Scanner::scan(
            after,
            ScanOptions {
                predicate,
                enable_pruning: false,
                ..ScanOptions::default()
            },
        )?;
        if exact_rows_by_id(&new.rows) != exact_rows_by_id(&reference.rows) {
            return Err(CellRevError::Conflict(
                "pruned scan differs from the pruning-disabled reference after upgrade".into(),
            ));
        }
    }
    let source_checksum = logical_checksum(&before_rows);
    let replacement_checksum = logical_checksum(&after_rows);
    Ok(UpgradeVerification {
        materialized_rows: after_rows.len(),
        source_checksum,
        replacement_checksum,
        slow_reference_equal: true,
        snapshot_equal: true,
        predicate_cases: cases,
    })
}

fn differential_predicates(view: &PinnedView) -> Vec<Predicate> {
    let schema = view.segment().schema();
    let rows = view.segment().rows();
    let mut predicates = vec![Predicate::All];
    for (index, column) in schema.columns().iter().enumerate() {
        if column.nullable {
            predicates.push(Predicate::IsNull { column: index });
            predicates.push(Predicate::IsNotNull { column: index });
        }
        match column.data_type {
            DataType::Int64 => {
                let mut minimum: Option<i64> = None;
                let mut maximum: Option<i64> = None;
                for row in rows {
                    if let Value::Int64(value) = row.values[index] {
                        minimum = Some(minimum.map_or(value, |current| current.min(value)));
                        maximum = Some(maximum.map_or(value, |current| current.max(value)));
                    }
                }
                if let (Some(minimum), Some(maximum)) = (minimum, maximum) {
                    predicates.push(Predicate::compare(
                        index,
                        CompareOp::Ge,
                        Value::Int64(minimum),
                    ));
                    predicates.push(Predicate::compare(
                        index,
                        CompareOp::Lt,
                        Value::Int64(maximum),
                    ));
                }
            }
            DataType::Utf8 => {
                let mut values: BTreeMap<String, ()> = BTreeMap::new();
                for row in rows {
                    if let Value::Utf8(text) = &row.values[index] {
                        values.insert(text.clone(), ());
                    }
                }
                if let Some(first) = values.keys().next() {
                    predicates.push(Predicate::compare(
                        index,
                        CompareOp::Eq,
                        Value::Utf8(first.clone()),
                    ));
                }
                if let Some(last) = values.keys().next_back() {
                    predicates.push(Predicate::compare(
                        index,
                        CompareOp::Ne,
                        Value::Utf8(last.clone()),
                    ));
                }
            }
            DataType::Bool => {
                predicates.push(Predicate::compare(index, CompareOp::Eq, Value::Bool(true)));
                predicates.push(Predicate::compare(index, CompareOp::Eq, Value::Bool(false)));
            }
        }
    }
    predicates
}

fn logical_checksum(rows: &[Row]) -> u64 {
    let mut bytes = Vec::new();
    for row in rows {
        bytes.extend_from_slice(&row.row_id.to_le_bytes());
        bytes.extend_from_slice(&(row.values.len() as u32).to_le_bytes());
        for value in &row.values {
            match value {
                Value::Null => bytes.push(0),
                Value::Int64(number) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&number.to_le_bytes());
                }
                Value::Utf8(text) => {
                    bytes.push(2);
                    bytes.extend_from_slice(&(text.len() as u32).to_le_bytes());
                    bytes.extend_from_slice(text.as_bytes());
                }
                Value::Bool(flag) => {
                    bytes.push(3);
                    bytes.push(u8::from(*flag));
                }
            }
        }
    }
    crate::segment::codec::checksum(&bytes)
}
