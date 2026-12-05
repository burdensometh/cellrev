use crate::error::{CellRevError, Result};
use crate::scan::{materialize_row, ScanMetrics};
use crate::segment::{MemoryBudget, Segment, StreamingSegmentWriter};
use crate::visibility::{Catalog, PublishReceipt};
use std::path::{Path, PathBuf};

mod plan;
mod staging;

pub use plan::{CompactionPlan, VectorDisposition};
pub use staging::{
    staging_paths, CompactionMarker, StagedCompaction, StagedRecovery, Staging,
};

/// Default retained-memory budget for a streaming compaction (1 MiB).
pub const DEFAULT_COMPACTION_BUDGET: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultPoint {
    None,
    BeforeSegmentWrite,
    /// Fails after at least one row has been streamed into the staged file,
    /// before the completion trailer exists. The staged segment stays
    /// unreadable and recovery can only discard it.
    DuringSegmentWrite,
    AfterSegmentWriteBeforePublish,
    AfterPublish,
}

#[derive(Clone, Debug)]
pub struct CompactOptions {
    pub output_path: PathBuf,
    pub expected_revision: Option<u64>,
    pub page_size: Option<u32>,
    pub fault_point: FaultPoint,
    /// Upper bound on retained buffered row state during the streaming write.
    pub memory_budget: usize,
}

impl CompactOptions {
    pub fn new(output_path: impl Into<PathBuf>) -> Self {
        Self {
            output_path: output_path.into(),
            expected_revision: None,
            page_size: None,
            fault_point: FaultPoint::None,
            memory_budget: DEFAULT_COMPACTION_BUDGET,
        }
    }

    pub fn memory_budget(mut self, bytes: usize) -> Self {
        self.memory_budget = bytes;
        self
    }

    pub fn page_size(mut self, page_size: u32) -> Self {
        self.page_size = Some(page_size);
        self
    }
}

#[derive(Clone, Debug)]
pub struct CompactResult {
    pub previous_revision: u64,
    pub new_revision: u64,
    pub compacted_through: u64,
    pub input_rows: usize,
    pub output_rows: usize,
    pub input_vectors: usize,
    pub replacement_path: PathBuf,
    pub manifest_path: PathBuf,
    pub pages_flushed: usize,
    pub frames_written: usize,
    pub peak_buffered_bytes: usize,
    pub memory_budget_bytes: usize,
    pub staging_directory: PathBuf,
}

pub struct Compactor;

impl Compactor {
    /// Streams the pinned view into a replacement segment without ever
    /// materializing the full row set. Row ids, delete dominance and
    /// dictionary encoding stay deterministic across batches, and the
    /// manifest is swapped only after a complete, verified replacement is
    /// durable at its final path.
    pub fn compact(catalog: &Catalog, options: CompactOptions) -> Result<CompactResult> {
        let view = catalog.pin()?;
        if let Some(expected) = options.expected_revision {
            if expected != view.revision() {
                return Err(CellRevError::Conflict(format!(
                    "expected revision {expected}, pinned {}",
                    view.revision()
                )));
            }
        }
        ensure_output_in_catalog(catalog, &options.output_path)?;
        if options.output_path.exists() {
            return Err(CellRevError::Conflict(format!(
                "replacement {} already exists",
                options.output_path.display()
            )));
        }
        if options.fault_point == FaultPoint::BeforeSegmentWrite {
            return Err(CellRevError::InjectedFailure(
                "compaction stopped before replacement write".into(),
            ));
        }
        let plan = CompactionPlan::full(&view)?;
        let page_size = options
            .page_size
            .unwrap_or_else(|| view.segment().page_size());
        let budget = MemoryBudget::new(options.memory_budget)?;
        let (token, staging_directory) = Staging::create(catalog)?;
        let partial_path = Staging::partial_path(&staging_directory);
        let mut writer = StreamingSegmentWriter::new(
            &partial_path,
            view.segment().segment_id(),
            view.segment().schema().clone(),
            page_size,
            budget,
        )?;

        let mut metrics = ScanMetrics::default();
        let mut pushed = 0usize;
        for base in view.segment().rows() {
            if let Some(row) = materialize_row(&view, base, &mut metrics)? {
                writer.push_row(row)?;
                pushed += 1;
                if options.fault_point == FaultPoint::DuringSegmentWrite {
                    drop(writer);
                    return Err(CellRevError::InjectedFailure(format!(
                        "compaction crashed mid-write after {pushed} row(s); staged segment in {} has no completion trailer",
                        staging_directory.display()
                    )));
                }
            }
        }
        let finish = writer.finish()?;
        debug_assert!(finish.peak_buffered <= options.memory_budget);

        let marker = CompactionMarker::from_plan(
            &plan,
            options.output_path.clone(),
            page_size,
            options.memory_budget,
            view.segment().schema_fingerprint(),
        );
        Staging::write_marker(&staging_directory, &marker)?;

        // The staged file is now complete; prove it round-trips through the
        // production readers before anything is renamed or published.
        let reopened = Segment::open(&partial_path)?;
        if reopened.segment_id() != view.segment().segment_id()
            || reopened.schema() != view.segment().schema()
        {
            return Err(CellRevError::InvalidFormat(
                "replacement identity did not round-trip before publication".into(),
            ));
        }
        // Value-by-value check against the independent row interpreter rather
        // than trusting the same write path that produced the file.
        let expected = crate::verify::SlowInterpreter::materialize(&view)?;
        if reopened.rows() != expected {
            return Err(CellRevError::InvalidFormat(
                "replacement rows differ from the slow pinned-view interpreter".into(),
            ));
        }

        // Publish within the catalog (same filesystem -> atomic rename).
        std::fs::rename(&partial_path, &options.output_path).map_err(|error| {
            CellRevError::io(&options.output_path, error)
        })?;
        if let Some(parent) = options.output_path.parent() {
            let _ = crate::segment::codec::sync_directory(parent);
        }

        if options.fault_point == FaultPoint::AfterSegmentWriteBeforePublish {
            return Err(CellRevError::InjectedFailure(
                "compaction stopped after durable replacement and before manifest swap".into(),
            ));
        }
        let watermark = view.max_generation();
        let receipt = catalog.replace_after_compaction(
            view.revision(),
            &options.output_path,
            watermark,
            &[],
        )?;
        if options.fault_point == FaultPoint::AfterPublish {
            return Err(CellRevError::InjectedFailure(format!(
                "compaction published revision {} before injected stop",
                receipt.revision
            )));
        }

        Staging::remove_staging_directory(&staging_directory)?;
        Ok(build_result(
            &view,
            pushed,
            &finish,
            &options.output_path,
            receipt,
            watermark,
            staging_directory,
            options.memory_budget,
            token,
        ))
    }

    /// Publishes complete staged replacements and discards unfinished ones.
    pub fn recover_pending(catalog: &Catalog) -> Result<Vec<StagedRecovery>> {
        Staging::recover_pending(catalog)
    }

    /// Removes every staging artifact without publishing.
    pub fn abandon_staged(catalog: &Catalog) -> Result<Vec<String>> {
        Staging::abandon_pending(catalog)
    }

    pub fn list_staged(catalog: &Catalog) -> Result<Vec<StagedCompaction>> {
        Staging::list_pending(catalog)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_result(
    view: &crate::visibility::PinnedView,
    output_rows: usize,
    finish: &crate::segment::StreamingFinish,
    replacement_path: &Path,
    receipt: PublishReceipt,
    watermark: u64,
    staging_directory: PathBuf,
    memory_budget: usize,
    _token: String,
) -> CompactResult {
    CompactResult {
        previous_revision: view.revision(),
        new_revision: receipt.revision,
        compacted_through: watermark,
        input_rows: view.segment().row_count(),
        output_rows,
        input_vectors: view.vectors().len(),
        replacement_path: replacement_path.to_path_buf(),
        manifest_path: receipt.manifest_path,
        pages_flushed: finish.frames,
        frames_written: finish.frames,
        peak_buffered_bytes: finish.peak_buffered,
        memory_budget_bytes: memory_budget,
        staging_directory,
    }
}

fn ensure_output_in_catalog(catalog: &Catalog, output: &Path) -> Result<()> {
    let parent = output
        .parent()
        .ok_or_else(|| CellRevError::Manifest("compaction output has no parent".into()))?;
    std::fs::create_dir_all(parent).map_err(|error| CellRevError::io(parent, error))?;
    let root = std::fs::canonicalize(catalog.root())
        .map_err(|error| CellRevError::io(catalog.root(), error))?;
    let parent = std::fs::canonicalize(parent).map_err(|error| CellRevError::io(parent, error))?;
    if !parent.starts_with(&root) {
        return Err(CellRevError::Manifest(format!(
            "compaction output {} is outside catalog {}",
            output.display(),
            root.display()
        )));
    }
    Ok(())
}
