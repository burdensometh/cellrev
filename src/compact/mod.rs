use crate::error::{CellRevError, Result};
use crate::scan::Scanner;
use crate::segment::Segment;
use crate::visibility::{Catalog, PublishReceipt};
use std::path::{Path, PathBuf};

mod plan;

pub use plan::{CompactionPlan, VectorDisposition};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultPoint {
    None,
    BeforeSegmentWrite,
    AfterSegmentWriteBeforePublish,
    AfterPublish,
}

#[derive(Clone, Debug)]
pub struct CompactOptions {
    pub output_path: PathBuf,
    pub expected_revision: Option<u64>,
    pub page_size: Option<u32>,
    pub fault_point: FaultPoint,
}

impl CompactOptions {
    pub fn new(output_path: impl Into<PathBuf>) -> Self {
        Self {
            output_path: output_path.into(),
            expected_revision: None,
            page_size: None,
            fault_point: FaultPoint::None,
        }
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
}

pub struct Compactor;

impl Compactor {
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
        let rows = Scanner::materialize_all(&view)?;
        let page_size = options
            .page_size
            .unwrap_or_else(|| view.segment().page_size());
        let replacement = Segment::from_materialized(
            view.segment().segment_id(),
            view.segment().schema().clone(),
            rows,
            page_size,
        )?;
        replacement.write(&options.output_path)?;
        let reopened = Segment::open(&options.output_path)?;
        if reopened.rows() != replacement.rows()
            || reopened.segment_id() != replacement.segment_id()
            || reopened.schema() != replacement.schema()
        {
            return Err(CellRevError::InvalidFormat(
                "replacement did not round-trip before publication".into(),
            ));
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
        Ok(build_result(
            &view,
            &replacement,
            &options.output_path,
            receipt,
            watermark,
        ))
    }
}

fn build_result(
    view: &crate::visibility::PinnedView,
    replacement: &Segment,
    replacement_path: &Path,
    receipt: PublishReceipt,
    watermark: u64,
) -> CompactResult {
    CompactResult {
        previous_revision: view.revision(),
        new_revision: receipt.revision,
        compacted_through: watermark,
        input_rows: view.segment().row_count(),
        output_rows: replacement.row_count(),
        input_vectors: view.vectors().len(),
        replacement_path: replacement_path.to_path_buf(),
        manifest_path: receipt.manifest_path,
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
