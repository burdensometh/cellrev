use crate::error::{CellRevError, Result};
use crate::visibility::PinnedView;
use std::collections::BTreeSet;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VectorDisposition {
    pub generation: u64,
    pub operation_id: String,
    pub compact: bool,
    pub reason: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactionPlan {
    pub source_revision: u64,
    pub source_segment_id: String,
    pub source_row_count: usize,
    pub requested_watermark: u64,
    pub previous_watermark: u64,
    pub compacted_generations: Vec<u64>,
    pub retained_generations: Vec<u64>,
    pub dispositions: Vec<VectorDisposition>,
    pub estimated_touched_rows: usize,
    pub estimated_update_cells: usize,
    pub estimated_deletes: usize,
}

impl CompactionPlan {
    pub fn full(view: &PinnedView) -> Result<Self> {
        Self::through(view, view.max_generation())
    }

    pub fn through(view: &PinnedView, watermark: u64) -> Result<Self> {
        if watermark < view.manifest().compacted_through {
            return Err(CellRevError::Manifest(format!(
                "requested watermark {watermark} precedes compacted watermark {}",
                view.manifest().compacted_through
            )));
        }
        if watermark > view.max_generation() {
            return Err(CellRevError::Manifest(format!(
                "requested watermark {watermark} exceeds visible generation {}",
                view.max_generation()
            )));
        }
        let mut compacted_generations = Vec::new();
        let mut retained_generations = Vec::new();
        let mut dispositions = Vec::new();
        let mut touched_rows = BTreeSet::new();
        let mut estimated_update_cells = 0;
        let mut estimated_deletes = 0;
        for vector in view.vectors() {
            let compact = vector.generation() <= watermark;
            if compact {
                compacted_generations.push(vector.generation());
                touched_rows.extend(vector.updates().keys().copied());
                touched_rows.extend(vector.deletes().iter().copied());
                estimated_update_cells += vector
                    .updates()
                    .values()
                    .map(|cells| cells.len())
                    .sum::<usize>();
                estimated_deletes += vector.deletes().len();
            } else {
                retained_generations.push(vector.generation());
            }
            dispositions.push(VectorDisposition {
                generation: vector.generation(),
                operation_id: vector.operation_id().to_owned(),
                compact,
                reason: if compact {
                    format!("generation is at or below watermark {watermark}")
                } else {
                    format!("generation is newer than watermark {watermark}")
                },
            });
        }
        Ok(Self {
            source_revision: view.revision(),
            source_segment_id: view.segment().segment_id().to_owned(),
            source_row_count: view.segment().row_count(),
            requested_watermark: watermark,
            previous_watermark: view.manifest().compacted_through,
            compacted_generations,
            retained_generations,
            dispositions,
            estimated_touched_rows: touched_rows.len(),
            estimated_update_cells,
            estimated_deletes,
        })
    }

    pub fn is_noop(&self) -> bool {
        self.compacted_generations.is_empty()
    }

    pub fn validates(&self, view: &PinnedView) -> bool {
        self.source_revision == view.revision()
            && self.source_segment_id == view.segment().segment_id()
            && self.requested_watermark <= view.max_generation()
            && self.previous_watermark == view.manifest().compacted_through
    }

    pub fn explanation(&self) -> Vec<String> {
        let mut lines = vec![format!(
            "source_revision={} segment={} watermark={} compacted={:?} retained={:?}",
            self.source_revision,
            self.source_segment_id,
            self.requested_watermark,
            self.compacted_generations,
            self.retained_generations
        )];
        lines.extend(self.dispositions.iter().map(|vector| {
            format!(
                "generation={} operation={} action={} reason={}",
                vector.generation,
                vector.operation_id,
                if vector.compact { "compact" } else { "retain" },
                vector.reason
            )
        }));
        lines
    }
}
