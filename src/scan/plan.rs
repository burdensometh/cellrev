use super::{effective_zone_may_match, zone_may_match, ScanOptions};
use crate::error::{CellRevError, Result};
use crate::visibility::PinnedView;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageDecisionKind {
    ReadBaseMayMatch,
    ReadDeltaMayEnter,
    ReadPruningDisabled,
    SkipProvenEmpty,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageDecision {
    pub page_index: usize,
    pub first_row_id: u64,
    pub last_row_id: u64,
    pub base_row_count: u32,
    pub decision: PageDecisionKind,
    pub touching_generations: Vec<u64>,
    pub touching_rows: Vec<u64>,
    pub reason: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanPlan {
    pub manifest_revision: u64,
    pub segment_id: String,
    pub predicate_columns: Vec<usize>,
    pub projection: Vec<usize>,
    pub pages: Vec<PageDecision>,
    pub planned_reads: usize,
    pub planned_skips: usize,
    pub visible_generations: Vec<u64>,
}

impl ScanPlan {
    pub fn decision(&self, page_index: usize) -> Option<&PageDecision> {
        self.pages.iter().find(|page| page.page_index == page_index)
    }

    pub fn rows_behind_reads(&self) -> u64 {
        self.pages
            .iter()
            .filter(|page| page.decision != PageDecisionKind::SkipProvenEmpty)
            .map(|page| u64::from(page.base_row_count))
            .sum()
    }

    pub fn explain_lines(&self) -> Vec<String> {
        let mut lines = Vec::with_capacity(self.pages.len() + 1);
        lines.push(format!(
            "revision={} segment={} generations={:?} projection={:?}",
            self.manifest_revision, self.segment_id, self.visible_generations, self.projection
        ));
        for page in &self.pages {
            lines.push(format!(
                "page={} rows={}..={} decision={:?} generations={:?} reason={}",
                page.page_index,
                page.first_row_id,
                page.last_row_id,
                page.decision,
                page.touching_generations,
                page.reason
            ));
        }
        lines
    }
}

pub struct ScanPlanner;

impl ScanPlanner {
    pub fn plan(view: &PinnedView, options: &ScanOptions) -> Result<ScanPlan> {
        let schema = view.segment().schema();
        options.predicate.validate(schema)?;
        let projection = if options.projection.is_empty() {
            (0..schema.len()).collect::<Vec<_>>()
        } else {
            let mut seen = BTreeSet::new();
            for column in &options.projection {
                schema.column(*column)?;
                if !seen.insert(*column) {
                    return Err(CellRevError::Predicate(format!(
                        "projection repeats column {column}"
                    )));
                }
            }
            options.projection.clone()
        };
        let mut predicate_columns = BTreeSet::new();
        options.predicate.referenced_columns(&mut predicate_columns);
        let mut pages = Vec::with_capacity(view.segment().pages().len());
        let mut planned_reads = 0;
        let mut planned_skips = 0;
        for (page_index, page) in view.segment().pages().iter().enumerate() {
            // Touching rows and generations come straight from the persisted
            // page summary, so planning no longer rescans every delta vector
            // for every page.
            let (touching_generations, touching_rows) = match view.index().page(page_index) {
                Some(summary) if summary.has_touches() => (
                    vec![summary.first_generation, summary.last_generation],
                    summary.touched_rows.iter().copied().collect::<Vec<_>>(),
                ),
                _ => (Vec::new(), Vec::new()),
            };
            let base_may_match = zone_may_match(&options.predicate, page);
            let (decision, reason) = if !options.enable_pruning {
                (
                    PageDecisionKind::ReadPruningDisabled,
                    "pruning is disabled for this scan".to_owned(),
                )
            } else if base_may_match {
                (
                    PageDecisionKind::ReadBaseMayMatch,
                    "base zone maps cannot exclude the predicate".to_owned(),
                )
            } else if let Some(summary) = view.index().page(page_index) {
                if !effective_zone_may_match(&options.predicate, page, summary) {
                    (
                        PageDecisionKind::SkipProvenEmpty,
                        "base zone maps exclude the predicate and the page delta summary keeps every live update outside its bounds".to_owned(),
                    )
                } else if summary.has_touches() {
                    (
                        PageDecisionKind::ReadDeltaMayEnter,
                        "base bounds exclude the predicate but the page delta summary admits overlay values".to_owned(),
                    )
                } else {
                    (
                        PageDecisionKind::SkipProvenEmpty,
                        "base bounds exclude the predicate and no visible delta touches the page".to_owned(),
                    )
                }
            } else if !touching_rows.is_empty() {
                (
                    PageDecisionKind::ReadDeltaMayEnter,
                    "base bounds exclude the predicate but visible deltas touch the page"
                        .to_owned(),
                )
            } else {
                (
                    PageDecisionKind::SkipProvenEmpty,
                    "base bounds exclude the predicate and no visible delta touches the page"
                        .to_owned(),
                )
            };
            if decision == PageDecisionKind::SkipProvenEmpty {
                planned_skips += 1;
            } else {
                planned_reads += 1;
            }
            pages.push(PageDecision {
                page_index,
                first_row_id: page.first_ordinal,
                last_row_id: page.last_ordinal,
                base_row_count: page.row_count,
                decision,
                touching_generations,
                touching_rows,
                reason,
            });
        }
        Ok(ScanPlan {
            manifest_revision: view.revision(),
            segment_id: view.segment().segment_id().to_owned(),
            predicate_columns: predicate_columns.into_iter().collect(),
            projection,
            pages,
            planned_reads,
            planned_skips,
            visible_generations: view
                .vectors()
                .iter()
                .map(|vector| vector.generation())
                .collect(),
        })
    }
}
