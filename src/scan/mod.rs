use crate::error::{CellRevError, Result};
use crate::segment::{PageStats, ZoneMap};
use crate::types::{Row, Schema, Value};
use crate::visibility::PinnedView;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

mod plan;

pub use plan::{PageDecision, PageDecisionKind, ScanPlan, ScanPlanner};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Predicate {
    All,
    Compare {
        column: usize,
        op: CompareOp,
        value: Value,
    },
    IsNull {
        column: usize,
    },
    IsNotNull {
        column: usize,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
}

impl Predicate {
    pub fn compare(column: usize, op: CompareOp, value: Value) -> Self {
        Self::Compare { column, op, value }
    }

    pub fn and(self, other: Predicate) -> Self {
        Self::And(Box::new(self), Box::new(other))
    }

    pub fn or(self, other: Predicate) -> Self {
        Self::Or(Box::new(self), Box::new(other))
    }

    pub fn negate(self) -> Self {
        Self::Not(Box::new(self))
    }

    pub fn validate(&self, schema: &Schema) -> Result<()> {
        match self {
            Predicate::All => Ok(()),
            Predicate::Compare { column, value, .. } => {
                let definition = schema.column(*column)?;
                if value.is_null() {
                    return Err(CellRevError::Predicate(
                        "use IsNull rather than comparing with null".into(),
                    ));
                }
                definition.validate(value)
            }
            Predicate::IsNull { column } | Predicate::IsNotNull { column } => {
                schema.column(*column).map(|_| ())
            }
            Predicate::And(left, right) | Predicate::Or(left, right) => {
                left.validate(schema)?;
                right.validate(schema)
            }
            Predicate::Not(inner) => inner.validate(schema),
        }
    }

    pub fn referenced_columns(&self, output: &mut BTreeSet<usize>) {
        match self {
            Predicate::All => {}
            Predicate::Compare { column, .. }
            | Predicate::IsNull { column }
            | Predicate::IsNotNull { column } => {
                output.insert(*column);
            }
            Predicate::And(left, right) | Predicate::Or(left, right) => {
                left.referenced_columns(output);
                right.referenced_columns(output);
            }
            Predicate::Not(inner) => inner.referenced_columns(output),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScanOptions {
    pub predicate: Predicate,
    pub projection: Vec<usize>,
    pub limit: Option<usize>,
    pub enable_pruning: bool,
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self {
            predicate: Predicate::All,
            projection: Vec::new(),
            limit: None,
            enable_pruning: true,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ScanMetrics {
    pub pages_considered: u64,
    pub pages_skipped: u64,
    pub base_rows_considered: u64,
    pub rows_materialized: u64,
    pub rows_returned: u64,
    pub delta_vectors_consulted: u64,
    pub delta_cells_applied: u64,
    pub deleted_rows_seen: u64,
    pub delta_pages_skipped_by_summary: u64,
}

#[derive(Clone, Debug)]
pub struct ScanResult {
    pub rows: Vec<Row>,
    pub projection: Vec<usize>,
    pub metrics: ScanMetrics,
}

pub struct Scanner;

impl Scanner {
    pub fn scan(view: &PinnedView, mut options: ScanOptions) -> Result<ScanResult> {
        let schema = view.segment().schema();
        options.predicate.validate(schema)?;
        if options.projection.is_empty() {
            options.projection = (0..schema.len()).collect();
        }
        let mut projection_seen = BTreeSet::new();
        for column in &options.projection {
            schema.column(*column)?;
            if !projection_seen.insert(*column) {
                return Err(CellRevError::Predicate(format!(
                    "projection repeats column {column}"
                )));
            }
        }
        let mut metrics = ScanMetrics::default();
        let mut output = Vec::new();
        let page_size = view.segment().page_size() as usize;
        for (page_index, page) in view.segment().pages().iter().enumerate() {
            metrics.pages_considered += 1;
            if options.enable_pruning
                && !page_may_match(view, page_index, page, &options.predicate, &mut metrics)?
            {
                metrics.pages_skipped += 1;
                continue;
            }
            let start = page_index * page_size;
            let end = (start + page_size).min(view.segment().rows().len());
            for base in &view.segment().rows()[start..end] {
                metrics.base_rows_considered += 1;
                if let Some(row) = materialize_row(view, base, &mut metrics)? {
                    metrics.rows_materialized += 1;
                    if evaluate(&options.predicate, &row.values) == Truth::True {
                        let values = options
                            .projection
                            .iter()
                            .map(|column| row.values[*column].clone())
                            .collect();
                        output.push(Row::new(row.row_id, values));
                        metrics.rows_returned += 1;
                        if options.limit == Some(output.len()) {
                            return Ok(ScanResult {
                                rows: output,
                                projection: options.projection,
                                metrics,
                            });
                        }
                    }
                }
            }
        }
        Ok(ScanResult {
            rows: output,
            projection: options.projection,
            metrics,
        })
    }

    pub fn materialize_all(view: &PinnedView) -> Result<Vec<Row>> {
        let result = Self::scan(
            view,
            ScanOptions {
                enable_pruning: false,
                ..ScanOptions::default()
            },
        )?;
        Ok(result.rows)
    }
}

pub(crate) fn materialize_row(
    view: &PinnedView,
    base: &Row,
    metrics: &mut ScanMetrics,
) -> Result<Option<Row>> {
    let mut values = base.values.clone();
    let mut deleted = false;
    for vector in view.vectors() {
        metrics.delta_vectors_consulted += 1;
        if vector.deletes().contains(&base.row_id) {
            deleted = true;
            metrics.deleted_rows_seen += 1;
        }
        if let Some(cells) = vector.updates().get(&base.row_id) {
            if !deleted {
                for (column, value) in cells {
                    let target = values.get_mut(*column).ok_or_else(|| {
                        CellRevError::Delta(format!("delta column {column} is out of range"))
                    })?;
                    *target = value.clone();
                    metrics.delta_cells_applied += 1;
                }
            }
        }
    }
    if deleted {
        Ok(None)
    } else {
        Ok(Some(Row::new(base.row_id, values)))
    }
}

fn page_may_match(
    view: &PinnedView,
    page_index: usize,
    page: &PageStats,
    predicate: &Predicate,
    metrics: &mut ScanMetrics,
) -> Result<bool> {
    if zone_may_match(predicate, page) {
        return Ok(true);
    }
    // The persisted page summary answers the overlay question directly: if the
    // merged base+overlay bounds cannot match, skip without interpreting any
    // delta row on this page. This is the common case that used to force a
    // row-by-row explanation of the whole page.
    if let Some(summary) = view.index().page(page_index) {
        if !effective_zone_may_match(predicate, page, summary) {
            metrics.delta_pages_skipped_by_summary += 1;
            return Ok(false);
        }
        if summary.has_touches() {
            // Only live touched rows can differ from the base, and the summary
            // knows exactly which those are. Materialize those and test them
            // rather than walking every visible vector for the entire page.
            for row_id in summary.live_touched_rows() {
                let base = view.segment().row(row_id).ok_or_else(|| {
                    CellRevError::Row(format!("missing touched row {row_id}"))
                })?;
                if let Some(row) = materialize_row(view, base, metrics)? {
                    if evaluate(predicate, &row.values) == Truth::True {
                        return Ok(true);
                    }
                }
            }
            return Ok(false);
        }
    }
    let page_size = view.segment().page_size() as usize;
    let start = page_index * page_size;
    let end = (start + page_size).min(view.segment().rows().len());
    let touched: BTreeSet<u64> = view
        .vectors()
        .iter()
        .flat_map(|vector| {
            vector
                .updates()
                .keys()
                .chain(vector.deletes().iter())
                .copied()
        })
        .filter(|row_id| {
            view.segment().rows()[start..end]
                .binary_search_by_key(row_id, |row| row.row_id)
                .is_ok()
        })
        .collect();
    for row_id in touched {
        let base = view
            .segment()
            .row(row_id)
            .ok_or_else(|| CellRevError::Row(format!("missing touched row {row_id}")))?;
        if let Some(row) = materialize_row(view, base, metrics)? {
            if evaluate(predicate, &row.values) == Truth::True {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Conservative test: can any *live* row on this page match the predicate
/// once delta overrides are folded in? The base zone map has already been
/// excluded, so this only needs the overlay values. Zone bounds are merged
/// conservatively (updated values are unioned with base bounds, and deleted
/// rows still contribute their base values): a superset zone that cannot match
/// is a safe skip, never a false negative.
fn effective_zone_may_match(
    predicate: &Predicate,
    page: &PageStats,
    summary: &crate::delta::PageDeltaSummary,
) -> bool {
    match predicate {
        Predicate::All => true,
        Predicate::Compare { column, op, value } => merged_column_zone(page, summary, *column)
            .map(|zone| compare_zone(&zone, *op, value))
            .unwrap_or(true),
        Predicate::IsNull { column } => merged_column_zone(page, summary, *column)
            .map(|zone| zone.null_count > 0)
            .unwrap_or(true),
        Predicate::IsNotNull { column } => merged_column_zone(page, summary, *column)
            .map(|zone| zone.non_null_count > 0)
            .unwrap_or(true),
        Predicate::And(left, right) => {
            effective_zone_may_match(left, page, summary)
                && effective_zone_may_match(right, page, summary)
        }
        Predicate::Or(left, right) => {
            effective_zone_may_match(left, page, summary)
                || effective_zone_may_match(right, page, summary)
        }
        Predicate::Not(_) => true,
    }
}

fn merged_column_zone(
    page: &PageStats,
    summary: &crate::delta::PageDeltaSummary,
    column: usize,
) -> Option<ZoneMap> {
    let base = page.columns.get(column)?;
    let Some(overlay) = summary.column_zone(column) else {
        return Some(base.clone());
    };
    // A column where the live overlay is all-null contributes no comparable
    // bounds; the merged bounds stay exactly those of the base. Updated rows
    // in this column are nulls, which zone comparison already treats as
    // non-matching, so no widening is required.
    let min = match (&base.min, &overlay.min) {
        (Some(left), Some(right)) => Some(match left.same_type_compare(right) {
            Some(std::cmp::Ordering::Greater) => right.clone(),
            _ => left.clone(),
        }),
        (Some(value), None) | (None, Some(value)) => Some(value.clone()),
        (None, None) => None,
    };
    let max = match (&base.max, &overlay.max) {
        (Some(left), Some(right)) => Some(match left.same_type_compare(right) {
            Some(std::cmp::Ordering::Less) => right.clone(),
            _ => left.clone(),
        }),
        (Some(value), None) | (None, Some(value)) => Some(value.clone()),
        (None, None) => None,
    };
    // Bounds union covers untouched rows (base values), touched rows whose
    // updated column is elsewhere (base values), and live updated rows
    // (overlay values). Null counts are added as an upper bound: required so a
    // freshly null-updated column still widens `IsNull`, and never consulted by
    // range comparisons, which ignore nulls.
    Some(ZoneMap {
        min,
        max,
        null_count: base.null_count.saturating_add(overlay.null_count),
        non_null_count: base.non_null_count.saturating_add(overlay.non_null_count),
    })
}

pub(crate) fn zone_may_match(predicate: &Predicate, page: &PageStats) -> bool {
    match predicate {
        Predicate::All => true,
        Predicate::Compare { column, op, value } => page
            .columns
            .get(*column)
            .map(|zone| compare_zone(zone, *op, value))
            .unwrap_or(true),
        Predicate::IsNull { column } => page
            .columns
            .get(*column)
            .map(|zone| zone.null_count > 0)
            .unwrap_or(true),
        Predicate::IsNotNull { column } => page
            .columns
            .get(*column)
            .map(|zone| zone.non_null_count > 0)
            .unwrap_or(true),
        Predicate::And(left, right) => zone_may_match(left, page) && zone_may_match(right, page),
        Predicate::Or(left, right) => zone_may_match(left, page) || zone_may_match(right, page),
        Predicate::Not(_) => true,
    }
}

fn compare_zone(zone: &ZoneMap, op: CompareOp, value: &Value) -> bool {
    let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
        return false;
    };
    let min_cmp = min.same_type_compare(value);
    let max_cmp = max.same_type_compare(value);
    match (op, min_cmp, max_cmp) {
        (CompareOp::Eq, Some(min), Some(max)) => !min.is_gt() && !max.is_lt(),
        (CompareOp::Ne, Some(_), Some(_)) => !(min == value && max == value),
        (CompareOp::Lt, Some(min), _) => min.is_lt(),
        (CompareOp::Le, Some(min), _) => !min.is_gt(),
        (CompareOp::Gt, _, Some(max)) => max.is_gt(),
        (CompareOp::Ge, _, Some(max)) => !max.is_lt(),
        _ => true,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Truth::False, _) | (_, Truth::False) => Truth::False,
            (Truth::True, Truth::True) => Truth::True,
            _ => Truth::Unknown,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Truth::True, _) | (_, Truth::True) => Truth::True,
            (Truth::False, Truth::False) => Truth::False,
            _ => Truth::Unknown,
        }
    }

    fn not(self) -> Self {
        match self {
            Truth::True => Truth::False,
            Truth::False => Truth::True,
            Truth::Unknown => Truth::Unknown,
        }
    }
}

/// Predicate truth in the ordinary two-valued sense used by result rows:
/// `Unknown` (null comparison) is treated as not matching.
pub fn predicate_matches(predicate: &Predicate, values: &[Value]) -> bool {
    evaluate(predicate, values) == Truth::True
}

fn evaluate(predicate: &Predicate, values: &[Value]) -> Truth {
    match predicate {
        Predicate::All => Truth::True,
        Predicate::Compare { column, op, value } => values
            .get(*column)
            .map(|actual| compare_value(actual, *op, value))
            .unwrap_or(Truth::False),
        Predicate::IsNull { column } => values
            .get(*column)
            .map(|value| {
                if value.is_null() {
                    Truth::True
                } else {
                    Truth::False
                }
            })
            .unwrap_or(Truth::False),
        Predicate::IsNotNull { column } => values
            .get(*column)
            .map(|value| {
                if value.is_null() {
                    Truth::False
                } else {
                    Truth::True
                }
            })
            .unwrap_or(Truth::False),
        Predicate::And(left, right) => evaluate(left, values).and(evaluate(right, values)),
        Predicate::Or(left, right) => evaluate(left, values).or(evaluate(right, values)),
        Predicate::Not(inner) => evaluate(inner, values).not(),
    }
}

fn compare_value(actual: &Value, op: CompareOp, expected: &Value) -> Truth {
    if actual.is_null() || expected.is_null() {
        return Truth::Unknown;
    }
    let Some(ordering) = actual.same_type_compare(expected) else {
        return Truth::False;
    };
    let matches = match op {
        CompareOp::Eq => ordering == Ordering::Equal,
        CompareOp::Ne => ordering != Ordering::Equal,
        CompareOp::Lt => ordering == Ordering::Less,
        CompareOp::Le => ordering != Ordering::Greater,
        CompareOp::Gt => ordering == Ordering::Greater,
        CompareOp::Ge => ordering != Ordering::Less,
    };
    if matches {
        Truth::True
    } else {
        Truth::False
    }
}

pub fn exact_rows_by_id(rows: &[Row]) -> BTreeMap<u64, Vec<Value>> {
    rows.iter()
        .map(|row| (row.row_id, row.values.clone()))
        .collect()
}
