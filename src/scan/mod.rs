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

/// Abstract, three-valued summary of a predicate over the *base* rows of one
/// page.
///
/// `may_true` means it is possible that some base row evaluates to TRUE and
/// `may_false` means it is possible that some base row evaluates to FALSE. Both
/// are conservative over-approximations: when a flag is `false` the corresponding
/// outcome is impossible. Rows whose comparison is UNKNOWN because a collation
/// column is NULL contribute to neither flag, so UNKNOWN is never mistaken for
/// TRUE.
///
/// Keeping both flags lets `NOT` be handled soundly: NOT flips TRUE and FALSE
/// while leaving UNKNOWN fixed, so `not()` simply swaps the two flags.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ZoneTruth {
    pub(crate) may_true: bool,
    pub(crate) may_false: bool,
}

impl ZoneTruth {
    /// No base row can be TRUE or FALSE (e.g. every row is NULL for a
    /// comparison column). A page with this truth contributes no matched row.
    const NEVER: Self = Self {
        may_true: false,
        may_false: false,
    };

    /// At least one base row may be TRUE and at least one may be FALSE.
    const MAYBE: Self = Self {
        may_true: true,
        may_false: true,
    };

    /// Every base row is TRUE (`Predicate::All`).
    const ALWAYS_TRUE: Self = Self {
        may_true: true,
        may_false: false,
    };

    fn and(self, other: Self) -> Self {
        Self {
            // A row is TRUE only when both sides are TRUE on that same row.
            may_true: self.may_true && other.may_true,
            // A single FALSE side makes the conjunction FALSE for its row.
            may_false: self.may_false || other.may_false,
        }
    }

    fn or(self, other: Self) -> Self {
        Self {
            // A single TRUE side makes the disjunction TRUE for its row.
            may_true: self.may_true || other.may_true,
            // A row is FALSE only when both sides are FALSE on that same row.
            may_false: self.may_false && other.may_false,
        }
    }

    fn not(self) -> Self {
        // Three-valued NOT: TRUE <-> FALSE, UNKNOWN stays UNKNOWN. Swapping the
        // flags therefore preserves the exact `IS NULL` / `IS NOT NULL`
        // complement and never promotes UNKNOWN to TRUE.
        Self {
            may_true: self.may_false,
            may_false: self.may_true,
        }
    }
}

pub(crate) fn zone_truth(predicate: &Predicate, page: &PageStats) -> ZoneTruth {
    match predicate {
        Predicate::All => ZoneTruth::ALWAYS_TRUE,
        Predicate::Compare { column, op, value } => page
            .columns
            .get(*column)
            .map(|zone| compare_zone_truth(zone, *op, value))
            .unwrap_or(ZoneTruth::MAYBE),
        Predicate::IsNull { column } => page
            .columns
            .get(*column)
            .map(|zone| ZoneTruth {
                may_true: zone.null_count > 0,
                may_false: zone.non_null_count > 0,
            })
            .unwrap_or(ZoneTruth::MAYBE),
        Predicate::IsNotNull { column } => page
            .columns
            .get(*column)
            .map(|zone| ZoneTruth {
                may_true: zone.non_null_count > 0,
                may_false: zone.null_count > 0,
            })
            .unwrap_or(ZoneTruth::MAYBE),
        Predicate::And(left, right) => zone_truth(left, page).and(zone_truth(right, page)),
        Predicate::Or(left, right) => zone_truth(left, page).or(zone_truth(right, page)),
        Predicate::Not(inner) => zone_truth(inner, page).not(),
    }
}

/// True when some base row of the page may satisfy the predicate. This is the
/// only direction needed to decide whether the base page itself can be skipped.
pub(crate) fn zone_may_match(predicate: &Predicate, page: &PageStats) -> bool {
    zone_truth(predicate, page).may_true
}

fn compare_zone_truth(zone: &ZoneMap, op: CompareOp, value: &Value) -> ZoneTruth {
    // NULLs never compare TRUE or FALSE: every NULL comparison is UNKNOWN. When
    // the page holds no non-null value, no comparison can therefore match and
    // none can be FALSE either.
    let (Some(min), Some(max)) = (&zone.min, &zone.max) else {
        return ZoneTruth::NEVER;
    };
    let (Some(min_cmp), Some(max_cmp)) = (
        min.same_type_compare(value),
        max.same_type_compare(value),
    ) else {
        // Defensive: a type mismatch cannot be decided from statistics, so do
        // not claim the page is excludable.
        return ZoneTruth::MAYBE;
    };
    let value_within_bounds = min_cmp != Ordering::Greater && max_cmp != Ordering::Less;
    let all_non_null_equal_value = min_cmp == Ordering::Equal && max_cmp == Ordering::Equal;
    match op {
        CompareOp::Eq => ZoneTruth {
            may_true: value_within_bounds,
            may_false: !all_non_null_equal_value,
        },
        CompareOp::Ne => ZoneTruth {
            may_true: !all_non_null_equal_value,
            may_false: value_within_bounds,
        },
        CompareOp::Lt => ZoneTruth {
            may_true: min_cmp == Ordering::Less,
            may_false: max_cmp != Ordering::Less,
        },
        CompareOp::Le => ZoneTruth {
            may_true: min_cmp != Ordering::Greater,
            may_false: max_cmp == Ordering::Greater,
        },
        CompareOp::Gt => ZoneTruth {
            may_true: max_cmp == Ordering::Greater,
            may_false: min_cmp != Ordering::Greater,
        },
        CompareOp::Ge => ZoneTruth {
            may_true: max_cmp != Ordering::Less,
            may_false: min_cmp == Ordering::Less,
        },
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
