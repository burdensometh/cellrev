use super::SlowInterpreter;
use crate::error::Result;
use crate::segment::codec::checksum;
use crate::types::{Row, Value};
use crate::visibility::PinnedView;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotFingerprint {
    pub segment_id: String,
    pub revision: u64,
    pub max_generation: u64,
    pub row_count: usize,
    pub schema_fingerprint: u64,
    pub logical_checksum: u64,
}

impl SnapshotFingerprint {
    pub fn compute(view: &PinnedView) -> Result<Self> {
        let rows = SlowInterpreter::materialize(view)?;
        Ok(Self::from_rows(
            view.segment().segment_id(),
            view.revision(),
            view.max_generation(),
            view.segment().schema_fingerprint(),
            &rows,
        ))
    }

    pub fn from_rows(
        segment_id: impl Into<String>,
        revision: u64,
        max_generation: u64,
        schema_fingerprint: u64,
        rows: &[Row],
    ) -> Self {
        let logical_checksum = logical_checksum(rows);
        Self {
            segment_id: segment_id.into(),
            revision,
            max_generation,
            row_count: rows.len(),
            schema_fingerprint,
            logical_checksum,
        }
    }

    pub fn same_logical_rows(&self, other: &Self) -> bool {
        self.segment_id == other.segment_id
            && self.schema_fingerprint == other.schema_fingerprint
            && self.row_count == other.row_count
            && self.logical_checksum == other.logical_checksum
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CellDifference {
    pub column: usize,
    pub left: Value,
    pub right: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RowDifference {
    Added {
        row: Row,
    },
    Removed {
        row: Row,
    },
    Changed {
        row_id: u64,
        cells: Vec<CellDifference>,
    },
}

#[derive(Clone, Debug)]
pub struct SnapshotComparison {
    pub left: SnapshotFingerprint,
    pub right: SnapshotFingerprint,
    pub differences: Vec<RowDifference>,
}

impl SnapshotComparison {
    pub fn compare(left: &PinnedView, right: &PinnedView) -> Result<Self> {
        let left_rows = SlowInterpreter::materialize(left)?;
        let right_rows = SlowInterpreter::materialize(right)?;
        let left_fingerprint = SnapshotFingerprint::from_rows(
            left.segment().segment_id(),
            left.revision(),
            left.max_generation(),
            left.segment().schema_fingerprint(),
            &left_rows,
        );
        let right_fingerprint = SnapshotFingerprint::from_rows(
            right.segment().segment_id(),
            right.revision(),
            right.max_generation(),
            right.segment().schema_fingerprint(),
            &right_rows,
        );
        let left_map: BTreeMap<u64, &Row> = left_rows.iter().map(|row| (row.row_id, row)).collect();
        let right_map: BTreeMap<u64, &Row> =
            right_rows.iter().map(|row| (row.row_id, row)).collect();
        let row_ids: BTreeSet<u64> = left_map.keys().chain(right_map.keys()).copied().collect();
        let mut differences = Vec::new();
        for row_id in row_ids {
            match (left_map.get(&row_id), right_map.get(&row_id)) {
                (Some(left_row), None) => {
                    differences.push(RowDifference::Removed {
                        row: (**left_row).clone(),
                    });
                }
                (None, Some(right_row)) => {
                    differences.push(RowDifference::Added {
                        row: (**right_row).clone(),
                    });
                }
                (Some(left_row), Some(right_row)) => {
                    let cells = left_row
                        .values
                        .iter()
                        .zip(&right_row.values)
                        .enumerate()
                        .filter_map(|(column, (left, right))| {
                            if left == right {
                                None
                            } else {
                                Some(CellDifference {
                                    column,
                                    left: left.clone(),
                                    right: right.clone(),
                                })
                            }
                        })
                        .collect::<Vec<_>>();
                    if !cells.is_empty() {
                        differences.push(RowDifference::Changed { row_id, cells });
                    }
                }
                (None, None) => unreachable!("row id came from one map"),
            }
        }
        Ok(Self {
            left: left_fingerprint,
            right: right_fingerprint,
            differences,
        })
    }

    pub fn is_equal(&self) -> bool {
        self.differences.is_empty() && self.left.same_logical_rows(&self.right)
    }

    pub fn added_count(&self) -> usize {
        self.differences
            .iter()
            .filter(|difference| matches!(difference, RowDifference::Added { .. }))
            .count()
    }

    pub fn removed_count(&self) -> usize {
        self.differences
            .iter()
            .filter(|difference| matches!(difference, RowDifference::Removed { .. }))
            .count()
    }

    pub fn changed_count(&self) -> usize {
        self.differences
            .iter()
            .filter(|difference| matches!(difference, RowDifference::Changed { .. }))
            .count()
    }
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
    checksum(&bytes)
}
