use super::DeltaVector;
use crate::error::{CellRevError, Result};
use crate::segment::Segment;
use crate::types::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CellEventKind {
    Update {
        column: usize,
        previous: Value,
        next: Value,
    },
    Delete,
    IgnoredUpdateAfterDelete {
        column: usize,
        attempted: Value,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CellEvent {
    pub generation: u64,
    pub operation_id: String,
    pub kind: CellEventKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowHistory {
    pub row_id: u64,
    pub base_values: Vec<Value>,
    pub events: Vec<CellEvent>,
    pub final_values: Option<Vec<Value>>,
}

impl RowHistory {
    pub fn deleted_at(&self) -> Option<u64> {
        self.events.iter().find_map(|event| {
            if matches!(event.kind, CellEventKind::Delete) {
                Some(event.generation)
            } else {
                None
            }
        })
    }

    pub fn column_events(&self, column: usize) -> Vec<&CellEvent> {
        self.events
            .iter()
            .filter(|event| match event.kind {
                CellEventKind::Update {
                    column: event_column,
                    ..
                }
                | CellEventKind::IgnoredUpdateAfterDelete {
                    column: event_column,
                    ..
                } => event_column == column,
                CellEventKind::Delete => false,
            })
            .collect()
    }

    pub fn winning_generation(&self, column: usize) -> Option<u64> {
        if self.deleted_at().is_some() {
            return None;
        }
        self.events.iter().rev().find_map(|event| match event.kind {
            CellEventKind::Update {
                column: event_column,
                ..
            } if event_column == column => Some(event.generation),
            _ => None,
        })
    }
}

#[derive(Clone, Debug)]
pub struct DeltaHistory {
    segment_id: String,
    first_generation: Option<u64>,
    last_generation: Option<u64>,
    rows: BTreeMap<u64, RowHistory>,
    operations: BTreeSet<String>,
}

impl DeltaHistory {
    pub fn build(segment: &Segment, vectors: &[DeltaVector]) -> Result<Self> {
        let mut previous_generation = 0;
        let mut operations = BTreeSet::new();
        let mut rows = BTreeMap::new();
        for vector in vectors {
            vector.validate_against(segment)?;
            if vector.generation() <= previous_generation {
                return Err(CellRevError::Delta(format!(
                    "history generation {} follows {}",
                    vector.generation(),
                    previous_generation
                )));
            }
            previous_generation = vector.generation();
            if !operations.insert(vector.operation_id().to_owned()) {
                return Err(CellRevError::Delta(format!(
                    "history contains duplicate operation {}",
                    vector.operation_id()
                )));
            }
            for (row_id, cells) in vector.updates() {
                let history = row_history(&mut rows, segment, *row_id)?;
                let deleted = history.final_values.is_none();
                for (column, value) in cells {
                    if deleted {
                        history.events.push(CellEvent {
                            generation: vector.generation(),
                            operation_id: vector.operation_id().to_owned(),
                            kind: CellEventKind::IgnoredUpdateAfterDelete {
                                column: *column,
                                attempted: value.clone(),
                            },
                        });
                        continue;
                    }
                    let values = history.final_values.as_mut().expect("checked above");
                    let previous = values.get(*column).ok_or_else(|| {
                        CellRevError::Delta(format!("column {column} is outside row {row_id}"))
                    })?;
                    let event = CellEvent {
                        generation: vector.generation(),
                        operation_id: vector.operation_id().to_owned(),
                        kind: CellEventKind::Update {
                            column: *column,
                            previous: previous.clone(),
                            next: value.clone(),
                        },
                    };
                    values[*column] = value.clone();
                    history.events.push(event);
                }
            }
            for row_id in vector.deletes() {
                let history = row_history(&mut rows, segment, *row_id)?;
                if history.final_values.is_some() {
                    history.events.push(CellEvent {
                        generation: vector.generation(),
                        operation_id: vector.operation_id().to_owned(),
                        kind: CellEventKind::Delete,
                    });
                    history.final_values = None;
                }
            }
        }
        Ok(Self {
            segment_id: segment.segment_id().to_owned(),
            first_generation: vectors.first().map(DeltaVector::generation),
            last_generation: vectors.last().map(DeltaVector::generation),
            rows,
            operations,
        })
    }

    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    pub fn generation_range(&self) -> Option<(u64, u64)> {
        self.first_generation.zip(self.last_generation)
    }

    pub fn row(&self, row_id: u64) -> Option<&RowHistory> {
        self.rows.get(&row_id)
    }

    pub fn touched_rows(&self) -> impl Iterator<Item = u64> + '_ {
        self.rows.keys().copied()
    }

    pub fn operations(&self) -> impl Iterator<Item = &str> {
        self.operations.iter().map(String::as_str)
    }

    pub fn live_row(&self, segment: &Segment, row_id: u64) -> Result<Option<Vec<Value>>> {
        if segment.segment_id() != self.segment_id {
            return Err(CellRevError::Delta(
                "history belongs to another segment".into(),
            ));
        }
        if let Some(history) = self.rows.get(&row_id) {
            return Ok(history.final_values.clone());
        }
        Ok(segment.row(row_id).map(|row| row.values.clone()))
    }
}

fn row_history<'a>(
    rows: &'a mut BTreeMap<u64, RowHistory>,
    segment: &Segment,
    row_id: u64,
) -> Result<&'a mut RowHistory> {
    if !rows.contains_key(&row_id) {
        let base = segment
            .row(row_id)
            .ok_or_else(|| CellRevError::Delta(format!("history row {row_id} is absent")))?;
        rows.insert(
            row_id,
            RowHistory {
                row_id,
                base_values: base.values.clone(),
                events: Vec::new(),
                final_values: Some(base.values.clone()),
            },
        );
    }
    Ok(rows.get_mut(&row_id).expect("inserted above"))
}
