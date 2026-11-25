use super::DeltaVector;
use crate::error::{CellRevError, Result};
use crate::segment::Segment;
use crate::types::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CellRevision {
    pub generation: u64,
    pub operation_id: String,
    pub value: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowRevision {
    pub row_id: u64,
    pub deleted_at: Option<u64>,
    pub cells: BTreeMap<usize, CellRevision>,
    pub operations: Vec<String>,
}

impl RowRevision {
    pub fn is_deleted(&self) -> bool {
        self.deleted_at.is_some()
    }

    pub fn latest_generation(&self) -> Option<u64> {
        self.deleted_at
            .into_iter()
            .chain(self.cells.values().map(|cell| cell.generation))
            .max()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageDeltaSummary {
    pub page_index: usize,
    pub first_row_id: u64,
    pub last_row_id: u64,
    pub touched_rows: BTreeSet<u64>,
    pub deleted_rows: BTreeSet<u64>,
    pub touched_columns: BTreeSet<usize>,
    pub value_bounds: BTreeMap<usize, (Value, Value)>,
    pub first_generation: u64,
    pub last_generation: u64,
}

impl PageDeltaSummary {
    fn new(page_index: usize, first_row_id: u64, last_row_id: u64) -> Self {
        Self {
            page_index,
            first_row_id,
            last_row_id,
            touched_rows: BTreeSet::new(),
            deleted_rows: BTreeSet::new(),
            touched_columns: BTreeSet::new(),
            value_bounds: BTreeMap::new(),
            first_generation: u64::MAX,
            last_generation: 0,
        }
    }

    fn observe_generation(&mut self, generation: u64) {
        self.first_generation = self.first_generation.min(generation);
        self.last_generation = self.last_generation.max(generation);
    }

    fn observe_value(&mut self, column: usize, value: &Value) {
        if value.is_null() {
            return;
        }
        self.value_bounds
            .entry(column)
            .and_modify(|(minimum, maximum)| {
                if value
                    .same_type_compare(minimum)
                    .map(|ordering| ordering.is_lt())
                    .unwrap_or(false)
                {
                    *minimum = value.clone();
                }
                if value
                    .same_type_compare(maximum)
                    .map(|ordering| ordering.is_gt())
                    .unwrap_or(false)
                {
                    *maximum = value.clone();
                }
            })
            .or_insert_with(|| (value.clone(), value.clone()));
    }
}

#[derive(Clone, Debug)]
pub struct DeltaIndex {
    segment_id: String,
    schema_fingerprint: u64,
    first_generation: Option<u64>,
    last_generation: Option<u64>,
    rows: BTreeMap<u64, RowRevision>,
    pages: Vec<PageDeltaSummary>,
    operations: BTreeMap<String, (u64, u64)>,
    update_cell_count: usize,
    delete_count: usize,
}

impl DeltaIndex {
    pub fn build(segment: &Segment, vectors: &[DeltaVector]) -> Result<Self> {
        let mut rows = BTreeMap::new();
        let mut pages: Vec<PageDeltaSummary> = segment
            .pages()
            .iter()
            .enumerate()
            .map(|(index, page)| {
                PageDeltaSummary::new(index, page.first_ordinal, page.last_ordinal)
            })
            .collect();
        let mut operations = BTreeMap::new();
        let mut previous_generation = 0;
        let mut update_cell_count = 0;
        let mut delete_count = 0;
        for vector in vectors {
            vector.validate_against(segment)?;
            if vector.generation() <= previous_generation {
                return Err(CellRevError::Delta(format!(
                    "generation {} does not follow {}",
                    vector.generation(),
                    previous_generation
                )));
            }
            previous_generation = vector.generation();
            let content = vector.content_checksum()?;
            if let Some((prior_generation, prior_content)) = operations.insert(
                vector.operation_id().to_owned(),
                (vector.generation(), content),
            ) {
                return Err(CellRevError::Delta(format!(
                    "operation {} appears in generations {} and {} with checksums {:016x}/{:016x}",
                    vector.operation_id(),
                    prior_generation,
                    vector.generation(),
                    prior_content,
                    content
                )));
            }
            for (row_id, cells) in vector.updates() {
                let page_index = page_index_for(segment, *row_id)?;
                let page = pages.get_mut(page_index).ok_or_else(|| {
                    CellRevError::Delta(format!("row {row_id} maps to missing page {page_index}"))
                })?;
                page.observe_generation(vector.generation());
                page.touched_rows.insert(*row_id);
                let row = rows.entry(*row_id).or_insert_with(|| RowRevision {
                    row_id: *row_id,
                    deleted_at: None,
                    cells: BTreeMap::new(),
                    operations: Vec::new(),
                });
                if !row
                    .operations
                    .iter()
                    .any(|operation| operation == vector.operation_id())
                {
                    row.operations.push(vector.operation_id().to_owned());
                }
                if row.deleted_at.is_none() {
                    for (column, value) in cells {
                        page.touched_columns.insert(*column);
                        page.observe_value(*column, value);
                        row.cells.insert(
                            *column,
                            CellRevision {
                                generation: vector.generation(),
                                operation_id: vector.operation_id().to_owned(),
                                value: value.clone(),
                            },
                        );
                        update_cell_count += 1;
                    }
                }
            }
            for row_id in vector.deletes() {
                let page_index = page_index_for(segment, *row_id)?;
                let page = pages.get_mut(page_index).ok_or_else(|| {
                    CellRevError::Delta(format!("row {row_id} maps to missing page {page_index}"))
                })?;
                page.observe_generation(vector.generation());
                page.touched_rows.insert(*row_id);
                page.deleted_rows.insert(*row_id);
                let row = rows.entry(*row_id).or_insert_with(|| RowRevision {
                    row_id: *row_id,
                    deleted_at: None,
                    cells: BTreeMap::new(),
                    operations: Vec::new(),
                });
                if !row
                    .operations
                    .iter()
                    .any(|operation| operation == vector.operation_id())
                {
                    row.operations.push(vector.operation_id().to_owned());
                }
                if row.deleted_at.is_none() {
                    row.deleted_at = Some(vector.generation());
                    delete_count += 1;
                }
            }
        }
        Ok(Self {
            segment_id: segment.segment_id().to_owned(),
            schema_fingerprint: segment.schema_fingerprint(),
            first_generation: vectors.first().map(DeltaVector::generation),
            last_generation: vectors.last().map(DeltaVector::generation),
            rows,
            pages,
            operations,
            update_cell_count,
            delete_count,
        })
    }

    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    pub fn schema_fingerprint(&self) -> u64 {
        self.schema_fingerprint
    }

    pub fn generation_range(&self) -> Option<(u64, u64)> {
        self.first_generation.zip(self.last_generation)
    }

    pub fn row(&self, row_id: u64) -> Option<&RowRevision> {
        self.rows.get(&row_id)
    }

    pub fn pages(&self) -> &[PageDeltaSummary] {
        &self.pages
    }

    pub fn page(&self, page_index: usize) -> Option<&PageDeltaSummary> {
        self.pages.get(page_index)
    }

    pub fn operation(&self, operation_id: &str) -> Option<(u64, u64)> {
        self.operations.get(operation_id).copied()
    }

    pub fn touched_row_count(&self) -> usize {
        self.rows.len()
    }

    pub fn update_cell_count(&self) -> usize {
        self.update_cell_count
    }

    pub fn delete_count(&self) -> usize {
        self.delete_count
    }

    pub fn apply_to_row(&self, base: &crate::types::Row) -> Result<Option<crate::types::Row>> {
        let Some(revision) = self.rows.get(&base.row_id) else {
            return Ok(Some(base.clone()));
        };
        if revision.deleted_at.is_some() {
            return Ok(None);
        }
        let mut values = base.values.clone();
        for (column, cell) in &revision.cells {
            let target = values.get_mut(*column).ok_or_else(|| {
                CellRevError::Delta(format!("indexed column {column} is out of range"))
            })?;
            *target = cell.value.clone();
        }
        Ok(Some(crate::types::Row::new(base.row_id, values)))
    }
}

fn page_index_for(segment: &Segment, row_id: u64) -> Result<usize> {
    let row_index = segment
        .rows()
        .binary_search_by_key(&row_id, |row| row.row_id)
        .map_err(|_| CellRevError::Delta(format!("row {row_id} is absent from base")))?;
    Ok(row_index / segment.page_size() as usize)
}
