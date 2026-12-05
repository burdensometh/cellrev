use super::DeltaVector;
use crate::error::{CellRevError, Result};
use crate::segment::codec::{atomic_write, checksum, read_file, Decoder, Encoder};
use crate::segment::Segment;
use crate::types::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const INDEX_MAGIC: &[u8; 4] = b"CRPI";
const INDEX_VERSION: u16 = 1;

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

/// Exact, incrementally maintained view of the delta overlay for one page.
///
/// The aggregate fields describe only *live* rows that a visible vector
/// actually changed in that column. `value_bounds` therefore holds the final
/// post-update minimum/maximum of the column and never absorbs intermediate
/// values that a later generation overwrote. Rows whose update touched a
/// different column do not contribute to a column's bounds at all, and deleted
/// rows are excluded from all value aggregates.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageDeltaSummary {
    pub page_index: usize,
    pub first_row_id: u64,
    pub last_row_id: u64,
    pub touched_rows: BTreeSet<u64>,
    pub deleted_rows: BTreeSet<u64>,
    pub touched_columns: BTreeSet<usize>,
    pub value_bounds: BTreeMap<usize, (Value, Value)>,
    pub null_counts: BTreeMap<usize, u64>,
    pub non_null_counts: BTreeMap<usize, u64>,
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
            null_counts: BTreeMap::new(),
            non_null_counts: BTreeMap::new(),
            first_generation: u64::MAX,
            last_generation: 0,
        }
    }

    fn observe_generation(&mut self, generation: u64) {
        self.first_generation = self.first_generation.min(generation);
        self.last_generation = self.last_generation.max(generation);
    }

    pub fn has_touches(&self) -> bool {
        !self.touched_rows.is_empty()
    }

    pub fn live_touched_rows(&self) -> impl Iterator<Item = u64> + '_ {
        self.touched_rows
            .iter()
            .copied()
            .filter(move |row_id| !self.deleted_rows.contains(row_id))
    }

    /// Aggregate bounds for a column whose overlay changed values.
    ///
    /// Returns `None` when no live touched row wrote this column. A caller may
    /// then ignore the overlay for this column entirely: untouched rows keep
    /// their base values, which the base zone map already describes.
    pub fn column_zone(&self, column: usize) -> Option<DeltaColumnZone> {
        if !self.touched_columns.contains(&column) {
            return None;
        }
        let bounds = self.value_bounds.get(&column);
        Some(DeltaColumnZone {
            min: bounds.map(|(minimum, _)| minimum.clone()),
            max: bounds.map(|(_, maximum)| maximum.clone()),
            null_count: self.null_counts.get(&column).copied().unwrap_or(0),
            non_null_count: self.non_null_counts.get(&column).copied().unwrap_or(0),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeltaColumnZone {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub null_count: u64,
    pub non_null_count: u64,
}

#[derive(Clone, Debug)]
pub struct DeltaIndex {
    segment_id: String,
    schema_fingerprint: u64,
    page_size: u32,
    page_count: usize,
    first_generation: Option<u64>,
    last_generation: Option<u64>,
    rows: BTreeMap<u64, RowRevision>,
    pages: Vec<PageDeltaSummary>,
    operations: BTreeMap<String, (u64, u64)>,
    update_cell_count: usize,
    delete_count: usize,
    vector_signature: Vec<(u64, u64)>,
}

impl DeltaIndex {
    pub fn build(segment: &Segment, vectors: &[DeltaVector]) -> Result<Self> {
        let mut index = Self::empty(segment);
        // Build applies vectors without validating the content checksum twice;
        // the signature still records each vector's exact content.
        for vector in vectors {
            index.apply_vector(segment, vector)?;
        }
        Ok(index)
    }

    pub fn empty(segment: &Segment) -> Self {
        let pages: Vec<PageDeltaSummary> = segment
            .pages()
            .iter()
            .enumerate()
            .map(|(index, page)| {
                PageDeltaSummary::new(index, page.first_ordinal, page.last_ordinal)
            })
            .collect();
        Self {
            segment_id: segment.segment_id().to_owned(),
            schema_fingerprint: segment.schema_fingerprint(),
            page_size: segment.page_size(),
            page_count: pages.len(),
            first_generation: None,
            last_generation: None,
            rows: BTreeMap::new(),
            pages,
            operations: BTreeMap::new(),
            update_cell_count: 0,
            delete_count: 0,
            vector_signature: Vec::new(),
        }
    }

    /// Apply one generation to an already-built index, recomputing page
    /// aggregates only for the pages that generation touched.
    pub fn apply_vector(&mut self, segment: &Segment, vector: &DeltaVector) -> Result<()> {
        if self.segment_id != segment.segment_id() {
            return Err(CellRevError::Delta(
                "page index belongs to another segment".into(),
            ));
        }
        if self.schema_fingerprint != segment.schema_fingerprint() {
            return Err(CellRevError::Delta(
                "page index belongs to another schema".into(),
            ));
        }
        vector.validate_against(segment)?;
        let previous_generation = self.last_generation.unwrap_or(0);
        if vector.generation() <= previous_generation {
            return Err(CellRevError::Delta(format!(
                "generation {} does not follow {}",
                vector.generation(),
                previous_generation
            )));
        }
        let content = vector.content_checksum()?;
        if let Some((prior_generation, prior_content)) = self.operations.get(vector.operation_id())
        {
            return Err(CellRevError::Delta(format!(
                "operation {} appears in generations {} and {} with checksums {:016x}/{:016x}",
                vector.operation_id(),
                prior_generation,
                vector.generation(),
                prior_content,
                content
            )));
        }

        let mut affected = BTreeSet::new();
        self.apply_vector_rows(segment, vector, &mut affected)?;
        for page_index in affected {
            self.recompute_page(page_index);
        }
        self.operations
            .insert(vector.operation_id().to_owned(), (vector.generation(), content));
        self.first_generation = Some(
            self.first_generation
                .map(|value| value.min(vector.generation()))
                .unwrap_or(vector.generation()),
        );
        self.last_generation = Some(vector.generation());
        self.vector_signature
            .push((vector.generation(), content));
        Ok(())
    }

    fn apply_vector_rows(
        &mut self,
        segment: &Segment,
        vector: &DeltaVector,
        affected: &mut BTreeSet<usize>,
    ) -> Result<()> {
        for (row_id, cells) in vector.updates() {
            let page_index = page_index_for(segment, *row_id)?;
            let page = self.pages.get_mut(page_index).ok_or_else(|| {
                CellRevError::Delta(format!("row {row_id} maps to missing page {page_index}"))
            })?;
            if page.first_generation == u64::MAX {
                page.observe_generation(vector.generation());
            } else {
                page.last_generation = page.last_generation.max(vector.generation());
            }
            page.touched_rows.insert(*row_id);
            affected.insert(page_index);
            let row = self.rows.entry(*row_id).or_insert_with(|| RowRevision {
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
                    row.cells.insert(
                        *column,
                        CellRevision {
                            generation: vector.generation(),
                            operation_id: vector.operation_id().to_owned(),
                            value: value.clone(),
                        },
                    );
                    self.update_cell_count += 1;
                }
            }
        }
        for row_id in vector.deletes() {
            let page_index = page_index_for(segment, *row_id)?;
            let page = self.pages.get_mut(page_index).ok_or_else(|| {
                CellRevError::Delta(format!("row {row_id} maps to missing page {page_index}"))
            })?;
            if page.first_generation == u64::MAX {
                page.observe_generation(vector.generation());
            } else {
                page.last_generation = page.last_generation.max(vector.generation());
            }
            page.touched_rows.insert(*row_id);
            affected.insert(page_index);
            let row = self.rows.entry(*row_id).or_insert_with(|| RowRevision {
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
                self.delete_count += 1;
            }
        }
        Ok(())
    }

    fn recompute_page(&mut self, page_index: usize) {
        let Some(template) = self.pages.get(page_index) else {
            return;
        };
        let first_row_id = template.first_row_id;
        let last_row_id = template.last_row_id;
        let first_generation = template.first_generation;
        let last_generation = template.last_generation;
        let touched_rows = template.touched_rows.clone();
        let mut summary = PageDeltaSummary::new(page_index, first_row_id, last_row_id);
        summary.first_generation = first_generation;
        summary.last_generation = last_generation;
        summary.touched_rows = touched_rows.clone();
        for row_id in touched_rows {
            let Some(revision) = self.rows.get(&row_id) else {
                continue;
            };
            if revision.deleted_at.is_some() {
                summary.deleted_rows.insert(row_id);
                continue;
            }
            for (column, cell) in &revision.cells {
                summary.touched_columns.insert(*column);
                if cell.value.is_null() {
                    *summary.null_counts.entry(*column).or_insert(0) += 1;
                } else {
                    *summary.non_null_counts.entry(*column).or_insert(0) += 1;
                    summary
                        .value_bounds
                        .entry(*column)
                        .and_modify(|(minimum, maximum)| {
                            if cell
                                .value
                                .same_type_compare(minimum)
                                .map(|ordering| ordering.is_lt())
                                .unwrap_or(false)
                            {
                                *minimum = cell.value.clone();
                            }
                            if cell
                                .value
                                .same_type_compare(maximum)
                                .map(|ordering| ordering.is_gt())
                                .unwrap_or(false)
                            {
                                *maximum = cell.value.clone();
                            }
                        })
                        .or_insert_with(|| (cell.value.clone(), cell.value.clone()));
                }
            }
        }
        self.pages[page_index] = summary;
    }

    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    pub fn schema_fingerprint(&self) -> u64 {
        self.schema_fingerprint
    }

    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    pub fn page_count(&self) -> usize {
        self.page_count
    }

    pub fn generation_range(&self) -> Option<(u64, u64)> {
        self.first_generation.zip(self.last_generation)
    }

    pub fn vector_signature(&self) -> &[(u64, u64)] {
        &self.vector_signature
    }

    pub fn matches_signature(&self, expected: &[(u64, u64)]) -> bool {
        self.vector_signature
            .iter()
            .zip(expected)
            .all(|(left, right)| left == right)
            && self.vector_signature.len() == expected.len()
    }

    /// Number of leading vectors shared with `expected`, or `None` when the
    /// cached set cannot be extended. An empty cache is a valid base (the
    /// index was built and validated against this segment with zero vectors),
    /// so it yields `Some(0)`; a non-empty cache that is not a prefix of the
    /// expected set must be rebuilt from scratch.
    pub fn shared_prefix(&self, expected: &[(u64, u64)]) -> Option<usize> {
        if self.vector_signature.is_empty() {
            return Some(0);
        }
        let shared = self
            .vector_signature
            .iter()
            .zip(expected)
            .take_while(|(left, right)| left == right)
            .count();
        if shared == 0 || shared < self.vector_signature.len() {
            None
        } else {
            Some(shared)
        }
    }

    pub fn row(&self, row_id: u64) -> Option<&RowRevision> {
        self.rows.get(&row_id)
    }

    pub fn rows(&self) -> impl Iterator<Item = &RowRevision> + '_ {
        self.rows.values()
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

    pub fn write(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let bytes = encode(self)?;
        atomic_write(path, &bytes)
    }

    pub fn open(path: impl AsRef<Path>, segment: &Segment) -> Result<Self> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        decode(&bytes, segment)
    }
}

fn page_index_for(segment: &Segment, row_id: u64) -> Result<usize> {
    let row_index = segment
        .rows()
        .binary_search_by_key(&row_id, |row| row.row_id)
        .map_err(|_| CellRevError::Delta(format!("row {row_id} is absent from base")))?;
    Ok(row_index / segment.page_size() as usize)
}

fn encode(index: &DeltaIndex) -> Result<Vec<u8>> {
    let payload = encode_payload(index)?;
    let mut output = Encoder::new();
    output.raw(INDEX_MAGIC);
    output.u16(INDEX_VERSION);
    output.u64(payload.len() as u64);
    output.u64(checksum(&payload));
    output.raw(&payload);
    Ok(output.into_bytes())
}

fn encode_payload(index: &DeltaIndex) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    output.string(&index.segment_id)?;
    output.u64(index.schema_fingerprint);
    output.u32(index.page_size);
    output.u32(index.page_count as u32);
    output.u64(index.first_generation.unwrap_or(0));
    output.u64(index.last_generation.unwrap_or(0));
    output.u32(index.vector_signature.len() as u32);
    for (generation, content) in &index.vector_signature {
        output.u64(*generation);
        output.u64(*content);
    }
    output.u64(index.rows.len() as u64);
    for revision in index.rows.values() {
        output.u64(revision.row_id);
        output.u8(match revision.deleted_at {
            Some(_) => 1,
            None => 0,
        });
        if let Some(generation) = revision.deleted_at {
            output.u64(generation);
        }
        output.u32(revision.cells.len() as u32);
        for (column, cell) in &revision.cells {
            output.u32(*column as u32);
            output.u64(cell.generation);
            output.string(&cell.operation_id)?;
            output.value(&cell.value)?;
        }
    }
    output.u64(index.operations.len() as u64);
    for (operation_id, (generation, content)) in &index.operations {
        output.string(operation_id)?;
        output.u64(*generation);
        output.u64(*content);
    }
    output.u32(index.pages.len() as u32);
    for page in &index.pages {
        output.u64(page.first_generation);
        output.u64(page.last_generation);
    }
    Ok(output.into_bytes())
}

fn decode(bytes: &[u8], segment: &Segment) -> Result<DeltaIndex> {
    let mut input = Decoder::new(bytes, "page delta index");
    input.expect(INDEX_MAGIC)?;
    let version = input.u16()?;
    if version != INDEX_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "page delta index",
            version,
        });
    }
    let length = input.u64()? as usize;
    let expected = input.u64()?;
    let payload = input.take(length)?;
    input.finish()?;
    let actual = checksum(payload);
    if expected != actual {
        return Err(CellRevError::ChecksumMismatch {
            section: "page-delta-index".into(),
            expected,
            actual,
        });
    }
    let mut body = Decoder::new(payload, "page delta index payload");
    let segment_id = body.string()?;
    let schema_fingerprint = body.u64()?;
    let page_size = body.u32()?;
    let page_count = body.u32()? as usize;
    if segment_id != segment.segment_id() {
        return Err(CellRevError::InvalidFormat(
            "page delta index belongs to another segment".into(),
        ));
    }
    if schema_fingerprint != segment.schema_fingerprint() {
        return Err(CellRevError::InvalidFormat(
            "page delta index belongs to another schema".into(),
        ));
    }
    if page_size != segment.page_size() || page_count != segment.pages().len() {
        return Err(CellRevError::InvalidFormat(
            "page delta index page layout does not match the segment".into(),
        ));
    }
    let first_generation = body.u64()?;
    let last_generation = body.u64()?;
    let signature_count = body.u32()? as usize;
    let mut vector_signature = Vec::with_capacity(signature_count);
    for _ in 0..signature_count {
        vector_signature.push((body.u64()?, body.u64()?));
    }
    let row_count = body.u64()? as usize;
    let mut rows = BTreeMap::new();
    let mut previous_row = None;
    let mut update_cell_count = 0;
    let mut delete_count = 0;
    for _ in 0..row_count {
        let row_id = body.u64()?;
        if previous_row.map(|value| value >= row_id).unwrap_or(false) {
            return Err(CellRevError::InvalidFormat(
                "page delta index rows are not ordered".into(),
            ));
        }
        previous_row = Some(row_id);
        if segment.row(row_id).is_none() {
            return Err(CellRevError::InvalidFormat(format!(
                "page delta index references unknown row {row_id}"
            )));
        }
        let deleted_at = match body.u8()? {
            0 => None,
            1 => Some(body.u64()?),
            other => {
                return Err(CellRevError::InvalidFormat(format!(
                    "invalid delete flag {other}"
                )))
            }
        };
        if deleted_at.is_some() {
            delete_count += 1;
        }
        let cell_count = body.u32()? as usize;
        let mut cells = BTreeMap::new();
        let mut previous_column = None;
        for _ in 0..cell_count {
            let column = body.u32()? as usize;
            if previous_column
                .map(|value| value >= column)
                .unwrap_or(false)
            {
                return Err(CellRevError::InvalidFormat(
                    "page delta index columns are not ordered".into(),
                ));
            }
            previous_column = Some(column);
            let generation = body.u64()?;
            let operation_id = body.string()?;
            let value = body.value()?;
            segment.schema().column(column)?.validate(&value)?;
            cells.insert(
                column,
                CellRevision {
                    generation,
                    operation_id,
                    value,
                },
            );
            update_cell_count += 1;
        }
        rows.insert(
            row_id,
            RowRevision {
                row_id,
                deleted_at,
                cells,
                operations: Vec::new(),
            },
        );
    }
    let operation_count = body.u64()? as usize;
    let mut operations = BTreeMap::new();
    for _ in 0..operation_count {
        let operation_id = body.string()?;
        let generation = body.u64()?;
        let content = body.u64()?;
        if operations
            .insert(operation_id, (generation, content))
            .is_some()
        {
            return Err(CellRevError::InvalidFormat(
                "page delta index repeats an operation".into(),
            ));
        }
    }
    let stored_page_count = body.u32()? as usize;
    if stored_page_count != page_count {
        return Err(CellRevError::InvalidFormat(
            "page delta index page count mismatch".into(),
        ));
    }
    let mut generation_bounds = Vec::with_capacity(page_count);
    for _ in 0..page_count {
        generation_bounds.push((body.u64()?, body.u64()?));
    }
    body.finish()?;

    // Stored page bounds are a hint; recompute them from the rehydrated rows so
    // a resumed index always reflects the true generation span.
    let pages: Vec<PageDeltaSummary> = segment
        .pages()
        .iter()
        .enumerate()
        .map(|(index, page)| PageDeltaSummary::new(index, page.first_ordinal, page.last_ordinal))
        .collect();
    let mut index = DeltaIndex {
        segment_id,
        schema_fingerprint,
        page_size,
        page_count,
        first_generation: (first_generation != 0).then_some(first_generation),
        last_generation: (last_generation != 0).then_some(last_generation),
        rows,
        pages,
        operations,
        update_cell_count,
        delete_count,
        vector_signature,
    };
    for row_id in index.rows.keys().copied().collect::<Vec<_>>() {
        let page_index = page_index_for(segment, row_id)?;
        let page = &mut index.pages[page_index];
        page.touched_rows.insert(row_id);
        if let Some(revision) = index.rows.get(&row_id) {
            let generations = revision
                .deleted_at
                .into_iter()
                .chain(revision.cells.values().map(|cell| cell.generation));
            for generation in generations {
                if page.first_generation == u64::MAX {
                    page.first_generation = generation;
                    page.last_generation = generation;
                } else {
                    page.first_generation = page.first_generation.min(generation);
                    page.last_generation = page.last_generation.max(generation);
                }
            }
        }
    }
    let _ = generation_bounds;
    for page_index in 0..index.pages.len() {
        index.recompute_page(page_index);
    }
    // Rehydrate the per-row operation log from the winning cell revisions so
    // callers that inspect `RowRevision` see the same shape as a fresh build.
    for revision in index.rows.values_mut() {
        let mut seen = BTreeSet::new();
        for cell in revision.cells.values() {
            if seen.insert(cell.operation_id.clone()) {
                revision.operations.push(cell.operation_id.clone());
            }
        }
    }
    Ok(index)
}
