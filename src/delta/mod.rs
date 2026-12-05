use crate::error::{CellRevError, Result};
use crate::segment::codec::{atomic_write, checksum, read_file, Decoder, Encoder};
use crate::segment::Segment;
use crate::types::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

mod history;
mod index;

pub use history::{CellEvent, CellEventKind, DeltaHistory, RowHistory};
pub use index::{
    CellRevision, DeltaColumnZone, DeltaIndex, PageDeltaSummary, RowRevision,
};

const MAGIC: &[u8; 4] = b"CRDV";
const VERSION: u16 = 2;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeltaVector {
    segment_id: String,
    generation: u64,
    schema_fingerprint: u64,
    operation_id: String,
    updates: BTreeMap<u64, BTreeMap<usize, Value>>,
    deletes: BTreeSet<u64>,
    source_path: Option<PathBuf>,
}

impl DeltaVector {
    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn schema_fingerprint(&self) -> u64 {
        self.schema_fingerprint
    }

    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }

    pub fn updates(&self) -> &BTreeMap<u64, BTreeMap<usize, Value>> {
        &self.updates
    }

    pub fn deletes(&self) -> &BTreeSet<u64> {
        &self.deletes
    }

    pub fn source_path(&self) -> Option<&Path> {
        self.source_path.as_deref()
    }

    pub fn is_empty(&self) -> bool {
        self.updates.is_empty() && self.deletes.is_empty()
    }

    pub fn touches_row(&self, row_id: u64) -> bool {
        self.updates.contains_key(&row_id) || self.deletes.contains(&row_id)
    }

    pub fn update_for(&self, row_id: u64, column: usize) -> Option<&Value> {
        self.updates
            .get(&row_id)
            .and_then(|cells| cells.get(&column))
    }

    pub fn validate_against(&self, segment: &Segment) -> Result<()> {
        if self.segment_id != segment.segment_id() {
            return Err(CellRevError::Delta(format!(
                "vector targets segment {} but base is {}",
                self.segment_id,
                segment.segment_id()
            )));
        }
        if self.schema_fingerprint != segment.schema_fingerprint() {
            return Err(CellRevError::Delta(format!(
                "vector schema {:016x} differs from base {:016x}",
                self.schema_fingerprint,
                segment.schema_fingerprint()
            )));
        }
        for (row_id, cells) in &self.updates {
            if segment.row(*row_id).is_none() {
                return Err(CellRevError::Delta(format!(
                    "update targets unknown row {row_id}"
                )));
            }
            for (column_index, value) in cells {
                segment.schema().column(*column_index)?.validate(value)?;
            }
        }
        for row_id in &self.deletes {
            if segment.row(*row_id).is_none() {
                return Err(CellRevError::Delta(format!(
                    "delete targets unknown row {row_id}"
                )));
            }
        }
        Ok(())
    }

    pub fn write(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let bytes = encode(self)?;
        atomic_write(path, &bytes)
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        let mut vector = decode(&bytes)?;
        vector.source_path = Some(path.to_path_buf());
        Ok(vector)
    }

    pub fn content_checksum(&self) -> Result<u64> {
        Ok(checksum(&encode_payload(self)?))
    }
}

pub struct DeltaBuilder<'a> {
    segment: &'a Segment,
    generation: u64,
    operation_id: String,
    updates: BTreeMap<u64, BTreeMap<usize, Value>>,
    deletes: BTreeSet<u64>,
}

impl<'a> DeltaBuilder<'a> {
    pub fn new(
        segment: &'a Segment,
        generation: u64,
        operation_id: impl Into<String>,
    ) -> Result<Self> {
        if generation == 0 {
            return Err(CellRevError::Delta(
                "generation zero is reserved for the base".into(),
            ));
        }
        let operation_id = operation_id.into();
        if operation_id.is_empty() || operation_id.len() > 256 {
            return Err(CellRevError::Delta(
                "operation id must contain between 1 and 256 bytes".into(),
            ));
        }
        Ok(Self {
            segment,
            generation,
            operation_id,
            updates: BTreeMap::new(),
            deletes: BTreeSet::new(),
        })
    }

    pub fn update(mut self, row_id: u64, column: usize, value: Value) -> Result<Self> {
        let row = self
            .segment
            .row(row_id)
            .ok_or_else(|| CellRevError::Delta(format!("unknown row {row_id}")))?;
        let definition = self.segment.schema().column(column)?;
        definition.validate(&value)?;
        if row.values[column] == value {
            return Err(CellRevError::Delta(format!(
                "update for row {row_id} column {} does not change the value",
                definition.name
            )));
        }
        let prior = self
            .updates
            .entry(row_id)
            .or_default()
            .insert(column, value);
        if prior.is_some() {
            return Err(CellRevError::Delta(format!(
                "row {row_id} column {} is assigned twice in one vector",
                definition.name
            )));
        }
        Ok(self)
    }

    pub fn update_named(self, row_id: u64, column: &str, value: Value) -> Result<Self> {
        let index = self
            .segment
            .schema()
            .index_of(column)
            .ok_or_else(|| CellRevError::Schema(format!("unknown column {column}")))?;
        self.update(row_id, index, value)
    }

    pub fn delete(mut self, row_id: u64) -> Result<Self> {
        if self.segment.row(row_id).is_none() {
            return Err(CellRevError::Delta(format!("unknown row {row_id}")));
        }
        if !self.deletes.insert(row_id) {
            return Err(CellRevError::Delta(format!(
                "row {row_id} is deleted twice"
            )));
        }
        Ok(self)
    }

    pub fn build(self) -> Result<DeltaVector> {
        let vector = DeltaVector {
            segment_id: self.segment.segment_id().to_owned(),
            generation: self.generation,
            schema_fingerprint: self.segment.schema_fingerprint(),
            operation_id: self.operation_id,
            updates: self.updates,
            deletes: self.deletes,
            source_path: None,
        };
        if vector.is_empty() {
            return Err(CellRevError::Delta("delta vector cannot be empty".into()));
        }
        vector.validate_against(self.segment)?;
        Ok(vector)
    }
}

fn encode(vector: &DeltaVector) -> Result<Vec<u8>> {
    let payload = encode_payload(vector)?;
    let mut output = Encoder::new();
    output.raw(MAGIC);
    output.u16(VERSION);
    output.u64(payload.len() as u64);
    output.u64(checksum(&payload));
    output.raw(&payload);
    Ok(output.into_bytes())
}

fn encode_payload(vector: &DeltaVector) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    output.string(&vector.segment_id)?;
    output.u64(vector.generation);
    output.u64(vector.schema_fingerprint);
    output.string(&vector.operation_id)?;
    output.u64(vector.updates.len() as u64);
    for (row_id, cells) in &vector.updates {
        output.u64(*row_id);
        output.u32(cells.len() as u32);
        for (column, value) in cells {
            output.u32(*column as u32);
            output.value(value)?;
        }
    }
    output.u64(vector.deletes.len() as u64);
    for row_id in &vector.deletes {
        output.u64(*row_id);
    }
    Ok(output.into_bytes())
}

fn decode(bytes: &[u8]) -> Result<DeltaVector> {
    let mut input = Decoder::new(bytes, "delta vector");
    input.expect(MAGIC)?;
    let version = input.u16()?;
    if version != VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "delta vector",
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
            section: "delta-payload".into(),
            expected,
            actual,
        });
    }
    let mut body = Decoder::new(payload, "delta payload");
    let segment_id = body.string()?;
    let generation = body.u64()?;
    if generation == 0 {
        return Err(CellRevError::InvalidFormat(
            "delta generation cannot be zero".into(),
        ));
    }
    let schema_fingerprint = body.u64()?;
    let operation_id = body.string()?;
    if operation_id.is_empty() {
        return Err(CellRevError::InvalidFormat(
            "delta operation id is empty".into(),
        ));
    }
    let update_count = body.u64()? as usize;
    let mut updates = BTreeMap::new();
    let mut previous_row = None;
    for _ in 0..update_count {
        let row_id = body.u64()?;
        if previous_row.map(|value| value >= row_id).unwrap_or(false) {
            return Err(CellRevError::InvalidFormat(
                "delta update rows are not ordered".into(),
            ));
        }
        previous_row = Some(row_id);
        let cell_count = body.u32()? as usize;
        if cell_count == 0 {
            return Err(CellRevError::InvalidFormat(
                "delta update row has no cells".into(),
            ));
        }
        let mut cells = BTreeMap::new();
        let mut previous_column = None;
        for _ in 0..cell_count {
            let column = body.u32()? as usize;
            if previous_column
                .map(|value| value >= column)
                .unwrap_or(false)
            {
                return Err(CellRevError::InvalidFormat(
                    "delta columns are not ordered".into(),
                ));
            }
            previous_column = Some(column);
            cells.insert(column, body.value()?);
        }
        updates.insert(row_id, cells);
    }
    let delete_count = body.u64()? as usize;
    let mut deletes = BTreeSet::new();
    let mut previous_delete = None;
    for _ in 0..delete_count {
        let row_id = body.u64()?;
        if previous_delete
            .map(|value| value >= row_id)
            .unwrap_or(false)
        {
            return Err(CellRevError::InvalidFormat(
                "delta deletes are not ordered".into(),
            ));
        }
        previous_delete = Some(row_id);
        deletes.insert(row_id);
    }
    body.finish()?;
    if updates.is_empty() && deletes.is_empty() {
        return Err(CellRevError::InvalidFormat("delta vector is empty".into()));
    }
    Ok(DeltaVector {
        segment_id,
        generation,
        schema_fingerprint,
        operation_id,
        updates,
        deletes,
        source_path: None,
    })
}
