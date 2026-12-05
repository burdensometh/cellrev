pub(crate) mod codec;
mod layout;
pub(crate) mod streaming;

pub use layout::{EnvelopeInspection, SectionDescriptor, SectionHealth, SegmentInspector};
pub use streaming::{
    decode_streaming, open_streaming, MemoryBudget, StreamingFinish, StreamingSegmentWriter,
};

use crate::error::{CellRevError, Result};
use crate::types::{DataType, Row, Schema, Value};
use codec::{atomic_write, checksum, read_file, Decoder, Encoder, NULL_CODE};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const NATIVE_MAGIC: &[u8; 4] = b"CRSG";
const LEGACY_MAGIC: &[u8; 4] = b"CRV1";
const NATIVE_VERSION: u16 = 2;
const STREAMING_NATIVE_VERSION: u16 = streaming::STREAMING_VERSION;
const LEGACY_VERSION: u16 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SegmentFormat {
    NativeV2,
    NativeV3,
    LegacyV1,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZoneMap {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub null_count: u64,
    pub non_null_count: u64,
}

impl ZoneMap {
    pub fn empty() -> Self {
        Self {
            min: None,
            max: None,
            null_count: 0,
            non_null_count: 0,
        }
    }

    pub fn observe(&mut self, value: &Value) {
        if value.is_null() {
            self.null_count += 1;
            return;
        }
        self.non_null_count += 1;
        if self
            .min
            .as_ref()
            .and_then(|current| value.same_type_compare(current))
            .map(|ordering| ordering.is_lt())
            .unwrap_or(self.min.is_none())
        {
            self.min = Some(value.clone());
        }
        if self
            .max
            .as_ref()
            .and_then(|current| value.same_type_compare(current))
            .map(|ordering| ordering.is_gt())
            .unwrap_or(self.max.is_none())
        {
            self.max = Some(value.clone());
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PageStats {
    pub first_ordinal: u64,
    pub last_ordinal: u64,
    pub row_count: u32,
    pub columns: Vec<ZoneMap>,
}

impl PageStats {
    pub fn end_ordinal_exclusive(&self) -> u64 {
        self.last_ordinal.saturating_add(1)
    }

    pub fn contains(&self, row_id: u64) -> bool {
        row_id >= self.first_ordinal && row_id <= self.last_ordinal
    }
}

#[derive(Clone, Debug)]
pub struct Segment {
    segment_id: String,
    schema: Schema,
    rows: Vec<Row>,
    page_size: u32,
    pages: Vec<PageStats>,
    dictionaries: Vec<Vec<String>>,
    format: SegmentFormat,
    source_path: Option<PathBuf>,
}

impl Segment {
    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn schema_fingerprint(&self) -> u64 {
        self.schema.fingerprint()
    }

    pub fn rows(&self) -> &[Row] {
        &self.rows
    }

    pub fn row_count(&self) -> usize {
        self.rows.len()
    }

    pub fn page_size(&self) -> u32 {
        self.page_size
    }

    pub fn pages(&self) -> &[PageStats] {
        &self.pages
    }

    pub fn dictionaries(&self) -> &[Vec<String>] {
        &self.dictionaries
    }

    pub fn format(&self) -> SegmentFormat {
        self.format
    }

    pub fn source_path(&self) -> Option<&Path> {
        self.source_path.as_deref()
    }

    pub fn row(&self, row_id: u64) -> Option<&Row> {
        self.rows
            .binary_search_by_key(&row_id, |row| row.row_id)
            .ok()
            .map(|index| &self.rows[index])
    }

    pub fn page_for_row(&self, row_id: u64) -> Option<usize> {
        self.pages.iter().position(|page| page.contains(row_id))
    }

    /// Returns the row slice covered by a persisted page. Streaming v3
    /// segments can split a logical page across multiple frames, so pages are
    /// located by their recorded row-id bounds rather than `index *
    /// page_size`.
    pub fn row_range_for_page(&self, page_index: usize) -> Option<std::ops::Range<usize>> {
        let page = self.pages.get(page_index)?;
        let start = self
            .rows
            .binary_search_by_key(&page.first_ordinal, |row| row.row_id)
            .ok()?;
        let end = self
            .rows
            .binary_search_by_key(&page.last_ordinal, |row| row.row_id)
            .ok()
            .map(|index| index + 1)?;
        Some(start..end)
    }

    pub fn write(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let bytes = encode_native(self)?;
        atomic_write(path, &bytes)
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        let mut segment = if bytes.starts_with(NATIVE_MAGIC) {
            let version = native_version(&bytes)?;
            match version {
                NATIVE_VERSION => decode_native(&bytes)?,
                STREAMING_NATIVE_VERSION => decode_streaming(&bytes, None)?,
                other => {
                    return Err(CellRevError::UnsupportedVersion {
                        kind: "segment",
                        version: other,
                    })
                }
            }
        } else if bytes.starts_with(LEGACY_MAGIC) {
            decode_legacy(&bytes)?
        } else {
            return Err(CellRevError::InvalidFormat(format!(
                "{} is not a CellRev segment",
                path.display()
            )));
        };
        segment.source_path = Some(path.to_path_buf());
        Ok(segment)
    }

    pub(crate) fn set_source_path(&mut self, path: PathBuf) {
        self.source_path = Some(path);
    }

    pub(crate) fn from_streaming_parts(
        segment_id: impl Into<String>,
        schema: Schema,
        rows: Vec<Row>,
        page_size: u32,
        pages: Vec<PageStats>,
        dictionaries: Vec<Vec<String>>,
        source_path: Option<PathBuf>,
    ) -> Result<Self> {
        let segment_id = segment_id.into();
        validate_segment_id(&segment_id)?;
        if page_size == 0 {
            return Err(CellRevError::Schema("page size must be positive".into()));
        }
        let mut previous = None;
        for row in &rows {
            schema.validate_values(&row.values)?;
            if previous == Some(row.row_id) {
                return Err(CellRevError::Row(format!(
                    "duplicate row id {}",
                    row.row_id
                )));
            }
            previous = Some(row.row_id);
        }
        if dictionaries.len() != schema.len() {
            return Err(CellRevError::InvalidFormat(
                "streaming dictionary column count mismatch".into(),
            ));
        }
        Ok(Segment {
            segment_id,
            schema,
            rows,
            page_size,
            pages,
            dictionaries,
            format: SegmentFormat::NativeV3,
            source_path,
        })
    }

    pub fn from_materialized(
        segment_id: impl Into<String>,
        schema: Schema,
        rows: Vec<Row>,
        page_size: u32,
    ) -> Result<Self> {
        SegmentBuilder::new(segment_id, schema)
            .page_size(page_size)
            .extend(rows)
            .build()
    }
}

pub struct SegmentBuilder {
    segment_id: String,
    schema: Schema,
    rows: Vec<Row>,
    page_size: u32,
}

impl SegmentBuilder {
    pub fn new(segment_id: impl Into<String>, schema: Schema) -> Self {
        Self {
            segment_id: segment_id.into(),
            schema,
            rows: Vec::new(),
            page_size: 256,
        }
    }

    pub fn page_size(mut self, page_size: u32) -> Self {
        self.page_size = page_size;
        self
    }

    pub fn push(mut self, row: Row) -> Self {
        self.rows.push(row);
        self
    }

    pub fn extend<I>(mut self, rows: I) -> Self
    where
        I: IntoIterator<Item = Row>,
    {
        self.rows.extend(rows);
        self
    }

    pub fn build(mut self) -> Result<Segment> {
        validate_segment_id(&self.segment_id)?;
        if self.page_size == 0 {
            return Err(CellRevError::Schema("page size must be positive".into()));
        }
        self.rows.sort_by_key(|row| row.row_id);
        let mut previous = None;
        for row in &self.rows {
            self.schema.validate_values(&row.values)?;
            if previous == Some(row.row_id) {
                return Err(CellRevError::Row(format!(
                    "duplicate row id {}",
                    row.row_id
                )));
            }
            previous = Some(row.row_id);
        }
        let pages = build_page_stats(&self.rows, self.schema.len(), self.page_size);
        let dictionaries = build_dictionaries(&self.rows, &self.schema);
        Ok(Segment {
            segment_id: self.segment_id,
            schema: self.schema,
            rows: self.rows,
            page_size: self.page_size,
            pages,
            dictionaries,
            format: SegmentFormat::NativeV2,
            source_path: None,
        })
    }
}

pub struct LegacyV1;

impl LegacyV1 {
    pub fn write(segment: &Segment, path: impl AsRef<Path>) -> Result<()> {
        let mut output = Encoder::new();
        output.raw(LEGACY_MAGIC);
        output.u16(LEGACY_VERSION);
        output.string(segment.segment_id())?;
        output.schema(segment.schema())?;
        output.u32(segment.page_size());
        output.u32(segment.row_count() as u32);
        for row in segment.rows() {
            let row_id = u32::try_from(row.row_id).map_err(|_| {
                CellRevError::Row(format!("legacy v1 cannot encode row id {}", row.row_id))
            })?;
            output.u32(row_id);
            for value in &row.values {
                output.value(value)?;
            }
        }
        let payload = output.into_bytes();
        let mut envelope = Encoder::new();
        envelope.raw(&payload);
        envelope.u64(checksum(&payload));
        atomic_write(path.as_ref(), &envelope.into_bytes())
    }
}

pub(crate) fn validate_segment_id(segment_id: &str) -> Result<()> {
    if segment_id.is_empty() || segment_id.len() > 128 {
        return Err(CellRevError::Schema(
            "segment id must contain between 1 and 128 bytes".into(),
        ));
    }
    if !segment_id
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
    {
        return Err(CellRevError::Schema(format!(
            "segment id {segment_id:?} contains unsupported characters"
        )));
    }
    Ok(())
}

pub(crate) fn rebuild_page_stats(rows: &[Row], column_count: usize) -> Vec<PageStats> {
    build_page_stats_from_stats(rows, column_count)
}

fn build_page_stats_from_stats(rows: &[Row], column_count: usize) -> Vec<PageStats> {
    let mut columns = vec![ZoneMap::empty(); column_count];
    for row in rows {
        for (zone, value) in columns.iter_mut().zip(&row.values) {
            zone.observe(value);
        }
    }
    vec![PageStats {
        first_ordinal: rows.first().map(|row| row.row_id).unwrap_or(0),
        last_ordinal: rows.last().map(|row| row.row_id).unwrap_or(0),
        row_count: rows.len() as u32,
        columns,
    }]
}

pub(crate) fn build_page_stats(rows: &[Row], column_count: usize, page_size: u32) -> Vec<PageStats> {
    rows.chunks(page_size as usize)
        .map(|chunk| {
            let mut columns = vec![ZoneMap::empty(); column_count];
            for row in chunk {
                for (zone, value) in columns.iter_mut().zip(&row.values) {
                    zone.observe(value);
                }
            }
            PageStats {
                first_ordinal: chunk.first().map(|row| row.row_id).unwrap_or(0),
                last_ordinal: chunk.last().map(|row| row.row_id).unwrap_or(0),
                row_count: chunk.len() as u32,
                columns,
            }
        })
        .collect()
}

fn build_dictionaries(rows: &[Row], schema: &Schema) -> Vec<Vec<String>> {
    schema
        .columns()
        .iter()
        .enumerate()
        .map(|(column_index, column)| {
            if column.data_type != DataType::Utf8 {
                return Vec::new();
            }
            let mut values = BTreeSet::new();
            for row in rows {
                if let Value::Utf8(text) = &row.values[column_index] {
                    values.insert(text.clone());
                }
            }
            values.into_iter().collect()
        })
        .collect()
}

fn encode_native(segment: &Segment) -> Result<Vec<u8>> {
    let mut metadata = Encoder::new();
    metadata.string(segment.segment_id())?;
    metadata.schema(segment.schema())?;
    metadata.u32(segment.page_size());
    metadata.u64(segment.row_count() as u64);
    metadata.u64(segment.schema_fingerprint());
    let metadata = metadata.into_bytes();

    let rows = encode_columns(segment)?;
    let stats = encode_stats(segment)?;

    let mut output = Encoder::new();
    output.raw(NATIVE_MAGIC);
    output.u16(NATIVE_VERSION);
    for (label, section) in [("metadata", &metadata), ("rows", &rows), ("stats", &stats)] {
        output.string(label)?;
        output.u64(section.len() as u64);
        output.u64(checksum(section));
        output.raw(section);
    }
    Ok(output.into_bytes())
}

fn encode_columns(segment: &Segment) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    output.u64(segment.rows.len() as u64);
    for row in &segment.rows {
        output.u64(row.row_id);
    }
    output.u32(segment.schema.len() as u32);
    for (column_index, column) in segment.schema.columns().iter().enumerate() {
        output.u8(column.data_type.tag());
        match column.data_type {
            DataType::Int64 => {
                for row in &segment.rows {
                    match &row.values[column_index] {
                        Value::Null => output.u8(0),
                        Value::Int64(value) => {
                            output.u8(1);
                            output.i64(*value);
                        }
                        _ => unreachable!("builder validated value type"),
                    }
                }
            }
            DataType::Bool => {
                for row in &segment.rows {
                    match &row.values[column_index] {
                        Value::Null => output.u8(0),
                        Value::Bool(false) => output.u8(1),
                        Value::Bool(true) => output.u8(2),
                        _ => unreachable!("builder validated value type"),
                    }
                }
            }
            DataType::Utf8 => {
                let dictionary = &segment.dictionaries[column_index];
                output.u32(dictionary.len() as u32);
                let codes: BTreeMap<&str, u32> = dictionary
                    .iter()
                    .enumerate()
                    .map(|(index, value)| (value.as_str(), index as u32))
                    .collect();
                for value in dictionary {
                    output.string(value)?;
                }
                for row in &segment.rows {
                    match &row.values[column_index] {
                        Value::Null => output.u32(NULL_CODE),
                        Value::Utf8(value) => output.u32(
                            *codes
                                .get(value.as_str())
                                .expect("dictionary contains value"),
                        ),
                        _ => unreachable!("builder validated value type"),
                    }
                }
            }
        }
    }
    Ok(output.into_bytes())
}

fn encode_stats(segment: &Segment) -> Result<Vec<u8>> {
    let mut output = Encoder::new();
    output.u32(segment.pages.len() as u32);
    for page in &segment.pages {
        output.u64(page.first_ordinal);
        output.u64(page.last_ordinal);
        output.u32(page.row_count);
        output.u32(page.columns.len() as u32);
        for zone in &page.columns {
            output.u64(zone.null_count);
            output.u64(zone.non_null_count);
            match (&zone.min, &zone.max) {
                (Some(min), Some(max)) => {
                    output.u8(1);
                    output.value(min)?;
                    output.value(max)?;
                }
                (None, None) => output.u8(0),
                _ => return Err(CellRevError::InvalidFormat("incomplete zone map".into())),
            }
        }
    }
    Ok(output.into_bytes())
}

fn decode_native(bytes: &[u8]) -> Result<Segment> {
    let mut input = Decoder::new(bytes, "native segment");
    input.expect(NATIVE_MAGIC)?;
    let version = input.u16()?;
    if version != NATIVE_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "segment",
            version,
        });
    }
    let mut sections = BTreeMap::new();
    for _ in 0..3 {
        let label = input.string()?;
        let length = input.u64()? as usize;
        let expected = input.u64()?;
        let section = input.take(length)?;
        let actual = checksum(section);
        if expected != actual {
            return Err(CellRevError::ChecksumMismatch {
                section: label,
                expected,
                actual,
            });
        }
        sections.insert(label, section);
    }
    input.finish()?;
    let metadata = sections
        .remove("metadata")
        .ok_or_else(|| CellRevError::InvalidFormat("metadata section missing".into()))?;
    let rows = sections
        .remove("rows")
        .ok_or_else(|| CellRevError::InvalidFormat("rows section missing".into()))?;
    let stats = sections
        .remove("stats")
        .ok_or_else(|| CellRevError::InvalidFormat("stats section missing".into()))?;

    let mut meta = Decoder::new(metadata, "segment metadata");
    let segment_id = meta.string()?;
    validate_segment_id(&segment_id)?;
    let schema = meta.schema()?;
    let page_size = meta.u32()?;
    let expected_rows = meta.u64()? as usize;
    let expected_fingerprint = meta.u64()?;
    meta.finish()?;
    if expected_fingerprint != schema.fingerprint() {
        return Err(CellRevError::InvalidFormat(
            "schema fingerprint mismatch".into(),
        ));
    }

    let (decoded_rows, dictionaries) = decode_columns(rows, &schema)?;
    if decoded_rows.len() != expected_rows {
        return Err(CellRevError::InvalidFormat(format!(
            "metadata says {expected_rows} rows but row section has {}",
            decoded_rows.len()
        )));
    }
    let pages = decode_stats(stats, &schema)?;
    validate_decoded_pages(&decoded_rows, &pages, page_size, schema.len())?;
    Ok(Segment {
        segment_id,
        schema,
        rows: decoded_rows,
        page_size,
        pages,
        dictionaries,
        format: SegmentFormat::NativeV2,
        source_path: None,
    })
}

fn decode_columns(bytes: &[u8], schema: &Schema) -> Result<(Vec<Row>, Vec<Vec<String>>)> {
    let mut input = Decoder::new(bytes, "segment rows");
    let row_count = input.u64()? as usize;
    let mut row_ids = Vec::with_capacity(row_count);
    let mut previous = None;
    for _ in 0..row_count {
        let row_id = input.u64()?;
        if previous.map(|value| value >= row_id).unwrap_or(false) {
            return Err(CellRevError::InvalidFormat(
                "row ids are not strictly increasing".into(),
            ));
        }
        previous = Some(row_id);
        row_ids.push(row_id);
    }
    let column_count = input.u32()? as usize;
    if column_count != schema.len() {
        return Err(CellRevError::InvalidFormat(
            "row section column count mismatch".into(),
        ));
    }
    let mut columns: Vec<Vec<Value>> = Vec::with_capacity(column_count);
    let mut dictionaries = Vec::with_capacity(column_count);
    for column in schema.columns() {
        let encoded_type = DataType::from_tag(input.u8()?)?;
        if encoded_type != column.data_type {
            return Err(CellRevError::InvalidFormat(format!(
                "encoded type for {} does not match schema",
                column.name
            )));
        }
        let mut values = Vec::with_capacity(row_count);
        match column.data_type {
            DataType::Int64 => {
                for _ in 0..row_count {
                    values.push(match input.u8()? {
                        0 => Value::Null,
                        1 => Value::Int64(input.i64()?),
                        other => {
                            return Err(CellRevError::InvalidFormat(format!(
                                "invalid int tag {other}"
                            )))
                        }
                    });
                }
                dictionaries.push(Vec::new());
            }
            DataType::Bool => {
                for _ in 0..row_count {
                    values.push(match input.u8()? {
                        0 => Value::Null,
                        1 => Value::Bool(false),
                        2 => Value::Bool(true),
                        other => {
                            return Err(CellRevError::InvalidFormat(format!(
                                "invalid bool tag {other}"
                            )))
                        }
                    });
                }
                dictionaries.push(Vec::new());
            }
            DataType::Utf8 => {
                let count = input.u32()? as usize;
                let mut dictionary = Vec::with_capacity(count);
                let mut prior: Option<String> = None;
                for _ in 0..count {
                    let value = input.string()?;
                    if prior.as_ref().map(|p| p >= &value).unwrap_or(false) {
                        return Err(CellRevError::InvalidFormat(
                            "dictionary is not canonical".into(),
                        ));
                    }
                    prior = Some(value.clone());
                    dictionary.push(value);
                }
                for _ in 0..row_count {
                    let code = input.u32()?;
                    if code == NULL_CODE {
                        values.push(Value::Null);
                    } else {
                        let value = dictionary.get(code as usize).ok_or_else(|| {
                            CellRevError::InvalidFormat(format!(
                                "dictionary code {code} out of range"
                            ))
                        })?;
                        values.push(Value::Utf8(value.clone()));
                    }
                }
                dictionaries.push(dictionary);
            }
        }
        for value in &values {
            column.validate(value)?;
        }
        columns.push(values);
    }
    input.finish()?;

    let mut rows = Vec::with_capacity(row_count);
    for (row_index, row_id) in row_ids.into_iter().enumerate() {
        let values = columns
            .iter()
            .map(|column| column[row_index].clone())
            .collect();
        rows.push(Row::new(row_id, values));
    }
    Ok((rows, dictionaries))
}

fn decode_stats(bytes: &[u8], schema: &Schema) -> Result<Vec<PageStats>> {
    let mut input = Decoder::new(bytes, "segment statistics");
    let page_count = input.u32()? as usize;
    let mut pages = Vec::with_capacity(page_count);
    for _ in 0..page_count {
        let first_ordinal = input.u64()?;
        let last_ordinal = input.u64()?;
        let row_count = input.u32()?;
        let column_count = input.u32()? as usize;
        if column_count != schema.len() {
            return Err(CellRevError::InvalidFormat(
                "statistics column count mismatch".into(),
            ));
        }
        let mut columns = Vec::with_capacity(column_count);
        for column in schema.columns() {
            let null_count = input.u64()?;
            let non_null_count = input.u64()?;
            let present = input.u8()?;
            let (min, max) = match present {
                0 => (None, None),
                1 => (Some(input.value()?), Some(input.value()?)),
                other => {
                    return Err(CellRevError::InvalidFormat(format!(
                        "invalid zone map presence {other}"
                    )))
                }
            };
            for value in min.iter().chain(max.iter()) {
                column.validate(value)?;
                if value.is_null() {
                    return Err(CellRevError::InvalidFormat(
                        "zone map bounds cannot be null".into(),
                    ));
                }
            }
            columns.push(ZoneMap {
                min,
                max,
                null_count,
                non_null_count,
            });
        }
        if row_count > 0 && last_ordinal < first_ordinal {
            return Err(CellRevError::InvalidFormat(
                "page row-id bounds are reversed".into(),
            ));
        }
        pages.push(PageStats {
            first_ordinal,
            last_ordinal,
            row_count,
            columns,
        });
    }
    input.finish()?;
    Ok(pages)
}

fn native_version(bytes: &[u8]) -> Result<u16> {
    if bytes.len() < 6 {
        return Err(CellRevError::InvalidFormat(
            "segment is truncated before its version".into(),
        ));
    }
    let mut version_bytes = [0u8; 2];
    version_bytes.copy_from_slice(&bytes[4..6]);
    Ok(u16::from_le_bytes(version_bytes))
}

fn validate_decoded_pages(
    rows: &[Row],
    pages: &[PageStats],
    page_size: u32,
    column_count: usize,
) -> Result<()> {
    if page_size == 0 {
        return Err(CellRevError::InvalidFormat("page size is zero".into()));
    }
    let expected = build_page_stats(rows, column_count, page_size);
    if expected != pages {
        return Err(CellRevError::InvalidFormat(
            "persisted statistics do not match row payload".into(),
        ));
    }
    Ok(())
}

fn decode_legacy(bytes: &[u8]) -> Result<Segment> {
    if bytes.len() < 8 {
        return Err(CellRevError::InvalidFormat(
            "legacy segment is truncated".into(),
        ));
    }
    let payload_length = bytes.len() - 8;
    let (payload, checksum_bytes) = bytes.split_at(payload_length);
    let mut expected_array = [0u8; 8];
    expected_array.copy_from_slice(checksum_bytes);
    let expected = u64::from_le_bytes(expected_array);
    let actual = checksum(payload);
    if expected != actual {
        return Err(CellRevError::ChecksumMismatch {
            section: "legacy-segment".into(),
            expected,
            actual,
        });
    }
    let mut input = Decoder::new(payload, "legacy segment");
    input.expect(LEGACY_MAGIC)?;
    let version = input.u16()?;
    if version != LEGACY_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "legacy segment",
            version,
        });
    }
    let segment_id = input.string()?;
    validate_segment_id(&segment_id)?;
    let schema = input.schema()?;
    let page_size = input.u32()?;
    let row_count = input.u32()? as usize;
    let mut rows = Vec::with_capacity(row_count);
    let mut previous = None;
    for _ in 0..row_count {
        let row_id = u64::from(input.u32()?);
        if previous.map(|value| value >= row_id).unwrap_or(false) {
            return Err(CellRevError::InvalidFormat(
                "legacy row ids are not increasing".into(),
            ));
        }
        previous = Some(row_id);
        let mut values = Vec::with_capacity(schema.len());
        for column in schema.columns() {
            let value = input.value()?;
            column.validate(&value)?;
            values.push(value);
        }
        rows.push(Row::new(row_id, values));
    }
    input.finish()?;
    let pages = build_page_stats(&rows, schema.len(), page_size);
    let dictionaries = build_dictionaries(&rows, &schema);
    Ok(Segment {
        segment_id,
        schema,
        rows,
        page_size,
        pages,
        dictionaries,
        format: SegmentFormat::LegacyV1,
        source_path: None,
    })
}
