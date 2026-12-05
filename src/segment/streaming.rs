//! Streaming, memory-bounded segment writer and its v3 on-disk format.
//!
//! A streaming segment is a sequence of independently checksummed *frames*,
//! each holding one flushed batch (at most one target page worth of rows):
//!
//! ```text
//! CRSG | version=3
//! frame(page 0) frame(page 1) ... frame(page N-1) frame(footer) trailer
//! ```
//!
//! Every frame is `payload_len:u64 | payload_checksum:u64 | payload`. The
//! final, fixed-size completion trailer records the footer location and its
//! own checksum. A file without a valid trailer is, by definition, an
//! incomplete segment: [`crate::segment::Segment::open`] refuses it, so a
//! half-written page can never be observed as a finished segment.
//!
//! Batching is deterministic for a fixed page size and budget: rows are taken
//! in increasing row id order and a batch is flushed exactly when (a) it
//! reaches `page_size` rows or (b) the next row would push retained buffered
//! state past the memory budget. Per-batch dictionaries are canonical
//! (lexicographically sorted), so the same logical input always encodes to
//! the same bytes regardless of how many batches were needed.

use super::codec::{checksum, read_file, Decoder, StreamEncoder, NULL_CODE};
use super::{PageStats, Segment, ZoneMap};
use crate::error::{CellRevError, Result};
use crate::types::{DataType, Row, Schema, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub const STREAMING_MAGIC: &[u8; 4] = b"CRSG";
pub const STREAMING_VERSION: u16 = 3;
pub const TRAILER_MAGIC: &[u8; 4] = b"CRSF";
pub(crate) const TRAILER_LEN: u64 = 30;

const ROW_OVERHEAD: usize = 32;
const VALUE_SIZE: usize = std::mem::size_of::<Value>();

/// Bounds the *retained* memory of a streaming write. The writer never holds
/// more than the limit of buffered row state: before a new row would cross
/// the limit, the current batch is flushed and its charges released.
///
/// Encoder scratch used while flushing a batch is transient, bounded by that
/// same batch, and released before the next row is admitted.
#[derive(Clone, Copy, Debug)]
pub struct MemoryBudget {
    limit: usize,
    retained: usize,
    peak: usize,
}

impl MemoryBudget {
    pub fn new(limit: usize) -> Result<Self> {
        if limit == 0 {
            return Err(CellRevError::BudgetExceeded(
                "streaming memory budget must be positive".into(),
            ));
        }
        Ok(Self {
            limit,
            retained: 0,
            peak: 0,
        })
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn retained(&self) -> usize {
        self.retained
    }

    pub fn peak(&self) -> usize {
        self.peak
    }

    fn reserve(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.limit {
            return Err(CellRevError::BudgetExceeded(format!(
                "a single row needs ~{bytes} bytes but the budget is {} bytes",
                self.limit
            )));
        }
        self.retained = self.retained.saturating_add(bytes);
        self.peak = self.peak.max(self.retained);
        Ok(())
    }

    fn release(&mut self, bytes: usize) {
        self.retained = self.retained.saturating_sub(bytes);
    }

    /// Returns true when reserving `bytes` would cross the limit.
    fn would_exceed(&self, bytes: usize) -> bool {
        self.retained.saturating_add(bytes) > self.limit
    }
}

/// Upper bound on the memory a single retained row can occupy inside the
/// writer, including the possible second copy of a distinct UTF-8 value held
/// by the batch dictionary.
fn estimate_row(values: &[Value]) -> usize {
    let mut bytes = ROW_OVERHEAD + values.len().saturating_mul(VALUE_SIZE);
    for value in values {
        if let Value::Utf8(text) = value {
            bytes = bytes
                .saturating_add(text.len().saturating_mul(2))
                .saturating_add(2);
        }
    }
    bytes
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct FrameLocator {
    offset: u64,
    length: u64,
}

pub struct StreamingSegmentWriter {
    temp_path: PathBuf,
    encoder: Option<StreamEncoder<File>>,
    segment_id: String,
    schema: Schema,
    page_size: u32,
    budget: MemoryBudget,
    rows: Vec<Row>,
    batch_charge: usize,
    dictionaries: Vec<BTreeSet<String>>,
    zones: Vec<ZoneMap>,
    frames: Vec<FrameLocator>,
    previous_row_id: Option<u64>,
    total_rows: u64,
    flushed: bool,
}

impl StreamingSegmentWriter {
    pub fn new(
        temp_path: impl Into<PathBuf>,
        segment_id: impl Into<String>,
        schema: Schema,
        page_size: u32,
        budget: MemoryBudget,
    ) -> Result<Self> {
        if page_size == 0 {
            return Err(CellRevError::Schema("page size must be positive".into()));
        }
        let segment_id = segment_id.into();
        super::validate_segment_id(&segment_id)?;
        let temp_path = temp_path.into();
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|error| CellRevError::io(&temp_path, error))?;
        file.write_all(STREAMING_MAGIC)
            .map_err(|error| CellRevError::io(&temp_path, error))?;
        file.write_all(&STREAMING_VERSION.to_le_bytes())
            .map_err(|error| CellRevError::io(&temp_path, error))?;
        let column_count = schema.len();
        Ok(Self {
            temp_path,
            encoder: Some(StreamEncoder::new(file)),
            segment_id,
            schema,
            page_size,
            budget,
            rows: Vec::new(),
            batch_charge: 0,
            dictionaries: (0..column_count).map(|_| BTreeSet::new()).collect(),
            zones: (0..column_count).map(|_| ZoneMap::empty()).collect(),
            frames: Vec::new(),
            previous_row_id: None,
            total_rows: 0,
            flushed: false,
        })
    }

    pub fn budget(&self) -> &MemoryBudget {
        &self.budget
    }

    pub fn frames_written(&self) -> usize {
        self.frames.len()
    }

    pub fn temp_path(&self) -> &Path {
        &self.temp_path
    }

    pub fn push_row(&mut self, row: Row) -> Result<()> {
        self.schema.validate_values(&row.values)?;
        if let Some(previous) = self.previous_row_id {
            if row.row_id <= previous {
                return Err(CellRevError::Row(format!(
                    "streaming rows must be strictly increasing: row {} follows {previous}",
                    row.row_id
                )));
            }
        }
        let estimated = estimate_row(&row.values);
        if !self.rows.is_empty() && self.budget.would_exceed(estimated) {
            self.flush_batch()?;
        }
        self.budget.reserve(estimated)?;
        self.batch_charge = self.batch_charge.saturating_add(estimated);
        if !self.rows.is_empty() && self.rows.len() as u32 >= self.page_size {
            self.flush_batch()?;
        }
        for (column_index, value) in row.values.iter().enumerate() {
            self.zones[column_index].observe(value);
            if let Value::Utf8(text) = value {
                self.dictionaries[column_index].insert(text.clone());
            }
        }
        self.previous_row_id = Some(row.row_id);
        self.total_rows += 1;
        self.rows.push(row);
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let encoder = self
            .encoder
            .as_mut()
            .ok_or_else(|| CellRevError::IncompleteSegment("writer already finished".into()))?;
        let offset = encoder.position()?;
        let handle = encoder.begin_frame()?;
        stream_page_payload(
            encoder,
            &self.rows,
            &self.schema,
            &self.dictionaries,
            &self.zones,
        )?;
        let length = encoder.end_frame(handle)?;
        self.frames.push(FrameLocator { offset, length });
        self.budget.release(self.batch_charge);
        self.batch_charge = 0;
        for dictionary in &mut self.dictionaries {
            dictionary.clear();
        }
        for zone in &mut self.zones {
            *zone = ZoneMap::empty();
        }
        self.rows.clear();
        self.flushed = true;
        Ok(())
    }

    /// Flushes the final batch, writes the footer and completion trailer, and
    /// fsyncs the file. After this returns the segment on disk is complete and
    /// self-describing; until this point it is unreadable by design.
    pub fn finish(mut self) -> Result<StreamingFinish> {
        self.flush_batch()?;
        let total_rows = self.total_rows;
        let peak_buffered = self.budget.peak();
        let retained = self.budget.retained();
        let budget_limit = self.budget.limit();
        let encoder = self
            .encoder
            .as_mut()
            .ok_or_else(|| CellRevError::IncompleteSegment("writer already finished".into()))?;
        let footer_offset = encoder.position()?;
        let footer_handle = encoder.begin_frame()?;
        stream_footer(
            encoder,
            &self.segment_id,
            &self.schema,
            self.page_size,
            total_rows,
            &self.frames,
        )?;
        let footer_frame_length = encoder.end_frame(footer_handle)?;

        // The completion trailer is fixed-size; it is written directly rather
        // than as a frame so its absolute location is derivable from EOF.
        let mut trailer = Vec::with_capacity(TRAILER_LEN as usize);
        trailer.extend_from_slice(TRAILER_MAGIC);
        trailer.extend_from_slice(&STREAMING_VERSION.to_le_bytes());
        trailer.extend_from_slice(&footer_offset.to_le_bytes());
        trailer.extend_from_slice(&footer_frame_length.to_le_bytes());
        debug_assert_eq!(trailer.len() as u64, TRAILER_LEN - 8);
        let digest = checksum(&trailer);
        let inner = encoder.inner_file_mut();
        inner
            .write_all(&trailer)
            .map_err(|error| CellRevError::io(&self.temp_path, error))?;
        inner
            .write_all(&digest.to_le_bytes())
            .map_err(|error| CellRevError::io(&self.temp_path, error))?;
        inner
            .sync_all()
            .map_err(|error| CellRevError::io(&self.temp_path, error))?;
        Ok(StreamingFinish {
            temp_path: self.temp_path,
            frames: self.frames.len(),
            flushed: self.flushed,
            peak_buffered,
            retained,
            budget_limit,
            footer_offset,
            footer_frame_length,
        })
    }
}

#[derive(Clone, Debug)]
pub struct StreamingFinish {
    pub temp_path: PathBuf,
    pub frames: usize,
    pub flushed: bool,
    pub peak_buffered: usize,
    pub retained: usize,
    pub budget_limit: usize,
    pub footer_offset: u64,
    pub footer_frame_length: u64,
}

fn stream_page_payload(
    encoder: &mut StreamEncoder<File>,
    rows: &[Row],
    schema: &Schema,
    dictionaries: &[BTreeSet<String>],
    zones: &[ZoneMap],
) -> Result<()> {
    encoder.write_u64(rows.len() as u64)?;
    for row in rows {
        encoder.write_u64(row.row_id)?;
    }
    encoder.write_u32(schema.len() as u32)?;
    let page = PageStats {
        first_ordinal: rows.first().map(|row| row.row_id).unwrap_or(0),
        last_ordinal: rows.last().map(|row| row.row_id).unwrap_or(0),
        row_count: rows.len() as u32,
        columns: zones.to_vec(),
    };
    for (column_index, column) in schema.columns().iter().enumerate() {
        encoder.write_u8(column.data_type.tag())?;
        match column.data_type {
            DataType::Int64 => {
                for row in rows {
                    match &row.values[column_index] {
                        Value::Null => encoder.write_u8(0)?,
                        Value::Int64(value) => {
                            encoder.write_u8(1)?;
                            encoder.write_i64(*value)?;
                        }
                        _ => unreachable!("schema validation enforces value types"),
                    }
                }
            }
            DataType::Bool => {
                for row in rows {
                    match &row.values[column_index] {
                        Value::Null => encoder.write_u8(0)?,
                        Value::Bool(false) => encoder.write_u8(1)?,
                        Value::Bool(true) => encoder.write_u8(2)?,
                        _ => unreachable!("schema validation enforces value types"),
                    }
                }
            }
            DataType::Utf8 => {
                let dictionary: Vec<&String> = dictionaries[column_index].iter().collect();
                encoder.write_u32(dictionary.len() as u32)?;
                let codes: BTreeMap<&str, u32> = dictionary
                    .iter()
                    .enumerate()
                    .map(|(index, value)| (value.as_str(), index as u32))
                    .collect();
                for value in &dictionary {
                    encoder.write_string(value)?;
                }
                for row in rows {
                    match &row.values[column_index] {
                        Value::Null => encoder.write_u32(NULL_CODE)?,
                        Value::Utf8(value) => encoder.write_u32(
                            *codes.get(value.as_str()).expect("dict contains value"),
                        )?,
                        _ => unreachable!("schema validation enforces value types"),
                    }
                }
            }
        }
    }
    stream_page_stats(encoder, &page)
}

fn stream_page_stats(encoder: &mut StreamEncoder<File>, page: &PageStats) -> Result<()> {
    encoder.write_u64(page.first_ordinal)?;
    encoder.write_u64(page.last_ordinal)?;
    encoder.write_u32(page.row_count)?;
    encoder.write_u32(page.columns.len() as u32)?;
    for zone in &page.columns {
        encoder.write_u64(zone.null_count)?;
        encoder.write_u64(zone.non_null_count)?;
        match (&zone.min, &zone.max) {
            (Some(min), Some(max)) => {
                encoder.write_u8(1)?;
                encoder.write_value(min)?;
                encoder.write_value(max)?;
            }
            (None, None) => encoder.write_u8(0)?,
            _ => {
                return Err(CellRevError::InvalidFormat(
                    "incomplete zone map in streaming page".into(),
                ))
            }
        }
    }
    Ok(())
}

fn stream_footer(
    encoder: &mut StreamEncoder<File>,
    segment_id: &str,
    schema: &Schema,
    page_size: u32,
    total_rows: u64,
    frames: &[FrameLocator],
) -> Result<()> {
    encoder.write_string(segment_id)?;
    encoder.write_schema(schema)?;
    encoder.write_u32(page_size)?;
    encoder.write_u64(total_rows)?;
    encoder.write_u64(schema.fingerprint())?;
    encoder.write_u32(frames.len() as u32)?;
    for frame in frames {
        encoder.write_u64(frame.offset)?;
        encoder.write_u64(frame.length)?;
    }
    Ok(())
}

/// Decodes a completed v3 streaming segment. A missing or invalid completion
/// trailer fails with [`CellRevError::IncompleteSegment`] before any page is
/// trusted, so truncated output can never surface as a finished segment.
pub fn decode_streaming(bytes: &[u8], source_path: Option<PathBuf>) -> Result<Segment> {
    let header_len = 6usize;
    if bytes.len() < header_len + TRAILER_LEN as usize {
        return Err(CellRevError::IncompleteSegment(format!(
            "file is too small to hold a streaming header and completion trailer ({} bytes)",
            bytes.len()
        )));
    }
    let mut header = Decoder::new(&bytes[..header_len], "streaming header");
    header.expect(STREAMING_MAGIC)?;
    let version = header.u16()?;
    if version != STREAMING_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "streaming segment",
            version,
        });
    }
    let trailer_start = bytes.len() - TRAILER_LEN as usize;
    let trailer_digest_at = bytes.len() - 8;
    let trailer_body = &bytes[trailer_start..trailer_digest_at];
    let mut digest_bytes = [0u8; 8];
    digest_bytes.copy_from_slice(&bytes[trailer_digest_at..]);
    let expected_digest = u64::from_le_bytes(digest_bytes);
    if &trailer_body[..4] != TRAILER_MAGIC {
        return Err(CellRevError::IncompleteSegment(
            "completion trailer magic missing; segment was never finalized".into(),
        ));
    }
    if checksum(trailer_body) != expected_digest {
        return Err(CellRevError::IncompleteSegment(
            "completion trailer checksum does not match".into(),
        ));
    }
    let mut trailer = Decoder::new(trailer_body, "streaming trailer");
    trailer.expect(TRAILER_MAGIC)?;
    let trailer_version = trailer.u16()?;
    if trailer_version != STREAMING_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "streaming trailer",
            version: trailer_version,
        });
    }
    let footer_offset = trailer.u64()? as usize;
    let footer_frame_length = trailer.u64()? as usize;
    trailer.finish()?;
    if footer_offset
        .checked_add(footer_frame_length)
        .map(|end| end != trailer_start)
        .unwrap_or(true)
    {
        return Err(CellRevError::InvalidFormat(
            "footer location does not abut the completion trailer".into(),
        ));
    }

    let footer_payload = read_frame(bytes, footer_offset, footer_frame_length, "footer")?;
    let mut footer = Decoder::new(footer_payload, "streaming footer");
    let segment_id = footer.string()?;
    let schema = footer.schema()?;
    let page_size = footer.u32()?;
    let expected_rows = footer.u64()? as usize;
    let expected_fingerprint = footer.u64()?;
    let page_count = footer.u32()? as usize;
    let mut locators = Vec::with_capacity(page_count);
    for _ in 0..page_count {
        locators.push(FrameLocator {
            offset: footer.u64()?,
            length: footer.u64()?,
        });
    }
    footer.finish()?;
    if expected_fingerprint != schema.fingerprint() {
        return Err(CellRevError::InvalidFormat(
            "streaming schema fingerprint mismatch".into(),
        ));
    }
    if page_size == 0 {
        return Err(CellRevError::InvalidFormat(
            "streaming page size is zero".into(),
        ));
    }
    if let Some(first) = locators.first() {
        if first.offset as usize != header_len {
            return Err(CellRevError::InvalidFormat(
                "first streaming page does not follow the header".into(),
            ));
        }
    }
    let mut expected_next = header_len;
    for (index, locator) in locators.iter().enumerate() {
        if locator.offset as usize != expected_next {
            return Err(CellRevError::InvalidFormat(format!(
                "streaming page {index} is not contiguous with the previous frame"
            )));
        }
        expected_next = expected_next
            .checked_add(locator.length as usize)
            .ok_or_else(|| CellRevError::InvalidFormat("frame length overflow".into()))?;
    }
    if expected_next != footer_offset {
        return Err(CellRevError::InvalidFormat(
            "page frames do not reach the footer".into(),
        ));
    }

    let mut all_rows: Vec<Row> = Vec::with_capacity(expected_rows);
    let mut pages = Vec::with_capacity(page_count);
    let mut dictionaries: Vec<BTreeSet<String>> =
        (0..schema.len()).map(|_| BTreeSet::new()).collect();
    let mut previous_row_id: Option<u64> = None;
    for (index, locator) in locators.iter().enumerate() {
        let payload = read_frame(
            bytes,
            locator.offset as usize,
            locator.length as usize,
            &format!("page {index}"),
        )?;
        let (page_rows, page, page_dictionaries) =
            decode_page_payload(payload, &schema, previous_row_id)?;
        if page_rows.is_empty() {
            return Err(CellRevError::InvalidFormat(format!(
                "streaming page {index} is empty"
            )));
        }
        previous_row_id = page_rows.last().map(|row| row.row_id);
        let recomputed = super::rebuild_page_stats(&page_rows, schema.len());
        if recomputed.len() != 1 || recomputed[0] != page {
            return Err(CellRevError::InvalidFormat(format!(
                "streaming page {index} statistics do not match its rows"
            )));
        }
        for (column_index, values) in page_dictionaries.into_iter().enumerate() {
            dictionaries[column_index].extend(values);
        }
        all_rows.extend(page_rows);
        pages.push(page);
    }
    if all_rows.len() != expected_rows {
        return Err(CellRevError::InvalidFormat(format!(
            "footer expects {expected_rows} rows but frames contain {}",
            all_rows.len()
        )));
    }
    Ok(Segment::from_streaming_parts(
        segment_id,
        schema,
        all_rows,
        page_size,
        pages,
        dictionaries
            .into_iter()
            .map(|values| values.into_iter().collect())
            .collect(),
        source_path,
    )?)
}

fn read_frame<'a>(
    bytes: &'a [u8],
    offset: usize,
    frame_length: usize,
    label: &str,
) -> Result<&'a [u8]> {
    let end = offset
        .checked_add(frame_length)
        .ok_or_else(|| CellRevError::InvalidFormat(format!("{label} frame overflows")))?;
    if end > bytes.len() || frame_length < 16 {
        return Err(CellRevError::InvalidFormat(format!(
            "{label} frame {offset}..{end} is outside the file"
        )));
    }
    let mut header = Decoder::new(&bytes[offset..offset + 16], &format!("{label} frame header"));
    let payload_len = header.u64()? as usize;
    let expected = header.u64()?;
    header.finish()?;
    if payload_len + 16 != frame_length {
        return Err(CellRevError::InvalidFormat(format!(
            "{label} frame length {frame_length} does not match payload length {payload_len}"
        )));
    }
    let payload = &bytes[offset + 16..end];
    let actual = checksum(payload);
    if actual != expected {
        return Err(CellRevError::ChecksumMismatch {
            section: format!("streaming-{label}"),
            expected,
            actual,
        });
    }
    Ok(payload)
}

fn decode_page_payload(
    bytes: &[u8],
    schema: &Schema,
    previous_row_id: Option<u64>,
) -> Result<(Vec<Row>, PageStats, Vec<Vec<String>>)> {
    let mut input = Decoder::new(bytes, "streaming page payload");
    let row_count = input.u64()? as usize;
    let mut row_ids = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let row_id = input.u64()?;
        if let Some(previous) = previous_row_id {
            if row_id <= previous {
                return Err(CellRevError::InvalidFormat(
                    "streaming row ids are not strictly increasing across pages".into(),
                ));
            }
        }
        if row_ids.last().map(|value| value >= &row_id).unwrap_or(false) {
            return Err(CellRevError::InvalidFormat(
                "streaming row ids are not strictly increasing".into(),
            ));
        }
        row_ids.push(row_id);
    }
    let column_count = input.u32()? as usize;
    if column_count != schema.len() {
        return Err(CellRevError::InvalidFormat(
            "streaming page column count mismatch".into(),
        ));
    }
    let mut columns: Vec<Vec<Value>> = Vec::with_capacity(column_count);
    let mut page_dictionaries = Vec::with_capacity(column_count);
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
                page_dictionaries.push(Vec::new());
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
                page_dictionaries.push(Vec::new());
            }
            DataType::Utf8 => {
                let count = input.u32()? as usize;
                let mut dictionary = Vec::with_capacity(count);
                let mut prior: Option<String> = None;
                for _ in 0..count {
                    let value = input.string()?;
                    if prior.as_ref().map(|p| p >= &value).unwrap_or(false) {
                        return Err(CellRevError::InvalidFormat(
                            "streaming dictionary is not canonical".into(),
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
                                "streaming dictionary code {code} out of range"
                            ))
                        })?;
                        values.push(Value::Utf8(value.clone()));
                    }
                }
                page_dictionaries.push(dictionary);
            }
        }
        for value in &values {
            column.validate(value)?;
        }
        columns.push(values);
    }
    let page = decode_page_stats(&mut input, schema)?;
    input.finish()?;
    if page.row_count as usize != row_count {
        return Err(CellRevError::InvalidFormat(
            "streaming page stats row count disagrees with payload".into(),
        ));
    }
    if page.first_ordinal != row_ids.first().copied().unwrap_or(0)
        || page.last_ordinal != row_ids.last().copied().unwrap_or(0)
    {
        return Err(CellRevError::InvalidFormat(
            "streaming page ordinal bounds disagree with row ids".into(),
        ));
    }
    let mut rows = Vec::with_capacity(row_count);
    for (row_index, row_id) in row_ids.into_iter().enumerate() {
        let values = columns
            .iter()
            .map(|column| column[row_index].clone())
            .collect();
        rows.push(Row::new(row_id, values));
    }
    Ok((rows, page, page_dictionaries))
}

fn decode_page_stats(input: &mut Decoder, schema: &Schema) -> Result<PageStats> {
    let first_ordinal = input.u64()?;
    let last_ordinal = input.u64()?;
    let row_count = input.u32()?;
    let column_count = input.u32()? as usize;
    if column_count != schema.len() {
        return Err(CellRevError::InvalidFormat(
            "streaming statistics column count mismatch".into(),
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
                    "streaming zone map bounds cannot be null".into(),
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
            "streaming page row-id bounds are reversed".into(),
        ));
    }
    Ok(PageStats {
        first_ordinal,
        last_ordinal,
        row_count,
        columns,
    })
}

/// Reads a complete streaming segment from disk, rejecting unfinished files.
pub fn open_streaming(path: &Path) -> Result<Segment> {
    let bytes = read_file(path)?;
    let mut segment = decode_streaming(&bytes, Some(path.to_path_buf()))?;
    segment.set_source_path(path.to_path_buf());
    Ok(segment)
}
