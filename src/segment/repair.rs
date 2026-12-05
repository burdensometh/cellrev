//! Statistics-only repair for native v2 segments.
//!
//! The repair gate trusts only the envelope framing, the checksum-verified
//! `metadata` and `rows` sections, and the production decoders that validate
//! every row payload against the schema. Page zone maps are *derived* data:
//! they are recomputed from the validated rows with the same builder used by
//! `SegmentBuilder`, then encoded with the production stats encoder and
//! spliced into a fresh deterministic envelope.
//!
//! The damaged `stats` section is never decoded into data and its boundary
//! values are never used to reconstruct rows. If metadata or rows cannot be
//! fully validated, the repair is rejected and the source file is never
//! touched by this module.

use super::codec::{checksum, read_file, Decoder, Encoder};
use super::{
    build_page_stats, decode_columns, decode_stats, encode_stats, validate_segment_id,
    NATIVE_MAGIC, NATIVE_VERSION,
};
use crate::error::{CellRevError, Result};
use crate::types::{Row, Schema};
use std::path::{Path, PathBuf};

/// Classification of the damage found in the statistics section.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatsDamage {
    /// The section payload checksum does not match its header.
    ChecksumMismatch { expected: u64, actual: u64 },
    /// The declared section length runs past end of file.
    Truncated {
        expected_length: u64,
        available: u64,
    },
    /// The checksum is valid but the persisted zone maps are missing,
    /// malformed, or do not equal the statistics recomputed from rows.
    SemanticMismatch,
}

/// The outcome of validating a statistics-damaged segment and rebuilding its
/// statistics. `repaired_bytes` is a complete native v2 envelope whose
/// metadata and rows sections are the original verified bytes and whose
/// stats section is freshly derived. The source path is not modified.
#[derive(Clone, Debug)]
pub struct RebuiltStatistics {
    pub source_path: PathBuf,
    pub segment_id: String,
    pub schema: Schema,
    pub rows: Vec<Row>,
    pub page_size: u32,
    pub pages: Vec<super::PageStats>,
    pub repaired_bytes: Vec<u8>,
    /// `None` when the on-disk statistics were already correct (the rebuild
    /// is then a canonical no-op encoding).
    pub damage: Option<StatsDamage>,
}

struct RawSection<'a> {
    label: String,
    declared_length: u64,
    expected_checksum: u64,
    payload: Option<&'a [u8]>,
    actual_checksum: Option<u64>,
    /// Bytes remaining in the file at the payload start (used for the
    /// truncation diagnostic).
    available_payload: u64,
}

/// Validate `path` and produce the repaired envelope bytes without writing
/// anything. The caller is responsible for the atomic commit.
pub fn rebuild_statistics(path: impl AsRef<Path>) -> Result<RebuiltStatistics> {
    let path = path.as_ref();
    let bytes = read_file(path)?;
    rebuild_statistics_bytes(path, &bytes)
}

/// Same as [`rebuild_statistics`] but operates on an in-memory image, which
/// keeps the repair gate testable and lets callers stage bytes themselves.
pub fn rebuild_statistics_bytes(source: &Path, bytes: &[u8]) -> Result<RebuiltStatistics> {
    let mut envelope = Decoder::new(bytes, "native segment envelope");
    envelope.expect(NATIVE_MAGIC)?;
    let version = envelope.u16()?;
    if version != NATIVE_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "segment",
            version,
        });
    }

    // Parse the three section headers. A payload truncation in the final
    // (stats) section is tolerable because stats are regenerated; truncation
    // of metadata or rows is rejected below via the missing payload.
    let mut sections: Vec<RawSection<'_>> = Vec::new();
    for _ in 0..3 {
        let label = envelope.string()?;
        let declared_length = envelope.u64()?;
        let expected_checksum = envelope.u64()?;
        let length = usize::try_from(declared_length)
            .map_err(|_| CellRevError::InvalidFormat("section length exceeds usize".into()))?;
        let available_payload = envelope.remaining() as u64;
        match envelope.take(length) {
            Ok(payload) => {
                sections.push(RawSection {
                    label,
                    declared_length,
                    expected_checksum,
                    payload: Some(payload),
                    actual_checksum: Some(checksum(payload)),
                    available_payload,
                });
            }
            Err(_) => {
                sections.push(RawSection {
                    label,
                    declared_length,
                    expected_checksum,
                    payload: None,
                    actual_checksum: None,
                    available_payload,
                });
                break;
            }
        }
    }

    let metadata = unique_section(&sections, "metadata")?;
    let rows = unique_section(&sections, "rows")?;

    // The repair gate: metadata and rows must be fully present and carry
    // matching checksums. Any failure here rejects the repair outright and
    // takes precedence over the statistics section (which may not even be
    // reachable in a truncated file).
    let metadata_bytes = metadata.payload.ok_or_else(|| {
        CellRevError::InvalidFormat("cannot repair segment: metadata section is truncated".into())
    })?;
    require_checksum(metadata, "metadata")?;
    let rows_bytes = rows.payload.ok_or_else(|| {
        CellRevError::InvalidFormat("cannot repair segment: rows section is truncated".into())
    })?;
    require_checksum(rows, "rows")?;

    // Decode and validate metadata through the production path.
    let mut meta = Decoder::new(metadata_bytes, "segment metadata");
    let segment_id = meta.string()?;
    validate_segment_id(&segment_id)?;
    let schema = meta.schema()?;
    let page_size = meta.u32()?;
    let expected_rows = meta.u64()? as usize;
    let expected_fingerprint = meta.u64()?;
    meta.finish()?;
    if expected_fingerprint != schema.fingerprint() {
        return Err(CellRevError::InvalidFormat(
            "cannot repair segment: schema fingerprint mismatch in metadata".into(),
        ));
    }
    if page_size == 0 {
        return Err(CellRevError::InvalidFormat(
            "cannot repair segment: metadata declares page size zero".into(),
        ));
    }

    // Decode the row payload through the production column decoder, which
    // enforces row-id ordering, column count, encoded types, dictionary
    // canonicality/range, trailing bytes, and per-value schema validation
    // (nullability and declared data type).
    let (decoded_rows, _dictionaries) = decode_columns(rows_bytes, &schema)?;
    if decoded_rows.len() != expected_rows {
        return Err(CellRevError::InvalidFormat(format!(
            "cannot repair segment: metadata says {expected_rows} rows but verified row section has {}",
            decoded_rows.len()
        )));
    }

    // The single source of truth for the replacement statistics.
    let pages = build_page_stats(&decoded_rows, schema.len(), page_size);

    // Metadata and rows are already verified. The stats descriptor may be
    // absent only when its own header was unreadable; in that case the
    // rebuild simply emits a fresh stats section.
    let fallback_stats = RawSection {
        label: "stats".to_owned(),
        declared_length: 0,
        expected_checksum: 0,
        payload: None,
        actual_checksum: None,
        available_payload: 0,
    };
    let stats = unique_section(&sections, "stats").unwrap_or(&fallback_stats);
    let damage = classify_stats_damage(stats, &schema, &pages);

    // Encode the fresh stats with the production encoder.
    let stats_bytes = encode_stats(&pages)?;

    // Splice a deterministic envelope: verified metadata/rows bytes and
    // their original checksums are carried verbatim; only the stats
    // descriptor and payload are replaced.
    let mut output = Encoder::new();
    output.raw(NATIVE_MAGIC);
    output.u16(NATIVE_VERSION);
    write_section(
        &mut output,
        "metadata",
        metadata_bytes,
        metadata.expected_checksum,
    )?;
    write_section(&mut output, "rows", rows_bytes, rows.expected_checksum)?;
    write_section(&mut output, "stats", &stats_bytes, checksum(&stats_bytes))?;

    Ok(RebuiltStatistics {
        source_path: source.to_path_buf(),
        segment_id,
        schema,
        rows: decoded_rows,
        page_size,
        pages,
        repaired_bytes: output.into_bytes(),
        damage,
    })
}

fn unique_section<'a>(sections: &'a [RawSection<'a>], label: &str) -> Result<&'a RawSection<'a>> {
    let matches: Vec<&RawSection<'_>> = sections.iter().filter(|s| s.label == label).collect();
    if matches.is_empty() {
        return Err(CellRevError::InvalidFormat(format!(
            "cannot repair segment: required {label} section is missing from envelope"
        )));
    }
    if matches.len() > 1 {
        return Err(CellRevError::InvalidFormat(format!(
            "cannot repair segment: duplicate {label} section"
        )));
    }
    Ok(matches[0])
}

fn require_checksum(section: &RawSection<'_>, label: &str) -> Result<()> {
    match section.actual_checksum {
        Some(actual) if actual == section.expected_checksum => Ok(()),
        Some(actual) => Err(CellRevError::ChecksumMismatch {
            section: label.to_owned(),
            expected: section.expected_checksum,
            actual,
        }),
        None => Err(CellRevError::ChecksumMismatch {
            section: label.to_owned(),
            expected: section.expected_checksum,
            actual: 0,
        }),
    }
}

fn classify_stats_damage(
    stats: &RawSection<'_>,
    schema: &Schema,
    recomputed: &[super::PageStats],
) -> Option<StatsDamage> {
    let Some(payload) = stats.payload else {
        return Some(StatsDamage::Truncated {
            expected_length: stats.declared_length,
            available: stats.available_payload,
        });
    };
    if stats.actual_checksum != Some(stats.expected_checksum) {
        return Some(StatsDamage::ChecksumMismatch {
            expected: stats.expected_checksum,
            actual: stats.actual_checksum.unwrap_or(0),
        });
    }
    // Checksum is intact: the section may still be semantically stale or
    // malformed. Decode it with the production stats decoder and compare to
    // the recomputed maps; any discrepancy is statistics-only damage.
    match decode_stats(payload, schema) {
        Ok(persisted) if &persisted == recomputed => None,
        Ok(_) | Err(_) => Some(StatsDamage::SemanticMismatch),
    }
}

fn write_section(
    output: &mut Encoder,
    label: &str,
    payload: &[u8],
    expected_checksum: u64,
) -> Result<()> {
    output.string(label)?;
    output.u64(payload.len() as u64);
    output.u64(expected_checksum);
    output.raw(payload);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::encode_native;
    use crate::types::{Column, DataType, Value};
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn envelope_with(metadata: &[u8], rows: &[u8], stats: &[u8]) -> Vec<u8> {
        let mut output = Encoder::new();
        output.raw(NATIVE_MAGIC);
        output.u16(NATIVE_VERSION);
        for (label, payload) in [("metadata", metadata), ("rows", rows), ("stats", stats)] {
            output.string(label).unwrap();
            output.u64(payload.len() as u64);
            output.u64(checksum(payload));
            output.raw(payload);
        }
        output.into_bytes()
    }

    fn sections_of(bytes: &[u8]) -> BTreeMap<String, Vec<u8>> {
        let mut input = Decoder::new(bytes, "test envelope");
        input.expect(NATIVE_MAGIC).unwrap();
        input.u16().unwrap();
        let mut sections = BTreeMap::new();
        for _ in 0..3 {
            let label = input.string().unwrap();
            let length = input.u64().unwrap() as usize;
            let expected = input.u64().unwrap();
            let payload = input.take(length).unwrap().to_vec();
            assert_eq!(expected, checksum(&payload));
            sections.insert(label, payload);
        }
        input.finish().unwrap();
        sections
    }

    fn sample_native_bytes() -> Vec<u8> {
        let schema = Schema::new(vec![Column::new("n", DataType::Int64, false)]).unwrap();
        let segment = crate::SegmentBuilder::new("gate-test", schema)
            .page_size(2)
            .extend(vec![
                Row::new(0, vec![Value::Int64(1)]),
                Row::new(1, vec![Value::Int64(2)]),
            ])
            .build()
            .unwrap();
        encode_native(&segment).unwrap()
    }

    fn unique_temp_path(suffix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "cellrev-repair-unit-{}-{nanos}{suffix}",
            std::process::id()
        ))
    }

    /// A rows section with valid framing and a valid checksum but a Null in a
    /// non-null column must still be rejected by the schema gate. This proves
    /// repair never trusts section checksums alone and never reconstructs
    /// payloads from statistics.
    #[test]
    fn checksum_valid_rows_violating_schema_is_rejected() {
        let good_bytes = sample_native_bytes();
        let sections = sections_of(&good_bytes);

        // Hand-built rows payload: two rows, one Int64 column, both cells
        // encoded as Null (tag 0) despite the column being non-nullable.
        let mut bad_rows = Encoder::new();
        bad_rows.u64(2);
        bad_rows.u64(0);
        bad_rows.u64(1);
        bad_rows.u32(1);
        bad_rows.u8(DataType::Int64.tag());
        bad_rows.u8(0);
        bad_rows.u8(0);
        let bad_rows = bad_rows.into_bytes();

        let envelope = envelope_with(
            sections.get("metadata").unwrap(),
            &bad_rows,
            sections.get("stats").unwrap(),
        );
        let error = rebuild_statistics_bytes(Path::new("gate"), &envelope).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("not nullable"),
            "expected schema validation failure, got: {message}"
        );
    }

    /// Cutting the file inside the final stats section is treated as
    /// statistics-only damage and produces a readable repaired envelope;
    /// cutting inside the rows section rejects the repair.
    #[test]
    fn truncated_stats_repairs_but_truncated_rows_rejects() {
        let bytes = sample_native_bytes();

        // Locate the rows payload range.
        let mut input = Decoder::new(&bytes, "locate");
        input.expect(NATIVE_MAGIC).unwrap();
        input.u16().unwrap();
        let mut rows_range = None;
        for _ in 0..3 {
            let label = input.string().unwrap();
            let length = input.u64().unwrap() as usize;
            let _expected = input.u64().unwrap();
            let start = input.offset();
            let _payload = input.take(length).unwrap();
            if label == "rows" {
                rows_range = Some(start..start + length);
            }
        }
        let rows_range = rows_range.unwrap();

        // Truncate 20 bytes from the end (inside stats, the last section).
        let truncated_stats = &bytes[..bytes.len() - 20];
        let rebuilt = rebuild_statistics_bytes(Path::new("trunc-stats"), truncated_stats).unwrap();
        assert!(matches!(
            rebuilt.damage,
            Some(StatsDamage::Truncated { .. })
        ));
        let repaired_path = unique_temp_path(".crs");
        fs::write(&repaired_path, &rebuilt.repaired_bytes).unwrap();
        let reopened = crate::Segment::open(&repaired_path).unwrap();
        assert_eq!(reopened.row_count(), 2);
        fs::remove_file(&repaired_path).ok();

        // Cut inside the rows payload: metadata checksum is fine but the
        // rows section cannot be fully read/validated -> reject.
        let truncated_rows = &bytes[..rows_range.start + 4];
        let error = rebuild_statistics_bytes(Path::new("trunc-rows"), truncated_rows).unwrap_err();
        assert!(
            error.to_string().contains("rows section is truncated")
                || matches!(error, CellRevError::ChecksumMismatch { .. }),
            "unexpected error: {error}"
        );
    }
}
