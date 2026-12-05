use super::codec::{checksum, read_file, Decoder};
use super::streaming::{STREAMING_MAGIC, STREAMING_VERSION, TRAILER_MAGIC, TRAILER_LEN};
use crate::error::{CellRevError, Result};
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SectionHealth {
    Valid,
    ChecksumMismatch {
        expected: u64,
        actual: u64,
    },
    Truncated {
        expected_length: u64,
        available: u64,
    },
}

impl SectionHealth {
    pub fn is_valid(&self) -> bool {
        matches!(self, SectionHealth::Valid)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SectionDescriptor {
    pub label: String,
    pub offset: u64,
    pub length: u64,
    pub expected_checksum: u64,
    pub actual_checksum: Option<u64>,
    pub health: SectionHealth,
}

impl SectionDescriptor {
    pub fn byte_range(&self) -> Result<Range<usize>> {
        let start = usize::try_from(self.offset)
            .map_err(|_| CellRevError::InvalidFormat("section offset exceeds usize".into()))?;
        let length = usize::try_from(self.length)
            .map_err(|_| CellRevError::InvalidFormat("section length exceeds usize".into()))?;
        let end = start
            .checked_add(length)
            .ok_or_else(|| CellRevError::InvalidFormat("section range overflows usize".into()))?;
        Ok(start..end)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnvelopeInspection {
    pub path: Option<PathBuf>,
    pub format: String,
    pub version: u16,
    pub file_length: u64,
    pub sections: Vec<SectionDescriptor>,
    pub structural_errors: Vec<String>,
}

impl EnvelopeInspection {
    pub fn is_structurally_valid(&self) -> bool {
        self.structural_errors.is_empty()
    }

    pub fn all_checksums_valid(&self) -> bool {
        self.sections
            .iter()
            .all(|section| section.health.is_valid())
    }

    pub fn section(&self, label: &str) -> Option<&SectionDescriptor> {
        self.sections.iter().find(|section| section.label == label)
    }

    pub fn damaged_sections(&self) -> Vec<&SectionDescriptor> {
        self.sections
            .iter()
            .filter(|section| !section.health.is_valid())
            .collect()
    }

    pub fn section_map(&self) -> BTreeMap<&str, &SectionDescriptor> {
        self.sections
            .iter()
            .map(|section| (section.label.as_str(), section))
            .collect()
    }
}

pub struct SegmentInspector;

impl SegmentInspector {
    pub fn inspect(path: impl AsRef<Path>) -> Result<EnvelopeInspection> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        let mut inspection = Self::inspect_bytes(&bytes)?;
        inspection.path = Some(path.to_path_buf());
        Ok(inspection)
    }

    pub fn inspect_bytes(bytes: &[u8]) -> Result<EnvelopeInspection> {
        if bytes.starts_with(b"CRSG") {
            let version = if bytes.len() >= 6 {
                u16::from_le_bytes([bytes[4], bytes[5]])
            } else {
                0
            };
            if version == STREAMING_VERSION {
                inspect_streaming(bytes)
            } else {
                inspect_native(bytes)
            }
        } else if bytes.starts_with(b"CRV1") {
            inspect_legacy(bytes)
        } else {
            Err(CellRevError::InvalidFormat(
                "segment inspector found neither native nor legacy magic".into(),
            ))
        }
    }

    pub fn read_valid_section(path: impl AsRef<Path>, label: &str) -> Result<Vec<u8>> {
        let path = path.as_ref();
        let bytes = read_file(path)?;
        let inspection = Self::inspect_bytes(&bytes)?;
        let section = inspection
            .section(label)
            .ok_or_else(|| CellRevError::NotFound(format!("section {label:?} is not present")))?;
        if !section.health.is_valid() {
            return Err(CellRevError::ChecksumMismatch {
                section: label.to_owned(),
                expected: section.expected_checksum,
                actual: section.actual_checksum.unwrap_or(0),
            });
        }
        Ok(bytes[section.byte_range()?].to_vec())
    }

    pub fn corruption_domains(path: impl AsRef<Path>) -> Result<Vec<String>> {
        let inspection = Self::inspect(path)?;
        let mut domains = Vec::new();
        for section in inspection.damaged_sections() {
            let domain = match section.label.as_str() {
                "metadata" => "schema-and-identity",
                "rows" | "legacy-payload" => "row-bearing-payload",
                "stats" => "derived-statistics",
                "footer" | "trailer" => "completion-marker",
                label if label.starts_with("page-") => "row-bearing-payload",
                _ => "unknown",
            };
            domains.push(domain.to_owned());
        }
        domains.sort();
        domains.dedup();
        Ok(domains)
    }
}

fn inspect_streaming(bytes: &[u8]) -> Result<EnvelopeInspection> {
    let mut header = Decoder::new(bytes, "streaming segment envelope");
    header.expect(STREAMING_MAGIC)?;
    let version = header.u16()?;
    let mut sections = Vec::new();
    let mut structural_errors = Vec::new();
    if version != STREAMING_VERSION {
        structural_errors.push(format!("unsupported streaming version {version}"));
    }
    if bytes.len() < TRAILER_LEN as usize + 6 {
        structural_errors.push(
            "file ends before the completion trailer; segment is not finalized".into(),
        );
        return Ok(EnvelopeInspection {
            path: None,
            format: "native-v3-streaming".into(),
            version,
            file_length: bytes.len() as u64,
            sections,
            structural_errors,
        });
    }
    let trailer_start = bytes.len() - TRAILER_LEN as usize;
    let trailer_digest_at = bytes.len() - 8;
    let trailer_body = &bytes[trailer_start..trailer_digest_at];
    let mut digest_bytes = [0u8; 8];
    digest_bytes.copy_from_slice(&bytes[trailer_digest_at..]);
    let stored_digest = u64::from_le_bytes(digest_bytes);
    if &trailer_body[..4] != TRAILER_MAGIC {
        structural_errors.push(
            "completion trailer magic missing; segment is an unfinished staging file".into(),
        );
        return Ok(EnvelopeInspection {
            path: None,
            format: "native-v3-streaming".into(),
            version,
            file_length: bytes.len() as u64,
            sections,
            structural_errors,
        });
    }
    let trailer_health = if checksum(trailer_body) == stored_digest {
        SectionHealth::Valid
    } else {
        SectionHealth::ChecksumMismatch {
            expected: stored_digest,
            actual: checksum(trailer_body),
        }
    };
    let mut trailer = Decoder::new(trailer_body, "streaming trailer");
    trailer.expect(TRAILER_MAGIC)?;
    let trailer_version = trailer.u16()?;
    let footer_offset = trailer.u64()?;
    let footer_length = trailer.u64()?;
    sections.push(SectionDescriptor {
        label: "trailer".into(),
        offset: trailer_start as u64,
        length: TRAILER_LEN,
        expected_checksum: stored_digest,
        actual_checksum: Some(checksum(trailer_body)),
        health: trailer_health,
    });
    if trailer_version != STREAMING_VERSION {
        structural_errors.push(format!("trailer version {trailer_version} disagrees with header"));
    }
    let footer = inspect_frame(
        bytes,
        footer_offset as usize,
        footer_length as usize,
        "footer",
        &mut structural_errors,
    );
    if let Some(descriptor) = footer {
        let mut page_offsets = Vec::new();
        if descriptor.health.is_valid() {
            if let Some(payload) = frame_payload(bytes, &descriptor) {
                page_offsets = parse_footer_frames(payload, &mut structural_errors);
            }
        }
        sections.push(descriptor);
        for (index, (offset, length)) in page_offsets.into_iter().enumerate() {
            if let Some(descriptor) = inspect_frame(
                bytes,
                offset as usize,
                length as usize,
                &format!("page-{index}"),
                &mut structural_errors,
            ) {
                sections.push(descriptor);
            }
        }
    }
    Ok(EnvelopeInspection {
        path: None,
        format: "native-v3-streaming".into(),
        version,
        file_length: bytes.len() as u64,
        sections,
        structural_errors,
    })
}

fn frame_payload<'a>(bytes: &'a [u8], descriptor: &SectionDescriptor) -> Option<&'a [u8]> {
    let range = descriptor.byte_range().ok()?;
    if range.end + 16 > bytes.len() || range.len() < 16 {
        return None;
    }
    Some(&bytes[range.start + 16..range.end])
}

fn parse_footer_frames(
    payload: &[u8],
    structural_errors: &mut Vec<String>,
) -> Vec<(u64, u64)> {
    let mut input = Decoder::new(payload, "streaming footer");
    let parsed = (|| -> Result<Vec<(u64, u64)>> {
        let _segment_id = input.string()?;
        let _schema = input.schema()?;
        let _page_size = input.u32()?;
        let _total_rows = input.u64()?;
        let _fingerprint = input.u64()?;
        let page_count = input.u32()? as usize;
        let mut locators = Vec::with_capacity(page_count);
        for _ in 0..page_count {
            let offset = input.u64()?;
            let length = input.u64()?;
            locators.push((offset, length));
        }
        Ok(locators)
    })();
    match parsed {
        Ok(locators) => locators,
        Err(error) => {
            structural_errors.push(format!("footer frame index unreadable: {error}"));
            Vec::new()
        }
    }
}

fn inspect_frame(
    bytes: &[u8],
    offset: usize,
    frame_length: usize,
    label: &str,
    structural_errors: &mut Vec<String>,
) -> Option<SectionDescriptor> {
    let end = match offset.checked_add(frame_length) {
        Some(end) if end <= bytes.len() && frame_length >= 16 => end,
        _ => {
            structural_errors.push(format!(
                "{label} frame {offset}..{} is outside the file",
                offset + frame_length
            ));
            return None;
        }
    };
    let mut header = Decoder::new(&bytes[offset..offset + 16], &format!("{label} frame header"));
    let payload_len = header.u64().ok()?;
    let expected = header.u64().ok()?;
    let payload = &bytes[offset + 16..end];
    let actual = checksum(payload);
    if payload_len as usize != frame_length - 16 {
        structural_errors.push(format!("{label} frame length field disagrees with trailer"));
    }
    let health = if actual == expected {
        SectionHealth::Valid
    } else {
        SectionHealth::ChecksumMismatch { expected, actual }
    };
    Some(SectionDescriptor {
        label: label.to_owned(),
        offset: offset as u64,
        length: frame_length as u64,
        expected_checksum: expected,
        actual_checksum: Some(actual),
        health,
    })
}

fn inspect_native(bytes: &[u8]) -> Result<EnvelopeInspection> {
    let mut input = Decoder::new(bytes, "native segment envelope");
    input.expect(b"CRSG")?;
    let version = input.u16()?;
    let mut sections = Vec::new();
    let mut structural_errors = Vec::new();
    let mut labels = BTreeMap::new();
    for index in 0..3 {
        let label = match input.string() {
            Ok(label) => label,
            Err(error) => {
                structural_errors.push(format!("section {index} label: {error}"));
                break;
            }
        };
        if labels.insert(label.clone(), index).is_some() {
            structural_errors.push(format!("duplicate section label {label:?}"));
        }
        let length = match input.u64() {
            Ok(length) => length,
            Err(error) => {
                structural_errors.push(format!("section {label} length: {error}"));
                break;
            }
        };
        let expected = match input.u64() {
            Ok(expected) => expected,
            Err(error) => {
                structural_errors.push(format!("section {label} checksum: {error}"));
                break;
            }
        };
        let offset = input.offset() as u64;
        let available = input.remaining() as u64;
        if length > available {
            sections.push(SectionDescriptor {
                label,
                offset,
                length,
                expected_checksum: expected,
                actual_checksum: None,
                health: SectionHealth::Truncated {
                    expected_length: length,
                    available,
                },
            });
            structural_errors.push("section extends beyond end of file".into());
            break;
        }
        let section = input.take(length as usize)?;
        let actual = checksum(section);
        let health = if actual == expected {
            SectionHealth::Valid
        } else {
            SectionHealth::ChecksumMismatch { expected, actual }
        };
        sections.push(SectionDescriptor {
            label,
            offset,
            length,
            expected_checksum: expected,
            actual_checksum: Some(actual),
            health,
        });
    }
    if input.remaining() > 0 {
        structural_errors.push(format!("{} trailing bytes", input.remaining()));
    }
    for required in ["metadata", "rows", "stats"] {
        if !sections.iter().any(|section| section.label == required) {
            structural_errors.push(format!("required section {required:?} is missing"));
        }
    }
    Ok(EnvelopeInspection {
        path: None,
        format: "native-v2".into(),
        version,
        file_length: bytes.len() as u64,
        sections,
        structural_errors,
    })
}

fn inspect_legacy(bytes: &[u8]) -> Result<EnvelopeInspection> {
    let mut input = Decoder::new(bytes, "legacy segment envelope");
    input.expect(b"CRV1")?;
    let version = input.u16()?;
    if bytes.len() < 8 {
        return Err(CellRevError::InvalidFormat(
            "legacy file lacks checksum".into(),
        ));
    }
    let payload_length = bytes.len() - 8;
    let mut expected_bytes = [0u8; 8];
    expected_bytes.copy_from_slice(&bytes[payload_length..]);
    let expected = u64::from_le_bytes(expected_bytes);
    let actual = checksum(&bytes[..payload_length]);
    let health = if expected == actual {
        SectionHealth::Valid
    } else {
        SectionHealth::ChecksumMismatch { expected, actual }
    };
    Ok(EnvelopeInspection {
        path: None,
        format: "legacy-v1".into(),
        version,
        file_length: bytes.len() as u64,
        sections: vec![SectionDescriptor {
            label: "legacy-payload".into(),
            offset: 0,
            length: payload_length as u64,
            expected_checksum: expected,
            actual_checksum: Some(actual),
            health,
        }],
        structural_errors: Vec::new(),
    })
}
