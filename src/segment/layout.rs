use super::codec::{checksum, read_file, Decoder};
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
            inspect_native(bytes)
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
                _ => "unknown",
            };
            domains.push(domain.to_owned());
        }
        domains.sort();
        domains.dedup();
        Ok(domains)
    }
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
