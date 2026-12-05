//! Crash-safe staging area for streaming compaction.
//!
//! A compaction never writes its replacement segment at its final path. All
//! durable artifacts live under `<catalog>/.staging/<token>/`:
//!
//! - `segment.partial`: the streaming segment, only readable after its
//!   completion trailer is written;
//! - `marker.crm`: a checksummed description of the intended publication
//!   (target path, pinned revision, watermark), atomically installed only
//!   after the segment itself is durable.
//!
//! The manifest is swapped only after both files are durable. A crash at any
//! earlier point therefore leaves either nothing or a self-describing,
//! unreferenced staging directory that recovery can safely discard. A crash
//! between the final rename and the manifest swap leaves a finished replacement
//! that recovery can still verify and publish.

use super::plan::CompactionPlan;
use crate::error::{CellRevError, Result};
use crate::segment::codec::{atomic_write, checksum, read_file, Decoder, Encoder};
use crate::visibility::Catalog;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const STAGING_DIR: &str = ".staging";
const SEGMENT_PART: &str = "segment.partial";
const MARKER_NAME: &str = "marker.crm";
const MARKER_MAGIC: &[u8; 4] = b"CRSM";
const MARKER_VERSION: u16 = 1;

/// Durable description of one in-flight compaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompactionMarker {
    pub source_revision: u64,
    pub segment_id: String,
    pub schema_fingerprint: u64,
    pub target_path: PathBuf,
    pub watermark: u64,
    pub page_size: u32,
    pub budget_limit: usize,
    pub plan_source_row_count: usize,
}

impl CompactionMarker {
    pub fn from_plan(
        plan: &CompactionPlan,
        target_path: PathBuf,
        page_size: u32,
        budget_limit: usize,
        schema_fingerprint: u64,
    ) -> Self {
        Self {
            source_revision: plan.source_revision,
            segment_id: plan.source_segment_id.clone(),
            schema_fingerprint,
            target_path,
            watermark: plan.requested_watermark,
            page_size,
            budget_limit,
            plan_source_row_count: plan.source_row_count,
        }
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let mut body = Encoder::new();
        body.u64(self.source_revision);
        body.string(&self.segment_id)?;
        body.u64(self.schema_fingerprint);
        body.string(&self.target_path.to_string_lossy())?;
        body.u64(self.watermark);
        body.u32(self.page_size);
        body.u64(self.budget_limit as u64);
        body.u64(self.plan_source_row_count as u64);
        let body = body.into_bytes();
        let mut output = Encoder::new();
        output.raw(MARKER_MAGIC);
        output.u16(MARKER_VERSION);
        output.u64(body.len() as u64);
        output.u64(checksum(&body));
        output.raw(&body);
        Ok(output.into_bytes())
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes, "compaction marker");
        input.expect(MARKER_MAGIC)?;
        let version = input.u16()?;
        if version != MARKER_VERSION {
            return Err(CellRevError::UnsupportedVersion {
                kind: "compaction marker",
                version,
            });
        }
        let length = input.u64()? as usize;
        let expected = input.u64()?;
        let body = input.take(length)?;
        input.finish()?;
        if checksum(body) != expected {
            return Err(CellRevError::ChecksumMismatch {
                section: "compaction-marker".into(),
                expected,
                actual: checksum(body),
            });
        }
        let mut body = Decoder::new(body, "compaction marker body");
        let source_revision = body.u64()?;
        let segment_id = body.string()?;
        let schema_fingerprint = body.u64()?;
        let target_path = PathBuf::from(body.string()?);
        let watermark = body.u64()?;
        let page_size = body.u32()?;
        let budget_limit = body.u64()? as usize;
        let plan_source_row_count = body.u64()? as usize;
        body.finish()?;
        Ok(Self {
            source_revision,
            segment_id,
            schema_fingerprint,
            target_path,
            watermark,
            page_size,
            budget_limit,
            plan_source_row_count,
        })
    }
}

/// One discovered staging directory and its decoded marker, when present.
#[derive(Clone, Debug)]
pub struct StagedCompaction {
    pub token: String,
    pub directory: PathBuf,
    pub partial_path: PathBuf,
    pub marker_path: PathBuf,
    pub marker: Option<CompactionMarker>,
    /// True when the segment file carries a valid completion trailer.
    pub segment_complete: bool,
}

impl StagedCompaction {
    pub fn target_exists(&self) -> bool {
        self.marker
            .as_ref()
            .map(|marker| marker.target_path.exists())
            .unwrap_or(false)
    }
}

/// Outcome of resolving a single staged compaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StagedRecovery {
    /// The staging directory was removed because it could not be published.
    Discarded {
        token: String,
        reason: String,
    },
    /// A complete replacement was verified and its manifest was swapped.
    Published {
        token: String,
        revision: u64,
        manifest_path: PathBuf,
    },
    /// The replacement was already published; only staging artifacts remained.
    AlreadyPublished {
        token: String,
    },
}

pub struct Staging;

impl Staging {
    pub(crate) fn create(catalog: &Catalog) -> Result<(String, PathBuf)> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let token = format!("compact-{}-{nonce}", std::process::id());
        let directory = catalog.root().join(STAGING_DIR).join(&token);
        fs::create_dir_all(&directory).map_err(|error| CellRevError::io(&directory, error))?;
        Ok((token, directory))
    }

    pub(crate) fn write_marker(directory: &Path, marker: &CompactionMarker) -> Result<PathBuf> {
        let path = directory.join(MARKER_NAME);
        atomic_write(&path, &marker.encode()?)?;
        Ok(path)
    }

    pub(crate) fn partial_path(directory: &Path) -> PathBuf {
        directory.join(SEGMENT_PART)
    }

    pub(crate) fn remove_staging_directory(directory: &Path) -> Result<()> {
        Self::remove_directory(directory)?;
        if let Some(root) = directory.parent() {
            if root.file_name().and_then(|name| name.to_str()) == Some(STAGING_DIR)
                && root.is_dir()
            {
                if let Ok(mut remaining) = fs::read_dir(root) {
                    if remaining.next().is_none() {
                        let _ = fs::remove_dir(root);
                    }
                }
            }
        }
        Ok(())
    }

    /// Lists every staging directory under the catalog, decoding markers and
    /// probing whether the staged segment carries a completion trailer.
    pub fn list_pending(catalog: &Catalog) -> Result<Vec<StagedCompaction>> {
        let root = catalog.root().join(STAGING_DIR);
        if !root.exists() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::new();
        for entry in fs::read_dir(&root).map_err(|error| CellRevError::io(&root, error))? {
            let entry = entry.map_err(CellRevError::io_unscoped)?;
            let directory = entry.path();
            if !directory.is_dir() {
                continue;
            }
            let token = directory
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("unknown")
                .to_owned();
            let marker_path = directory.join(MARKER_NAME);
            let partial_path = directory.join(SEGMENT_PART);
            let marker = if marker_path.exists() {
                match CompactionMarker::decode(&read_file(&marker_path)?) {
                    Ok(marker) => Some(marker),
                    Err(error) => {
                        return Err(CellRevError::Manifest(format!(
                            "staging marker {token} is unreadable: {error}"
                        )))
                    }
                }
            } else {
                None
            };
            let segment_complete = if partial_path.exists() {
                matches!(
                    crate::segment::SegmentInspector::inspect(&partial_path)
                        .map(|inspection| inspection.is_structurally_valid()),
                    Ok(true)
                )
            } else if let Some(marker) = &marker {
                // The partial may already have been renamed to its final path
                // before the manifest swap crashed.
                marker.target_path.exists()
                    && matches!(
                        crate::segment::SegmentInspector::inspect(&marker.target_path)
                            .map(|inspection| inspection.is_structurally_valid()),
                        Ok(true)
                    )
            } else {
                false
            };
            entries.push(StagedCompaction {
                token,
                directory,
                partial_path,
                marker_path,
                marker,
                segment_complete,
            });
        }
        entries.sort_by(|left, right| left.token.cmp(&right.token));
        Ok(entries)
    }

    /// Resolves every staged compaction: complete, marker-consistent segments
    /// are published through the normal optimistic manifest swap; everything
    /// else is discarded. Nothing here treats an unfinished (trailer-less)
    /// segment as readable.
    pub fn recover_pending(catalog: &Catalog) -> Result<Vec<StagedRecovery>> {
        let pending = Self::list_pending(catalog)?;
        let mut outcomes = Vec::new();
        for staged in pending {
            outcomes.push(Self::recover_one(catalog, staged)?);
        }
        Ok(outcomes)
    }

    /// Removes all staging artifacts without publishing anything and returns
    /// the tokens that were cleaned.
    pub fn abandon_pending(catalog: &Catalog) -> Result<Vec<String>> {
        let pending = Self::list_pending(catalog)?;
        let mut tokens = Vec::new();
        for staged in pending {
            Self::remove_directory(&staged.directory)?;
            tokens.push(staged.token);
        }
        let root = catalog.root().join(STAGING_DIR);
        if root.exists() && root.is_dir() {
            if let Ok(mut remaining) = fs::read_dir(&root) {
                if remaining.next().is_none() {
                    let _ = fs::remove_dir(&root);
                }
            }
        }
        Ok(tokens)
    }

    fn recover_one(catalog: &Catalog, staged: StagedCompaction) -> Result<StagedRecovery> {
        let Some(marker) = staged.marker.clone() else {
            let reason = if staged.segment_complete {
                "segment completed but its publication marker was never durable".to_owned()
            } else {
                "neither a completion trailer nor a marker exists".to_owned()
            };
            Self::remove_directory(&staged.directory)?;
            return Ok(StagedRecovery::Discarded {
                token: staged.token,
                reason,
            });
        };
        if !staged.segment_complete {
            Self::remove_directory(&staged.directory)?;
            return Ok(StagedRecovery::Discarded {
                token: staged.token,
                reason: "segment lacks a completion trailer".to_owned(),
            });
        }
        let current = catalog.current_manifest()?;
        if current.revision > marker.source_revision {
            // The catalog moved on (a later vector or another compaction
            // published). A stale replacement must never overwrite it.
            Self::remove_directory(&staged.directory)?;
            Self::remove_target_if_unreferenced(catalog, &marker.target_path)?;
            return Ok(StagedRecovery::Discarded {
                token: staged.token,
                reason: format!(
                    "catalog advanced past pinned revision {}",
                    marker.source_revision
                ),
            });
        }
        let target_exists = marker.target_path.exists();
        let segment_path = if target_exists {
            marker.target_path.clone()
        } else {
            // Same-directory rename within the catalog: atomic on one filesystem.
            fs::rename(&staged.partial_path, &marker.target_path).map_err(|error| {
                CellRevError::io(&marker.target_path, error)
            })?;
            if let Some(parent) = marker.target_path.parent() {
                let _ = crate::segment::codec::sync_directory(parent);
            }
            marker.target_path.clone()
        };
        let replacement = match crate::segment::Segment::open(&segment_path) {
            Ok(segment) => segment,
            Err(error) => {
                return Err(CellRevError::Manifest(format!(
                    "staged replacement {} failed verification: {error}",
                    segment_path.display()
                )))
            }
        };
        if replacement.segment_id() != marker.segment_id
            || replacement.schema_fingerprint() != marker.schema_fingerprint
        {
            return Err(CellRevError::Manifest(
                "staged replacement identity does not match its marker".into(),
            ));
        }
        let retained = current
            .vectors
            .iter()
            .filter(|vector| vector.generation > marker.watermark)
            .cloned()
            .collect::<Vec<_>>();
        match catalog.replace_after_compaction(
            marker.source_revision,
            &segment_path,
            marker.watermark,
            &retained,
        ) {
            Ok(receipt) => {
                Self::remove_directory(&staged.directory)?;
                Ok(StagedRecovery::Published {
                    token: staged.token,
                    revision: receipt.revision,
                    manifest_path: receipt.manifest_path,
                })
            }
            Err(CellRevError::Conflict(_)) => {
                // A concurrent publication won the optimistic swap.
                Self::remove_directory(&staged.directory)?;
                Self::remove_target_if_unreferenced(catalog, &segment_path)?;
                Ok(StagedRecovery::AlreadyPublished {
                    token: staged.token,
                })
            }
            Err(error) => Err(error),
        }
    }

    fn remove_target_if_unreferenced(catalog: &Catalog, target: &Path) -> Result<()> {
        if !target.exists() {
            return Ok(());
        }
        let referenced = catalog.referenced_files(true)?;
        if !referenced.contains(target) {
            fs::remove_file(target).map_err(|error| CellRevError::io(target, error))?;
        }
        Ok(())
    }

    fn remove_directory(directory: &Path) -> Result<()> {
        fs::remove_dir_all(directory).map_err(|error| CellRevError::io(directory, error))
    }
}

/// All managed paths that belong to staging (including marker-less partial
/// files), so verification can report them as recoverable orphans.
#[allow(dead_code)]
pub fn staging_paths(catalog: &Catalog) -> BTreeSet<PathBuf> {
    let mut paths = BTreeSet::new();
    let root = catalog.root().join(STAGING_DIR);
    let Ok(entries) = fs::read_dir(&root) else {
        return paths;
    };
    for entry in entries.flatten() {
        let directory = entry.path();
        if !directory.is_dir() {
            continue;
        }
        paths.insert(directory.join(MARKER_NAME));
        paths.insert(directory.join(SEGMENT_PART));
        paths.insert(directory);
    }
    paths
}
