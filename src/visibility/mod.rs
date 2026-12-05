use crate::delta::DeltaVector;
use crate::error::{CellRevError, Result};
use crate::segment::codec::{atomic_write, checksum, read_file, Decoder, Encoder};
use crate::segment::Segment;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod audit;

pub use audit::{CatalogAudit, CatalogAuditor, FileDisposition, HistoryIssue, RevisionSummary};

const MANIFEST_MAGIC: &[u8; 4] = b"CRMF";
const MANIFEST_VERSION: u16 = 2;
const CURRENT_MAGIC: &[u8; 4] = b"CRCU";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VectorRef {
    pub generation: u64,
    pub operation_id: String,
    pub relative_path: String,
    pub content_checksum: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Manifest {
    pub revision: u64,
    pub segment_id: String,
    pub schema_fingerprint: u64,
    pub segment_path: String,
    pub vectors: Vec<VectorRef>,
    pub compacted_through: u64,
    pub parent_revision: Option<u64>,
}

impl Manifest {
    pub fn max_generation(&self) -> u64 {
        self.vectors
            .iter()
            .map(|vector| vector.generation)
            .max()
            .unwrap_or(self.compacted_through)
            .max(self.compacted_through)
    }

    pub fn validate(&self) -> Result<()> {
        if self.revision == 0 {
            return Err(CellRevError::Manifest(
                "manifest revision cannot be zero".into(),
            ));
        }
        if self.segment_id.is_empty() || self.segment_path.is_empty() {
            return Err(CellRevError::Manifest(
                "manifest requires segment identity and path".into(),
            ));
        }
        if self
            .parent_revision
            .map(|parent| parent >= self.revision)
            .unwrap_or(false)
        {
            return Err(CellRevError::Manifest(
                "manifest parent must precede its revision".into(),
            ));
        }
        let mut generations = BTreeSet::new();
        let mut operations = BTreeSet::new();
        let mut last = self.compacted_through;
        for vector in &self.vectors {
            if vector.generation <= self.compacted_through {
                return Err(CellRevError::Manifest(format!(
                    "vector generation {} is not newer than compacted watermark {}",
                    vector.generation, self.compacted_through
                )));
            }
            if vector.generation <= last || !generations.insert(vector.generation) {
                return Err(CellRevError::Manifest(
                    "vector generations are not strictly ordered".into(),
                ));
            }
            if !operations.insert(vector.operation_id.clone()) {
                return Err(CellRevError::Manifest(format!(
                    "operation {} appears more than once",
                    vector.operation_id
                )));
            }
            if vector.relative_path.is_empty() {
                return Err(CellRevError::Manifest("vector path is empty".into()));
            }
            last = vector.generation;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct PinnedView {
    manifest: Arc<Manifest>,
    segment: Arc<Segment>,
    vectors: Arc<Vec<DeltaVector>>,
}

impl PinnedView {
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    pub fn segment(&self) -> &Segment {
        &self.segment
    }

    pub fn vectors(&self) -> &[DeltaVector] {
        &self.vectors
    }

    pub fn revision(&self) -> u64 {
        self.manifest.revision
    }

    pub fn max_generation(&self) -> u64 {
        self.manifest.max_generation()
    }
}

#[derive(Clone, Debug)]
pub struct PublishReceipt {
    pub revision: u64,
    pub manifest_path: PathBuf,
    pub idempotent: bool,
}

#[derive(Clone, Debug)]
pub struct Catalog {
    root: PathBuf,
}

impl Catalog {
    pub fn create(root: impl AsRef<Path>, segment_path: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        fs::create_dir_all(root).map_err(|error| CellRevError::io(root, error))?;
        let current = root.join("CURRENT");
        if current.exists() {
            return Err(CellRevError::Conflict(format!(
                "catalog {} already exists",
                root.display()
            )));
        }
        let segment_path = segment_path.as_ref();
        let segment = Segment::open(segment_path)?;
        let stored_path = make_catalog_relative(root, segment_path)?;
        let manifest = Manifest {
            revision: 1,
            segment_id: segment.segment_id().to_owned(),
            schema_fingerprint: segment.schema_fingerprint(),
            segment_path: stored_path,
            vectors: Vec::new(),
            compacted_through: 0,
            parent_revision: None,
        };
        let catalog = Self {
            root: root.to_path_buf(),
        };
        catalog.install_manifest(&manifest)?;
        Ok(catalog)
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        if !root.join("CURRENT").is_file() {
            return Err(CellRevError::NotFound(format!(
                "catalog CURRENT missing in {}",
                root.display()
            )));
        }
        let catalog = Self {
            root: root.to_path_buf(),
        };
        catalog.current_manifest()?.validate()?;
        Ok(catalog)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn current_manifest(&self) -> Result<Manifest> {
        let (revision, expected_checksum) = self.read_current()?;
        let path = self.manifest_path(revision);
        let bytes = read_file(&path)?;
        let actual = checksum(&bytes);
        if expected_checksum != actual {
            return Err(CellRevError::ChecksumMismatch {
                section: "current-manifest".into(),
                expected: expected_checksum,
                actual,
            });
        }
        let manifest = decode_manifest(&bytes)?;
        if manifest.revision != revision {
            return Err(CellRevError::Manifest(format!(
                "CURRENT points to revision {revision} but file contains {}",
                manifest.revision
            )));
        }
        Ok(manifest)
    }

    pub fn manifest(&self, revision: u64) -> Result<Manifest> {
        let path = self.manifest_path(revision);
        let manifest = decode_manifest(&read_file(&path)?)?;
        if manifest.revision != revision {
            return Err(CellRevError::Manifest(
                "manifest file name/revision mismatch".into(),
            ));
        }
        Ok(manifest)
    }

    pub fn pin(&self) -> Result<PinnedView> {
        let manifest = self.current_manifest()?;
        self.pin_manifest(manifest)
    }

    pub fn pin_revision(&self, revision: u64) -> Result<PinnedView> {
        let manifest = self.manifest(revision)?;
        self.pin_manifest(manifest)
    }

    pub fn append_vector(
        &self,
        vector_path: impl AsRef<Path>,
        expected_revision: Option<u64>,
    ) -> Result<PublishReceipt> {
        let vector_path = vector_path.as_ref();
        let vector = DeltaVector::open(vector_path)?;
        let mut manifest = self.current_manifest()?;
        if let Some(expected) = expected_revision {
            if expected != manifest.revision {
                return Err(CellRevError::Conflict(format!(
                    "expected manifest {expected}, current is {}",
                    manifest.revision
                )));
            }
        }
        let base_path = resolve_catalog_path(&self.root, &manifest.segment_path)?;
        let segment = Segment::open(base_path)?;
        vector.validate_against(&segment)?;
        let vector_checksum = vector.content_checksum()?;
        if let Some(existing) = manifest
            .vectors
            .iter()
            .find(|existing| existing.operation_id == vector.operation_id())
        {
            if existing.content_checksum == vector_checksum {
                return Ok(PublishReceipt {
                    revision: manifest.revision,
                    manifest_path: self.manifest_path(manifest.revision),
                    idempotent: true,
                });
            }
            return Err(CellRevError::Conflict(format!(
                "operation {} was already committed with different content",
                vector.operation_id()
            )));
        }
        if vector.generation() <= manifest.max_generation() {
            return Err(CellRevError::Conflict(format!(
                "generation {} does not follow visible generation {}",
                vector.generation(),
                manifest.max_generation()
            )));
        }
        manifest.vectors.push(VectorRef {
            generation: vector.generation(),
            operation_id: vector.operation_id().to_owned(),
            relative_path: make_catalog_relative(&self.root, vector_path)?,
            content_checksum: vector_checksum,
        });
        manifest.parent_revision = Some(manifest.revision);
        manifest.revision += 1;
        self.install_manifest(&manifest)?;
        Ok(PublishReceipt {
            revision: manifest.revision,
            manifest_path: self.manifest_path(manifest.revision),
            idempotent: false,
        })
    }

    pub(crate) fn replace_after_compaction(
        &self,
        expected_revision: u64,
        new_segment_path: &Path,
        compacted_through: u64,
        retained_vectors: &[VectorRef],
    ) -> Result<PublishReceipt> {
        let current = self.current_manifest()?;
        if current.revision != expected_revision {
            return Err(CellRevError::Conflict(format!(
                "compaction used revision {expected_revision}, current is {}",
                current.revision
            )));
        }
        if compacted_through < current.compacted_through
            || compacted_through > current.max_generation()
        {
            return Err(CellRevError::Manifest(format!(
                "invalid compaction watermark {compacted_through}"
            )));
        }
        let replacement = Segment::open(new_segment_path)?;
        if replacement.segment_id() != current.segment_id {
            return Err(CellRevError::Manifest(
                "compaction changed the stable segment id".into(),
            ));
        }
        if replacement.schema_fingerprint() != current.schema_fingerprint {
            return Err(CellRevError::Manifest(
                "compaction changed the schema".into(),
            ));
        }
        let mut manifest = Manifest {
            revision: current.revision + 1,
            segment_id: current.segment_id,
            schema_fingerprint: current.schema_fingerprint,
            segment_path: make_catalog_relative(&self.root, new_segment_path)?,
            vectors: retained_vectors.to_vec(),
            compacted_through,
            parent_revision: Some(current.revision),
        };
        manifest.vectors.sort_by_key(|vector| vector.generation);
        self.install_manifest(&manifest)?;
        Ok(PublishReceipt {
            revision: manifest.revision,
            manifest_path: self.manifest_path(manifest.revision),
            idempotent: false,
        })
    }

    pub fn referenced_files(&self, include_history: bool) -> Result<BTreeSet<PathBuf>> {
        let mut files = BTreeSet::new();
        let revisions = if include_history {
            self.list_revisions()?
        } else {
            vec![self.current_manifest()?.revision]
        };
        for revision in revisions {
            let manifest = self.manifest(revision)?;
            files.insert(resolve_catalog_path(&self.root, &manifest.segment_path)?);
            for vector in &manifest.vectors {
                files.insert(resolve_catalog_path(&self.root, &vector.relative_path)?);
            }
            files.insert(self.manifest_path(revision));
        }
        files.insert(self.root.join("CURRENT"));
        Ok(files)
    }

    pub fn list_revisions(&self) -> Result<Vec<u64>> {
        let mut revisions = Vec::new();
        for entry in
            fs::read_dir(&self.root).map_err(|error| CellRevError::io(&self.root, error))?
        {
            let entry = entry.map_err(CellRevError::io_unscoped)?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(number) = name
                .strip_prefix("manifest-")
                .and_then(|rest| rest.strip_suffix(".crm"))
                .and_then(|number| number.parse::<u64>().ok())
            {
                revisions.push(number);
            }
        }
        revisions.sort_unstable();
        Ok(revisions)
    }

    fn pin_manifest(&self, manifest: Manifest) -> Result<PinnedView> {
        manifest.validate()?;
        let segment_path = resolve_catalog_path(&self.root, &manifest.segment_path)?;
        let segment = Segment::open(&segment_path)?;
        if segment.segment_id() != manifest.segment_id {
            return Err(CellRevError::Manifest(
                "manifest segment id mismatch".into(),
            ));
        }
        if segment.schema_fingerprint() != manifest.schema_fingerprint {
            return Err(CellRevError::Manifest(
                "manifest schema fingerprint mismatch".into(),
            ));
        }
        let mut vectors = Vec::with_capacity(manifest.vectors.len());
        for reference in &manifest.vectors {
            let path = resolve_catalog_path(&self.root, &reference.relative_path)?;
            let vector = DeltaVector::open(&path)?;
            vector.validate_against(&segment)?;
            if vector.generation() != reference.generation
                || vector.operation_id() != reference.operation_id
                || vector.content_checksum()? != reference.content_checksum
            {
                return Err(CellRevError::Manifest(format!(
                    "vector reference {} does not match {}",
                    reference.generation,
                    path.display()
                )));
            }
            vectors.push(vector);
        }
        Ok(PinnedView {
            manifest: Arc::new(manifest),
            segment: Arc::new(segment),
            vectors: Arc::new(vectors),
        })
    }

    fn install_manifest(&self, manifest: &Manifest) -> Result<()> {
        manifest.validate()?;
        let bytes = encode_manifest(manifest)?;
        let manifest_path = self.manifest_path(manifest.revision);
        if manifest_path.exists() {
            return Err(CellRevError::Conflict(format!(
                "manifest revision {} already exists",
                manifest.revision
            )));
        }
        atomic_write(&manifest_path, &bytes)?;
        self.write_current_pointer(manifest.revision, checksum(&bytes))
    }

    pub(crate) fn manifest_path_for(&self, revision: u64) -> PathBuf {
        self.manifest_path(revision)
    }

    pub(crate) fn resolve_relative(&self, relative: &str) -> Result<PathBuf> {
        resolve_catalog_path(&self.root, relative)
    }

    pub(crate) fn catalog_relative(&self, target: &Path) -> Result<String> {
        make_catalog_relative(&self.root, target)
    }

    /// Like `catalog_relative`, but the target itself may not exist yet. The
    /// parent directory is canonicalized and the file name appended, so callers
    /// can stage a not-yet-written replacement deterministically.
    pub(crate) fn catalog_relative_target(&self, target: &Path) -> Result<String> {
        let file_name = target
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| CellRevError::Manifest("upgrade output has no file name".into()))?;
        if file_name.is_empty() || file_name == "." || file_name == ".." || file_name.contains('/')
        {
            return Err(CellRevError::Manifest(
                "upgrade output file name is unsafe".into(),
            ));
        }
        let parent = target
            .parent()
            .ok_or_else(|| CellRevError::Manifest("upgrade output has no parent".into()))?;
        let root =
            fs::canonicalize(&self.root).map_err(|error| CellRevError::io(&self.root, error))?;
        let parent = fs::canonicalize(parent).map_err(|error| CellRevError::io(parent, error))?;
        let relative = parent.strip_prefix(&root).map_err(|_| {
            CellRevError::Manifest(format!(
                "{} is outside catalog {}",
                target.display(),
                root.display()
            ))
        })?;
        let mut components = Vec::new();
        for component in relative.components() {
            let text = component
                .as_os_str()
                .to_str()
                .ok_or_else(|| CellRevError::Manifest("catalog path is not valid UTF-8".into()))?;
            if text.is_empty() || text == "." || text == ".." {
                return Err(CellRevError::Manifest(
                    "unsafe catalog-relative path".into(),
                ));
            }
            components.push(text.to_owned());
        }
        components.push(file_name.to_owned());
        Ok(components.join("/"))
    }

    /// Returns true when a manifest file already exists and decodes to exactly
    /// the supplied manifest (same revision, parent, segment, watermark, vectors).
    pub(crate) fn manifest_file_matches(&self, manifest: &Manifest) -> Result<bool> {
        let path = self.manifest_path(manifest.revision);
        if !path.exists() {
            return Ok(false);
        }
        let existing = decode_manifest(&read_file(&path)?)?;
        Ok(&existing == manifest)
    }

    /// Durably writes a manifest file without touching `CURRENT`. If the file
    /// already exists it must decode to the same manifest; a conflicting file
    /// is never overwritten. Returns true when a new file was written.
    pub(crate) fn ensure_manifest_file(&self, manifest: &Manifest) -> Result<bool> {
        manifest.validate()?;
        let path = self.manifest_path(manifest.revision);
        if path.exists() {
            if !self.manifest_file_matches(manifest)? {
                return Err(CellRevError::Conflict(format!(
                    "manifest revision {} already exists with different content",
                    manifest.revision
                )));
            }
            return Ok(false);
        }
        let bytes = encode_manifest(manifest)?;
        match atomic_write(&path, &bytes) {
            Ok(()) => Ok(true),
            Err(error) => {
                // Another writer may have installed the same revision first.
                if path.exists() && self.manifest_file_matches(manifest)? {
                    Ok(false)
                } else {
                    Err(error)
                }
            }
        }
    }

    /// Atomically rewrites `CURRENT` to point at an already durable manifest
    /// file. The pointer checksum is taken from the file's actual bytes, so the
    /// result is byte-for-byte reproducible.
    pub(crate) fn point_current_to(&self, manifest: &Manifest) -> Result<()> {
        let path = self.manifest_path(manifest.revision);
        let bytes = read_file(&path)?;
        let stored = decode_manifest(&bytes)?;
        if &stored != manifest {
            return Err(CellRevError::Conflict(format!(
                "manifest revision {} does not match the requested upgrade",
                manifest.revision
            )));
        }
        self.write_current_pointer(manifest.revision, checksum(&bytes))
    }

    pub(crate) fn point_current_to_revision(&self, revision: u64) -> Result<()> {
        let path = self.manifest_path(revision);
        let bytes = read_file(&path)?;
        let manifest = decode_manifest(&bytes)?;
        if manifest.revision != revision {
            return Err(CellRevError::Manifest(format!(
                "manifest file for revision {revision} contains {}",
                manifest.revision
            )));
        }
        self.write_current_pointer(revision, checksum(&bytes))
    }

    fn write_current_pointer(&self, revision: u64, digest: u64) -> Result<()> {
        let mut current = Encoder::new();
        current.raw(CURRENT_MAGIC);
        current.u16(MANIFEST_VERSION);
        current.u64(revision);
        current.u64(digest);
        atomic_write(&self.root.join("CURRENT"), &current.into_bytes())
    }

    fn read_current(&self) -> Result<(u64, u64)> {
        let path = self.root.join("CURRENT");
        let bytes = read_file(&path)?;
        let mut input = Decoder::new(&bytes, "CURRENT");
        input.expect(CURRENT_MAGIC)?;
        let version = input.u16()?;
        if version != MANIFEST_VERSION {
            return Err(CellRevError::UnsupportedVersion {
                kind: "CURRENT",
                version,
            });
        }
        let revision = input.u64()?;
        let digest = input.u64()?;
        input.finish()?;
        Ok((revision, digest))
    }

    fn manifest_path(&self, revision: u64) -> PathBuf {
        self.root.join(format!("manifest-{revision:020}.crm"))
    }
}

fn encode_manifest(manifest: &Manifest) -> Result<Vec<u8>> {
    let mut body = Encoder::new();
    body.u64(manifest.revision);
    body.u8(u8::from(manifest.parent_revision.is_some()));
    if let Some(parent) = manifest.parent_revision {
        body.u64(parent);
    }
    body.string(&manifest.segment_id)?;
    body.u64(manifest.schema_fingerprint);
    body.string(&manifest.segment_path)?;
    body.u64(manifest.compacted_through);
    body.u32(manifest.vectors.len() as u32);
    for vector in &manifest.vectors {
        body.u64(vector.generation);
        body.string(&vector.operation_id)?;
        body.string(&vector.relative_path)?;
        body.u64(vector.content_checksum);
    }
    let body = body.into_bytes();
    let mut output = Encoder::new();
    output.raw(MANIFEST_MAGIC);
    output.u16(MANIFEST_VERSION);
    output.u64(body.len() as u64);
    output.u64(checksum(&body));
    output.raw(&body);
    Ok(output.into_bytes())
}

fn decode_manifest(bytes: &[u8]) -> Result<Manifest> {
    let mut input = Decoder::new(bytes, "manifest");
    input.expect(MANIFEST_MAGIC)?;
    let version = input.u16()?;
    if version != MANIFEST_VERSION {
        return Err(CellRevError::UnsupportedVersion {
            kind: "manifest",
            version,
        });
    }
    let length = input.u64()? as usize;
    let expected = input.u64()?;
    let body = input.take(length)?;
    input.finish()?;
    let actual = checksum(body);
    if expected != actual {
        return Err(CellRevError::ChecksumMismatch {
            section: "manifest-body".into(),
            expected,
            actual,
        });
    }
    let mut body = Decoder::new(body, "manifest body");
    let revision = body.u64()?;
    let parent_revision = match body.u8()? {
        0 => None,
        1 => Some(body.u64()?),
        other => {
            return Err(CellRevError::InvalidFormat(format!(
                "invalid parent flag {other}"
            )))
        }
    };
    let segment_id = body.string()?;
    let schema_fingerprint = body.u64()?;
    let segment_path = body.string()?;
    let compacted_through = body.u64()?;
    let vector_count = body.u32()? as usize;
    let mut vectors = Vec::with_capacity(vector_count);
    for _ in 0..vector_count {
        vectors.push(VectorRef {
            generation: body.u64()?,
            operation_id: body.string()?,
            relative_path: body.string()?,
            content_checksum: body.u64()?,
        });
    }
    body.finish()?;
    let manifest = Manifest {
        revision,
        segment_id,
        schema_fingerprint,
        segment_path,
        vectors,
        compacted_through,
        parent_revision,
    };
    manifest.validate()?;
    Ok(manifest)
}

fn make_catalog_relative(root: &Path, target: &Path) -> Result<String> {
    let root = fs::canonicalize(root).map_err(|error| CellRevError::io(root, error))?;
    let target = fs::canonicalize(target).map_err(|error| CellRevError::io(target, error))?;
    let relative = target.strip_prefix(&root).map_err(|_| {
        CellRevError::Manifest(format!(
            "{} is outside catalog {}",
            target.display(),
            root.display()
        ))
    })?;
    let mut components = Vec::new();
    for component in relative.components() {
        let text = component
            .as_os_str()
            .to_str()
            .ok_or_else(|| CellRevError::Manifest("catalog path is not valid UTF-8".into()))?;
        if text.is_empty() || text == "." || text == ".." {
            return Err(CellRevError::Manifest(
                "unsafe catalog-relative path".into(),
            ));
        }
        components.push(text);
    }
    if components.is_empty() {
        return Err(CellRevError::Manifest(
            "catalog target cannot be root".into(),
        ));
    }
    Ok(components.join("/"))
}

fn resolve_catalog_path(root: &Path, relative: &str) -> Result<PathBuf> {
    if relative.is_empty() || relative.starts_with('/') || relative.starts_with('\\') {
        return Err(CellRevError::Manifest(
            "invalid catalog-relative path".into(),
        ));
    }
    let mut output = root.to_path_buf();
    for component in relative.split('/') {
        if component.is_empty() || component == "." || component == ".." || component.contains('\\')
        {
            return Err(CellRevError::Manifest(format!(
                "unsafe path component {component:?}"
            )));
        }
        output.push(component);
    }
    Ok(output)
}
