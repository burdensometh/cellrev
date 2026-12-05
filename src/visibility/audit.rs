use super::{Catalog, Manifest};
use crate::error::{CellRevError, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RevisionSummary {
    pub revision: u64,
    pub parent_revision: Option<u64>,
    pub segment_path: String,
    pub vector_generations: Vec<u64>,
    pub compacted_through: u64,
    pub max_generation: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryIssue {
    MissingRevision {
        revision: u64,
    },
    BrokenParent {
        revision: u64,
        parent: u64,
    },
    ForkedParent {
        parent: u64,
        children: Vec<u64>,
    },
    SegmentIdentityChanged {
        revision: u64,
        expected: String,
        actual: String,
    },
    SchemaChanged {
        revision: u64,
        expected: u64,
        actual: u64,
    },
    GenerationRegressed {
        revision: u64,
        parent_max: u64,
        current_max: u64,
    },
    CompactionWatermarkRegressed {
        revision: u64,
        parent: u64,
        current: u64,
    },
    FileMissing {
        revision: u64,
        path: PathBuf,
    },
    CurrentNotLatest {
        current: u64,
        latest: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileDisposition {
    Current,
    Historical,
    UnreferencedManaged,
    Unmanaged,
    Missing,
}

#[derive(Clone, Debug)]
pub struct CatalogAudit {
    pub current_revision: u64,
    pub revisions: Vec<RevisionSummary>,
    pub issues: Vec<HistoryIssue>,
    pub files: BTreeMap<PathBuf, FileDisposition>,
}

impl CatalogAudit {
    pub fn is_valid(&self) -> bool {
        self.issues.is_empty()
    }

    pub fn latest_revision(&self) -> Option<u64> {
        self.revisions.last().map(|revision| revision.revision)
    }

    pub fn unreferenced_managed_files(&self) -> Vec<&Path> {
        self.files
            .iter()
            .filter_map(|(path, disposition)| {
                if *disposition == FileDisposition::UnreferencedManaged {
                    Some(path.as_path())
                } else {
                    None
                }
            })
            .collect()
    }
}

pub struct CatalogAuditor;

impl CatalogAuditor {
    pub fn audit(catalog: &Catalog) -> Result<CatalogAudit> {
        let current = catalog.current_manifest()?;
        let available = catalog.list_revisions()?;
        let mut manifests = BTreeMap::new();
        let mut issues = Vec::new();
        for revision in &available {
            match catalog.manifest(*revision) {
                Ok(manifest) => {
                    manifests.insert(*revision, manifest);
                }
                Err(_) => issues.push(HistoryIssue::MissingRevision {
                    revision: *revision,
                }),
            }
        }
        if let Some(latest) = available.last().copied() {
            if latest != current.revision {
                issues.push(HistoryIssue::CurrentNotLatest {
                    current: current.revision,
                    latest,
                });
            }
        }
        inspect_chain(&manifests, &mut issues);
        let revisions = manifests
            .values()
            .map(|manifest| RevisionSummary {
                revision: manifest.revision,
                parent_revision: manifest.parent_revision,
                segment_path: manifest.segment_path.clone(),
                vector_generations: manifest
                    .vectors
                    .iter()
                    .map(|vector| vector.generation)
                    .collect(),
                compacted_through: manifest.compacted_through,
                max_generation: manifest.max_generation(),
            })
            .collect();
        let files = classify_files(catalog, &manifests, current.revision, &mut issues)?;
        Ok(CatalogAudit {
            current_revision: current.revision,
            revisions,
            issues,
            files,
        })
    }
}

fn inspect_chain(manifests: &BTreeMap<u64, Manifest>, issues: &mut Vec<HistoryIssue>) {
    let Some(first) = manifests.values().next() else {
        return;
    };
    let expected_segment = first.segment_id.clone();
    let expected_schema = first.schema_fingerprint;
    let mut children: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for manifest in manifests.values() {
        if manifest.segment_id != expected_segment {
            issues.push(HistoryIssue::SegmentIdentityChanged {
                revision: manifest.revision,
                expected: expected_segment.clone(),
                actual: manifest.segment_id.clone(),
            });
        }
        if manifest.schema_fingerprint != expected_schema {
            issues.push(HistoryIssue::SchemaChanged {
                revision: manifest.revision,
                expected: expected_schema,
                actual: manifest.schema_fingerprint,
            });
        }
        if let Some(parent) = manifest.parent_revision {
            children.entry(parent).or_default().push(manifest.revision);
            match manifests.get(&parent) {
                Some(parent_manifest) => {
                    if manifest.max_generation() < parent_manifest.max_generation() {
                        issues.push(HistoryIssue::GenerationRegressed {
                            revision: manifest.revision,
                            parent_max: parent_manifest.max_generation(),
                            current_max: manifest.max_generation(),
                        });
                    }
                    if manifest.compacted_through < parent_manifest.compacted_through {
                        issues.push(HistoryIssue::CompactionWatermarkRegressed {
                            revision: manifest.revision,
                            parent: parent_manifest.compacted_through,
                            current: manifest.compacted_through,
                        });
                    }
                }
                None => issues.push(HistoryIssue::BrokenParent {
                    revision: manifest.revision,
                    parent,
                }),
            }
        } else if manifest.revision != first.revision {
            issues.push(HistoryIssue::BrokenParent {
                revision: manifest.revision,
                parent: 0,
            });
        }
    }
    for (parent, mut revisions) in children {
        if revisions.len() > 1 {
            revisions.sort_unstable();
            issues.push(HistoryIssue::ForkedParent {
                parent,
                children: revisions,
            });
        }
    }
}

fn classify_files(
    catalog: &Catalog,
    manifests: &BTreeMap<u64, Manifest>,
    current_revision: u64,
    issues: &mut Vec<HistoryIssue>,
) -> Result<BTreeMap<PathBuf, FileDisposition>> {
    let root = fs::canonicalize(catalog.root())
        .map_err(|error| CellRevError::io(catalog.root(), error))?;
    let mut current_files = BTreeSet::new();
    let mut historical_files = BTreeSet::new();
    for manifest in manifests.values() {
        let target = if manifest.revision == current_revision {
            &mut current_files
        } else {
            &mut historical_files
        };
        target.insert(resolve(&root, &manifest.segment_path)?);
        for vector in &manifest.vectors {
            target.insert(resolve(&root, &vector.relative_path)?);
        }
        target.insert(root.join(format!("manifest-{:020}.crm", manifest.revision)));
    }
    current_files.insert(root.join("CURRENT"));
    let mut output = BTreeMap::new();
    for (revision, manifest) in manifests {
        for path in std::iter::once(&manifest.segment_path)
            .chain(manifest.vectors.iter().map(|vector| &vector.relative_path))
        {
            let path = resolve(&root, path)?;
            if !path.exists() {
                issues.push(HistoryIssue::FileMissing {
                    revision: *revision,
                    path: path.clone(),
                });
                output.insert(path, FileDisposition::Missing);
            }
        }
    }
    walk_files(&root, &mut |path| {
        let disposition = if current_files.contains(path) {
            FileDisposition::Current
        } else if historical_files.contains(path) {
            FileDisposition::Historical
        } else if is_managed(path) {
            FileDisposition::UnreferencedManaged
        } else {
            FileDisposition::Unmanaged
        };
        output.insert(path.to_path_buf(), disposition);
    })?;
    Ok(output)
}

fn walk_files(root: &Path, visitor: &mut impl FnMut(&Path)) -> Result<()> {
    for entry in fs::read_dir(root).map_err(|error| CellRevError::io(root, error))? {
        let entry = entry.map_err(CellRevError::io_unscoped)?;
        let path = entry.path();
        if path.is_dir() {
            walk_files(&path, visitor)?;
        } else {
            visitor(&path);
        }
    }
    Ok(())
}

fn resolve(root: &Path, relative: &str) -> Result<PathBuf> {
    let mut path = root.to_path_buf();
    for component in relative.split('/') {
        if component.is_empty() || component == "." || component == ".." || component.contains('\\')
        {
            return Err(CellRevError::Manifest(format!(
                "unsafe manifest path component {component:?}"
            )));
        }
        path.push(component);
    }
    Ok(path)
}

fn is_managed(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    name == "CURRENT"
        || name.ends_with(".crs")
        || name.ends_with(".crd")
        || name.ends_with(".crm")
        || name.ends_with(".tmp")
        || name == "segment.partial"
        || name == "marker.crm"
}
