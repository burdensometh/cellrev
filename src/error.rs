use std::fmt::{Display, Formatter};
use std::io;
use std::path::PathBuf;

pub type Result<T> = std::result::Result<T, CellRevError>;

#[derive(Debug)]
pub enum CellRevError {
    Io {
        path: Option<PathBuf>,
        source: io::Error,
    },
    InvalidFormat(String),
    UnsupportedVersion {
        kind: &'static str,
        version: u16,
    },
    ChecksumMismatch {
        section: String,
        expected: u64,
        actual: u64,
    },
    Schema(String),
    Row(String),
    Delta(String),
    Manifest(String),
    Predicate(String),
    Conflict(String),
    NotFound(String),
    InjectedFailure(String),
    IncompleteSegment(String),
    BudgetExceeded(String),
}

impl CellRevError {
    pub fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            path: Some(path.into()),
            source,
        }
    }

    pub fn io_unscoped(source: io::Error) -> Self {
        Self::Io { path: None, source }
    }
}

impl Display for CellRevError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            CellRevError::Io {
                path: Some(path),
                source,
            } => {
                write!(f, "I/O error at {}: {}", path.display(), source)
            }
            CellRevError::Io { path: None, source } => write!(f, "I/O error: {source}"),
            CellRevError::InvalidFormat(message) => write!(f, "invalid format: {message}"),
            CellRevError::UnsupportedVersion { kind, version } => {
                write!(f, "unsupported {kind} version {version}")
            }
            CellRevError::ChecksumMismatch {
                section,
                expected,
                actual,
            } => write!(
                f,
                "checksum mismatch in {section}: expected {expected:016x}, got {actual:016x}"
            ),
            CellRevError::Schema(message) => write!(f, "schema error: {message}"),
            CellRevError::Row(message) => write!(f, "row error: {message}"),
            CellRevError::Delta(message) => write!(f, "delta error: {message}"),
            CellRevError::Manifest(message) => write!(f, "manifest error: {message}"),
            CellRevError::Predicate(message) => write!(f, "predicate error: {message}"),
            CellRevError::Conflict(message) => write!(f, "conflict: {message}"),
            CellRevError::NotFound(message) => write!(f, "not found: {message}"),
            CellRevError::InjectedFailure(message) => write!(f, "injected failure: {message}"),
            CellRevError::IncompleteSegment(message) => {
                write!(f, "incomplete segment (no durable completion marker): {message}")
            }
            CellRevError::BudgetExceeded(message) => {
                write!(f, "streaming memory budget exceeded: {message}")
            }
        }
    }
}

impl std::error::Error for CellRevError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CellRevError::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<io::Error> for CellRevError {
    fn from(value: io::Error) -> Self {
        Self::io_unscoped(value)
    }
}
