//! CellRev is a compact reference implementation of immutable column segments
//! with row-level updates, deletes, snapshot visibility, and compaction.
//!
//! The public API intentionally exposes the same operations that the command
//! line program uses. There is no hidden in-memory-only path: segments, delta
//! vectors, manifests, and legacy fixtures are all encoded by the production
//! modules before they are reopened.

pub mod compact;
pub mod delta;
pub mod error;
pub mod repair;
pub mod scan;
pub mod segment;
pub mod types;
pub mod verify;
pub mod visibility;

pub use compact::{CompactOptions, CompactResult, CompactionPlan, Compactor, FaultPoint};
pub use delta::{DeltaBuilder, DeltaHistory, DeltaIndex, DeltaVector};
pub use error::{CellRevError, Result};
pub use repair::{
    repair_catalog, repair_path, repair_segment_file, CatalogRepairReport, RepairFaultPoint,
    RepairOptions, RepairOutcome, RepairStatus, Repairer, SegmentRepairReport,
};
pub use scan::{CompareOp, Predicate, ScanMetrics, ScanOptions, ScanPlan, ScanResult, Scanner};
pub use segment::{
    LegacyV1, Segment, SegmentBuilder, SegmentFormat, SegmentInspector, StatsDamage,
};
pub use types::{Column, DataType, Row, Schema, Value};
pub use verify::{
    DifferentialRun, Issue, IssueKind, RepairAction, RepairPlan, ReportFormat, ReportRenderer,
    SnapshotComparison, VerificationReport, Verifier, Workload, WorkloadSpec,
};
pub use visibility::{Catalog, CatalogAudit, CatalogAuditor, Manifest, PinnedView};
