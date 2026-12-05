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
pub mod scan;
pub mod segment;
pub mod subscription;
pub mod types;
pub mod verify;
pub mod visibility;

pub use compact::{CompactOptions, CompactResult, CompactionPlan, Compactor, FaultPoint};
pub use delta::{DeltaBuilder, DeltaHistory, DeltaIndex, DeltaVector};
pub use error::{CellRevError, Result};
pub use scan::{CompareOp, Predicate, ScanMetrics, ScanOptions, ScanPlan, ScanResult, Scanner};
pub use segment::{LegacyV1, Segment, SegmentBuilder, SegmentFormat, SegmentInspector};
pub use subscription::{
    CellChange, CellChangeKind, ChangeEvent, PollOutcome, PolledEvents, ResyncInstruction,
    ResyncPosition, SnapshotRow, SubscriptionCursor, SubscriptionState, SubscriptionStore,
};
pub use types::{Column, DataType, Row, Schema, Value};
pub use verify::{
    DifferentialRun, Issue, IssueKind, RepairAction, RepairPlan, ReportFormat, ReportRenderer,
    SnapshotComparison, VerificationReport, Verifier, Workload, WorkloadSpec,
};
pub use visibility::{Catalog, CatalogAudit, CatalogAuditor, Manifest, PinnedView};
