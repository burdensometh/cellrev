use crate::types::Value;

/// Immutable position of one subscriber in the committed generation log.
///
/// `generation` is the delta generation the subscriber has consumed up to and
/// `sequence` is the number of per-subscriber events already consumed inside
/// that generation. A cursor never names a row: the event order at any cursor
/// is recomputed deterministically from the pinned manifest, so reopening a
/// subscription at the same cursor always yields the same events.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct SubscriptionCursor {
    pub generation: u64,
    pub sequence: u64,
}

impl SubscriptionCursor {
    /// The cursor used by a subscriber that has consumed nothing.
    pub fn origin() -> Self {
        Self {
            generation: 0,
            sequence: 0,
        }
    }

    pub fn is_origin(&self) -> bool {
        self.generation == 0 && self.sequence == 0
    }
}

/// How a single projected cell behaved in one committed generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CellChangeKind {
    /// The generation assigned this cell. The assigned value may be an explicit
    /// NULL; that still counts as a set and carries [`Value::Null`].
    Set,
    /// The generation touched the row (another projected column or the row
    /// itself) but this projected cell kept its previous value.
    Unchanged,
}

/// One projected cell inside a row-level change event.
///
/// The three states the subscription contract distinguishes are encoded as:
/// - explicit NULL: `kind == Set` and `value == Some(Value::Null)`;
/// - unchanged: `kind == Unchanged` and `value == None`;
/// - deleted: the enclosing [`ChangeEvent`] has `deleted == true` and no cells.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CellChange {
    pub column: usize,
    pub kind: CellChangeKind,
    pub value: Option<Value>,
    /// Value the cell held immediately before this generation. Only populated
    /// for [`CellChangeKind::Set`].
    pub previous: Option<Value>,
}

impl CellChange {
    pub fn set(column: usize, previous: Value, value: Value) -> Self {
        Self {
            column,
            kind: CellChangeKind::Set,
            value: Some(value),
            previous: Some(previous),
        }
    }

    pub fn unchanged(column: usize) -> Self {
        Self {
            column,
            kind: CellChangeKind::Unchanged,
            value: None,
            previous: None,
        }
    }

    pub fn is_explicit_null(&self) -> bool {
        matches!(self.value, Some(Value::Null))
    }
}

/// A row-level change visible to one subscription, scoped to its projection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangeEvent {
    pub generation: u64,
    pub operation_id: String,
    pub row_id: u64,
    /// Zero-based order of this event among the events the subscription sees
    /// in `generation`. Recomputed identically on every replay.
    pub sequence: u64,
    /// True when the row is deleted at this generation. Delete dominates every
    /// other change in the generation and the event carries no cells.
    pub deleted: bool,
    /// One entry per projected column in projection order; empty on delete.
    pub cells: Vec<CellChange>,
}

impl ChangeEvent {
    pub fn projected_value(&self, column: usize) -> Option<&CellChange> {
        self.cells.iter().find(|change| change.column == column)
    }
}

/// One live row of a resynchronization snapshot, restricted to the projection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotRow {
    pub row_id: u64,
    pub values: Vec<Value>,
}

/// Durable description of where a resynchronized subscriber resumes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResyncPosition {
    /// Manifest revision the snapshot was materialized from.
    pub revision: u64,
    pub segment_id: String,
    pub projection: Vec<usize>,
    /// Compaction watermark folded into the snapshot.
    pub compacted_through: u64,
    /// Cursor at which delta delivery resumes after the snapshot is applied.
    pub cursor: SubscriptionCursor,
}

/// Returned when a subscriber's cursor falls inside compacted history.
///
/// The store never guesses: it hands back the full projected snapshot at the
/// current manifest, the exact generations that were lost, and the cursor to
/// confirm once the snapshot has been applied.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResyncInstruction {
    pub subscriber_id: String,
    /// First generation the subscriber still needs but can no longer read
    /// incrementally (one past its confirmed cursor).
    pub missing_from_generation: u64,
    pub compacted_through: u64,
    /// First generation still available as a retained delta vector, if any.
    pub first_retained_generation: Option<u64>,
    pub snapshot: Vec<SnapshotRow>,
    pub position: ResyncPosition,
}

/// Events delivered by one poll call, together with the cursor that confirms
/// exactly this batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolledEvents {
    pub events: Vec<ChangeEvent>,
    pub next_cursor: SubscriptionCursor,
    pub view_revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PollOutcome {
    /// No committed generation follows the cursor.
    CaughtUp {
        cursor: SubscriptionCursor,
        view_revision: u64,
    },
    /// One or more events, already ordered by committed generation.
    Events(PolledEvents),
    /// History below the cursor was compacted away; apply the instruction.
    ResyncRequired(ResyncInstruction),
}

impl PollOutcome {
    pub fn view_revision(&self) -> u64 {
        match self {
            PollOutcome::CaughtUp { view_revision, .. } => *view_revision,
            PollOutcome::Events(events) => events.view_revision,
            PollOutcome::ResyncRequired(instruction) => instruction.position.revision,
        }
    }
}
