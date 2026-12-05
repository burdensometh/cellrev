use super::model::{
    CellChange, ChangeEvent, PollOutcome, PolledEvents, ResyncInstruction, ResyncPosition,
    SnapshotRow, SubscriptionCursor,
};
use super::store::{subscription_path, validate_subscriber_id, SubscriptionState};
use crate::error::{CellRevError, Result};
use crate::scan::Scanner;
use crate::types::Value;
use crate::visibility::{Catalog, PinnedView};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

/// Persistent, multi-subscriber change stream over one catalog.
///
/// The store holds no mutable in-memory state: every call re-pins the catalog
/// and recomputes events from the committed manifest. Consequently the same
/// confirmed cursor always replays the same event order, and subscribers share
/// nothing except the underlying immutable segment and delta files.
#[derive(Clone, Debug)]
pub struct SubscriptionStore {
    root: PathBuf,
}

impl SubscriptionStore {
    pub fn new(catalog: &Catalog) -> Self {
        Self {
            root: catalog.root().to_path_buf(),
        }
    }

    pub fn root(&self) -> &std::path::Path {
        &self.root
    }

    /// Register a new subscriber with its own column projection.
    pub fn subscribe(
        &self,
        catalog: &Catalog,
        subscriber_id: &str,
        projection: Vec<usize>,
    ) -> Result<SubscriptionState> {
        validate_subscriber_id(subscriber_id)?;
        let view = catalog.pin()?;
        let schema = view.segment().schema();
        if projection.is_empty() {
            return Err(CellRevError::Schema(
                "subscription projection must contain at least one column".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        for column in &projection {
            schema.column(*column)?;
            if !seen.insert(*column) {
                return Err(CellRevError::Schema(format!(
                    "subscription projection repeats column {column}"
                )));
            }
        }
        // Store the projection canonically ordered so it round-trips through the
        // ordered on-disk format and event cells always follow column order.
        let mut projection = projection;
        projection.sort_unstable();
        let path = subscription_path(&self.root, subscriber_id);
        if path.exists() {
            return Err(CellRevError::Conflict(format!(
                "subscriber {subscriber_id:?} already exists"
            )));
        }
        let state = SubscriptionState {
            subscriber_id: subscriber_id.to_owned(),
            segment_id: view.segment().segment_id().to_owned(),
            schema_fingerprint: view.segment().schema_fingerprint(),
            projection,
            cursor: SubscriptionCursor::origin(),
        };
        state.write(&path)?;
        Ok(state)
    }

    pub fn open(&self, subscriber_id: &str) -> Result<SubscriptionState> {
        validate_subscriber_id(subscriber_id)?;
        SubscriptionState::open(subscription_path(&self.root, subscriber_id))
    }

    pub fn list(&self) -> Result<Vec<SubscriptionState>> {
        let directory = self.root.join("subscriptions");
        let mut states = Vec::new();
        if !directory.exists() {
            return Ok(states);
        }
        for entry in
            std::fs::read_dir(&directory).map_err(|error| CellRevError::io(&directory, error))?
        {
            let entry = entry.map_err(CellRevError::io_unscoped)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".crsub") {
                states.push(SubscriptionState::open(entry.path())?);
            }
        }
        states.sort_by(|left, right| left.subscriber_id.cmp(&right.subscriber_id));
        Ok(states)
    }

    /// Read committed changes after the subscriber's confirmed cursor.
    ///
    /// `max_events` bounds one batch; pass `None` to deliver every event up to
    /// the pinned manifest.
    pub fn poll(
        &self,
        catalog: &Catalog,
        subscriber_id: &str,
        max_events: Option<usize>,
    ) -> Result<PollOutcome> {
        let state = self.open(subscriber_id)?;
        let view = catalog.pin()?;
        self.check_view(&state, &view)?;
        if let Some(limit) = max_events {
            if limit == 0 {
                return Err(CellRevError::Schema(
                    "poll max_events must be non-zero".into(),
                ));
            }
        }

        let watermark = view.manifest().compacted_through;
        if state.cursor.generation < watermark {
            return Ok(PollOutcome::ResyncRequired(
                self.build_resync(&state, &view)?,
            ));
        }
        if state.cursor.generation > view.max_generation() {
            return Err(CellRevError::Conflict(format!(
                "subscriber cursor generation {} is ahead of visible generation {}",
                state.cursor.generation,
                view.max_generation()
            )));
        }

        let mut projected = build_row_state(&view, &state)?;
        let mut emitted = Vec::new();
        // Last position the subscriber may confirm once `emitted` is processed.
        let mut next_cursor = state.cursor;
        for vector in view.vectors() {
            let generation = vector.generation();
            if generation < state.cursor.generation {
                apply_vector(&mut projected, vector, &state.projection);
                continue;
            }
            let events = build_generation_events(&projected, vector, &state.projection);
            let last_sequence = events.last().map(|event| event.sequence).unwrap_or(0);
            apply_vector(&mut projected, vector, &state.projection);
            for event in events {
                // The cursor names the last already-consumed sequence, so the
                // resume boundary is strict: equal sequences were confirmed.
                if generation == state.cursor.generation && event.sequence <= state.cursor.sequence
                {
                    continue;
                }
                next_cursor = SubscriptionCursor {
                    generation,
                    sequence: event.sequence,
                };
                emitted.push(event);
                if max_events == Some(emitted.len()) {
                    return Ok(PollOutcome::Events(PolledEvents {
                        events: emitted,
                        next_cursor,
                        view_revision: view.revision(),
                    }));
                }
            }
            // The generation is committed and fully consumed even when this
            // projection saw no event in it; advance to its terminal sequence.
            if generation != state.cursor.generation || state.cursor.sequence < last_sequence {
                next_cursor = SubscriptionCursor {
                    generation,
                    sequence: last_sequence,
                };
            }
        }

        if emitted.is_empty() {
            Ok(PollOutcome::CaughtUp {
                cursor: state.cursor,
                view_revision: view.revision(),
            })
        } else {
            Ok(PollOutcome::Events(PolledEvents {
                events: emitted,
                next_cursor,
                view_revision: view.revision(),
            }))
        }
    }

    /// Persist a cursor returned by [`SubscriptionStore::poll`]. Cursors are
    /// per-subscriber; one subscriber confirming can never skip another.
    pub fn acknowledge(
        &self,
        catalog: &Catalog,
        subscriber_id: &str,
        cursor: SubscriptionCursor,
    ) -> Result<SubscriptionState> {
        let mut state = self.open(subscriber_id)?;
        let view = catalog.pin()?;
        self.check_view(&state, &view)?;
        if cursor < state.cursor {
            return Err(CellRevError::Conflict(format!(
                "acknowledged cursor {:?} precedes confirmed cursor {:?}",
                cursor, state.cursor
            )));
        }
        if cursor.generation > view.max_generation() {
            return Err(CellRevError::Conflict(format!(
                "acknowledged generation {} exceeds visible generation {}",
                cursor.generation,
                view.max_generation()
            )));
        }
        if cursor == state.cursor {
            return Ok(state);
        }
        // A positive in-generation sequence must name an event this projection
        // deterministically emits; sequence zero is the inter-generation marker.
        if cursor.sequence > 0 {
            let max_sequence = projected_max_sequence(&view, &state, cursor.generation)?;
            if cursor.sequence > max_sequence {
                return Err(CellRevError::Conflict(format!(
                    "acknowledged sequence {} does not exist in generation {}",
                    cursor.sequence, cursor.generation
                )));
            }
        }
        state.cursor = cursor;
        state.write(&subscription_path(&self.root, &state.subscriber_id))?;
        Ok(state)
    }

    /// Produce the resynchronization snapshot and resume position without
    /// mutating the subscriber. The caller applies the snapshot and then calls
    /// [`SubscriptionStore::complete_resync`].
    pub fn request_resync(
        &self,
        catalog: &Catalog,
        subscriber_id: &str,
    ) -> Result<ResyncInstruction> {
        let state = self.open(subscriber_id)?;
        let view = catalog.pin()?;
        self.check_view(&state, &view)?;
        self.build_resync(&state, &view)
    }

    /// Fold a resync position into the subscriber cursor.
    pub fn complete_resync(
        &self,
        catalog: &Catalog,
        subscriber_id: &str,
        position: &ResyncPosition,
    ) -> Result<SubscriptionState> {
        let mut state = self.open(subscriber_id)?;
        let view = catalog.pin()?;
        self.check_view(&state, &view)?;
        if position.revision != view.revision() {
            return Err(CellRevError::Conflict(format!(
                "resync position was built at revision {} but catalog is at {}",
                position.revision,
                view.revision()
            )));
        }
        if position.segment_id != state.segment_id
            || position.projection != state.projection
            || position.compacted_through != view.manifest().compacted_through
        {
            return Err(CellRevError::Conflict(
                "resync position does not match this subscription".into(),
            ));
        }
        state.cursor = position.cursor;
        state.write(&subscription_path(&self.root, &state.subscriber_id))?;
        Ok(state)
    }

    fn check_view(&self, state: &SubscriptionState, view: &PinnedView) -> Result<()> {
        if state.segment_id != view.segment().segment_id() {
            return Err(CellRevError::Manifest(format!(
                "subscription belongs to segment {} but catalog pins {}",
                state.segment_id,
                view.segment().segment_id()
            )));
        }
        if state.schema_fingerprint != view.segment().schema_fingerprint() {
            return Err(CellRevError::Manifest(
                "subscription schema fingerprint no longer matches the segment".into(),
            ));
        }
        for column in &state.projection {
            view.segment().schema().column(*column)?;
        }
        Ok(())
    }

    fn build_resync(
        &self,
        state: &SubscriptionState,
        view: &PinnedView,
    ) -> Result<ResyncInstruction> {
        let watermark = view.manifest().compacted_through;
        if state.cursor.generation >= watermark {
            return Err(CellRevError::Conflict(format!(
                "subscriber {} is not behind the compaction watermark {}",
                state.subscriber_id, watermark
            )));
        }
        let rows = Scanner::materialize_all(view)?;
        let snapshot = rows
            .into_iter()
            .map(|row| SnapshotRow {
                row_id: row.row_id,
                values: state
                    .projection
                    .iter()
                    .map(|column| row.values[*column].clone())
                    .collect(),
            })
            .collect();
        let position = ResyncPosition {
            revision: view.revision(),
            segment_id: state.segment_id.clone(),
            projection: state.projection.clone(),
            compacted_through: watermark,
            cursor: SubscriptionCursor {
                generation: watermark,
                sequence: 0,
            },
        };
        Ok(ResyncInstruction {
            subscriber_id: state.subscriber_id.clone(),
            missing_from_generation: state.cursor.generation + 1,
            compacted_through: watermark,
            first_retained_generation: view.vectors().first().map(|vector| vector.generation()),
            snapshot,
            position,
        })
    }
}

/// Projected value of every row needed to interpret the next generation.
/// `None` means the row is currently deleted (delete dominates later updates).
type RowState = BTreeMap<u64, Option<Vec<Value>>>;

/// Replay state at one cursor. Besides the per-row values it remembers the set
/// of rows that were live at the compaction watermark: the current segment is
/// the authoritative materialization of that instant, so any row outside this
/// set can never be resurrected by a retained vector.
struct ProjectedState {
    rows: RowState,
    live_at_watermark: BTreeSet<u64>,
}

/// Build the projected row state exactly at the subscriber's confirmed cursor.
///
/// The segment rows are the baseline: a fresh segment holds generation zero and
/// a compacted segment already folds every generation `<= compacted_through`.
/// Only retained vectors strictly older than the cursor are replayed on top, so
/// the baseline never contains an effect the subscriber has not yet reached
/// (which would otherwise corrupt every reported `previous` value).
fn build_row_state(view: &PinnedView, state: &SubscriptionState) -> Result<ProjectedState> {
    let projection = &state.projection;
    let mut rows: RowState = BTreeMap::new();
    let mut live_at_watermark = BTreeSet::new();
    for base in view.segment().rows() {
        live_at_watermark.insert(base.row_id);
        rows.insert(base.row_id, Some(project_values(&base.values, projection)));
    }
    let mut projected = ProjectedState {
        rows,
        live_at_watermark,
    };
    for vector in view.vectors() {
        if vector.generation() >= state.cursor.generation {
            break;
        }
        apply_vector(&mut projected, vector, projection);
    }
    Ok(projected)
}

fn project_values(values: &[Value], projection: &[usize]) -> Vec<Value> {
    projection
        .iter()
        .map(|column| values[*column].clone())
        .collect()
}

fn apply_vector(
    state: &mut ProjectedState,
    vector: &crate::delta::DeltaVector,
    projection: &[usize],
) {
    for (row_id, cells) in vector.updates() {
        // A row absent from the compacted baseline was deleted at or before the
        // watermark; retained updates cannot bring it back.
        if !state.live_at_watermark.contains(row_id) {
            continue;
        }
        let entry = state
            .rows
            .entry(*row_id)
            .or_insert_with(|| Some(vec![Value::Null; projection.len()]));
        let Some(values) = entry else {
            // Update after delete is ignored: the row stays deleted.
            continue;
        };
        for (slot, column) in projection.iter().enumerate() {
            if let Some(value) = cells.get(column) {
                values[slot] = value.clone();
            }
        }
    }
    for row_id in vector.deletes() {
        if state.live_at_watermark.contains(row_id) {
            state.rows.insert(*row_id, None);
        }
    }
}

/// Build the deterministic event list of one generation for one projection.
fn build_generation_events(
    state: &ProjectedState,
    vector: &crate::delta::DeltaVector,
    projection: &[usize],
) -> Vec<ChangeEvent> {
    let mut touched: BTreeSet<u64> = BTreeSet::new();
    touched.extend(vector.deletes().iter().copied());
    touched.extend(vector.updates().keys().copied());

    let mut events = Vec::new();
    let mut sequence = 0u64;
    for row_id in touched {
        // Rows deleted at or before the watermark stay invisible forever.
        if !state.live_at_watermark.contains(&row_id) {
            continue;
        }
        let currently_deleted = state
            .rows
            .get(&row_id)
            .map(|row| row.is_none())
            .unwrap_or(false);
        if vector.deletes().contains(&row_id) {
            // A delete is only visible while the row is currently live. A
            // repeated delete of an already-deleted row produces no event.
            if !currently_deleted {
                events.push(ChangeEvent {
                    generation: vector.generation(),
                    operation_id: vector.operation_id().to_owned(),
                    row_id,
                    sequence,
                    deleted: true,
                    cells: Vec::new(),
                });
                sequence += 1;
            }
            continue;
        }
        if currently_deleted {
            // Updates after a delete are dominated and never reported.
            continue;
        }
        let previous = state
            .rows
            .get(&row_id)
            .and_then(|row| row.clone())
            .unwrap_or_else(|| vec![Value::Null; projection.len()]);
        let assigned = vector.updates().get(&row_id);
        let mut changes = Vec::with_capacity(projection.len());
        let mut any_set = false;
        for (slot, column) in projection.iter().enumerate() {
            if let Some(cells) = assigned {
                if let Some(next) = cells.get(column) {
                    changes.push(CellChange::set(
                        *column,
                        previous[slot].clone(),
                        next.clone(),
                    ));
                    any_set = true;
                    continue;
                }
            }
            changes.push(CellChange::unchanged(*column));
        }
        // A row whose generation touches none of the projected columns emits
        // nothing for this subscriber.
        if any_set {
            events.push(ChangeEvent {
                generation: vector.generation(),
                operation_id: vector.operation_id().to_owned(),
                row_id,
                sequence,
                deleted: false,
                cells: changes,
            });
            sequence += 1;
        }
    }
    events
}

/// Largest event sequence one generation emits for this projection, used to
/// validate an acknowledged in-generation cursor. Replays deterministically.
fn projected_max_sequence(
    view: &PinnedView,
    state: &SubscriptionState,
    generation: u64,
) -> Result<u64> {
    let start = SubscriptionState {
        cursor: SubscriptionCursor {
            generation,
            sequence: 0,
        },
        ..state.clone()
    };
    let mut projected = build_row_state(view, &start)?;
    let Some(vector) = view
        .vectors()
        .iter()
        .find(|vector| vector.generation() == generation)
    else {
        return Ok(0);
    };
    let last = build_generation_events(&projected, vector, &state.projection)
        .last()
        .map(|event| event.sequence)
        .unwrap_or(0);
    apply_vector(&mut projected, vector, &state.projection);
    Ok(last)
}
