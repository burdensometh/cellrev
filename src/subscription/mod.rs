//! Projected change subscriptions over committed delta generations.
//!
//! A [`SubscriptionStore`] keeps one durable state file per subscriber. Every
//! poll re-pins the catalog and replays committed generations in order, so:
//!
//! - two subscribers may project different columns of the same rows and only
//!   receive the cells their projection can see;
//! - events follow the strictly increasing committed generation order;
//! - each projected cell is reported as an explicit set (including explicit
//!   NULL), an unchanged cell, or a row delete;
//! - vectors already folded into the compacted base are never replayed as
//!   updates, and a subscriber whose cursor falls behind the compaction
//!   watermark receives an explicit resynchronization snapshot and resume
//!   position instead of guessed changes;
//! - confirming one subscriber only rewrites that subscriber's cursor, so
//!   subscribers never skip one another;
//! - reopening at the same confirmed cursor deterministically reproduces the
//!   same event sequence.

mod engine;
mod model;
mod store;

pub use engine::SubscriptionStore;
pub use model::{
    CellChange, CellChangeKind, ChangeEvent, PollOutcome, PolledEvents, ResyncInstruction,
    ResyncPosition, SnapshotRow, SubscriptionCursor,
};
pub use store::SubscriptionState;

use crate::types::escape_json;

impl CellChange {
    /// Stable JSON rendering shared by the CLI and any line-oriented consumer.
    pub fn to_json(&self) -> String {
        match self.kind {
            CellChangeKind::Set => format!(
                "{{\"column\":{},\"state\":\"set\",\"value\":{},\"previous\":{}}}",
                self.column,
                self.value
                    .as_ref()
                    .expect("set change carries a value")
                    .to_json(),
                self.previous
                    .as_ref()
                    .expect("set change carries a previous value")
                    .to_json()
            ),
            CellChangeKind::Unchanged => {
                format!("{{\"column\":{},\"state\":\"unchanged\"}}", self.column)
            }
        }
    }
}

impl ChangeEvent {
    pub fn to_json(&self) -> String {
        let cells = self
            .cells
            .iter()
            .map(CellChange::to_json)
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"generation\":{},\"operation\":\"{}\",\"row_id\":{},\"sequence\":{},\"deleted\":{},\"cells\":[{}]}}",
            self.generation,
            escape_json(&self.operation_id),
            self.row_id,
            self.sequence,
            self.deleted,
            cells
        )
    }
}

impl SnapshotRow {
    pub fn to_json(&self) -> String {
        let values = self
            .values
            .iter()
            .map(crate::types::Value::to_json)
            .collect::<Vec<_>>()
            .join(",");
        format!("{{\"row_id\":{},\"values\":[{}]}}", self.row_id, values)
    }
}

impl ResyncInstruction {
    pub fn to_json(&self) -> String {
        let snapshot = self
            .snapshot
            .iter()
            .map(SnapshotRow::to_json)
            .collect::<Vec<_>>()
            .join(",");
        let retained = match self.first_retained_generation {
            Some(generation) => generation.to_string(),
            None => "null".to_owned(),
        };
        format!(
            "{{\"subscriber\":\"{}\",\"missing_from_generation\":{},\"compacted_through\":{},\"first_retained_generation\":{},\"resume_generation\":{},\"revision\":{},\"projection\":{:?},\"snapshot\":[{}]}}",
            escape_json(&self.subscriber_id),
            self.missing_from_generation,
            self.compacted_through,
            retained,
            self.position.cursor.generation,
            self.position.revision,
            self.position.projection,
            snapshot
        )
    }
}
