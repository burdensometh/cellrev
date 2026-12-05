use cellrev::{
    Catalog, CellChangeKind, CompactOptions, Compactor, DeltaBuilder, PollOutcome, Row,
    SubscriptionCursor, SubscriptionStore, Value,
};
use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("cellrev-sub-{name}-{}-{nonce}", std::process::id()));
    fs::create_dir_all(&path).unwrap();
    path
}

// Schema columns: 0 key (utf8), 1 score (int64), 2 note (utf8 nullable),
// 3 live (bool).
fn schema() -> cellrev::Schema {
    cellrev::Schema::new(vec![
        cellrev::Column::new("key", cellrev::DataType::Utf8, false),
        cellrev::Column::new("score", cellrev::DataType::Int64, false),
        cellrev::Column::new("note", cellrev::DataType::Utf8, true),
        cellrev::Column::new("live", cellrev::DataType::Bool, false),
    ])
    .unwrap()
}

fn base_segment(directory: &PathBuf) -> (cellrev::Segment, PathBuf) {
    let segment = cellrev::SegmentBuilder::new("seg-sub", schema())
        .page_size(2)
        .extend(vec![
            Row::new(
                0,
                vec![
                    Value::Utf8("a".into()),
                    Value::Int64(1),
                    Value::Null,
                    Value::Bool(true),
                ],
            ),
            Row::new(
                1,
                vec![
                    Value::Utf8("b".into()),
                    Value::Int64(2),
                    Value::Utf8("old".into()),
                    Value::Bool(true),
                ],
            ),
            Row::new(
                2,
                vec![
                    Value::Utf8("c".into()),
                    Value::Int64(30),
                    Value::Utf8("keep".into()),
                    Value::Bool(false),
                ],
            ),
            Row::new(
                3,
                vec![
                    Value::Utf8("d".into()),
                    Value::Int64(40),
                    Value::Null,
                    Value::Bool(true),
                ],
            ),
        ])
        .build()
        .unwrap();
    let path = directory.join("base.crs");
    segment.write(&path).unwrap();
    (segment, path)
}

fn append(
    catalog: &Catalog,
    segment: &cellrev::Segment,
    directory: &PathBuf,
    file: &str,
    vector: cellrev::DeltaVector,
) {
    let path = directory.join(file);
    vector.write(&path).unwrap();
    catalog.append_vector(&path, None).unwrap();
}

fn events(store: &SubscriptionStore, catalog: &Catalog, id: &str) -> Vec<cellrev::ChangeEvent> {
    match store.poll(catalog, id, None).unwrap() {
        PollOutcome::Events(batch) => batch.events,
        other => panic!("expected events, got {other:?}"),
    }
}

/// Two subscribers over different projections of the same row only see their
/// own columns, and generation order is preserved.
#[test]
fn different_projections_each_see_only_their_columns_in_generation_order() {
    let directory = temp("projection");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // gen 1: row0 score 1->25 ; row1 note "old"->"new"
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(25))
        .unwrap()
        .update_named(1, "note", Value::Utf8("new".into()))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);
    // gen 2: row0 score 25->26
    let v2 = DeltaBuilder::new(&segment, 2, "g2")
        .unwrap()
        .update_named(0, "score", Value::Int64(26))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g2.crd", v2);

    let store = SubscriptionStore::new(&catalog);
    let score_only = store.subscribe(&catalog, "score-sub", vec![1]).unwrap();
    let note_only = store.subscribe(&catalog, "note-sub", vec![2]).unwrap();
    assert_eq!(score_only.projection, vec![1]);
    assert_eq!(note_only.projection, vec![2]);

    let score_events = events(&store, &catalog, "score-sub");
    // row0 in gen1, row0 in gen2. row1's note change is invisible to score-sub.
    assert_eq!(score_events.len(), 2);
    assert_eq!(score_events[0].generation, 1);
    assert_eq!(score_events[0].row_id, 0);
    assert_eq!(score_events[1].generation, 2);
    assert_eq!(score_events[1].row_id, 0);
    let cell = &score_events[0].cells[0];
    assert_eq!(cell.column, 1);
    assert_eq!(cell.kind, CellChangeKind::Set);
    assert_eq!(cell.value, Some(Value::Int64(25)));
    assert_eq!(cell.previous, Some(Value::Int64(1)));

    let note_events = events(&store, &catalog, "note-sub");
    // Only row1's note change is visible; row0 score changes are not.
    assert_eq!(note_events.len(), 1);
    assert_eq!(note_events[0].generation, 1);
    assert_eq!(note_events[0].row_id, 1);
    assert_eq!(
        note_events[0].cells[0].value,
        Some(Value::Utf8("new".into()))
    );
}

/// Explicit NULL, unchanged, and delete are three distinct, inspectable states.
#[test]
fn distinguishes_explicit_null_unchanged_and_delete() {
    let directory = temp("three-state");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // gen1: row1 note -> explicit NULL; also touch row1 score so one event
    // carries both a set cell and an unchanged cell.
    let v1 = DeltaBuilder::new(&segment, 1, "null-and-unchanged")
        .unwrap()
        .update_named(1, "score", Value::Int64(9))
        .unwrap()
        .update_named(1, "note", Value::Null)
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);
    // gen2: delete row1.
    let v2 = DeltaBuilder::new(&segment, 2, "delete-row1")
        .unwrap()
        .delete(1)
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g2.crd", v2);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "wide", vec![1, 2]).unwrap();
    let mut all = events(&store, &catalog, "wide");
    assert_eq!(all.len(), 2);

    let update = &all[0];
    assert_eq!(update.generation, 1);
    assert!(!update.deleted);
    let score = update.projected_value(1).unwrap();
    assert_eq!(score.kind, CellChangeKind::Set);
    assert_eq!(score.value, Some(Value::Int64(9)));
    let note = update.projected_value(2).unwrap();
    assert_eq!(note.kind, CellChangeKind::Set);
    assert!(note.is_explicit_null());
    assert_eq!(note.value, Some(Value::Null));

    let delete = all.remove(1);
    assert_eq!(delete.generation, 2);
    assert!(delete.deleted);
    assert!(delete.cells.is_empty());
}

/// An update that does not touch a projected column marks that column
/// unchanged rather than fabricating a change.
#[test]
fn untouched_projected_column_is_reported_unchanged() {
    let directory = temp("unchanged");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let v1 = DeltaBuilder::new(&segment, 1, "score-only")
        .unwrap()
        .update_named(0, "score", Value::Int64(77))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    // Project score and note; only score changes.
    store.subscribe(&catalog, "sub", vec![1, 2]).unwrap();
    let event = &events(&store, &catalog, "sub")[0];
    assert_eq!(event.cells.len(), 2);
    assert_eq!(event.cells[0].column, 1);
    assert_eq!(event.cells[0].kind, CellChangeKind::Set);
    assert_eq!(event.cells[1].column, 2);
    assert_eq!(event.cells[1].kind, CellChangeKind::Unchanged);
    assert_eq!(event.cells[1].value, None);
}

/// Reopening at the same confirmed cursor reproduces the exact event order.
#[test]
fn same_cursor_reopened_replays_same_event_order() {
    let directory = temp("replay");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    for (generation, operation, row, value) in [
        (1u64, "op1", 0u64, 100i64),
        (2, "op2", 1, 101),
        (3, "op3", 0, 102),
    ] {
        let vector = DeltaBuilder::new(&segment, generation, operation)
            .unwrap()
            .update_named(row, "score", Value::Int64(value))
            .unwrap()
            .build()
            .unwrap();
        append(
            &catalog,
            &segment,
            &directory,
            &format!("{operation}.crd"),
            vector,
        );
    }
    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "sub", vec![1]).unwrap();

    let first = events(&store, &catalog, "sub");
    // Drop the in-memory store and reopen everything from disk.
    let reopened_catalog = Catalog::open(&directory).unwrap();
    let reopened_store = SubscriptionStore::new(&reopened_catalog);
    let second = events(&reopened_store, &reopened_catalog, "sub");
    assert_eq!(first, second);

    // After acknowledging the full batch, polling again reports caught up and
    // re-polling stays caught up (no duplicated update).
    let cursor = match store.poll(&catalog, "sub", None).unwrap() {
        PollOutcome::Events(batch) => batch.next_cursor,
        other => panic!("{other:?}"),
    };
    store.acknowledge(&catalog, "sub", cursor).unwrap();
    for _ in 0..2 {
        match store.poll(&catalog, "sub", None).unwrap() {
            PollOutcome::CaughtUp { .. } => {}
            other => panic!("expected caught up, got {other:?}"),
        }
    }
}

/// Confirming one subscriber never moves another subscriber's cursor.
#[test]
fn subscriber_acknowledgements_are_independent() {
    let directory = temp("independent");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(50))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "alpha", vec![1]).unwrap();
    store.subscribe(&catalog, "beta", vec![1]).unwrap();

    let alpha_cursor = match store.poll(&catalog, "alpha", None).unwrap() {
        PollOutcome::Events(batch) => batch.next_cursor,
        other => panic!("{other:?}"),
    };
    store.acknowledge(&catalog, "alpha", alpha_cursor).unwrap();

    // Beta is untouched and must still receive the full event.
    let beta_events = events(&store, &catalog, "beta");
    assert_eq!(beta_events.len(), 1);
    assert_eq!(
        store.open("beta").unwrap().cursor,
        SubscriptionCursor::origin()
    );
    assert_ne!(
        store.open("alpha").unwrap().cursor,
        SubscriptionCursor::origin()
    );
}

/// max_events batching resumes inside a generation without losing or
/// duplicating events, and stays deterministic.
#[test]
fn batching_resumes_mid_generation_without_loss_or_duplication() {
    let directory = temp("batching");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(10))
        .unwrap()
        .update_named(1, "score", Value::Int64(11))
        .unwrap()
        .update_named(2, "score", Value::Int64(12))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "sub", vec![1]).unwrap();

    let first = match store.poll(&catalog, "sub", Some(2)).unwrap() {
        PollOutcome::Events(batch) => batch,
        other => panic!("{other:?}"),
    };
    assert_eq!(first.events.len(), 2);
    assert_eq!(first.events[0].sequence, 0);
    assert_eq!(first.events[1].sequence, 1);
    store
        .acknowledge(&catalog, "sub", first.next_cursor)
        .unwrap();

    let second = match store.poll(&catalog, "sub", None).unwrap() {
        PollOutcome::Events(batch) => batch,
        other => panic!("{other:?}"),
    };
    assert_eq!(second.events.len(), 1);
    assert_eq!(second.events[0].row_id, 2);
    assert_eq!(second.events[0].sequence, 2);
    store
        .acknowledge(&catalog, "sub", second.next_cursor)
        .unwrap();

    // A fresh subscriber replaying the whole generation from origin sees the
    // same three events in deterministic sequence order.
    let store2 = SubscriptionStore::new(&catalog);
    store2.subscribe(&catalog, "fresh", vec![1]).unwrap();
    let fresh = events(&store2, &catalog, "fresh");
    assert_eq!(fresh.len(), 3);
    assert_eq!(
        fresh.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
}

/// A caught-up subscriber that is then overtaken by compaction must be told to
/// resync with an explicit resume position; compacted vectors never replay.
#[test]
fn lagging_subscriber_gets_explicit_resync_after_compaction() {
    let directory = temp("resync");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // gen1: row0 score change the lagging subscriber never consumes.
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(50))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "laggard", vec![1]).unwrap();
    // Laggard stays at origin (never acks).

    // Compact everything; gen1 is folded into the replacement base.
    let output = directory.join("compacted.crs");
    let result = Compactor::compact(&catalog, CompactOptions::new(&output)).unwrap();
    assert_eq!(result.compacted_through, 1);

    // Polling must not replay gen1 as an update: it demands resync instead.
    let outcome = store.poll(&catalog, "laggard", None).unwrap();
    let instruction = match outcome {
        PollOutcome::ResyncRequired(instruction) => instruction,
        other => panic!("expected resync, got {other:?}"),
    };
    assert_eq!(instruction.missing_from_generation, 1);
    assert_eq!(instruction.compacted_through, 1);
    assert_eq!(instruction.first_retained_generation, None);
    // Snapshot carries the compacted projected value for surviving rows.
    let row0 = instruction
        .snapshot
        .iter()
        .find(|row| row.row_id == 0)
        .unwrap();
    assert_eq!(row0.values, vec![Value::Int64(50)]);
    // Deleted rows are absent from the snapshot.
    assert_eq!(instruction.position.cursor.generation, 1);
    assert_eq!(instruction.position.cursor.sequence, 0);

    // Completing the resync moves the cursor exactly to the watermark.
    let state = store
        .complete_resync(&catalog, "laggard", &instruction.position)
        .unwrap();
    assert_eq!(
        state.cursor,
        SubscriptionCursor {
            generation: 1,
            sequence: 0
        }
    );
    // No retained vectors remain, so the subscriber is now caught up and no
    // update event for the compacted generation is ever produced.
    match store.poll(&catalog, "laggard", None).unwrap() {
        PollOutcome::CaughtUp { .. } => {}
        other => panic!("expected caught up after resync, got {other:?}"),
    }
}

/// A subscriber already caught up through the compacted watermark keeps
/// streaming retained generations normally, with no duplicate and no resync.
#[test]
fn caught_up_subscriber_streams_retained_generations_after_compaction() {
    let directory = temp("retained");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(50))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "fast", vec![1]).unwrap();
    // Consume and confirm gen1 before compaction.
    let cursor = match store.poll(&catalog, "fast", None).unwrap() {
        PollOutcome::Events(batch) => batch.next_cursor,
        other => panic!("{other:?}"),
    };
    store.acknowledge(&catalog, "fast", cursor).unwrap();

    let output = directory.join("compacted.crs");
    Compactor::compact(&catalog, CompactOptions::new(&output)).unwrap();

    // New gen2 after compaction; retained vector streams with no gen1 replay.
    let reopened = Catalog::open(&directory).unwrap();
    let v2 = DeltaBuilder::new(&segment, 2, "g2")
        .unwrap()
        .update_named(1, "score", Value::Int64(77))
        .unwrap()
        .build()
        .unwrap();
    let v2_path = directory.join("g2.crd");
    v2.write(&v2_path).unwrap();
    reopened.append_vector(&v2_path, None).unwrap();

    let outcome = store.poll(&reopened, "fast", None).unwrap();
    match outcome {
        PollOutcome::Events(batch) => {
            assert_eq!(batch.events.len(), 1);
            assert_eq!(batch.events[0].generation, 2);
            assert_eq!(batch.events[0].row_id, 1);
        }
        other => panic!("expected retained gen2 event, got {other:?}"),
    }
}

/// An update arriving after the row's delete is dominated and never reported.
#[test]
fn update_after_delete_is_never_delivered() {
    let directory = temp("delete-dominates");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let delete = DeltaBuilder::new(&segment, 1, "del")
        .unwrap()
        .delete(1)
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "del.crd", delete);
    let late = DeltaBuilder::new(&segment, 2, "late")
        .unwrap()
        .update_named(1, "score", Value::Int64(99))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "late.crd", late);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "sub", vec![1]).unwrap();
    let delivered = events(&store, &catalog, "sub");
    assert_eq!(delivered.len(), 1);
    assert!(delivered[0].deleted);
    assert_eq!(delivered[0].row_id, 1);
}

/// Acknowledgements cannot move the cursor backwards or name a bogus sequence.
#[test]
fn acknowledgements_reject_regression_and_unknown_sequence() {
    let directory = temp("ack-validation");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(50))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "sub", vec![1]).unwrap();
    let cursor = match store.poll(&catalog, "sub", None).unwrap() {
        PollOutcome::Events(batch) => batch.next_cursor,
        other => panic!("{other:?}"),
    };
    // Sequence beyond what the generation emits is rejected.
    let bogus = SubscriptionCursor {
        generation: cursor.generation,
        sequence: cursor.sequence + 10,
    };
    assert!(store.acknowledge(&catalog, "sub", bogus).is_err());
    // A generation beyond the visible log is rejected.
    let future = SubscriptionCursor {
        generation: 999,
        sequence: 0,
    };
    assert!(store.acknowledge(&catalog, "sub", future).is_err());
    // The valid cursor is accepted and regression afterwards is rejected.
    store.acknowledge(&catalog, "sub", cursor).unwrap();
    assert!(store
        .acknowledge(&catalog, "sub", SubscriptionCursor::origin())
        .is_err());
}

/// Subscriber state survives process restart through its checksummed file.
#[test]
fn subscription_state_persists_across_reopen() {
    let directory = temp("persist");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let v1 = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(50))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);

    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "persisted", vec![1, 2]).unwrap();
    let cursor = match store.poll(&catalog, "persisted", None).unwrap() {
        PollOutcome::Events(batch) => batch.next_cursor,
        other => panic!("{other:?}"),
    };
    store.acknowledge(&catalog, "persisted", cursor).unwrap();

    let reopened_catalog = Catalog::open(&directory).unwrap();
    let reopened_store = SubscriptionStore::new(&reopened_catalog);
    let states = reopened_store.list().unwrap();
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].subscriber_id, "persisted");
    assert_eq!(states[0].projection, vec![1, 2]);
    assert_eq!(states[0].cursor, cursor);
    match reopened_store
        .poll(&reopened_catalog, "persisted", None)
        .unwrap()
    {
        PollOutcome::CaughtUp { .. } => {}
        other => panic!("{other:?}"),
    }
}

/// Regression: with the cursor partway through the log, a later generation's
/// `previous` value must be the value produced by the immediately preceding
/// generation, never a baseline that already applied the later vector.
#[test]
fn previous_value_reflects_immediately_preceding_generation() {
    let directory = temp("previous-chain");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // row0 score: base 1 -> gen1 10 -> gen2 20 -> gen3 30.
    for (generation, value) in [(1u64, 10i64), (2, 20), (3, 30)] {
        let vector = DeltaBuilder::new(&segment, generation, &format!("g{generation}"))
            .unwrap()
            .update_named(0, "score", Value::Int64(value))
            .unwrap()
            .build()
            .unwrap();
        append(
            &catalog,
            &segment,
            &directory,
            &format!("g{generation}.crd"),
            vector,
        );
    }
    let store = SubscriptionStore::new(&catalog);
    store.subscribe(&catalog, "sub", vec![1]).unwrap();

    // Consume and confirm only gen1.
    let first = match store.poll(&catalog, "sub", Some(1)).unwrap() {
        PollOutcome::Events(batch) => batch,
        other => panic!("{other:?}"),
    };
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.events[0].cells[0].previous, Some(Value::Int64(1)));
    assert_eq!(first.events[0].cells[0].value, Some(Value::Int64(10)));
    store
        .acknowledge(&catalog, "sub", first.next_cursor)
        .unwrap();

    // The remaining replay must chain previous values 10 -> 20 -> 30.
    let rest = events(&store, &catalog, "sub");
    assert_eq!(rest.len(), 2);
    assert_eq!(rest[0].generation, 2);
    assert_eq!(rest[0].cells[0].previous, Some(Value::Int64(10)));
    assert_eq!(rest[0].cells[0].value, Some(Value::Int64(20)));
    assert_eq!(rest[1].generation, 3);
    assert_eq!(rest[1].cells[0].previous, Some(Value::Int64(20)));
    assert_eq!(rest[1].cells[0].value, Some(Value::Int64(30)));
}

/// A row deleted before the compaction watermark is absent from the resync
/// snapshot and never reappears, while surviving rows keep streaming events.
#[test]
fn compacted_deleted_row_vanishes_while_survivors_keep_streaming() {
    let directory = temp("no-resurrect");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // gen1 deletes row2 and updates a surviving row.
    let v1 = DeltaBuilder::new(&segment, 1, "del2-and-up0")
        .unwrap()
        .delete(2)
        .unwrap()
        .update_named(0, "score", Value::Int64(11))
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "v1.crd", v1);
    let output = directory.join("compacted.crs");
    Compactor::compact(&catalog, CompactOptions::new(&output)).unwrap();

    let reopened = Catalog::open(&directory).unwrap();
    let store = SubscriptionStore::new(&reopened);
    store.subscribe(&reopened, "sub", vec![1]).unwrap();

    // gen1 was compacted: a brand-new subscriber resyncs and its snapshot omits
    // the deleted row 2 entirely.
    let instruction = match store.poll(&reopened, "sub", None).unwrap() {
        PollOutcome::ResyncRequired(instruction) => instruction,
        other => panic!("{other:?}"),
    };
    assert!(instruction.snapshot.iter().all(|row| row.row_id != 2));
    store
        .complete_resync(&reopened, "sub", &instruction.position)
        .unwrap();

    // A post-compaction update to a surviving row still streams normally, and
    // no event for the deleted row is ever produced.
    let v2 = DeltaBuilder::new(&segment, 2, "up0-again")
        .unwrap()
        .update_named(0, "score", Value::Int64(12))
        .unwrap()
        .build()
        .unwrap();
    let v2_path = directory.join("v2.crd");
    v2.write(&v2_path).unwrap();
    reopened.append_vector(&v2_path, None).unwrap();

    match store.poll(&reopened, "sub", None).unwrap() {
        PollOutcome::Events(batch) => {
            assert_eq!(batch.events.len(), 1);
            assert_eq!(batch.events[0].row_id, 0);
            assert!(batch.events.iter().all(|event| event.row_id != 2));
        }
        other => panic!("surviving row should still stream, got {other:?}"),
    }
}

/// Explicit NULL set before compaction survives in the resync snapshot as a
/// real NULL, distinct from an unchanged cell.
#[test]
fn explicit_null_survives_compaction_into_resync_snapshot() {
    let directory = temp("null-compact");
    let (segment, base_path) = base_segment(&directory);
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // row1 note "old" -> explicit NULL at gen1.
    let v1 = DeltaBuilder::new(&segment, 1, "null-note")
        .unwrap()
        .update_named(1, "note", Value::Null)
        .unwrap()
        .build()
        .unwrap();
    append(&catalog, &segment, &directory, "g1.crd", v1);
    let output = directory.join("compacted.crs");
    Compactor::compact(&catalog, CompactOptions::new(&output)).unwrap();

    let reopened = Catalog::open(&directory).unwrap();
    let store = SubscriptionStore::new(&reopened);
    store.subscribe(&reopened, "sub", vec![2]).unwrap();
    let instruction = match store.poll(&reopened, "sub", None).unwrap() {
        PollOutcome::ResyncRequired(instruction) => instruction,
        other => panic!("{other:?}"),
    };
    let row1 = instruction
        .snapshot
        .iter()
        .find(|row| row.row_id == 1)
        .unwrap();
    assert_eq!(row1.values, vec![Value::Null]);
}
