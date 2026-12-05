use cellrev::{
    Catalog, Column, CompactOptions, Compactor, CompareOp, DataType, DeltaBuilder, DeltaIndex,
    FaultPoint, LegacyV1, Predicate, Row, ScanOptions, Scanner, Schema, Segment, SegmentBuilder,
    Value, Verifier,
};
use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("cellrev-{name}-{}-{nonce}", std::process::id()));
    fs::create_dir_all(&path).unwrap();
    path
}

fn schema() -> Schema {
    Schema::new(vec![
        Column::new("key", DataType::Utf8, false),
        Column::new("score", DataType::Int64, false),
        Column::new("note", DataType::Utf8, true),
        Column::new("live", DataType::Bool, false),
    ])
    .unwrap()
}

fn base() -> Segment {
    SegmentBuilder::new("seg-a", schema())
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
        .unwrap()
}

fn catalog_with_vectors() -> (PathBuf, Catalog) {
    let directory = temp("catalog");
    let segment = base();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let first = DeltaBuilder::new(&segment, 1, "u1")
        .unwrap()
        .update_named(0, "score", Value::Int64(25))
        .unwrap()
        .update_named(1, "note", Value::Utf8("new".into()))
        .unwrap()
        .build()
        .unwrap();
    let first_path = directory.join("one.crd");
    first.write(&first_path).unwrap();
    catalog.append_vector(&first_path, Some(1)).unwrap();
    let second = DeltaBuilder::new(&segment, 2, "d2")
        .unwrap()
        .delete(2)
        .unwrap()
        .build()
        .unwrap();
    let second_path = directory.join("two.crd");
    second.write(&second_path).unwrap();
    catalog.append_vector(&second_path, Some(2)).unwrap();
    (directory, catalog)
}

#[test]
fn native_segment_round_trips_dictionary_nulls_and_stats() {
    let directory = temp("roundtrip");
    let path = directory.join("base.crs");
    let expected = base();
    expected.write(&path).unwrap();
    let actual = Segment::open(&path).unwrap();
    assert_eq!(actual.rows(), expected.rows());
    assert_eq!(actual.pages(), expected.pages());
    assert_eq!(actual.dictionaries(), expected.dictionaries());
    assert_eq!(actual.schema_fingerprint(), expected.schema_fingerprint());
}

#[test]
fn real_legacy_writer_is_read_by_normal_open() {
    let directory = temp("legacy");
    let path = directory.join("legacy.crs");
    let expected = base();
    LegacyV1::write(&expected, &path).unwrap();
    let actual = Segment::open(&path).unwrap();
    assert_eq!(actual.rows(), expected.rows());
    assert_eq!(format!("{:?}", actual.format()), "LegacyV1");
}

#[test]
fn pinned_old_revision_and_new_revision_disagree_only_by_committed_vectors() {
    let (directory, catalog) = catalog_with_vectors();
    let old = catalog.pin_revision(1).unwrap();
    let latest = catalog.pin().unwrap();
    let old_rows = Scanner::materialize_all(&old).unwrap();
    let new_rows = Scanner::materialize_all(&latest).unwrap();
    assert_eq!(old_rows.len(), 4);
    assert_eq!(new_rows.len(), 3);
    assert_eq!(old_rows[0].values[1], Value::Int64(1));
    assert_eq!(new_rows[0].values[1], Value::Int64(25));
    drop(directory);
}

#[test]
fn delta_aware_pruning_keeps_base_page_when_update_enters_range() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    let predicate = Predicate::compare(1, CompareOp::Ge, Value::Int64(20));
    let pruned = Scanner::scan(
        &view,
        ScanOptions {
            predicate: predicate.clone(),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    let reference = Scanner::scan(
        &view,
        ScanOptions {
            predicate,
            enable_pruning: false,
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert_eq!(pruned.rows, reference.rows);
    assert_eq!(
        pruned.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        vec![0, 3]
    );
}

#[test]
fn delete_dominates_later_update() {
    let directory = temp("delete-dominates");
    let segment = base();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let delete = DeltaBuilder::new(&segment, 1, "delete")
        .unwrap()
        .delete(1)
        .unwrap()
        .build()
        .unwrap();
    let path = directory.join("delete.crd");
    delete.write(&path).unwrap();
    catalog.append_vector(&path, None).unwrap();
    let update = DeltaBuilder::new(&segment, 2, "late-update")
        .unwrap()
        .update_named(1, "score", Value::Int64(99))
        .unwrap()
        .build()
        .unwrap();
    let path = directory.join("update.crd");
    update.write(&path).unwrap();
    catalog.append_vector(&path, None).unwrap();
    let rows = Scanner::materialize_all(&catalog.pin().unwrap()).unwrap();
    assert!(!rows.iter().any(|row| row.row_id == 1));
}

#[test]
fn operation_retry_is_idempotent_but_changed_content_conflicts() {
    let directory = temp("idempotency");
    let segment = base();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let vector = DeltaBuilder::new(&segment, 1, "same-operation")
        .unwrap()
        .update_named(0, "score", Value::Int64(9))
        .unwrap()
        .build()
        .unwrap();
    let path = directory.join("v.crd");
    vector.write(&path).unwrap();
    let first = catalog.append_vector(&path, None).unwrap();
    let second = catalog.append_vector(&path, None).unwrap();
    assert!(!first.idempotent);
    assert!(second.idempotent);
    let changed = DeltaBuilder::new(&segment, 2, "same-operation")
        .unwrap()
        .update_named(0, "score", Value::Int64(10))
        .unwrap()
        .build()
        .unwrap();
    let changed_path = directory.join("changed.crd");
    changed.write(&changed_path).unwrap();
    assert!(catalog.append_vector(&changed_path, None).is_err());
}

#[test]
fn compaction_preserves_old_view_and_publishes_new_base() {
    let (directory, catalog) = catalog_with_vectors();
    let old = catalog.pin().unwrap();
    let expected = Scanner::materialize_all(&old).unwrap();
    let output = directory.join("compacted.crs");
    let result = Compactor::compact(&catalog, CompactOptions::new(&output)).unwrap();
    assert_eq!(result.compacted_through, 2);
    let new = catalog.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&new).unwrap(), expected);
    assert_eq!(Scanner::materialize_all(&old).unwrap(), expected);
    assert!(new.vectors().is_empty());
    assert_eq!(
        new.segment()
            .rows()
            .iter()
            .map(|row| row.row_id)
            .collect::<Vec<_>>(),
        vec![0, 1, 3]
    );
}

#[test]
fn failed_compaction_before_publish_leaves_current_revision_unchanged() {
    let (directory, catalog) = catalog_with_vectors();
    let output = directory.join("staged.crs");
    let mut options = CompactOptions::new(&output);
    options.fault_point = FaultPoint::AfterSegmentWriteBeforePublish;
    assert!(Compactor::compact(&catalog, options).is_err());
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert!(output.exists());
}

#[test]
fn verifier_slow_interpreter_agrees_with_scanner() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    Verifier::compare_materialization(&view).unwrap();
    let report = Verifier::verify_catalog(&catalog, true);
    assert!(report.is_valid(), "{:?}", report.issues);
}

#[test]
fn null_comparison_uses_three_valued_logic() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    let result = Scanner::scan(
        &view,
        ScanOptions {
            predicate: Predicate::compare(2, CompareOp::Eq, Value::Utf8("keep".into())).negate(),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        result.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        vec![1]
    );
}

/// Build an in-memory segment whose predicate column ("score") sits far from
/// the updated values, with a page sized to 2 rows and one row per page pair.
fn summary_fixture() -> (PathBuf, Catalog, Segment) {
    let directory = temp("summary");
    let segment = base();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    (directory, catalog, segment)
}

#[test]
fn page_summary_tracks_updated_bounds_nulls_and_deletes() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    let index = view.index();
    // Page 0 covers rows 0..=1. Row 0 rewrites score (1 -> 25); row 1 rewrites
    // note ("old" -> "new"). Those are different columns, so each column must
    // see exactly one live touched row - not a blanket "page changed".
    let page0 = index.page(0).unwrap();
    assert_eq!(page0.touched_rows.iter().copied().collect::<Vec<_>>(), vec![0, 1]);
    assert!(page0.touched_columns.contains(&1));
    assert!(page0.touched_columns.contains(&2));
    let score = page0.column_zone(1).unwrap();
    assert_eq!(score.min, Some(Value::Int64(25)));
    assert_eq!(score.max, Some(Value::Int64(25)));
    assert_eq!(score.null_count, 0);
    let note = page0.column_zone(2).unwrap();
    assert_eq!(note.min, Some(Value::Utf8("new".into())));
    assert_eq!(note.max, Some(Value::Utf8("new".into())));
    // Page 1 covers rows 2..=3. Row 2 is deleted; row 3 is untouched.
    let page1 = index.page(1).unwrap();
    assert_eq!(page1.deleted_rows.iter().copied().collect::<Vec<_>>(), vec![2]);
    assert_eq!(page1.live_touched_rows().count(), 0);
    // Deleted rows must not feed value aggregates: page 1 has no live updates.
    assert!(page1.column_zone(1).is_none());
}

#[test]
fn page_summary_bounds_use_final_value_after_overwrite() {
    let directory = temp("summary-overwrite");
    let segment = base();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    // Two generations both rewrite row 0 score: 1 -> 500 -> 7. The durable
    // summary must expose the final value only, not the intermediate spike.
    let first = DeltaBuilder::new(&segment, 1, "g1")
        .unwrap()
        .update_named(0, "score", Value::Int64(500))
        .unwrap()
        .build()
        .unwrap();
    let p1 = directory.join("g1.crd");
    first.write(&p1).unwrap();
    catalog.append_vector(&p1, None).unwrap();
    let second = DeltaBuilder::new(&segment, 2, "g2")
        .unwrap()
        .update_named(0, "score", Value::Int64(7))
        .unwrap()
        .build()
        .unwrap();
    let p2 = directory.join("g2.crd");
    second.write(&p2).unwrap();
    catalog.append_vector(&p2, None).unwrap();
    let view = catalog.pin().unwrap();
    let zone = view.index().page(0).unwrap().column_zone(1).unwrap();
    assert_eq!(zone.min, Some(Value::Int64(7)));
    assert_eq!(zone.max, Some(Value::Int64(7)));
}

#[test]
fn summary_does_not_treat_other_column_updates_as_predicate_changes() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    // Row 1's *note* changes (column 2) while its score stays 2, and row 0's
    // score moves to 25 - both still below 100. Page 0's base score span is
    // 1..=2, so `score >= 100` must prove the page empty and skip it. The
    // note-only update must not be mistaken for a change in the score column.
    let predicate = Predicate::compare(1, CompareOp::Ge, Value::Int64(100));
    Verifier::compare_pruned_scan(&view, &predicate).unwrap();
    let page0 = view.index().page(0).unwrap();
    assert_eq!(page0.column_zone(1).unwrap().max, Some(Value::Int64(25)));
    assert_eq!(page0.column_zone(2).unwrap().min, Some(Value::Utf8("new".into())));
    let result = Scanner::scan(
        &view,
        ScanOptions {
            predicate,
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert!(result.rows.is_empty());
    assert_eq!(result.metrics.pages_skipped, 2);
}

#[test]
fn summary_driven_skip_matches_slow_interpreter_for_all_ops() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    let predicates = vec![
        Predicate::compare(1, CompareOp::Eq, Value::Int64(25)),
        Predicate::compare(1, CompareOp::Ne, Value::Int64(25)),
        Predicate::compare(1, CompareOp::Lt, Value::Int64(3)),
        Predicate::compare(1, CompareOp::Le, Value::Int64(25)),
        Predicate::compare(1, CompareOp::Gt, Value::Int64(25)),
        Predicate::compare(1, CompareOp::Ge, Value::Int64(25)),
        Predicate::compare(2, CompareOp::Eq, Value::Utf8("new".into())),
        Predicate::IsNull { column: 2 },
        Predicate::IsNotNull { column: 2 },
        Predicate::compare(2, CompareOp::Ne, Value::Utf8("boolean".into())),
    ];
    for predicate in predicates {
        Verifier::compare_pruned_scan(&view, &predicate).unwrap();
    }
}

#[test]
fn appended_generation_updates_only_affected_page_summaries() {
    let (directory, catalog) = catalog_with_vectors();
    let before = catalog.pin().unwrap();
    let segment = before.segment().clone();
    // Generation 3 touches only row 3, i.e. page 1. Page 0's summary must be
    // byte-for-byte unchanged while page 1 picks up the new bounds.
    let extra = DeltaBuilder::new(&segment, 3, "g3")
        .unwrap()
        .update_named(3, "score", Value::Int64(99))
        .unwrap()
        .build()
        .unwrap();
    let path = directory.join("g3.crd");
    extra.write(&path).unwrap();
    catalog.append_vector(&path, None).unwrap();
    let after = catalog.pin().unwrap();
    assert_eq!(before.index().page(0), after.index().page(0));
    assert_ne!(before.index().page(1), after.index().page(1));
    assert_eq!(
        after.index().page(1).unwrap().column_zone(1).unwrap().max,
        Some(Value::Int64(99))
    );
    Verifier::compare_pruned_scan(
        &after,
        &Predicate::compare(1, CompareOp::Gt, Value::Int64(50)),
    )
    .unwrap();
}

#[test]
fn corrupt_page_summary_falls_back_to_rebuild() {
    let (directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    // Find the cache file and damage it; a pin must rebuild rather than trust it.
    let cache = fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().map(|ext| ext == "cpi").unwrap_or(false))
        .expect("page summary cache exists");
    let mut bytes = fs::read(&cache).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    fs::write(&cache, &bytes).unwrap();
    let rebuilt = catalog.pin().unwrap();
    // The rebuilt summary is still exact for the fixture.
    assert_eq!(rebuilt.index().page(0).unwrap().touched_rows.len(), 2);
    Verifier::compare_pruned_scan(
        &rebuilt,
        &Predicate::compare(1, CompareOp::Gt, Value::Int64(20)),
    )
    .unwrap();
    let _ = DeltaIndex::build(view.segment(), view.vectors()).unwrap();
}

#[test]
fn unknown_summary_version_falls_back_to_rebuild() {
    let (directory, catalog) = catalog_with_vectors();
    let _view = catalog.pin().unwrap();
    let cache = fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().map(|ext| ext == "cpi").unwrap_or(false))
        .expect("page summary cache exists");
    let mut bytes = fs::read(&cache).unwrap();
    // Bump the version field (bytes 4..6, little endian) to an unknown value.
    bytes[4] = 0x7f;
    fs::write(&cache, &bytes).unwrap();
    let rebuilt = catalog.pin().unwrap();
    Verifier::compare_pruned_scan(
        &rebuilt,
        &Predicate::compare(1, CompareOp::Gt, Value::Int64(20)),
    )
    .unwrap();
}

#[test]
fn newly_null_update_prevents_skip_for_is_null() {
    let directory = temp("summary-null");
    let segment = SegmentBuilder::new("seg-null", schema())
        .page_size(4)
        .extend(vec![
            Row::new(0, vec![Value::Utf8("a".into()), Value::Int64(1), Value::Utf8("x".into()), Value::Bool(true)]),
            Row::new(1, vec![Value::Utf8("b".into()), Value::Int64(2), Value::Utf8("y".into()), Value::Bool(true)]),
            Row::new(2, vec![Value::Utf8("c".into()), Value::Int64(3), Value::Utf8("z".into()), Value::Bool(true)]),
            Row::new(3, vec![Value::Utf8("d".into()), Value::Int64(4), Value::Utf8("w".into()), Value::Bool(true)]),
        ])
        .build()
        .unwrap();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let update = DeltaBuilder::new(&segment, 1, "null-out")
        .unwrap()
        .update_named(1, "note", Value::Null)
        .unwrap()
        .build()
        .unwrap();
    let path = directory.join("null.crd");
    update.write(&path).unwrap();
    catalog.append_vector(&path, None).unwrap();
    let view = catalog.pin().unwrap();
    let predicate = Predicate::IsNull { column: 2 };
    Verifier::compare_pruned_scan(&view, &predicate).unwrap();
    let result = Scanner::scan(
        &view,
        ScanOptions { predicate, ..ScanOptions::default() },
    )
    .unwrap();
    assert_eq!(
        result.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        vec![1]
    );
}

#[test]
fn resumed_summary_keeps_generation_span_and_incremental_apply_matches_rebuild() {
    let (directory, catalog) = catalog_with_vectors();
    let before = catalog.pin().unwrap();
    let segment = before.segment().clone();
    // Generation 3 touches both pages again (rows 0 and 2). The cached summary
    // starts from generations {1,2}; resuming it must extend page spans rather
    // than re-anchoring them, and must equal a fresh build from all vectors.
    let step3 = DeltaBuilder::new(&segment, 3, "g3")
        .unwrap()
        .update_named(0, "note", Value::Utf8("phase3".into()))
        .unwrap()
        .delete(2)
        .unwrap()
        .build()
        .unwrap();
    let p3 = directory.join("g3.crd");
    step3.write(&p3).unwrap();
    catalog.append_vector(&p3, None).unwrap();
    let after = catalog.pin().unwrap();
    // Page 0 was first touched by generation 1 and again by 3.
    let page0 = after.index().page(0).unwrap();
    assert_eq!(page0.first_generation, 1);
    assert_eq!(page0.last_generation, 3);
    let rebuilt = DeltaIndex::build(after.segment(), after.vectors()).unwrap();
    assert_eq!(after.index().pages(), rebuilt.pages());
    assert_eq!(after.index().vector_signature(), rebuilt.vector_signature());
    Verifier::compare_pruned_scan(
        &after,
        &Predicate::compare(2, CompareOp::Eq, Value::Utf8("phase3".into())),
    )
    .unwrap();
}
