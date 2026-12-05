use cellrev::scan::{PageDecisionKind, ScanPlanner};
use cellrev::{
    Catalog, Column, CompactOptions, Compactor, CompareOp, DataType, DeltaBuilder, FaultPoint,
    LegacyV1, Predicate, Row, ScanOptions, Scanner, Schema, Segment, SegmentBuilder, Value,
    Verifier,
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

fn assert_pruning_matches_reference(view: &cellrev::PinnedView, predicate: Predicate) {
    let optimized = Scanner::scan(
        view,
        ScanOptions {
            predicate: predicate.clone(),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    let reference = Scanner::scan(
        view,
        ScanOptions {
            predicate,
            enable_pruning: false,
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        optimized.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        reference.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
    );
}

/// Six base rows over three two-row pages. Generation 1 touches page 0 (update
/// row 0) and page 1 (delete row 2); page 2 is untouched, so pruning can prove it
/// empty when its zone maps exclude the predicate.
fn catalog_with_sparse_deltas() -> (PathBuf, Catalog) {
    let directory = temp("sparse");
    let segment = SegmentBuilder::new("seg-sparse", schema())
        .page_size(2)
        .extend(vec![
            Row::new(0, vec![Value::Utf8("a".into()), Value::Int64(1), Value::Null, Value::Bool(true)]),
            Row::new(1, vec![Value::Utf8("b".into()), Value::Int64(2), Value::Utf8("old".into()), Value::Bool(true)]),
            Row::new(2, vec![Value::Utf8("c".into()), Value::Int64(30), Value::Utf8("keep".into()), Value::Bool(false)]),
            Row::new(3, vec![Value::Utf8("d".into()), Value::Int64(40), Value::Null, Value::Bool(true)]),
            Row::new(4, vec![Value::Utf8("e".into()), Value::Int64(500), Value::Utf8("x".into()), Value::Bool(true)]),
            Row::new(5, vec![Value::Utf8("f".into()), Value::Int64(600), Value::Null, Value::Bool(true)]),
        ])
        .build()
        .unwrap();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let first = DeltaBuilder::new(&segment, 1, "sparse")
        .unwrap()
        .update_named(0, "score", Value::Int64(25))
        .unwrap()
        .delete(2)
        .unwrap()
        .build()
        .unwrap();
    let path = directory.join("sparse.crd");
    first.write(&path).unwrap();
    catalog.append_vector(&path, Some(1)).unwrap();
    (directory, catalog)
}

#[test]
fn not_never_promotes_unknown_to_true() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    // Column 2 (`note`) is NULL on rows 0 and 3 and "new"/"keep" on 1/2, and row
    // 2 is deleted by a visible delete vector. Page 0 therefore contains a NULL,
    // and NOT(Eq "keep") must not return the NULL row: NULL comparisons are
    // UNKNOWN, so NOT UNKNOWN stays UNKNOWN and stays filtered out.
    assert_pruning_matches_reference(
        &view,
        Predicate::compare(2, CompareOp::Eq, Value::Utf8("keep".into())).negate(),
    );
    // NOT(IsNull) is exactly IsNotNull: no NULL row may leak through the negation.
    let is_not_null = Scanner::scan(
        &view,
        ScanOptions {
            predicate: Predicate::IsNull { column: 2 }.negate(),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    let is_not_null_ref = Scanner::scan(
        &view,
        ScanOptions {
            predicate: Predicate::IsNotNull { column: 2 },
            enable_pruning: false,
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert_eq!(is_not_null.rows, is_not_null_ref.rows);
    assert_eq!(
        is_not_null.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        vec![1]
    );
}

#[test]
fn not_comparison_prunes_untouched_pages_and_stays_consistent() {
    let (directory, catalog) = catalog_with_sparse_deltas();
    let view = catalog.pin().unwrap();
    // Page 2 (`score` 500, 600) cannot match NOT(Ge 20) because both rows are
    // >= 20, and no visible delta touches the page, so NOT pruning must skip it.
    let predicate = Predicate::compare(1, CompareOp::Ge, Value::Int64(20)).negate();
    let plan = ScanPlanner::plan(
        &view,
        &ScanOptions {
            predicate: predicate.clone(),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    let decision = plan.decision(2).unwrap();
    assert_eq!(decision.decision, PageDecisionKind::SkipProvenEmpty, "{decision:?}");
    assert!(decision.reason.contains("zone maps exclude the predicate"));
    assert_pruning_matches_reference(&view, predicate);
    drop(directory);
}

#[test]
fn or_is_skipped_only_when_every_branch_excludes_the_page() {
    let (_directory, catalog) = catalog_with_sparse_deltas();
    let view = catalog.pin().unwrap();
    // Both branches exclude page 2, which no delta touches: the OR is provably
    // empty there.
    let plan = ScanPlanner::plan(
        &view,
        &ScanOptions {
            predicate: Predicate::compare(1, CompareOp::Lt, Value::Int64(0))
                .or(Predicate::compare(1, CompareOp::Gt, Value::Int64(700))),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        plan.decision(2).unwrap().decision,
        PageDecisionKind::SkipProvenEmpty
    );
    // Page 1 is excluded by both branches too, but a visible delete touches it, so
    // it must still be read.
    assert_eq!(
        plan.decision(1).unwrap().decision,
        PageDecisionKind::ReadDeltaMayEnter
    );
    // Page 0 admits `score < 0`? No; it is excluded by both branches as well, but
    // the row-0 update touches it, so it is read for the delta.
    assert_eq!(
        plan.decision(0).unwrap().decision,
        PageDecisionKind::ReadDeltaMayEnter
    );
    assert_pruning_matches_reference(
        &view,
        Predicate::compare(1, CompareOp::Lt, Value::Int64(0))
            .or(Predicate::compare(1, CompareOp::Gt, Value::Int64(700))),
    );
    assert_pruning_matches_reference(
        &view,
        Predicate::compare(1, CompareOp::Lt, Value::Int64(5))
            .or(Predicate::IsNull { column: 2 }),
    );
}

#[test]
fn or_branch_hit_by_delta_keeps_page() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    // Page 0 has base `score` {1, 2}; generation 1 updates row 0 to 25. The OR
    // branch `score >= 20` is excluded by base zone maps, but the delta enters,
    // so page 0 must be read.
    let plan = ScanPlanner::plan(
        &view,
        &ScanOptions {
            predicate: Predicate::compare(1, CompareOp::Ge, Value::Int64(20)),
            ..ScanOptions::default()
        },
    )
    .unwrap();
    assert_eq!(plan.decision(0).unwrap().decision, PageDecisionKind::ReadDeltaMayEnter);
    assert_eq!(plan.decision(1).unwrap().decision, PageDecisionKind::ReadBaseMayMatch);
}

#[test]
fn plan_decisions_agree_with_scan_skips_and_reference_rows() {
    let (_directory, catalog) = catalog_with_sparse_deltas();
    let view = catalog.pin().unwrap();
    let predicates = vec![
        Predicate::compare(1, CompareOp::Ge, Value::Int64(20)),
        Predicate::compare(1, CompareOp::Ge, Value::Int64(20)).negate(),
        Predicate::compare(1, CompareOp::Lt, Value::Int64(0))
            .or(Predicate::compare(1, CompareOp::Gt, Value::Int64(700))),
        Predicate::IsNull { column: 2 }.or(Predicate::IsNotNull { column: 3 }),
        Predicate::compare(2, CompareOp::Eq, Value::Utf8("x".into())).negate(),
        Predicate::compare(1, CompareOp::Eq, Value::Int64(25)).negate(),
    ];
    for predicate in predicates {
        let options = ScanOptions {
            predicate: predicate.clone(),
            ..ScanOptions::default()
        };
        let plan = ScanPlanner::plan(&view, &options).unwrap();
        let optimized = Scanner::scan(&view, options.clone()).unwrap();
        let reference = Scanner::scan(
            &view,
            ScanOptions {
                predicate,
                enable_pruning: false,
                ..ScanOptions::default()
            },
        )
        .unwrap();
        // The planner is a conservative pre-pass: it can only skip a page it has
        // proven empty from base zone maps plus delta presence, while the scanner
        // additionally materializes delta-touched rows before deciding. The plan
        // must therefore never skip a page the scanner reads.
        assert!(
            plan.planned_skips <= optimized.metrics.pages_skipped as usize,
            "plan skipped a page the scanner still read"
        );
        assert!(plan.planned_reads >= 1);
        assert_eq!(
            optimized.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
            reference.rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
            "pruned scan diverged from pruning-disabled scan"
        );
        for page in &plan.pages {
            if page.decision == PageDecisionKind::SkipProvenEmpty
                || page.decision == PageDecisionKind::ReadDeltaMayEnter
            {
                assert!(!page.reason.is_empty());
            }
        }
    }
}

#[test]
fn workload_differential_covers_three_valued_not_and_or() {
    let directory = temp("workload");
    let spec = cellrev::WorkloadSpec {
        rows: 512,
        page_size: 16,
        generations: 2,
        updates_per_generation: 32,
        deletes_per_generation: 4,
        seed: 7,
    };
    let run = cellrev::Workload::run(&directory, &spec).unwrap();
    assert!(run.is_correct(), "cases diverged from the reference scan");
    // The new NOT/OR cases must actually exercise the pruned path.
    for case in &run.cases {
        assert!(case.pages_considered > 0);
    }
    drop(directory);
}

#[test]
fn is_null_and_is_not_null_are_exact_complements() {
    let (_directory, catalog) = catalog_with_vectors();
    let view = catalog.pin().unwrap();
    let live = Scanner::materialize_all(&view).unwrap();
    let is_null = Scanner::scan(
        &view,
        ScanOptions {
            predicate: Predicate::IsNull { column: 2 },
            ..ScanOptions::default()
        },
    )
    .unwrap();
    let is_not_null = Scanner::scan(
        &view,
        ScanOptions {
            predicate: Predicate::IsNotNull { column: 2 },
            ..ScanOptions::default()
        },
    )
    .unwrap();
    let mut union: Vec<u64> = is_null
        .rows
        .iter()
        .chain(is_not_null.rows.iter())
        .map(|row| row.row_id)
        .collect();
    union.sort_unstable();
    let expected: Vec<u64> = live.iter().map(|row| row.row_id).collect();
    assert_eq!(union, expected);
    assert!(is_null.rows.iter().all(|row| live
        .iter()
        .any(|live_row| live_row.row_id == row.row_id && live_row.values[2] == Value::Null)));
}
