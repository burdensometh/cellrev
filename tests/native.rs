use cellrev::{
    Catalog, Column, CompactOptions, Compactor, CompareOp, DataType, DeltaBuilder, FaultPoint,
    LegacyV1, Predicate, Row, ScanOptions, Scanner, Schema, Segment, SegmentBuilder, SegmentFormat,
    UpgradeFaultPoint, UpgradeOptions, UpgradeState, Upgrader, Value, Verifier,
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

fn legacy_catalog_with_vectors() -> (PathBuf, Catalog) {
    let directory = temp("legacy-upgrade");
    let segment = base();
    let legacy_path = directory.join("legacy-base.crs");
    LegacyV1::write(&segment, &legacy_path).unwrap();
    let catalog = Catalog::create(&directory, &legacy_path).unwrap();
    let first = DeltaBuilder::new(&segment, 1, "upgrade-u1")
        .unwrap()
        .update_named(0, "score", Value::Int64(25))
        .unwrap()
        .update_named(1, "note", Value::Utf8("new".into()))
        .unwrap()
        .build()
        .unwrap();
    let first_path = directory.join("legacy-one.crd");
    first.write(&first_path).unwrap();
    catalog.append_vector(&first_path, Some(1)).unwrap();
    let second = DeltaBuilder::new(&segment, 2, "upgrade-d2")
        .unwrap()
        .delete(2)
        .unwrap()
        .build()
        .unwrap();
    let second_path = directory.join("legacy-two.crd");
    second.write(&second_path).unwrap();
    catalog.append_vector(&second_path, Some(2)).unwrap();
    (directory, catalog)
}

fn upgrade_options(output: &PathBuf) -> UpgradeOptions {
    let mut options = UpgradeOptions::new(output);
    options.expected_revision = Some(3);
    options
}

#[test]
fn upgrade_plan_marks_pending_for_legacy_catalog() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let output = directory.join("legacy-v2.crs");
    let plan = Upgrader::plan(&catalog, &output).unwrap();
    assert_eq!(plan.source_revision, 3);
    assert_eq!(plan.source_format, SegmentFormat::LegacyV1);
    assert_eq!(plan.source_row_count, 4);
    assert_eq!(plan.source_live_rows, 3);
    assert_eq!(plan.source_vectors, 2);
    assert_eq!(plan.source_max_generation, 2);
    assert_eq!(plan.replacement_revision, 4);
    assert_eq!(plan.state, UpgradeState::Pending);
    assert!(!plan.already_upgraded);
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    drop(directory);
}

#[test]
fn upgrade_migrates_legacy_base_and_preserves_visible_deltas() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let legacy_view = catalog.pin().unwrap();
    assert_eq!(legacy_view.segment().format(), SegmentFormat::LegacyV1);
    let before = Scanner::materialize_all(&legacy_view).unwrap();
    let output = directory.join("legacy-v2.crs");
    let result = Upgrader::upgrade(&catalog, upgrade_options(&output)).unwrap();
    assert_eq!(result.previous_revision, 3);
    assert_eq!(result.new_revision, 4);
    assert_eq!(result.source_format, SegmentFormat::LegacyV1);
    assert_eq!(result.replacement_format, SegmentFormat::NativeV2);
    assert_eq!(result.compacted_through, 2);
    assert!(result.verification.snapshot_equal);
    assert_eq!(
        result.verification.source_checksum,
        result.verification.replacement_checksum
    );

    let upgraded = catalog.pin().unwrap();
    assert_eq!(upgraded.segment().format(), SegmentFormat::NativeV2);
    assert_eq!(
        upgraded.segment().segment_id(),
        legacy_view.segment().segment_id()
    );
    assert_eq!(upgraded.segment().schema(), legacy_view.segment().schema());
    assert_eq!(Scanner::materialize_all(&upgraded).unwrap(), before);
    assert!(upgraded.vectors().is_empty());
    // stable row ids and nulls survive
    let rows = Scanner::materialize_all(&upgraded).unwrap();
    assert_eq!(
        rows.iter().map(|row| row.row_id).collect::<Vec<_>>(),
        vec![0, 1, 3]
    );
    assert!(rows[0].values[2].is_null());
    assert_eq!(rows[0].values[1], Value::Int64(25));
    assert_eq!(rows[1].values[2], Value::Utf8("new".into()));
    // old readers that pinned the legacy manifest still see the legacy view
    assert_eq!(Scanner::materialize_all(&legacy_view).unwrap(), before);
    // the scalar and pruned scanners agree before and after
    Verifier::compare_materialization(&upgraded).unwrap();
    let report = Verifier::verify_catalog(&catalog, true);
    assert!(report.is_valid(), "{:?}", report.issues);
    drop(directory);
}

#[test]
fn upgrade_retry_after_each_fault_is_single_valid_replacement() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let output = directory.join("legacy-v2.crs");
    let before = Scanner::materialize_all(&catalog.pin().unwrap()).unwrap();

    for fault in [
        UpgradeFaultPoint::BeforeReplacementWrite,
        UpgradeFaultPoint::AfterReplacementWrite,
        UpgradeFaultPoint::AfterManifestWrite,
    ] {
        let mut options = upgrade_options(&output);
        options.fault_point = fault;
        assert!(Upgrader::upgrade(&catalog, options).is_err(), "{fault:?}");
        // CURRENT never moved on an interrupted upgrade
        assert_eq!(catalog.current_manifest().unwrap().revision, 3);
        let view = catalog.pin().unwrap();
        assert_eq!(view.segment().format(), SegmentFormat::LegacyV1);
        assert_eq!(Scanner::materialize_all(&view).unwrap(), before);
    }

    let result = Upgrader::upgrade(&catalog, upgrade_options(&output)).unwrap();
    assert_eq!(result.new_revision, 4);
    assert_eq!(result.verification.snapshot_equal, true);
    assert_eq!(
        Scanner::materialize_all(&catalog.pin().unwrap()).unwrap(),
        before
    );

    // Exactly one v2 replacement file and one manifest for revision 4 exist.
    let replacements = fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".crs"))
        .filter(|entry| {
            let path = entry.path();
            matches!(
                Segment::open(&path).map(|s| s.format()),
                Ok(SegmentFormat::NativeV2)
            )
        })
        .count();
    assert_eq!(replacements, 1);
    let mut revision_four = 0;
    for entry in fs::read_dir(&directory).unwrap().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("manifest-") && name.ends_with(".crm") {
            let number: u64 = name
                .trim_start_matches("manifest-")
                .trim_end_matches(".crm")
                .parse()
                .unwrap();
            if number == 4 {
                revision_four += 1;
            }
        }
    }
    assert_eq!(revision_four, 1);
    drop(directory);
}

#[test]
fn upgrade_after_publish_is_idempotent_and_rollback_restores_legacy_current() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let output = directory.join("legacy-v2.crs");
    let original_current = fs::read(directory.join("CURRENT")).unwrap();
    let before = Scanner::materialize_all(&catalog.pin().unwrap()).unwrap();

    let mut options = upgrade_options(&output);
    options.fault_point = UpgradeFaultPoint::AfterPublish;
    assert!(Upgrader::upgrade(&catalog, options).is_err());
    assert_eq!(catalog.current_manifest().unwrap().revision, 4);

    // Retrying after the commit point resolves to the already-published view.
    let retried = Upgrader::upgrade(&catalog, upgrade_options(&output)).unwrap();
    assert!(retried.idempotent);
    assert_eq!(retried.new_revision, 4);
    assert_eq!(retried.previous_revision, 3);
    assert_eq!(
        Scanner::materialize_all(&catalog.pin().unwrap()).unwrap(),
        before
    );

    // Rollback rewrites CURRENT to the byte-identical original pointer.
    let rolled = Upgrader::rollback(&catalog, None).unwrap();
    assert_eq!(rolled.restored_revision, 3);
    assert_eq!(rolled.current_revision, 3);
    assert_eq!(
        fs::read(directory.join("CURRENT")).unwrap(),
        original_current
    );
    let restored = catalog.pin().unwrap();
    assert_eq!(restored.segment().format(), SegmentFormat::LegacyV1);
    assert_eq!(Scanner::materialize_all(&restored).unwrap(), before);
    drop(directory);
}

#[test]
fn upgrade_rejects_overwriting_the_legacy_source() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let legacy_path = directory.join("legacy-base.crs");
    let options = upgrade_options(&legacy_path);
    assert!(Upgrader::upgrade(&catalog, options).is_err());
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert_eq!(
        Segment::open(&legacy_path).unwrap().format(),
        SegmentFormat::LegacyV1
    );
    drop(directory);
}

#[test]
fn upgrade_plan_tracks_staged_state_after_interruption() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let output = directory.join("legacy-v2.crs");
    let mut options = upgrade_options(&output);
    options.fault_point = UpgradeFaultPoint::AfterManifestWrite;
    assert!(Upgrader::upgrade(&catalog, options).is_err());
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    let plan = Upgrader::plan(&catalog, &output).unwrap();
    assert_eq!(plan.state, UpgradeState::ManifestStaged);
    assert!(plan.replacement_staged);
    assert!(plan.manifest_staged);
    drop(directory);
}

#[test]
fn upgrade_refuses_second_replacement_at_a_different_path() {
    let (directory, catalog) = legacy_catalog_with_vectors();
    let output = directory.join("legacy-v2.crs");
    let mut options = upgrade_options(&output);
    options.fault_point = UpgradeFaultPoint::AfterReplacementWrite;
    assert!(Upgrader::upgrade(&catalog, options).is_err());
    // A retry at a different path must not create a second valid replacement.
    let other = directory.join("legacy-v2-alt.crs");
    let mut retry = upgrade_options(&other);
    retry.expected_revision = Some(3);
    assert!(Upgrader::upgrade(&catalog, retry).is_err());
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert!(!other.exists());
    // Resuming at the recorded path completes the upgrade.
    let result = Upgrader::upgrade(&catalog, upgrade_options(&output)).unwrap();
    assert_eq!(result.new_revision, 4);
    drop(directory);
}
