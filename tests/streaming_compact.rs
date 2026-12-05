use cellrev::{
    Catalog, CellRevError, Column, CompactOptions, Compactor, DataType, DeltaBuilder, FaultPoint,
    MemoryBudget, Row, Schema, Segment, SegmentBuilder, SegmentFormat, SegmentInspector,
    SlowInterpreter, StagedRecovery, StreamingSegmentWriter, Value,
};
use cellrev::scan::Scanner;
use std::fs;
use std::path::{Path, PathBuf};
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

/// Wide schema: several nullable utf8 and integer columns so a single row is
/// genuinely heavy, matching the "wide segment" the budget is meant to bound.
fn wide_schema(columns: usize) -> Schema {
    let mut defs = vec![Column::new("key", DataType::Utf8, false)];
    for index in 0..columns {
        defs.push(Column::new(
            format!("text_{index}"),
            DataType::Utf8,
            true,
        ));
        defs.push(Column::new(format!("num_{index}"), DataType::Int64, true));
    }
    defs.push(Column::new("live", DataType::Bool, false));
    Schema::new(defs).unwrap()
}

fn wide_row(schema: &Schema, row_id: u64) -> Row {
    let mut values = vec![Value::Utf8(format!("key-{row_id:08}"))];
    let column_count = schema.len();
    for column in 1..column_count - 1 {
        if column % 2 == 1 {
            // Distinct, fairly large UTF-8 payloads per row and column.
            values.push(Value::Utf8(format!(
                "payload-{column:03}-{row_id:08}-{}",
                "x".repeat(24)
            )));
        } else if row_id % 7 == 0 {
            values.push(Value::Null);
        } else {
            values.push(Value::Int64(row_id as i64 * 1000 + column as i64));
        }
    }
    values.push(Value::Bool(row_id % 3 != 0));
    Row::new(row_id, values)
}

fn build_catalog(
    directory: &Path,
    row_count: u64,
    wide_columns: usize,
    page_size: u32,
    generations: u64,
) -> (Catalog, Schema) {
    let schema = wide_schema(wide_columns);
    let rows = (0..row_count)
        .map(|row_id| wide_row(&schema, row_id))
        .collect::<Vec<_>>();
    let segment = SegmentBuilder::new("wide-seg", schema.clone())
        .page_size(page_size)
        .extend(rows)
        .build()
        .unwrap();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(directory, &base_path).unwrap();
    for generation in 1..=generations {
        let mut builder =
            DeltaBuilder::new(&segment, generation, format!("gen-{generation}")).unwrap();
        let target = (generation * 3) % row_count;
        builder = builder
            .update(
                target,
                1,
                Value::Utf8(format!("updated-at-generation-{generation}")),
            )
            .unwrap();
        let delete_target = (generation * 5 + 1) % row_count;
        if delete_target != target {
            builder = builder.delete(delete_target).unwrap();
        }
        let vector = builder.build().unwrap();
        let vector_path = directory.join(format!("delta-{generation}.crd"));
        vector.write(&vector_path).unwrap();
        catalog
            .append_vector(&vector_path, Some(1 + generation - 1))
            .unwrap();
    }
    (catalog, schema)
}

#[test]
fn streaming_compaction_matches_slow_interpreter_value_by_value() {
    let directory = temp("streaming-correct");
    let (catalog, _schema) = build_catalog(&directory, 400, 6, 32, 4);
    let before = catalog.pin().unwrap();
    let expected = SlowInterpreter::materialize(&before).unwrap();

    let output = directory.join("compacted.crs");
    let result = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(64 * 1024),
    )
    .unwrap();
    assert!(result.pages_flushed > 1, "small budget must force batching");
    assert!(result.peak_buffered_bytes <= 64 * 1024);

    let replacement = Segment::open(&output).unwrap();
    assert_eq!(replacement.format(), SegmentFormat::NativeV3);
    let after = catalog.pin().unwrap();
    let actual = SlowInterpreter::materialize(&after).unwrap();
    assert_eq!(actual, expected);
    // The scanner and the persisted replacement itself must agree too.
    assert_eq!(Scanner::materialize_all(&after).unwrap(), expected);
    assert_eq!(
        replacement.rows().iter().map(|row| row.row_id).collect::<Vec<_>>(),
        expected.iter().map(|row| row.row_id).collect::<Vec<_>>()
    );
    // Old pinned view still reads the original base segment untouched.
    assert_eq!(SlowInterpreter::materialize(&before).unwrap(), expected);
    assert_eq!(before.segment().format(), SegmentFormat::NativeV2);
    assert!(before.segment().source_path().unwrap().ends_with("base.crs"));
}

#[test]
fn wide_table_peak_memory_stays_inside_the_budget() {
    let directory = temp("streaming-budget");
    let (catalog, _schema) = build_catalog(&directory, 1_000, 10, 64, 3);
    let budget = 128 * 1024usize;
    let output = directory.join("compacted.crs");
    let result = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(budget),
    )
    .unwrap();
    assert!(result.peak_buffered_bytes <= budget);
    assert!(result.memory_budget_bytes == budget);
    assert!(result.frames_written >= 4);
    // A second compaction of the already-v3 segment stays bounded as well.
    let second_output = directory.join("compacted-again.crs");
    let second = Compactor::compact(
        &catalog,
        CompactOptions::new(&second_output).memory_budget(budget),
    )
    .unwrap();
    assert!(second.peak_buffered_bytes <= budget);
    let first = Segment::open(&output).unwrap();
    let again = Segment::open(&second_output).unwrap();
    assert_eq!(first.rows(), again.rows());
    assert_eq!(first.pages(), again.pages());
}

#[test]
fn compacted_bytes_are_deterministic_across_runs() {
    let left_dir = temp("streaming-det-left");
    let right_dir = temp("streaming-det-right");
    let (left, _) = build_catalog(&left_dir, 300, 5, 24, 3);
    let (right, _) = build_catalog(&right_dir, 300, 5, 24, 3);
    let left_out = left_dir.join("out.crs");
    let right_out = right_dir.join("out.crs");
    Compactor::compact(
        &left,
        CompactOptions::new(&left_out).memory_budget(40_000),
    )
    .unwrap();
    Compactor::compact(
        &right,
        CompactOptions::new(&right_out).memory_budget(40_000),
    )
    .unwrap();
    assert_eq!(fs::read(&left_out).unwrap(), fs::read(&right_out).unwrap());
}

#[test]
fn row_ids_delete_dominance_and_dictionaries_survive_batching() {
    let directory = temp("streaming-semantics");
    let (catalog, schema) = build_catalog(&directory, 250, 4, 16, 5);
    let output = directory.join("compacted.crs");
    let result = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(30_000),
    )
    .unwrap();
    let view = catalog.pin().unwrap();
    let rows = Scanner::materialize_all(&view).unwrap();

    // Row ids keep their stable base values and stay strictly increasing.
    let ids: Vec<u64> = rows.iter().map(|row| row.row_id).collect();
    let mut sorted_ids = ids.clone();
    sorted_ids.sort_unstable();
    assert_eq!(ids, sorted_ids);
    assert_eq!(rows.len(), result.output_rows);

    // Every utf8 column's dictionary is canonical and covers every live value.
    let segment = Segment::open(&output).unwrap();
    for (column_index, column) in schema.columns().iter().enumerate() {
        if column.data_type != DataType::Utf8 {
            assert!(segment.dictionaries()[column_index].is_empty());
            continue;
        }
        let dictionary = &segment.dictionaries()[column_index];
        let mut canonical = dictionary.clone();
        canonical.sort();
        canonical.dedup();
        assert_eq!(*dictionary, canonical);
        for row in &rows {
            if let Value::Utf8(text) = &row.values[column_index] {
                assert!(dictionary.contains(text));
            }
        }
    }
    // Deleted rows are absent: derive the expected set through the slow path.
    let slow = SlowInterpreter::materialize(&catalog.pin().unwrap()).unwrap();
    assert_eq!(slow.len(), rows.len());
}

#[test]
fn mid_write_crash_leaves_unreadable_half_segment_and_recovery_cleans_it() {
    let directory = temp("streaming-crash-mid");
    let (catalog, _schema) = build_catalog(&directory, 300, 6, 32, 2);
    let output = directory.join("staged.crs");
    let mut options = CompactOptions::new(&output).memory_budget(50_000);
    options.fault_point = FaultPoint::DuringSegmentWrite;
    let error = Compactor::compact(&catalog, options).unwrap_err();
    assert!(matches!(error, CellRevError::InjectedFailure(_)));

    // The manifest never moved and the final path was never created.
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert!(!output.exists());

    let staged = Compactor::list_staged(&catalog).unwrap();
    assert_eq!(staged.len(), 1);
    assert!(!staged[0].segment_complete);
    let partial = staged[0].partial_path.clone();
    assert!(partial.exists());
    // A half-written segment must never open as a finished segment.
    assert!(matches!(
        Segment::open(&partial),
        Err(CellRevError::IncompleteSegment(_))
    ));
    let inspection = SegmentInspector::inspect(&partial).unwrap();
    assert!(!inspection.is_structurally_valid());

    // Recovery discards the unusable artifacts; a retry then succeeds.
    let outcomes = Compactor::recover_pending(&catalog).unwrap();
    assert_eq!(outcomes.len(), 1);
    assert!(matches!(outcomes[0], StagedRecovery::Discarded { .. }));
    assert!(Compactor::list_staged(&catalog).unwrap().is_empty());
    let retry = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(50_000),
    )
    .unwrap();
    assert_eq!(retry.previous_revision, 3);
    assert!(output.exists());
    assert!(Segment::open(&output).is_ok());
}

#[test]
fn crash_after_durable_segment_recovers_by_publishing() {
    let directory = temp("streaming-crash-late");
    let (catalog, _schema) = build_catalog(&directory, 300, 6, 32, 2);
    let expected = SlowInterpreter::materialize(&catalog.pin().unwrap()).unwrap();
    let output = directory.join("staged.crs");
    let mut options = CompactOptions::new(&output).memory_budget(50_000);
    options.fault_point = FaultPoint::AfterSegmentWriteBeforePublish;
    let error = Compactor::compact(&catalog, options).unwrap_err();
    assert!(matches!(error, CellRevError::InjectedFailure(_)));
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    // The complete replacement is already at its final path; the staging
    // directory still holds the durable marker.
    assert!(output.exists());
    assert!(Segment::open(&output).is_ok());
    let staged = Compactor::list_staged(&catalog).unwrap();
    assert_eq!(staged.len(), 1);
    assert!(staged[0].segment_complete);

    let outcomes = Compactor::recover_pending(&catalog).unwrap();
    assert_eq!(outcomes.len(), 1);
    match &outcomes[0] {
        StagedRecovery::Published { revision, .. } => assert_eq!(*revision, 4),
        other => panic!("expected publication, got {other:?}"),
    }
    assert!(Compactor::list_staged(&catalog).unwrap().is_empty());
    let view = catalog.pin().unwrap();
    assert_eq!(view.revision(), 4);
    assert!(view.vectors().is_empty());
    assert_eq!(SlowInterpreter::materialize(&view).unwrap(), expected);
}

#[test]
fn abandon_removes_every_staging_artifact_without_publishing() {
    let directory = temp("streaming-abandon");
    let (catalog, _schema) = build_catalog(&directory, 200, 4, 32, 2);
    let output = directory.join("staged.crs");
    let mut options = CompactOptions::new(&output).memory_budget(40_000);
    options.fault_point = FaultPoint::DuringSegmentWrite;
    assert!(Compactor::compact(&catalog, options).is_err());
    let tokens = Compactor::abandon_staged(&catalog).unwrap();
    assert_eq!(tokens.len(), 1);
    assert!(Compactor::list_staged(&catalog).unwrap().is_empty());
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert!(!directory.join(".staging").exists());
}

#[test]
fn stale_completed_stage_is_discarded_when_catalog_moved_on() {
    let directory = temp("streaming-stale");
    let (catalog, segment) = {
        let schema = wide_schema(3);
        let rows = (0..120).map(|id| wide_row(&schema, id)).collect::<Vec<_>>();
        let segment = SegmentBuilder::new("wide-seg", schema)
            .page_size(32)
            .extend(rows)
            .build()
            .unwrap();
        let base_path = directory.join("base.crs");
        segment.write(&base_path).unwrap();
        let catalog = Catalog::create(&directory, &base_path).unwrap();
        (catalog, segment)
    };
    // First compaction completes but we simulate a crash before the swap.
    let first_output = directory.join("first.crs");
    let mut options = CompactOptions::new(&first_output).memory_budget(40_000);
    options.fault_point = FaultPoint::AfterSegmentWriteBeforePublish;
    assert!(Compactor::compact(&catalog, options).is_err());

    // A new delta generation lands, advancing the catalog past the pinned rev.
    let vector = DeltaBuilder::new(&segment, 1, "late")
        .unwrap()
        .update(0, 1, Value::Utf8("later-still".into()))
        .unwrap()
        .build()
        .unwrap();
    let vector_path = directory.join("late.crd");
    vector.write(&vector_path).unwrap();
    catalog.append_vector(&vector_path, Some(1)).unwrap();
    assert_eq!(catalog.current_manifest().unwrap().revision, 2);

    let outcomes = Compactor::recover_pending(&catalog).unwrap();
    assert!(matches!(
        outcomes[0],
        StagedRecovery::Discarded { .. }
    ));
    assert!(!first_output.exists());
    assert!(Compactor::list_staged(&catalog).unwrap().is_empty());
}

#[test]
fn single_row_wider_than_budget_is_rejected_not_silently_buffered() {
    let directory = temp("streaming-oversized");
    let (catalog, _schema) = build_catalog(&directory, 50, 4, 16, 1);
    let output = directory.join("out.crs");
    let tiny = 64usize;
    let error = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(tiny),
    )
    .unwrap_err();
    assert!(matches!(error, CellRevError::BudgetExceeded(_)));
    // No finished replacement was published and staging is left for recovery.
    assert_eq!(catalog.current_manifest().unwrap().revision, 2);
    assert!(Compactor::abandon_staged(&catalog).unwrap().len() == 1);
}

#[test]
fn streaming_writer_round_trips_through_open_and_inspector() {
    let directory = temp("streaming-writer-unit");
    let schema = wide_schema(2);
    let path = directory.join("direct.crs");
    let budget = MemoryBudget::new(8_000).unwrap();
    let mut writer = StreamingSegmentWriter::new(
        &path,
        "direct-seg",
        schema.clone(),
        8,
        budget,
    )
    .unwrap();
    for id in 0..60u64 {
        writer.push_row(wide_row(&schema, id)).unwrap();
    }
    let finish = writer.finish().unwrap();
    assert!(finish.peak_buffered <= 8_000);
    assert!(finish.frames >= 3);

    let segment = Segment::open(&path).unwrap();
    assert_eq!(segment.format(), SegmentFormat::NativeV3);
    assert_eq!(segment.row_count(), 60);
    let expected: Vec<Row> = (0..60).map(|id| wide_row(&schema, id)).collect();
    assert_eq!(segment.rows(), expected);
    assert_eq!(
        segment.pages().iter().map(|page| page.row_count).sum::<u32>(),
        60
    );
    let inspection = SegmentInspector::inspect(&path).unwrap();
    assert!(inspection.is_structurally_valid());
    assert!(inspection.all_checksums_valid());
    assert!(inspection.section("footer").is_some());
    assert!(inspection.section("trailer").is_some());

    // Truncating the file removes the completion marker and must fail closed.
    let bytes = fs::read(&path).unwrap();
    let truncated = directory.join("truncated.crs");
    fs::write(&truncated, &bytes[..bytes.len() - 5]).unwrap();
    assert!(matches!(
        Segment::open(&truncated),
        Err(CellRevError::IncompleteSegment(_))
    ));
}

#[test]
fn zero_live_rows_compacts_to_completed_empty_segment() {
    let directory = temp("streaming-empty");
    let schema = Schema::new(vec![
        Column::new("key", DataType::Utf8, false),
        Column::new("n", DataType::Int64, false),
    ])
    .unwrap();
    let rows = vec![
        Row::new(0, vec![Value::Utf8("a".into()), Value::Int64(1)]),
        Row::new(1, vec![Value::Utf8("b".into()), Value::Int64(2)]),
    ];
    let segment = SegmentBuilder::new("emptyish", schema)
        .page_size(8)
        .extend(rows)
        .build()
        .unwrap();
    let base_path = directory.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&directory, &base_path).unwrap();
    let deletes = DeltaBuilder::new(&segment, 1, "wipe")
        .unwrap()
        .delete(0)
        .unwrap()
        .delete(1)
        .unwrap()
        .build()
        .unwrap();
    let delete_path = directory.join("wipe.crd");
    deletes.write(&delete_path).unwrap();
    catalog.append_vector(&delete_path, Some(1)).unwrap();

    let output = directory.join("empty.crs");
    let result = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(4_096),
    )
    .unwrap();
    assert_eq!(result.output_rows, 0);
    let replacement = Segment::open(&output).unwrap();
    assert_eq!(replacement.row_count(), 0);
    assert!(replacement.pages().is_empty());
    assert_eq!(Scanner::materialize_all(&catalog.pin().unwrap()).unwrap(), vec![]);
}

#[test]
fn pruning_and_delta_index_stay_correct_when_frames_split_pages() {
    use cellrev::scan::{CompareOp, Predicate, ScanOptions};
    use cellrev::DeltaIndex;

    let directory = temp("streaming-split-pages");
    let (catalog, _schema) = build_catalog(&directory, 500, 5, 64, 4);
    let before = catalog.pin().unwrap();
    let output = directory.join("split.crs");
    // A budget far smaller than one 64-row page forces frames to split
    // mid-page, so persisted pages no longer line up with index * page_size.
    let result = Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(20_000),
    )
    .unwrap();
    assert!(result.frames_written > 10);
    let replacement = Segment::open(&output).unwrap();
    assert!(
        replacement.pages().iter().any(|page| page.row_count < 64),
        "budget splitting should produce sub-page frames"
    );
    let after = catalog.pin().unwrap();

    // Every predicate must return identical rows with and without pruning.
    let predicates = vec![
        Predicate::compare(2, CompareOp::Ge, Value::Int64(5_000)),
        Predicate::compare(2, CompareOp::Lt, Value::Int64(-100)),
        Predicate::IsNull { column: 2 },
        Predicate::IsNotNull { column: 1 },
        Predicate::compare(0, CompareOp::Eq, Value::Utf8("key-00000001".into())),
    ];
    for predicate in predicates {
        let pruned = Scanner::scan(
            &after,
            ScanOptions {
                predicate: predicate.clone(),
                ..ScanOptions::default()
            },
        )
        .unwrap();
        let unpruned = Scanner::scan(
            &after,
            ScanOptions {
                predicate,
                enable_pruning: false,
                ..ScanOptions::default()
            },
        )
        .unwrap();
        assert_eq!(pruned.rows, unpruned.rows);
    }

    // The delta index maps touched rows onto the *persisted* pages.
    if !after.vectors().is_empty() {
        let index = DeltaIndex::build(after.segment(), after.vectors()).unwrap();
        for vector in after.vectors() {
            for row_id in vector.updates().keys().chain(vector.deletes().iter()) {
                let page_index = after.segment().page_for_row(*row_id).unwrap();
                let summary = index.page(page_index).unwrap();
                assert!(
                    summary.touched_rows.contains(row_id),
                    "delta index lost row {row_id} on split page {page_index}"
                );
            }
        }
    }

    // Full materialization still matches the pre-compaction pinned view.
    assert_eq!(
        Scanner::materialize_all(&after).unwrap(),
        SlowInterpreter::materialize(&before).unwrap()
    );
}

#[test]
fn different_budgets_produce_equivalent_segments_even_when_frames_differ() {
    let tiny_dir = temp("streaming-budget-tiny");
    let big_dir = temp("streaming-budget-big");
    let (tiny, _) = build_catalog(&tiny_dir, 400, 6, 64, 3);
    let (big, _) = build_catalog(&big_dir, 400, 6, 64, 3);
    let tiny_out = tiny_dir.join("out.crs");
    let big_out = big_dir.join("out.crs");
    let tiny_result = Compactor::compact(
        &tiny,
        CompactOptions::new(&tiny_out).memory_budget(16_000),
    )
    .unwrap();
    let big_result = Compactor::compact(
        &big,
        CompactOptions::new(&big_out).memory_budget(4_000_000),
    )
    .unwrap();
    assert!(tiny_result.frames_written > big_result.frames_written);
    let tiny_segment = Segment::open(&tiny_out).unwrap();
    let big_segment = Segment::open(&big_out).unwrap();
    // Row values, stable row ids and dictionaries are identical; only the
    // frame placement (and therefore page boundaries) driven by the budget
    // differs.
    assert_eq!(tiny_segment.rows(), big_segment.rows());
    assert_eq!(tiny_segment.dictionaries(), big_segment.dictionaries());
    assert_eq!(tiny_segment.page_size(), big_segment.page_size());
    // Every persisted page still describes exactly the rows it contains.
    for segment in [&tiny_segment, &big_segment] {
        for (index, page) in segment.pages().iter().enumerate() {
            let range = segment.row_range_for_page(index).unwrap();
            let covered = &segment.rows()[range];
            assert_eq!(covered.len(), page.row_count as usize);
            assert_eq!(covered.first().unwrap().row_id, page.first_ordinal);
            assert_eq!(covered.last().unwrap().row_id, page.last_ordinal);
        }
    }
    // Pruning decisions over differently-framed segments return the same rows.
    use cellrev::scan::{CompareOp, Predicate, ScanOptions};
    let predicate = Predicate::compare(2, CompareOp::Ge, Value::Int64(10_000));
    let tiny_rows = Scanner::scan(
        &tiny.pin().unwrap(),
        ScanOptions {
            predicate: predicate.clone(),
            ..ScanOptions::default()
        },
    )
    .unwrap()
    .rows;
    let big_rows = Scanner::scan(
        &big.pin().unwrap(),
        ScanOptions {
            predicate,
            ..ScanOptions::default()
        },
    )
    .unwrap()
    .rows;
    assert_eq!(tiny_rows, big_rows);
}

#[test]
fn corrupted_frames_and_tampered_trailer_are_rejected_not_silently_read() {
    let directory = temp("streaming-corrupt");
    let schema = wide_schema(2);
    let good_path = directory.join("good.crs");
    let budget = MemoryBudget::new(8_000).unwrap();
    let mut writer = StreamingSegmentWriter::new(&good_path, "corrupt-seg", schema.clone(), 8, budget)
        .unwrap();
    for id in 0..40u64 {
        writer.push_row(wide_row(&schema, id)).unwrap();
    }
    writer.finish().unwrap();
    let original = fs::read(&good_path).unwrap();

    // Flip a byte inside a page frame (well past the 6-byte header, before the
    // final 30-byte trailer): the frame checksum must catch it.
    let mut damaged = original.clone();
    let target = damaged.len() / 2;
    damaged[target] ^= 0xFF;
    let damaged_path = directory.join("dammed-frame.crs");
    fs::write(&damaged_path, &damaged).unwrap();
    assert!(matches!(
        Segment::open(&damaged_path),
        Err(CellRevError::ChecksumMismatch { .. })
    ));

    // Tamper with the trailer itself: its own checksum fails -> incomplete.
    let mut tampered = original.clone();
    let last = tampered.len() - 1;
    tampered[last] ^= 0x01;
    let tampered_path = directory.join("tampered-trailer.crs");
    fs::write(&tampered_path, &tampered).unwrap();
    assert!(matches!(
        Segment::open(&tampered_path),
        Err(CellRevError::IncompleteSegment(_))
    ));

    // A file that stops right after the header is unfinished, not empty-valid.
    let header_only = directory.join("header-only.crs");
    fs::write(&header_only, &original[..6]).unwrap();
    assert!(matches!(
        Segment::open(&header_only),
        Err(CellRevError::IncompleteSegment(_))
    ));

    // The original remains fully readable and value-correct.
    let segment = Segment::open(&good_path).unwrap();
    let expected: Vec<Row> = (0..40).map(|id| wide_row(&schema, id)).collect();
    assert_eq!(segment.rows(), expected);
}

#[test]
fn retained_peak_is_flat_as_row_count_grows() {
    // The same budget over 200 and 4_000 wide rows must report comparable
    // retained peaks: the writer's held state is bounded by the budget, not
    // the row count. The encoder now streams frames, so no full-payload
    // scratch buffer scales with the batch either.
    let budget = 64 * 1024usize;
    let mut peaks = Vec::new();
    for rows in [200u64, 1_000, 4_000] {
        let directory = temp("streaming-flat-peak");
        let (catalog, _) = build_catalog(&directory, rows, 8, 128, 2);
        let output = directory.join("out.crs");
        let result = Compactor::compact(
            &catalog,
            CompactOptions::new(&output).memory_budget(budget),
        )
        .unwrap();
        assert!(result.peak_buffered_bytes <= budget);
        peaks.push(result.peak_buffered_bytes);
    }
    // A 20x row increase must not multiply retained memory; the peak may grow
    // only up to one additional row's width beyond the smallest case.
    let smallest = peaks[0];
    let largest = peaks[2];
    assert!(
        largest <= smallest + 8 * 1024,
        "peak grew with row count: {peaks:?}"
    );
}

#[test]
fn legacy_v1_input_compacts_to_native_v3_value_identically() {
    use cellrev::LegacyV1;
    let directory = temp("streaming-legacy");
    let schema = Schema::new(vec![
        Column::new("key", DataType::Utf8, false),
        Column::new("n", DataType::Int64, false),
        Column::new("note", DataType::Utf8, true),
    ])
    .unwrap();
    let rows = vec![
        Row::new(
            0,
            vec![
                Value::Utf8("a".into()),
                Value::Int64(1),
                Value::Null,
            ],
        ),
        Row::new(
            1,
            vec![
                Value::Utf8("b".into()),
                Value::Int64(2),
                Value::Utf8("old".into()),
            ],
        ),
        Row::new(
            2,
            vec![
                Value::Utf8("c".into()),
                Value::Int64(3),
                Value::Utf8("keep".into()),
            ],
        ),
    ];
    let segment = SegmentBuilder::new("legacy-lineage", schema)
        .page_size(2)
        .extend(rows)
        .build()
        .unwrap();
    let legacy_path = directory.join("legacy.crs");
    LegacyV1::write(&segment, &legacy_path).unwrap();
    assert_eq!(Segment::open(&legacy_path).unwrap().format(), SegmentFormat::LegacyV1);
    let catalog = Catalog::create(&directory, &legacy_path).unwrap();
    let before = catalog.pin().unwrap();
    let expected = SlowInterpreter::materialize(&before).unwrap();

    let output = directory.join("modern.crs");
    Compactor::compact(
        &catalog,
        CompactOptions::new(&output).memory_budget(2_048),
    )
    .unwrap();
    let replacement = Segment::open(&output).unwrap();
    assert_eq!(replacement.format(), SegmentFormat::NativeV3);
    assert_eq!(replacement.rows(), expected);
    assert_eq!(replacement.segment_id(), "legacy-lineage");
    // Old pinned view remains on the v1 file.
    assert_eq!(before.segment().format(), SegmentFormat::LegacyV1);
}

#[test]
fn repeated_compaction_keeps_every_pinned_revision_readable() {
    use cellrev::CatalogAuditor;
    let directory = temp("streaming-lineage");
    let (catalog, _) = build_catalog(&directory, 300, 4, 32, 2);
    let v3 = catalog.pin().unwrap();
    let expected = SlowInterpreter::materialize(&v3).unwrap();

    let first = directory.join("c1.crs");
    Compactor::compact(
        &catalog,
        CompactOptions::new(&first).memory_budget(30_000),
    )
    .unwrap();
    let v4 = catalog.pin().unwrap();

    // A new delta lands on the compacted v3 base, then compaction runs again.
    let base = v4.segment();
    let vector = DeltaBuilder::new(base, 3, "post-compact")
        .unwrap()
        .update(0, 1, Value::Utf8("after-first-compaction".into()))
        .unwrap()
        .build()
        .unwrap();
    let vector_path = directory.join("post.crd");
    vector.write(&vector_path).unwrap();
    catalog.append_vector(&vector_path, Some(4)).unwrap();
    let v5 = catalog.pin().unwrap();

    let second = directory.join("c2.crs");
    let result = Compactor::compact(
        &catalog,
        CompactOptions::new(&second).memory_budget(30_000),
    )
    .unwrap();
    assert_eq!(result.previous_revision, 5);

    // Every pinned revision still opens and materializes consistently.
    assert_eq!(SlowInterpreter::materialize(&v3).unwrap(), expected);
    assert_eq!(SlowInterpreter::materialize(&v4).unwrap(), expected);
    let latest = catalog.pin().unwrap();
    assert_eq!(latest.revision(), 6);
    assert!(latest.vectors().is_empty());
    // The post-compaction update is present in the newest materialization.
    let rows = Scanner::materialize_all(&latest).unwrap();
    assert_eq!(rows[0].values[1], Value::Utf8("after-first-compaction".into()));

    // The catalog auditor sees a clean revision chain with no missing files.
    let audit = CatalogAuditor::audit(&catalog).unwrap();
    assert!(audit.is_valid(), "audit issues: {:?}", audit.issues);
}
