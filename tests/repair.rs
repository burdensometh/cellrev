//! End-to-end tests for statistics repair: strict validation gate, atomic
//! commit semantics, byte-identical determinism, and catalog manifest
//! switching that leaves pinned/old segment files untouched.

use cellrev::{
    Catalog, Column, DataType, DeltaBuilder, RepairFaultPoint, RepairOptions, Repairer, Row,
    ScanOptions, Scanner, Schema, Segment, SegmentBuilder, Value, Verifier,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "cellrev-repair-{name}-{}-{nonce}",
        std::process::id()
    ));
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

fn base_segment() -> Segment {
    SegmentBuilder::new("seg-repair", schema())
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

/// Build a catalog with a correction vector (rev 2) and a delete (rev 3).
/// Returns (directory, catalog, expected live rows after both vectors).
fn catalog_with_vectors() -> (PathBuf, Catalog, Vec<Row>) {
    let directory = temp_dir("catalog");
    let segment = base_segment();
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

    let view = catalog.pin().unwrap();
    let expected = Scanner::materialize_all(&view).unwrap();
    assert_eq!(
        expected.iter().map(|r| r.row_id).collect::<Vec<_>>(),
        vec![0, 1, 3]
    );
    (directory, catalog, expected)
}

#[derive(Clone, Debug)]
struct SectionLoc {
    label: String,
    payload_off: usize,
    len: usize,
    checksum_off: usize,
}

fn parse_envelope(bytes: &[u8]) -> Vec<SectionLoc> {
    assert_eq!(&bytes[..4], b"CRSG");
    let mut offset = 6; // magic + version
    let mut sections = Vec::new();
    for _ in 0..3 {
        let name_len = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        let label = String::from_utf8(bytes[offset..offset + name_len].to_vec()).unwrap();
        offset += name_len;
        let len = u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
        offset += 8;
        let checksum_off = offset;
        offset += 8; // section checksum field
        let payload_off = offset;
        offset += len;
        sections.push(SectionLoc {
            label,
            payload_off,
            len,
            checksum_off,
        });
    }
    assert_eq!(offset, bytes.len());
    sections
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut state = 0xcbf29ce484222325u64;
    for byte in bytes {
        state ^= u64::from(*byte);
        state = state.wrapping_mul(0x100000001b3);
    }
    state
}

/// Flip one byte inside the stats payload (checksum header left stale).
fn corrupt_stats_byte(path: &Path) -> Vec<u8> {
    let mut bytes = fs::read(path).unwrap();
    let stats = parse_envelope(&bytes)
        .into_iter()
        .find(|s| s.label == "stats")
        .unwrap();
    let target = stats.payload_off + stats.len / 2;
    bytes[target] ^= 0xff;
    fs::write(path, &bytes).unwrap();
    bytes
}

/// Corrupt the rows payload byte (checksum header left stale).
fn corrupt_rows_byte(path: &Path) -> Vec<u8> {
    let mut bytes = fs::read(path).unwrap();
    let rows = parse_envelope(&bytes)
        .into_iter()
        .find(|s| s.label == "rows")
        .unwrap();
    let target = rows.payload_off + rows.len / 3;
    bytes[target] ^= 0xff;
    fs::write(path, &bytes).unwrap();
    bytes
}

/// Mutate the stats payload and rewrite its header checksum so the section
/// checksum is valid while the statistics are semantically wrong.
fn corrupt_stats_semantically(path: &Path) -> Vec<u8> {
    let mut bytes = fs::read(path).unwrap();
    let stats = parse_envelope(&bytes)
        .into_iter()
        .find(|s| s.label == "stats")
        .unwrap();
    let target = stats.payload_off + 12; // inside page headers/zone data
    bytes[target] ^= 0xff;
    let new_checksum = fnv1a64(&bytes[stats.payload_off..stats.payload_off + stats.len]);
    bytes[stats.checksum_off..stats.checksum_off + 8].copy_from_slice(&new_checksum.to_le_bytes());
    fs::write(path, &bytes).unwrap();
    bytes
}

#[test]
fn standalone_repair_restores_exact_pristine_bytes_and_is_idempotent() {
    let directory = temp_dir("standalone");
    let pristine_path = directory.join("base.crs");
    base_segment().write(&pristine_path).unwrap();
    let pristine = fs::read(&pristine_path).unwrap();

    let bad_path = directory.join("bad.crs");
    fs::copy(&pristine_path, &bad_path).unwrap();
    let corrupt = corrupt_stats_byte(&bad_path);
    assert_ne!(corrupt, pristine);
    assert!(Segment::open(&bad_path).is_err());

    let report = Repairer::repair_segment_file(&bad_path, RepairOptions::default()).unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::Repaired);
    assert_eq!(report.rows, 4);
    assert_eq!(report.pages, 2);
    assert_eq!(report.page_size, 2);
    assert!(report.damage.is_some());

    // The splice rebuild is canonical: the repaired file is byte-identical
    // to the segment the production builder originally wrote.
    assert_eq!(fs::read(&bad_path).unwrap(), pristine);
    let reopened = Segment::open(&bad_path).unwrap();
    assert_eq!(reopened.rows(), base_segment().rows());
    assert_eq!(reopened.pages(), base_segment().pages());

    // Repeat execution is a healthy no-op with byte-stable result.
    let again = Repairer::repair_segment_file(&bad_path, RepairOptions::default()).unwrap();
    assert_eq!(again.status, cellrev::RepairStatus::AlreadyHealthy);
    assert_eq!(fs::read(&bad_path).unwrap(), pristine);
    assert_eq!(again.repaired_checksum, report.repaired_checksum);
}

#[test]
fn repeated_repair_on_independent_copies_is_byte_identical() {
    let directory = temp_dir("determinism");
    let pristine_path = directory.join("base.crs");
    base_segment().write(&pristine_path).unwrap();

    let mut outputs = Vec::new();
    for index in 0..2 {
        let copy = directory.join(format!("copy-{index}.crs"));
        fs::copy(&pristine_path, &copy).unwrap();
        corrupt_stats_byte(&copy);
        let report = Repairer::repair_segment_file(&copy, RepairOptions::default()).unwrap();
        assert_eq!(report.status, cellrev::RepairStatus::Repaired);
        outputs.push(fs::read(&copy).unwrap());
    }
    assert_eq!(outputs[0], outputs[1]);
    assert_eq!(outputs[0], fs::read(&pristine_path).unwrap());
}

#[test]
fn standalone_row_corruption_is_rejected_and_file_untouched() {
    let directory = temp_dir("row-reject");
    let path = directory.join("base.crs");
    base_segment().write(&path).unwrap();
    let before = corrupt_rows_byte(&path);

    let error = Repairer::repair_segment_file(&path, RepairOptions::default()).unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("checksum mismatch in rows"),
        "unexpected error: {message}"
    );
    // No repair artifact and the corrupt bytes are exactly as left.
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .all(|entry| entry.file_name() == "base.crs"));

    // The planning surface still classifies this as a manual restore, not a
    // safe statistics rebuild.
    let plan = Verifier::plan_segment_repair(&path).unwrap();
    assert!(plan.safe_automatic_actions.is_empty());
    assert_eq!(plan.manual_actions.len(), 1);
    assert!(matches!(
        plan.manual_actions[0],
        cellrev::RepairAction::RestoreFromSource { .. }
    ));
}

#[test]
fn standalone_metadata_corruption_is_rejected() {
    let directory = temp_dir("meta-reject");
    let path = directory.join("base.crs");
    base_segment().write(&path).unwrap();
    let mut bytes = fs::read(&path).unwrap();
    // Flip a byte inside the metadata section (first section payload starts
    // after magic(4) + version(2) + label len/string + length + checksum).
    let meta = parse_envelope(&bytes)
        .into_iter()
        .find(|s| s.label == "metadata")
        .unwrap();
    bytes[meta.payload_off + 5] ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let error = Repairer::repair_segment_file(&path, RepairOptions::default()).unwrap_err();
    assert!(
        error.to_string().contains("checksum mismatch in metadata"),
        "{}",
        error
    );
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn semantically_wrong_but_checksum_valid_stats_are_rebuilt() {
    let directory = temp_dir("semantic-stats");
    let path = directory.join("base.crs");
    base_segment().write(&path).unwrap();
    let pristine = fs::read(&path).unwrap();
    corrupt_stats_semantically(&path);
    // Production open now fails for a statistics reason (not a stale
    // checksum header).
    let open_error = Segment::open(&path).unwrap_err();
    assert!(
        matches!(
            open_error,
            cellrev::CellRevError::InvalidFormat(_)
                | cellrev::CellRevError::ChecksumMismatch { .. }
        ),
        "unexpected open error: {open_error}"
    );

    let report = Repairer::repair_segment_file(&path, RepairOptions::default()).unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::Repaired);
    assert_eq!(fs::read(&path).unwrap(), pristine);
}

#[test]
fn truncated_stats_catalog_is_flagged_recoverable_and_repairs() {
    let (directory, catalog, expected_rows) = catalog_with_vectors();
    let base_path = directory.join("base.crs");
    let bytes = fs::read(&base_path).unwrap();
    // Remove 40 bytes from the end: the file is cut inside the final stats
    // payload while metadata and rows remain complete.
    fs::write(&base_path, &bytes[..bytes.len() - 40]).unwrap();

    let report = Verifier::verify_catalog(&catalog, true);
    assert_eq!(report.issues.len(), 1);
    assert_eq!(report.issues[0].kind, cellrev::IssueKind::CorruptStatistics);
    assert!(report.issues[0].recoverable);
    assert_eq!(report.issues[0].path.as_ref().unwrap(), &base_path);

    let repair = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
    assert_eq!(repair.status, cellrev::RepairStatus::Repaired);
    let reopened = Catalog::open(&directory).unwrap();
    let view = reopened.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&view).unwrap(), expected_rows);
    assert!(Verifier::verify_catalog(&reopened, true).is_valid());
}

#[test]
fn interruption_before_commit_leaves_original_judgeable_and_rerun_succeeds() {
    let directory = temp_dir("interrupt-segment");
    let path = directory.join("base.crs");
    base_segment().write(&path).unwrap();
    let pristine = fs::read(&path).unwrap();
    let corrupt = corrupt_stats_byte(&path);

    let options = RepairOptions {
        fault_point: RepairFaultPoint::BeforeSegmentCommit,
        ..RepairOptions::default()
    };
    let fault = Repairer::repair_segment_file(&path, options).unwrap_err();
    assert!(matches!(fault, cellrev::CellRevError::InjectedFailure(_)));

    // The target was never renamed over: the corrupt original is intact and
    // the verifier/plan can still judge it as a rebuildable stats issue.
    assert_eq!(fs::read(&path).unwrap(), corrupt);
    let plan = Verifier::plan_segment_repair(&path).unwrap();
    assert_eq!(plan.safe_automatic_actions.len(), 1);
    assert!(matches!(
        plan.safe_automatic_actions[0],
        cellrev::RepairAction::RebuildStatistics { .. }
    ));
    // The durable temp sibling from the staged write is present.
    let temps: Vec<_> = fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".repair.tmp"))
        .collect();
    assert_eq!(temps.len(), 1);

    // A fresh run completes the repair and reaches the pristine bytes.
    let report = Repairer::repair_segment_file(&path, RepairOptions::default()).unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::Repaired);
    assert_eq!(fs::read(&path).unwrap(), pristine);
}

#[test]
fn catalog_repair_uses_new_segment_and_manifest_and_never_touches_old_file() {
    let (directory, catalog, expected_rows) = catalog_with_vectors();
    let base_path = directory.join("base.crs");

    // A reader pinned the healthy revision before the disk corruption.
    let pinned_old = catalog.pin().unwrap();
    assert_eq!(
        Scanner::materialize_all(&pinned_old).unwrap(),
        expected_rows
    );

    let corrupt_bytes = corrupt_stats_byte(&base_path);

    // The in-memory pinned view keeps serving its materialized rows even
    // though the on-disk segment is now damaged.
    assert_eq!(
        Scanner::materialize_all(&pinned_old).unwrap(),
        expected_rows
    );

    // The catalog verifier now sees a recoverable statistics issue and
    // points at the damaged segment.
    let before = Verifier::verify_catalog(&catalog, true);
    assert_eq!(before.issues.len(), 1);
    assert_eq!(before.issues[0].kind, cellrev::IssueKind::CorruptStatistics);
    assert!(before.issues[0].recoverable);
    assert_eq!(before.issues[0].path.as_ref().unwrap(), &base_path);

    let report = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::Repaired);
    assert_eq!(report.previous_revision, 3);
    assert_eq!(report.new_revision, Some(4));
    assert_eq!(report.vectors, 2);
    assert_eq!(report.base_rows, 4);
    assert_eq!(report.live_rows, 3);
    let new_segment = report.new_segment_path.clone().unwrap();
    assert_ne!(new_segment, base_path);
    assert!(new_segment.exists());
    let new_manifest = report.manifest_path.clone().unwrap();
    assert!(new_manifest.exists());
    assert!(new_manifest
        .file_name()
        .unwrap()
        .to_string_lossy()
        .contains("00000000000000000004"));

    // The old segment file is untouched (still the exact corrupt image) and
    // the old manifest revision still names it.
    assert_eq!(fs::read(&base_path).unwrap(), corrupt_bytes);
    let old_manifest = catalog.manifest(3).unwrap();
    assert_eq!(old_manifest.segment_path, "base.crs");

    // CURRENT and the reopened catalog now serve the repaired segment with
    // the committed delta history intact.
    let reopened_catalog = Catalog::open(&directory).unwrap();
    let current = reopened_catalog.current_manifest().unwrap();
    assert_eq!(current.revision, 4);
    assert_eq!(
        current.segment_path,
        new_segment.file_name().unwrap().to_string_lossy()
    );
    assert_eq!(current.vectors.len(), 2);
    let view = reopened_catalog.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&view).unwrap(), expected_rows);
    Verifier::compare_materialization(&view).unwrap();

    // The repaired segment's own bytes are the canonical pristine encoding.
    let pristine_segment = base_segment();
    let tmp = directory.join("pristine-check.crs");
    pristine_segment.write(&tmp).unwrap();
    let pristine_bytes = fs::read(&tmp).unwrap();
    assert_eq!(fs::read(&new_segment).unwrap(), pristine_bytes);
    fs::remove_file(&tmp).unwrap();

    // Full catalog verification is clean again.
    let after = Verifier::verify_catalog(&reopened_catalog, true);
    assert!(after.is_valid(), "{:?}", after.issues);

    // Re-running the catalog repair is a healthy no-op.
    let again = Repairer::repair_catalog(&reopened_catalog, RepairOptions::default()).unwrap();
    assert_eq!(again.status, cellrev::RepairStatus::AlreadyHealthy);
    assert_eq!(again.previous_revision, 4);
}

#[test]
fn catalog_interruption_after_stage_rerun_reuses_artifact_and_publishes() {
    let (directory, catalog, expected_rows) = catalog_with_vectors();
    let base_path = directory.join("base.crs");
    let corrupt_bytes = corrupt_stats_byte(&base_path);

    let options = RepairOptions {
        fault_point: RepairFaultPoint::AfterSegmentWriteBeforePublish,
        ..RepairOptions::default()
    };
    let fault = Repairer::repair_catalog(&catalog, options).unwrap_err();
    assert!(matches!(fault, cellrev::CellRevError::InjectedFailure(_)));

    // Catalog pointer and manifest history are unchanged; old segment intact.
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert!(!directory.join("manifest-00000000000000000004.crm").exists());
    assert_eq!(fs::read(&base_path).unwrap(), corrupt_bytes);

    // The deterministic staged replacement exists and is canonical.
    let staged = directory.join("base.stats-repaired-r4.crs");
    assert!(staged.exists());
    let pristine_tmp = directory.join("pristine.crs");
    base_segment().write(&pristine_tmp).unwrap();
    assert_eq!(fs::read(&staged).unwrap(), fs::read(&pristine_tmp).unwrap());
    fs::remove_file(&pristine_tmp).unwrap();

    // The current catalog still fails verification on the old segment.
    let report = Verifier::verify_catalog(&catalog, true);
    assert!(report
        .issues
        .iter()
        .any(|i| i.kind == cellrev::IssueKind::CorruptStatistics));

    // Re-run converges: reuses the staged segment and publishes revision 4.
    let recovery = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
    assert_eq!(recovery.status, cellrev::RepairStatus::Repaired);
    assert!(recovery.segment_reused);
    assert!(!recovery.manifest_reused);
    assert_eq!(recovery.new_revision, Some(4));

    let reopened = Catalog::open(&directory).unwrap();
    let view = reopened.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&view).unwrap(), expected_rows);
    assert!(Verifier::verify_catalog(&reopened, true).is_valid());
}

#[test]
fn catalog_publish_fault_leaves_complete_repair_and_rerun_noops() {
    let (directory, catalog, expected_rows) = catalog_with_vectors();
    corrupt_stats_byte(&directory.join("base.crs"));

    let options = RepairOptions {
        fault_point: RepairFaultPoint::AfterPublish,
        ..RepairOptions::default()
    };
    let fault = Repairer::repair_catalog(&catalog, options).unwrap_err();
    assert!(matches!(fault, cellrev::CellRevError::InjectedFailure(_)));

    // The commit actually landed despite the injected stop.
    assert_eq!(catalog.current_manifest().unwrap().revision, 4);
    let reopened = Catalog::open(&directory).unwrap();
    let view = reopened.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&view).unwrap(), expected_rows);
    assert!(Verifier::verify_catalog(&reopened, true).is_valid());

    // A repeated run finds the healthy current segment and changes nothing.
    let again = Repairer::repair_catalog(&reopened, RepairOptions::default()).unwrap();
    assert_eq!(again.status, cellrev::RepairStatus::AlreadyHealthy);
}

#[test]
fn catalog_row_corruption_rejects_before_any_repair_file() {
    let (directory, catalog, _expected) = catalog_with_vectors();
    let base_path = directory.join("base.crs");
    let before = corrupt_rows_byte(&base_path);

    let error = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap_err();
    assert!(
        error.to_string().contains("checksum mismatch in rows"),
        "{}",
        error
    );
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
    assert_eq!(fs::read(&base_path).unwrap(), before);
    assert!(fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .all(|name| !name.contains("stats-repaired")
            && !name.contains("manifest-00000000000000000004")));
}

#[test]
fn catalog_repair_manifest_bytes_are_deterministic_across_copies() {
    let (directory, _catalog, _expected) = catalog_with_vectors();
    let mut manifests = Vec::new();
    let mut segments = Vec::new();
    for index in 0..2 {
        let copy = temp_dir(&format!("manifest-determinism-{index}"));
        let copy_root = copy.join("cat");
        copy_dir(&directory, &copy_root);
        corrupt_stats_byte(&copy_root.join("base.crs"));
        let catalog = Catalog::open(&copy_root).unwrap();
        let report = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
        assert_eq!(report.status, cellrev::RepairStatus::Repaired);
        manifests.push(fs::read(copy_root.join("manifest-00000000000000000004.crm")).unwrap());
        segments.push(fs::read(report.new_segment_path.unwrap()).unwrap());
    }
    assert_eq!(manifests[0], manifests[1]);
    assert_eq!(segments[0], segments[1]);
}

#[test]
fn dry_run_writes_nothing() {
    let (directory, catalog, _expected) = catalog_with_vectors();
    corrupt_stats_byte(&directory.join("base.crs"));
    let mut before_entries: Vec<String> = fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();

    let report = Repairer::repair_catalog(
        &catalog,
        RepairOptions {
            dry_run: true,
            ..RepairOptions::default()
        },
    )
    .unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::DryRun);
    assert!(report.new_segment_path.is_some());
    assert!(report.manifest_path.is_some());

    let mut after_entries: Vec<String> = fs::read_dir(&directory)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    before_entries.sort();
    after_entries.sort();
    assert_eq!(before_entries, after_entries);
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);
}

#[test]
fn catalog_repair_recovers_when_manifest_committed_but_current_not_switched() {
    let (directory, catalog, expected_rows) = catalog_with_vectors();
    let base_path = directory.join("base.crs");
    corrupt_stats_byte(&base_path);
    let staged = directory.join("base.stats-repaired-r4.crs");
    let manifest4_name = "manifest-00000000000000000004.crm";
    let manifest3_name = "manifest-00000000000000000003.crm";

    // First attempt stops after staging the new segment.
    let options = RepairOptions {
        fault_point: RepairFaultPoint::AfterSegmentWriteBeforePublish,
        ..RepairOptions::default()
    };
    assert!(Repairer::repair_catalog(&catalog, options).is_err());
    assert!(staged.exists());
    assert!(!directory.join(manifest4_name).exists());

    // A later attempt reaches the manifest commit (writes revision 4 and
    // CURRENT)...
    let receipt = catalog.commit_statistics_repair(3, &staged).unwrap();
    assert_eq!(receipt.revision, 4);
    let manifest4_bytes = fs::read(directory.join(manifest4_name)).unwrap();

    // ...but the process dies before/while publishing CURRENT. Simulate the
    // leftover old pointer by rewriting CURRENT to point at revision 3 with
    // the correct digest over manifest-3.
    let manifest3_bytes = fs::read(directory.join(manifest3_name)).unwrap();
    let mut current = Vec::new();
    current.extend_from_slice(b"CRCU");
    current.extend_from_slice(&2u16.to_le_bytes());
    current.extend_from_slice(&3u64.to_le_bytes());
    current.extend_from_slice(&fnv1a64(&manifest3_bytes).to_le_bytes());
    fs::write(directory.join("CURRENT"), current).unwrap();
    assert_eq!(catalog.current_manifest().unwrap().revision, 3);

    // Re-running repair reuses both the staged segment and the existing
    // identical manifest 4, and republishes CURRENT.
    let report = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::Repaired);
    assert!(report.segment_reused);
    assert!(report.manifest_reused);
    assert_eq!(report.new_revision, Some(4));
    assert_eq!(
        fs::read(directory.join(manifest4_name)).unwrap(),
        manifest4_bytes
    );

    let reopened = Catalog::open(&directory).unwrap();
    assert_eq!(reopened.current_manifest().unwrap().revision, 4);
    let view = reopened.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&view).unwrap(), expected_rows);
    assert!(Verifier::verify_catalog(&reopened, true).is_valid());
}

#[test]
fn catalog_repair_removes_stale_tmp_from_interrupted_write() {
    let (directory, catalog, expected_rows) = catalog_with_vectors();
    corrupt_stats_byte(&directory.join("base.crs"));

    // Simulate a temp sibling left by a process killed mid atomic write.
    let stale_tmp = directory.join(".base.stats-repaired-r4.crs.123456789.tmp");
    fs::write(&stale_tmp, b"partial staged bytes").unwrap();

    let report = Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
    assert_eq!(report.status, cellrev::RepairStatus::Repaired);
    assert_eq!(report.removed_temporary_files, 1);
    assert!(!stale_tmp.exists());

    let reopened = Catalog::open(&directory).unwrap();
    let view = reopened.pin().unwrap();
    assert_eq!(Scanner::materialize_all(&view).unwrap(), expected_rows);
    assert!(Verifier::verify_catalog(&reopened, true).is_valid());
}

#[test]
fn repaired_catalog_scan_pruning_matches_unpruned() {
    let (directory, catalog, _expected) = catalog_with_vectors();
    corrupt_stats_byte(&directory.join("base.crs"));
    Repairer::repair_catalog(&catalog, RepairOptions::default()).unwrap();
    let view = catalog.pin().unwrap();

    let predicate = cellrev::Predicate::compare(1, cellrev::CompareOp::Ge, Value::Int64(20));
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
        pruned.rows.iter().map(|r| r.row_id).collect::<Vec<_>>(),
        vec![0, 3]
    );
}

fn copy_dir(source: &Path, target: &Path) {
    fs::create_dir_all(target).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let from = entry.path();
        let to = target.join(entry.file_name());
        if from.is_dir() {
            copy_dir(&from, &to);
        } else {
            fs::copy(&from, &to).unwrap();
        }
    }
}

#[test]
fn cli_repair_command_recovers_catalog_and_segment() {
    let bin = env!("CARGO_BIN_EXE_cellrev");

    // Catalog scope through the CLI.
    let catalog_dir = temp_dir("cli-catalog");
    let segment = base_segment();
    let base_path = catalog_dir.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&catalog_dir, &base_path).unwrap();
    let vector = DeltaBuilder::new(&segment, 1, "u1")
        .unwrap()
        .update_named(0, "score", Value::Int64(77))
        .unwrap()
        .build()
        .unwrap();
    let vector_path = catalog_dir.join("one.crd");
    vector.write(&vector_path).unwrap();
    catalog.append_vector(&vector_path, Some(1)).unwrap();
    corrupt_stats_byte(&base_path);

    let output = Command::new(bin)
        .args(["repair", &catalog_dir.to_string_lossy()])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"scope\":\"catalog\""), "{stdout}");
    assert!(stdout.contains("\"status\":\"Repaired\""), "{stdout}");
    assert!(stdout.contains("\"previous_revision\":2"), "{stdout}");
    assert!(stdout.contains("\"new_revision\":3"), "{stdout}");

    let verify = Command::new(bin)
        .args(["verify", &catalog_dir.to_string_lossy()])
        .output()
        .unwrap();
    assert!(
        verify.status.success(),
        "{}",
        String::from_utf8_lossy(&verify.stderr)
    );
    let verify_stdout = String::from_utf8_lossy(&verify.stdout);
    assert!(verify_stdout.contains("\"issues\":0"), "{verify_stdout}");

    // Standalone segment scope through the CLI.
    let segment_dir = temp_dir("cli-segment");
    let seg_path = segment_dir.join("seg.crs");
    base_segment().write(&seg_path).unwrap();
    let pristine = fs::read(&seg_path).unwrap();
    corrupt_stats_byte(&seg_path);
    let output = Command::new(bin)
        .args(["repair", &seg_path.to_string_lossy()])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"scope\":\"segment\""), "{stdout}");
    assert!(stdout.contains("\"status\":\"Repaired\""), "{stdout}");
    assert_eq!(fs::read(&seg_path).unwrap(), pristine);

    // Row corruption through the CLI must fail with a non-zero exit.
    let row_bad_dir = temp_dir("cli-row-bad");
    let row_bad = row_bad_dir.join("base.crs");
    base_segment().write(&row_bad).unwrap();
    corrupt_rows_byte(&row_bad);
    let output = Command::new(bin)
        .args(["repair", &row_bad.to_string_lossy()])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("checksum mismatch in rows"), "{stderr}");
}

#[test]
fn cli_verify_repair_flag_recovers_catalog() {
    let bin = env!("CARGO_BIN_EXE_cellrev");
    let catalog_dir = temp_dir("cli-verify-repair");
    let segment = base_segment();
    let base_path = catalog_dir.join("base.crs");
    segment.write(&base_path).unwrap();
    let catalog = Catalog::create(&catalog_dir, &base_path).unwrap();
    let vector = DeltaBuilder::new(&segment, 1, "u1")
        .unwrap()
        .delete(0)
        .unwrap()
        .build()
        .unwrap();
    let vector_path = catalog_dir.join("one.crd");
    vector.write(&vector_path).unwrap();
    catalog.append_vector(&vector_path, Some(1)).unwrap();
    corrupt_stats_byte(&base_path);

    // Plain verify still fails on the corruption.
    let plain = Command::new(bin)
        .args(["verify", &catalog_dir.to_string_lossy()])
        .output()
        .unwrap();
    assert!(!plain.status.success());

    // verify --repair performs the catalog switch and re-verifies clean.
    let output = Command::new(bin)
        .args(["verify", &catalog_dir.to_string_lossy(), "--repair"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"kind\":\"repair\""), "{stdout}");
    assert!(stdout.contains("\"previous_revision\":2"), "{stdout}");
    assert!(stdout.contains("\"new_revision\":3"), "{stdout}");
    assert!(stdout.trim_end().ends_with("\"issues\":0}"), "{stdout}");

    let reopened = Catalog::open(&catalog_dir).unwrap();
    let view = reopened.pin().unwrap();
    let rows = Scanner::materialize_all(&view).unwrap();
    assert_eq!(
        rows.iter().map(|r| r.row_id).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
}
