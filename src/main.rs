use cellrev::{
    Catalog, Column, CompactOptions, Compactor, CompareOp, DataType, DeltaBuilder, LegacyV1,
    Predicate, Row, ScanOptions, Scanner, Schema, Segment, SegmentBuilder, UpgradeOptions,
    Upgrader, Value, Verifier,
};
use std::env;
use std::path::{Path, PathBuf};

fn main() {
    if let Err(error) = run() {
        eprintln!("cellrev: {error}");
        std::process::exit(1);
    }
}

fn run() -> cellrev::Result<()> {
    let mut args = env::args().skip(1);
    let Some(command) = args.next() else {
        print_usage();
        return Ok(());
    };
    match command.as_str() {
        "demo" => {
            let directory = required_path(args.next(), "demo directory")?;
            demo(&directory)
        }
        "inspect" => {
            let directory = required_path(args.next(), "catalog directory")?;
            inspect(&directory)
        }
        "scan" => {
            let directory = required_path(args.next(), "catalog directory")?;
            let column = args.next();
            let op = args.next();
            let value = args.next();
            scan(&directory, column, op, value)
        }
        "compact" => {
            let directory = required_path(args.next(), "catalog directory")?;
            compact(&directory)
        }
        "verify" => {
            let directory = required_path(args.next(), "catalog directory")?;
            verify(&directory)
        }
        "legacy" => {
            let output = required_path(args.next(), "legacy output")?;
            write_legacy(&output)
        }
        "legacy-demo" => {
            let directory = required_path(args.next(), "catalog directory")?;
            demo_legacy(&directory)
        }
        "upgrade" => {
            let directory = required_path(args.next(), "catalog directory")?;
            let output = args.next().map(PathBuf::from);
            upgrade_catalog(&directory, output)
        }
        "upgrade-plan" => {
            let directory = required_path(args.next(), "catalog directory")?;
            let output = args.next().map(PathBuf::from);
            upgrade_plan(&directory, output)
        }
        "rollback" => {
            let directory = required_path(args.next(), "catalog directory")?;
            let revision = match args.next() {
                Some(text) => Some(text.parse::<u64>().map_err(|_| {
                    cellrev::CellRevError::NotFound(format!("invalid rollback revision {text:?}"))
                })?),
                None => None,
            };
            rollback_catalog(&directory, revision)
        }
        "help" | "--help" | "-h" => {
            print_usage();
            Ok(())
        }
        other => Err(cellrev::CellRevError::NotFound(format!(
            "unknown command {other:?}"
        ))),
    }
}

fn print_usage() {
    println!("CellRev embedded column revision store");
    println!("usage:");
    println!("  cellrev demo <catalog-dir>");
    println!("  cellrev inspect <catalog-dir>");
    println!("  cellrev scan <catalog-dir> [column op value]");
    println!("  cellrev compact <catalog-dir>");
    println!("  cellrev verify <catalog-dir>");
    println!("  cellrev legacy <output.crs>");
    println!("  cellrev legacy-demo <catalog-dir>");
    println!("  cellrev upgrade-plan <catalog-dir> [output.crs]");
    println!("  cellrev upgrade <catalog-dir> [output.crs]");
    println!("  cellrev rollback <catalog-dir> [revision]");
    println!("operators: eq ne lt le gt ge; value 'null' maps to is-null for eq");
}

fn required_path(value: Option<String>, label: &str) -> cellrev::Result<PathBuf> {
    value
        .map(PathBuf::from)
        .ok_or_else(|| cellrev::CellRevError::NotFound(format!("missing {label}")))
}

fn sample_schema() -> cellrev::Result<Schema> {
    Schema::new(vec![
        Column::new("account", DataType::Utf8, false),
        Column::new("balance", DataType::Int64, false),
        Column::new("region", DataType::Utf8, true),
        Column::new("active", DataType::Bool, false),
    ])
}

fn sample_segment() -> cellrev::Result<Segment> {
    SegmentBuilder::new("accounts-2026q4", sample_schema()?)
        .page_size(2)
        .extend(vec![
            Row::new(
                0,
                vec![
                    Value::Utf8("A-100".into()),
                    Value::Int64(120),
                    Value::Utf8("north".into()),
                    Value::Bool(true),
                ],
            ),
            Row::new(
                1,
                vec![
                    Value::Utf8("A-101".into()),
                    Value::Int64(75),
                    Value::Utf8("south".into()),
                    Value::Bool(true),
                ],
            ),
            Row::new(
                2,
                vec![
                    Value::Utf8("A-102".into()),
                    Value::Int64(30),
                    Value::Null,
                    Value::Bool(false),
                ],
            ),
            Row::new(
                3,
                vec![
                    Value::Utf8("A-103".into()),
                    Value::Int64(210),
                    Value::Utf8("west".into()),
                    Value::Bool(true),
                ],
            ),
        ])
        .build()
}

fn demo(directory: &Path) -> cellrev::Result<()> {
    demo_with(directory, false)
}

fn demo_legacy(directory: &Path) -> cellrev::Result<()> {
    demo_with(directory, true)
}

fn demo_with(directory: &Path, legacy_base: bool) -> cellrev::Result<()> {
    std::fs::create_dir_all(directory)
        .map_err(|error| cellrev::CellRevError::io(directory, error))?;
    if directory.join("CURRENT").exists() {
        return Err(cellrev::CellRevError::Conflict(format!(
            "{} is already a catalog",
            directory.display()
        )));
    }
    let segment = sample_segment()?;
    let base_path = directory.join(if legacy_base {
        "base-v1.crs"
    } else {
        "base.crs"
    });
    if legacy_base {
        LegacyV1::write(&segment, &base_path)?;
    } else {
        segment.write(&base_path)?;
    }
    let catalog = Catalog::create(directory, &base_path)?;
    let first = DeltaBuilder::new(&segment, 1, "credit-and-region-correction")?
        .update_named(1, "balance", Value::Int64(160))?
        .update_named(2, "region", Value::Utf8("east".into()))?
        .build()?;
    let first_path = directory.join("delta-0001.crd");
    first.write(&first_path)?;
    catalog.append_vector(&first_path, Some(1))?;
    let second = DeltaBuilder::new(&segment, 2, "close-account-a103")?
        .delete(3)?
        .build()?;
    let second_path = directory.join("delta-0002.crd");
    second.write(&second_path)?;
    catalog.append_vector(&second_path, Some(2))?;
    println!("{{\"catalog\":\"{}\",\"revision\":3}}", escape(directory));
    inspect(directory)
}

fn inspect(directory: &Path) -> cellrev::Result<()> {
    let catalog = Catalog::open(directory)?;
    let view = catalog.pin()?;
    let rows = Scanner::materialize_all(&view)?;
    println!(
        "{{\"revision\":{},\"segment_id\":\"{}\",\"format\":\"{:?}\",\"base_rows\":{},\"live_rows\":{},\"vectors\":{},\"max_generation\":{}}}",
        view.revision(),
        escape_text(view.segment().segment_id()),
        view.segment().format(),
        view.segment().row_count(),
        rows.len(),
        view.vectors().len(),
        view.max_generation()
    );
    for row in rows {
        println!("{}", row.to_json(view.segment().schema()));
    }
    Ok(())
}

fn scan(
    directory: &Path,
    column: Option<String>,
    op: Option<String>,
    value: Option<String>,
) -> cellrev::Result<()> {
    let catalog = Catalog::open(directory)?;
    let view = catalog.pin()?;
    let predicate = match (column, op, value) {
        (None, None, None) => Predicate::All,
        (Some(column), Some(op), Some(value)) => {
            let index = view.segment().schema().index_of(&column).ok_or_else(|| {
                cellrev::CellRevError::Predicate(format!("unknown column {column}"))
            })?;
            if value.eq_ignore_ascii_case("null") {
                match op.as_str() {
                    "eq" => Predicate::IsNull { column: index },
                    "ne" => Predicate::IsNotNull { column: index },
                    _ => {
                        return Err(cellrev::CellRevError::Predicate(
                            "null only supports eq or ne".into(),
                        ))
                    }
                }
            } else {
                let operation = parse_op(&op)?;
                let data_type = view.segment().schema().column(index)?.data_type;
                Predicate::compare(index, operation, Value::parse_for(data_type, &value)?)
            }
        }
        _ => {
            return Err(cellrev::CellRevError::Predicate(
                "scan filter requires column, operator, and value".into(),
            ))
        }
    };
    let result = Scanner::scan(
        &view,
        ScanOptions {
            predicate,
            ..ScanOptions::default()
        },
    )?;
    for row in &result.rows {
        println!("{}", row.to_json(view.segment().schema()));
    }
    println!(
        "{{\"pages_considered\":{},\"pages_skipped\":{},\"rows_materialized\":{},\"rows_returned\":{}}}",
        result.metrics.pages_considered,
        result.metrics.pages_skipped,
        result.metrics.rows_materialized,
        result.metrics.rows_returned
    );
    Ok(())
}

fn compact(directory: &Path) -> cellrev::Result<()> {
    let catalog = Catalog::open(directory)?;
    let revision = catalog.current_manifest()?.revision;
    let output = directory.join(format!("base-compacted-r{}.crs", revision + 1));
    let mut options = CompactOptions::new(&output);
    options.expected_revision = Some(revision);
    let result = Compactor::compact(&catalog, options)?;
    println!(
        "{{\"previous_revision\":{},\"new_revision\":{},\"compacted_through\":{},\"input_rows\":{},\"output_rows\":{},\"replacement\":\"{}\"}}",
        result.previous_revision,
        result.new_revision,
        result.compacted_through,
        result.input_rows,
        result.output_rows,
        escape(&result.replacement_path)
    );
    Ok(())
}

fn verify(directory: &Path) -> cellrev::Result<()> {
    let catalog = Catalog::open(directory)?;
    let report = Verifier::verify_catalog(&catalog, true);
    println!(
        "{{\"revision\":{},\"segment_rows\":{},\"live_rows\":{},\"vectors\":{},\"referenced_files\":{},\"issues\":{}}}",
        report.revision.map(|value| value.to_string()).unwrap_or_else(|| "null".into()),
        report.segment_rows,
        report.live_rows,
        report.vectors,
        report.referenced_files,
        report.issues.len()
    );
    for issue in &report.issues {
        println!(
            "{{\"kind\":\"{:?}\",\"path\":{},\"recoverable\":{},\"message\":\"{}\"}}",
            issue.kind,
            issue
                .path
                .as_ref()
                .map(|path| format!("\"{}\"", escape(path)))
                .unwrap_or_else(|| "null".into()),
            issue.recoverable,
            escape_text(&issue.message)
        );
    }
    if report.is_valid() {
        Ok(())
    } else {
        Err(cellrev::CellRevError::Conflict(format!(
            "verification found {} issue(s)",
            report.issues.len()
        )))
    }
}

fn write_legacy(path: &Path) -> cellrev::Result<()> {
    let segment = sample_segment()?;
    LegacyV1::write(&segment, path)?;
    let reopened = Segment::open(path)?;
    println!(
        "{{\"path\":\"{}\",\"format\":\"{:?}\",\"rows\":{}}}",
        escape(path),
        reopened.format(),
        reopened.row_count()
    );
    Ok(())
}

fn upgrade_output(
    directory: &Path,
    output: Option<PathBuf>,
) -> cellrev::Result<(Catalog, PathBuf)> {
    let catalog = Catalog::open(directory)?;
    let current = catalog.current_manifest()?;
    let default = Upgrader::default_output_path(&catalog, current.revision);
    let output = match output {
        Some(path) => path,
        // For an already-published upgrade reuse the manifest's own replacement
        // path so retries never point at a second file.
        None => match Upgrader::plan(&catalog, &default) {
            Ok(plan) if plan.already_upgraded => plan.replacement_path,
            _ => default,
        },
    };
    Ok((catalog, output))
}

fn upgrade_plan(directory: &Path, output: Option<PathBuf>) -> cellrev::Result<()> {
    let (catalog, output) = upgrade_output(directory, output)?;
    let plan = Upgrader::plan(&catalog, &output)?;
    println!(
        "{{\"source_revision\":{},\"source_format\":\"{:?}\",\"source_rows\":{},\"source_live_rows\":{},\"source_vectors\":{},\"source_max_generation\":{},\"replacement_revision\":{},\"state\":\"{:?}\",\"replacement\":\"{}\",\"already_upgraded\":{}}}",
        plan.source_revision,
        plan.source_format,
        plan.source_row_count,
        plan.source_live_rows,
        plan.source_vectors,
        plan.source_max_generation,
        plan.replacement_revision,
        plan.state,
        escape(&plan.replacement_path),
        plan.already_upgraded
    );
    Ok(())
}

fn upgrade_catalog(directory: &Path, output: Option<PathBuf>) -> cellrev::Result<()> {
    let (catalog, output) = upgrade_output(directory, output)?;
    let revision = catalog.current_manifest()?.revision;
    let mut options = UpgradeOptions::new(&output);
    options.expected_revision = Some(revision);
    let result = Upgrader::upgrade(&catalog, options)?;
    println!(
        "{{\"previous_revision\":{},\"new_revision\":{},\"segment_id\":\"{}\",\"source_format\":\"{:?}\",\"replacement_format\":\"{:?}\",\"input_rows\":{},\"live_rows\":{},\"input_vectors\":{},\"compacted_through\":{},\"replacement\":\"{}\",\"idempotent\":{},\"slow_reference_equal\":{},\"snapshot_equal\":{},\"predicate_cases\":{},\"source_checksum\":{},\"replacement_checksum\":{}}}",
        result.previous_revision,
        result.new_revision,
        escape_text(&result.segment_id),
        result.source_format,
        result.replacement_format,
        result.input_rows,
        result.live_rows,
        result.input_vectors,
        result.compacted_through,
        escape(&result.replacement_path),
        result.idempotent,
        result.verification.slow_reference_equal,
        result.verification.snapshot_equal,
        result.verification.predicate_cases,
        result.verification.source_checksum,
        result.verification.replacement_checksum
    );
    Ok(())
}

fn rollback_catalog(directory: &Path, revision: Option<u64>) -> cellrev::Result<()> {
    let catalog = Catalog::open(directory)?;
    let result = Upgrader::rollback(&catalog, revision)?;
    println!(
        "{{\"previous_revision\":{},\"restored_revision\":{},\"current_revision\":{},\"idempotent\":{},\"format\":\"{:?}\"}}",
        result.previous_revision,
        result.restored_revision,
        result.current_revision,
        result.idempotent,
        catalog.pin()?.segment().format()
    );
    Ok(())
}

fn parse_op(value: &str) -> cellrev::Result<CompareOp> {
    match value {
        "eq" => Ok(CompareOp::Eq),
        "ne" => Ok(CompareOp::Ne),
        "lt" => Ok(CompareOp::Lt),
        "le" => Ok(CompareOp::Le),
        "gt" => Ok(CompareOp::Gt),
        "ge" => Ok(CompareOp::Ge),
        other => Err(cellrev::CellRevError::Predicate(format!(
            "unknown comparison operator {other}"
        ))),
    }
}

fn escape(path: &Path) -> String {
    escape_text(&path.display().to_string())
}

fn escape_text(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}
