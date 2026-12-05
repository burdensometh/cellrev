use cellrev::{
    Catalog, Column, CompactOptions, Compactor, CompareOp, DataType, DeltaBuilder, LegacyV1,
    PollOutcome, Predicate, Row, ScanOptions, Scanner, Schema, Segment, SegmentBuilder,
    SubscriptionStore, Value, Verifier,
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
        "subscribe" => {
            let action = args.next().ok_or_else(|| {
                cellrev::CellRevError::NotFound("missing subscribe action".into())
            })?;
            let directory = required_path(args.next(), "catalog directory")?;
            subscribe(&action, &directory, args)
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
    println!("  cellrev subscribe <create|poll|ack|resync|list> <catalog-dir> ...");
    println!("operators: eq ne lt le gt ge; value 'null' maps to is-null for eq");
}

fn subscribe<I>(action: &str, directory: &Path, mut args: I) -> cellrev::Result<()>
where
    I: Iterator<Item = String>,
{
    let catalog = Catalog::open(directory)?;
    let store = SubscriptionStore::new(&catalog);
    match action {
        "create" => {
            let subscriber_id = required_string(args.next(), "subscriber id")?;
            let view = catalog.pin()?;
            let mut projection = Vec::new();
            for name in args {
                let index = view.segment().schema().index_of(&name).ok_or_else(|| {
                    cellrev::CellRevError::Predicate(format!("unknown column {name}"))
                })?;
                projection.push(index);
            }
            let state = store.subscribe(&catalog, &subscriber_id, projection)?;
            println!(
                "{{\"subscriber\":\"{}\",\"projection\":{:?},\"cursor\":{}}}",
                state.subscriber_id, state.projection, state.cursor.generation
            );
            Ok(())
        }
        "list" => {
            for state in store.list()? {
                println!(
                    "{{\"subscriber\":\"{}\",\"projection\":{:?},\"generation\":{},\"sequence\":{}}}",
                    state.subscriber_id,
                    state.projection,
                    state.cursor.generation,
                    state.cursor.sequence
                );
            }
            Ok(())
        }
        "poll" => {
            let subscriber_id = required_string(args.next(), "subscriber id")?;
            let max_events = args
                .next()
                .map(|text| {
                    text.parse::<usize>()
                        .map_err(|_| cellrev::CellRevError::Schema(format!("bad limit {text}")))
                })
                .transpose()?;
            match store.poll(&catalog, &subscriber_id, max_events)? {
                PollOutcome::CaughtUp {
                    cursor,
                    view_revision,
                } => {
                    println!(
                        "{{\"caught_up\":true,\"generation\":{},\"sequence\":{},\"revision\":{}}}",
                        cursor.generation, cursor.sequence, view_revision
                    )
                }
                PollOutcome::Events(batch) => {
                    for event in &batch.events {
                        println!("{}", event.to_json());
                    }
                    println!(
                        "{{\"next_generation\":{},\"next_sequence\":{},\"revision\":{}}}",
                        batch.next_cursor.generation,
                        batch.next_cursor.sequence,
                        batch.view_revision
                    );
                }
                PollOutcome::ResyncRequired(instruction) => {
                    println!("{}", instruction.to_json());
                }
            }
            Ok(())
        }
        "ack" => {
            let subscriber_id = required_string(args.next(), "subscriber id")?;
            let generation = required_u64(args.next(), "generation")?;
            let sequence = required_u64(args.next(), "sequence")?;
            let state = store.acknowledge(
                &catalog,
                &subscriber_id,
                cellrev::SubscriptionCursor {
                    generation,
                    sequence,
                },
            )?;
            println!(
                "{{\"subscriber\":\"{}\",\"generation\":{},\"sequence\":{}}}",
                state.subscriber_id, state.cursor.generation, state.cursor.sequence
            );
            Ok(())
        }
        "resync" => {
            let subscriber_id = required_string(args.next(), "subscriber id")?;
            let instruction = store.request_resync(&catalog, &subscriber_id)?;
            println!("{}", instruction.to_json());
            let state = store.complete_resync(&catalog, &subscriber_id, &instruction.position)?;
            println!(
                "{{\"resumed_subscriber\":\"{}\",\"generation\":{},\"sequence\":{}}}",
                state.subscriber_id, state.cursor.generation, state.cursor.sequence
            );
            Ok(())
        }
        other => Err(cellrev::CellRevError::NotFound(format!(
            "unknown subscribe action {other:?}"
        ))),
    }
}

fn required_string(value: Option<String>, label: &str) -> cellrev::Result<String> {
    value.ok_or_else(|| cellrev::CellRevError::NotFound(format!("missing {label}")))
}

fn required_u64(value: Option<String>, label: &str) -> cellrev::Result<u64> {
    let text = required_string(value, label)?;
    text.parse::<u64>()
        .map_err(|_| cellrev::CellRevError::Schema(format!("{label} {text:?} is not a u64")))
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
    std::fs::create_dir_all(directory)
        .map_err(|error| cellrev::CellRevError::io(directory, error))?;
    if directory.join("CURRENT").exists() {
        return Err(cellrev::CellRevError::Conflict(format!(
            "{} is already a catalog",
            directory.display()
        )));
    }
    let segment = sample_segment()?;
    let base_path = directory.join("base.crs");
    segment.write(&base_path)?;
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
