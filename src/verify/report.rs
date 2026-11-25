use super::{
    DifferentialRun, Issue, RepairAction, RepairPlan, SnapshotComparison, VerificationReport,
};
use crate::types::{escape_json, Value};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReportFormat {
    Text,
    JsonLines,
}

pub struct ReportRenderer;

impl ReportRenderer {
    pub fn verification(report: &VerificationReport, format: ReportFormat) -> String {
        match format {
            ReportFormat::Text => verification_text(report),
            ReportFormat::JsonLines => verification_json_lines(report),
        }
    }

    pub fn repair(plan: &RepairPlan, format: ReportFormat) -> String {
        match format {
            ReportFormat::Text => repair_text(plan),
            ReportFormat::JsonLines => repair_json_lines(plan),
        }
    }

    pub fn differential(run: &DifferentialRun, format: ReportFormat) -> String {
        match format {
            ReportFormat::Text => differential_text(run),
            ReportFormat::JsonLines => differential_json_lines(run),
        }
    }

    pub fn comparison(comparison: &SnapshotComparison, format: ReportFormat) -> String {
        match format {
            ReportFormat::Text => comparison_text(comparison),
            ReportFormat::JsonLines => comparison_json_lines(comparison),
        }
    }
}

fn verification_text(report: &VerificationReport) -> String {
    let mut lines = vec![format!(
        "revision={} segment_rows={} live_rows={} vectors={} referenced_files={} valid={}",
        report
            .revision
            .map(|revision| revision.to_string())
            .unwrap_or_else(|| "unknown".into()),
        report.segment_rows,
        report.live_rows,
        report.vectors,
        report.referenced_files,
        report.is_valid()
    )];
    for issue in &report.issues {
        lines.push(format_issue(issue));
    }
    lines.join("\n") + "\n"
}

fn verification_json_lines(report: &VerificationReport) -> String {
    let mut lines = vec![format!(
        "{{\"kind\":\"summary\",\"revision\":{},\"segment_rows\":{},\"live_rows\":{},\"vectors\":{},\"referenced_files\":{},\"valid\":{}}}",
        report
            .revision
            .map(|revision| revision.to_string())
            .unwrap_or_else(|| "null".into()),
        report.segment_rows,
        report.live_rows,
        report.vectors,
        report.referenced_files,
        report.is_valid()
    )];
    for issue in &report.issues {
        lines.push(format!(
            "{{\"kind\":\"issue\",\"issue_kind\":\"{:?}\",\"path\":{},\"recoverable\":{},\"message\":\"{}\"}}",
            issue.kind,
            issue
                .path
                .as_ref()
                .map(|path| format!("\"{}\"", escape_json(&path.display().to_string())))
                .unwrap_or_else(|| "null".into()),
            issue.recoverable,
            escape_json(&issue.message)
        ));
    }
    lines.join("\n") + "\n"
}

fn format_issue(issue: &Issue) -> String {
    format!(
        "issue={:?} path={} recoverable={} message={}",
        issue.kind,
        issue
            .path
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "-".into()),
        issue.recoverable,
        issue.message
    )
}

fn repair_text(plan: &RepairPlan) -> String {
    let mut lines = vec![format!(
        "safe_actions={} manual_actions={}",
        plan.safe_automatic_actions.len(),
        plan.manual_actions.len()
    )];
    for action in &plan.safe_automatic_actions {
        lines.push(format!("safe {}", format_action(action)));
    }
    for action in &plan.manual_actions {
        lines.push(format!("manual {}", format_action(action)));
    }
    lines.join("\n") + "\n"
}

fn repair_json_lines(plan: &RepairPlan) -> String {
    let mut lines = Vec::new();
    for action in &plan.safe_automatic_actions {
        lines.push(format!(
            "{{\"kind\":\"repair\",\"safety\":\"automatic\",\"action\":\"{}\"}}",
            escape_json(&format_action(action))
        ));
    }
    for action in &plan.manual_actions {
        lines.push(format!(
            "{{\"kind\":\"repair\",\"safety\":\"manual\",\"action\":\"{}\"}}",
            escape_json(&format_action(action))
        ));
    }
    lines.join("\n") + if lines.is_empty() { "" } else { "\n" }
}

fn format_action(action: &RepairAction) -> String {
    match action {
        RepairAction::RebuildStatistics { segment } => {
            format!("rebuild-statistics {}", segment.display())
        }
        RepairAction::RewriteCurrentPointer { revision } => {
            format!("rewrite-current revision={revision}")
        }
        RepairAction::RemoveUnreferencedTemporary { path } => {
            format!("remove-unreferenced-temporary {}", path.display())
        }
        RepairAction::RestoreFromSource { path, reason } => {
            format!("restore-from-source {} reason={reason}", path.display())
        }
        RepairAction::NoAction => "no-action".into(),
    }
}

fn differential_text(run: &DifferentialRun) -> String {
    let mut lines = vec![format!(
        "revision={} base_rows={} live_rows={} vectors={} correct={} optimized_us={} reference_us={}",
        run.revision,
        run.base_rows,
        run.live_rows,
        run.vectors,
        run.is_correct(),
        run.total_optimized_duration().as_micros(),
        run.total_reference_duration().as_micros()
    )];
    for case in &run.cases {
        lines.push(format!(
            "case={} equal={} rows={}/{} pages={}/{} optimized_us={} reference_us={}",
            case.name,
            case.equal,
            case.optimized_rows,
            case.reference_rows,
            case.pages_skipped,
            case.pages_considered,
            case.optimized_duration.as_micros(),
            case.reference_duration.as_micros()
        ));
    }
    lines.join("\n") + "\n"
}

fn differential_json_lines(run: &DifferentialRun) -> String {
    let mut lines = vec![format!(
        "{{\"kind\":\"workload\",\"revision\":{},\"base_rows\":{},\"live_rows\":{},\"vectors\":{},\"correct\":{}}}",
        run.revision,
        run.base_rows,
        run.live_rows,
        run.vectors,
        run.is_correct()
    )];
    for case in &run.cases {
        lines.push(format!(
            "{{\"kind\":\"case\",\"name\":\"{}\",\"equal\":{},\"optimized_rows\":{},\"reference_rows\":{},\"pages_considered\":{},\"pages_skipped\":{},\"optimized_us\":{},\"reference_us\":{}}}",
            escape_json(&case.name),
            case.equal,
            case.optimized_rows,
            case.reference_rows,
            case.pages_considered,
            case.pages_skipped,
            case.optimized_duration.as_micros(),
            case.reference_duration.as_micros()
        ));
    }
    lines.join("\n") + "\n"
}

fn comparison_text(comparison: &SnapshotComparison) -> String {
    let mut lines = vec![format!(
        "left_revision={} right_revision={} equal={} added={} removed={} changed={}",
        comparison.left.revision,
        comparison.right.revision,
        comparison.is_equal(),
        comparison.added_count(),
        comparison.removed_count(),
        comparison.changed_count()
    )];
    for difference in &comparison.differences {
        lines.push(format!("difference={difference:?}"));
    }
    lines.join("\n") + "\n"
}

fn comparison_json_lines(comparison: &SnapshotComparison) -> String {
    let mut lines = vec![format!(
        "{{\"kind\":\"snapshot-comparison\",\"left_revision\":{},\"right_revision\":{},\"equal\":{},\"added\":{},\"removed\":{},\"changed\":{}}}",
        comparison.left.revision,
        comparison.right.revision,
        comparison.is_equal(),
        comparison.added_count(),
        comparison.removed_count(),
        comparison.changed_count()
    )];
    for difference in &comparison.differences {
        lines.push(format!(
            "{{\"kind\":\"difference\",\"detail\":\"{}\"}}",
            escape_json(&format!("{difference:?}"))
        ));
    }
    lines.join("\n") + "\n"
}

#[allow(dead_code)]
fn value_text(value: &Value) -> String {
    value.to_json()
}
