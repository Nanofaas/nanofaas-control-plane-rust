use std::env;
use std::path::Path;
use std::process::ExitCode;

use architecture_checks::{RuleId, evaluate, summary};

fn main() -> ExitCode {
    let mut root = None;
    for arg in env::args().skip(1) {
        match arg.as_str() {
            "--json" => {}
            "--help" | "-h" => {
                println!("usage: architecture-checks [ROOT] [--json]");
                return ExitCode::SUCCESS;
            }
            value if value.starts_with('-') => {
                eprintln!("unknown option: {value}");
                return ExitCode::FAILURE;
            }
            value => root = Some(value.to_owned()),
        }
    }

    let root = root.unwrap_or_else(|| ".".to_owned());
    let evaluation = match evaluate(Path::new(&root), &RuleId::ALL) {
        Ok(evaluation) => evaluation,
        Err(error) => {
            eprintln!("architecture source check could not run: {error}");
            return ExitCode::FAILURE;
        }
    };

    print_json(&evaluation);
    if evaluation.passed() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn print_json(evaluation: &architecture_checks::Evaluation) {
    let rules = evaluation
        .rules
        .iter()
        .map(|report| {
            serde_json::json!({
                "id": report.rule.as_str(),
                "summary": summary(report.rule),
                "matched_sources": report.matched_sources,
                "violations": report
                    .violations
                    .iter()
                    .map(|violation| serde_json::json!({
                        "source": violation.source,
                        "target": violation.target,
                        "referenced_path": violation.referenced_path,
                        "line": violation.line,
                        "kind": violation.kind.as_str(),
                    }))
                    .collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>();

    let diagnostics = serde_json::json!({
        "total": evaluation.diagnostics.total,
        "by_kind": evaluation.diagnostics.by_kind,
        "samples": evaluation
            .diagnostics
            .samples
            .iter()
            .map(|sample| serde_json::json!({
                "source": sample.source,
                "line": sample.line,
                "kind": sample.kind,
                "subject": sample.subject,
                "detail": sample.detail,
            }))
            .collect::<Vec<_>>(),
        "other_diagnostics_unverified": evaluation.diagnostics.other_diagnostics_unverified,
        "fatal": evaluation.fatal,
    });

    let report = serde_json::json!({
        "version": 1,
        "root": evaluation.root.display().to_string(),
        "rules": rules,
        "diagnostics": diagnostics,
        "passed": evaluation.passed(),
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).expect("report contains serializable values")
    );
}
