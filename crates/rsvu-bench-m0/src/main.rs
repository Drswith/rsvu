#![forbid(unsafe_code)]
//! CLI entrypoint for `rsvu-bench-m0` (`redact-bench` and `window-calib`).

use rsvu_bench_m0::error::BenchError;
use rsvu_bench_m0::redaction::run_redaction_benchmark;
use rsvu_bench_m0::window_calib::run_window_calibration;
use std::path::PathBuf;
use std::process::ExitCode;

fn run() -> Result<(), BenchError> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        return Err(BenchError::InvalidArgs(
            "usage: rsvu-bench-m0 <redact-bench|window-calib> [--frozen-root <path>] [--runs <n>]"
                .to_owned(),
        ));
    }

    let cmd = args[1].as_str();
    let mut frozen_root = PathBuf::from("fixtures/frozen/v1");
    let mut runs = 20usize;

    let mut i = 2usize;
    while i < args.len() {
        match args[i].as_str() {
            "--frozen-root" => {
                let Some(val) = args.get(i + 1) else {
                    return Err(BenchError::InvalidArgs(
                        "--frozen-root requires a path".to_owned(),
                    ));
                };
                frozen_root = PathBuf::from(val);
                i += 2;
            }
            "--runs" => {
                let Some(val) = args.get(i + 1) else {
                    return Err(BenchError::InvalidArgs(
                        "--runs requires an integer".to_owned(),
                    ));
                };
                runs = val
                    .parse::<usize>()
                    .map_err(|_| BenchError::InvalidArgs(format!("invalid --runs value: {val}")))?;
                if runs == 0 {
                    return Err(BenchError::InvalidArgs("--runs must be >= 1".to_owned()));
                }
                i += 2;
            }
            other => {
                return Err(BenchError::InvalidArgs(format!("unknown flag: {other}")));
            }
        }
    }

    let json = match cmd {
        "redact-bench" => {
            let report = run_redaction_benchmark(&frozen_root, runs)?;
            serde_json::to_string_pretty(&report)
                .map_err(|e| BenchError::InvalidArgs(e.to_string()))?
        }
        "window-calib" => {
            let report = run_window_calibration(&frozen_root)?;
            serde_json::to_string_pretty(&report)
                .map_err(|e| BenchError::InvalidArgs(e.to_string()))?
        }
        other => {
            return Err(BenchError::InvalidArgs(format!(
                "unknown subcommand: {other}"
            )));
        }
    };

    println!("{json}");
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("rsvu-bench-m0 error: {err}");
            ExitCode::FAILURE
        }
    }
}
