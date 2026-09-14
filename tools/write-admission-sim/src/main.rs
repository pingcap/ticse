// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

mod config;
mod simulation;

include!(concat!(env!("OUT_DIR"), "/production.rs"));

use std::{convert::TryFrom, env, error::Error, fs, path::PathBuf};

use config::Config;
use controller::Mode;
use serde::Serialize;

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    model: &'static str,
    controller_source: &'static str,
    controller_sha256: &'static str,
    simulator_sha256: &'static str,
    config: Config,
    runs: Vec<simulation::Run>,
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let mut config = Config::default();
    let mut mode = "compare".to_owned();
    let mut output = PathBuf::from("target/write-admission-sim");
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            println!(
                "write-admission-sim [--config FILE.json] [--mode off|dryrun|auto|compare|all] [--output DIRECTORY]\nNo cluster access. compare runs Off and Auto with identical model configuration.\nCSE_SOURCE_ROOT optionally selects the production checkout at BUILD time."
            );
            return Ok(());
        }
        let value = args.next().ok_or("option needs a value")?;
        match arg.as_str() {
            "--config" => config = serde_json::from_str(&fs::read_to_string(value)?)?,
            "--mode" => mode = value,
            "--output" => output = value.into(),
            _ => return Err(format!("unknown option {arg}").into()),
        }
    }
    config.validate()?;
    let modes = match mode.as_str() {
        "compare" => vec![Mode::Off, Mode::Auto],
        "all" => vec![Mode::Off, Mode::DryRun, Mode::Auto],
        other => vec![Mode::try_from(other)?],
    };
    let mut runs = Vec::new();
    for mode in modes {
        let run = simulation::run(&config, mode)?;
        println!(
            "{}: virtual={:.3}s events={} drained={} transitions={}",
            run.mode,
            run.elapsed_virtual_ms / 1_000.0,
            run.event_count,
            run.fully_drained,
            run.transitions.len()
        );
        for phase in &run.phases {
            for tenant in &phase.tenants {
                println!(
                    "  [{:.1},{:.1})s {}: QPS={:.1} P99={}ms admission_mean={}ms",
                    phase.start_ms / 1_000.0,
                    phase.end_ms / 1_000.0,
                    tenant.tenant,
                    tenant.completed_qps,
                    tenant
                        .latency
                        .p99_ms
                        .map_or("N/A".into(), |v| format!("{v:.3}")),
                    tenant
                        .admission_wait
                        .mean_ms
                        .map_or("N/A".into(), |v| format!("{v:.3}"))
                );
            }
        }
        runs.push(run);
    }
    let report = Report {
        schema_version: 1,
        model: "deterministic synthetic write pipeline; not measured TiKV/SQL latency or physical IO",
        controller_source: env!("CONTROLLER_SOURCE"),
        controller_sha256: env!("CONTROLLER_SHA256"),
        simulator_sha256: env!("SIMULATOR_SHA256"),
        config,
        runs,
    };
    fs::create_dir_all(&output)?;
    fs::write(
        output.join("report.json"),
        serde_json::to_string_pretty(&report)?,
    )?;
    let embedded = serde_json::to_string(&report)?
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e");
    fs::write(
        output.join("report.html"),
        include_str!("../templates/report.html").replace("__REPORT_JSON__", &embedded),
    )?;
    println!("report: {}", output.join("report.html").display());
    Ok(())
}
