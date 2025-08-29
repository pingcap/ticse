// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, path::PathBuf, process::Command};

use anyhow::Result;
use serde_derive::Serialize;

use crate::tidb::ConnParams;

/// Wrapper of sync_diff_inspector https://github.com/pingcap/tidb-tools/tree/master/sync_diff_inspector
pub struct SyncDiffInspector {
    work_dir: PathBuf,
}

pub struct CompareResult {
    pub db0_ts: Option<u64>,
    pub db1_ts: Option<u64>,
}

impl SyncDiffInspector {
    /// `tables`: Can use wildcard, e.g. ["sbtest.*"]
    pub fn new(
        work_dir: PathBuf,
        db0: ConnParams,
        db1: ConnParams,
        tables: Vec<String>,
        use_snapshot: bool,
    ) -> Self {
        let config = Config {
            check_thread_count: 4,
            export_fix_sql: true,
            check_struct_only: false,
            task: Task {
                output_dir: work_dir.join("output").to_string_lossy().to_string(),
                source_instances: vec!["db0".to_string()],
                target_instance: "db1".to_string(),
                target_check_tables: tables.clone(),
            },
            data_sources: DataSources {
                db0: DbConfig::new(db0, use_snapshot),
                db1: DbConfig::new(db1, use_snapshot),
            },
        };
        let toml = toml::to_string(&config).unwrap();
        let config_file = work_dir.join("diff_config.toml");
        fs::write(config_file, toml).unwrap();

        Self { work_dir }
    }

    pub fn compare(&self) -> Result<CompareResult> {
        let config_file = self.work_dir.join("diff_config.toml");
        let mut cmd = Command::new("sync_diff_inspector");
        cmd.arg(format!("--config={}", config_file.display()));
        let output = cmd.output().expect("failed to execute sync_diff_inspector");
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            println!("sync_diff_inspector output: {}", stdout);
            // Parse timestamps from output if needed
            Ok(CompareResult {
                db0_ts: None,
                db1_ts: None,
            }) // Placeholder
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            eprintln!("sync_diff_inspector error: {}", stderr);
            Err(anyhow::anyhow!("sync_diff_inspector failed"))
        }
    }
}

#[rustfmt::skip]
/*
# diff Configuration.

check-thread-count = 4
export-fix-sql = true
check-struct-only = false

[task]
    output-dir = "output"
    source-instances = ["upstream"]
    target-instance = "downstream"
    target-check-tables = ["sbtest.*"]

[data-sources]
[data-sources.upstream]
    host = "10.2.8.125"
    port = 4444
    user = "test8.root"
    password = ""
    snapshot = "auto"

[data-sources.downstream]
    host = "10.2.8.125"
    port = 4455
    user = "root"
    password = ""
    snapshot = "auto"
 */
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct Config {
    check_thread_count: u32,
    export_fix_sql: bool,
    check_struct_only: bool,
    task: Task,
    data_sources: DataSources,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct Task {
    output_dir: String,
    source_instances: Vec<String>,
    target_instance: String,
    target_check_tables: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct DataSources {
    db0: DbConfig,
    db1: DbConfig,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct DbConfig {
    host: String,
    port: u16,
    user: String,
    password: String,
    snapshot: String,
}

impl DbConfig {
    fn new(params: ConnParams, use_snapshot: bool) -> Self {
        Self {
            host: params.host,
            port: params.port,
            user: params.user,
            password: params.password,
            snapshot: if use_snapshot {
                "auto".to_string()
            } else {
                "".to_string()
            },
        }
    }
}
