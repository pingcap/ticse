// Copyright 2025 PingCAP, Inc.

use std::{cell::Cell, fmt, fs, path::PathBuf, process::Command, thread, time::Duration};

use anyhow::{Context, Result};
use futures::executor::block_on;
use lazy_static::lazy_static;
use serde_derive::Serialize;
use tikv_util::{error, future::paired_future_callback, info, time::Instant, warn};
use txn_types::TimeStamp;

use crate::{TryWaiter, tidb::ConnParams};

const OUTPUT_DIR: &str = "output";
const DIFF_CONFIG_FILE: &str = "diff_config.toml";
const SYNC_DIFF_INSPECTOR_BIN: &str = "/usr/bin/sync_diff_inspector";
const SYNCPOINT_SCHEMA: &str = "tidb_cdc";
const SYNCPOINT_TABLE: &str = "syncpoint_v1";
const ANY_SYNCPOINT_READY_QUERY: &str = "SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1";
const CHANGEFEED_SYNCPOINT_READY_QUERY: &str =
    "SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE changefeed = ?";

pub struct SyncDiffInspectorOptions {
    pub use_snapshot: bool,
    pub skip_non_existing_table: bool,
    /// Optional TiCDC changefeed ID used by sync_diff_inspector to select an
    /// auto snapshot from the matching syncpoint row.
    pub syncpoint_changefeed: Option<String>,
    pub log_level: String,
}

impl Default for SyncDiffInspectorOptions {
    fn default() -> Self {
        Self {
            use_snapshot: true,
            skip_non_existing_table: false,
            syncpoint_changefeed: None,
            log_level: "info".to_string(),
        }
    }
}

/// Wrapper of sync_diff_inspector https://github.com/pingcap/tidb-tools/tree/master/sync_diff_inspector
pub struct SyncDiffInspector {
    work_dir: PathBuf,
    log_level: String,
    syncpoint_changefeed: Option<String>,
}

impl SyncDiffInspector {
    /// `tables`: Can use wildcard, e.g. ["test.*"]
    pub fn new(
        work_dir: PathBuf,
        upstream: ConnParams,
        downstream: ConnParams,
        tables: Vec<String>,
        opts: SyncDiffInspectorOptions,
    ) -> Self {
        fs::create_dir_all(&work_dir).unwrap();
        let SyncDiffInspectorOptions {
            use_snapshot,
            skip_non_existing_table,
            syncpoint_changefeed,
            log_level,
        } = opts;
        let config = new_config(
            &work_dir,
            upstream,
            downstream,
            tables,
            use_snapshot,
            skip_non_existing_table,
            syncpoint_changefeed.clone(),
        );
        let toml = toml::to_string(&config).unwrap();
        let config_file = work_dir.join(DIFF_CONFIG_FILE);
        fs::write(config_file, toml).unwrap();

        Self {
            work_dir,
            log_level,
            syncpoint_changefeed,
        }
    }

    pub fn compare(&self) -> Result<CompareSummary> {
        let config_file = self.work_dir.join(DIFF_CONFIG_FILE);
        let mut cmd = Command::new(SYNC_DIFF_INSPECTOR_BIN);
        cmd.arg(format!("--config={}", config_file.display()))
            .arg(format!("--log-level={}", self.log_level));
        let output = cmd.output().expect("failed to execute sync_diff_inspector");

        let success = output.status.success();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        if success {
            info!(
                "sync_diff_inspector success";
                "stdout" => stdout.as_ref(),
                "stderr" => stderr.as_ref(),
                "changefeed" => ?self.syncpoint_changefeed,
            );
        } else {
            error!(
                "sync_diff_inspector failed";
                "stdout" => stdout.as_ref(),
                "stderr" => stderr.as_ref(),
                "changefeed" => ?self.syncpoint_changefeed,
            );
        }

        let summary_file = self.work_dir.join(OUTPUT_DIR).join("summary.txt");
        let mut summary = CompareSummary {
            success,
            syncpoint_changefeed: self.syncpoint_changefeed.clone(),
            ..Default::default()
        };
        let content = fs::read_to_string(&summary_file)
            .with_context(|| format!("read {}", summary_file.display()))?;
        parse_compare_summary(&content, &mut summary)
            .with_context(|| format!("parse {}", summary_file.display()))?;

        Ok(summary)
    }
}

/// Runs sync_diff_inspector once without background workers or syncpoint
/// snapshots.
pub fn compare_once(
    dir: PathBuf,
    upstream: ConnParams,
    downstream: ConnParams,
    filter_rules: Vec<String>,
    log_level: String,
) -> Result<CompareSummary> {
    let opts = SyncDiffInspectorOptions {
        use_snapshot: false,
        skip_non_existing_table: false,
        syncpoint_changefeed: None,
        log_level,
    };
    SyncDiffInspector::new(dir, upstream, downstream, filter_rules, opts).compare()
}

fn new_config(
    work_dir: &std::path::Path,
    upstream: ConnParams,
    downstream: ConnParams,
    tables: Vec<String>,
    use_snapshot: bool,
    skip_non_existing_table: bool,
    syncpoint_changefeed: Option<String>,
) -> Config {
    Config {
        check_thread_count: 4,
        export_fix_sql: true,
        check_struct_only: false,
        skip_non_existing_table,
        task: Task {
            output_dir: work_dir.join(OUTPUT_DIR).to_string_lossy().to_string(),
            target_check_tables: tables,
            syncpoint_changefeed,
            ..Default::default()
        },
        data_sources: DataSources {
            upstream: DbConfig::new(upstream, use_snapshot),
            downstream: DbConfig::new(downstream, use_snapshot),
        },
    }
}

// Diff config:
#[rustfmt::skip]
/*
check-thread-count = 4
export-fix-sql = true
check-struct-only = false

[task]
    output-dir = "output"
    source-instances = ["upstream"]
    target-instance = "downstream"
    target-check-tables = ["db.*"]
    syncpoint-changefeed = "ks2/random-cdc-000002-ks2"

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
    skip_non_existing_table: bool,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    syncpoint_changefeed: Option<String>,
}

impl Default for Task {
    fn default() -> Self {
        Self {
            output_dir: OUTPUT_DIR.into(),
            source_instances: vec!["upstream".to_string()],
            target_instance: "downstream".to_string(),
            target_check_tables: vec!["test.*".to_string()],
            syncpoint_changefeed: None,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct DataSources {
    upstream: DbConfig,
    downstream: DbConfig,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct DbConfig {
    host: String,
    port: u16,
    user: String,
    password: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot: Option<String>,
}

impl DbConfig {
    fn new(params: ConnParams, use_snapshot: bool) -> Self {
        Self {
            host: params.host,
            port: params.port,
            user: params.user,
            password: params.password,
            snapshot: use_snapshot.then(|| "auto".to_string()),
        }
    }
}

// Result summary:
#[rustfmt::skip]
/*
Summary



Source Database



host = "10.2.8.125"
port = 4444
user = "test8.root"
snapshot = "460427039207849984"

Target Databases



host = "10.2.8.125"
port = 4455
user = "root"
snapshot = "460427040118800384"

Comparison Result



The table structure and data in following tables are equivalent

+--------------------+---------+-----------+
|       TABLE        | UPCOUNT | DOWNCOUNT |
+--------------------+---------+-----------+
| `sbtest`.`sbtest1` |    1000 |      1000 |
| `sbtest`.`sbtest2` |    1000 |      1000 |
+--------------------+---------+-----------+



Time Cost: 35.593733ms
Average Speed: 10.556569MB/s
 */
#[derive(Default, PartialEq)]
pub struct CompareSummary {
    pub success: bool,
    pub syncpoint_changefeed: Option<String>,
    pub upstream_snapshot: Option<u64>,
    pub downstream_snapshot: Option<u64>,
}

impl fmt::Debug for CompareSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompareSummary")
            .field("success", &self.success)
            .field("changefeed", &self.syncpoint_changefeed)
            .field("upstream_snapshot", &self.upstream_snapshot)
            .field("downstream_snapshot", &self.downstream_snapshot)
            .finish()
    }
}

const SOURCE_DATABASE_SECTION: &str = "Source Database";
const TARGET_DATABASES_SECTION: &str = "Target Databases";

fn parse_compare_summary(content: &str, summary: &mut CompareSummary) -> Result<()> {
    lazy_static! {
        static ref SNAPSHOT_RE: regex::Regex =
            regex::Regex::new(r#"snapshot\s*=\s*"(\d+)""#).unwrap();
    }
    let mut section = "";
    for line in content.lines() {
        let line = line.trim();
        match line {
            SOURCE_DATABASE_SECTION => section = SOURCE_DATABASE_SECTION,
            TARGET_DATABASES_SECTION => section = TARGET_DATABASES_SECTION,
            line if line.starts_with("snapshot = ") => {
                let caps = SNAPSHOT_RE.captures(line).context("captures")?;
                let m = caps.get(1).unwrap();
                let snapshot = m.as_str().parse::<u64>().context("parse::u64")?;
                match section {
                    SOURCE_DATABASE_SECTION => summary.upstream_snapshot = Some(snapshot),
                    TARGET_DATABASES_SECTION => summary.downstream_snapshot = Some(snapshot),
                    _ => {}
                }
            }
            _ => {}
        }
    }

    Ok(())
}

pub enum SyncDiffTask {
    Compare(Box<dyn FnOnce(Option<CompareSummary>) + Send>),
    WaitReady(Box<dyn FnOnce(()) + Send>),
    Stop(Box<dyn FnOnce(()) + Send>),

    /// To skip the assertion of compare result UNTIL the
    /// `CompareSummary.upstream_snapshot` >= `SkipUntil.snapshot`.
    ///
    /// When changefeed is paused & resumed, TiCDC will sync from the latest
    /// checkpoint. In this case, changes will be replayed from the checkpoint
    /// to last actual sync point, and the upstream & downstream will not be
    /// identical during this process.
    SkipUntil {
        snapshot: u64,
        cb: Box<dyn FnOnce(()) + Send>,
    },
}

pub struct SyncDiffer {
    task_tx: tikv_util::mpsc::Sender<SyncDiffTask>,
    syncpoint_changefeed: Option<String>,
}

impl SyncDiffer {
    /// Creates a background sync-diff runner.
    pub fn new(
        work_dir: PathBuf,
        upstream: ConnParams,
        downstream: ConnParams,
        tables: Vec<String>,
        syncpoint_changefeed: Option<String>,
        compare_interval: Duration,
        log_level: String,
    ) -> Self {
        fs::create_dir_all(&work_dir).unwrap();

        let downstream_cp = downstream.clone();
        let wait_syncpoint_changefeed = syncpoint_changefeed.clone();
        let runner_syncpoint_changefeed = syncpoint_changefeed.clone();
        let wait_syncpoint_task = thread::spawn(move || {
            wait_syncpoint_table(
                &downstream_cp,
                wait_syncpoint_changefeed,
                Duration::from_secs(180),
            )
        });

        let (task_tx, task_rx) = tikv_util::mpsc::unbounded();
        thread::spawn(move || {
            // Tolerate the error when the "create table" has not been synced.
            let skip_non_existing_table = true;
            let opts = SyncDiffInspectorOptions {
                skip_non_existing_table,
                syncpoint_changefeed: runner_syncpoint_changefeed.clone(),
                log_level,
                ..Default::default()
            };
            let sync_diff_inspector =
                SyncDiffInspector::new(work_dir, upstream, downstream, tables, opts);

            let mut runner = SyncDiffRunner {
                sync_diff_inspector,
                task_rx,
                compare_interval,
                skip_until_snapshot: None,
                syncpoint_changefeed: runner_syncpoint_changefeed,
                wait_syncpoint_task: Some(wait_syncpoint_task),
            };
            runner.run();
        });

        Self {
            task_tx,
            syncpoint_changefeed,
        }
    }

    pub async fn compare(&self) -> Option<CompareSummary> {
        let (cb, fut) = paired_future_callback();
        self.task_tx
            .send(SyncDiffTask::Compare(Box::new(cb)))
            .unwrap();
        fut.await.unwrap()
    }

    /// Waits until the downstream syncpoint table contains a row matching the
    /// configured changefeed, or any syncpoint row when no changefeed is set.
    pub async fn wait_ready(&self) {
        let (cb, fut) = paired_future_callback();
        self.task_tx
            .send(SyncDiffTask::WaitReady(Box::new(cb)))
            .unwrap();
        fut.await.unwrap();
    }

    pub async fn stop(&self) {
        let (cb, fut) = paired_future_callback();
        self.task_tx.send(SyncDiffTask::Stop(Box::new(cb))).unwrap();
        fut.await.unwrap();
    }

    pub async fn skip_until(&self, snapshot: u64) {
        let (cb, fut) = paired_future_callback();
        self.task_tx
            .send(SyncDiffTask::SkipUntil {
                snapshot,
                cb: Box::new(cb),
            })
            .unwrap();
        fut.await.unwrap();
    }

    #[track_caller]
    pub fn must_wait_sync_to(
        &self,
        sync_ts: u64,
        wait_timeout: Duration,
        no_progress_timeout: Duration,
        retry_interval: Duration,
    ) {
        let last_upstream_snapshot = Cell::new(0);
        let mut last_upstream_time = Instant::now_coarse();

        TryWaiter::timeout_dur(wait_timeout)
            .interval_dur(retry_interval)
            .must_wait(
                || {
                    let Some(summary) = block_on(self.compare()) else {
                        return false;
                    };
                    info!("sync_diff: compare result: {:?}", summary; "sync_ts" => sync_ts);
                    assert!(summary.success);

                    let upstream_snapshot = summary.upstream_snapshot.unwrap_or_default();
                    let ok = upstream_snapshot >= sync_ts;
                    if !ok {
                        if last_upstream_snapshot.get() != upstream_snapshot {
                            last_upstream_snapshot.set(upstream_snapshot);
                            last_upstream_time = Instant::now_coarse();
                        } else {
                            let elapsed = last_upstream_time.saturating_elapsed();
                            if elapsed > no_progress_timeout {
                                panic!(
                                    "sync_diff: no progress for {:?}, snapshot {}, changefeed {:?}",
                                    elapsed,
                                    upstream_snapshot,
                                    self.syncpoint_changefeed.as_ref(),
                                );
                            }
                        }
                    }
                    ok
                },
                || {
                    let last_snapshot = last_upstream_snapshot.get();
                    let lag = Duration::from_millis(
                        TimeStamp::from(sync_ts.saturating_sub(last_snapshot)).physical(),
                    );
                    format!(
                        "sync_diff: wait sync to {sync_ts} timeout, lag: {lag:?}, \
                        last_snapshot: {last_snapshot}, changefeed {:?}",
                        self.syncpoint_changefeed.as_ref(),
                    )
                },
            );
    }
}

struct SyncDiffRunner {
    sync_diff_inspector: SyncDiffInspector,
    task_rx: tikv_util::mpsc::Receiver<SyncDiffTask>,
    compare_interval: Duration,
    skip_until_snapshot: Option<u64>,
    syncpoint_changefeed: Option<String>,
    wait_syncpoint_task: Option<thread::JoinHandle<Result<()>>>,
}

impl SyncDiffRunner {
    fn run(&mut self) {
        loop {
            if let Ok(task) = self.task_rx.recv_timeout(self.compare_interval) {
                match task {
                    SyncDiffTask::Compare(cb) => {
                        self.wait_syncpoint_task_finished_blocking();
                        let summary = self.compare();
                        cb(summary);
                    }
                    SyncDiffTask::WaitReady(cb) => {
                        self.wait_syncpoint_task_finished_blocking();
                        cb(());
                    }
                    SyncDiffTask::Stop(cb) => {
                        self.wait_syncpoint_task_finished_blocking();
                        cb(());
                        return;
                    }
                    SyncDiffTask::SkipUntil { snapshot, cb } => {
                        info!(
                            "sync_diff_inspector: pause until {}", snapshot;
                            "changefeed" => ?self.syncpoint_changefeed,
                        );
                        self.skip_until_snapshot = Some(snapshot);
                        cb(());
                    }
                }
            } else {
                if !self.try_wait_syncpoint_task_finished() {
                    warn!(
                        "sync_diff_inspector: syncpoint table not ready, skip periodic compare";
                        "changefeed" => ?self.syncpoint_changefeed,
                    );
                    continue;
                }
                let Some(summary) = self.compare() else {
                    continue;
                };
                info!("sync_diff_inspector compare"; "summary" => ?summary);
                assert!(summary.success);
            }
        }
    }

    fn wait_syncpoint_task_finished_blocking(&mut self) {
        let Some(handle) = self.wait_syncpoint_task.take() else {
            return;
        };
        match handle.join() {
            Ok(res) => res.unwrap_or_else(|e| panic!("wait syncpoint table failed: {e:#}")),
            Err(panic_err) => std::panic::resume_unwind(panic_err),
        }
    }

    fn try_wait_syncpoint_task_finished(&mut self) -> bool {
        let Some(handle) = self.wait_syncpoint_task.as_ref() else {
            return true;
        };
        if !handle.is_finished() {
            return false;
        }
        self.wait_syncpoint_task_finished_blocking();
        true
    }

    /// Return `None` when the snapshot of compare result is skipped.
    fn compare(&mut self) -> Option<CompareSummary> {
        let summary = self.sync_diff_inspector.compare().unwrap();
        if let (Some(skip_until), Some(upstream_snapshot)) =
            (self.skip_until_snapshot, summary.upstream_snapshot)
        {
            if upstream_snapshot <= skip_until {
                info!("sync_diff_inspector compare skipped"; "summary" => ?summary, "skip_until" => skip_until);
                return None;
            } else {
                self.skip_until_snapshot = None;
            }
        }
        Some(summary)
    }
}

fn wait_syncpoint_table(
    downstream: &ConnParams,
    syncpoint_changefeed: Option<String>,
    timeout: Duration,
) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("build tokio runtime")?;

    runtime.block_on(async move {
        let start = Instant::now_coarse();
        let mut pool: Option<sqlx::MySqlPool> = None;

        loop {
            if start.saturating_elapsed() > timeout {
                return Err(anyhow::anyhow!(
                    "wait syncpoint table timeout: {SYNCPOINT_SCHEMA}.{SYNCPOINT_TABLE} \
                        is not ready after {:?} (downstream {}:{}, changefeed {:?})",
                    timeout,
                    downstream.host,
                    downstream.port,
                    syncpoint_changefeed.as_ref(),
                ));
            }

            if pool.is_none() {
                let mut opts = sqlx::mysql::MySqlConnectOptions::new()
                    .host(&downstream.host)
                    .port(downstream.port)
                    .username(&downstream.user)
                    .database("information_schema");
                if !downstream.password.is_empty() {
                    opts = opts.password(&downstream.password);
                }
                match sqlx::mysql::MySqlPoolOptions::new()
                    .max_connections(1)
                    .connect_with(opts)
                    .await
                {
                    Ok(p) => pool = Some(p),
                    Err(e) => {
                        info!(
                            "wait syncpoint table: connect downstream tidb failed, retrying";
                            "err" => ?e,
                            "host" => &downstream.host,
                            "port" => downstream.port,
                            "changefeed" => ?syncpoint_changefeed,
                        );
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }

            let query = syncpoint_ready_query(syncpoint_changefeed.as_deref());
            let mut query = sqlx::query_scalar::<_, i64>(query);
            if let Some(changefeed) = syncpoint_changefeed.as_deref() {
                query = query.bind(changefeed);
            }
            let syncpoint_rows = match query.fetch_one(pool.as_ref().unwrap()).await {
                Ok(v) => v,
                Err(e) => {
                    info!(
                        "wait syncpoint table: query failed, retrying";
                        "err" => ?e,
                        "host" => &downstream.host,
                        "port" => downstream.port,
                        "changefeed" => ?syncpoint_changefeed,
                    );
                    pool = None;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };

            if syncpoint_rows > 0 {
                info!(
                    "wait syncpoint table: table is ready";
                    "table" => format!("{SYNCPOINT_SCHEMA}.{SYNCPOINT_TABLE}"),
                    "host" => &downstream.host,
                    "port" => downstream.port,
                    "changefeed" => ?syncpoint_changefeed,
                    "rows" => syncpoint_rows,
                    "elapsed" => ?start.saturating_elapsed(),
                );
                return Ok(());
            }

            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

fn syncpoint_ready_query(syncpoint_changefeed: Option<&str>) -> &'static str {
    if syncpoint_changefeed.is_some() {
        CHANGEFEED_SYNCPOINT_READY_QUERY
    } else {
        ANY_SYNCPOINT_READY_QUERY
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshotless_config_omits_snapshot_and_syncpoint() {
        let dir = tempfile::tempdir().unwrap();
        let upstream = ConnParams {
            host: "127.0.0.1".to_string(),
            port: 4000,
            user: "root".to_string(),
            password: "".to_string(),
        };
        let downstream = ConnParams {
            host: "127.0.0.1".to_string(),
            port: 5000,
            user: "root".to_string(),
            password: "".to_string(),
        };
        let config = new_config(
            dir.path(),
            upstream,
            downstream,
            vec!["`tpcc_ks1`.*".to_string()],
            false,
            false,
            None,
        );
        let toml = toml::to_string(&config).unwrap();

        assert!(toml.contains("skip-non-existing-table = false"));
        assert!(toml.contains(r#"target-check-tables = ["`tpcc_ks1`.*"]"#));
        assert!(!toml.contains("snapshot"));
        assert!(!toml.contains("syncpoint-changefeed"));
    }

    #[test]
    fn test_parse_compare_summary() {
        #[rustfmt::skip]
        let content = r#"
Summary



Source Database



host = "10.2.8.125"
port = 4444
user = "test8.root"
snapshot = "460427039207849984"

Target Databases



host = "10.2.8.125"
port = 4455
user = "root"
snapshot = "460427040118800384"

Comparison Result



The table structure and data in following tables are equivalent

+--------------------+---------+-----------+
|       TABLE        | UPCOUNT | DOWNCOUNT |
+--------------------+---------+-----------+
| `sbtest`.`sbtest1` |    1000 |      1000 |
| `sbtest`.`sbtest2` |    1000 |      1000 |
+--------------------+---------+-----------+



Time Cost: 35.593733ms
Average Speed: 10.556569MB/s
"#;

        let mut summary = CompareSummary {
            success: true,
            ..Default::default()
        };
        parse_compare_summary(content, &mut summary).unwrap();
        let expect = CompareSummary {
            success: true,
            syncpoint_changefeed: None,
            upstream_snapshot: Some(460427039207849984),
            downstream_snapshot: Some(460427040118800384),
        };
        assert_eq!(summary, expect);
    }

    #[test]
    fn test_syncpoint_ready() {
        assert_eq!(syncpoint_ready_query(None), ANY_SYNCPOINT_READY_QUERY);
        assert_eq!(
            syncpoint_ready_query(Some("ks1/random-cdc-000003-ks1")),
            CHANGEFEED_SYNCPOINT_READY_QUERY,
        );
    }
}
