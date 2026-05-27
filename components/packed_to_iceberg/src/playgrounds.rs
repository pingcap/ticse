// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#![allow(dead_code)]

use std::{
    env, fs,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use ::schema::schema::{DbInfo, TableInfo};
use ::test_util as tikv_test_util;
use cloud_encryption::MasterKey;
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use protobuf::Message;
use txn_types::TimeStamp;
use uuid::Uuid;

use super::*;
use crate::{
    parquet_files::PlaygroundParquetEncodeProfile,
    test_util::{StoredPublishedIcebergTable, block_on},
    utils::Range,
};

const PLAYGROUND_PROFILE_ROW_LIMIT: usize = 500_000;
const PLAYGROUND_SCHEMA_WAREHOUSE_ROOT: &str = "_packed_to_iceberg_playground_schema_read";

fn playground_context_config(
    packed: &PackedBackup,
    warehouse_root: &str,
) -> PackedExportContextConfig {
    let mut config = PackedExportContextConfig {
        read_ts: TimeStamp::new(packed.backup_ts),
        master_key: MasterKey::new(&[7u8; 32]),
        warehouse_root_object_key: warehouse_root.to_owned(),
        ..Default::default()
    };
    if let Ok(value) = env::var("PACKED_TO_ICEBERG_PLAYGROUND_MAX_ARROW_BATCH_SIZE_BYTES") {
        config.max_arrow_batch_size_bytes = value.parse().unwrap();
    }
    config
}

fn playground_export_context(
    packed: &PackedBackup,
    dfs: Arc<dyn Dfs>,
    warehouse_root: &str,
) -> PackedExportContext {
    PackedExportContext::new(
        packed,
        dfs,
        playground_context_config(packed, warehouse_root),
    )
    .unwrap()
}

fn get_packed_backup_meta_by_object_key(
    dfs: &dyn Dfs,
    object_key: &str,
) -> kvengine::dfs::Result<PackedBackup> {
    let data = dfs.get_runtime().block_on(dfs.get_object(
        object_key.to_owned(),
        object_key.to_owned(),
        engine_traits::GetObjectOptions::default(),
    ))?;
    let mut packed_backup = PackedBackup::default();
    packed_backup.merge_from_bytes(&data).map_err(|e| {
        kvengine::dfs::Error::Other(format!(
            "Incorrect packed backup data from s3 {}, err {}",
            object_key, e
        ))
    })?;
    Ok(packed_backup)
}

#[derive(Debug)]
struct PlaygroundTpccTableExportReport {
    table_name: String,
    shard_count: usize,
    parquet_files: usize,
    row_count: u64,
    parquet_bytes: u64,
    max_parquet_file_rows: u64,
    max_parquet_file_bytes: u64,
    elapsed: Duration,
    metadata_location: String,
    data_file_stats: Vec<ParquetFileStat>,
}

struct PlaygroundPublishedManifestStats {
    parquet_files: usize,
    row_count: u64,
    parquet_bytes: u64,
    max_parquet_file_rows: u64,
    max_parquet_file_bytes: u64,
}

#[derive(Debug)]
struct PlaygroundTpccCpuProfileReport {
    table_name: String,
    shard_count: usize,
    row_limit: usize,
    scan: PlaygroundScanDecodeProfile,
    parquet: PlaygroundParquetEncodeProfile,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlaygroundScanDecodeProfileMode {
    Detailed,
    OuterOnly,
}

impl Default for PlaygroundScanDecodeProfileMode {
    fn default() -> Self {
        Self::OuterOnly
    }
}

impl PlaygroundScanDecodeProfileMode {
    fn label(self) -> &'static str {
        match self {
            Self::Detailed => "detailed",
            Self::OuterOnly => "outer_only",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct PlaygroundScanDecodeProfile {
    mode: PlaygroundScanDecodeProfileMode,
    row_count: u64,
    key_bytes: u64,
    value_bytes: u64,
    scanner_elapsed: Duration,
    callback_elapsed: Duration,
    keyspace_strip_elapsed: Duration,
    record_key_check_elapsed: Duration,
    row_value_cut_elapsed: Duration,
    row_value_cut_setup_elapsed: Duration,
    row_value_cut_call_elapsed: Duration,
    common_handle_decode_elapsed: Duration,
    int_handle_decode_elapsed: Duration,
    column_materialize_elapsed: Duration,
    row_cols_dict_get_elapsed: Duration,
    column_value_decode_elapsed: Duration,
    row_value_v2_conversion_sampled_elapsed: Duration,
    row_value_v2_conversion_sampled_values: u64,
    row_value_v2_conversion_values: u64,
    row_value_datum_decode_sampled_elapsed: Duration,
    row_value_datum_decode_sampled_values: u64,
    row_value_datum_decode_values: u64,
    common_handle_materialize_sampled_elapsed: Duration,
    common_handle_materialize_sampled_values: u64,
    common_handle_materialize_values: u64,
    int_handle_materialize_sampled_elapsed: Duration,
    int_handle_materialize_sampled_values: u64,
    int_handle_materialize_values: u64,
    column_direct_push_sampled_elapsed: Duration,
    column_direct_push_sampled_values: u64,
    column_direct_push_values: u64,
    row_value_direct_push_sampled_elapsed: Duration,
    row_value_direct_push_sampled_values: u64,
    row_value_direct_push_values: u64,
    handle_direct_push_sampled_elapsed: Duration,
    handle_direct_push_sampled_values: u64,
    handle_direct_push_values: u64,
    column_append_elapsed: Duration,
    column_append_shape_check_elapsed: Duration,
    column_append_value_push_elapsed: Duration,
}

impl PlaygroundScanDecodeProfile {
    fn scanner_outside_callback_elapsed(&self) -> Duration {
        self.scanner_elapsed.saturating_sub(self.callback_elapsed)
    }

    fn column_materialize_overhead_elapsed(&self) -> Duration {
        self.column_materialize_elapsed
            .saturating_sub(self.column_value_decode_elapsed)
    }

    fn column_materialize_non_lookup_overhead_elapsed(&self) -> Duration {
        self.column_materialize_overhead_elapsed()
            .saturating_sub(self.row_cols_dict_get_elapsed)
    }

    fn row_value_v2_conversion_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.row_value_v2_conversion_sampled_elapsed,
            self.row_value_v2_conversion_values,
            self.row_value_v2_conversion_sampled_values,
        )
    }

    fn row_value_datum_decode_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.row_value_datum_decode_sampled_elapsed,
            self.row_value_datum_decode_values,
            self.row_value_datum_decode_sampled_values,
        )
    }

    fn column_value_decode_unattributed_elapsed(&self) -> Duration {
        self.column_value_decode_elapsed
            .saturating_sub(self.row_value_v2_conversion_estimated_elapsed())
            .saturating_sub(self.row_value_datum_decode_estimated_elapsed())
    }

    fn common_handle_materialize_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.common_handle_materialize_sampled_elapsed,
            self.common_handle_materialize_values,
            self.common_handle_materialize_sampled_values,
        )
    }

    fn int_handle_materialize_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.int_handle_materialize_sampled_elapsed,
            self.int_handle_materialize_values,
            self.int_handle_materialize_sampled_values,
        )
    }

    fn handle_materialize_estimated_elapsed(&self) -> Duration {
        self.common_handle_materialize_estimated_elapsed()
            .saturating_add(self.int_handle_materialize_estimated_elapsed())
    }

    fn column_direct_push_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.column_direct_push_sampled_elapsed,
            self.column_direct_push_values,
            self.column_direct_push_sampled_values,
        )
    }

    fn row_value_direct_push_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.row_value_direct_push_sampled_elapsed,
            self.row_value_direct_push_values,
            self.row_value_direct_push_sampled_values,
        )
    }

    fn handle_direct_push_estimated_elapsed(&self) -> Duration {
        scaled_profile_duration(
            self.handle_direct_push_sampled_elapsed,
            self.handle_direct_push_values,
            self.handle_direct_push_sampled_values,
        )
    }

    fn materialize_unattributed_after_direct_push_estimate_elapsed(&self) -> Duration {
        self.column_materialize_non_lookup_overhead_elapsed()
            .saturating_sub(self.column_direct_push_estimated_elapsed())
    }

    fn materialize_control_flow_estimated_elapsed(&self) -> Duration {
        self.materialize_unattributed_after_direct_push_estimate_elapsed()
            .saturating_sub(self.handle_materialize_estimated_elapsed())
    }

    fn records_inner_materialize_detail(&self) -> bool {
        false
    }

    fn column_append_other_overhead_elapsed(&self) -> Duration {
        self.column_append_elapsed
            .saturating_sub(self.column_append_shape_check_elapsed)
            .saturating_sub(self.column_append_value_push_elapsed)
    }
}

fn scaled_profile_duration(elapsed: Duration, numerator: u64, denominator: u64) -> Duration {
    if numerator == 0 || denominator == 0 {
        return Duration::ZERO;
    }
    let nanos = elapsed.as_nanos().saturating_mul(numerator as u128) / denominator as u128;
    Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
}

#[derive(Clone, Copy, Debug, Default)]
struct PlaygroundProcessMemory {
    rss_kib: u64,
    hwm_kib: u64,
    size_kib: u64,
    peak_kib: u64,
}

fn playground_process_memory() -> PlaygroundProcessMemory {
    fs::read_to_string("/proc/self/status")
        .map(|status| playground_process_memory_from_status(&status))
        .unwrap_or_default()
}

fn playground_process_memory_from_status(status: &str) -> PlaygroundProcessMemory {
    let mut memory = PlaygroundProcessMemory::default();
    for line in status.lines() {
        if let Some(value) = playground_status_kib(line, "VmRSS:") {
            memory.rss_kib = value;
        } else if let Some(value) = playground_status_kib(line, "VmHWM:") {
            memory.hwm_kib = value;
        } else if let Some(value) = playground_status_kib(line, "VmSize:") {
            memory.size_kib = value;
        } else if let Some(value) = playground_status_kib(line, "VmPeak:") {
            memory.peak_kib = value;
        }
    }
    memory
}

fn playground_status_kib(line: &str, label: &str) -> Option<u64> {
    line.strip_prefix(label)?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn playground_pipeline_perf_log_path() -> Option<String> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PIPELINE_PERF_PATH").ok()
}

fn playground_pipeline_perf_event_line(
    started: Instant,
    state: &DataFilePipelineState,
    perf_event: &PipelinePerfEvent,
) -> String {
    let elapsed = perf_event
        .at
        .checked_duration_since(started)
        .unwrap_or(Duration::ZERO);
    format!(
        "PipelinePerfEvent elapsed_seconds={:.6} scan_tasks_remaining={} scan_tasks_in_flight={} kind={:?}",
        elapsed.as_secs_f64(),
        state.scan_tasks_remaining,
        state.scan_tasks_in_flight,
        perf_event.kind,
    )
}

fn write_playground_pipeline_perf_log(
    path: &str,
    table_name: &str,
    memory_budget_bytes: usize,
    events: &[String],
) {
    use std::fmt::Write;

    let mut output = String::new();
    writeln!(&mut output, "table={table_name}").unwrap();
    writeln!(&mut output, "memory_budget_bytes={memory_budget_bytes}").unwrap();
    writeln!(&mut output, "pipeline_perf_event_count={}", events.len()).unwrap();
    for event in events {
        writeln!(&mut output, "{event}").unwrap();
    }
    if let Some(parent) = std::path::Path::new(path).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, output).unwrap();
    eprintln!(
        "Playground pipeline_perf_events table={} events={} memory_budget_bytes={} file={}",
        table_name,
        events.len(),
        memory_budget_bytes,
        path,
    );
}

fn expected_tpcc_business_table_names() -> std::collections::BTreeSet<String> {
    [
        "warehouse",
        "district",
        "customer",
        "history",
        "new_order",
        "orders",
        "order_line",
        "stock",
        "item",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

fn real_tpcc_business_table_names(dbs: &[DbInfo]) -> Vec<(String, String)> {
    let mut targets = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| is_tpcc_business_table_name(&table.name.o))
                .map(move |table| (db.name.o.clone(), table.name.o.clone()))
        })
        .collect::<Vec<_>>();
    targets.sort_by_key(|(database_name, table_name)| {
        (
            tpcc_scaleout_priority(table_name),
            database_name.clone(),
            table_name.clone(),
        )
    });
    targets
}

fn playground_profile_row_limit() -> usize {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_ROW_LIMIT")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(PLAYGROUND_PROFILE_ROW_LIMIT)
}

fn playground_scan_decode_profile_mode() -> PlaygroundScanDecodeProfileMode {
    match env::var("PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE").as_deref() {
        Ok("outer_only") | Ok("outer") => PlaygroundScanDecodeProfileMode::OuterOnly,
        Ok("detailed") | Ok("detail") | Err(_) => PlaygroundScanDecodeProfileMode::Detailed,
        Ok(value) => panic!("unsupported PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE={value}"),
    }
}

fn resolve_real_tpcc_business_table(
    ctx: &mut PackedExportContext,
    dbs: &[DbInfo],
    table_name: &str,
) -> ResolvedExportTable {
    let (database_name, table_name) = real_tpcc_business_table_names(dbs)
        .into_iter()
        .find(|(_, target_table)| target_table.eq_ignore_ascii_case(table_name))
        .unwrap_or_else(|| panic!("real TPCC300 backup should expose test.{table_name}"));
    block_on(ctx.load_resolved_export_tables({
        let database_name = database_name.to_lowercase();
        let table_name = table_name.to_lowercase();
        move |db, table| {
            db.name.l.as_str() == database_name.as_str()
                && table.name.l.as_str() == table_name.as_str()
        }
    }))
    .unwrap()
    .remove(0)
}

fn playground_published_manifest_stats(
    published: &StoredPublishedIcebergTable,
) -> PlaygroundPublishedManifestStats {
    PlaygroundPublishedManifestStats {
        parquet_files: published.manifest.entries().len(),
        row_count: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.record_count())
            .sum(),
        parquet_bytes: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.file_size_in_bytes())
            .sum(),
        max_parquet_file_rows: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.record_count())
            .max()
            .unwrap_or(0),
        max_parquet_file_bytes: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.file_size_in_bytes())
            .max()
            .unwrap_or(0),
    }
}

fn publish_playground_tpcc_table_facts(
    _dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
) -> PublishedIcebergTableFacts {
    let warehouse_root = ctx.io().object_location(warehouse_root).unwrap();
    let table_location = table.table_location_under(&warehouse_root).unwrap();
    // Keep the CPU-heavy export pipeline off the DFS runtime.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("packed-iceberg-playground")
        .build()
        .unwrap();
    runtime
        .block_on(ctx.export_table_at_location(table, table_location))
        .unwrap()
}

fn publish_playground_tpcc_table(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
) -> PlaygroundTpccTableExportReport {
    let range = Range::of(ctx.keyspace_id(), table.table_info.id);
    let shard_count = ctx.shard_count(&range);
    let table_name = format!("{}.{}", table.database_name, table.table_info.name.o);
    let started = Instant::now();
    let data_file_stats = Arc::new(Mutex::new(Vec::new()));
    let pipeline_perf_log_path = playground_pipeline_perf_log_path();
    let pipeline_perf_events = pipeline_perf_log_path
        .as_ref()
        .map(|_| Arc::new(Mutex::new(Vec::new())));
    let memory_budget_bytes = ctx.memory_budget_bytes_for_test();
    ctx.replace_export_progress_observer_for_test({
        let table_name = table_name.clone();
        let data_file_stats = data_file_stats.clone();
        let pipeline_perf_events = pipeline_perf_events.clone();
        move |state, event| {
            if let Some(events) = &pipeline_perf_events
                && let DataFilePipelineEvent::Perf(perf_event) = event
            {
                events.lock().unwrap().push(playground_pipeline_perf_event_line(
                    started, state, perf_event,
                ));
            }
            let Some(stat) = event.parquet_file_stat() else {
                return;
            };
            data_file_stats.lock().unwrap().push(stat.clone());
            let memory = playground_process_memory();
            eprintln!(
                "Playground live_shard_batch table={} elapsed_seconds={:.3} shard={} batch={} rows={} parquet_bytes={} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={}",
                table_name,
                started.elapsed().as_secs_f64(),
                stat.shard_id,
                stat.batch_index,
                stat.row_count,
                stat.parquet_bytes,
                memory.rss_kib,
                memory.hwm_kib,
                memory.size_kib,
                memory.peak_kib,
            );
        }
    });
    let facts = publish_playground_tpcc_table_facts(dfs, ctx, table, warehouse_root);
    ctx.reset_export_progress_observer_for_test();
    if let (Some(path), Some(events)) = (&pipeline_perf_log_path, &pipeline_perf_events) {
        write_playground_pipeline_perf_log(
            path,
            &table_name,
            memory_budget_bytes,
            &events.lock().unwrap(),
        );
    }
    let mut data_file_stats = data_file_stats.lock().unwrap().clone();
    data_file_stats.sort_by_key(|stat| (stat.shard_id, stat.batch_index));
    let metadata_location = facts.metadata_file.location.clone();
    let published = StoredPublishedIcebergTable::load(dfs, facts);
    let stats = playground_published_manifest_stats(&published);

    PlaygroundTpccTableExportReport {
        table_name,
        shard_count,
        parquet_files: stats.parquet_files,
        row_count: stats.row_count,
        parquet_bytes: stats.parquet_bytes,
        max_parquet_file_rows: stats.max_parquet_file_rows,
        max_parquet_file_bytes: stats.max_parquet_file_bytes,
        elapsed: started.elapsed(),
        metadata_location,
        data_file_stats,
    }
}

fn publish_playground_tpcc_table_with_cpu_profile(
    dfs: Arc<dyn Dfs>,
    mut ctx: PackedExportContext,
    table: ResolvedExportTable,
    warehouse_root: String,
    profile_dir: &str,
) -> PlaygroundTpccTableExportReport {
    let runtime_dfs = dfs.clone();
    let table_name = format!("{}.{}", table.database_name, table.table_info.name.o);
    let (report_tx, report_rx) = std::sync::mpsc::channel();
    let profile = runtime_dfs
        .get_runtime()
        .block_on(tikv::server::status_server::start_one_cpu_profile(
            async move {
                let handle = std::thread::spawn(move || {
                    publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root)
                });
                let report = handle
                    .join()
                    .map_err(|_| "profiled export worker panicked".to_owned())?;
                report_tx
                    .send(report)
                    .map_err(|_| "failed to send profiled export report".to_owned())?;
                Ok(())
            },
            env::var("PACKED_TO_ICEBERG_PLAYGROUND_CPU_PROFILE_HZ")
                .ok()
                .map(|value| value.parse::<i32>().unwrap())
                .unwrap_or(99),
            true,
        ))
        .unwrap();
    fs::create_dir_all(profile_dir).unwrap();
    let profile_path = format!(
        "{}/packed_to_iceberg_{}.pb",
        profile_dir.trim_end_matches('/'),
        table_name.replace('.', "_")
    );
    fs::write(&profile_path, profile).unwrap();
    eprintln!(
        "Playground cpu_profile table={} pprof={}",
        table_name, profile_path
    );
    report_rx.recv().unwrap()
}

fn print_playground_tpcc_table_report(report: &PlaygroundTpccTableExportReport) {
    let memory = playground_process_memory();
    eprintln!(
        "Playground table={} shards={} parquet_files={} rows={} parquet_bytes={} max_file_rows={} max_file_bytes={} elapsed_seconds={:.3} data_file_stats={} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={} metadata={}",
        report.table_name,
        report.shard_count,
        report.parquet_files,
        report.row_count,
        report.parquet_bytes,
        report.max_parquet_file_rows,
        report.max_parquet_file_bytes,
        report.elapsed.as_secs_f64(),
        report.data_file_stats.len(),
        memory.rss_kib,
        memory.hwm_kib,
        memory.size_kib,
        memory.peak_kib,
        report.metadata_location,
    );
    for stat in &report.data_file_stats {
        eprintln!(
            "Playground shard_batch table={} shard={} batch={} rows={} parquet_bytes={}",
            report.table_name, stat.shard_id, stat.batch_index, stat.row_count, stat.parquet_bytes,
        );
    }
}

fn seconds_per_row(elapsed: Duration, rows: u64) -> f64 {
    elapsed.as_secs_f64() / rows.max(1) as f64
}

fn print_playground_tpcc_cpu_profile_report(report: &PlaygroundTpccCpuProfileReport) {
    let rows = report.scan.row_count;
    let input_mib = (report.scan.key_bytes + report.scan.value_bytes) as f64 / 1_048_576.0;
    let parquet_mib = report.parquet.parquet_bytes as f64 / 1_048_576.0;
    eprintln!(
        "Playground profile_scan_decode table={} mode={} shards={} sample_rows={} row_limit={} key_bytes={} value_bytes={} scanner_total_seconds={:.6} scanner_outside_callback_seconds={:.6} callback_seconds_sum={:.6} rows_per_second={:.1}",
        report.table_name,
        report.scan.mode.label(),
        report.shard_count,
        rows,
        report.row_limit,
        report.scan.key_bytes,
        report.scan.value_bytes,
        report.scan.scanner_elapsed.as_secs_f64(),
        report.scan.scanner_outside_callback_elapsed().as_secs_f64(),
        report.scan.callback_elapsed.as_secs_f64(),
        rows as f64
            / report
                .scan
                .scanner_elapsed
                .as_secs_f64()
                .max(f64::MIN_POSITIVE),
    );
    eprintln!(
        "Playground profile_decode_breakdown table={} keyspace_strip_seconds={:.6} record_key_check_seconds={:.6} row_value_cut_seconds={:.6} row_value_cut_setup_seconds={:.6} row_value_cut_call_seconds={:.6} common_handle_decode_seconds={:.6} int_handle_decode_seconds={:.6} column_materialize_seconds={:.6} column_value_decode_seconds={:.6} column_materialize_overhead_seconds={:.6} column_append_seconds={:.6}",
        report.table_name,
        report.scan.keyspace_strip_elapsed.as_secs_f64(),
        report.scan.record_key_check_elapsed.as_secs_f64(),
        report.scan.row_value_cut_elapsed.as_secs_f64(),
        report.scan.row_value_cut_setup_elapsed.as_secs_f64(),
        report.scan.row_value_cut_call_elapsed.as_secs_f64(),
        report.scan.common_handle_decode_elapsed.as_secs_f64(),
        report.scan.int_handle_decode_elapsed.as_secs_f64(),
        report.scan.column_materialize_elapsed.as_secs_f64(),
        report.scan.column_value_decode_elapsed.as_secs_f64(),
        report
            .scan
            .column_materialize_overhead_elapsed()
            .as_secs_f64(),
        report.scan.column_append_elapsed.as_secs_f64(),
    );
    if report.scan.records_inner_materialize_detail() {
        print_playground_tpcc_materialize_profile_details(report);
    } else {
        print_playground_tpcc_outer_profile_notice(report);
    }
    print_playground_tpcc_append_profile_details(report);
    eprintln!(
        "Playground profile_parquet_encode table={} rows={} columns={} input_values={} parquet_bytes={} total_seconds={:.6} schema_seconds={:.6} writer_open_seconds={:.6} row_group_open_seconds={:.6} column_open_seconds={:.6} datum_conversion_seconds={:.6} column_write_seconds={:.6} column_close_seconds={:.6} row_group_finish_columns_seconds={:.6} row_group_close_seconds={:.6} file_finish_seconds={:.6}",
        report.table_name,
        report.parquet.row_count,
        report.parquet.column_count,
        report.parquet.input_value_count,
        report.parquet.parquet_bytes,
        report.parquet.total_elapsed.as_secs_f64(),
        report.parquet.schema_elapsed.as_secs_f64(),
        report.parquet.writer_open_elapsed.as_secs_f64(),
        report.parquet.row_group_open_elapsed.as_secs_f64(),
        report.parquet.column_open_elapsed.as_secs_f64(),
        report.parquet.datum_conversion_elapsed.as_secs_f64(),
        report.parquet.column_write_elapsed.as_secs_f64(),
        report.parquet.column_close_elapsed.as_secs_f64(),
        report
            .parquet
            .row_group_finish_columns_elapsed
            .as_secs_f64(),
        report.parquet.row_group_close_elapsed.as_secs_f64(),
        report.parquet.file_finish_elapsed.as_secs_f64(),
    );
    eprintln!(
        "Playground profile_rates table={} input_mib={:.3} parquet_mib={:.3} scan_input_mib_per_second={:.3} parquet_output_mib_per_second={:.3} callback_microseconds_per_row={:.3} parquet_microseconds_per_row={:.3}",
        report.table_name,
        input_mib,
        parquet_mib,
        input_mib
            / report
                .scan
                .scanner_elapsed
                .as_secs_f64()
                .max(f64::MIN_POSITIVE),
        parquet_mib
            / report
                .parquet
                .total_elapsed
                .as_secs_f64()
                .max(f64::MIN_POSITIVE),
        seconds_per_row(report.scan.callback_elapsed, rows) * 1_000_000.0,
        seconds_per_row(report.parquet.total_elapsed, rows) * 1_000_000.0,
    );
}

fn print_playground_tpcc_outer_profile_notice(report: &PlaygroundTpccCpuProfileReport) {
    eprintln!(
        "Playground profile_materialize_outer table={} mode={} inner_materialize_detail=disabled",
        report.table_name,
        report.scan.mode.label(),
    );
}

fn print_playground_tpcc_materialize_profile_details(report: &PlaygroundTpccCpuProfileReport) {
    eprintln!(
        "Playground profile_materialize_detail table={} row_cols_dict_get_seconds={:.6} column_value_decode_seconds={:.6} row_value_v2_conversion_estimate_seconds={:.6} row_value_v2_conversion_sampled_values={} row_value_v2_conversion_values={} row_value_datum_decode_estimate_seconds={:.6} row_value_datum_decode_sampled_values={} row_value_datum_decode_values={} value_decode_unattributed_seconds={:.6} materialize_non_lookup_overhead_seconds={:.6}",
        report.table_name,
        report.scan.row_cols_dict_get_elapsed.as_secs_f64(),
        report.scan.column_value_decode_elapsed.as_secs_f64(),
        report
            .scan
            .row_value_v2_conversion_estimated_elapsed()
            .as_secs_f64(),
        report.scan.row_value_v2_conversion_sampled_values,
        report.scan.row_value_v2_conversion_values,
        report
            .scan
            .row_value_datum_decode_estimated_elapsed()
            .as_secs_f64(),
        report.scan.row_value_datum_decode_sampled_values,
        report.scan.row_value_datum_decode_values,
        report
            .scan
            .column_value_decode_unattributed_elapsed()
            .as_secs_f64(),
        report
            .scan
            .column_materialize_non_lookup_overhead_elapsed()
            .as_secs_f64(),
    );
    eprintln!(
        "Playground profile_materialize_push_detail table={} direct_push_sampled_estimate_seconds={:.6} direct_push_sampled_values={} direct_push_values={} row_value_direct_push_estimate_seconds={:.6} row_value_direct_push_sampled_values={} row_value_direct_push_values={} handle_direct_push_estimate_seconds={:.6} handle_direct_push_sampled_values={} handle_direct_push_values={} materialize_unattributed_after_direct_push_estimate_seconds={:.6}",
        report.table_name,
        report
            .scan
            .column_direct_push_estimated_elapsed()
            .as_secs_f64(),
        report.scan.column_direct_push_sampled_values,
        report.scan.column_direct_push_values,
        report
            .scan
            .row_value_direct_push_estimated_elapsed()
            .as_secs_f64(),
        report.scan.row_value_direct_push_sampled_values,
        report.scan.row_value_direct_push_values,
        report
            .scan
            .handle_direct_push_estimated_elapsed()
            .as_secs_f64(),
        report.scan.handle_direct_push_sampled_values,
        report.scan.handle_direct_push_values,
        report
            .scan
            .materialize_unattributed_after_direct_push_estimate_elapsed()
            .as_secs_f64(),
    );
    eprintln!(
        "Playground profile_materialize_residual_detail table={} common_handle_materialize_estimate_seconds={:.6} common_handle_materialize_sampled_values={} common_handle_materialize_values={} int_handle_materialize_estimate_seconds={:.6} int_handle_materialize_sampled_values={} int_handle_materialize_values={} materialize_control_flow_estimate_seconds={:.6}",
        report.table_name,
        report
            .scan
            .common_handle_materialize_estimated_elapsed()
            .as_secs_f64(),
        report.scan.common_handle_materialize_sampled_values,
        report.scan.common_handle_materialize_values,
        report
            .scan
            .int_handle_materialize_estimated_elapsed()
            .as_secs_f64(),
        report.scan.int_handle_materialize_sampled_values,
        report.scan.int_handle_materialize_values,
        report
            .scan
            .materialize_control_flow_estimated_elapsed()
            .as_secs_f64(),
    );
}

fn print_playground_tpcc_append_profile_details(report: &PlaygroundTpccCpuProfileReport) {
    eprintln!(
        "Playground profile_append_detail table={} append_total_seconds={:.6} append_shape_check_seconds={:.6} append_value_push_seconds={:.6} append_other_overhead_seconds={:.6}",
        report.table_name,
        report.scan.column_append_elapsed.as_secs_f64(),
        report.scan.column_append_shape_check_elapsed.as_secs_f64(),
        report.scan.column_append_value_push_elapsed.as_secs_f64(),
        report
            .scan
            .column_append_other_overhead_elapsed()
            .as_secs_f64(),
    );
}

#[derive(Clone, Debug)]
struct PlaygroundTpccOverlapTableSpec {
    table_name: String,
}

impl PlaygroundTpccOverlapTableSpec {
    fn new(table_name: impl Into<String>) -> Self {
        Self {
            table_name: table_name.into(),
        }
    }
}

fn playground_tpcc_overlap_table_specs() -> Vec<PlaygroundTpccOverlapTableSpec> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_OVERLAP_TABLES")
        .ok()
        .map(|value| {
            value
                .split(',')
                .filter(|spec| !spec.trim().is_empty())
                .map(parse_playground_tpcc_overlap_table_spec)
                .collect()
        })
        .unwrap_or_else(|| {
            vec![
                PlaygroundTpccOverlapTableSpec::new("order_line"),
                PlaygroundTpccOverlapTableSpec::new("orders"),
            ]
        })
}

fn parse_playground_tpcc_overlap_table_spec(spec: &str) -> PlaygroundTpccOverlapTableSpec {
    let table_name = spec.trim();
    assert!(
        !table_name.is_empty(),
        "overlap table spec must be a table name"
    );
    PlaygroundTpccOverlapTableSpec::new(table_name)
}

fn assert_playground_tpcc_overlap_specs(specs: &[PlaygroundTpccOverlapTableSpec]) {
    assert!(
        !specs.is_empty(),
        "overlap playground needs at least one table"
    );
    let mut names = std::collections::BTreeSet::new();
    for spec in specs {
        assert!(
            names.insert(spec.table_name.to_ascii_lowercase()),
            "overlap table {} is listed more than once",
            spec.table_name
        );
    }
}

fn publish_playground_tpcc_overlap_table(
    dfs: Arc<dyn Dfs>,
    packed: PackedBackup,
    spec: PlaygroundTpccOverlapTableSpec,
    warehouse_root: &str,
) -> PlaygroundTpccTableExportReport {
    let mut ctx = playground_export_context(&packed, dfs.clone(), warehouse_root);
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &spec.table_name);
    publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, warehouse_root)
}

fn publish_playground_tpcc_overlap_tables(
    dfs: Arc<dyn Dfs>,
    packed: &PackedBackup,
    specs: &[PlaygroundTpccOverlapTableSpec],
    warehouse_root: &str,
) -> Vec<PlaygroundTpccTableExportReport> {
    let handles = specs
        .iter()
        .cloned()
        .enumerate()
        .map(|(spec_index, spec)| {
            let dfs = dfs.clone();
            let packed = packed.clone();
            let warehouse_root = warehouse_root.to_owned();
            std::thread::spawn(move || {
                let report =
                    publish_playground_tpcc_overlap_table(dfs, packed, spec, &warehouse_root);
                (spec_index, report)
            })
        })
        .collect::<Vec<_>>();
    let mut reports = (0..specs.len()).map(|_| None).collect::<Vec<_>>();
    for handle in handles {
        let (spec_index, report) = handle.join().unwrap();
        reports[spec_index] = Some(report);
    }
    reports.into_iter().map(Option::unwrap).collect()
}

fn print_playground_tpcc_overlap_report(
    _specs: &[PlaygroundTpccOverlapTableSpec],
    reports: &[PlaygroundTpccTableExportReport],
    elapsed: Duration,
    warehouse_root: &str,
) {
    let sequential_seconds = reports
        .iter()
        .map(|report| report.elapsed.as_secs_f64())
        .sum::<f64>();
    let slowest = reports.iter().max_by_key(|report| report.elapsed).unwrap();
    eprintln!(
        "Playground tpcc300 overlap export: tables={} elapsed_seconds={:.3} sequential_table_seconds={:.3} overlap_saved_seconds={:.3} slowest_table={} slowest_seconds={:.3} warehouse_root={}",
        reports.len(),
        elapsed.as_secs_f64(),
        sequential_seconds,
        sequential_seconds - elapsed.as_secs_f64(),
        slowest.table_name,
        slowest.elapsed.as_secs_f64(),
        warehouse_root,
    );
    for report in reports {
        eprintln!(
            "Playground overlap_table table={} elapsed_seconds={:.3} rows={} parquet_files={}",
            report.table_name,
            report.elapsed.as_secs_f64(),
            report.row_count,
            report.parquet_files,
        );
    }
}

fn playground_budget_cannot_complete(
    elapsed: Duration,
    reports: &[PlaygroundTpccTableExportReport],
    remaining_tables: usize,
    budget: Duration,
) -> bool {
    if reports.is_empty() || remaining_tables == 0 {
        return false;
    }
    let average_seconds = elapsed.as_secs_f64() / reports.len() as f64;
    elapsed.as_secs_f64() + average_seconds * remaining_tables as f64 > budget.as_secs_f64()
}

fn table_supports_iceberg_batch(table: &TableInfo) -> bool {
    Schemas::new(&ResolvedExportTable {
        database_id: 0,
        database_name: String::new(),
        table_info: table.clone(),
        column_filter: Default::default(),
    })
    .is_ok()
}

fn is_tpcc_business_table_name(table_name: &str) -> bool {
    matches!(
        table_name.to_ascii_lowercase().as_str(),
        "warehouse"
            | "district"
            | "customer"
            | "history"
            | "new_order"
            | "orders"
            | "order_line"
            | "stock"
            | "item"
    )
}

fn real_packed_meta_object_key() -> String {
    env::var("NATIVE_BR_REAL_PACKED_META_OBJECT_KEY").unwrap_or_else(|_| {
        "backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta".to_owned()
    })
}

fn real_packed_meta_dfs() -> Arc<dyn Dfs> {
    new_dfs_from_config(DFSConfig {
        prefix: env::var("NATIVE_BR_REAL_PACKED_META_PREFIX").unwrap_or_default(),
        s3_endpoint: env::var("NATIVE_BR_REAL_PACKED_META_ENDPOINT")
            .unwrap_or_else(|_| "http://localhost:9000".to_owned()),
        s3_key_id: env::var("NATIVE_BR_REAL_PACKED_META_ACCESS_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        s3_secret_key: env::var("NATIVE_BR_REAL_PACKED_META_SECRET_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        s3_bucket: env::var("NATIVE_BR_REAL_PACKED_META_BUCKET")
            .unwrap_or_else(|_| "juncen-native-br".to_owned()),
        s3_region: env::var("NATIVE_BR_REAL_PACKED_META_REGION")
            .unwrap_or_else(|_| "local".to_owned()),
        ..Default::default()
    })
}

fn real_packed_export_context() -> PackedExportContext {
    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    playground_export_context(&packed, dfs, PLAYGROUND_SCHEMA_WAREHOUSE_ROOT)
}

fn duckdb_bin_path() -> String {
    env::var("NATIVE_BR_DUCKDB_BIN").unwrap_or_else(|_| "/workspace/ext-bin/duckdb".to_owned())
}

fn duckdb_s3_endpoint() -> (String, bool) {
    let endpoint = env::var("NATIVE_BR_REAL_PACKED_META_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:9000".to_owned());
    let use_ssl = endpoint.starts_with("https://");
    let stripped = endpoint
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .to_owned();
    (stripped, use_ssl)
}

fn duckdb_count_rows_from_iceberg_metadata_location(metadata_location: &str) -> u64 {
    let (endpoint, use_ssl) = duckdb_s3_endpoint();
    let sql = format!(
        "INSTALL httpfs; \
         LOAD httpfs; \
         INSTALL iceberg; \
         LOAD iceberg; \
         SET s3_endpoint='{endpoint}'; \
         SET s3_access_key_id='{access_key}'; \
         SET s3_secret_access_key='{secret_key}'; \
         SET s3_region='{region}'; \
         SET s3_url_style='path'; \
         SET s3_use_ssl={use_ssl}; \
         SELECT count(*) FROM iceberg_scan('{metadata_location}');",
        access_key = env::var("NATIVE_BR_REAL_PACKED_META_ACCESS_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        secret_key = env::var("NATIVE_BR_REAL_PACKED_META_SECRET_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        region =
            env::var("NATIVE_BR_REAL_PACKED_META_REGION").unwrap_or_else(|_| "local".to_owned()),
    );
    let output = std::process::Command::new(duckdb_bin_path())
        .args(["-csv", "-noheader", "-c", &sql])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "duckdb failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn tpcc_scaleout_priority(table_name: &str) -> usize {
    if table_name.eq_ignore_ascii_case("district") {
        0
    } else if table_name.eq_ignore_ascii_case("item") {
        1
    } else if table_name.eq_ignore_ascii_case("customer") {
        2
    } else if table_name.eq_ignore_ascii_case("history") {
        3
    } else if table_name.eq_ignore_ascii_case("orders") {
        4
    } else if table_name.eq_ignore_ascii_case("new_order") {
        5
    } else if table_name.eq_ignore_ascii_case("warehouse") {
        6
    } else if table_name.eq_ignore_ascii_case("stock") {
        7
    } else if table_name.eq_ignore_ascii_case("order_line") {
        8
    } else {
        9
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes the TPCC customer table"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_customer_to_parquet_with_shard_report() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx = playground_export_context(&packed, dfs.clone(), PLAYGROUND_SCHEMA_WAREHOUSE_ROOT);
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, "customer");
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/customer-shards/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let report = if let Ok(profile_dir) = env::var("PACKED_TO_ICEBERG_PLAYGROUND_CPU_PROFILE_DIR") {
        publish_playground_tpcc_table_with_cpu_profile(
            dfs.clone(),
            ctx,
            table.clone(),
            warehouse_root.clone(),
            &profile_dir,
        )
    } else {
        publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root)
    };
    print_playground_tpcc_table_report(&report);

    assert!(report.table_name.eq_ignore_ascii_case("test.customer"));
    assert_eq!(report.row_count, 9_000_000);
    assert!(report.parquet_files <= report.shard_count);
    assert_eq!(report.data_file_stats.len(), report.parquet_files);
    assert!(
        report.data_file_stats.iter().all(|stat| stat.row_count > 0),
        "customer file stat report should describe non-empty shard batches"
    );
    assert!(report.max_parquet_file_rows > 0);
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes one selected TPCC table"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_selected_business_table_to_parquet_with_shard_report() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx = playground_export_context(&packed, dfs.clone(), PLAYGROUND_SCHEMA_WAREHOUSE_ROOT);
    let table_name =
        env::var("PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE").unwrap_or_else(|_| "orders".to_owned());
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &table_name);
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/selected-tpcc/{}/{}/{}",
        table_name.to_ascii_lowercase(),
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let report = if let Ok(profile_dir) = env::var("PACKED_TO_ICEBERG_PLAYGROUND_CPU_PROFILE_DIR") {
        publish_playground_tpcc_table_with_cpu_profile(
            dfs.clone(),
            ctx,
            table.clone(),
            warehouse_root.clone(),
            &profile_dir,
        )
    } else {
        publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root)
    };
    print_playground_tpcc_table_report(&report);

    assert!(
        report
            .table_name
            .rsplit('.')
            .next()
            .unwrap()
            .eq_ignore_ascii_case(&table_name),
        "selected table {table_name} should match report table {}",
        report.table_name
    );
    assert!(report.row_count > 0);
    assert!(report.parquet_files > 0);
    assert_eq!(report.data_file_stats.len(), report.parquet_files);
    assert!(
        report.data_file_stats.iter().all(|stat| stat.row_count > 0),
        "selected TPCC file stat report should describe non-empty shard batches"
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes overlapped TPCC tables"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_overlapped_business_tables_to_parquet_with_budget_report() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let specs = playground_tpcc_overlap_table_specs();
    assert_playground_tpcc_overlap_specs(&specs);
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/overlap-tpcc/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let started = Instant::now();
    let reports =
        publish_playground_tpcc_overlap_tables(dfs.clone(), &packed, &specs, &warehouse_root);
    let elapsed = started.elapsed();
    for report in &reports {
        print_playground_tpcc_table_report(report);
    }
    print_playground_tpcc_overlap_report(&specs, &reports, elapsed, &warehouse_root);

    assert_eq!(reports.len(), specs.len());
    assert!(reports.iter().all(|report| report.row_count > 0));
    assert!(reports.iter().all(|report| report.parquet_files > 0));
    assert!(
        reports
            .iter()
            .all(|report| !report.metadata_location.is_empty())
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes all TPCC tables"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx = playground_export_context(&packed, dfs.clone(), PLAYGROUND_SCHEMA_WAREHOUSE_ROOT);
    let dbs = block_on(ctx.load_schema()).unwrap();
    let targets = real_tpcc_business_table_names(&dbs);
    let found_names = targets
        .iter()
        .map(|(_, table_name)| table_name.to_ascii_lowercase())
        .collect::<std::collections::BTreeSet<_>>();
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/all-tpcc/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    assert_eq!(targets.len(), expected_tpcc_business_table_names().len());
    assert_eq!(found_names, expected_tpcc_business_table_names());

    let budget = Duration::from_secs(15 * 60);
    let started = Instant::now();
    let target_count = targets.len();
    let mut reports = Vec::with_capacity(target_count);
    for (target_idx, (database_name, table_name)) in targets.into_iter().enumerate() {
        let table = block_on(ctx.load_resolved_export_tables({
            let database_name = database_name.to_lowercase();
            let table_name = table_name.to_lowercase();
            move |db, table| {
                db.name.l.as_str() == database_name.as_str()
                    && table.name.l.as_str() == table_name.as_str()
            }
        }))
        .unwrap()
        .remove(0);
        let report = publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root);
        print_playground_tpcc_table_report(&report);
        reports.push(report);

        let remaining_tables = target_count - target_idx - 1;
        if playground_budget_cannot_complete(started.elapsed(), &reports, remaining_tables, budget)
        {
            eprintln!(
                "Playground budget proof: exported_tables={} remaining_tables={} elapsed_seconds={:.3} budget_seconds={} slowest_table={}",
                reports.len(),
                remaining_tables,
                started.elapsed().as_secs_f64(),
                budget.as_secs(),
                reports
                    .iter()
                    .max_by_key(|report| report.elapsed)
                    .unwrap()
                    .table_name,
            );
            break;
        }
    }

    let total_elapsed = started.elapsed();
    let total_rows: u64 = reports.iter().map(|report| report.row_count).sum();
    let total_files: usize = reports.iter().map(|report| report.parquet_files).sum();
    let total_bytes: u64 = reports.iter().map(|report| report.parquet_bytes).sum();
    let slowest = reports
        .iter()
        .max_by_key(|report| report.elapsed)
        .expect("at least one TPCC table should have a report");
    let memory = playground_process_memory();
    eprintln!(
        "Playground tpcc300 all-table parquet export: exported_tables={} target_tables={} rows={} parquet_files={} parquet_bytes={} elapsed_seconds={:.3} budget_seconds={} budget_met={} slowest_table={} slowest_seconds={:.3} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={} warehouse_root={}",
        reports.len(),
        target_count,
        total_rows,
        total_files,
        total_bytes,
        total_elapsed.as_secs_f64(),
        budget.as_secs(),
        reports.len() == target_count && total_elapsed <= budget,
        slowest.table_name,
        slowest.elapsed.as_secs_f64(),
        memory.rss_kib,
        memory.hwm_kib,
        memory.size_kib,
        memory.peak_kib,
        warehouse_root,
    );

    assert!(!reports.is_empty());
    assert!(reports.iter().all(|report| report.parquet_files > 0));
    assert!(
        reports
            .iter()
            .all(|report| !report.metadata_location.is_empty())
    );
}
