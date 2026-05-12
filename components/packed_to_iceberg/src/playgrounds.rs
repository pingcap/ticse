// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    env, fs,
    sync::Arc,
    time::{Duration, Instant},
};

use ::test_util as tikv_test_util;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use iceberg::spec::{
    DataFileFormat as IcebergSpecDataFileFormat, Operation as IcebergSpecOperation,
    PrimitiveType as IcebergSpecPrimitiveType, TableMetadata as IcebergSpecTableMetadata,
    TableMetadataBuilder as IcebergSpecTableMetadataBuilder, Type as IcebergSpecType,
};
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use parquet::file::reader::{FileReader, SerializedFileReader};
use protobuf::Message;
use schema::schema::{DbInfo, TableInfo};
use uuid::Uuid;

use super::*;
use crate::{
    export::TableRowKeyRange,
    parquet_files::PlaygroundParquetEncodeProfile,
    test_util::{
        StoredPublishedIcebergTable, StoredSnapshotManifests, block_on,
        split_iceberg_columnar_batch,
    },
    type_codec::tidb_to_iceberg,
};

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
    data_file_timings: Vec<PackedExportDataFileTiming>,
    publish_concurrency: Option<PlaygroundPublishConcurrencyLimits>,
    publish_max_file_rows: Option<usize>,
}

#[derive(Clone, Debug)]
struct PlaygroundPublishConcurrencyLimits {
    max_parallel_scans: usize,
    max_parallel_writes: usize,
}

#[derive(Clone, Debug, Default)]
struct PlaygroundTpccPublishOptions {
    publish_concurrency: Option<PlaygroundPublishConcurrencyLimits>,
    publish_max_file_rows: Option<usize>,
}

impl PlaygroundTpccPublishOptions {
    fn from_env() -> Self {
        Self {
            publish_concurrency: playground_publish_concurrency_limits(),
            publish_max_file_rows: playground_publish_max_file_rows(),
        }
    }

    fn with_concurrency(max_parallel_scans: usize, max_parallel_writes: usize) -> Self {
        Self {
            publish_concurrency: Some(PlaygroundPublishConcurrencyLimits {
                max_parallel_scans,
                max_parallel_writes,
            }),
            ..Default::default()
        }
    }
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

fn playground_publish_max_file_rows() -> Option<usize> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
}

fn playground_profile_row_limit() -> usize {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_ROW_LIMIT")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(crate::iceberg_files::data::INITIAL_DATA_FILE_ROW_LIMIT)
}

fn playground_scan_decode_profile_mode() -> PlaygroundScanDecodeProfileMode {
    match env::var("PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE").as_deref() {
        Ok("outer_only") | Ok("outer") => PlaygroundScanDecodeProfileMode::OuterOnly,
        Ok("detailed") | Ok("detail") | Err(_) => PlaygroundScanDecodeProfileMode::Detailed,
        Ok(value) => panic!("unsupported PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE={value}"),
    }
}

fn playground_publish_concurrency_limits() -> Option<PlaygroundPublishConcurrencyLimits> {
    let max_parallel_scans = env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY")
        .ok()
        .map(|value| value.parse::<usize>().unwrap());
    let max_parallel_writes = env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY")
        .ok()
        .map(|value| value.parse::<usize>().unwrap());
    if max_parallel_scans.is_none() && max_parallel_writes.is_none() {
        return None;
    }
    Some(PlaygroundPublishConcurrencyLimits {
        max_parallel_scans: max_parallel_scans
            .unwrap_or(crate::iceberg_files::data::INITIAL_DATA_FILE_SCAN_CONCURRENCY),
        max_parallel_writes: max_parallel_writes
            .unwrap_or(crate::iceberg_files::data::INITIAL_DATA_FILE_WRITE_CONCURRENCY),
    })
}

fn configure_playground_publish_max_file_rows(
    ctx: &mut PackedExportContext,
    table_name: &str,
    max_file_rows: Option<usize>,
) {
    let row_limit =
        max_file_rows.unwrap_or(crate::iceberg_files::data::INITIAL_DATA_FILE_ROW_LIMIT);
    ctx.set_playground_initial_data_file_row_limit(row_limit)
        .unwrap();
    if let Some(max_file_rows) = max_file_rows {
        eprintln!(
            "Playground publish_max_file_rows table={} max_file_rows={} default_max_file_rows={}",
            table_name,
            max_file_rows,
            crate::iceberg_files::data::INITIAL_DATA_FILE_ROW_LIMIT,
        );
    }
}

fn configure_playground_publish_concurrency(
    ctx: &mut PackedExportContext,
    table_name: &str,
    concurrency: Option<&PlaygroundPublishConcurrencyLimits>,
) {
    if let Some(concurrency) = concurrency {
        ctx.set_playground_publish_concurrency_limits(
            concurrency.max_parallel_scans,
            concurrency.max_parallel_writes,
        )
        .unwrap();
        eprintln!(
            "Playground publish_concurrency table={} scan_workers={} write_workers={} max_workers_per_stage={}",
            table_name,
            concurrency.max_parallel_scans,
            concurrency.max_parallel_writes,
            crate::iceberg_files::data::INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY,
        );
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
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
) -> IcebergMetadataFileFacts {
    dfs.get_runtime()
        .block_on(ctx.publish_initial_table_under(table, warehouse_root))
        .unwrap()
}

fn publish_playground_tpcc_table(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
) -> PlaygroundTpccTableExportReport {
    let options = PlaygroundTpccPublishOptions::from_env();
    publish_playground_tpcc_table_with_options(dfs, ctx, table, warehouse_root, &options)
}

fn publish_playground_tpcc_table_with_options(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
    options: &PlaygroundTpccPublishOptions,
) -> PlaygroundTpccTableExportReport {
    let range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
    let shard_count = ctx.shard_count(&range);
    let table_name = format!("{}.{}", table.database_name, table.table_info.name.o);
    configure_playground_publish_max_file_rows(ctx, &table_name, options.publish_max_file_rows);
    configure_playground_publish_concurrency(
        ctx,
        &table_name,
        options.publish_concurrency.as_ref(),
    );
    let started = Instant::now();
    ctx.set_publish_progress_observer({
        let table_name = table_name.clone();
        move |timing| {
            let memory = playground_process_memory();
            eprintln!(
                "Playground live_chunk table={} elapsed_seconds={:.3} part={} shard={} rows={} parquet_bytes={} scan_decode_seconds={:.3} parquet_encode_seconds={:.3} dfs_write_seconds={:.3} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={}",
                table_name,
                started.elapsed().as_secs_f64(),
                timing.part_index,
                timing.shard_index,
                timing.row_count,
                timing.parquet_bytes,
                timing.scan_decode_elapsed.as_secs_f64(),
                timing.parquet_encode_elapsed.as_secs_f64(),
                timing.dfs_write_elapsed.as_secs_f64(),
                memory.rss_kib,
                memory.hwm_kib,
                memory.size_kib,
                memory.peak_kib,
            );
        }
    });
    let facts = publish_playground_tpcc_table_facts(dfs, ctx, table, warehouse_root);
    ctx.clear_publish_progress_observer();
    let publish_report = ctx.last_publish_report().cloned().unwrap_or_default();
    let data_file_timings = publish_report.data_files;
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
        data_file_timings,
        publish_concurrency: options.publish_concurrency.clone(),
        publish_max_file_rows: options.publish_max_file_rows,
    }
}

fn print_playground_tpcc_table_report(report: &PlaygroundTpccTableExportReport) {
    let scan_decode_seconds = report
        .data_file_timings
        .iter()
        .map(|timing| timing.scan_decode_elapsed.as_secs_f64())
        .sum::<f64>();
    let parquet_encode_seconds = report
        .data_file_timings
        .iter()
        .map(|timing| timing.parquet_encode_elapsed.as_secs_f64())
        .sum::<f64>();
    let dfs_write_seconds = report
        .data_file_timings
        .iter()
        .map(|timing| timing.dfs_write_elapsed.as_secs_f64())
        .sum::<f64>();
    let memory = playground_process_memory();
    eprintln!(
        "Playground table={} shards={} parquet_files={} rows={} parquet_bytes={} max_file_rows={} max_file_bytes={} elapsed_seconds={:.3} timing_chunks={} scan_decode_seconds_sum={:.3} parquet_encode_seconds_sum={:.3} dfs_write_seconds_sum={:.3} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={} metadata={}",
        report.table_name,
        report.shard_count,
        report.parquet_files,
        report.row_count,
        report.parquet_bytes,
        report.max_parquet_file_rows,
        report.max_parquet_file_bytes,
        report.elapsed.as_secs_f64(),
        report.data_file_timings.len(),
        scan_decode_seconds,
        parquet_encode_seconds,
        dfs_write_seconds,
        memory.rss_kib,
        memory.hwm_kib,
        memory.size_kib,
        memory.peak_kib,
        report.metadata_location,
    );
    if let Some(concurrency) = &report.publish_concurrency {
        eprintln!(
            "Playground publish_concurrency_result table={} scan_workers={} write_workers={}",
            report.table_name, concurrency.max_parallel_scans, concurrency.max_parallel_writes,
        );
    }
    if let Some(max_file_rows) = report.publish_max_file_rows {
        eprintln!(
            "Playground publish_max_file_rows_result table={} max_file_rows={}",
            report.table_name, max_file_rows,
        );
    }
    for timing in &report.data_file_timings {
        eprintln!(
            "Playground chunk table={} part={} shard={} rows={} parquet_bytes={} scan_decode_seconds={:.3} parquet_encode_seconds={:.3} dfs_write_seconds={:.3}",
            report.table_name,
            timing.part_index,
            timing.shard_index,
            timing.row_count,
            timing.parquet_bytes,
            timing.scan_decode_elapsed.as_secs_f64(),
            timing.parquet_encode_elapsed.as_secs_f64(),
            timing.dfs_write_elapsed.as_secs_f64(),
        );
    }
}

fn profile_playground_tpcc_table_sample(
    ctx: &PackedExportContext,
    table: &ResolvedExportTable,
    row_limit: usize,
    profile_mode: PlaygroundScanDecodeProfileMode,
) -> Result<PlaygroundTpccCpuProfileReport> {
    assert!(row_limit > 0, "profile row limit must be positive");
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let mut pairs =
        Vec::with_capacity(row_limit.min(crate::iceberg_files::data::INITIAL_DATA_FILE_ROW_LIMIT));
    let range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
    let shard_count = ctx.shard_count(&range);
    let shard_ranges = ctx.shard_scan_ranges_with_metas(&range);
    let io = ctx.io();
    let read_ts = ctx.read_ts();
    let mut scan = PlaygroundScanDecodeProfile {
        mode: profile_mode,
        ..Default::default()
    };
    let scan_started = Instant::now();
    for (meta, shard_range) in shard_ranges {
        let scanner = io.open_shard_scanner(read_ts, meta)?;
        block_on(scanner.for_each_visible_kv_in_range_async(
            shard_range.start(),
            shard_range.end(),
            |key, _, value| {
                let callback_started = Instant::now();
                scan.row_count += 1;
                scan.key_bytes += key.len() as u64;
                scan.value_bytes += value.len() as u64;
                pairs.push((key.to_vec(), value.to_vec()));
                scan.callback_elapsed += callback_started.elapsed();
                scan.row_count < row_limit as u64
            },
        ))
        .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
        if scan.row_count >= row_limit as u64 {
            break;
        }
    }
    scan.scanner_elapsed = scan_started.elapsed();

    let columns = row_schema.decode_visible_key_values(pairs)?;
    let batch = table
        .build_iceberg_table_batch(columns)?
        .into_fresh_field_ids()?;
    let mut parquet = PlaygroundParquetEncodeProfile::default();
    batch.encode_parquet_bytes_for_playground_profile(&mut parquet)?;
    Ok(PlaygroundTpccCpuProfileReport {
        table_name: format!("{}.{}", table.database_name, table.table_info.name.o),
        shard_count,
        row_limit,
        scan,
        parquet,
    })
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
    max_parallel_scans: usize,
    max_parallel_writes: usize,
}

impl PlaygroundTpccOverlapTableSpec {
    fn new(
        table_name: impl Into<String>,
        max_parallel_scans: usize,
        max_parallel_writes: usize,
    ) -> Self {
        Self {
            table_name: table_name.into(),
            max_parallel_scans,
            max_parallel_writes,
        }
    }

    fn worker_slots(&self) -> usize {
        self.max_parallel_scans + self.max_parallel_writes
    }

    fn publish_options(&self) -> PlaygroundTpccPublishOptions {
        PlaygroundTpccPublishOptions::with_concurrency(
            self.max_parallel_scans,
            self.max_parallel_writes,
        )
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
                PlaygroundTpccOverlapTableSpec::new("order_line", 6, 2),
                PlaygroundTpccOverlapTableSpec::new("orders", 1, 1),
            ]
        })
}

fn parse_playground_tpcc_overlap_table_spec(spec: &str) -> PlaygroundTpccOverlapTableSpec {
    let parts = spec.trim().split(':').collect::<Vec<_>>();
    assert!(
        parts.len() == 3,
        "overlap table spec must be table:scan_workers:write_workers"
    );
    PlaygroundTpccOverlapTableSpec::new(
        parts[0],
        parts[1].parse::<usize>().unwrap(),
        parts[2].parse::<usize>().unwrap(),
    )
}

fn assert_playground_tpcc_overlap_specs(specs: &[PlaygroundTpccOverlapTableSpec]) {
    assert!(
        !specs.is_empty(),
        "overlap playground needs at least one table"
    );
    let total_worker_slots = specs
        .iter()
        .map(PlaygroundTpccOverlapTableSpec::worker_slots)
        .sum::<usize>();
    assert!(
        total_worker_slots
            <= crate::iceberg_files::data::INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY,
        "overlap worker slots {total_worker_slots} exceed the ten-core playground cap"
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
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &spec.table_name);
    publish_playground_tpcc_table_with_options(
        dfs.as_ref(),
        &mut ctx,
        &table,
        warehouse_root,
        &spec.publish_options(),
    )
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
    specs: &[PlaygroundTpccOverlapTableSpec],
    reports: &[PlaygroundTpccTableExportReport],
    elapsed: Duration,
    warehouse_root: &str,
) {
    let total_worker_slots = specs
        .iter()
        .map(PlaygroundTpccOverlapTableSpec::worker_slots)
        .sum::<usize>();
    let sequential_seconds = reports
        .iter()
        .map(|report| report.elapsed.as_secs_f64())
        .sum::<f64>();
    let slowest = reports.iter().max_by_key(|report| report.elapsed).unwrap();
    eprintln!(
        "Playground tpcc300 overlap export: tables={} total_worker_slots={} elapsed_seconds={:.3} sequential_table_seconds={:.3} overlap_saved_seconds={:.3} slowest_table={} slowest_seconds={:.3} warehouse_root={}",
        reports.len(),
        total_worker_slots,
        elapsed.as_secs_f64(),
        sequential_seconds,
        sequential_seconds - elapsed.as_secs_f64(),
        slowest.table_name,
        slowest.elapsed.as_secs_f64(),
        warehouse_root,
    );
    for (spec, report) in specs.iter().zip(reports) {
        eprintln!(
            "Playground overlap_table table={} scan_workers={} write_workers={} elapsed_seconds={:.3} rows={} parquet_files={}",
            report.table_name,
            spec.max_parallel_scans,
            spec.max_parallel_writes,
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
    ExportRowSchema::new(table)
        .and_then(|schema| {
            schema
                .columns
                .iter()
                .map(tidb_to_iceberg::iceberg_field)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map(|_| ())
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
    PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]))
}

struct RealPackedIcebergFixture {
    dfs: Arc<dyn Dfs>,
    ctx: PackedExportContext,
}

impl RealPackedIcebergFixture {
    fn new() -> Self {
        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        Self { dfs, ctx }
    }

    fn dfs(&self) -> &dyn Dfs {
        self.dfs.as_ref()
    }

    fn preferred_iceberg_batch(&mut self) -> (ResolvedExportTable, IcebergColumnBatch) {
        let table = self.preferred_iceberg_table();
        let batch = block_on(self.ctx.build_iceberg_table_batch(&table)).unwrap();
        (table, batch)
    }

    fn table_object_key(&self, table: &ResolvedExportTable) -> String {
        format!(
            "tmp/packed-to-iceberg/{}/{}/{}",
            self.ctx.keyspace_id(),
            table.database_id,
            table.table_info.id,
        )
    }

    fn write_initial_data_file(
        &mut self,
        batch: &IcebergColumnBatch,
        table_object_key: &str,
    ) -> iceberg::spec::DataFile {
        let parquet = batch.encode_parquet_bytes().unwrap();
        let parquet_object_key =
            format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
        let parquet_facts = self
            .dfs
            .get_runtime()
            .block_on(self.ctx.write_parquet_object(&parquet, parquet_object_key))
            .unwrap();
        self.ctx.describe_data_file(&parquet_facts).unwrap()
    }

    fn initial_append_metadata(
        &self,
        batch: &IcebergColumnBatch,
        table_object_key: &str,
        descriptor: &iceberg::spec::DataFile,
    ) -> IcebergSpecTableMetadata {
        batch
            .build_initial_table_metadata(format!(
                "s3://{}/{}",
                self.dfs.get_storage_name(),
                table_object_key,
            ))
            .unwrap()
            .with_initial_append_snapshot_files(std::slice::from_ref(descriptor))
            .unwrap()
    }

    fn write_initial_snapshot_manifests(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        descriptor: &iceberg::spec::DataFile,
    ) -> IcebergSnapshotManifestFacts {
        self.dfs
            .get_runtime()
            .block_on(
                self.ctx.write_initial_snapshot_manifest_files(
                    metadata,
                    std::slice::from_ref(descriptor),
                ),
            )
            .unwrap()
    }

    fn preferred_iceberg_table(&mut self) -> ResolvedExportTable {
        let dbs = block_on(self.ctx.load_schema()).unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        block_on(self.ctx.load_resolved_export_tables({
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

fn real_non_empty_iceberg_export(
    ctx: &mut PackedExportContext,
) -> (ResolvedExportTable, IcebergColumnBatch) {
    let dbs = block_on(ctx.load_schema()).unwrap();
    let mut targets: Vec<(String, String)> = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (db.name.o.clone(), table.name.o.clone()))
        })
        .collect();
    targets.sort_by_key(|(database_name, table_name)| {
        (
            !is_tpcc_business_table_name(table_name),
            !table_name.eq_ignore_ascii_case("warehouse"),
            database_name.clone(),
            table_name.clone(),
        )
    });
    let mut empty_targets = Vec::new();
    for (database_name, table_name) in targets {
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
        let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
        if batch.row_count() > 0 {
            return (table, batch);
        }
        empty_targets.push(format!("{database_name}.{table_name}"));
    }
    panic!(
        "no non-empty Iceberg-supported table in real packed backup; checked {}",
        empty_targets.join(", ")
    );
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

fn real_non_empty_shard_batched_iceberg_export(
    ctx: &mut PackedExportContext,
) -> (ResolvedExportTable, Vec<IcebergColumnBatch>) {
    let dbs = block_on(ctx.load_schema()).unwrap();
    let keyspace_id = ctx.keyspace_id();
    let mut targets = Vec::new();
    for db in &dbs {
        for table in db
            .tables
            .iter()
            .filter(|table| table_supports_iceberg_batch(table))
        {
            let range = TableRowKeyRange::new(keyspace_id, table.id);
            targets.push((
                db.name.o.clone(),
                table.name.o.clone(),
                ctx.shard_count(&range),
            ));
        }
    }
    targets.sort_by_key(|(database_name, table_name, shard_count)| {
        (
            !is_tpcc_business_table_name(table_name),
            *shard_count <= 1,
            tpcc_scaleout_priority(table_name),
            database_name.clone(),
            table_name.clone(),
        )
    });
    let mut rejected = Vec::new();
    for (database_name, table_name, shard_count) in targets {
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
        let batches = block_on(ctx.build_iceberg_table_batches_by_shard(&table)).unwrap();
        let row_count: usize = batches.iter().map(IcebergColumnBatch::row_count).sum();
        if batches.len() > 1 && row_count > 0 {
            return (table, batches);
        }
        rejected.push(format!(
            "{database_name}.{table_name} shards={shard_count} batches={} rows={row_count}",
            batches.len()
        ));
    }
    panic!(
        "no non-empty multi-batch Iceberg-supported table in real packed backup; checked {}",
        rejected.join(", ")
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_load_resolved_export_tables_from_real_packed_export_context() {
    tikv_test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let db = dbs.iter().find(|db| !db.tables.is_empty()).unwrap();
    let table = &db.tables[0];
    let resolved = block_on(ctx.load_resolved_export_tables({
        let database_name = db.name.l.clone();
        let table_name = table.name.l.clone();
        move |db, table| {
            db.name.l.as_str() == database_name.as_str()
                && table.name.l.as_str() == table_name.as_str()
        }
    }))
    .unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].database_name, db.name.o);
    assert_eq!(resolved[0].table_info.name.o, table.name.o);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_scan_export_table_columns_from_real_packed_export_context() {
    tikv_test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter()
                .find_map(|db| db.tables.first().map(|table| (&db.name.o, &table.name.o)))
        })
        .unwrap();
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
    let columns = block_on(ctx.scan_table_columns(&table)).unwrap();

    assert_eq!(table.database_name, *database_name);
    assert_eq!(table.table_info.name.o, *table_name);
    assert!(!columns.columns.is_empty());
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_iceberg_table_batch_from_real_packed_export_context() {
    tikv_test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();

    assert_eq!(batch.database_name, *database_name);
    assert_eq!(batch.table_name, *table_name);
    assert!(!batch.columns.is_empty());
    assert!(
        batch
            .columns
            .iter()
            .all(|column| column.values.len() == batch.row_count())
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_real_tpcc_business_tables_are_schema_supported_for_iceberg_batches() {
    tikv_test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let business_tables = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| is_tpcc_business_table_name(&table.name.o))
                .map(move |table| (db.name.o.clone(), table.name.o.clone(), table))
        })
        .collect::<Vec<_>>();
    let unsupported = business_tables
        .iter()
        .filter(|(_, _, table)| !table_supports_iceberg_batch(table))
        .map(|(database_name, table_name, _)| format!("{database_name}.{table_name}"))
        .collect::<Vec<_>>();
    let found_names = business_tables
        .iter()
        .map(|(_, table_name, _)| table_name.to_ascii_lowercase())
        .collect::<std::collections::BTreeSet<_>>();
    let expected_names = [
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
    .collect::<std::collections::BTreeSet<_>>();

    assert_eq!(found_names, expected_names);
    assert!(
        unsupported.is_empty(),
        "real TPCC business tables still blocked at Iceberg batch seam: {}",
        unsupported.join(", ")
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup plus DuckDB"]
fn playground_duckdb_reads_orders_datetime_export_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let database_name = dbs
        .iter()
        .find_map(|db| {
            db.tables
                .iter()
                .find(|table| table.name.o.eq_ignore_ascii_case("orders"))
                .map(|_| db.name.o.clone())
        })
        .expect("real packed backup should expose an orders table");
    let table = block_on(ctx.load_resolved_export_tables({
        let database_name = database_name.to_lowercase();
        move |db, table| {
            db.name.l.as_str() == database_name.as_str() && table.name.l.as_str() == "orders"
        }
    }))
    .unwrap()
    .remove(0);
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let datetime_field = batch
        .columns
        .iter()
        .map(|column| &column.field)
        .find(|field| field.name.eq_ignore_ascii_case("o_entry_d"))
        .unwrap();
    let warehouse_root = format!("tmp/packed-to-iceberg-datetime/{}", packed.keyspace_id);
    let facts = dfs
        .get_runtime()
        .block_on(ctx.publish_initial_table_under(&table, &warehouse_root))
        .unwrap();

    assert_eq!(
        datetime_field.field_type.as_ref(),
        &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Timestamp)
    );
    assert!(batch.row_count() > 0, "tpcc.orders should not be empty");
    assert_eq!(
        duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_file.location),
        batch.row_count() as u64
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_encode_iceberg_table_batch_as_parquet_bytes_from_real_packed_export_context() {
    tikv_test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
    let schema_fields = reader.metadata().file_metadata().schema().get_fields();
    let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
        fresh
            .to_iceberg_table_creation(format!(
                "s3://mock-bucket/warehouse/{}/{}",
                fresh.database_name.to_lowercase(),
                fresh.table_name.to_lowercase(),
            ))
            .unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;

    assert_eq!(fresh.database_name, *database_name);
    assert_eq!(fresh.table_name, *table_name);
    assert_eq!(
        reader.metadata().file_metadata().num_rows(),
        i64::try_from(parquet.row_count).unwrap()
    );
    assert_eq!(schema_fields.len(), fresh.columns.len());
    for (parquet_field, column) in schema_fields.iter().zip(fresh.columns.iter()) {
        let field = &column.field;
        assert_eq!(parquet_field.get_basic_info().id(), field.id);
        assert_eq!(
            metadata
                .current_schema()
                .field_by_id(field.id)
                .unwrap()
                .name,
            field.name
        );
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_iceberg_parquet_bytes_to_object_key_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}.parquet",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_parquet_object(&parquet, object_key.clone()))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            object_key.clone(),
            object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

    assert_eq!(facts.object_key, object_key);
    assert_eq!(facts.file_size_bytes, parquet.bytes.len() as u64);
    assert_eq!(facts.row_count, parquet.row_count);
    assert_eq!(stored, parquet.bytes);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_describe_iceberg_data_file_for_s3_dfs_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}.parquet",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_parquet_object(&parquet, object_key.clone()))
        .unwrap();

    let descriptor = ctx.describe_data_file(&facts).unwrap();

    assert_eq!(
        descriptor.file_path(),
        format!("s3://{}/{}", dfs.get_storage_name(), object_key)
    );
    assert_eq!(descriptor.file_format(), IcebergSpecDataFileFormat::Parquet);
    assert_eq!(descriptor.file_size_in_bytes(), parquet.bytes.len() as u64);
    assert_eq!(descriptor.record_count(), parquet.row_count as u64);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let mut fixture = RealPackedIcebergFixture::new();
    let (table, batch) = fixture.preferred_iceberg_batch();
    let table_object_key = fixture.table_object_key(&table);
    let descriptor = fixture.write_initial_data_file(&batch, &table_object_key);
    let appended = fixture.initial_append_metadata(&batch, &table_object_key, &descriptor);

    let facts = fixture.write_initial_snapshot_manifests(&appended, &descriptor);
    let stored = StoredSnapshotManifests::load(fixture.dfs(), &facts, &appended);
    let snapshot = appended.current_snapshot().unwrap();

    stored.assert_manifest_files_match_snapshot(&facts, snapshot);
    stored.assert_single_added_file(&facts, snapshot, &descriptor);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_initial_iceberg_table_metadata_artifact_from_real_packed_export_context() {
    tikv_test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let metadata = batch
        .build_initial_table_metadata(format!(
            "s3://mock-bucket/warehouse/{}/{}",
            batch.database_name.to_lowercase(),
            batch.table_name.to_lowercase(),
        ))
        .unwrap();
    let json_bytes = serde_json::to_vec(&metadata).unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();

    assert_eq!(metadata, parsed);
    assert_eq!(
        metadata.current_schema().highest_field_id(),
        fresh.columns.len() as i32
    );
    for field in fresh.columns.iter().map(|column| &column.field) {
        assert_eq!(
            metadata
                .current_schema()
                .field_by_id(field.id)
                .unwrap()
                .name,
            field.name
        );
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_append_snapshot_metadata_for_s3_dfs_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let parquet_object_key = format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
    let parquet_facts = dfs
        .get_runtime()
        .block_on(ctx.write_parquet_object(&parquet, parquet_object_key))
        .unwrap();
    let descriptor = ctx.describe_data_file(&parquet_facts).unwrap();
    let metadata = batch
        .build_initial_table_metadata(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap();
    let appended = metadata
        .with_initial_append_snapshot_files(std::slice::from_ref(&descriptor))
        .unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_initial_metadata(&appended))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.metadata_file.object_key.clone(),
            facts.metadata_file.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap();
    let snapshot = parsed.current_snapshot().unwrap();

    assert_eq!(parsed, appended);
    assert_eq!(parsed.current_snapshot_id(), appended.current_snapshot_id());
    assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get("added-records")
            .unwrap(),
        &descriptor.record_count().to_string()
    );
    assert!(snapshot.manifest_list().starts_with(&format!(
        "s3://{}/{table_object_key}/metadata/snap-",
        dfs.get_storage_name()
    )));
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_iceberg_table_metadata_for_s3_dfs_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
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
    let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let metadata = batch
        .build_initial_table_metadata(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_initial_metadata(&metadata))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.metadata_file.object_key.clone(),
            facts.metadata_file.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

    assert_eq!(
        serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
        metadata
    );
    assert!(
        facts
            .metadata_file
            .object_key
            .starts_with(&format!("{table_object_key}/metadata/00000-"))
    );
    assert!(facts.metadata_file.object_key.ends_with(".metadata.json"));
    assert_eq!(
        facts.metadata_file.location,
        format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            facts.metadata_file.object_key
        )
    );
    assert_eq!(
        facts.metadata_file.file_size_bytes,
        serde_json::to_vec(&metadata).unwrap().len() as u64
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup plus DuckDB"]
fn playground_duckdb_reads_multi_batch_published_metadata_location_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let (table, batch) = real_non_empty_iceberg_export(&mut ctx);
    assert!(
        is_tpcc_business_table_name(&table.table_info.name.o),
        "expected a tpcc business table, got {}.{} instead",
        table.database_name,
        table.table_info.name.o,
    );
    let batches = split_iceberg_columnar_batch(&batch, (batch.row_count() / 2).max(1));
    assert!(
        batches.len() >= 2,
        "expected enough rows to split {}.{} into multiple batches, got {} rows",
        table.database_name,
        table.table_info.name.o,
        batch.row_count(),
    );
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}/multi-batch",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(ctx.publish_initial_table_batches(&batches, table_object_key))
        .unwrap();
    let duckdb_row_count =
        duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_file.location);

    assert_eq!(
        duckdb_row_count,
        batch.row_count() as u64,
        "duckdb count mismatch for multi-batch {}.{}",
        table.database_name,
        table.table_info.name.o,
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_shard_batched_iceberg_table_batches_from_real_packed_backup() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let (table, batches) = real_non_empty_shard_batched_iceberg_export(&mut ctx);
    let total_rows: usize = batches.iter().map(IcebergColumnBatch::row_count).sum();
    let range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);

    assert!(
        is_tpcc_business_table_name(&table.table_info.name.o),
        "expected a tpcc business table, got {}.{} instead",
        table.database_name,
        table.table_info.name.o,
    );
    assert!(
        ctx.shard_count(&range) > 1,
        "expected multi-shard tpcc table for shard batching, got {}.{}",
        table.database_name,
        table.table_info.name.o,
    );
    assert!(
        batches.len() > 1,
        "expected shard-batched export for {}.{}, got {} batch",
        table.database_name,
        table.table_info.name.o,
        batches.len(),
    );
    assert!(
        total_rows > 0,
        "expected non-empty shard batches for {}.{}",
        table.database_name,
        table.table_info.name.o,
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes the TPCC customer table"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, "customer");
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/customer-chunks/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let report = publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root);
    print_playground_tpcc_table_report(&report);

    assert!(report.table_name.eq_ignore_ascii_case("test.customer"));
    assert_eq!(report.row_count, 9_000_000);
    assert!(report.parquet_files > report.shard_count);
    assert_eq!(report.data_file_timings.len(), report.parquet_files);
    assert!(
        report
            .data_file_timings
            .iter()
            .all(|timing| timing.row_count > 0),
        "customer timing report should describe non-empty row chunks"
    );
    assert!(
        report.max_parquet_file_rows
            <= crate::iceberg_files::data::INITIAL_DATA_FILE_ROW_LIMIT as u64,
        "customer max parquet rows {} exceeded row limit {}",
        report.max_parquet_file_rows,
        crate::iceberg_files::data::INITIAL_DATA_FILE_ROW_LIMIT
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes one selected TPCC table"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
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

    let report = publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root);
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
    assert_eq!(report.data_file_timings.len(), report.parquet_files);
    assert!(
        report
            .data_file_timings
            .iter()
            .all(|timing| timing.row_count > 0),
        "selected TPCC timing report should describe non-empty row chunks"
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and profiles one selected TPCC table sample"]
#[allow(non_snake_case)]
fn Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample() {
    tikv_test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let table_name = env::var("PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE")
        .unwrap_or_else(|_| "order_line".to_owned());
    let row_limit = playground_profile_row_limit();
    let profile_mode = playground_scan_decode_profile_mode();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &table_name);

    let report =
        profile_playground_tpcc_table_sample(&ctx, &table, row_limit, profile_mode).unwrap();
    print_playground_tpcc_cpu_profile_report(&report);

    assert!(
        report
            .table_name
            .rsplit('.')
            .next()
            .unwrap()
            .eq_ignore_ascii_case(&table_name),
        "profiled table {table_name} should match report table {}",
        report.table_name
    );
    assert!(report.scan.row_count > 0);
    assert!(report.scan.row_count <= row_limit as u64);
    assert_eq!(report.parquet.row_count, report.scan.row_count as usize);
    assert!(report.parquet.parquet_bytes > 0);
    assert!(report.scan.callback_elapsed > Duration::ZERO);
    assert!(report.parquet.total_elapsed > Duration::ZERO);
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
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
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
