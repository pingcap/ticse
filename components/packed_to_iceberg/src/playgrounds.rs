// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    env, fs,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use ::schema::schema::DbInfo;
use ::test_util as tikv_test_util;
use cloud_encryption::MasterKey;
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use protobuf::Message;
use txn_types::TimeStamp;
use uuid::Uuid;

use super::*;
use crate::{
    test_util::{StoredPublishedIcebergTable, block_on},
    utils::Range,
};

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
    data_file_stats: Vec<FileStat>,
}

struct PlaygroundPublishedManifestStats {
    parquet_files: usize,
    row_count: u64,
    parquet_bytes: u64,
    max_parquet_file_rows: u64,
    max_parquet_file_bytes: u64,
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
    ctx.replace_export_progress_observer_for_test({
        let table_name = table_name.clone();
        let data_file_stats = data_file_stats.clone();
        move |event| {
            let Some(stat) = event.data_file_stat() else {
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
                stat.bytes,
                memory.rss_kib,
                memory.hwm_kib,
                memory.size_kib,
                memory.peak_kib,
            );
        }
    });
    let facts = publish_playground_tpcc_table_facts(dfs, ctx, table, warehouse_root);
    ctx.reset_export_progress_observer_for_test();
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
            report.table_name, stat.shard_id, stat.batch_index, stat.row_count, stat.bytes,
        );
    }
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
