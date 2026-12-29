// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Compare SST block formats with EGen TPC-E initial-load rows. The input
//! records have real TPC-E field distributions; both formats receive the same
//! encoded RowV2 keys and values.

use std::{
    convert::TryInto,
    env,
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    str::FromStr,
    sync::Arc,
};

use cloud_encryption::EncryptionState;
use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        mysql::{Decimal, Time},
        row::v2::encoder_for_test::{Column, RowEncoder},
        table::encode_row_key,
    },
    expr::EvalContext,
};

use super::{
    BlockCache, BlockCacheType, BlockFormat, SsTable,
    builder::FormatBuilder,
    split_columns_encoding::{BlockMode, HEADER_BLOCK_MODE_OFFSET, HEADER_MODE_PARAMETER_OFFSET},
};
use crate::table::{
    ChecksumType, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION, Value, ZSTD_COMPRESSION,
    file::InMemFile,
};

const BLOCK_SIZE: usize = 64 * 1024;
const VERSION: u64 = 1;

#[path = "metadata_read_benchmark.rs"]
mod metadata_read_benchmark;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ColumnKind {
    Int,
    Decimal,
    Bytes,
    Date,
    DateTime,
    Bool,
}

use ColumnKind::{Bool as B, Bytes as S, Date as DATE, DateTime as TS, Decimal as D, Int as I};

struct TableSchema {
    name: &'static str,
    file_name: &'static str,
    table_id: i64,
    row_count: usize,
    columns: &'static [ColumnKind],
    nullable: &'static [usize],
}

// Column order and nullability follow DBT-5's PostgreSQL TPC-E DDL. Both
// tables use their first BIGINT column as the clustered record handle.
const TABLES: &[TableSchema] = &[
    TableSchema {
        name: "customer",
        file_name: "Customer.txt",
        table_id: 20_002,
        row_count: 1_000,
        columns: &[
            I, S, S, S, S, S, S, I, DATE, I, S, S, S, S, S, S, S, S, S, S, S, S, S, S,
        ],
        nullable: &[5, 6, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23],
    },
    TableSchema {
        name: "trade",
        file_name: "Trade.txt",
        table_id: 20_015,
        row_count: 57_600,
        columns: &[I, TS, S, S, B, S, I, D, I, S, D, D, D, D, B],
        nullable: &[10],
    },
];

fn parse_scalar(kind: ColumnKind, field: &[u8], ctx: &mut EvalContext) -> ScalarValue {
    if field.is_empty() {
        return match kind {
            ColumnKind::Int | ColumnKind::Bool => ScalarValue::Int(None),
            ColumnKind::Decimal => ScalarValue::Decimal(None),
            ColumnKind::Bytes => ScalarValue::Bytes(None),
            ColumnKind::Date | ColumnKind::DateTime => ScalarValue::DateTime(None),
        };
    }

    let text = || std::str::from_utf8(field).expect("TPC-E scalar field is UTF-8");
    match kind {
        ColumnKind::Int => ScalarValue::Int(Some(text().parse().expect("TPC-E integer"))),
        ColumnKind::Decimal => {
            ScalarValue::Decimal(Some(Decimal::from_str(text()).expect("TPC-E decimal")))
        }
        ColumnKind::Bytes => ScalarValue::Bytes(Some(field.to_vec())),
        ColumnKind::Date => {
            ScalarValue::DateTime(Some(Time::parse_date(ctx, text()).expect("TPC-E date")))
        }
        ColumnKind::DateTime => ScalarValue::DateTime(Some(
            Time::parse_datetime(ctx, text(), 3, false).expect("TPC-E timestamp"),
        )),
        ColumnKind::Bool => match field {
            b"0" => ScalarValue::Int(Some(0)),
            b"1" => ScalarValue::Int(Some(1)),
            _ => panic!("TPC-E boolean must be 0 or 1"),
        },
    }
}

fn load_rows(root: &Path, schema: &TableSchema) -> Vec<(Vec<u8>, Vec<u8>)> {
    let column_ids = (2..=schema.columns.len() as i64).collect::<Vec<_>>();
    load_rows_with_column_ids(root, schema, &column_ids, None)
}

fn load_rows_with_column_ids(
    root: &Path,
    schema: &TableSchema,
    column_ids: &[i64],
    row_limit: Option<usize>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    assert_eq!(column_ids.len(), schema.columns.len() - 1);
    let path = root.join(schema.file_name);
    let file = File::open(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut rows = Vec::with_capacity(row_limit.unwrap_or(schema.row_count));
    let mut ctx = EvalContext::default();

    loop {
        if row_limit.is_some_and(|limit| rows.len() == limit) {
            break;
        }
        line.clear();
        if reader.read_until(b'\n', &mut line).unwrap() == 0 {
            break;
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        }
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        let fields = line.split(|byte| *byte == b'|').collect::<Vec<_>>();
        assert_eq!(
            fields.len(),
            schema.columns.len(),
            "{} line {} field count",
            schema.name,
            rows.len() + 1
        );
        let handle = std::str::from_utf8(fields[0])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let mut columns = Vec::with_capacity(fields.len() - 1);
        for (index, (&kind, field)) in schema.columns.iter().zip(&fields).enumerate().skip(1) {
            assert!(
                !field.is_empty() || schema.nullable.contains(&index),
                "{} line {} column {} unexpectedly NULL",
                schema.name,
                rows.len() + 1,
                index + 1
            );
            columns.push(Column::new(
                column_ids[index - 1],
                parse_scalar(kind, field, &mut ctx),
            ));
        }
        let mut row = Vec::new();
        row.write_row(&mut ctx, columns).unwrap();
        rows.push((
            encode_row_key(schema.table_id, handle),
            Value::encode_buf(0, &[], VERSION, &row),
        ));
    }

    assert_eq!(
        rows.len(),
        row_limit.unwrap_or(schema.row_count),
        "{} row count",
        schema.name
    );
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    assert!(
        rows.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "{} has duplicate record keys",
        schema.name
    );
    rows
}

#[derive(Clone, Copy)]
struct Measurement {
    whole_sst_bytes: usize,
    data_bytes: usize,
    blocks: usize,
    // Raw, column-only Hybrid, row-only Hybrid, mixed Hybrid.
    layouts: [usize; 4],
}

fn count_split_block_layouts(table: &SsTable) -> [usize; 4] {
    let index = table.try_load_index(false).unwrap();
    let mut counts = [0; 4];
    let mut block_buf = Vec::new();
    let mut decryption_buf = Vec::new();
    for block_index in 0..index.num_blocks() {
        let body = table
            .load_block(
                &index,
                block_index,
                &mut block_buf,
                &mut decryption_buf,
                false,
            )
            .unwrap();
        let layout = match body[HEADER_BLOCK_MODE_OFFSET] {
            mode if mode == BlockMode::Raw as u8 => 0,
            mode if mode == BlockMode::Hybrid as u8 => {
                let parameter = u32::from_le_bytes(
                    body[HEADER_MODE_PARAMETER_OFFSET..HEADER_MODE_PARAMETER_OFFSET + 4]
                        .try_into()
                        .unwrap(),
                );
                let column_count = parameter >> 8;
                let row_end_width = parameter & 0xff;
                match (column_count > 0, row_end_width > 0) {
                    (true, false) => 1,
                    (false, true) => 2,
                    (true, true) => 3,
                    (false, false) => panic!("Hybrid block has no transformed section"),
                }
            }
            _ => panic!("unknown Split block mode"),
        };
        counts[layout] += 1;
    }
    counts
}

fn measure(
    rows: &[(Vec<u8>, Vec<u8>)],
    format: BlockFormat,
    codec: u8,
    level: i32,
    file_id: u64,
) -> Measurement {
    let mut builder = FormatBuilder::new(
        format,
        file_id,
        BLOCK_SIZE,
        codec,
        level,
        ChecksumType::Crc32c,
        None,
    );
    for (key, encoded) in rows {
        builder
            .add(InnerKey::from_inner_buf(key), &Value::decode(encoded), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    let whole_sst_bytes = bytes.len();
    let table = SsTable::new(
        Arc::new(InMemFile::new(file_id, bytes.into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();

    let mut iterator = table.new_iterator(false, false);
    iterator.rewind().unwrap();
    for (key, encoded) in rows {
        assert!(iterator.valid());
        assert_eq!(iterator.key(), InnerKey::from_inner_buf(key));
        let expected = Value::decode(encoded);
        let actual = iterator.value();
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.get_value(), expected.get_value());
        iterator.next().unwrap();
    }
    assert!(!iterator.valid());

    Measurement {
        whole_sst_bytes,
        data_bytes: table.footer().data_len(),
        blocks: table.try_load_index(false).unwrap().num_blocks(),
        layouts: if format == BlockFormat::SplitColumnsBlock {
            count_split_block_layouts(&table)
        } else {
            [0; 4]
        },
    }
}

#[derive(Clone, Copy)]
enum ColumnOrder {
    Identity,
    Reverse,
    GroupedByType,
    Shuffle,
}

impl ColumnOrder {
    fn name(self) -> &'static str {
        match self {
            Self::Identity => "identity",
            Self::Reverse => "reverse",
            Self::GroupedByType => "grouped_by_type",
            Self::Shuffle => "shuffle",
        }
    }

    fn column_ids(self, schema: &TableSchema) -> Vec<i64> {
        let mut fields = (1..schema.columns.len()).collect::<Vec<_>>();
        match self {
            Self::Identity => {}
            Self::Reverse => fields.reverse(),
            Self::GroupedByType => fields.sort_by_key(|&index| schema.columns[index]),
            Self::Shuffle => {
                let mut random = 0x9e37_79b9_7f4a_7c15_u64 ^ schema.table_id as u64;
                for index in (1..fields.len()).rev() {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    fields.swap(index, (random % (index as u64 + 1)) as usize);
                }
            }
        }

        let mut column_ids = vec![0; fields.len()];
        for (rank, field_index) in fields.into_iter().enumerate() {
            column_ids[field_index - 1] = rank as i64 + 2;
        }
        let mut sorted_ids = column_ids.clone();
        sorted_ids.sort_unstable();
        assert_eq!(
            sorted_ids,
            (2..=schema.columns.len() as i64).collect::<Vec<_>>()
        );
        column_ids
    }
}

/// Compare valid Split SSTs built from the same TPC-E field values and keys.
/// Reassigning column IDs changes their semantic names as well as the physical
/// sorted-column order; this is not a payload-only reorder within one SST.
/// Run with `CSE_TPCE_DATA_DIR=/path/to/egen-flat-files cargo test -p kvengine
/// --lib benchmark_tpce_split_column_id_order -- --ignored --nocapture`.
#[test]
#[ignore = "requires an EGen 1.14.0 TPC-E data directory"]
fn benchmark_tpce_split_column_id_order() {
    let root = env::var_os("CSE_TPCE_DATA_DIR").expect("set CSE_TPCE_DATA_DIR");
    let root = Path::new(&root);
    println!(
        "tpce_table,rows,order,logical_entry_bytes,codec,whole_sst_bytes,data_bytes,blocks,none_whole_sst_bytes,none_data_bytes,none_blocks,none_whole_delta_bytes,none_data_delta_bytes,none_blocks_delta,raw_blocks,column_only_blocks,row_only_blocks,mixed_blocks"
    );
    for (table_index, schema) in TABLES.iter().enumerate() {
        let mut identity_none = None;
        for order in [
            ColumnOrder::Identity,
            ColumnOrder::Reverse,
            ColumnOrder::GroupedByType,
            ColumnOrder::Shuffle,
        ]
        .iter()
        .copied()
        {
            let rows = load_rows_with_column_ids(
                root,
                schema,
                &order.column_ids(schema),
                Some(schema.row_count.min(1_000)),
            );
            let logical_entry_bytes: usize = rows
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum();
            let file_id = 63_450 + (table_index * 10) as u64;
            let none = measure(
                &rows,
                BlockFormat::SplitColumnsBlock,
                NO_COMPRESSION,
                0,
                file_id,
            );
            let baseline = *identity_none.get_or_insert(none);
            for (codec_index, (codec_name, codec, level)) in [
                ("none", NO_COMPRESSION, 0),
                ("lz4", LZ4_COMPRESSION, 0),
                ("zstd-3", ZSTD_COMPRESSION, 3),
            ]
            .iter()
            .copied()
            .enumerate()
            {
                let measured = if codec_index == 0 {
                    none
                } else {
                    measure(
                        &rows,
                        BlockFormat::SplitColumnsBlock,
                        codec,
                        level,
                        file_id + codec_index as u64,
                    )
                };
                assert_eq!(measured.layouts.iter().sum::<usize>(), measured.blocks);
                println!(
                    "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                    schema.name,
                    rows.len(),
                    order.name(),
                    logical_entry_bytes,
                    codec_name,
                    measured.whole_sst_bytes,
                    measured.data_bytes,
                    measured.blocks,
                    none.whole_sst_bytes,
                    none.data_bytes,
                    none.blocks,
                    none.whole_sst_bytes as i64 - baseline.whole_sst_bytes as i64,
                    none.data_bytes as i64 - baseline.data_bytes as i64,
                    none.blocks as i64 - baseline.blocks as i64,
                    measured.layouts[0],
                    measured.layouts[1],
                    measured.layouts[2],
                    measured.layouts[3],
                );
            }
        }
    }
}

/// EGen 1.14.0: 1,000 customers, scale factor 500, one initial-trade day.
/// Run with `CSE_TPCE_DATA_DIR=/path/to/egen-flat-files cargo test -p kvengine
/// --lib benchmark_tpce_customer_and_trade -- --ignored --nocapture`.
#[test]
#[ignore = "requires an EGen 1.14.0 TPC-E data directory"]
fn benchmark_tpce_customer_and_trade() {
    let root = env::var_os("CSE_TPCE_DATA_DIR").expect("set CSE_TPCE_DATA_DIR");
    let root = Path::new(&root);
    println!(
        "tpce_table,rows,logical_entry_bytes,codec,format,whole_sst_bytes,data_bytes,blocks,raw_blocks,column_only_blocks,row_only_blocks,mixed_blocks"
    );
    for (table_index, schema) in TABLES.iter().enumerate() {
        let rows = load_rows(root, schema);
        let logical_entry_bytes: usize = rows
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        for (codec_index, (codec_name, codec, level)) in [
            ("none", NO_COMPRESSION, 0),
            ("lz4", LZ4_COMPRESSION, 0),
            ("zstd-3", ZSTD_COMPRESSION, 3),
        ]
        .iter()
        .copied()
        .enumerate()
        {
            for (format_index, (format_name, format)) in [
                ("block_v1", BlockFormat::BlockV1),
                ("split", BlockFormat::SplitColumnsBlock),
            ]
            .iter()
            .copied()
            .enumerate()
            {
                let file_id = 62_450 + (table_index * 100 + codec_index * 10 + format_index) as u64;
                let measured = measure(&rows, format, codec, level, file_id);
                println!(
                    "{},{},{},{},{},{},{},{},{},{},{},{}",
                    schema.name,
                    rows.len(),
                    logical_entry_bytes,
                    codec_name,
                    format_name,
                    measured.whole_sst_bytes,
                    measured.data_bytes,
                    measured.blocks,
                    measured.layouts[0],
                    measured.layouts[1],
                    measured.layouts[2],
                    measured.layouts[3]
                );
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Layout {
    whole_sst_bytes: usize,
    data_bytes: usize,
    blocks: usize,
    // Raw, column-only Hybrid, row-only Hybrid, mixed Hybrid.
    modes: [usize; 4],
}

struct BenchmarkResult {
    codec_name: &'static str,
    format_name: &'static str,
    layout: Layout,
    build: std::time::Duration,
    scan: std::time::Duration,
    scan_cpu: std::time::Duration,
    point_median: std::time::Duration,
    point_p99: std::time::Duration,
    point_samples: usize,
}

// Keep the build, scan, and point measurement path identical for EGen and
// synthetic wide rows. The callback reports one codec after its rounds finish.
fn benchmark_format_costs(
    rows: &[(Vec<u8>, Vec<u8>)],
    case_index: usize,
    quick_warm: bool,
    scan_repetitions: usize,
    mut report: impl FnMut(BenchmarkResult),
) {
    use std::{
        hint::black_box,
        time::{Duration, Instant},
    };

    const ROUNDS: usize = 3;
    const SCAN_REPETITIONS: usize = 3;
    const PROBE_COUNT: usize = 512;
    const POINT_REPETITIONS: usize = 4;

    #[derive(Clone, Copy)]
    struct Cost {
        build: Duration,
        scan: Duration,
        scan_cpu: Duration,
        point_median: Duration,
        point_p99: Duration,
    }

    fn median(values: &[Duration]) -> Duration {
        let mut sorted = values.to_vec();
        sorted.sort_unstable();
        sorted[sorted.len() / 2]
    }

    fn thread_cpu_now() -> Duration {
        #[cfg(target_os = "linux")]
        {
            let mut timestamp = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: clock_gettime writes to a valid, initialized timespec.
            let result =
                unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut timestamp) };
            assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
            Duration::new(
                timestamp.tv_sec.try_into().unwrap(),
                timestamp.tv_nsec.try_into().unwrap(),
            )
        }
        #[cfg(not(target_os = "linux"))]
        panic!("scan thread CPU timing requires Linux");
    }

    fn build(
        rows: &[(Vec<u8>, Vec<u8>)],
        format: BlockFormat,
        codec: u8,
        level: i32,
        file_id: u64,
        quick_warm: bool,
    ) -> (SsTable, Layout, Duration) {
        let started = Instant::now();
        let mut builder = FormatBuilder::new(
            format,
            file_id,
            BLOCK_SIZE,
            codec,
            level,
            ChecksumType::Crc32c,
            None,
        );
        for (key, encoded) in rows {
            builder
                .add(InnerKey::from_inner_buf(key), &Value::decode(encoded), None)
                .unwrap();
        }
        let mut bytes = Vec::with_capacity(builder.estimated_size());
        builder.finish(0, &mut bytes).unwrap();
        let build = started.elapsed();
        let whole_sst_bytes = bytes.len();
        let block_cache = if quick_warm {
            BlockCache::new(BlockCacheType::Quick, 512 * 1024 * 1024, BLOCK_SIZE)
        } else {
            BlockCache::None
        };
        let table = SsTable::new(
            Arc::new(InMemFile::new(file_id, bytes.into())),
            block_cache,
            EncryptionState::Disabled,
        )
        .unwrap();
        let layout = Layout {
            whole_sst_bytes,
            data_bytes: table.footer().data_len(),
            blocks: table.try_load_index(false).unwrap().num_blocks(),
            modes: if format == BlockFormat::SplitColumnsBlock {
                count_split_block_layouts(&table)
            } else {
                [0; 4]
            },
        };
        (table, layout, build)
    }

    fn assert_rows(table: &SsTable, rows: &[(Vec<u8>, Vec<u8>)]) {
        let mut iter = table.new_iterator(false, false);
        iter.rewind().unwrap();
        for (key, encoded) in rows {
            assert!(iter.valid());
            assert_eq!(iter.key(), InnerKey::from_inner_buf(key));
            let actual = iter.value();
            let expected = Value::decode(encoded);
            assert_eq!(actual.meta, expected.meta);
            assert_eq!(actual.version, expected.version);
            assert_eq!(actual.user_meta(), expected.user_meta());
            assert_eq!(actual.get_value(), expected.get_value());
            iter.next().unwrap();
        }
        assert!(!iter.valid());
    }

    fn make_probes(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<(usize, u64)> {
        let count = rows.len().min(PROBE_COUNT);
        let mut indices = (0..count)
            .map(|index| index * rows.len() / count)
            .collect::<Vec<_>>();
        let mut state = 0x6245_2026_1026_u64;
        for last in (1..indices.len()).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            indices.swap(last, (state as usize) % (last + 1));
        }
        indices
            .into_iter()
            .map(|index| (index, farmhash::fingerprint64(&rows[index].0)))
            .collect()
    }

    fn warm_quick_cache(table: &SsTable, rows: &[(Vec<u8>, Vec<u8>)], probes: &[(usize, u64)]) {
        let mut iter = table.new_iterator(false, true);
        iter.rewind().unwrap();
        let mut count = 0;
        while iter.valid() {
            black_box(iter.key());
            black_box(iter.value().get_value());
            count += 1;
            iter.next().unwrap();
        }
        assert_eq!(count, rows.len());

        // Point get fills the filter cache; it also checks the same probes
        // that will be measured below.
        let mut owner = Vec::new();
        for &(index, key_hash) in probes {
            owner.clear();
            let key = InnerKey::from_inner_buf(&rows[index].0);
            table.get(key, u64::MAX, key_hash, &mut owner, 1).unwrap();
            assert_eq!(owner.as_slice(), rows[index].1.as_slice());
        }
    }

    fn scan_once(table: &SsTable, repetitions: usize) -> (Duration, Duration, usize) {
        let cpu_started = thread_cpu_now();
        let started = Instant::now();
        let mut count = 0;
        for _ in 0..repetitions {
            let mut iter = table.new_iterator(false, false);
            iter.rewind().unwrap();
            while iter.valid() {
                black_box(iter.key());
                let value = iter.value();
                black_box(value.get_value());
                count += 1;
                iter.next().unwrap();
            }
        }
        let wall = started.elapsed();
        let cpu = thread_cpu_now() - cpu_started;
        (wall / repetitions as u32, cpu / repetitions as u32, count)
    }

    fn measure_scan(table: &SsTable, row_count: usize, repetitions: usize) -> (Duration, Duration) {
        assert!(repetitions > 0);
        let (_, _, warmup_rows) = scan_once(table, 1);
        assert_eq!(warmup_rows, row_count);
        let mut wall_samples = Vec::with_capacity(SCAN_REPETITIONS);
        let mut cpu_samples = Vec::with_capacity(SCAN_REPETITIONS);
        for _ in 0..SCAN_REPETITIONS {
            let (wall, cpu, scanned_rows) = scan_once(table, repetitions);
            assert_eq!(scanned_rows, row_count * repetitions);
            wall_samples.push(wall);
            cpu_samples.push(cpu);
        }
        (median(&wall_samples), median(&cpu_samples))
    }

    fn measure_points(
        table: &SsTable,
        rows: &[(Vec<u8>, Vec<u8>)],
        probes: &[(usize, u64)],
    ) -> (Duration, Duration) {
        let mut owner = Vec::new();
        for &(index, key_hash) in probes {
            owner.clear();
            let key = InnerKey::from_inner_buf(&rows[index].0);
            table.get(key, u64::MAX, key_hash, &mut owner, 1).unwrap();
            assert_eq!(owner.as_slice(), rows[index].1.as_slice());
        }

        let mut samples = Vec::with_capacity(probes.len() * POINT_REPETITIONS);
        for _ in 0..POINT_REPETITIONS {
            for &(index, key_hash) in probes {
                owner.clear();
                let key = InnerKey::from_inner_buf(&rows[index].0);
                let started = Instant::now();
                table.get(key, u64::MAX, key_hash, &mut owner, 1).unwrap();
                samples.push(started.elapsed());
                // Exact encoded Value validation is outside the timed region.
                assert_eq!(owner.as_slice(), rows[index].1.as_slice());
            }
        }
        samples.sort_unstable();
        let p99 = (samples.len() * 99).div_ceil(100) - 1;
        (samples[samples.len() / 2], samples[p99])
    }

    let probes = make_probes(rows);
    for (codec_index, (codec_name, codec, level)) in
        [("lz4", LZ4_COMPRESSION, 0), ("zstd-3", ZSTD_COMPRESSION, 3)]
            .iter()
            .copied()
            .enumerate()
    {
        let mut costs = [Vec::with_capacity(ROUNDS), Vec::with_capacity(ROUNDS)];
        let mut layouts = [None, None];
        for round in 0..ROUNDS {
            let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
            for format_index in order {
                let format = if format_index == 0 {
                    BlockFormat::BlockV1
                } else {
                    BlockFormat::SplitColumnsBlock
                };
                let file_id = 64_245 + (case_index * 100 + codec_index * 10 + format_index) as u64;
                let (table, layout, build) = build(rows, format, codec, level, file_id, quick_warm);
                if let Some(previous) = layouts[format_index] {
                    assert_eq!(layout, previous);
                } else {
                    assert_rows(&table, rows);
                    layouts[format_index] = Some(layout);
                }
                if quick_warm {
                    warm_quick_cache(&table, rows, &probes);
                }
                let (scan, scan_cpu) = measure_scan(&table, rows.len(), scan_repetitions);
                let (point_median, point_p99) = measure_points(&table, rows, &probes);
                costs[format_index].push(Cost {
                    build,
                    scan,
                    scan_cpu,
                    point_median,
                    point_p99,
                });
            }
        }
        for (format_index, format_name) in ["block_v1", "split"].iter().enumerate() {
            let layout = layouts[format_index].unwrap();
            let build = median(
                &costs[format_index]
                    .iter()
                    .map(|cost| cost.build)
                    .collect::<Vec<_>>(),
            );
            let scan = median(
                &costs[format_index]
                    .iter()
                    .map(|cost| cost.scan)
                    .collect::<Vec<_>>(),
            );
            let scan_cpu = median(
                &costs[format_index]
                    .iter()
                    .map(|cost| cost.scan_cpu)
                    .collect::<Vec<_>>(),
            );
            let point_median = median(
                &costs[format_index]
                    .iter()
                    .map(|cost| cost.point_median)
                    .collect::<Vec<_>>(),
            );
            let point_p99 = median(
                &costs[format_index]
                    .iter()
                    .map(|cost| cost.point_p99)
                    .collect::<Vec<_>>(),
            );
            report(BenchmarkResult {
                codec_name,
                format_name,
                layout,
                build,
                scan,
                scan_cpu,
                point_median,
                point_p99,
                point_samples: probes.len() * POINT_REPETITIONS,
            });
        }
    }
}

/// Compare the default Split selector with Block V1 on complete EGen SSTs.
///
/// Set `CSE_TPCE_DATA_DIR` to the EGen flat-file directory and optionally set
/// `CSE_TPCE_BENCH_TABLE` to `customer` or `trade`. Set
/// `CSE_TPCE_BENCH_CACHE=quick-warm` for a 512 MiB Quick block cache warmed by
/// a full scan and point reads; the default is `none`. Run this ignored test
/// with `--release --features testexport -- --ignored --nocapture`.
/// Reads use an in-memory file, so neither mode includes disk I/O. The `none`
/// mode includes block decompression and RowV2 materialization, and may pay
/// cold filter/index parsing because no block cache retains them. The warm
/// mode retains decompressed data, filters, and indexes in the block cache.
/// Scan CPU time uses the current thread's clock on Linux and covers the same
/// iterator traversal as scan wall time.
/// The reported point P99 is the P99 of 512 fixed keys x 4 samples per round,
/// then the median of 3 rounds; it is not a production latency P99.
#[test]
#[ignore = "manual complete-SST selector size and cost comparison"]
fn benchmark_tpce_selector_costs() {
    let root = env::var_os("CSE_TPCE_DATA_DIR").expect("set CSE_TPCE_DATA_DIR");
    let root = Path::new(&root);
    let table_filter = env::var("CSE_TPCE_BENCH_TABLE").ok();
    if let Some(filter) = &table_filter {
        assert!(TABLES.iter().any(|table| table.name == filter.as_str()));
    }
    let cache = env::var("CSE_TPCE_BENCH_CACHE").unwrap_or_else(|_| "none".to_owned());
    assert!(
        matches!(cache.as_str(), "none" | "quick-warm"),
        "CSE_TPCE_BENCH_CACHE must be none or quick-warm"
    );
    let quick_warm = cache == "quick-warm";
    println!(
        "tpce_table,rows,codec,format,cache,whole_sst_bytes,data_bytes,blocks,raw_blocks,column_only_blocks,row_only_blocks,mixed_blocks,build_wall_ms,scan_rows_per_s,scan_cpu_ms,point_median_us,point_p99_us,point_samples"
    );
    for (table_index, schema) in TABLES.iter().enumerate() {
        if table_filter
            .as_deref()
            .is_some_and(|filter| filter != schema.name)
        {
            continue;
        }
        let rows = load_rows(root, schema);
        benchmark_format_costs(&rows, table_index, quick_warm, 1, |result| {
            println!(
                "{},{},{},{},{},{},{},{},{},{},{},{},{:.3},{:.1},{:.3},{:.3},{:.3},{}",
                schema.name,
                rows.len(),
                result.codec_name,
                result.format_name,
                cache,
                result.layout.whole_sst_bytes,
                result.layout.data_bytes,
                result.layout.blocks,
                result.layout.modes[0],
                result.layout.modes[1],
                result.layout.modes[2],
                result.layout.modes[3],
                result.build.as_secs_f64() * 1_000.0,
                rows.len() as f64 / result.scan.as_secs_f64(),
                result.scan_cpu.as_secs_f64() * 1_000.0,
                result.point_median.as_secs_f64() * 1_000_000.0,
                result.point_p99.as_secs_f64() * 1_000_000.0,
                result.point_samples,
            );
        });
    }
}

/// Compare complete SST cost for the existing 1,000-column fixtures.
/// `CSE_TPCE_BENCH_CACHE=quick-warm` selects a warm 512 MiB Quick cache;
/// the default is no block cache. This ignored benchmark uses in-memory files.
/// Each measured scan of a 64-row dense case repeats 64 complete traversals;
/// timings are normalized to one traversal. Sparse cases use one traversal.
#[test]
#[ignore = "manual complete-SST 1000-column size and cost comparison"]
fn benchmark_thousand_column_costs() {
    use super::comment_sparse_benchmark::{EqualPayloadShape, make_equal_payload_rows, make_rows};

    const CASES: [&str; 4] = [
        "stable-4-6-8-14B",
        "row-shuffled-4-6-8-14B",
        "distributed-absent",
        "distributed-null",
    ];
    let cache = env::var("CSE_TPCE_BENCH_CACHE").unwrap_or_else(|_| "none".to_owned());
    assert!(
        matches!(cache.as_str(), "none" | "quick-warm"),
        "CSE_TPCE_BENCH_CACHE must be none or quick-warm"
    );
    let quick_warm = cache == "quick-warm";
    println!(
        "case,rows,cell_payload_bytes,logical_input_bytes,scan_repetitions,codec,format,cache,whole_sst_bytes,data_bytes,blocks,raw_blocks,column_only_blocks,row_only_blocks,mixed_blocks,build_wall_ms,scan_rows_per_s,scan_cpu_ms,point_median_us,point_p99_us,point_samples"
    );
    for (case_index, case_name) in CASES.iter().copied().enumerate() {
        let (rows, cell_payload_bytes, expected_rows) = match case_index {
            0 => (
                make_equal_payload_rows(EqualPayloadShape::StableColumnWidths),
                64 * 1_000 * 8,
                64,
            ),
            1 => (
                make_equal_payload_rows(EqualPayloadShape::ShuffledRowWidths),
                64 * 1_000 * 8,
                64,
            ),
            2 => (make_rows(true, false), 1_200 * 10 * 8, 1_200),
            3 => (make_rows(true, true), 1_200 * 10 * 8, 1_200),
            _ => unreachable!(),
        };
        assert_eq!(rows.len(), expected_rows);
        let logical_input_bytes = rows
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>();
        let scan_repetitions = if rows.len() == 64 { 64 } else { 1 };
        benchmark_format_costs(&rows, case_index, quick_warm, scan_repetitions, |result| {
            println!(
                "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{:.3},{:.1},{:.6},{:.3},{:.3},{}",
                case_name,
                rows.len(),
                cell_payload_bytes,
                logical_input_bytes,
                scan_repetitions,
                result.codec_name,
                result.format_name,
                cache,
                result.layout.whole_sst_bytes,
                result.layout.data_bytes,
                result.layout.blocks,
                result.layout.modes[0],
                result.layout.modes[1],
                result.layout.modes[2],
                result.layout.modes[3],
                result.build.as_secs_f64() * 1_000.0,
                rows.len() as f64 / result.scan.as_secs_f64(),
                result.scan_cpu.as_secs_f64() * 1_000.0,
                result.point_median.as_secs_f64() * 1_000_000.0,
                result.point_p99.as_secs_f64() * 1_000_000.0,
                result.point_samples,
            );
        });
    }
}
