// Copyright 2026 PingCAP, Inc.

//! Read-cost comparison through the existing SST/merge iterator contracts.
//! Keep this harness independent of metadata-only APIs so the identical file
//! runs on the implementation before and after those APIs are introduced.

use std::{
    hint::black_box,
    time::{Duration, Instant},
};

use super::*;
use crate::table::{IterStats, new_merge_iterator};

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    rows: usize,
    columns: usize,
    ssts: usize,
    versions_per_sst: usize,
    read_ts: u64,
    limit: usize,
}

const SINGLE_VERSION: Case = Case {
    name: "trade-single-version",
    rows: 4096,
    columns: 14,
    ssts: 1,
    versions_per_sst: 1,
    read_ts: 1,
    limit: usize::MAX,
};

const CASES: &[Case] = &[
    SINGLE_VERSION,
    Case {
        name: "trade-overlap-latest",
        ssts: 4,
        read_ts: 4,
        ..SINGLE_VERSION
    },
    Case {
        name: "trade-overlap-read-ts",
        ssts: 4,
        read_ts: 2,
        ..SINGLE_VERSION
    },
    Case {
        name: "trade-overlap-invisible",
        ssts: 4,
        read_ts: 0,
        ..SINGLE_VERSION
    },
    Case {
        name: "trade-long-history",
        rows: 512,
        versions_per_sst: 32,
        read_ts: 8,
        ..SINGLE_VERSION
    },
    Case {
        name: "trade-overlap-limit-16",
        ssts: 4,
        read_ts: 2,
        limit: 16,
        ..SINGLE_VERSION
    },
    Case {
        name: "trade-expanded-1000-columns",
        rows: 256,
        columns: 1000,
        ..SINGLE_VERSION
    },
    Case {
        name: "trade-expanded-1000-overlap",
        rows: 256,
        columns: 1000,
        ssts: 4,
        read_ts: 2,
        ..SINGLE_VERSION
    },
];

fn load_fixture(root: &Path, case: Case) -> Vec<(Vec<u8>, Vec<u8>)> {
    let schema = &TABLES[1];
    if case.columns == schema.columns.len() - 1 {
        let ids = (2..=schema.columns.len() as i64).collect::<Vec<_>>();
        return load_rows_with_column_ids(root, schema, &ids, Some(case.rows));
    }

    // This is an explicit wide-table stress fixture, not a TPC-E table:
    // repeat the real Trade fields with distinct column IDs. Preserve their
    // integer, decimal, timestamp, string and NULL encodings; invent no strings.
    let file = File::open(root.join(schema.file_name)).unwrap();
    let mut ctx = EvalContext::default();
    let mut rows = Vec::with_capacity(case.rows);
    for line in BufReader::new(file).lines().take(case.rows) {
        let line = line.unwrap();
        let fields = line.split('|').collect::<Vec<_>>();
        assert_eq!(fields.len(), schema.columns.len());
        let handle = fields[0].parse::<i64>().unwrap();
        let values = schema
            .columns
            .iter()
            .zip(&fields)
            .skip(1)
            .map(|(&kind, field)| parse_scalar(kind, field.as_bytes(), &mut ctx))
            .collect::<Vec<_>>();
        let columns = (0..case.columns)
            .map(|index| Column::new(index as i64 + 2, values[index % values.len()].clone()))
            .collect();
        let mut row = Vec::new();
        row.write_row(&mut ctx, columns).unwrap();
        rows.push((
            encode_row_key(schema.table_id, handle),
            Value::encode_buf(0, &[], 1, &row),
        ));
    }
    assert_eq!(rows.len(), case.rows);
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    assert!(rows.windows(2).all(|pair| pair[0].0 < pair[1].0));
    rows
}

struct Tables {
    tables: Vec<SsTable>,
    whole_sst_bytes: usize,
    logical_input_bytes: usize,
    blocks: usize,
}

fn build_tables(rows: &[(Vec<u8>, Vec<u8>)], case: Case, format: BlockFormat, codec: u8) -> Tables {
    let mut result = Tables {
        tables: Vec::with_capacity(case.ssts),
        whole_sst_bytes: 0,
        logical_input_bytes: 0,
        blocks: 0,
    };
    // Each run owns its cache, so equal file IDs across formats cannot alias.
    let cache = BlockCache::new(BlockCacheType::Quick, 256 * 1024 * 1024, BLOCK_SIZE);
    for sst in 0..case.ssts {
        let file_id = 624_500 + sst as u64;
        let mut builder = FormatBuilder::new(
            format,
            file_id,
            BLOCK_SIZE,
            codec,
            3,
            ChecksumType::Crc32c,
            None,
        );
        for (row_index, (key, _)) in rows.iter().enumerate() {
            for local_version in (1..=case.versions_per_sst).rev() {
                let version = (sst * case.versions_per_sst + local_version) as u64;
                let source = (row_index + version as usize - 1) % rows.len();
                let encoded =
                    Value::encode_buf(0, &[], version, Value::decode(&rows[source].1).get_value());
                result.logical_input_bytes += key.len() + encoded.len();
                builder
                    .add(
                        InnerKey::from_inner_buf(key),
                        &Value::decode(&encoded),
                        None,
                    )
                    .unwrap();
            }
        }
        let mut data = Vec::with_capacity(builder.estimated_size());
        builder.finish(0, &mut data).unwrap();
        result.whole_sst_bytes += data.len();
        let table = SsTable::new(
            Arc::new(InMemFile::new(file_id, data.into())),
            cache.clone(),
            EncryptionState::Disabled,
        )
        .unwrap();
        result.blocks += table.try_load_index(true).unwrap().num_blocks();
        if case.versions_per_sst > 1 {
            result.blocks += table.try_load_old_index(true).unwrap().num_blocks();
        }
        result.tables.push(table);
    }
    result
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Digest {
    rows: usize,
    value_bytes: usize,
    sample_checksum: u64,
}

impl Digest {
    fn record(&mut self, key: &[u8], value: Value) {
        let bytes = black_box(value.get_value());
        self.rows += 1;
        self.value_bytes += bytes.len();
        // Sample the payload in the timed region so hashing a wide row cannot
        // dominate the operation. Exact key/version/payload checks run untimed.
        let sample = bytes.first().copied().unwrap_or(0) as u64
            | ((bytes.get(bytes.len() / 2).copied().unwrap_or(0) as u64) << 8)
            | ((bytes.last().copied().unwrap_or(0) as u64) << 16);
        self.sample_checksum = self.sample_checksum.rotate_left(7)
            ^ farmhash::fingerprint64(key)
            ^ value.version
            ^ (bytes.len() as u64).rotate_left(17)
            ^ sample;
    }
}

fn scan_once(
    tables: &Tables,
    rows: &[(Vec<u8>, Vec<u8>)],
    case: Case,
    validate: bool,
) -> (Digest, IterStats) {
    let children = tables
        .tables
        .iter()
        .map(|table| table.new_iterator(false, true))
        .collect();
    let mut iter = new_merge_iterator(children, false);
    let mut digest = Digest::default();
    let mut stats = IterStats::default();
    let mut row_index = 0;
    iter.rewind().unwrap();
    while iter.valid() {
        if validate {
            assert_eq!(iter.key(), InnerKey::from_inner_buf(&rows[row_index].0));
        }
        // Use the pre-existing API: its implementation owns visibility and
        // version-navigation accounting on both revisions under comparison.
        if iter.seek_to_version(case.read_ts, &mut stats).unwrap() {
            let value = iter.value();
            if validate {
                let expected_version = case.read_ts.min((case.ssts * case.versions_per_sst) as u64);
                let source = (row_index + expected_version as usize - 1) % rows.len();
                assert_eq!(value.version, expected_version);
                assert_eq!(
                    value.get_value(),
                    Value::decode(&rows[source].1).get_value()
                );
            }
            digest.record(&iter.key(), value);
            if digest.rows == case.limit {
                break;
            }
        }
        row_index += 1;
        iter.next_with_stats(&mut stats).unwrap();
    }
    if validate {
        let expected_rows = if case.read_ts == 0 {
            0
        } else {
            rows.len().min(case.limit)
        };
        assert_eq!(digest.rows, expected_rows);
    }
    (digest, stats)
}

fn point_once(
    table: &SsTable,
    rows: &[(Vec<u8>, Vec<u8>)],
    probes: &[(usize, u64)],
    validate: bool,
) -> (Digest, IterStats) {
    let mut owner = Vec::new();
    let mut digest = Digest::default();
    for &(index, key_hash) in probes {
        owner.clear();
        let key = &rows[index].0;
        table
            .get(InnerKey::from_inner_buf(key), 1, key_hash, &mut owner, 1)
            .unwrap();
        if validate {
            assert_eq!(owner, rows[index].1);
        }
        digest.record(key, Value::decode(&owner));
    }
    (digest, IterStats::default())
}

fn thread_cpu_now() -> Duration {
    let mut timestamp = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes to a valid, initialized timespec.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut timestamp) };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
    Duration::new(
        timestamp.tv_sec.try_into().unwrap(),
        timestamp.tv_nsec.try_into().unwrap(),
    )
}

fn measure(
    mut operation: impl FnMut() -> (Digest, IterStats),
    expected: (Digest, IterStats),
) -> (Duration, Duration, usize) {
    let started = Instant::now();
    assert_eq!(operation(), expected);
    let repetitions = (Duration::from_millis(100).as_nanos() / started.elapsed().as_nanos().max(1))
        .clamp(1, 1024) as usize;
    let mut wall = Vec::with_capacity(5);
    let mut cpu = Vec::with_capacity(5);
    for _ in 0..5 {
        let cpu_started = thread_cpu_now();
        let started = Instant::now();
        for _ in 0..repetitions {
            assert_eq!(black_box(operation()), expected);
        }
        wall.push(started.elapsed() / repetitions as u32);
        cpu.push((thread_cpu_now() - cpu_started) / repetitions as u32);
    }
    wall.sort_unstable();
    cpu.sort_unstable();
    (wall[2], cpu[2], repetitions)
}

/// Release-only manual benchmark using EGen Trade.txt. Every result consumes
/// complete RowV2 values; this does not benchmark projected reads or RPCs.
/// Set CSE_METADATA_BENCH_CASE to an exact case name to run one workload.
#[test]
#[ignore = "manual TPC-E metadata-navigation and full-row read comparison"]
fn benchmark_split_metadata_reads() -> Result<(), &'static str> {
    if cfg!(debug_assertions) {
        return Err("run this benchmark with --release");
    }
    let root = env::var_os("CSE_TPCE_DATA_DIR").expect("set CSE_TPCE_DATA_DIR");
    let root = Path::new(&root);
    let filter = env::var("CSE_METADATA_BENCH_CASE").ok();
    assert!(
        filter
            .as_ref()
            .is_none_or(|name| CASES.iter().any(|case| case.name == name))
    );
    println!(
        "case,codec,format,operation,cache,block_bytes,columns,input_keys,input_versions,ssts,read_ts,limit,logical_input_bytes,whole_sst_bytes,blocks,returned_rows,value_bytes,sample_checksum,iterator_stat_keys,iterator_stat_bytes,wall_us,cpu_us,repetitions,samples"
    );
    for (case_index, &case) in CASES.iter().enumerate() {
        if filter.as_ref().is_some_and(|name| name != case.name) {
            continue;
        }
        let rows = load_fixture(root, case);
        let probes = (0..rows.len().min(256))
            .map(|index| {
                let index = ((index * 73) % 256) * rows.len() / 256;
                (index, farmhash::fingerprint64(&rows[index].0))
            })
            .collect::<Vec<_>>();
        for (codec_name, codec) in [("lz4", LZ4_COMPRESSION), ("zstd-3", ZSTD_COMPRESSION)] {
            let mut reference = None;
            let formats = if case_index % 2 == 0 {
                [BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock]
            } else {
                [BlockFormat::SplitColumnsBlock, BlockFormat::BlockV1]
            };
            for format in formats {
                let tables = build_tables(&rows, case, format, codec);
                let expected = scan_once(&tables, &rows, case, true);
                if let Some(previous) = reference {
                    assert_eq!(
                        expected, previous,
                        "formats must emit identical rows and statistics"
                    );
                } else {
                    reference = Some(expected);
                }
                let report = |operation: &str,
                              result: (Digest, IterStats),
                              timing: (Duration, Duration, usize)| {
                    let (digest, stats) = result;
                    let (wall, cpu, repetitions) = timing;
                    println!(
                        "{},{},{:?},{},quick-warm,{},{},{},{},{},{},{},{},{},{},{},{},{:016x},{},{},{:.3},{:.3},{},5",
                        case.name,
                        codec_name,
                        format,
                        operation,
                        BLOCK_SIZE,
                        case.columns,
                        case.rows,
                        case.rows * case.ssts * case.versions_per_sst,
                        case.ssts,
                        case.read_ts,
                        case.limit.min(case.rows),
                        tables.logical_input_bytes,
                        tables.whole_sst_bytes,
                        tables.blocks,
                        digest.rows,
                        digest.value_bytes,
                        digest.sample_checksum,
                        stats.keys,
                        stats.total_size,
                        wall.as_secs_f64() * 1_000_000.0,
                        cpu.as_secs_f64() * 1_000_000.0,
                        repetitions,
                    );
                };
                let timing = measure(|| scan_once(&tables, &rows, case, false), expected);
                report("scan", expected, timing);
                if case.ssts == 1 && case.versions_per_sst == 1 {
                    let expected = point_once(&tables.tables[0], &rows, &probes, true);
                    let timing = measure(
                        || point_once(&tables.tables[0], &rows, &probes, false),
                        expected,
                    );
                    report("point-256", expected, timing);
                }
            }
        }
    }
    Ok(())
}
