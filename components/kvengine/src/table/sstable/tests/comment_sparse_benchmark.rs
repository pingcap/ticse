// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Reproducible data-block-body and complete-SST size comparison for RowV2
//! records.

use std::{
    convert::TryInto,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
};

use cloud_encryption::EncryptionState;
use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        row::v2::encoder_for_test::{Column, RowEncoder},
        table::encode_row_key,
    },
    expr::EvalContext,
};

use super::{
    BlockV1Builder, BuilderImpl, SsTable,
    split_columns_block_builder::SplitColumnsBlockBuilder,
    split_columns_encoding::{BlockMode, HEADER_BLOCK_MODE_OFFSET, HEADER_MODE_PARAMETER_OFFSET},
};
use crate::table::{
    ChecksumType, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION, Value, ZSTD_COMPRESSION,
    file::InMemFile,
};

const ROW_COUNT: usize = 1200;
const BLOCK_SIZE: usize = 64 * 1024;
const FILE_ID: u64 = 6245;

fn mix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn selected_ids(row: usize, distributed: bool) -> Vec<i64> {
    if !distributed {
        return (0..10).map(|index| 1 + index * 100).collect();
    }
    let mut state = mix64(row as u64 ^ 0x6245_2026);
    let mut ids = Vec::with_capacity(10);
    while ids.len() < 10 {
        state = mix64(state);
        let id = (state % 1000 + 1) as i64;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    ids
}

pub(super) fn make_rows(distributed: bool, explicit_null: bool) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..ROW_COUNT)
        .map(|row_index| {
            let selected = selected_ids(row_index, distributed);
            let column_ids: Vec<i64> = if explicit_null {
                (1..=1000).collect()
            } else {
                selected.clone()
            };
            let columns = column_ids
                .into_iter()
                .map(|id| {
                    let value = if selected.binary_search(&id).is_ok() {
                        let unique_id = ((row_index as u64) << 32) | id as u64;
                        ScalarValue::Bytes(Some(mix64(unique_id).to_le_bytes().to_vec()))
                    } else {
                        ScalarValue::Bytes(None)
                    };
                    Column::new(id, value)
                })
                .collect();
            let mut row = Vec::new();
            row.write_row(&mut EvalContext::default(), columns).unwrap();
            assert_eq!(row.len(), if explicit_null { 4126 } else { 166 });
            let key = encode_row_key(300, row_index as i64 + 1);
            assert_eq!(key.len(), 19);
            let encoded = Value::encode_buf(0, &[], row_index as u64 + 1, &row);
            (key, encoded)
        })
        .collect()
}

fn make_fixed_dense_rows(explicit_null: bool) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..ROW_COUNT)
        .map(|row_index| {
            let last_id = if explicit_null { 100 } else { 90 };
            let columns = (1..=last_id)
                .map(|id| {
                    let value = if id <= 90 {
                        let unique_id = ((row_index as u64) << 32) | id as u64;
                        ScalarValue::Bytes(Some(mix64(unique_id).to_le_bytes().to_vec()))
                    } else {
                        ScalarValue::Bytes(None)
                    };
                    Column::new(id, value)
                })
                .collect();
            let mut row = Vec::new();
            row.write_row(&mut EvalContext::default(), columns).unwrap();
            assert_eq!(row.len(), if explicit_null { 1006 } else { 996 });
            let key = encode_row_key(300, row_index as i64 + 1);
            assert_eq!(key.len(), 19);
            let encoded = Value::encode_buf(0, &[], row_index as u64 + 1, &row);
            (key, encoded)
        })
        .collect()
}

fn make_all_present_rows(
    column_count: i64,
    constant_across_rows: bool,
    value_len: usize,
    row_count: usize,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    assert!(matches!(value_len, 1 | 8 | 20));
    (0..row_count)
        .map(|row_index| {
            let columns = (1..=column_count)
                .map(|id| {
                    let unique_id = if constant_across_rows {
                        id as u64
                    } else {
                        ((row_index as u64) << 32) | id as u64
                    };
                    let mut value = mix64(unique_id).to_le_bytes().to_vec();
                    if value_len == 20 {
                        value.extend_from_slice(
                            &mix64(unique_id ^ 0x7b28_04a9_93e1_6d5f).to_le_bytes(),
                        );
                        value.extend_from_slice(
                            &mix64(unique_id ^ 0xd92e_7314_4b6c_50a1).to_le_bytes()[..4],
                        );
                    }
                    value.truncate(value_len);
                    Column::new(id, ScalarValue::Bytes(Some(value)))
                })
                .collect();
            let mut row = Vec::new();
            row.write_row(&mut EvalContext::default(), columns).unwrap();
            let key = encode_row_key(300, row_index as i64 + 1);
            (key, Value::encode_buf(0, &[], row_index as u64 + 1, &row))
        })
        .collect()
}

#[derive(Clone, Copy)]
pub(super) enum EqualPayloadShape {
    FixedEight,
    StableColumnWidths,
    ShuffledRowWidths,
}

impl EqualPayloadShape {
    fn name(self) -> &'static str {
        match self {
            Self::FixedEight => "fixed-8B",
            Self::StableColumnWidths => "stable-shuffled-4-6-8-14B",
            Self::ShuffledRowWidths => "row-shuffled-4-6-8-14B",
        }
    }
}

// Fisher-Yates preserves exactly 250 columns at each length while breaking
// the four-column period. A row-specific seed gives each row its own shuffle.
fn shuffled_length_phases(seed: u64) -> Vec<usize> {
    let mut phases = (0..1000).map(|column| column % 4).collect::<Vec<_>>();
    let mut state = seed;
    for index in (1..phases.len()).rev() {
        state = mix64(state);
        phases.swap(index, state as usize % (index + 1));
    }
    phases
}

// Every operation is invertible on u32, so different (row, column) pairs
// cannot share the first four bytes of a value.
fn permute_cell_id(mut value: u32) -> u32 {
    value ^= value >> 16;
    value = value.wrapping_mul(0x7feb_352d);
    value ^= value >> 15;
    value = value.wrapping_mul(0x846c_a68b);
    value ^ (value >> 16)
}

pub(super) fn make_equal_payload_rows(shape: EqualPayloadShape) -> Vec<(Vec<u8>, Vec<u8>)> {
    const LENGTHS: [usize; 4] = [4, 6, 8, 14];
    let stable_phases = shuffled_length_phases(0x8c3e_720a_19f5_b46d);
    (0..64)
        .map(|row_index| {
            let row_phases = matches!(shape, EqualPayloadShape::ShuffledRowWidths)
                .then(|| shuffled_length_phases(0x5b62_97f4_d01a_3e8c ^ row_index as u64));
            let phases = row_phases.as_deref().unwrap_or(&stable_phases);
            let value_len = |id: i64| {
                if matches!(shape, EqualPayloadShape::FixedEight) {
                    8
                } else {
                    LENGTHS[phases[id as usize - 1]]
                }
            };
            let row_payload_bytes: usize = (1..=1000).map(|id| value_len(id)).sum();
            assert_eq!(row_payload_bytes, 8_000);
            let columns = (1..=1000)
                .map(|id| {
                    let cell_id = ((row_index as u32) << 16) | id as u32;
                    let stream_key = ((row_index as u64) << 32) | id as u64;
                    let mut value = [0; 14];
                    value[..4].copy_from_slice(&permute_cell_id(cell_id).to_le_bytes());
                    value[4..12]
                        .copy_from_slice(&mix64(stream_key ^ 0xb615_ef72_04c8_9a3d).to_le_bytes());
                    value[12..14].copy_from_slice(
                        &mix64(stream_key ^ 0x394a_17d0_e862_bc5f).to_le_bytes()[..2],
                    );
                    Column::new(
                        id,
                        ScalarValue::Bytes(Some(value[..value_len(id)].to_vec())),
                    )
                })
                .collect();
            let mut row = Vec::new();
            row.write_row(&mut EvalContext::default(), columns).unwrap();
            let key = encode_row_key(300, row_index as i64 + 1);
            (key, Value::encode_buf(0, &[], row_index as u64 + 1, &row))
        })
        .collect()
}

fn build_v1(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    build_v1_with_compression(rows, NO_COMPRESSION, 0, ChecksumType::None)
}

fn build_v1_with_compression(
    rows: &[(Vec<u8>, Vec<u8>)],
    compression_type: u8,
    compression_level: i32,
    checksum_type: ChecksumType,
) -> Vec<u8> {
    let mut builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
        FILE_ID,
        BLOCK_SIZE,
        compression_type,
        compression_level,
        checksum_type,
        None,
    );
    for (key, value) in rows {
        builder
            .add(InnerKey::from_inner_buf(key), &Value::decode(value), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    bytes
}

fn build_split(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    build_split_with_compression(rows, NO_COMPRESSION, 0, ChecksumType::None)
}

fn build_split_with_compression(
    rows: &[(Vec<u8>, Vec<u8>)],
    compression_type: u8,
    compression_level: i32,
    checksum_type: ChecksumType,
) -> Vec<u8> {
    let mut builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
        FILE_ID,
        BLOCK_SIZE,
        compression_type,
        compression_level,
        checksum_type,
        None,
    );
    for (key, value) in rows {
        builder
            .add_split_columns(InnerKey::from_inner_buf(key), &Value::decode(value), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    bytes
}

fn build_split_forced_columns(rows: &[(Vec<u8>, Vec<u8>)], codec: u8, level: i32) -> Vec<u8> {
    let mut builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
        FILE_ID,
        BLOCK_SIZE,
        codec,
        level,
        ChecksumType::Crc32c,
        None,
    );
    builder.force_columns_only_for_test();
    for (key, value) in rows {
        builder
            .add_split_columns(InnerKey::from_inner_buf(key), &Value::decode(value), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    bytes
}

fn extract_bodies(bytes: Vec<u8>, rows: &[(Vec<u8>, Vec<u8>)]) -> (Vec<Vec<u8>>, usize) {
    let table = SsTable::new(
        Arc::new(InMemFile::new(FILE_ID, bytes.clone().into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let mut iterator = table.new_iterator(false, false);
    iterator.rewind().unwrap();
    for (key, value) in rows {
        assert!(iterator.valid());
        assert_eq!(iterator.key(), InnerKey::from_inner_buf(key));
        let expected = Value::decode(value);
        let actual = iterator.value();
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.get_value(), expected.get_value());
        iterator.next().unwrap();
    }
    assert!(!iterator.valid());

    let index = table.try_load_index(false).unwrap();
    let data_end = table.footer().data_len();
    let first_block_rows = if index.num_blocks() > 1 {
        let next_first_key = index.clone_block_key(1);
        rows.iter()
            .position(|(key, _)| InnerKey::from_inner_buf(key) == next_first_key.as_ref())
            .unwrap()
    } else {
        rows.len()
    };
    let bodies = (0..index.num_blocks())
        .map(|block_index| {
            let start = index.get_block_addr(block_index).curr_off as usize;
            let end = if block_index + 1 == index.num_blocks() {
                data_end
            } else {
                index.get_block_addr(block_index + 1).curr_off as usize
            };
            assert!(start + 4 < end);
            bytes[start + 4..end].to_vec() // Skip the SST checksum word.
        })
        .collect();
    (bodies, first_block_rows)
}

enum CliCodec {
    Lz4,
    Zstd,
}

enum BenchFormat {
    BlockV1,
    Split,
}

impl BenchFormat {
    fn name(&self) -> &'static str {
        match self {
            Self::BlockV1 => "BlockV1",
            Self::Split => "Split",
        }
    }

    fn build(&self, rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
        match self {
            Self::BlockV1 => build_v1(rows),
            Self::Split => build_split(rows),
        }
    }

    fn build_compressed(
        &self,
        rows: &[(Vec<u8>, Vec<u8>)],
        compression_type: u8,
        compression_level: i32,
    ) -> Vec<u8> {
        match self {
            Self::BlockV1 => build_v1_with_compression(
                rows,
                compression_type,
                compression_level,
                ChecksumType::Crc32c,
            ),
            Self::Split => build_split_with_compression(
                rows,
                compression_type,
                compression_level,
                ChecksumType::Crc32c,
            ),
        }
    }
}

fn compressed_len(program: &Path, codec: CliCodec, input: &Path, output: &Path) -> usize {
    let mut command = Command::new(program);
    match codec {
        CliCodec::Lz4 => {
            command.args(["-1", "-q", "-f"]).arg(input).arg(output);
        }
        CliCodec::Zstd => {
            command
                .args(["-3", "-q", "-f", "-o"])
                .arg(output)
                .arg(input);
        }
    }
    let result = command.output().unwrap();
    assert!(
        result.status.success(),
        "{} failed: {}",
        program.display(),
        String::from_utf8_lossy(&result.stderr)
    );
    fs::metadata(output).unwrap().len() as usize
}

fn report_case(pattern: &str, rows: &[(Vec<u8>, Vec<u8>)], lz4: &Path, zstd: &Path, dir: &Path) {
    let input = dir.join("body");
    let lz4_output = dir.join("body.lz4");
    let zstd_output = dir.join("body.zst");
    for format in [BenchFormat::BlockV1, BenchFormat::Split] {
        let (bodies, first_block_rows) = extract_bodies(format.build(rows), rows);
        let mut raw_size = 0;
        let mut lz4_size = 0;
        let mut zstd_size = 0;
        for body in &bodies {
            fs::write(&input, body).unwrap();
            raw_size += body.len();
            lz4_size += compressed_len(lz4, CliCodec::Lz4, &input, &lz4_output);
            zstd_size += compressed_len(zstd, CliCodec::Zstd, &input, &zstd_output);
        }
        let sst_lz4_size = format.build_compressed(rows, LZ4_COMPRESSION, 0).len();
        let sst_zstd_size = format.build_compressed(rows, ZSTD_COMPRESSION, 3).len();
        let format = format.name();
        println!(
            "{pattern} {format}: blocks={}, first_block_rows={first_block_rows}, raw_total={raw_size}, lz4_total={lz4_size}, zstd_total={zstd_size}, sst_lz4_total={sst_lz4_size}, sst_zstd_total={sst_zstd_size}, raw={:.2}, lz4-1={:.2}, zstd-3={:.2} B/row",
            bodies.len(),
            raw_size as f64 / ROW_COUNT as f64,
            lz4_size as f64 / ROW_COUNT as f64,
            zstd_size as f64 / ROW_COUNT as f64,
        );
    }
}

/// Run with `SPLIT_BENCH_LZ4=/path/to/lz4 SPLIT_BENCH_ZSTD=/path/to/zstd
/// cargo test -p kvengine --lib benchmark_comment_sparse_rows --features
/// testexport -- --ignored --nocapture`. CLI totals are body-only; SST totals
/// use the production compressors and include the full file envelope.
#[test]
#[ignore = "manual CLI-compressed data-block body comparison"]
fn benchmark_comment_sparse_rows() {
    let lz4 = PathBuf::from(env::var_os("SPLIT_BENCH_LZ4").unwrap_or_else(|| "lz4".into()));
    let zstd = PathBuf::from(env::var_os("SPLIT_BENCH_ZSTD").unwrap_or_else(|| "zstd".into()));
    let directory = tempfile::tempdir().unwrap();
    for (pattern, distributed, explicit_null) in [
        ("fixed-absent", false, false),
        ("distributed-absent", true, false),
        ("distributed-null", true, true),
        ("fixed-null", false, true),
    ] {
        let rows = make_rows(distributed, explicit_null);
        report_case(pattern, &rows, &lz4, &zstd, directory.path());
    }
}

/// Single-table 100-column case with the same 90 populated columns in every
/// row. The remaining ten columns are tested both as absent and as explicit
/// NULL.
#[test]
#[ignore = "manual CLI-compressed data-block body comparison"]
fn benchmark_fixed_90_of_100_columns() {
    let lz4 = PathBuf::from(env::var_os("SPLIT_BENCH_LZ4").unwrap_or_else(|| "lz4".into()));
    let zstd = PathBuf::from(env::var_os("SPLIT_BENCH_ZSTD").unwrap_or_else(|| "zstd".into()));
    let directory = tempfile::tempdir().unwrap();
    for (pattern, explicit_null) in [("fixed-90-absent-10", false), ("fixed-90-null-10", true)] {
        let rows = make_fixed_dense_rows(explicit_null);
        report_case(pattern, &rows, &lz4, &zstd, directory.path());
    }
}

fn count_split_layouts(table: &SsTable) -> [usize; 4] {
    let index = table.try_load_index(false).unwrap();
    let mut modes = [0; 4]; // Raw, column-only, row-only, mixed.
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
                match (parameter >> 8 > 0, parameter & 0xff > 0) {
                    (true, false) => 1,
                    (false, true) => 2,
                    (true, true) => 3,
                    (false, false) => panic!("Hybrid block has no transformed section"),
                }
            }
            _ => panic!("unknown Split block mode"),
        };
        modes[layout] += 1;
    }
    modes
}

fn assert_rows_readable(table: &SsTable, rows: &[(Vec<u8>, Vec<u8>)]) {
    let mut iterator = table.new_iterator(false, false);
    iterator.rewind().unwrap();
    for (key, value) in rows {
        assert!(iterator.valid());
        assert_eq!(iterator.key(), InnerKey::from_inner_buf(key));
        assert_eq!(
            iterator.value().get_value(),
            Value::decode(value).get_value()
        );
        iterator.next().unwrap();
    }
    assert!(!iterator.valid());
}

fn measure_all_present_sst(
    bytes: Vec<u8>,
    rows: &[(Vec<u8>, Vec<u8>)],
    split: bool,
) -> (usize, usize, usize, [usize; 4]) {
    let size = bytes.len();
    let table = SsTable::new(
        Arc::new(InMemFile::new(FILE_ID, bytes.into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    assert_rows_readable(&table, rows);
    let data_bytes = table.footer().data_len();
    let blocks = table.try_load_index(false).unwrap().num_blocks();
    let layouts = if split {
        count_split_layouts(&table)
    } else {
        [0; 4]
    };
    (size, data_bytes, blocks, layouts)
}

/// Compare complete SST sizes for wide, all-present rows with distinct values
/// or with values constant across rows for each column. Both formats receive
/// the same RowV2 rows and use 64 KiB blocks with CRC32c checksums.
#[test]
#[ignore = "manual all-present wide-row SST comparison"]
fn benchmark_all_present_wide_rows() {
    for (pattern, constant_across_rows) in [("unique", false), ("column-constant", true)] {
        for column_count in [1017, 1500, 2048, 3072, 4096] {
            let rows = make_all_present_rows(column_count, constant_across_rows, 8, 64);
            for (codec_name, codec, level) in [
                ("None", NO_COMPRESSION, 0),
                ("LZ4", LZ4_COMPRESSION, 0),
                ("Zstd3", ZSTD_COMPRESSION, 3),
            ] {
                for format in [BenchFormat::BlockV1, BenchFormat::Split] {
                    let bytes = match format {
                        BenchFormat::BlockV1 => {
                            build_v1_with_compression(&rows, codec, level, ChecksumType::Crc32c)
                        }
                        BenchFormat::Split => {
                            build_split_with_compression(&rows, codec, level, ChecksumType::Crc32c)
                        }
                    };
                    let sst_bytes = bytes.len();
                    let table = SsTable::new(
                        Arc::new(InMemFile::new(FILE_ID, bytes.into())),
                        super::BlockCache::None,
                        EncryptionState::Disabled,
                    )
                    .unwrap();
                    assert_rows_readable(&table, &rows);
                    let index = table.try_load_index(false).unwrap();
                    let modes = if matches!(format, BenchFormat::Split) {
                        count_split_layouts(&table)
                    } else {
                        [0; 4]
                    };
                    println!(
                        "all-present pattern={pattern} columns={column_count} rows={} codec={codec_name} format={} sst_bytes={sst_bytes} blocks={} modes_raw_col_row_mixed={modes:?}",
                        rows.len(),
                        format.name(),
                        index.num_blocks(),
                    );
                }
            }
        }
    }
}

/// Measure the actual column-only encoding even where the production selector
/// prefers row-only. This hook changes only the test builder's layout choice.
#[test]
#[ignore = "manual forced-column wide-row SST comparison"]
fn benchmark_all_present_wide_rows_forced_columns() {
    for column_count in [1017, 1500, 2048, 3072, 4096] {
        let rows = make_all_present_rows(column_count, false, 8, 64);
        for (codec_name, codec, level) in [
            ("None", NO_COMPRESSION, 0),
            ("LZ4", LZ4_COMPRESSION, 0),
            ("Zstd3", ZSTD_COMPRESSION, 3),
        ] {
            let block_v1_bytes =
                build_v1_with_compression(&rows, codec, level, ChecksumType::Crc32c).len();
            let auto_split_bytes =
                build_split_with_compression(&rows, codec, level, ChecksumType::Crc32c).len();
            let bytes = build_split_forced_columns(&rows, codec, level);
            let sst_bytes = bytes.len();
            let table = SsTable::new(
                Arc::new(InMemFile::new(FILE_ID, bytes.into())),
                super::BlockCache::None,
                EncryptionState::Disabled,
            )
            .unwrap();
            let blocks = table.try_load_index(false).unwrap().num_blocks();
            let modes = count_split_layouts(&table);
            assert_eq!(modes, [0, blocks, 0, 0]);
            assert_rows_readable(&table, &rows);
            println!(
                "all-present pattern=unique columns={column_count} rows={} codec={codec_name} block_v1_bytes={block_v1_bytes} auto_split_bytes={auto_split_bytes} forced_column_bytes={sst_bytes} forced_minus_auto_bytes={} forced_column_blocks={blocks} forced_modes_raw_col_row_mixed={modes:?}",
                rows.len(),
                sst_bytes as i64 - auto_split_bytes as i64,
            );
        }
    }
}

/// Short values make per-column directory bytes a larger fraction of the SST.
#[test]
#[ignore = "manual forced-column one-byte wide-row SST comparison"]
fn benchmark_all_present_one_byte_forced_columns() {
    for column_count in [1017, 1500, 2048, 3072, 4096] {
        let rows = make_all_present_rows(column_count, false, 1, 64);
        for (codec_name, codec, level) in
            [("LZ4", LZ4_COMPRESSION, 0), ("Zstd3", ZSTD_COMPRESSION, 3)]
        {
            let block_v1 = build_v1_with_compression(&rows, codec, level, ChecksumType::Crc32c);
            let auto_split =
                build_split_with_compression(&rows, codec, level, ChecksumType::Crc32c);
            let forced_columns = build_split_forced_columns(&rows, codec, level);
            let block_v1_bytes = block_v1.len();
            let auto_split_bytes = auto_split.len();
            let forced_column_bytes = forced_columns.len();
            for bytes in [block_v1, auto_split] {
                let table = SsTable::new(
                    Arc::new(InMemFile::new(FILE_ID, bytes.into())),
                    super::BlockCache::None,
                    EncryptionState::Disabled,
                )
                .unwrap();
                assert_rows_readable(&table, &rows);
            }
            let table = SsTable::new(
                Arc::new(InMemFile::new(FILE_ID, forced_columns.into())),
                super::BlockCache::None,
                EncryptionState::Disabled,
            )
            .unwrap();
            let blocks = table.try_load_index(false).unwrap().num_blocks();
            let modes = count_split_layouts(&table);
            assert_eq!(modes, [0, blocks, 0, 0]);
            assert_rows_readable(&table, &rows);
            println!(
                "all-present pattern=unique-1B columns={column_count} rows={} codec={codec_name} block_v1_bytes={block_v1_bytes} auto_split_bytes={auto_split_bytes} forced_column_bytes={forced_column_bytes} forced_minus_auto_bytes={} forced_column_blocks={blocks} forced_modes_raw_col_row_mixed={modes:?}",
                rows.len(),
                forced_column_bytes as i64 - auto_split_bytes as i64,
            );
        }
    }
}

fn report_all_present_small_column_counts(value_lengths: &[usize]) {
    for row_count in [ROW_COUNT, 64] {
        for column_count in [10, 20, 50, 90, 100] {
            for &value_len in value_lengths {
                let rows = make_all_present_rows(column_count, false, value_len, row_count);
                for (codec_name, codec, level) in
                    [("LZ4", LZ4_COMPRESSION, 0), ("Zstd3", ZSTD_COMPRESSION, 3)]
                {
                    let (v1_bytes, _, v1_blocks, _) = measure_all_present_sst(
                        build_v1_with_compression(&rows, codec, level, ChecksumType::Crc32c),
                        &rows,
                        false,
                    );
                    let (auto_bytes, _, auto_blocks, auto_layouts) = measure_all_present_sst(
                        build_split_with_compression(&rows, codec, level, ChecksumType::Crc32c),
                        &rows,
                        true,
                    );
                    let (forced_bytes, _, forced_blocks, forced_layouts) = measure_all_present_sst(
                        build_split_forced_columns(&rows, codec, level),
                        &rows,
                        true,
                    );
                    assert_eq!(
                        forced_layouts,
                        [0, forced_blocks, 0, 0],
                        "forced column layout failed for {column_count} columns and {row_count} rows"
                    );
                    println!(
                        "small-all-present columns={column_count} rows={row_count} value_bytes={value_len} codec={codec_name} v1_bytes={v1_bytes} v1_blocks={v1_blocks} auto_bytes={auto_bytes} auto_blocks={auto_blocks} auto_modes_raw_col_row_mixed={auto_layouts:?} forced_bytes={forced_bytes} forced_blocks={forced_blocks} forced_modes_raw_col_row_mixed={forced_layouts:?}"
                    );
                }
            }
        }
    }
}

/// Compare short and long all-present rows when the per-column directory is
/// amortized across few or many rows. `forced` must contain only column blocks.
#[test]
#[ignore = "manual small-column all-present SST comparison"]
fn benchmark_all_present_small_column_counts() {
    report_all_present_small_column_counts(&[8, 1]);
}

/// Compare the same layouts with unique, deterministic 20-byte values.
#[test]
#[ignore = "manual 20-byte all-present SST comparison"]
fn benchmark_all_present_twenty_byte_small_column_counts() {
    report_all_present_small_column_counts(&[20]);
}

/// Measure each size boundary for a fixed-width, all-present wide row: raw
/// cell values, RowV2, wrapped logical input, data blocks, and complete SST.
#[test]
#[ignore = "manual 1000/1017-column 20-byte SST comparison"]
fn benchmark_all_present_wide_twenty_byte_sizes() {
    for column_count in [1000, 1017] {
        let rows = make_all_present_rows(column_count, false, 20, 64);
        let cell_payload_bytes = column_count as usize * rows.len() * 20;
        let row_v2_bytes: usize = rows
            .iter()
            .map(|(_, encoded)| Value::decode(encoded).get_value().len())
            .sum();
        let key_bytes: usize = rows.iter().map(|(key, _)| key.len()).sum();
        let wrapped_value_bytes: usize = rows.iter().map(|(_, encoded)| encoded.len()).sum();
        let logical_input_bytes = key_bytes + wrapped_value_bytes;
        for (codec_name, codec, level) in [
            ("None", NO_COMPRESSION, 0),
            ("LZ4", LZ4_COMPRESSION, 0),
            ("Zstd3", ZSTD_COMPRESSION, 3),
        ] {
            let (v1_bytes, v1_data_bytes, v1_blocks, _) = measure_all_present_sst(
                build_v1_with_compression(&rows, codec, level, ChecksumType::Crc32c),
                &rows,
                false,
            );
            let (auto_bytes, auto_data_bytes, auto_blocks, auto_layouts) = measure_all_present_sst(
                build_split_with_compression(&rows, codec, level, ChecksumType::Crc32c),
                &rows,
                true,
            );
            let (forced_bytes, forced_data_bytes, forced_blocks, forced_layouts) =
                measure_all_present_sst(
                    build_split_forced_columns(&rows, codec, level),
                    &rows,
                    true,
                );
            assert_eq!(forced_layouts, [0, forced_blocks, 0, 0]);
            println!(
                "wide-20B columns={column_count} rows={} codec={codec_name} cell_payload_bytes={cell_payload_bytes} row_v2_bytes={row_v2_bytes} key_bytes={key_bytes} wrapped_value_bytes={wrapped_value_bytes} logical_input_bytes={logical_input_bytes} v1_sst_bytes={v1_bytes} v1_data_bytes={v1_data_bytes} v1_blocks={v1_blocks} auto_sst_bytes={auto_bytes} auto_data_bytes={auto_data_bytes} auto_blocks={auto_blocks} auto_modes_raw_col_row_mixed={auto_layouts:?} forced_sst_bytes={forced_bytes} forced_data_bytes={forced_data_bytes} forced_blocks={forced_blocks} forced_modes_raw_col_row_mixed={forced_layouts:?}",
                rows.len(),
            );
        }
    }
}

/// Hold total cell bytes and each cell's shared value prefix constant while
/// using balanced fixed-seed shuffles to change how lengths vary by column.
#[test]
#[ignore = "manual equal-payload wide-row length-shape SST comparison"]
fn benchmark_equal_payload_wide_length_shapes() {
    for shape in [
        EqualPayloadShape::FixedEight,
        EqualPayloadShape::StableColumnWidths,
        EqualPayloadShape::ShuffledRowWidths,
    ] {
        let rows = make_equal_payload_rows(shape);
        let cell_payload_bytes = rows.len() * 8_000;
        assert_eq!(cell_payload_bytes, 512_000);
        let row_v2_bytes: usize = rows
            .iter()
            .map(|(_, encoded)| Value::decode(encoded).get_value().len())
            .sum();
        let key_bytes: usize = rows.iter().map(|(key, _)| key.len()).sum();
        let wrapped_value_bytes: usize = rows.iter().map(|(_, encoded)| encoded.len()).sum();
        let logical_input_bytes = key_bytes + wrapped_value_bytes;
        assert_eq!(row_v2_bytes, 1_024_384);
        assert_eq!(logical_input_bytes, 1_026_240);
        for (codec_name, codec, level) in [
            ("None", NO_COMPRESSION, 0),
            ("LZ4", LZ4_COMPRESSION, 0),
            ("Zstd3", ZSTD_COMPRESSION, 3),
        ] {
            let (v1_bytes, v1_data_bytes, v1_blocks, _) = measure_all_present_sst(
                build_v1_with_compression(&rows, codec, level, ChecksumType::Crc32c),
                &rows,
                false,
            );
            let (auto_bytes, auto_data_bytes, auto_blocks, auto_layouts) = measure_all_present_sst(
                build_split_with_compression(&rows, codec, level, ChecksumType::Crc32c),
                &rows,
                true,
            );
            let (forced_bytes, forced_data_bytes, forced_blocks, forced_layouts) =
                measure_all_present_sst(
                    build_split_forced_columns(&rows, codec, level),
                    &rows,
                    true,
                );
            assert_eq!(forced_layouts, [0, forced_blocks, 0, 0]);
            println!(
                "equal-payload shape={} columns=1000 rows={} codec={codec_name} cell_payload_bytes={cell_payload_bytes} row_v2_bytes={row_v2_bytes} key_bytes={key_bytes} wrapped_value_bytes={wrapped_value_bytes} logical_input_bytes={logical_input_bytes} v1_sst_bytes={v1_bytes} v1_data_bytes={v1_data_bytes} v1_blocks={v1_blocks} auto_sst_bytes={auto_bytes} auto_data_bytes={auto_data_bytes} auto_blocks={auto_blocks} auto_modes_raw_col_row_mixed={auto_layouts:?} forced_sst_bytes={forced_bytes} forced_data_bytes={forced_data_bytes} forced_blocks={forced_blocks} forced_modes_raw_col_row_mixed={forced_layouts:?}",
                shape.name(),
                rows.len(),
            );
        }
    }
}
