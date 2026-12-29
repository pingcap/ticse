// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Split row-scan regression coverage and single-region RPC comparisons.

use std::{
    env,
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    str::FromStr,
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use kvengine::{
    TableRef, WRITE_CF,
    table::{
        NO_COMPRESSION, ZSTD_COMPRESSION,
        sstable::{BlockCacheType, BlockFormat},
    },
};
use kvproto::coprocessor::{KeyRange, Request, Response};
use protobuf::Message;
use test_cloud_server::{
    MajorCompactionTarget, ServerCluster,
    client::ClusterClient,
    copr::{build_dag, build_schema},
};
use test_coprocessor::DagChunkSpliter;
use tidb_query_common::storage::RowValue;
use tidb_query_datatype::{
    Collation, FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        data_type::ScalarValue,
        mysql::{Decimal, Time, TimeType},
        row::v2::{
            RowSlice,
            encoder_for_test::{Column, RowEncoder},
        },
        table::encode_row_key,
    },
    expr::EvalContext,
};
use tikv::{
    coprocessor::REQ_TYPE_DAG,
    storage::{Scanner, config::StorageRuntimeConfig, txn::CloudStoreScanner},
};
use tikv_util::config::ReadableSize;
use tipb::{ColumnInfo, ExecType, Executor, TableScan};
use txn_types::{Key, TsSet};

use crate::alloc_node_id;

const KEYSPACE_ID: u32 = 1;
const TABLE_ID: i64 = 300;
const COLUMN_COUNT: usize = 1_000;
const POINT_PROBES: usize = 256;
const SCAN_SAMPLES: usize = 9;
const ROUNDS: usize = 3;
const TPCE_WIDE_ROWS: usize = 1_024;
const TRADE_STORED_COLUMNS: usize = 14;

#[derive(Clone, Copy)]
enum TpceKind {
    Int,
    Decimal,
    Bytes,
    Date,
    DateTime,
    Bool,
}

use TpceKind::{Bool as B, Bytes as S, Date as DATE, DateTime as TS, Decimal as D, Int as I};

struct TpceSchema {
    name: &'static str,
    file_name: &'static str,
    table_id: i64,
    row_count: usize,
    columns: &'static [TpceKind],
    nullable: &'static [usize],
}

// Matches the EGen TPC-E fixture's DBT-5 column order and nullability.
// The first BIGINT is the clustered record handle, not a RowV2 value.
const TPCE_TRADE_COLUMNS: [TpceKind; TRADE_STORED_COLUMNS + 1] =
    [I, TS, S, S, B, S, I, D, I, S, D, D, D, D, B];

const fn make_tpce_wide_columns<const N: usize>() -> [TpceKind; N] {
    let mut columns = [TpceKind::Int; N];
    let mut index = 1;
    while index < N {
        columns[index] = TPCE_TRADE_COLUMNS[1 + (index - 1) % TRADE_STORED_COLUMNS];
        index += 1;
    }
    columns
}

const TPCE_TABLES: &[TpceSchema] = &[
    TpceSchema {
        name: "customer",
        file_name: "Customer.txt",
        table_id: 20_002,
        row_count: 1_000,
        columns: &[
            I, S, S, S, S, S, S, I, DATE, I, S, S, S, S, S, S, S, S, S, S, S, S, S, S,
        ],
        nullable: &[5, 6, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23],
    },
    TpceSchema {
        name: "trade",
        file_name: "Trade.txt",
        table_id: 20_015,
        row_count: 57_600,
        columns: &TPCE_TRADE_COLUMNS,
        nullable: &[10],
    },
    TpceSchema {
        name: "customer_account",
        file_name: "CustomerAccount.txt",
        table_id: 20_017,
        row_count: 5_000,
        columns: &[I, I, I, S, I, D],
        nullable: &[3],
    },
    TpceSchema {
        name: "company",
        file_name: "Company.txt",
        table_id: 20_018,
        row_count: 500,
        columns: &[I, S, S, S, S, S, I, S, DATE],
        nullable: &[],
    },
    TpceSchema {
        name: "address",
        file_name: "Address.txt",
        table_id: 20_019,
        row_count: 1_504,
        columns: &[I, S, S, S, S],
        nullable: &[1, 2, 4],
    },
    TpceSchema {
        name: "cash_transaction",
        file_name: "CashTransaction.txt",
        table_id: 20_020,
        row_count: 52_859,
        columns: &[I, TS, D, S],
        nullable: &[3],
    },
    TpceSchema {
        name: "settlement",
        file_name: "Settlement.txt",
        table_id: 20_021,
        row_count: 57_600,
        columns: &[I, S, DATE, D],
        nullable: &[],
    },
    TpceSchema {
        name: "holding",
        file_name: "Holding.txt",
        table_id: 20_022,
        row_count: 40_220,
        columns: &[I, I, S, TS, D, I],
        nullable: &[],
    },
];

// Synthetic tables assembled from distinct EGen Trade source rows. Narrower
// schemas retain the same field types and source values as the wider prefix.
// Each schema runs separately; these are not native TPC-E tables.
static TPCE_WIDE_SCHEMAS: &[TpceSchema] = &[
    TpceSchema {
        name: "trade-derived-50",
        file_name: "Trade.txt",
        table_id: 20_016,
        row_count: TPCE_WIDE_ROWS,
        columns: &make_tpce_wide_columns::<51>(),
        nullable: &[],
    },
    TpceSchema {
        name: "trade-derived-100",
        file_name: "Trade.txt",
        table_id: 20_016,
        row_count: TPCE_WIDE_ROWS,
        columns: &make_tpce_wide_columns::<101>(),
        nullable: &[],
    },
    TpceSchema {
        name: "trade-derived-1000",
        file_name: "Trade.txt",
        table_id: 20_016,
        row_count: TPCE_WIDE_ROWS,
        columns: &make_tpce_wide_columns::<1001>(),
        nullable: &[],
    },
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Storage {
    L0,
    Compacted,
}

impl Storage {
    fn name(self) -> &'static str {
        match self {
            Self::L0 => "l0",
            Self::Compacted => "compacted",
        }
    }

    fn compression(self) -> u8 {
        match self {
            Self::L0 => NO_COMPRESSION,
            Self::Compacted => ZSTD_COMPRESSION,
        }
    }

    fn compression_name(self) -> &'static str {
        match self {
            Self::L0 => "none",
            Self::Compacted => "zstd-3",
        }
    }
}

#[derive(Clone, Copy)]
enum Case {
    StableWidths,
    RowShuffledWidths,
    DistributedAbsent,
    DistributedNull,
}

impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::StableWidths => "stable-4-6-8-14B",
            Self::RowShuffledWidths => "row-shuffled-4-6-8-14B",
            Self::DistributedAbsent => "distributed-absent",
            Self::DistributedNull => "distributed-null",
        }
    }

    fn rows(self) -> usize {
        match self {
            Self::StableWidths | Self::RowShuffledWidths => 1_024,
            Self::DistributedAbsent | Self::DistributedNull => 1_200,
        }
    }
}

struct Rows {
    keys: Vec<Vec<u8>>,
    values: Vec<Vec<u8>>,
    input_bytes: usize,
    kind: RowsKind,
}

enum RowsKind {
    Synthetic(Case),
    Tpce {
        schema: &'static TpceSchema,
        expected: Vec<Vec<Datum>>,
        all_stored_nullable: bool,
    },
}

struct Fixture {
    cluster: ServerCluster,
    client: ClusterClient,
    request: Request,
    read_ts: u64,
    node_id: u16,
    region_id: u64,
    sst_bytes: u64,
    blocks: usize,
    tables: usize,
    load_wall: Duration,
}

#[derive(Default)]
struct Samples {
    point_p50: Vec<Duration>,
    point_p99: Vec<Duration>,
    scan_p50: Vec<Duration>,
    scan_p99: Vec<Duration>,
    cpu_p50: Vec<Duration>,
    cpu_p99: Vec<Duration>,
}

fn mix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn shuffled_phases(seed: u64) -> Vec<usize> {
    let mut phases = (0..COLUMN_COUNT).map(|id| id % 4).collect::<Vec<_>>();
    let mut state = seed;
    for index in (1..phases.len()).rev() {
        state = mix64(state);
        phases.swap(index, state as usize % (index + 1));
    }
    phases
}

fn permute_cell_id(mut value: u32) -> u32 {
    value ^= value >> 16;
    value = value.wrapping_mul(0x7feb_352d);
    value ^= value >> 15;
    value = value.wrapping_mul(0x846c_a68b);
    value ^ (value >> 16)
}

fn selected_ids(row: usize, count: usize, column_count: usize) -> Vec<i64> {
    assert!(count <= column_count);
    if count == column_count {
        return (1..=column_count as i64).collect();
    }
    let mut state = mix64(row as u64 ^ 0x6245_2026);
    let mut ids = Vec::with_capacity(count);
    let mut selected = vec![false; column_count];
    while ids.len() < count {
        state = mix64(state);
        let id = (state % column_count as u64 + 1) as i64;
        if !selected[id as usize - 1] {
            selected[id as usize - 1] = true;
            ids.push(id);
        }
    }
    ids.sort_unstable();
    ids
}

fn expected_cells(case: Case, row: usize) -> Vec<Option<Vec<u8>>> {
    const LENGTHS: [usize; 4] = [4, 6, 8, 14];
    match case {
        Case::StableWidths | Case::RowShuffledWidths => {
            let seed = if matches!(case, Case::StableWidths) {
                0x8c3e_720a_19f5_b46d
            } else {
                0x5b62_97f4_d01a_3e8c ^ row as u64
            };
            let phases = shuffled_phases(seed);
            (1..=COLUMN_COUNT)
                .map(|id| {
                    let cell_id = ((row as u32) << 16) | id as u32;
                    let stream_key = ((row as u64) << 32) | id as u64;
                    let mut value = [0; 14];
                    value[..4].copy_from_slice(&permute_cell_id(cell_id).to_le_bytes());
                    value[4..12]
                        .copy_from_slice(&mix64(stream_key ^ 0xb615_ef72_04c8_9a3d).to_le_bytes());
                    value[12..14].copy_from_slice(
                        &mix64(stream_key ^ 0x394a_17d0_e862_bc5f).to_le_bytes()[..2],
                    );
                    Some(value[..LENGTHS[phases[id - 1]]].to_vec())
                })
                .collect()
        }
        Case::DistributedAbsent | Case::DistributedNull => {
            let mut cells = vec![None; COLUMN_COUNT];
            for id in selected_ids(row, 10, COLUMN_COUNT) {
                let unique_id = ((row as u64) << 32) | id as u64;
                cells[id as usize - 1] = Some(mix64(unique_id).to_le_bytes().to_vec());
            }
            cells
        }
    }
}

fn make_rows(case: Case, row_count: usize) -> Rows {
    let mut keys = Vec::with_capacity(row_count);
    let mut values = Vec::with_capacity(row_count);
    let mut input_bytes = 0;
    for row in 0..row_count {
        let cells = expected_cells(case, row);
        let columns = cells
            .into_iter()
            .enumerate()
            .filter(|(_, value)| value.is_some() || matches!(case, Case::DistributedNull))
            .map(|(index, value)| Column::new(index as i64 + 1, ScalarValue::Bytes(value)))
            .collect();
        let mut value = Vec::new();
        value
            .write_row(&mut EvalContext::default(), columns)
            .unwrap();
        let mut key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
        key.extend_from_slice(&encode_row_key(TABLE_ID, row as i64 + 1));
        input_bytes += key.len() + value.len();
        keys.push(key);
        values.push(value);
    }
    Rows {
        keys,
        values,
        input_bytes,
        kind: RowsKind::Synthetic(case),
    }
}

fn parse_tpce_scalar(kind: TpceKind, field: &[u8], ctx: &mut EvalContext) -> (ScalarValue, Datum) {
    if field.is_empty() {
        let value = match kind {
            TpceKind::Int | TpceKind::Bool => ScalarValue::Int(None),
            TpceKind::Decimal => ScalarValue::Decimal(None),
            TpceKind::Bytes => ScalarValue::Bytes(None),
            TpceKind::Date | TpceKind::DateTime => ScalarValue::DateTime(None),
        };
        return (value, Datum::Null);
    }

    let text = || std::str::from_utf8(field).expect("TPC-E scalar field is UTF-8");
    match kind {
        TpceKind::Int => {
            let value = text().parse::<i64>().expect("TPC-E integer");
            (ScalarValue::Int(Some(value)), Datum::I64(value))
        }
        TpceKind::Bool => {
            let value = match field {
                b"0" => 0,
                b"1" => 1,
                _ => panic!("TPC-E boolean must be 0 or 1"),
            };
            (ScalarValue::Int(Some(value)), Datum::I64(value))
        }
        TpceKind::Decimal => {
            let value = Decimal::from_str(text()).expect("TPC-E decimal");
            (ScalarValue::Decimal(Some(value)), Datum::Dec(value))
        }
        TpceKind::Bytes => {
            let value = field.to_vec();
            (ScalarValue::Bytes(Some(value.clone())), Datum::Bytes(value))
        }
        TpceKind::Date | TpceKind::DateTime => {
            let value = if matches!(kind, TpceKind::Date) {
                Time::parse_date(ctx, text()).expect("TPC-E date")
            } else {
                Time::parse_datetime(ctx, text(), 3, false).expect("TPC-E timestamp")
            };
            let packed = value.to_packed_u64(ctx).unwrap();
            (ScalarValue::DateTime(Some(value)), Datum::U64(packed))
        }
    }
}

fn load_tpce_rows(root: &Path, schema: &'static TpceSchema) -> Rows {
    let path = root.join(schema.file_name);
    let file = File::open(&path).unwrap_or_else(|error| panic!("{}: {}", path.display(), error));
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut records = Vec::with_capacity(schema.row_count);
    let mut ctx = EvalContext::default();
    let mut input_bytes = 0;
    while reader.read_until(b'\n', &mut line).unwrap() != 0 {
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
            "{} field count",
            schema.name
        );
        let handle = std::str::from_utf8(fields[0])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let mut columns = Vec::with_capacity(fields.len() - 1);
        let mut expected = Vec::with_capacity(fields.len());
        expected.push(Datum::I64(handle));
        for (index, (&kind, field)) in schema.columns.iter().zip(&fields).enumerate().skip(1) {
            assert!(
                !field.is_empty() || schema.nullable.contains(&index),
                "{} row {} column {} unexpectedly NULL",
                schema.name,
                records.len() + 1,
                index + 1
            );
            let (value, datum) = parse_tpce_scalar(kind, field, &mut ctx);
            columns.push(Column::new(index as i64 + 1, value));
            expected.push(datum);
        }
        let mut value = Vec::new();
        value.write_row(&mut ctx, columns).unwrap();
        let mut key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
        key.extend_from_slice(&encode_row_key(schema.table_id, handle));
        input_bytes += key.len() + value.len();
        records.push((key, value, expected));
        line.clear();
    }
    assert_eq!(records.len(), schema.row_count, "{} row count", schema.name);
    records.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    assert!(
        records.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "{} duplicate record key",
        schema.name
    );
    let mut keys = Vec::with_capacity(records.len());
    let mut values = Vec::with_capacity(records.len());
    let mut expected = Vec::with_capacity(records.len());
    for (key, value, row) in records {
        keys.push(key);
        values.push(value);
        expected.push(row);
    }
    Rows {
        keys,
        values,
        input_bytes,
        kind: RowsKind::Tpce {
            schema,
            expected,
            all_stored_nullable: false,
        },
    }
}

fn scalar_from_tpce_datum(kind: TpceKind, datum: &Datum, ctx: &mut EvalContext) -> ScalarValue {
    match (kind, datum) {
        (TpceKind::Int | TpceKind::Bool, Datum::I64(value)) => ScalarValue::Int(Some(*value)),
        (TpceKind::Decimal, Datum::Dec(value)) => ScalarValue::Decimal(Some(*value)),
        (TpceKind::Bytes, Datum::Bytes(value)) => ScalarValue::Bytes(Some(value.clone())),
        (TpceKind::Date, Datum::U64(value)) => ScalarValue::DateTime(Some(
            Time::from_packed_u64(ctx, *value, TimeType::Date, 0).unwrap(),
        )),
        (TpceKind::DateTime, Datum::U64(value)) => ScalarValue::DateTime(Some(
            Time::from_packed_u64(ctx, *value, TimeType::DateTime, 3).unwrap(),
        )),
        _ => panic!("TPC-E source field has an unexpected encoded type or NULL"),
    }
}

fn make_tpce_wide_rows(
    root: &Path,
    schema: &'static TpceSchema,
    present_columns: usize,
    row_count: usize,
) -> (Rows, usize) {
    let column_count = schema.columns.len() - 1;
    assert!((1..=column_count).contains(&present_columns));
    let source_rows = match load_tpce_rows(root, &TPCE_TABLES[1]).kind {
        RowsKind::Tpce { expected, .. } => expected,
        RowsKind::Synthetic(_) => unreachable!(),
    };
    assert_eq!(source_rows.len(), 57_600);
    assert!(
        source_rows.iter().all(|row| {
            row.len() == TRADE_STORED_COLUMNS + 1 && !row[1..].contains(&Datum::Null)
        })
    );

    let groups = column_count.div_ceil(TRADE_STORED_COLUMNS);
    let mut ctx = EvalContext::default();
    let mut keys = Vec::with_capacity(row_count);
    let mut values = Vec::with_capacity(row_count);
    let mut expected = Vec::with_capacity(row_count);
    let mut input_bytes = 0;
    let mut cell_payload_bytes = 0;
    for row in 0..row_count {
        let mut selected_sources = Vec::with_capacity(groups);
        let present_ids = selected_ids(row, present_columns, column_count);
        let mut columns = Vec::with_capacity(present_columns);
        let mut expected_row = Vec::with_capacity(column_count + 1);
        expected_row.push(Datum::I64(row as i64 + 1));
        for group in 0..groups {
            // Keep source values stable when only the requested row count changes.
            let source_index = (row + group * TPCE_WIDE_ROWS) % source_rows.len();
            assert!(!selected_sources.contains(&source_index));
            selected_sources.push(source_index);
            for field in 0..TRADE_STORED_COLUMNS {
                let column = group * TRADE_STORED_COLUMNS + field;
                if column == column_count {
                    break;
                }
                if present_columns < column_count
                    && present_ids.binary_search(&(column as i64 + 1)).is_err()
                {
                    // The field is omitted from RowV2. SQL fills its nullable
                    // default; there is no stored NULL cell for this field.
                    expected_row.push(Datum::Null);
                    continue;
                }
                let kind = schema.columns[column + 1];
                let datum = &source_rows[source_index][field + 1];
                assert_ne!(*datum, Datum::Null);
                columns.push(Column::new(
                    column as i64 + 2,
                    scalar_from_tpce_datum(kind, datum, &mut ctx),
                ));
                expected_row.push(datum.clone());
            }
        }
        assert_eq!(selected_sources.len(), groups);
        assert_eq!(columns.len(), present_columns);
        assert_eq!(expected_row.len(), column_count + 1);
        let mut value = Vec::new();
        value.write_row(&mut ctx, columns).unwrap();
        cell_payload_bytes += RowSlice::from_bytes(&value).unwrap().values().len();
        let mut key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
        key.extend_from_slice(&encode_row_key(schema.table_id, row as i64 + 1));
        input_bytes += key.len() + value.len();
        keys.push(key);
        values.push(value);
        expected.push(expected_row);
    }
    assert_eq!(expected.len(), row_count);
    (
        Rows {
            keys,
            values,
            input_bytes,
            kind: RowsKind::Tpce {
                schema,
                expected,
                all_stored_nullable: present_columns < column_count,
            },
        },
        cell_payload_bytes,
    )
}

fn make_synthetic_dag() -> tipb::DagRequest {
    let columns = (1..=COLUMN_COUNT)
        .map(|id| format!("c{id} varchar"))
        .collect::<Vec<_>>()
        .join(", ");
    let schema = build_schema(&format!(
        "create table t{TABLE_ID} ({columns}, c1001 int, pk(c1001))"
    ));
    let projection = (1..=COLUMN_COUNT)
        .map(|id| format!("c{id}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut dag = build_dag(&format!("select {projection} from t{TABLE_ID}"), &schema);
    // Integer handles do not have common-handle datum fields. The shared
    // helper fills these IDs even when the integer PK is not projected.
    dag.mut_executors()[0]
        .mut_tbl_scan()
        .clear_primary_column_ids();
    dag
}

fn make_tpce_dag(
    schema: &TpceSchema,
    stored_columns: usize,
    all_stored_nullable: bool,
) -> tipb::DagRequest {
    // Project the integer handle and the requested prefix of stored fields.
    // An integer handle has no common-handle primary-column IDs.
    assert!(stored_columns < schema.columns.len());
    let output_columns = stored_columns + 1;
    let mut columns = Vec::with_capacity(output_columns);
    for (index, kind) in schema.columns.iter().take(output_columns).enumerate() {
        let mut info = ColumnInfo::default();
        info.set_column_id(index as i64 + 1);
        let field_type = match kind {
            TpceKind::Int => FieldTypeTp::LongLong,
            TpceKind::Bool => FieldTypeTp::Tiny,
            TpceKind::Decimal => FieldTypeTp::NewDecimal,
            TpceKind::Bytes => FieldTypeTp::VarChar,
            TpceKind::Date => FieldTypeTp::Date,
            TpceKind::DateTime => FieldTypeTp::DateTime,
        };
        info.set_tp(field_type as i32);
        info.set_collation(if matches!(kind, TpceKind::Bytes) {
            Collation::Utf8Mb4Bin as i32
        } else {
            Collation::Binary as i32
        });
        if matches!(kind, TpceKind::Decimal) {
            info.set_decimal(2);
        } else if matches!(kind, TpceKind::DateTime) {
            info.set_decimal(3);
        } else if matches!(kind, TpceKind::Date) {
            info.set_decimal(0);
        }
        let mut flags = FieldTypeFlag::empty();
        if index == 0 {
            info.set_pk_handle(true);
            flags |= FieldTypeFlag::PRIMARY_KEY;
        }
        if !(schema.nullable.contains(&index) || index != 0 && all_stored_nullable) {
            flags |= FieldTypeFlag::NOT_NULL;
        }
        info.set_flag(flags.bits() as i32);
        columns.push(info);
    }
    let mut scan = TableScan::default();
    scan.set_table_id(schema.table_id);
    scan.set_columns(columns.into());
    let mut executor = Executor::default();
    executor.set_tp(ExecType::TypeTableScan);
    executor.set_tbl_scan(scan);
    let mut dag = tipb::DagRequest::default();
    dag.set_executors(vec![executor].into());
    dag.set_output_offsets((0..output_columns as u32).collect());
    dag
}

fn make_request(read_ts: u64, rows: &Rows, page_rows: usize) -> Request {
    let (dag, start, end) = match &rows.kind {
        RowsKind::Synthetic(_) => {
            let mut start = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
            start.extend_from_slice(&encode_row_key(TABLE_ID, 1));
            let mut end = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
            end.extend_from_slice(&encode_row_key(TABLE_ID, rows.keys.len() as i64 + 1));
            (make_synthetic_dag(), start, end)
        }
        RowsKind::Tpce {
            schema,
            expected,
            all_stored_nullable,
        } => {
            let start = rows.keys.first().unwrap().clone();
            let mut end = rows.keys.last().unwrap().clone();
            // TiDB record keys have fixed length; this exclusive end includes
            // the final record even when EGen handles are sparse and large.
            end.push(0);
            (
                make_tpce_dag(schema, expected[0].len() - 1, *all_stored_nullable),
                start,
                end,
            )
        }
    };
    let mut range = KeyRange::default();
    range.set_start(start);
    range.set_end(end);
    let mut request = Request::default();
    request.set_tp(REQ_TYPE_DAG);
    request.set_start_ts(read_ts);
    request.set_is_cache_enabled(false);
    request.set_data(dag.write_to_bytes().unwrap());
    request.set_ranges(vec![range].into());
    // The defaults keep each projected page within the test client's 4 MiB
    // receive limit; the caller may override the row count for experiments.
    request.set_paging_size(page_rows as u64);
    request
}

fn build_fixture(
    rows: &Rows,
    format: BlockFormat,
    cache: BlockCacheType,
    storage: Storage,
    page_rows: usize,
) -> Fixture {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], move |_, conf| {
        conf.kvengine.compaction_request_version = 4;
        conf.kvengine.block_format = format;
        conf.kvengine.block_cache_type = cache;
        conf.kvengine.value_cache_capacity = 0.into();
        conf.kvengine.value_cache_double_check = false;
        conf.kvengine.blob_table_build_options.min_blob_size = u32::MAX;
        conf.kvengine.build_columnar = false;
        conf.kvengine.read_columnar = false;
        conf.storage.block_cache.capacity = Some(ReadableSize::mb(512).into());
        conf.storage.use_separated_scheduler_pool = true;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);
        conf.rocksdb.writecf.block_size = ReadableSize::kb(64);
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::mb(64);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::mb(64);
        conf.server.cop_max_resp_size = ReadableSize::mb(2);
        conf.dfs.zstd_compression_level = "3".to_owned();
        conf.readpool.unified.keyspace_fairness.enabled = true;
        conf.readpool.storage.use_unified_pool = Some(true);
        conf.readpool.coprocessor.use_unified_pool = Some(true);
    });
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    let started = Instant::now();
    for start in (0..rows.keys.len()).step_by(32) {
        let end = rows.keys.len().min(start + 32);
        client.put_kv(
            start..end,
            |index| rows.keys[index].clone(),
            |index| rows.values[index].clone(),
        );
    }
    let read_ts = client.get_ts().into_inner();
    let region_id = client.get_region_id(&rows.keys[0]);
    assert_eq!(client.get_region_id(rows.keys.last().unwrap()), region_id);
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(30)));
    if storage == Storage::Compacted {
        cluster.request_major_compaction(
            MajorCompactionTarget::Region(region_id),
            false,
            Duration::from_secs(30),
        );
        let started_wait = Instant::now();
        loop {
            let stats = cluster.get_kvengine(node_id).get_shard_stat(region_id);
            if stats.is_major_compacted()
                && stats.cfs[WRITE_CF].levels[..2]
                    .iter()
                    .all(|level| level.num_tables == 0)
            {
                break;
            }
            assert!(
                started_wait.elapsed() < Duration::from_secs(90),
                "major compaction timeout: {:?}",
                stats
            );
            thread::sleep(Duration::from_millis(100));
        }
    }
    let load_wall = started.elapsed();

    let engine = cluster.get_kvengine(node_id);
    let stats = engine.get_shard_stat(region_id);
    assert!(stats.mem_table_is_empty(), "{:?}", stats);
    assert_eq!(stats.blob_table_count, 0, "{:?}", stats);
    assert_eq!(stats.total_blob_size, 0, "{:?}", stats);
    match storage {
        Storage::L0 => assert!(stats.l0_cf_table_size[WRITE_CF] > 0, "{:?}", stats),
        Storage::Compacted => assert!(stats.is_major_compacted(), "{:?}", stats),
    }
    let snapshot = cluster.get_snap(node_id, &rows.keys[0]);
    let mut sst_bytes = 0;
    let mut blocks = 0;
    let mut tables = 0;
    snapshot.iter_tables(WRITE_CF, |table| match table {
        TableRef::Memtable(_) => {}
        TableRef::L0(l0) => {
            assert_eq!(storage, Storage::L0);
            if let Some(table) = l0.get_cf(WRITE_CF) {
                assert_eq!(table.data_block_format_for_test(), format);
                assert_eq!(table.compression_type(), storage.compression());
                sst_bytes += table.size();
                blocks += table.try_load_index(false).unwrap().num_blocks();
                tables += 1;
            }
        }
        TableRef::SsTable(table) => {
            assert_eq!(storage, Storage::Compacted);
            assert_eq!(table.data_block_format_for_test(), format);
            assert_eq!(table.compression_type(), storage.compression());
            sst_bytes += table.size();
            blocks += table.try_load_index(false).unwrap().num_blocks();
            tables += 1;
        }
    });
    assert!(tables > 0);
    Fixture {
        cluster,
        client,
        request: make_request(read_ts, rows, page_rows),
        read_ts,
        node_id,
        region_id,
        sst_bytes,
        blocks,
        tables,
        load_wall,
    }
}

fn rpc_scan(fixture: &mut Fixture, row_count: usize) -> Vec<Response> {
    let mut request = fixture.request.clone();
    let full_end = fixture.request.get_ranges()[0].get_end();
    let mut responses = Vec::new();
    loop {
        let response = fixture.client.simple_cop_request(request.clone());
        let range = response.get_range();
        let done = (range.get_start().is_empty() && range.get_end().is_empty())
            || (!range.get_end().is_empty() && range.get_end() >= full_end);
        if !done {
            let previous_start = request.get_ranges()[0].get_start();
            assert!(range.get_end() > previous_start, "scan made no progress");
            request.mut_ranges()[0].set_start(range.get_end().to_vec());
        }
        responses.push(response);
        assert!(responses.len() <= row_count, "too many scan pages");
        if done {
            return responses;
        }
    }
}

fn validate_scan(responses: &[Response], case: Case, row_count: usize) -> (usize, u64) {
    let mut count = 0;
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for response in responses {
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_locked(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(!select.has_error(), "{:?}", select);
        for actual in DagChunkSpliter::new(select.take_chunks().into(), COLUMN_COUNT) {
            let expected = expected_cells(case, count);
            assert_eq!(actual.len(), COLUMN_COUNT);
            for (column, value) in expected.into_iter().enumerate() {
                let expected = value.map_or(Datum::Null, Datum::Bytes);
                assert_eq!(actual[column], expected, "row {count}, column {column}");
                hash ^= column as u64;
                hash = hash.wrapping_mul(0x100_0000_01b3);
                if let Datum::Bytes(bytes) = &actual[column] {
                    for byte in bytes {
                        hash ^= u64::from(*byte);
                        hash = hash.wrapping_mul(0x100_0000_01b3);
                    }
                } else {
                    hash ^= 0xff;
                    hash = hash.wrapping_mul(0x100_0000_01b3);
                }
            }
            count += 1;
        }
    }
    assert_eq!(count, row_count);
    (count, hash)
}

fn validate_tpce_scan(responses: &[Response], expected: &[Vec<Datum>]) -> (usize, u64) {
    let mut count = 0;
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    let columns = expected[0].len();
    for response in responses {
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_locked(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(!select.has_error(), "{:?}", select);
        for actual in DagChunkSpliter::new(select.take_chunks().into(), columns) {
            assert_eq!(actual, expected[count], "TPC-E row {}", count);
            for byte in format!("{:?}", actual).bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(0x100_0000_01b3);
            }
            count += 1;
        }
    }
    assert_eq!(count, expected.len());
    (count, hash)
}

fn validate_rows(responses: &[Response], rows: &Rows) -> (usize, u64) {
    match &rows.kind {
        RowsKind::Synthetic(case) => validate_scan(responses, *case, rows.keys.len()),
        RowsKind::Tpce { expected, .. } => validate_tpce_scan(responses, expected),
    }
}

fn percentile(samples: &mut [Duration], percentile: usize) -> Duration {
    samples.sort_unstable();
    let index = (samples.len() * percentile).div_ceil(100) - 1;
    samples[index]
}

fn probe_indices(rows: usize) -> Vec<usize> {
    let mut indices = (0..POINT_PROBES)
        .map(|index| index * rows / POINT_PROBES)
        .collect::<Vec<_>>();
    let mut state = 0x6245_2026_1026_u64;
    for last in (1..indices.len()).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        indices.swap(last, state as usize % (last + 1));
    }
    indices
}

fn measure_round(fixture: &mut Fixture, rows: &Rows, probes: &[usize], samples: &mut Samples) {
    let mut point = Vec::with_capacity(probes.len());
    for &index in probes {
        let started = Instant::now();
        let actual = fixture
            .client
            .get_key_version(&rows.keys[index], fixture.read_ts);
        point.push(started.elapsed());
        assert_eq!(
            actual.unwrap().as_deref(),
            Some(rows.values[index].as_slice())
        );
    }
    samples.point_p50.push(percentile(&mut point.clone(), 50));
    samples.point_p99.push(percentile(&mut point, 99));

    let mut scan_wall = Vec::with_capacity(SCAN_SAMPLES);
    let mut scan_cpu = Vec::with_capacity(SCAN_SAMPLES);
    for _ in 0..SCAN_SAMPLES {
        let started = Instant::now();
        let responses = rpc_scan(fixture, rows.keys.len());
        scan_wall.push(started.elapsed());
        let mut cpu_nanos = 0;
        let mut scanned_rows = 0;
        for response in &responses {
            assert!(!response.has_region_error(), "{:?}", response);
            assert!(!response.has_locked(), "{:?}", response);
            assert!(response.get_other_error().is_empty(), "{:?}", response);
            let mut select = tipb::SelectResponse::default();
            select.merge_from_bytes(response.get_data()).unwrap();
            assert!(!select.has_error(), "{:?}", select);
            assert_eq!(select.get_output_counts().len(), 1);
            scanned_rows += select.get_output_counts()[0] as usize;
            let details = response.get_exec_details_v2();
            assert!(
                details.has_read_pool_task_details(),
                "missing server CPU details"
            );
            let task = details.get_read_pool_task_details();
            assert!(task.get_poll_count() > 0);
            cpu_nanos += task.get_poll_cpu_nanos();
        }
        assert_eq!(scanned_rows, rows.keys.len());
        assert!(cpu_nanos > 0);
        scan_cpu.push(Duration::from_nanos(cpu_nanos));
    }
    samples
        .scan_p50
        .push(percentile(&mut scan_wall.clone(), 50));
    samples.scan_p99.push(percentile(&mut scan_wall, 99));
    samples.cpu_p50.push(percentile(&mut scan_cpu.clone(), 50));
    samples.cpu_p99.push(percentile(&mut scan_cpu, 99));
}

struct BenchmarkOptions {
    cache_filter: Option<String>,
    storage: Storage,
    rounds: usize,
    page_rows: usize,
    // Isolate one format for process-wide CPU profiling after both fixtures
    // pass validation. Normal benchmark runs continue to alternate formats.
    profile_format_index: Option<usize>,
}

fn benchmark_options(default_page_rows: usize) -> BenchmarkOptions {
    let cache_filter = env::var("CSE_RPC_BENCH_CACHE").ok();
    if let Some(filter) = &cache_filter {
        assert!(matches!(filter.as_str(), "none" | "quick-warm"));
    }
    let storage = match env::var("CSE_RPC_BENCH_STORAGE").as_deref() {
        Ok("l0") => Storage::L0,
        Ok("compacted") | Err(_) => Storage::Compacted,
        Ok(other) => panic!("unknown storage: {}", other),
    };
    let rounds =
        env::var("CSE_RPC_BENCH_ROUNDS").map_or(ROUNDS, |value| value.parse::<usize>().unwrap());
    assert!(rounds > 0);
    let page_rows = env::var("CSE_RPC_BENCH_PAGE_ROWS")
        .map_or(default_page_rows, |value| value.parse::<usize>().unwrap());
    assert!(page_rows > 0);
    let profile_format_index = match env::var("CSE_RPC_BENCH_PROFILE_FORMAT").as_deref() {
        Ok("block_v1") => Some(0),
        Ok("split") => Some(1),
        Err(_) => None,
        Ok(other) => panic!("unknown profile format: {}", other),
    };
    BenchmarkOptions {
        cache_filter,
        storage,
        rounds,
        page_rows,
        profile_format_index,
    }
}

fn print_benchmark_header() {
    println!(
        "case,cache,format,storage,compression,rows,input_bytes,result_hash,sst_bytes,blocks,tables,load_wall_ms,point_p50_us,point_p99_us,scan_wall_p50_ms,scan_wall_p99_ms,scan_server_cpu_p50_ms,scan_server_cpu_p99_ms,point_samples,scan_samples,rounds,page_rows,scan_pages"
    );
}

fn run_rpc_rows(case_name: &str, rows: &Rows, options: &BenchmarkOptions) {
    let probes = probe_indices(rows.keys.len());
    for (cache_name, cache) in [
        ("none", BlockCacheType::None),
        ("quick-warm", BlockCacheType::Quick),
    ] {
        if options
            .cache_filter
            .as_deref()
            .is_some_and(|name| name != cache_name)
        {
            continue;
        }
        let mut fixtures = [
            build_fixture(
                rows,
                BlockFormat::BlockV1,
                cache,
                options.storage,
                options.page_rows,
            ),
            build_fixture(
                rows,
                BlockFormat::SplitColumnsBlock,
                cache,
                options.storage,
                options.page_rows,
            ),
        ];
        let mut hashes = [0; 2];
        let mut scan_pages = [0; 2];
        for (index, fixture) in fixtures.iter_mut().enumerate() {
            let responses = rpc_scan(fixture, rows.keys.len());
            scan_pages[index] = responses.len();
            let (_, hash) = validate_rows(&responses, rows);
            hashes[index] = hash;
            for &probe in &probes {
                assert_eq!(
                    fixture
                        .client
                        .get_key_version(&rows.keys[probe], fixture.read_ts)
                        .unwrap()
                        .as_deref(),
                    Some(rows.values[probe].as_slice())
                );
            }
        }
        assert_eq!(hashes[0], hashes[1]);
        assert_eq!(scan_pages[0], scan_pages[1]);
        if let Some(index) = options.profile_format_index {
            println!(
                "rpc_profile_ready,case,{},format,{},result_hash,{:016x}",
                case_name,
                ["block_v1", "split"][index],
                hashes[index],
            );
        }
        let mut measurements = [Samples::default(), Samples::default()];
        for round in 0..options.rounds {
            let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
            for index in order {
                if options
                    .profile_format_index
                    .is_some_and(|selected| selected != index)
                {
                    continue;
                }
                measure_round(
                    &mut fixtures[index],
                    rows,
                    &probes,
                    &mut measurements[index],
                );
            }
        }
        for (index, format_name) in ["block_v1", "split"].iter().enumerate() {
            if options
                .profile_format_index
                .is_some_and(|selected| selected != index)
            {
                continue;
            }
            let fixture = &fixtures[index];
            let result = &mut measurements[index];
            println!(
                "{},{},{},{},{},{},{},{:016x},{},{},{},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{},{},{},{},{}",
                case_name,
                cache_name,
                format_name,
                options.storage.name(),
                options.storage.compression_name(),
                rows.keys.len(),
                rows.input_bytes,
                hashes[index],
                fixture.sst_bytes,
                fixture.blocks,
                fixture.tables,
                fixture.load_wall.as_secs_f64() * 1_000.0,
                percentile(&mut result.point_p50, 50).as_secs_f64() * 1_000_000.0,
                percentile(&mut result.point_p99, 50).as_secs_f64() * 1_000_000.0,
                percentile(&mut result.scan_p50, 50).as_secs_f64() * 1_000.0,
                percentile(&mut result.scan_p99, 50).as_secs_f64() * 1_000.0,
                percentile(&mut result.cpu_p50, 50).as_secs_f64() * 1_000.0,
                percentile(&mut result.cpu_p99, 50).as_secs_f64() * 1_000.0,
                probes.len(),
                SCAN_SAMPLES,
                options.rounds,
                options.page_rows,
                scan_pages[index],
            );
        }
        for fixture in &mut fixtures {
            let stats = fixture
                .cluster
                .get_kvengine(fixture.node_id)
                .get_shard_stat(fixture.region_id);
            assert!(stats.mem_table_is_empty(), "{:?}", stats);
            assert_eq!(stats.blob_table_count, 0, "{:?}", stats);
            assert_eq!(stats.total_blob_size, 0, "{:?}", stats);
            fixture.cluster.stop();
        }
    }
}

#[test]
fn test_split_table_scan_retains_rows_across_blocks_and_scanner_reset() {
    let rows = make_rows(Case::StableWidths, 128);
    let mut fixture = build_fixture(
        &rows,
        BlockFormat::SplitColumnsBlock,
        BlockCacheType::Quick,
        Storage::Compacted,
        32,
    );
    assert!(fixture.blocks > 1);
    let mut upper = rows.keys.last().unwrap().clone();
    upper.push(0);

    // Real SST scans must return owned views that survive block changes and resets.
    for desc in [false, true] {
        let snapshot = fixture.cluster.get_snap(fixture.node_id, &rows.keys[0]);
        let mut scanner = CloudStoreScanner::new(
            snapshot,
            desc,
            true,
            TsSet::Empty,
            TsSet::Empty,
            fixture.read_ts,
            Some(Key::from_raw(&rows.keys[0])),
            Some(Key::from_raw(&upper)),
            false,
            false,
            true,
            StorageRuntimeConfig::default(),
        )
        .unwrap();
        scanner.set_row_value_column_count(Some(0));
        let first_index = if desc { rows.keys.len() - 1 } else { 0 };
        let (key, retained, commit_ts) = scanner.next_row_entry().unwrap().unwrap();
        assert_eq!(key.into_raw().unwrap(), rows.keys[first_index]);
        assert!(matches!(&retained, RowValue::Columns(_)));
        assert!(commit_ts.is_some());
        let mut count = 1;
        while let Some((_, value, _)) = scanner.next_row_entry().unwrap() {
            assert!(matches!(value, RowValue::Columns(_)));
            count += 1;
        }
        assert_eq!(count, rows.keys.len());

        // A reused scanner can return to the byte path without changing its results.
        scanner.set_row_value_column_count(None);
        assert!(
            scanner
                .reset_range(
                    desc,
                    false,
                    Some(Key::from_raw(&rows.keys[32])),
                    Some(Key::from_raw(&rows.keys[48])),
                )
                .unwrap()
        );
        let index = if desc { 47 } else { 32 };
        let (key, value, commit_ts) = scanner.next_row_entry().unwrap().unwrap();
        assert_eq!(key.into_raw().unwrap(), rows.keys[index]);
        assert!(matches!(&value, RowValue::Bytes(_)));
        assert_eq!(value.into_bytes(), rows.values[index]);
        assert_eq!(commit_ts, None);
        drop(scanner);
        assert_eq!(retained.into_bytes(), rows.values[first_index]);
    }

    // The public KV RPC retains byte semantics, and TableScan decodes every field.
    for index in [0, 63, 127] {
        assert_eq!(
            fixture
                .client
                .get_key_version(&rows.keys[index], fixture.read_ts)
                .unwrap()
                .as_deref(),
            Some(rows.values[index].as_slice())
        );
    }
    let responses = rpc_scan(&mut fixture, rows.keys.len());
    validate_rows(&responses, &rows);
    fixture.cluster.stop();
}

/// Measure real KV point RPCs and all-field Coprocessor scans on compacted
/// Zstd-3 tables by default, or uncompressed L0 tables when requested. Scan
/// wall time includes RPC, paging, server field decoding and response encoding,
/// but excludes client datum decoding. Read-pool poll CPU is server task CPU.
/// The point RPC returns RowV2 bytes and does not decode SQL fields. P99 uses
/// fixed probes and scan samples, not production traffic.
#[test]
#[ignore = "manual CSE RPC RowV2 read benchmark"]
fn benchmark_split_rpc_rowv2_reads() {
    let case_filter = env::var("CSE_RPC_BENCH_CASE").ok();
    if let Some(filter) = &case_filter {
        assert!(matches!(
            filter.as_str(),
            "stable-4-6-8-14B"
                | "row-shuffled-4-6-8-14B"
                | "distributed-absent"
                | "distributed-null"
        ));
    }
    let options = benchmark_options(128);
    print_benchmark_header();
    for case in [
        Case::StableWidths,
        Case::RowShuffledWidths,
        Case::DistributedAbsent,
        Case::DistributedNull,
    ] {
        if case_filter
            .as_deref()
            .is_some_and(|name| name != case.name())
        {
            continue;
        }
        let rows = make_rows(case, case.rows());
        run_rpc_rows(case.name(), &rows, &options);
    }
}

/// Measure native EGen TPC-E tables through the same flushed CSE RPC path.
/// The Coprocessor projects the integer handle and every typed stored field by
/// default, including NULL, decimal, date, and timestamp values. Set
/// CSE_RPC_BENCH_PROJECTED_COLUMNS to read a prefix of stored fields; KV Get
/// continues to return the complete original RowV2.
/// Set CSE_TPCE_DATA_DIR to the EGen 1.14.0 flat-file directory. Use
/// CSE_TPCE_BENCH_TABLE to select a name from TPCE_TABLES for one process.
#[test]
#[ignore = "requires an EGen 1.14.0 TPC-E data directory"]
fn benchmark_split_rpc_tpce_reads() {
    let root = env::var_os("CSE_TPCE_DATA_DIR").expect("set CSE_TPCE_DATA_DIR");
    let table_filter = env::var("CSE_TPCE_BENCH_TABLE").ok();
    if let Some(filter) = &table_filter {
        assert!(TPCE_TABLES.iter().any(|schema| schema.name == filter));
    }
    let projected_columns = env::var("CSE_RPC_BENCH_PROJECTED_COLUMNS")
        .ok()
        .map(|value| value.parse::<usize>().unwrap());
    let options = benchmark_options(4_096);
    print_benchmark_header();
    for schema in TPCE_TABLES {
        if table_filter
            .as_deref()
            .is_some_and(|name| name != schema.name)
        {
            continue;
        }
        let mut rows = load_tpce_rows(Path::new(&root), schema);
        let stored_columns = schema.columns.len() - 1;
        let projected_columns = projected_columns.unwrap_or(stored_columns);
        assert!((1..=stored_columns).contains(&projected_columns));
        let cell_payload_bytes = rows
            .values
            .iter()
            .map(|value| RowSlice::from_bytes(value).unwrap().values().len())
            .sum::<usize>();
        let value_bytes = rows.values.iter().map(Vec::len).sum::<usize>();
        let RowsKind::Tpce { expected, .. } = &mut rows.kind else {
            unreachable!()
        };
        let null_cells = expected
            .iter()
            .flat_map(|row| row.iter().skip(1))
            .filter(|value| matches!(value, Datum::Null))
            .count();
        println!(
            "tpce_input,table,{},rows,{},schema_columns,{},stored_columns,{},projected_stored_columns,{},handle_columns,1,cell_payload_bytes,{},value_bytes,{},null_cells,{}",
            schema.name,
            rows.keys.len(),
            schema.columns.len(),
            stored_columns,
            projected_columns,
            cell_payload_bytes,
            value_bytes,
            null_cells,
        );
        // Project only the expected RPC output; persisted rows retain all fields.
        for row in expected {
            row.truncate(projected_columns + 1);
        }
        let case_name = if projected_columns == stored_columns {
            schema.name.to_owned()
        } else {
            format!("{}-projected-{}", schema.name, projected_columns)
        };
        run_rpc_rows(&case_name, &rows, &options);
    }
}

/// Compare a TPC-E-derived wide table through the same CSE RPC path. This is
/// not a native TPC-E table: each row has 50, 100, or 1,000 candidate
/// fields drawn in 14-field groups from distinct sorted EGen Trade records.
/// CSE_RPC_BENCH_COLUMNS selects that width (default 1,000).
/// CSE_RPC_BENCH_ROWS selects the row count (default 1,024).
/// CSE_RPC_BENCH_PRESENT_COLUMNS selects how many non-NULL fields are stored
/// per row (default all), with deterministic varying column IDs.
/// Remaining fields are omitted from RowV2 and have nullable SQL defaults.
/// Set CSE_TPCE_DATA_DIR; the default paging threshold is 128 rows to bound
/// response size for the wide all-field projection. Set
/// CSE_RPC_BENCH_PROJECTED_COLUMNS to project that many candidate
/// fields from the start of the schema plus the integer handle. KV point reads
/// still return the complete original RowV2, independently of projection.
#[test]
#[ignore = "requires an EGen 1.14.0 TPC-E data directory"]
fn benchmark_split_rpc_tpce_wide_reads() {
    let root = env::var_os("CSE_TPCE_DATA_DIR").expect("set CSE_TPCE_DATA_DIR");
    let options = benchmark_options(128);
    let column_count = env::var("CSE_RPC_BENCH_COLUMNS")
        .map_or(COLUMN_COUNT, |value| value.parse::<usize>().unwrap());
    let schema = TPCE_WIDE_SCHEMAS
        .iter()
        .find(|schema| schema.columns.len() - 1 == column_count)
        .expect("CSE_RPC_BENCH_COLUMNS must be 50, 100, or 1000");
    let row_count = env::var("CSE_RPC_BENCH_ROWS")
        .map_or(schema.row_count, |value| value.parse::<usize>().unwrap());
    assert!(row_count > 0);
    let projected_columns = env::var("CSE_RPC_BENCH_PROJECTED_COLUMNS")
        .map_or(column_count, |value| value.parse::<usize>().unwrap());
    assert!((1..=column_count).contains(&projected_columns));
    let present_columns = env::var("CSE_RPC_BENCH_PRESENT_COLUMNS")
        .map_or(column_count, |value| value.parse::<usize>().unwrap());
    assert!((1..=column_count).contains(&present_columns));
    let (mut rows, cell_payload_bytes) =
        make_tpce_wide_rows(Path::new(&root), schema, present_columns, row_count);
    let RowsKind::Tpce { expected, .. } = &mut rows.kind else {
        unreachable!()
    };
    for row in expected {
        row.truncate(projected_columns + 1);
    }
    println!(
        "tpce_wide_input,source,trade,rows,{},candidate_columns,{},present_columns_per_row,{},stored_cells,{},source_groups,{},encoded_cell_payload_bytes,{},mean_stored_cell_payload_bytes,{:.3},projected_candidate_columns,{},projected_handle_columns,1",
        rows.keys.len(),
        column_count,
        present_columns,
        rows.keys.len() * present_columns,
        column_count.div_ceil(TRADE_STORED_COLUMNS),
        cell_payload_bytes,
        cell_payload_bytes as f64 / (rows.keys.len() * present_columns) as f64,
        projected_columns,
    );
    print_benchmark_header();
    let case_name = format!(
        "{}-present-{}-projected-{}",
        schema.name, present_columns, projected_columns
    );
    run_rpc_rows(&case_name, &rows, &options);
}
