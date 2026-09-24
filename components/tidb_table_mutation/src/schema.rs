// Copyright 2026 PingCAP, Inc.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use futures::lock::Mutex;
use schema::{
    KvScanner, load_tables_by_name,
    schema::{ColumnInfo, IndexInfo, STATE_PUBLIC, TableInfo},
};
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};
use txn_types::TimeStamp;

use crate::{
    Error, Result, UpdateTarget, executor::Reader, invalid, storage::UpdateSession, unsupported,
};

pub struct Table {
    pub info: TableInfo,
    pub targets: Vec<usize>,
    pub indexes: Vec<IndexInfo>,
}

impl Table {
    pub fn columns(&self) -> &[ColumnInfo] {
        self.info.cols.as_deref().unwrap_or_default()
    }
}

pub async fn load_tables<S: UpdateSession>(
    reader: &mut Reader<'_, S>,
    targets: &[UpdateTarget],
) -> Result<Vec<Table>> {
    let mut tables_by_db = HashMap::new();
    let mut seen = HashSet::new();
    let mut result = Vec::with_capacity(targets.len());
    for target in targets {
        let db_name = target.schema_name.to_ascii_lowercase();
        if !tables_by_db.contains_key(&db_name) {
            // Load all targets of this database together to scan its metadata once.
            let table_names = targets
                .iter()
                .filter(|other| other.schema_name.eq_ignore_ascii_case(&db_name))
                .map(|other| other.table_name.as_str())
                .collect::<Vec<_>>();
            let tables = load_db_tables(reader, &db_name, &table_names).await?;
            tables_by_db.insert(db_name.clone(), tables);
        }
        let table = tables_by_db[&db_name]
            .iter()
            .find(|table| table.name.o.eq_ignore_ascii_case(&target.table_name))
            .ok_or_else(|| {
                Error::NotFound(format!("{}.{}", target.schema_name, target.table_name))
            })?;
        if !seen.insert(table.id) {
            return Err(invalid("duplicate target table"));
        }
        result.push(validate(table.clone(), &target.column_names)?);
    }
    Ok(result)
}

/// Loads table metadata through the update session, sharing its snapshot and
/// memory budget. Storage errors, such as RPC and budget failures, stay typed.
async fn load_db_tables<S: UpdateSession>(
    reader: &mut Reader<'_, S>,
    db_name: &str,
    table_names: &[&str],
) -> Result<Vec<TableInfo>> {
    let scanner = SessionScanner {
        state: Mutex::new(SessionScanState {
            reader,
            error: None,
        }),
    };
    // The session's fixed snapshot ignores the requested `start_ts`.
    let result = load_tables_by_name(&scanner, &[], TimeStamp::zero(), db_name, table_names).await;
    result.map_err(|message| {
        let error = scanner.state.into_inner().error;
        error.unwrap_or_else(|| invalid(message))
    })
}

/// Adapts the update session to `KvScanner`, which reports errors as strings.
struct SessionScanner<'r, 'a, S> {
    state: Mutex<SessionScanState<'r, 'a, S>>,
}

struct SessionScanState<'r, 'a, S> {
    reader: &'r mut Reader<'a, S>,
    /// The typed error behind the message of a failed scan.
    error: Option<Error>,
}

#[async_trait]
impl<S: UpdateSession> KvScanner for SessionScanner<'_, '_, S> {
    async fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        _start_ts: TimeStamp,
    ) -> std::result::Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let mut state = self.state.lock().await;
        state.reader.scan(start, end).await.map_err(|error| {
            let message = error.to_string();
            state.error = Some(error);
            message
        })
    }
}

fn validate(info: TableInfo, target_names: &[String]) -> Result<Table> {
    if info.state != STATE_PUBLIC
        || info.pk_is_handle
        || info.is_common_handle
        || info.partition.is_some()
        || info.is_columnar
        || info.with_columnar()
    {
        return Err(unsupported(format!("table {} layout or state", info.id)));
    }
    let columns = info
        .cols
        .as_deref()
        .ok_or_else(|| invalid("missing columns"))?;
    let mut ids = HashSet::new();
    for (offset, column) in columns.iter().enumerate() {
        if column.id <= 0
            || column.id > i64::from(u32::MAX)
            || !ids.insert(column.id)
            || column.offset != offset as i64
        {
            return Err(invalid("column ID or offset"));
        }
        if column.state != STATE_PUBLIC
            || !column.generated_expr_string.is_empty()
            || column.generated_stored
            || column.hidden
            || column.vector_index.is_some()
        {
            return Err(unsupported("column state or generated column"));
        }
    }
    let mut targets = Vec::new();
    for name in target_names {
        let offset = columns
            .iter()
            .position(|column| column.name.o.eq_ignore_ascii_case(name))
            .ok_or_else(|| Error::NotFound(format!("{}.{}", info.name.o, name)))?;
        if targets.contains(&offset) {
            return Err(invalid("duplicate target column"));
        }
        validate_column(&columns[offset], true)?;
        targets.push(offset);
    }
    let mut indexes = Vec::new();
    for index in info.index_info.as_deref().unwrap_or_default() {
        if index.state != STATE_PUBLIC
            || index.is_global
            || index.mv_index == Some(true)
            || index.vector_index.is_some()
            || index.full_text_index.is_some()
        {
            return Err(unsupported("index state or special index"));
        }
        if index.idx_cols.is_empty() {
            return Err(invalid("empty index"));
        }
        for indexed in &index.idx_cols {
            let column = usize::try_from(indexed.offset)
                .ok()
                .and_then(|offset| columns.get(offset))
                .ok_or_else(|| invalid("index column offset"))?;
            if !column.name.o.eq_ignore_ascii_case(&indexed.name.o) {
                return Err(invalid("index column name"));
            }
        }
        if index
            .idx_cols
            .iter()
            .any(|col| targets.contains(&(col.offset as usize)))
        {
            for indexed in &index.idx_cols {
                if indexed.length != -1 {
                    return Err(unsupported("prefix index"));
                }
                validate_column(&columns[indexed.offset as usize], false)?;
            }
            indexes.push(index.clone());
        }
    }
    Ok(Table {
        info,
        targets,
        indexes,
    })
}

fn validate_column(column: &ColumnInfo, updated: bool) -> Result<()> {
    let ft = &column.field_type;
    let string = matches!(
        FieldTypeTp::from_i32(ft.tp),
        Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
    );
    let binary = matches!(
        (ft.charset.as_str(), ft.collate.as_str()),
        ("utf8mb4", "utf8mb4_bin") | ("utf8", "utf8_bin")
    );
    let general = ft.charset == "utf8mb4" && ft.collate == "utf8mb4_general_ci";
    let supported = if string {
        ft.flen >= 0 && (binary || (!updated && general))
    } else {
        !updated && ft.tp == FieldTypeTp::Timestamp as i32 && ft.decimal == 6
    };
    if !supported
        || (ft.flag as u32) & FieldTypeFlag::NOT_NULL.bits() == 0
        || ft.array == Some(true)
    {
        return Err(unsupported(format!(
            "column {} type or collation",
            column.id
        )));
    }
    Ok(())
}

pub fn prefix_end(prefix: &[u8]) -> Result<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 255 {
            end.push(last + 1);
            return Ok(end);
        }
    }
    Err(invalid("unbounded key prefix"))
}

pub fn next_page(pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut key = pairs.last().unwrap().0.clone();
    key.push(0);
    key
}
