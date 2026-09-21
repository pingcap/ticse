// Copyright 2026 PingCAP, Inc.

use std::collections::{HashMap, HashSet};

use schema::{
    db_tables_start_key, dbs_range_keys,
    schema::{ColumnInfo, DbInfo, IndexInfo, STATE_PUBLIC, TableInfo},
};
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};
use tikv_util::codec::bytes::decode_bytes;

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
    let (mut start, end) = dbs_range_keys(&[]);
    let mut databases = HashMap::new();
    loop {
        let pairs = reader.scan(&start, &end).await?;
        if pairs.is_empty() {
            break;
        }
        start = next_page(&pairs);
        for (_, value) in pairs {
            let db: DbInfo =
                serde_json::from_slice(&value).map_err(|_| invalid("database metadata"))?;
            if targets
                .iter()
                .any(|target| db.name.o.eq_ignore_ascii_case(&target.schema_name))
            {
                if db.state != STATE_PUBLIC {
                    return Err(unsupported("database is not Public"));
                }
                databases.insert(db.name.o.to_ascii_lowercase(), db.id);
            }
        }
    }
    let mut tables = HashMap::new();
    let mut grouped = HashMap::<i64, Vec<&UpdateTarget>>::new();
    for target in targets {
        let id = databases
            .get(&target.schema_name.to_ascii_lowercase())
            .ok_or_else(|| Error::NotFound(target.schema_name.clone()))?;
        grouped.entry(*id).or_default().push(target);
    }
    for (db_id, db_targets) in grouped {
        let prefix = db_tables_start_key(&[], db_id);
        let mut start = prefix.clone();
        let end = prefix_end(&prefix)?;
        loop {
            let pairs = reader.scan(&start, &end).await?;
            if pairs.is_empty() {
                break;
            }
            start = next_page(&pairs);
            for (key, value) in pairs {
                let mut suffix = key
                    .strip_prefix(prefix.as_slice())
                    .ok_or_else(|| invalid("meta range"))?;
                let field = decode_bytes(&mut suffix, false).map_err(|_| invalid("meta field"))?;
                if !field.starts_with(b"Table:") {
                    continue;
                }
                // Only deserialize the requested table definitions; other tables
                // may contain metadata outside this component's supported scope.
                let json: serde_json::Value =
                    serde_json::from_slice(&value).map_err(|_| invalid("table metadata JSON"))?;
                let name = json
                    .get("name")
                    .and_then(|name| name.get("O"))
                    .and_then(|name| name.as_str())
                    .ok_or_else(|| invalid("table metadata name"))?;
                if db_targets
                    .iter()
                    .any(|target| name.eq_ignore_ascii_case(&target.table_name))
                {
                    let table: TableInfo =
                        serde_json::from_value(json).map_err(|_| invalid("table metadata"))?;
                    tables.insert((db_id, table.name.o.to_ascii_lowercase()), table);
                }
            }
        }
    }
    let mut seen = HashSet::new();
    let mut result = Vec::with_capacity(targets.len());
    for target in targets {
        let db_id = databases[&target.schema_name.to_ascii_lowercase()];
        let table = tables
            .get(&(db_id, target.table_name.to_ascii_lowercase()))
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
