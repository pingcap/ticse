// Copyright 2026 PingCAP, Inc.

use std::{
    borrow::Cow,
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    task::{Context, Waker},
};

use async_trait::async_trait;
use schema::{
    db_tables_start_key,
    schema::{
        CiStr, ColumnInfo, DbInfo, FieldType, IndexColumn, IndexInfo, STATE_PUBLIC, TableInfo,
    },
};
use tidb_query_datatype::codec::table;
use tikv_util::codec::bytes::encode_bytes;

use crate::{
    Error, Result, UpdateOptions, UpdateTarget, index,
    row::{Row, encode_cells},
    schema::Table,
    storage::{Mutation, UpdateSession, UpdateStorage},
    update_columns,
};

fn name(value: &str) -> CiStr {
    CiStr {
        o: value.into(),
        l: value.to_ascii_lowercase(),
    }
}

fn table_info(id: i64, columns: usize) -> TableInfo {
    TableInfo {
        id,
        name: name(&format!("table{id}")),
        state: STATE_PUBLIC,
        cols: Some(
            (0..columns)
                .map(|offset| ColumnInfo {
                    id: offset as i64 + 1,
                    name: name(&format!("col{offset}")),
                    offset: offset as i64,
                    state: STATE_PUBLIC,
                    field_type: FieldType {
                        tp: 254,
                        flag: 1,
                        flen: 80,
                        charset: "utf8mb4".into(),
                        collate: "utf8mb4_bin".into(),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .collect(),
        ),
        index_info: Some(vec![IndexInfo {
            id: 1,
            idx_name: name("PRIMARY"),
            tbl_name: name(&format!("table{id}")),
            idx_cols: (0..columns)
                .map(|offset| IndexColumn {
                    name: name(&format!("col{offset}")),
                    offset: offset as isize,
                    length: -1,
                })
                .collect(),
            state: STATE_PUBLIC,
            is_unique: true,
            is_primary: true,
            is_invisible: false,
            is_global: false,
            mv_index: None,
            vector_index: None,
            full_text_index: None,
        }]),
        ..Default::default()
    }
}

fn decoded_hex(value: &serde_json::Value) -> Vec<u8> {
    value
        .as_str()
        .unwrap()
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn test_row_and_index_match_tidb_generated_fixtures() {
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("../tests/fixtures.json")).unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let kind = fixture["name"].as_str().unwrap();
        let timestamp = kind.ends_with("timestamp");
        let mut info = table_info(42, if timestamp { 2 } else { 1 });
        let columns = info.cols.as_mut().unwrap();
        let string_kind = kind.trim_start_matches("v1_");
        if string_kind.starts_with("char_ci") {
            columns[0].field_type.collate = "utf8mb4_general_ci".into();
        }
        if string_kind.starts_with("varchar_bin") {
            columns[0].field_type.tp = 15;
        }
        if timestamp {
            columns[1].field_type = FieldType {
                tp: 7,
                flag: 1,
                decimal: 6,
                charset: "binary".into(),
                collate: "binary".into(),
                ..Default::default()
            };
        }
        let index = &mut info.index_info.as_mut().unwrap()[0];
        index.is_unique = !kind.ends_with("nonunique");
        index.is_primary = index.is_unique;
        let table = Table {
            indexes: info.index_info.clone().unwrap(),
            info,
            targets: vec![0],
        };
        let original = decoded_hex(&fixture["row"]);
        let mut row = Row::decode(&original).unwrap();
        let old = std::str::from_utf8(row.get_bytes(1).unwrap()).unwrap();
        let updated = old.replacen("old.", "new.", 1).into_bytes();
        row.set_bytes(1, updated).unwrap();
        let row_key = table::encode_row_key(42, -17);
        assert_eq!(
            row.encode(&row_key).unwrap(),
            decoded_hex(&fixture["updated_row"]),
            "{kind}"
        );
        let (key, value) = index::entry(&table, &table.indexes[0], &row, -17).unwrap();
        assert_eq!(key, decoded_hex(&fixture["index_key"]), "{kind}");
        assert_eq!(value, decoded_hex(&fixture["index_value"]), "{kind}");
        if table.indexes[0].is_unique {
            assert_eq!(index::unique_handle(&value).unwrap(), -17);
        }
    }
}

#[test]
fn test_row_rewrite_preserves_nulls_and_large_unknown_cells() {
    let mut cells = BTreeMap::from([
        (1, Some(Cow::Borrowed(b"old.account".as_slice()))),
        (257, None),
        (258, Some(Cow::Owned(vec![0xa5; 70_000]))),
    ]);
    let encoded = encode_cells(&cells).unwrap();
    let mut row = Row::decode(&encoded).unwrap();
    row.set_bytes(1, b"new.account".to_vec()).unwrap();
    cells.insert(1, Some(Cow::Borrowed(b"new.account")));
    assert_eq!(
        row.encode(&table::encode_row_key(42, 1)).unwrap(),
        encode_cells(&cells).unwrap()
    );
    for length in [0, 1, 5, 6, 12, encoded.len() - 1] {
        assert!(Row::decode(&encoded[..length]).is_err());
    }
    let mut invalid = encoded.clone();
    invalid[1] = 128;
    assert!(Row::decode(&invalid).is_err());
}

#[test]
fn test_row_v1_rewrite_preserves_column_order_nulls_and_other_datums() {
    // Column 1 is the string "old.a", column 3 is NULL and column 2 is the
    // unsigned value 5, in this encoded order.
    let row_v1 = |value: &[u8]| [&[8, 2, 2, 10][..], value, &[8, 6, 0, 8, 4, 9, 5]].concat();
    let encoded = row_v1(b"old.a");
    let mut row = Row::decode(&encoded).unwrap();
    assert_eq!(row.get_bytes(1).unwrap(), b"old.a");
    assert_eq!(row.get_u64(2).unwrap(), 5);
    row.get_bytes(3).unwrap_err();
    row.set_bytes(1, b"new.a".to_vec()).unwrap();
    assert_eq!(
        row.encode(&table::encode_row_key(42, 1)).unwrap(),
        row_v1(b"new.a")
    );
}

#[test]
fn test_general_ci_rejects_replacement_character_but_binary_collations_accept_it() {
    for (collation, value, rejected) in [
        ("utf8mb4_general_ci", "\u{fffd}", true),
        ("utf8mb4_general_ci", "db\u{fffd}name", true),
        ("utf8mb4_general_ci", "db😀name", false),
        ("utf8mb4_bin", "db\u{fffd}name", false),
        ("utf8_bin", "db\u{fffd}name", false),
    ] {
        let mut info = table_info(42, 1);
        let field_type = &mut info.cols.as_mut().unwrap()[0].field_type;
        field_type.collate = collation.into();
        if collation == "utf8_bin" {
            field_type.charset = "utf8".into();
        }
        let table = Table {
            indexes: info.index_info.clone().unwrap(),
            info,
            targets: vec![],
        };
        let encoded = encode_cells(&BTreeMap::from([(
            1,
            Some(Cow::Borrowed(value.as_bytes())),
        )]))
        .unwrap();
        let row = Row::decode(&encoded).unwrap();
        let result = index::entry(&table, &table.indexes[0], &row, 1);
        if rejected {
            assert!(matches!(result, Err(Error::Unsupported(_))));
        } else {
            result.unwrap();
        }
    }
}

#[derive(Default)]
struct Memory {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    commits: usize,
    rollbacks: usize,
    unknown_commit: bool,
    pending_commit: bool,
}

struct Store(Arc<Mutex<Memory>>);
struct Session(Arc<Mutex<Memory>>);

#[async_trait]
impl UpdateStorage for Store {
    type Session = Session;
    async fn begin(&mut self, _: u32) -> Result<Session> {
        Ok(Session(self.0.clone()))
    }
}

#[async_trait]
impl UpdateSession for Session {
    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.0.lock().unwrap().data.get(key).cloned())
    }
    async fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .data
            .range(start.to_vec()..end.to_vec())
            .take(limit as usize)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }
    async fn execute(&mut self, mutations: Vec<Mutation>) -> Result<u64> {
        if self.0.lock().unwrap().pending_commit {
            self.0.lock().unwrap().commits += 1;
            std::future::pending::<()>().await;
        }
        let mut memory = self.0.lock().unwrap();
        memory.commits += 1;
        if memory.unknown_commit {
            return Err(Error::CommitUnknown);
        }
        for mutation in mutations {
            match mutation {
                Mutation::Put(key, value) => {
                    memory.data.insert(key, value);
                }
                Mutation::Delete(key) => {
                    memory.data.remove(&key);
                }
            }
        }
        Ok(123)
    }
    async fn rollback(&mut self) -> Result<()> {
        self.0.lock().unwrap().rollbacks += 1;
        Ok(())
    }
}

impl Store {
    fn new() -> Self {
        let mut memory = Memory::default();
        let db = DbInfo {
            id: 7,
            name: name("mysql"),
            state: STATE_PUBLIC,
            ..Default::default()
        };
        let mut key = b"m".to_vec();
        key.extend_from_slice(&encode_bytes(b"DBs"));
        key.extend_from_slice(&(b'h' as u64).to_be_bytes());
        key.extend_from_slice(&encode_bytes(b"DB:7"));
        memory.data.insert(key, serde_json::to_vec(&db).unwrap());
        Self(Arc::new(Mutex::new(memory)))
    }

    fn add_table(&mut self, info: &TableInfo, rows: &[(i64, &[&str])]) -> UpdateTarget {
        let mut memory = self.0.lock().unwrap();
        let mut key = db_tables_start_key(&[], 7);
        key.extend_from_slice(&encode_bytes(format!("Table:{}", info.id).as_bytes()));
        memory.data.insert(key, serde_json::to_vec(info).unwrap());
        let table = Table {
            info: info.clone(),
            targets: vec![],
            indexes: info.index_info.clone().unwrap(),
        };
        for (handle, values) in rows {
            let cells = values
                .iter()
                .enumerate()
                .map(|(offset, value)| ((offset + 1) as u32, Some(Cow::Borrowed(value.as_bytes()))))
                .collect();
            let row_value = encode_cells(&cells).unwrap();
            let row = Row::decode(&row_value).unwrap();
            for idx in &table.indexes {
                let (key, value) = index::entry(&table, idx, &row, *handle).unwrap();
                memory.data.insert(key, value);
            }
            memory
                .data
                .insert(table::encode_row_key(info.id, *handle), row_value);
        }
        UpdateTarget {
            schema_name: "MYSQL".into(),
            table_name: info.name.o.clone(),
            column_names: info
                .cols
                .as_ref()
                .unwrap()
                .iter()
                .map(|column| column.name.o.clone())
                .collect(),
        }
    }
}

fn replace_prefix(value: &str) -> Result<String> {
    Ok(match value.strip_prefix("old.") {
        Some(suffix) => format!("new.{suffix}"),
        None => value.into(),
    })
}

#[tokio::test]
async fn test_multi_column_and_multi_table_update_commits_once() {
    let mut store = Store::new();
    let targets = vec![
        store.add_table(&table_info(42, 2), &[(1, &["old.role", "old.user"])]),
        store.add_table(
            &table_info(43, 1),
            &[(2, &["old.user"]), (3, &["unrelated"])],
        ),
    ];
    let before = store.0.lock().unwrap().data.clone();
    let options = UpdateOptions {
        scan_batch_size: 1,
        ..Default::default()
    };
    let result = update_columns(&mut store, 9, &targets, replace_prefix, &options)
        .await
        .unwrap();
    assert_eq!(result.commit_ts, Some(123));
    assert_eq!(result.tables[0].index_puts, 1);
    assert_eq!(result.tables[0].index_deletes, 1);
    assert_eq!(result.tables[1].changed_rows, 1);
    {
        let memory = store.0.lock().unwrap();
        assert_eq!(memory.commits, 1);
        let row = Row::decode(&memory.data[&table::encode_row_key(42, 1)]).unwrap();
        assert_eq!(row.get_bytes(1).unwrap(), b"new.role");
        assert_eq!(row.get_bytes(2).unwrap(), b"new.user");
        assert_eq!(
            memory.data[&table::encode_row_key(43, 3)],
            before[&table::encode_row_key(43, 3)]
        );
    }
    let unchanged = update_columns(&mut store, 9, &targets, replace_prefix, &options)
        .await
        .unwrap();
    assert_eq!(unchanged.commit_ts, None);
    assert_eq!(store.0.lock().unwrap().commits, 1);
}

#[tokio::test]
async fn test_late_unique_conflict_rolls_back_all_tables() {
    let mut store = Store::new();
    let targets = vec![
        store.add_table(&table_info(42, 1), &[(1, &["old.user"])]),
        store.add_table(
            &table_info(43, 1),
            &[(2, &["old.user"]), (3, &["new.user"])],
        ),
    ];
    let before = store.0.lock().unwrap().data.clone();
    let result = update_columns(
        &mut store,
        9,
        &targets,
        replace_prefix,
        &UpdateOptions::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(Error::DuplicateKey { table_id: 43, .. })
    ));
    let memory = store.0.lock().unwrap();
    assert_eq!(memory.data, before);
    assert_eq!(memory.commits, 0);
    assert_eq!(memory.rollbacks, 1);
}

#[tokio::test]
async fn test_internal_duplicate_and_unknown_row_format_are_not_committed() {
    let mut store = Store::new();
    let targets = vec![store.add_table(&table_info(42, 1), &[(1, &["old.a"]), (2, &["old.b"])])];
    let result = update_columns(
        &mut store,
        9,
        &targets,
        |_| Ok("new.same".into()),
        &UpdateOptions::default(),
    )
    .await;
    assert!(matches!(result, Err(Error::DuplicateKey { .. })));
    // Neither row v1, which starts with a column ID datum, nor row v2.
    store
        .0
        .lock()
        .unwrap()
        .data
        .insert(table::encode_row_key(42, 1), vec![3, 1, 2]);
    let result = update_columns(
        &mut store,
        9,
        &targets,
        |value| Ok(value.into()),
        &UpdateOptions::default(),
    )
    .await;
    assert!(matches!(result, Err(Error::Unsupported(_))));
    assert_eq!(store.0.lock().unwrap().commits, 0);
}

#[tokio::test]
async fn test_commit_unknown_is_not_rolled_back_or_replayed() {
    let mut store = Store::new();
    let targets = vec![store.add_table(&table_info(42, 1), &[(1, &["old.user"])])];
    store.0.lock().unwrap().unknown_commit = true;
    let result = update_columns(
        &mut store,
        9,
        &targets,
        replace_prefix,
        &UpdateOptions::default(),
    )
    .await;
    assert!(matches!(result, Err(Error::CommitUnknown)));
    let memory = store.0.lock().unwrap();
    assert_eq!(memory.commits, 1);
    assert_eq!(memory.rollbacks, 0);
}

#[test]
fn test_cancelled_commit_is_not_rolled_back_or_replayed() {
    let mut store = Store::new();
    let targets = vec![store.add_table(&table_info(42, 1), &[(1, &["old.user"])])];
    store.0.lock().unwrap().pending_commit = true;
    let options = UpdateOptions::default();
    let mut update = Box::pin(update_columns(
        &mut store,
        9,
        &targets,
        replace_prefix,
        &options,
    ));
    // The in-memory reads complete immediately; only execute yields Pending.
    assert!(
        update
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(update);
    let memory = store.0.lock().unwrap();
    assert_eq!(memory.commits, 1);
    assert_eq!(memory.rollbacks, 0);
}

#[tokio::test]
async fn test_budget_failure_does_not_commit() {
    let mut store = Store::new();
    let targets = vec![store.add_table(&table_info(42, 1), &[(1, &["old.user"])])];
    let options = UpdateOptions {
        max_bytes: 1,
        ..Default::default()
    };
    let result = update_columns(&mut store, 9, &targets, replace_prefix, &options).await;
    assert!(matches!(result, Err(Error::TooLarge)));
    assert_eq!(store.0.lock().unwrap().commits, 0);
}

#[tokio::test]
async fn test_later_column_transform_failure_or_overflow_leaves_all_data_unchanged() {
    for fail_transform in [false, true] {
        let mut store = Store::new();
        let targets = vec![store.add_table(&table_info(42, 2), &[(1, &["old.role", "old.user"])])];
        let before = store.0.lock().unwrap().data.clone();
        let result = update_columns(
            &mut store,
            9,
            &targets,
            |value| {
                if value == "old.user" {
                    if fail_transform {
                        return Err(Error::Invalid("transform failed".into()));
                    }
                    return Ok("a".repeat(81));
                }
                replace_prefix(value)
            },
            &UpdateOptions::default(),
        )
        .await;
        assert!(matches!(result, Err(Error::Invalid(_))));
        let memory = store.0.lock().unwrap();
        assert_eq!(memory.data, before);
        assert_eq!(memory.commits, 0);
        assert_eq!(memory.rollbacks, 1);
    }
}
