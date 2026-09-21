// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{convert::TryFrom, sync::Arc};

use api_version::ApiV2;
use collections::HashSet;
use keys::next_key;
use security::SecurityConfig;
use tidb_query_datatype::{
    FieldTypeTp,
    codec::{
        Datum, datum,
        table::{cut_row, encode_row_key_prefix},
    },
};
use tikv_client::{Config as TxnClientConfig, KvPair, TransactionClient, TransactionOptions};
use tipb::ColumnInfo;
use tokio::sync::OnceCell;

const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024;

// Keep these IDs aligned with TiDB's mysql.tidb_import_jobs definition. The
// group_key column was added after the original table was bootstrapped, so
// both status column IDs occur in deployed clusters.
const RESERVED_GLOBAL_ID_UPPER_BOUND: i64 = 0x0000_FFFF_FFFF_FFFF;
const TIDB_IMPORT_JOBS_TABLE_ID: i64 = RESERVED_GLOBAL_ID_UPPER_BOUND - 48;
const TABLE_ID_COLUMN_ID: i64 = 8;
const STATUS_COLUMN_ID_WITHOUT_GROUP_KEY: i64 = 12;
const STATUS_COLUMN_ID_WITH_GROUP_KEY: i64 = 13;

const IMPORT_STATUS_PENDING: &[u8] = b"pending";
const IMPORT_STATUS_RUNNING: &[u8] = b"running";

type Result<T> = std::result::Result<T, String>;

/// Checks active IMPORT INTO jobs in `mysql.tidb_import_jobs`.
///
/// The TiKV client is initialized lazily because the checker is only needed by
/// ColumnarMajorCompaction requests. A failed initialization is retried by the
/// next request through `OnceCell::get_or_try_init`.
pub(crate) struct ImportJobChecker {
    txn_client: OnceCell<TransactionClient>,
    pd_endpoints: Vec<String>,
    client_config: TxnClientConfig,
    row_column_ids: HashSet<i64>,
    row_columns: Arc<[ColumnInfo]>,
}

impl ImportJobChecker {
    pub(crate) fn new(pd_endpoints: Vec<String>, security_config: SecurityConfig) -> Self {
        let mut client_config = TxnClientConfig::default()
            .with_grpc_max_decoding_message_size(DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE);
        if !security_config.ca_path.is_empty()
            || !security_config.cert_path.is_empty()
            || !security_config.key_path.is_empty()
        {
            let SecurityConfig {
                ca_path,
                cert_path,
                key_path,
                ..
            } = security_config;
            client_config = client_config.with_security(ca_path, cert_path, key_path);
        }

        let row_columns: Arc<[ColumnInfo]> = vec![
            make_column_info(TABLE_ID_COLUMN_ID, FieldTypeTp::LongLong),
            make_column_info(STATUS_COLUMN_ID_WITHOUT_GROUP_KEY, FieldTypeTp::VarString),
            make_column_info(STATUS_COLUMN_ID_WITH_GROUP_KEY, FieldTypeTp::VarString),
        ]
        .into();
        let row_column_ids = row_columns
            .iter()
            .map(|column| column.get_column_id())
            .collect();

        Self {
            txn_client: OnceCell::new(),
            pd_endpoints,
            client_config,
            row_column_ids,
            row_columns,
        }
    }

    /// Returns the target tables with pending or running import jobs.
    pub(crate) async fn importing_tables(
        &self,
        keyspace_id: u32,
        table_ids: &[i64],
    ) -> Result<Vec<i64>> {
        if table_ids.is_empty() {
            return Ok(vec![]);
        }

        let target_table_ids: HashSet<_> = table_ids.iter().copied().collect();
        let client = self.get_or_init_txn_client().await?;
        let timestamp = client
            .current_timestamp()
            .await
            .map_err(|err| err.to_string())?;
        let mut snapshot = client.snapshot(
            timestamp,
            TransactionOptions::new_optimistic().no_resolve_locks(),
        );

        let mut start_key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        start_key.extend(encode_row_key_prefix(TIDB_IMPORT_JOBS_TABLE_ID));
        let end_key = next_key(&start_key);
        let mut scanner = snapshot
            .scanner(start_key..end_key)
            .await
            .map_err(|err| err.to_string())?;

        let mut importing = HashSet::default();
        while let Some(KvPair(_, value)) = scanner.next().await.map_err(|err| err.to_string())? {
            if let Some(table_id) = self.active_import_table(value, &target_table_ids)? {
                importing.insert(table_id);
                if importing.len() == target_table_ids.len() {
                    break;
                }
            }
        }
        let mut importing: Vec<_> = importing.into_iter().collect();
        importing.sort_unstable();
        Ok(importing)
    }

    async fn get_or_init_txn_client(&self) -> Result<&TransactionClient> {
        let pd_endpoints = self.pd_endpoints.clone();
        let client_config = self.client_config.clone();
        self.txn_client
            .get_or_try_init(move || async move {
                TransactionClient::new_with_config_api_v2_no_prefix(pd_endpoints, client_config)
                    .await
                    .map_err(|err| err.to_string())
            })
            .await
    }

    fn active_import_table(
        &self,
        value: Vec<u8>,
        target_table_ids: &HashSet<i64>,
    ) -> Result<Option<i64>> {
        let row = cut_row(value, &self.row_column_ids, self.row_columns.clone())
            .map_err(|err| err.to_string())?;
        let table_id = row
            .get(TABLE_ID_COLUMN_ID)
            .ok_or_else(|| "tidb_import_jobs row has no table_id column".to_owned())
            .and_then(decode_i64)?;
        if !target_table_ids.contains(&table_id) {
            return Ok(None);
        }

        let status = row
            .get(STATUS_COLUMN_ID_WITH_GROUP_KEY)
            .or_else(|| row.get(STATUS_COLUMN_ID_WITHOUT_GROUP_KEY))
            .ok_or_else(|| "tidb_import_jobs row has no status column".to_owned())?;
        match decode_datum(status)? {
            Datum::Bytes(status) => Ok((status.as_slice() == IMPORT_STATUS_PENDING
                || status.as_slice() == IMPORT_STATUS_RUNNING)
                .then_some(table_id)),
            Datum::Null => Ok(None),
            datum => Err(format!(
                "unexpected tidb_import_jobs status datum: {datum:?}"
            )),
        }
    }
}

fn make_column_info(column_id: i64, field_type: FieldTypeTp) -> ColumnInfo {
    let mut column: ColumnInfo = field_type.into();
    column.set_column_id(column_id);
    column
}

fn decode_datum(value: &[u8]) -> Result<Datum> {
    let mut value = value;
    let mut datums = datum::decode(&mut value).map_err(|err| err.to_string())?;
    if datums.len() != 1 {
        return Err(format!("expected one datum, got {}", datums.len()));
    }
    Ok(datums.remove(0))
}

fn decode_i64(value: &[u8]) -> Result<i64> {
    match decode_datum(value)? {
        Datum::I64(value) => Ok(value),
        Datum::U64(value) => {
            i64::try_from(value).map_err(|_| format!("table_id does not fit in i64: {value}"))
        }
        datum => Err(format!(
            "unexpected tidb_import_jobs table_id datum: {datum:?}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use tidb_query_datatype::{codec::table::encode_row, expr::EvalContext};

    use super::*;

    fn encoded_row(table_id: i64, status_column_id: i64, status: &[u8]) -> Vec<u8> {
        encode_row(
            &mut EvalContext::default(),
            vec![Datum::I64(table_id), Datum::Bytes(status.to_vec())],
            &[TABLE_ID_COLUMN_ID, status_column_id],
        )
        .unwrap()
    }

    fn target_table_ids(table_id: i64) -> HashSet<i64> {
        std::iter::once(table_id).collect()
    }

    fn encoded_row_v2(table_id: i64, status_column_id: i64, status: &[u8]) -> Vec<u8> {
        use tidb_query_datatype::codec::row::v2::encoder_for_test::{Column, RowEncoder};

        let mut row = Vec::new();
        row.write_row(
            &mut EvalContext::default(),
            vec![
                Column::new(TABLE_ID_COLUMN_ID, table_id).with_tp(FieldTypeTp::LongLong),
                Column::new(status_column_id, status.to_vec()).with_tp(FieldTypeTp::VarString),
            ],
        )
        .unwrap();
        row
    }

    #[test]
    fn test_active_import_row_matches_table_and_status() {
        let checker = ImportJobChecker::new(vec![], SecurityConfig::default());
        let target = target_table_ids(42);

        assert!(
            checker
                .active_import_table(
                    encoded_row(
                        42,
                        STATUS_COLUMN_ID_WITHOUT_GROUP_KEY,
                        IMPORT_STATUS_PENDING
                    ),
                    &target,
                )
                .unwrap()
                .is_some()
        );
        assert!(
            checker
                .active_import_table(
                    encoded_row(42, STATUS_COLUMN_ID_WITH_GROUP_KEY, IMPORT_STATUS_RUNNING),
                    &target,
                )
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn test_active_import_row_returns_only_the_matching_table_id() {
        let checker = ImportJobChecker::new(vec![], SecurityConfig::default());
        let targets = [42, 43].iter().copied().collect();
        for (id, status, expected) in [
            (42, IMPORT_STATUS_PENDING, Some(42)),
            (43, IMPORT_STATUS_RUNNING, Some(43)),
            (44, IMPORT_STATUS_RUNNING, None),
            (42, b"finished".as_slice(), None),
        ] {
            assert_eq!(
                checker
                    .active_import_table(
                        encoded_row(id, STATUS_COLUMN_ID_WITH_GROUP_KEY, status),
                        &targets,
                    )
                    .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn test_terminal_or_other_table_import_row_is_not_active() {
        let checker = ImportJobChecker::new(vec![], SecurityConfig::default());
        let target = target_table_ids(42);

        assert!(
            checker
                .active_import_table(
                    encoded_row(42, STATUS_COLUMN_ID_WITH_GROUP_KEY, b"finished"),
                    &target,
                )
                .unwrap()
                .is_none()
        );
        assert!(
            checker
                .active_import_table(
                    encoded_row(43, STATUS_COLUMN_ID_WITH_GROUP_KEY, IMPORT_STATUS_RUNNING),
                    &target,
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_row_v2_active_import_row_matches_both_status_column_ids() {
        let checker = ImportJobChecker::new(vec![], SecurityConfig::default());
        let target = target_table_ids(42);

        assert!(
            checker
                .active_import_table(
                    encoded_row_v2(
                        42,
                        STATUS_COLUMN_ID_WITHOUT_GROUP_KEY,
                        IMPORT_STATUS_PENDING,
                    ),
                    &target,
                )
                .unwrap()
                .is_some()
        );
        assert!(
            checker
                .active_import_table(
                    encoded_row_v2(42, STATUS_COLUMN_ID_WITH_GROUP_KEY, IMPORT_STATUS_RUNNING,),
                    &target,
                )
                .unwrap()
                .is_some()
        );
    }
}
