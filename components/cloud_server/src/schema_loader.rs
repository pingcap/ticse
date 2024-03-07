use std::sync::Arc;

use api_version::ApiV2;
use async_trait::async_trait;
use collections::HashMap;
use kvengine::table::columnar::{
    builder::MIN_COLUMNAR_TABLE_ID,
    columnar::{
        Schema as EngineSchema, COLUMN_TYPE_BYTES, COLUMN_TYPE_DECIMAL, COLUMN_TYPE_F32,
        COLUMN_TYPE_I64, EXTRA_HANDLE_COL_ID, VERSION_COL_ID,
    },
};
use schema::schema::TableInfo;
use tidb_query_datatype::FieldTypeTp;
use tikv_client::{request::codec::ApiV2TxnCodec, BoundRange, TransactionOptions};

#[derive(Clone)]
pub struct SchemaLoader {
    runtime: Arc<tokio::runtime::Runtime>,
    client: TxnClient,
    schema_cache: dashmap::DashMap<(u32, i64), EngineSchema>,
}

type TxnClient = tikv_client::TransactionClient<ApiV2TxnCodec>;

impl kvengine::table::columnar::builder::SchemaLoader for SchemaLoader {
    fn load_schema(&self, keyspace_id: u32, table_id: i64, refresh: bool) -> EngineSchema {
        if !refresh {
            if let Some(r) = self.schema_cache.get(&(keyspace_id, table_id)) {
                return r.value().clone();
            }
        }
        let kv_scanner = Arc::new(self.clone());
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let res = self
            .runtime
            .block_on(schema::load_schema(kv_scanner, &keyspace_prefix));
        // TODO handle error;
        let db_infos = res.unwrap();
        info!(
            "full load schema for keyspace {} for table {}",
            keyspace_id, table_id
        );
        for db_info in db_infos {
            for table_info in db_info.tables {
                if table_info.id < MIN_COLUMNAR_TABLE_ID {
                    continue;
                }
                let schema = self.convert_schema(&table_info).unwrap();
                self.schema_cache
                    .insert((keyspace_id, table_info.id), schema);
            }
        }
        let schema = self.schema_cache.get(&(keyspace_id, table_id)).unwrap();
        schema.clone()
    }
}

#[async_trait]
impl schema::KvScanner for SchemaLoader {
    async fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        info!("before get current ts");
        let start_ts = self.client.current_timestamp().await.unwrap();
        info!("scan start ts {:?}", start_ts);
        let mut snapshot = self
            .client
            .snapshot(start_ts, TransactionOptions::new_pessimistic());
        let scan_range: BoundRange = (start.to_vec()..end.to_vec()).into();
        let kv_pairs = snapshot
            .scan(scan_range, u32::MAX)
            .await
            .map_err(|e| e.to_string())?;
        info!("snap scan");
        let mut pairs = vec![];
        for kv_pair in kv_pairs {
            let key = kv_pair.key().clone();
            let val = kv_pair.into_value();
            pairs.push((key.into(), val));
        }
        info!("pairs len {}", pairs.len());
        Ok(pairs)
    }
}

const PRI_KEY_FLAG: u64 = 1 << 1;

impl SchemaLoader {
    pub fn new(pd_endpoints: Vec<String>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .thread_name("schema_loader")
            .build()
            .unwrap();
        let client = runtime
            .block_on(tikv_client::TransactionClient::new_with_config_v2(
                "",
                pd_endpoints,
                tikv_client::Config::default(),
            ))
            .unwrap();
        info!("schema loader init success");
        Self {
            runtime: Arc::new(runtime),
            client,
            schema_cache: dashmap::DashMap::new(),
        }
    }

    fn convert_schema(&self, tbl_info: &TableInfo) -> Option<EngineSchema> {
        if tbl_info.is_common_handle || tbl_info.cols.is_none() {
            return None;
        }
        let mut columns = vec![];
        let mut pk_handle_col_id = 0;
        if tbl_info.pk_is_handle {
            for col in tbl_info.cols.as_ref().unwrap() {
                if col.field_type.flag & PRI_KEY_FLAG > 0 {
                    columns.push((col.id as i32, COLUMN_TYPE_I64));
                    pk_handle_col_id = col.id;
                    break;
                }
            }
        } else {
            columns.push((EXTRA_HANDLE_COL_ID, COLUMN_TYPE_I64));
        }
        columns.push((VERSION_COL_ID, COLUMN_TYPE_I64));
        for col in tbl_info.cols.as_ref().unwrap() {
            if col.id == pk_handle_col_id {
                continue;
            }
            let field_type_tp = FieldTypeTp::from_u8(col.field_type.tp as u8).unwrap();
            let col_tp = match field_type_tp {
                FieldTypeTp::Tiny
                | FieldTypeTp::Short
                | FieldTypeTp::Int24
                | FieldTypeTp::Long
                | FieldTypeTp::LongLong
                | FieldTypeTp::Year
                | FieldTypeTp::Double
                | FieldTypeTp::Duration => COLUMN_TYPE_I64,
                FieldTypeTp::Float => COLUMN_TYPE_F32,
                FieldTypeTp::Date | FieldTypeTp::DateTime | FieldTypeTp::Timestamp => {
                    COLUMN_TYPE_I64
                }
                FieldTypeTp::NewDecimal => COLUMN_TYPE_DECIMAL,
                _ => COLUMN_TYPE_BYTES,
            };
            columns.push((col.id as i32, col_tp))
        }
        Some(EngineSchema {
            table_id: tbl_info.id,
            columns,
        })
    }
}
