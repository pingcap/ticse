use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
use grpcio::EnvBuilder;
use http::Request;
use hyper::Body;
use kvengine::table::columnar::{
    builder::MIN_COLUMNAR_TABLE_ID,
    columnar::{
        Schema as EngineSchema, COLUMN_TYPE_BYTES, COLUMN_TYPE_I64, EXTRA_HANDLE_COL_ID,
        TAG_COL_ID, VERSION_COL_ID,
    },
};
use kvproto::metapb::Store;
use pd_client::{PdClient, RpcClient};
use schema::schema::TableInfo;
use security::SecurityManager;
use tidb_query_datatype::FieldTypeTp;
use tikv_client::{BoundRange, Key, TransactionOptions, Value};
use tikv_util::time::Instant;

use crate::status_server::ColumnarStatusResponse;
#[derive(Clone, Default)]
pub struct ApiV2NoPrefixCodec {}

impl tikv_client::codec::Codec for ApiV2NoPrefixCodec {
    fn encode_request<R: tikv_client::request::KvRequest>(&self, req: &mut R) {
        req.set_api_version(tikv_client::proto::kvrpcpb::ApiVersion::V2);
    }
}

type TxnClient = tikv_client::TransactionClient<ApiV2NoPrefixCodec>;
#[derive(Clone)]
pub struct SchemaLoader {
    security_manager: Arc<SecurityManager>,
    store_id: Arc<AtomicU64>,
    runtime: Arc<tokio::runtime::Runtime>,
    pd_client: Arc<dyn PdClient>,
    client: TxnClient,
    schema_cache: dashmap::DashMap<(u32, i64), EngineSchema>,
    schema_version_cache: dashmap::DashMap<u32, i64>,
}

#[async_trait]
impl kvengine::table::columnar::builder::SchemaLoader for SchemaLoader {
    fn load_schema(&self, keyspace_id: u32, table_id: i64, refresh: bool) -> Option<EngineSchema> {
        if !refresh {
            if let Some(r) = self.schema_cache.get(&(keyspace_id, table_id)) {
                return Some(r.value().clone());
            }
        }
        let kv_scanner = Arc::new(self.clone());
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let res = self
            .runtime
            .block_on(schema::load_schema(kv_scanner, &keyspace_prefix));
        let store = self.pd_client.get_store(self.get_store_id()).unwrap();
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
                let uri = self
                .security_manager
                .build_uri(format!(
                    "{}/major-compact?major_compact=true&columnar=true&keyspace_id={}&table_id={}",
                    &store.status_address, keyspace_id, table_info.id
                ))
                .unwrap();
                let major_compact_req = || Request::post(uri.clone()).body(Body::empty()).unwrap();
                let mut remove_columnar = false;
                // Skip the table that has no tiflash replica.
                if let Some(tiflash_replica) = table_info.tiflash_replica.as_ref() {
                    if tiflash_replica.count == 0 {
                        remove_columnar = self
                            .schema_cache
                            .remove(&(keyspace_id, table_info.id))
                            .is_some();
                    }
                } else {
                    remove_columnar = self
                        .schema_cache
                        .remove(&(keyspace_id, table_info.id))
                        .is_some();
                }

                if remove_columnar {
                    info!(
                        "remove columnar files for keyspace {} table {}, trigger columnar major compact",
                        keyspace_id, table_info.id
                    );
                    if let Err(e) = self
                        .get_runtime()
                        .block_on(send_request_to_store_with_retry(
                            major_compact_req,
                            &store,
                            self.security_manager.clone(),
                            Duration::from_secs(5),
                        ))
                    {
                        error!("send major compact request to store failed, err: {:?}", e);
                    }
                    continue;
                }
                // If the table not exist in schema cache, insert it.
                let schema = self.convert_schema(&table_info).unwrap();
                let old = self
                    .schema_cache
                    .insert((keyspace_id, table_info.id), schema);
                if old.is_none() {
                    // This is a newly inserted schema, we need to trigger
                    // columnar major compact.
                    // Just send request to localhost, the request will be ignore if it's not
                    // leader.
                    info!(
                        "new schema for keyspace {} table {}, trigger columnar major compact",
                        keyspace_id, table_info.id
                    );
                    if let Err(e) = self.runtime.block_on(send_request_to_store_with_retry(
                        major_compact_req,
                        &store,
                        self.security_manager.clone(),
                        Duration::from_secs(5),
                    )) {
                        error!("send major compact request to store failed, err: {:?}", e);
                    }
                }
            }
        }
        match self.schema_cache.get(&(keyspace_id, table_id)) {
            Some(s) => Some(s.clone()),
            None => None,
        }
    }

    fn sync_schema(&self, keyspace_id: u32) -> Result<i64, String> {
        let rt = self.get_runtime();
        rt.block_on(self.sync_schema_async(keyspace_id))
    }

    // Sync schema for keyspace_id if needed. Return the updated schema version.
    async fn sync_schema_async(&self, keyspace_id: u32) -> Result<i64, String> {
        // Get schema version key from meta.
        let kv_getter = Arc::new(self.clone());
        let kv_scanner = Arc::new(self.clone());
        let cur_version = self.schema_version_cache.get(&keyspace_id);
        let cur_version = if let Some(cur_version) = cur_version {
            Some(*cur_version)
        } else {
            None
        };
        debug!("sync_schema cur_version {:?}", cur_version);
        let store = self.pd_client.get_store(self.get_store_id()).unwrap();

        let (schema_version, table_infos) =
            schema::sync_schema(kv_getter, kv_scanner, keyspace_id, cur_version).await?;
        if cur_version.is_none()
            || (cur_version.is_some() && cur_version.unwrap() != schema_version)
        {
            self.schema_version_cache
                .insert(keyspace_id, schema_version);

            for table_info in table_infos {
                if table_info.id < MIN_COLUMNAR_TABLE_ID {
                    continue;
                }
                debug!(
                    "sync_schema for keyspace {}  table {} table_name {:?}",
                    keyspace_id, table_info.id, table_info.name
                );
                let check_columnar_uri = self
                    .security_manager
                    .build_uri(format!(
                        "{}/columnar/status?keyspace_id={}&table_id={}",
                        &store.status_address, keyspace_id, table_info.id
                    ))
                    .unwrap();
                let uri = self
                .security_manager
                .build_uri(format!(
                    "{}/major-compact?major_compact=true&columnar=true&keyspace_id={}&table_id={}",
                    &store.status_address, keyspace_id, table_info.id
                ))
                .unwrap();
                let check_columnar_req = || {
                    Request::get(check_columnar_uri.clone())
                        .body(Body::empty())
                        .unwrap()
                };
                let major_compact_req = || Request::post(uri.clone()).body(Body::empty()).unwrap();
                let mut remove_columnar = false;
                // Skip the table that has no tiflash replica.
                if let Some(tiflash_replica) = table_info.tiflash_replica.as_ref() {
                    if tiflash_replica.count == 0 {
                        remove_columnar = self
                            .schema_cache
                            .remove(&(keyspace_id, table_info.id))
                            .is_some();
                    }
                } else {
                    remove_columnar = self
                        .schema_cache
                        .remove(&(keyspace_id, table_info.id))
                        .is_some();
                }

                if remove_columnar {
                    info!(
                        "remove columnar files for keyspace {} table {}, trigger columnar major compact",
                        keyspace_id, table_info.id
                    );
                    if let Err(e) = send_request_to_store_with_retry(
                        major_compact_req,
                        &store,
                        self.security_manager.clone(),
                        Duration::from_secs(5),
                    )
                    .await
                    {
                        error!("send major compact request to store failed, err: {:?}", e);
                    }
                    continue;
                }

                // Check if the compaction task in progress or finished.
                if let Ok(columnar_status) = send_get_columnar_request_to_store(
                    check_columnar_req(),
                    &store,
                    self.security_manager.clone(),
                )
                .await
                {
                    // All regions columnar are ready, skip trigger major compaction when startup.
                    if columnar_status.columnar_regions == columnar_status.total_regions
                        && columnar_status.total_regions > 0
                    {
                        continue;
                    }
                }
                let schema = self.convert_schema(&table_info).unwrap();

                let exists = self
                    .schema_cache
                    .contains_key(&(keyspace_id, table_info.id));
                if !exists {
                    // This is a newly inserted schema, we need to trigger
                    // columnar major compact.
                    // Just send request to localhost, the request will be ignored if it's not
                    // leader.
                    info!(
                        "new schema for keyspace {} table {}, trigger columnar major compact",
                        keyspace_id, table_info.id
                    );
                    if let Err(e) = send_request_to_store_with_retry(
                        major_compact_req,
                        &store,
                        self.security_manager.clone(),
                        Duration::from_secs(5),
                    )
                    .await
                    {
                        error!("send major compact request to store failed, err: {:?}", e);
                        continue;
                    }
                    // Only update schema cache when the major compact request is successful.
                    self.schema_cache
                        .insert((keyspace_id, table_info.id), schema);
                }
            }
        }
        Ok(schema_version)
    }

    fn schema_exists(&self, keyspace_id: u32, table_id: i64) -> bool {
        self.schema_cache.contains_key(&(keyspace_id, table_id))
    }

    fn get_schema(&self, keyspace_id: u32, table_id: i64) -> Option<EngineSchema> {
        self.schema_cache
            .get(&(keyspace_id, table_id))
            .map(|s| s.clone())
    }

    fn schema_version_synced(&self, keyspace_id: u32, schema_ver: i64) -> bool {
        if let Some(ver) = self.schema_version_cache.get(&keyspace_id) {
            *ver == schema_ver
        } else {
            false
        }
    }

    fn get_runtime(&self) -> Arc<tokio::runtime::Runtime> {
        self.runtime.clone()
    }

    fn get_newest_schemas(&self, keyspace_id: u32) -> Vec<EngineSchema> {
        let _ = self.sync_schema(keyspace_id);
        let mut schemas = vec![];
        for entry in self.schema_cache.iter() {
            if entry.key().0 == keyspace_id {
                schemas.push(entry.value().clone());
            }
        }

        schemas
    }

    fn set_store_id(&self, store_id: u64) {
        self.store_id.store(store_id, Ordering::Release);
    }

    fn get_store_id(&self) -> u64 {
        self.store_id.load(Ordering::Acquire)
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

#[async_trait]
impl schema::KvGetter for SchemaLoader {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let start_ts = self.client.current_timestamp().await.unwrap();
        let mut snapshot = self
            .client
            .snapshot(start_ts.clone(), TransactionOptions::new_pessimistic());
        let val = snapshot
            .get(key.to_vec())
            .await
            .map_err(|e| e.to_string())?;
        Ok(val)
    }

    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>, String> {
        let start_ts = self.client.current_timestamp().await.unwrap();
        let mut snapshot = self
            .client
            .snapshot(start_ts, TransactionOptions::new_pessimistic());
        let pairs: HashMap<Key, Value> = snapshot
            .batch_get(keys.to_vec())
            .await
            .map_err(|e| e.to_string())?
            .map(|pair| (pair.0, pair.1))
            .collect();
        let mut vals = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(val) = pairs.get(&Key::from(key.to_vec())) {
                vals.push(Some(val.clone()));
            } else {
                vals.push(None);
            }
        }
        Ok(vals)
    }
}

const PRI_KEY_FLAG: u64 = 1 << 1;

impl SchemaLoader {
    pub fn new(pd_endpoints: Vec<String>, security_manager: Arc<SecurityManager>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .thread_name("schema_loader")
            .build()
            .unwrap();
        let client = runtime
            .block_on(tikv_client::TransactionClient::new_with_codec(
                pd_endpoints.clone(),
                tikv_client::Config::default(),
                ApiV2NoPrefixCodec::default(),
            ))
            .unwrap();
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let pd_config = pd_client::Config::new(pd_endpoints);
        let pd_client = Arc::new(
            RpcClient::new(&pd_config, Some(env), security_manager.clone())
                .unwrap_or_else(|e| panic!("failed to create rpc client: {:?}", e)),
        );

        info!("schema loader init success");
        Self {
            security_manager,
            runtime: Arc::new(runtime),
            client,
            pd_client,
            store_id: Arc::new(AtomicU64::new(0)),
            schema_cache: dashmap::DashMap::new(),
            schema_version_cache: dashmap::DashMap::new(),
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
                    columns.push((col.id as i32, COLUMN_TYPE_I64, None));
                    pk_handle_col_id = col.id;
                    break;
                }
            }
        } else {
            columns.push((EXTRA_HANDLE_COL_ID, COLUMN_TYPE_I64, None));
        }
        columns.push((VERSION_COL_ID, COLUMN_TYPE_I64, None));
        columns.push((TAG_COL_ID, COLUMN_TYPE_I64, None));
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
                | FieldTypeTp::LongLong => COLUMN_TYPE_I64,
                FieldTypeTp::Float | FieldTypeTp::Double => COLUMN_TYPE_I64,
                FieldTypeTp::Date
                | FieldTypeTp::DateTime
                | FieldTypeTp::Timestamp
                | FieldTypeTp::Year
                | FieldTypeTp::Duration => COLUMN_TYPE_BYTES,
                FieldTypeTp::NewDecimal => COLUMN_TYPE_BYTES,
                _ => COLUMN_TYPE_BYTES,
            };
            columns.push((col.id as i32, col_tp, Some(col.to_owned())));
        }
        Some(EngineSchema {
            table_id: tbl_info.id,
            columns,
        })
    }
}

async fn send_compact_request_to_store(
    req: Request<Body>,
    store: &Store,
    security_mgr: Arc<SecurityManager>,
) -> Result<Bytes, String> {
    let client = security_mgr
        .http_client(hyper::Client::builder())
        .map_err(|e| format!("http client initialize error: {}", e))?;
    let uri_str = format!("{}", req.uri());
    let resp = client.request(req).await;
    if let Err(err) = resp {
        error!(
            "send request to store failed, store {:?}, err {:?}, uri {:?}",
            store, err, uri_str
        );
        return Err(format!("{}", err));
    }
    let resp = resp.unwrap();
    if !resp.status().is_success() {
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        return Err(format!("{:?} {:?}: {:?}", store, status, body));
    }
    match hyper::body::to_bytes(resp.into_body()).await {
        Ok(body) => Ok(body),
        Err(e) => Err(format!("{:?} {:?}", store, e)),
    }
}

async fn send_get_columnar_request_to_store(
    req: Request<Body>,
    store: &Store,
    security_mgr: Arc<SecurityManager>,
) -> Result<ColumnarStatusResponse, String> {
    let client = security_mgr
        .http_client(hyper::Client::builder())
        .map_err(|e| format!("http client initialize error: {}", e))?;
    let uri_str = format!("{}", req.uri());
    let resp = client.request(req).await;
    if let Err(err) = resp {
        error!(
            "send request to store failed, store {:?}, err {:?}, uri {:?}",
            store, err, uri_str
        );
        return Err(format!("{}", err));
    }
    let resp = resp.unwrap();
    if !resp.status().is_success() {
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        return Err(format!("{:?} {:?}: {:?}", store, status, body));
    }
    match hyper::body::to_bytes(resp.into_body()).await {
        Ok(body) => serde_json::from_slice(&body).map_err(|e| format!("{:?} {:?}", store, e)),
        Err(e) => Err(format!("{:?} {:?}", store, e)),
    }
}

async fn send_request_to_store_with_retry<F>(
    build_req: F,
    store: &Store,
    security_mgr: Arc<SecurityManager>,
    timeout: Duration,
) -> Result<Bytes, String>
where
    F: Fn() -> Request<Body>,
{
    let mut last_err = None;
    let start_time = Instant::now_coarse();
    while start_time.saturating_elapsed() < timeout {
        let req = build_req();
        match send_compact_request_to_store(req, store, security_mgr.clone()).await {
            Ok(resp) => return Ok(resp),
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(1000)).await;
            }
        }
    }
    Err(last_err.unwrap())
}
