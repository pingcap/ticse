use std::{collections::HashMap, str::FromStr, sync::Arc, time::Duration};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use cloud_server::status_server::ColumnarStatusResponse;
use http::{header, StatusCode};
use hyper::{Body, Request, Response};
use kvengine::table::columnar::builder::MIN_COLUMNAR_TABLE_ID;
use pd_client::{
    pd_control::{PdControl, RegionsInfo},
    PdClient,
};
use schema::schema::{SchemaVersionResponse, TableInfo};
use security::SecurityManager;
use tikv_client::{BoundRange, Key, TransactionOptions, Value};
use tikv_util::{
    codec::{bytes::encode_bytes, number::NumberEncoder},
    error, info,
    time::Instant,
    warn,
};

use crate::{server::Context, Config};

const MAJOR_COMPACTION_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
pub struct ApiV2NoPrefixCodec {}

impl tikv_client::codec::Codec for ApiV2NoPrefixCodec {
    fn encode_request<R: tikv_client::request::KvRequest>(&self, req: &mut R) {
        req.set_api_version(tikv_client::proto::kvrpcpb::ApiVersion::V2);
    }
}

type TxnClient = tikv_client::TransactionClient<ApiV2NoPrefixCodec>;

#[derive(Clone)]
pub struct SchemaManager {
    security_manager: Arc<SecurityManager>,
    runtime: Arc<tokio::runtime::Runtime>,
    pd_client: Arc<dyn PdClient>,
    pd_ctl: Arc<PdControl>,
    client: TxnClient,
    schema_cache: Arc<dashmap::DashMap<(u32 /* keyspace_id */, i64 /* table_id */), TableInfo>>,
    schema_version_cache: Arc<dashmap::DashMap<u32 /* keyspace_id */, i64 /* table_id */>>,
    inflight_major_compact:
        Arc<dashmap::DashMap<(u32 /* keyspace_id */, u64 /* region_id */), Instant>>,
    done_major_compact: Arc<
        dashmap::DashMap<
            (
                u32, // keyspace_id
                i64, // table_id
                u64, // region_id
            ),
            (),
        >,
    >,
}

#[async_trait]
impl schema::KvScanner for SchemaManager {
    async fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let start_ts = self.client.current_timestamp().await.unwrap();
        let mut snapshot = self
            .client
            .snapshot(start_ts, TransactionOptions::new_pessimistic());
        let scan_range: BoundRange = (start.to_vec()..end.to_vec()).into();
        let kv_pairs = snapshot
            .scan(scan_range, u32::MAX)
            .await
            .map_err(|e| e.to_string())?;
        let mut pairs = vec![];
        for kv_pair in kv_pairs {
            let key = kv_pair.key().clone();
            let val = kv_pair.into_value();
            pairs.push((key.into(), val));
        }
        Ok(pairs)
    }
}

#[async_trait]
impl schema::KvGetter for SchemaManager {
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

impl SchemaManager {
    pub fn new(
        security_manager: Arc<SecurityManager>,
        runtime: Arc<tokio::runtime::Runtime>,
        pd_client: Arc<dyn PdClient>,
        pd_endpoints: Vec<String>,
        config: Config,
    ) -> Self {
        let client = runtime
            .block_on(tikv_client::TransactionClient::new_with_codec(
                pd_endpoints.clone(),
                tikv_client::Config::default(),
                ApiV2NoPrefixCodec::default(),
            ))
            .unwrap();

        let pd_ctl = Arc::new(PdControl::new(config.pd, security_manager.clone()).unwrap());
        info!("schema loader init success");
        Self {
            security_manager,
            runtime,
            pd_client,
            pd_ctl,
            client,
            schema_cache: Arc::new(dashmap::DashMap::new()),
            schema_version_cache: Arc::new(dashmap::DashMap::new()),
            inflight_major_compact: Arc::new(dashmap::DashMap::new()),
            done_major_compact: Arc::new(dashmap::DashMap::new()),
        }
    }

    pub fn run(&self) {
        let self_clone = self.clone();
        self.runtime.spawn(async move {
            loop {
                let mut keyspaces = self_clone
                    .inflight_major_compact
                    .iter()
                    .map(|kv| kv.key().0)
                    .collect::<Vec<_>>();
                keyspaces.sort();
                keyspaces.dedup();
                for keyspace_id in keyspaces {
                    let _ = self_clone.sync_schema(keyspace_id).await;
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
    }

    pub async fn sync_schema(&self, keyspace_id: u32) -> Result<i64, String> {
        let kv_getter = Arc::new(self.clone());
        let kv_scanner = Arc::new(self.clone());
        let cur_version = if let Some(cur_version) = self
            .schema_version_cache
            .get(&keyspace_id)
            .as_deref()
            .cloned()
        {
            Some(cur_version)
        } else {
            None
        };
        info!(
            "sync_schema keyspace_id {} cur_version {:?}",
            keyspace_id, cur_version
        );
        // TODO: use cache to avoid get from pd each time.
        let all_stores = Arc::new(
            self.pd_client
                .get_all_stores(true)
                .map_err(|e| e.to_string())?
                .into_iter()
                .map(|store| (store.id, store.status_address))
                .collect::<HashMap<u64, String>>(),
        );

        let (schema_version, table_infos) =
            schema::sync_schema(kv_getter, kv_scanner, keyspace_id, cur_version).await?;
        if cur_version.is_none()
            || (cur_version.is_some() && cur_version.unwrap() != schema_version)
        {
            let mut sync_all_finished = true;
            for table_info in table_infos.into_iter() {
                let table_id = table_info.id;
                if table_id < MIN_COLUMNAR_TABLE_ID {
                    continue;
                }
                info!(
                    "sync_schema for keyspace {}  table {} table_name {:?}",
                    keyspace_id, table_id, table_info.name
                );
                // Get table row regions and the leader store of the table from pd using
                // region_scan.
                let mut regions = self.get_row_regions(keyspace_id, table_id).await?.regions;
                if regions.is_empty() {
                    warn!(
                        "no row regions found for keyspace {} table {}",
                        keyspace_id, table_info.id
                    );
                    continue;
                }
                let row_region_count = regions.len();
                regions.retain(|region| {
                    !self
                        .done_major_compact
                        .contains_key(&(keyspace_id, table_id, region.id))
                });

                let (tx, mut rx) = tokio::sync::mpsc::channel(regions.len());
                for region in regions.iter() {
                    let store_id = region.leader.store_id;
                    let region_id = region.id;
                    let tx = tx.clone();
                    let self_clone = self.clone();
                    let all_stores_clone = all_stores.clone();
                    let table_info_clone = table_info.clone();
                    self.runtime.spawn(async move {
                        let sync_result = self_clone
                            .sync_store_region(
                                keyspace_id,
                                table_info_clone,
                                region_id,
                                store_id,
                                all_stores_clone,
                            )
                            .await;
                        if let Err(e) = tx.send((region_id, sync_result)).await {
                            error!("failed to send sync result: {}", e);
                        }
                    });
                }

                // Wait for all regions synced.
                for _ in 0..regions.len() {
                    let (region_id, sync_result) = rx.recv().await.unwrap();
                    match sync_result {
                        Ok(true) => {
                            info!("sync region {} success", region_id);
                            self.done_major_compact
                                .insert((keyspace_id, table_id, region_id), ());
                        }
                        Ok(false) => {
                            info!("sync region {} failed", region_id);
                        }
                        Err(e) => {
                            error!("failed to sync region {}: {}", region_id, e);
                        }
                    }
                }

                let finished_regions = self
                    .done_major_compact
                    .iter()
                    .filter(|kv| kv.key().0 == keyspace_id && kv.key().1 == table_id)
                    .map(|kv| kv.key().clone())
                    .collect::<Vec<_>>();
                if finished_regions.len() == row_region_count {
                    self.schema_cache
                        .insert((keyspace_id, table_id), table_info);
                    info!(
                        "sync schema for keyspace {} table {} success",
                        keyspace_id, table_id
                    );
                    // Clear the done_major_compact of this table.
                    for key in finished_regions {
                        self.done_major_compact.remove(&key);
                    }
                } else {
                    sync_all_finished = false;
                }
            }

            // Update schema_version_cache after all keyspace regions are synced.
            if sync_all_finished {
                self.schema_version_cache
                    .insert(keyspace_id, schema_version);
            }
        }
        Ok(schema_version)
    }

    async fn get_row_regions(
        &self,
        keyspace_id: u32,
        table_id: i64,
    ) -> Result<RegionsInfo, String> {
        let mut row_prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        row_prefix.put_u8(b't');
        let mut next_prefix = row_prefix.clone();
        row_prefix.encode_i64(table_id as i64).unwrap();
        next_prefix.encode_i64(table_id as i64 + 1).unwrap();
        row_prefix.put_u8(b'_');
        row_prefix.put_u8(b'r');
        next_prefix.put_u8(b'_');
        next_prefix.put_u8(b'r');
        let start_key = hex::encode_upper(&encode_bytes(&row_prefix));
        let end_key = hex::encode_upper(&encode_bytes(&next_prefix));
        self.pd_ctl
            .scan_regions(&start_key, &end_key, i32::MAX)
            .await
            .map_err(|err| {
                error!("scan_regions error: {:?}", err);
                format!("scan_regions error: {:?}", err)
            })
    }

    async fn sync_store_region(
        &self,
        keyspace_id: u32,
        table_info: TableInfo,
        region_id: u64,
        store_id: u64,
        stores_map: Arc<HashMap<u64, String>>,
    ) -> Result<bool /* sync finished? */, String> {
        let table_id = table_info.id;
        let status_address = stores_map
            .get(&store_id)
            .ok_or(format!("store_id {} not found", store_id))?;
        let check_columnar_uri = self
            .security_manager
            .build_uri(format!(
                "{}/columnar/status?keyspace_id={}&region_id={}",
                status_address, keyspace_id, region_id
            ))
            .unwrap();
        let uri = self
            .security_manager
            .build_uri(format!(
                "{}/major-compact?major_compact=true&columnar=true&keyspace_id={}&region_id={}",
                status_address, keyspace_id, region_id
            ))
            .unwrap();
        let check_columnar_req = || {
            Request::get(check_columnar_uri)
                .body(Body::empty())
                .unwrap()
        };
        // Check if the compaction task in progress or finished.
        let columnar_status = send_get_columnar_request_to_store(
            check_columnar_req(),
            store_id,
            self.security_manager.clone(),
        )
        .await?;

        let major_compact_req = || Request::post(uri.clone()).body(Body::empty()).unwrap();
        let has_columnar_in_cache = self.schema_cache.contains_key(&(keyspace_id, table_id));
        let has_tiflash_replica = if let Some(tiflash_replica) = table_info.tiflash_replica.as_ref()
        {
            tiflash_replica.count > 0
        } else {
            false
        };
        // 1. If the table has no tiflash replica and has no columnar in cache, skip.
        if !has_tiflash_replica && !has_columnar_in_cache {
            info!(
                "sync_schema skip for keyspace {} table {}, no tiflash replica and no columnar in cache.",
                keyspace_id, table_id
            );
            return Ok(true);
        }

        // 2. If the table has no tiflash replica and has columnar in cache, sync remove
        // columnar.
        if !has_tiflash_replica && has_columnar_in_cache {
            info!(
                "sync_schema columnar is ready for keyspace {} region {}, remove columnar.",
                keyspace_id, region_id
            );
            // Sync remove columnar.
            return self
                .sync_remove(
                    keyspace_id,
                    table_info,
                    region_id,
                    &columnar_status,
                    &major_compact_req,
                    store_id,
                )
                .await;
        }

        // 3. If the table has tiflash replica and columnar replica in region.
        if columnar_status.columnar_regions == columnar_status.total_regions
            && columnar_status.columnar_regions > 0
        {
            info!(
                "sync_schema columnar regions are ready for keyspace {} region {}, rebuild schema cache.",
                keyspace_id, region_id
            );
            // Rebuild the cache if the schema is not in cache.
            self.schema_cache
                .insert((keyspace_id, table_info.id), table_info.clone());
            return Ok(true);
        }

        // 4. If the table has tiflash replica and has no columnar in cache, sync add
        // columnar.
        if has_tiflash_replica && !has_columnar_in_cache {
            info!(
                "sync_schema tiflash replica is ready for keyspace {} region {}, add columnar.",
                keyspace_id, region_id
            );
            // Sync add columnar.
            return self
                .sync_add(
                    keyspace_id,
                    table_info,
                    region_id,
                    &columnar_status,
                    &major_compact_req,
                    store_id,
                )
                .await;
        }
        Ok(true)
    }

    pub fn get_schemas(
        &self,
        keyspace_id: u32,
        table_id: Option<i64>,
    ) -> Option<(i64, Vec<TableInfo>)> {
        let schema_version = self
            .schema_version_cache
            .get(&keyspace_id)
            .as_deref()
            .cloned();
        if schema_version.is_none() {
            return None;
        }
        if table_id.is_some() {
            let table_info = self
                .schema_cache
                .get(&(keyspace_id, table_id.unwrap()))
                .as_deref()
                .cloned();
            if table_info.is_none() {
                return None;
            }
            return Some((schema_version.unwrap(), vec![table_info.unwrap()]));
        }
        // Get all schemas belongs to keyspace_id.
        let schemas = self
            .schema_cache
            .iter()
            .filter(|kv| kv.key().0 == keyspace_id)
            .map(|kv| kv.value().clone())
            .collect::<Vec<_>>();
        if schemas.is_empty() {
            return None;
        }

        Some((schema_version.unwrap(), schemas))
    }

    pub async fn get_latest_schemas(
        &self,
        keyspace_id: u32,
        table_id: Option<i64>,
    ) -> Option<(i64, Vec<TableInfo>)> {
        let kv_getter = Arc::new(self.clone());
        let kv_scanner = Arc::new(self.clone());
        let (schema_version, mut schemas) =
            schema::sync_schema(kv_getter, kv_scanner, keyspace_id, None)
                .await
                .ok()?;
        if let Some(table_id) = table_id {
            schemas.retain(|table_info| table_info.id == table_id);
        }
        Some((schema_version, schemas))
    }

    async fn sync_remove(
        &self,
        keyspace_id: u32,
        table_info: TableInfo,
        region_id: u64,
        columnar_status: &ColumnarStatusResponse,
        major_compact_req: &impl Fn() -> Request<Body>,
        store_id: u64,
    ) -> Result<bool, String> {
        let table_id = table_info.id;
        match self.inflight_major_compact.entry((keyspace_id, region_id)) {
            dashmap::mapref::entry::Entry::Occupied(entry) => {
                if entry.get().saturating_elapsed() < MAJOR_COMPACTION_TIMEOUT {
                    // The major compact task is in progress, check status.
                    if columnar_status.columnar_regions == 0 {
                        // The columnar files are removed, remove the inflight task.
                        entry.remove();
                        // Remove schema cache
                        self.schema_cache.remove(&(keyspace_id, table_id));
                        info!(
                            "remove columnar files for keyspace {} table {}, complete.",
                            keyspace_id, table_id
                        );
                        return Ok(true);
                    } else {
                        return Ok(false);
                    }
                }
                // The major compact task is in progress, but timeout.
                // Remove the inflight task and trigger major compact again.
                entry.remove();
                return Ok(false);
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                info!(
                    "remove columnar files for keyspace {} table {}, trigger columnar major compact",
                    keyspace_id, table_id
                );
                if let Err(e) = send_request_to_store_with_retry(
                    major_compact_req,
                    store_id,
                    self.security_manager.clone(),
                    Duration::from_secs(5),
                )
                .await
                {
                    error!("send major compact request to store failed, err: {:?}", e);
                    return Ok(false);
                }
                // Record the inflight compaction task.
                entry.insert(Instant::now_coarse());
                return Ok(false);
            }
        }
    }

    async fn sync_add(
        &self,
        keyspace_id: u32,
        table_info: TableInfo,
        region_id: u64,
        columnar_status: &ColumnarStatusResponse,
        major_compact_req: &impl Fn() -> Request<Body>,
        store_id: u64,
    ) -> Result<bool, String> {
        let table_id = table_info.id;
        let exists = self.schema_cache.contains_key(&(keyspace_id, table_id));
        // This is a newly inserted schema, we need to trigger
        // columnar major compact.
        // Just send request to localhost, the request will be ignored if it's not
        // leader.
        if !exists {
            match self.inflight_major_compact.entry((keyspace_id, region_id)) {
                dashmap::mapref::entry::Entry::Occupied(entry) => {
                    if entry.get().saturating_elapsed() < MAJOR_COMPACTION_TIMEOUT {
                        // The major compact task is in progress, check status.
                        if columnar_status.columnar_regions == columnar_status.total_regions {
                            // The columnar files are ready, remove the inflight task.
                            entry.remove();
                            // Insert schema cache
                            self.schema_cache
                                .insert((keyspace_id, table_id), table_info.clone());
                            info!(
                                "new schema for keyspace {} table {}, complete.",
                                keyspace_id, table_id
                            );
                            return Ok(true);
                        } else {
                            info!(
                                "waiting for columnar regions for keyspace {} table {} ready.",
                                keyspace_id, table_id
                            );
                            return Ok(false);
                        }
                    }
                    // The major compact task is in progress, but timeout.
                    // Remove the inflight task and trigger major compact again.
                    entry.remove();
                    return Ok(false);
                }
                dashmap::mapref::entry::Entry::Vacant(entry) => {
                    info!(
                        "new schema for keyspace {} table {}, trigger columnar major compact",
                        keyspace_id, table_id
                    );
                    if let Err(e) = send_request_to_store_with_retry(
                        major_compact_req,
                        store_id,
                        self.security_manager.clone(),
                        Duration::from_secs(5),
                    )
                    .await
                    {
                        error!("send major compact request to store failed, err: {:?}", e);
                        return Ok(false);
                    }
                    // Record the inflight compaction task.
                    entry.insert(Instant::now_coarse());
                    return Ok(false);
                }
            }
        }
        return Ok(true);
    }
}

pub(crate) async fn handle_sync_schema(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let keyspace_id = query_pairs.get("keyspace_id");
    if keyspace_id.is_none() {
        return Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Body::from("keyspace_id not found"))
            .unwrap());
    }
    let keyspace_id = match u32::from_str(keyspace_id.unwrap()) {
        Ok(keyspace_id) => keyspace_id,
        Err(e) => {
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from(e.to_string()))
                .unwrap());
        }
    };

    if let Err(e) = ctx.schema_manager.sync_schema(keyspace_id).await {
        return Ok(Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Body::from(e))
            .unwrap());
    }

    Ok(Response::builder()
        .status(StatusCode::OK)
        .body(Body::from("sync schema task committed"))
        .unwrap())
}

pub(crate) async fn handle_get_schema(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let keyspace_id = query_pairs.get("keyspace_id");
    if keyspace_id.is_none() {
        return Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Body::from("keyspace_id not found"))
            .unwrap());
    }
    let keyspace_id = match u32::from_str(keyspace_id.unwrap()) {
        Ok(keyspace_id) => keyspace_id,
        Err(e) => {
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from(e.to_string()))
                .unwrap());
        }
    };
    let table_id = if let Some(table_id) = query_pairs.get("table_id") {
        match i64::from_str(table_id) {
            Ok(table_id) => Some(table_id),
            Err(e) => {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Body::from(e.to_string()))
                    .unwrap());
            }
        }
    } else {
        None
    };

    let force_refresh = query_pairs
        .get("force_refresh")
        .map_or(false, |x| x == "true");
    if force_refresh {
        if let Err(e) = ctx.schema_manager.sync_schema(keyspace_id).await {
            return Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Body::from(e))
                .unwrap());
        }
    }
    let schemas = ctx.schema_manager.get_schemas(keyspace_id, table_id);
    if schemas.is_none() {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::from("schema not found"))
            .unwrap());
    }
    let (version, schemas) = schemas.unwrap();
    let resp = SchemaVersionResponse { version, schemas };
    let json = serde_json::to_string(&resp).unwrap();
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .status(StatusCode::OK)
        .body(json.into())
        .unwrap())
}

pub(crate) async fn handle_get_latest_schema(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let keyspace_id = query_pairs.get("keyspace_id");
    if keyspace_id.is_none() {
        return Ok(Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Body::from("keyspace_id not found"))
            .unwrap());
    }
    let keyspace_id = match u32::from_str(keyspace_id.unwrap()) {
        Ok(keyspace_id) => keyspace_id,
        Err(e) => {
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from(e.to_string()))
                .unwrap());
        }
    };
    let table_id = if let Some(table_id) = query_pairs.get("table_id") {
        match i64::from_str(table_id) {
            Ok(table_id) => Some(table_id),
            Err(e) => {
                return Ok(Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Body::from(e.to_string()))
                    .unwrap());
            }
        }
    } else {
        None
    };

    let schemas = ctx
        .schema_manager
        .get_latest_schemas(keyspace_id, table_id)
        .await;
    if schemas.is_none() {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::from("schema not found"))
            .unwrap());
    }
    let (version, schemas) = schemas.unwrap();
    let resp = SchemaVersionResponse { version, schemas };
    let json = serde_json::to_string(&resp).unwrap();
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .status(StatusCode::OK)
        .body(json.into())
        .unwrap())
}

async fn send_compact_request_to_store(
    req: Request<Body>,
    store: u64,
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
    store: u64,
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
    store: u64,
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
