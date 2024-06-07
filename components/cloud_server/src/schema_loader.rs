use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use hyper::{Body, Request, Response};
use kvengine::table::columnar::columnar::{
    Schema as EngineSchema, COLUMN_TYPE_BYTE, COLUMN_TYPE_BYTES, COLUMN_TYPE_I64,
    EXTRA_HANDLE_COL_ID, TAG_COL_ID, VERSION_COL_ID,
};
use schema::schema::{SchemaVersionResponse, TableInfo};
use security::{HttpClient, SecurityManager};
use tidb_query_datatype::FieldTypeTp;
use tikv_util::time::Instant;
#[derive(Clone)]
pub struct SchemaLoader {
    security_manager: Arc<SecurityManager>,
    runtime: Arc<tokio::runtime::Runtime>,
    client: HttpClient,
    schema_manager_addr: String,
}

const HTTP_REQ_TIMEOUT: Duration = Duration::from_secs(5);

#[async_trait]
impl kvengine::table::columnar::builder::SchemaLoader for SchemaLoader {
    fn schema_exists(&self, keyspace_id: u32, table_id: i64) -> bool {
        true
    }

    async fn sync_schema_async(&self, keyspace_id: u32) -> Result<i64, String> {
        self.get_schema_async(keyspace_id, None, true, false)
            .await
            .map(|schemas_version| schemas_version.version)
    }

    fn sync_schema(&self, keyspace_id: u32) -> Result<i64, String> {
        self.runtime.block_on(self.sync_schema_async(keyspace_id))
    }

    fn get_schema(&self, keyspace_id: u32, table_id: i64) -> Option<EngineSchema> {
        self.runtime
            .block_on(self.get_schema_async(keyspace_id, Some(table_id), false, false))
            .map(|schemas_version| self.convert_schema(&schemas_version.schemas[0], keyspace_id))
            .unwrap_or_else(|_| None)
    }

    fn schema_version_synced(&self, keyspace_id: u32, schema_ver: i64) -> bool {
        true
    }

    fn get_runtime(&self) -> Arc<tokio::runtime::Runtime> {
        self.runtime.clone()
    }

    fn get_newest_schemas(&self, keyspace_id: u32) -> Result<Vec<EngineSchema>, String> {
        let schemas_version =
            self.runtime
                .block_on(self.get_schema_async(keyspace_id, None, true, true))?;
        let mut schemas = Vec::with_capacity(schemas_version.schemas.len());
        for schema in &schemas_version.schemas {
            if let Some(schema) = self.convert_schema(schema, keyspace_id) {
                schemas.push(schema);
            }
        }
        Ok(schemas)
    }
}

const PRI_KEY_FLAG: u64 = 1 << 1;
impl SchemaLoader {
    pub fn new(schema_manager_addr: &str, security_manager: Arc<SecurityManager>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .thread_name("schema_loader")
            .build()
            .unwrap();

        let client = security_manager
            .http_client(hyper::Client::builder())
            .unwrap();

        let schema_manager_addr = schema_manager_addr.strip_prefix("http://").unwrap_or(
            schema_manager_addr
                .strip_prefix("https://")
                .unwrap_or(schema_manager_addr),
        );

        info!(
            "schema loader init success with addr: {}",
            schema_manager_addr
        );
        Self {
            security_manager,
            runtime: Arc::new(runtime),
            client,
            schema_manager_addr: schema_manager_addr.to_string(),
        }
    }

    async fn get_schema_async(
        &self,
        keyspace_id: u32,
        table_id: Option<i64>,
        refresh: bool,
        latest: bool,
    ) -> Result<SchemaVersionResponse, String> {
        let force_refresh = if refresh { "true" } else { "false" };
        let table_id_part = if let Some(table_id) = table_id {
            format!("&table_id={}", table_id)
        } else {
            "".to_string()
        };

        let build_req = || {
            let path = if latest {
                format!(
                    "{}/get_latest_schema?keyspace_id={}{}",
                    self.schema_manager_addr.as_str(),
                    keyspace_id,
                    table_id_part,
                )
            } else {
                format!(
                    "{}/get_schema?keyspace_id={}{}&force_refresh={}",
                    self.schema_manager_addr.as_str(),
                    keyspace_id,
                    table_id_part,
                    force_refresh,
                )
            };
            let uri = self.security_manager.build_uri(path.as_str()).unwrap();
            info!("get schema uri: {:?}", uri);
            Request::get(uri).body(Body::empty()).unwrap()
        };

        let res = self
            .request_with_retry(build_req, HTTP_REQ_TIMEOUT)
            .await
            .map_err(|e| e.to_string())?;
        let schemas_version = if res.status().is_success() {
            match hyper::body::to_bytes(res.into_body()).await {
                Ok(body) => Ok(serde_json::from_slice(&body).unwrap()),
                Err(e) => {
                    warn!("get schema failed: {:?}", e);
                    return Err(e.to_string());
                }
            }
        } else {
            warn!("get schema failed: {:?}", res);
            return Err(res.status().to_string());
        };

        schemas_version
    }

    async fn request_with_retry<F>(
        &self,
        build_req: F,
        timeout: Duration,
    ) -> Result<Response<Body>, hyper::Error>
    where
        F: Fn() -> Request<Body>,
    {
        let mut last_err = None;
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < timeout {
            let req = build_req();
            match self.client.request(req).await {
                Ok(resp) => return Ok(resp),
                Err(err) => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                }
            }
        }
        Err(last_err.unwrap())
    }

    fn convert_schema(&self, tbl_info: &TableInfo, keyspace_id: u32) -> Option<EngineSchema> {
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
        columns.push((TAG_COL_ID, COLUMN_TYPE_BYTE, None));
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
                | FieldTypeTp::Duration => COLUMN_TYPE_I64,
                FieldTypeTp::NewDecimal => COLUMN_TYPE_BYTES,
                _ => COLUMN_TYPE_BYTES,
            };
            columns.push((col.id as i32, col_tp, Some(col.to_owned())));
        }
        Some(EngineSchema {
            keyspace_id,
            table_id: tbl_info.id,
            columns,
        })
    }
}
