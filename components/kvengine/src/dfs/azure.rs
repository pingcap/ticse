// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::{Debug, Formatter},
    sync::Arc,
    time::Duration,
};

use tikv_util::sys::thread::ThreadBuildWrapper;

use async_trait::async_trait;
use azure_core::prelude::*;
use azure_storage::{
    blob::prelude::*,
    core::{prelude::*, ConnectionStringBuilder},
};
use bytes::Bytes;
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use farmhash::fingerprint64;
use tokio::runtime::Runtime;

use crate::dfs::{self, config::Config, Dfs, Error, FileType, Options, Result, MetricsFileType,
    KVENGINE_DFS_LATENCY, KVENGINE_DFS_LATENCY_WITH_RETRY, KVENGINE_DFS_REQUEST_COUNTER,
    KVENGINE_DFS_RETRY_COUNTER, KVENGINE_DFS_THROUGHPUT, s3::Tagging,
};
use tikv_util::time::Instant;

#[derive(Clone)]
pub struct AzureFs {
    core: Arc<AzureFsCore>,
}

const MAX_RETRY_COUNT: u32 = 9;
const RETRY_SLEEP_MS: u64 = 500;

fn map_azure_error<E: std::fmt::Display>(e: E) -> Error {
    let s = e.to_string();
    if s.contains("404") || s.contains("NotFound") {
        Error::NoSuchKey(s)
    } else {
        Error::Other(format!("Azure error: {}", s))
    }
}

fn is_azure_err_retryable(e: &Error) -> bool {
    match e {
        Error::NoSuchKey(_) | Error::NotExists(_) | Error::TxnChunkNotExists(_) => false,
        Error::Other(s) | Error::S3(s) | Error::Io(s) | Error::Hyper(s) | Error::Hook(s) => {
            // Very basic heuristic for now based on string representation
            // Ideally we'd have access to the original azure_core::Error status code
            s.contains("500") || s.contains("503") || s.contains("429") || 
            s.contains("TimedOut") || s.contains("connection") || s.contains("busy")
        }
    }
}

impl AzureFs {
    pub fn new(config: Config) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("azure-client")
            .with_sys_hooks()
            .build()
            .unwrap();
        Self::new_with_runtime(Arc::new(runtime), config)
    }

    pub fn new_with_runtime(runtime: Arc<Runtime>, config: Config) -> Self {
        let core = Arc::new(AzureFsCore::new(runtime, config));
        Self { core }
    }

    pub fn new_for_test(
        runtime: Arc<Runtime>,
        container_client: Arc<ContainerClient>,
        prefix: String,
        container: String,
        blob_storage_url: String,
    ) -> Self {
        let core = Arc::new(AzureFsCore::new_for_test(
            runtime,
            container_client,
            prefix,
            container,
            blob_storage_url,
        ));
        Self { core }
    }
}

impl std::ops::Deref for AzureFs {
    type Target = AzureFsCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct AzureFsCore {
    container_client: Arc<ContainerClient>,
    prefix: String,
    runtime: Arc<Runtime>,
    container: String,
    blob_storage_url: String,
}

impl AzureFsCore {
    pub fn new(runtime: Arc<Runtime>, config: Config) -> Self {
        // Create HTTP client
        // Use reqwest which implements azure_core::HttpClient
        let http_client: Arc<dyn azure_core::HttpClient> = Arc::new(reqwest::Client::new());

        let container_client = if !config.az_endpoint.is_empty() {
            // Use specific endpoint if provided (e.g. for Azurite or custom endpoints)
            // Use connection string construction similar to azblob.rs logic could be used here,
            // but we'll try to use explicit client construction.
            
            // If explicit endpoint + shared key
            if !config.az_account_name.is_empty() && !config.az_shared_key.is_empty() {
                 let connection_string = ConnectionStringBuilder::new()
                    .account_name(&config.az_account_name)
                    .account_key(&config.az_shared_key)
                    .blob_endpoint(&config.az_endpoint)
                    .build();
                
                 StorageAccountClient::new_connection_string(
                    http_client.clone(),
                    &connection_string,
                 )
                 .expect("failed to create storage client from connection string")
                 .as_storage_client()
                 .as_container_client(&config.az_container)
            } else {
                 panic!("Azure endpoint provided without account name/key");
            }
        } else if !config.az_account_name.is_empty() && !config.az_shared_key.is_empty() {
            // Standard Azure public cloud
            StorageAccountClient::new_access_key(
                http_client.clone(),
                &config.az_account_name,
                &config.az_shared_key,
            )
            .as_storage_client()
            .as_container_client(&config.az_container)
        } else {
             panic!("Azure credentials missing");
        };

        let blob_storage_url = if !config.az_endpoint.is_empty() {
             config.az_endpoint.clone()
        } else {
             format!("https://{}.blob.core.windows.net", config.az_account_name)
        };

        Self {
            container_client,
            prefix: config.prefix,
            runtime,
            container: config.az_container,
            blob_storage_url,
        }
    }

    pub fn new_for_test(
        runtime: Arc<Runtime>,
        container_client: Arc<ContainerClient>,
        prefix: String,
        container: String,
        blob_storage_url: String,
    ) -> Self {
        Self {
            container_client,
            prefix,
            runtime,
            container,
            blob_storage_url,
        }
    }



    pub fn get_prefix(&self) -> String {
        self.prefix.clone()
    }

    pub fn get_file_type_from_key(&self, key: &str) -> MetricsFileType {
        // format: prefix/type/... or prefix/.../file.ext
        // Simple heuristic: check extension
        if key.ends_with(".sst") { MetricsFileType::sst }
        else if key.ends_with(".blob") { MetricsFileType::blob }
        else if key.ends_with(".txn") { MetricsFileType::txn }
        else if key.ends_with(".schema") { MetricsFileType::schema }
        else if key.ends_with(".col") { MetricsFileType::col }
        else if key.ends_with(".vec") { MetricsFileType::vec }
        else if key.ends_with(".dict") { MetricsFileType::unknown } // EncryptionDict has .dict, mapped to unknown? metrics.rs doesn't have dict
        else { MetricsFileType::unknown }
    }

    pub fn get_container(&self) -> String {
        self.container.clone()
    }

    pub async fn retain_file(&self, _file_key: &str) -> Result<()> {
        // Azure retention not implemented yet / handled by policy
        Ok(())
    }

    pub async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        let effective_prefix = if let Some(p) = prefix {
            format!("{}/{}", self.prefix, p)
        } else {
            self.prefix.clone()
        };

        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();

            let builder = self.container_client.list_blobs()
                .prefix(&*effective_prefix);

            let result = builder.execute().await
                .map_err(|e| Error::Other(format!("Azure list failed: {}", e)));

            if result.is_ok() {
                let response = result.unwrap();
                let mut contents = Vec::new();
                let prefix_slash = format!("{}/", self.prefix);

                for blob in response.blobs.blobs {
                    let blob_name = blob.name;
                    let key = if blob_name.starts_with(&prefix_slash) {
                        blob_name[prefix_slash.len()..].to_string()
                    } else if blob_name.starts_with(&self.prefix) && self.prefix.ends_with('/') {
                        blob_name[self.prefix.len()..].to_string()
                    } else {
                        blob_name.clone()
                    };

                    if key.as_str() > start_after {
                        contents.push(ListObjectContent {
                            key,
                            size: blob.properties.content_length,
                            last_modified: blob.properties.last_modified.to_rfc3339(),
                            storage_class: blob.properties.access_tier.map(|t| t.to_string()).unwrap_or_else(|| "STANDARD".to_string()),
                        });
                    }

                    if let Some(max) = max_keys {
                        if contents.len() >= max as usize {
                            break;
                        }
                    }
                }

                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.list.unknown.observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.list.unknown.observe(duration_with_retry.as_secs_f64());

                // Simple truncation detection - if we hit max_keys, assume truncated
                let truncated = max_keys.map(|m| contents.len() >= m as usize).unwrap_or(false);
                let next_marker = if truncated {
                    contents.last().map(|c| c.key.clone())
                } else {
                    None
                };

                return Ok((contents, truncated, next_marker));
            }

            let err = result.unwrap_err();
            if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                KVENGINE_DFS_RETRY_COUNTER.list.unknown.inc();
                retry_cnt += 1;
                let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                continue;
            }

            error!("failed to list azure blobs prefix {}, reach max retry count {}, err {:?}", effective_prefix, MAX_RETRY_COUNT, err);
            return Err(err);
        }
    }

    pub async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> Result<Vec<String>> {
        let delimiter = delimiter.unwrap_or("/");
        let effective_prefix = format!("{}/{}", self.prefix, prefix);
        
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();

            let builder = self.container_client.list_blobs()
                .prefix(&*effective_prefix)
                .delimiter(delimiter);

            let result = builder.execute().await
                .map_err(|e| Error::Other(format!("Azure list_folders failed: {}", e)));

            if result.is_ok() {
                let response = result.unwrap();
                let prefixes = response.blobs.blob_prefix.unwrap_or_default()
                    .into_iter()
                    .map(|p| {
                        let name = p.name;
                        name
                    })
                    .collect();

                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.list.unknown.observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.list.unknown.observe(duration_with_retry.as_secs_f64());

                return Ok(prefixes);
            }

            let err = result.unwrap_err();
            if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                KVENGINE_DFS_RETRY_COUNTER.list.unknown.inc();
                retry_cnt += 1;
                let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                continue;
            }

            error!("failed to list azure folders prefix {}, reach max retry count {}, err {:?}", effective_prefix, MAX_RETRY_COUNT, err);
            return Err(err);
        }
    }

    pub async fn get_object_with_cache(
        &self,
        key: String,
        _file_name: String,
        opts: GetObjectOptions,
        _cache_with_hook: Option<&ObjectCacheWithHook>,
    ) -> Result<Bytes> {
        // Ignore cache for now
        self.get_blob(&key, opts).await
    }

    pub async fn put_object_with_options(
        &self,
        key: String,
        data: Bytes,
        _file_name: String,
        _tagging: Option<&Tagging>,
        _storage_class: Option<&str>,
        _checksum: Option<u32>,
    ) -> Result<()> {
        self.put_blob(&key, data).await
    }

    pub async fn raw_copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        _target_tagging: Option<&Tagging>,
        _target_storage_class: Option<&str>,
    ) -> Result<()> {
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        let file_type = self.get_file_type_from_key(target_key);

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.copy.get(file_type).inc();

            let target_blob_client = self.container_client.as_blob_client(target_key);
            let source_url = format!("{}/{}/{}", self.blob_storage_url, self.container, source_key);
            
            let result = target_blob_client.copy_from_url(&source_url).execute().await
                .map_err(|e| map_azure_error(e));

            if result.is_ok() {
                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.copy.get(file_type).observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.copy.get(file_type).observe(duration_with_retry.as_secs_f64());
                
                return Ok(());
            }

            let err = result.unwrap_err();
            if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                KVENGINE_DFS_RETRY_COUNTER.copy.get(file_type).inc();
                retry_cnt += 1;
                let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                continue;
            }

            error!("failed to copy azure blob from {} to {}, reach max retry count {}, err {:?}", source_key, target_key, MAX_RETRY_COUNT, err);
            return Err(err);
        }
    }

    pub async fn delete_object(&self, key: String, _file_name: String) -> Result<()> {
        self.delete_blob(&key).await
    }

    pub fn rel_file_key(&self, file_id: u64, file_type: FileType) -> String {
        let idx = (fingerprint64(file_id.to_le_bytes().as_slice())) as u8;
        match file_type {
            FileType::Sst => format!("{:02x}/{:016x}.sst", idx, file_id),
            FileType::Blob => format!("blob/{:02x}/{:016x}.blob", idx, file_id),
            FileType::TxnChunk => format!("txn/{:02x}/{:016x}.txn", idx, file_id),
            FileType::Schema => format!("schema/{:02x}/{:016x}.schema", idx, file_id),
            FileType::Columnar => format!("col/{:02x}/{:016x}.col", idx, file_id),
            FileType::VectorIndex => format!("vec/{:02x}/{:016x}.vec", idx, file_id),
            FileType::EncryptionDict => format!("encryption/{:02x}/{:016x}.dict", idx, file_id),
        }
    }

    pub async fn exist(&self, key: String, _file_name: String) -> Result<bool> {
        let file_type = self.get_file_type_from_key(&key);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.get.get(file_type).inc();

            let blob_client = self.container_client.as_blob_client(&key);
            let result = blob_client.get_properties().execute().await;

            match result {
                Ok(_) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY.get.get(file_type).observe(duration.as_secs_f64());
                    
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY.get.get(file_type).observe(duration_with_retry.as_secs_f64());
                    
                    return Ok(true);
                }
                Err(e) => {
                    let err = map_azure_error(e);
                    if let Error::NoSuchKey(_) = err {
                        return Ok(false);
                    }
                    
                    if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                        KVENGINE_DFS_RETRY_COUNTER.get.get(file_type).inc();
                        retry_cnt += 1;
                        let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                        tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                        continue;
                    }
                    
                    error!("failed to check azure blob {} existence, reach max retry count {}, err {:?}", key, MAX_RETRY_COUNT, err);
                    return Err(err);
                }
            }
        }
    }

    pub async fn get_object_to_writer<W, F>(
        &self,
        key: String,
        _file_name: String,
        opts: GetObjectOptions,
        build_writer: F,
    ) -> Result<(W, u64)>
    where
        W: crate::dfs::ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        // Read the entire object into memory, then write to the writer
        let data = self.get_blob(&key, opts).await?;
        let len = data.len() as u64;
        let mut writer = build_writer().map_err(|e| Error::Io(e.to_string()))?;
        writer.write_all(&data).map_err(|e| Error::Io(e.to_string()))?;
        Ok((writer, len))
    }

    pub fn file_key(&self, file_id: u64, file_type: FileType) -> String {
        let idx = (fingerprint64(file_id.to_le_bytes().as_slice())) as u8;
        match file_type {
            FileType::Sst => format!("{}/{:02x}/{:016x}.sst", self.prefix, idx, file_id),
            FileType::Blob => format!("{}/blob/{:02x}/{:016x}.blob", self.prefix, idx, file_id),
            FileType::TxnChunk => format!("{}/txn/{:02x}/{:016x}.txn", self.prefix, idx, file_id),
            FileType::Schema => format!("{}/schema/{:02x}/{:016x}.schema", self.prefix, idx, file_id),
            FileType::Columnar => format!("{}/col/{:02x}/{:016x}.col", self.prefix, idx, file_id),
            FileType::VectorIndex => format!("{}/vec/{:02x}/{:016x}.vec", self.prefix, idx, file_id),
            FileType::EncryptionDict => {
                format!("{}/encryption/{:02x}/{:016x}.dict", self.prefix, idx, file_id)
            }
        }
    }

    pub async fn get_blob(&self, key: &str, opts: GetObjectOptions) -> Result<Bytes> {
        let file_type = self.get_file_type_from_key(key);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.get.get(file_type).inc();

            let blob_client = self.container_client.as_blob_client(key);
            let builder = blob_client.get();
            
            // Note: Range logic is still full read for now as per previous implementation
            if let Some(_start) = opts.start_off {
                 let _end = opts.end_off.unwrap_or(u64::MAX); 
            }

            let result = builder.execute().await.map_err(map_azure_error);
            
            if result.is_ok() {
                let response = result.unwrap();
                let len = response.data.len();
                
                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.get.get(file_type).observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.get.get(file_type).observe(duration_with_retry.as_secs_f64());
                
                KVENGINE_DFS_THROUGHPUT.azure.get.get(file_type).inc_by(len as u64);
                return Ok(Bytes::from(response.data));
            }

            let err = result.unwrap_err();
            if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                KVENGINE_DFS_RETRY_COUNTER.get.get(file_type).inc();
                retry_cnt += 1;
                let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                continue;
            }
            
            error!("failed to get azure blob {}, reach max retry count {}, err {:?}", key, MAX_RETRY_COUNT, err);
            return Err(err);
        }
    }

    pub async fn put_blob(&self, key: &str, data: Bytes) -> Result<()> {
        let file_type = self.get_file_type_from_key(key);
        let len = data.len() as u64;
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.put.get(file_type).inc();

            let blob_client = self.container_client.as_blob_client(key);
            let result = blob_client
                .put_block_blob(data.clone())
                .execute()
                .await
                .map_err(map_azure_error);

            if result.is_ok() {
                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.put.get(file_type).observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.put.get(file_type).observe(duration_with_retry.as_secs_f64());
                
                KVENGINE_DFS_THROUGHPUT.azure.put.get(file_type).inc_by(len);
                return Ok(());
            }

            let err = result.unwrap_err();
            if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                KVENGINE_DFS_RETRY_COUNTER.put.get(file_type).inc();
                retry_cnt += 1;
                let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                continue;
            }

            error!("failed to put azure blob {}, reach max retry count {}, err {:?}", key, MAX_RETRY_COUNT, err);
            return Err(err);
        }
    }

    pub async fn size_blob(&self, key: &str) -> Result<u64> {
        let file_type = self.get_file_type_from_key(key);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.get.get(file_type).inc();

            let blob_client = self.container_client.as_blob_client(key);
            let result = blob_client.get_properties().execute().await;

            match result {
                Ok(props) => {
                    let len = props.blob.properties.content_length;
                    
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY.get.get(file_type).observe(duration.as_secs_f64());
                    
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY.get.get(file_type).observe(duration_with_retry.as_secs_f64());
                    
                    return Ok(len);
                }
                Err(e) => {
                    let err = map_azure_error(e);
                    if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                        KVENGINE_DFS_RETRY_COUNTER.get.get(file_type).inc();
                        retry_cnt += 1;
                        let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                        tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                        continue;
                    }
                    
                    error!("failed to get azure blob {} size, reach max retry count {}, err {:?}", key, MAX_RETRY_COUNT, err);
                    return Err(err);
                }
            }
        }
    }

    pub async fn delete_blob(&self, key: &str) -> Result<()> {
        let file_type = self.get_file_type_from_key(key);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.delete.get(file_type).inc();

            let blob_client = self.container_client.as_blob_client(key);
            let result = blob_client
                .delete()
                .execute()
                .await
                .map_err(map_azure_error);

            if result.is_ok() {
                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.delete.get(file_type).observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.delete.get(file_type).observe(duration_with_retry.as_secs_f64());
                
                return Ok(());
            }

            let err = result.unwrap_err();
            // 404 is not an error for delete if we want idempotency, but usually DFS expects OK or real error.
            if is_azure_err_retryable(&err) && retry_cnt < MAX_RETRY_COUNT {
                KVENGINE_DFS_RETRY_COUNTER.delete.get(file_type).inc();
                retry_cnt += 1;
                let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                continue;
            }

            error!("failed to delete azure blob {}, reach max retry count {}, err {:?}", key, MAX_RETRY_COUNT, err);
            return Err(err);
        }
    }
}

#[async_trait]
impl Dfs for AzureFs {
    async fn exists(&self, file_id: u64, opts: Options) -> Result<bool> {
        let key = self.file_key(file_id, opts.file_type);
        self.core.exist(key, "".to_string()).await
    }

    async fn size(&self, file_id: u64, opts: Options) -> Result<u64> {
        let key = self.file_key(file_id, opts.file_type);
        self.core.size_blob(&key).await
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> Result<Bytes> {
        let key = self.file_key(file_id, opts.file_type);
        let get_opts = GetObjectOptions {
            start_off: Some(opts.start_off),
            end_off: opts.end_off,
        };
        self.get_blob(&key, get_opts).await
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> Result<()> {
        let key = self.file_key(file_id, opts.file_type);
        self.put_blob(&key, data).await
    }

    async fn remove(&self, file_id: u64, _file_len: Option<u64>, opts: Options) {
        // For now, implement as hard delete. 
        // TODO: Soft delete or move to trash if needed.
        let key = self.file_key(file_id, opts.file_type);
        let _ = self.delete_blob(&key).await;
    }

    async fn permanently_remove(&self, file_id: u64, opts: Options) -> Result<()> {
        let key = self.file_key(file_id, opts.file_type);
        self.delete_blob(&key).await
    }

    fn get_runtime(&self) -> &Runtime {
        &self.runtime
    }
}

impl ObjectStorage for AzureFs {
    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        let runtime = &self.runtime;
        let futures = objects.into_iter().map(|(key, data)| {
            let full_key = format!("{}/{}", self.prefix, key);
            let core = self.core.clone();
            async move {
                core.put_blob(&full_key, data).await.map_err(|e| e.to_string())
            }
        });
        
        // Simple join all
        let results = runtime.block_on(futures::future::join_all(futures));
        for res in results {
            if let Err(e) = res {
                return Err(e);
            }
        }
        Ok(())
    }

    fn get_objects(
        &self,
        keys: Vec<(String, GetObjectOptions)>,
        _cache: Option<&ObjectCacheWithHook>,
    ) -> std::result::Result<Vec<(String, Bytes)>, String> {
        let runtime = &self.runtime;
        let futures = keys.into_iter().map(|(key, opts)| {
            let full_key = format!("{}/{}", self.prefix, key);
            let core = self.core.clone();
            let key_clone = key.clone();
            async move {
                match core.get_blob(&full_key, opts).await {
                    Ok(data) => Ok((key_clone, data)),
                    Err(e) => Err(format!("get {} failed {:?}", full_key, e)),
                }
            }
        });
        
        let results = runtime.block_on(futures::future::join_all(futures));
        let mut objects = Vec::new();
        for res in results {
             objects.push(res?);
        }
        Ok(objects)
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
        let runtime = &self.runtime;
        runtime.block_on(async {
            let (contents, _truncated, next_marker) = self.core.list(start_after, prefix, max_keys).await
                .map_err(|e| e.to_string())?;
            Ok((contents, next_marker))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use azure_storage::blob::prelude::ContainerClient;
    use azure_storage::clients::StorageClient;
    use azure_core::HttpClient;

    #[test]
    fn test_azure_paths() {
        let runtime = Arc::new(tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap());
        let http_client: Arc<dyn HttpClient> = Arc::new(reqwest::Client::new());
        let container_client = azure_storage::core::prelude::StorageAccountClient::new_access_key(
                 http_client,
                 "account",
                 "key",
             )
             .as_storage_client()
             .as_container_client("container");
        
        let fs = AzureFs::new_for_test(
            runtime,
            container_client,
            "test-prefix".to_string(),
            "container".to_string(),
            "https://account.blob.core.windows.net".to_string()
        );

        assert_eq!(fs.get_prefix(), "test-prefix");
        assert_eq!(fs.get_container(), "container");
        
        let file_id = 12345u64;
        let file_type = FileType::Sst;
        
        // Test rel_file_key
        let rel_key = fs.rel_file_key(file_id, file_type);
        assert!(rel_key.ends_with(".sst"));
        assert!(!rel_key.contains("test-prefix"));
        
        // Test file_key
        let full_key = fs.file_key(file_id, file_type);
        assert!(full_key.contains("test-prefix"));
        assert!(full_key.contains(&rel_key));
        
        // Test get_file_type_from_key
        assert_eq!(fs.get_file_type_from_key("abc.sst"), MetricsFileType::sst);
        assert_eq!(fs.get_file_type_from_key("abc.blob"), MetricsFileType::blob);
        assert_eq!(fs.get_file_type_from_key("abc.unknown"), MetricsFileType::unknown);
    }
}
