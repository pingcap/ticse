// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Arc, RwLock},
    time::Duration,
};
use futures::StreamExt;
use url::Url;


use async_trait::async_trait;
use azure_identity::DefaultAzureCredential;
use azure_storage::StorageCredentials;
use azure_storage_blobs::prelude::*;
use bytes::Bytes;
use chrono::{DateTime, Utc, TimeZone};
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use farmhash::fingerprint64;
use tokio::runtime::Runtime;

use crate::dfs::{config::Config, Dfs, Error, FileType, Options, Result, MetricsFileType,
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

fn map_azure_error(e: azure_core::Error) -> Error {
    let s = e.to_string();
    if s.contains("404") || s.contains("NotFound") {
        Error::NoSuchKey(s)
    } else if s.contains("403") || s.contains("AuthorizationPermissionMismatch") {
        Error::Other(format!("Azure 403 Authorization Error (check RBAC permissions/Audience): {}", s))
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
        container_client: ContainerClient,
        prefix: String,
        container: String,
        blob_storage_url: String,
    ) -> Self {
        let core = Arc::new(AzureFsCore::new_for_test(
            runtime,
            Arc::new(container_client),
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
    container_client: Arc<RwLock<Arc<ContainerClient>>>,
    prefix: String,
    runtime: Arc<Runtime>,
    container: String,
    blob_storage_url: String,
    
    // For Managed Identity refresh
    managed_identity_info: Option<ManagedIdentityInfo>,
}

struct ManagedIdentityInfo {
    credential: Arc<dyn azure_core::auth::TokenCredential>,
    account_name: String,
    container_name: String,
    token_expires_on: Arc<RwLock<DateTime<Utc>>>,
}

impl AzureFsCore {
    pub fn new(runtime: Arc<Runtime>, config: Config) -> Self {

        let mut managed_identity_info = None;
        let mut account_name = config.az_account_name.clone();

        let container_client = if !config.az_endpoint.is_empty() && config.az_endpoint.contains('=') {
            // Priority 1: Connection String
            let connection_string = azure_storage::ConnectionString::new(&config.az_endpoint)
                .expect("failed to parse azure connection string");
            let account = connection_string.account_name.expect("account name missing in connection string");
            account_name = account.to_string();
            let creds = connection_string.storage_credentials().expect("failed to get credentials from connection string");
            let storage_client = BlobServiceClient::new(account_name.clone(), creds)
                .container_client(&config.az_container);
            Arc::new(RwLock::new(Arc::new(storage_client)))
        } else if !config.az_account_name.is_empty() && !config.az_shared_key.is_empty() {
            // Priority 2: Shared Key
            let storage_credentials = StorageCredentials::access_key(config.az_account_name.clone(), config.az_shared_key.clone());
            let storage_client = BlobServiceClient::new(config.az_account_name.clone(), storage_credentials)
                .container_client(&config.az_container);
            Arc::new(RwLock::new(Arc::new(storage_client)))
        } else if !config.az_account_name.is_empty() {
            // Priority 3: Managed Identity / DefaultAzureCredential
            let credential: Arc<dyn azure_core::auth::TokenCredential> = if !config.az_managed_identity_client_id.is_empty() {
                info!("using ImdsManagedIdentityCredential with client_id: {}", config.az_managed_identity_client_id);
                Arc::new(azure_identity::ImdsManagedIdentityCredential::default().with_client_id(config.az_managed_identity_client_id.clone()))
            } else {
                info!("using DefaultAzureCredential");
                Arc::new(DefaultAzureCredential::default())
            };

            let resource = "https://storage.azure.com/";
            
            info!("attempting to get azure token for resource: {}", resource);

            let token_response = runtime.block_on(async {
                credential.get_token(&[resource]).await
            }).map_err(|e| {
                error!("failed to get azure token for resource {}: {:?}", resource, e);
                e
            }).expect("failed to get azure token");

            let storage_credentials = StorageCredentials::bearer_token(token_response.token.secret().to_string());
            let storage_client = BlobServiceClient::new(config.az_account_name.clone(), storage_credentials)
                .container_client(&config.az_container);
            
            managed_identity_info = Some(ManagedIdentityInfo {
                credential,
                account_name: config.az_account_name.clone(),
                container_name: config.az_container.clone(),
                token_expires_on: Arc::new(RwLock::new(Utc.timestamp_opt(token_response.expires_on.unix_timestamp(), 0).single().unwrap_or(Utc::now()))),
            });

            Arc::new(RwLock::new(Arc::new(storage_client)))
        } else {
             panic!("Azure credentials missing (provide shared key or account name for managed identity fallback)");
        };

        let blob_storage_url = if !config.az_endpoint.is_empty() && !config.az_endpoint.contains('=') {
             config.az_endpoint.clone()
        } else {
             format!("https://{}.blob.core.windows.net", account_name)
        };

        Self {
            container_client,
            prefix: config.prefix.trim_start_matches('/').trim_end_matches('/').to_string(),
            runtime,
            container: config.az_container,
            blob_storage_url,
            managed_identity_info,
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
            container_client: Arc::new(RwLock::new(container_client)),
            prefix,
            runtime,
            container,
            blob_storage_url,
            managed_identity_info: None,
        }
    }

    async fn get_client(&self) -> Arc<ContainerClient> {
        if let Some(info) = &self.managed_identity_info {
            let expires_on = *info.token_expires_on.read().unwrap();
            let now = Utc::now();
            
            if expires_on - now < chrono::Duration::minutes(5) {
                let resource = "https://storage.azure.com/";
                
                let credential = info.credential.clone();
                let res = async move {
                    credential.get_token(&[resource]).await
                }.await;
                
                if let Ok(token_response) = res {
                    let mut expires_on_write = info.token_expires_on.write().unwrap();
                    *expires_on_write = Utc.timestamp_opt(token_response.expires_on.unix_timestamp(), 0).single().unwrap_or(Utc::now());
                    
                    let storage_credentials = StorageCredentials::bearer_token(token_response.token.secret().to_string());
                    let new_storage_client = BlobServiceClient::new(info.account_name.clone(), storage_credentials)
                        .container_client(&info.container_name);
                    
                    let mut client_write = self.container_client.write().unwrap();
                    *client_write = Arc::new(new_storage_client);
                }
            }
        }
        
        self.container_client.read().unwrap().clone()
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

    pub async fn exist(&self, key: String, _version_id: String) -> Result<bool> {
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        let file_type = self.get_file_type_from_key(&key);

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.get.get(file_type).inc();

            let client = self.get_client().await;
            let builder = client.blob_client(&key).get_properties();
            let result = builder.await;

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
        let effective_prefix = match (self.prefix.is_empty(), prefix) {
            (true, Some(p)) => p.trim_start_matches('/').to_string(),
            (false, Some(p)) => format!("{}/{}", self.prefix, p.trim_start_matches('/')),
            (true, None) => "".to_string(),
            (false, None) => self.prefix.clone(),
        };

        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();

            let client = self.get_client().await;
            let mut builder = client.list_blobs();
            builder = builder.prefix(effective_prefix.clone());

            let mut stream = builder.into_stream();
            let result = match stream.next().await {
                Some(res) => res.map_err(map_azure_error),
                None => Err(Error::Other("empty list response".to_string())),
            };

            if let Ok(response) = result {
                let mut contents = Vec::new();
                let prefix_slash = if self.prefix.is_empty() { "".to_string() } else { format!("{}/", self.prefix) };

                for blob in response.blobs.blobs() {
                    let blob_name = &blob.name;
                    let key = if !prefix_slash.is_empty() && blob_name.starts_with(&prefix_slash) {
                        blob_name[prefix_slash.len()..].to_string()
                    } else if !self.prefix.is_empty() && blob_name.starts_with(&self.prefix) && self.prefix.ends_with('/') {
                        blob_name[self.prefix.len()..].to_string()
                    } else if self.prefix.is_empty() {
                        blob_name.clone()
                    } else {
                        blob_name.clone()
                    };

                    if key.as_str() > start_after {
                        contents.push(ListObjectContent {
                            key,
                            size: blob.properties.content_length,
                            last_modified: Utc.timestamp_opt(blob.properties.last_modified.unix_timestamp(), 0).single().unwrap_or(Utc::now()).to_rfc3339(),
                            storage_class: blob.properties.access_tier.as_ref().map(|t| t.to_string()).unwrap_or_else(|| "STANDARD".to_string()),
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
        let effective_prefix = if self.prefix.is_empty() {
            prefix.trim_start_matches('/').to_string()
        } else {
            format!("{}/{}", self.prefix, prefix.trim_start_matches('/'))
        };
        
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();

            let client = self.get_client().await;
            let mut builder = client.list_blobs();
            builder = builder.prefix(effective_prefix.clone());
            builder = builder.delimiter(delimiter.to_string());

            let mut stream = builder.into_stream();
            let result = match stream.next().await {
                Some(res) => res.map_err(map_azure_error),
                None => Err(Error::Other("empty list response".to_string())),
            };

            if let Ok(response) = result {
                let prefixes = response.blobs.prefixes()
                    .map(|p| p.name.clone())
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

            let client = self.get_client().await;
            let target_blob_client = client.blob_client(target_key);
            let source_url = Url::parse(&format!("{}/{}/{}", self.blob_storage_url, self.container, source_key.trim_start_matches('/')))
                .map_err(|e| Error::Other(format!("invalid source url: {}", e)))?;
            
            let result = target_blob_client.copy_from_url(source_url).into_future().await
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
        let rel_key = self.rel_file_key(file_id, file_type);
        if self.prefix.is_empty() {
            rel_key
        } else {
            format!("{}/{}", self.prefix, rel_key)
        }
    }

    pub async fn get_blob(&self, key: &str, opts: GetObjectOptions) -> Result<Bytes> {
        let file_type = self.get_file_type_from_key(key);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();

        loop {
            let start_time = Instant::now_coarse();
            KVENGINE_DFS_REQUEST_COUNTER.get.get(file_type).inc();

            let client = self.get_client().await;
            let mut builder = client.blob_client(key).get();
            
            if let Some(start) = opts.start_off {
                let end = opts.end_off.unwrap_or(u64::MAX);
                builder = builder.range(azure_core::prelude::Range::new(start, end));
            }

            let mut stream = builder.into_stream();
            let mut data = Vec::new();
            let mut inner_result = Ok(());
            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(c) => {
                        let bytes = c.data.collect().await.map_err(map_azure_error)?;
                        data.extend_from_slice(&bytes);
                    }
                    Err(e) => {
                        inner_result = Err(map_azure_error(e));
                        break;
                    }
                }
            }
            
            if inner_result.is_ok() {
                let duration = start_time.saturating_elapsed();
                KVENGINE_DFS_LATENCY.get.get(file_type).observe(duration.as_secs_f64());
                
                let duration_with_retry = start_time_with_retry.saturating_elapsed();
                KVENGINE_DFS_LATENCY_WITH_RETRY.get.get(file_type).observe(duration_with_retry.as_secs_f64());
                
                KVENGINE_DFS_THROUGHPUT.azure.get.get(file_type).inc_by(data.len() as u64);
                return Ok(Bytes::from(data));
            }

            let err = inner_result.unwrap_err();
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

            let client = self.get_client().await;
            let blob_client = client.blob_client(key);
            let result = blob_client
                .put_block_blob(data.clone())
                .into_future()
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

            let client = self.get_client().await;
            let builder = client.blob_client(key).get_properties();
            let result = builder.into_future().await;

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

            let client = self.get_client().await;
            let builder = client.blob_client(key).delete();
            let result = builder
                .into_future()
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
        let storage_credentials = StorageCredentials::access_key("account".to_string(), "key".to_string());
        let container_client = BlobServiceClient::new("account".to_string(), storage_credentials)
                 .container_client("container");
        
        let fs = AzureFs::new_for_test(
            runtime,
            Arc::new(container_client),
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
