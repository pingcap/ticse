// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::{Debug, Formatter},
    future::Future,
    io::Write,
    num::NonZeroU32,
    path::Path,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use azure_core::{
    Error as AzureError, RetryOptions,
    error::ErrorKind,
    prelude::{Delimiter, MaxResults, Metadata, NextMarker, Prefix, Range},
};
use azure_storage::{CloudLocation, ConnectionString, EndpointProtocol, StorageCredentials};
use azure_storage_blobs::prelude::{AccessTier, BlobClient, ClientBuilder, ContainerClient};
use bytes::Bytes;
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use futures::StreamExt;
use http::StatusCode;
use tikv_util::time::Instant;
use tokio::runtime::Runtime;

use crate::dfs::{
    Dfs, Error, Options, STORAGE_CLASS_DEFAULT, STORAGE_CLASS_GLACIER_IR,
    STORAGE_CLASS_INTELLIGENT_TIERING, STORAGE_CLASS_STANDARD, STORAGE_CLASS_STANDARD_IA,
    StorageClass,
    config::{AzureConfig, Config, ConnOptions},
    metrics::*,
};

#[cfg(test)]
const DEVELOPMENT_STORAGE_CONNECTION_STRING: &str = "UseDevelopmentStorage=true";
const METADATA_DELETED_KEY: &str = "deleted";

#[derive(Clone)]
pub struct AzureFs {
    core: Arc<AzureFsCore>,
}

impl AzureFs {
    pub fn new_from_config(conf: Config) -> Self {
        let core = AzureFsCore::new(conf).unwrap_or_else(|err| {
            panic!("failed to initialize azure dfs: {:?}", err);
        });
        Self {
            core: Arc::new(core),
        }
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
    runtime: Option<Runtime>,
    read_only: bool,
    opts: ConnOptions,
}

impl AzureFsCore {
    fn new(conf: Config) -> crate::dfs::Result<Self> {
        let Config {
            azure,
            mut prefix,
            read_only,
            conn_options,
            ..
        } = conf;
        if azure.container.is_empty() {
            return Err(Error::Other(
                "azure container is required for dfs azure backend".to_string(),
            ));
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("azure")
            .build()
            .unwrap();

        let container_client = Self::build_container_client(&azure)?;
        if prefix.is_empty() {
            prefix.push_str("default");
        }

        let core = Self {
            container_client,
            prefix,
            runtime: Some(runtime),
            read_only,
            opts: conn_options,
        };
        core.ensure_container();
        Ok(core)
    }

    fn build_container_client(azure: &AzureConfig) -> crate::dfs::Result<Arc<ContainerClient>> {
        let container = azure.container.clone();
        if !azure.connection_string.is_empty() {
            let connection_string = ConnectionString::new(azure.connection_string.as_str())
                .map_err(|e| Error::Other(format!("azure connection string error: {}", e)))?;
            if connection_string.use_development_storage == Some(true) {
                return Ok(Arc::new(
                    ClientBuilder::emulator()
                        .retry(RetryOptions::none())
                        .container_client(container),
                ));
            }
            let account_name = connection_string.account_name.ok_or_else(|| {
                Error::Other("azure connection string missing account name".to_string())
            })?;
            let credentials = connection_string
                .storage_credentials()
                .map_err(|e| Error::Other(format!("azure connection string error: {}", e)))?;
            let cloud_location =
                Self::cloud_location_from_connection_string(&connection_string, account_name);
            let container_client = ClientBuilder::with_location(cloud_location, credentials)
                .retry(RetryOptions::none())
                .container_client(container);
            return Ok(Arc::new(container_client));
        }

        if !azure.account_name.is_empty() && !azure.account_key.is_empty() {
            let credentials = StorageCredentials::access_key(
                azure.account_name.clone(),
                azure.account_key.clone(),
            );
            let cloud_location = if azure.endpoint.is_empty() {
                CloudLocation::Public {
                    account: azure.account_name.clone(),
                }
            } else {
                CloudLocation::Custom {
                    account: azure.account_name.clone(),
                    uri: azure.endpoint.clone(),
                }
            };
            let container_client = ClientBuilder::with_location(cloud_location, credentials)
                .retry(RetryOptions::none())
                .container_client(container);
            return Ok(Arc::new(container_client));
        }

        Err(Error::Other(
            "azure dfs backend requires connection string or account name/key".to_string(),
        ))
    }

    fn cloud_location_from_connection_string(
        connection_string: &ConnectionString<'_>,
        account_name: &str,
    ) -> CloudLocation {
        if let Some(blob_endpoint) = connection_string.blob_endpoint {
            return CloudLocation::Custom {
                account: account_name.to_string(),
                uri: blob_endpoint.to_string(),
            };
        }
        if connection_string.endpoint_suffix.is_some()
            || connection_string.default_endpoints_protocol.is_some()
        {
            let protocol = match connection_string
                .default_endpoints_protocol
                .as_ref()
                .unwrap_or(&EndpointProtocol::Https)
            {
                EndpointProtocol::Http => "http",
                EndpointProtocol::Https => "https",
            };
            let endpoint_suffix = connection_string
                .endpoint_suffix
                .unwrap_or("core.windows.net");
            return CloudLocation::Custom {
                account: account_name.to_string(),
                uri: format!("{protocol}://{account_name}.blob.{endpoint_suffix}"),
            };
        }
        CloudLocation::Public {
            account: account_name.to_string(),
        }
    }

    fn ensure_container(&self) {
        let runtime = self.runtime.as_ref().unwrap();
        runtime.block_on(async {
            let mut retry_cnt = 0;
            loop {
                let result = self
                    .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                        self.container_client.create().await
                    })
                    .await;
                match result {
                    Ok(_) => return,
                    Err(err) if is_status_code(&err, StatusCode::CONFLICT) => return,
                    Err(err) => {
                        if self
                            .retry_backoff(
                                &mut retry_cnt,
                                "create container",
                                self.container_client.container_name(),
                                &err,
                                None,
                            )
                            .await
                        {
                            continue;
                        }
                        warn!("failed to create azure container: {}", err);
                        return;
                    }
                }
            }
        });
    }

    fn blob_client(&self, key: &str) -> BlobClient {
        self.container_client.blob_client(key)
    }

    async fn timeout_or_io_err<T, F>(&self, timeout: Duration, fut: F) -> Result<T, AzureError>
    where
        F: Future<Output = Result<T, AzureError>>,
    {
        match tokio::time::timeout(timeout, fut).await {
            Ok(result) => result,
            Err(_) => Err(AzureError::message(
                ErrorKind::Io,
                format!("azure request timeout after {:?}", timeout),
            )),
        }
    }

    fn is_err_retryable(err: &AzureError) -> bool {
        match err.kind() {
            ErrorKind::HttpResponse { status, .. } => {
                status.is_server_error() || *status == 408 || *status == 429
            }
            ErrorKind::Io => true,
            ErrorKind::Credential | ErrorKind::DataConversion | ErrorKind::MockFramework => false,
            ErrorKind::Other => false,
        }
    }

    async fn retry_backoff(
        &self,
        retry_cnt: &mut u32,
        action: &str,
        target: &str,
        err: &AzureError,
        metric_label: Option<&str>,
    ) -> bool {
        if !Self::is_err_retryable(err) {
            return false;
        }
        if *retry_cnt >= self.opts.max_retry_count {
            error!(
                "{} {}, reach max retry count {}, err {}",
                action, target, self.opts.max_retry_count, err
            );
            return false;
        }
        *retry_cnt += 1;
        if let Some(label) = metric_label {
            KVENGINE_DFS_RETRY_COUNTER_VEC
                .with_label_values(&[label])
                .inc();
        }
        let retry_sleep = 2u32.pow(*retry_cnt) * self.opts.retry_sleep_interval.0;
        warn!(
            "retry {} {}, err {}, retry_cnt {}, retry_after {:?}",
            action, target, err, retry_cnt, retry_sleep
        );
        tokio::time::sleep(retry_sleep).await;
        true
    }

    async fn object_size_inner(&self, key: &str) -> crate::dfs::Result<u64> {
        let mut retry_cnt = 0;
        loop {
            let result = self
                .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                    self.blob_client(key).get_properties().await
                })
                .await;
            match result {
                Ok(resp) => return Ok(resp.blob.properties.content_length),
                Err(err) if is_status_code(&err, StatusCode::NOT_FOUND) => {
                    return Err(Error::NoSuchKey(key.to_string()));
                }
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "head", key, &err, Some("head"))
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure head error: {}", err)));
                }
            }
        }
    }

    async fn get_range(
        &self,
        key: &str,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Option<Range>> {
        if opts.is_full_range() {
            return Ok(None);
        }
        if let (Some(start_off), Some(end_off)) = (opts.start_off, opts.end_off) {
            return Ok(Some(Range::new(start_off, end_off)));
        }
        let size = self.object_size_inner(key).await?;
        let range = match (opts.start_off, opts.end_off) {
            (Some(start_off), None) => Range::new(start_off, size),
            (None, Some(len)) => {
                let start = size.saturating_sub(len);
                Range::new(start, size)
            }
            _ => return Ok(None),
        };
        Ok(Some(range))
    }

    async fn get_object_bytes(
        &self,
        key: String,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Bytes> {
        let start_time = Instant::now_coarse();
        let mut retry_cnt = 0;
        loop {
            let range = self.get_range(&key, opts).await?;
            let blob_client = self.blob_client(&key);
            let builder = if let Some(range) = range {
                blob_client.get().range(range)
            } else {
                blob_client.get()
            };
            let mut stream = builder.into_stream();
            let mut buffer = Vec::new();
            let mut err = None;

            loop {
                let response = match self
                    .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                        stream.next().await.transpose()
                    })
                    .await
                {
                    Ok(Some(response)) => response,
                    Ok(None) => break,
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                };
                let chunk = match self
                    .timeout_or_io_err(self.opts.read_body_timeout.0, response.data.collect())
                    .await
                {
                    Ok(chunk) => chunk,
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                };
                buffer.extend_from_slice(&chunk);
            }

            if let Some(err) = err {
                if is_status_code(&err, StatusCode::NOT_FOUND) {
                    return Err(Error::NoSuchKey(key));
                }
                if self
                    .retry_backoff(&mut retry_cnt, "read", &key, &err, Some("read"))
                    .await
                {
                    continue;
                }
                return Err(Error::Other(format!("azure get error: {}", err)));
            }

            let data = Bytes::from(buffer);
            KVENGINE_DFS_THROUGHPUT_VEC
                .with_label_values(&["read"])
                .inc_by(data.len() as u64);
            KVENGINE_DFS_LATENCY_VEC
                .with_label_values(&["read"])
                .observe(start_time.saturating_elapsed().as_millis() as f64);
            return Ok(data);
        }
    }

    async fn put_object_with_tier(
        &self,
        key: String,
        data: Bytes,
        access_tier: Option<AccessTier>,
    ) -> crate::dfs::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let start_time = Instant::now_coarse();
        let data_len = data.len();
        let mut retry_cnt = 0;
        let data_mb = data_len as u32 / (1024 * 1024);
        let timeout = self.opts.dispatch_timeout.0 + self.opts.write_timeout_per_mb.0 * data_mb;
        loop {
            let blob_client = self.blob_client(&key);
            let mut builder = blob_client.put_block_blob(data.clone());
            if let Some(access_tier) = access_tier {
                builder = builder.access_tier(access_tier);
            }
            let result = self
                .timeout_or_io_err(timeout, async { builder.await })
                .await;
            match result {
                Ok(_) => {
                    KVENGINE_DFS_THROUGHPUT_VEC
                        .with_label_values(&["write"])
                        .inc_by(data_len as u64);
                    KVENGINE_DFS_LATENCY_VEC
                        .with_label_values(&["write"])
                        .observe(start_time.saturating_elapsed().as_millis() as f64);
                    return Ok(());
                }
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "write", &key, &err, Some("write"))
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure put error: {}", err)));
                }
            }
        }
    }

    async fn set_deleted_tag(&self, key: &str, deleted: bool) -> crate::dfs::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let blob_client = self.blob_client(key);
        let mut retry_cnt = 0;
        loop {
            let mut metadata = match self
                .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                    blob_client.get_metadata().await
                })
                .await
            {
                Ok(resp) => resp.metadata,
                Err(err) if is_status_code(&err, StatusCode::NOT_FOUND) => Metadata::new(),
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "get metadata", key, &err, None)
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure get metadata error: {}", err)));
                }
            };
            if deleted {
                metadata.insert(METADATA_DELETED_KEY.to_string(), "true".to_string());
            } else {
                metadata.as_mut().remove(METADATA_DELETED_KEY);
            }
            let result = self
                .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                    blob_client.set_metadata().metadata(metadata).await
                })
                .await;
            match result {
                Ok(_) => return Ok(()),
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "set metadata", key, &err, None)
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure set metadata error: {}", err)));
                }
            }
        }
    }

    async fn get_metadata_deleted(&self, key: &str) -> crate::dfs::Result<bool> {
        let blob_client = self.blob_client(key);
        let mut retry_cnt = 0;
        loop {
            let result = self
                .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                    blob_client.get_metadata().await
                })
                .await;
            match result {
                Ok(resp) => {
                    return Ok(resp
                        .metadata
                        .get(METADATA_DELETED_KEY)
                        .map(|value| value.as_ref() == b"true")
                        .unwrap_or(false));
                }
                Err(err) if is_status_code(&err, StatusCode::NOT_FOUND) => return Ok(false),
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "get metadata", key, &err, None)
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure get metadata error: {}", err)));
                }
            }
        }
    }

    fn storage_class_str(storage_class: StorageClass) -> &'static str {
        match storage_class {
            StorageClass::Standard => STORAGE_CLASS_STANDARD,
            StorageClass::InfrequentAccess => STORAGE_CLASS_STANDARD_IA,
            StorageClass::GlacierInstantRetrieval => STORAGE_CLASS_GLACIER_IR,
            StorageClass::IntelligentTiering => STORAGE_CLASS_INTELLIGENT_TIERING,
            StorageClass::Default => STORAGE_CLASS_DEFAULT,
        }
    }

    fn storage_class_from_tier(tier: Option<AccessTier>) -> StorageClass {
        match tier {
            Some(AccessTier::Hot) => StorageClass::Standard,
            Some(AccessTier::Cool) => StorageClass::InfrequentAccess,
            Some(AccessTier::Archive) => StorageClass::GlacierInstantRetrieval,
            None => StorageClass::Default,
        }
    }

    fn access_tier_from_storage_class(storage_class: StorageClass) -> Option<AccessTier> {
        match storage_class {
            StorageClass::InfrequentAccess => Some(AccessTier::Cool),
            StorageClass::GlacierInstantRetrieval => Some(AccessTier::Archive),
            StorageClass::Standard | StorageClass::IntelligentTiering | StorageClass::Default => {
                Some(AccessTier::Hot)
            }
        }
    }
}

impl Drop for AzureFsCore {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            std::thread::spawn(|| drop(runtime));
        }
    }
}

impl Debug for AzureFs {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureFs")
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl ObjectStorage for AzureFs {
    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> Result<(), String> {
        let put_object = |key: String, data: Bytes| {
            let full_key = format!("{}/{}", self.prefix, key);
            let fs = self.clone();
            async move {
                fs.put_object(full_key, data, key.clone())
                    .await
                    .map_err(|err| format!("put {} failed {:?}", &key, err))
            }
        };

        let runtime = self.get_runtime();
        let len = objects.len();

        if len == 1 {
            let (key, data) = objects.into_iter().next().unwrap();
            return runtime.block_on(put_object(key, data));
        }

        let mut handles = Vec::with_capacity(len);
        for (key, data) in objects {
            handles.push(runtime.spawn(put_object(key, data)));
        }

        let errs: Vec<_> = runtime
            .block_on(futures::future::join_all(handles))
            .into_iter()
            .filter_map(|r| r.unwrap().err())
            .collect();
        if !errs.is_empty() {
            return Err(format!("{:?}", errs));
        }
        Ok(())
    }

    fn get_objects(
        &self,
        keys: Vec<(String, GetObjectOptions)>,
        cache: Option<&ObjectCacheWithHook>,
    ) -> Result<Vec<(String, Bytes)>, String> {
        let get_object =
            |key: String, opts: GetObjectOptions, cache: Option<&ObjectCacheWithHook>| {
                let full_key = format!("{}/{}", self.prefix, key);
                let fs = self.clone();
                let cache = cache.cloned();
                async move {
                    match fs
                        .get_object_with_cache(full_key, key.clone(), opts, cache.as_ref())
                        .await
                    {
                        Ok(data) => Ok((key, data)),
                        Err(err) => Err(format!("get {} failed {:?}", &key, err)),
                    }
                }
            };

        let runtime = self.get_runtime();
        if keys.len() == 1 {
            let mut keys = keys;
            let (key, opts) = keys.pop().unwrap();
            let res = runtime.block_on(get_object(key, opts, cache))?;
            return Ok(vec![res]);
        }

        let mut join_set = tokio::task::JoinSet::new();
        for (key, opts) in keys {
            join_set.spawn_on(get_object(key, opts, cache), runtime.handle());
        }

        runtime.block_on(async move {
            let mut objects: Vec<(String, Bytes)> = vec![];
            while let Some(res) = join_set.join_next().await {
                let res = res.map_err(|e| e.to_string())??;
                objects.push(res);
            }
            Ok(objects)
        })
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, Option<String>), String> {
        let runtime = self.get_runtime();
        runtime
            .block_on(self.list(start_after, prefix, max_keys))
            .map(|v| (v.0, v.2))
            .map_err(|err| format!("list failed {:?}", err))
    }
}

#[async_trait]
impl Dfs for AzureFs {
    async fn read_file(&self, file_id: u64, opts: Options) -> crate::dfs::Result<Bytes> {
        let filename = if let Some(end_off) = opts.end_off {
            format!("{}-{}-{}.seg", file_id, opts.start_off, end_off)
        } else {
            format!("{}.{}", file_id, opts.file_type.suffix())
        };
        self.get_object(
            self.file_key(file_id, opts.file_type),
            filename,
            GetObjectOptions {
                start_off: Some(opts.start_off),
                end_off: opts.end_off,
            },
        )
        .await
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> crate::dfs::Result<()> {
        self.put_object_with_storage_class(
            self.file_key(file_id, opts.file_type),
            data,
            format!("{}.{}", file_id, opts.file_type.suffix()),
            StorageClass::Default,
        )
        .await
    }

    async fn remove(&self, file_id: u64, _file_len: Option<u64>, opts: Options) {
        let file_key = self.file_key(file_id, opts.file_type);
        if let Err(err) = self.set_deleted_tag(&file_key, true).await {
            error!("failed to mark azure object removed: {:?}", err);
        }
    }

    async fn permanently_remove(&self, file_id: u64, opts: Options) -> crate::dfs::Result<()> {
        self.delete_object(self.file_key(file_id, opts.file_type), file_id.to_string())
            .await
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> crate::dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        let prefix = format!("{}/{}", self.prefix, prefix.unwrap_or_default());
        let start_after = format!("{}{}", prefix, start_after);
        let mut retry_cnt = 0;
        let response = loop {
            let mut builder = self
                .container_client
                .list_blobs()
                .prefix(Prefix::new(prefix.clone()));
            if let Some(max_keys) = max_keys {
                if let Some(max_results) = NonZeroU32::new(max_keys) {
                    builder = builder.max_results(MaxResults::new(max_results));
                }
            }
            if !start_after.is_empty() {
                builder = builder.marker(NextMarker::new(start_after.clone()));
            }
            let mut stream = builder.into_stream();
            let result = self
                .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                    stream.next().await.transpose()
                })
                .await;
            match result {
                Ok(Some(resp)) => break resp,
                Ok(None) => return Ok((vec![], false, None)),
                Err(err) if is_status_code(&err, StatusCode::NOT_FOUND) => {
                    return Ok((vec![], false, None));
                }
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "list", &prefix, &err, None)
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure list error: {}", err)));
                }
            }
        };

        let contents = response
            .blobs
            .blobs()
            .map(|blob| ListObjectContent {
                key: blob.name.clone(),
                last_modified: azure_core::date::to_rfc3339(&blob.properties.last_modified),
                storage_class: AzureFsCore::storage_class_str(
                    AzureFsCore::storage_class_from_tier(blob.properties.access_tier),
                )
                .to_string(),
                size: blob.properties.content_length,
            })
            .collect::<Vec<_>>();

        let next_start_after = response.next_marker.as_ref().map(|marker| {
            let marker = marker.as_str();
            marker.strip_prefix(&prefix).unwrap_or(marker).to_string()
        });
        let has_more = next_start_after.is_some();
        Ok((contents, has_more, next_start_after))
    }

    async fn get_object(
        &self,
        key: String,
        _file_name: String,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Bytes> {
        self.get_object_bytes(key, opts).await
    }

    async fn get_object_with_cache(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        cache_with_hook: Option<&ObjectCacheWithHook>,
    ) -> crate::dfs::Result<Bytes> {
        if let Some(cache_with_hook) = cache_with_hook {
            let ObjectCacheWithHook { cache, hook } = cache_with_hook;
            let with = async {
                let data = self.get_object(key.clone(), file_name, opts).await?;
                hook.invoke(data).map_err(Error::Hook)
            };
            return cache.get_or_insert_async(&key, with).await;
        }
        self.get_object(key, file_name, opts).await
    }

    async fn get_object_to_path(
        &self,
        key: String,
        _file_name: String,
        opts: GetObjectOptions,
        path: &Path,
    ) -> crate::dfs::Result<u64> {
        let data = self.get_object_bytes(key, opts).await?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .truncate(true)
            .open(path)?;
        file.write_all(&data)?;
        Ok(data.len() as u64)
    }

    async fn put_object(
        &self,
        key: String,
        data: Bytes,
        _file_name: String,
    ) -> crate::dfs::Result<()> {
        self.put_object_with_tier(key, data, None).await
    }

    async fn put_object_with_storage_class(
        &self,
        key: String,
        data: Bytes,
        _file_name: String,
        storage_class: StorageClass,
    ) -> crate::dfs::Result<()> {
        let access_tier = AzureFsCore::access_tier_from_storage_class(storage_class);
        self.put_object_with_tier(key, data, access_tier).await
    }

    async fn exist(&self, key: String, _file_name: String) -> crate::dfs::Result<bool> {
        match self.object_size_inner(&key).await {
            Ok(_) => Ok(true),
            Err(Error::NoSuchKey(_)) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn retain_file(&self, file_key: &str) -> crate::dfs::Result<()> {
        self.set_deleted_tag(file_key, false).await
    }

    async fn delete_object(&self, key: String, _file_name: String) -> crate::dfs::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let mut retry_cnt = 0;
        loop {
            let result = self
                .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                    self.blob_client(&key).delete().await
                })
                .await;
            match result {
                Ok(_) => return Ok(()),
                Err(err) if is_status_code(&err, StatusCode::NOT_FOUND) => return Ok(()),
                Err(err) => {
                    if self
                        .retry_backoff(&mut retry_cnt, "delete", &key, &err, Some("delete"))
                        .await
                    {
                        continue;
                    }
                    return Err(Error::Other(format!("azure delete error: {}", err)));
                }
            }
        }
    }

    async fn object_size(&self, key: String, _file_name: String) -> crate::dfs::Result<u64> {
        self.object_size_inner(&key).await
    }

    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> crate::dfs::Result<Vec<String>> {
        let delimiter = delimiter.unwrap_or("/");
        let prefix = format!("{}/{}", self.prefix, prefix);
        let mut retry_cnt = 0;
        loop {
            let mut folders = Vec::new();
            let builder = self
                .container_client
                .list_blobs()
                .prefix(Prefix::new(prefix.clone()))
                .delimiter(Delimiter::new(delimiter.to_string()));
            let mut stream = builder.into_stream();
            let mut err = None;
            loop {
                let response = match self
                    .timeout_or_io_err(self.opts.dispatch_timeout.0, async {
                        stream.next().await.transpose()
                    })
                    .await
                {
                    Ok(Some(resp)) => resp,
                    Ok(None) => break,
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                };
                folders.extend(response.blobs.prefixes().map(|p| p.name.clone()));
            }
            if let Some(err) = err {
                if is_status_code(&err, StatusCode::NOT_FOUND) {
                    return Ok(vec![]);
                }
                if self
                    .retry_backoff(&mut retry_cnt, "list folders", &prefix, &err, None)
                    .await
                {
                    continue;
                }
                return Err(Error::Other(format!("azure list error: {}", err)));
            }
            return Ok(folders);
        }
    }

    async fn is_removed(&self, file_key: &str) -> crate::dfs::Result<bool> {
        self.get_metadata_deleted(file_key).await
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
        ObjectStorage::list_objects(self, start_after, prefix, max_keys)
    }

    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        ObjectStorage::put_objects(self, objects)
    }

    fn get_runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }

    fn get_prefix(&self) -> String {
        self.prefix.clone()
    }
}

fn is_status_code(err: &(dyn std::error::Error + 'static), status: StatusCode) -> bool {
    let Some(azure_err) = err.downcast_ref::<AzureError>() else {
        return false;
    };
    if let Some(http_err) = azure_err.as_http_error() {
        return http_err.status() == status.as_u16();
    }
    match azure_err.kind() {
        ErrorKind::HttpResponse {
            status: err_status, ..
        } => *err_status == status.as_u16(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use bytes::Bytes;
    use engine_traits::{GetObjectOptions, ObjectCache, ObjectCacheWithHook};
    use rand::Rng;

    use super::DEVELOPMENT_STORAGE_CONNECTION_STRING;
    use crate::dfs::{
        DFSBackend, FileType, Options, StorageClass,
        config::{AzureConfig, Config},
        new_dfs_from_config,
    };

    fn azurite_config() -> Config {
        let mut rng = rand::thread_rng();
        let suffix = rng.gen::<u64>();
        Config {
            backend: DFSBackend::Azure,
            prefix: format!("azurite-{}", suffix),
            azure: AzureConfig {
                connection_string: DEVELOPMENT_STORAGE_CONNECTION_STRING.to_string(),
                container: format!("azurite-{}", suffix),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn test_azurite() {
        test_util::init_log_for_test();
        if std::env::var("TIKV_AZURITE_TEST").ok().as_deref() != Some("1") {
            eprintln!("skip azurite test; set TIKV_AZURITE_TEST=1 to enable");
            return;
        }
        std::env::set_var("TIKV_DISABLE_SYSTEM_PROXY", "1");

        let dfs = new_dfs_from_config(azurite_config());
        let runtime = dfs.get_runtime();

        let file_data = Bytes::from_static(b"azurite-file");
        runtime
            .block_on(dfs.create(1, file_data.clone(), Options::default()))
            .unwrap();
        let read_data = runtime
            .block_on(dfs.read_file(1, Options::default()))
            .unwrap();
        assert_eq!(read_data, file_data);

        let delete_data = Bytes::from_static(b"azurite-delete");
        runtime
            .block_on(dfs.create(2, delete_data, Options::default()))
            .unwrap();
        runtime
            .block_on(dfs.permanently_remove(2, Options::default()))
            .unwrap();

        let object_key = format!("{}/objects/test", dfs.get_prefix());
        let object_data = Bytes::from_static(b"azurite-object");
        runtime
            .block_on(dfs.put_object_with_storage_class(
                object_key.clone(),
                object_data.clone(),
                "test".to_string(),
                StorageClass::Standard,
            ))
            .unwrap();

        let plain_key = format!("{}/objects/plain", dfs.get_prefix());
        let plain_data = Bytes::from_static(b"azurite-plain");
        runtime
            .block_on(dfs.put_object(plain_key.clone(), plain_data.clone(), "plain".to_string()))
            .unwrap();
        let plain_fetched = runtime
            .block_on(dfs.get_object(
                plain_key.clone(),
                "plain".to_string(),
                GetObjectOptions::default(),
            ))
            .unwrap();
        assert_eq!(plain_fetched, plain_data);

        let exists = runtime
            .block_on(dfs.exist(object_key.clone(), "test".to_string()))
            .unwrap();
        assert!(exists);
        let size = runtime
            .block_on(dfs.object_size(object_key.clone(), "test".to_string()))
            .unwrap();
        assert_eq!(size as usize, object_data.len());

        let fetched = runtime
            .block_on(dfs.get_object(
                object_key.clone(),
                "test".to_string(),
                GetObjectOptions::default(),
            ))
            .unwrap();
        assert_eq!(fetched, object_data);

        let range_key = format!("{}/objects/range", dfs.get_prefix());
        let range_data = Bytes::from_static(b"0123456789abcdef");
        runtime
            .block_on(dfs.put_object(range_key.clone(), range_data.clone(), "range".to_string()))
            .unwrap();
        let range_fetched = runtime
            .block_on(dfs.get_object(
                range_key,
                "range".to_string(),
                GetObjectOptions {
                    start_off: Some(2),
                    end_off: Some(6),
                },
            ))
            .unwrap();
        assert_eq!(range_fetched, Bytes::from_static(b"2345"));

        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_calls_clone = Arc::clone(&hook_calls);
        let cache = ObjectCache::new(1024 * 1024, 256);
        let cache = ObjectCacheWithHook::from(cache).with_hook(Arc::new(move |data| {
            hook_calls_clone.fetch_add(1, Ordering::SeqCst);
            Ok(data)
        }));
        let cached = runtime
            .block_on(dfs.get_object_with_cache(
                object_key.clone(),
                "test".to_string(),
                GetObjectOptions::default(),
                Some(&cache),
            ))
            .unwrap();
        assert_eq!(cached, object_data);
        let cached_again = runtime
            .block_on(dfs.get_object_with_cache(
                object_key.clone(),
                "test".to_string(),
                GetObjectOptions::default(),
                Some(&cache),
            ))
            .unwrap();
        assert_eq!(cached_again, object_data);
        assert_eq!(hook_calls.load(Ordering::SeqCst), 1);

        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("downloaded");
        let saved = runtime
            .block_on(dfs.get_object_to_path(
                object_key.clone(),
                "test".to_string(),
                GetObjectOptions::default(),
                &path,
            ))
            .unwrap();
        assert_eq!(saved as usize, object_data.len());
        assert_eq!(std::fs::read(&path).unwrap(), object_data);

        dfs.put_objects(vec![
            (
                "folders/alpha/item".to_string(),
                Bytes::from_static(b"alpha"),
            ),
            ("folders/beta/item".to_string(), Bytes::from_static(b"beta")),
        ])
        .unwrap();

        let folders = runtime
            .block_on(dfs.list_folders("folders/", None))
            .unwrap();
        assert!(
            folders
                .iter()
                .any(|folder| folder.contains("folders/alpha"))
        );
        assert!(folders.iter().any(|folder| folder.contains("folders/beta")));

        let (objects, ..) = runtime
            .block_on(dfs.list("", Some("objects/"), None))
            .unwrap();
        assert!(objects.iter().any(|o| o.key.ends_with("objects/test")));

        let (listed, _) = dfs.list_objects("", Some("objects/"), None).unwrap();
        assert!(listed.iter().any(|o| o.key.ends_with("objects/test")));

        let file_key = dfs.file_key(1, FileType::Sst);
        runtime.block_on(async {
            dfs.remove(1, None, Options::default()).await;
        });
        let removed = runtime.block_on(dfs.is_removed(&file_key)).unwrap();
        assert!(removed);
        runtime.block_on(dfs.retain_file(&file_key)).unwrap();
        let removed = runtime.block_on(dfs.is_removed(&file_key)).unwrap();
        assert!(!removed);

        runtime
            .block_on(dfs.delete_object(object_key, "test".to_string()))
            .unwrap();
    }
}
