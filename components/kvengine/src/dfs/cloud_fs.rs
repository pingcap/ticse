// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    fmt::{Debug, Formatter},
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use bstr::ByteSlice;
use bytes::{BufMut, Bytes, BytesMut};
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use fail::fail_point;
use farmhash::fingerprint64;
use futures::{stream::Stream, StreamExt};
use http::StatusCode;
use regex::Regex;
use rusoto_core::{
    param::{Params, ServiceParams},
    request::{BufferedHttpResponse, HttpResponse},
    signature::SignedRequest,
    HttpClient, HttpDispatchError, Region, RusotoError,
};
use tikv_util::{sys::thread::ThreadBuildWrapper, time::Instant};
use tokio::runtime::Runtime;

use crate::dfs::{
    self,
    azure::AzBlobClient,
    cloud_client::{
        CloudClient, CopyObjectOptions, Error as CloudError, GetObjectResponse, PutObjectOptions,
        Tag,
    },
    config::Config,
    Dfs, FileType, MetricsFileType, Options, ReservableWriter, KVENGINE_DFS_LATENCY,
    KVENGINE_DFS_LATENCY_WITH_RETRY, KVENGINE_DFS_REQUEST_COUNTER, KVENGINE_DFS_RETRY_COUNTER,
    KVENGINE_DFS_THROUGHPUT,
};

const MAX_RETRY_COUNT: u32 = 9;
const RETRY_SLEEP_MS: u64 = 500;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(300);
const READ_BODY_TIMEOUT: Duration = Duration::from_secs(60);

pub const STORAGE_CLASS_DEFAULT: &str = STORAGE_CLASS_INTELLIGENT_TIERING;
pub const STORAGE_CLASS_INTELLIGENT_TIERING: &str = "INTELLIGENT_TIERING";
pub const STORAGE_CLASS_STANDARD: &str = "STANDARD";
pub const STORAGE_CLASS_STANDARD_IA: &str = "STANDARD_IA";
pub const STORAGE_CLASS_GLACIER_IR: &str = "GLACIER_IR";

const AWS_DOMAIN_STRING: &str = "amazonaws";

const SMALL_FILE_THRESHOLD_BYTES: u64 = 1024 * 1024; // 1MB

#[derive(Clone)]
pub struct CloudFs {
    core: Arc<CloudFsCore>,
}

impl CloudFs {
    pub fn new(
        prefix: String,
        cloud_client: Arc<dyn CloudClient>,
    ) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("cloud-client")
            .with_sys_hooks()
            .build()
            .unwrap();
        let core = Arc::new(CloudFsCore::new(prefix, cloud_client, Arc::new(runtime)));
        Self { core }
    }

    /// Set whether to move removed files to STANDARD_IA storage class.
    /// If false, removed files will keep their current storage class.
    pub fn set_removed_files_to_ia(&self, removed_files_to_ia: bool) {
        self.core
            .removed_files_to_ia
            .store(removed_files_to_ia, Ordering::Relaxed);
    }
}

impl Deref for CloudFs {
    type Target = CloudFsCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct CloudFsCore {
    prefix: String,
    cloud_client: Arc<dyn CloudClient>,
    runtime: Arc<tokio::runtime::Runtime>,
    // Whether to move removed files to STANDARD_IA storage class.
    // If false, removed files will keep their current storage class.
    removed_files_to_ia: AtomicBool,
}

impl CloudFsCore {
    pub fn new(
        prefix: String,
        cloud_client: Arc<dyn CloudClient>,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Self {
        Self {
            prefix,
            cloud_client,
            runtime,
            removed_files_to_ia: AtomicBool::new(false),
        }
    }

    pub fn rel_file_key(&self, file_id: u64, file_type: FileType) -> String {
        let idx = (fingerprint64(file_id.to_le_bytes().as_slice())) as u8;
        match file_type {
            FileType::Sst => {
                format!("{:02x}/{:016x}.sst", idx, file_id)
            }
            FileType::Blob => {
                format!("blob/{:02x}/{:016x}.blob", idx, file_id)
            }
            FileType::TxnChunk => {
                format!("txn/{:02x}/{:016x}.txn", idx, file_id)
            }
            FileType::Schema => {
                format!("schema/{:02x}/{:016x}.schema", idx, file_id)
            }
            FileType::Columnar => {
                format!("col/{:02x}/{:016x}.col", idx, file_id)
            }
            FileType::VectorIndex => {
                format!("vec/{:02x}/{:016x}.vec", idx, file_id)
            }
            FileType::EncryptionDict => {
                format!("encryption/{:02x}/{:016x}.dict", idx, file_id)
            }
        }
    }

    pub fn file_key(&self, file_id: u64, file_type: FileType) -> String {
        let idx = (fingerprint64(file_id.to_le_bytes().as_slice())) as u8;
        match file_type {
            FileType::Sst => {
                format!("{}/{:02x}/{:016x}.sst", self.prefix, idx, file_id)
            }
            FileType::Blob => {
                format!("{}/blob/{:02x}/{:016x}.blob", self.prefix, idx, file_id)
            }
            FileType::TxnChunk => {
                format!("{}/txn/{:02x}/{:016x}.txn", self.prefix, idx, file_id)
            }
            FileType::Schema => {
                format!("{}/schema/{:02x}/{:016x}.schema", self.prefix, idx, file_id)
            }
            FileType::Columnar => {
                format!("{}/col/{:02x}/{:016x}.col", self.prefix, idx, file_id)
            }
            FileType::VectorIndex => {
                format!("{}/vec/{:02x}/{:016x}.vec", self.prefix, idx, file_id)
            }
            FileType::EncryptionDict => {
                format!(
                    "{}/encryption/{:02x}/{:016x}.dict",
                    self.prefix, idx, file_id
                )
            }
        }
    }

    pub fn get_prefix(&self) -> String {
        self.prefix.clone()
    }
}

impl CloudFs {
    // parse the sst file's suffix with format {idx}/{file_id}.sst
    pub fn parse_sst_file_suffix(key: &str) -> String {
        let end_idx = key.len();
        let start_idx = end_idx - 4 - 16 - 1 - 2;
        let suffix = &key[start_idx..end_idx];
        suffix.to_string()
    }

    // Try to parse the sst file id from file key.
    // Note: do NOT use in performance critical path as regex is used.
    pub fn try_parse_all_file_id(key: &str) -> Option<(u64, FileType)> {
        Self::try_parse_sst_file_id(key).or_else(|| Self::try_parse_other_file_id(key))
    }

    // Expected file key format: "/{prefix}/{idx}/{file_id}.sst".
    pub fn try_parse_sst_file_id(key: &str) -> Option<(u64, FileType)> {
        if !key.ends_with(".sst") {
            return None;
        }

        lazy_static::lazy_static! {
            static ref RE: Regex = Regex::new(r"/[0-9a-f]{2}/([0-9a-f]{16})\.sst$").unwrap();
        }
        let caps = RE.captures(key)?;
        Some((u64::from_str_radix(&caps[1], 16).unwrap(), FileType::Sst))
    }

    // Expected file key format:
    // "/{prefix}/{file_type}/{idx}/{file_id}.{file_type}".
    pub fn try_parse_other_file_id(key: &str) -> Option<(u64, FileType)> {
        lazy_static::lazy_static! {
            static ref RE: Regex = Regex::new(r"/(?<subdir>[a-z]+)/[0-9a-f]{2}/(?<fileid>[0-9a-f]{16})\.(?<filetype>[a-z]+)$").unwrap();
        }
        let caps = RE.captures(key)?;

        if caps["filetype"] != caps["subdir"] {
            return None;
        }
        let file_type = FileType::try_from(&caps["filetype"]).ok()?;
        let file_id = u64::from_str_radix(&caps["fileid"], 16).ok()?;
        Some((file_id, file_type))
    }

    fn is_err_not_found<T>(&self, rustoto_err: &RusotoError<T>) -> bool {
        match rustoto_err {
            RusotoError::Unknown(resp) => resp.status == StatusCode::NOT_FOUND,
            _ => false,
        }
    }

    async fn sleep_for_retry(&self, retry_cnt: &mut u32, file_name: &str) -> bool {
        if *retry_cnt < MAX_RETRY_COUNT {
            *retry_cnt += 1;
            let retry_sleep = 2u64.pow(*retry_cnt) * RETRY_SLEEP_MS;
            tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
            true
        } else {
            error!(
                "read file {}, reach max retry count {}",
                file_name, MAX_RETRY_COUNT
            );
            false
        }
    }

    pub async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> dfs::Result<(
        Vec<ListObjectContent>,
        bool,           // has_more. Deprecated, use `next_start_after`
        Option<String>, // next_start_after
    )> {
        let prefix = format!("{}/{}", self.prefix.clone(), prefix.unwrap_or_default());
        let start_after = format!("{}{}", prefix, start_after);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let res = self
                .cloud_client
                .list_objects(&start_after, &prefix, max_keys)
                .await;
            match res {
                Ok(r) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .list
                        .unknown
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .list
                        .unknown
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();

                    return Ok((r.0, r.1.is_some(), r.1));
                }
                Err(err) => {
                    if err.is_retryable() && retry_cnt < MAX_RETRY_COUNT {
                        KVENGINE_DFS_RETRY_COUNTER.list.unknown.inc();
                        retry_cnt += 1;
                        let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                        tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                        continue;
                    }
                    error!(
                        "failed to list files start after {}, reach max retry count {}, err {:?}",
                        start_after, MAX_RETRY_COUNT, err,
                    );
                    return Err(err.into());
                }
            }
        }
    }

    pub async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> dfs::Result<Vec<String>> {
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        let delimiter = delimiter.unwrap_or("/");
        loop {
            let start_time = Instant::now_coarse();

            let res = self.cloud_client.list_folders(prefix, delimiter).await;
            match res {
                Ok(r) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .list
                        .unknown
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .list
                        .unknown
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER.list.unknown.inc();
                    return Ok(r);
                }
                Err(err) => {
                    if err.is_retryable() && retry_cnt < MAX_RETRY_COUNT {
                        KVENGINE_DFS_RETRY_COUNTER.list.unknown.inc();
                        retry_cnt += 1;
                        let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                        tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                        continue;
                    }
                    error!(
                        "failed to list folders prefix {}, reach max retry count {}, err {:?}",
                        prefix, MAX_RETRY_COUNT, err,
                    );
                    return Err(err.into());
                }
            }
        }
    }

    pub async fn is_removed(&self, file_key: &str) -> dfs::Result<bool> {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(file_key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let result = self.cloud_client.get_tags(file_key).await;
            match result {
                Ok(tags) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .get_tagging
                        .get(MetricsFileType::from(file_type))
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .get_tagging
                        .get(MetricsFileType::from(file_type))
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .get_tagging
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    return Ok(tags.iter().any(|t| t.is_deleted()));
                }
                Err(err) => {
                    if err.is_retryable() && retry_cnt < MAX_RETRY_COUNT {
                        KVENGINE_DFS_RETRY_COUNTER
                            .get_tagging
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        retry_cnt += 1;
                        let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                        warn!(
                            "Get file {} tagging fail {:?}, retry_cnt {}, retry after {}ms",
                            file_key, err, retry_cnt, retry_sleep
                        );
                        tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                        continue;
                    }
                    return Err(err.into());
                }
            }
        }
    }

    pub async fn exist(&self, key: &str, file_name: &str) -> dfs::Result<bool> {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            match self.cloud_client.exist(key).await {
                Ok(r) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .head
                        .get(MetricsFileType::from(file_type))
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .head
                        .get(MetricsFileType::from(file_type))
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .head
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    return Ok(r);
                }
                Err(err) => {
                    if err.is_retryable() && self.sleep_for_retry(&mut retry_cnt, file_name).await {
                        KVENGINE_DFS_RETRY_COUNTER
                            .head
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        warn!("retry head file {}, error {:?}", file_name, &err);
                        continue;
                    }
                    return Err(err.into());
                }
            }
        }
    }

    pub async fn get_object(
        &self,
        key: &str,
        file_name: &str,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Bytes> {
        let (writer, _) = self
            .get_object_to_writer(key, file_name, opts, &|| Ok(BytesMut::new().writer()))
            .await?;
        Ok(writer.into_inner().freeze())
    }

    pub async fn get_object_with_cache(
        &self,
        key: &str,
        file_name: &str,
        opts: GetObjectOptions,
        cache_with_hook: Option<&ObjectCacheWithHook>,
    ) -> crate::dfs::Result<Bytes> {
        match cache_with_hook {
            Some(cache_with_hook) => {
                let ObjectCacheWithHook { cache, hook } = cache_with_hook;
                let with = async {
                    match self.get_object(key, file_name, opts).await {
                        Ok(data) => hook.invoke(data).map_err(|e| dfs::Error::Hook(e)),
                        Err(err) => Err(err),
                    }
                };
                cache.get_or_insert_async(key, with).await
            }
            None => self.get_object(key, file_name, opts).await,
        }
    }

    pub async fn get_object_to_writer<W, F>(
        &self,
        key: &str,
        file_name: &str,
        opts: GetObjectOptions,
        build_writer: F,
    ) -> dfs::Result<(W, u64)>
    where
        W: ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(key);
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let mut result = self.cloud_client.get_object(key, opts).await;
            if result.is_ok() {
                let GetObjectResponse { mut data, data_len } = result.unwrap();
                let res = read_body_to_writer(data, data_len, &build_writer).await;
                match res {
                    Ok((writer, object_len)) => {
                        info!(
                            "read file {}, size {}, takes {:?}, retry {}",
                            &file_name,
                            object_len,
                            start_time.saturating_elapsed(),
                            retry_cnt
                        );
                        let duration = start_time.saturating_elapsed();
                        KVENGINE_DFS_THROUGHPUT
                            .s3
                            .get
                            .get(MetricsFileType::from(file_type))
                            .inc_by(object_len);
                        KVENGINE_DFS_LATENCY
                            .get
                            .get(MetricsFileType::from(file_type))
                            .observe(duration.as_secs_f64());
                        let duration_with_retry = start_time_with_retry.saturating_elapsed();
                        KVENGINE_DFS_LATENCY_WITH_RETRY
                            .get
                            .get(MetricsFileType::from(file_type))
                            .observe(duration_with_retry.as_secs_f64());
                        KVENGINE_DFS_REQUEST_COUNTER
                            .get
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        return Ok((writer, object_len));
                    }
                    Err(err) => result = Err(err),
                }
            }

            let err = result.unwrap_err();
            if err.is_retryable() && self.sleep_for_retry(&mut retry_cnt, &file_name).await {
                KVENGINE_DFS_RETRY_COUNTER
                    .get
                    .get(MetricsFileType::from(file_type))
                    .inc();
                warn!("retry read file {}, error {:?}", &file_name, &err);
                continue;
            }
            return Err(err.into());
        }
    }

    pub async fn put_object(
        &self,
        key: &str,
        data: Bytes,
        file_name: &str,
    ) -> crate::dfs::Result<()> {
        self.put_object_with_options(key, data, file_name, vec![], None)
            .await
    }

    pub async fn put_object_with_options(
        &self,
        key: &str,
        data: Bytes,
        file_name: &str,
        tags: Vec<Tag>,
        storage_class: Option<&str>,
    ) -> dfs::Result<()> {
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now();
        let data_len = data.len();
        let file_type = self.get_file_type_from_key(key);
        loop {
            let start_time = Instant::now();
            let opts = PutObjectOptions {
                storage_class: storage_class.map(|s| s.to_string()),
                tags: tags.clone(),
            };

            match self.cloud_client.put_object(key, data.clone(), opts).await {
                Ok(_) => {
                    info!(
                        "create file {}, size {}, takes {:?}, retry {}",
                        file_name,
                        data_len,
                        start_time.saturating_elapsed(),
                        retry_cnt
                    );
                    KVENGINE_DFS_THROUGHPUT
                        .s3
                        .put
                        .get(MetricsFileType::from(file_type))
                        .inc_by(data_len as u64);
                    KVENGINE_DFS_LATENCY
                        .put
                        .get(MetricsFileType::from(file_type))
                        .observe(start_time.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .put
                        .get(MetricsFileType::from(file_type))
                        .observe(start_time_with_retry.saturating_elapsed().as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .put
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    return Ok(());
                }
                Err(e) => {
                    if e.is_retryable() {
                        KVENGINE_DFS_RETRY_COUNTER
                            .put
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        retry_cnt += 1;
                        let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                        tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                        warn!("retry create file {}, error {:?}", file_name, e);
                        continue;
                    } else {
                        error!(
                            "create file {}, takes {:?}, reach max retry count {}",
                            file_name,
                            start_time_with_retry.saturating_elapsed(),
                            MAX_RETRY_COUNT
                        );
                    }
                    return Err(e.into());
                }
            }
        }
    }

    // Ref: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html
    pub async fn delete_object(&self, key: &str, file_name: &str) -> dfs::Result<()> {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let result = self.cloud_client.delete_object(key).await;
            match result {
                Ok(()) => {
                    info!(
                        "delete file {}, takes {:?}, retry {}",
                        file_name,
                        start_time.saturating_elapsed(),
                        retry_cnt
                    );

                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .delete
                        .get(MetricsFileType::from(file_type))
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .delete
                        .get(MetricsFileType::from(file_type))
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .delete
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    return Ok(());
                }
                Err(err) => {
                    if err.is_retryable() {
                        if retry_cnt < MAX_RETRY_COUNT {
                            KVENGINE_DFS_RETRY_COUNTER
                                .delete
                                .get(MetricsFileType::from(file_type))
                                .inc();
                            retry_cnt += 1;
                            let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                            tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                            warn!(
                                "retry delete file {}, error {:?}, retry cnt {}, retry after {}ms",
                                file_name, &err, retry_cnt, retry_sleep
                            );
                            continue;
                        }
                        error!(
                            "delete file {}, takes {:?}, reach max retry count {}",
                            file_name,
                            start_time.saturating_elapsed(),
                            MAX_RETRY_COUNT
                        );
                    }
                    return Err(err.into());
                }
            }
        }
    }

    /// Copy object from `source_file_id` to `target_file_id`.
    ///
    /// `source_file_id` and `target_file_id` can be the same. And it's the only
    /// way to update the object creation timestamp, which is used for
    /// expiration rules of lifecycle.
    ///
    /// `target_tags`: replace tags if some, otherwise copy from source.
    ///
    /// `target_storage_class`: copy to another storage class if some. Note than
    /// only AWS S3 support storage class.
    pub async fn copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        tags: Vec<Tag>,
        target_storage_class: Option<&str>,
    ) -> dfs::Result<()> {
        let start_time_with_retry = Instant::now();
        let file_type = self.get_file_type_from_key(target_key);
        let mut retry_cnt = 0;
        let opts = CopyObjectOptions {
            storage_class: target_storage_class.map(|c| c.to_string()),
            tags,
        };
        loop {
            let start_time = Instant::now_coarse();
            if let Err(err) = self
                .cloud_client
                .copy_object(source_key, target_key, opts.clone())
                .await
            {
                if retry_cnt < MAX_RETRY_COUNT {
                    KVENGINE_DFS_RETRY_COUNTER
                        .copy
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    retry_cnt += 1;
                    let retry_sleep = 2u64.pow(retry_cnt) * RETRY_SLEEP_MS;
                    warn!(
                        "retry copy file {}, retry count {}, retry after {}ms, err {:?}",
                        target_key, retry_cnt, retry_sleep, err,
                    );
                    tokio::time::sleep(Duration::from_millis(retry_sleep)).await;
                    continue;
                }
                warn!(
                    "failed to copy file {} from {}, reach max retry count {}, err {:?}",
                    target_key, source_key, MAX_RETRY_COUNT, err,
                );
                return Err(err.into());
            }

            let duration = start_time.saturating_elapsed();
            KVENGINE_DFS_LATENCY
                .copy
                .get(MetricsFileType::from(file_type))
                .observe(duration.as_secs_f64());
            let duration_with_retry = start_time_with_retry.saturating_elapsed();
            KVENGINE_DFS_LATENCY_WITH_RETRY
                .copy
                .get(MetricsFileType::from(file_type))
                .observe(duration_with_retry.as_secs_f64());
            KVENGINE_DFS_REQUEST_COUNTER
                .copy
                .get(MetricsFileType::from(file_type))
                .inc();
            return Ok(());
        }
    }

    pub async fn retain_file(&self, file_key: &str) -> dfs::Result<()> {
        if self.is_removed(file_key).await? {
            self.copy_object(file_key, file_key, vec![], Some(STORAGE_CLASS_DEFAULT))
                .await?;
        }
        Ok(())
    }

    /// Choose proper storage class for removed files.
    pub fn choose_storage_class_for_removed_files(&self, file_len: Option<u64>) -> &'static str {
        // If removed_files_to_ia is disabled, keep the current storage class (use
        // default).
        if !self.removed_files_to_ia.load(Ordering::Relaxed) {
            return STORAGE_CLASS_DEFAULT;
        }
        // STORAGE_CLASS_STANDARD_IA is more cost efficient than STORAGE_CLASS_STANDARD
        // for NOT small files.
        if file_len.is_some() && file_len.unwrap() > SMALL_FILE_THRESHOLD_BYTES {
            STORAGE_CLASS_STANDARD_IA
        } else {
            STORAGE_CLASS_DEFAULT
        }
    }

    // Add helper methods for getting file type and storage class
    fn get_file_type_from_key(&self, key: &str) -> &'static str {
        if key.ends_with(".sst") {
            "sst"
        } else if key.ends_with(".blob") {
            "blob"
        } else if key.ends_with(".txn") {
            "txn"
        } else if key.ends_with(".schema") {
            "schema"
        } else if key.ends_with(".col") {
            "col"
        } else if key.ends_with(".vec") {
            "vec"
        } else {
            "unknown"
        }
    }
}

impl ObjectStorage for CloudFs {
    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> Result<(), String> {
        let put_object = |key: String, data: Bytes| {
            let full_key = format!("{}/{}", self.prefix, key);
            let fs = self.clone();
            let opts = PutObjectOptions {
                storage_class: Some(STORAGE_CLASS_INTELLIGENT_TIERING.into()),
                tags: vec![],
            };
            async move {
                fs.put_object(&full_key, data, &key)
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
                        .get_object_with_cache(&full_key, &key, opts, cache.as_ref())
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
                objects.push(res.expect("task panic")?);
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
impl Dfs for CloudFs {
    /// exists checks if the file exists in the DFS.
    async fn exists(&self, file_id: u64, opts: Options) -> dfs::Result<bool> {
        let file_key = self.file_key(file_id, opts.file_type);
        let file_name = format!("{}.{}", file_id, opts.file_type.suffix());
        self.exist(&file_key, &file_name)
            .await
            .map_err(|e| e.into())
    }

    /// size gets the total size of the file in bytes.
    async fn size(&self, file_id: u64, opts: Options) -> dfs::Result<u64> {
        // Use HEAD to check and get size from Content-Length where possible
        let key = self.file_key(file_id, opts.file_type);
        let name = format!("{}.{}", file_id, opts.file_type.suffix());
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            match self.cloud_client.size(&key).await {
                Ok(len) => {
                    let duration = start_time.saturating_elapsed();
                    KVENGINE_DFS_LATENCY
                        .head
                        .get(MetricsFileType::from(file_type))
                        .observe(duration.as_secs_f64());
                    let duration_with_retry = start_time_with_retry.saturating_elapsed();
                    KVENGINE_DFS_LATENCY_WITH_RETRY
                        .head
                        .get(MetricsFileType::from(file_type))
                        .observe(duration_with_retry.as_secs_f64());
                    KVENGINE_DFS_REQUEST_COUNTER
                        .head
                        .get(MetricsFileType::from(file_type))
                        .inc();
                    return Ok(len);
                }
                Err(err) => {
                    if err.is_retryable() && self.sleep_for_retry(&mut retry_cnt, &name).await {
                        KVENGINE_DFS_RETRY_COUNTER
                            .head
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        warn!("retry head file {}, error {:?}", &name, &err);
                        continue;
                    }
                    return Err(err.into());
                }
            }
        }
    }

    /// read_file reads the whole file to memory.
    /// It can be used by remote compaction server that doesn't have local disk.
    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let filename = if let Some(end_off) = opts.end_off {
            format!("{}-{}-{}.seg", file_id, opts.start_off, end_off)
        } else {
            format!("{}.{}", file_id, opts.file_type.suffix())
        };
        let file_key = self.file_key(file_id, opts.file_type);
        self.get_object(
            &file_key,
            &filename,
            GetObjectOptions {
                start_off: Some(opts.start_off),
                end_off: opts.end_off,
            },
        )
        .await
    }

    /// Create creates a new File.
    /// The shard_id and shard_ver can be used determine where to write the
    /// file.
    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
        self.put_object_with_options(
            &self.file_key(file_id, opts.file_type),
            data,
            &format!("{}.{}", file_id, opts.file_type.suffix()),
            vec![],
            Some(STORAGE_CLASS_INTELLIGENT_TIERING),
        )
        .await
    }

    /// remove removes the file from the DFS.
    /// `file_len` is used to choose proper storage class for cost
    /// efficiency, in bytes.
    /// `None` if file_len is unknown when invoke this method.
    async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
        // Only AWS supports storage class.
        // TODO: support both Azure and AWS.
        let target_storage_class = {
            let new_storage_class = self.choose_storage_class_for_removed_files(file_len);
            (new_storage_class != STORAGE_CLASS_DEFAULT).then_some(new_storage_class)
        };
        let target_tags = vec![Tag::new_deleted()];
        let file_key = self.file_key(file_id, opts.file_type);
        let _ = self
            .copy_object(&file_key, &file_key, target_tags, target_storage_class)
            .await;
    }

    /// Remove the file from DFS permanently.
    async fn permanently_remove(&self, file_id: u64, opts: Options) -> dfs::Result<()> {
        if !self.cloud_client.support_permenant_remove() {
            return Err(dfs::Error::Other(format!(
                "{} permanently_remove is forbidden on {}",
                file_id,
                self.cloud_client.vendor_name(),
            )));
        }

        self.delete_object(
            &self.file_key(file_id, opts.file_type),
            &file_id.to_string(),
        )
        .await
    }

    /// get_runtime gets the tokio runtime for the DFS.
    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }
}

async fn read_body_to_writer<'a, W, F>(
    mut data: impl Stream<Item = Result<Bytes, CloudError>> + Unpin,
    data_len: u64,
    build_writer: &'a F,
) -> Result<(W, u64 /* read_len */), CloudError>
where
    W: ReservableWriter + Send + 'static,
    F: Fn() -> std::io::Result<W> + 'static,
{
    let mut writer = build_writer().map_err(|e| CloudError::Io(e))?;
    writer.reserve_capacity(data_len);
    let mut read_len = 0;
    loop {
        let res = tokio::time::timeout(READ_BODY_TIMEOUT, data.next()).await;
        match res {
            Ok(Some(Ok(chunk))) => {
                read_len += chunk.len() as u64;
                writer.write_all(&chunk)?;
            }
            Ok(Some(Err(e))) => {
                return Err(e);
            }
            Ok(None) => {
                break;
            }
            Err(e) => return Err(CloudError::Io(e.into())),
        }
    }

    if data_len > 0 && read_len != data_len {
        warn!("content length mismatch";
            "content_length" => data_len, "read_len" => read_len);
        debug_assert!(false);
    }
    Ok((writer, read_len))
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjects {
    pub common_prefixes: Vec<CommonPrefix>,
    pub contents: Vec<ListObjectContent>,
    pub is_truncated: bool,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct CommonPrefix {
    pub prefix: String,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct Tagging {
    tag_set: TagSet,
}

impl Tagging {
    fn new_single_deleted() -> Tagging {
        Self {
            tag_set: TagSet {
                tag: vec![Tag::new_deleted()],
            },
        }
    }

    pub fn add_tag(&mut self, key: String, value: String) {
        self.tag_set.tag.push(Tag { key, value });
    }

    fn has_deleted_tag(&self) -> bool {
        self.tag_set.tag.iter().any(|tag| tag.is_deleted())
    }

    pub fn to_xml(&self) -> String {
        quick_xml::se::to_string(&self).unwrap()
    }

    pub fn to_url_encoded(&self) -> String {
        let mut se = url::form_urlencoded::Serializer::new(String::new());
        for tag in &self.tag_set.tag {
            se.append_pair(&tag.key, &tag.value);
        }
        se.finish()
    }

    pub fn from_url_encoded(query: &str) -> Tagging {
        let mut tagging = Self::default();
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            tagging.tag_set.tag.push(Tag {
                key: key.into_owned(),
                value: value.into_owned(),
            });
        }
        tagging
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct TagSet {
    tag: Vec<Tag>,
}

struct Response {
    resp: HttpResponse,
}

impl Deref for Response {
    type Target = HttpResponse;

    fn deref(&self) -> &Self::Target {
        &self.resp
    }
}

impl DerefMut for Response {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.resp
    }
}

impl Debug for Response {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.resp.status)
    }
}
