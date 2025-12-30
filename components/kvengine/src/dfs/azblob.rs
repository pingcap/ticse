// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    fmt::{Debug, Formatter},
    io,
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use azure_core::auth::TokenCredential;
use azure_identity::DefaultAzureCredential;
use azure_storage::prelude::*;
use azure_storage_blobs::prelude::*;
use bstr::ByteSlice;
use bytes::{BufMut, Bytes, BytesMut};
use engine_traits::{
    GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage, PutObjectOptions,
};
use farmhash::fingerprint64;
use futures::stream::StreamExt;
use regex::Regex;
use tikv_util::{sys::thread::ThreadBuildWrapper, time::Instant};
use tokio::runtime::Runtime;

use crate::dfs::{
    self, config::Config, Dfs, Error, FileType, MetricsFileType, Options, ReservableWriter,
    KVENGINE_DFS_LATENCY, KVENGINE_DFS_LATENCY_WITH_RETRY, KVENGINE_DFS_REQUEST_COUNTER,
    KVENGINE_DFS_RETRY_COUNTER, KVENGINE_DFS_THROUGHPUT,
};

const MAX_RETRY_COUNT: u32 = 9;
const RETRY_SLEEP_MS: u64 = 500;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(300);
const READ_BODY_TIMEOUT: Duration = Duration::from_secs(60);
pub const STORAGE_CLASS_DEFAULT: &str = STORAGE_CLASS_INTELLIGENT_TIERING;
pub const STORAGE_CLASS_INTELLIGENT_TIERING: &str = "INTELLIGENT_TIERING";
const SMALL_FILE_THRESHOLD_BYTES: u64 = 1024 * 1024;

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

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
struct Tag {
    #[serde(rename = "$unflatten=Key")]
    key: String,
    #[serde(rename = "$unflatten=Value")]
    value: String,
}

impl Tag {
    fn new_deleted() -> Self {
        Self {
            key: "deleted".to_string(),
            value: "true".to_string(),
        }
    }

    fn is_deleted(&self) -> bool {
        self.key == "deleted" && self.value == "true"
    }
}

#[derive(Clone)]
pub struct AzBlobFs {
    core: Arc<AzBlobFsCore>,
}

impl AzBlobFs {
    pub async fn new(prefix: String, region: String, account_name: String, bucket: String) -> Self {
        let core = AzBlobFsCore::new(prefix, region, account_name, bucket).await;
        Self {
            core: Arc::new(core),
        }
    }
}

impl Deref for AzBlobFs {
    type Target = AzBlobFsCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct AzBlobFsCore {
    client: Arc<ContainerClient>,
    region: String,
    account_name: String,
    container_name: String,
    prefix: String,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl AzBlobFsCore {
    async fn new(prefix: String, region: String, account_name: String, bucket: String) -> Self {
        let client = Self::new_container_client(account_name.clone(), bucket.clone())
            .await
            .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("azblob-client")
            .with_sys_hooks()
            .build()
            .unwrap();
        AzBlobFsCore {
            client,
            region,
            account_name,
            container_name: bucket,
            prefix,
            runtime: Arc::new(runtime),
        }
    }

    async fn new_container_client(
        account_name: String,
        bucket: String,
    ) -> crate::dfs::Result<Arc<ContainerClient>> {
        let token_resource = format!("https://{}.blob.core.windows.net", &account_name);
        let scopes = vec![&token_resource as &str];
        let cred = Arc::<DefaultAzureCredential>::default();
        let token = cred
            .get_token(&scopes)
            .await
            .map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("failed to get token from Azure AD, err: {:?}", e),
                )
            })?
            .token;
        let client = BlobServiceClient::new(
            account_name,
            StorageCredentials::bearer_token(token.secret().to_string()),
        )
        .container_client(bucket);
        Ok(Arc::new(client))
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

    pub fn get_account_name(&self) -> String {
        self.account_name.clone()
    }

    pub fn get_container_name(&self) -> String {
        self.container_name.clone()
    }

    // parse the sst file's suffix with format {idx}/{file_id}.sst
    pub fn parse_sst_file_suffix(&self, key: &str) -> String {
        let end_idx = key.len();
        let start_idx = end_idx - 4 - 16 - 1 - 2;
        let suffix = &key[start_idx..end_idx];
        suffix.to_string()
    }

    // Try to parse the sst file id from file key.
    // Note: do NOT use in performance critical path as regex is used.
    pub fn try_parse_all_file_id(&self, key: &str) -> Option<(u64, FileType)> {
        self.try_parse_sst_file_id(key)
            .or_else(|| self.try_parse_other_file_id(key))
    }

    // Expected file key format: "/{prefix}/{idx}/{file_id}.sst".
    pub fn try_parse_sst_file_id(&self, key: &str) -> Option<(u64, FileType)> {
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
    pub fn try_parse_other_file_id(&self, key: &str) -> Option<(u64, FileType)> {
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

    fn is_err_retryable(&self, err: &azure_core::Error) -> bool {
        true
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

    /// list gets a list of file ids(full path) greater than `start_after`, with
    /// optional prefix `prefix`.
    ///
    /// The result contains:
    ///     A vector of file content with `key` & `last_modified` timestamp.
    ///     A boolean `has_more` indicate if there is more.
    ///     An optional `next_start_after` for next loop if `has_more` is true.
    ///
    /// Note:
    ///     `prefix` should NOT be contained in `start_after`.
    ///     The file ids in result are in full path, including `AzBlobFs.prefix`
    /// and `prefix`.
    pub async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> crate::dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        let prefix = format!("{}/{}", self.prefix.clone(), prefix.unwrap_or_default());
        let start_after = format!("{}{}", prefix, start_after);
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        loop {}
    }

    pub async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> crate::dfs::Result<Vec<String>> {
        let prefix = format!("{}/{}", self.prefix.clone(), prefix);
        let delimiter = delimiter.unwrap_or("/");
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
        }
    }

    pub async fn is_removed(&self, file_key: &str) -> crate::dfs::Result<bool> {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(file_key);
        let start_time_with_retry = Instant::now();
        loop {}
    }

    pub async fn exist(&self, key: String, file_name: String) -> crate::dfs::Result<bool> {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let result = self.client.blob_client(key.clone()).exists().await;
            match result {
                Ok(exists) => {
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
                    return Ok(exists);
                }
                Err(err) => {
                    if self.is_err_retryable(&err)
                        && self.sleep_for_retry(&mut retry_cnt, &file_name).await
                    {
                        KVENGINE_DFS_RETRY_COUNTER
                            .head
                            .get(MetricsFileType::from(file_type))
                            .inc();
                        warn!("retry head file {}, error {:?}", &file_name, &err);
                        continue;
                    }
                    return Err(dfs::Error::AzBlob(err.to_string()));
                }
            }
        }
    }

    pub async fn _get_object(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
    ) -> crate::dfs::Result<Bytes> {
        let (writer, _) = self
            .get_object_to_writer(key, file_name, opts, &|| Ok(BytesMut::new().writer()))
            .await?;
        Ok(writer.into_inner().freeze())
    }

    pub async fn get_object_with_cache(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        cache_with_hook: Option<&ObjectCacheWithHook>,
    ) -> crate::dfs::Result<Bytes> {
        match cache_with_hook {
            Some(cache_with_hook) => {
                let ObjectCacheWithHook { cache, hook } = cache_with_hook;
                let with = async {
                    match self._get_object(key.clone(), file_name, opts).await {
                        Ok(data) => hook.invoke(data).map_err(|e| Error::Hook(e)),
                        Err(err) => Err(err),
                    }
                };
                cache.get_or_insert_async(&key, with).await
            }
            None => self._get_object(key, file_name, opts).await,
        }
    }

    pub async fn get_object_to_writer<W, F>(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        build_writer: F,
    ) -> crate::dfs::Result<(W, u64)>
    where
        W: ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now_coarse();
        let mut writer = build_writer().map_err(|e| {
            io::Error::new(io::ErrorKind::OutOfMemory, format!("build_writer: {:?}", e))
        })?;
        let mut read_len = 0;
        loop {
            let start_time = Instant::now_coarse();
            let mut stream = self.client.blob_client(key.clone()).get().into_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                let data = chunk.data.collect().await?;
                read_len += data.len() as u64;
                writer.write_all(&data).map_err(|e| {
                    io::Error::new(io::ErrorKind::TimedOut, format!("write_all: {:?}", e))
                })?;
            }
        }
    }

    pub async fn put_object(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
    ) -> crate::dfs::Result<()> {
        self.put_object_with_options(key, data, file_name, None, None, None)
            .await
    }

    pub async fn put_object_with_options(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        tagging: Option<&Tagging>, // tagging is unused at the moment
        storage_class: Option<&str>,
        checksum: Option<u32>, // azure blob support crc64 checksume
    ) -> crate::dfs::Result<()> {
        let mut retry_cnt = 0;
        let start_time_with_retry = Instant::now();
        let data_len = data.len();
        let file_type = self.get_file_type_from_key(&key);
        loop {
            let start_time = Instant::now();
            let data = data.clone();
            let result = self
                .client
                .blob_client(key.clone())
                .put_block_blob(data)
                .await;
        }
    }

    pub async fn delete_object(&self, key: String, file_name: String) -> crate::dfs::Result<()> {
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now_coarse();
        loop {
            let start_time = Instant::now_coarse();
            let result = self.client.blob_client(key.clone()).delete().await;
        }
    }

    pub async fn copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
    ) -> crate::dfs::Result<()> {
        let start_time_with_retry = Instant::now();
        let file_type = self.get_file_type_from_key(target_key);
        let source_url = self.client.blob_client(source_key).url()?;
        let mut retry_cnt = 0;
        loop {
            let start_time = Instant::now_coarse();
            self.client
                .blob_client(target_key)
                .copy_from_url(source_url)
                .await?;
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

    pub async fn retain_file(&self, file_key: &str) -> crate::dfs::Result<()> {
        if self.is_removed(file_key).await? {
            let empty_tagging = Tagging::default();
            self.copy_object(
                file_key,
                file_key,
                Some(&empty_tagging),
                Some(STORAGE_CLASS_DEFAULT),
            )
            .await?;
        }
        Ok(())
    }

    pub fn choose_storage_class_for_removed_files(&self, file_len: Option<u64>) -> &'static str {
        STORAGE_CLASS_DEFAULT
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

#[async_trait]
impl ObjectStorage for AzBlobFs {
    async fn put_objects(&self, objects: Vec<(String, Bytes)>) -> Result<(), String> {
        let put_object = |key: String, data: Bytes| {
            let full_key = format!("{}/{}", self.prefix, key);
            let fs = self.clone();
            let checksum = None; // TODO: support checksum
            async move {
                fs.put_object_with_options(
                    full_key,
                    data,
                    key.clone(),
                    None,
                    Some(STORAGE_CLASS_INTELLIGENT_TIERING),
                    checksum,
                )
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

    async fn get_objects(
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
                objects.push(res.expect("task panic")?);
            }
            Ok(objects)
        })
    }

    async fn get_object(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        cache: Option<&ObjectCacheWithHook>,
    ) -> Result<Bytes, String> {
        unimplemented!()
    }

    async fn delete_object(&self, key: String) -> Result<(), String> {
        unimplemented!()
    }

    async fn put_object(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        opts: PutObjectOptions,
    ) -> Result<(), String> {
        unimplemented!()
    }

    async fn list_objects(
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
impl Dfs for AzBlobFs {
    async fn exists(&self, file_id: u64, opts: Options) -> crate::dfs::Result<bool> {
        let file_key = self.file_key(file_id, opts.file_type);
        let file_name = format!("{}.{}", file_id, opts.file_type.suffix());
        self.exist(file_key, file_name).await
    }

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
            None,
        )
        .await.map_err(|e| dfs::Error::AzBlob(e.to_string()))
    }

    async fn size(&self, file_id: u64, opts: Options) -> crate::dfs::Result<u64> {
        let key = self.file_key(file_id, opts.file_type);
        let name = format!("{}.{}", file_id, opts.file_type.suffix());
        let mut retry_cnt = 0;
        let file_type = self.get_file_type_from_key(&key);
        let start_time_with_retry = Instant::now();
        loop {
            let start_time = Instant::now();
            let result = self.client.blob_client(key.clone()).get_metadata().await;
        }
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> crate::dfs::Result<()> {
        let checksum = None; // TODO: support checksum
        self.put_object_with_options(
            self.file_key(file_id, opts.file_type),
            data,
            format!("{}.{}", file_id, opts.file_type.suffix()),
            None,
            Some(STORAGE_CLASS_INTELLIGENT_TIERING),
            checksum,
        )
        .await
    }

    async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
        let target_storage_class = None;
        let target_tagging = Tagging::new_single_deleted();
        let file_key = self.file_key(file_id, opts.file_type);
        let _ = self
            .copy_object(
                &file_key,
                &file_key,
                Some(&target_tagging),
                target_storage_class,
            )
            .await;
    }

    async fn permanently_remove(&self, file_id: u64, opts: Options) -> crate::dfs::Result<()> {
        self.delete_object(self.file_key(file_id, opts.file_type))
            .await.map_err(|e| dfs::Error::AzBlob(e.to_string()))
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }
}
