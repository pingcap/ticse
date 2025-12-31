// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{result::Result as StdResult, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use file_system::{get_io_rate_limiter, get_io_type, IoOp, IoRateLimiter};
use serde::{Deserialize, Serialize};

use crate::Result;

pub trait FileSystemInspector: Sync + Send {
    fn read(&self, len: usize) -> Result<usize>;
    fn write(&self, len: usize) -> Result<usize>;
}

pub struct EngineFileSystemInspector {
    limiter: Option<Arc<IoRateLimiter>>,
}

impl EngineFileSystemInspector {
    #[allow(dead_code)]
    pub fn new() -> Self {
        EngineFileSystemInspector {
            limiter: get_io_rate_limiter(),
        }
    }

    pub fn from_limiter(limiter: Option<Arc<IoRateLimiter>>) -> Self {
        EngineFileSystemInspector { limiter }
    }
}

impl Default for EngineFileSystemInspector {
    fn default() -> Self {
        Self::new()
    }
}

impl FileSystemInspector for EngineFileSystemInspector {
    fn read(&self, len: usize) -> Result<usize> {
        if let Some(limiter) = &self.limiter {
            let io_type = get_io_type();
            Ok(limiter.request(io_type, IoOp::Read, len))
        } else {
            Ok(len)
        }
    }

    fn write(&self, len: usize) -> Result<usize> {
        if let Some(limiter) = &self.limiter {
            let io_type = get_io_type();
            Ok(limiter.request(io_type, IoOp::Write, len))
        } else {
            Ok(len)
        }
    }
}

pub trait ReservableWriter: std::io::Write {
    fn reserve_capacity(&mut self, additional: u64);
}

impl ReservableWriter for Vec<u8> {
    fn reserve_capacity(&mut self, additional: u64) {
        self.reserve(additional as usize);
    }
}

impl ReservableWriter for bytes::buf::Writer<bytes::BytesMut> {
    fn reserve_capacity(&mut self, additional: u64) {
        self.get_mut().reserve(additional as usize);
    }
}

impl ReservableWriter for std::fs::File {
    fn reserve_capacity(&mut self, _additional: u64) {}
}

impl<W: std::io::Write> ReservableWriter for std::io::BufWriter<W> {
    fn reserve_capacity(&mut self, _additional: u64) {}
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct Tags {
    tag_set: TagSet,
}

impl Tags {
    pub fn new_single_deleted() -> Self {
        Self {
            tag_set: TagSet {
                tag: vec![Tag::new_deleted()],
            },
        }
    }

    pub fn add_tag(&mut self, key: String, value: String) {
        self.tag_set.tag.push(Tag { key, value });
    }

    pub fn has_deleted_tag(&self) -> bool {
        self.tag_set.tag.iter().any(|tag| tag.is_deleted())
    }

    pub fn to_url_encoded(&self) -> String {
        let mut se = url::form_urlencoded::Serializer::new(String::new());
        for tag in &self.tag_set.tag {
            se.append_pair(&tag.key, &tag.value);
        }
        se.finish()
    }

    pub fn from_url_encoded(s: &str) -> Self {
        let mut tags = Tags::default();
        for (key, value) in url::form_urlencoded::parse(s.as_bytes()) {
            tags.add_tag(key.to_string(), value.to_string());
        }
        tags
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

/// (`start_off`, `end_off`):
/// * (None, None): read total object.
/// * (Some(s), Some(e)): read range [s, e).
/// * (Some(s), None): read from `s` to end of object.
/// * (None, Some(n)): read last `n` bytes.
#[derive(Debug, Default, Clone, Copy)]
pub struct GetObjectOptions {
    pub start_off: Option<u64>,
    pub end_off: Option<u64>,
}

impl GetObjectOptions {
    pub fn is_full_range(&self) -> bool {
        self.start_off.unwrap_or_default() == 0 && self.end_off.is_none()
    }

    pub fn range_string(&self) -> String {
        // https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
        // For example:
        // The first 10 bytes: Range: bytes=0-9
        // The last 10 bytes: Range: bytes=-10
        if self.start_off.is_none() && self.end_off.is_some() {
            format!("-{}", self.end_off.unwrap())
        } else {
            format!(
                "{}-{}",
                self.start_off.map_or(String::new(), |s| format!("{}", s)),
                self.end_off.map_or(String::new(), |e| format!("{}", e - 1))
            )
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct PutObjectOptions {
    pub storage_class: Option<String>,
    pub checksum: Option<u32>,
    pub tags: Option<Tags>,
}

#[derive(Debug, Default, Clone)]
pub struct CopyObjectOptions {
    pub storage_class: Option<String>,
    pub tags: Option<Tags>,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjectContent {
    pub key: String,
    pub last_modified: String,
    pub storage_class: String,
    pub size: u64, // in bytes.
}

#[async_trait]
pub trait ObjectStorage: Sync + Send {
    fn get_prefix(&self) -> &str;

    fn get_bucket(&self) -> &str;

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> StdResult<(Vec<ListObjectContent>, bool, Option<String>), String>;

    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> StdResult<Vec<String>, String>;

    async fn list_objects(
        &self,
        start_after: &str, // The key to start after when listing objects (exclusive).
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> StdResult<(Vec<ListObjectContent>, Option<String>), String>;

    async fn delete_object(&self, key: String, file_name: String) -> StdResult<(), String>;

    async fn copy_object(
        &self,
        src_key: String,
        dest_key: String,
        opts: CopyObjectOptions,
    ) -> StdResult<(), String>;

    async fn put_object(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        opts: PutObjectOptions,
    ) -> StdResult<(), String>;

    // async fn get_object<W, F>(
    //     &self,
    //     key: String,
    //     file_name: String,
    //     opts: GetObjectOptions,
    //     build_writer: F,
    // ) -> StdResult<(W, u64), String>
    //  where
    //     W: ReservableWriter + Send + 'static,
    //     F: Fn() -> std::io::Result<W> + 'static,
    // ;

    async fn is_removed(&self, key: String, file_name: String) -> StdResult<bool, String>;

    async fn exist(&self, key: String, file_name: String) -> StdResult<bool, String>;
}

/// The hook will be invoked when the object insert to object cache.
pub type CacheInsertHookFn = Arc<dyn Fn(Bytes) -> StdResult<Bytes, String> + Sync + Send>;

#[derive(Clone)]
pub enum CacheInsertHook {
    None,
    Hook(CacheInsertHookFn),
}

impl CacheInsertHook {
    pub fn invoke(&self, bytes: Bytes) -> StdResult<Bytes, String> {
        match self {
            Self::None => Ok(bytes),
            Self::Hook(f) => f(bytes),
        }
    }
}

#[derive(Clone)]
pub struct ObjectCacheWithHook {
    pub cache: ObjectCache,
    pub hook: CacheInsertHook,
}

impl ObjectCacheWithHook {
    #[must_use]
    pub fn with_hook(self, hook_fn: CacheInsertHookFn) -> Self {
        Self {
            cache: self.cache,
            hook: CacheInsertHook::Hook(hook_fn),
        }
    }

    pub fn has_hook(&self) -> bool {
        !matches!(self.hook, CacheInsertHook::None)
    }
}

impl From<ObjectCache> for ObjectCacheWithHook {
    fn from(cache: ObjectCache) -> Self {
        Self {
            cache,
            hook: CacheInsertHook::None,
        }
    }
}

#[derive(Clone)]
pub struct ObjectWeighter {}

impl quick_cache::Weighter<String, Bytes> for ObjectWeighter {
    fn weight(&self, key: &String, val: &Bytes) -> u64 {
        key.len() as u64 + val.len() as u64
    }
}

#[derive(Clone)]
pub struct ObjectCache {
    cache: Arc<
        quick_cache::sync::Cache<String, Bytes, ObjectWeighter, quick_cache::DefaultHashBuilder>,
    >,
}

impl std::ops::Deref for ObjectCache {
    type Target = quick_cache::sync::Cache<String, Bytes, ObjectWeighter>;

    fn deref(&self) -> &Self::Target {
        &self.cache
    }
}

impl ObjectCache {
    pub fn new(max_capacity: u64, avg_object_size: u64) -> Self {
        let opts = quick_cache::OptionsBuilder::new()
            .weight_capacity(max_capacity)
            .estimated_items_capacity(max_capacity as usize / avg_object_size as usize)
            .build()
            .unwrap();
        let cache = quick_cache::sync::Cache::with_options(
            opts,
            ObjectWeighter {},
            quick_cache::DefaultHashBuilder::default(),
            quick_cache::sync::DefaultLifecycle::default(),
        );
        Self {
            cache: Arc::new(cache),
        }
    }
}
