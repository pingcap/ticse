// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
use bytes::Bytes;
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use tokio::runtime::Runtime;

use crate::dfs::{
    config::Config, azure::AzureFs, s3::S3Fs, s3::Tagging, Dfs, Options, Result, FileType,
};
use tikv_util::info;

#[derive(Clone)]
pub enum CloudFs {
    S3(S3Fs),
    Azure(AzureFs),
}

impl CloudFs {
    pub fn new(
        prefix: String,
        endpoint: String,
        key_id: String,
        secret_key: String,
        region: String,
        bucket: String,
    ) -> Self {
        CloudFs::S3(S3Fs::new(
            prefix,
            endpoint,
            key_id,
            secret_key,
            region,
            bucket,
        ))
    }

    pub fn from_config(config: Config) -> Self {
        // Simple heuristic: if Azure details are present, use Azure.
        // Otherwise default to S3 (current behavior).
        if !config.az_account_name.is_empty() && (config.az_use_managed_identity || !config.az_shared_key.is_empty() || !config.az_endpoint.is_empty()) {
             info!("Using Azure Blob Storage with account: {} (managed identity: {})", config.az_account_name, config.az_use_managed_identity);
             CloudFs::Azure(AzureFs::new(config))
        } else {
             info!("Using S3 Storage with bucket: {}", config.s3_bucket);
             CloudFs::S3(S3Fs::new(
                config.prefix,
                config.s3_endpoint,
                config.s3_key_id,
                config.s3_secret_key,
                config.s3_region,
                config.s3_bucket,
             ))
        }
    }

    pub fn from_config_with_runtime(config: Config, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        if !config.az_account_name.is_empty() && (config.az_use_managed_identity || !config.az_shared_key.is_empty() || !config.az_endpoint.is_empty()) {
            info!("Using Azure Blob Storage with account: {} and shared runtime (managed identity: {})", config.az_account_name, config.az_use_managed_identity);
            CloudFs::Azure(AzureFs::new_with_runtime(runtime, config))
        } else {
            info!("Using S3 Storage with bucket: {} and shared runtime", config.s3_bucket);
            CloudFs::S3(S3Fs::new_with_runtime_from_config(runtime, config))
        }
    }

    pub fn get_prefix(&self) -> String {
        match self {
            CloudFs::S3(fs) => fs.get_prefix(),
            CloudFs::Azure(fs) => fs.get_prefix(),
        }
    }

    pub fn file_key(&self, file_id: u64, file_type: FileType) -> String {
        match self {
            CloudFs::S3(fs) => fs.file_key(file_id, file_type),
            CloudFs::Azure(fs) => fs.file_key(file_id, file_type),
        }
    }

    pub fn get_bucket(&self) -> String {
        match self {
            CloudFs::S3(fs) => fs.get_bucket(),
            CloudFs::Azure(fs) => fs.get_container(),
        }
    }

    pub async fn retain_file(&self, file_key: &str) -> Result<()> {
        match self {
            CloudFs::S3(fs) => fs.retain_file(file_key).await,
            CloudFs::Azure(fs) => fs.retain_file(file_key).await,
        }
    }

    pub async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        match self {
            CloudFs::S3(fs) => fs.list(start_after, prefix, max_keys).await,
            CloudFs::Azure(fs) => fs.list(start_after, prefix, max_keys).await,
        }
    }

    pub async fn raw_copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
    ) -> Result<()> {
        match self {
            CloudFs::S3(fs) => {
                fs.raw_copy_object(source_key, target_key, target_tagging, target_storage_class)
                    .await
            }
            CloudFs::Azure(fs) => {
                fs.raw_copy_object(source_key, target_key, target_tagging, target_storage_class)
                    .await
            }
        }
    }

    pub async fn list_folders(&self, prefix: &str, delimiter: Option<&str>) -> Result<Vec<String>> {
        match self {
            CloudFs::S3(fs) => fs.list_folders(prefix, delimiter).await,
            CloudFs::Azure(fs) => fs.list_folders(prefix, delimiter).await,
        }
    }

    pub async fn get_object_with_cache(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        cache_with_hook: Option<&ObjectCacheWithHook>,
    ) -> Result<Bytes> {
        match self {
            CloudFs::S3(fs) => fs.get_object_with_cache(key, file_name, opts, cache_with_hook).await,
            CloudFs::Azure(fs) => fs.get_object_with_cache(key, file_name, opts, cache_with_hook).await,
        }
    }

    pub async fn put_object_with_options(
        &self,
        key: String,
        data: Bytes,
        file_name: String,
        tagging: Option<&Tagging>,
        storage_class: Option<&str>,
        checksum: Option<u32>,
    ) -> Result<()> {
        match self {
            CloudFs::S3(fs) => fs.put_object_with_options(key, data, file_name, tagging, storage_class, checksum).await,
            CloudFs::Azure(fs) => fs.put_object_with_options(key, data, file_name, tagging, storage_class, checksum).await,
        }
    }


    pub async fn delete_object(&self, key: String, file_name: String) -> Result<()> {
        match self {
             CloudFs::S3(fs) => fs.delete_object(key, file_name).await,
             CloudFs::Azure(fs) => fs.delete_object(key, file_name).await,
        }
    }

    pub fn rel_file_key(&self, file_id: u64, file_type: FileType) -> String {
        match self {
            CloudFs::S3(fs) => fs.rel_file_key(file_id, file_type),
            CloudFs::Azure(fs) => fs.rel_file_key(file_id, file_type),
        }
    }

    pub async fn exist(&self, key: String, file_name: String) -> Result<bool> {
        match self {
            CloudFs::S3(fs) => fs.exist(key, file_name).await,
            CloudFs::Azure(fs) => fs.exist(key, file_name).await,
        }
    }

    pub async fn get_object_to_writer<W, F>(
        &self,
        key: String,
        file_name: String,
        opts: GetObjectOptions,
        build_writer: F,
    ) -> Result<(W, u64)>
    where
        W: crate::dfs::ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        match self {
            CloudFs::S3(fs) => fs.get_object_to_writer(key, file_name, opts, build_writer).await,
            CloudFs::Azure(fs) => fs.get_object_to_writer(key, file_name, opts, build_writer).await,
        }
    }

    
    // Delegate methods
    pub async fn put_object(&self, key: String, data: Bytes, file_name: String) -> crate::dfs::Result<()> {
        match self {
            CloudFs::S3(fs) => fs.put_object(key, data, file_name).await,
            // Assuming S3Fs put_object semantics. AzureFs uses ObjectStorage put_objects or Dfs::create.
            // S3Fs::put_object is an inherent method not in Dfs/ObjectStorage traits?
            // Actually S3Fs has `pub async fn put_object`.
            // We need to match that for AzureFs or call ObjectStorage::put_objects.
            // But put_object signature in S3Fs is `async fn put_object(&self, key: String, data: Bytes, file_name: String) -> Result<()>`.
             CloudFs::Azure(fs) => {
                 // S3Fs put_object logic seems to just put generic object. prefix is handled inside logic if needed?
                 // S3Fs::put_object uses file_key.
                 // We will map this to basic put_blob.
                 // The 'key' passed here is usually the full key path.
                 fs.put_blob(&key, data).await
             }
        }
    }

    pub async fn get_object(&self, key: String, file_name: String, opts: GetObjectOptions) -> crate::dfs::Result<Bytes> {
        match self {
            CloudFs::S3(fs) => fs.get_object(key, file_name, opts).await,
            CloudFs::Azure(fs) => {
                 fs.get_blob(&key, opts).await
            }
        }
    }

    pub fn get_runtime(&self) -> &Runtime {
        match self {
             CloudFs::S3(fs) => fs.get_runtime(),
             CloudFs::Azure(fs) => fs.get_runtime(),
        }
    }
}

#[async_trait::async_trait]
impl Dfs for CloudFs {
    async fn exists(&self, file_id: u64, opts: Options) -> Result<bool> {
        match self {
            CloudFs::S3(fs) => fs.exists(file_id, opts).await,
            CloudFs::Azure(fs) => fs.exists(file_id, opts).await,
        }
    }

    async fn size(&self, file_id: u64, opts: Options) -> Result<u64> {
        match self {
            CloudFs::S3(fs) => fs.size(file_id, opts).await,
            CloudFs::Azure(fs) => fs.size(file_id, opts).await,
        }
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> Result<Bytes> {
        match self {
            CloudFs::S3(fs) => fs.read_file(file_id, opts).await,
            CloudFs::Azure(fs) => fs.read_file(file_id, opts).await,
        }
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> Result<()> {
        match self {
            CloudFs::S3(fs) => fs.create(file_id, data, opts).await,
            CloudFs::Azure(fs) => fs.create(file_id, data, opts).await,
        }
    }

    async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
        match self {
            CloudFs::S3(fs) => fs.remove(file_id, file_len, opts).await,
            CloudFs::Azure(fs) => fs.remove(file_id, file_len, opts).await,
        }
    }

    async fn permanently_remove(&self, file_id: u64, opts: Options) -> Result<()> {
        match self {
            CloudFs::S3(fs) => fs.permanently_remove(file_id, opts).await,
            CloudFs::Azure(fs) => fs.permanently_remove(file_id, opts).await,
        }
    }

    fn get_runtime(&self) -> &Runtime {
        match self {
            CloudFs::S3(fs) => fs.get_runtime(),
            CloudFs::Azure(fs) => fs.get_runtime(),
        }
    }
}

impl ObjectStorage for CloudFs {
    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        match self {
            CloudFs::S3(fs) => fs.put_objects(objects),
            CloudFs::Azure(fs) => fs.put_objects(objects),
        }
    }

    fn get_objects(
        &self,
        keys: Vec<(String, GetObjectOptions)>,
        cache: Option<&ObjectCacheWithHook>,
    ) -> std::result::Result<Vec<(String, Bytes)>, String> {
        match self {
            CloudFs::S3(fs) => fs.get_objects(keys, cache),
            CloudFs::Azure(fs) => fs.get_objects(keys, cache),
        }
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
        match self {
            CloudFs::S3(fs) => fs.list_objects(start_after, prefix, max_keys),
            CloudFs::Azure(fs) => fs.list_objects(start_after, prefix, max_keys),
        }
    }
}
