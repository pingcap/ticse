// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    fmt::{Debug, Formatter},
    io,
    num::NonZeroU32,
    ops::{Deref, DerefMut},
    pin::Pin,
    result::Result as StdResult,
    sync::{
        Arc,
    },
};

use async_trait::async_trait;
use azure::AzureStorage;
use bytes::{BufMut, Bytes};
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectStorage};
use futures::stream::StreamExt;
use kvproto::brpb::AzureBlobStorage as InputConfig;
use regex::Regex;
use time_03::format_description::well_known::Rfc3339;
use tokio::runtime::Runtime;
use url::Url;

use crate::dfs::{
    self,
    cloud_client::{
        CloudClient, CopyObjectOptions, Error as CloudError, GetObjectResponse, PutObjectOptions,
        Tag,
    },
    config::Config,
};

pub struct AzBlobClient {
    storage: AzureStorage,
    account_name: String,
    container_name: String,
}

impl AzBlobClient {
    pub fn new(cfg: &Config) -> io::Result<Self> {
        assert_eq!(&cfg.vendor, "azure");

        let input_config = InputConfig {
            endpoint: cfg.s3_endpoint.clone(),
            bucket: cfg.s3_bucket.clone(),
            prefix: cfg.prefix.clone(),
            account_name: cfg.azure_account_name.clone(),
            shared_key: cfg.azure_shared_key.clone(),
            access_sig: cfg.azure_sig_token.clone(),
            ..Default::default()
        };

        let storage = AzureStorage::from_input(input_config)?;
        Ok(Self {
            storage,
            account_name: cfg.azure_account_name.clone(),
            container_name: cfg.s3_bucket.clone(),
        })

    }

    pub fn with_azure_storage(storage: AzureStorage, account_name: String, container_name: String) -> Self {
        Self {
            storage, account_name, container_name,
        }
    }
}

#[async_trait]
impl CloudClient for AzBlobClient {
    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: &str,
    ) -> StdResult<Vec<String>, CloudError> {
        let az_client = self.storage.container_client().await?;
        let mut builder = az_client
            .list_blobs()
            .delimiter(delimiter.to_string())
            .prefix(prefix.to_string());
        let mut stream = builder.into_stream();
        let mut res = vec![];
        while let Some(resp) = stream.next().await {
            let resp = resp.map_err(|e| CloudError::Azure(e))?;
            for p in resp.blobs.prefixes() {
                res.push(p.name.clone());
            }
        }
        Ok(res)
    }

    async fn list_objects(
        &self,
        start_after: &str, // The key to start after when listing objects (exclusive).
        prefix: &str,
        max_keys: Option<u32>,
    ) -> StdResult<(Vec<ListObjectContent>, Option<String>), CloudError> {
        let az_client = self.storage.container_client().await?;
        let mut builder = az_client.list_blobs()
            .prefix(prefix.to_string()).marker(start_after.to_string());
        if let Some(keys) = NonZeroU32::new(max_keys.unwrap_or_default()) {
            builder = builder.max_results(keys);
        }
        let mut stream = builder.into_stream();
        let mut res = vec![];
        let mut has_more = false;
        let mut next_marker = None;
        while let Some(resp) = stream.next().await {
            let resp = resp.map_err(|e| CloudError::Azure(e))?;
            for blob in resp.blobs.blobs() {
                res.push(ListObjectContent {
                    key: blob.name.clone(),
                    last_modified: blob.properties.last_modified.format(&Rfc3339).unwrap(),
                    storage_class: access_tier_to_storage_class(
                        blob.properties.access_tier.as_ref().map(|t| t.as_ref()),
                    ),
                    size: blob.properties.content_length,
                });
            }
            has_more = resp.next_marker.is_some();
            next_marker = resp.next_marker.map(|m| m.as_str().to_string());
        }
        Ok((res, next_marker))
    }

    async fn delete_object(&self, key: &str) -> StdResult<(), CloudError> {
        let az_client = self.storage.container_client().await?;
        az_client
            .blob_client(key)
            .delete()
            .into_future()
            .await
            .map(|r| ())
            .map_err(|e| CloudError::Azure(e))
    }

    async fn copy_object(
        &self,
        src_key: &str,
        dest_key: &str,
        opts: CopyObjectOptions,
    ) -> StdResult<(), CloudError> {
        let az_client = self.storage.container_client().await?;
        let source_url = format!(
            "https://{}.blob.core.windows.net/{}/{}",
            &self.account_name, &self.container_name, src_key
        );
        let url = Url::parse(&source_url)
            .map_err(|e| CloudError::Other(format!("parse source url failed: {}", &source_url)))?;
        let mut builder = az_client.blob_client(dest_key).copy(url);
        if let Some(class) = &opts.storage_class {
            // TODO: set storage class.
        }

        if !opts.tags.is_empty() {}
        builder
            .into_future()
            .await
            .map(|r| ())
            .map_err(|e| CloudError::Azure(e))
    }

    async fn put_object(
        &self,
        key: &str,
        data: Bytes,
        opts: PutObjectOptions,
    ) -> StdResult<(), CloudError> {
        let az_client = self.storage.container_client().await?;
        let mut builder = az_client.blob_client(key).put_block_blob(data);
        if !opts.tags.is_empty() {
            let mut tags = HashMap::with_capacity(opts.tags.len());
            for tag in &opts.tags {
                tags.insert(tag.key.as_str(), tag.value.as_str());
            }
            builder = builder.tags(tags);
        }
        // if let Some(checksum) = opts.checksum {
        //     // TODO:
        // }
        if let Some(class) = &opts.storage_class {}
        builder
            .into_future()
            .await
            .map(|_| ())
            .map_err(|e| CloudError::Azure(e))
    }

    async fn get_object(
        &self,
        key: &str,
        opts: GetObjectOptions,
    ) -> StdResult<GetObjectResponse, CloudError> {
        let az_client = self.storage.container_client().await?;
        let mut builder = az_client.blob_client(key).get();
        // the range is define https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-the-range-header-for-blob-service-operations
        // Azure only support: "start-end" or "start-" two format, but not "..-10" like
        // aws.
        builder = match (opts.start_off, opts.end_off) {
            (Some(s), Some(e)) => builder.range(s..e),
            (Some(s), None) => builder.range(s..),
            (None, None) => builder,
            (None, Some(e)) => {
                return Err(CloudError::Other(format!(
                    "range '..{}' is not supported by azure",
                    e
                )));
            }
        };
        // While ther builder returns a stream, but it actually only contains 1
        // response.
        match builder.into_stream().next().await {
            Some(Ok(resp)) => {
                let data_len = resp.blob.properties.content_length;
                let data = Pin::new(Box::new(
                    resp.data.map(|r| r.map_err(|e| CloudError::Azure(e))),
                ));
                Ok(GetObjectResponse { data, data_len })
            }
            Some(Err(e)) => Err(CloudError::Azure(e)),
            None => Err(CloudError::NotFound(format!("file '{}' not found", key))),
        }
    }

    async fn is_removed(&self, key: &str) -> StdResult<bool, CloudError> {
        let tags = self.get_tags(key).await?;
        Ok(tags.iter().any(|t| t.is_deleted()))
    }

    async fn exist(&self, key: &str) -> StdResult<bool, CloudError> {
        let az_client = self.storage.container_client().await?;
        az_client
            .blob_client(key)
            .exists()
            .await
            .map_err(|e| CloudError::Azure(e))
    }

    async fn size(&self, key: &str) -> StdResult<u64, CloudError> {
        let az_client = self.storage.container_client().await?;
        az_client
            .blob_client(key)
            .get_properties()
            .into_future()
            .await
            .map(|resp| resp.blob.properties.content_length)
            .map_err(|e| CloudError::Azure(e))
    }

    async fn get_tags(&self, key: &str) -> StdResult<Vec<Tag>, CloudError> {
        let az_client = self.storage.container_client().await?;
        az_client
            .blob_client(key)
            .get_tags()
            .into_future()
            .await
            .map(|resp| resp.tags.into_iter().map(|(k, v)| Tag::new(k, v)).collect())
            .map_err(|e| CloudError::Azure(e))
    }

    fn support_permenant_remove(&self) -> bool {
        false
    }

    fn vendor_name(&self) -> &str {
        "azure"
    }
}

fn access_tier_to_storage_class(tier: Option<&str>) -> String {
    match tier {
        // TODO: fix the real class.
        Some("Hot") => crate::dfs::s3::STORAGE_CLASS_DEFAULT.to_string(),
        Some("Cool") => crate::dfs::s3::STORAGE_CLASS_DEFAULT.to_string(),
        Some("Archive") => crate::dfs::s3::STORAGE_CLASS_DEFAULT.to_string(),
        _ => crate::dfs::s3::STORAGE_CLASS_DEFAULT.to_string(),
    }
}
