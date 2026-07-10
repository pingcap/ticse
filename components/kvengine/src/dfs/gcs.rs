// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeMap, convert::TryInto, fmt, io::Write, path::Path, sync::Arc,
    time::SystemTime,
};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use engine_traits::{GetObjectOptions, ListObjectContent, ObjectCacheWithHook, ObjectStorage};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use hyper::{Body, Client, Request, client::HttpConnector};
use hyper_tls::HttpsConnector;
use serde::{
    Deserialize as _,
    de::{DeserializeOwned, Error as _},
};
use tame_gcs::Scopes;
use tame_oauth::gcp::{TokenOrRequest, TokenProvider, TokenProviderWrapper};
use tikv_util::{config::ReadableSize, sys::thread::ThreadBuildWrapper, time::Limiter};
use tokio::runtime::Runtime;

use super::{
    DFSConfig, DFSConnOptions, Dfs, Error, KVENGINE_DFS_THROUGHPUT, MetricsFileType,
    MultipartUploadPart, Options, StorageClass, Tagging, build_read_speed_limiter,
    get_file_type_from_key,
};

const MAX_MULTIPART_PART_NUMBER: u64 = 10_000;
const GC_MARKER: &str = "tikv-cloud-engine-deleted";

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsObjectMetadata {
    #[serde(default)]
    name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_number_from_string")]
    generation: i64,
    #[serde(default, deserialize_with = "deserialize_number_from_string")]
    metageneration: i64,
    #[serde(default)]
    updated: Option<DateTime<Utc>>,
    #[serde(default)]
    storage_class: Option<String>,
    #[serde(default, deserialize_with = "deserialize_number_from_string")]
    size: u64,
    #[serde(
        default,
        rename = "metadata",
        deserialize_with = "deserialize_null_as_default"
    )]
    custom: BTreeMap<String, String>,
}

impl GcsObjectMetadata {
    fn is_marked_for_gc(&self) -> bool {
        self.custom.get(GC_MARKER).map(String::as_str) == Some("true")
    }

    fn gc_patch_body(&mut self, marked: bool) -> super::Result<Vec<u8>> {
        self.custom
            .insert(GC_MARKER.to_string(), marked.to_string());
        serde_json::to_vec(&serde_json::json!({ "metadata": self.custom }))
            .map_err(|err| Error::Other(format!("serialize GCS metadata patch: {}", err)))
    }

    fn require_preconditions(&self, key: &str) -> super::Result<()> {
        if self.generation <= 0 || self.metageneration <= 0 {
            return Err(Error::Other(format!(
                "GCS metadata for {} is missing generation preconditions",
                key
            )));
        }
        Ok(())
    }

    fn into_list_content(self) -> super::Result<ListObjectContent> {
        Ok(ListObjectContent {
            key: self
                .name
                .ok_or_else(|| Error::Other("GCS list item has no name".to_string()))?,
            last_modified: self
                .updated
                .ok_or_else(|| Error::Other("GCS list item has no updated time".to_string()))?
                .to_rfc3339(),
            storage_class: self.storage_class.unwrap_or_default(),
            size: self.size,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsListResponse {
    #[serde(default)]
    items: Vec<GcsObjectMetadata>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcsRewriteResponse {
    #[serde(default)]
    done: bool,
    #[serde(default)]
    rewrite_token: Option<String>,
}

#[derive(Deserialize)]
struct InitiateMultipartUploadResult {
    #[serde(rename = "UploadId")]
    upload_id: String,
}

#[derive(Serialize)]
#[serde(rename = "CompleteMultipartUpload")]
struct CompleteMultipartUpload {
    #[serde(rename = "Part")]
    parts: Vec<CompleteMultipartUploadPart>,
}

#[derive(Serialize)]
struct CompleteMultipartUploadPart {
    #[serde(rename = "$unflatten=PartNumber")]
    part_number: u64,
    #[serde(rename = "$unflatten=ETag")]
    e_tag: String,
}

#[derive(Deserialize)]
struct CompleteMultipartUploadResult {
    #[serde(rename = "ETag")]
    _e_tag: String,
}

fn deserialize_number_from_string<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: DeserializeOwned + Default + std::str::FromStr,
    T::Err: std::fmt::Display,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StringOrNumber<T> {
        String(String),
        Number(T),
    }

    match StringOrNumber::<T>::deserialize(deserializer)? {
        StringOrNumber::String(value) => value.parse().map_err(D::Error::custom),
        StringOrNumber::Number(value) => Ok(value),
    }
}

fn deserialize_null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Clone)]
pub struct GcsFs {
    core: Arc<GcsFsCore>,
}

impl GcsFs {
    pub fn new_from_config(config: DFSConfig) -> Self {
        Self::try_new_with_auth(config, None)
            .unwrap_or_else(|err| panic!("failed to initialize GCS DFS with ADC: {}", err))
    }

    #[cfg(test)]
    fn new_for_test(config: DFSConfig, token: &str) -> super::Result<Self> {
        if token.is_empty() {
            return Err(Error::Other("GCS test token is required".to_string()));
        }
        let authorization = HeaderValue::from_str(&format!("Bearer {}", token))
            .map_err(|err| Error::Other(format!("invalid GCS test token: {}", err)))?;
        Self::try_new_with_auth(config, Some(GcsAuth::Static(authorization)))
    }

    fn try_new_with_auth(config: DFSConfig, auth: Option<GcsAuth>) -> super::Result<Self> {
        if config.s3_bucket.is_empty() {
            return Err(Error::Other("GCS bucket is required".to_string()));
        }
        if !config.s3_key_id.is_empty() || !config.s3_secret_key.is_empty() {
            return Err(Error::Other(
                "GCS uses ADC; S3 HMAC key ID and secret must be empty".to_string(),
            ));
        }
        if !config.azure.endpoint.is_empty() || !config.azure.exotic_endpoint.is_empty() {
            return Err(Error::Other(
                "GCS does not support S3/Azure endpoint overrides or exotic sources".to_string(),
            ));
        }
        let endpoint = if config.s3_endpoint.is_empty() {
            String::new()
        } else {
            url::Url::parse(&config.s3_endpoint)
                .map_err(|err| Error::Other(format!("invalid GCS endpoint: {}", err)))?
                .to_string()
        };
        let auth = match auth {
            Some(auth) => auth,
            None => adc_auth(
                TokenProviderWrapper::get_default_provider()
                    .map_err(|err| Error::Other(format!("load GCS ADC: {}", err)))?,
            )?,
        };
        Ok(Self {
            core: Arc::new(GcsFsCore::new(
                config.s3_bucket,
                normalize_prefix(&config.prefix),
                endpoint,
                auth,
                config.conn_options,
                config.read_only,
                config.max_read_throughput,
            )?),
        })
    }

    fn bucket(&self) -> &str {
        &self.core.bucket
    }

    fn prefix(&self) -> &str {
        &self.core.prefix
    }

    fn endpoint(&self) -> &str {
        &self.core.endpoint
    }
}

fn adc_auth(provider: Option<TokenProviderWrapper>) -> super::Result<GcsAuth> {
    provider
        .map(|provider| GcsAuth::Adc(Arc::new(provider)))
        .ok_or_else(|| Error::Other("GCS ADC is unavailable".to_string()))
}

impl fmt::Debug for GcsFs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GcsFs")
            .field("bucket", &self.bucket())
            .field("prefix", &self.prefix())
            .field("endpoint", &self.endpoint())
            .finish_non_exhaustive()
    }
}

enum GcsAuth {
    Adc(Arc<TokenProviderWrapper>),
    #[cfg(test)]
    Static(HeaderValue),
}

struct GcsFsCore {
    client: Client<HttpsConnector<HttpConnector>, Body>,
    auth: GcsAuth,
    bucket: String,
    prefix: String,
    endpoint: String,
    runtime: Option<Runtime>,
    options: DFSConnOptions,
    read_only: bool,
    read_speed_limiter: Option<Limiter>,
}

impl GcsFsCore {
    fn new(
        bucket: String,
        prefix: String,
        endpoint: String,
        auth: GcsAuth,
        options: DFSConnOptions,
        read_only: bool,
        max_read_throughput: ReadableSize,
    ) -> super::Result<Self> {
        let mut connector = HttpConnector::new();
        connector.enforce_http(false);
        connector.set_connect_timeout(Some(options.conn_timeout.0));
        connector.set_keepalive(Some(options.keep_alive_duration.0));
        let client = Client::builder()
            .pool_idle_timeout(options.pool_idle_timeout.0)
            .build(HttpsConnector::new_with_connector(connector));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("gcs-fs")
            .enable_all()
            .with_sys_hooks()
            .build()
            .map_err(|err| Error::Other(format!("build GCS runtime: {}", err)))?;
        Ok(Self {
            client,
            auth,
            bucket,
            prefix,
            endpoint,
            runtime: Some(runtime),
            options,
            read_only,
            read_speed_limiter: build_read_speed_limiter(max_read_throughput),
        })
    }

    async fn authorization(&self) -> super::Result<HeaderValue> {
        #[cfg(not(test))]
        let GcsAuth::Adc(provider) = &self.auth;
        #[cfg(test)]
        let provider = match &self.auth {
            GcsAuth::Static(value) => return Ok(value.clone()),
            GcsAuth::Adc(provider) => provider,
        };
        let token = match provider
            .get_token(&[Scopes::ReadWrite])
            .map_err(|err| Error::Other(format!("get GCS ADC token: {}", err)))?
        {
            TokenOrRequest::Token(token) => token,
            TokenOrRequest::Request {
                request,
                scope_hash,
                ..
            } => {
                let response = self
                    .client
                    .request(to_hyper_request(request)?)
                    .await
                    .map_err(|err| Error::Other(format!("request GCS ADC token: {}", err)))?;
                if !response.status().is_success() {
                    return Err(Error::Other(format!(
                        "request GCS ADC token returned HTTP {}",
                        response.status()
                    )));
                }
                let (parts, body) = response.into_parts();
                let body = hyper::body::to_bytes(body)
                    .await
                    .map_err(|err| Error::Other(format!("read GCS ADC token: {}", err)))?;
                provider
                    .parse_token_response(scope_hash, to_oauth_response(parts, body)?)
                    .map_err(|err| Error::Other(format!("parse GCS ADC token: {}", err)))?
            }
        };
        let value: http1::HeaderValue = token
            .try_into()
            .map_err(|err| Error::Other(format!("format GCS ADC token: {}", err)))?;
        HeaderValue::from_bytes(value.as_bytes())
            .map_err(|err| Error::Other(format!("format GCS authorization header: {}", err)))
    }

    async fn execute(&self, spec: RequestSpec) -> super::Result<GcsResponse> {
        let mut retry_count = 0;
        loop {
            match self.execute_once(&spec).await {
                Ok(response)
                    if is_retryable_status(response.status)
                        && retry_count < self.options.max_retry_count => {}
                Ok(response) => return Ok(response),
                Err(error)
                    if is_retryable_transport_error(&error)
                        && retry_count < self.options.max_retry_count => {}
                Err(error) => return Err(error),
            }
            retry_count += 1;
            let multiplier = 2u32.saturating_pow(retry_count);
            tokio::time::sleep(self.options.retry_sleep_interval.0 * multiplier).await;
        }
    }

    async fn execute_once(&self, spec: &RequestSpec) -> super::Result<GcsResponse> {
        let uri = replace_google_endpoint(&self.endpoint, &spec.url)
            .map_err(|err| Error::Other(format!("replace GCS endpoint: {}", err)))?;
        let mut builder = Request::builder().method(spec.method.clone()).uri(&uri);
        for (name, value) in &spec.headers {
            builder = builder.header(name, value);
        }
        let mut request = builder
            .body(Body::from(spec.body.clone()))
            .map_err(|err| Error::Other(format!("build GCS request: {}", err)))?;
        request
            .headers_mut()
            .insert(http::header::AUTHORIZATION, self.authorization().await?);

        let body_megabytes = ((spec.body.len() as u64 + (1 << 20) - 1) >> 20) as u32;
        let dispatch_timeout =
            self.options.dispatch_timeout.0 + self.options.write_timeout_per_mb.0 * body_megabytes;
        let response = tokio::time::timeout(dispatch_timeout, self.client.request(request))
            .await
            .map_err(|_| Error::Other(format!("GCS request timed out: {} {}", spec.method, uri)))?
            .map_err(|err| Error::Hyper(format!("{} {}: {}", spec.method, uri, err)))?;
        let (parts, body) = response.into_parts();
        let body = tokio::time::timeout(
            self.options.read_body_timeout.0,
            hyper::body::to_bytes(body),
        )
        .await
        .map_err(|_| {
            Error::Other(format!(
                "GCS response body timed out: {} {}",
                spec.method, uri
            ))
        })?
        .map_err(|err| Error::Hyper(format!("read GCS response body: {}", err)))?;
        Ok(GcsResponse {
            status: parts.status,
            headers: parts.headers,
            body,
        })
    }

    async fn metadata(&self, key: &str) -> super::Result<Option<GcsObjectMetadata>> {
        let response = self
            .execute(RequestSpec::new(
                Method::GET,
                json_object_url(&self.bucket, key, false)
                    .map_err(|err| gcs_error("build metadata URL", err))?,
            ))
            .await?;
        if response.status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = response.require_success("get object metadata")?;
        serde_json::from_slice(&response.body)
            .map(Some)
            .map_err(|err| gcs_error("parse object metadata", err))
    }

    async fn get_object(&self, key: &str, options: GetObjectOptions) -> super::Result<Bytes> {
        let mut url = url::Url::parse(
            &json_object_url(&self.bucket, key, false)
                .map_err(|err| gcs_error("build download URL", err))?,
        )
        .map_err(|err| gcs_error("parse download URL", err))?;
        url.query_pairs_mut().append_pair("alt", "media");
        let mut request = RequestSpec::new(Method::GET, url.to_string());
        if !options.is_full_range() {
            request.headers.insert(
                http::header::RANGE,
                HeaderValue::from_str(&format!("bytes={}", options.range_string()))
                    .map_err(|err| gcs_error("build range header", err))?,
            );
        }
        let response = self.execute(request).await?;
        if response.status == StatusCode::NOT_FOUND {
            return Err(Error::NoSuchKey(key.to_string()));
        }
        let response = response.require_success("download object")?;
        if let Some(limiter) = &self.read_speed_limiter {
            let delay = limiter.consume_duration(response.body.len());
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
        KVENGINE_DFS_THROUGHPUT
            .gcs
            .get
            .get(MetricsFileType::from(get_file_type_from_key(key)))
            .inc_by(response.body.len() as u64);
        Ok(response.body)
    }

    async fn put_object(
        &self,
        key: &str,
        data: Bytes,
        storage_class: StorageClass,
    ) -> super::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let boundary = "tikv-cloud-engine-gcs";
        let metadata = serde_json::to_vec(&serde_json::json!({
            "name": key,
            "storageClass": gcs_storage_class(storage_class),
        }))
        .map_err(|err| gcs_error("serialize upload metadata", err))?;
        let mut body = BytesMut::with_capacity(metadata.len() + data.len() + 256);
        body.extend_from_slice(format!("--{}\r\n", boundary).as_bytes());
        body.extend_from_slice(b"Content-Type: application/json; charset=UTF-8\r\n\r\n");
        body.extend_from_slice(&metadata);
        body.extend_from_slice(format!("\r\n--{}\r\n", boundary).as_bytes());
        body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
        body.extend_from_slice(&data);
        body.extend_from_slice(format!("\r\n--{}--\r\n", boundary).as_bytes());

        let mut url = json_bucket_url(&self.bucket, true)
            .map_err(|err| gcs_error("build upload URL", err))?;
        url.query_pairs_mut().append_pair("uploadType", "multipart");
        let mut request = RequestSpec::new(Method::POST, url.to_string());
        request.headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_str(&format!("multipart/related; boundary={}", boundary))
                .map_err(|err| gcs_error("build upload content type", err))?,
        );
        request.body = body.freeze();
        self.execute(request)
            .await?
            .require_success("upload object")?;
        KVENGINE_DFS_THROUGHPUT
            .gcs
            .put
            .get(MetricsFileType::from(get_file_type_from_key(key)))
            .inc_by(data.len() as u64);
        Ok(())
    }

    async fn delete_object(&self, key: &str) -> super::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let response = self
            .execute(RequestSpec::new(
                Method::DELETE,
                json_object_url(&self.bucket, key, false)
                    .map_err(|err| gcs_error("build delete URL", err))?,
            ))
            .await?;
        if response.status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        response.require_success("delete object")?;
        Ok(())
    }

    async fn set_gc_marker(&self, key: &str, marked: bool) -> super::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let mut precondition_retries = 0;
        loop {
            let mut metadata = self
                .metadata(key)
                .await?
                .ok_or_else(|| Error::NoSuchKey(key.to_string()))?;
            metadata.require_preconditions(key)?;
            if metadata.is_marked_for_gc() == marked {
                return Ok(());
            }
            let mut url = url::Url::parse(
                &json_object_url(&self.bucket, key, false)
                    .map_err(|err| gcs_error("build metadata patch URL", err))?,
            )
            .map_err(|err| gcs_error("parse metadata patch URL", err))?;
            url.query_pairs_mut()
                .append_pair("ifGenerationMatch", &metadata.generation.to_string())
                .append_pair(
                    "ifMetagenerationMatch",
                    &metadata.metageneration.to_string(),
                );
            let mut request = RequestSpec::new(Method::PATCH, url.to_string());
            request.headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            request.body = Bytes::from(metadata.gc_patch_body(marked)?);
            let response = self.execute(request).await?;
            if response.status == StatusCode::PRECONDITION_FAILED {
                if marked {
                    return Err(Error::Other(format!(
                        "GCS metadata for {} changed while marking for GC; object was preserved",
                        key
                    )));
                }
                if precondition_retries < self.options.max_retry_count {
                    precondition_retries += 1;
                    continue;
                }
            }
            if response.status == StatusCode::NOT_FOUND {
                return Err(Error::NoSuchKey(key.to_string()));
            }
            response.require_success("patch object GC metadata")?;
            return Ok(());
        }
    }

    async fn permanently_remove_if_marked_before(
        &self,
        key: &str,
        cutoff: SystemTime,
    ) -> super::Result<bool> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let metadata = match self.metadata(key).await? {
            Some(metadata) => metadata,
            None => return Ok(false),
        };
        metadata.require_preconditions(key)?;
        let updated = metadata
            .updated
            .ok_or_else(|| Error::Other(format!("GCS metadata for {} has no updated time", key)))?;
        if !should_permanently_delete(
            metadata.custom.get(GC_MARKER).map(String::as_str),
            updated.into(),
            cutoff,
        ) {
            return Ok(false);
        }
        let response = self
            .execute(RequestSpec::new(
                Method::DELETE,
                conditional_delete_url(
                    &self.bucket,
                    key,
                    metadata.generation,
                    metadata.metageneration,
                )
                .map_err(|err| gcs_error("build conditional delete URL", err))?,
            ))
            .await?;
        if matches!(
            response.status,
            StatusCode::NOT_FOUND | StatusCode::PRECONDITION_FAILED
        ) {
            return Ok(false);
        }
        response.require_success("conditionally delete object")?;
        Ok(true)
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> super::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        let full_prefix = format!("{}/{}", self.prefix, prefix.unwrap_or_default());
        let full_start_after = format!("{}{}", full_prefix, start_after);
        let mut url =
            json_bucket_url(&self.bucket, false).map_err(|err| gcs_error("build list URL", err))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("prefix", &full_prefix);
            if !start_after.is_empty() {
                query.append_pair("startOffset", &full_start_after);
            }
            if let Some(max_keys) = max_keys {
                query.append_pair("maxResults", &max_keys.saturating_add(1).to_string());
            }
        }
        let response = self
            .execute(RequestSpec::new(Method::GET, url.to_string()))
            .await?
            .require_success("list objects")?;
        let raw: GcsListResponse = serde_json::from_slice(&response.body)
            .map_err(|err| gcs_error("parse object list", err))?;
        let mut objects = raw
            .items
            .into_iter()
            .filter(|item| item.name.as_deref() != Some(full_start_after.as_str()))
            .map(GcsObjectMetadata::into_list_content)
            .collect::<super::Result<Vec<_>>>()?;
        let over_limit = max_keys
            .map(|limit| objects.len() > limit as usize)
            .unwrap_or(false);
        if let Some(limit) = max_keys {
            objects.truncate(limit as usize);
        }
        let has_more = raw.next_page_token.is_some() || over_limit;
        let next_start_after = has_more.then(|| {
            objects
                .last()
                .and_then(|item| item.key.strip_prefix(&full_prefix))
                .unwrap_or_default()
                .to_string()
        });
        Ok((objects, has_more, next_start_after))
    }

    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> super::Result<Vec<String>> {
        let full_prefix = format!("{}/{}", self.prefix, prefix);
        let mut url = json_bucket_url(&self.bucket, false)
            .map_err(|err| gcs_error("build folder list URL", err))?;
        url.query_pairs_mut()
            .append_pair("prefix", &full_prefix)
            .append_pair("delimiter", delimiter.unwrap_or("/"));
        let response = self
            .execute(RequestSpec::new(Method::GET, url.to_string()))
            .await?
            .require_success("list folders")?;
        let raw: GcsListResponse = serde_json::from_slice(&response.body)
            .map_err(|err| gcs_error("parse folder list", err))?;
        Ok(raw.prefixes)
    }

    async fn rewrite_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_storage_class: Option<&str>,
    ) -> super::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        if source_key.contains("://") || target_key.contains("://") {
            return Err(Error::Other(
                "GCS cross-provider or exotic-source copy is unsupported".to_string(),
            ));
        }
        let source_key = source_key
            .strip_prefix(&format!("{}/", self.bucket))
            .unwrap_or(source_key);
        if !source_key.starts_with(&format!("{}/", self.prefix))
            || !target_key.starts_with(&format!("{}/", self.prefix))
        {
            return Err(Error::Other(
                "GCS rewrite only supports objects in the configured bucket and prefix".to_string(),
            ));
        }
        let base_url = rewrite_url(&self.bucket, source_key, target_key)
            .map_err(|err| gcs_error("build rewrite URL", err))?;
        let body = match target_storage_class {
            Some(storage_class) => Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "storageClass": storage_class,
                }))
                .map_err(|err| gcs_error("serialize rewrite metadata", err))?,
            ),
            None => Bytes::new(),
        };
        let mut rewrite_token: Option<String> = None;
        loop {
            let mut url =
                url::Url::parse(&base_url).map_err(|err| gcs_error("parse rewrite URL", err))?;
            if let Some(token) = &rewrite_token {
                url.query_pairs_mut().append_pair("rewriteToken", token);
            }
            let mut request = RequestSpec::new(Method::POST, url.to_string());
            request.body = body.clone();
            if !request.body.is_empty() {
                request.headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
            }
            let response = self
                .execute(request)
                .await?
                .require_success("rewrite object")?;
            let response: GcsRewriteResponse = serde_json::from_slice(&response.body)
                .map_err(|err| gcs_error("parse rewrite response", err))?;
            if response.done {
                return Ok(());
            }
            rewrite_token = Some(response.rewrite_token.ok_or_else(|| {
                Error::Other("GCS rewrite response is incomplete without a token".to_string())
            })?);
        }
    }

    async fn begin_multipart_upload(&self, key: &str) -> super::Result<String> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut url = url::Url::parse(
            &xml_object_url(&self.bucket, &full_key)
                .map_err(|err| gcs_error("build multipart begin URL", err))?,
        )
        .map_err(|err| gcs_error("parse multipart begin URL", err))?;
        url.set_query(Some("uploads"));
        let response = self
            .execute(RequestSpec::new(Method::POST, url.to_string()))
            .await?
            .require_success("begin multipart upload")?;
        let response: InitiateMultipartUploadResult =
            quick_xml::de::from_reader(response.body.as_ref())
                .map_err(|err| gcs_error("parse multipart begin response", err))?;
        if response.upload_id.is_empty() {
            return Err(Error::Other(
                "GCS multipart begin response has no upload ID".to_string(),
            ));
        }
        Ok(response.upload_id)
    }

    async fn upload_multipart_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
    ) -> super::Result<MultipartUploadPart> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        if part_number == 0 || part_number > MAX_MULTIPART_PART_NUMBER {
            return Err(Error::Other(format!(
                "invalid GCS multipart part number {}",
                part_number
            )));
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut url = url::Url::parse(
            &xml_object_url(&self.bucket, &full_key)
                .map_err(|err| gcs_error("build multipart part URL", err))?,
        )
        .map_err(|err| gcs_error("parse multipart part URL", err))?;
        url.query_pairs_mut()
            .append_pair("partNumber", &part_number.to_string())
            .append_pair("uploadId", upload_id);
        let mut request = RequestSpec::new(Method::PUT, url.to_string());
        request.body = data;
        request.headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        let response = self
            .execute(request)
            .await?
            .require_success("upload multipart part")?;
        let e_tag = response
            .headers
            .get(http::header::ETAG)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| Error::Other("GCS multipart part response has no ETag".to_string()))?
            .to_string();
        Ok(MultipartUploadPart {
            part_number,
            e_tag,
            checksum_crc32: None,
        })
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> super::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let parts = validate_multipart_parts(parts).map_err(Error::Other)?;
        let body = quick_xml::se::to_string(&CompleteMultipartUpload {
            parts: parts
                .into_iter()
                .map(|part| CompleteMultipartUploadPart {
                    part_number: part.part_number,
                    e_tag: part.e_tag,
                })
                .collect(),
        })
        .map_err(|err| gcs_error("serialize multipart completion", err))?;
        let full_key = format!("{}/{}", self.prefix, key);
        let mut url = url::Url::parse(
            &xml_object_url(&self.bucket, &full_key)
                .map_err(|err| gcs_error("build multipart completion URL", err))?,
        )
        .map_err(|err| gcs_error("parse multipart completion URL", err))?;
        url.query_pairs_mut().append_pair("uploadId", upload_id);
        let mut request = RequestSpec::new(Method::POST, url.to_string());
        request.body = Bytes::from(body);
        request.headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml"),
        );
        let response = self
            .execute(request)
            .await?
            .require_success("complete multipart upload")?;
        let _: CompleteMultipartUploadResult =
            quick_xml::de::from_reader(response.body.as_ref())
                .map_err(|err| gcs_error("parse multipart completion response", err))?;
        Ok(())
    }

    async fn abort_multipart_upload(&self, key: &str, upload_id: &str) -> super::Result<()> {
        if self.read_only {
            return Err(Error::ReadOnly);
        }
        let full_key = format!("{}/{}", self.prefix, key);
        let mut url = url::Url::parse(
            &xml_object_url(&self.bucket, &full_key)
                .map_err(|err| gcs_error("build multipart abort URL", err))?,
        )
        .map_err(|err| gcs_error("parse multipart abort URL", err))?;
        url.query_pairs_mut().append_pair("uploadId", upload_id);
        self.execute(RequestSpec::new(Method::DELETE, url.to_string()))
            .await?
            .require_success("abort multipart upload")?;
        Ok(())
    }
}

impl Drop for GcsFsCore {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            std::thread::spawn(|| drop(runtime));
        }
    }
}

impl ObjectStorage for GcsFs {
    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> Result<(), String> {
        self.get_runtime()
            .block_on(futures::future::try_join_all(objects.into_iter().map(
                |(key, data)| async move {
                    self.core
                        .put_object(
                            &format!("{}/{}", self.prefix(), key),
                            data,
                            StorageClass::Default,
                        )
                        .await
                        .map_err(|err| format!("put {} failed: {}", key, err))
                },
            )))
            .map(|_| ())
    }

    fn get_objects(
        &self,
        keys: Vec<(String, GetObjectOptions)>,
        cache: Option<&ObjectCacheWithHook>,
    ) -> Result<Vec<(String, Bytes)>, String> {
        let cache = cache.cloned();
        self.get_runtime()
            .block_on(futures::future::try_join_all(keys.into_iter().map(
                |(key, options)| {
                    let cache = cache.clone();
                    async move {
                        let full_key = format!("{}/{}", self.prefix(), key);
                        let data = self
                            .get_object_with_cache(full_key, key.clone(), options, cache.as_ref())
                            .await
                            .map_err(|err| format!("get {} failed: {}", key, err))?;
                        Ok((key, data))
                    }
                },
            )))
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, Option<String>), String> {
        self.get_runtime()
            .block_on(self.core.list(start_after, prefix, max_keys))
            .map(|(objects, _, next)| (objects, next))
            .map_err(|err| format!("list failed: {}", err))
    }
}

#[async_trait]
impl Dfs for GcsFs {
    async fn exists(&self, file_id: u64, options: Options) -> super::Result<bool> {
        self.exist(
            self.file_key(file_id, options.file_type),
            file_id.to_string(),
        )
        .await
    }

    async fn size(&self, file_id: u64, options: Options) -> super::Result<u64> {
        self.object_size(
            self.file_key(file_id, options.file_type),
            file_id.to_string(),
        )
        .await
    }

    async fn read_file(&self, file_id: u64, options: Options) -> super::Result<Bytes> {
        self.get_object(
            self.file_key(file_id, options.file_type),
            file_id.to_string(),
            GetObjectOptions {
                start_off: Some(options.start_off),
                end_off: options.end_off,
            },
        )
        .await
    }

    async fn read_file_with_size_hint(
        &self,
        file_id: u64,
        _file_size: u64,
        options: Options,
    ) -> super::Result<Bytes> {
        self.read_file(file_id, options).await
    }

    async fn create(&self, file_id: u64, data: Bytes, options: Options) -> super::Result<()> {
        self.core
            .put_object(
                &self.file_key(file_id, options.file_type),
                data,
                StorageClass::Default,
            )
            .await
    }

    async fn remove(&self, file_id: u64, file_len: Option<u64>, options: Options) {
        if let Err(err) = self.mark_for_gc(file_id, file_len, options).await {
            error!("failed to mark GCS object for GC: {}", err);
        }
    }

    async fn mark_for_gc(
        &self,
        file_id: u64,
        _file_len: Option<u64>,
        options: Options,
    ) -> super::Result<()> {
        self.core
            .set_gc_marker(&self.file_key(file_id, options.file_type), true)
            .await
    }

    async fn permanently_remove(&self, _file_id: u64, _options: Options) -> super::Result<()> {
        Err(Error::Other(
            "GCS file removal requires permanently_remove_if_marked_before".to_string(),
        ))
    }

    async fn permanently_remove_if_marked_before(
        &self,
        file_id: u64,
        options: Options,
        cutoff: SystemTime,
    ) -> super::Result<bool> {
        self.core
            .permanently_remove_if_marked_before(&self.file_key(file_id, options.file_type), cutoff)
            .await
    }

    fn get_runtime(&self) -> &Runtime {
        self.core.runtime.as_ref().unwrap()
    }

    fn get_prefix(&self) -> String {
        self.prefix().to_string()
    }

    fn get_storage_name(&self) -> String {
        self.bucket().to_string()
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> super::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        self.core.list(start_after, prefix, max_keys).await
    }

    async fn get_object(
        &self,
        key: String,
        _file_name: String,
        options: GetObjectOptions,
    ) -> super::Result<Bytes> {
        self.core.get_object(&key, options).await
    }

    async fn get_object_to_path(
        &self,
        key: String,
        file_name: String,
        options: GetObjectOptions,
        path: &Path,
    ) -> super::Result<u64> {
        let data = self.get_object(key, file_name, options).await?;
        let mut file = std::fs::File::create(path)?;
        file.write_all(&data)?;
        Ok(data.len() as u64)
    }

    async fn put_object(&self, key: String, data: Bytes, _file_name: String) -> super::Result<()> {
        self.core
            .put_object(&key, data, StorageClass::Default)
            .await
    }

    async fn put_object_with_storage_class(
        &self,
        key: String,
        data: Bytes,
        _file_name: String,
        storage_class: StorageClass,
    ) -> super::Result<()> {
        self.core.put_object(&key, data, storage_class).await
    }

    async fn exist(&self, key: String, _file_name: String) -> super::Result<bool> {
        Ok(self.core.metadata(&key).await?.is_some())
    }

    async fn retain_file(&self, file_key: &str) -> super::Result<()> {
        self.core.set_gc_marker(file_key, false).await
    }

    async fn delete_object(&self, key: String, _file_name: String) -> super::Result<()> {
        self.core.delete_object(&key).await
    }

    async fn object_size(&self, key: String, _file_name: String) -> super::Result<u64> {
        self.core
            .metadata(&key)
            .await?
            .map(|metadata| metadata.size)
            .ok_or(Error::NoSuchKey(key))
    }

    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> super::Result<Vec<String>> {
        self.core.list_folders(prefix, delimiter).await
    }

    async fn is_removed(&self, file_key: &str) -> super::Result<bool> {
        self.core
            .metadata(file_key)
            .await?
            .map(|metadata| metadata.is_marked_for_gc())
            .ok_or_else(|| Error::NoSuchKey(file_key.to_string()))
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, Option<String>), String> {
        ObjectStorage::list_objects(self, start_after, prefix, max_keys)
    }

    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> Result<(), String> {
        ObjectStorage::put_objects(self, objects)
    }

    async fn begin_upload(&self, key: &str) -> Result<String, String> {
        self.core
            .begin_multipart_upload(key)
            .await
            .map_err(|err| err.to_string())
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
    ) -> Result<MultipartUploadPart, String> {
        self.core
            .upload_multipart_part(key, upload_id, part_number, data)
            .await
            .map_err(|err| err.to_string())
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> Result<(), String> {
        self.core
            .complete_multipart_upload(key, upload_id, parts)
            .await
            .map_err(|err| err.to_string())
    }

    async fn abort_multipart_upload(&self, key: &str, upload_id: &str) -> Result<(), String> {
        self.core
            .abort_multipart_upload(key, upload_id)
            .await
            .map_err(|err| err.to_string())
    }

    async fn raw_copy_object(
        &self,
        source_key: &str,
        target_key: &str,
        target_tagging: Option<&Tagging>,
        target_storage_class: Option<&str>,
    ) -> super::Result<()> {
        if target_tagging.is_some() {
            return Err(Error::Other(
                "GCS raw copy does not support S3 target tagging".to_string(),
            ));
        }
        self.core
            .rewrite_object(source_key, target_key, target_storage_class)
            .await
    }
}

#[derive(Clone)]
struct RequestSpec {
    method: Method,
    url: String,
    headers: HeaderMap,
    body: Bytes,
}

impl RequestSpec {
    fn new(method: Method, url: String) -> Self {
        Self {
            method,
            url,
            headers: HeaderMap::new(),
            body: Bytes::new(),
        }
    }
}

struct GcsResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl GcsResponse {
    fn require_success(self, operation: &str) -> super::Result<Self> {
        if self.status.is_success() {
            return Ok(self);
        }
        Err(Error::Other(format!(
            "GCS {} returned HTTP {}",
            operation, self.status
        )))
    }
}

fn gcs_error(operation: &str, error: impl fmt::Display) -> Error {
    Error::Other(format!("GCS {}: {}", operation, error))
}

fn to_hyper_request(request: http1::Request<Vec<u8>>) -> super::Result<Request<Body>> {
    let (parts, body) = request.into_parts();
    let mut builder = Request::builder()
        .method(parts.method.as_str())
        .uri(parts.uri.to_string());
    for (name, value) in &parts.headers {
        builder = builder.header(name.as_str(), value.as_bytes());
    }
    builder
        .body(Body::from(body))
        .map_err(|err| Error::Other(format!("build GCS ADC request: {}", err)))
}

fn to_oauth_response(
    parts: http::response::Parts,
    body: Bytes,
) -> super::Result<http1::Response<Bytes>> {
    let mut builder = http1::Response::builder().status(parts.status.as_u16());
    for (name, value) in &parts.headers {
        builder = builder.header(name.as_str(), value.as_bytes());
    }
    builder
        .body(body)
        .map_err(|err| Error::Other(format!("build GCS ADC response: {}", err)))
}

fn normalize_prefix(prefix: &str) -> String {
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        "default".to_string()
    } else {
        prefix.to_string()
    }
}

fn replace_google_endpoint(endpoint: &str, request_url: &str) -> Result<String, url::ParseError> {
    if endpoint.is_empty() {
        return Ok(request_url.to_string());
    }

    let request = url::Url::parse(request_url)?;
    let mut target = url::Url::parse(endpoint)?;
    target.set_path(request.path());
    target.set_query(request.query());
    target.set_fragment(None);
    Ok(target.to_string())
}

fn json_object_url(bucket: &str, object: &str, upload: bool) -> Result<String, url::ParseError> {
    let mut url = json_bucket_url(bucket, upload)?;
    url.path_segments_mut()
        .expect("GCS JSON URL is a base URL")
        .push(object);
    Ok(url.to_string())
}

fn json_bucket_url(bucket: &str, upload: bool) -> Result<url::Url, url::ParseError> {
    let base = if upload {
        "https://www.googleapis.com/upload/storage/v1/b/"
    } else {
        "https://www.googleapis.com/storage/v1/b/"
    };
    let mut url = url::Url::parse(base)?;
    url.path_segments_mut()
        .expect("GCS JSON URL is a base URL")
        .pop_if_empty()
        .push(bucket)
        .push("o");
    Ok(url)
}

fn xml_object_url(bucket: &str, object: &str) -> Result<String, url::ParseError> {
    let mut url = url::Url::parse("https://storage.googleapis.com/")?;
    let mut path = url.path_segments_mut().expect("GCS XML URL is a base URL");
    path.pop_if_empty();
    path.push(bucket);
    for segment in object.split('/') {
        path.push(segment);
    }
    drop(path);
    Ok(url.to_string())
}

fn conditional_delete_url(
    bucket: &str,
    object: &str,
    generation: i64,
    metageneration: i64,
) -> Result<String, url::ParseError> {
    let mut url = url::Url::parse(&json_object_url(bucket, object, false)?)?;
    url.query_pairs_mut()
        .append_pair("ifGenerationMatch", &generation.to_string())
        .append_pair("ifMetagenerationMatch", &metageneration.to_string());
    Ok(url.to_string())
}

fn rewrite_url(bucket: &str, source: &str, target: &str) -> Result<String, url::ParseError> {
    let mut url = json_bucket_url(bucket, false)?;
    url.path_segments_mut()
        .expect("GCS rewrite URL is a base URL")
        .push(source)
        .push("rewriteTo")
        .push("b")
        .push(bucket)
        .push("o")
        .push(target);
    Ok(url.to_string())
}

fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

fn is_retryable_transport_error(error: &Error) -> bool {
    matches!(error, Error::Hyper(_))
        || matches!(error, Error::Other(message) if message.contains("timed out"))
}

fn gcs_storage_class(storage_class: StorageClass) -> &'static str {
    match storage_class {
        StorageClass::Default | StorageClass::Standard | StorageClass::IntelligentTiering => {
            "STANDARD"
        }
        StorageClass::InfrequentAccess => "NEARLINE",
        StorageClass::GlacierInstantRetrieval => "ARCHIVE",
    }
}

fn validate_multipart_parts(
    mut parts: Vec<MultipartUploadPart>,
) -> Result<Vec<MultipartUploadPart>, String> {
    if parts.is_empty() {
        return Err("multipart upload requires at least one part".to_string());
    }
    if parts.iter().any(|part| {
        part.part_number == 0
            || part.part_number > MAX_MULTIPART_PART_NUMBER
            || part.e_tag.is_empty()
    }) {
        return Err("multipart upload contains an invalid part".to_string());
    }

    parts.sort_unstable_by_key(|part| part.part_number);
    if parts
        .windows(2)
        .any(|pair| pair[0].part_number == pair[1].part_number)
    {
        return Err("multipart upload contains duplicate part numbers".to_string());
    }
    Ok(parts)
}

fn should_permanently_delete(
    deleted_marker: Option<&str>,
    updated: SystemTime,
    cutoff: SystemTime,
) -> bool {
    deleted_marker == Some("true") && updated < cutoff
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        convert::Infallible,
        sync::{Arc, Mutex},
        thread,
        time::{Duration, SystemTime},
    };

    use hyper::{
        Response, Server,
        service::{make_service_fn, service_fn},
    };
    use tokio::sync::oneshot;

    use super::*;

    #[derive(Clone, Debug)]
    struct CapturedRequest {
        method: Method,
        uri: String,
        authorization: Option<String>,
        headers: HeaderMap,
        body: Bytes,
    }

    struct MockResponse {
        status: StatusCode,
        headers: Vec<(&'static str, &'static str)>,
        body: &'static str,
    }

    struct MockServer {
        endpoint: String,
        requests: Arc<Mutex<Vec<CapturedRequest>>>,
        shutdown: Option<oneshot::Sender<()>>,
        thread: Option<thread::JoinHandle<()>>,
    }

    impl MockServer {
        fn start(responses: Vec<MockResponse>) -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            let request_log = requests.clone();
            let thread = thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async move {
                    let service = make_service_fn(move |_| {
                        let request_log = request_log.clone();
                        let responses = responses.clone();
                        async move {
                            Ok::<_, Infallible>(service_fn(move |request: Request<Body>| {
                                let request_log = request_log.clone();
                                let responses = responses.clone();
                                async move {
                                    let (parts, body) = request.into_parts();
                                    let body = hyper::body::to_bytes(body).await.unwrap();
                                    request_log.lock().unwrap().push(CapturedRequest {
                                        method: parts.method,
                                        uri: parts.uri.to_string(),
                                        authorization: parts
                                            .headers
                                            .get(http::header::AUTHORIZATION)
                                            .and_then(|value| value.to_str().ok())
                                            .map(str::to_string),
                                        headers: parts.headers,
                                        body,
                                    });
                                    let response = responses
                                        .lock()
                                        .unwrap()
                                        .pop_front()
                                        .expect("unexpected GCS mock request");
                                    let mut builder = Response::builder().status(response.status);
                                    for (name, value) in response.headers {
                                        builder = builder.header(name, value);
                                    }
                                    Ok::<_, Infallible>(
                                        builder.body(Body::from(response.body)).unwrap(),
                                    )
                                }
                            }))
                        }
                    });
                    Server::from_tcp(listener)
                        .unwrap()
                        .serve(service)
                        .with_graceful_shutdown(async {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .unwrap();
                });
            });
            Self {
                endpoint: format!("http://{}", address),
                requests,
                shutdown: Some(shutdown_tx),
                thread: Some(thread),
            }
        }
    }

    impl Drop for MockServer {
        fn drop(&mut self) {
            if let Some(shutdown) = self.shutdown.take() {
                let _ = shutdown.send(());
            }
            if let Some(thread) = self.thread.take() {
                thread.join().unwrap();
            }
        }
    }

    fn mock_config(endpoint: &str) -> DFSConfig {
        DFSConfig {
            backend: "gcs".to_string(),
            s3_bucket: "bucket-a".to_string(),
            prefix: "tenant-a".to_string(),
            s3_endpoint: endpoint.to_string(),
            conn_options: DFSConnOptions {
                max_retry_count: 1,
                retry_sleep_interval: tikv_util::config::ReadableDuration(Duration::ZERO),
                ..DFSConnOptions::default()
            },
            ..DFSConfig::default()
        }
    }

    #[test]
    fn test_dispatch_attaches_bearer_token_and_retries_transient_status() {
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::SERVICE_UNAVAILABLE,
                headers: vec![],
                body: "temporary",
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: "ok",
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();
        let response = gcs
            .core
            .runtime
            .as_ref()
            .unwrap()
            .block_on(gcs.core.execute(RequestSpec::new(
                Method::GET,
                json_object_url("bucket-a", "a", false).unwrap(),
            )))
            .unwrap();

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.body, "ok");
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests
                .iter()
                .all(|request| request.authorization.as_deref() == Some("Bearer secret-token"))
        );
    }

    #[test]
    fn test_permission_error_is_not_retried_or_leaked() {
        let server = MockServer::start(vec![MockResponse {
            status: StatusCode::FORBIDDEN,
            headers: vec![],
            body: "denied",
        }]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        let error = gcs
            .get_runtime()
            .block_on(gcs.core.metadata("tenant-a/a"))
            .unwrap_err();

        assert!(error.to_string().contains("HTTP 403"));
        assert!(!error.to_string().contains("secret-token"));
        assert_eq!(server.requests.lock().unwrap().len(), 1);
    }

    #[test]
    fn test_adc_provider_caches_and_refreshes_expired_token() {
        let provider = tame_oauth::gcp::MetadataServerProvider::new(None);
        let scopes = [Scopes::ReadWrite];
        let scope_hash = match provider.get_token(&scopes).unwrap() {
            TokenOrRequest::Request { scope_hash, .. } => scope_hash,
            TokenOrRequest::Token(_) => panic!("new ADC provider unexpectedly had a token"),
        };
        let token_response = |expires_in| {
            http1::Response::builder()
                .status(http1::StatusCode::OK)
                .body(format!(
                    r#"{{"access_token":"adc-token","token_type":"Bearer","expires_in":{}}}"#,
                    expires_in
                ))
                .unwrap()
        };

        provider
            .parse_token_response(scope_hash, token_response(3600))
            .unwrap();
        assert!(matches!(
            provider.get_token(&scopes).unwrap(),
            TokenOrRequest::Token(_)
        ));

        provider
            .parse_token_response(scope_hash, token_response(0))
            .unwrap();
        assert!(matches!(
            provider.get_token(&scopes).unwrap(),
            TokenOrRequest::Request { .. }
        ));
    }

    #[test]
    fn test_gc_precondition_failure_never_deletes_changed_object() {
        let old_metadata = r#"{
            "name":"tenant-a/00/a.sst",
            "generation":"7",
            "metageneration":"11",
            "updated":"2020-01-01T00:00:00Z",
            "storageClass":"STANDARD",
            "size":"42",
            "metadata":{"owner":"tenant-a","tikv-cloud-engine-deleted":"true"}
        }"#;
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: old_metadata,
            },
            MockResponse {
                status: StatusCode::PRECONDITION_FAILED,
                headers: vec![],
                body: "changed",
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        let deleted = gcs
            .core
            .runtime
            .as_ref()
            .unwrap()
            .block_on(gcs.permanently_remove_if_marked_before(
                1,
                super::super::Options::default(),
                SystemTime::now(),
            ))
            .unwrap();

        assert!(!deleted);
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, Method::GET);
        assert_eq!(requests[1].method, Method::DELETE);
        let delete = url::Url::parse(&format!("{}{}", server.endpoint, requests[1].uri)).unwrap();
        let query = delete.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(query.get("ifGenerationMatch").unwrap(), "7");
        assert_eq!(query.get("ifMetagenerationMatch").unwrap(), "11");
    }

    #[test]
    fn test_gc_deletes_only_current_marked_object_after_grace_cutoff() {
        let marked = r#"{
            "generation":"7","metageneration":"11",
            "updated":"2020-01-01T00:00:00Z","size":"42",
            "metadata":{"tikv-cloud-engine-deleted":"true"}
        }"#;
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: marked,
            },
            MockResponse {
                status: StatusCode::NO_CONTENT,
                headers: vec![],
                body: "",
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        let deleted = gcs
            .get_runtime()
            .block_on(gcs.permanently_remove_if_marked_before(
                1,
                Options::default(),
                SystemTime::now(),
            ))
            .unwrap();

        assert!(deleted);
        assert_eq!(server.requests.lock().unwrap().len(), 2);

        let retained_server = MockServer::start(vec![MockResponse {
            status: StatusCode::OK,
            headers: vec![],
            body: r#"{
                "generation":"7","metageneration":"12",
                "updated":"2020-01-01T00:00:00Z","size":"42",
                "metadata":{"tikv-cloud-engine-deleted":"false"}
            }"#,
        }]);
        let retained =
            GcsFs::new_for_test(mock_config(&retained_server.endpoint), "secret-token").unwrap();
        let deleted = retained
            .get_runtime()
            .block_on(retained.permanently_remove_if_marked_before(
                1,
                Options::default(),
                SystemTime::now(),
            ))
            .unwrap();
        assert!(!deleted);
        assert_eq!(retained_server.requests.lock().unwrap().len(), 1);
    }

    #[test]
    fn test_mark_for_gc_preserves_metadata_and_uses_both_preconditions() {
        let metadata = r#"{
            "name":"tenant-a/00/a.sst",
            "generation":"7",
            "metageneration":"11",
            "updated":"2026-07-10T00:00:00Z",
            "size":"42",
            "metadata":{"owner":"tenant-a"}
        }"#;
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: metadata,
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: metadata,
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        gcs.get_runtime()
            .block_on(gcs.mark_for_gc(1, None, Options::default()))
            .unwrap();

        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].method, Method::PATCH);
        let patch = serde_json::from_slice::<serde_json::Value>(&requests[1].body).unwrap();
        assert_eq!(patch["metadata"]["owner"], "tenant-a");
        assert_eq!(patch["metadata"][GC_MARKER], "true");
        let url = url::Url::parse(&format!("{}{}", server.endpoint, requests[1].uri)).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(query.get("ifGenerationMatch").unwrap(), "7");
        assert_eq!(query.get("ifMetagenerationMatch").unwrap(), "11");
    }

    #[test]
    fn test_concurrent_retain_wins_over_gc_mark() {
        let metadata = r#"{
            "name":"tenant-a/00/a.sst",
            "generation":"7",
            "metageneration":"11",
            "updated":"2026-07-10T00:00:00Z",
            "size":"42",
            "metadata":{"tikv-cloud-engine-deleted":"false"}
        }"#;
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: metadata,
            },
            MockResponse {
                status: StatusCode::PRECONDITION_FAILED,
                headers: vec![],
                body: "retained concurrently",
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        let error = gcs
            .get_runtime()
            .block_on(gcs.mark_for_gc(1, None, Options::default()))
            .unwrap_err();

        assert!(error.to_string().contains("object was preserved"));
        assert_eq!(server.requests.lock().unwrap().len(), 2);
    }

    #[test]
    fn test_retain_refetches_after_concurrent_metadata_change() {
        let metadata_11 = r#"{
            "generation":"7","metageneration":"11",
            "updated":"2026-07-10T00:00:00Z","size":"42",
            "metadata":{"owner":"tenant-a","tikv-cloud-engine-deleted":"true"}
        }"#;
        let metadata_12 = r#"{
            "generation":"7","metageneration":"12",
            "updated":"2026-07-10T00:00:01Z","size":"42",
            "metadata":{"owner":"tenant-a","tikv-cloud-engine-deleted":"true"}
        }"#;
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: metadata_11,
            },
            MockResponse {
                status: StatusCode::PRECONDITION_FAILED,
                headers: vec![],
                body: "changed",
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: metadata_12,
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: metadata_12,
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        gcs.get_runtime()
            .block_on(gcs.retain_file("tenant-a/00/a.sst"))
            .unwrap();

        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        let second_patch = serde_json::from_slice::<serde_json::Value>(&requests[3].body).unwrap();
        assert_eq!(second_patch["metadata"][GC_MARKER], "false");
        assert_eq!(second_patch["metadata"]["owner"], "tenant-a");
    }

    #[test]
    fn test_create_range_read_and_exclusive_list() {
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: "{}",
            },
            MockResponse {
                status: StatusCode::PARTIAL_CONTENT,
                headers: vec![],
                body: "bcd",
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: r#"{
                    "items":[
                        {"name":"tenant-a/sst/a","updated":"2026-07-10T00:00:00Z","size":"1","storageClass":"STANDARD"},
                        {"name":"tenant-a/sst/b","updated":"2026-07-10T00:00:01Z","size":"2","storageClass":"ARCHIVE"}
                    ],
                    "nextPageToken":"more"
                }"#,
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        gcs.get_runtime()
            .block_on(gcs.put_object(
                "tenant-a/data".to_string(),
                Bytes::from_static(b"abcdef"),
                "data".to_string(),
            ))
            .unwrap();
        let data = gcs
            .get_runtime()
            .block_on(gcs.get_object(
                "tenant-a/data".to_string(),
                "data".to_string(),
                GetObjectOptions {
                    start_off: Some(1),
                    end_off: Some(4),
                },
            ))
            .unwrap();
        let (objects, has_more, next) = gcs
            .get_runtime()
            .block_on(Dfs::list(&gcs, "a", Some("sst/"), Some(1)))
            .unwrap();

        assert_eq!(data, "bcd");
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].key, "tenant-a/sst/b");
        assert_eq!(objects[0].storage_class, "ARCHIVE");
        assert!(has_more);
        assert_eq!(next.as_deref(), Some("b"));

        let requests = server.requests.lock().unwrap();
        assert!(
            requests[0]
                .body
                .windows(b"abcdef".len())
                .any(|window| window == b"abcdef")
        );
        assert_eq!(
            requests[1].headers.get(http::header::RANGE).unwrap(),
            "bytes=1-3"
        );
        let list_url = url::Url::parse(&format!("{}{}", server.endpoint, requests[2].uri)).unwrap();
        let query = list_url.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(query.get("startOffset").unwrap(), "tenant-a/sst/a");
        assert_eq!(query.get("maxResults").unwrap(), "2");
    }

    #[test]
    fn test_size_hint_reads_without_metadata_request() {
        let server = MockServer::start(vec![MockResponse {
            status: StatusCode::OK,
            headers: vec![],
            body: "abc",
        }]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        let data = gcs
            .get_runtime()
            .block_on(gcs.read_file_with_size_hint(1, 3, Options::default()))
            .unwrap();

        assert_eq!(data, "abc");
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].uri.contains("alt=media"));
    }

    #[test]
    fn test_remote_cache_wrapper_falls_back_to_gcs() {
        let server = MockServer::start(vec![MockResponse {
            status: StatusCode::OK,
            headers: vec![],
            body: "from-gcs",
        }]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();
        let security_manager =
            security::SecurityManager::new(&security::SecurityConfig::default()).unwrap();
        let http_client = Arc::new(
            security_manager
                .http_client(hyper::Client::builder())
                .unwrap(),
        );
        let cached = super::super::RemoteCachedDfs::new(
            Arc::new(gcs),
            "unused".to_string(),
            http_client,
            Duration::from_secs(1),
        );

        let data = cached
            .get_runtime()
            .block_on(cached.read_file(1, Options::default()))
            .unwrap();

        assert_eq!(data, "from-gcs");
        assert_eq!(server.requests.lock().unwrap().len(), 1);
    }

    #[test]
    fn test_rewrite_continues_and_multipart_preserves_etags() {
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: r#"{"done":false,"rewriteToken":"next-token"}"#,
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: r#"{"done":true}"#,
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: "<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>",
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![("etag", "\"part-1\"")],
                body: "",
            },
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: "<CompleteMultipartUploadResult><ETag>\"final\"</ETag></CompleteMultipartUploadResult>",
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        gcs.get_runtime()
            .block_on(gcs.raw_copy_object("tenant-a/a", "tenant-a/b", None, None))
            .unwrap();
        let upload_id = gcs
            .get_runtime()
            .block_on(gcs.begin_upload("large"))
            .unwrap();
        let part = gcs
            .get_runtime()
            .block_on(gcs.upload_part("large", &upload_id, 1, Bytes::from_static(b"part-data")))
            .unwrap();
        gcs.get_runtime()
            .block_on(gcs.complete_multipart_upload("large", &upload_id, vec![part.clone()]))
            .unwrap();

        assert_eq!(upload_id, "upload-1");
        assert_eq!(part.e_tag, "\"part-1\"");
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert!(requests[1].uri.contains("rewriteToken=next-token"));
        let completion = std::str::from_utf8(&requests[4].body).unwrap();
        assert!(
            completion.contains("<PartNumber>1</PartNumber>"),
            "{}",
            completion
        );
        assert!(
            completion.contains("<ETag>&quot;part-1&quot;</ETag>"),
            "{}",
            completion
        );
    }

    #[test]
    fn test_multipart_abort_uses_upload_id() {
        let server = MockServer::start(vec![
            MockResponse {
                status: StatusCode::OK,
                headers: vec![],
                body: "<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>",
            },
            MockResponse {
                status: StatusCode::NO_CONTENT,
                headers: vec![],
                body: "",
            },
        ]);
        let gcs = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();

        let upload_id = gcs
            .get_runtime()
            .block_on(gcs.begin_upload("large"))
            .unwrap();
        gcs.get_runtime()
            .block_on(gcs.abort_multipart_upload("large", &upload_id))
            .unwrap();

        let requests = server.requests.lock().unwrap();
        assert_eq!(requests[1].method, Method::DELETE);
        assert!(requests[1].uri.contains("uploadId=upload-1"));
    }

    #[test]
    fn test_new_for_test_validates_and_normalizes_config() {
        let config = DFSConfig {
            backend: "gcs".to_string(),
            s3_bucket: "bucket-a".to_string(),
            prefix: "/tenant-a/".to_string(),
            s3_endpoint: "http://127.0.0.1:4443".to_string(),
            ..DFSConfig::default()
        };

        let gcs = GcsFs::new_for_test(config, "test-token").unwrap();

        assert_eq!(gcs.bucket(), "bucket-a");
        assert_eq!(gcs.prefix(), "tenant-a");
        assert_eq!(gcs.endpoint(), "http://127.0.0.1:4443/");

        let default_endpoint = GcsFs::new_for_test(
            DFSConfig {
                backend: "gcs".to_string(),
                s3_bucket: "bucket-a".to_string(),
                prefix: "tenant-a".to_string(),
                ..DFSConfig::default()
            },
            "test-token",
        )
        .unwrap();
        assert_eq!(default_endpoint.endpoint(), "");
    }

    #[test]
    fn test_new_for_test_rejects_missing_bucket_and_invalid_endpoint() {
        let adc_error = adc_auth(None).err().unwrap();
        assert!(adc_error.to_string().contains("ADC is unavailable"));

        let err = GcsFs::new_for_test(DFSConfig::default(), "test-token").unwrap_err();
        assert!(err.to_string().contains("GCS bucket is required"));

        let config = DFSConfig {
            s3_bucket: "bucket-a".to_string(),
            s3_endpoint: "://invalid".to_string(),
            ..DFSConfig::default()
        };
        let err = GcsFs::new_for_test(config, "test-token").unwrap_err();
        assert!(err.to_string().contains("invalid GCS endpoint"));

        let hmac = DFSConfig {
            s3_bucket: "bucket-a".to_string(),
            s3_key_id: "hmac-key".to_string(),
            ..DFSConfig::default()
        };
        let err = GcsFs::new_for_test(hmac, "test-token").unwrap_err();
        assert!(err.to_string().contains("GCS uses ADC"));

        let exotic = DFSConfig {
            s3_bucket: "bucket-a".to_string(),
            azure: super::super::DFSAzureConfig {
                exotic_endpoint: "https://other.example.com".to_string(),
                ..super::super::DFSAzureConfig::default()
            },
            ..DFSConfig::default()
        };
        let err = GcsFs::new_for_test(exotic, "test-token").unwrap_err();
        assert!(err.to_string().contains("exotic sources"));
    }

    #[test]
    fn test_read_only_rejects_mutations_before_http_and_exotic_copy_is_explicit() {
        let server = MockServer::start(vec![]);
        let mut config = mock_config(&server.endpoint);
        config.read_only = true;
        let read_only = GcsFs::new_for_test(config, "secret-token").unwrap();

        let put = read_only.get_runtime().block_on(read_only.put_object(
            "tenant-a/data".to_string(),
            Bytes::from_static(b"data"),
            "data".to_string(),
        ));
        assert!(matches!(put, Err(Error::ReadOnly)));
        assert!(server.requests.lock().unwrap().is_empty());

        let writable = GcsFs::new_for_test(mock_config(&server.endpoint), "secret-token").unwrap();
        let copy = writable.get_runtime().block_on(writable.raw_copy_object(
            "other-bucket/tenant-a/data",
            "tenant-a/copied",
            None,
            None,
        ));
        assert!(
            copy.unwrap_err()
                .to_string()
                .contains("configured bucket and prefix")
        );
        assert!(server.requests.lock().unwrap().is_empty());
    }

    #[test]
    fn test_normalize_prefix() {
        assert_eq!(normalize_prefix(""), "default");
        assert_eq!(normalize_prefix("tenant-a/"), "tenant-a");
        assert_eq!(normalize_prefix("/tenant-a"), "tenant-a");
    }

    #[test]
    fn test_replace_google_endpoint() {
        assert_eq!(
            replace_google_endpoint(
                "http://127.0.0.1:4443",
                "https://www.googleapis.com/storage/v1/b/bucket/o/object?alt=json",
            )
            .unwrap(),
            "http://127.0.0.1:4443/storage/v1/b/bucket/o/object?alt=json"
        );
        assert_eq!(
            replace_google_endpoint("", "https://storage.googleapis.com/bucket/object").unwrap(),
            "https://storage.googleapis.com/bucket/object"
        );
    }

    #[test]
    fn test_retryable_status() {
        for status in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            assert!(is_retryable_status(status));
        }
        for status in [
            StatusCode::BAD_REQUEST,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::NOT_FOUND,
        ] {
            assert!(!is_retryable_status(status));
        }
    }

    #[test]
    fn test_gcs_storage_class_mapping() {
        assert_eq!(gcs_storage_class(StorageClass::Default), "STANDARD");
        assert_eq!(gcs_storage_class(StorageClass::Standard), "STANDARD");
        assert_eq!(
            gcs_storage_class(StorageClass::InfrequentAccess),
            "NEARLINE"
        );
        assert_eq!(
            gcs_storage_class(StorageClass::GlacierInstantRetrieval),
            "ARCHIVE"
        );
        assert_eq!(
            gcs_storage_class(StorageClass::IntelligentTiering),
            "STANDARD"
        );
    }

    #[test]
    fn test_validate_multipart_parts_sorts_and_rejects_invalid_input() {
        let parts = validate_multipart_parts(vec![
            MultipartUploadPart {
                part_number: 2,
                e_tag: "\"part-2\"".to_string(),
                checksum_crc32: None,
            },
            MultipartUploadPart {
                part_number: 1,
                e_tag: "\"part-1\"".to_string(),
                checksum_crc32: None,
            },
        ])
        .unwrap();
        assert_eq!(parts[0].part_number, 1);
        assert_eq!(parts[1].part_number, 2);

        validate_multipart_parts(vec![]).unwrap_err();
        validate_multipart_parts(vec![MultipartUploadPart {
            part_number: 0,
            e_tag: "\"part\"".to_string(),
            checksum_crc32: None,
        }])
        .unwrap_err();
        validate_multipart_parts(vec![
            MultipartUploadPart {
                part_number: 1,
                e_tag: "\"part-1\"".to_string(),
                checksum_crc32: None,
            },
            MultipartUploadPart {
                part_number: 1,
                e_tag: "\"part-1-again\"".to_string(),
                checksum_crc32: None,
            },
        ])
        .unwrap_err();
    }

    #[test]
    fn test_should_permanently_delete_uses_current_marker_and_update_time() {
        let cutoff = SystemTime::UNIX_EPOCH + Duration::from_secs(100);

        assert!(should_permanently_delete(
            Some("true"),
            SystemTime::UNIX_EPOCH + Duration::from_secs(99),
            cutoff,
        ));
        assert!(!should_permanently_delete(
            Some("false"),
            SystemTime::UNIX_EPOCH + Duration::from_secs(99),
            cutoff,
        ));
        assert!(!should_permanently_delete(
            Some("true"),
            SystemTime::UNIX_EPOCH + Duration::from_secs(100),
            cutoff,
        ));
    }

    #[test]
    fn test_object_urls_encode_keys_and_gc_preconditions() {
        assert_eq!(
            json_object_url("bucket-a", "tenant/a b.sst", false).unwrap(),
            "https://www.googleapis.com/storage/v1/b/bucket-a/o/tenant%2Fa%20b.sst"
        );
        assert_eq!(
            xml_object_url("bucket-a", "tenant/a b.sst").unwrap(),
            "https://storage.googleapis.com/bucket-a/tenant/a%20b.sst"
        );

        let delete = conditional_delete_url("bucket-a", "tenant/a.sst", 7, 11).unwrap();
        let delete = url::Url::parse(&delete).unwrap();
        let query = delete
            .query_pairs()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(query.get("ifGenerationMatch").unwrap(), "7");
        assert_eq!(query.get("ifMetagenerationMatch").unwrap(), "11");
    }

    #[test]
    fn test_metadata_deserialization_preserves_gc_state_and_archive_class() {
        let metadata: GcsObjectMetadata = serde_json::from_str(
            r#"{
                "name":"tenant/a.sst",
                "generation":"7",
                "metageneration":"11",
                "updated":"2026-07-10T01:02:03Z",
                "storageClass":"ARCHIVE",
                "size":"42",
                "metadata":{"owner":"tenant-a","tikv-cloud-engine-deleted":"true"}
            }"#,
        )
        .unwrap();

        assert_eq!(metadata.generation, 7);
        assert_eq!(metadata.metageneration, 11);
        assert_eq!(metadata.size, 42);
        assert_eq!(metadata.storage_class.as_deref(), Some("ARCHIVE"));
        assert_eq!(metadata.custom.get("owner").unwrap(), "tenant-a");
        assert!(metadata.is_marked_for_gc());
    }

    #[test]
    fn test_gc_patch_preserves_unrelated_metadata() {
        let mut metadata: GcsObjectMetadata = serde_json::from_str(
            r#"{
                "generation":"7",
                "metageneration":"11",
                "updated":"2026-07-10T01:02:03Z",
                "size":"42",
                "metadata":{"owner":"tenant-a"}
            }"#,
        )
        .unwrap();

        let body = metadata.gc_patch_body(true).unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(body["metadata"]["owner"], "tenant-a");
        assert_eq!(body["metadata"][GC_MARKER], "true");
        assert!(metadata.is_marked_for_gc());
    }
}
