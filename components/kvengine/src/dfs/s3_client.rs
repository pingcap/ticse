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
use futures::{stream::BoxStream, StreamExt};
use http::StatusCode;
use hyper_tls::HttpsConnector;
use regex::Regex;
use rusoto_core::{
    param::{Params, ServiceParams},
    request::{BufferedHttpResponse, HttpResponse},
    signature::SignedRequest,
    HttpClient, HttpDispatchError, Region, RusotoError,
};
use rusoto_s3::{
    CopyObjectError, DeleteObjectError, GetObjectError, GetObjectTaggingError, HeadObjectError,
    ListObjectsV2Error, PutObjectError,
};
use tikv_util::{time::Instant};

use crate::dfs::{
    self,
    cloud_client::{
        is_s3_err_retryable, CloudClient, CopyObjectOptions, Error as CloudError,
        GetObjectResponse, PutObjectOptions, Tag,
    },
    config::Config,
    Dfs, Error, FileType, MetricsFileType, Options, ReservableWriter,
};

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(300);
const READ_BODY_TIMEOUT: Duration = Duration::from_secs(60);

const AWS_DOMAIN_STRING: &str = "amazonaws";

pub struct S3Client {
    s3c: rusoto_core::Client,
    hostname: String,
    region: Region,
    bucket: String,
    prefix: String,
    virtual_host: bool,
    // `rusoto` uses https by default, but cse uses http as default protocol.
    // this marker indicates the original endpoint has no protocol hence http should be used.
    use_http: bool,
}

impl S3Client {
    fn new_s3_client(
        endpoint: String,
        key_id: String,
        secret_key: String,
        region: String,
        bucket: String,
    ) -> (rusoto_core::Client, String, bool) {
        let mut config = rusoto_core::HttpConfig::new();
        config.read_buf_size(256 * 1024);
        let endpoint = if endpoint.is_empty() {
            format!("http://s3.{}.amazonaws.com", region.as_str())
        } else {
            endpoint
        };
        let use_tls = endpoint.starts_with("https");
        let default_provider = aws::new_credentials_provider_rusoto_wrapper();
        let static_provider =
            rusoto_credential::StaticProvider::new(key_id.clone(), secret_key, None, None);
        let mut http_connector = hyper::client::connect::HttpConnector::new();
        http_connector.set_connect_timeout(Some(CONNECTION_TIMEOUT));
        let s3c = if use_tls {
            let https_connector = HttpsConnector::new_with_connector(http_connector);
            let http_client = HttpClient::from_connector_with_config(https_connector, config);
            if key_id.is_empty() {
                if endpoint.contains(aliyun::DOMAIN_STRING) {
                    let ali_provider = aliyun::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(ali_provider, http_client)
                } else {
                    rusoto_core::Client::new_with(default_provider, http_client)
                }
            } else {
                rusoto_core::Client::new_with(static_provider, http_client)
            }
        } else {
            let http_client = HttpClient::from_connector_with_config(http_connector, config);
            if key_id.is_empty() {
                if endpoint.contains(aliyun::DOMAIN_STRING) {
                    let ali_provider = aliyun::new_credential_provider().unwrap();
                    rusoto_core::Client::new_with(ali_provider, http_client)
                } else {
                    rusoto_core::Client::new_with(default_provider, http_client)
                }
            } else {
                rusoto_core::Client::new_with(static_provider, http_client)
            }
        };
        let no_schema_endpoint = endpoint
            .find("://")
            .map(|p| &endpoint[p + 3..])
            .unwrap_or(&endpoint);
        // local deployed s3 service like minio does not support virtual host
        // addressing, it always has a port defined at the end.
        let virtual_host = !no_schema_endpoint.contains(':');
        let hostname = if virtual_host {
            format!("{}.{}", &bucket, no_schema_endpoint)
        } else {
            no_schema_endpoint.to_string()
        };

        (s3c, hostname, virtual_host)
    }

    pub fn new_from_config(conf: Config) -> Self {
        Self::new(
            conf.prefix,
            conf.s3_endpoint,
            conf.s3_key_id,
            conf.s3_secret_key,
            conf.s3_region,
            conf.s3_bucket,
        )
    }

    #[inline]
    fn new_with_s3_client(
        s3c: rusoto_core::Client,
        hostname: String,
        virtual_host: bool,
        endpoint: String,
        region: String,
        bucket: String,
        mut prefix: String,
    ) -> Self {
        if prefix.is_empty() {
            prefix.push_str("default")
        }
        let use_http = !endpoint.starts_with("https://");
        let region = Region::Custom {
            name: region,
            endpoint,
        };
        Self {
            s3c,
            hostname,
            region,
            bucket,
            prefix,
            virtual_host,
            use_http,
        }
    }

    pub fn new(
        endpoint: String,
        key_id: String,
        secret_key: String,
        region: String,
        bucket: String,
        prefix: String,
    ) -> Self {
        let (rusoto_s3, hostname, virtual_host) = Self::new_s3_client(
            endpoint.clone(),
            key_id,
            secret_key,
            region.clone(),
            bucket.clone(),
        );
        Self::new_with_s3_client(
            rusoto_s3,
            hostname,
            virtual_host,
            endpoint,
            region,
            bucket,
            prefix,
        )
    }

    pub fn get_prefix(&self) -> String {
        self.prefix.clone()
    }

    pub fn get_bucket(&self) -> String {
        self.bucket.clone()
    }

    pub fn is_on_aws(&self) -> bool {
        self.hostname.contains(AWS_DOMAIN_STRING)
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

    fn is_err_not_found<T>(&self, rustoto_err: &RusotoError<T>) -> bool {
        match rustoto_err {
            RusotoError::Unknown(resp) => resp.status == StatusCode::NOT_FOUND,
            _ => false,
        }
    }

    fn new_request(&self, method: &str, key: &str) -> SignedRequest {
        let path = if self.virtual_host {
            format!("/{}", key)
        } else {
            format!("/{}/{}", &self.bucket, key)
        };
        let mut req = SignedRequest::new(method, "s3", &self.region, &path);
        if self.use_http {
            req.scheme = Some("http".to_string());
        }
        req
    }

    fn new_tagging_request(&self, method: &str, key: &str) -> SignedRequest {
        let mut req = self.new_request(method, key);
        let mut params = Params::new();
        params.put_key("tagging");
        req.set_params(params);
        req
    }

    async fn dispatch<E>(
        &self,
        mut req: SignedRequest,
        from_response: fn(BufferedHttpResponse) -> RusotoError<E>,
    ) -> Result<Response, RusotoError<E>> {
        req.set_hostname(Some(self.hostname.clone()));
        let mut resp = self
            .s3c
            .sign_and_dispatch_timeout(req, DISPATCH_TIMEOUT)
            .await?;
        if !resp.status.is_success() {
            let buffered = resp.buffer().await.map_err(RusotoError::HttpDispatch)?;
            return Err(from_response(buffered));
        }
        Ok(Response { resp })
    }

    async fn read_body(&self, resp: &mut Response) -> Result<Bytes, HttpDispatchError> {
        let (writer, _) = self
            .read_body_to_writer(resp, &|| Ok(BytesMut::new().writer()))
            .await?;
        Ok(writer.into_inner().freeze())
    }

    async fn read_body_to_writer<'a, W, F>(
        &self,
        resp: &mut Response,
        build_writer: &'a F,
    ) -> Result<(W, u64 /* read_len */), HttpDispatchError>
    where
        W: ReservableWriter + Send + 'static,
        F: Fn() -> std::io::Result<W> + 'static,
    {
        let mut writer =
            build_writer().map_err(|e| HttpDispatchError::new(format!("build_writer: {:?}", e)))?;
        // Some interfaces may not return Content-Length header, e.g. ListObjects.
        let cap = resp
            .headers
            .get("Content-Length")
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_default();
        debug!("headers: {:?}, cap: {}", resp.headers, cap);
        if cap > 0 {
            writer.reserve_capacity(cap);
        }
        let mut read_len = 0;
        while let Some(res) = tokio::time::timeout(READ_BODY_TIMEOUT, resp.body.next())
            .await
            .map_err(|e| HttpDispatchError::new(format!("read body timeout {:?}", e)))?
        {
            let chunk = res.map_err(|e| HttpDispatchError::new(format!("{:?}", e)))?;
            read_len += chunk.len() as u64;
            writer
                .write_all(&chunk)
                .map_err(|e| HttpDispatchError::new(format!("write_all: {:?}", e)))?;
        }
        if cap > 0 && read_len != cap {
            warn!("content length mismatch";
                "content_length" => cap, "read_len" => read_len);
            debug_assert!(false);
        }
        Ok((writer, read_len))
    }
}

fn to_cloud_error<E>(err: RusotoError<E>, f: impl FnOnce(E) -> CloudError) -> CloudError {
    let e = match err {
        RusotoError::Service(e) => {
            return f(e);
        }
        RusotoError::HttpDispatch(h) => RusotoError::HttpDispatch(h),
        RusotoError::InvalidDnsName(e) => RusotoError::InvalidDnsName(e),
        RusotoError::Credentials(c) => RusotoError::Credentials(c),
        RusotoError::Validation(v) => RusotoError::Validation(v),
        RusotoError::ParseError(p) => RusotoError::ParseError(p),
        RusotoError::Unknown(h) => RusotoError::Unknown(h),
        RusotoError::Blocking => RusotoError::Blocking,
    };
    CloudError::S3(e)
}

#[async_trait]
impl CloudClient for S3Client {
    async fn list_folders(
        &self,
        prefix: &str,
        delimiter: &str,
    ) -> Result<Vec<String>, CloudError> {
        let mut req = self.new_request("GET", "");
        let mut params = Params::new();
        params.put("list-type", "2");
        params.put("start-after", prefix);
        params.put("prefix", prefix);
        params.put("delimiter", delimiter);
        req.set_params(params);
        let mut result = self.dispatch(req, ListObjectsV2Error::from_response).await;
        if result.is_ok() {
            let mut response = result.unwrap();
            let body_res = self.read_body(&mut response).await;
            if body_res.is_ok() {
                let body = body_res.unwrap();
                let body_str = body.to_str().unwrap();
                let list: ListObjects = quick_xml::de::from_str(body_str).unwrap();
                let prefixes = list
                    .common_prefixes
                    .into_iter()
                    .map(|p| p.prefix)
                    .collect::<Vec<_>>();
                return Ok(prefixes);
            } else {
                result = Err(body_res.unwrap_err().into());
            }
        }
        let err = result.unwrap_err();
        if self.is_err_not_found(&err) {
            return Ok(vec![]);
        }
        Err(to_cloud_error(err, |e| {
            CloudError::NotFound(self.bucket.clone())
        }))
    }

    async fn list_objects(
        &self,
        start_after: &str, // The key to start after when listing objects (exclusive).
        prefix: &str,
        max_keys: Option<u32>,
    ) -> Result<(Vec<ListObjectContent>, Option<String>), CloudError> {
        let mut req = self.new_request("GET", "");
        let mut params = Params::new();
        params.put("list-type", "2");
        params.put("start-after", start_after);
        params.put("prefix", prefix);
        if let Some(max_keys) = max_keys {
            params.put("max-keys", &max_keys.to_string());
        }
        req.set_params(params);
        let mut result = self.dispatch(req, ListObjectsV2Error::from_response).await;
        if result.is_ok() {
            let mut response = result.unwrap();
            let body_res = self.read_body(&mut response).await;
            if body_res.is_ok() {
                let body = body_res.unwrap();
                let body_str = body.to_str().unwrap();
                let list: ListObjects = quick_xml::de::from_str(body_str).unwrap();
                let next_start_after = list.is_truncated.then(|| {
                    list.contents.last().unwrap().key.as_str()[prefix.len()..].to_string()
                });

                return Ok((list.contents, next_start_after));
            } else {
                result = Err(body_res.unwrap_err().into());
            }
        }
        let err = result.unwrap_err();
        if self.is_err_not_found(&err) {
            return Ok((vec![], None));
        }

        // ListObjectsV2Error means the bucket does not exists.
        Err(to_cloud_error(err, |e| {
            CloudError::NotFound(self.bucket.clone())
        }))
    }

    async fn delete_object(&self, key: &str) -> Result<(), CloudError> {
        let start_time_with_retry = Instant::now_coarse();
        let start_time = Instant::now_coarse();
        let req = self.new_request("DELETE", key);
        let result = self.dispatch(req, DeleteObjectError::from_response).await;
        if result.is_ok() {
            return Ok(());
        }
        let err = result.unwrap_err();

        Err(to_cloud_error(err, |e| {
            CloudError::S3(RusotoError::Service("DeleteObjectError".into()))
        }))
    }

    async fn copy_object(
        &self,
        src_key: &str,
        dest_key: &str,
        opts: CopyObjectOptions,
    ) -> Result<(), CloudError> {
        let full_source_key = format!("{}/{}", self.bucket, src_key);
        let mut req = self.new_request("PUT", dest_key);
        let CopyObjectOptions {
            storage_class,
            tags,
        } = opts;
        req.add_header("x-amz-copy-source", &full_source_key);
        req.add_header("x-amz-metadata-directive", "REPLACE");
        if !tags.is_empty() {
            req.add_header("x-amz-tagging", &to_url_encoded(&tags));
            req.add_header("x-amz-tagging-directive", "REPLACE");
        }

        if let Some(target_storage_class) = &storage_class {
            if self.is_on_aws() {
                req.add_header("x-amz-storage-class", target_storage_class);
            } else {
                debug!(
                    "{} ignore target_storage_class {} which is not supported by {}",
                    dest_key, target_storage_class, self.hostname
                );
            }
        }
        self.dispatch(req, CopyObjectError::from_response)
            .await
            .map(|_| ())
            .map_err(|e| {
                to_cloud_error(e, |_| {
                    CloudError::S3(RusotoError::Service("ObjectNotInActiveTierError".into()))
                })
            })
    }

    async fn put_object(
        &self,
        key: &str,
        data: Bytes,
        opts: PutObjectOptions,
    ) -> Result<(), CloudError> {
        let PutObjectOptions {
            storage_class,
            tags,
        } = opts;
        let data_len = data.len();
        let start_time = Instant::now();
        let mut req = self.new_request("PUT", key);
        req.add_header("Content-Length", &format!("{}", data.len()));
        if !tags.is_empty() {
            req.add_header("x-amz-tagging", &to_url_encoded(&tags));
        }
        if let Some(storage_class) = &storage_class {
            if self.is_on_aws() {
                req.add_header("x-amz-storage-class", storage_class);
            } else {
                debug!(
                    "{} ignore storage_class {} which is not supported by {}",
                    key, storage_class, self.hostname
                );
            }
        }
        // Calculate checksum for the file. This can be used to ensure the data
        // integrity when saving to dfs (s3 only) and verify the data integrity when
        // getting objects from dfs.
        if self.is_on_aws() {
            let check_sum = crc32fast::hash(&data);
            // `x-amz-checksum-crc32c` value is base64 encoded in big-endian order.
            let checksum = base64::encode(check_sum.to_be_bytes());
            req.add_header("x-amz-checksum-crc32", &checksum);
        } else {
            debug!(
                "{} ignore x-amz-checksum-crc32c which is not supported by {}",
                key, self.hostname
            );
        }
        let data = data.clone();
        let stream = futures::stream::once(async move { Ok(data) });
        req.set_payload_stream(rusoto_core::ByteStream::new(stream));
        self.dispatch(req, PutObjectError::from_response)
            .await
            .map(|_| ())
            .map_err(|e| {
                to_cloud_error(e, |_| {
                    CloudError::S3(RusotoError::Service("PutObjectError".into()))
                })
            })
    }

    async fn get_object(
        &self,
        key: &str,
        opts: GetObjectOptions,
    ) -> Result<GetObjectResponse, CloudError> {
        let mut req = self.new_request("GET", key);
        if !opts.is_full_range() {
            req.add_header("Range", &format!("bytes={}", opts.range_string()));
        }
        let mut result = self.dispatch(req, GetObjectError::from_response).await;
        match result {
            Ok(resp) => {
                // Some interfaces may not return Content-Length header, e.g. ListObjects.
                let data_len = resp
                    .headers
                    .get("Content-Length")
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or_default();
                debug!("headers: {:?}, cap: {}", resp.headers, data_len);
                let data = Pin::new(Box::new(
                    resp.resp.body.map(|r| r.map_err(|e| CloudError::Io(e))),
                ));
                Ok(GetObjectResponse { data, data_len })
            }
            Err(err) => {
                if let RusotoError::Service(GetObjectError::NoSuchKey(err_msg)) = &err {
                    error!("file {} not exist, err msg {}", &key, err_msg);
                    return Err(CloudError::NoSuchKey(format!("file {} not exist,", &key)));
                }
                Err(to_cloud_error(err, |e| match e {
                    GetObjectError::NoSuchKey(err_msg) => {
                        error!("file {} not exist, err msg {}", key, err_msg);
                        CloudError::NoSuchKey(format!("file {} not exist,", key))
                    }
                    GetObjectError::InvalidObjectState(s) => {
                        CloudError::S3(RusotoError::Service(s.into()))
                    }
                }))
            }
        }
    }

    async fn is_removed(&self, file_key: &str) -> Result<bool, CloudError> {
        let tags = self.get_tags(file_key).await?;
        Ok(tags.iter().any(|t| t.is_deleted()))
    }

    async fn exist(&self, key: &str) -> Result<bool, CloudError> {
        let req = self.new_request("HEAD", key);
        let result = self.dispatch(req, HeadObjectError::from_response).await;
        if result.is_ok() {
            return Ok(true);
        }
        let err = result.unwrap_err();
        if let RusotoError::Service(HeadObjectError::NoSuchKey(err_msg)) = &err {
            warn!("file {} not exist, err msg {}", key, err_msg);
            return Ok(false);
        }
        if self.is_err_not_found(&err) {
            warn!("file {} not exist, err {}", key, err.to_string());
            return Ok(false);
        }
        Err(to_cloud_error(err, |e| CloudError::Other(format!("{}", e))))
    }

    async fn size(&self, key: &str) -> Result<u64, CloudError> {
        let req = self.new_request("HEAD", &key);
        let result = self.dispatch(req, HeadObjectError::from_response).await;
        match result {
            Ok(resp) => {
                // Try to parse Content-Length
                match resp
                    .headers
                    .get("Content-Length")
                    .and_then(|v| v.parse::<u64>().ok())
                {
                    Some(len) => Ok(len),
                    None => Err(CloudError::Other(format!(
                        "missing or invalid Content-Length header for file {}",
                        &key
                    ))),
                }
            }
            Err(err) => {
                if self.is_err_not_found(&err) {
                    return Err(CloudError::NoSuchKey(format!("file {} not exist,", key)));
                }

                Err(to_cloud_error(err, |e| match e {
                    HeadObjectError::NoSuchKey(err_msg) => {
                        CloudError::NoSuchKey(format!("file {} not exist,", key))
                    }
                }))
            }
        }
    }

    async fn get_tags(&self, key: &str) -> Result<Vec<Tag>, CloudError> {
        let req = self.new_tagging_request("GET", key);
        let mut result = self
            .dispatch(req, GetObjectTaggingError::from_response)
            .await;
        if result.is_ok() {
            let mut resp = result.unwrap();
            let body_res = self.read_body(&mut resp).await;
            if body_res.is_ok() {
                let body = body_res.unwrap();
                let body_str = body.to_str().unwrap();
                let tagging: Tagging = quick_xml::de::from_str(body_str).unwrap();

                return Ok(tagging.tag_set.tag);
            } else {
                result = Err(body_res.unwrap_err().into());
            }
        }
        Err(to_cloud_error(result.unwrap_err(), |_| {
            CloudError::S3(RusotoError::Service("GetObjectTaggingError".into()))
        }))
    }

    fn support_permenant_remove(&self) -> bool {
        !self.is_on_aws()
    }

    fn vendor_name(&self) -> &str {
        if self.is_on_aws() { "aws" } else { "local" }
    }
}

fn to_url_encoded(tags: &[Tag]) -> String {
    let mut se = url::form_urlencoded::Serializer::new(String::new());
    for tag in tags {
        se.append_pair(&tag.key, &tag.value);
    }
    se.finish()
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
