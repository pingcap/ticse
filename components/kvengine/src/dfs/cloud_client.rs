// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt, io::Error as IoError};

use async_trait::async_trait;
use azure_core::{error::ErrorKind, Error as AzureError};
use bytes::Bytes;
use engine_traits::{GetObjectOptions, ListObjectContent};
use futures::stream::BoxStream;
use rusoto_core::RusotoError;
use thiserror::Error;

pub type CloudResult<T> = Result<T, Error>;

#[derive(Debug)]
pub struct OtherError(String);

impl<T: Into<String>> From<T> for OtherError {
    fn from(value: T) -> Self {
        Self(value.into())
    }
}

impl fmt::Display for OtherError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", &self.0)
    }
}

impl std::error::Error for OtherError {}

#[derive(Debug, Error)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(IoError),
    #[error("Bucket or file {0} not found")]
    NotFound(String),
    #[error("S3 error {0}")]
    S3(RusotoError<OtherError>),
    #[error("Hook error {0}")]
    Hook(String),
    #[error("Other error {0}")]
    Other(String),
    #[error("The specified key {0} does not exist.")]
    NoSuchKey(String),
    #[error("hyper error {0}")]
    Hyper(String),
    #[error("Azure error {0}")]
    Azure(AzureError),
}

impl Error {
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Io(_) => true,
            Error::NotFound(_) => false,
            Error::S3(e) => is_s3_err_retryable(e),
            Error::Hook(_) => false,
            Error::Other(e) => true,
            Error::NoSuchKey(_) => false,
            Error::Hyper(_) => true,
            Error::Azure(e) => is_azure_err_retryable(e),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

pub fn is_s3_err_retryable<E>(err: &RusotoError<E>) -> bool {
    match err {
        RusotoError::Service(_) => true,
        RusotoError::HttpDispatch(_) => true,
        RusotoError::InvalidDnsName(_) => false,
        RusotoError::Credentials(cred) => cred.message.contains("Timeout"),
        RusotoError::Validation(_) => false,
        RusotoError::ParseError(_) => false,
        RusotoError::Unknown(resp) => resp.status.is_server_error(),
        RusotoError::Blocking => false,
    }
}

fn is_azure_err_retryable(err: &AzureError) -> bool {
    match err.kind() {
        ErrorKind::Credential => false,
        ErrorKind::DataConversion => true,
        ErrorKind::HttpResponse { status, .. } => status.is_server_error(),
        ErrorKind::Io => true,
        ErrorKind::MockFramework => false,
        ErrorKind::Other => true,
    }
}

#[derive(Debug, Default, Clone)]
pub struct PutObjectOptions {
    pub storage_class: Option<String>,
    pub tags: Vec<Tag>,
}

#[derive(Debug, Default, Clone)]
pub struct CopyObjectOptions {
    pub storage_class: Option<String>,
    pub tags: Vec<Tag>,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "PascalCase")]
pub struct Tag {
    #[serde(rename = "$unflatten=Key")]
    pub key: String,
    #[serde(rename = "$unflatten=Value")]
    pub value: String,
}

impl Tag {
    pub fn new(key: String, value: String) -> Self {
        Self { key, value }
    }

    pub fn new_deleted() -> Self {
        Self {
            key: "deleted".to_string(),
            value: "true".to_string(),
        }
    }

    pub fn is_deleted(&self) -> bool {
        self.key == "deleted" && self.value == "true"
    }
}

#[async_trait]
pub trait CloudClient: Sync + Send {
    async fn list_folders(&self, prefix: &str, delimiter: &str) -> CloudResult<Vec<String>>;

    async fn list_objects(
        &self,
        start_after: &str, // The key to start after when listing objects (exclusive).
        prefix: &str,
        max_keys: Option<u32>,
    ) -> CloudResult<(Vec<ListObjectContent>, Option<String>)>;

    async fn delete_object(&self, key: &str) -> CloudResult<()>;

    async fn copy_object(
        &self,
        src_key: &str,
        dest_key: &str,
        opts: CopyObjectOptions,
    ) -> CloudResult<()>;

    async fn put_object(&self, key: &str, data: Bytes, opts: PutObjectOptions) -> CloudResult<()>;

    async fn get_object(&self, key: &str, opts: GetObjectOptions)
    -> CloudResult<GetObjectResponse>;

    async fn is_removed(&self, key: &str) -> CloudResult<bool> {
        let tags = self.get_tags(key).await?;
        Ok(tags.iter().any(|t| t.is_deleted()))
    }

    async fn exist(&self, key: &str) -> CloudResult<bool>;

    async fn size(&self, key: &str) -> CloudResult<u64>;

    async fn get_tags(&self, key: &str) -> CloudResult<Vec<Tag>>;

    fn support_permenant_remove(&self) -> bool;

    fn vendor_name(&self) -> &str;
}

pub struct GetObjectResponse {
    pub data: BoxStream<'static, Result<Bytes, Error>>,
    pub data_len: u64,
}

impl fmt::Debug for GetObjectResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GetObjectResponse(data_len: {})", self.data_len)
    }
}
