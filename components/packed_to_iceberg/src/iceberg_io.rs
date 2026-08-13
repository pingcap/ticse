// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Iceberg `FileIO` backed directly by the packed export's DFS handle.

use std::{fmt, sync::Arc};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use engine_traits::GetObjectOptions;
use futures::stream::BoxStream;
use iceberg::{
    Error as IcebergError, ErrorKind as IcebergErrorKind,
    io::{
        FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
        StorageFactory,
    },
};
use kvengine::dfs::{Dfs, MultipartUploadPart};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer, de::Error as SerdeDeserializeError,
    ser::Error as SerdeSerializeError,
};

use crate::data::ObjectLocation;

const MULTIPART_UPLOAD_PART_SIZE: usize = 8 * 1024 * 1024;

fn iceberg_io_error(operation: &'static str, path: &str, error: impl fmt::Display) -> IcebergError {
    IcebergError::new(
        IcebergErrorKind::Unexpected,
        format!("failed to {operation}: {error}"),
    )
    .with_context("path", path.to_owned())
}

fn unsupported(operation: &'static str, path: &str) -> IcebergError {
    IcebergError::new(
        IcebergErrorKind::FeatureUnsupported,
        format!("DFS Iceberg storage does not support {operation}"),
    )
    .with_context("path", path.to_owned())
}

/// A process-local factory that injects the export's existing DFS handle into
/// Iceberg without constructing a second object-store client.
///
/// Iceberg requires storage factories to implement serde's traits. This
/// factory rejects both operations because its DFS handle is process-local.
#[derive(Clone)]
pub(crate) struct DfsStorageFactory {
    dfs: Arc<dyn Dfs>,
}

impl fmt::Debug for DfsStorageFactory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("DfsStorageFactory").finish()
    }
}

impl DfsStorageFactory {
    pub(crate) fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self { dfs }
    }
}

impl Serialize for DfsStorageFactory {
    fn serialize<S>(&self, _serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        Err(S::Error::custom(
            "DfsStorageFactory cannot serialize its process-local DFS handle",
        ))
    }
}

impl<'de> Deserialize<'de> for DfsStorageFactory {
    fn deserialize<D>(_deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Err(D::Error::custom(
            "DfsStorageFactory cannot reconstruct its process-local DFS handle",
        ))
    }
}

#[typetag::serde(name = "PackedExportDfsStorageFactory")]
impl StorageFactory for DfsStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(DfsStorage::new(self.dfs.clone())))
    }
}

#[derive(Clone)]
struct DfsStorage {
    dfs: Arc<dyn Dfs>,
    bucket: String,
}

impl fmt::Debug for DfsStorage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DfsStorage")
            .field("bucket", &self.bucket)
            .finish()
    }
}

impl DfsStorage {
    fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self {
            bucket: dfs.get_storage_name(),
            dfs,
        }
    }

    fn object_key(&self, path: &str) -> iceberg::Result<String> {
        ObjectLocation::from_location_for_s3_bucket(&self.bucket, path)
            .map(|location| location.key())
            .map_err(|error| iceberg_io_error("resolve DFS object location", path, error))
    }

    fn multipart_key(&self, object_key: &str) -> iceberg::Result<String> {
        let prefix = self.dfs.get_prefix();
        let prefix = prefix.trim_matches('/');
        if prefix.is_empty() {
            return Ok(object_key.to_owned());
        }
        let expected_prefix = format!("{prefix}/");
        object_key
            .strip_prefix(&expected_prefix)
            .map(str::to_owned)
            .ok_or_else(|| {
                IcebergError::new(
                    IcebergErrorKind::DataInvalid,
                    "Iceberg object is outside the DFS multipart-upload prefix",
                )
                .with_context("object_key", object_key.to_owned())
                .with_context("dfs_prefix", prefix.to_owned())
            })
    }
}

impl Serialize for DfsStorage {
    fn serialize<S>(&self, _serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        Err(S::Error::custom(
            "DfsStorage cannot serialize its process-local DFS handle",
        ))
    }
}

impl<'de> Deserialize<'de> for DfsStorage {
    fn deserialize<D>(_deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Err(D::Error::custom(
            "DfsStorage cannot reconstruct its process-local DFS handle",
        ))
    }
}

#[async_trait]
#[typetag::serde(name = "PackedExportDfsStorage")]
impl Storage for DfsStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        let key = self.object_key(path)?;
        self.dfs
            .exist(key.clone(), key)
            .await
            .map_err(|error| iceberg_io_error("check DFS object existence", path, error))
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        let key = self.object_key(path)?;
        let size = self
            .dfs
            .object_size(key.clone(), key)
            .await
            .map_err(|error| iceberg_io_error("read DFS object metadata", path, error))?;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        let key = self.object_key(path)?;
        self.dfs
            .get_object(key.clone(), key, GetObjectOptions::default())
            .await
            .map_err(|error| iceberg_io_error("read DFS object", path, error))
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        Err(unsupported("range reads", path))
    }

    async fn write(&self, path: &str, bytes: Bytes) -> iceberg::Result<()> {
        let key = self.object_key(path)?;
        self.dfs
            .put_object(key.clone(), bytes, key)
            .await
            .map_err(|error| iceberg_io_error("write DFS object", path, error))
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        let key = self.object_key(path)?;
        let multipart_key = self.multipart_key(&key)?;
        Ok(Box::new(DfsFileWrite::new(
            self.dfs.clone(),
            key,
            multipart_key,
        )))
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        let key = self.object_key(path)?;
        self.dfs
            .delete_object(key.clone(), key)
            .await
            .map_err(|error| iceberg_io_error("delete DFS object", path, error))
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        Err(unsupported("prefix deletion", path))
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        Err(IcebergError::new(
            IcebergErrorKind::FeatureUnsupported,
            "DFS Iceberg storage does not support streamed deletion",
        ))
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        self.object_key(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        self.object_key(path)?;
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

struct DfsFileWrite {
    dfs: Arc<dyn Dfs>,
    object_key: String,
    multipart_key: String,
    upload_id: Option<String>,
    next_part_number: u64,
    buffered: BytesMut,
    uploaded_parts: Vec<MultipartUploadPart>,
    closed: bool,
}

impl DfsFileWrite {
    fn new(dfs: Arc<dyn Dfs>, object_key: String, multipart_key: String) -> Self {
        Self {
            dfs,
            object_key,
            multipart_key,
            upload_id: None,
            next_part_number: 1,
            buffered: BytesMut::with_capacity(MULTIPART_UPLOAD_PART_SIZE),
            uploaded_parts: Vec::new(),
            closed: false,
        }
    }

    fn ensure_open(&self) -> iceberg::Result<()> {
        if self.closed {
            return Err(IcebergError::new(
                IcebergErrorKind::DataInvalid,
                "cannot use a closed DFS file writer",
            )
            .with_context("object_key", self.object_key.clone()));
        }
        Ok(())
    }

    async fn ensure_upload_started(&mut self) -> iceberg::Result<&str> {
        if self.upload_id.is_none() {
            let upload_id = self
                .dfs
                .begin_upload(&self.multipart_key)
                .await
                .map_err(|error| {
                    iceberg_io_error("begin DFS multipart upload", &self.object_key, error)
                })?;
            self.upload_id = Some(upload_id);
        }
        Ok(self.upload_id.as_deref().unwrap())
    }

    async fn upload_part(&mut self, bytes: Bytes) -> iceberg::Result<()> {
        let upload_id = self.ensure_upload_started().await?.to_owned();
        let part_number = self.next_part_number;
        let part = self
            .dfs
            .upload_part(&self.multipart_key, &upload_id, part_number, bytes)
            .await
            .map_err(|error| iceberg_io_error("upload DFS object part", &self.object_key, error))?;
        self.next_part_number += 1;
        self.uploaded_parts.push(part);
        Ok(())
    }

    async fn abort(&mut self) {
        let Some(upload_id) = self.upload_id.take() else {
            return;
        };
        let _ = self
            .dfs
            .abort_multipart_upload(&self.multipart_key, &upload_id)
            .await;
    }

    async fn fail(&mut self, error: IcebergError) -> IcebergError {
        self.closed = true;
        self.abort().await;
        error
    }
}

impl fmt::Debug for DfsFileWrite {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DfsFileWrite")
            .field("object_key", &self.object_key)
            .field("next_part_number", &self.next_part_number)
            .field("buffered_bytes", &self.buffered.len())
            .field("closed", &self.closed)
            .finish()
    }
}

#[async_trait]
impl FileWrite for DfsFileWrite {
    async fn write(&mut self, mut bytes: Bytes) -> iceberg::Result<()> {
        self.ensure_open()?;
        while !bytes.is_empty() {
            if self.buffered.is_empty() && bytes.len() >= MULTIPART_UPLOAD_PART_SIZE {
                let part = bytes.split_to(MULTIPART_UPLOAD_PART_SIZE);
                if let Err(error) = self.upload_part(part).await {
                    return Err(self.fail(error).await);
                }
                continue;
            }

            let to_buffer = (MULTIPART_UPLOAD_PART_SIZE - self.buffered.len()).min(bytes.len());
            self.buffered.put(bytes.split_to(to_buffer));
            if self.buffered.len() == MULTIPART_UPLOAD_PART_SIZE {
                let part = self.buffered.split().freeze();
                if let Err(error) = self.upload_part(part).await {
                    return Err(self.fail(error).await);
                }
            }
        }
        Ok(())
    }

    async fn close(&mut self) -> iceberg::Result<()> {
        self.ensure_open()?;

        if self.upload_id.is_none() && self.buffered.is_empty() {
            self.closed = true;
            return self
                .dfs
                .put_object(
                    self.object_key.clone(),
                    Bytes::new(),
                    self.object_key.clone(),
                )
                .await
                .map_err(|error| {
                    iceberg_io_error("write empty DFS object", &self.object_key, error)
                });
        }

        if !self.buffered.is_empty() {
            let part = self.buffered.split().freeze();
            if let Err(error) = self.upload_part(part).await {
                return Err(self.fail(error).await);
            }
        }

        let upload_id = self.upload_id.take().expect("multipart upload was started");
        let parts = std::mem::take(&mut self.uploaded_parts);
        if let Err(error) = self
            .dfs
            .complete_multipart_upload(&self.multipart_key, &upload_id, parts)
            .await
        {
            self.upload_id = Some(upload_id);
            let error = iceberg_io_error("complete DFS multipart upload", &self.object_key, error);
            return Err(self.fail(error).await);
        }
        self.closed = true;
        Ok(())
    }
}

impl Drop for DfsFileWrite {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        let Some(upload_id) = self.upload_id.take() else {
            return;
        };
        let dfs = self.dfs.clone();
        let multipart_key = self.multipart_key.clone();
        tokio::spawn(async move {
            let _ = dfs.abort_multipart_upload(&multipart_key, &upload_id).await;
        });
    }
}
