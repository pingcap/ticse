// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use iceberg::{
    Catalog, CatalogBuilder, MemoryCatalog, NamespaceIdent, TableCreation,
    memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder},
    spec::{DataFile as IcebergSpecDataFile, DataFileFormat as IcebergSpecDataFileFormat},
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder},
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use kvengine::dfs::Dfs;
use parquet::{basic::Compression as ParquetCompression, file::properties::WriterProperties};
use percent_encoding::percent_decode_str;

use super::{dfs_io::DfsStorageFactory, schema::IcebergSinkSchema};
use crate::{ErrorKind, Result, ResultContext};

const PARQUET_ROW_GROUP_ROWS: usize = 8192;

/// Minimal persisted object facts returned after writing one Iceberg file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenIcebergObject {
    /// Object key relative to the DFS bucket.
    pub object_key: String,
    /// Fully qualified Iceberg object location.
    pub location: String,
    /// Persisted object size in bytes.
    pub file_size_bytes: u64,
}

/// Aggregate facts for the Parquet data files published for one Iceberg table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IcebergTableStatistics {
    /// Number of Parquet files referenced by the table's append snapshot.
    pub parquet_files: usize,
    /// Total rows across all published Parquet files.
    pub row_count: u64,
    /// Total encoded Parquet bytes across all published Parquet files.
    pub parquet_bytes: u64,
}

impl IcebergTableStatistics {
    fn from_data_files(data_files: &[IcebergSpecDataFile]) -> Result<Self> {
        let mut row_count = 0u64;
        let mut parquet_bytes = 0u64;
        for data_file in data_files {
            row_count = row_count
                .checked_add(data_file.record_count())
                .ok_or_else(|| ErrorKind::IcebergDataFileSummaryOverflow {
                    metric: "exported-records",
                    location: data_file.file_path().to_owned(),
                })?;
            parquet_bytes = parquet_bytes
                .checked_add(data_file.file_size_in_bytes())
                .ok_or_else(|| ErrorKind::IcebergDataFileSummaryOverflow {
                    metric: "exported-files-size",
                    location: data_file.file_path().to_owned(),
                })?;
        }
        Ok(Self {
            parquet_files: data_files.len(),
            row_count,
            parquet_bytes,
        })
    }

    fn checked_add(&mut self, other: &Self, location: &str) -> Result<()> {
        self.parquet_files = self
            .parquet_files
            .checked_add(other.parquet_files)
            .ok_or_else(|| ErrorKind::IcebergDataFileSummaryOverflow {
                metric: "exported-files",
                location: location.to_owned(),
            })?;
        self.row_count = self.row_count.checked_add(other.row_count).ok_or_else(|| {
            ErrorKind::IcebergDataFileSummaryOverflow {
                metric: "exported-records",
                location: location.to_owned(),
            }
        })?;
        self.parquet_bytes = self
            .parquet_bytes
            .checked_add(other.parquet_bytes)
            .ok_or_else(|| ErrorKind::IcebergDataFileSummaryOverflow {
                metric: "exported-files-size",
                location: location.to_owned(),
            })?;
        Ok(())
    }
}

/// Facts returned after publishing one brand-new Iceberg table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedIcebergTableFacts {
    /// Persisted Iceberg table metadata JSON object.
    pub metadata_file: WrittenIcebergObject,
    /// Aggregate Parquet data-file statistics for the published table.
    pub statistics: IcebergTableStatistics,
}

/// Opaque Iceberg data files produced by one shard writer.
#[must_use]
pub(crate) struct ExportedShard {
    descriptors: Vec<IcebergSpecDataFile>,
    statistics: IcebergTableStatistics,
}

impl ExportedShard {
    fn new(descriptors: Vec<IcebergSpecDataFile>) -> Result<Self> {
        let statistics = IcebergTableStatistics::from_data_files(&descriptors)?;
        Ok(Self {
            descriptors,
            statistics,
        })
    }

    /// Return persisted data-file statistics without exposing descriptors.
    pub(crate) fn statistics(&self) -> &IcebergTableStatistics {
        &self.statistics
    }
}

/// Official Iceberg data writer and catalog state shared by one table export.
pub(crate) struct IcebergTableWriter {
    iceberg_schema: Arc<IcebergSinkSchema>,
    catalog: MemoryCatalog,
    table: Table,
}

impl IcebergTableWriter {
    /// Create a new Iceberg table writer over the supplied DFS handle.
    pub(crate) async fn new(
        dfs: Arc<dyn Dfs>,
        table_location: ObjectLocation,
        canonical_arrow_schema: SchemaRef,
        database_name: &str,
        table_name: &str,
    ) -> Result<Self> {
        let iceberg_schema = Arc::new(IcebergSinkSchema::new(canonical_arrow_schema)?);
        let storage_factory = Arc::new(DfsStorageFactory::new(dfs.clone()));
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(storage_factory)
            .load(
                "iceberg-sink",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    table_location.location(),
                )]),
            )
            .await
            .with_context("failed to build Iceberg memory catalog")?;
        let namespace = NamespaceIdent::new(database_name.to_owned());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .with_context(format_args!(
                "failed to create Iceberg namespace {database_name}"
            ))?;
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name(table_name.to_owned())
                    .location(table_location.location())
                    .schema(iceberg_schema.iceberg_schema())
                    .format_version(iceberg::spec::FormatVersion::V2)
                    .build(),
            )
            .await
            .with_context(format_args!(
                "failed to create Iceberg table {database_name}.{table_name}"
            ))?;

        Ok(Self {
            iceberg_schema,
            catalog,
            table,
        })
    }

    /// Clone immutable writer dependencies into one complete shard task.
    pub(crate) fn shard_writer(
        &self,
        shard_id: u64,
        shard_data_sequence: u64,
    ) -> IcebergShardWriter {
        IcebergShardWriter {
            iceberg_schema: self.iceberg_schema.clone(),
            table: self.table.clone(),
            file_prefix: format!("S{shard_id:016X}I{shard_data_sequence:016X}"),
            writer: None,
        }
    }

    /// Publish all completed shard outputs as this table's first append.
    pub(crate) async fn publish(
        self,
        shards: Vec<ExportedShard>,
    ) -> Result<PublishedIcebergTableFacts> {
        let table_location = self.table.metadata().location();
        let mut descriptors = Vec::new();
        let mut statistics = IcebergTableStatistics::default();
        for shard in shards {
            statistics.checked_add(&shard.statistics, table_location)?;
            descriptors.extend(shard.descriptors);
        }
        let table = if descriptors.is_empty() {
            self.table.clone()
        } else {
            let transaction = Transaction::new(&self.table);
            let action = transaction
                .fast_append()
                .with_check_duplicate(false)
                .add_data_files(descriptors);
            action
                .apply(transaction)
                .with_context("failed to stage Iceberg append transaction")?
                .commit(&self.catalog)
                .await
                .with_context("failed to commit Iceberg append transaction")?
        };

        let metadata_location = table
            .metadata_location_result()
            .with_context("Iceberg table is missing its metadata location")?
            .to_owned();
        let metadata_object = ObjectLocation::from_location(&metadata_location)?;
        let metadata_key = metadata_object.key();
        let metadata_input =
            table
                .file_io()
                .new_input(&metadata_location)
                .with_context(format!(
                    "failed to open Iceberg metadata for {metadata_location}"
                ))?;
        let metadata_size = metadata_input
            .metadata()
            .await
            .with_context(format!(
                "failed to report Iceberg metadata size for {metadata_location}"
            ))?
            .size;
        let metadata_file = WrittenIcebergObject {
            object_key: metadata_key,
            location: metadata_location,
            file_size_bytes: metadata_size,
        };
        Ok(PublishedIcebergTableFacts {
            metadata_file,
            statistics,
        })
    }
}

type DataWriter =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

/// Per-shard Iceberg Parquet writer.
pub(crate) struct IcebergShardWriter {
    iceberg_schema: Arc<IcebergSinkSchema>,
    table: Table,
    file_prefix: String,
    writer: Option<DataWriter>,
}

impl IcebergShardWriter {
    async fn build_writer(table: Table, file_prefix: String) -> Result<DataWriter> {
        let props = WriterProperties::builder()
            .set_compression(ParquetCompression::SNAPPY)
            .set_max_row_group_row_count(Some(PARQUET_ROW_GROUP_ROWS))
            .build();
        let parquet_writer =
            ParquetWriterBuilder::new(props, table.metadata().current_schema().clone());
        let rolling_writer = RollingFileWriterBuilder::new_with_default_file_size(
            parquet_writer,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())
                .with_context("failed to build Iceberg data location generator")?,
            DefaultFileNameGenerator::new(file_prefix, None, IcebergSpecDataFileFormat::Parquet),
        );
        DataFileWriterBuilder::new(rolling_writer)
            .build(None)
            .await
            .with_context("failed to build Iceberg data file writer")
    }

    /// Lower and write one canonical Arrow batch.
    pub(crate) async fn write_batch(&mut self, batch: RecordBatch) -> Result<()> {
        let lowered = self.iceberg_schema.lower_batch(&batch)?;
        if lowered.num_rows() == 0 {
            return Ok(());
        }
        if self.writer.is_none() {
            self.writer =
                Some(Self::build_writer(self.table.clone(), self.file_prefix.clone()).await?);
        }
        self.writer
            .as_mut()
            .expect("Iceberg data writer was initialized")
            .write(lowered)
            .await
            .with_context(format_args!(
                "failed to write Iceberg data file {}",
                self.file_prefix
            ))
    }

    /// Close the rolling writer and return an opaque publish token.
    pub(crate) async fn finish(mut self) -> Result<ExportedShard> {
        let descriptors = match self.writer.as_mut() {
            Some(writer) => writer.close().await.with_context(format_args!(
                "failed to close Iceberg data file writer {}",
                self.file_prefix
            ))?,
            None => Vec::new(),
        };
        ExportedShard::new(descriptors)
    }
}

/// Verified object-store location used by Iceberg metadata and DFS writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObjectLocation {
    bucket: String,
    segments: Vec<String>,
}

impl ObjectLocation {
    /// URI scheme supported by the DFS-backed Iceberg sink.
    const S3_STORAGE_SCHEMA: &'static str = "s3";

    /// Build and validate an object location from an S3 bucket and key.
    pub(crate) fn from_s3_key(bucket: impl Into<String>, key: impl Into<String>) -> Result<Self> {
        let key = key.into();
        let segments = key.split('/').map(str::to_owned).collect::<Vec<_>>();
        Self::from_s3_segments(bucket, segments, &key)
    }

    fn from_s3_segments(
        bucket: impl Into<String>,
        segments: Vec<String>,
        source: &str,
    ) -> Result<Self> {
        let bucket = bucket.into();
        Self::validate_s3_bucket(&bucket)?;
        if segments.is_empty() || segments.iter().any(|segment| segment.is_empty()) {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: source.to_owned(),
                reason: "object key must be normalized".to_string(),
            }
            .into());
        }
        Ok(Self { bucket, segments })
    }

    /// Parse and validate a fully qualified S3 object location.
    pub(crate) fn from_location(location: &str) -> Result<Self> {
        let url = url::Url::parse(location).with_context(format_args!(
            "failed to parse iceberg object location {location}"
        ))?;
        Self::validate_no_unsupported_location_parts(&url, location)?;
        Self::validate_s3_location_scheme(&url, location)?;
        let bucket = url
            .host_str()
            .ok_or_else(|| ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "missing bucket".to_string(),
            })?;
        let segments = url
            .path_segments()
            .ok_or_else(|| ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "missing object key".to_string(),
            })?
            .map(|segment| {
                percent_decode_str(segment)
                    .decode_utf8()
                    .map(|segment| segment.into_owned())
                    .map_err(|error| ErrorKind::InvalidIcebergObjectLocation {
                        location: location.to_owned(),
                        reason: format_args!("object key is not valid UTF-8: {error}").to_string(),
                    })
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Self::from_s3_segments(bucket, segments, location)
    }

    /// Parse an S3 location and verify that it belongs to the expected bucket.
    pub(crate) fn from_location_for_s3_bucket(
        bucket: impl AsRef<str>,
        location: &str,
    ) -> Result<Self> {
        let bucket = bucket.as_ref();
        let object_location = Self::from_location(location)?;
        object_location.validate_bucket(bucket, location)?;
        Ok(object_location)
    }

    fn validate_s3_bucket(bucket: &str) -> Result<()> {
        if bucket.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg object location bucket",
            }
            .into());
        }
        let base_url = url::Url::parse(&format!("{}://{bucket}/", Self::S3_STORAGE_SCHEMA))
            .with_context(format_args!(
                "failed to build iceberg object location for bucket {bucket}"
            ))?;
        if base_url.host_str() != Some(bucket) || base_url.path() != "/" {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: bucket.to_owned(),
                reason: "invalid bucket".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_no_unsupported_location_parts(url: &url::Url, location: &str) -> Result<()> {
        if !url.username().is_empty()
            || url.password().is_some()
            || url.port().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: "unsupported URI parts".to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_s3_location_scheme(url: &url::Url, location: &str) -> Result<()> {
        if url.scheme() != Self::S3_STORAGE_SCHEMA {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: format_args!("unsupported object storage schema {}", url.scheme())
                    .to_string(),
            }
            .into());
        }
        Ok(())
    }

    fn validate_bucket(&self, bucket: &str, location: &str) -> Result<()> {
        if self.bucket != bucket {
            return Err(ErrorKind::InvalidIcebergObjectLocation {
                location: location.to_owned(),
                reason: format_args!("not under {}://{bucket}", Self::S3_STORAGE_SCHEMA)
                    .to_string(),
            }
            .into());
        }
        Ok(())
    }

    /// Return the decoded object key relative to the bucket.
    pub(crate) fn key(&self) -> String {
        self.segments.join("/")
    }

    /// Return the fully qualified, URL-encoded S3 location.
    pub(crate) fn location(&self) -> String {
        let mut url = url::Url::parse(&format!("{}://{}/", Self::S3_STORAGE_SCHEMA, self.bucket))
            .expect("verified object location must have a valid storage root");
        {
            let mut segments = url
                .path_segments_mut()
                .expect("verified object location must be hierarchical");
            segments.clear();
            for segment in &self.segments {
                segments.push(segment);
            }
        }
        url.to_string()
    }

    /// Append validated path segments to this location.
    pub(crate) fn child_segments<'a>(
        &self,
        child_segments: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        let mut segments = self.segments.clone();
        for segment in child_segments {
            if segment.is_empty() || segment.contains('/') {
                return Err(ErrorKind::InvalidIcebergObjectLocation {
                    location: self.key(),
                    reason: format_args!("invalid child object-key segment {segment:?}")
                        .to_string(),
                }
                .into());
            }
            segments.push(segment.to_owned());
        }
        Ok(Self {
            bucket: self.bucket.clone(),
            segments,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_location_round_trips_encoded_segments() {
        let location =
            ObjectLocation::from_s3_key("bucket", "warehouse/packed to iceberg/table").unwrap();
        assert_eq!(
            location.location(),
            "s3://bucket/warehouse/packed%20to%20iceberg/table"
        );
        assert_eq!(
            ObjectLocation::from_location(&location.location())
                .unwrap()
                .key(),
            "warehouse/packed to iceberg/table"
        );
    }
}
