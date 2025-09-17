// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
#![allow(deprecated)]

use std::{fs, path::PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use clara_fts::MergedFileFromDirectory;
use tantivy::schema::*;

use crate::table::fts::{
    DedicatedFileFooter, PackedFileFooter, FTS_DEDICATED_FILE_FOOTER_SIZE,
    FTS_PACKED_FILE_FOOTER_SIZE,
};

pub fn get_packed_file_metadata_offset(file_content: &[u8]) -> u64 {
    assert!(file_content.len() >= FTS_PACKED_FILE_FOOTER_SIZE);
    let footer = PackedFileFooter::unmarshal(
        &file_content[file_content.len() - FTS_PACKED_FILE_FOOTER_SIZE..],
    )
    .unwrap();
    footer.metadata_offset()
}

pub fn get_dedicated_file_meta_offset(file_content: &[u8]) -> u64 {
    assert!(file_content.len() >= FTS_DEDICATED_FILE_FOOTER_SIZE);
    let footer = DedicatedFileFooter::unmarshal(
        &file_content[file_content.len() - FTS_DEDICATED_FILE_FOOTER_SIZE..],
    )
    .unwrap();

    // Returns the offset of the first metadata block (Handle Index Block).
    footer.handle_index_block_offset
}

static INDEX_IMMEDIATE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub struct TantivyIndexWriter {
    index_writer: tantivy::SingleSegmentIndexWriter,
    field_pk: Field,
    field_body: Field,
}

impl TantivyIndexWriter {
    pub fn new(
        tokenizer_name: &str,
        dir: Box<dyn tantivy::Directory>,
        is_common: bool,
    ) -> Result<Self> {
        let mut schema_builder = Schema::builder();
        let field_pk = if !is_common {
            schema_builder.add_i64_field("pk_dummy", FAST)
        } else {
            schema_builder.add_bytes_field("pk_dummy", FAST)
        };
        let field_body = schema_builder.add_text_field(
            "body",
            tantivy::schema::TextOptions::default().set_indexing_options(
                tantivy::schema::TextFieldIndexing::default()
                    .set_tokenizer(tokenizer_name)
                    .set_fieldnorms(true)
                    .set_index_option(tantivy::schema::IndexRecordOption::WithFreqsAndPositions),
            ),
        );
        let schema = schema_builder.build();

        let index_writer = tantivy::IndexBuilder::new()
            .tokenizers(clara_fts::TOKENIZERS.clone())
            .schema(schema)
            .single_segment_index_writer(dir, 32_000_000_000)?;
        Ok(Self {
            index_writer,
            field_pk,
            field_body,
        })
    }

    pub fn add_document(&mut self, pk: i64, body: &str) -> Result<()> {
        self.index_writer
            .add_document(tantivy::doc!( self.field_pk => pk, self.field_body => body ))?;
        Ok(())
    }

    pub fn add_common_document(&mut self, pk: &[u8], body: &str) -> Result<()> {
        self.index_writer
            .add_document(tantivy::doc!( self.field_pk => pk, self.field_body => body ))?;
        Ok(())
    }

    pub fn add_null(&mut self) -> Result<()> {
        self.index_writer.add_document(tantivy::doc!())?;
        Ok(())
    }

    pub fn finalize(self) -> Result<tantivy::Index> {
        Ok(self.index_writer.finalize()?)
    }
}

pub struct IndexWriterOnDisk {
    index_path: PathBuf,
    index_immediate_path: PathBuf,
    merging_directory: Option<clara_fts::MergedFileFromMmapDirectory>,
    internal_writer: Option<TantivyIndexWriter>,
}

impl IndexWriterOnDisk {
    /// Creates a new `IndexWriterOnDisk` for on-disk index.
    /// If the index file already exists, it will be overwritten.
    /// Immediate index files will be all stored on disk before merging into a
    /// single file.
    pub fn new(tokenizer_name: &str, index_path: &str, is_common: bool) -> Result<Self> {
        let immediate_path = PathBuf::from(format!(
            "{}-immediate-{}-{}-{}",
            index_path,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
            INDEX_IMMEDIATE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            std::iter::repeat_with(fastrand::alphanumeric)
                .take(10)
                .collect::<String>()
        ));
        if immediate_path.exists() {
            // This shall not happen.
            bail!(
                "Failed to create immediate directory {}: already exists",
                immediate_path.display()
            );
        }

        let merging_dir = clara_fts::MergedFileFromMmapDirectory::new(&immediate_path)?;
        let dir = merging_dir.directory().box_clone();
        Ok(Self {
            index_path: PathBuf::from(index_path),
            index_immediate_path: immediate_path,
            merging_directory: Some(merging_dir),
            internal_writer: Some(TantivyIndexWriter::new(tokenizer_name, dir, is_common)?),
        })
    }

    /// Adds a document to the index.
    /// The first document will have ID = 0, the second will have ID = 1, and so
    /// on. Parameters use simple primitive types for FFI compatibility.
    pub fn add_document(&mut self, pk: i64, body: &str) -> Result<()> {
        self.internal_writer
            .as_mut()
            .ok_or_else(|| anyhow!("IndexWriterOnDisk is already finalized"))?
            .add_document(pk, body)
    }

    pub fn add_common_document(&mut self, pk: &[u8], body: &str) -> Result<()> {
        self.internal_writer
            .as_mut()
            .ok_or_else(|| anyhow!("IndexWriterOnDisk is already finalized"))?
            .add_common_document(pk, body)
    }

    /// Adds a null document to the index, which will also occupy an ID.
    #[allow(dead_code)]
    pub fn add_null(&mut self) -> Result<()> {
        self.internal_writer
            .as_mut()
            .ok_or_else(|| anyhow!("IndexWriterOnDisk is already finalized"))?
            .add_null()
    }

    /// Finalizes the index. If this function is not called before drop, the
    /// index will be discarded and index file will not be actually created.
    pub fn finalize(&mut self) -> Result<()> {
        if self.internal_writer.is_none() || self.merging_directory.is_none() {
            bail!("IndexWriterOnDisk is already finalized");
        }

        self.internal_writer.take().unwrap().finalize()?;

        // Merge directory into a single file.
        let file = fs::File::create(&self.index_path)?;
        self.merging_directory
            .take()
            .unwrap()
            .merge_files(file)
            .with_context(|| {
                format!(
                    "Failed to merge immediate index {} to index file {}",
                    self.index_immediate_path.display(),
                    self.index_path.display()
                )
            })?;

        Ok(())
    }
}

impl Drop for IndexWriterOnDisk {
    fn drop(&mut self) {
        // Ensure internal_writer is dropped before merging_directory.
        // Merging directory will take care of cleaning up.
        drop(self.internal_writer.take());
        drop(self.merging_directory.take());
    }
}

pub struct IndexWriterInMemory {
    merging_directory: Option<clara_fts::MergedFileFromRamDirectory>,
    internal_writer: Option<TantivyIndexWriter>,
}

impl IndexWriterInMemory {
    /// Creates a new `IndexWriterInMemory` for in-memory index. The index will
    /// be stored in memory and will not be persisted to disk.
    pub fn new(tokenizer_name: &str, is_common: bool) -> Result<Self> {
        let merging_dir = clara_fts::MergedFileFromRamDirectory::new();
        let dir = merging_dir.directory().box_clone();
        Ok(Self {
            merging_directory: Some(merging_dir),
            internal_writer: Some(TantivyIndexWriter::new(tokenizer_name, dir, is_common)?),
        })
    }

    /// Adds a document to the index.
    /// The first document will have ID = 0, the second will have ID = 1, and so
    /// on. Parameters use simple primitive types for FFI compatibility.
    pub fn add_document(&mut self, pk: i64, body: &str) -> Result<()> {
        if self.internal_writer.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }
        self.internal_writer
            .as_mut()
            .unwrap()
            .add_document(pk, body)
    }

    pub fn add_common_document(&mut self, pk: &[u8], body: &str) -> Result<()> {
        if self.internal_writer.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }
        self.internal_writer
            .as_mut()
            .unwrap()
            .add_common_document(pk, body)
    }

    /// Adds a null document to the index, which will also occupy an ID.
    #[allow(dead_code)]
    pub fn add_null(&mut self) -> Result<()> {
        if self.internal_writer.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }
        self.internal_writer.as_mut().unwrap().add_null()
    }

    /// Finalizes the index. If this function is not called before drop, the
    /// index will be discarded and index file will not be actually created.
    pub fn finalize(&mut self) -> Result<Vec<u8>> {
        if self.internal_writer.is_none() || self.merging_directory.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }

        self.internal_writer.take().unwrap().finalize()?;

        // Merge directory into a single file.
        let buffer = self
            .merging_directory
            .take()
            .unwrap()
            .merge_files_to_buffer()?;

        Ok(buffer)
    }
}

impl Drop for IndexWriterInMemory {
    fn drop(&mut self) {
        // Ensure internal_writer is dropped before merging_directory.
        // Merging directory will take care of cleaning up.
        drop(self.internal_writer.take());
        drop(self.merging_directory.take());
    }
}

// Unit tests are placed in index_reader.rs
