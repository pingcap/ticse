// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use anyhow::{bail, Result};
use tantivy::{
    directory::{Directory, RamDirectory},
    schema::Schema,
};

use crate::TrackedDirectory;

pub struct TantivyIndexWriter<D: Directory> {
    index_writer: tantivy::SingleSegmentIndexWriter,
    dir: D,
}

impl<D: Directory> TantivyIndexWriter<D> {
    pub fn build_schema(tokenizer_name: &str) -> Result<Schema> {
        let mut schema_builder = Schema::builder();
        let field_body = schema_builder.add_text_field(
            "body",
            tantivy::schema::TextOptions::default()
                .set_indexing_options(
                    tantivy::schema::TextFieldIndexing::default()
                        .set_tokenizer(tokenizer_name)
                        .set_fieldnorms(true)
                        .set_index_option(
                            tantivy::schema::IndexRecordOption::WithFreqsAndPositions,
                        ),
                )
                .set_stored(), // TODO: No need to store
        );
        if field_body.field_id() != crate::FIELD_BODY.field_id() {
            bail!("Unexpected field id for body");
        }
        Ok(schema_builder.build())
    }

    pub fn new(tokenizer_name: &str, dir: D) -> Result<Self> {
        let schema = Self::build_schema(tokenizer_name)?;
        let index_writer = tantivy::IndexBuilder::new()
            .tokenizers(crate::tokenizer::TOKENIZERS.clone())
            .schema(schema)
            .single_segment_index_writer(dir.box_clone(), 32_000_000_000)?;
        Ok(Self { index_writer, dir })
    }

    pub fn add_document(&mut self, body: &str) -> Result<()> {
        self.index_writer
            .add_document(tantivy::doc!(crate::FIELD_BODY => body))?;
        Ok(())
    }

    pub fn add_null(&mut self) -> Result<()> {
        self.index_writer.add_document(tantivy::doc!())?;
        Ok(())
    }

    pub fn finalize(self) -> Result<tantivy::Index> {
        Ok(self.index_writer.finalize()?)
    }

    pub fn finalize_as_dir(self) -> Result<D> {
        self.index_writer.finalize()?;
        Ok(self.dir)
    }
}

impl TantivyIndexWriter<TrackedDirectory<RamDirectory>> {
    pub fn new_in_memory(tokenizer_name: &str) -> Result<Self> {
        let dir = TrackedDirectory::wrap(RamDirectory::default());
        TantivyIndexWriter::new(tokenizer_name, dir)
    }
}

/// Helper function to build a Tantivy index in memory for testing purposes.
/// The index will contain the provided documents as the body field.
/// Empty documents will be represented as null documents.
pub fn index_for_test(docs: &[&str]) -> Result<TantivyIndexWriter<TrackedDirectory<RamDirectory>>> {
    let mut writer = TantivyIndexWriter::new_in_memory("STANDARD_V1")?;
    if docs.is_empty() {
        writer.add_null()?;
    } else {
        for doc in docs {
            if doc.is_empty() {
                writer.add_null()?;
            } else {
                writer.add_document(doc)?;
            }
        }
    }
    Ok(writer)
}

// Unit tests are placed in index_reader.rs
