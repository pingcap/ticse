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

use anyhow::{Result, bail};
use tantivy::{
    directory::{Directory, RamDirectory},
    schema::{Schema, document::TantivyDocument},
};

use crate::TrackedDirectory;

pub struct TantivyIndexWriter<D: Directory> {
    index_writer: tantivy::SingleSegmentIndexWriter,
    dir: D,
    default_field: tantivy::schema::Field,
}

impl<D: Directory> TantivyIndexWriter<D> {
    pub fn build_schema(tokenizer_name: &str, layout: &crate::IndexLayout) -> Result<Schema> {
        let mut schema_builder = Schema::builder();
        for field_layout in layout.fields() {
            let field = match field_layout.physical_type() {
                crate::PhysicalFieldType::Text { enable_bm25 } => {
                    let index_record_option = if enable_bm25 {
                        tantivy::schema::IndexRecordOption::WithFreqsAndPositions
                    } else {
                        tantivy::schema::IndexRecordOption::Basic
                    };
                    schema_builder.add_text_field(
                        field_layout.field_name(),
                        // Intentionally not stored: callers only need doc ids / scores.
                        tantivy::schema::TextOptions::default().set_indexing_options(
                            tantivy::schema::TextFieldIndexing::default()
                                .set_tokenizer(tokenizer_name)
                                .set_fieldnorms(enable_bm25)
                                .set_index_option(index_record_option),
                        ),
                    )
                }
                crate::PhysicalFieldType::Bytes => schema_builder.add_bytes_field(
                    field_layout.field_name(),
                    tantivy::schema::BytesOptions::default().set_indexed(),
                ),
            };
            if field != field_layout.field() {
                bail!(
                    "unexpected field id for index layout {:?}",
                    field_layout.field_name()
                );
            }
        }
        Ok(schema_builder.build())
    }

    fn new(tokenizer_name: &str, dir: D, layout: &crate::IndexLayout) -> Result<Self> {
        let schema = Self::build_schema(tokenizer_name, layout)?;
        let index_writer = tantivy::IndexBuilder::new()
            .tokenizers(crate::tokenizer::INDEX_TOKENIZERS.clone())
            .schema(schema)
            .single_segment_index_writer(dir.box_clone(), 32_000_000_000)?;
        let Some(default_field) = layout.first_text_field().map(|field| field.field()) else {
            bail!("FTS index layout must contain at least one text field");
        };
        Ok(Self {
            index_writer,
            dir,
            default_field,
        })
    }

    pub fn add_document(&mut self, body: &str) -> Result<()> {
        self.add_document_fields(std::iter::once((self.default_field, body)))?;
        Ok(())
    }

    pub fn add_document_fields<'a, I>(&mut self, fields: I) -> Result<()>
    where
        I: IntoIterator<Item = (tantivy::schema::Field, &'a str)>,
    {
        let mut doc = TantivyDocument::new();
        for (field, text) in fields {
            doc.add_text(field, text);
        }
        self.index_writer.add_document(doc)?;
        Ok(())
    }

    pub fn add_document_with_terms<'a, I, J>(
        &mut self,
        text_fields: I,
        pretokenized_terms: J,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (tantivy::schema::Field, &'a str)>,
        J: IntoIterator<Item = (tantivy::schema::Field, &'a [u8])>,
    {
        let mut doc = TantivyDocument::new();
        for (field, text) in text_fields {
            doc.add_text(field, text);
        }
        for (field, term) in pretokenized_terms {
            doc.add_bytes(field, term);
        }
        self.index_writer.add_document(doc)?;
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
        Self::new_in_memory_with_layout(tokenizer_name, &crate::IndexLayout::legacy_body())
    }

    pub fn new_in_memory_with_layout(
        tokenizer_name: &str,
        layout: &crate::IndexLayout,
    ) -> Result<Self> {
        let dir = TrackedDirectory::wrap(RamDirectory::default());
        TantivyIndexWriter::new(tokenizer_name, dir, layout)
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

#[cfg(test)]
mod tests {
    use tantivy::schema::{Field, FieldType, IndexRecordOption};

    use super::*;

    #[test]
    fn test_build_schema_uses_physical_field_type_and_bm25_option() {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_text_with_field(
                Field::from_field_id(0),
                "scored_text",
                true,
            ),
            crate::SingleFieldLayout::new_text_with_field(
                Field::from_field_id(1),
                "unscored_text",
                false,
            ),
            crate::SingleFieldLayout::new_bytes_with_field(Field::from_field_id(2), "pretokenized"),
        ]);
        let schema = TantivyIndexWriter::<TrackedDirectory<RamDirectory>>::build_schema(
            "STANDARD_V1",
            &layout,
        )
        .unwrap();
        layout.validate_schema(&schema).unwrap();

        let FieldType::Str(scored) = schema.get_field_entry(Field::from_field_id(0)).field_type()
        else {
            panic!("expected a text field");
        };
        let scored = scored.get_indexing_options().unwrap();
        assert!(scored.fieldnorms());
        assert_eq!(
            scored.index_option(),
            IndexRecordOption::WithFreqsAndPositions
        );

        let FieldType::Str(unscored) = schema.get_field_entry(Field::from_field_id(1)).field_type()
        else {
            panic!("expected a text field");
        };
        let unscored = unscored.get_indexing_options().unwrap();
        assert!(!unscored.fieldnorms());
        assert_eq!(unscored.index_option(), IndexRecordOption::Basic);

        assert!(matches!(
            schema.get_field_entry(Field::from_field_id(2)).field_type(),
            FieldType::Bytes(_)
        ));
    }
}
