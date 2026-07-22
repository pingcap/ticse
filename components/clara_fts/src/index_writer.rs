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

use anyhow::{Context, Result, bail};
use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef, FullTextIndexFieldOption};
use tantivy::{
    directory::{Directory, RamDirectory},
    schema::{IndexRecordOption, Schema, TextFieldIndexing, document::TantivyDocument},
    tokenizer::TokenizerManager,
};

use crate::TrackedDirectory;

pub struct TantivyIndexWriter<D: Directory> {
    index_writer: tantivy::SingleSegmentIndexWriter,
    dir: D,
    default_field: tantivy::schema::Field,
}

impl<D: Directory> TantivyIndexWriter<D> {
    fn legacy_tokenizer_name_to_analyzer_type(
        tokenizer_name: &str,
    ) -> Result<FullTextAnalyzerType> {
        match tokenizer_name {
            "EXACT_VALUE_V1" => Ok(FullTextAnalyzerType::FtsAnalyzerExactValueV1),
            "STANDARD_V1" => Ok(FullTextAnalyzerType::FtsAnalyzerStandardV1),
            "MULTILINGUAL_V1" => Ok(FullTextAnalyzerType::FtsAnalyzerMultilingualV1),
            "NGRAM_V1" => Ok(FullTextAnalyzerType::FtsAnalyzerNgramV1),
            "PATH_HIERARCHY_V1" => Ok(FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1),
            _ => bail!("unsupported tokenizer {}", tokenizer_name),
        }
    }

    fn analyzer_type_to_tokenizer_name(
        analyzer_type: FullTextAnalyzerType,
        field_idx: usize,
    ) -> Result<String> {
        match analyzer_type {
            FullTextAnalyzerType::FtsAnalyzerExactValueV1 => Ok("EXACT_VALUE_V1".to_string()),
            FullTextAnalyzerType::FtsAnalyzerStandardV1 => Ok("STANDARD_V1".to_string()),
            FullTextAnalyzerType::FtsAnalyzerMultilingualV1 => Ok("MULTILINGUAL_V1".to_string()),
            FullTextAnalyzerType::FtsAnalyzerNgramV1 => Ok(format!("NGRAM_V1_FIELD_{field_idx}")),
            // The tokenizer name is persisted in the Tantivy schema. A field-
            // local name lets one index register different delimiters without
            // colliding in its per-index TokenizerManager.
            FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => {
                Ok(format!("PATH_HIERARCHY_V1_FIELD_{field_idx}"))
            }
            FullTextAnalyzerType::FtsAnalyzerUnspecified => {
                bail!("missing analyzer type for fulltext index field")
            }
        }
    }

    fn legacy_index_field(tokenizer_name: &str) -> Result<FullTextIndexFieldDef> {
        let mut index_field = FullTextIndexFieldDef::new();
        let mut index_field_option = FullTextIndexFieldOption::new();
        index_field_option.set_analyzer_type(Self::legacy_tokenizer_name_to_analyzer_type(
            tokenizer_name,
        )?);
        index_field_option.set_enable_bm25(true);
        index_field.set_index_field_option(index_field_option);
        Ok(index_field)
    }

    fn validate_index_fields(
        index_fields: &[FullTextIndexFieldDef],
        layout: &crate::IndexLayout,
    ) -> Result<Vec<String>> {
        if index_fields.len() != layout.fields().len() {
            bail!(
                "index field count {} does not match layout field count {}",
                index_fields.len(),
                layout.fields().len()
            );
        }

        layout
            .fields()
            .iter()
            .zip(index_fields)
            .enumerate()
            .map(|(field_idx, (field_layout, index_field))| {
                if !index_field.has_index_field_option() {
                    bail!(
                        "missing index_field_option for fulltext index field with col_id {}",
                        index_field.get_col_id()
                    );
                }
                let option = index_field.get_index_field_option();
                let analyzer_type = option.get_analyzer_type();
                match analyzer_type {
                    FullTextAnalyzerType::FtsAnalyzerNgramV1 => {
                        Self::ngram_spec(index_field, field_idx)?;
                    }
                    FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => {
                        if !option.has_path_hierarchy()
                            || option.get_path_hierarchy().get_delimiter().is_empty()
                        {
                            bail!(
                                "path hierarchy field with col_id {} requires a non-empty delimiter",
                                index_field.get_col_id()
                            );
                        }
                    }
                    _ => {}
                }
                if option.get_enable_bm25() != field_layout.enable_bm25() {
                    bail!(
                        "BM25 option for column {} does not match physical text layout",
                        index_field.get_col_id()
                    );
                }
                Self::analyzer_type_to_tokenizer_name(analyzer_type, field_idx)
            })
            .collect()
    }

    fn ngram_spec(
        index_field: &FullTextIndexFieldDef,
        field_idx: usize,
    ) -> Result<crate::tokenizer::NgramV1Spec> {
        let option = index_field.get_index_field_option();
        if !option.has_ngram() {
            bail!(
                "Ngram fulltext index field {} with col_id {} requires Ngram options",
                field_idx,
                index_field.get_col_id()
            );
        }
        let ngram = option.get_ngram();
        crate::tokenizer::NgramV1Spec::from_option(ngram).with_context(|| {
            format!(
                "invalid Ngram options for fulltext index field {} with col_id {}: min_gram={}, max_gram={}, granularity={:?}",
                field_idx,
                index_field.get_col_id(),
                ngram.get_min_gram(),
                ngram.get_max_gram(),
                ngram.get_granularity(),
            )
        })
    }

    fn text_field_indexing(
        index_field_option: &FullTextIndexFieldOption,
        tokenizer_name: &str,
    ) -> TextFieldIndexing {
        let index_option = if index_field_option.get_enable_bm25() {
            IndexRecordOption::WithFreqsAndPositions
        } else {
            IndexRecordOption::Basic
        };
        TextFieldIndexing::default()
            .set_tokenizer(tokenizer_name)
            .set_fieldnorms(index_field_option.get_enable_bm25())
            .set_index_option(index_option)
    }

    fn index_tokenizers_from_index_fields(
        index_fields: &[FullTextIndexFieldDef],
        tokenizer_names: &[String],
    ) -> Result<TokenizerManager> {
        let manager = crate::tokenizer::index_tokenizers();
        for (field_idx, (index_field, tokenizer_name)) in
            index_fields.iter().zip(tokenizer_names).enumerate()
        {
            let option = index_field.get_index_field_option();
            match option.get_analyzer_type() {
                FullTextAnalyzerType::FtsAnalyzerNgramV1 => {
                    manager.register(
                        tokenizer_name,
                        Self::ngram_spec(index_field, field_idx)?.text_analyzer(),
                    );
                }
                FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => {
                    manager.register(
                        tokenizer_name,
                        crate::tokenizer::PathHierarchyTokenizer::new(
                            option.get_path_hierarchy().get_delimiter(),
                        )?,
                    );
                }
                _ => {
                    if manager.get(tokenizer_name).is_none() {
                        bail!(
                            "unsupported tokenizer {:?} for fulltext index field with col_id {}",
                            tokenizer_name,
                            index_field.get_col_id()
                        );
                    }
                }
            }
        }
        Ok(manager)
    }

    fn build_schema_with_validated_index_fields(
        index_fields: &[FullTextIndexFieldDef],
        layout: &crate::IndexLayout,
        tokenizer_names: &[String],
    ) -> Result<Schema> {
        let mut schema_builder = Schema::builder();
        for ((field_layout, index_field), tokenizer_name) in layout
            .fields()
            .iter()
            .zip(index_fields)
            .zip(tokenizer_names)
        {
            let option = index_field.get_index_field_option();
            let field = schema_builder.add_text_field(
                field_layout.field_name(),
                // All analyzers use Tantivy text terms. Filter fields use
                // Basic postings and are kept out of scoring by the query AST.
                tantivy::schema::TextOptions::default()
                    .set_indexing_options(Self::text_field_indexing(option, tokenizer_name)),
            );
            if field != field_layout.field() {
                bail!(
                    "unexpected field id for index layout {:?}",
                    field_layout.field_name()
                );
            }
        }
        Ok(schema_builder.build())
    }

    pub fn build_schema_with_index_fields(
        index_fields: &[FullTextIndexFieldDef],
        layout: &crate::IndexLayout,
    ) -> Result<Schema> {
        let tokenizer_names = Self::validate_index_fields(index_fields, layout)?;
        Self::build_schema_with_validated_index_fields(index_fields, layout, &tokenizer_names)
    }

    pub fn build_schema_with_field_tokenizers<I, S>(
        tokenizer_names: I,
        layout: &crate::IndexLayout,
    ) -> Result<Schema>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let index_fields = tokenizer_names
            .into_iter()
            .map(|tokenizer_name| Self::legacy_index_field(tokenizer_name.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        Self::build_schema_with_index_fields(&index_fields, layout)
    }

    pub fn build_schema(tokenizer_name: &str, layout: &crate::IndexLayout) -> Result<Schema> {
        Self::build_schema_with_field_tokenizers(
            std::iter::repeat_n(tokenizer_name, layout.fields().len()),
            layout,
        )
    }

    fn new(tokenizer_name: &str, dir: D, layout: &crate::IndexLayout) -> Result<Self> {
        Self::new_with_field_tokenizers(
            std::iter::repeat_n(tokenizer_name, layout.fields().len()),
            dir,
            layout,
        )
    }

    fn new_with_index_fields(
        index_fields: &[FullTextIndexFieldDef],
        dir: D,
        layout: &crate::IndexLayout,
    ) -> Result<Self> {
        let tokenizer_names = Self::validate_index_fields(index_fields, layout)?;
        let schema =
            Self::build_schema_with_validated_index_fields(index_fields, layout, &tokenizer_names)?;
        let tokenizers = Self::index_tokenizers_from_index_fields(index_fields, &tokenizer_names)?;
        let index_writer = tantivy::IndexBuilder::new()
            .tokenizers(tokenizers)
            .schema(schema)
            .single_segment_index_writer(dir.box_clone(), 32_000_000_000)?;
        let default_field = layout.first_field().field();
        Ok(Self {
            index_writer,
            dir,
            default_field,
        })
    }

    fn new_with_field_tokenizers<I, S>(
        tokenizer_names: I,
        dir: D,
        layout: &crate::IndexLayout,
    ) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let index_fields = tokenizer_names
            .into_iter()
            .map(|tokenizer_name| Self::legacy_index_field(tokenizer_name.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        Self::new_with_index_fields(&index_fields, dir, layout)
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

    pub fn new_in_memory_with_index_fields(
        index_fields: &[FullTextIndexFieldDef],
        layout: &crate::IndexLayout,
    ) -> Result<Self> {
        let dir = TrackedDirectory::wrap(RamDirectory::default());
        TantivyIndexWriter::new_with_index_fields(index_fields, dir, layout)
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

#[cfg(test)]
mod tests {
    use tantivy::{
        DocSet,
        postings::Postings,
        schema::{Field, FieldType},
    };

    use super::*;
    use crate::test_util::ngram_index_field;

    fn standard_index_field(enable_bm25: bool) -> FullTextIndexFieldDef {
        let mut index_field = FullTextIndexFieldDef::new();
        let mut index_field_option = FullTextIndexFieldOption::new();
        index_field_option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerStandardV1);
        index_field_option.set_enable_bm25(enable_bm25);
        index_field.set_index_field_option(index_field_option);
        index_field
    }

    fn index_field(
        analyzer_type: FullTextAnalyzerType,
        enable_bm25: bool,
        delimiter: Option<&str>,
    ) -> FullTextIndexFieldDef {
        let mut index_field = FullTextIndexFieldDef::new();
        let option = index_field.mut_index_field_option();
        option.set_analyzer_type(analyzer_type);
        option.set_enable_bm25(enable_bm25);
        if let Some(delimiter) = delimiter {
            option
                .mut_path_hierarchy()
                .set_delimiter(delimiter.to_string());
        }
        index_field
    }

    #[test]
    fn test_ngram_tokenizer_names_and_bm25_index_options() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(0), "0", true),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", false),
        ]);
        let schema =
            TantivyIndexWriter::<TrackedDirectory<RamDirectory>>::build_schema_with_index_fields(
                &[
                    ngram_index_field(10, 3, 3, "WORD", false, true),
                    ngram_index_field(11, 2, 3, "CHAR", true, false),
                ],
                &layout,
            )?;

        for (field_id, expected_name, expected_bm25) in [
            (0, "NGRAM_V1_FIELD_0", true),
            (1, "NGRAM_V1_FIELD_1", false),
        ] {
            let FieldType::Str(options) = schema
                .get_field_entry(Field::from_field_id(field_id))
                .field_type()
            else {
                panic!("expected text field {field_id}");
            };
            let indexing = options.get_indexing_options().unwrap();
            assert_eq!(indexing.tokenizer(), expected_name);
            assert_eq!(indexing.fieldnorms(), expected_bm25);
            assert_eq!(
                indexing.index_option(),
                if expected_bm25 {
                    IndexRecordOption::WithFreqsAndPositions
                } else {
                    IndexRecordOption::Basic
                }
            );
        }
        Ok(())
    }

    #[test]
    fn test_ngram_fields_use_independent_specs_in_one_index() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field(Field::from_field_id(0), "0"),
            crate::SingleFieldLayout::new_with_field(Field::from_field_id(1), "1"),
        ]);
        let mut writer = TantivyIndexWriter::new_in_memory_with_index_fields(
            &[
                ngram_index_field(10, 3, 3, "WORD", false, true),
                ngram_index_field(11, 2, 2, "CHAR", true, true),
            ],
            &layout,
        )?;
        writer.add_document_fields([
            (Field::from_field_id(0), "Hello world"),
            (Field::from_field_id(1), "AB C"),
        ])?;
        let index = writer.finalize()?;
        let searcher = index.reader()?.searcher();

        assert_eq!(
            searcher.doc_freq(&tantivy::Term::from_field_text(
                Field::from_field_id(0),
                "Hel"
            ))?,
            1
        );
        assert_eq!(
            searcher.doc_freq(&tantivy::Term::from_field_text(
                Field::from_field_id(0),
                "hel"
            ))?,
            0
        );
        for term in ["ab", "b ", " c"] {
            assert_eq!(
                searcher.doc_freq(&tantivy::Term::from_field_text(
                    Field::from_field_id(1),
                    term
                ))?,
                1,
                "term: {term:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_ngram_writer_indexes_frequency_and_positions() -> Result<()> {
        let field = Field::from_field_id(0);
        let layout =
            crate::IndexLayout::new(vec![crate::SingleFieldLayout::new_with_field_and_bm25(
                field, "0", true,
            )]);
        let mut writer = TantivyIndexWriter::new_in_memory_with_index_fields(
            &[ngram_index_field(10, 3, 3, "WORD", false, true)],
            &layout,
        )?;
        writer.add_document("hello hello")?;
        let index = writer.finalize()?;
        let reader = index.reader()?;
        let searcher = reader.searcher();
        let inverted_index = searcher.segment_readers()[0].inverted_index(field)?;
        let term = tantivy::Term::from_field_text(field, "hel");
        let mut postings = inverted_index
            .read_postings(&term, IndexRecordOption::WithFreqsAndPositions)?
            .unwrap();

        assert_eq!(postings.doc(), 0);
        assert_eq!(postings.term_freq(), 2);
        let mut positions = Vec::new();
        postings.positions(&mut positions);
        assert_eq!(positions, [0, 6]);
        Ok(())
    }

    #[test]
    fn test_ngram_writer_rejects_missing_and_invalid_options() {
        let layout = crate::IndexLayout::from_field_names(["0"]);

        let missing = index_field(FullTextAnalyzerType::FtsAnalyzerNgramV1, true, None);
        let error = TantivyIndexWriter::new_in_memory_with_index_fields(&[missing], &layout)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("requires Ngram options"), "{error}");

        let invalid = ngram_index_field(42, 1, 3, "CHAR", false, true);
        let error = TantivyIndexWriter::new_in_memory_with_index_fields(&[invalid], &layout)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("field 0 with col_id 42"), "{error}");
        assert!(error.contains("min_gram=1"), "{error}");

        let invalid = ngram_index_field(42, 2, 3, "TOKEN", false, true);
        let error = TantivyIndexWriter::new_in_memory_with_index_fields(&[invalid], &layout)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("granularity=\"TOKEN\""), "{error}");
    }

    #[test]
    fn test_legacy_ngram_writer_requires_field_options() {
        let error = TantivyIndexWriter::new_in_memory("NGRAM_V1")
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("requires Ngram options"), "{error}");
    }

    #[test]
    fn test_build_schema_with_index_fields_disable_bm25() -> Result<()> {
        let layout =
            crate::IndexLayout::new(vec![crate::SingleFieldLayout::new_with_field_and_bm25(
                Field::from_field_id(0),
                "0",
                false,
            )]);
        let schema =
            TantivyIndexWriter::<TrackedDirectory<RamDirectory>>::build_schema_with_index_fields(
                &[standard_index_field(false)],
                &layout,
            )?;
        let field_entry = schema.get_field_entry(layout.first_field().field());
        let FieldType::Str(text_options) = field_entry.field_type() else {
            panic!("expected text field");
        };
        let indexing = text_options.get_indexing_options().unwrap();
        assert_eq!(indexing.tokenizer(), "STANDARD_V1");
        assert!(!indexing.fieldnorms());
        assert_eq!(indexing.index_option(), IndexRecordOption::Basic);
        Ok(())
    }

    #[test]
    fn test_write_index_with_all_bm25_disabled() -> Result<()> {
        let field = Field::from_field_id(0);
        let layout =
            crate::IndexLayout::new(vec![crate::SingleFieldLayout::new_with_field_and_bm25(
                field, "0", false,
            )]);
        let mut writer = TantivyIndexWriter::new_in_memory_with_index_fields(
            &[standard_index_field(false)],
            &layout,
        )?;

        writer.add_document("Hello world")?;
        let index = writer.finalize()?;
        layout.validate_schema(&index.schema())?;
        assert_eq!(
            index
                .reader()?
                .searcher()
                .doc_freq(&tantivy::Term::from_field_text(field, "hello"))?,
            1
        );
        Ok(())
    }

    #[test]
    fn test_build_schema_with_exact_and_path_text_fields() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field(Field::from_field_id(0), "0"),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", false),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(2), "2", false),
        ]);
        let exact_field = index_field(FullTextAnalyzerType::FtsAnalyzerExactValueV1, false, None);
        let path_field = index_field(
            FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1,
            false,
            Some("/"),
        );

        let schema =
            TantivyIndexWriter::<TrackedDirectory<RamDirectory>>::build_schema_with_index_fields(
                &[standard_index_field(true), exact_field, path_field],
                &layout,
            )?;

        layout.validate_schema(&schema)?;
        for field_id in 0..3 {
            assert!(matches!(
                schema
                    .get_field_entry(Field::from_field_id(field_id))
                    .field_type(),
                FieldType::Str(_)
            ));
        }
        let FieldType::Str(exact_options) =
            schema.get_field_entry(Field::from_field_id(1)).field_type()
        else {
            unreachable!()
        };
        assert_eq!(
            exact_options.get_indexing_options().unwrap().tokenizer(),
            "EXACT_VALUE_V1"
        );
        let FieldType::Str(path_options) =
            schema.get_field_entry(Field::from_field_id(2)).field_type()
        else {
            unreachable!()
        };
        assert_eq!(
            path_options.get_indexing_options().unwrap().tokenizer(),
            "PATH_HIERARCHY_V1_FIELD_2"
        );
        Ok(())
    }

    #[test]
    fn test_write_exact_and_path_hierarchy_terms() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field(Field::from_field_id(0), "0"),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", false),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(2), "2", false),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(3), "3", true),
        ]);
        let index_fields = [
            standard_index_field(true),
            index_field(FullTextAnalyzerType::FtsAnalyzerExactValueV1, false, None),
            index_field(
                FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1,
                false,
                Some("/"),
            ),
            index_field(
                FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1,
                true,
                Some("::"),
            ),
        ];
        let mut writer =
            TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer.add_document_fields([
            (Field::from_field_id(0), "target"),
            (Field::from_field_id(1), "/src/pkg/main.go"),
            (Field::from_field_id(2), "/src/pkg/main.go"),
            (Field::from_field_id(3), "database::table::column"),
        ])?;
        let index = writer.finalize()?;
        let schema = index.schema();
        let FieldType::Str(scored_path_options) =
            schema.get_field_entry(Field::from_field_id(3)).field_type()
        else {
            unreachable!()
        };
        let scored_path_indexing = scored_path_options.get_indexing_options().unwrap();
        assert!(scored_path_indexing.fieldnorms());
        assert_eq!(
            scored_path_indexing.index_option(),
            IndexRecordOption::WithFreqsAndPositions
        );
        let searcher = index.reader()?.searcher();

        assert_eq!(
            searcher.doc_freq(&tantivy::Term::from_field_text(
                Field::from_field_id(1),
                "/src/pkg/main.go",
            ))?,
            1
        );
        assert_eq!(
            searcher.doc_freq(&tantivy::Term::from_field_text(
                Field::from_field_id(2),
                "/src",
            ))?,
            1
        );
        assert_eq!(
            searcher.doc_freq(&tantivy::Term::from_field_text(
                Field::from_field_id(2),
                "/src/pkg/main.go",
            ))?,
            1
        );
        assert_eq!(
            searcher.doc_freq(&tantivy::Term::from_field_text(
                Field::from_field_id(3),
                "database::table",
            ))?,
            1
        );
        Ok(())
    }

    #[test]
    fn test_build_schema_legacy_tokenizer_keeps_bm25_enabled() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0"]);
        let schema = TantivyIndexWriter::<TrackedDirectory<RamDirectory>>::build_schema(
            "STANDARD_V1",
            &layout,
        )?;
        let field_entry = schema.get_field_entry(layout.first_field().field());
        let FieldType::Str(text_options) = field_entry.field_type() else {
            panic!("expected text field");
        };
        let indexing = text_options.get_indexing_options().unwrap();
        assert_eq!(indexing.tokenizer(), "STANDARD_V1");
        assert!(indexing.fieldnorms());
        assert_eq!(
            indexing.index_option(),
            IndexRecordOption::WithFreqsAndPositions
        );
        Ok(())
    }
}
