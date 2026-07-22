// Copyright 2026 PingCAP, Inc.

use anyhow::{Context, Result, bail};
use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef, FullTextIndexFieldOption};
use tantivy::{
    schema::{IndexRecordOption, Schema, TextFieldIndexing},
    tokenizer::TokenizerManager,
};

/// Physical Tantivy schema and analyzers derived from tracked index metadata.
///
/// Shared by index writers and query construction so both paths use the same
/// field options, tokenizer registration, and evaluation schema.
pub(crate) struct PhysicalIndexAnalysis {
    schema: Schema,
    tokenizers: TokenizerManager,
    tokenizer_names: Vec<String>,
}

impl PhysicalIndexAnalysis {
    pub(crate) fn document_tokenizer(
        &self,
        selected_field: &crate::SingleFieldLayout,
    ) -> Result<tantivy::tokenizer::TextAnalyzer> {
        let field_idx = selected_field.field().field_id() as usize;
        let tokenizer_name = self.tokenizer_names.get(field_idx).ok_or_else(|| {
            anyhow::anyhow!(
                "selected field id {} has no physical tokenizer",
                selected_field.field().field_id()
            )
        })?;
        self.tokenizers.get(tokenizer_name).ok_or_else(|| {
            anyhow::anyhow!(
                "physical tokenizer {:?} is not registered for selected field {:?}",
                tokenizer_name,
                selected_field.field_name()
            )
        })
    }

    pub(crate) fn into_schema(self) -> Schema {
        self.schema
    }

    pub(crate) fn into_parts(self) -> (Schema, TokenizerManager) {
        (self.schema, self.tokenizers)
    }
}

pub fn build_schema_with_index_fields(
    index_fields: &[FullTextIndexFieldDef],
    layout: &crate::IndexLayout,
) -> Result<Schema> {
    Ok(build_physical_index_analysis(index_fields, layout)?.schema)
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
        .map(|tokenizer_name| legacy_index_field(tokenizer_name.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    build_schema_with_index_fields(&index_fields, layout)
}

pub fn build_schema(tokenizer_name: &str, layout: &crate::IndexLayout) -> Result<Schema> {
    build_schema_with_field_tokenizers(
        std::iter::repeat_n(tokenizer_name, layout.fields().len()),
        layout,
    )
}

pub(crate) fn physical_index_analysis(
    index_fields: &[FullTextIndexFieldDef],
    layout: &crate::IndexLayout,
) -> Result<PhysicalIndexAnalysis> {
    build_physical_index_analysis(index_fields, layout)
}

pub(crate) fn legacy_physical_index_analysis(
    tokenizer_name: &str,
    layout: &crate::IndexLayout,
) -> Result<PhysicalIndexAnalysis> {
    let index_fields = std::iter::repeat_n(tokenizer_name, layout.fields().len())
        .map(legacy_index_field)
        .collect::<Result<Vec<_>>>()?;
    physical_index_analysis(&index_fields, layout)
}

fn build_physical_index_analysis(
    index_fields: &[FullTextIndexFieldDef],
    layout: &crate::IndexLayout,
) -> Result<PhysicalIndexAnalysis> {
    let tokenizer_names = validate_index_fields(index_fields, layout)?;
    let schema = build_schema_with_validated_index_fields(index_fields, layout, &tokenizer_names)?;
    let tokenizers = index_tokenizers_from_index_fields(index_fields, &tokenizer_names)?;
    Ok(PhysicalIndexAnalysis {
        schema,
        tokenizers,
        tokenizer_names,
    })
}

pub(crate) fn legacy_index_field(tokenizer_name: &str) -> Result<FullTextIndexFieldDef> {
    let mut index_field = FullTextIndexFieldDef::new();
    let mut index_field_option = FullTextIndexFieldOption::new();
    index_field_option.set_analyzer_type(legacy_tokenizer_name_to_analyzer_type(tokenizer_name)?);
    index_field_option.set_enable_bm25(true);
    index_field.set_index_field_option(index_field_option);
    Ok(index_field)
}

fn legacy_tokenizer_name_to_analyzer_type(tokenizer_name: &str) -> Result<FullTextAnalyzerType> {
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
                    ngram_spec(index_field, field_idx)?;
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
            analyzer_type_to_tokenizer_name(analyzer_type, field_idx)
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
                    ngram_spec(index_field, field_idx)?.text_analyzer(),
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
                .set_indexing_options(text_field_indexing(option, tokenizer_name)),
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
