// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, OnceLock},
};

use anyhow::{Result, anyhow};
use tantivy::{
    Term,
    query::{BooleanQuery, Occur, Query as TantivyQuery, TermQuery},
    schema::{Field, Schema},
    tokenizer::TextAnalyzer,
};

mod bm25;
pub use bm25::{Bm25Stats, PreparedBm25Stats};
mod expr;
pub use expr::{
    FTS_MATCH_EXPR_METADATA_VERSION, FtsMatchExpr, FtsMatchExprKind, FtsMatchFieldRef,
    FtsMatchPredicate, FtsMatchType, FtsScoreMode, parse_match_exprs,
};

/// Represent a Full Text Query. It is the parsed form of a query from the user.
#[derive(Clone)]
pub struct Query(Arc<QueryCore>);

struct QueryCore {
    info: tipb::FtsQueryInfo,
    field: Field,
    evaluation_schema: Schema,

    /// For indexed searcher.
    tantivy_query: Box<dyn TantivyQuery + 'static>,

    /// Tokenizer for `FtsQueryInfo.query_text`, chosen by the SQL/planner layer
    /// via `FtsQueryInfo.query_tokenizer`.
    ///
    /// This only builds the query-side terms searched in the index. It must not
    /// be reused to tokenize document text.
    query_tokenizer: TextAnalyzer,

    /// Physical analyzer for the selected index field, derived from tracked
    /// `FullTextIndexFieldDef` (or the legacy layout fallback).
    ///
    /// Indexed documents are tokenized at write time and are not re-tokenized
    /// on read. This analyzer is used for external/unindexed rows so their
    /// term frequencies match the indexed corpus.
    ///
    /// The two tokenizers diverge for non-standard analyzers. For example, an
    /// NGRAM index stores n-gram tokens from `"Hello"`, while the query `"hel"`
    /// may arrive already as a single term via `EXACT_VALUE_V1` or
    /// `STANDARD_V1`; a PATH index stores hierarchy prefixes, while the query
    /// prefix may be supplied as an exact path string.
    document_tokenizer: TextAnalyzer,

    /// For BruteScoredSearcher:
    /// Pre-tokenized query terms with their indices (deduplicated order of
    /// appearance).
    query_tokens: HashMap<String, /* token_index */ usize>,

    /// Query terms aligned to `query_tokens`'s `token_index`.
    ///
    /// This is used for BM25 global statistics accumulation without repeatedly
    /// constructing Tantivy `Term`s on hot paths.
    query_terms_by_token_idx: Vec<Term>,

    /// For BruteScoredSearcher:
    /// Occurrence count per token, aligned with `query_tokens` order.
    /// Tantivy is calculating BM25 by summing token scores and if there are
    /// duplicate tokens in the query, they will be counted multiple times.
    /// We provide the same score as Tantivy. The number of occurs for each
    /// token in the query: `[Token0, Token1, ...]` if there are duplicate
    /// token in one query they will be counted here.
    token_occurs: Vec<u32>,

    /// Prepared shard-local BM25 statistics for this query (if available).
    ///
    /// When present, indexed search will use this as Tantivy's
    /// `Bm25StatisticsProvider` so that scores from different index sources in
    /// the same shard read are on the same scale.
    prepared_bm25: OnceLock<PreparedBm25Stats>,
}

impl Query {
    /// Builds a legacy single-body query from `FtsQueryInfo` alone.
    ///
    /// The physical analyzer is inferred from `query_tokenizer` because legacy
    /// callers do not supply tracked `index_fields`. Production reads with
    /// tracked metadata should rebuild the query via
    /// [`Self::new_with_index_layout`].
    pub fn new(info: tipb::FtsQueryInfo) -> Result<Self> {
        let layout = crate::IndexLayout::legacy_body();
        let selected_field = layout.first_field().clone();
        Self::validate_selected_field(&layout, &selected_field)?;
        let analysis = crate::physical_index_analysis::legacy_physical_index_analysis(
            info.get_query_tokenizer(),
            &layout,
        )?;
        let document_tokenizer = analysis.document_tokenizer(&selected_field)?;
        Self::new_with_schema(
            info,
            selected_field.field(),
            analysis.into_schema(),
            document_tokenizer,
        )
    }

    /// Builds a query against an exact physical index definition.
    ///
    /// `index_fields` must be the immutable field definitions recorded with
    /// the tracked index and must have the same order as `index_layout`.
    pub fn new_with_index_layout(
        info: tipb::FtsQueryInfo,
        index_fields: &[kvenginepb::fts::FullTextIndexFieldDef],
        index_layout: &crate::IndexLayout,
        selected_field: &crate::SingleFieldLayout,
    ) -> Result<Self> {
        Self::validate_selected_field(index_layout, selected_field)?;
        let analysis = crate::physical_index_analysis::build_physical_index_analysis(
            index_fields,
            index_layout,
        )?;
        let document_tokenizer = analysis.document_tokenizer(selected_field)?;
        Self::new_with_schema(
            info,
            selected_field.field(),
            analysis.into_schema(),
            document_tokenizer,
        )
    }

    fn validate_selected_field(
        index_layout: &crate::IndexLayout,
        selected_field: &crate::SingleFieldLayout,
    ) -> Result<()> {
        if !index_layout
            .fields()
            .iter()
            .any(|field| field == selected_field)
        {
            return Err(anyhow!(
                "selected field {:?} with id {} is not part of the index layout",
                selected_field.field_name(),
                selected_field.field().field_id()
            ));
        }
        Ok(())
    }

    fn new_with_schema(
        info: tipb::FtsQueryInfo,
        field: Field,
        evaluation_schema: Schema,
        document_tokenizer: TextAnalyzer,
    ) -> Result<Self> {
        // Query text and document text follow different analyzer contracts:
        // query_tokenizer comes from the request; document_tokenizer comes from
        // the physical index definition of the selected field.
        let mut tokenizer = crate::TOKENIZERS
            .get(info.get_query_tokenizer())
            .ok_or_else(|| anyhow!("unsupported tokenizer {}", info.get_query_tokenizer()))?;

        let mut subqueries = Vec::new();
        let mut query_tokens = HashMap::new();
        let mut query_terms_by_token_idx = Vec::new();
        let mut token_occurs = Vec::new();
        let mut token_idx = 0usize;
        {
            let mut token_stream = tokenizer.token_stream(info.get_query_text());
            while token_stream.advance() {
                let token = token_stream.token_mut();
                let text = std::mem::take(&mut token.text);

                let term = tantivy::Term::from_field_text(field, &text);
                let term_query =
                    TermQuery::new(term, tantivy::schema::IndexRecordOption::WithFreqs);
                let boxed: Box<dyn TantivyQuery + 'static> = Box::new(term_query);
                subqueries.push((Occur::Should, boxed));

                let entry = query_tokens.entry(text);
                match entry {
                    Entry::Occupied(e) => {
                        token_occurs[*e.get()] += 1;
                    }
                    Entry::Vacant(e) => {
                        debug_assert_eq!(
                            query_terms_by_token_idx.len(),
                            token_idx,
                            "token_index must be contiguous starting from 0"
                        );
                        query_terms_by_token_idx
                            .push(tantivy::Term::from_field_text(field, e.key().as_str()));
                        e.insert(token_idx);
                        token_idx += 1;
                        token_occurs.push(1);
                    }
                }
            }
        }
        debug_assert_eq!(
            query_terms_by_token_idx.len(),
            query_tokens.len(),
            "query_terms_by_token_idx must align with query_tokens"
        );

        Ok(Query(Arc::new(QueryCore {
            info,
            field,
            evaluation_schema,
            tantivy_query: Box::new(BooleanQuery::new(subqueries)),
            query_tokenizer: tokenizer,
            document_tokenizer,
            query_tokens,
            query_terms_by_token_idx,
            token_occurs,
            prepared_bm25: OnceLock::new(),
        })))
    }

    /// Returns the query-side tokenizer from `FtsQueryInfo.query_tokenizer`.
    #[inline]
    pub fn tokenizer(&self) -> &TextAnalyzer {
        &self.0.query_tokenizer
    }

    /// Returns the physical index analyzer for the selected field.
    ///
    /// Use this to tokenize external/unindexed document text. Matching is done
    /// by comparing these document tokens against the terms produced by
    /// [`Self::tokenizer`].
    #[inline]
    pub fn document_tokenizer(&self) -> &TextAnalyzer {
        &self.0.document_tokenizer
    }

    #[inline]
    pub fn info(&self) -> &tipb::FtsQueryInfo {
        &self.0.info
    }

    #[inline]
    pub fn field(&self) -> Field {
        self.0.field
    }

    /// Returns the complete physical schema used to compile external-document
    /// evaluators.
    #[inline]
    pub fn evaluation_schema(&self) -> &Schema {
        &self.0.evaluation_schema
    }

    /// Returns the deduplicated query tokens with their indices.
    #[inline]
    pub fn query_tokens(&self) -> &HashMap<String, usize> {
        &self.0.query_tokens
    }

    /// Returns query terms aligned to `query_tokens`'s `token_index`.
    ///
    /// This is primarily used to avoid repeatedly constructing Tantivy `Term`s
    /// on hot paths (e.g. BM25 statistics accumulation across indexes).
    #[inline]
    pub fn query_terms_by_token_idx(&self) -> &[Term] {
        self.0.query_terms_by_token_idx.as_ref()
    }

    /// Returns occurrence counts per token aligned to `query_tokens` ordering.
    #[inline]
    pub fn token_occurs(&self) -> &[u32] {
        &self.0.token_occurs
    }

    /// Returns the tantivy query object.
    #[inline]
    pub fn tantivy_query(&self) -> &(dyn TantivyQuery + 'static) {
        &self.0.tantivy_query
    }

    /// Returns the prepared BM25 statistics if available.
    #[inline]
    pub fn prepared_bm25(&self) -> Option<&PreparedBm25Stats> {
        self.0.prepared_bm25.get()
    }

    /// Sets prepared BM25 statistics for this query if it has not been set.
    ///
    /// This is used to make scores produced by different index sources in the
    /// same shard read directly comparable by forcing them to use the same
    /// shard-local `(N, df, avgdl)` statistics.
    ///
    /// Returns `true` if the prepared statistics were stored by this call.
    pub fn prepare_bm25_once(&self, stats: Bm25Stats) -> Result<bool> {
        if self.prepared_bm25().is_some() {
            return Ok(false);
        }
        if stats.doc_freqs_by_token_idx.len() != self.query_tokens().len() {
            return Err(anyhow!(
                "doc_freqs_by_token_idx length {} does not match query_tokens length {}",
                stats.doc_freqs_by_token_idx.len(),
                self.query_tokens().len()
            ));
        }

        let prepared = PreparedBm25Stats::new(
            self.query_terms_by_token_idx(),
            stats.total_docs,
            stats.total_tokens,
            stats.doc_freqs_by_token_idx,
        )?;
        Ok(self.0.prepared_bm25.set(prepared).is_ok())
    }
}

impl std::convert::TryFrom<tipb::FtsQueryInfo> for Query {
    type Error = anyhow::Error;

    #[inline]
    fn try_from(info: tipb::FtsQueryInfo) -> Result<Self> {
        Self::new(info)
    }
}

pub mod test_util {
    use anyhow::anyhow;
    use kvenginepb::fts::{
        FullTextAnalyzerType, FullTextIndexFieldDef, FullTextIndexFieldOption, NgramOption,
    };

    use super::Query;

    pub const DEFAULT_FTS_TOP_K: u32 = 10;
    pub const DEFAULT_FTS_COLUMN_ID: i64 = 130;
    pub const DEFAULT_FTS_INDEX_ID: i64 = 42;
    pub const DEFAULT_FTS_TOKENIZER: &str = "STANDARD_V1";

    pub fn standard_index_field(col_id: i64, enable_bm25: bool) -> FullTextIndexFieldDef {
        let mut index_field = FullTextIndexFieldDef::new();
        index_field.set_col_id(col_id);
        let mut option = FullTextIndexFieldOption::new();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerStandardV1);
        option.set_enable_bm25(enable_bm25);
        index_field.set_index_field_option(option);
        index_field
    }

    /// Builds a query for legacy single-field index layouts in tests.
    ///
    /// Production code should use [`Query::new_with_index_layout`] with tracked
    /// `index_fields` instead.
    pub fn make_query_with_legacy_single_field_layout(
        info: tipb::FtsQueryInfo,
        layout: &crate::SingleFieldLayout,
    ) -> anyhow::Result<Query> {
        if layout.field() != crate::SINGLE_TEXT_FIELD {
            return Err(anyhow!(
                "legacy single-field layout requires field id 0, got {}",
                layout.field().field_id()
            ));
        }
        let index_layout = crate::IndexLayout::new(vec![layout.clone()]);
        let index_fields = [standard_index_field(DEFAULT_FTS_COLUMN_ID, true)];
        Query::new_with_index_layout(info, &index_fields, &index_layout, layout)
    }

    /// Builds an NGRAM full-text field definition for tests.
    pub fn ngram_index_field(
        col_id: i64,
        min_gram: u64,
        max_gram: u64,
        granularity: &str,
        lower_case: bool,
        enable_bm25: bool,
    ) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        let option = field.mut_index_field_option();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerNgramV1);
        option.set_enable_bm25(enable_bm25);
        let mut ngram = NgramOption::new();
        ngram.set_min_gram(min_gram);
        ngram.set_max_gram(max_gram);
        ngram.set_granularity(granularity.to_string());
        ngram.set_lower_case(lower_case);
        option.set_ngram(ngram);
        field
    }

    pub struct PlainFtsQueryInfo {
        pub query: String,
        pub top_k: u32,
        pub column_id: i64,
        pub index_id: i64,
        pub tokenizer: String,
    }

    impl Default for PlainFtsQueryInfo {
        fn default() -> Self {
            Self {
                query: String::new(),
                top_k: DEFAULT_FTS_TOP_K,
                column_id: DEFAULT_FTS_COLUMN_ID,
                index_id: DEFAULT_FTS_INDEX_ID,
                tokenizer: DEFAULT_FTS_TOKENIZER.to_string(),
            }
        }
    }

    impl PlainFtsQueryInfo {
        pub fn as_query_info(&self) -> tipb::FtsQueryInfo {
            let mut info = tipb::FtsQueryInfo::new();
            info.set_query_text(self.query.clone());
            info.set_top_k(self.top_k);
            info.set_index_id(self.index_id);
            info.set_query_tokenizer(self.tokenizer.clone());

            // Create a ColumnInfo for the column_id
            let mut column_info = tipb::ColumnInfo::new();
            column_info.set_column_id(self.column_id);
            column_info.set_tp(0xfe); // FieldTypeTp::String
            info.mut_columns().push(column_info);

            info
        }
    }

    /// Creates a new query for searching with scoring.
    pub fn make_scored_query(plain_info: &PlainFtsQueryInfo) -> Query {
        let mut info = plain_info.as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
        Query::new(info).unwrap()
    }

    /// Creates a new query for searching without scoring.
    pub fn make_unscored_query(plain_info: &PlainFtsQueryInfo) -> Query {
        let mut info = plain_info.as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        Query::new(info).unwrap()
    }
}
