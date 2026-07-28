// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, OnceLock},
};

use anyhow::{Result, anyhow, bail};
use kvenginepb::fts::FullTextIndexFieldDef;
use tantivy::{
    Term,
    query::{BooleanQuery, Occur, Query as TantivyQuery, TermQuery},
    schema::Field,
    tokenizer::TextAnalyzer,
};

mod bm25;
pub use bm25::{Bm25Stats, PreparedBm25Stats};
mod expr;
mod tantivy_query;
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

    /// Executable query for indexed search. `None` is only valid when
    /// `match_expr` is present and still needs index-layout resolution.
    tantivy_query: Option<Box<dyn TantivyQuery + 'static>>,

    /// Parsed match-expression metadata when this query uses the new
    /// multi-field representation. Placeholder queries must be resolved with an
    /// index layout before they can be executed by Tantivy.
    match_expr: Option<FtsMatchExpr>,

    /// For BruteScoredSearcher:
    /// The tokenizer used to tokenize the query text. Currently it is also used
    /// to tokenize the document text.
    query_tokenizer: TextAnalyzer,

    /// For BruteScoredSearcher:
    /// Pre-tokenized query terms with their indices (deduplicated order of
    /// appearance).
    query_tokens: HashMap<String, /* token_index */ usize>,

    /// Query terms aligned to `query_tokens`'s `token_index`.
    ///
    /// This is used for BM25 global statistics accumulation without repeatedly
    /// constructing Tantivy `Term`s on hot paths.
    query_terms_by_token_idx: Vec<Term>,

    /// Deduplicated terms whose Tantivy weights require BM25 statistics.
    bm25_terms: Vec<Term>,

    /// Physical fields whose token totals are required by BM25.
    bm25_fields: Vec<Field>,

    /// Maps brute-force match token indices to `bm25_terms` indices.
    ///
    /// Match-expression queries may also contain filter terms, so the two
    /// vectors are not necessarily the same length.
    brute_bm25_term_indices: Vec<usize>,

    /// For BruteScoredSearcher:
    /// Occurrence count per token, aligned with `query_tokens` order.
    /// Tantivy is calculating BM25 by summing token scores and if there are
    /// duplicate tokens in the query, they will be counted multiple times.
    /// We provide the same score as Tantivy. The number of occurs for each
    /// token in the query: `[Token0, Token1, ...]` if there are duplicate
    /// token in one query they will be counted here.
    token_occurs: Vec<u32>,

    /// Prepared global BM25 statistics for this query (if available).
    ///
    /// When present, indexed search will use this as Tantivy's
    /// `Bm25StatisticsProvider` so that scores from different indexes are on
    /// the same scale.
    prepared_bm25: OnceLock<PreparedBm25Stats>,
}

impl Query {
    pub fn new(info: tipb::FtsQueryInfo) -> Result<Self> {
        if !info.get_match_expr().is_empty() {
            let match_expr = parse_match_exprs(info.get_match_expr())?;
            tantivy_query::validate_scored_match_expr(&info, &match_expr)?;
            return Self::new_match_expr_placeholder(info, match_expr);
        }
        Self::new_with_field(info, crate::SINGLE_TEXT_FIELD)
    }

    pub fn new_with_single_field_layout(
        info: tipb::FtsQueryInfo,
        layout: &crate::SingleFieldLayout,
    ) -> Result<Self> {
        if !info.get_match_expr().is_empty() {
            bail!("match_expr queries require index-layout resolution");
        }
        Self::new_with_field(info, layout.field())
    }

    pub fn new_with_field(info: tipb::FtsQueryInfo, field: Field) -> Result<Self> {
        if !info.get_match_expr().is_empty() {
            bail!("match_expr queries require index-layout resolution");
        }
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
        let bm25_terms = query_terms_by_token_idx.clone();
        let brute_bm25_term_indices = (0..bm25_terms.len()).collect();

        Ok(Query(Arc::new(QueryCore {
            info,
            field,
            tantivy_query: Some(Box::new(BooleanQuery::new(subqueries))),
            match_expr: None,
            query_tokenizer: tokenizer,
            query_tokens,
            query_terms_by_token_idx,
            bm25_terms,
            bm25_fields: vec![field],
            brute_bm25_term_indices,
            token_occurs,
            prepared_bm25: OnceLock::new(),
        })))
    }

    pub fn new_with_index_layout(
        info: tipb::FtsQueryInfo,
        tracked_index_fields: &[FullTextIndexFieldDef],
        index_layout: &crate::IndexLayout,
    ) -> Result<Self> {
        if info.get_match_expr().is_empty() {
            if index_layout.fields().len() != 1 {
                bail!(
                    "legacy FTS query without match_expr requires a single-field layout, got {} fields",
                    index_layout.fields().len()
                );
            }
            return Self::new_with_field(info, index_layout.first_field().field());
        }

        let match_expr = parse_match_exprs(info.get_match_expr())?;
        tantivy_query::validate_scored_match_expr(&info, &match_expr)?;
        Self::new_match_expr_with_index_layout(info, match_expr, tracked_index_fields, index_layout)
    }

    pub fn resolve_with_index_layout(
        &self,
        tracked_index_fields: &[FullTextIndexFieldDef],
        index_layout: &crate::IndexLayout,
    ) -> Result<Self> {
        if self.0.tantivy_query.is_some() {
            return Ok(self.clone());
        }
        let match_expr = self
            .0
            .match_expr
            .clone()
            .ok_or_else(|| anyhow!("missing parsed match_expr on placeholder query"))?;
        Self::new_match_expr_with_index_layout(
            self.info().clone(),
            match_expr,
            tracked_index_fields,
            index_layout,
        )
    }

    /// Resolves a match-expression query for indexed and brute-force search.
    pub fn resolve_for_indexed_and_brute_force(
        &self,
        tracked_index_fields: &[FullTextIndexFieldDef],
        index_layout: &crate::IndexLayout,
    ) -> Result<Self> {
        let match_expr = self
            .0
            .match_expr
            .clone()
            .ok_or_else(|| anyhow!("missing parsed match_expr on placeholder query"))?;
        let (lowered, brute_force_match_field) =
            tantivy_query::lower_match_expr_query_for_indexed_and_brute_force(
                self.info(),
                &match_expr,
                tracked_index_fields,
                index_layout,
            )?;
        Self::new_match_expr_from_lowered(
            self.info().clone(),
            match_expr,
            lowered,
            Some(brute_force_match_field),
        )
    }

    fn new_match_expr_placeholder(
        info: tipb::FtsQueryInfo,
        match_expr: FtsMatchExpr,
    ) -> Result<Self> {
        let tokenizer = crate::TOKENIZERS
            .get("STANDARD_V1")
            .ok_or_else(|| anyhow!("missing STANDARD_V1 tokenizer"))?;
        Ok(Query(Arc::new(QueryCore {
            info,
            field: crate::SINGLE_TEXT_FIELD,
            tantivy_query: None,
            match_expr: Some(match_expr),
            query_tokenizer: tokenizer,
            query_tokens: HashMap::new(),
            query_terms_by_token_idx: Vec::new(),
            bm25_terms: Vec::new(),
            bm25_fields: Vec::new(),
            brute_bm25_term_indices: Vec::new(),
            token_occurs: Vec::new(),
            prepared_bm25: OnceLock::new(),
        })))
    }

    fn new_match_expr_with_index_layout(
        info: tipb::FtsQueryInfo,
        match_expr: FtsMatchExpr,
        tracked_index_fields: &[FullTextIndexFieldDef],
        index_layout: &crate::IndexLayout,
    ) -> Result<Self> {
        let lowered = tantivy_query::lower_match_expr_query(
            &info,
            &match_expr,
            tracked_index_fields,
            index_layout,
        )?;
        Self::new_match_expr_from_lowered(info, match_expr, lowered, None)
    }

    fn new_match_expr_from_lowered(
        info: tipb::FtsQueryInfo,
        match_expr: FtsMatchExpr,
        lowered: tantivy_query::LoweredMatchExprQuery,
        brute_force_match_field: Option<Field>,
    ) -> Result<Self> {
        let mut bm25_fields = lowered
            .bm25_terms
            .iter()
            .map(Term::field)
            .collect::<Vec<_>>();
        bm25_fields.sort_unstable();
        bm25_fields.dedup();
        let (
            field,
            tokenizer,
            query_tokens,
            query_terms_by_token_idx,
            brute_bm25_term_indices,
            token_occurs,
        ) = if let Some(field) = brute_force_match_field {
            let mut legacy_info = info.clone();
            legacy_info.mut_match_expr().clear();
            let legacy_query = Self::new_with_field(legacy_info, field)?;
            let brute_bm25_term_indices = legacy_query
                .query_terms_by_token_idx()
                .iter()
                .map(|term| {
                    lowered
                        .bm25_terms
                        .iter()
                        .position(|candidate| candidate == term)
                        .ok_or_else(|| {
                            anyhow!(
                                "brute-force match term is missing from FTS match_expr BM25 terms"
                            )
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            (
                field,
                legacy_query.0.query_tokenizer.clone(),
                legacy_query.0.query_tokens.clone(),
                legacy_query.0.query_terms_by_token_idx.clone(),
                brute_bm25_term_indices,
                legacy_query.0.token_occurs.clone(),
            )
        } else {
            (
                crate::SINGLE_TEXT_FIELD,
                crate::TOKENIZERS
                    .get("STANDARD_V1")
                    .ok_or_else(|| anyhow!("missing STANDARD_V1 tokenizer"))?,
                HashMap::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            )
        };
        Ok(Query(Arc::new(QueryCore {
            info,
            field,
            tantivy_query: Some(lowered.query),
            match_expr: Some(match_expr),
            query_tokenizer: tokenizer,
            query_tokens,
            query_terms_by_token_idx,
            bm25_terms: lowered.bm25_terms,
            bm25_fields,
            brute_bm25_term_indices,
            token_occurs,
            prepared_bm25: OnceLock::new(),
        })))
    }

    #[inline]
    pub fn tokenizer(&self) -> &TextAnalyzer {
        &self.0.query_tokenizer
    }

    #[inline]
    pub fn info(&self) -> &tipb::FtsQueryInfo {
        &self.0.info
    }

    #[inline]
    pub fn uses_match_expr(&self) -> bool {
        self.0.match_expr.is_some()
    }

    /// Returns whether the match expression contains a filter-mode subtree.
    pub fn has_filter_match_expr(&self) -> bool {
        fn contains_filter(expression: &FtsMatchExpr) -> bool {
            if expression.score_mode == FtsScoreMode::Filter {
                return true;
            }
            match &expression.kind {
                FtsMatchExprKind::Match(_) => false,
                FtsMatchExprKind::And(children) | FtsMatchExprKind::Or(children) => {
                    children.iter().any(contains_filter)
                }
                FtsMatchExprKind::Not(child) => contains_filter(child),
            }
        }

        self.0
            .match_expr
            .as_ref()
            .map(contains_filter)
            .unwrap_or(false)
    }

    #[inline]
    pub fn field(&self) -> Field {
        self.0.field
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

    /// Returns the deduplicated terms whose weights require global BM25
    /// statistics.
    #[inline]
    pub fn bm25_terms(&self) -> &[Term] {
        &self.0.bm25_terms
    }

    /// Returns the physical fields that require global BM25 token totals.
    #[inline]
    pub fn bm25_fields(&self) -> &[Field] {
        &self.0.bm25_fields
    }

    #[inline]
    pub fn brute_bm25_term_indices(&self) -> &[usize] {
        &self.0.brute_bm25_term_indices
    }

    /// Returns occurrence counts per token aligned to `query_tokens` ordering.
    #[inline]
    pub fn token_occurs(&self) -> &[u32] {
        &self.0.token_occurs
    }

    /// Returns the executable Tantivy query.
    ///
    /// Match-expression queries must first be resolved against their index
    /// layout with [`Self::resolve_with_index_layout`].
    #[inline]
    pub fn tantivy_query(&self) -> Result<&(dyn TantivyQuery + 'static)> {
        self.0.tantivy_query.as_deref().ok_or_else(|| {
            anyhow!("match_expr query must be resolved with an index layout before search")
        })
    }

    /// Returns the prepared BM25 statistics if available.
    #[inline]
    pub fn prepared_bm25(&self) -> Option<&PreparedBm25Stats> {
        self.0.prepared_bm25.get()
    }

    /// Sets prepared BM25 statistics for this query if it has not been set.
    ///
    /// This is used to make scores produced by different sources directly
    /// comparable by forcing them to use the same global `(N, df, avgdl)`
    /// statistics.
    ///
    /// Returns `true` if the prepared statistics were stored by this call.
    pub fn prepare_bm25_once(&self, stats: Bm25Stats) -> Result<bool> {
        if self.prepared_bm25().is_some() {
            return Ok(false);
        }
        if stats.doc_freqs_by_term_idx.len() != self.bm25_terms().len() {
            return Err(anyhow!(
                "doc_freqs_by_term_idx length {} does not match BM25 terms length {}",
                stats.doc_freqs_by_term_idx.len(),
                self.bm25_terms().len()
            ));
        }

        let prepared = PreparedBm25Stats::new(
            self.bm25_terms(),
            stats.total_docs,
            stats.total_tokens_by_field,
            stats.doc_freqs_by_term_idx,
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
    use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef, NgramOption};

    use super::Query;

    pub const DEFAULT_FTS_TOP_K: u32 = 10;
    pub const DEFAULT_FTS_COLUMN_ID: i64 = 130;
    pub const DEFAULT_FTS_INDEX_ID: i64 = 42;
    pub const DEFAULT_FTS_TOKENIZER: &str = "STANDARD_V1";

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

#[cfg(test)]
mod tests {
    use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef, FullTextIndexFieldOption};
    use tantivy::schema::Field;

    use super::{
        test_util::{PlainFtsQueryInfo, ngram_index_field},
        *,
    };

    fn field_ref(col_id: i64, index_field: &str) -> serde_json::Value {
        serde_json::json!({
            "col_id": col_id,
            "index_field": index_field,
        })
    }

    fn match_expr_metadata(
        score_mode: &str,
        query_text: &str,
        fields: Vec<serde_json::Value>,
    ) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "version": FTS_MATCH_EXPR_METADATA_VERSION,
            "score_mode": score_mode,
            "query_text": query_text,
            "fields": fields,
        }))
        .unwrap()
    }

    fn match_leaf(
        sig: tipb::ScalarFuncSig,
        score_mode: &str,
        query_text: &str,
        fields: Vec<serde_json::Value>,
    ) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        expr.set_val(match_expr_metadata(score_mode, query_text, fields));
        expr
    }

    fn path_index_field(col_id: i64, delimiter: &str, enable_bm25: bool) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        let option = field.mut_index_field_option();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1);
        option.set_enable_bm25(enable_bm25);
        option
            .mut_path_hierarchy()
            .set_delimiter(delimiter.to_string());
        field
    }

    fn exact_index_field(col_id: i64, enable_bm25: bool) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        let mut option = FullTextIndexFieldOption::new();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerExactValueV1);
        option.set_enable_bm25(enable_bm25);
        field.set_index_field_option(option);
        field
    }

    fn standard_index_field(col_id: i64, enable_bm25: bool) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        let mut option = FullTextIndexFieldOption::new();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerStandardV1);
        option.set_enable_bm25(enable_bm25);
        field.set_index_field_option(option);
        field
    }

    fn doc_ids(results: &[crate::ScoredResult]) -> Vec<u32> {
        results.iter().map(|result| result.doc_id).collect()
    }

    fn score_for_doc(results: &[crate::ScoredResult], doc_id: u32) -> f32 {
        results
            .iter()
            .find(|result| result.doc_id == doc_id)
            .unwrap()
            .score
    }

    #[test]
    fn test_match_expr_query_requires_resolution_before_search() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0"]);
        let index_fields = vec![standard_index_field(101, true)];
        let mut writer =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer.add_document_fields([(Field::from_field_id(0), "rust")])?;
        let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchWord,
            "inherit",
            "rust",
            vec![field_ref(101, "STANDARD_V1")],
        ));
        let query = Query::new(info)?;
        let unresolved_error = match query.tantivy_query() {
            Ok(_) => panic!("expected unresolved match_expr query"),
            Err(error) => error,
        };
        assert!(
            unresolved_error
                .to_string()
                .contains("must be resolved with an index layout")
        );
        let err = match reader.search_new(&query) {
            Ok(_) => panic!("expected unresolved match_expr query to fail"),
            Err(err) => err.to_string(),
        };
        assert!(err.contains("must be resolved with an index layout"));
        Ok(())
    }

    #[test]
    fn test_match_expr_resolves_same_column_different_index_fields() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(0), "0", false),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", false),
        ]);
        let index_fields = vec![
            exact_index_field(202, false),
            path_index_field(202, "/", false),
        ];
        let mut writer =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer.add_document_fields([
            (Field::from_field_id(0), "/src/pkg/main.go"),
            (Field::from_field_id(1), "/src/pkg/main.go"),
        ])?;
        writer.add_document_fields([
            (Field::from_field_id(0), "/tmp/file.txt"),
            (Field::from_field_id(1), "/tmp/file.txt"),
        ])?;
        let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchWord,
            "inherit",
            "/src/",
            vec![field_ref(202, "PATH_HIERARCHY_V1")],
        ));
        let query = Query::new(info)?.resolve_with_index_layout(&index_fields, &layout)?;

        let mut results = Vec::new();
        reader.search(&query, &mut results)?;
        assert_eq!(doc_ids(&results), vec![0]);
        Ok(())
    }

    #[test]
    fn test_match_expr_ngram_terms_use_and() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0"]);
        let index_fields = vec![ngram_index_field(202, 3, 3, "WORD", false, true)];
        let mut writer =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer.add_document_fields([(Field::from_field_id(0), "database systems")])?;
        writer.add_document_fields([(Field::from_field_id(0), "database storage")])?;
        let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchWord,
            "inherit",
            "database systems",
            vec![field_ref(202, "NGRAM_V1")],
        ));
        let query = Query::new(info)?.resolve_with_index_layout(&index_fields, &layout)?;

        let mut results = Vec::new();
        reader.search(&query, &mut results)?;
        assert_eq!(doc_ids(&results), vec![0]);
        Ok(())
    }

    #[test]
    fn test_match_expr_filter_leaf_uses_constant_zero_score() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0"]);
        let index_fields = vec![standard_index_field(101, true)];
        let mut writer =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer.add_document_fields([(Field::from_field_id(0), "rust search")])?;
        let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchWord,
            "filter",
            "rust",
            vec![field_ref(101, "STANDARD_V1")],
        ));
        let query = Query::new(info)?.resolve_with_index_layout(&index_fields, &layout)?;
        assert_eq!(query.bm25_terms().len(), 1);
        assert_eq!(query.bm25_fields().len(), 1);

        let mut stats = Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        assert!(query.prepare_bm25_once(stats)?);

        let mut results = Vec::new();
        reader.search(&query, &mut results)?;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].doc_id, 0);
        assert_eq!(results[0].score, 0.0);
        Ok(())
    }

    fn and_expr(left: tipb::Expr, right: tipb::Expr) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::LogicalAnd);
        expr.set_val(br#"{"version":1}"#.to_vec());
        expr.set_children(vec![left, right].into());
        expr
    }

    #[test]
    fn test_match_expr_brute_force_match_ignores_filter_terms() -> Result<()> {
        let brute_force_match_layout =
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", true);
        let filter_layout =
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(0), "0", false);
        let layout = crate::IndexLayout::new(vec![
            filter_layout.clone(),
            brute_force_match_layout.clone(),
        ]);
        let index_fields = vec![
            exact_index_field(202, false),
            standard_index_field(101, true),
        ];
        let mut writer =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer.add_document_fields([
            (brute_force_match_layout.field(), "rust search"),
            (filter_layout.field(), "tenant-a"),
        ])?;
        writer.add_document_fields([
            (brute_force_match_layout.field(), "rust search"),
            (filter_layout.field(), "tenant-b"),
        ])?;
        let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

        let mut info = PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 101,
            ..Default::default()
        }
        .as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
        info.mut_match_expr().push(and_expr(
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "inherit",
                "rust",
                vec![field_ref(101, "STANDARD_V1")],
            ),
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "filter",
                "tenant-a",
                vec![field_ref(202, "EXACT_VALUE_V1")],
            ),
        ));
        let query =
            Query::new(info)?.resolve_for_indexed_and_brute_force(&index_fields, &layout)?;

        let mut stats = Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        assert!(query.prepare_bm25_once(stats)?);

        let mut indexed_results = Vec::new();
        reader.search(&query, &mut indexed_results)?;
        assert_eq!(doc_ids(&indexed_results), vec![0]);

        let mut brute = crate::BruteScoredSearcher::new(&query)?;
        brute.add_document("rust search");
        brute.add_document("other");
        let mut brute_results = Vec::new();
        brute.search(&mut brute_results)?;
        assert_eq!(doc_ids(&brute_results), vec![0]);
        Ok(())
    }

    #[test]
    fn test_indexed_and_brute_force_rejects_match_mismatch() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(0), "0", true),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", false),
        ]);
        let index_fields = vec![
            standard_index_field(101, true),
            exact_index_field(202, false),
        ];
        let mut info = PlainFtsQueryInfo {
            query: "different".to_string(),
            column_id: 101,
            ..Default::default()
        }
        .as_query_info();
        info.mut_match_expr().push(and_expr(
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "inherit",
                "rust",
                vec![field_ref(101, "STANDARD_V1")],
            ),
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "filter",
                "tenant-a",
                vec![field_ref(202, "EXACT_VALUE_V1")],
            ),
        ));

        let error = Query::new(info)?
            .resolve_for_indexed_and_brute_force(&index_fields, &layout)
            .err()
            .expect("brute-force query text mismatch must fail");
        assert!(
            error
                .to_string()
                .contains("query text does not match brute-force query text")
        );
        Ok(())
    }

    #[test]
    fn test_indexed_and_brute_force_rejects_unsupported_filter() -> Result<()> {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(0), "0", true),
            crate::SingleFieldLayout::new_with_field_and_bm25(Field::from_field_id(1), "1", false),
        ]);
        let index_fields = vec![
            standard_index_field(101, true),
            standard_index_field(202, false),
        ];
        let mut info = PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 101,
            ..Default::default()
        }
        .as_query_info();
        info.mut_match_expr().push(and_expr(
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "inherit",
                "rust",
                vec![field_ref(101, "STANDARD_V1")],
            ),
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "filter",
                "tenant-a",
                vec![field_ref(202, "STANDARD_V1")],
            ),
        ));

        let error = Query::new(info)?
            .resolve_for_indexed_and_brute_force(&index_fields, &layout)
            .err()
            .expect("unsupported indexed filter must fail");
        assert!(error.to_string().contains("unsupported indexed FTS filter"));
        Ok(())
    }

    #[test]
    fn test_indexed_and_brute_force_rejects_multiple_match_leaves() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0"]);
        let index_fields = vec![standard_index_field(101, true)];
        let mut info = PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 101,
            ..Default::default()
        }
        .as_query_info();
        info.mut_match_expr().push(and_expr(
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "inherit",
                "rust",
                vec![field_ref(101, "STANDARD_V1")],
            ),
            match_leaf(
                tipb::ScalarFuncSig::FtsMatchWord,
                "inherit",
                "rust",
                vec![field_ref(101, "STANDARD_V1")],
            ),
        ));

        let error = Query::new(info)?
            .resolve_for_indexed_and_brute_force(&index_fields, &layout)
            .err()
            .expect("multiple brute-force match leaves must fail");
        assert!(error.to_string().contains("got more than 1"));
        Ok(())
    }

    #[test]
    fn test_match_expr_rejects_scored_multi_token_prefix() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0"]);
        let index_fields = vec![standard_index_field(101, true)];
        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchPrefix,
            "inherit",
            "rust search",
            vec![field_ref(101, "STANDARD_V1")],
        ));

        let error = match Query::new(info)?.resolve_with_index_layout(&index_fields, &layout) {
            Ok(_) => panic!("expected scored multi-token prefix query to fail"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("scored multi-token FTS prefix query")
        );
        Ok(())
    }

    #[test]
    fn test_match_expr_global_bm25_stats_cover_multiple_fields() -> Result<()> {
        let layout = crate::IndexLayout::from_field_names(["0", "1"]);
        let index_fields = vec![
            standard_index_field(101, true),
            standard_index_field(202, true),
        ];

        let mut writer_a =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer_a.add_document_fields([
            (Field::from_field_id(0), "rust rust rust"),
            (Field::from_field_id(1), "other"),
        ])?;
        writer_a.add_document_fields([
            (Field::from_field_id(0), "other"),
            (Field::from_field_id(1), "other"),
        ])?;
        let reader_a = crate::IndexReader::from_tantivy_index(writer_a.finalize()?)?;

        let mut writer_b =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer_b.add_document_fields([
            (Field::from_field_id(0), "other"),
            (Field::from_field_id(1), "rust rust"),
        ])?;
        writer_b.add_document_fields([
            (Field::from_field_id(0), "other"),
            (Field::from_field_id(1), "other"),
        ])?;
        let reader_b = crate::IndexReader::from_tantivy_index(writer_b.finalize()?)?;

        let mut writer_combined =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        writer_combined.add_document_fields([
            (Field::from_field_id(0), "rust rust rust"),
            (Field::from_field_id(1), "other"),
        ])?;
        writer_combined.add_document_fields([
            (Field::from_field_id(0), "other"),
            (Field::from_field_id(1), "other"),
        ])?;
        writer_combined.add_document_fields([
            (Field::from_field_id(0), "other"),
            (Field::from_field_id(1), "rust rust"),
        ])?;
        writer_combined.add_document_fields([
            (Field::from_field_id(0), "other"),
            (Field::from_field_id(1), "other"),
        ])?;
        let reader_combined = crate::IndexReader::from_tantivy_index(writer_combined.finalize()?)?;

        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchWord,
            "inherit",
            "rust",
            vec![field_ref(101, "STANDARD_V1"), field_ref(202, "STANDARD_V1")],
        ));
        let prepared_query =
            Query::new(info.clone())?.resolve_with_index_layout(&index_fields, &layout)?;
        assert_eq!(prepared_query.bm25_terms().len(), 2);
        assert_eq!(prepared_query.bm25_fields().len(), 2);

        let mut stats = Bm25Stats::empty(&prepared_query);
        reader_a.accumulate_bm25_stats(&prepared_query, &mut stats)?;
        reader_b.accumulate_bm25_stats(&prepared_query, &mut stats)?;
        assert!(prepared_query.prepare_bm25_once(stats)?);

        let combined_query = Query::new(info)?.resolve_with_index_layout(&index_fields, &layout)?;
        let mut results_a = Vec::new();
        let mut results_b = Vec::new();
        let mut results_combined = Vec::new();
        reader_a.search(&prepared_query, &mut results_a)?;
        reader_b.search(&prepared_query, &mut results_b)?;
        reader_combined.search(&combined_query, &mut results_combined)?;

        let score_a = score_for_doc(&results_a, 0);
        let score_b = score_for_doc(&results_b, 0);
        let combined_score_a = score_for_doc(&results_combined, 0);
        let combined_score_b = score_for_doc(&results_combined, 2);
        assert!((score_a - combined_score_a).abs() < 1e-6);
        assert!((score_b - combined_score_b).abs() < 1e-6);
        Ok(())
    }
}
