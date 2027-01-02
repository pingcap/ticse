// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use anyhow::{Result, anyhow, bail};
use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef};
use tantivy::{
    Term,
    query::{
        AllQuery, BooleanQuery, ConstScoreQuery, EmptyQuery, FuzzyTermQuery, Occur,
        PhrasePrefixQuery, PhraseQuery, Query as TantivyQuery, TermQuery,
    },
    schema::{Field, IndexRecordOption},
    tokenizer::{TextAnalyzer, TokenStream},
};

use super::{
    FtsMatchExpr, FtsMatchExprKind, FtsMatchOptions, FtsMatchPredicate, FtsMatchType, FtsScoreMode,
    FtsWordOperator, QueryDocumentField, phrase_prefix::PhrasePrefixFilter,
};
use crate::physical_index_analysis::{ResolvedFieldKind, resolve_field_kind};

// Tantivy retains one DFA per fuzzy or prefix WORD term. At edit distance 2,
// mixed-script samples with levenshtein_automata 0.2.1 needed about 14 MiB of
// transition tables at 72 bytes and over 17 MiB at 80.
const MAX_WORD_AUTOMATON_INPUT_BYTES: usize = 72;

#[derive(Clone)]
struct ResolvedMatchField {
    field_layout: crate::SingleFieldLayout,
    index_field: FullTextIndexFieldDef,
}

struct MatchFieldResolver {
    fields: HashMap<(i64, String), ResolvedMatchField>,
}

impl MatchFieldResolver {
    fn new(
        tracked_index_fields: &[FullTextIndexFieldDef],
        index_layout: &crate::IndexLayout,
    ) -> Result<Self> {
        if tracked_index_fields.len() != index_layout.fields().len() {
            bail!(
                "tracked index field count {} does not match index layout field count {}",
                tracked_index_fields.len(),
                index_layout.fields().len()
            );
        }

        let mut fields = HashMap::with_capacity(tracked_index_fields.len());
        for (tracked_field, field_layout) in tracked_index_fields.iter().zip(index_layout.fields())
        {
            let key = (
                tracked_field.get_col_id(),
                logical_index_field_name(tracked_field)?.to_string(),
            );
            let resolved = ResolvedMatchField {
                field_layout: field_layout.clone(),
                index_field: tracked_field.clone(),
            };
            if fields.insert(key.clone(), resolved).is_some() {
                bail!(
                    "duplicate tracked FTS field for column {} and index_field {}",
                    key.0,
                    key.1
                );
            }
        }
        Ok(Self { fields })
    }

    fn resolve(&self, field_ref: &super::FtsMatchFieldRef) -> Result<&ResolvedMatchField> {
        self.fields
            .get(&(field_ref.col_id, field_ref.index_field.clone()))
            .ok_or_else(|| {
                anyhow!(
                    "missing tracked FTS field for column {} and index_field {}",
                    field_ref.col_id,
                    field_ref.index_field
                )
            })
    }
}

enum LoweredQuery {
    Empty,
    Query(Box<dyn TantivyQuery + 'static>),
}

impl LoweredQuery {
    fn into_query(self) -> Box<dyn TantivyQuery + 'static> {
        match self {
            LoweredQuery::Empty => Box::new(EmptyQuery),
            LoweredQuery::Query(query) => query,
        }
    }

    fn wrap_const_score(self, score: f32) -> Self {
        match self {
            LoweredQuery::Empty => LoweredQuery::Empty,
            LoweredQuery::Query(query) => {
                LoweredQuery::Query(Box::new(ConstScoreQuery::new(query, score)))
            }
        }
    }
}

/// Final result of lowering one logical match expression into Tantivy.
///
/// Unlike [`LoweringMetadata`], all metadata vectors are deduplicated and
/// sorted by their physical Tantivy keys. This deterministic representation is
/// stored in [`super::Query`] and shared by indexed search, external-document
/// construction, and BM25 statistics collection.
pub(crate) struct LoweredMatchExprQuery {
    /// Executable Tantivy query tree.
    pub(crate) query: Box<dyn TantivyQuery + 'static>,
    /// Source-column bindings sorted by physical Tantivy field.
    pub(crate) document_fields: Vec<QueryDocumentField>,
    /// Scored terms sorted by Tantivy term order for direct binary lookup.
    pub(crate) bm25_terms: Vec<Term>,
    /// Physical fields whose token totals may be requested by Tantivy weights,
    /// sorted and deduplicated.
    pub(crate) bm25_fields: Vec<Field>,
}

/// Unordered metadata accumulated while recursively lowering a match
/// expression.
///
/// Repeated leaves can reference the same physical field or scored term, so
/// hash collections perform deduplication during traversal. Once lowering is
/// complete, [`lower_match_expr_query`] converts these collections into the
/// deterministic vectors exposed by [`LoweredMatchExprQuery`].
#[derive(Default)]
struct LoweringMetadata {
    /// One logical source-column binding for each physical Tantivy field.
    document_fields: HashMap<Field, QueryDocumentField>,
    /// Terms whose document frequencies may be requested by BM25 scorers.
    bm25_terms: HashSet<Term>,
    /// Includes filters and single-token phrase prefixes across all fields.
    word_automaton_input_bytes: usize,
}

impl LoweringMetadata {
    fn record_document_field(&mut self, resolved: &ResolvedMatchField) {
        let field = resolved.field_layout.field();
        self.document_fields
            .entry(field)
            .or_insert(QueryDocumentField {
                column_id: resolved.index_field.get_col_id(),
                field,
                field_type: resolved.field_layout.field_type(),
            });
    }
}

pub(crate) fn validate_scored_match_expr(
    info: &tipb::FtsQueryInfo,
    expr: &FtsMatchExpr,
) -> Result<()> {
    if info.get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore
        && !contains_positive_match(expr)
    {
        bail!("scored pure-negative FTS match_expr is not supported");
    }
    Ok(())
}

pub(crate) fn lower_match_expr_query(
    info: &tipb::FtsQueryInfo,
    expr: &FtsMatchExpr,
    tracked_index_fields: &[FullTextIndexFieldDef],
    index_layout: &crate::IndexLayout,
) -> Result<LoweredMatchExprQuery> {
    validate_scored_match_expr(info, expr)?;
    let resolver = MatchFieldResolver::new(tracked_index_fields, index_layout)?;
    let scoring_enabled = info.get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore;
    let mut metadata = LoweringMetadata::default();
    let query = lower_expr(expr, scoring_enabled, &resolver, &mut metadata)?.into_query();
    let mut document_fields = metadata.document_fields.into_values().collect::<Vec<_>>();
    document_fields.sort_unstable_by_key(QueryDocumentField::field);

    let mut bm25_terms = metadata.bm25_terms.into_iter().collect::<Vec<_>>();
    bm25_terms.sort_unstable();

    // Both scored TermQuery and PhraseQuery use Bm25Weight::for_terms,
    // which reads the token total for the terms' field.
    //
    // When adding a query type, collect all BM25 terms used by either
    // indexed search or single-document evaluation. If a field needs a
    // token total without a corresponding term, track it separately and
    // revisit the check in kvengine that skips BM25 preparation when
    // bm25_terms is empty.
    //
    // Tantivy orders terms by field first. Group adjacent terms so a large
    // n-gram query only allocates one entry per scored field.
    let bm25_fields = bm25_terms
        .chunk_by(|a, b| a.field() == b.field())
        .map(|terms| terms[0].field())
        .collect();

    Ok(LoweredMatchExprQuery {
        query,
        document_fields,
        bm25_terms,
        bm25_fields,
    })
}

fn contains_positive_match(expr: &FtsMatchExpr) -> bool {
    match &expr.kind {
        FtsMatchExprKind::Match(_) => true,
        FtsMatchExprKind::And(children) | FtsMatchExprKind::Or(children) => {
            children.iter().any(contains_positive_match)
        }
        FtsMatchExprKind::Not(_) => false,
    }
}

fn lower_expr(
    expr: &FtsMatchExpr,
    scoring_enabled: bool,
    resolver: &MatchFieldResolver,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    // Only the outermost filter needs a constant scorer. Its entire subtree
    // still participates in matching, but no longer requests BM25 statistics.
    let wrap_const_score = scoring_enabled && expr.score_mode == FtsScoreMode::Filter;
    let score_contributes = scoring_enabled && !wrap_const_score;

    let lowered = match &expr.kind {
        FtsMatchExprKind::Match(predicate) => {
            lower_match(predicate, resolver, score_contributes, metadata)?
        }
        FtsMatchExprKind::And(children) => {
            let lowered_children = children
                .iter()
                .map(|child| lower_expr(child, score_contributes, resolver, metadata))
                .collect::<Result<Vec<_>>>()?;
            lower_and(lowered_children)
        }
        FtsMatchExprKind::Or(children) => {
            let lowered_children = children
                .iter()
                .map(|child| lower_expr(child, score_contributes, resolver, metadata))
                .collect::<Result<Vec<_>>>()?;
            lower_or(lowered_children)
        }
        FtsMatchExprKind::Not(child) => {
            lower_not(lower_expr(child, score_contributes, resolver, metadata)?)
        }
    };

    if wrap_const_score {
        Ok(lowered.wrap_const_score(0.0))
    } else {
        Ok(lowered)
    }
}

fn lower_match(
    predicate: &FtsMatchPredicate,
    resolver: &MatchFieldResolver,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    let mut field_queries = Vec::with_capacity(predicate.fields.len());
    for field_ref in &predicate.fields {
        let resolved = resolver.resolve(field_ref)?;
        field_queries.push(lower_field_match(
            predicate,
            resolved,
            score_contributes,
            metadata,
        )?);
    }
    Ok(lower_or(field_queries))
}

fn lower_field_match(
    predicate: &FtsMatchPredicate,
    resolved: &ResolvedMatchField,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    metadata.record_document_field(resolved);
    let analyzer_type = analyzer_type(&resolved.index_field)?;
    // Analyzer and physical type jointly determine how the wire `query` scalar
    // is interpreted. EXACT_VALUE_V1 uses a literal text term on text fields,
    // JSON numbers on native numeric fields, and Base64 on bytes fields. This
    // is independent of enable_bm25, which only controls scoring.
    let field_kind = resolve_field_kind(analyzer_type, resolved.field_layout.field_type())
        .map_err(|err| {
            anyhow!(
                "invalid physical FTS field for column {}: {}",
                resolved.index_field.get_col_id(),
                err,
            )
        })?;
    let options = predicate.match_options;
    if predicate.match_type == FtsMatchType::Word
        && (options.distance > 0 || options.last_as_prefix)
        && matches!(
            analyzer_type,
            FullTextAnalyzerType::FtsAnalyzerNgramV1
                | FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1
        )
    {
        bail!(
            "FtsMatchWord distance and last_as_prefix are not supported for {} on column {}",
            logical_index_field_name(&resolved.index_field)?,
            resolved.index_field.get_col_id()
        );
    }
    if predicate.match_type == FtsMatchType::Phrase {
        if !matches!(
            analyzer_type,
            FullTextAnalyzerType::FtsAnalyzerStandardV1
                | FullTextAnalyzerType::FtsAnalyzerMultilingualV1
                | FullTextAnalyzerType::FtsAnalyzerJapaneseV1
        ) {
            bail!(
                "FtsMatchPhrase does not support {} on column {}",
                logical_index_field_name(&resolved.index_field)?,
                resolved.index_field.get_col_id()
            );
        }
        // These analyzers only store positions on BM25-enabled fields.
        // Even a filter-only phrase needs positions for matching.
        if !resolved.field_layout.enable_bm25() {
            bail!(
                "FtsMatchPhrase requires indexed positions for column {}",
                resolved.index_field.get_col_id()
            );
        }
    }
    if score_contributes && !resolved.field_layout.enable_bm25() {
        bail!(
            "FTS field {} for column {} is filter-only and cannot contribute score",
            logical_index_field_name(&resolved.index_field)?,
            resolved.index_field.get_col_id()
        );
    }

    if analyzer_type == FullTextAnalyzerType::FtsAnalyzerExactValueV1 {
        let field_type = match field_kind {
            ResolvedFieldKind::Text => crate::PhysicalFieldType::Text,
            ResolvedFieldKind::NativeExact(field_type) => field_type,
        };
        return lower_exact_field_match(
            predicate,
            resolved,
            field_type,
            score_contributes,
            metadata,
        );
    }
    debug_assert_eq!(field_kind, ResolvedFieldKind::Text);

    let query_text = predicate.query.as_str().ok_or_else(|| {
        anyhow!(
            "text FTS field for column {} requires a string query payload",
            resolved.index_field.get_col_id()
        )
    })?;
    let record_option = if resolved.field_layout.enable_bm25() && score_contributes {
        IndexRecordOption::WithFreqsAndPositions
    } else {
        IndexRecordOption::Basic
    };
    match analyzer_type {
        FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => {
            match path_hierarchy_query_term(&resolved.index_field, query_text)? {
                PathHierarchyQueryTerm::MatchAll => Ok(LoweredQuery::Query(Box::new(AllQuery))),
                PathHierarchyQueryTerm::Empty => Ok(LoweredQuery::Empty),
                PathHierarchyQueryTerm::Term(term_text) => {
                    let term = Term::from_field_text(resolved.field_layout.field(), &term_text);
                    Ok(lower_term(term, record_option, score_contributes, metadata))
                }
            }
        }
        _ => lower_non_path_field_match(
            predicate,
            query_text,
            resolved,
            analyzer_type,
            record_option,
            score_contributes,
            metadata,
        ),
    }
}

fn lower_term(
    term: Term,
    record_option: IndexRecordOption,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> LoweredQuery {
    if score_contributes {
        metadata.bm25_terms.insert(term.clone());
    }
    LoweredQuery::Query(Box::new(TermQuery::new(term, record_option)))
}

fn lower_word_term(
    term: Term,
    options: FtsMatchOptions,
    is_last: bool,
    record_option: IndexRecordOption,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    let prefix = is_last && options.last_as_prefix;
    if options.distance == 0 && !prefix {
        return Ok(lower_term(term, record_option, score_contributes, metadata));
    }

    // Charge the analyzed UTF-8 bytes plus one per DFA, even for empty EXACT text.
    super::expr::charge_budget(
        &mut metadata.word_automaton_input_bytes,
        term.serialized_value_bytes().len() + 1,
        MAX_WORD_AUTOMATON_INPUT_BYTES,
        "fuzzy/prefix WORD input size (UTF-8 bytes + 1 per term per field)",
    )?;
    // Automaton queries have constant scores and never request BM25 statistics.
    let query = if prefix {
        FuzzyTermQuery::new_prefix(term, options.distance, options.transpositions)
    } else {
        FuzzyTermQuery::new(term, options.distance, options.transpositions)
    };
    Ok(LoweredQuery::Query(Box::new(query)))
}

fn lower_exact_field_match(
    predicate: &FtsMatchPredicate,
    resolved: &ResolvedMatchField,
    field_type: crate::PhysicalFieldType,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    if predicate.match_type != FtsMatchType::Word {
        bail!("exact fields only support exact word matching");
    }
    let field = resolved.field_layout.field();
    if field_type == crate::PhysicalFieldType::Text {
        let text = predicate.query.as_str().ok_or_else(|| {
            anyhow!(
                "exact text field for column {} requires a string query payload",
                resolved.index_field.get_col_id()
            )
        })?;
        let term = Term::from_field_text(field, text);
        return lower_word_term(
            term,
            predicate.match_options,
            true,
            IndexRecordOption::Basic,
            score_contributes,
            metadata,
        );
    }

    // TiDB pushes down each non-text EXACT equality as a single-field leaf.
    if predicate.fields.len() != 1 {
        bail!(
            "FtsMatchWord on non-text EXACT column {} requires exactly one field",
            resolved.index_field.get_col_id()
        );
    }
    if predicate.match_options != FtsMatchOptions::default() {
        bail!(
            "FtsMatchWord on non-text EXACT column {} requires default match_options",
            resolved.index_field.get_col_id()
        );
    }
    let value = if field_type == crate::PhysicalFieldType::Bytes {
        let encoded = predicate.query.as_str().ok_or_else(|| {
            anyhow!(
                "exact bytes field for column {} requires a Base64 string query payload",
                resolved.index_field.get_col_id()
            )
        })?;
        let raw = base64::decode(encoded).map_err(|err| {
            anyhow!(
                "invalid exact query base64 for column {}: {}",
                resolved.index_field.get_col_id(),
                err
            )
        })?;
        tantivy::schema::OwnedValue::Bytes(raw)
    } else {
        let number = predicate.query.as_number().ok_or_else(|| {
            anyhow!(
                "exact {:?} field for column {} requires a JSON number query payload",
                field_type,
                resolved.index_field.get_col_id()
            )
        })?;
        crate::exact_value::exact_value_from_query_number(field_type, number)?
    };
    let term = crate::exact_value::exact_term_from_value(field, value)?;
    Ok(lower_term(
        term,
        IndexRecordOption::Basic,
        score_contributes,
        metadata,
    ))
}

fn lower_and(children: Vec<LoweredQuery>) -> LoweredQuery {
    if children
        .iter()
        .any(|child| matches!(child, LoweredQuery::Empty))
    {
        return LoweredQuery::Empty;
    }
    let mut queries = children
        .into_iter()
        .filter_map(|child| match child {
            LoweredQuery::Empty => None,
            LoweredQuery::Query(query) => Some(query),
        })
        .collect::<Vec<_>>();
    if queries.is_empty() {
        return LoweredQuery::Query(Box::new(AllQuery));
    }
    if queries.len() == 1 {
        return LoweredQuery::Query(queries.pop().unwrap());
    }
    LoweredQuery::Query(Box::new(BooleanQuery::new(
        queries
            .into_iter()
            .map(|query| (Occur::Must, query))
            .collect(),
    )))
}

fn lower_or(children: Vec<LoweredQuery>) -> LoweredQuery {
    let mut queries = children
        .into_iter()
        .filter_map(|child| match child {
            LoweredQuery::Empty => None,
            LoweredQuery::Query(query) => Some(query),
        })
        .collect::<Vec<_>>();
    if queries.is_empty() {
        return LoweredQuery::Empty;
    }
    if queries.len() == 1 {
        return LoweredQuery::Query(queries.pop().unwrap());
    }
    LoweredQuery::Query(Box::new(BooleanQuery::new(
        queries
            .into_iter()
            .map(|query| (Occur::Should, query))
            .collect(),
    )))
}

fn lower_not(child: LoweredQuery) -> LoweredQuery {
    match child {
        LoweredQuery::Empty => LoweredQuery::Query(Box::new(AllQuery)),
        LoweredQuery::Query(query) => LoweredQuery::Query(Box::new(BooleanQuery::new(vec![
            (Occur::Must, Box::new(AllQuery)),
            (Occur::MustNot, query),
        ]))),
    }
}

fn lower_non_path_field_match(
    predicate: &FtsMatchPredicate,
    query_text: &str,
    resolved: &ResolvedMatchField,
    analyzer_type: FullTextAnalyzerType,
    record_option: IndexRecordOption,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    let field = resolved.field_layout.field();
    let index_field = &resolved.index_field;
    let options = predicate.match_options;
    match predicate.match_type {
        FtsMatchType::Phrase => {
            let mut analyzer = query_text_analyzer(index_field)?;
            let mut stream = analyzer.token_stream(query_text);
            let mut terms = Vec::new();
            // Keep repeated tokens and the gaps left by analyzer filters.
            while stream.advance() {
                let token = stream.token();
                terms.push((token.position, Term::from_field_text(field, &token.text)));
            }
            lower_phrase(terms, options, record_option, score_contributes, metadata)
        }
        FtsMatchType::Word => {
            let analyzed_terms =
                analyzed_query_terms(index_field, query_text, options.last_as_prefix)?;
            if analyzed_terms.is_empty() {
                return Ok(LoweredQuery::Empty);
            }
            let lowered_queries = analyzed_terms
                .iter()
                .enumerate()
                .map(|(i, term_text)| {
                    lower_word_term(
                        Term::from_field_text(field, term_text),
                        options,
                        i + 1 == analyzed_terms.len(),
                        record_option,
                        score_contributes,
                        metadata,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let require_all = match options.operator {
                Some(FtsWordOperator::And) => true,
                Some(FtsWordOperator::Or) => false,
                None => analyzer_type == FullTextAnalyzerType::FtsAnalyzerNgramV1,
            };
            Ok(if require_all {
                lower_and(lowered_queries)
            } else {
                lower_or(lowered_queries)
            })
        }
        FtsMatchType::Prefix => {
            let analyzed_terms = analyzed_query_terms(index_field, query_text, false)?;
            if analyzed_terms.is_empty() {
                return Ok(LoweredQuery::Empty);
            }
            if score_contributes && analyzed_terms.len() > 1 {
                bail!(
                    "scored multi-token FTS prefix query is not supported with global BM25 statistics"
                );
            }
            Ok(LoweredQuery::Query(prefix_terms_query(
                field,
                analyzed_terms,
            )))
        }
    }
}

fn lower_phrase(
    mut terms: Vec<(usize, Term)>,
    options: FtsMatchOptions,
    record_option: IndexRecordOption,
    score_contributes: bool,
    metadata: &mut LoweringMetadata,
) -> Result<LoweredQuery> {
    if terms.is_empty() {
        return Ok(LoweredQuery::Empty);
    }
    if terms.len() == 1 {
        let (_, term) = terms.pop().unwrap();
        return lower_word_term(
            term,
            options,
            true,
            record_option,
            score_contributes,
            metadata,
        );
    }

    let fixed_count = terms.len() - usize::from(options.last_as_prefix);
    if score_contributes && fixed_count > 1 {
        metadata
            .bm25_terms
            .extend(terms[..fixed_count].iter().map(|(_, term)| term.clone()));
    }
    if !options.last_as_prefix {
        return Ok(LoweredQuery::Query(Box::new(
            PhraseQuery::new_with_offset_and_slop(terms, options.slop),
        )));
    }

    let (position, prefix) = terms.pop().unwrap();
    let prefix = LoweredQuery::Query(Box::new(PhrasePrefixFilter::new(&terms, position, prefix)?));
    if !score_contributes || fixed_count == 1 {
        return Ok(prefix);
    }
    // Only the fixed phrase contributes BM25. Count all its occurrences
    // using the same statistics provider as other phrase queries.
    let fixed = LoweredQuery::Query(Box::new(PhraseQuery::new_with_offset(terms)));
    Ok(lower_and(vec![fixed, prefix.wrap_const_score(0.0)]))
}

fn prefix_terms_query(
    field: tantivy::schema::Field,
    terms: Vec<String>,
) -> Box<dyn TantivyQuery + 'static> {
    if terms.len() == 1 {
        return Box::new(FuzzyTermQuery::new_prefix(
            Term::from_field_text(field, &terms[0]),
            0,
            true,
        ));
    }

    // Tantivy applies the phrase-prefix expansion limit to the segment term
    // dictionary during indexed search, but single-document evaluation can
    // only apply it to terms in the current document. For example, if the
    // segment's first 50 `c*` terms exclude `cb`, indexed search for `"x c*"`
    // will not match `"x cb"`, while fallback sees `cb` in that document and
    // may match it. This difference is accepted by the FTS fallback contract.
    Box::new(PhrasePrefixQuery::new(
        terms
            .into_iter()
            .map(|term_text| Term::from_field_text(field, &term_text))
            .collect(),
    ))
}

fn analyzed_query_terms(
    index_field: &FullTextIndexFieldDef,
    query_text: &str,
    last_as_prefix: bool,
) -> Result<Vec<String>> {
    let mut analyzer = query_text_analyzer(index_field)?;
    let mut token_stream = analyzer.token_stream(query_text);
    let mut terms = Vec::new();
    let mut seen = HashSet::new();
    let mut has_next_token = token_stream.advance();
    while has_next_token {
        let term = token_stream.token().text.clone();
        has_next_token = token_stream.advance();
        // A final prefix and an earlier full word are distinct predicates,
        // even when their token text is identical.
        if (last_as_prefix && !has_next_token) || seen.insert(term.clone()) {
            terms.push(term);
        }
    }
    Ok(terms)
}

fn query_text_analyzer(index_field: &FullTextIndexFieldDef) -> Result<TextAnalyzer> {
    let option = index_field
        .has_index_field_option()
        .then(|| index_field.get_index_field_option())
        .ok_or_else(|| {
            anyhow!(
                "missing index_field_option for fulltext index field with col_id {}",
                index_field.get_col_id()
            )
        })?;
    match option.get_analyzer_type() {
        FullTextAnalyzerType::FtsAnalyzerExactValueV1 => {
            bail!("EXACT_VALUE_V1 queries must use exact query lowering")
        }
        FullTextAnalyzerType::FtsAnalyzerStandardV1 => Ok(crate::standard_v1()),
        FullTextAnalyzerType::FtsAnalyzerMultilingualV1 => Ok(crate::multilingual_v1()),
        FullTextAnalyzerType::FtsAnalyzerJapaneseV1 => Ok(crate::japanese_v1()),
        FullTextAnalyzerType::FtsAnalyzerNgramV1 => {
            Ok(crate::NgramV1Spec::from_option(option.get_ngram())?.query_analyzer())
        }
        FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => Ok(TextAnalyzer::from(
            crate::PathHierarchyTokenizer::new(option.get_path_hierarchy().get_delimiter())?,
        )),
        FullTextAnalyzerType::FtsAnalyzerUnspecified => {
            bail!("missing analyzer type for fulltext index field")
        }
    }
}

fn analyzer_type(index_field: &FullTextIndexFieldDef) -> Result<FullTextAnalyzerType> {
    if !index_field.has_index_field_option() {
        bail!(
            "missing index_field_option for fulltext index field with col_id {}",
            index_field.get_col_id()
        );
    }
    Ok(index_field.get_index_field_option().get_analyzer_type())
}

fn logical_index_field_name(index_field: &FullTextIndexFieldDef) -> Result<&'static str> {
    match analyzer_type(index_field)? {
        FullTextAnalyzerType::FtsAnalyzerExactValueV1 => Ok("EXACT_VALUE_V1"),
        FullTextAnalyzerType::FtsAnalyzerStandardV1 => Ok("STANDARD_V1"),
        FullTextAnalyzerType::FtsAnalyzerMultilingualV1 => Ok("MULTILINGUAL_V1"),
        FullTextAnalyzerType::FtsAnalyzerJapaneseV1 => Ok("JAPANESE_V1"),
        FullTextAnalyzerType::FtsAnalyzerNgramV1 => Ok("NGRAM_V1"),
        FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => Ok("PATH_HIERARCHY_V1"),
        FullTextAnalyzerType::FtsAnalyzerUnspecified => {
            bail!("missing analyzer type for fulltext index field")
        }
    }
}

enum PathHierarchyQueryTerm {
    MatchAll,
    Empty,
    Term(String),
}

fn path_hierarchy_query_term(
    index_field: &FullTextIndexFieldDef,
    query_text: &str,
) -> Result<PathHierarchyQueryTerm> {
    let option = index_field.get_index_field_option();
    let delimiter = option.get_path_hierarchy().get_delimiter();
    if delimiter.is_empty() {
        bail!(
            "path hierarchy field with col_id {} requires a non-empty delimiter",
            index_field.get_col_id()
        );
    }
    if query_text == delimiter {
        return Ok(PathHierarchyQueryTerm::MatchAll);
    }

    let mut term = query_text.to_string();
    while term.len() > delimiter.len() && term.ends_with(delimiter) {
        let new_len = term.len() - delimiter.len();
        term.truncate(new_len);
    }
    if term.is_empty() {
        Ok(PathHierarchyQueryTerm::Empty)
    } else {
        Ok(PathHierarchyQueryTerm::Term(term))
    }
}
