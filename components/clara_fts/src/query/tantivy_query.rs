// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use anyhow::{Result, anyhow, bail};
use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef};
use tantivy::{
    Term,
    query::{
        AllQuery, BooleanQuery, ConstScoreQuery, EmptyQuery, FuzzyTermQuery, Occur,
        PhrasePrefixQuery, Query as TantivyQuery, TermQuery,
    },
    schema::IndexRecordOption,
    tokenizer::{RawTokenizer, TextAnalyzer, TokenStream},
};

use super::{FtsMatchExpr, FtsMatchExprKind, FtsMatchPredicate, FtsMatchType, FtsScoreMode};

#[derive(Clone)]
struct ResolvedMatchField {
    field_layout: crate::SingleFieldLayout,
    index_field: FullTextIndexFieldDef,
}

struct MatchFieldResolver {
    fields: HashMap<(i64, String), ResolvedMatchField>,
}

pub(super) struct LoweredMatchExprQuery {
    pub query: Box<dyn TantivyQuery + 'static>,
    pub bm25_terms: Vec<Term>,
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
    lower_match_expr_query_with_resolver(info, expr, &resolver)
}

pub(crate) fn lower_match_expr_query_for_indexed_and_brute_force(
    info: &tipb::FtsQueryInfo,
    expr: &FtsMatchExpr,
    tracked_index_fields: &[FullTextIndexFieldDef],
    index_layout: &crate::IndexLayout,
) -> Result<(LoweredMatchExprQuery, tantivy::schema::Field)> {
    validate_scored_match_expr(info, expr)?;
    let resolver = MatchFieldResolver::new(tracked_index_fields, index_layout)?;
    let brute_force_match_field = resolve_brute_force_match_field(info, expr, &resolver)?;
    let lowered = lower_match_expr_query_with_resolver(info, expr, &resolver)?;
    Ok((lowered, brute_force_match_field))
}

fn lower_match_expr_query_with_resolver(
    info: &tipb::FtsQueryInfo,
    expr: &FtsMatchExpr,
    resolver: &MatchFieldResolver,
) -> Result<LoweredMatchExprQuery> {
    let mut bm25_terms = Vec::new();
    let query = lower_expr(
        expr,
        info.get_query_type(),
        resolver,
        false,
        &mut bm25_terms,
    )?
    .into_query();
    bm25_terms.sort_unstable();
    bm25_terms.dedup();
    Ok(LoweredMatchExprQuery { query, bm25_terms })
}

fn resolve_brute_force_match_field(
    info: &tipb::FtsQueryInfo,
    expr: &FtsMatchExpr,
    resolver: &MatchFieldResolver,
) -> Result<tantivy::schema::Field> {
    let mut brute_force_match = None;
    validate_brute_force_compatible_node(expr, false, resolver, &mut brute_force_match)?;
    let brute_force_match = brute_force_match.ok_or_else(|| {
        anyhow!(
            "FTS match_expr must contain exactly one non-filter brute-force match predicate, got 0"
        )
    })?;
    validate_brute_force_match_predicate(info, brute_force_match, resolver)
}

fn validate_brute_force_compatible_node<'a>(
    expr: &'a FtsMatchExpr,
    inherited_filter: bool,
    resolver: &MatchFieldResolver,
    brute_force_match: &mut Option<&'a FtsMatchPredicate>,
) -> Result<()> {
    let effective_filter = inherited_filter || expr.score_mode == FtsScoreMode::Filter;
    match &expr.kind {
        FtsMatchExprKind::Match(predicate) => {
            if effective_filter {
                validate_indexed_filter_predicate(predicate, resolver)
            } else if brute_force_match.replace(predicate).is_some() {
                bail!(
                    "FTS match_expr must contain exactly one non-filter brute-force match predicate, got more than 1"
                )
            } else {
                Ok(())
            }
        }
        FtsMatchExprKind::And(children) => {
            for child in children {
                validate_brute_force_compatible_node(
                    child,
                    effective_filter,
                    resolver,
                    brute_force_match,
                )?;
            }
            Ok(())
        }
        FtsMatchExprKind::Or(children) => {
            let had_brute_force_match = brute_force_match.is_some();
            for child in children {
                validate_brute_force_compatible_node(
                    child,
                    effective_filter,
                    resolver,
                    brute_force_match,
                )?;
            }
            if !effective_filter && !had_brute_force_match && brute_force_match.is_some() {
                bail!(
                    "FTS match_expr scoring OR/NOT is not supported when indexed and brute-force search are combined"
                );
            }
            Ok(())
        }
        FtsMatchExprKind::Not(_) => {
            bail!(
                "FTS match_expr NOT is not supported when indexed and brute-force search are combined"
            )
        }
    }
}

fn validate_brute_force_match_predicate(
    info: &tipb::FtsQueryInfo,
    brute_force_match: &FtsMatchPredicate,
    resolver: &MatchFieldResolver,
) -> Result<tantivy::schema::Field> {
    if brute_force_match.match_type != FtsMatchType::Word {
        bail!("FTS brute-force match predicate must use FtsMatchWord");
    }
    if brute_force_match.fields.len() != 1 {
        bail!(
            "FTS brute-force match predicate must target exactly one field, got {}",
            brute_force_match.fields.len()
        );
    }
    if info.get_columns().len() != 1 {
        bail!(
            "FTS brute-force query must contain exactly one column, got {}",
            info.get_columns().len()
        );
    }

    let field_ref = &brute_force_match.fields[0];
    let brute_force_col_id = info.get_columns()[0].get_column_id();
    if field_ref.col_id != brute_force_col_id {
        bail!(
            "FTS match_expr column {} does not match brute-force query column {}",
            field_ref.col_id,
            brute_force_col_id
        );
    }
    if brute_force_match.query_text != info.get_query_text() {
        bail!("FTS match_expr query text does not match brute-force query text");
    }
    if field_ref.index_field != info.get_query_tokenizer() {
        bail!(
            "FTS match_expr analyzer {} does not match brute-force query tokenizer {}",
            field_ref.index_field,
            info.get_query_tokenizer()
        );
    }

    let resolved = resolver.resolve(field_ref)?;
    if info.get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore
        && !resolved.field_layout.enable_bm25()
    {
        bail!(
            "scored FTS brute-force match field for column {} and analyzer {} does not have BM25 postings",
            field_ref.col_id,
            field_ref.index_field
        );
    }
    Ok(resolved.field_layout.field())
}

fn validate_indexed_filter_predicate(
    predicate: &FtsMatchPredicate,
    resolver: &MatchFieldResolver,
) -> Result<()> {
    for field_ref in &predicate.fields {
        let analyzer_type = analyzer_type(&resolver.resolve(field_ref)?.index_field)?;
        match (predicate.match_type, analyzer_type) {
            (FtsMatchType::Word, FullTextAnalyzerType::FtsAnalyzerExactValueV1)
            | (FtsMatchType::Prefix, FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1) => {}
            _ => {
                bail!(
                    "unsupported indexed FTS filter match {:?} on analyzer {}",
                    predicate.match_type,
                    field_ref.index_field
                );
            }
        }
    }
    Ok(())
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
    query_type: tipb::FtsQueryType,
    resolver: &MatchFieldResolver,
    inside_const_score: bool,
    bm25_terms: &mut Vec<Term>,
) -> Result<LoweredQuery> {
    let current_is_filter = query_type == tipb::FtsQueryType::FtsQueryTypeWithScore
        && expr.score_mode == FtsScoreMode::Filter;
    let child_inside_const_score = inside_const_score || current_is_filter;
    let score_contributes = query_type == tipb::FtsQueryType::FtsQueryTypeWithScore
        && !inside_const_score
        && expr.score_mode != FtsScoreMode::Filter;

    let lowered = match &expr.kind {
        FtsMatchExprKind::Match(predicate) => {
            lower_match(predicate, resolver, score_contributes, bm25_terms)?
        }
        FtsMatchExprKind::And(children) => {
            let lowered_children = children
                .iter()
                .map(|child| {
                    lower_expr(
                        child,
                        query_type,
                        resolver,
                        child_inside_const_score,
                        bm25_terms,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            lower_and(lowered_children)
        }
        FtsMatchExprKind::Or(children) => {
            let lowered_children = children
                .iter()
                .map(|child| {
                    lower_expr(
                        child,
                        query_type,
                        resolver,
                        child_inside_const_score,
                        bm25_terms,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            lower_or(lowered_children)
        }
        FtsMatchExprKind::Not(child) => lower_not(lower_expr(
            child,
            query_type,
            resolver,
            child_inside_const_score,
            bm25_terms,
        )?),
    };

    if current_is_filter && !inside_const_score {
        Ok(lowered.wrap_const_score(0.0))
    } else {
        Ok(lowered)
    }
}

fn lower_match(
    predicate: &FtsMatchPredicate,
    resolver: &MatchFieldResolver,
    score_contributes: bool,
    bm25_terms: &mut Vec<Term>,
) -> Result<LoweredQuery> {
    let mut field_queries = Vec::with_capacity(predicate.fields.len());
    for field_ref in &predicate.fields {
        let resolved = resolver.resolve(field_ref)?;
        field_queries.push(lower_field_match(
            predicate,
            resolved,
            score_contributes,
            bm25_terms,
        )?);
    }
    Ok(lower_or(field_queries))
}

fn lower_field_match(
    predicate: &FtsMatchPredicate,
    resolved: &ResolvedMatchField,
    score_contributes: bool,
    bm25_terms: &mut Vec<Term>,
) -> Result<LoweredQuery> {
    if score_contributes && !resolved.field_layout.enable_bm25() {
        bail!(
            "FTS field {} for column {} is filter-only and cannot contribute score",
            logical_index_field_name(&resolved.index_field)?,
            resolved.index_field.get_col_id()
        );
    }

    let analyzer_type = analyzer_type(&resolved.index_field)?;
    let record_option = if resolved.field_layout.enable_bm25() && score_contributes {
        IndexRecordOption::WithFreqsAndPositions
    } else {
        IndexRecordOption::Basic
    };
    match analyzer_type {
        FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => {
            match path_hierarchy_query_term(&resolved.index_field, &predicate.query_text)? {
                PathHierarchyQueryTerm::MatchAll => Ok(LoweredQuery::Query(Box::new(AllQuery))),
                PathHierarchyQueryTerm::Empty => Ok(LoweredQuery::Empty),
                PathHierarchyQueryTerm::Term(term_text) => {
                    let term = Term::from_field_text(resolved.field_layout.field(), &term_text);
                    bm25_terms.push(term.clone());
                    Ok(LoweredQuery::Query(Box::new(TermQuery::new(
                        term,
                        record_option,
                    ))))
                }
            }
        }
        _ => lower_non_path_field_match(
            predicate,
            resolved.field_layout.field(),
            &resolved.index_field,
            analyzer_type,
            record_option,
            score_contributes,
            bm25_terms,
        ),
    }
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
    field: tantivy::schema::Field,
    index_field: &FullTextIndexFieldDef,
    analyzer_type: FullTextAnalyzerType,
    record_option: IndexRecordOption,
    score_contributes: bool,
    bm25_terms: &mut Vec<Term>,
) -> Result<LoweredQuery> {
    let analyzed_terms = analyzed_terms(index_field, &predicate.query_text)?;
    if analyzed_terms.is_empty() {
        return Ok(LoweredQuery::Empty);
    }

    match predicate.match_type {
        FtsMatchType::Word => {
            let term_queries = analyzed_terms
                .iter()
                .map(|term_text| word_term_query(field, record_option, term_text, bm25_terms))
                .collect::<Vec<_>>();
            let lowered_queries = term_queries
                .into_iter()
                .map(LoweredQuery::Query)
                .collect::<Vec<_>>();
            Ok(match analyzer_type {
                FullTextAnalyzerType::FtsAnalyzerNgramV1 => lower_and(lowered_queries),
                _ => lower_or(lowered_queries),
            })
        }
        FtsMatchType::Prefix => {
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

fn word_term_query(
    field: tantivy::schema::Field,
    record_option: IndexRecordOption,
    term_text: &str,
    bm25_terms: &mut Vec<Term>,
) -> Box<dyn TantivyQuery + 'static> {
    let term = Term::from_field_text(field, term_text);
    bm25_terms.push(term.clone());
    Box::new(TermQuery::new(term, record_option))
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

    Box::new(PhrasePrefixQuery::new(
        terms
            .into_iter()
            .map(|term_text| Term::from_field_text(field, &term_text))
            .collect(),
    ))
}

fn analyzed_terms(index_field: &FullTextIndexFieldDef, query_text: &str) -> Result<Vec<String>> {
    let mut analyzer = text_analyzer(index_field)?;
    let mut token_stream = analyzer.token_stream(query_text);
    let mut terms = Vec::new();
    let mut seen = HashSet::new();
    while token_stream.advance() {
        let term = token_stream.token().text.clone();
        if seen.insert(term.clone()) {
            terms.push(term);
        }
    }
    Ok(terms)
}

fn text_analyzer(index_field: &FullTextIndexFieldDef) -> Result<TextAnalyzer> {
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
            Ok(TextAnalyzer::from(RawTokenizer::default()))
        }
        FullTextAnalyzerType::FtsAnalyzerStandardV1 => Ok(crate::standard_v1()),
        FullTextAnalyzerType::FtsAnalyzerMultilingualV1 => Ok(crate::multilingual_v1()),
        FullTextAnalyzerType::FtsAnalyzerNgramV1 => {
            Ok(crate::NgramV1Spec::from_option(option.get_ngram())?.text_analyzer())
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
