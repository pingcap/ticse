// Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, str};

use anyhow::{Result, anyhow, bail};
use serde::{Deserialize, Deserializer};

/// Version of the JSON metadata stored in a match-expression node's `Expr.val`.
///
/// An empty `val` means inherited scoring with legacy field resolution. A
/// canonical SQL path-prefix filter can use:
///
/// ```json
/// {
///   "version": 1,
///   "score_mode": "filter",
///   "fields": [
///     {
///       "col_id": 4,
///       "index_field": {
///         "analyzer_type": "PATH_HIERARCHY_V1",
///         "delimiter": "/"
///       }
///     }
///   ]
/// }
/// ```
///
/// When `fields` is present, it is authoritative. The legacy `column_<id>`
/// arguments remain on the expression for TiCI compatibility, but CSE only
/// reads them when `fields` is absent. The legacy path resolves its physical
/// field from `FtsQueryInfo.query_tokenizer`.
/// Unknown versions, fields, enum values, and analyzer options are rejected
/// rather than silently ignored.
pub const FTS_MATCH_EXPR_METADATA_VERSION: u32 = 1;

const MAX_FTS_MATCH_EXPR_DEPTH: usize = 64;
const MAX_FTS_MATCH_EXPR_NODES: usize = 1024;
const MAX_FTS_MATCH_EXPR_QUERY_TEXT_BYTES: usize = 1024 * 1024;
const MAX_FTS_MATCH_EXPR_COLUMN_REFS: usize = 4096;
const MAX_FTS_MATCH_EXPR_METADATA_BYTES: usize = 64 * 1024;

/// Controls whether a match-expression subtree may contribute to the result
/// score.
///
/// `FtsQueryTypeNoScore` takes precedence over every node. For a scored query,
/// `Filter` is inherited by the complete subtree and cannot be overridden.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FtsScoreMode {
    /// Inherit the nearest ancestor mode, or the query-level mode at the root.
    #[default]
    Inherit,
    /// Match without contributing to the result score.
    Filter,
}

/// N-gram unit used to identify one configured index field.
#[derive(Clone, Copy, Debug, Deserialize, Hash, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FtsNgramGranularity {
    Word,
    Char,
}

/// Selects one logical index field for a column referenced by a match leaf.
///
/// The parser pairs this selector with a column ID in `FtsMatchPredicate`.
/// Analyzer parameters are part of the selector because one column may have
/// multiple fields using the same analyzer family with different options.
/// `enable_bm25` is intentionally not included: scoring is a query-node
/// property, while BM25 storage capability is validated when the selector is
/// resolved against the persisted index schema.
#[derive(Clone, Debug, Deserialize, Hash, PartialEq, Eq)]
#[serde(tag = "analyzer_type", rename_all = "SCREAMING_SNAKE_CASE")]
#[serde(deny_unknown_fields)]
pub enum FtsIndexFieldSelector {
    // Empty struct variants preserve the object-shaped JSON contract and make
    // Serde reject analyzer options that do not belong to these analyzers.
    ExactValueV1 {},
    StandardV1 {},
    MultilingualV1 {},
    NgramV1 {
        min_gram: u64,
        max_gram: u64,
        granularity: FtsNgramGranularity,
        lower_case: bool,
    },
    PathHierarchyV1 {
        delimiter: String,
    },
}

impl FtsIndexFieldSelector {
    fn validate(&self) -> Result<()> {
        match self {
            Self::NgramV1 {
                min_gram, max_gram, ..
            } if *min_gram == 0 || max_gram < min_gram => bail!(
                "invalid FTS NGRAM_V1 field selector: require 0 < min_gram <= max_gram, got {}..{}",
                min_gram,
                max_gram
            ),
            Self::PathHierarchyV1 { delimiter } if delimiter.is_empty() => {
                bail!("invalid FTS PATH_HIERARCHY_V1 field selector: delimiter must not be empty")
            }
            _ => Ok(()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FtsMatchFieldMetadata {
    col_id: i64,
    index_field: FtsIndexFieldSelector,
}

#[derive(Deserialize)]
struct FtsExprMetadataVersion {
    version: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FtsExprMetadataV1 {
    version: u32,
    #[serde(default)]
    score_mode: FtsScoreMode,
    #[serde(default, deserialize_with = "deserialize_present_fields")]
    fields: Option<Vec<FtsMatchFieldMetadata>>,
}

fn deserialize_present_fields<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Vec<FtsMatchFieldMetadata>>, D::Error>
where
    D: Deserializer<'de>,
{
    Vec::deserialize(deserializer).map(Some)
}

#[derive(Default)]
struct ParsedFtsExprMetadata {
    score_mode: FtsScoreMode,
    fields: Option<Vec<FtsMatchFieldMetadata>>,
}

/// The FTS matching operation represented by a match-expression leaf.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FtsMatchType {
    /// Match one analyzer-specific query term exactly.
    Word,
    /// Match one analyzer-specific query-term prefix.
    Prefix,
}

/// One logical query target resolved from a column argument and its analyzer
/// selector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FtsMatchFieldRef {
    /// Logical TiDB column ID.
    pub col_id: i64,
    /// Identifies the physical index field for this column.
    ///
    /// It is absent for the legacy producer, whose field is resolved later
    /// from `FtsQueryInfo.query_tokenizer`.
    pub index_field: Option<FtsIndexFieldSelector>,
}

/// A leaf predicate in an FTS match-expression tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FtsMatchPredicate {
    /// The matching operation requested by TiDB.
    pub match_type: FtsMatchType,
    /// UTF-8 query text supplied to the matching operation.
    pub query_text: String,
    /// Logical fields, in producer order and without duplicate
    /// `(col_id, index_field)` pairs.
    pub fields: Vec<FtsMatchFieldRef>,
}

/// A storage-independent node in `FtsQueryInfo.match_expr`.
///
/// Physical field resolution, text analysis, and conversion into an execution
/// engine query are intentionally handled by later stages. Effective scoring is
/// determined by the query-level mode and the nearest `Filter` ancestor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FtsMatchExpr {
    /// The node-local score mode decoded from `tipb::Expr.val`.
    ///
    /// `Not` nodes are normalized to `Filter` because prohibited clauses never
    /// contribute to a score. Descendants keep their node-local modes, but the
    /// ancestor `Filter` remains dominant.
    pub score_mode: FtsScoreMode,
    /// The Boolean or leaf operation represented by this node.
    pub kind: FtsMatchExprKind,
}

/// The supported, storage-independent FTS expression operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FtsMatchExprKind {
    /// An FTS matching predicate.
    Match(FtsMatchPredicate),
    /// A conjunction. All children must match.
    And(Vec<FtsMatchExpr>),
    /// A disjunction. At least one child must match.
    Or(Vec<FtsMatchExpr>),
    /// A prohibited subtree. It never contributes to the score.
    Not(Box<FtsMatchExpr>),
}

impl FtsMatchExpr {
    fn new(score_mode: FtsScoreMode, kind: FtsMatchExprKind) -> Self {
        Self { score_mode, kind }
    }
}

/// Parses the roots in `FtsQueryInfo.match_expr` into one expression tree.
///
/// Multiple roots are treated as an implicit conjunction. The parser limits
/// expression depth, node count, cumulative query text, column references, and
/// JSON metadata before allocating the corresponding AST values.
///
/// This function does not receive `FtsQueryInfo.query_type`. Execution stages
/// must make query-level `NoScore` override all node modes. They must also
/// reject a scored pure-negative tree until indexed and brute-force search
/// share an explicit pure-negative scoring and ordering policy.
pub fn parse_match_exprs(expressions: &[tipb::Expr]) -> Result<FtsMatchExpr> {
    if expressions.is_empty() {
        bail!("FTS match_expr must not be empty");
    }
    if expressions.len() > MAX_FTS_MATCH_EXPR_NODES {
        bail!(
            "FTS match_expr node count {} exceeds limit {}",
            expressions.len(),
            MAX_FTS_MATCH_EXPR_NODES
        );
    }

    let mut budget = ParseBudget::default();
    let mut roots = Vec::with_capacity(expressions.len());
    for expression in expressions {
        roots.push(parse_match_expr(expression, &mut budget, 1)?);
    }
    Ok(and_or_single(roots))
}

#[derive(Default)]
struct ParseBudget {
    nodes: usize,
    query_text_bytes: usize,
    column_refs: usize,
    metadata_bytes: usize,
}

impl ParseBudget {
    fn enter_node(&mut self, expr: &tipb::Expr, depth: usize) -> Result<()> {
        if depth > MAX_FTS_MATCH_EXPR_DEPTH {
            bail!(
                "FTS match_expr depth {} exceeds limit {}",
                depth,
                MAX_FTS_MATCH_EXPR_DEPTH
            );
        }
        charge_budget(&mut self.nodes, 1, MAX_FTS_MATCH_EXPR_NODES, "node count")?;
        charge_budget(
            &mut self.metadata_bytes,
            expr.get_val().len(),
            MAX_FTS_MATCH_EXPR_METADATA_BYTES,
            "metadata bytes",
        )
    }

    fn add_query_text(&mut self, bytes: usize) -> Result<()> {
        charge_budget(
            &mut self.query_text_bytes,
            bytes,
            MAX_FTS_MATCH_EXPR_QUERY_TEXT_BYTES,
            "query text bytes",
        )
    }

    fn add_column_refs(&mut self, count: usize) -> Result<()> {
        charge_budget(
            &mut self.column_refs,
            count,
            MAX_FTS_MATCH_EXPR_COLUMN_REFS,
            "column references",
        )
    }
}

fn charge_budget(total: &mut usize, amount: usize, limit: usize, name: &str) -> Result<()> {
    let next = total
        .checked_add(amount)
        .ok_or_else(|| anyhow!("FTS match_expr {} overflow", name))?;
    if next > limit {
        bail!("FTS match_expr {} {} exceeds limit {}", name, next, limit);
    }
    *total = next;
    Ok(())
}

fn parse_match_expr(
    expr: &tipb::Expr,
    budget: &mut ParseBudget,
    depth: usize,
) -> Result<FtsMatchExpr> {
    budget.enter_node(expr, depth)?;
    if expr.get_tp() != tipb::ExprType::ScalarFunc {
        bail!("unsupported FTS match_expr type {:?}", expr.get_tp());
    }

    let metadata = parse_expr_metadata(expr)?;
    let score_mode = metadata.score_mode;
    let (score_mode, kind) = match expr.get_sig() {
        tipb::ScalarFuncSig::UnaryNotInt | tipb::ScalarFuncSig::UnaryNotReal => {
            validate_logical_node_metadata(expr, &metadata)?;
            require_children(expr, 1, "UnaryNot")?;
            (
                FtsScoreMode::Filter,
                FtsMatchExprKind::Not(Box::new(parse_match_expr(
                    &expr.get_children()[0],
                    budget,
                    depth + 1,
                )?)),
            )
        }
        tipb::ScalarFuncSig::LogicalAnd => {
            validate_logical_node_metadata(expr, &metadata)?;
            require_children(expr, 2, "LogicalAnd")?;
            (
                score_mode,
                FtsMatchExprKind::And(vec![
                    parse_match_expr(&expr.get_children()[0], budget, depth + 1)?,
                    parse_match_expr(&expr.get_children()[1], budget, depth + 1)?,
                ]),
            )
        }
        tipb::ScalarFuncSig::LogicalOr => {
            validate_logical_node_metadata(expr, &metadata)?;
            require_children(expr, 2, "LogicalOr")?;
            (
                score_mode,
                FtsMatchExprKind::Or(vec![
                    parse_match_expr(&expr.get_children()[0], budget, depth + 1)?,
                    parse_match_expr(&expr.get_children()[1], budget, depth + 1)?,
                ]),
            )
        }
        tipb::ScalarFuncSig::FtsMatchWord => (
            score_mode,
            FtsMatchExprKind::Match(parse_match_predicate(
                expr,
                FtsMatchType::Word,
                "FtsMatchWord",
                budget,
                metadata.fields,
            )?),
        ),
        tipb::ScalarFuncSig::FtsMatchPrefix => (
            score_mode,
            FtsMatchExprKind::Match(parse_match_predicate(
                expr,
                FtsMatchType::Prefix,
                "FtsMatchPrefix",
                budget,
                metadata.fields,
            )?),
        ),
        sig => bail!("unsupported FTS match_expr scalar function {:?}", sig),
    };
    Ok(FtsMatchExpr::new(score_mode, kind))
}

fn parse_match_predicate(
    expr: &tipb::Expr,
    match_type: FtsMatchType,
    function_name: &str,
    budget: &mut ParseBudget,
    metadata_fields: Option<Vec<FtsMatchFieldMetadata>>,
) -> Result<FtsMatchPredicate> {
    let children = expr.get_children();
    if children.len() < 2 {
        bail!(
            "{} requires at least 2 children (query text + 1 or more column names), got {}",
            function_name,
            children.len()
        );
    }
    if children[0].get_tp() != tipb::ExprType::String {
        bail!("{} query text must be a string expression", function_name);
    }
    budget.add_query_text(children[0].get_val().len())?;
    let query_text = str::from_utf8(children[0].get_val())?.to_owned();
    let fields = match metadata_fields {
        Some(metadata_fields) => {
            if metadata_fields.is_empty() {
                bail!("{} metadata fields must not be empty", function_name);
            }
            budget.add_column_refs(metadata_fields.len())?;
            metadata_fields
                .into_iter()
                .map(|field| {
                    field.index_field.validate()?;
                    Ok(FtsMatchFieldRef {
                        col_id: field.col_id,
                        index_field: Some(field.index_field),
                    })
                })
                .collect::<Result<Vec<_>>>()?
        }
        None => {
            let mut legacy_fields = Vec::with_capacity(children.len() - 1);
            budget.add_column_refs(children.len() - 1)?;
            for child in &children[1..] {
                if child.get_tp() != tipb::ExprType::String {
                    bail!("{} column name must be a string expression", function_name);
                }
                let column_name = str::from_utf8(child.get_val())?;
                legacy_fields.push(FtsMatchFieldRef {
                    col_id: parse_column_id(column_name)?,
                    index_field: None,
                });
            }
            legacy_fields
        }
    };

    let mut seen_fields = HashSet::with_capacity(fields.len());
    for field in &fields {
        if !seen_fields.insert((field.col_id, field.index_field.clone())) {
            bail!(
                "{} contains duplicate field for column {}",
                function_name,
                field.col_id
            );
        }
    }

    Ok(FtsMatchPredicate {
        match_type,
        query_text,
        fields,
    })
}

fn validate_logical_node_metadata(
    expr: &tipb::Expr,
    metadata: &ParsedFtsExprMetadata,
) -> Result<()> {
    if metadata.fields.is_some() {
        bail!(
            "FTS match_expr node {:?} contains leaf-only fields metadata",
            expr.get_sig()
        );
    }
    Ok(())
}

fn parse_expr_metadata(expr: &tipb::Expr) -> Result<ParsedFtsExprMetadata> {
    let value = expr.get_val();
    if value.is_empty() {
        return Ok(ParsedFtsExprMetadata::default());
    }

    let version = serde_json::from_slice::<FtsExprMetadataVersion>(value).map_err(|err| {
        anyhow!(
            "invalid FTS match_expr metadata on {:?}: {}",
            expr.get_sig(),
            err
        )
    })?;
    if version.version != FTS_MATCH_EXPR_METADATA_VERSION {
        bail!(
            "unsupported FTS match_expr metadata version {} on {:?}",
            version.version,
            expr.get_sig()
        );
    }

    let metadata = serde_json::from_slice::<FtsExprMetadataV1>(value).map_err(|err| {
        anyhow!(
            "invalid FTS match_expr metadata version {} on {:?}: {}",
            FTS_MATCH_EXPR_METADATA_VERSION,
            expr.get_sig(),
            err
        )
    })?;
    debug_assert_eq!(metadata.version, FTS_MATCH_EXPR_METADATA_VERSION);
    Ok(ParsedFtsExprMetadata {
        score_mode: metadata.score_mode,
        fields: metadata.fields,
    })
}

fn require_children(expr: &tipb::Expr, expected: usize, function_name: &str) -> Result<()> {
    if expr.get_children().len() != expected {
        bail!(
            "{} requires {} children, got {}",
            function_name,
            expected,
            expr.get_children().len()
        );
    }
    Ok(())
}

fn parse_column_id(name: &str) -> Result<i64> {
    name.strip_prefix("column_")
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or_else(|| anyhow!("failed to parse FTS column name {:?}", name))
}

fn and_or_single(mut expressions: Vec<FtsMatchExpr>) -> FtsMatchExpr {
    if expressions.len() == 1 {
        expressions.pop().unwrap()
    } else {
        FtsMatchExpr::new(FtsScoreMode::Inherit, FtsMatchExprKind::And(expressions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TITLE_COL_ID: i64 = 101;
    const BODY_COL_ID: i64 = 202;

    fn string_expr(value: impl Into<Vec<u8>>) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::String);
        expr.set_val(value.into());
        expr
    }

    fn match_expr(sig: tipb::ScalarFuncSig, query_text: &str, column_ids: &[i64]) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        expr.mut_children().push(string_expr(query_text.as_bytes()));
        for column_id in column_ids {
            expr.mut_children()
                .push(string_expr(format!("column_{column_id}").into_bytes()));
        }
        expr
    }

    fn boolean(sig: tipb::ScalarFuncSig, left: tipb::Expr, right: tipb::Expr) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        expr.mut_children().push(left);
        expr.mut_children().push(right);
        expr
    }

    fn unary_not(child: tipb::Expr) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::UnaryNotInt);
        expr.mut_children().push(child);
        expr
    }

    fn with_metadata(mut expr: tipb::Expr, metadata: &str) -> tipb::Expr {
        expr.set_val(metadata.as_bytes().to_vec());
        expr
    }

    fn node(kind: FtsMatchExprKind) -> FtsMatchExpr {
        FtsMatchExpr::new(FtsScoreMode::Inherit, kind)
    }

    fn filter_node(kind: FtsMatchExprKind) -> FtsMatchExpr {
        FtsMatchExpr::new(FtsScoreMode::Filter, kind)
    }

    fn field_ref(col_id: i64, index_field: Option<FtsIndexFieldSelector>) -> FtsMatchFieldRef {
        FtsMatchFieldRef {
            col_id,
            index_field,
        }
    }

    fn predicate(match_type: FtsMatchType, query_text: &str, column_ids: Vec<i64>) -> FtsMatchExpr {
        node(FtsMatchExprKind::Match(FtsMatchPredicate {
            match_type,
            query_text: query_text.to_owned(),
            fields: column_ids
                .into_iter()
                .map(|column_id| field_ref(column_id, None))
                .collect(),
        }))
    }

    #[test]
    fn parses_nested_boolean_expression() {
        let expression = boolean(
            tipb::ScalarFuncSig::LogicalAnd,
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
            boolean(
                tipb::ScalarFuncSig::LogicalOr,
                match_expr(tipb::ScalarFuncSig::FtsMatchPrefix, "data", &[BODY_COL_ID]),
                unary_not(match_expr(
                    tipb::ScalarFuncSig::FtsMatchWord,
                    "draft",
                    &[TITLE_COL_ID, BODY_COL_ID],
                )),
            ),
        );

        assert_eq!(
            parse_match_exprs(&[expression]).unwrap(),
            node(FtsMatchExprKind::And(vec![
                predicate(FtsMatchType::Word, "rust", vec![TITLE_COL_ID]),
                node(FtsMatchExprKind::Or(vec![
                    predicate(FtsMatchType::Prefix, "data", vec![BODY_COL_ID]),
                    filter_node(FtsMatchExprKind::Not(Box::new(predicate(
                        FtsMatchType::Word,
                        "draft",
                        vec![TITLE_COL_ID, BODY_COL_ID],
                    )))),
                ])),
            ]))
        );
    }

    #[test]
    fn combines_multiple_roots_with_and() {
        let first = match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]);
        let second = match_expr(tipb::ScalarFuncSig::FtsMatchPrefix, "data", &[BODY_COL_ID]);

        assert_eq!(
            parse_match_exprs(&[first, second]).unwrap(),
            node(FtsMatchExprKind::And(vec![
                predicate(FtsMatchType::Word, "rust", vec![TITLE_COL_ID]),
                predicate(FtsMatchType::Prefix, "data", vec![BODY_COL_ID]),
            ]))
        );
    }

    #[test]
    fn parses_versioned_filter_metadata_on_any_subtree() {
        let inherited = match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]);
        let filtered = with_metadata(
            boolean(
                tipb::ScalarFuncSig::LogicalOr,
                match_expr(tipb::ScalarFuncSig::FtsMatchWord, "/src/", &[BODY_COL_ID]),
                match_expr(tipb::ScalarFuncSig::FtsMatchPrefix, "/src/", &[BODY_COL_ID]),
            ),
            r#"{"version":1,"score_mode":"filter"}"#,
        );

        let parsed = parse_match_exprs(&[boolean(
            tipb::ScalarFuncSig::LogicalAnd,
            inherited,
            filtered,
        )])
        .unwrap();
        assert_eq!(parsed.score_mode, FtsScoreMode::Inherit);
        let FtsMatchExprKind::And(children) = parsed.kind else {
            panic!("expected AND expression");
        };
        assert_eq!(children[0].score_mode, FtsScoreMode::Inherit);
        assert_eq!(children[1].score_mode, FtsScoreMode::Filter);
        let FtsMatchExprKind::Or(filter_children) = &children[1].kind else {
            panic!("expected filter OR expression");
        };
        assert!(
            filter_children
                .iter()
                .all(|child| child.score_mode == FtsScoreMode::Inherit)
        );
    }

    #[test]
    fn parses_explicit_fields_for_sql_filter_leaves() {
        let exact = with_metadata(
            match_expr(
                tipb::ScalarFuncSig::FtsMatchWord,
                "README.md",
                &[TITLE_COL_ID],
            ),
            r#"{"version":1,"score_mode":"filter","fields":[{"col_id":101,"index_field":{"analyzer_type":"EXACT_VALUE_V1"}}]}"#,
        );
        let path_prefix = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "/src", &[BODY_COL_ID]),
            r#"{"version":1,"score_mode":"filter","fields":[{"col_id":202,"index_field":{"analyzer_type":"PATH_HIERARCHY_V1","delimiter":"/"}}]}"#,
        );

        assert_eq!(
            parse_match_exprs(&[boolean(tipb::ScalarFuncSig::LogicalAnd, exact, path_prefix,)])
                .unwrap(),
            node(FtsMatchExprKind::And(vec![
                filter_node(FtsMatchExprKind::Match(FtsMatchPredicate {
                    match_type: FtsMatchType::Word,
                    query_text: "README.md".to_owned(),
                    fields: vec![field_ref(
                        TITLE_COL_ID,
                        Some(FtsIndexFieldSelector::ExactValueV1 {}),
                    )],
                })),
                filter_node(FtsMatchExprKind::Match(FtsMatchPredicate {
                    match_type: FtsMatchType::Word,
                    query_text: "/src".to_owned(),
                    fields: vec![field_ref(
                        BODY_COL_ID,
                        Some(FtsIndexFieldSelector::PathHierarchyV1 {
                            delimiter: "/".to_owned(),
                        }),
                    )],
                })),
            ]))
        );
    }

    #[test]
    fn parses_an_explicit_index_field_with_analyzer_options() {
        let expression = with_metadata(
            match_expr(
                tipb::ScalarFuncSig::FtsMatchWord,
                "database systems",
                &[BODY_COL_ID],
            ),
            r#"{"version":1,"fields":[{"col_id":202,"index_field":{"analyzer_type":"NGRAM_V1","min_gram":2,"max_gram":3,"granularity":"CHAR","lower_case":true}}]}"#,
        );

        assert_eq!(
            parse_match_exprs(&[expression]).unwrap(),
            node(FtsMatchExprKind::Match(FtsMatchPredicate {
                match_type: FtsMatchType::Word,
                query_text: "database systems".to_owned(),
                fields: vec![field_ref(
                    BODY_COL_ID,
                    Some(FtsIndexFieldSelector::NgramV1 {
                        min_gram: 2,
                        max_gram: 3,
                        granularity: FtsNgramGranularity::Char,
                        lower_case: true,
                    }),
                )],
            }))
        );
    }

    #[test]
    fn allows_one_column_to_reference_different_index_fields() {
        let expression = with_metadata(
            match_expr(
                tipb::ScalarFuncSig::FtsMatchWord,
                "/src",
                &[BODY_COL_ID, BODY_COL_ID],
            ),
            r#"{"version":1,"fields":[{"col_id":202,"index_field":{"analyzer_type":"EXACT_VALUE_V1"}},{"col_id":202,"index_field":{"analyzer_type":"PATH_HIERARCHY_V1","delimiter":"/"}}]}"#,
        );

        assert_eq!(
            parse_match_exprs(&[expression]).unwrap(),
            node(FtsMatchExprKind::Match(FtsMatchPredicate {
                match_type: FtsMatchType::Word,
                query_text: "/src".to_owned(),
                fields: vec![
                    field_ref(BODY_COL_ID, Some(FtsIndexFieldSelector::ExactValueV1 {}),),
                    field_ref(
                        BODY_COL_ID,
                        Some(FtsIndexFieldSelector::PathHierarchyV1 {
                            delimiter: "/".to_owned(),
                        }),
                    ),
                ],
            }))
        );
    }

    #[test]
    fn metadata_fields_take_precedence_over_legacy_columns() {
        let expression = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[BODY_COL_ID]),
            r#"{"version":1,"fields":[{"col_id":101,"index_field":{"analyzer_type":"STANDARD_V1"}}]}"#,
        );

        assert_eq!(
            parse_match_exprs(&[expression]).unwrap(),
            node(FtsMatchExprKind::Match(FtsMatchPredicate {
                match_type: FtsMatchType::Word,
                query_text: "rust".to_owned(),
                fields: vec![field_ref(
                    TITLE_COL_ID,
                    Some(FtsIndexFieldSelector::StandardV1 {}),
                )],
            }))
        );
    }

    #[test]
    fn rejects_invalid_field_metadata() {
        let field_on_logical_node = with_metadata(
            boolean(
                tipb::ScalarFuncSig::LogicalAnd,
                match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
                match_expr(tipb::ScalarFuncSig::FtsMatchWord, "search", &[BODY_COL_ID]),
            ),
            r#"{"version":1,"fields":[{"col_id":101,"index_field":{"analyzer_type":"EXACT_VALUE_V1"}}]}"#,
        );
        assert!(
            parse_match_exprs(&[field_on_logical_node])
                .unwrap_err()
                .to_string()
                .contains("contains leaf-only fields metadata")
        );

        let empty_fields = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
            r#"{"version":1,"fields":[]}"#,
        );
        assert!(
            parse_match_exprs(&[empty_fields])
                .unwrap_err()
                .to_string()
                .contains("metadata fields must not be empty")
        );

        let empty_delimiter = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "/src/", &[BODY_COL_ID]),
            r#"{"version":1,"fields":[{"col_id":202,"index_field":{"analyzer_type":"PATH_HIERARCHY_V1","delimiter":""}}]}"#,
        );
        assert!(
            parse_match_exprs(&[empty_delimiter])
                .unwrap_err()
                .to_string()
                .contains("delimiter must not be empty")
        );

        let invalid_ngram = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[BODY_COL_ID]),
            r#"{"version":1,"fields":[{"col_id":202,"index_field":{"analyzer_type":"NGRAM_V1","min_gram":4,"max_gram":3,"granularity":"WORD","lower_case":false}}]}"#,
        );
        assert!(
            parse_match_exprs(&[invalid_ngram])
                .unwrap_err()
                .to_string()
                .contains("require 0 < min_gram <= max_gram")
        );
    }

    #[test]
    fn rejects_invalid_or_unsupported_metadata() {
        let make_expression = |metadata: &str| {
            with_metadata(
                match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
                metadata,
            )
        };

        let err = parse_match_exprs(&[make_expression("{")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid FTS match_expr metadata"));

        let err = parse_match_exprs(&[make_expression(r#"{"version":1,"fields":null}"#)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid type: null"));

        let err = parse_match_exprs(&[make_expression(r#"{"version":2,"score_mode":"filter"}"#)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsupported FTS match_expr metadata version 2"));

        let err = parse_match_exprs(&[make_expression(
            r#"{"version":1,"score_mode":"filter","boost":2}"#,
        )])
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `boost`"));

        let err = parse_match_exprs(&[make_expression(r#"{"version":1,"score_mode":"constant"}"#)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown variant `constant`"));

        let err = parse_match_exprs(&[make_expression(r#"{"version":1,"score_mode":"score"}"#)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown variant `score`"));

        let err = parse_match_exprs(&[make_expression(
            r#"{"version":1,"fields":[{"col_id":101,"index_field":{"analyzer_type":"EXACT_VALUE_V1","delimiter":"/"}}]}"#,
        )])
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `delimiter`"));

        let err = parse_match_exprs(&[make_expression(
            r#"{"version":1,"fields":[{"col_id":101,"index_field":{"analyzer_type":"UNKNOWN_V1"}}]}"#,
        )])
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown variant `UNKNOWN_V1`"));
    }

    #[test]
    fn normalizes_not_to_filter() {
        let parsed = parse_match_exprs(&[unary_not(match_expr(
            tipb::ScalarFuncSig::FtsMatchWord,
            "draft",
            &[BODY_COL_ID],
        ))])
        .unwrap();

        assert_eq!(parsed.score_mode, FtsScoreMode::Filter);
        let FtsMatchExprKind::Not(child) = parsed.kind else {
            panic!("expected NOT expression");
        };
        assert_eq!(child.score_mode, FtsScoreMode::Inherit);
    }

    #[test]
    fn rejects_empty_and_malformed_expressions() {
        assert_eq!(
            parse_match_exprs(&[]).unwrap_err().to_string(),
            "FTS match_expr must not be empty"
        );

        let mut non_scalar = tipb::Expr::new();
        non_scalar.set_tp(tipb::ExprType::String);
        assert!(
            parse_match_exprs(&[non_scalar])
                .unwrap_err()
                .to_string()
                .contains("unsupported FTS match_expr type")
        );

        let invalid_arity = boolean(
            tipb::ScalarFuncSig::LogicalAnd,
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "search", &[BODY_COL_ID]),
        );
        let mut invalid_arity = invalid_arity;
        invalid_arity.mut_children().pop();
        assert_eq!(
            parse_match_exprs(&[invalid_arity]).unwrap_err().to_string(),
            "LogicalAnd requires 2 children, got 1"
        );
    }

    #[test]
    fn rejects_invalid_match_arguments() {
        let no_column = match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[]);
        assert!(
            parse_match_exprs(&[no_column])
                .unwrap_err()
                .to_string()
                .contains("requires at least 2 children")
        );

        let mut invalid_column =
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]);
        invalid_column.mut_children()[1] = string_expr("title".as_bytes());
        assert_eq!(
            parse_match_exprs(&[invalid_column])
                .unwrap_err()
                .to_string(),
            "failed to parse FTS column name \"title\""
        );

        let duplicate_columns = match_expr(
            tipb::ScalarFuncSig::FtsMatchPrefix,
            "data",
            &[BODY_COL_ID, BODY_COL_ID],
        );
        assert_eq!(
            parse_match_exprs(&[duplicate_columns])
                .unwrap_err()
                .to_string(),
            format!("FtsMatchPrefix contains duplicate field for column {BODY_COL_ID}")
        );
    }

    #[test]
    fn rejects_unsupported_scalar_function() {
        let expression = boolean(
            tipb::ScalarFuncSig::PlusInt,
            string_expr("left".as_bytes()),
            string_expr("right".as_bytes()),
        );
        assert!(
            parse_match_exprs(&[expression])
                .unwrap_err()
                .to_string()
                .contains("unsupported FTS match_expr scalar function")
        );
    }

    #[test]
    fn rejects_expression_over_depth_limit() {
        let mut expression = match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]);
        for _ in 0..MAX_FTS_MATCH_EXPR_DEPTH {
            expression = unary_not(expression);
        }

        let err = parse_match_exprs(&[expression]).unwrap_err().to_string();
        assert!(err.contains("depth 65 exceeds limit 64"));
    }

    #[test]
    fn rejects_expression_over_node_limit() {
        let expressions = (0..=MAX_FTS_MATCH_EXPR_NODES)
            .map(|_| match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]))
            .collect::<Vec<_>>();

        let err = parse_match_exprs(&expressions).unwrap_err().to_string();
        assert!(err.contains("node count 1025 exceeds limit 1024"));
    }

    #[test]
    fn rejects_expression_over_query_text_limit() {
        let query_text = "x".repeat(MAX_FTS_MATCH_EXPR_QUERY_TEXT_BYTES + 1);
        let expression = match_expr(
            tipb::ScalarFuncSig::FtsMatchWord,
            &query_text,
            &[TITLE_COL_ID],
        );

        let err = parse_match_exprs(&[expression]).unwrap_err().to_string();
        assert!(err.contains("query text bytes 1048577 exceeds limit 1048576"));
    }

    #[test]
    fn rejects_expression_over_column_reference_limit() {
        let column_ids = (0..=MAX_FTS_MATCH_EXPR_COLUMN_REFS as i64).collect::<Vec<_>>();
        let expression = match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &column_ids);

        let err = parse_match_exprs(&[expression]).unwrap_err().to_string();
        assert!(err.contains("column references 4097 exceeds limit 4096"));
    }

    #[test]
    fn rejects_expression_over_metadata_limit() {
        let mut metadata = r#"{"version":1,"score_mode":"filter"}"#.to_owned();
        metadata.push_str(&" ".repeat(MAX_FTS_MATCH_EXPR_METADATA_BYTES));
        let expression = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
            &metadata,
        );

        let err = parse_match_exprs(&[expression]).unwrap_err().to_string();
        assert!(err.contains("metadata bytes"));
        assert!(err.contains("exceeds limit 65536"));
    }
}
