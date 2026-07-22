// Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, str};

use anyhow::{Result, anyhow, bail};
use serde::Deserialize;

/// Version of the JSON metadata stored in a match-expression node's `Expr.val`.
///
/// An empty `val` means `FtsScoreMode::Inherit`. Version 1 uses this shape:
/// `{"version":1,"score_mode":"inherit|score|filter"}`. Unknown versions,
/// fields, and score modes are rejected rather than silently ignored.
pub const FTS_MATCH_EXPR_METADATA_VERSION: u32 = 1;

/// Controls whether a match-expression subtree contributes to the result score.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FtsScoreMode {
    /// Inherit the nearest ancestor annotation or the query-level score mode.
    #[default]
    Inherit,
    /// Match and contribute to the result score.
    Score,
    /// Match without contributing to the result score.
    Filter,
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
}

/// The FTS matching operation represented by a match-expression leaf.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FtsMatchType {
    Word,
    Prefix,
}

/// A leaf predicate in an FTS match-expression tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FtsMatchPredicate {
    pub match_type: FtsMatchType,
    pub query_text: String,
    pub column_ids: Vec<i64>,
}

/// A storage-independent node in `FtsQueryInfo.match_expr`.
///
/// Physical field resolution, text analysis, scoring, and conversion into an
/// execution-engine query are intentionally handled by later stages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FtsMatchExpr {
    /// The node-local score annotation decoded from `tipb::Expr.val`.
    pub score_mode: FtsScoreMode,
    pub kind: FtsMatchExprKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FtsMatchExprKind {
    Match(FtsMatchPredicate),
    And(Vec<FtsMatchExpr>),
    Or(Vec<FtsMatchExpr>),
    Not(Box<FtsMatchExpr>),
}

impl FtsMatchExpr {
    fn new(score_mode: FtsScoreMode, kind: FtsMatchExprKind) -> Self {
        Self { score_mode, kind }
    }
}

/// Parses the roots in `FtsQueryInfo.match_expr` into one expression tree.
///
/// Multiple roots are treated as implicit conjunctions.
pub fn parse_match_exprs(expressions: &[tipb::Expr]) -> Result<FtsMatchExpr> {
    if expressions.is_empty() {
        bail!("FTS match_expr must not be empty");
    }

    let roots = expressions
        .iter()
        .map(parse_match_expr)
        .collect::<Result<Vec<_>>>()?;
    Ok(and_or_single(roots))
}

fn parse_match_expr(expr: &tipb::Expr) -> Result<FtsMatchExpr> {
    parse_match_expr_with_context(expr, false)
}

fn parse_match_expr_with_context(
    expr: &tipb::Expr,
    inside_filter_subtree: bool,
) -> Result<FtsMatchExpr> {
    if expr.get_tp() != tipb::ExprType::ScalarFunc {
        bail!("unsupported FTS match_expr type {:?}", expr.get_tp());
    }

    let score_mode = parse_score_mode(expr)?;
    if inside_filter_subtree && score_mode == FtsScoreMode::Score {
        bail!(
            "FTS match_expr node {:?} cannot enable scoring inside a filter subtree",
            expr.get_sig()
        );
    }
    let child_inside_filter = inside_filter_subtree || score_mode == FtsScoreMode::Filter;

    let kind = match expr.get_sig() {
        tipb::ScalarFuncSig::UnaryNotInt | tipb::ScalarFuncSig::UnaryNotReal => {
            require_children(expr, 1, "UnaryNot")?;
            FtsMatchExprKind::Not(Box::new(parse_match_expr_with_context(
                &expr.get_children()[0],
                child_inside_filter,
            )?))
        }
        tipb::ScalarFuncSig::LogicalAnd => {
            require_children(expr, 2, "LogicalAnd")?;
            FtsMatchExprKind::And(vec![
                parse_match_expr_with_context(&expr.get_children()[0], child_inside_filter)?,
                parse_match_expr_with_context(&expr.get_children()[1], child_inside_filter)?,
            ])
        }
        tipb::ScalarFuncSig::LogicalOr => {
            require_children(expr, 2, "LogicalOr")?;
            FtsMatchExprKind::Or(vec![
                parse_match_expr_with_context(&expr.get_children()[0], child_inside_filter)?,
                parse_match_expr_with_context(&expr.get_children()[1], child_inside_filter)?,
            ])
        }
        tipb::ScalarFuncSig::FtsMatchWord => FtsMatchExprKind::Match(parse_match_predicate(
            expr,
            FtsMatchType::Word,
            "FtsMatchWord",
        )?),
        tipb::ScalarFuncSig::FtsMatchPrefix => FtsMatchExprKind::Match(parse_match_predicate(
            expr,
            FtsMatchType::Prefix,
            "FtsMatchPrefix",
        )?),
        sig => bail!("unsupported FTS match_expr scalar function {:?}", sig),
    };
    Ok(FtsMatchExpr::new(score_mode, kind))
}

fn parse_match_predicate(
    expr: &tipb::Expr,
    match_type: FtsMatchType,
    function_name: &str,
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

    let query_text = str::from_utf8(children[0].get_val())?.to_owned();
    let mut column_ids = Vec::with_capacity(children.len() - 1);
    let mut seen_column_ids = HashSet::with_capacity(children.len() - 1);
    for child in &children[1..] {
        if child.get_tp() != tipb::ExprType::String {
            bail!("{} column name must be a string expression", function_name);
        }
        let column_name = str::from_utf8(child.get_val())?;
        let column_id = parse_column_id(column_name)?;
        if !seen_column_ids.insert(column_id) {
            bail!("{} contains duplicate column {}", function_name, column_id);
        }
        column_ids.push(column_id);
    }

    Ok(FtsMatchPredicate {
        match_type,
        query_text,
        column_ids,
    })
}

fn parse_score_mode(expr: &tipb::Expr) -> Result<FtsScoreMode> {
    let value = expr.get_val();
    if value.is_empty() {
        return Ok(FtsScoreMode::Inherit);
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
    Ok(metadata.score_mode)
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

    fn predicate(match_type: FtsMatchType, query_text: &str, column_ids: Vec<i64>) -> FtsMatchExpr {
        node(FtsMatchExprKind::Match(FtsMatchPredicate {
            match_type,
            query_text: query_text.to_owned(),
            column_ids,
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
                    node(FtsMatchExprKind::Not(Box::new(predicate(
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
    fn parses_versioned_score_metadata_on_any_subtree() {
        let scored = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
            r#"{"version":1,"score_mode":"score"}"#,
        );
        let filtered = with_metadata(
            boolean(
                tipb::ScalarFuncSig::LogicalOr,
                match_expr(tipb::ScalarFuncSig::FtsMatchWord, "/src/", &[BODY_COL_ID]),
                match_expr(tipb::ScalarFuncSig::FtsMatchPrefix, "/src/", &[BODY_COL_ID]),
            ),
            r#"{"version":1,"score_mode":"filter"}"#,
        );

        let parsed =
            parse_match_exprs(&[boolean(tipb::ScalarFuncSig::LogicalAnd, scored, filtered)])
                .unwrap();
        assert_eq!(parsed.score_mode, FtsScoreMode::Inherit);
        let FtsMatchExprKind::And(children) = parsed.kind else {
            panic!("expected AND expression");
        };
        assert_eq!(children[0].score_mode, FtsScoreMode::Score);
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
    }

    #[test]
    fn rejects_score_override_inside_filter_subtree() {
        let scored_child = with_metadata(
            match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]),
            r#"{"version":1,"score_mode":"score"}"#,
        );
        let filter_root = with_metadata(
            unary_not(scored_child),
            r#"{"version":1,"score_mode":"filter"}"#,
        );

        assert!(
            parse_match_exprs(&[filter_root])
                .unwrap_err()
                .to_string()
                .contains("cannot enable scoring inside a filter subtree")
        );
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
            format!("FtsMatchPrefix contains duplicate column {BODY_COL_ID}")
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
}
