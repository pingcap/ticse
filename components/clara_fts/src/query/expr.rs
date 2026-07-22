// Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, str};

use anyhow::{Result, anyhow, bail};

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

/// A storage-independent representation of `FtsQueryInfo.match_expr`.
///
/// Physical field resolution, text analysis, scoring, and conversion into an
/// execution-engine query are intentionally handled by later stages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FtsMatchExpr {
    Match(FtsMatchPredicate),
    And(Vec<FtsMatchExpr>),
    Or(Vec<FtsMatchExpr>),
    Not(Box<FtsMatchExpr>),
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
    if expr.get_tp() != tipb::ExprType::ScalarFunc {
        bail!("unsupported FTS match_expr type {:?}", expr.get_tp());
    }

    match expr.get_sig() {
        tipb::ScalarFuncSig::UnaryNotInt | tipb::ScalarFuncSig::UnaryNotReal => {
            require_children(expr, 1, "UnaryNot")?;
            Ok(FtsMatchExpr::Not(Box::new(parse_match_expr(
                &expr.get_children()[0],
            )?)))
        }
        tipb::ScalarFuncSig::LogicalAnd => {
            require_children(expr, 2, "LogicalAnd")?;
            Ok(FtsMatchExpr::And(vec![
                parse_match_expr(&expr.get_children()[0])?,
                parse_match_expr(&expr.get_children()[1])?,
            ]))
        }
        tipb::ScalarFuncSig::LogicalOr => {
            require_children(expr, 2, "LogicalOr")?;
            Ok(FtsMatchExpr::Or(vec![
                parse_match_expr(&expr.get_children()[0])?,
                parse_match_expr(&expr.get_children()[1])?,
            ]))
        }
        tipb::ScalarFuncSig::FtsMatchWord => {
            parse_match_predicate(expr, FtsMatchType::Word, "FtsMatchWord")
        }
        tipb::ScalarFuncSig::FtsMatchPrefix => {
            parse_match_predicate(expr, FtsMatchType::Prefix, "FtsMatchPrefix")
        }
        sig => bail!("unsupported FTS match_expr scalar function {:?}", sig),
    }
}

fn parse_match_predicate(
    expr: &tipb::Expr,
    match_type: FtsMatchType,
    function_name: &str,
) -> Result<FtsMatchExpr> {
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

    Ok(FtsMatchExpr::Match(FtsMatchPredicate {
        match_type,
        query_text,
        column_ids,
    }))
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
        FtsMatchExpr::And(expressions)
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

    fn predicate(match_type: FtsMatchType, query_text: &str, column_ids: Vec<i64>) -> FtsMatchExpr {
        FtsMatchExpr::Match(FtsMatchPredicate {
            match_type,
            query_text: query_text.to_owned(),
            column_ids,
        })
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
            FtsMatchExpr::And(vec![
                predicate(FtsMatchType::Word, "rust", vec![TITLE_COL_ID]),
                FtsMatchExpr::Or(vec![
                    predicate(FtsMatchType::Prefix, "data", vec![BODY_COL_ID]),
                    FtsMatchExpr::Not(Box::new(predicate(
                        FtsMatchType::Word,
                        "draft",
                        vec![TITLE_COL_ID, BODY_COL_ID],
                    ))),
                ]),
            ])
        );
    }

    #[test]
    fn combines_multiple_roots_with_and() {
        let first = match_expr(tipb::ScalarFuncSig::FtsMatchWord, "rust", &[TITLE_COL_ID]);
        let second = match_expr(tipb::ScalarFuncSig::FtsMatchPrefix, "data", &[BODY_COL_ID]);

        assert_eq!(
            parse_match_exprs(&[first, second]).unwrap(),
            FtsMatchExpr::And(vec![
                predicate(FtsMatchType::Word, "rust", vec![TITLE_COL_ID]),
                predicate(FtsMatchType::Prefix, "data", vec![BODY_COL_ID]),
            ])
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
