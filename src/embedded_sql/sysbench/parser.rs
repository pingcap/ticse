// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact structured-AST matcher for the pinned Sysbench prepared inventory.

#![allow(dead_code)]

use std::sync::OnceLock;

use sqlparser::{
    ast::{
        FromTable, ObjectName, Query, SetExpr, Statement, TableFactor, TableObject, TableWithJoins,
    },
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::Tokenizer,
};

use super::{
    inventory::{SysbenchStatementId, SysbenchStatementKind},
    schema::SysbenchTable,
};
use crate::embedded_sql::{
    error::{Error, Result},
    tpcc::normalize_identifier_tokens,
    types::ErrorClass,
};

const PARSER_RECURSION_LIMIT: usize = 64;

struct CanonicalStatement {
    id: SysbenchStatementId,
    statement: Statement,
}

pub(crate) fn match_statement(statement: &Statement) -> Result<Option<SysbenchStatementId>> {
    if let Some(template) = canonical_statements()?
        .iter()
        .find(|template| template.statement == *statement)
    {
        return Ok(Some(template.id));
    }
    if statement_relates_to_sysbench(statement) {
        return Err(unsupported());
    }
    Ok(None)
}

fn canonical_statements() -> Result<&'static [CanonicalStatement]> {
    static STATEMENTS: OnceLock<Option<Vec<CanonicalStatement>>> = OnceLock::new();
    STATEMENTS
        .get_or_init(|| {
            SysbenchStatementId::all()
                .map(|id| {
                    Some(CanonicalStatement {
                        id,
                        statement: parse_one(&canonical_sql(id))?,
                    })
                })
                .collect()
        })
        .as_deref()
        .ok_or(Error::RuntimeInvariant)
}

fn parse_one(sql: &str) -> Option<Statement> {
    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .ok()?;
    normalize_identifier_tokens(&mut tokens);
    let statements = Parser::new(&dialect)
        .with_recursion_limit(PARSER_RECURSION_LIMIT)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    Some(statement.clone())
}

fn statement_relates_to_sysbench(statement: &Statement) -> bool {
    match statement {
        Statement::Query(query) => query_relates_to_sysbench(query),
        Statement::Insert(insert) => matches!(
            &insert.table,
            TableObject::TableName(name) if object_name_is_sysbench_table(name)
        ),
        Statement::Update { table, .. } => table_with_joins_relates_to_sysbench(table),
        Statement::Delete(delete) => match &delete.from {
            FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                tables.iter().any(table_with_joins_relates_to_sysbench)
            }
        },
        _ => false,
    }
}

fn query_relates_to_sysbench(query: &Query) -> bool {
    match query.body.as_ref() {
        SetExpr::Select(select) => select.from.iter().any(table_with_joins_relates_to_sysbench),
        SetExpr::Query(query) => query_relates_to_sysbench(query),
        SetExpr::Insert(statement) | SetExpr::Update(statement) => {
            statement_relates_to_sysbench(statement)
        }
        _ => false,
    }
}

fn table_with_joins_relates_to_sysbench(table: &TableWithJoins) -> bool {
    table_factor_relates_to_sysbench(&table.relation)
        || table
            .joins
            .iter()
            .any(|join| table_factor_relates_to_sysbench(&join.relation))
}

fn table_factor_relates_to_sysbench(table: &TableFactor) -> bool {
    match table {
        TableFactor::Table { name, .. } => object_name_is_sysbench_table(name),
        TableFactor::Derived { subquery, .. } => query_relates_to_sysbench(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_relates_to_sysbench(table_with_joins),
        _ => false,
    }
}

fn object_name_is_sysbench_table(name: &ObjectName) -> bool {
    let [part] = name.0.as_slice() else {
        return false;
    };
    part.as_ident()
        .and_then(|identifier| SysbenchTable::from_name(&identifier.value))
        .is_some()
}

pub(super) fn canonical_sql(id: SysbenchStatementId) -> String {
    let table = id.table().name();
    use SysbenchStatementKind::*;
    match id.kind() {
        PointSelect => format!("SELECT c FROM {table} WHERE id=?"),
        SimpleRange => format!("SELECT c FROM {table} WHERE id BETWEEN ? AND ?"),
        SumRange => format!("SELECT SUM(k) FROM {table} WHERE id BETWEEN ? AND ?"),
        OrderRange => format!("SELECT c FROM {table} WHERE id BETWEEN ? AND ? ORDER BY c"),
        DistinctRange => {
            format!("SELECT DISTINCT c FROM {table} WHERE id BETWEEN ? AND ? ORDER BY c")
        }
        IndexUpdate => format!("UPDATE {table} SET k=k+1 WHERE id=?"),
        NonIndexUpdate => format!("UPDATE {table} SET c=? WHERE id=?"),
        Delete => format!("DELETE FROM {table} WHERE id=?"),
        Insert => format!("INSERT INTO {table} (id, k, c, pad) VALUES (?, ?, ?, ?)"),
        RandomPoints => format!(
            "SELECT id, k, c, pad FROM {table} WHERE k IN ({})",
            repeat_placeholders(10)
        ),
        RandomRanges => format!(
            "SELECT count(k) FROM {table} WHERE {}",
            std::iter::repeat_n("k BETWEEN ? AND ?", 10)
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
    }
}

fn repeat_placeholders(count: usize) -> String {
    std::iter::repeat_n("?", count)
        .collect::<Vec<_>>()
        .join(", ")
}

fn unsupported() -> Error {
    Error::Unsupported {
        class: ErrorClass::UnsupportedStatement,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::embedded_sql::{
        config::{Config, SysbenchConfig},
        plan::{ParameterKind, PhysicalPlan, ResultColumnKind},
        sysbench::inventory::{SYSBENCH_PREPARED_TEMPLATE_COUNT, SysbenchParameterType},
    };

    const SYSBENCH_SOURCE_COMMIT: &str = "ebf1c90da05dea94648165e4f149abc20c979557";
    const SYSBENCH_BINARY_SHA256: &str =
        "84373141a915b05c5542f719140481c5d21975b92124c8019e5ab63f7af9845c";
    const OLTP_COMMON_SHA256: &str =
        "710c3b38027668c83e46f3c0814dc7cfd67cc8c4012df6cab461e46d62b5996a";

    fn match_sql(sql: &str) -> Result<Option<SysbenchStatementId>> {
        let statement = parse_one(sql).ok_or(Error::RuntimeInvariant)?;
        match_statement(&statement)
    }

    fn assert_unsupported(sql: &str) {
        let error = match_sql(sql).unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        assert!(!format!("{error:?}").contains(sql));
    }

    #[test]
    fn source_and_binary_pins_are_fixed() {
        assert_eq!(
            SYSBENCH_SOURCE_COMMIT,
            "ebf1c90da05dea94648165e4f149abc20c979557"
        );
        assert_eq!(
            SYSBENCH_BINARY_SHA256,
            "84373141a915b05c5542f719140481c5d21975b92124c8019e5ab63f7af9845c"
        );
        assert_eq!(
            OLTP_COMMON_SHA256,
            "710c3b38027668c83e46f3c0814dc7cfd67cc8c4012df6cab461e46d62b5996a"
        );
    }

    #[test]
    fn every_table_and_statement_family_matches_one_exact_ast() {
        let templates = canonical_statements().unwrap();
        assert_eq!(templates.len(), SYSBENCH_PREPARED_TEMPLATE_COUNT);
        assert_eq!(
            templates
                .iter()
                .map(|template| &template.statement)
                .collect::<BTreeSet<_>>()
                .len(),
            SYSBENCH_PREPARED_TEMPLATE_COUNT
        );
        for id in SysbenchStatementId::all() {
            let sql = canonical_sql(id);
            assert_eq!(match_sql(&sql).unwrap(), Some(id), "{sql}");
        }
    }

    #[test]
    fn all_templates_pass_the_outer_planner_with_exact_protocol_metadata() {
        let config = Config {
            sysbench: SysbenchConfig { enabled: true },
            ..Config::default()
        };
        for id in SysbenchStatementId::all() {
            let sql = canonical_sql(id);
            let template = crate::embedded_sql::plan::prepare(&sql, &config).unwrap();
            assert_eq!(template.plan, PhysicalPlan::UnboundSysbench(id), "{sql}");
            assert_eq!(template.parameters.len(), id.parameter_count(), "{sql}");
            for (index, parameter) in template.parameters.iter().enumerate() {
                let expected = id.kind().parameter_type(index).unwrap();
                assert_eq!(parameter.kind, ParameterKind::Sysbench(expected), "{sql}");
                assert!(!parameter.nullable, "{}", sql);
                assert_eq!(
                    parameter.max_bytes,
                    match expected {
                        SysbenchParameterType::SignedInt => 8,
                        SysbenchParameterType::Text { max_bytes } => max_bytes,
                    },
                    "{sql}"
                );
            }

            let columns = template.result.columns;
            match id.kind() {
                SysbenchStatementKind::PointSelect
                | SysbenchStatementKind::SimpleRange
                | SysbenchStatementKind::OrderRange
                | SysbenchStatementKind::DistinctRange => {
                    assert_eq!(
                        columns
                            .iter()
                            .map(|column| (column.name, column.kind, column.nullable))
                            .collect::<Vec<_>>(),
                        vec![("c", ResultColumnKind::Text, false)],
                        "{sql}"
                    );
                }
                SysbenchStatementKind::SumRange => assert_eq!(
                    columns
                        .iter()
                        .map(|column| (column.name, column.kind, column.nullable))
                        .collect::<Vec<_>>(),
                    vec![("SUM(k)", ResultColumnKind::Signed64, true)],
                    "{sql}"
                ),
                SysbenchStatementKind::RandomPoints => assert_eq!(
                    columns
                        .iter()
                        .map(|column| (column.name, column.kind, column.nullable))
                        .collect::<Vec<_>>(),
                    vec![
                        ("id", ResultColumnKind::Signed64, false),
                        ("k", ResultColumnKind::Signed64, false),
                        ("c", ResultColumnKind::Text, false),
                        ("pad", ResultColumnKind::Text, false),
                    ],
                    "{sql}"
                ),
                SysbenchStatementKind::RandomRanges => assert_eq!(
                    columns
                        .iter()
                        .map(|column| (column.name, column.kind, column.nullable))
                        .collect::<Vec<_>>(),
                    vec![("count(k)", ResultColumnKind::Signed64, false)],
                    "{sql}"
                ),
                SysbenchStatementKind::IndexUpdate
                | SysbenchStatementKind::NonIndexUpdate
                | SysbenchStatementKind::Delete
                | SysbenchStatementKind::Insert => assert!(columns.is_empty(), "{}", sql),
            }
        }
    }

    #[test]
    fn identifier_case_and_backticks_normalize() {
        let expected = SysbenchStatementId::new(
            SysbenchTable::new(1).unwrap(),
            SysbenchStatementKind::PointSelect,
        );
        assert_eq!(
            match_sql("select `C` from `SBTEST1` where `ID` = ?").unwrap(),
            Some(expected)
        );
    }

    #[test]
    fn each_family_rejects_a_semantic_near_miss() {
        let table = SysbenchTable::new(1).unwrap();
        for kind in SysbenchStatementKind::ALL {
            let id = SysbenchStatementId::new(table, kind);
            let sql = canonical_sql(id);
            let near_miss = match kind {
                SysbenchStatementKind::PointSelect => sql.replace("SELECT c", "SELECT pad"),
                SysbenchStatementKind::SimpleRange
                | SysbenchStatementKind::SumRange
                | SysbenchStatementKind::OrderRange
                | SysbenchStatementKind::DistinctRange => sql.replacen("BETWEEN", ">=", 1),
                SysbenchStatementKind::IndexUpdate => sql.replace("k=k+1", "k=k+2"),
                SysbenchStatementKind::NonIndexUpdate => sql.replace("SET c=?", "SET pad=?"),
                SysbenchStatementKind::Delete => sql.replace("WHERE id=?", "WHERE k=?"),
                SysbenchStatementKind::Insert => sql.replace("id, k, c, pad", "id, k, pad, c"),
                SysbenchStatementKind::RandomPoints => sql.replacen("?, ?", "?", 1),
                SysbenchStatementKind::RandomRanges => sql.replacen(" OR ", " AND ", 1),
            };
            assert_unsupported(&near_miss);
        }
    }

    #[test]
    fn out_of_profile_table_is_not_claimed() {
        assert_eq!(
            match_sql("SELECT c FROM sbtest33 WHERE id=?").unwrap(),
            None
        );
    }
}
