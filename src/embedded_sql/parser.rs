// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Instant;

use sqlparser::{
    ast::{
        BinaryOperator, ContextModifier, DescribeAlias, Expr, GroupByExpr, ObjectName, Select,
        SelectFlavor, SelectItem, Set, SetExpr, Statement, TableFactor, TableObject, Use, Value,
    },
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::{Token, TokenWithSpan, Tokenizer, Whitespace},
};

use super::{
    config::Config,
    error::{Error, Result},
    metrics::{EMBEDDED_SQL_DURATION_SECONDS, EMBEDDED_SQL_OPERATION_TOTAL},
    plan::{BoundOperand, BoundOperation, BoundStatement, ParameterSlot, SessionInitialization},
    sysbench::parser as sysbench_parser,
    tpcc::{
        check,
        ddl::{self, DdlCommentSummary},
        insert, normalize_identifier_tokens,
        run::parser::{self as run_parser, RunCommentSummary},
    },
    types::ErrorClass,
};

const PARSER_RECURSION_LIMIT: usize = 64;

struct FixtureCatalog;

impl FixtureCatalog {
    const TABLE: &'static str = "u5_kv";
    const KEY_COLUMN: &'static str = "k";
    const VALUE_COLUMN: &'static str = "v";
}

pub(crate) fn parse_and_bind(sql: &str, config: &Config) -> Result<BoundStatement> {
    let parse_started = Instant::now();
    let parsed = parse_statements(sql, config);
    EMBEDDED_SQL_DURATION_SECONDS
        .parse
        .observe(parse_started.elapsed().as_secs_f64());
    match &parsed {
        Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.parse.success.inc(),
        Err(error) if error.class() == ErrorClass::UnsupportedStatement => {
            EMBEDDED_SQL_OPERATION_TOTAL.parse.unsupported.inc();
        }
        Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.parse.invalid.inc(),
    }
    let parsed = parsed?;
    let [statement] = parsed.statements.as_slice() else {
        return Err(unsupported());
    };

    let bind_started = Instant::now();
    let mut next_parameter = 0;
    let operation = bind_statement(
        statement,
        parsed.ddl_comments,
        parsed.run_comments,
        config,
        &mut next_parameter,
    );
    EMBEDDED_SQL_DURATION_SECONDS
        .bind
        .observe(bind_started.elapsed().as_secs_f64());
    match &operation {
        Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.bind.success.inc(),
        Err(error) if error.class() == ErrorClass::UnsupportedStatement => {
            EMBEDDED_SQL_OPERATION_TOTAL.bind.unsupported.inc();
        }
        Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.bind.invalid.inc(),
    }
    Ok(BoundStatement {
        operation: operation?,
        parameter_count: next_parameter,
    })
}

struct ParsedSql {
    statements: Vec<Statement>,
    ddl_comments: DdlCommentSummary,
    run_comments: RunCommentSummary,
}

fn parse_statements(sql: &str, config: &Config) -> Result<ParsedSql> {
    if sql.is_empty() {
        return Err(unsupported());
    }
    if sql.len() as u64 > config.max_sql_bytes.0 {
        return Err(invalid(ErrorClass::ResourceLimit));
    }

    // The text protocol includes trailing statement whitespace in the packet
    // bound, but it carries no AST meaning. Avoid retaining and tokenizing it,
    // especially for maximum-size multi-row load statements.
    let sql = sql.trim_ascii_end();

    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|_| invalid(ErrorClass::Parse))?;
    let ddl_comments = classify_ddl_comments(&tokens);
    let run_comments = run_parser::classify_comments(&tokens);
    normalize_identifier_tokens(&mut tokens);
    let statements = Parser::new(&dialect)
        .with_recursion_limit(PARSER_RECURSION_LIMIT)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|_| invalid(ErrorClass::Parse))?;
    Ok(ParsedSql {
        statements,
        ddl_comments,
        run_comments,
    })
}

fn classify_ddl_comments(tokens: &[TokenWithSpan]) -> DdlCommentSummary {
    let mut comments = DdlCommentSummary::default();
    for token in tokens {
        match &token.token {
            Token::Whitespace(Whitespace::MultiLineComment(comment))
                if comment.trim() == "T![clustered_index] CLUSTERED" =>
            {
                comments.clustered_index = comments.clustered_index.saturating_add(1);
            }
            Token::Whitespace(
                Whitespace::MultiLineComment(_) | Whitespace::SingleLineComment { .. },
            ) => comments.unsupported = comments.unsupported.saturating_add(1),
            _ => {}
        }
    }
    comments
}

fn bind_statement(
    statement: &Statement,
    ddl_comments: DdlCommentSummary,
    run_comments: RunCommentSummary,
    config: &Config,
    next_parameter: &mut usize,
) -> Result<BoundOperation> {
    if let Some(request) = ddl::canonicalize(statement, ddl_comments)? {
        return Ok(BoundOperation::Ddl(request));
    }
    if let Some(id) = run_parser::match_exact_statement(statement, run_comments)? {
        *next_parameter = id.descriptor().parameters.len();
        return Ok(BoundOperation::TpccRun(id));
    }
    if config.sysbench.enabled {
        match sysbench_parser::match_statement(statement) {
            Ok(Some(id)) => {
                *next_parameter = id.parameter_count();
                return Ok(BoundOperation::Sysbench(id));
            }
            Err(_) if matches!(statement, Statement::Insert(_)) => {
                let Statement::Insert(insert) = statement else {
                    return Err(Error::RuntimeInvariant);
                };
                return insert::bind(insert, config).map(BoundOperation::TpccInsert);
            }
            Ok(None) => {}
            Err(error) => return Err(error),
        }
    }
    match statement {
        Statement::Query(query) => match check::bind(query, config, next_parameter)? {
            Some(candidate) => Ok(BoundOperation::TpccCheck(candidate)),
            None => bind_point_get(query, config, next_parameter),
        },
        Statement::Insert(insert) if fixture_insert_target(insert) => {
            bind_put(insert, config, next_parameter)
        }
        Statement::Insert(insert) => insert::bind(insert, config).map(BoundOperation::TpccInsert),
        Statement::StartTransaction {
            modes,
            modifier,
            statements,
            exception_statements,
            has_end_keyword,
            ..
        } if modes.is_empty()
            && modifier.is_none()
            && statements.is_empty()
            && exception_statements.is_none()
            && !has_end_keyword =>
        {
            Ok(BoundOperation::Begin)
        }
        Statement::Commit {
            chain,
            end,
            modifier,
        } if !chain && !end && modifier.is_none() => Ok(BoundOperation::Commit),
        Statement::Rollback { chain, savepoint } if !chain && savepoint.is_none() => {
            Ok(BoundOperation::Rollback)
        }
        Statement::Explain {
            describe_alias,
            analyze,
            verbose,
            query_plan,
            estimate,
            statement,
            format,
            options,
        } if *describe_alias == DescribeAlias::Explain
            && !analyze
            && !verbose
            && !query_plan
            && !estimate
            && format.is_none()
            && options.is_none() =>
        {
            let inner = bind_statement(
                statement,
                ddl_comments,
                run_comments,
                config,
                next_parameter,
            )?;
            if !matches!(
                inner,
                BoundOperation::PointGet { .. } | BoundOperation::Put { .. }
            ) {
                return Err(unsupported());
            }
            Ok(BoundOperation::Explain(Box::new(inner)))
        }
        Statement::Set(set) => bind_set(set, config),
        Statement::Use(use_statement) => bind_use(use_statement),
        _ => Err(unsupported()),
    }
}

fn bind_point_get(
    query: &sqlparser::ast::Query,
    config: &Config,
    next_parameter: &mut usize,
) -> Result<BoundOperation> {
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
    {
        return Err(unsupported());
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(unsupported());
    };
    validate_point_select_shape(select)?;

    let Some(Expr::BinaryOp { left, op, right }) = select.selection.as_ref() else {
        return Err(unsupported());
    };
    if *op != BinaryOperator::Eq || !is_identifier(left, FixtureCatalog::KEY_COLUMN) {
        return Err(unsupported());
    }
    let key = bind_operand(right, config.max_key_bytes.0, config, next_parameter)?;
    Ok(BoundOperation::PointGet { key })
}

fn validate_point_select_shape(select: &Select) -> Result<()> {
    let group_by_is_empty = matches!(
        &select.group_by,
        GroupByExpr::Expressions(expressions, modifiers)
            if expressions.is_empty() && modifiers.is_empty()
    );
    if select.flavor != SelectFlavor::Standard
        || select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || select.from.len() != 1
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !group_by_is_empty
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.having.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.window_before_qualify
        || select.value_table_mode.is_some()
        || select.connect_by.is_some()
    {
        return Err(unsupported());
    }
    if !matches!(
        select.projection.as_slice(),
        [SelectItem::UnnamedExpr(expression)]
            if is_identifier(expression, FixtureCatalog::VALUE_COLUMN)
    ) {
        return Err(unsupported());
    }

    let table = &select.from[0];
    if !table.joins.is_empty() || !is_fixture_table_factor(&table.relation) {
        return Err(unsupported());
    }
    Ok(())
}

fn is_fixture_table_factor(table: &TableFactor) -> bool {
    matches!(
        table,
        TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
        } if object_name_is(name, FixtureCatalog::TABLE)
            && alias.is_none()
            && args.is_none()
            && with_hints.is_empty()
            && version.is_none()
            && !with_ordinality
            && partitions.is_empty()
            && json_path.is_none()
            && sample.is_none()
            && index_hints.is_empty()
    )
}

fn bind_put(
    insert: &sqlparser::ast::Insert,
    config: &Config,
    next_parameter: &mut usize,
) -> Result<BoundOperation> {
    let TableObject::TableName(table) = &insert.table else {
        return Err(unsupported());
    };
    if insert.or.is_some()
        || insert.ignore
        || !insert.into
        || !object_name_is(table, FixtureCatalog::TABLE)
        || insert.table_alias.is_some()
        || insert.columns.len() != 2
        || !ident_is(&insert.columns[0], FixtureCatalog::KEY_COLUMN)
        || !ident_is(&insert.columns[1], FixtureCatalog::VALUE_COLUMN)
        || insert.overwrite
        || !insert.assignments.is_empty()
        || insert.partitioned.is_some()
        || !insert.after_columns.is_empty()
        || insert.has_table_keyword
        || insert.on.is_some()
        || insert.returning.is_some()
        || insert.replace_into
        || insert.priority.is_some()
        || insert.insert_alias.is_some()
        || insert.settings.is_some()
        || insert.format_clause.is_some()
    {
        return Err(unsupported());
    }

    let Some(source) = insert.source.as_ref() else {
        return Err(unsupported());
    };
    if source.with.is_some()
        || source.order_by.is_some()
        || source.limit_clause.is_some()
        || source.fetch.is_some()
        || !source.locks.is_empty()
        || source.for_clause.is_some()
        || source.settings.is_some()
        || source.format_clause.is_some()
    {
        return Err(unsupported());
    }
    let SetExpr::Values(values) = source.body.as_ref() else {
        return Err(unsupported());
    };
    let [row] = values.rows.as_slice() else {
        return Err(unsupported());
    };
    let [key, value] = row.as_slice() else {
        return Err(unsupported());
    };

    let key = bind_operand(key, config.max_key_bytes.0, config, next_parameter)?;
    let value = bind_operand(value, config.max_value_bytes.0, config, next_parameter)?;
    Ok(BoundOperation::Put { key, value })
}

fn fixture_insert_target(insert: &sqlparser::ast::Insert) -> bool {
    matches!(
        &insert.table,
        TableObject::TableName(table) if object_name_is(table, FixtureCatalog::TABLE)
    )
}

fn bind_operand(
    expression: &Expr,
    max_bytes: u64,
    config: &Config,
    next_parameter: &mut usize,
) -> Result<BoundOperand> {
    let Expr::Value(value) = expression else {
        return Err(unsupported());
    };
    match &value.value {
        Value::Placeholder(placeholder) if placeholder == "?" => {
            if *next_parameter >= config.max_parameters {
                return Err(invalid(ErrorClass::ResourceLimit));
            }
            let slot = ParameterSlot {
                index: *next_parameter,
                max_bytes,
            };
            *next_parameter += 1;
            Ok(BoundOperand::Parameter(slot))
        }
        Value::SingleQuotedString(value) | Value::DoubleQuotedString(value) => {
            bind_literal(value.as_bytes(), max_bytes)
        }
        Value::Number(value, _) => bind_literal(value.as_bytes(), max_bytes),
        _ => Err(unsupported()),
    }
}

fn bind_literal(value: &[u8], max_bytes: u64) -> Result<BoundOperand> {
    if value.len() as u64 > max_bytes {
        return Err(invalid(ErrorClass::ResourceLimit));
    }
    Ok(BoundOperand::Literal(value.to_vec()))
}

fn bind_set(set: &Set, config: &Config) -> Result<BoundOperation> {
    match set {
        Set::SetNames {
            charset_name,
            collation_name,
        } if ident_is(charset_name, "utf8mb4") && supported_utf8mb4_collation(collation_name) => {
            Ok(BoundOperation::Initialize(
                SessionInitialization::SetNamesUtf8Mb4,
            ))
        }
        Set::SetNamesDefault {} => Ok(BoundOperation::Initialize(
            SessionInitialization::SetNamesUtf8Mb4,
        )),
        Set::SingleAssignment {
            scope,
            hivevar,
            variable,
            values,
        } if matches!(scope, None | Some(ContextModifier::Session))
            && !hivevar
            && object_name_is(variable, "autocommit")
            && values.len() == 1 =>
        {
            let enabled = bind_autocommit_value(&values[0])?;
            Ok(BoundOperation::Initialize(
                SessionInitialization::SetAutocommit(enabled),
            ))
        }
        Set::SingleAssignment {
            scope: Some(ContextModifier::Session),
            hivevar: false,
            variable,
            values,
        } if config.catalog_enabled()
            && object_name_is(variable, "tidb_table_group_routing_value")
            && values.len() == 1 =>
        {
            bind_routing_value(&values[0]).map(BoundOperation::SetRoutingValue)
        }
        _ => Err(unsupported()),
    }
}

fn bind_routing_value(expression: &Expr) -> Result<u64> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::Number(value, false) => value.parse().map_err(|_| invalid_parameter()),
            _ => Err(unsupported()),
        },
        _ => Err(unsupported()),
    }
}

fn bind_autocommit_value(expression: &Expr) -> Result<bool> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::Number(value, _) if value == "0" => Ok(false),
            Value::Number(value, _) if value == "1" => Ok(true),
            Value::Boolean(value) => Ok(*value),
            _ => Err(unsupported()),
        },
        Expr::Identifier(value) if ident_is(value, "off") => Ok(false),
        Expr::Identifier(value) if ident_is(value, "on") => Ok(true),
        _ => Err(unsupported()),
    }
}

fn supported_utf8mb4_collation(collation: &Option<String>) -> bool {
    match collation.as_deref() {
        None => true,
        Some(value) => ["utf8mb4_bin", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci"]
            .iter()
            .any(|supported| value.eq_ignore_ascii_case(supported)),
    }
}

fn bind_use(use_statement: &Use) -> Result<BoundOperation> {
    let name = match use_statement {
        Use::Object(name) | Use::Database(name) => name,
        _ => return Err(unsupported()),
    };
    let [part] = name.0.as_slice() else {
        return Err(unsupported());
    };
    let Some(identifier) = part.as_ident() else {
        return Err(unsupported());
    };
    Ok(BoundOperation::Initialize(
        SessionInitialization::for_database_name(&identifier.value)?,
    ))
}

fn is_identifier(expression: &Expr, expected: &str) -> bool {
    matches!(expression, Expr::Identifier(identifier) if ident_is(identifier, expected))
}

fn object_name_is(name: &ObjectName, expected: &str) -> bool {
    matches!(name.0.as_slice(), [part] if part.as_ident().is_some_and(|ident| ident_is(ident, expected)))
}

fn ident_is(identifier: &sqlparser::ast::Ident, expected: &str) -> bool {
    identifier.value.eq_ignore_ascii_case(expected)
}

fn unsupported() -> Error {
    Error::Unsupported {
        class: ErrorClass::UnsupportedStatement,
    }
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn invalid(class: ErrorClass) -> Error {
    Error::InvalidInput { class }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::embedded_sql::{
        sysbench::schema::{SYSBENCH_DATABASE_NAME, SYSBENCH_TABLES},
        tpcc::schema::{TPCC_DATABASE_NAME, ValidatedDdl, table_schema},
    };

    const WAREHOUSE_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS warehouse (
            w_id INT NOT NULL,
            w_name VARCHAR(10),
            w_street_1 VARCHAR(20),
            w_street_2 VARCHAR(20),
            w_city VARCHAR(20),
            w_state CHAR(2),
            w_zip CHAR(9),
            w_tax DECIMAL(4, 4),
            w_ytd DECIMAL(12, 2),
            PRIMARY KEY (w_id) /*T![clustered_index] CLUSTERED */
        );
    "#;

    const DISTRICT_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS district (
            d_id INT NOT NULL,
            d_w_id INT NOT NULL,
            d_name VARCHAR(10),
            d_street_1 VARCHAR(20),
            d_street_2 VARCHAR(20),
            d_city VARCHAR(20),
            d_state CHAR(2),
            d_zip CHAR(9),
            d_tax DECIMAL(4, 4),
            d_ytd DECIMAL(12, 2),
            d_next_o_id INT,
            PRIMARY KEY (d_w_id, d_id) /*T![clustered_index] CLUSTERED */
        );
    "#;

    const CUSTOMER_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS customer (
            c_id INT NOT NULL,
            c_d_id INT NOT NULL,
            c_w_id INT NOT NULL,
            c_first VARCHAR(16),
            c_middle CHAR(2),
            c_last VARCHAR(16),
            c_street_1 VARCHAR(20),
            c_street_2 VARCHAR(20),
            c_city VARCHAR(20),
            c_state CHAR(2),
            c_zip CHAR(9),
            c_phone CHAR(16),
            c_since DATETIME,
            c_credit CHAR(2),
            c_credit_lim DECIMAL(12, 2),
            c_discount DECIMAL(4, 4),
            c_balance DECIMAL(12, 2),
            c_ytd_payment DECIMAL(12, 2),
            c_payment_cnt INT,
            c_delivery_cnt INT,
            c_data VARCHAR(500),
            PRIMARY KEY (c_w_id, c_d_id, c_id) /*T![clustered_index] CLUSTERED */,
            INDEX idx_customer (c_w_id, c_d_id, c_last, c_first)
        );
    "#;

    const HISTORY_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS history (
            h_c_id INT NOT NULL,
            h_c_d_id INT NOT NULL,
            h_c_w_id INT NOT NULL,
            h_d_id INT NOT NULL,
            h_w_id INT NOT NULL,
            h_date DATETIME,
            h_amount DECIMAL(6, 2),
            h_data VARCHAR(24),
            INDEX idx_h_w_id (h_w_id),
            INDEX idx_h_c_w_id (h_c_w_id)
        );
    "#;

    const NEW_ORDER_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS new_order (
            no_o_id INT NOT NULL,
            no_d_id INT NOT NULL,
            no_w_id INT NOT NULL,
            PRIMARY KEY (no_w_id, no_d_id, no_o_id) /*T![clustered_index] CLUSTERED */
        );
    "#;

    const ORDERS_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS orders (
            o_id INT NOT NULL,
            o_d_id INT NOT NULL,
            o_w_id INT NOT NULL,
            o_c_id INT,
            o_entry_d DATETIME,
            o_carrier_id INT,
            o_ol_cnt INT,
            o_all_local INT,
            PRIMARY KEY (o_w_id, o_d_id, o_id) /*T![clustered_index] CLUSTERED */,
            INDEX idx_order (o_w_id, o_d_id, o_c_id, o_id)
        );
    "#;

    const ORDER_LINE_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS order_line (
            ol_o_id INT NOT NULL,
            ol_d_id INT NOT NULL,
            ol_w_id INT NOT NULL,
            ol_number INT NOT NULL,
            ol_i_id INT NOT NULL,
            ol_supply_w_id INT,
            ol_delivery_d DATETIME,
            ol_quantity INT,
            ol_amount DECIMAL(6, 2),
            ol_dist_info CHAR(24),
            PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number) /*T![clustered_index] CLUSTERED */
        );
    "#;

    const STOCK_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS stock (
            s_i_id INT NOT NULL,
            s_w_id INT NOT NULL,
            s_quantity INT,
            s_dist_01 CHAR(24),
            s_dist_02 CHAR(24),
            s_dist_03 CHAR(24),
            s_dist_04 CHAR(24),
            s_dist_05 CHAR(24),
            s_dist_06 CHAR(24),
            s_dist_07 CHAR(24),
            s_dist_08 CHAR(24),
            s_dist_09 CHAR(24),
            s_dist_10 CHAR(24),
            s_ytd INT,
            s_order_cnt INT,
            s_remote_cnt INT,
            s_data VARCHAR(50),
            PRIMARY KEY (s_w_id, s_i_id) /*T![clustered_index] CLUSTERED */
        );
    "#;

    const ITEM_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS item (
            i_id INT NOT NULL,
            i_im_id INT,
            i_name VARCHAR(24),
            i_price DECIMAL(5, 2),
            i_data VARCHAR(50),
            PRIMARY KEY (i_id) /*T![clustered_index] CLUSTERED */
        );
    "#;

    const TABLE_DDL: [(&str, &str); 9] = [
        ("warehouse", WAREHOUSE_DDL),
        ("district", DISTRICT_DDL),
        ("customer", CUSTOMER_DDL),
        ("history", HISTORY_DDL),
        ("new_order", NEW_ORDER_DDL),
        ("orders", ORDERS_DDL),
        ("order_line", ORDER_LINE_DDL),
        ("stock", STOCK_DDL),
        ("item", ITEM_DDL),
    ];

    fn bind(sql: &str) -> BoundStatement {
        parse_and_bind(sql, &Config::default()).unwrap()
    }

    fn assert_error_class(sql: &str, expected: ErrorClass) {
        let error = parse_and_bind(sql, &Config::default()).unwrap_err();
        assert_eq!(error.class(), expected);
    }

    fn ddl_request(sql: &str) -> ValidatedDdl {
        let bound = bind(sql);
        assert_eq!(bound.parameter_count, 0);
        let BoundOperation::Ddl(request) = bound.operation else {
            panic!("expected canonical DDL request");
        };
        request
    }

    fn sysbench_ddl(number: usize) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS sbtest{number} (\
                id INT NOT NULL,\
                k INT NOT NULL,\
                c CHAR(120) NOT NULL,\
                pad CHAR(60) NOT NULL,\
                PRIMARY KEY (id),\
                INDEX k_{number} (k)\
            )"
        )
    }

    #[test]
    fn canonicalizes_the_pinned_database_and_all_nine_table_ddl_statements() {
        assert_eq!(
            ddl_request("CREATE DATABASE tpcc;"),
            ValidatedDdl::Database(TPCC_DATABASE_NAME)
        );
        for (name, sql) in TABLE_DDL {
            assert_eq!(
                ddl_request(sql),
                ValidatedDdl::Table(table_schema(name).unwrap()),
                "{name}"
            );
        }
    }

    #[test]
    fn canonicalizes_the_final_sysbench_schema_without_tidb_specific_comments() {
        assert_eq!(
            ddl_request("CREATE DATABASE sbtest"),
            ValidatedDdl::Database(SYSBENCH_DATABASE_NAME)
        );
        for (number, table) in SYSBENCH_TABLES.iter().enumerate() {
            let index_number = number + 1;
            let sql = sysbench_ddl(index_number);
            assert_eq!(
                ddl_request(&sql),
                ValidatedDdl::Table(table),
                "{}",
                table.name
            );
        }
    }

    #[test]
    fn rejects_sysbench_schema_near_misses_before_ddl_admission() {
        let ddl = sysbench_ddl(1);
        let conflicts = [
            ddl.replacen("k_1", "k_2", 1),
            ddl.replacen("INDEX k_1 (k)", "INDEX k_1 (id)", 1),
            ddl.replacen(",INDEX k_1 (k)", "", 1),
            ddl.replacen("PRIMARY KEY (id)", "PRIMARY KEY (k)", 1),
        ];
        for (index, sql) in conflicts.iter().enumerate() {
            assert_eq!(
                parse_and_bind(sql, &Config::default()).unwrap_err().class(),
                ErrorClass::InvalidSessionState,
                "conflict case {index}"
            );
        }

        let unsupported = [
            ddl.replacen("id INT NOT NULL", "id INT NOT NULL AUTO_INCREMENT", 1),
            ddl.replacen("k INT NOT NULL", "k INT NOT NULL DEFAULT 0", 1),
            ddl.replacen("PRIMARY KEY (id)", "PRIMARY KEY (id) /* comment */", 1),
            format!("{ddl} ENGINE=InnoDB"),
        ];
        for (index, sql) in unsupported.iter().enumerate() {
            assert_eq!(
                parse_and_bind(sql, &Config::default()).unwrap_err().class(),
                ErrorClass::UnsupportedStatement,
                "unsupported case {index}"
            );
        }
    }

    #[test]
    fn canonical_ddl_is_case_insensitive_raw_sql_free_and_idempotent() {
        let canonical = ddl_request(WAREHOUSE_DDL);
        let equivalent = ddl_request(
            r#"CREATE TABLE IF NOT EXISTS `WAREHOUSE` (
                `W_ID` INT NOT NULL,
                `W_NAME` VARCHAR(10),
                `W_STREET_1` VARCHAR(20),
                `W_STREET_2` VARCHAR(20),
                `W_CITY` VARCHAR(20),
                `W_STATE` CHAR(2),
                `W_ZIP` CHAR(9),
                `W_TAX` DECIMAL(4, 4),
                `W_YTD` DECIMAL(12, 2),
                PRIMARY KEY (`W_ID`) /*T![clustered_index] CLUSTERED */
            )"#,
        );
        assert_eq!(canonical, equivalent);
        canonical
            .ensure_existing_digest(canonical.semantic_digest())
            .unwrap();
        assert_eq!(
            canonical
                .ensure_existing_digest([0xff; 32])
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );

        let debug = format!("{:?}", bind(WAREHOUSE_DDL));
        for raw_fragment in ["CREATE TABLE", "warehouse", "w_id", "VARCHAR"] {
            assert!(!debug.contains(raw_fragment));
        }
    }

    #[test]
    fn rejects_ddl_near_misses_with_stable_classes_before_admission() {
        static ADMISSIONS: AtomicUsize = AtomicUsize::new(0);

        fn admit_after_canonicalization(sql: &str) -> Result<()> {
            parse_and_bind(sql, &Config::default())?;
            ADMISSIONS.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        let conflicts = [
            WAREHOUSE_DDL.replacen("w_name", "w_other", 1),
            WAREHOUSE_DDL.replacen("VARCHAR(10)", "VARCHAR(11)", 1),
            WAREHOUSE_DDL.replacen("w_id INT NOT NULL", "w_id INT", 1),
            DISTRICT_DDL.replacen("(d_w_id, d_id)", "(d_id, d_w_id)", 1),
            CUSTOMER_DDL.replacen("idx_customer", "idx_other", 1),
            CUSTOMER_DDL.replacen(
                "(c_w_id, c_d_id, c_last, c_first)",
                "(c_d_id, c_w_id, c_last, c_first)",
                1,
            ),
            CUSTOMER_DDL.replacen("INDEX idx_customer", "UNIQUE INDEX idx_customer", 1),
            CUSTOMER_DDL.replacen(
                ",\n            INDEX idx_customer (c_w_id, c_d_id, c_last, c_first)",
                "",
                1,
            ),
        ];
        for (index, sql) in conflicts.iter().enumerate() {
            let error = admit_after_canonicalization(sql).unwrap_err();
            assert_eq!(
                error.class(),
                ErrorClass::InvalidSessionState,
                "conflict case {index}"
            );
        }

        let unsupported = [
            "CREATE DATABASE other".to_owned(),
            "CREATE DATABASE IF NOT EXISTS tpcc".to_owned(),
            WAREHOUSE_DDL.replacen("IF NOT EXISTS ", "", 1),
            WAREHOUSE_DDL.replacen("w_name VARCHAR(10)", "w_name VARCHAR(10) DEFAULT 'x'", 1),
            WAREHOUSE_DDL.replacen(" /*T![clustered_index] CLUSTERED */", "", 1),
            WAREHOUSE_DDL.replacen("T![clustered_index] CLUSTERED", "unsupported-comment", 1),
            WAREHOUSE_DDL.replacen(");", ") ENGINE=InnoDB;", 1),
            "CREATE INDEX idx_other ON warehouse (w_id)".to_owned(),
            "ALTER TABLE warehouse ADD COLUMN x INT".to_owned(),
            "DROP TABLE warehouse".to_owned(),
        ];
        for (index, sql) in unsupported.iter().enumerate() {
            let error = admit_after_canonicalization(sql).unwrap_err();
            assert_eq!(
                error.class(),
                ErrorClass::UnsupportedStatement,
                "unsupported case {index}"
            );
        }
        assert_eq!(ADMISSIONS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn binds_point_get_put_and_parameter_slots() {
        assert_eq!(
            bind("SELECT v FROM u5_kv WHERE k = ?"),
            BoundStatement {
                operation: BoundOperation::PointGet {
                    key: BoundOperand::Parameter(ParameterSlot {
                        index: 0,
                        max_bytes: 4096,
                    }),
                },
                parameter_count: 1,
            }
        );
        assert_eq!(
            bind("INSERT INTO `U5_KV` (`K`, `V`) VALUES (?, ?)"),
            BoundStatement {
                operation: BoundOperation::Put {
                    key: BoundOperand::Parameter(ParameterSlot {
                        index: 0,
                        max_bytes: 4096,
                    }),
                    value: BoundOperand::Parameter(ParameterSlot {
                        index: 1,
                        max_bytes: 1024 * 1024,
                    }),
                },
                parameter_count: 2,
            }
        );
    }

    #[test]
    fn binds_data_literals_without_retaining_sql_text() {
        assert_eq!(
            bind("SELECT v FROM u5_kv WHERE k = 'key-1'"),
            BoundStatement {
                operation: BoundOperation::PointGet {
                    key: BoundOperand::Literal(b"key-1".to_vec()),
                },
                parameter_count: 0,
            }
        );
        assert_eq!(
            bind("INSERT INTO u5_kv (k, v) VALUES (7, 'value-7')"),
            BoundStatement {
                operation: BoundOperation::Put {
                    key: BoundOperand::Literal(b"7".to_vec()),
                    value: BoundOperand::Literal(b"value-7".to_vec()),
                },
                parameter_count: 0,
            }
        );
        assert!(matches!(
            bind("INSERT INTO u5_kv (k, v) VALUES ('', '')").operation,
            BoundOperation::Put {
                key: BoundOperand::Literal(key),
                value: BoundOperand::Literal(value),
            } if key.is_empty() && value.is_empty()
        ));
    }

    #[test]
    fn binds_transaction_explain_and_initialization_statements() {
        for (sql, expected) in [
            ("BEGIN", BoundOperation::Begin),
            ("START TRANSACTION", BoundOperation::Begin),
            ("COMMIT", BoundOperation::Commit),
            ("ROLLBACK", BoundOperation::Rollback),
            (
                "SET NAMES utf8mb4 COLLATE 'utf8mb4_bin'",
                BoundOperation::Initialize(SessionInitialization::SetNamesUtf8Mb4),
            ),
            (
                "USE u5",
                BoundOperation::Initialize(SessionInitialization::UseFixtureDatabase),
            ),
            (
                "USE tpcc",
                BoundOperation::Initialize(SessionInitialization::UseTpccDatabase),
            ),
            (
                "SET SESSION autocommit = 0",
                BoundOperation::Initialize(SessionInitialization::SetAutocommit(false)),
            ),
            (
                "SET autocommit = ON",
                BoundOperation::Initialize(SessionInitialization::SetAutocommit(true)),
            ),
        ] {
            assert_eq!(bind(sql).operation, expected, "{sql}");
        }

        assert!(matches!(
            bind("EXPLAIN SELECT v FROM u5_kv WHERE k = ?").operation,
            BoundOperation::Explain(inner)
                if matches!(*inner, BoundOperation::PointGet { .. })
        ));
    }

    #[test]
    fn routing_value_is_one_bounded_tpcc_session_assignment() {
        let mut config = Config::default();
        config.tpcc.enabled = true;
        assert_eq!(
            parse_and_bind(
                "SET SESSION tidb_table_group_routing_value = 18446744073709551615",
                &config,
            )
            .unwrap()
            .operation,
            BoundOperation::SetRoutingValue(u64::MAX)
        );

        for sql in [
            "SET tidb_table_group_routing_value = 1",
            "SET GLOBAL tidb_table_group_routing_value = 1",
            "SET SESSION tidb_table_group_routing_value = -1",
            "SET SESSION tidb_table_group_routing_value = '1'",
        ] {
            assert_eq!(
                parse_and_bind(sql, &config).unwrap_err().class(),
                ErrorClass::UnsupportedStatement,
                "{sql}"
            );
        }
        assert_eq!(
            parse_and_bind(
                "SET SESSION tidb_table_group_routing_value = 18446744073709551616",
                &config,
            )
            .unwrap_err()
            .class(),
            ErrorClass::InvalidParameter
        );
        assert_eq!(
            parse_and_bind(
                "SET SESSION tidb_table_group_routing_value = 1",
                &Config::default(),
            )
            .unwrap_err()
            .class(),
            ErrorClass::UnsupportedStatement
        );
    }

    #[test]
    fn rejects_empty_multiple_malformed_and_oversized_sql() {
        assert_error_class("", ErrorClass::UnsupportedStatement);
        assert_error_class("SELECT", ErrorClass::Parse);
        assert_error_class(
            "SELECT v FROM u5_kv WHERE k = ?; SELECT v FROM u5_kv WHERE k = ?",
            ErrorClass::UnsupportedStatement,
        );

        let mut config = Config::default();
        config.max_sql_bytes = tikv_util::config::ReadableSize(8);
        let error = parse_and_bind("SELECT v FROM u5_kv", &config).unwrap_err();
        assert_eq!(error.class(), ErrorClass::ResourceLimit);
    }

    #[test]
    fn rejects_unsupported_select_shapes() {
        for sql in [
            "SELECT * FROM u5_kv WHERE k = ?",
            "SELECT k FROM u5_kv WHERE k = ?",
            "SELECT v, k FROM u5_kv WHERE k = ?",
            "SELECT v FROM other WHERE k = ?",
            "SELECT v FROM u5.u5_kv WHERE k = ?",
            "SELECT v FROM u5_kv AS x WHERE k = ?",
            "SELECT v FROM u5_kv WHERE v = ?",
            "SELECT v FROM u5_kv WHERE k > ?",
            "SELECT v FROM u5_kv WHERE k = ? ORDER BY v",
            "SELECT v FROM u5_kv WHERE k = ? LIMIT 1",
            "SELECT v FROM u5_kv WHERE k = ? FOR UPDATE",
        ] {
            assert_error_class(sql, ErrorClass::UnsupportedStatement);
        }
    }

    #[test]
    fn rejects_unsupported_put_shapes_and_types() {
        for sql in [
            "INSERT INTO other (k, v) VALUES (?, ?)",
            "INSERT INTO u5_kv (v, k) VALUES (?, ?)",
            "INSERT INTO u5_kv (k) VALUES (?)",
            "INSERT INTO u5_kv (k, v) VALUES (?, ?), (?, ?)",
            "INSERT IGNORE INTO u5_kv (k, v) VALUES (?, ?)",
            "REPLACE INTO u5_kv (k, v) VALUES (?, ?)",
            "INSERT INTO u5_kv (k, v) SELECT k, v FROM u5_kv",
            "INSERT INTO u5_kv (k, v) VALUES (NULL, ?)",
            "INSERT INTO u5_kv (k, v) VALUES (?, TRUE)",
            "INSERT INTO u5_kv (k, v) VALUES ($1, $2)",
        ] {
            assert_error_class(sql, ErrorClass::UnsupportedStatement);
        }
    }

    #[test]
    fn rejects_resource_and_parameter_overflow() {
        let mut config = Config::default();
        config.max_key_bytes = tikv_util::config::ReadableSize(3);
        let error = parse_and_bind("SELECT v FROM u5_kv WHERE k = 'four'", &config).unwrap_err();
        assert_eq!(error.class(), ErrorClass::ResourceLimit);

        config.max_key_bytes = tikv_util::config::ReadableSize(4096);
        config.max_value_bytes = tikv_util::config::ReadableSize(3);
        let error =
            parse_and_bind("INSERT INTO u5_kv (k, v) VALUES ('k', 'four')", &config).unwrap_err();
        assert_eq!(error.class(), ErrorClass::ResourceLimit);

        config.max_value_bytes = tikv_util::config::ReadableSize(1024 * 1024);
        config.max_parameters = 1;
        let error = parse_and_bind("INSERT INTO u5_kv (k, v) VALUES (?, ?)", &config).unwrap_err();
        assert_eq!(error.class(), ErrorClass::ResourceLimit);
    }

    #[test]
    fn rejects_transaction_explain_and_initialization_extensions() {
        for sql in [
            "START TRANSACTION READ ONLY",
            "COMMIT AND CHAIN",
            "ROLLBACK TO SAVEPOINT s",
            "EXPLAIN ANALYZE SELECT v FROM u5_kv WHERE k = ?",
            "EXPLAIN BEGIN",
            "SET NAMES latin1",
            "SET NAMES utf8mb4 COLLATE 'unknown'",
            "SET GLOBAL autocommit = 1",
            "SET autocommit = 2",
        ] {
            assert_error_class(sql, ErrorClass::UnsupportedStatement);
        }

        assert!(matches!(
            parse_and_bind("USE other", &Config::default()),
            Err(Error::Catalog {
                kind: crate::embedded_sql::types::CatalogErrorKind::UnknownDatabase
            })
        ));
    }

    #[test]
    fn parser_errors_never_echo_sql_or_literals() {
        let sensitive = "sensitive-key-and-value";
        let sql = format!("DELETE FROM u5_kv WHERE k = '{sensitive}'");
        let error = parse_and_bind(&sql, &Config::default()).unwrap_err();

        assert!(!error.to_string().contains(sensitive));
        assert!(!format!("{error:?}").contains(sensitive));

        let bound = bind("SELECT v FROM u5_kv WHERE k = 'sensitive-key-and-value'");
        assert!(!format!("{bound:?}").contains(sensitive));
    }
}
