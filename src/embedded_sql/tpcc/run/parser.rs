// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact structured-AST matcher for the frozen go-tpc TPCC run inventory.
//!
//! Canonical SQL is parsed once and discarded. The retained templates contain
//! only normalized `sqlparser` ASTs, fixed statement IDs, and bounded comment
//! counts. Client SQL, literals, and tokenizer buffers are never retained.

// Step 10 connects matched IDs to catalog-bound local plans. Until then this
// crate-private matcher has no production caller.
#![allow(dead_code)]

use std::sync::OnceLock;

use sqlparser::{
    ast::{
        FromTable, ObjectName, Query, SetExpr, Statement, TableFactor, TableObject, TableWithJoins,
    },
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::{Token, TokenWithSpan, Tokenizer, Whitespace},
};

use super::inventory::TpccRunStatementId;
use crate::embedded_sql::{
    error::{Error, Result},
    tpcc::{normalize_identifier_tokens, schema::TPCC_TABLES},
    types::ErrorClass,
};

const PARSER_RECURSION_LIMIT: usize = 64;
const STOCK_LEVEL_HINT: &str = "+ TIDB_INLJ(order_line,stock)";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RunCommentSummary {
    stock_level_hint: u8,
    unsupported: u8,
}

impl RunCommentSummary {
    fn expected(id: TpccRunStatementId) -> Self {
        if id == TpccRunStatementId::StockLevelCountLowStock {
            Self {
                stock_level_hint: 1,
                unsupported: 0,
            }
        } else {
            Self::default()
        }
    }
}

pub(crate) fn classify_comments(tokens: &[TokenWithSpan]) -> RunCommentSummary {
    let mut summary = RunCommentSummary::default();
    for token in tokens {
        match &token.token {
            Token::Whitespace(Whitespace::MultiLineComment(comment))
                if comment.trim() == STOCK_LEVEL_HINT =>
            {
                summary.stock_level_hint = summary.stock_level_hint.saturating_add(1);
            }
            Token::Whitespace(
                Whitespace::MultiLineComment(_) | Whitespace::SingleLineComment { .. },
            ) => summary.unsupported = summary.unsupported.saturating_add(1),
            _ => {}
        }
    }
    summary
}

struct CanonicalStatement {
    id: TpccRunStatementId,
    statement: Statement,
    comments: RunCommentSummary,
}

pub(crate) fn match_statement(
    statement: &Statement,
    comments: RunCommentSummary,
) -> Result<Option<TpccRunStatementId>> {
    if let Some(id) = match_exact_statement(statement, comments)? {
        return Ok(Some(id));
    }
    if statement_relates_to_tpcc(statement) {
        return Err(unsupported());
    }
    Ok(None)
}

/// Matches only an exact run template so the outer parser can still admit the
/// separate frozen TPCC load and check inventories.
pub(crate) fn match_exact_statement(
    statement: &Statement,
    comments: RunCommentSummary,
) -> Result<Option<TpccRunStatementId>> {
    let templates = canonical_statements()?;
    if let Some(template) = templates
        .iter()
        .find(|template| template.statement == *statement)
    {
        if comments != template.comments || comments != RunCommentSummary::expected(template.id) {
            return Err(unsupported());
        }
        return Ok(Some(template.id));
    }
    Ok(None)
}

fn canonical_statements() -> Result<&'static [CanonicalStatement]> {
    static STATEMENTS: OnceLock<Option<Vec<CanonicalStatement>>> = OnceLock::new();
    STATEMENTS
        .get_or_init(|| {
            TpccRunStatementId::concrete_ids()
                .map(|id| {
                    let sql = canonical_sql(id);
                    let (statement, comments) = parse_one(&sql)?;
                    Some(CanonicalStatement {
                        id,
                        statement,
                        comments,
                    })
                })
                .collect()
        })
        .as_deref()
        .ok_or(Error::RuntimeInvariant)
}

fn parse_one(sql: &str) -> Option<(Statement, RunCommentSummary)> {
    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .ok()?;
    let comments = classify_comments(&tokens);
    normalize_identifier_tokens(&mut tokens);
    let statements = Parser::new(&dialect)
        .with_recursion_limit(PARSER_RECURSION_LIMIT)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    Some((statement.clone(), comments))
}

fn statement_relates_to_tpcc(statement: &Statement) -> bool {
    match statement {
        Statement::Query(query) => query_relates_to_tpcc(query),
        Statement::Insert(insert) => matches!(
            &insert.table,
            TableObject::TableName(name) if object_name_is_tpcc_table(name)
        ),
        Statement::Update { table, .. } => table_with_joins_relates_to_tpcc(table),
        Statement::Delete(delete) => match &delete.from {
            FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => {
                tables.iter().any(table_with_joins_relates_to_tpcc)
            }
        },
        _ => false,
    }
}

fn query_relates_to_tpcc(query: &Query) -> bool {
    match query.body.as_ref() {
        SetExpr::Select(select) => select.from.iter().any(table_with_joins_relates_to_tpcc),
        SetExpr::Query(query) => query_relates_to_tpcc(query),
        SetExpr::Insert(statement) | SetExpr::Update(statement) => {
            statement_relates_to_tpcc(statement)
        }
        _ => false,
    }
}

fn table_with_joins_relates_to_tpcc(table: &TableWithJoins) -> bool {
    table_factor_relates_to_tpcc(&table.relation)
        || table
            .joins
            .iter()
            .any(|join| table_factor_relates_to_tpcc(&join.relation))
}

fn table_factor_relates_to_tpcc(table: &TableFactor) -> bool {
    match table {
        TableFactor::Table { name, .. } => object_name_is_tpcc_table(name),
        TableFactor::Derived { subquery, .. } => query_relates_to_tpcc(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_relates_to_tpcc(table_with_joins),
        _ => false,
    }
}

fn object_name_is_tpcc_table(name: &ObjectName) -> bool {
    let [part] = name.0.as_slice() else {
        return false;
    };
    let Some(identifier) = part.as_ident() else {
        return false;
    };
    TPCC_TABLES
        .iter()
        .any(|table| identifier.value == table.name)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn canonical_sql(id: TpccRunStatementId) -> String {
    use TpccRunStatementId::*;

    match id {
        NewOrderSelectCustomerWarehouse => "SELECT c_discount, c_last, c_credit, w_tax FROM customer, warehouse WHERE w_id = ? AND c_w_id = w_id AND c_d_id = ? AND c_id = ?".to_owned(),
        NewOrderSelectDistrictForUpdate => "SELECT d_next_o_id, d_tax FROM district WHERE d_id = ? AND d_w_id = ? FOR UPDATE".to_owned(),
        NewOrderUpdateDistrict => "UPDATE district SET d_next_o_id = ? + 1 WHERE d_id = ? AND d_w_id = ?".to_owned(),
        NewOrderInsertOrder => "INSERT INTO orders (o_id, o_d_id, o_w_id, o_c_id, o_entry_d, o_ol_cnt, o_all_local) VALUES (?, ?, ?, ?, ?, ?, ?)".to_owned(),
        NewOrderInsertNewOrder => "INSERT INTO new_order (no_o_id, no_d_id, no_w_id) VALUES (?, ?, ?)".to_owned(),
        NewOrderSelectItems(count) => new_order_select_items_sql(count.get()),
        NewOrderSelectStock(count) => new_order_select_stock_sql(count.get()),
        NewOrderUpdateStock => "UPDATE stock SET s_quantity = ?, s_ytd = s_ytd + ?, s_order_cnt = s_order_cnt + 1, s_remote_cnt = s_remote_cnt + ? WHERE s_i_id = ? AND s_w_id = ?".to_owned(),
        NewOrderInsertOrderLines(count) => new_order_insert_order_lines_sql(count.get()),
        PaymentUpdateDistrict => "UPDATE district SET d_ytd = d_ytd + ? WHERE d_w_id = ? AND d_id = ?".to_owned(),
        PaymentSelectDistrict => "SELECT d_street_1, d_street_2, d_city, d_state, d_zip, d_name FROM district WHERE d_w_id = ? AND d_id = ?".to_owned(),
        PaymentUpdateWarehouse => "UPDATE warehouse SET w_ytd = w_ytd + ? WHERE w_id = ?".to_owned(),
        PaymentSelectWarehouse => "SELECT w_street_1, w_street_2, w_city, w_state, w_zip, w_name FROM warehouse WHERE w_id = ?".to_owned(),
        PaymentSelectCustomersByLastName => "SELECT c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ? ORDER BY c_first".to_owned(),
        PaymentSelectCustomerForUpdate => "SELECT c_first, c_middle, c_last, c_street_1, c_street_2, c_city, c_state, c_zip, c_phone, c_credit, c_credit_lim, c_discount, c_balance, c_since FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ? FOR UPDATE".to_owned(),
        PaymentSelectCustomerData => "SELECT c_data FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?".to_owned(),
        PaymentUpdateCustomerWithData => "UPDATE customer SET c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, c_payment_cnt = c_payment_cnt + 1, c_data = ? WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?".to_owned(),
        PaymentUpdateCustomer => "UPDATE customer SET c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, c_payment_cnt = c_payment_cnt + 1 WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?".to_owned(),
        PaymentInsertHistory => "INSERT INTO history (h_c_d_id, h_c_w_id, h_c_id, h_d_id, h_w_id, h_date, h_amount, h_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)".to_owned(),
        OrderStatusCountCustomersByLastName => "SELECT count(c_id) namecnt FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ?".to_owned(),
        OrderStatusSelectCustomerByLastName => "SELECT c_balance, c_first, c_middle, c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ? ORDER BY c_first".to_owned(),
        OrderStatusSelectCustomerById => "SELECT c_balance, c_first, c_middle, c_last FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?".to_owned(),
        OrderStatusSelectLatestOrder => "SELECT o_id, o_carrier_id, o_entry_d FROM orders WHERE o_w_id = ? AND o_d_id = ? AND o_c_id = ? ORDER BY o_id DESC LIMIT 1".to_owned(),
        OrderStatusSelectOrderLines => "SELECT ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_delivery_d FROM order_line WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?".to_owned(),
        DeliverySelectNewOrderForUpdate => "SELECT no_o_id FROM new_order WHERE no_w_id = ? AND no_d_id = ? ORDER BY no_o_id ASC LIMIT 1 FOR UPDATE".to_owned(),
        DeliveryDeleteNewOrders => delivery_sql("DELETE FROM new_order WHERE (no_w_id, no_d_id, no_o_id) IN (", ")"),
        DeliveryUpdateOrders => delivery_sql("UPDATE orders SET o_carrier_id = ? WHERE (o_w_id, o_d_id, o_id) IN (", ")"),
        DeliverySelectOrders => delivery_sql("SELECT o_d_id, o_c_id FROM orders WHERE (o_w_id, o_d_id, o_id) IN (", ")"),
        DeliveryUpdateOrderLines => delivery_sql("UPDATE order_line SET ol_delivery_d = ? WHERE (ol_w_id, ol_d_id, ol_o_id) IN (", ")"),
        DeliverySumOrderLineAmounts => delivery_sql("SELECT ol_d_id, SUM(ol_amount) FROM order_line WHERE (ol_w_id, ol_d_id, ol_o_id) IN (", ") GROUP BY ol_d_id"),
        DeliveryUpdateCustomer => "UPDATE customer SET c_balance = c_balance + ?, c_delivery_cnt = c_delivery_cnt + 1 WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?".to_owned(),
        StockLevelSelectDistrict => "SELECT d_next_o_id FROM district WHERE d_w_id = ? AND d_id = ?".to_owned(),
        StockLevelCountLowStock => "SELECT /*+ TIDB_INLJ(order_line,stock) */ COUNT(DISTINCT (s_i_id)) stock_count FROM order_line, stock WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id < ? AND ol_o_id >= ? - 20 AND s_w_id = ? AND s_i_id = ol_i_id AND s_quantity < ?".to_owned(),
    }
}

fn new_order_select_items_sql(count: u8) -> String {
    format!(
        "SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id IN ({})",
        repeat_group("?", usize::from(count))
    )
}

fn new_order_select_stock_sql(count: u8) -> String {
    format!(
        "SELECT s_i_id, s_quantity, s_data, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10 FROM stock WHERE (s_w_id, s_i_id) IN ({}) FOR UPDATE",
        repeat_group("(?,?)", usize::from(count))
    )
}

fn new_order_insert_order_lines_sql(count: u8) -> String {
    format!(
        "INSERT INTO order_line (ol_o_id, ol_d_id, ol_w_id, ol_number, ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_dist_info) VALUES {}",
        repeat_group("(?,?,?,?,?,?,?,?,?)", usize::from(count))
    )
}

fn delivery_sql(prefix: &str, suffix: &str) -> String {
    format!("{prefix}{}{suffix}", repeat_group("(?,?,?)", 10))
}

fn repeat_group(group: &str, count: usize) -> String {
    std::iter::repeat_n(group, count)
        .collect::<Vec<_>>()
        .join(",")
}

fn unsupported() -> Error {
    Error::Unsupported {
        class: ErrorClass::UnsupportedStatement,
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, sync::Arc};
    #[cfg(not(debug_assertions))]
    use std::{
        hint::black_box,
        sync::Barrier,
        thread,
        time::{Duration, Instant},
    };

    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::embedded_sql::{
        catalog::snapshot::CatalogSnapshot,
        config::{
            Config, MAX_PARAMETER_BYTES, MAX_SQL_BYTES, TPCC_MAX_CONNECTIONS, TPCC_MAX_PARAMETERS,
            TPCC_MAX_PREPARED_STATEMENTS,
        },
        plan::{PhysicalPlan, PreparedTemplate, prepare},
        tpcc::{
            run::inventory::{NewOrderLineCount, TPCC_RUN_TEMPLATE_COUNT},
            schema::{TPCC_TABLES, TableSchema},
        },
    };

    fn run_config() -> Config {
        let mut config = Config {
            enabled: true,
            region_id: 1,
            allow_empty_password: true,
            ..Config::default()
        };
        config.max_connections = TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = ReadableSize(MAX_SQL_BYTES);
        config.max_parameters = TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = ReadableSize(MAX_PARAMETER_BYTES);
        config.tpcc.enabled = true;
        config.validate().unwrap();
        config
    }

    fn catalog() -> Arc<CatalogSnapshot> {
        let schemas = TPCC_TABLES.iter().collect::<Vec<&'static TableSchema>>();
        CatalogSnapshot::for_test_with_sequential_table_versions(&schemas)
    }

    fn prepare_bound(
        id: TpccRunStatementId,
        catalog: &Arc<CatalogSnapshot>,
        config: &Config,
    ) -> PreparedTemplate {
        let sql = canonical_sql(id);
        let mut template = prepare(&sql, config).unwrap();
        template.bind_catalog(Arc::clone(catalog)).unwrap();
        template
    }

    #[cfg(not(debug_assertions))]
    fn percentile_99(samples: &mut [Duration]) -> Duration {
        samples.sort_unstable();
        samples[(samples.len() * 99).div_ceil(100) - 1]
    }

    fn match_sql(sql: &str) -> Result<Option<TpccRunStatementId>> {
        let (statement, comments) = parse_one(sql).ok_or(Error::RuntimeInvariant)?;
        match_statement(&statement, comments)
    }

    fn assert_unsupported(sql: &str) {
        let error = match_sql(sql).unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        assert!(!format!("{error:?}").contains(sql));
    }

    #[test]
    fn all_sixty_three_pinned_templates_match_one_exact_id() {
        let templates = canonical_statements().unwrap();
        assert_eq!(templates.len(), 63);
        assert_eq!(
            templates
                .iter()
                .map(|template| (&template.statement, template.comments.stock_level_hint))
                .collect::<BTreeSet<_>>()
                .len(),
            63
        );

        for id in TpccRunStatementId::concrete_ids() {
            let sql = canonical_sql(id);
            assert_eq!(match_sql(&sql).unwrap(), Some(id), "{}", id.label());
        }
    }

    #[test]
    fn complete_prepare_set_retains_one_catalog_arc_per_plan_and_no_sql_payload() {
        let config = run_config();
        let catalog = catalog();
        let initial_catalog_references = Arc::strong_count(&catalog);
        let templates = TpccRunStatementId::concrete_ids()
            .map(|id| {
                let sql = canonical_sql(id);
                let template = prepare_bound(id, &catalog, &config);
                assert_eq!(template.statement_bytes, sql.len());
                assert!(template.catalog_snapshot().is_none());
                assert_eq!(
                    Arc::strong_count(template.shared_result_columns().unwrap()),
                    1
                );
                let PhysicalPlan::TpccRun(plan) = &template.plan else {
                    panic!("run template must retain one closed local plan");
                };
                assert_eq!(plan.id(), id);
                assert!(Arc::ptr_eq(plan.catalog(), &catalog));
                for fragment in ["SELECT ", "INSERT ", "UPDATE ", "DELETE "] {
                    assert!(!format!("{template:?}").contains(fragment));
                }
                template
            })
            .collect::<Vec<_>>();

        assert_eq!(templates.len(), TPCC_RUN_TEMPLATE_COUNT);
        assert_eq!(
            Arc::strong_count(&catalog),
            initial_catalog_references + TPCC_RUN_TEMPLATE_COUNT
        );
        drop(templates);
        assert_eq!(Arc::strong_count(&catalog), initial_catalog_references);
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn maximum_run_template_parse_bind_plan_p99_is_bounded_at_exactly_sixteen_callers() {
        const CALLERS: usize = 16;
        const WARMUP_PER_CALLER: usize = 32;
        const SAMPLES_PER_CALLER: usize = 128;
        const MAXIMUM_P99: Duration = Duration::from_millis(1);

        let config = Arc::new(run_config());
        let catalog = catalog();
        let barrier = Arc::new(Barrier::new(CALLERS + 1));
        let mut callers = Vec::with_capacity(CALLERS);
        for _ in 0..CALLERS {
            let barrier = Arc::clone(&barrier);
            let catalog = Arc::clone(&catalog);
            let config = Arc::clone(&config);
            callers.push(thread::spawn(move || {
                barrier.wait();
                for _ in 0..WARMUP_PER_CALLER {
                    black_box(prepare_bound(
                        TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MAX),
                        &catalog,
                        &config,
                    ));
                }
                let mut samples = Vec::with_capacity(SAMPLES_PER_CALLER);
                for _ in 0..SAMPLES_PER_CALLER {
                    let started = Instant::now();
                    black_box(prepare_bound(
                        TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MAX),
                        &catalog,
                        &config,
                    ));
                    samples.push(started.elapsed());
                }
                samples
            }));
        }

        barrier.wait();
        let mut samples = Vec::with_capacity(CALLERS * SAMPLES_PER_CALLER);
        for caller in callers {
            samples.extend(caller.join().unwrap());
        }
        let p99 = percentile_99(&mut samples);
        println!(
            "TPCC maximum-template parse-bind-plan callers={} samples={} p99={p99:?}",
            CALLERS,
            samples.len()
        );
        assert!(
            p99 <= MAXIMUM_P99,
            "maximum-template parse-bind-plan P99 {:?} exceeds {:?}",
            p99,
            MAXIMUM_P99
        );
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn complete_sixty_three_prepare_set_p99_is_bounded_at_exactly_sixteen_callers() {
        const CALLERS: usize = 16;
        const WARMUP_SETS_PER_CALLER: usize = 2;
        const SAMPLES_PER_CALLER: usize = 16;
        const MAXIMUM_P99: Duration = Duration::from_millis(100);

        let config = Arc::new(run_config());
        let catalog = catalog();
        let barrier = Arc::new(Barrier::new(CALLERS + 1));
        let mut callers = Vec::with_capacity(CALLERS);
        for _ in 0..CALLERS {
            let barrier = Arc::clone(&barrier);
            let catalog = Arc::clone(&catalog);
            let config = Arc::clone(&config);
            callers.push(thread::spawn(move || {
                let prepare_set = || {
                    TpccRunStatementId::concrete_ids()
                        .map(|id| prepare_bound(id, &catalog, &config))
                        .collect::<Vec<_>>()
                };
                barrier.wait();
                for _ in 0..WARMUP_SETS_PER_CALLER {
                    black_box(prepare_set());
                }
                let mut samples = Vec::with_capacity(SAMPLES_PER_CALLER);
                for _ in 0..SAMPLES_PER_CALLER {
                    let started = Instant::now();
                    let templates = black_box(prepare_set());
                    assert_eq!(templates.len(), TPCC_RUN_TEMPLATE_COUNT);
                    samples.push(started.elapsed());
                }
                samples
            }));
        }

        barrier.wait();
        let mut samples = Vec::with_capacity(CALLERS * SAMPLES_PER_CALLER);
        for caller in callers {
            samples.extend(caller.join().unwrap());
        }
        let p99 = percentile_99(&mut samples);
        println!(
            "TPCC complete-prepare-set callers={} templates={} samples={} p99={p99:?}",
            CALLERS,
            TPCC_RUN_TEMPLATE_COUNT,
            samples.len()
        );
        assert!(
            p99 <= MAXIMUM_P99,
            "complete 63-template prepare-set P99 {:?} exceeds {:?}",
            p99,
            MAXIMUM_P99
        );
    }

    #[test]
    fn identifier_case_and_backticks_normalize_without_changing_literals() {
        let sql = "select `C_DISCOUNT`, `c_last`, `c_credit`, `w_tax` from `CUSTOMER`, `warehouse` where `w_id` = ? and `c_w_id` = `w_id` and `c_d_id` = ? and `c_id` = ?";
        assert_eq!(
            match_sql(sql).unwrap(),
            Some(TpccRunStatementId::NewOrderSelectCustomerWarehouse)
        );
    }

    #[test]
    fn invalid_dynamic_arities_four_and_sixteen_are_rejected() {
        for sql in [
            new_order_select_items_sql(4),
            new_order_select_items_sql(16),
            new_order_select_stock_sql(4),
            new_order_select_stock_sql(16),
            new_order_insert_order_lines_sql(4),
            new_order_insert_order_lines_sql(16),
        ] {
            assert_unsupported(&sql);
        }
    }

    #[test]
    fn every_family_rejects_a_single_dimension_near_miss() {
        for id in TpccRunStatementId::family_ids() {
            let sql = canonical_sql(*id);
            let table = id.descriptor().dependencies[0].table.name();
            let replacement = if table == "warehouse" {
                "district"
            } else {
                "warehouse"
            };
            let near_miss = sql.replacen(table, replacement, 1);
            assert_ne!(near_miss, sql, "{}", id.label());
            assert_unsupported(&near_miss);
        }
    }

    #[test]
    fn semantic_shape_near_misses_are_rejected() {
        let no_01 = canonical_sql(TpccRunStatementId::NewOrderSelectCustomerWarehouse);
        let no_02 = canonical_sql(TpccRunStatementId::NewOrderSelectDistrictForUpdate);
        let no_03 = canonical_sql(TpccRunStatementId::NewOrderUpdateDistrict);
        let no_04 = canonical_sql(TpccRunStatementId::NewOrderInsertOrder);
        let no_07 = canonical_sql(TpccRunStatementId::NewOrderSelectStock(
            NewOrderLineCount::MIN,
        ));
        let os_01 = canonical_sql(TpccRunStatementId::OrderStatusCountCustomersByLastName);
        let os_04 = canonical_sql(TpccRunStatementId::OrderStatusSelectLatestOrder);
        let de_06 = canonical_sql(TpccRunStatementId::DeliverySumOrderLineAmounts);

        let near_misses = [
            no_01.replace("c_credit", "c_data"),
            no_01.replace("c_d_id = ?", "c_d_id <> ?"),
            no_02.replace(" FOR UPDATE", ""),
            no_03.replace("? + 1", "? + 2"),
            no_04.replace(", o_all_local", ""),
            no_07.replacen("(?,?)", "(?,?,?)", 1),
            os_01.replace("count(c_id)", "sum(c_id)"),
            os_04.replace("DESC", "ASC"),
            os_04.replace("LIMIT 1", "LIMIT 2"),
            de_06.replace("SUM(ol_amount)", "COUNT(ol_amount)"),
            de_06.replace("GROUP BY ol_d_id", "GROUP BY ol_w_id"),
        ];
        for sql in near_misses {
            assert_unsupported(&sql);
        }
    }

    #[test]
    fn stock_level_requires_the_exact_single_hint() {
        let sql = canonical_sql(TpccRunStatementId::StockLevelCountLowStock);
        assert_eq!(
            match_sql(&sql).unwrap(),
            Some(TpccRunStatementId::StockLevelCountLowStock)
        );
        assert_unsupported(&sql.replace("/*+ TIDB_INLJ(order_line,stock) */ ", ""));
        assert_unsupported(&sql.replace("order_line,stock", "stock,order_line"));
        assert_unsupported(&sql.replace(
            "/*+ TIDB_INLJ(order_line,stock) */",
            "/*+ TIDB_INLJ(order_line,stock) */ /*+ TIDB_INLJ(order_line,stock) */",
        ));
    }

    #[test]
    fn comments_on_other_run_statements_are_rejected() {
        let sql = canonical_sql(TpccRunStatementId::PaymentSelectWarehouse);
        assert_unsupported(&sql.replacen("SELECT", "SELECT /* fixed-comment */", 1));
    }

    #[test]
    fn negative_dimension_matrix_rejects_each_structural_axis() {
        let no_01 = canonical_sql(TpccRunStatementId::NewOrderSelectCustomerWarehouse);
        let no_03 = canonical_sql(TpccRunStatementId::NewOrderUpdateDistrict);
        let os_04 = canonical_sql(TpccRunStatementId::OrderStatusSelectLatestOrder);
        let de_06 = canonical_sql(TpccRunStatementId::DeliverySumOrderLineAmounts);
        let stock_level = canonical_sql(TpccRunStatementId::StockLevelCountLowStock);
        let cases = [
            ("identity", no_01.replacen("customer", "item", 1)),
            ("shape", no_01.replace("c_credit, ", "")),
            ("expression", no_03.replace("? + 1", "? + 2")),
            ("order", os_04.replace("DESC", "ASC")),
            (
                "grouping",
                de_06.replace("GROUP BY ol_d_id", "GROUP BY ol_w_id"),
            ),
            (
                "hint",
                stock_level.replace("/*+ TIDB_INLJ(order_line,stock) */ ", ""),
            ),
        ];

        assert_eq!(
            cases
                .iter()
                .map(|(dimension, _)| *dimension)
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([
                "expression",
                "grouping",
                "hint",
                "identity",
                "order",
                "shape"
            ])
        );
        for (_, sql) in cases {
            assert_unsupported(&sql);
        }
    }

    #[test]
    fn non_tpcc_statements_are_not_claimed() {
        assert_eq!(match_sql("SELECT v FROM u5_kv WHERE k = ?").unwrap(), None);
        assert_eq!(
            match_sql("UPDATE u5_kv SET v = ? WHERE k = ?").unwrap(),
            None
        );
    }
}
