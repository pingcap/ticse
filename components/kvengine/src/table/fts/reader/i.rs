// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::{bail, Result};
use clara_fts::Query;
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp};

use crate::table::schema_file::Schema;

/// Column id reserved for the virtual score column appended when
/// `FtsQueryTypeWithScore` is requested. The column is expected to be the
/// last entry in the output schema with type `Float` and `NOT NULL`.
pub const VIRTUAL_SCORE_COLUMN_ID: i64 = -2050;

/// Wraps a `tipb::FtsQueryInfo` into a `clara_fts::Query`, performing basic
/// validation on query type, index id and the first column definition so that
/// later FTS code can assume these invariants hold.
pub fn wrap_fts_pb(info: tipb::FtsQueryInfo) -> Result<Query> {
    match info.get_query_type() {
        tipb::FtsQueryType::FtsQueryTypeWithScore | tipb::FtsQueryType::FtsQueryTypeNoScore => {
            // Pass
        }
        _ => {
            bail!(
                "unsupported fts_query.query_type {:?}",
                info.get_query_type()
            );
        }
    }
    if info.get_columns().is_empty() {
        bail!("unexpected empty fts_query_info.columns");
    }
    if !info.has_index_id() {
        bail!("missing fts_query.index_id");
    }
    let fts_col = &info.get_columns()[0];
    if !fts_col.has_column_id() {
        bail!("missing fts_query.column.column_id");
    }
    if !fts_col.as_accessor().is_string_like() {
        bail!(
            "fts_query.column.tp must be string, but got {}",
            fts_col.get_tp()
        );
    }
    Query::new(info)
}

/// Ensures the provided logical `Schema` matches requirements implied by the
/// FTS query:
/// - For `FtsQueryTypeNoScore`, the schema must NOT contain the virtual score
///   column.
/// - For `FtsQueryTypeWithScore`, the last column must be the virtual score
///   column with type `Float` and `NOT NULL`.
pub fn validate_schema(schema: &Schema, query: &Query) -> Result<()> {
    #[cfg(debug_assertions)]
    if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeNoScore {
        // FtsQueryTypeNoScore should not contain score column in schema
        if schema
            .columns
            .iter()
            .any(|c| c.get_column_id() == VIRTUAL_SCORE_COLUMN_ID)
        {
            bail!(
                "unexpected score col (id={}) at pos {} for FtsQueryTypeNoScore",
                VIRTUAL_SCORE_COLUMN_ID,
                schema
                    .columns
                    .iter()
                    .position(|c| c.get_column_id() == VIRTUAL_SCORE_COLUMN_ID)
                    .unwrap()
            );
        }
    }

    if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
        // FtsQueryTypeWithScore should contain score column in schema
        if schema.columns.is_empty() {
            bail!("unexpected empty schema for FtsQueryTypeWithScore");
        }
        let last_col = schema.columns.last().unwrap();

        if last_col.get_column_id() != VIRTUAL_SCORE_COLUMN_ID {
            bail!(
                "unexpected schema last column id {}, expected {} for FtsQueryTypeWithScore",
                last_col.get_column_id(),
                VIRTUAL_SCORE_COLUMN_ID
            );
        }
        if last_col.get_tp() != FieldTypeTp::Float as i32 {
            bail!(
                "unexpected schema last column type {}, expected Float for score column",
                last_col.get_tp()
            );
        }
        if !last_col.flag().contains(FieldTypeFlag::NOT_NULL) {
            bail!("unexpected schema last column NOT NULL flag missing for score column");
        }
    }

    Ok(())
}
