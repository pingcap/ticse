// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use anyhow::Result;

/// Represent a Full Text Query. It is the parsed form of a query from the user.
#[derive(Clone)]
pub struct Query(Arc<QueryCore>);

struct QueryCore {
    tantivy_query: Box<dyn tantivy::query::Query + 'static>,
    info: tipb::FtsQueryInfo,
}

impl Query {
    pub fn new(info: tipb::FtsQueryInfo) -> Result<Self> {
        use tantivy::query::*;

        match info.get_query_type() {
            tipb::FtsQueryType::FtsQueryTypeWithScore | tipb::FtsQueryType::FtsQueryTypeNoScore => {
                // Pass
            }
            _ => {
                return Err(anyhow::anyhow!(
                    "unsupported query type {:?}",
                    info.get_query_type()
                ));
            }
        }

        let mut tokenizer = crate::TOKENIZERS
            .get(info.get_query_tokenizer())
            .ok_or_else(|| {
                anyhow::anyhow!("unsupported tokenizer {}", info.get_query_tokenizer())
            })?;

        let mut subqueries = vec![];
        {
            let mut token_stream = tokenizer.token_stream(info.get_query_text());
            token_stream.process(&mut |token| {
                let term = tantivy::Term::from_field_text(crate::FIELD_BODY, &token.text);
                let term_query =
                    TermQuery::new(term, tantivy::schema::IndexRecordOption::WithFreqs);
                let boxed: Box<dyn Query + 'static> = Box::new(term_query);
                subqueries.push((Occur::Should, boxed));
            });
        }
        let tantivy_query = BooleanQuery::new(subqueries);

        Ok(Query(Arc::new(QueryCore {
            tantivy_query: Box::new(tantivy_query),
            info,
        })))
    }

    pub fn info(&self) -> &tipb::FtsQueryInfo {
        &self.0.info
    }

    pub fn tantivy_query(&self) -> &(dyn tantivy::query::Query + 'static) {
        &self.0.tantivy_query
    }
}

impl std::convert::TryFrom<tipb::FtsQueryInfo> for Query {
    type Error = anyhow::Error;

    fn try_from(info: tipb::FtsQueryInfo) -> Result<Self> {
        Self::new(info)
    }
}

pub mod test_util {

    use super::Query;

    pub const DEFAULT_FTS_TOP_K: u32 = 10;
    pub const DEFAULT_FTS_COLUMN_ID: i64 = 130;
    pub const DEFAULT_FTS_INDEX_ID: i64 = 42;
    pub const DEFAULT_FTS_TOKENIZER: &str = "STANDARD_V1";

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
