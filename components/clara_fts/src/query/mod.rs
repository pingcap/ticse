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

    pub fn tantivy_query(&self) -> &Box<dyn tantivy::query::Query + 'static> {
        &self.0.tantivy_query
    }

    /// Creates a new query for searching without scoring.
    #[cfg(test)]
    pub fn new_no_score(query_text: &str, tokenizer: &str) -> Result<Self> {
        let mut info = tipb::FtsQueryInfo::new();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.set_query_text(query_text.to_string());
        info.set_query_tokenizer(tokenizer.to_string());
        Self::new(info)
    }

    /// Creates a new query for searching with scoring.
    #[cfg(test)]
    pub fn new_with_score(query_text: &str, tokenizer: &str) -> Result<Self> {
        let mut info = tipb::FtsQueryInfo::new();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);
        info.set_query_text(query_text.to_string());
        info.set_query_tokenizer(tokenizer.to_string());
        Self::new(info)
    }
}

impl std::convert::TryFrom<tipb::FtsQueryInfo> for Query {
    type Error = anyhow::Error;

    fn try_from(info: tipb::FtsQueryInfo) -> Result<Self> {
        Self::new(info)
    }
}
