// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use anyhow::{Result, anyhow};
use tantivy::{
    TantivyError, Term,
    query::{
        Bm25StatisticsProvider, DocumentEvaluation, PreparedSingleDocument, SingleDocument,
        SingleDocumentEvaluationContext, SingleDocumentEvaluator, SingleDocumentPreparer,
    },
    schema::{Document, Field},
};

/// Evaluates a parsed FTS query against external documents without an index.
///
/// Documents are prepared with Tantivy's indexing pipeline and are then
/// evaluated by the query's single-document evaluator. This keeps brute-force
/// matching, field norms, positions, and BM25 scoring aligned with indexed
/// search.
pub struct BruteScoredSearcher {
    query: crate::Query,
    evaluator_state: Option<EvaluatorState>,
    batch: DocumentBatch,
}

struct EvaluatorState {
    preparer: SingleDocumentPreparer,
    /// Cached for unscored queries and queries with prepared shard statistics.
    evaluator: Option<Box<dyn SingleDocumentEvaluator>>,
}

struct DocumentBatch {
    /// Prepared documents aligned with input rows. `None` is a placeholder for
    /// a row that must not be evaluated.
    documents: Vec<Option<PreparedSingleDocument>>,
    /// Total tokens per BM25 field, accumulated across the current batch.
    total_tokens_by_field: HashMap<Field, u64>,
    /// Document frequency per query term index, accumulated across the current
    /// batch.
    doc_freqs_by_term_idx: Vec<u64>,
}

/// BM25 corpus statistics derived from the current batch during brute-force
/// search.
///
/// Indexed search reads document frequencies and token totals from the index.
/// Without an index, [`BruteScoredSearcher::search`] builds these statistics
/// from documents collected via [`BruteScoredSearcher::add_document`] so BM25
/// scores stay aligned with indexed search over the same document set.
///
/// Used when the query has no prepared shard-level BM25 statistics
/// ([`crate::Query::prepared_bm25`]).
struct BatchBm25Statistics<'a> {
    terms: &'a [Term],
    /// Number of input row slots in the batch, including `None` placeholders.
    ///
    /// This matches Tantivy's `max_doc` semantics. Token totals and document
    /// frequencies still come only from prepared documents.
    total_docs: u64,
    total_tokens_by_field: &'a HashMap<Field, u64>,
    doc_freqs_by_term_idx: &'a [u64],
}

impl Bm25StatisticsProvider for BatchBm25Statistics<'_> {
    fn total_num_tokens(&self, field: Field) -> tantivy::Result<u64> {
        self.total_tokens_by_field
            .get(&field)
            .copied()
            .map(|total_tokens| {
                if total_tokens == 0 {
                    self.total_docs.max(1)
                } else {
                    total_tokens
                }
            })
            .ok_or_else(|| {
                TantivyError::InvalidArgument(format!(
                    "BM25 token statistics are not available for field {field:?}"
                ))
            })
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(self.total_docs.max(1))
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        match self.terms.binary_search(term) {
            Ok(term_idx) => Ok(self.doc_freqs_by_term_idx[term_idx].min(self.total_docs.max(1))),
            // Every term requested by Tantivy must have a statistics slot, even
            // when it is absent from the corpus and its document frequency is
            // zero. A missing slot therefore indicates incomplete query metadata.
            Err(_) => Err(TantivyError::InvalidArgument(format!(
                "BM25 document frequency is not available for term {term:?}"
            ))),
        }
    }
}

impl BruteScoredSearcher {
    /// Creates a lazy brute-force evaluator.
    ///
    /// Query compilation is deferred until a real document is prepared. This
    /// lets indexed-only reads use query types that Tantivy cannot evaluate
    /// without an index, while still returning an explicit error if fallback is
    /// actually required.
    pub fn new(query: &crate::Query) -> Result<Self> {
        match query.info().get_query_type() {
            tipb::FtsQueryType::FtsQueryTypeNoScore | tipb::FtsQueryType::FtsQueryTypeWithScore => {
            }
            query_type => return Err(anyhow!("unsupported FTS query type {query_type:?}")),
        }
        if query.uses_match_expr() && !query.is_match_expr_resolved() {
            return Err(anyhow!(
                "match_expr query must be resolved with an index layout before brute-force evaluation"
            ));
        }
        Ok(Self {
            query: query.clone(),
            evaluator_state: None,
            batch: DocumentBatch {
                documents: Vec::new(),
                total_tokens_by_field: query
                    .bm25_fields()
                    .iter()
                    .copied()
                    .map(|field| (field, 0))
                    .collect(),
                doc_freqs_by_term_idx: vec![0; query.bm25_terms().len()],
            },
        })
    }

    fn compile_evaluator(
        &self,
        statistics: Option<&dyn Bm25StatisticsProvider>,
    ) -> Result<Box<dyn SingleDocumentEvaluator>> {
        let schema = self.query.evaluation_schema()?;
        let context = match self.query.info().get_query_type() {
            tipb::FtsQueryType::FtsQueryTypeWithScore => {
                let statistics = statistics
                    .ok_or_else(|| anyhow!("single-document scoring requires BM25 statistics"))?;
                SingleDocumentEvaluationContext::with_scoring(schema, statistics)
            }
            tipb::FtsQueryType::FtsQueryTypeNoScore => {
                SingleDocumentEvaluationContext::without_scoring(schema)
            }
            query_type => return Err(anyhow!("unsupported FTS query type {query_type:?}")),
        };
        self.query
            .tantivy_query()?
            .single_document_evaluator(context)
            .map_err(map_evaluator_error)
    }

    fn initialize(&mut self) -> Result<()> {
        if self.evaluator_state.is_some() {
            return Ok(());
        }

        let query_type = self.query.info().get_query_type();
        let prepared_statistics = self
            .query
            .prepared_bm25()
            .map(|_| &self.query as &dyn Bm25StatisticsProvider);
        let evaluator = match query_type {
            tipb::FtsQueryType::FtsQueryTypeNoScore => Some(self.compile_evaluator(None)?),
            tipb::FtsQueryType::FtsQueryTypeWithScore => {
                if let Some(statistics) = prepared_statistics {
                    Some(self.compile_evaluator(Some(statistics))?)
                } else {
                    None
                }
            }
            _ => unreachable!("query type is validated in new"),
        };
        let required_fields = self
            .query
            .document_fields()?
            .iter()
            .map(|field| field.field())
            .collect::<Vec<_>>();
        let preparer = SingleDocumentPreparer::for_fields(
            self.query.evaluation_schema()?,
            self.query.document_tokenizers()?,
            &required_fields,
        )
        .map_err(map_evaluator_error)?;
        self.evaluator_state = Some(EvaluatorState {
            preparer,
            evaluator,
        });
        Ok(())
    }

    fn prepare_document<D: Document>(&mut self, document: &D) -> Result<PreparedSingleDocument> {
        self.initialize()?;
        self.evaluator_state
            .as_mut()
            .unwrap()
            .preparer
            .prepare(document)
            .map_err(map_evaluator_error)
    }

    /// Prepares and evaluates one document.
    ///
    /// Scored single-document evaluation requires prepared shard statistics.
    /// Call [`Self::add_document`] followed by [`Self::search`] to use
    /// batch-local statistics instead.
    pub fn evaluate_document<D: Document>(&mut self, document: &D) -> Result<DocumentEvaluation> {
        let prepared_document = self.prepare_document(document)?;
        if self.query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore
            && self.query.prepared_bm25().is_none()
        {
            return Err(anyhow!(
                "single-document scoring requires prepared BM25 statistics; use batch search otherwise"
            ));
        }
        if self.evaluator_state.as_ref().unwrap().evaluator.is_none() {
            let evaluator = self.compile_evaluator(Some(&self.query))?;
            self.evaluator_state.as_mut().unwrap().evaluator = Some(evaluator);
        }
        self.evaluator_state
            .as_mut()
            .unwrap()
            .evaluator
            .as_mut()
            .unwrap()
            .evaluate(&prepared_document)
            .map_err(map_evaluator_error)
    }

    /// Collects one document for subsequent batch evaluation.
    pub fn add_document<D: Document>(&mut self, document: &D) -> Result<()> {
        let prepared_document = self.prepare_document(document)?;

        for &field in self.query.bm25_fields() {
            let field_tokens = prepared_document.total_num_tokens(field);
            let total_tokens = self
                .batch
                .total_tokens_by_field
                .get_mut(&field)
                .ok_or_else(|| anyhow!("missing BM25 token total for field {field:?}"))?;
            *total_tokens = total_tokens
                .checked_add(field_tokens)
                .ok_or_else(|| anyhow!("total document token count exceeds u64::MAX"))?;
        }
        for (term_idx, term) in self.query.bm25_terms().iter().enumerate() {
            if prepared_document.term_info(term).is_some() {
                self.batch.doc_freqs_by_term_idx[term_idx] = self.batch.doc_freqs_by_term_idx
                    [term_idx]
                    .checked_add(1)
                    .ok_or_else(|| anyhow!("term document frequency exceeds u64::MAX"))?;
            }
        }
        self.batch.documents.push(Some(prepared_document));
        Ok(())
    }

    /// Adds a placeholder that preserves row-to-document id alignment without
    /// evaluating the row.
    pub fn add_null(&mut self) {
        self.batch.documents.push(None);
    }

    #[inline]
    /// Returns the number of input row slots, including placeholders added by
    /// [`Self::add_null`].
    ///
    /// Batch-local BM25 uses this value as its Tantivy-compatible `max_doc`.
    pub fn total_num_docs(&self) -> usize {
        self.batch.documents.len()
    }

    pub fn reserve(&mut self, additional: usize) {
        self.batch.documents.reserve(additional);
    }

    /// Clears the current document batch while retaining reusable query state.
    ///
    /// The document preparer and any cached evaluator remain valid because the
    /// query is immutable. Scored evaluators that depend on batch-local BM25
    /// statistics are constructed per [`Self::search`] and are never cached.
    pub fn clear(&mut self) {
        self.batch.documents.clear();
        self.batch
            .total_tokens_by_field
            .values_mut()
            .for_each(|v| *v = 0);
        self.batch.doc_freqs_by_term_idx.fill(0);
    }

    /// Evaluates the collected batch and appends matches ordered by document
    /// id.
    pub fn search(&mut self, results: &mut Vec<super::ScoredResult>) -> Result<()> {
        results.clear();
        if self.batch.documents.iter().all(Option::is_none) {
            return Ok(());
        }
        self.initialize()?;

        let use_cached_evaluator = self.query.info().get_query_type()
            == tipb::FtsQueryType::FtsQueryTypeNoScore
            || self.query.prepared_bm25().is_some();
        let mut evaluator = if use_cached_evaluator {
            if self.evaluator_state.as_ref().unwrap().evaluator.is_none() {
                let evaluator = self.compile_evaluator(Some(&self.query))?;
                self.evaluator_state.as_mut().unwrap().evaluator = Some(evaluator);
            }
            self.evaluator_state
                .as_mut()
                .unwrap()
                .evaluator
                .take()
                .unwrap()
        } else {
            // Score with batch-local BM25 statistics when shard stats are unavailable.
            let statistics = BatchBm25Statistics {
                terms: self.query.bm25_terms(),
                total_docs: self.total_num_docs() as u64,
                total_tokens_by_field: &self.batch.total_tokens_by_field,
                doc_freqs_by_term_idx: &self.batch.doc_freqs_by_term_idx,
            };
            self.compile_evaluator(Some(&statistics))?
        };

        results.reserve(self.total_num_docs());
        let evaluation_result = (|| {
            for (doc_id, document) in self.batch.documents.iter().enumerate() {
                let Some(document) = document else {
                    continue;
                };
                if let DocumentEvaluation::Match(score) =
                    evaluator.evaluate(document).map_err(map_evaluator_error)?
                {
                    results.push(super::ScoredResult {
                        doc_id: doc_id as u32,
                        score,
                    });
                }
            }
            Ok(())
        })();
        if use_cached_evaluator {
            self.evaluator_state.as_mut().unwrap().evaluator = Some(evaluator);
        }
        evaluation_result
    }
}

fn map_evaluator_error(error: TantivyError) -> anyhow::Error {
    match error {
        TantivyError::UnsupportedQueryForSingleDocumentEvaluation(query_path) => {
            anyhow!("brute-force FTS fallback does not support this query: {query_path}")
        }
        other => other.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::test_util::{PlainFtsQueryInfo, make_scored_query, make_unscored_query};

    fn text_document(query: &crate::Query, text: &str) -> tantivy::TantivyDocument {
        let mut document = tantivy::TantivyDocument::new();
        document.add_text(
            query.document_fields().expect("resolved query")[0].field(),
            text,
        );
        document
    }

    #[test]
    fn batch_bm25_doc_freq_distinguishes_absent_term_from_missing_metadata() -> Result<()> {
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            ..Default::default()
        });
        let total_tokens_by_field = HashMap::from([(query.field(), 0)]);
        let doc_freqs_by_term_idx = [0];
        let statistics = BatchBm25Statistics {
            terms: query.bm25_terms(),
            total_docs: 1,
            total_tokens_by_field: &total_tokens_by_field,
            doc_freqs_by_term_idx: &doc_freqs_by_term_idx,
        };

        assert_eq!(
            Bm25StatisticsProvider::doc_freq(&statistics, &query.bm25_terms()[0])?,
            0
        );
        let uncollected_term = Term::from_field_text(query.field(), "search");
        assert!(
            Bm25StatisticsProvider::doc_freq(&statistics, &uncollected_term)
                .unwrap_err()
                .to_string()
                .contains("BM25 document frequency is not available")
        );
        Ok(())
    }

    #[test]
    fn unscored_batch_matches_indexed_search() -> Result<()> {
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "popular".to_string(),
            ..Default::default()
        });
        let mut brute = BruteScoredSearcher::new(&query)?;
        brute.add_document(&text_document(
            &query,
            "Being too popular can be such a hassle",
        ))?;
        brute.add_document(&text_document(&query, "unrelated"))?;

        let mut results = Vec::new();
        brute.search(&mut results)?;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].doc_id, 0);
        // Keep brute-force results aligned with indexed no-score search, whose
        // public contract returns a constant score of 1.0.
        assert_eq!(results[0].score, 1.0);
        Ok(())
    }

    #[test]
    fn scored_batch_matches_indexed_search() -> Result<()> {
        let documents = ["machine learning machine", "machine", "unrelated"];
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "machine learning".to_string(),
            ..Default::default()
        });
        assert!(query.bm25_terms().is_sorted());
        let index = crate::index_for_test(&documents)?.finalize()?;
        let reader = crate::IndexReader::from_tantivy_index(index)?;
        let mut indexed_results = Vec::new();
        reader.search(&query, &mut indexed_results)?;

        let mut brute = BruteScoredSearcher::new(&query)?;
        for text in documents {
            brute.add_document(&text_document(&query, text))?;
        }
        let mut brute_results = Vec::new();
        brute.search(&mut brute_results)?;

        assert_eq!(indexed_results.len(), brute_results.len());
        for (indexed, brute) in indexed_results.iter().zip(&brute_results) {
            assert_eq!(indexed.doc_id, brute.doc_id);
            assert!((indexed.score - brute.score).abs() < 0.001);
        }
        Ok(())
    }

    #[test]
    fn prepared_single_document_score_matches_index() -> Result<()> {
        let documents = ["machine learning machine", "unrelated"];
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "machine".to_string(),
            ..Default::default()
        });
        let index = crate::index_for_test(&documents)?.finalize()?;
        let reader = crate::IndexReader::from_tantivy_index(index)?;
        let mut stats = crate::Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        assert!(query.prepare_bm25_once(stats)?);

        let mut indexed_results = Vec::new();
        reader.search(&query, &mut indexed_results)?;
        let mut brute = BruteScoredSearcher::new(&query)?;
        let evaluation = brute.evaluate_document(&text_document(&query, documents[0]))?;
        assert_eq!(
            evaluation,
            DocumentEvaluation::Match(indexed_results[0].score)
        );
        Ok(())
    }

    #[test]
    fn null_placeholder_preserves_document_id() -> Result<()> {
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            ..Default::default()
        });
        let mut brute = BruteScoredSearcher::new(&query)?;
        brute.add_null();
        brute.add_document(&text_document(&query, "rust"))?;

        let mut results = Vec::new();
        brute.search(&mut results)?;
        assert_eq!(results[0].doc_id, 1);
        Ok(())
    }

    fn assert_match_eq(text: &str, query_text: &str) -> Result<()> {
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: query_text.to_string(),
            ..Default::default()
        });
        let index = crate::index_for_test(&[text])?.finalize()?;
        let reader = crate::IndexReader::from_tantivy_index(index)?;
        let mut indexed_results = Vec::new();
        reader.search(&query, &mut indexed_results)?;

        let mut brute = BruteScoredSearcher::new(&query)?;
        brute.add_document(&text_document(&query, text))?;
        let mut brute_results = Vec::new();
        brute.search(&mut brute_results)?;
        assert_eq!(
            indexed_results.is_empty(),
            brute_results.is_empty(),
            "indexed and brute-force results differ for query {query_text:?} in {text:?}"
        );
        Ok(())
    }

    #[test]
    fn unscored_queries_match_indexed_search() -> Result<()> {
        let text = "Being too popular can be such a hassle";
        for query in [
            "popular",
            "people",
            "peoples",
            "can",
            "being",
            "beING",
            "CAN",
            "furina",
            "eing",
            "foo bar",
            "foo bar be",
            "ass",
            "ass a",
            "   ass    a   ",
            "elssah",
        ] {
            assert_match_eq(text, query)?;
        }
        Ok(())
    }

    const SCORE_SAMPLE_DOCS: &[&str] = &[
        "machine learning machine learning machine learning",
        "machine learning algorithms. Machine learning models. Machine learning optimization.",
        "Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning ends.",
        "Understanding machine learning: basics of learning from machines. Machine learning requires data.",
        "machine learning",
        "This 50-word document briefly mentions machine learning once. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. ",
        "Learning machine learning machine. Learning machine applications.",
        "Space Tourism: Risks and Opportunities - Private companies like SpaceX and Blue Origin are making suborbital flights accessible, but safety protocols remain a critical concern.",
        "Sustainable Fashion Trends - Eco-friendly materials like mushroom leather and recycled polyester are reshaping the fashion industry’s environmental impact.",
        "AI-powered tools are transforming medical imaging analysis. Deep learning algorithms now detect early-stage tumors with 95% accuracy.",
    ];

    fn assert_scores_eq(query_text: &str) -> Result<()> {
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: query_text.to_string(),
            ..Default::default()
        });
        let index = crate::index_for_test(SCORE_SAMPLE_DOCS)?.finalize()?;
        let reader = crate::IndexReader::from_tantivy_index(index)?;
        let mut indexed_results = Vec::new();
        reader.search(&query, &mut indexed_results)?;

        let mut brute = BruteScoredSearcher::new(&query)?;
        for text in SCORE_SAMPLE_DOCS {
            brute.add_document(&text_document(&query, text))?;
        }
        let mut brute_results = Vec::new();
        brute.search(&mut brute_results)?;

        assert_eq!(indexed_results.len(), brute_results.len());
        for (indexed, brute) in indexed_results.iter().zip(&brute_results) {
            assert_eq!(indexed.doc_id, brute.doc_id);
            assert!(
                (indexed.score - brute.score).abs() < 0.001,
                "score mismatch for query {query_text:?}: indexed={indexed:?}, brute={brute:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn scored_queries_match_indexed_search() -> Result<()> {
        for query in [
            "machine learn",
            "machine learning",
            "machine learning machine learning",
            "machine learning machine",
            "machine learning learning",
            "machine learning algorithms",
            "machine learning optimization",
            "machine learning is used in AI",
            "machine learning ends",
            "machine learning requires data",
            "learning machine",
            "learning machine applications",
            "space tourism",
            "tantivy bm25",
        ] {
            assert_scores_eq(query)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod benches {
    use std::{fs, hint::black_box, io};

    use super::*;
    use crate::query::test_util::{PlainFtsQueryInfo, make_scored_query};

    fn prepare_bench_data() -> Vec<String> {
        use io::BufRead;

        let path = std::path::Path::new("../testdata/Arts_Crafts_and_Sewing.jsonl.gz");
        if !path.exists() {
            panic!("Test data file does not exist, see testdata/README.md for details");
        }
        let gz_file = flate2::read::GzDecoder::new(fs::File::open(path).unwrap());
        let lines = io::BufReader::new(gz_file).lines();
        let mut data = Vec::new();
        for line in lines.map_while(Result::ok) {
            let value: serde_json::Value = serde_json::from_str(&line).unwrap();
            data.push(value["text"].as_str().unwrap().to_string());
            if data.len() >= 100 {
                break;
            }
        }
        data
    }

    fn text_document(query: &crate::Query, text: &str) -> tantivy::TantivyDocument {
        let mut document = tantivy::TantivyDocument::new();
        document.add_text(
            query.document_fields().expect("resolved query")[0].field(),
            text,
        );
        document
    }

    #[bench]
    #[ignore]
    fn bench_scored_brute_search(b: &mut test::Bencher) {
        let data = prepare_bench_data();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "sewing machine".to_string(),
            ..Default::default()
        });
        let documents = data
            .iter()
            .map(|text| text_document(&query, text))
            .collect::<Vec<_>>();

        let mut results = Vec::new();
        b.iter(|| {
            let mut searcher = BruteScoredSearcher::new(&query).unwrap();
            for document in &documents {
                searcher.add_document(document).unwrap();
            }
            searcher.search(&mut results).unwrap();
            black_box(results.len());
            assert_eq!(4, results.len());
        });
    }

    #[bench]
    #[ignore]
    fn bench_scored_tantivy_searcher_prebuilt(b: &mut test::Bencher) {
        let data = prepare_bench_data();
        let data = data.iter().map(String::as_str).collect::<Vec<_>>();
        let index = crate::index_for_test(&data).unwrap().finalize().unwrap();
        let reader = crate::IndexReader::from_tantivy_index(index).unwrap();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "sewing machine".to_string(),
            ..Default::default()
        });

        let mut results = Vec::new();
        b.iter(|| {
            reader.search(&query, &mut results).unwrap();
            black_box(results.len());
            assert_eq!(4, results.len());
        });
    }

    #[bench]
    #[ignore]
    fn bench_scored_tantivy_searcher_on_demand(b: &mut test::Bencher) {
        let data = prepare_bench_data();
        let data = data.iter().map(String::as_str).collect::<Vec<_>>();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "sewing machine".to_string(),
            ..Default::default()
        });

        let mut results = Vec::new();
        b.iter(|| {
            let index = crate::index_for_test(&data).unwrap().finalize().unwrap();
            let reader = crate::IndexReader::from_tantivy_index(index).unwrap();
            reader.search(&query, &mut results).unwrap();
            black_box(results.len());
            assert_eq!(4, results.len());
        });
    }
}
