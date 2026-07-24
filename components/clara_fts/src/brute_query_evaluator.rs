// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use anyhow::{Result, anyhow};
use tantivy::{
    TantivyError, Term,
    query::{
        Bm25StatisticsProvider, DocumentEvaluation, PreparedSingleDocument, SingleDocument,
        SingleDocumentEvaluationContext, SingleDocumentEvaluator, SingleDocumentPreparer,
    },
    schema::{Field, document::TantivyDocument},
};

/// Reusable query evaluator for external documents without an index.
///
/// [`Self::evaluate_document`] evaluates one document with BM25 statistics
/// already prepared on the query. The batch API (`clear`, `add_document`,
/// `add_null`, and `evaluate_batch`) also supports queries without prepared
/// statistics by deriving BM25 statistics from the collected batch. Both modes
/// use Tantivy's single-document evaluator for matching and scoring.
pub struct BruteQueryEvaluator {
    query: crate::Query,
    evaluator: Option<Box<dyn SingleDocumentEvaluator>>,
    document_preparer: SingleDocumentPreparer,
    term_to_index: HashMap<Term, usize>,
    batch: DocumentBatch,
}

struct DocumentBatch {
    /// Prepared documents aligned with input rows. `None` is a NULL
    /// placeholder.
    documents: Vec<Option<PreparedSingleDocument>>,
    /// Exact token count across all non-NULL documents.
    total_tokens: u64,
    /// Number of documents containing each query term.
    per_term_doc_frequencies: Vec<u64>,
}

struct BatchBm25Statistics<'a> {
    field: Field,
    term_to_index: &'a HashMap<Term, usize>,
    total_docs: u64,
    total_tokens: u64,
    doc_frequencies: &'a [u64],
}

impl Bm25StatisticsProvider for BatchBm25Statistics<'_> {
    fn total_num_tokens(&self, field: Field) -> tantivy::Result<u64> {
        if field != self.field {
            return Err(TantivyError::InvalidArgument(
                "brute evaluator only supports BM25 on the query field".to_string(),
            ));
        }
        Ok(self.total_tokens)
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(self.total_docs)
    }

    fn doc_freq(&self, term: &Term) -> tantivy::Result<u64> {
        if term.field() != self.field {
            return Ok(0);
        }
        Ok(self
            .term_to_index
            .get(term)
            .map_or(0, |&index| self.doc_frequencies[index]))
    }
}

impl BruteQueryEvaluator {
    /// Creates an evaluator and a query-aware document preparer.
    ///
    /// Scored evaluation is compiled lazily after BM25 statistics are
    /// available. The unscored evaluator is compiled eagerly because Tantivy
    /// uses its required fields to configure document preparation.
    pub fn new(query: &crate::Query) -> Result<Self> {
        let term_to_index = query
            .query_terms_by_token_idx()
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, term)| (term, index))
            .collect();
        let unscored_evaluator = query.tantivy_query().single_document_evaluator(
            SingleDocumentEvaluationContext::without_scoring(query.evaluation_schema()),
        )?;
        let document_preparer = SingleDocumentPreparer::for_evaluator(
            query.evaluation_schema(),
            query.document_tokenizers(),
            unscored_evaluator.as_ref(),
        )?;
        let evaluator = match query.info().get_query_type() {
            tipb::FtsQueryType::FtsQueryTypeWithScore => None,
            tipb::FtsQueryType::FtsQueryTypeNoScore => Some(unscored_evaluator),
            query_type => return Err(anyhow!("unsupported FTS query type {query_type:?}")),
        };
        Ok(Self {
            query: query.clone(),
            evaluator,
            document_preparer,
            term_to_index,
            batch: DocumentBatch {
                documents: Vec::new(),
                total_tokens: 0,
                per_term_doc_frequencies: vec![0; query.query_tokens().len()],
            },
        })
    }

    fn compile_evaluator(
        &self,
        statistics: Option<&dyn Bm25StatisticsProvider>,
    ) -> Result<Box<dyn SingleDocumentEvaluator>> {
        let context = match self.query.info().get_query_type() {
            tipb::FtsQueryType::FtsQueryTypeWithScore => {
                let statistics = statistics.ok_or_else(|| {
                    anyhow!("single-document scoring requires prepared BM25 statistics")
                })?;
                SingleDocumentEvaluationContext::with_scoring(
                    self.query.evaluation_schema(),
                    statistics,
                )
            }
            tipb::FtsQueryType::FtsQueryTypeNoScore => {
                SingleDocumentEvaluationContext::without_scoring(self.query.evaluation_schema())
            }
            query_type => return Err(anyhow!("unsupported FTS query type {query_type:?}")),
        };
        Ok(self
            .query
            .tantivy_query()
            .single_document_evaluator(context)?)
    }

    fn ensure_evaluator(&mut self) -> Result<()> {
        if self.evaluator.is_some() {
            return Ok(());
        }
        let statistics = self
            .query
            .prepared_bm25()
            .map(|_| &self.query as &dyn Bm25StatisticsProvider);
        self.evaluator = Some(self.compile_evaluator(statistics)?);
        Ok(())
    }

    fn prepare_document(&mut self, body: &str) -> Result<PreparedSingleDocument> {
        let mut document = TantivyDocument::new();
        document.add_text(self.query.field(), body);
        Ok(self.document_preparer.prepare(&document)?)
    }

    /// Tokenizes and evaluates one external text value.
    pub fn evaluate_document(&mut self, body: &str) -> Result<DocumentEvaluation> {
        self.ensure_evaluator()?;
        let document = self.prepare_document(body)?;
        self.evaluator
            .as_mut()
            .unwrap()
            .evaluate(&document)
            .map_err(Into::into)
    }

    /// Returns the number of documents, including NULL placeholders, currently
    /// collected in the batch.
    #[inline]
    pub fn total_num_docs(&self) -> usize {
        self.batch.documents.len()
    }

    /// Reserves capacity for at least `additional` more documents (includes
    /// null) to be inserted.
    pub fn reserve(&mut self, additional: usize) {
        self.batch.documents.reserve(additional);
    }

    /// Clears all documents collected for batch evaluation.
    pub fn clear(&mut self) {
        self.batch.documents.clear();
        self.batch.total_tokens = 0;
        self.batch.per_term_doc_frequencies.fill(0);
    }

    /// Collects one document for subsequent batch evaluation.
    pub fn add_document(&mut self, body: &str) -> Result<()> {
        let document = self.prepare_document(body)?;
        let this_doc_tokens = document.total_num_tokens(self.query.field());
        let total_tokens = self
            .batch
            .total_tokens
            .checked_add(this_doc_tokens)
            .ok_or_else(|| anyhow!("total document token count exceeds u64::MAX"))?;
        if self
            .query
            .query_terms_by_token_idx()
            .iter()
            .zip(&self.batch.per_term_doc_frequencies)
            .any(|(term, &doc_freq)| document.term_info(term).is_some() && doc_freq == u64::MAX)
        {
            return Err(anyhow!("term document frequency exceeds u64::MAX"));
        }

        self.batch.total_tokens = total_tokens;
        for (term, doc_freq) in self
            .query
            .query_terms_by_token_idx()
            .iter()
            .zip(&mut self.batch.per_term_doc_frequencies)
        {
            if document.term_info(term).is_some() {
                // Even if a term occurs multiple times, document frequency only
                // counts the document once.
                *doc_freq += 1;
            }
        }
        self.batch.documents.push(Some(document));
        Ok(())
    }

    /// Adds a NULL placeholder so result document ids remain aligned with row
    /// positions.
    pub fn add_null(&mut self) {
        self.batch.documents.push(None);
    }

    fn evaluate_collected_documents(
        &self,
        evaluator: &mut dyn SingleDocumentEvaluator,
        results: &mut Vec<super::ScoredResult>,
    ) -> Result<()> {
        results.reserve(self.total_num_docs());
        for (doc_id, document) in self.batch.documents.iter().enumerate() {
            let Some(document) = document else {
                continue;
            };
            if let DocumentEvaluation::Match(score) = evaluator.evaluate(document)? {
                results.push(super::ScoredResult {
                    doc_id: doc_id as u32,
                    score,
                });
            }
        }
        Ok(())
    }

    /// Evaluates the collected batch and returns matches ordered by document
    /// id.
    ///
    /// Scored queries use query-level prepared BM25 statistics when available.
    /// Otherwise this method derives batch-local statistics, preserving the
    /// fallback behavior used when no index source can provide statistics.
    pub fn evaluate_batch(&mut self, results: &mut Vec<super::ScoredResult>) -> Result<()> {
        results.clear();
        if self.total_num_docs() == 0
            || self.query.query_tokens().is_empty()
            || self
                .batch
                .per_term_doc_frequencies
                .iter()
                .all(|&frequency| frequency == 0)
        {
            return Ok(());
        }

        let use_cached_evaluator = self.query.info().get_query_type()
            == tipb::FtsQueryType::FtsQueryTypeNoScore
            || self.query.prepared_bm25().is_some();
        let mut evaluator = if use_cached_evaluator {
            self.ensure_evaluator()?;
            self.evaluator.take().unwrap()
        } else {
            let statistics = BatchBm25Statistics {
                field: self.query.field(),
                term_to_index: &self.term_to_index,
                total_docs: self.total_num_docs() as u64,
                total_tokens: self.batch.total_tokens,
                doc_frequencies: &self.batch.per_term_doc_frequencies,
            };
            self.compile_evaluator(Some(&statistics))?
        };

        let result = self.evaluate_collected_documents(evaluator.as_mut(), results);
        if use_cached_evaluator {
            self.evaluator = Some(evaluator);
        }
        result
    }
}

#[cfg(test)]
mod tests {

    use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef};
    use tantivy::{schema::Field, tokenizer::MAX_TOKEN_LEN};

    use super::*;
    use crate::query::test_util::{PlainFtsQueryInfo, make_scored_query, make_unscored_query};

    fn is_index_match(src: &str, query: &str) -> Result<bool> {
        let idx = crate::index_for_test(&[src])?.finalize()?;
        let index_reader = crate::IndexReader::from_tantivy_index(idx)?;
        let mut results = Vec::new();
        index_reader.search(
            &make_unscored_query(&PlainFtsQueryInfo {
                query: query.to_string(),
                tokenizer: "STANDARD_V1".to_string(),
                ..Default::default()
            }),
            &mut results,
        )?;
        Ok(!results.is_empty())
    }

    fn assert_match_eq(src: &str, query: &str) -> Result<()> {
        let index_match_result = is_index_match(src, query)?;
        let query_obj = make_unscored_query(&PlainFtsQueryInfo {
            query: query.to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });
        let mut evaluator = BruteQueryEvaluator::new(&query_obj)?;
        evaluator.add_document(src)?;
        let mut results = Vec::new();
        evaluator.evaluate_batch(&mut results)?;
        let noindex_match_result = !results.is_empty();
        assert_eq!(
            index_match_result, noindex_match_result,
            "Search `{}` in `{}` got different result: found_by_index={}, found_by_noindex={}",
            query, src, index_match_result, noindex_match_result
        );
        Ok(())
    }

    #[test]
    fn test_search_same_as_index() -> Result<()> {
        // This test verifies that batch evaluation returns the same result
        // as using the index.

        let src = "Being too popular can be such a hassle";
        let queries = vec![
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
        ];
        for query in queries {
            assert_match_eq(src, query)?;
        }
        Ok(())
    }

    const SCORE_SAMPLE_DOCS: &[&str] = &[
        // 0
        "machine learning machine learning machine learning",
        // 1
        "machine learning algorithms. Machine learning models. Machine learning optimization.",
        // 2
        "Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning ends.",
        // 3
        "Understanding machine learning: basics of learning from machines. Machine learning requires data.",
        // 4
        "machine learning",
        // 5
        "This 50-word document briefly mentions machine learning once. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. ",
        // 6
        "Learning machine learning machine. Learning machine applications.",
        // 7
        "Space Tourism: Risks and Opportunities - Private companies like SpaceX and Blue Origin are making suborbital flights accessible, but safety protocols remain a critical concern.",
        // 8
        "Sustainable Fashion Trends - Eco-friendly materials like mushroom leather and recycled polyester are reshaping the fashion industry’s environmental impact.",
        // 9
        "AI-powered tools are transforming medical imaging analysis. Deep learning algorithms now detect early-stage tumors with 95% accuracy.", /* TODO: Add lines with > 100 words */
    ];

    fn assert_scores_eq(query: &str) -> Result<()> {
        let idx = crate::index_for_test(SCORE_SAMPLE_DOCS)?.finalize()?;
        let index_reader = crate::IndexReader::from_tantivy_index(idx)?;
        let mut results_index = Vec::new();
        let query_obj = make_scored_query(&PlainFtsQueryInfo {
            query: query.to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });
        index_reader.search(&query_obj, &mut results_index)?;

        let mut evaluator = BruteQueryEvaluator::new(&query_obj)?;
        for doc in SCORE_SAMPLE_DOCS {
            evaluator.add_document(doc)?;
        }
        let mut results_noindex = Vec::new();
        evaluator.evaluate_batch(&mut results_noindex)?;

        assert_eq!(
            results_index.len(),
            results_noindex.len(),
            "Length mismatch: index={:?}, noindex={:?}",
            results_index,
            results_noindex
        );
        for (index_result, noindex_result) in results_index.iter().zip(results_noindex.iter()) {
            assert_eq!(
                index_result.doc_id, noindex_result.doc_id,
                "Docid mismatch: index={:?}, noindex={:?}",
                results_index, results_noindex
            );
            assert!(
                (index_result.score - noindex_result.score).abs() < 0.001,
                "Score mismatch: index={:?}, noindex={:?}",
                results_index,
                results_noindex
            );
        }
        Ok(())
    }

    #[test]
    fn test_search_score_same_as_index() -> Result<()> {
        // This test verifies that batch evaluation returns the same result
        // as using the index.
        let queries = vec![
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
        ];
        for query in queries {
            assert_scores_eq(query)?;
        }
        Ok(())
    }

    #[test]
    fn test_evaluator_same_as_index_with_prepared_stats() -> Result<()> {
        let idx = crate::index_for_test(SCORE_SAMPLE_DOCS)?.finalize()?;
        let index_reader = crate::IndexReader::from_tantivy_index(idx)?;

        let query_obj = make_scored_query(&PlainFtsQueryInfo {
            query: "machine learning machine learning".to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });

        let mut results_index = Vec::new();
        index_reader.search(&query_obj, &mut results_index)?;
        let index_score = results_index
            .iter()
            .find(|r| r.doc_id == 0)
            .map(|r| r.score)
            .expect("doc 0 should match query");
        assert!(index_score.is_finite());
        assert!(index_score > 0.0);

        let mut evaluator = BruteQueryEvaluator::new(&query_obj)?;
        assert!(
            evaluator.evaluate_document(SCORE_SAMPLE_DOCS[0]).is_err(),
            "scoring must wait until global statistics are prepared"
        );

        let mut stats = crate::Bm25Stats::empty(&query_obj);
        index_reader.accumulate_bm25_stats(&query_obj, &mut stats)?;
        assert!(query_obj.prepare_bm25_once(stats)?);

        let DocumentEvaluation::Match(evaluator_score) =
            evaluator.evaluate_document(SCORE_SAMPLE_DOCS[0])?
        else {
            panic!("doc 0 should match query");
        };
        assert!(
            (evaluator_score - index_score).abs() < 0.001,
            "Score mismatch: index={} evaluator={}",
            index_score,
            evaluator_score
        );
        assert_eq!(
            evaluator.evaluate_document("unrelated words")?,
            DocumentEvaluation::NoMatch
        );
        Ok(())
    }

    #[test]
    fn test_path_evaluator_matches_index_and_ignores_oversized_tokens() -> Result<()> {
        let layout =
            crate::IndexLayout::new(vec![crate::SingleFieldLayout::new_with_field_and_bm25(
                Field::from_field_id(0),
                "0",
                true,
            )]);
        let mut index_field = FullTextIndexFieldDef::new();
        index_field.set_col_id(101);
        let option = index_field.mut_index_field_option();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1);
        option.set_enable_bm25(true);
        option.mut_path_hierarchy().set_delimiter("/".to_string());
        let index_fields = [index_field];

        let mut writer =
            crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
        let document_with_oversized_suffix = format!("/rust/{}", "x".repeat(MAX_TOKEN_LEN + 1));
        writer.add_document("/rust")?;
        writer.add_document(&document_with_oversized_suffix)?;
        let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

        let legacy_query = make_scored_query(&PlainFtsQueryInfo {
            query: "/rust".to_string(),
            tokenizer: "EXACT_VALUE_V1".to_string(),
            ..Default::default()
        });
        let query = crate::Query::new_with_index_layout(
            legacy_query.info().clone(),
            &index_fields,
            &layout,
            layout.first_field(),
        )?;
        let mut stats = crate::Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        assert!(query.prepare_bm25_once(stats)?);

        let mut indexed_results = Vec::new();
        reader.search(&query, &mut indexed_results)?;
        assert_eq!(indexed_results.len(), 2);

        let mut evaluator = BruteQueryEvaluator::new(&query)?;
        for (doc_id, document) in ["/rust", document_with_oversized_suffix.as_str()]
            .into_iter()
            .enumerate()
        {
            let DocumentEvaluation::Match(evaluator_score) =
                evaluator.evaluate_document(document)?
            else {
                panic!("path document should match");
            };
            let indexed_score = indexed_results
                .iter()
                .find(|result| result.doc_id == doc_id as u32)
                .unwrap()
                .score;
            assert!((evaluator_score - indexed_score).abs() < 0.001);
        }
        assert_eq!(indexed_results[0].score, indexed_results[1].score);
        Ok(())
    }

    #[test]
    fn test_oversized_token_matches_indexed_path() -> Result<()> {
        let oversized_token = "x".repeat(MAX_TOKEN_LEN + 1);
        let idx = crate::index_for_test(&[oversized_token.as_str()])?.finalize()?;
        let index_reader = crate::IndexReader::from_tantivy_index(idx)?;
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: oversized_token.clone(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });

        let mut indexed_results = Vec::new();
        index_reader.search(&query, &mut indexed_results)?;
        assert!(indexed_results.is_empty());

        let mut evaluator = BruteQueryEvaluator::new(&query)?;
        assert_eq!(
            evaluator.evaluate_document(&oversized_token)?,
            DocumentEvaluation::NoMatch
        );

        let mut fallback = BruteQueryEvaluator::new(&query)?;
        fallback.add_document(&oversized_token)?;
        let mut fallback_results = Vec::new();
        fallback.evaluate_batch(&mut fallback_results)?;
        assert!(fallback_results.is_empty());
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
        // > The working directory of every benchmark is set to the
        // > root directory of the package the benchmark belongs to.
        let p = std::path::Path::new("../testdata/Arts_Crafts_and_Sewing.jsonl.gz");
        if !p.exists() {
            panic!("Test data file does not exist, see testdata/README.md for details");
        }
        let gz_file = flate2::read::GzDecoder::new(fs::File::open(p).unwrap());
        let buf_gz_file = io::BufReader::new(gz_file);
        let lines = buf_gz_file.lines();
        let mut data = Vec::new();
        for line in lines.map_while(Result::ok) {
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            data.push(v["text"].as_str().unwrap().to_string());
            if data.len() >= 100 {
                break;
            }
        }

        data
    }

    #[bench]
    #[ignore]
    fn bench_scored_brute_search(b: &mut test::Bencher) {
        let data = prepare_bench_data();
        let query_obj = make_scored_query(&PlainFtsQueryInfo {
            query: "sewing machine".to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });

        let mut results = Vec::new();
        b.iter(|| {
            let mut s = BruteQueryEvaluator::new(&query_obj).unwrap();
            for d in &data {
                s.add_document(d).unwrap();
            }
            s.evaluate_batch(&mut results).unwrap();
            let matches = results.len();
            black_box(matches);
            assert_eq!(4, matches);
        });
    }

    #[bench]
    #[ignore]
    fn bench_scored_tantivy_searcher_prebuilt(b: &mut test::Bencher) {
        let data = prepare_bench_data();
        let data_str = data.iter().map(|s| s.as_str()).collect::<Vec<_>>();

        let idx = crate::index_for_test(&data_str)
            .unwrap()
            .finalize()
            .unwrap();
        let idx_reader = crate::IndexReader::from_tantivy_index(idx).unwrap();

        let mut results = Vec::new();
        let query_obj = make_scored_query(&PlainFtsQueryInfo {
            query: "sewing machine".to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });

        b.iter(|| {
            idx_reader.search(&query_obj, &mut results).unwrap();
            let matches = results.len();
            black_box(matches);
            assert_eq!(4, matches);
        });
    }

    #[bench]
    #[ignore]
    fn bench_scored_tantivy_searcher_on_demand(b: &mut test::Bencher) {
        let data = prepare_bench_data();
        let data_str = data.iter().map(|s| s.as_str()).collect::<Vec<_>>();

        let mut results = Vec::new();
        let query_obj = make_scored_query(&PlainFtsQueryInfo {
            query: "sewing machine".to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        });

        b.iter(|| {
            let idx = crate::index_for_test(&data_str)
                .unwrap()
                .finalize()
                .unwrap();
            let idx_reader = crate::IndexReader::from_tantivy_index(idx).unwrap();
            idx_reader.search(&query_obj, &mut results).unwrap();
            let matches = results.len();
            black_box(matches);
            assert_eq!(4, matches);
        });
    }
}
