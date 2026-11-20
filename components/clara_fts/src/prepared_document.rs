// Copyright 2026 PingCAP, Inc.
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

use std::{
    mem::{size_of, size_of_val},
    ops::Bound,
};

use tantivy::{
    TantivyError, Term,
    query::{PreparedSingleDocument, SingleDocument, SingleDocumentTermInfo},
    schema::Field,
};

/// An immutable prepared document whose owned allocations can be accounted.
///
/// Built from Tantivy's indexing output, not by a second tokenizer. It
/// preserves complete term bytes, positions, field norms and prepared-field
/// coverage.
#[derive(Debug)]
pub struct ReusablePreparedDocument {
    terms: Vec<(Term, Vec<u32>)>,
    fields: Vec<(Field, Option<u8>)>,
    heap_bytes: usize,
}

impl ReusablePreparedDocument {
    /// Copies a native prepared document, stopping at the retention limit.
    ///
    /// The native input remains usable when this returns None. Callers must
    /// evaluate that input rather than preparing the source document again.
    pub fn new(
        prepared: &PreparedSingleDocument,
        required_fields: &[Field],
        limit: usize,
    ) -> tantivy::Result<Option<Self>> {
        prepared.validate_required_fields(Some(required_fields))?;
        // Reject a large field list before allocating conversion scratch.
        if size_of::<Self>().saturating_add(
            required_fields
                .len()
                .saturating_mul(size_of::<(Field, Option<u8>)>()),
        ) > limit
        {
            return Ok(None);
        }
        let mut fields = required_fields.to_vec();
        fields.sort_unstable();
        fields.dedup();
        let mut result = Self {
            terms: Vec::new(),
            fields: fields
                .iter()
                .map(|&f| (f, prepared.fieldnorm_id(f)))
                .collect(),
            heap_bytes: 0,
        };
        if result.memory_usage() > limit {
            return Ok(None);
        }
        for field in fields {
            let mut oversized = false;
            prepared.visit_terms(
                field,
                (Bound::Unbounded, Bound::Unbounded),
                &mut |term, info| {
                    let positions = info.positions.unwrap_or_default();
                    let additional = term
                        .serialized_term()
                        .len()
                        .saturating_add(size_of_val(positions))
                        .saturating_add(size_of::<(Term, Vec<u32>)>());
                    if result.memory_usage().saturating_add(additional) > limit {
                        oversized = true;
                        return false;
                    }
                    let bytes = term.serialized_term().to_vec();
                    let positions = positions.to_vec();
                    result.heap_bytes = result
                        .heap_bytes
                        .saturating_add(bytes.capacity())
                        .saturating_add(positions.capacity() * size_of::<u32>());
                    result.terms.push((Term::wrap(bytes), positions));
                    if result.memory_usage() > limit {
                        oversized = true;
                        return false;
                    }
                    true
                },
            );
            if oversized {
                return Ok(None);
            }
        }
        Ok(Some(result))
    }

    /// Accounted object and owned allocation capacity, excluding the caller's
    /// Arc.
    pub fn memory_usage(&self) -> usize {
        size_of::<Self>()
            .saturating_add(self.terms.capacity() * size_of::<(Term, Vec<u32>)>())
            .saturating_add(self.fields.capacity() * size_of::<(Field, Option<u8>)>())
            .saturating_add(self.heap_bytes)
    }
}

impl SingleDocument for ReusablePreparedDocument {
    fn term_info(&self, term: &Term) -> Option<SingleDocumentTermInfo<'_>> {
        let i = self
            .terms
            .binary_search_by(|(candidate, _)| candidate.cmp(term))
            .ok()?;
        let positions = &self.terms[i].1;
        Some(SingleDocumentTermInfo {
            term_freq: positions.len() as u32,
            positions: Some(positions),
        })
    }

    fn visit_terms(
        &self,
        field: Field,
        range: (Bound<&Term>, Bound<&Term>),
        visitor: &mut dyn FnMut(&Term, SingleDocumentTermInfo<'_>) -> bool,
    ) {
        let field_start = self.terms.partition_point(|(term, _)| term.field() < field);
        let field_end = field_start
            + self.terms[field_start..].partition_point(|(term, _)| term.field() == field);
        let terms = &self.terms[field_start..field_end];
        let start = match range.0 {
            Bound::Included(bound) => terms.partition_point(|(term, _)| term < bound),
            Bound::Excluded(bound) => terms.partition_point(|(term, _)| term <= bound),
            Bound::Unbounded => 0,
        };
        let end = match range.1 {
            Bound::Included(bound) => terms.partition_point(|(term, _)| term <= bound),
            Bound::Excluded(bound) => terms.partition_point(|(term, _)| term < bound),
            Bound::Unbounded => terms.len(),
        };
        if start >= end {
            return;
        }
        for (term, positions) in &terms[start..end] {
            if !visitor(
                term,
                SingleDocumentTermInfo {
                    term_freq: positions.len() as u32,
                    positions: Some(positions),
                },
            ) {
                break;
            }
        }
    }

    fn fieldnorm_id(&self, field: Field) -> Option<u8> {
        self.fields
            .binary_search_by_key(&field, |(f, _)| *f)
            .ok()
            .and_then(|i| self.fields[i].1)
    }

    fn validate_required_fields(&self, required_fields: Option<&[Field]>) -> tantivy::Result<()> {
        let Some(required_fields) = required_fields else {
            return Err(TantivyError::InvalidArgument(
                "Prepared document requires explicit evaluator fields".to_owned(),
            ));
        };
        if required_fields
            .iter()
            .any(|f| self.fields.binary_search_by_key(f, |(f, _)| *f).is_err())
        {
            return Err(TantivyError::InvalidArgument(
                "Prepared document does not cover the evaluator's required fields".to_owned(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tantivy::schema::{OwnedValue, TantivyDocument};

    use super::*;
    use crate::{
        BruteScoredSearcher,
        query::test_util::{PlainFtsQueryInfo, make_scored_query},
    };

    #[test]
    fn reusable_preparation_preserves_matches_scores_and_positions() -> anyhow::Result<()> {
        for tokenizer in ["STANDARD_V1", "MULTILINGUAL_V1"] {
            for text in [
                "",
                "alpha alpha beta",
                "alpha beta gamma",
                "中文 alpha café",
            ] {
                for word in ["alpha", "beta", "\"alpha beta\"", "missing"] {
                    let query = make_scored_query(&PlainFtsQueryInfo {
                        query: word.into(),
                        tokenizer: tokenizer.into(),
                        ..Default::default()
                    });
                    let field = query.document_fields()[0].field();
                    let mut document = TantivyDocument::new();
                    document.add_text(field, text);
                    let mut brute = BruteScoredSearcher::new(&query)?;
                    let native = brute.prepare_document(&document)?;
                    let reusable =
                        ReusablePreparedDocument::new(&native, &[field], usize::MAX)?.unwrap();
                    assert_eq!(
                        brute.evaluate_prepared_document(&native)?,
                        brute.evaluate_prepared_document(&reusable)?,
                    );
                    assert!(reusable.memory_usage() >= size_of::<ReusablePreparedDocument>());
                    assert!(ReusablePreparedDocument::new(&native, &[field], 1)?.is_none());
                    assert!(reusable.validate_required_fields(None).is_err());
                    assert!(
                        reusable
                            .validate_required_fields(Some(&[Field::from_field_id(99)]))
                            .is_err()
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn reusable_preparation_preserves_explicit_null_fields() -> anyhow::Result<()> {
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "alpha".into(),
            ..Default::default()
        });
        let field = query.document_fields()[0].field();
        let mut document = TantivyDocument::new();
        document.add_field_value(field, OwnedValue::Null);
        let mut brute = BruteScoredSearcher::new(&query)?;
        let native = brute.prepare_document(&document)?;
        let reusable = ReusablePreparedDocument::new(&native, &[field, field], 1024)?.unwrap();
        assert_eq!(
            brute.evaluate_prepared_document(&native)?,
            brute.evaluate_prepared_document(&reusable)?
        );
        reusable.validate_required_fields(Some(&[field]))?;
        Ok(())
    }
    #[test]
    fn cached_document_uses_current_corpus_statistics_lazily() -> anyhow::Result<()> {
        let info = PlainFtsQueryInfo {
            query: "machine".into(),
            ..Default::default()
        };
        let first = make_scored_query(&info);
        let field = first.document_fields()[0].field();
        let mut document = TantivyDocument::new();
        document.add_text(field, "machine learning machine");
        let mut cold = BruteScoredSearcher::new(&first)?;
        let native = cold.prepare_document(&document)?;
        let cached = ReusablePreparedDocument::new(&native, &[field], usize::MAX)?.unwrap();
        let empty_score = cold.evaluate_prepared_document(&cached)?;

        // Construct the next reader before indexed search publishes statistics.
        let query = make_scored_query(&info);
        let mut warm = BruteScoredSearcher::new(&query)?;
        let index =
            crate::index_for_test(&["machine learning machine", "unrelated"])?.finalize()?;
        let reader = crate::IndexReader::from_tantivy_index(index)?;
        let mut stats = crate::Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        assert!(query.prepare_bm25_once(stats)?);
        let mut results = Vec::new();
        reader.search(&query, &mut results)?;
        let actual = warm.evaluate_prepared_document(&cached)?;
        assert_eq!(
            actual,
            tantivy::query::DocumentEvaluation::Match(results[0].score)
        );
        assert_ne!(actual, empty_score);
        Ok(())
    }

    #[test]
    fn reusable_terms_preserve_inclusive_exclusive_ranges() -> anyhow::Result<()> {
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "alpha".into(),
            ..Default::default()
        });
        let field = query.document_fields()[0].field();
        let mut document = TantivyDocument::new();
        document.add_text(field, "alpha beta beta gamma");
        let mut brute = BruteScoredSearcher::new(&query)?;
        let native = brute.prepare_document(&document)?;
        let cached = ReusablePreparedDocument::new(&native, &[field], usize::MAX)?.unwrap();
        let beta = Term::from_field_text(field, "beta");
        let gamma = Term::from_field_text(field, "gamma");
        for lower in [
            Bound::Unbounded,
            Bound::Included(&beta),
            Bound::Excluded(&beta),
        ] {
            for upper in [
                Bound::Unbounded,
                Bound::Included(&gamma),
                Bound::Excluded(&gamma),
            ] {
                let collect = |doc: &dyn SingleDocument| {
                    let mut terms = Vec::new();
                    doc.visit_terms(field, (lower, upper), &mut |term, info| {
                        terms.push((
                            term.clone(),
                            info.term_freq,
                            info.positions.unwrap().to_vec(),
                        ));
                        true
                    });
                    terms
                };
                assert_eq!(collect(&native), collect(&cached));
            }
        }
        Ok(())
    }
}
