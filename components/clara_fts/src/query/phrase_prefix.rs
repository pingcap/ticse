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

//! Positional filter for FtsMatchPhrase with last_as_prefix. Native
//! PhrasePrefixQuery truncates the term range per segment (per document on
//! fallback) and assumes the suffix immediately follows a multi-term phrase.
//! Neither behavior is valid when the analyzer leaves gaps or the segment
//! layout changes. Scoring is handled separately in lower_phrase.

use std::ops::Bound;

use tantivy::{
    DocId, DocSet, InvertedIndexReader, Score, SegmentReader, TERMINATED, TantivyError, Term,
    common::BitSet,
    postings::{Postings, SegmentPostings},
    query::{
        BitSetDocSet, ConstScorer, DocumentEvaluation, EmptyScorer, EnableScoring, Explanation,
        Query, Scorer, SingleDocument, SingleDocumentEvaluationContext, SingleDocumentEvaluator,
        SingleDocumentTermInfo, Weight,
    },
    schema::{Field, IndexRecordOption::WithFreqsAndPositions},
};

#[derive(Clone, Debug)]
pub(super) struct PhrasePrefixFilter {
    // Each offset is the distance from a fixed term to the last token.
    fixed: Vec<(u32, Term)>,
    prefix: Term,
}

impl PhrasePrefixFilter {
    pub(super) fn new(
        fixed: &[(usize, Term)],
        position: usize,
        prefix: Term,
    ) -> anyhow::Result<Self> {
        debug_assert!(!fixed.is_empty());
        let fixed = fixed
            .iter()
            .map(|(pos, term)| Ok((u32::try_from(position - pos)?, term.clone())))
            .collect::<anyhow::Result<_>>()?;
        Ok(Self { fixed, prefix })
    }

    // Materialize only possible suffix positions, in (doc, position) order.
    // This lets us read a single expansion's postings at a time, regardless
    // of how many distinct terms share the prefix.
    fn suffix_targets(&self, index: &InvertedIndexReader) -> tantivy::Result<SuffixTargets> {
        let mut fixed = Vec::with_capacity(self.fixed.len());
        for (offset, term) in &self.fixed {
            let Some(postings) = index.read_postings(term, WithFreqsAndPositions)? else {
                return Ok(SuffixTargets::default());
            };
            fixed.push((*offset, postings));
        }
        fixed.sort_unstable_by_key(|(_, postings)| postings.size_hint());
        let ((offset, lead), others) = fixed.split_first_mut().unwrap();
        let mut targets = SuffixTargets::default();
        let mut positions = Vec::new();
        let mut candidates = Vec::new();
        'docs: while lead.doc() != TERMINATED {
            let doc = lead.doc();
            for (_, postings) in others.iter_mut() {
                if postings.doc() < doc {
                    postings.seek(doc);
                }
                if postings.doc() != doc {
                    lead.seek(postings.doc());
                    continue 'docs;
                }
            }
            lead.positions(&mut positions);
            start_candidates(&mut candidates, &positions, *offset);
            for (offset, postings) in others.iter_mut() {
                postings.positions(&mut positions);
                intersect_candidates(&mut candidates, &positions, *offset);
                if candidates.is_empty() {
                    break;
                }
            }
            if !candidates.is_empty() {
                targets.doc_count += 1;
                targets
                    .positions
                    .extend(candidates.iter().map(|&pos| (doc, pos)));
            }
            lead.advance();
        }
        Ok(targets)
    }
}

#[derive(Default)]
struct SuffixTargets {
    positions: Vec<(DocId, u32)>,
    doc_count: usize,
}

impl SuffixTargets {
    fn collect_hits(
        &self,
        mut postings: SegmentPostings,
        hits: &mut BitSet,
        positions: &mut Vec<u32>,
    ) {
        let mut remaining = &self.positions[..];
        while postings.doc() != TERMINATED {
            let doc = postings.doc();
            remaining = &remaining[remaining.partition_point(|&(id, _)| id < doc)..];
            let Some(&(target, _)) = remaining.first() else {
                break;
            };
            if target > doc {
                postings.seek(target);
                continue;
            }
            let end = remaining.partition_point(|&(id, _)| id == doc);
            if !hits.contains(doc) {
                postings.positions(positions);
                if positions
                    .iter()
                    .any(|&pos| remaining[..end].binary_search(&(doc, pos)).is_ok())
                {
                    hits.insert(doc);
                }
            }
            remaining = &remaining[end..];
            postings.advance();
        }
    }
}

// Align each fixed term to the suffix, preserving gaps and repeated terms.
fn start_candidates(candidates: &mut Vec<u32>, positions: &[u32], offset: u32) {
    candidates.clear();
    candidates.extend(positions.iter().filter_map(|p| p.checked_add(offset)));
}

fn intersect_candidates(candidates: &mut Vec<u32>, positions: &[u32], offset: u32) {
    candidates.retain(|p| {
        p.checked_sub(offset)
            .is_some_and(|pos| positions.binary_search(&pos).is_ok())
    });
}

impl Query for PhrasePrefixFilter {
    fn weight(&self, _: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(self.clone()))
    }

    fn single_document_evaluator(
        &self,
        _: SingleDocumentEvaluationContext<'_>,
    ) -> tantivy::Result<Box<dyn SingleDocumentEvaluator>> {
        Ok(Box::new(PrefixEvaluator {
            filter: self.clone(),
            field: self.prefix.field(),
            candidates: Vec::new(),
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        for (_, term) in &self.fixed {
            visitor(term, true);
        }
    }
}

impl Weight for PhrasePrefixFilter {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let index = reader.inverted_index(self.prefix.field())?;
        let prefix = self.prefix.serialized_value_bytes();
        let mut stream = index.terms().range().ge(prefix).into_stream()?;
        if !stream.advance() || !stream.key().starts_with(prefix) {
            return Ok(Box::new(EmptyScorer));
        }
        let targets = self.suffix_targets(&index)?;
        if targets.doc_count == 0 {
            return Ok(Box::new(EmptyScorer));
        }
        let mut hits = BitSet::with_max_value(reader.max_doc());
        let mut positions = Vec::new();
        loop {
            let postings =
                index.read_postings_from_terminfo(stream.value(), WithFreqsAndPositions)?;
            targets.collect_hits(postings, &mut hits, &mut positions);
            if hits.len() == targets.doc_count
                || !stream.advance()
                || !stream.key().starts_with(prefix)
            {
                break;
            }
        }
        Ok(Box::new(ConstScorer::new(BitSetDocSet::from(hits), boost)))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if scorer.doc() > doc || scorer.seek(doc) != doc {
            return Err(TantivyError::InvalidArgument(format!(
                "Document {doc} does not match"
            )));
        }
        Ok(Explanation::new("Phrase prefix filter", 1.0))
    }
}

struct PrefixEvaluator {
    filter: PhrasePrefixFilter,
    field: Field,
    candidates: Vec<u32>,
}

fn positions(info: SingleDocumentTermInfo<'_>) -> tantivy::Result<&[u32]> {
    info.positions
        .filter(|p| !p.is_empty() && p.len() == info.term_freq as usize && p.is_sorted())
        .ok_or_else(|| {
            TantivyError::InvalidArgument(
                "Phrase prefix requires sorted positions for every occurrence".into(),
            )
        })
}

impl SingleDocumentEvaluator for PrefixEvaluator {
    fn required_fields(&self) -> Option<&[Field]> {
        Some(std::slice::from_ref(&self.field))
    }

    fn evaluate_impl(
        &mut self,
        document: &dyn SingleDocument,
    ) -> tantivy::Result<DocumentEvaluation> {
        for (i, (offset, term)) in self.filter.fixed.iter().enumerate() {
            let Some(info) = document.term_info(term) else {
                return Ok(DocumentEvaluation::NoMatch);
            };
            if i == 0 {
                start_candidates(&mut self.candidates, positions(info)?, *offset);
            } else {
                intersect_candidates(&mut self.candidates, positions(info)?, *offset);
            }
            if self.candidates.is_empty() {
                return Ok(DocumentEvaluation::NoMatch);
            }
        }
        let prefix = &self.filter.prefix;
        let mut result = Ok(DocumentEvaluation::NoMatch);
        document.visit_terms(
            self.field,
            (Bound::Included(prefix), Bound::Unbounded),
            &mut |term, info| {
                if !term
                    .serialized_value_bytes()
                    .starts_with(prefix.serialized_value_bytes())
                {
                    return false;
                }
                result = positions(info).map(|positions| {
                    if positions
                        .iter()
                        .any(|p| self.candidates.binary_search(p).is_ok())
                    {
                        DocumentEvaluation::Match(1.0)
                    } else {
                        DocumentEvaluation::NoMatch
                    }
                });
                matches!(result, Ok(DocumentEvaluation::NoMatch))
            },
        );
        result
    }
}
