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

use super::*;

#[test]
fn test_validates_match_options_by_value() -> Result<()> {
    use serde_json::json;
    use tipb::ScalarFuncSig::{FtsMatchPhrase, FtsMatchPrefix, FtsMatchWord};

    let fields = || vec![field_ref(101, "STANDARD_V1")];
    let parse = |sig, options| {
        let info = match_info_with_options(sig, "rust search", fields(), options);
        parse_match_exprs(info.get_match_expr())
    };
    for (sig, options) in [
        (FtsMatchWord, json!({"slop": 0})),
        (
            FtsMatchPhrase,
            json!({"distance": 0, "transpositions": false, "last_as_prefix": false}),
        ),
    ] {
        let leaf = match_leaf(sig, "inherit", "rust search", fields());
        assert_eq!(parse(sig, options)?, parse_match_exprs(&[leaf])?);
    }

    for (sig, options) in [
        (FtsMatchPhrase, json!({"slop": null})),
        (FtsMatchWord, json!({"distance": null})),
        (FtsMatchWord, json!({"transpositions": null})),
        (FtsMatchPhrase, json!({"slop": -1})),
        (FtsMatchPhrase, json!({"slop": 1.5})),
        (FtsMatchPhrase, json!({"slop": 4294967296_u64})),
        (FtsMatchPhrase, json!({"last_as_prefix": 1})),
        (FtsMatchPhrase, json!({"slop": 1, "last_as_prefix": true})),
        (FtsMatchPrefix, json!({"last_as_prefix": true})),
        (FtsMatchPhrase, json!({"operator": "AND"})),
        (FtsMatchPhrase, json!({"distance": 1})),
        (FtsMatchPhrase, json!({"transpositions": true})),
        (FtsMatchWord, json!({"slop": 1})),
        (FtsMatchPrefix, json!({})),
        (FtsMatchPrefix, json!({"slop": 1})),
    ] {
        assert!(parse(sig, options.clone()).is_err(), "{sig:?} {options}");
    }
    Ok(())
}

#[test]
fn test_phrase_matches_in_index_and_single_document() -> Result<()> {
    let layout = crate::IndexLayout::from_field_names(["0", "1"]);
    let fields = [
        standard_index_field(101, true),
        standard_index_field(202, true),
    ];
    let docs = [
        ("database recovery", ""),
        ("database", "recovery"),
        ("recovery database", ""),
        ("", "database fast recovery"),
        ("database database recoverable", ""),
        ("quick database recovery", ""),
    ];
    let mut writer = crate::TantivyIndexWriter::new_in_memory_with_index_fields(&fields, &layout)?;
    for (title, body) in docs {
        writer.add_document_fields([
            (Field::from_field_id(0), title),
            (Field::from_field_id(1), body),
        ])?;
    }
    let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

    // Include a second source in global statistics to catch accidental
    // use of segment-local weights for phrases.
    let mut other = crate::TantivyIndexWriter::new_in_memory_with_index_fields(&fields, &layout)?;
    other.add_document_fields([(Field::from_field_id(0), "quick database")])?;
    let other = crate::IndexReader::from_tantivy_index(other.finalize()?)?;

    for (text, slop, hits, scored_terms) in [
        ("DATABASE recovery", 0, vec![0, 5], 4),
        ("database recovery", 1, vec![0, 3, 5], 4),
        ("database recovery", 2, vec![0, 2, 3, 5], 4),
        ("database database", 0, vec![4], 2),
        ("database database", 1, vec![4], 2),
        ("quick database recovery", 2, vec![5], 6),
        ("quick database recovery", 0, vec![5], 6),
        (
            "database 0123456789012345678901234567890123456789 recovery",
            0,
            vec![3],
            4,
        ),
        ("recovery", 0, vec![0, 1, 2, 3, 5], 2),
        ("!?", 0, vec![], 0),
    ] {
        let info = match_info_with_options(
            tipb::ScalarFuncSig::FtsMatchPhrase,
            text,
            vec![field_ref(101, "STANDARD_V1"), field_ref(202, "STANDARD_V1")],
            serde_json::json!({"slop": slop}),
        );
        let query = Query::new_with_index_layout(info, &fields, &layout)?;
        assert_eq!(query.bm25_terms().len(), scored_terms, "{text}");
        let mut stats = Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        other.accumulate_bm25_stats(&query, &mut stats)?;
        query.prepare_bm25_once(stats)?;
        let mut results = Vec::new();
        reader.search(&query, &mut results)?;
        results.sort_by_key(|result| result.doc_id);
        assert_eq!(doc_ids(&results), hits, "{text}, slop={slop}");

        let mut brute = crate::BruteScoredSearcher::new(&query)?;
        for (id, (title, body)) in docs.iter().enumerate() {
            let mut doc = tantivy::TantivyDocument::new();
            doc.add_text(Field::from_field_id(0), title);
            doc.add_text(Field::from_field_id(1), body);
            let evaluation = brute.evaluate_document(&doc)?;
            if let Some(hit) = results.iter().find(|hit| hit.doc_id == id as u32) {
                let DocumentEvaluation::Match(score) = evaluation else {
                    panic!("{text} should match document {id}");
                };
                assert!((hit.score - score).abs() < 0.001, "{text}, doc={id}");
            } else {
                assert_eq!(evaluation, DocumentEvaluation::NoMatch, "{text}, doc={id}");
            }
        }
    }
    Ok(())
}

#[test]
fn test_phrase_slop_budget_across_read_paths_and_score_modes() -> Result<()> {
    use tipb::FtsQueryType::{FtsQueryTypeNoScore, FtsQueryTypeWithScore};

    let field = Field::from_field_id(0);
    let layout = crate::IndexLayout::from_field_names(["0"]);
    let fields = [standard_index_field(101, true)];
    let long_gap = format!("alpha {}bravo gap charlie", "gap ".repeat(256));
    // A common middle term can change the order in which postings intersect.
    let docs = ["alpha gap bravo gap charlie", "bravo", &long_gap];
    let mut writer = crate::TantivyIndexWriter::new_in_memory_with_index_fields(&fields, &layout)?;
    for text in docs {
        writer.add_document_fields([(field, text)])?;
    }
    let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;
    for (text, slop, expected) in [
        ("alpha bravo charlie", 1_u32, vec![]),
        ("alpha bravo charlie", 2, vec![0]),
        ("alpha bravo charlie", 256, vec![0]),
        ("alpha bravo charlie", 257, vec![0, 2]),
        ("alpha bravo charlie", u32::MAX, vec![0, 2]),
        ("bravo bravo", 1, vec![]),
    ] {
        for mode in [FtsQueryTypeNoScore, FtsQueryTypeWithScore] {
            let mut info = match_info_with_options(
                tipb::ScalarFuncSig::FtsMatchPhrase,
                text,
                vec![field_ref(101, "STANDARD_V1")],
                serde_json::json!({"slop": slop}),
            );
            info.set_query_type(mode);
            let query = Query::new_with_index_layout(info, &fields, &layout)?;
            if mode == FtsQueryTypeWithScore {
                let mut stats = Bm25Stats::empty(&query);
                reader.accumulate_bm25_stats(&query, &mut stats)?;
                query.prepare_bm25_once(stats)?;
            }
            let mut results = Vec::new();
            reader.search(&query, &mut results)?;
            results.sort_by_key(|hit| hit.doc_id);
            let mut brute = crate::BruteScoredSearcher::new(&query)?;
            let mut fallback = Vec::new();
            for (id, text) in docs.iter().enumerate() {
                let mut doc = tantivy::TantivyDocument::new();
                doc.add_text(field, *text);
                if matches!(brute.evaluate_document(&doc)?, DocumentEvaluation::Match(_)) {
                    fallback.push(id as u32);
                }
            }
            assert_eq!(doc_ids(&results), expected, "index {text} {slop} {mode:?}");
            assert_eq!(fallback, expected, "fallback {text} {slop} {mode:?}");
        }
    }
    Ok(())
}

fn phrase_query(text: &str, last_as_prefix: bool, mode: tipb::FtsQueryType) -> Result<Query> {
    let mut info = match_info_with_options(
        tipb::ScalarFuncSig::FtsMatchPhrase,
        text,
        vec![field_ref(101, "STANDARD_V1")],
        serde_json::json!({"last_as_prefix": last_as_prefix}),
    );
    info.set_query_type(mode);
    Query::new_with_index_layout(
        info,
        &[standard_index_field(101, true)],
        &crate::IndexLayout::from_field_names(["0"]),
    )
}

#[test]
fn test_phrase_prefix_ignores_expansion_boundary_and_scores_only_fixed_terms() -> Result<()> {
    use tipb::FtsQueryType::{FtsQueryTypeNoScore, FtsQueryTypeWithScore};

    let field = Field::from_field_id(0);
    let filler = (0..60).map(|i| format!("tok{i:02} ")).collect::<String>();
    let target = "quick guard tokzz quick guard stop";
    let wide = format!("{filler}quick guard tokzz");
    let docs = [
        target,
        wide.as_str(),
        "quick guard wrong tokzz",
        "guard tok00 guard tok01",
    ];
    // Index the same target with and without the lexicographically earlier
    // completions. Its score must use statistics from both segments.
    let mut readers = Vec::new();
    for segment in [&docs[..], &docs[..1]] {
        let mut writer = crate::TantivyIndexWriter::new_in_memory_with_index_fields(
            &[standard_index_field(101, true)],
            &crate::IndexLayout::from_field_names(["0"]),
        )?;
        for text in segment {
            writer.add_document_fields([(field, *text)])?;
        }
        readers.push(crate::IndexReader::from_tantivy_index(writer.finalize()?)?);
    }
    for mode in [FtsQueryTypeWithScore, FtsQueryTypeNoScore] {
        let mut baseline = vec![0.0; docs.len()];
        for (text, prefix, expected, term_count) in [
            ("quick guard", false, &[0, 1, 2][..], 2),
            ("quick guard tok", true, &[0, 1], 2),
            ("guard tok", true, &[0, 1, 3], 0),
            ("tok!", true, &[0, 1, 2, 3], 0),
            ("guard snow", true, &[], 0),
            ("missing tok", true, &[], 0),
            ("!", true, &[], 0),
        ] {
            let query = phrase_query(text, prefix, mode)?;
            let scored = mode == FtsQueryTypeWithScore;
            assert_eq!(
                query.bm25_terms().len(),
                if scored { term_count } else { 0 }
            );
            if scored {
                let mut stats = Bm25Stats::empty(&query);
                for reader in &readers {
                    reader.accumulate_bm25_stats(&query, &mut stats)?;
                }
                query.prepare_bm25_once(stats)?;
            }
            let mut hits = Vec::new();
            readers[0].search(&query, &mut hits)?;
            hits.sort_by_key(|hit| hit.doc_id);
            assert_eq!(doc_ids(&hits), expected, "{text} {mode:?}");
            let mut other = Vec::new();
            readers[1].search(&query, &mut other)?;
            assert_eq!(other.len(), usize::from(expected.contains(&0)));
            if scored && !other.is_empty() {
                assert_eq!(other[0].score, hits[0].score);
            }
            let mut fallback = crate::BruteScoredSearcher::new(&query)?;
            for (id, doc) in docs.iter().enumerate() {
                let mut document = tantivy::TantivyDocument::new();
                document.add_text(field, *doc);
                let result = fallback.evaluate_document(&document)?;
                if let Some(hit) = hits.iter().find(|hit| hit.doc_id == id as u32) {
                    let DocumentEvaluation::Match(score) = result else {
                        panic!("fallback missed {text} in doc {id}");
                    };
                    if scored {
                        let expected_score = if !prefix {
                            baseline[id] = hit.score;
                            hit.score
                        } else if term_count == 0 {
                            1.0
                        } else {
                            baseline[id]
                        };
                        assert_eq!(hit.score, expected_score);
                        assert_eq!(score, expected_score);
                    }
                } else {
                    assert_eq!(result, DocumentEvaluation::NoMatch);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn test_phrase_prefix_preserves_filtered_positions_and_repetitions() -> Result<()> {
    let field = Field::from_field_id(0);
    let docs = [
        "quick guard token",
        "quick guard other token",
        "echo echo",
        "echo echo echo",
        "quick slow guard token",
        "guard",
        "guard",
        "quick",
    ];
    let mut writer = crate::TantivyIndexWriter::new_in_memory_with_index_fields(
        &[standard_index_field(101, true)],
        &crate::IndexLayout::from_field_names(["0"]),
    )?;
    for text in docs {
        writer.add_document_fields([(field, text)])?;
    }
    let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;
    for (text, id) in [
        (
            "quick guard 0123456789012345678901234567890123456789 tok",
            1,
        ),
        (
            "quick 0123456789012345678901234567890123456789 guard tok",
            4,
        ),
        ("echo echo echo", 3),
    ] {
        let query = phrase_query(text, true, tipb::FtsQueryType::FtsQueryTypeNoScore)?;
        let mut hits = Vec::new();
        reader.search(&query, &mut hits)?;
        assert_eq!(doc_ids(&hits), [id], "{text}");
        let mut fallback = crate::BruteScoredSearcher::new(&query)?;
        for (i, doc) in docs.iter().enumerate() {
            let mut document = tantivy::TantivyDocument::new();
            document.add_text(field, *doc);
            assert_eq!(
                matches!(
                    fallback.evaluate_document(&document)?,
                    DocumentEvaluation::Match(_)
                ),
                i == id as usize,
                "{text} in {doc}"
            );
        }
    }
    Ok(())
}

#[test]
fn test_phrase_prefix_seeks_across_posting_blocks() -> Result<()> {
    let mut writer = crate::TantivyIndexWriter::new_in_memory_with_index_fields(
        &[standard_index_field(101, true)],
        &crate::IndexLayout::from_field_names(["0"]),
    )?;
    // The last fixed term is rare. Both other postings must skip whole
    // blocks to reach the next candidate and stop when it is exhausted.
    let expected = [131, 400, 801];
    for id in 0..1024 {
        let text = if expected.contains(&id) {
            "quick guard token"
        } else if id == 650 {
            "quick guard other token"
        } else {
            "quick token"
        };
        writer.add_document_fields([(Field::from_field_id(0), text)])?;
    }
    let query = phrase_query(
        "quick guard tok",
        true,
        tipb::FtsQueryType::FtsQueryTypeNoScore,
    )?;
    let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;
    let mut hits = Vec::new();
    reader.search(&query, &mut hits)?;
    assert_eq!(doc_ids(&hits), expected);
    Ok(())
}

#[test]
fn test_phrase_rejects_incompatible_fields_even_without_scoring() {
    let mut exact = standard_index_field(202, true);
    exact
        .mut_index_field_option()
        .set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerExactValueV1);
    for (field, name) in [
        (path_index_field(202, "/", true), "PATH_HIERARCHY_V1"),
        (
            ngram_index_field(202, 3, 3, "WORD", false, true),
            "NGRAM_V1",
        ),
        (exact, "EXACT_VALUE_V1"),
        (standard_index_field(202, false), "STANDARD_V1"),
    ] {
        let layout = crate::IndexLayout::new(vec![
            crate::SingleFieldLayout::new_with_field(Field::from_field_id(0), "0"),
            crate::SingleFieldLayout::new_with_field_and_bm25(
                Field::from_field_id(1),
                "1",
                field.get_index_field_option().get_enable_bm25(),
            ),
        ]);
        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr().push(match_leaf(
            tipb::ScalarFuncSig::FtsMatchPhrase,
            "inherit",
            "fast recovery",
            vec![field_ref(101, "STANDARD_V1"), field_ref(202, name)],
        ));
        let fields = [standard_index_field(101, true), field];
        let Err(error) = Query::new_with_index_layout(info, &fields, &layout) else {
            panic!("unexpected phrase support for {name}");
        };
        assert!(error.to_string().contains("FtsMatchPhrase"), "{error}");
    }
}
