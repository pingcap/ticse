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

use serde_json::json;

use super::*;

#[test]
fn test_word_options_index_and_fallback_agree() -> Result<()> {
    let layout = crate::IndexLayout::from_field_names(["0", "1"]);
    let index_fields = [
        standard_index_field(101, true),
        standard_index_field(202, true),
    ];
    let mut writer =
        crate::TantivyIndexWriter::new_in_memory_with_index_fields(&index_fields, &layout)?;
    let title = Field::from_field_id(0);
    let body = Field::from_field_id(1);
    let documents = [
        ("recovery of database recovered recovery", "other"),
        ("database", "recovery"),
        ("other", "database recovery"),
        ("databases recovery", "other"),
        ("rec", "other"),
        ("ste", "other"),
        ("step", "other"),
        ("steps", "other"),
        ("store", "other"),
    ];
    for (a, b) in documents {
        writer.add_document_fields([(title, a), (body, b)])?;
    }
    let reader = crate::IndexReader::from_tantivy_index(writer.finalize()?)?;

    // Check constant scores independently of the shared index and fallback query.
    for (text, options, expected, bm25_terms, constant_score) in [
        (
            "database recovery",
            json!({"operator":"AND"}),
            vec![0, 2],
            4,
            None,
        ),
        (
            "database recovery",
            json!({"operator":"OR"}),
            vec![0, 1, 2, 3],
            4,
            None,
        ),
        (
            "database rec!!!",
            json!({"operator":"AND","last_as_prefix":true}),
            vec![0, 2],
            2,
            None,
        ),
        (
            "databse revov",
            json!({"operator":"AND","distance":1,"last_as_prefix":true}),
            vec![0, 2],
            0,
            Some(2.0),
        ),
        // A repeated whole token still contributes only once.
        (
            "databse databse revov",
            json!({"operator":"AND","distance":1,"last_as_prefix":true}),
            vec![0, 2],
            0,
            Some(2.0),
        ),
        (
            "rec",
            json!({"last_as_prefix":true}),
            vec![0, 1, 2, 3, 4],
            0,
            Some(1.0),
        ),
        (
            "revovery",
            json!({"distance":1}),
            vec![0, 1, 2, 3],
            0,
            Some(1.0),
        ),
        (
            "recoveryx",
            json!({"distance":1}),
            vec![0, 1, 2, 3],
            0,
            Some(1.0),
        ),
        // An adjacent swap costs two edits by default and one when enabled.
        ("reocvery", json!({"distance":1}), vec![], 0, None),
        (
            "reocvery",
            json!({"distance":1,"transpositions":true}),
            vec![0, 1, 2, 3],
            0,
            Some(1.0),
        ),
        (
            "reocvery",
            json!({"distance":2}),
            vec![0, 1, 2, 3],
            0,
            Some(1.0),
        ),
        // Apply the same edit rule to the final prefix and earlier words.
        (
            "dtaabase reocver",
            json!({"operator":"AND","distance":1,"transpositions":true,"last_as_prefix":true}),
            vec![0, 2],
            0,
            Some(2.0),
        ),
        (
            "reocver",
            json!({"distance":1,"last_as_prefix":true,"transpositions":false}),
            vec![],
            0,
            None,
        ),
        (
            "reocver",
            json!({"distance":2,"last_as_prefix":true}),
            vec![0, 1, 2, 3],
            0,
            Some(1.0),
        ),
        (
            "store",
            json!({"distance":1,"last_as_prefix":true}),
            vec![8],
            0,
            Some(1.0),
        ),
        ("store", json!({"distance":2}), vec![5, 8], 0, Some(1.0)),
        // Deleting "or" gives "ste". Appending "p" or "ps" must preserve that prefix match.
        (
            "store",
            json!({"distance":2,"last_as_prefix":true}),
            vec![5, 6, 7, 8],
            0,
            Some(1.0),
        ),
        (
            "rec rec",
            json!({"operator":"AND","last_as_prefix":true}),
            vec![4],
            2,
            None,
        ),
        (
            "!!!",
            json!({"operator":"AND","last_as_prefix":true}),
            vec![],
            0,
            None,
        ),
    ] {
        let info = word_info(
            text,
            vec![field_ref(101, "STANDARD_V1"), field_ref(202, "STANDARD_V1")],
            options,
        );
        let query = Query::new_with_index_layout(info, &index_fields, &layout)?;
        assert_eq!(query.bm25_terms().len(), bm25_terms, "{text}");
        let mut stats = Bm25Stats::empty(&query);
        reader.accumulate_bm25_stats(&query, &mut stats)?;
        query.prepare_bm25_once(stats)?;
        let mut hits = Vec::new();
        reader.search(&query, &mut hits)?;
        let mut ids = doc_ids(&hits);
        ids.sort_unstable();
        assert_eq!(ids, expected, "{text}");
        if let Some(expected_score) = constant_score {
            for hit in &hits {
                assert_eq!(hit.score, expected_score, "{text} in doc {}", hit.doc_id);
            }
        }

        let mut brute = crate::BruteScoredSearcher::new(&query)?;
        for (id, (a, b)) in documents.iter().enumerate() {
            let mut doc = tantivy::TantivyDocument::new();
            doc.add_text(title, *a);
            doc.add_text(body, *b);
            let evaluation = brute.evaluate_document(&doc)?;
            match hits.iter().find(|hit| hit.doc_id == id as u32) {
                Some(hit) => {
                    let DocumentEvaluation::Match(score) = evaluation else {
                        panic!("fallback missed {text} in doc {id}");
                    };
                    assert!((score - hit.score).abs() < 1e-5, "{text} in doc {id}");
                }
                None => assert_eq!(
                    evaluation,
                    DocumentEvaluation::NoMatch,
                    "{text} in doc {id}"
                ),
            }
        }
    }
    Ok(())
}

#[test]
fn test_word_automaton_budget_counts_analyzed_terms_per_field() -> Result<()> {
    let layout = crate::IndexLayout::from_field_names(["0", "1", "2"]);
    let fields = [101, 202, 303].map(|id| standard_index_field(id, true));
    let build = |text: &str, options| {
        let refs = fields
            .iter()
            .map(|field| field_ref(field.get_col_id(), "STANDARD_V1"))
            .collect();
        let mut info = word_info(text, refs, options);
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        Query::new_with_index_layout(info, &fields, &layout)
    };

    // Three distinct fuzzy terms cost 6 + 9 + 9 bytes in each of three fields.
    let text = "cloud database recovery RECOVERY";
    build(text, json!({"distance":1}))?;
    // A repeated final prefix is distinct. With distance zero only it is charged.
    build(text, json!({"last_as_prefix":true}))?;
    let err = build(text, json!({"distance":1,"last_as_prefix":true}))
        .err()
        .unwrap();
    assert!(err.to_string().contains("exceeds limit 72"), "{err}");
    Ok(())
}

#[test]
fn test_word_options_validate_metadata_and_every_field() {
    for options in [
        json!({"operator":"XOR"}),
        json!({"distance":3}),
        json!({"distance":-1}),
        json!({"transpositions":true}),
        json!({"distance":0,"transpositions":true,"last_as_prefix":true}),
        json!({"distance":1,"transpositions":1}),
        json!({"last_as_prefix":1}),
        json!({"boost":1}),
    ] {
        let info = word_info("ab", vec![field_ref(101, "STANDARD_V1")], options);
        assert!(Query::validate_info(&info).is_err());
    }
    let mut info = word_info(
        "abc",
        vec![field_ref(101, "STANDARD_V1")],
        json!({"distance":1}),
    );
    info.mut_match_expr()[0].set_sig(tipb::ScalarFuncSig::FtsMatchPrefix);
    assert!(Query::validate_info(&info).is_err());

    let layout = crate::IndexLayout::from_field_names(["0", "1"]);
    for (name, field) in [
        (
            "NGRAM_V1",
            ngram_index_field(202, 3, 3, "WORD", false, true),
        ),
        ("PATH_HIERARCHY_V1", path_index_field(202, "/", true)),
    ] {
        let fields = [standard_index_field(101, true), field];
        for options in [json!({"distance":1}), json!({"last_as_prefix":true})] {
            let info = word_info(
                "ab",
                vec![field_ref(101, "STANDARD_V1"), field_ref(202, name)],
                options,
            );
            let err = Query::new_with_index_layout(info, &fields, &layout)
                .err()
                .unwrap();
            assert!(err.to_string().contains(name), "{err}");
        }
    }
}
