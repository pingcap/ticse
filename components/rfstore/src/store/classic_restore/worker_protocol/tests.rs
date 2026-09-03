// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use serde_json::{Value, json};

use super::*;

const GOLDEN_REQUEST: &str = r#"{"task_spec":{"target_cluster_id":42,"region_id":1001,"region_epoch":{"conf_ver":2,"version":7},"api_version":"v1","source_backend":{"type":"s3","bucket":"backup"},"source_ssts":[{"name":"data/1_write.sst","length":1048576,"cf":"write","range":{"start":"dDA=","end":"dDE="},"cipher_iv":null,"rewrite_rule":{"old_key_prefix":"dA==","new_key_prefix":"dA==","new_timestamp":0}}]},"runtime_access":{}}"#;

const GOLDEN_RESULT: &str = r#"{"outputs":[{"file_id":123,"smallest":"AQID","biggest":"BAUG","meta_offset":4096}],"max_ts":100}"#;

fn valid_request_value() -> Value {
    serde_json::from_str(GOLDEN_REQUEST).unwrap()
}

fn decode_request(value: &Value) -> Result<PrepareTaskRequest, WorkerProtocolError> {
    decode_prepare_task_request(
        &serde_json::to_vec(value).unwrap(),
        PrepareRequestDecodePolicy::production(),
    )
}

fn assert_request_error(value: &Value, expected: WorkerProtocolErrorKind) {
    let error = decode_request(value).unwrap_err();
    assert_eq!(error.kind(), expected, "request: {value}");
}

fn assert_raw_request_error(raw: &str, expected: WorkerProtocolErrorKind) {
    let error =
        decode_prepare_task_request(raw.as_bytes(), PrepareRequestDecodePolicy::production())
            .unwrap_err();
    assert_eq!(error.kind(), expected, "request: {raw}");
}

fn assert_result_error(value: &Value, expected: WorkerProtocolErrorKind) {
    let error = decode_build_result(&serde_json::to_vec(value).unwrap()).unwrap_err();
    assert_eq!(error.kind(), expected, "result: {value}");
}

fn first_source_mut(request: &mut Value) -> &mut Value {
    &mut request["task_spec"]["source_ssts"][0]
}

fn encoded(bytes: &[u8]) -> String {
    base64::encode_config(bytes, base64::STANDARD)
}

#[test]
fn request_golden_vector_round_trips_canonically() {
    let request = decode_prepare_task_request(
        GOLDEN_REQUEST.as_bytes(),
        PrepareRequestDecodePolicy::production(),
    )
    .unwrap();

    assert_eq!(
        encode_prepare_task_request(&request).unwrap(),
        GOLDEN_REQUEST.as_bytes(),
    );
    assert_eq!(request.task_spec().target_cluster_id(), 42);
    assert_eq!(request.task_spec().region_id(), 1001);
    assert_eq!(request.task_spec().region_epoch().conf_ver(), 2);
    assert_eq!(request.task_spec().region_epoch().version(), 7);
    assert_eq!(request.task_spec().api_version(), ApiVersion::V1);
    assert_eq!(request.task_spec().total_source_bytes(), 1_048_576);
    assert!(request.runtime_access().source_credentials().is_none());
    assert!(request.runtime_access().cipher().is_none());

    let reordered = r#"
        {
          "runtime_access": {},
          "task_spec": {
            "source_ssts": [{
              "rewrite_rule": {
                "new_timestamp": 0,
                "new_key_prefix": "dA==",
                "old_key_prefix": "dA=="
              },
              "cipher_iv": null,
              "range": {"end": "dDE=", "start": "dDA="},
              "cf": "write",
              "length": 1048576,
              "name": "data/1_write.sst"
            }],
            "source_backend": {"bucket": "backup", "type": "s3"},
            "api_version": "v1",
            "region_epoch": {"version": 7, "conf_ver": 2},
            "region_id": 1001,
            "target_cluster_id": 42
          }
        }
    "#;
    let reordered = decode_prepare_task_request(
        reordered.as_bytes(),
        PrepareRequestDecodePolicy::production(),
    )
    .unwrap();
    assert_eq!(reordered, request);
}

#[test]
fn result_golden_vector_round_trips_canonically() {
    let result = decode_build_result(GOLDEN_RESULT.as_bytes()).unwrap();

    assert_eq!(
        encode_build_result(&result).unwrap(),
        GOLDEN_RESULT.as_bytes(),
    );
    assert_eq!(result.max_ts(), 100);
    assert_eq!(result.outputs().len(), 1);
    assert_eq!(result.outputs()[0].file_id(), 123);
    assert_eq!(result.outputs()[0].smallest(), &[1, 2, 3]);
    assert_eq!(result.outputs()[0].biggest(), &[4, 5, 6]);
    assert_eq!(result.outputs()[0].meta_offset(), 4096);

    let reordered = r#"
        {"max_ts":100,"outputs":[{
          "meta_offset":4096,
          "biggest":"BAUG",
          "smallest":"AQID",
          "file_id":123
        }]}
    "#;
    assert_eq!(decode_build_result(reordered.as_bytes()).unwrap(), result);
}

#[test]
fn request_rejects_unknown_duplicate_and_missing_fields_at_every_level() {
    let base = valid_request_value();
    let mut cases = Vec::new();

    let mut value = base.clone();
    value["unknown"] = json!(true);
    cases.push(("unknown top-level field", value));

    let mut value = base.clone();
    value["task_spec"]["region_epoch"]["unknown"] = json!(true);
    cases.push(("unknown nested field", value));

    let mut value = base.clone();
    first_source_mut(&mut value)["range"]["unknown"] = json!(true);
    cases.push(("unknown deeply nested field", value));

    let mut value = base.clone();
    value.as_object_mut().unwrap().remove("runtime_access");
    cases.push(("missing top-level field", value));

    let mut value = base.clone();
    value["task_spec"]
        .as_object_mut()
        .unwrap()
        .remove("region_epoch");
    cases.push(("missing nested field", value));

    let mut value = base.clone();
    first_source_mut(&mut value)
        .as_object_mut()
        .unwrap()
        .remove("rewrite_rule");
    cases.push(("missing deeply nested field", value));

    for (name, value) in cases {
        let error = decode_request(&value).unwrap_err();
        assert_eq!(error.kind(), WorkerProtocolErrorKind::Malformed, "{name}");
    }

    for (name, duplicate) in [
        (
            "top level",
            GOLDEN_REQUEST.replacen(
                r#""runtime_access":{}"#,
                r#""runtime_access":{},"runtime_access":{}"#,
                1,
            ),
        ),
        (
            "nested object",
            GOLDEN_REQUEST.replacen(
                r#""region_id":1001"#,
                r#""region_id":1001,"region_id":1001"#,
                1,
            ),
        ),
        (
            "deeply nested object",
            GOLDEN_REQUEST.replacen(
                r#""name":"data/1_write.sst""#,
                r#""name":"data/1_write.sst","name":"other.sst""#,
                1,
            ),
        ),
    ] {
        let error = decode_prepare_task_request(
            duplicate.as_bytes(),
            PrepareRequestDecodePolicy::production(),
        )
        .unwrap_err();
        assert_eq!(error.kind(), WorkerProtocolErrorKind::Malformed, "{name}");
    }
}

#[test]
fn result_and_error_response_reject_unknown_duplicate_and_missing_fields() {
    for raw in [
        r#"{"outputs":[],"max_ts":0,"unknown":true}"#,
        r#"{"outputs":[],"outputs":[],"max_ts":0}"#,
        r#"{"outputs":[]}"#,
        r#"{"outputs":[{"file_id":1,"smallest":"YQ==","biggest":"Yg==","meta_offset":1,"unknown":true}],"max_ts":1}"#,
        r#"{"outputs":[{"file_id":1,"smallest":"YQ==","biggest":"Yg=="}],"max_ts":1}"#,
    ] {
        assert_eq!(
            decode_build_result(raw.as_bytes()).unwrap_err().kind(),
            WorkerProtocolErrorKind::Malformed,
            "{raw}",
        );
    }

    for raw in [
        r#"{"error":"safe","unknown":true}"#,
        r#"{"error":"safe","error":"other"}"#,
        r#"{}"#,
    ] {
        assert_eq!(
            decode_error_response(raw.as_bytes()).unwrap_err().kind(),
            WorkerProtocolErrorKind::Malformed,
            "{raw}",
        );
    }
}

#[test]
fn required_nullable_fields_distinguish_missing_null_and_value() {
    let mut nulls = valid_request_value();
    first_source_mut(&mut nulls)["range"]["start"] = Value::Null;
    first_source_mut(&mut nulls)["range"]["end"] = Value::Null;
    first_source_mut(&mut nulls)["cipher_iv"] = Value::Null;
    decode_request(&nulls).unwrap();

    for field in ["start", "end"] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["range"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let mut value = valid_request_value();
    first_source_mut(&mut value)
        .as_object_mut()
        .unwrap()
        .remove("cipher_iv");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut value = valid_request_value();
    first_source_mut(&mut value)["range"]["start"] = json!("");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
}

#[test]
fn optional_fields_must_be_omitted_instead_of_null_or_empty() {
    let base = valid_request_value();
    for field in ["endpoint", "region", "prefix", "provider"] {
        let mut value = base.clone();
        value["task_spec"]["source_backend"][field] = Value::Null;
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

        value["task_spec"]["source_backend"][field] = json!("");
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let mut value = base.clone();
    value["task_spec"]["source_backend"]["force_path_style"] = Value::Null;
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    for field in ["source_credentials", "cipher"] {
        let mut value = base.clone();
        value["runtime_access"][field] = Value::Null;
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let mut value = base.clone();
    value["runtime_access"]["source_credentials"] = json!({
        "type": "s3",
        "access_key": "access",
        "secret_access_key": "secret",
        "session_token": null,
    });
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    value["runtime_access"]["source_credentials"]["session_token"] = json!("");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
}

#[test]
fn unsigned_integers_round_trip_without_precision_loss() {
    let mut request = valid_request_value();
    request["task_spec"]["target_cluster_id"] = json!(u64::MAX);
    request["task_spec"]["region_id"] = json!(u64::MAX);
    request["task_spec"]["region_epoch"]["conf_ver"] = json!(u64::MAX);
    request["task_spec"]["region_epoch"]["version"] = json!(u64::MAX);
    first_source_mut(&mut request)["length"] = json!(u64::MAX);
    first_source_mut(&mut request)["rewrite_rule"]["new_timestamp"] = json!(u64::MAX);

    let decoded = decode_request(&request).unwrap();
    assert_eq!(decoded.task_spec().target_cluster_id(), u64::MAX);
    assert_eq!(decoded.task_spec().region_id(), u64::MAX);
    assert_eq!(decoded.task_spec().total_source_bytes(), u64::MAX);
    assert_eq!(
        decoded.task_spec().source_ssts()[0]
            .rewrite_rule()
            .new_timestamp(),
        u64::MAX,
    );
    assert!(
        String::from_utf8(encode_prepare_task_request(&decoded).unwrap())
            .unwrap()
            .contains("18446744073709551615")
    );

    let result = decode_build_result(
        br#"{"outputs":[{"file_id":18446744073709551615,"smallest":"","biggest":"","meta_offset":4294967295}],"max_ts":18446744073709551615}"#,
    )
    .unwrap();
    assert_eq!(result.outputs()[0].file_id(), u64::MAX);
    assert_eq!(result.outputs()[0].meta_offset(), u32::MAX);
    assert_eq!(result.max_ts(), u64::MAX);
}

#[test]
fn unsigned_integer_fields_reject_non_integer_or_out_of_range_values() {
    for replacement in ["-1", "1.5", r#""1""#, "18446744073709551616"] {
        let raw = GOLDEN_REQUEST.replacen("1001", replacement, 1);
        assert_raw_request_error(&raw, WorkerProtocolErrorKind::Malformed);
    }

    for raw in [
        r#"{"outputs":[{"file_id":-1,"smallest":"","biggest":"","meta_offset":1}],"max_ts":0}"#,
        r#"{"outputs":[{"file_id":1.5,"smallest":"","biggest":"","meta_offset":1}],"max_ts":0}"#,
        r#"{"outputs":[{"file_id":"1","smallest":"","biggest":"","meta_offset":1}],"max_ts":0}"#,
        r#"{"outputs":[{"file_id":18446744073709551616,"smallest":"","biggest":"","meta_offset":1}],"max_ts":0}"#,
        r#"{"outputs":[{"file_id":1,"smallest":"","biggest":"","meta_offset":4294967296}],"max_ts":0}"#,
    ] {
        assert_eq!(
            decode_build_result(raw.as_bytes()).unwrap_err().kind(),
            WorkerProtocolErrorKind::Malformed,
            "{raw}",
        );
    }
}

#[test]
fn new_timestamp_is_required_and_round_trips() {
    let mut request = valid_request_value();
    first_source_mut(&mut request)["rewrite_rule"]["new_timestamp"] = json!(123456789_u64);
    let decoded = decode_request(&request).unwrap();
    assert_eq!(
        decoded.task_spec().source_ssts()[0]
            .rewrite_rule()
            .new_timestamp(),
        123456789,
    );

    first_source_mut(&mut request)["rewrite_rule"]
        .as_object_mut()
        .unwrap()
        .remove("new_timestamp");
    assert_request_error(&request, WorkerProtocolErrorKind::Malformed);
}

#[test]
fn byte_fields_require_canonical_padded_standard_base64() {
    for (wire, expected) in [
        ("AQI=", &[1_u8, 2][..]),
        ("/w==", &[0xff][..]),
        ("", &[][..]),
    ] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["rewrite_rule"]["old_key_prefix"] = json!(wire);
        let request = decode_request(&value).unwrap();
        assert_eq!(
            request.task_spec().source_ssts()[0]
                .rewrite_rule()
                .old_key_prefix(),
            expected,
        );
    }

    for wire in ["AQI", "_w==", "%%%", "AQI=\n"] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["rewrite_rule"]["old_key_prefix"] = json!(wire);
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let oversized = encoded(&vec![0; MAX_KEY_BYTES + 1]);
    let mut value = valid_request_value();
    first_source_mut(&mut value)["rewrite_rule"]["old_key_prefix"] = json!(oversized);
    assert_request_error(&value, WorkerProtocolErrorKind::TooLarge);

    for wire in ["AQI", "_w==", "%%%"] {
        let value = json!({
            "outputs": [{
                "file_id": 1,
                "smallest": wire,
                "biggest": "BAUG",
                "meta_offset": 1,
            }],
            "max_ts": 1,
        });
        assert_result_error(&value, WorkerProtocolErrorKind::Malformed);
    }
}

#[test]
fn credentials_support_ambient_identity_or_one_complete_temporary_key_pair() {
    let ambient = decode_request(&valid_request_value()).unwrap();
    assert!(ambient.runtime_access().source_credentials().is_none());

    for session_token in [None, Some("temporary-token")] {
        let mut value = valid_request_value();
        let mut credentials = json!({
            "type": "s3",
            "access_key": "temporary-access",
            "secret_access_key": "temporary-secret",
        });
        if let Some(token) = session_token {
            credentials["session_token"] = json!(token);
        }
        value["runtime_access"]["source_credentials"] = credentials;
        let request = decode_request(&value).unwrap();
        let credentials = request.runtime_access().source_credentials().unwrap();
        assert_eq!(credentials.access_key(), "temporary-access");
        assert_eq!(credentials.secret_access_key(), "temporary-secret");
        assert_eq!(credentials.session_token(), session_token);
    }

    for credentials in [
        json!({"type": "s3", "access_key": "access"}),
        json!({"type": "s3", "secret_access_key": "secret"}),
        json!({"type": "s3", "session_token": "token"}),
        json!({"type": "s3", "access_key": "", "secret_access_key": "secret"}),
        json!({"type": "s3", "access_key": "access", "secret_access_key": ""}),
    ] {
        let mut value = valid_request_value();
        value["runtime_access"]["source_credentials"] = credentials;
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    for forbidden in ["role_arn", "external_id", "profile"] {
        let mut value = valid_request_value();
        let mut credentials = json!({
            "type": "s3",
            "access_key": "access",
            "secret_access_key": "secret",
        });
        credentials[forbidden] = json!("forbidden");
        value["runtime_access"]["source_credentials"] = credentials;
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let mut value = valid_request_value();
    value["runtime_access"]["source_credentials"] = json!({
        "type": "gcs",
        "access_key": "access",
        "secret_access_key": "secret",
    });
    assert_request_error(&value, WorkerProtocolErrorKind::Unsupported);
}

#[test]
fn cipher_and_iv_must_be_present_together_with_exact_algorithm_lengths() {
    for (cipher_type, key_len) in [
        ("aes128_ctr", 16),
        ("aes192_ctr", 24),
        ("aes256_ctr", 32),
        ("sm4_ctr", 16),
    ] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["cipher_iv"] = json!(encoded(&[7; 16]));
        value["runtime_access"]["cipher"] = json!({
            "type": cipher_type,
            "key": encoded(&vec![3; key_len]),
        });
        let request = decode_request(&value).unwrap();
        assert_eq!(
            request.runtime_access().cipher().unwrap().key().len(),
            key_len
        );
        assert_eq!(
            request.task_spec().source_ssts()[0].cipher_iv(),
            Some(&[7; 16][..])
        );
    }

    let mut value = valid_request_value();
    first_source_mut(&mut value)["cipher_iv"] = json!(encoded(&[7; 16]));
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut value = valid_request_value();
    value["runtime_access"]["cipher"] = json!({"type": "aes128_ctr", "key": encoded(&[3; 16])});
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    for key_len in [0, 15, 17] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["cipher_iv"] = json!(encoded(&[7; 16]));
        value["runtime_access"]["cipher"] = json!({
            "type": "aes128_ctr",
            "key": encoded(&vec![3; key_len]),
        });
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let mut value = valid_request_value();
    first_source_mut(&mut value)["cipher_iv"] = json!(encoded(&[7; 16]));
    value["runtime_access"]["cipher"] = json!({"type": "unsupported", "key": encoded(&[3; 16])});
    assert_request_error(&value, WorkerProtocolErrorKind::Unsupported);
}

#[test]
fn malformed_documents_and_oversized_bodies_are_rejected_before_domain_use() {
    for raw in [
        &b""[..],
        &b"   "[..],
        &b"{"[..],
        &b"null"[..],
        &b"[]"[..],
        &b"true"[..],
        &[0xff][..],
    ] {
        assert_eq!(
            decode_prepare_task_request(raw, PrepareRequestDecodePolicy::production())
                .unwrap_err()
                .kind(),
            WorkerProtocolErrorKind::Malformed,
        );
    }

    let escaped_duplicate = GOLDEN_REQUEST.replacen(
        r#""runtime_access":{}"#,
        r#""runtime_access":{},"runtime\u005faccess":{}"#,
        1,
    );
    assert_raw_request_error(&escaped_duplicate, WorkerProtocolErrorKind::Malformed);

    let oversized = vec![b' '; MAX_PREPARE_REQUEST_BYTES + 1];
    assert_eq!(
        decode_prepare_task_request(&oversized, PrepareRequestDecodePolicy::production())
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
    let oversized = vec![b' '; MAX_BUILD_RESULT_BYTES + 1];
    assert_eq!(
        decode_build_result(&oversized).unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn task_spec_enforces_identity_epoch_source_and_length_invariants() {
    for path in [
        &["task_spec", "target_cluster_id"][..],
        &["task_spec", "region_id"][..],
        &["task_spec", "region_epoch", "conf_ver"][..],
        &["task_spec", "region_epoch", "version"][..],
    ] {
        let mut value = valid_request_value();
        let mut field = &mut value;
        for component in &path[..path.len() - 1] {
            field = &mut field[*component];
        }
        field[path[path.len() - 1]] = json!(0);
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let mut value = valid_request_value();
    value["task_spec"]["api_version"] = json!("v2");
    assert_eq!(
        decode_request(&value).unwrap().task_spec().api_version(),
        ApiVersion::V2
    );
    value["task_spec"]["api_version"] = json!("v3");
    assert_request_error(&value, WorkerProtocolErrorKind::Unsupported);

    let mut value = valid_request_value();
    value["task_spec"]["source_ssts"] = json!([]);
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let source = first_source_mut(&mut valid_request_value()).clone();
    let mut default = source.clone();
    default["cf"] = json!("default");
    default["name"] = json!("data/1_default.sst");

    let mut value = valid_request_value();
    value["task_spec"]["source_ssts"] = json!([default.clone()]);
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    value["task_spec"]["source_ssts"] = json!([default.clone(), source.clone()]);
    decode_request(&value).unwrap();

    let mut same_name_default = default.clone();
    same_name_default["name"] = source["name"].clone();
    value["task_spec"]["source_ssts"] = json!([same_name_default, source.clone()]);
    decode_request(&value).unwrap();

    value["task_spec"]["source_ssts"] = json!([source.clone(), source.clone()]);
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut maximal = source.clone();
    maximal["length"] = json!(u64::MAX);
    let mut one_more = default;
    one_more["length"] = json!(1);
    value["task_spec"]["source_ssts"] = json!([maximal, one_more]);
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut value = valid_request_value();
    value["task_spec"]["source_ssts"] = Value::Array(vec![source; MAX_SOURCE_SSTS + 1]);
    assert_request_error(&value, WorkerProtocolErrorKind::TooLarge);
}

#[test]
fn source_names_ranges_and_rewrite_rules_are_validated_as_bytes() {
    let mut value = valid_request_value();
    first_source_mut(&mut value)["name"] = json!("nested/备份/write.sst");
    decode_request(&value).unwrap();

    first_source_mut(&mut value)["name"] = json!("a".repeat(MAX_STRING_COMPONENT_BYTES));
    decode_request(&value).unwrap();
    first_source_mut(&mut value)["name"] = json!("a".repeat(MAX_STRING_COMPONENT_BYTES + 1));
    assert_request_error(&value, WorkerProtocolErrorKind::TooLarge);

    for name in ["", "/a", "a/", "a//b", "a/./b", "a/../b", "a\\b", "a\0b"] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["name"] = json!(name);
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    for (start, end) in [(b"same".as_slice(), b"same".as_slice()), (b"z", b"a")] {
        let mut value = valid_request_value();
        first_source_mut(&mut value)["range"]["start"] = json!(encoded(start));
        first_source_mut(&mut value)["range"]["end"] = json!(encoded(end));
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    // The wire spelling orders "/w==" before "AA==", while the decoded
    // bytes order 0xff after 0x00. Validation must use decoded bytes.
    let mut value = valid_request_value();
    first_source_mut(&mut value)["range"]["start"] = json!("/w==");
    first_source_mut(&mut value)["range"]["end"] = json!("AA==");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut value = valid_request_value();
    first_source_mut(&mut value)["range"]["start"] = json!(encoded(b"unrelated/a"));
    first_source_mut(&mut value)["range"]["end"] = json!(encoded(b"unrelated/z"));
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut value = valid_request_value();
    first_source_mut(&mut value)["range"]["start"] = json!(encoded(b"a"));
    first_source_mut(&mut value)["range"]["end"] = json!(encoded(b"b"));
    first_source_mut(&mut value)["rewrite_rule"]["old_key_prefix"] = json!("");
    first_source_mut(&mut value)["rewrite_rule"]["new_key_prefix"] = json!("");
    decode_request(&value).unwrap();
}

#[test]
fn s3_backend_enforces_namespace_and_endpoint_constraints() {
    let mut value = valid_request_value();
    value["task_spec"]["source_backend"]["provider"] = json!("minio");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    value["task_spec"]["source_backend"]["endpoint"] = json!("http://minio:9000/path");
    value["task_spec"]["source_backend"]["force_path_style"] = json!(true);
    decode_request(&value).unwrap();

    for endpoint in [
        "relative",
        "ftp://host",
        "http:///missing-host",
        "http://user@host",
        "http://@host",
        "http://host?query=yes",
        "http://host#fragment",
    ] {
        let mut value = valid_request_value();
        value["task_spec"]["source_backend"]["endpoint"] = json!(endpoint);
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    for field in ["bucket", "region"] {
        let mut value = valid_request_value();
        value["task_spec"]["source_backend"][field] = json!("");
        assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
        value["task_spec"]["source_backend"][field] =
            json!("x".repeat(MAX_STRING_COMPONENT_BYTES + 1));
        assert_request_error(&value, WorkerProtocolErrorKind::TooLarge);
    }

    let mut value = valid_request_value();
    value["task_spec"]["source_backend"]
        .as_object_mut()
        .unwrap()
        .remove("bucket");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);

    let mut value = valid_request_value();
    value["task_spec"]["source_backend"]["path"] = json!("/tmp/not-s3");
    assert_request_error(&value, WorkerProtocolErrorKind::Malformed);
}

#[test]
fn local_backend_requires_a_trusted_test_policy_and_safe_absolute_path() {
    let local_request = |path: &str| {
        let mut value = valid_request_value();
        value["task_spec"]["source_backend"] = json!({"type": "local", "path": path});
        value
    };

    let value = local_request("/tmp/classic-restore/fixture");
    assert_eq!(
        decode_request(&value).unwrap_err().kind(),
        WorkerProtocolErrorKind::Unsupported,
    );
    decode_prepare_task_request(
        &serde_json::to_vec(&value).unwrap(),
        PrepareRequestDecodePolicy::with_test_local_source(),
    )
    .unwrap();

    for path in [
        "relative/path",
        "/tmp/./fixture",
        "/tmp/../fixture",
        "/tmp/a\0b",
    ] {
        let value = local_request(path);
        assert_eq!(
            decode_prepare_task_request(
                &serde_json::to_vec(&value).unwrap(),
                PrepareRequestDecodePolicy::with_test_local_source(),
            )
            .unwrap_err()
            .kind(),
            WorkerProtocolErrorKind::Malformed,
            "path: {path}",
        );
    }

    let mut value = local_request("/tmp/fixture");
    value["runtime_access"]["source_credentials"] = json!({
        "type": "s3",
        "access_key": "access",
        "secret_access_key": "secret",
    });
    assert_eq!(
        decode_prepare_task_request(
            &serde_json::to_vec(&value).unwrap(),
            PrepareRequestDecodePolicy::with_test_local_source(),
        )
        .unwrap_err()
        .kind(),
        WorkerProtocolErrorKind::Malformed,
    );

    let mut value = local_request("/tmp/fixture");
    value["task_spec"]["source_backend"]["bucket"] = json!("backup");
    assert_eq!(
        decode_prepare_task_request(
            &serde_json::to_vec(&value).unwrap(),
            PrepareRequestDecodePolicy::with_test_local_source(),
        )
        .unwrap_err()
        .kind(),
        WorkerProtocolErrorKind::Malformed,
    );
}

#[test]
fn runtime_access_uses_a_decoded_aggregate_budget() {
    let access_key = "a".repeat(MAX_RUNTIME_ACCESS_BYTES - "s3".len() - 1);
    let credentials = S3Credentials::new(access_key, "s".to_owned(), None).unwrap();
    RuntimeAccess::new(Some(credentials), None).unwrap();

    let access_key = "a".repeat(MAX_RUNTIME_ACCESS_BYTES - "s3".len());
    let credentials = S3Credentials::new(access_key, "s".to_owned(), None).unwrap();
    assert_eq!(
        RuntimeAccess::new(Some(credentials), None)
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn request_encoder_stops_at_the_encoded_body_limit() {
    let rewrite = RewriteRule::new(vec![1; MAX_KEY_BYTES], vec![2; MAX_KEY_BYTES], 0).unwrap();
    let range = KeyRange::new(None, None).unwrap();
    let sources = (0..1_000)
        .map(|index| {
            SourceSst::new(
                format!("data/{index}.sst"),
                1,
                SourceCf::Write,
                range.clone(),
                None,
                rewrite.clone(),
            )
            .unwrap()
        })
        .collect();
    let task = TaskSpec::new(
        1,
        1,
        RegionEpoch::new(1, 1).unwrap(),
        ApiVersion::V1,
        SourceBackend::s3(
            S3SourceBackend::new(None, None, "bucket".to_owned(), None, false, None).unwrap(),
        ),
        sources,
    )
    .unwrap();
    let request = PrepareTaskRequest::new(task, RuntimeAccess::default()).unwrap();

    assert_eq!(
        encode_prepare_task_request(&request).unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn build_result_enforces_descriptor_order_identity_and_limits() {
    let valid = json!({
        "outputs": [
            {"file_id": 1, "smallest": "YQ==", "biggest": "YQ==", "meta_offset": 1},
            {"file_id": 2, "smallest": "Yg==", "biggest": "Yw==", "meta_offset": 2}
        ],
        "max_ts": 0
    });
    decode_build_result(&serde_json::to_vec(&valid).unwrap()).unwrap();

    let cases = [
        json!({"outputs": [], "max_ts": 1}),
        json!({"outputs": [{"file_id": 0, "smallest": "YQ==", "biggest": "Yg==", "meta_offset": 1}], "max_ts": 0}),
        json!({"outputs": [{"file_id": 1, "smallest": "YQ==", "biggest": "Yg==", "meta_offset": 0}], "max_ts": 0}),
        json!({"outputs": [{"file_id": 1, "smallest": "Yg==", "biggest": "YQ==", "meta_offset": 1}], "max_ts": 0}),
        json!({"outputs": [
            {"file_id": 1, "smallest": "YQ==", "biggest": "Yg==", "meta_offset": 1},
            {"file_id": 1, "smallest": "Yw==", "biggest": "ZA==", "meta_offset": 2}
        ], "max_ts": 0}),
        json!({"outputs": [
            {"file_id": 1, "smallest": "YQ==", "biggest": "Yw==", "meta_offset": 1},
            {"file_id": 2, "smallest": "Yw==", "biggest": "ZA==", "meta_offset": 2}
        ], "max_ts": 0}),
        json!({"outputs": [
            {"file_id": 1, "smallest": "Yw==", "biggest": "ZA==", "meta_offset": 1},
            {"file_id": 2, "smallest": "YQ==", "biggest": "Yg==", "meta_offset": 2}
        ], "max_ts": 0}),
    ];
    for value in cases {
        assert_result_error(&value, WorkerProtocolErrorKind::Malformed);
    }

    let oversized = encoded(&vec![0; MAX_KEY_BYTES + 1]);
    let value = json!({
        "outputs": [{"file_id": 1, "smallest": oversized, "biggest": encoded(&vec![1; MAX_KEY_BYTES + 1]), "meta_offset": 1}],
        "max_ts": 0
    });
    assert_result_error(&value, WorkerProtocolErrorKind::TooLarge);

    let descriptor = BuiltSst::new(1, Vec::new(), Vec::new(), 1).unwrap();
    assert_eq!(
        BuildResult::new(vec![descriptor; MAX_BUILD_OUTPUTS + 1], 0)
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn build_result_builder_checks_slots_aggregation_and_failure_atomicity() {
    let mut builder = BuildResultBuilder::new();
    builder
        .push(
            BuiltSst::new(1, b"a".to_vec(), b"a".to_vec(), 1).unwrap(),
            9,
        )
        .unwrap();
    builder
        .push(
            BuiltSst::new(2, b"b".to_vec(), b"b".to_vec(), 2).unwrap(),
            3,
        )
        .unwrap();
    builder
        .push(
            BuiltSst::new(3, b"c".to_vec(), b"c".to_vec(), 3).unwrap(),
            12,
        )
        .unwrap();

    assert_eq!(
        builder
            .push(
                BuiltSst::new(3, b"d".to_vec(), b"d".to_vec(), 4).unwrap(),
                99
            )
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::Malformed,
    );
    assert_eq!(
        builder
            .push(
                BuiltSst::new(4, b"b".to_vec(), b"b".to_vec(), 4).unwrap(),
                99
            )
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::Malformed,
    );
    let result = builder.finish();
    assert_eq!(result.outputs().len(), 3);
    assert_eq!(result.max_ts(), 12);
    assert!(encode_build_result(&result).unwrap().len() <= MAX_BUILD_RESULT_BYTES);

    let descriptor = BuiltSst::new(1, Vec::new(), Vec::new(), 1).unwrap();
    let full = BuildResultBuilder {
        outputs: vec![descriptor; MAX_BUILD_OUTPUTS],
        file_ids: HashSet::new(),
        encoded_output_bytes: 0,
        max_ts: 0,
    };
    assert_eq!(
        full.ensure_output_slot().unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn builder_rejects_an_oversized_response_without_retaining_the_last_output() {
    let mut builder = BuildResultBuilder::new();
    let mut rejected = false;
    for index in 0u16..2_000 {
        let mut key = index.to_be_bytes().to_vec();
        key.resize(MAX_KEY_BYTES, 0);
        let output = BuiltSst::new(u64::from(index) + 1, key.clone(), key, 1).unwrap();
        match builder.push(output, u64::from(index)) {
            Ok(()) => {}
            Err(error) => {
                assert_eq!(error.kind(), WorkerProtocolErrorKind::TooLarge);
                rejected = true;
                break;
            }
        }
    }
    assert!(rejected, "test data must cross the response budget");

    let result = builder.finish();
    let encoded = encode_build_result(&result).unwrap();
    assert!(encoded.len() <= MAX_BUILD_RESULT_BYTES);
    assert_eq!(decode_build_result(&encoded).unwrap(), result);
}

#[test]
fn error_response_is_strict_bounded_and_redacted_in_debug() {
    let response = ErrorResponse::from_safe_message("safe diagnostic").unwrap();
    assert_eq!(
        encode_error_response(&response).unwrap(),
        br#"{"error":"safe diagnostic"}"#,
    );
    assert_eq!(
        decode_error_response(br#"{"error":"safe diagnostic"}"#).unwrap(),
        response
    );

    for raw in [
        r#"{"error":null}"#,
        r#"{"error":1}"#,
        r#"{"error":""}"#,
        r#"{"error":"safe","unknown":true}"#,
        r#"{"error":"safe","error":"other"}"#,
    ] {
        assert_eq!(
            decode_error_response(raw.as_bytes()).unwrap_err().kind(),
            WorkerProtocolErrorKind::Malformed,
        );
    }

    let error_len = MAX_ERROR_RESPONSE_BYTES - r#"{"error":""}"#.len();
    let at_limit = format!(r#"{{"error":"{}"}}"#, "a".repeat(error_len));
    assert_eq!(at_limit.len(), MAX_ERROR_RESPONSE_BYTES);
    decode_error_response(at_limit.as_bytes()).unwrap();
    let over_limit = format!(r#"{{"error":"{}"}}"#, "a".repeat(error_len + 1));
    assert_eq!(
        decode_error_response(over_limit.as_bytes())
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::TooLarge,
    );

    let response = decode_error_response(br#"{"error":"diagnostic-secret-sentinel"}"#).unwrap();
    assert!(!format!("{response:?}").contains("diagnostic-secret-sentinel"));
}

#[test]
fn debug_and_protocol_errors_do_not_expose_request_or_result_values() {
    let mut value = valid_request_value();
    first_source_mut(&mut value)["name"] = json!("path/object-name-sentinel.sst");
    first_source_mut(&mut value)["range"]["start"] = json!(encoded(b"new/range-start-sentinel"));
    first_source_mut(&mut value)["range"]["end"] = json!(encoded(b"new/range-z-sentinel"));
    first_source_mut(&mut value)["rewrite_rule"]["old_key_prefix"] =
        json!(encoded(b"old/rewrite-secret-sentinel"));
    first_source_mut(&mut value)["rewrite_rule"]["new_key_prefix"] = json!(encoded(b"new/"));
    first_source_mut(&mut value)["cipher_iv"] = json!(encoded(b"iv-secret-123456"));
    value["runtime_access"]["source_credentials"] = json!({
        "type": "s3",
        "access_key": "access-key-sentinel",
        "secret_access_key": "secret-key-sentinel",
        "session_token": "session-token-sentinel",
    });
    value["runtime_access"]["cipher"] = json!({
        "type": "aes128_ctr",
        "key": encoded(b"cipher-secret-16"),
    });
    let request = decode_request(&value).unwrap();

    let mut debug = format!("{request:?}");
    debug.push_str(&format!("{:?}", request.task_spec().source_ssts()[0]));
    debug.push_str(&format!("{:?}", request.task_spec().source_backend()));
    debug.push_str(&format!("{:?}", request.runtime_access()));
    debug.push_str(&format!(
        "{:?}",
        request.runtime_access().source_credentials().unwrap()
    ));
    debug.push_str(&format!("{:?}", request.runtime_access().cipher().unwrap()));
    for secret in [
        "object-name-sentinel",
        "range-start-sentinel",
        "rewrite-secret-sentinel",
        "access-key-sentinel",
        "secret-key-sentinel",
        "session-token-sentinel",
        "cipher-secret-16",
    ] {
        assert!(
            !debug.contains(secret),
            "debug leaked {}: {}",
            secret,
            debug
        );
        assert!(
            !debug.contains(&encoded(secret.as_bytes())),
            "debug leaked encoded {}",
            secret,
        );
    }

    let built = BuiltSst::new(
        1,
        b"result-smallest-sentinel".to_vec(),
        b"result-z-sentinel".to_vec(),
        1,
    )
    .unwrap();
    let mut builder = BuildResultBuilder::new();
    builder.push(built.clone(), 1).unwrap();
    let result = BuildResult::new(vec![built.clone()], 1).unwrap();
    let result_debug = format!("{built:?} {builder:?} {result:?}");
    assert!(!result_debug.contains("result-smallest-sentinel"));
    assert!(!result_debug.contains("result-z-sentinel"));

    let raw = GOLDEN_REQUEST.replacen(
        r#""runtime_access":{}"#,
        r#""runtime_access":{},"attacker-secret-field":true"#,
        1,
    );
    let error =
        decode_prepare_task_request(raw.as_bytes(), PrepareRequestDecodePolicy::production())
            .unwrap_err();
    assert!(!format!("{error}").contains("attacker-secret-field"));
    assert!(!format!("{error:?}").contains("attacker-secret-field"));
    assert!(std::error::Error::source(&error).is_none());
}
