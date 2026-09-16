// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use serde_json::{Value, json};

use super::*;

const GOLDEN_REQUEST: &str = r#"{
  "task_spec": {
    "target_cluster_id": 42,
    "region_id": 1001,
    "region_epoch": {"conf_ver": 2, "version": 7},
    "api_version": "v1",
    "source_backend": {"type": "s3", "bucket": "backup"},
    "source_ssts": [{
      "name": "data/1_write.sst",
      "length": 1048576,
      "cf": "write",
      "range": {"start": "dDA=", "end": "dDE="},
      "cipher_iv": null,
      "rewrite_rule": {
        "old_key_prefix": "dA==",
        "new_key_prefix": "dA==",
        "new_timestamp": 0
      }
    }]
  },
  "runtime_access": {}
}"#;

const GOLDEN_RESULT: &str = r#"{
  "outputs": [{
    "file_id": 123,
    "smallest": "AQID",
    "biggest": "BAUG",
    "meta_offset": 4096
  }],
  "max_ts": 100
}"#;

fn request_value() -> Value {
    serde_json::from_str(GOLDEN_REQUEST).unwrap()
}

fn decode_request(value: &Value) -> Result<PrepareTaskRequest, WorkerProtocolError> {
    decode_prepare_task_request(
        &serde_json::to_vec(value).unwrap(),
        PrepareRequestDecodePolicy::production(),
    )
}

fn request_error(value: &Value) -> WorkerProtocolErrorKind {
    decode_request(value).unwrap_err().kind()
}

fn first_source(value: &mut Value) -> &mut Value {
    &mut value["task_spec"]["source_ssts"][0]
}

fn encoded(bytes: &[u8]) -> String {
    base64::encode_config(bytes, base64::STANDARD)
}

#[test]
fn request_round_trip_preserves_semantics() {
    let request = decode_prepare_task_request(
        GOLDEN_REQUEST.as_bytes(),
        PrepareRequestDecodePolicy::production(),
    )
    .unwrap();
    assert_eq!(request.task_spec.target_cluster_id, 42);
    assert_eq!(request.task_spec.region_id, 1001);
    assert_eq!(request.task_spec.region_epoch.conf_ver, 2);
    assert_eq!(request.task_spec.region_epoch.version, 7);
    assert_eq!(request.task_spec.api_version, ApiVersion::V1);
    assert_eq!(
        request.task_spec.source_ssts[0].rewrite_rule.new_timestamp,
        0
    );

    let encoded = encode_prepare_task_request(&request).unwrap();
    assert_eq!(
        decode_prepare_task_request(&encoded, PrepareRequestDecodePolicy::production()).unwrap(),
        request,
    );
}

#[test]
fn serde_handles_compatibility_without_a_raw_dto_layer() {
    let mut value = request_value();
    value["future_top_level"] = json!(true);
    value["task_spec"]["future_task_field"] = json!({"anything": 1});
    value["task_spec"]["source_backend"]["future_backend_field"] = json!("ignored");
    value["task_spec"]["source_backend"]["provider"] = json!("legacy-provider");
    first_source(&mut value)["future_source_field"] = json!(null);
    value["runtime_access"]["source_credentials"] = json!({
        "type": "s3",
        "access_key": "access",
        "secret_access_key": "secret",
        "assume_role_arn": "ignored"
    });
    decode_request(&value).unwrap();

    let missing_optional = {
        let mut value = request_value();
        first_source(&mut value)["range"]
            .as_object_mut()
            .unwrap()
            .remove("start");
        first_source(&mut value)
            .as_object_mut()
            .unwrap()
            .remove("cipher_iv");
        value
    };
    let mut null_optional = request_value();
    first_source(&mut null_optional)["range"]["start"] = Value::Null;
    first_source(&mut null_optional)["cipher_iv"] = Value::Null;
    assert_eq!(
        decode_request(&missing_optional).unwrap(),
        decode_request(&null_optional).unwrap(),
    );

    let duplicate = GOLDEN_REQUEST.replacen(
        r#""region_id": 1001"#,
        r#""region_id": 1001, "region_id": 1001"#,
        1,
    );
    assert_eq!(
        decode_prepare_task_request(
            duplicate.as_bytes(),
            PrepareRequestDecodePolicy::production(),
        )
        .unwrap_err()
        .kind(),
        WorkerProtocolErrorKind::Malformed,
    );

    let mut missing_required = request_value();
    missing_required
        .as_object_mut()
        .unwrap()
        .remove("runtime_access");
    assert_eq!(
        request_error(&missing_required),
        WorkerProtocolErrorKind::Malformed
    );

    let wrong_type = GOLDEN_REQUEST.replacen(r#""region_id": 1001"#, r#""region_id": "1001""#, 1);
    assert_eq!(
        decode_prepare_task_request(
            wrong_type.as_bytes(),
            PrepareRequestDecodePolicy::production(),
        )
        .unwrap_err()
        .kind(),
        WorkerProtocolErrorKind::Malformed,
    );

    let mut unknown_enum = request_value();
    unknown_enum["task_spec"]["api_version"] = json!("v3");
    assert_eq!(
        request_error(&unknown_enum),
        WorkerProtocolErrorKind::Malformed
    );
}

#[test]
fn standard_base64_is_not_required_to_have_one_canonical_spelling() {
    let mut value = request_value();
    first_source(&mut value)["range"]["start"] = json!("dDA");
    first_source(&mut value)["range"]["end"] = json!("dDE");
    first_source(&mut value)["rewrite_rule"]["old_key_prefix"] = json!("dA");
    first_source(&mut value)["rewrite_rule"]["new_key_prefix"] = json!("dA");
    let request = decode_request(&value).unwrap();
    assert_eq!(
        request.task_spec.source_ssts[0].range.start,
        Some(b"t0".to_vec())
    );

    first_source(&mut value)["rewrite_rule"]["old_key_prefix"] = json!("***");
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);
}

#[test]
fn optional_empty_bytes_are_normalized_to_absent() {
    let mut value = request_value();
    first_source(&mut value)["range"]["start"] = json!("");
    first_source(&mut value)["range"]["end"] = json!("");
    first_source(&mut value)["cipher_iv"] = json!("");
    let request = decode_request(&value).unwrap();
    let source = &request.task_spec.source_ssts[0];
    assert_eq!(source.range.start, None);
    assert_eq!(source.range.end, None);
    assert_eq!(source.cipher_iv, None);
}

#[test]
fn request_identity_source_and_range_invariants_are_checked_once() {
    for path in [
        &["task_spec", "target_cluster_id"][..],
        &["task_spec", "region_id"][..],
        &["task_spec", "region_epoch", "conf_ver"][..],
        &["task_spec", "region_epoch", "version"][..],
    ] {
        let mut value = request_value();
        let mut field = &mut value;
        for component in &path[..path.len() - 1] {
            field = &mut field[*component];
        }
        field[path[path.len() - 1]] = json!(0);
        assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);
    }

    let source = first_source(&mut request_value()).clone();
    let mut value = request_value();
    value["task_spec"]["source_ssts"] = json!([]);
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    let mut default = source.clone();
    default["name"] = json!("data/1_default.sst");
    default["cf"] = json!("default");
    value["task_spec"]["source_ssts"] = json!([default.clone()]);
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    value["task_spec"]["source_ssts"] = json!([source.clone(), source.clone()]);
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    let mut zero_length = source.clone();
    zero_length["length"] = json!(0);
    value["task_spec"]["source_ssts"] = json!([zero_length]);
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    let mut maximal = source.clone();
    maximal["length"] = json!(u64::MAX);
    default["length"] = json!(1);
    value["task_spec"]["source_ssts"] = json!([maximal, default]);
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    let mut value = request_value();
    first_source(&mut value)["range"]["end"] = first_source(&mut value)["range"]["start"].clone();
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    let mut value = request_value();
    first_source(&mut value)["range"]["start"] = json!(encoded(b"other/a"));
    first_source(&mut value)["range"]["end"] = json!(encoded(b"other/z"));
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);
}

#[test]
fn source_object_names_are_opaque_for_s3_but_safe_for_local() {
    for name in ["/leading", "a/../b", "a//b", "a\\b", "备份/数据.sst"] {
        let mut value = request_value();
        first_source(&mut value)["name"] = json!(name);
        decode_request(&value).unwrap();
    }

    let mut value = request_value();
    first_source(&mut value)["name"] = json!("");
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);

    let local = |name: &str| {
        let mut value = request_value();
        value["task_spec"]["source_backend"] =
            json!({"type": "local", "path": "../../opaque-to-protocol"});
        first_source(&mut value)["name"] = json!(name);
        value
    };
    decode_prepare_task_request(
        &serde_json::to_vec(&local("fixture/write.sst")).unwrap(),
        PrepareRequestDecodePolicy::with_test_local_source(),
    )
    .unwrap();
    for name in ["../escape.sst", "/absolute.sst"] {
        assert_eq!(
            decode_prepare_task_request(
                &serde_json::to_vec(&local(name)).unwrap(),
                PrepareRequestDecodePolicy::with_test_local_source(),
            )
            .unwrap_err()
            .kind(),
            WorkerProtocolErrorKind::Malformed,
        );
    }
}

#[test]
fn local_backend_requires_trusted_capability() {
    let mut value = request_value();
    value["task_spec"]["source_backend"] = json!({"type": "local", "path": "any/path"});
    assert_eq!(request_error(&value), WorkerProtocolErrorKind::Unsupported);
    decode_prepare_task_request(
        &serde_json::to_vec(&value).unwrap(),
        PrepareRequestDecodePolicy::with_test_local_source(),
    )
    .unwrap();

    value["runtime_access"]["source_credentials"] = json!({
        "access_key": "access",
        "secret_access_key": "secret"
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
}

#[test]
fn s3_credentials_are_minimal_and_complete() {
    for token in [None, Some("token")] {
        let mut value = request_value();
        let mut credentials = json!({
            "access_key": "access",
            "secret_access_key": "secret"
        });
        if let Some(token) = token {
            credentials["session_token"] = json!(token);
        }
        value["runtime_access"]["source_credentials"] = credentials;
        let request = decode_request(&value).unwrap();
        assert_eq!(
            request
                .runtime_access
                .source_credentials
                .unwrap()
                .session_token,
            token.map(str::to_owned),
        );
    }

    for credentials in [
        json!({"access_key": "access"}),
        json!({"secret_access_key": "secret"}),
        json!({"access_key": "", "secret_access_key": "secret"}),
        json!({"access_key": "access", "secret_access_key": ""}),
        json!({"access_key": "access", "secret_access_key": "secret", "session_token": ""}),
    ] {
        let mut value = request_value();
        value["runtime_access"]["source_credentials"] = credentials;
        assert_eq!(request_error(&value), WorkerProtocolErrorKind::Malformed);
    }
}

#[test]
fn force_path_style_accepts_missing_null_and_value() {
    let mut missing = request_value();
    missing["task_spec"]["source_backend"]
        .as_object_mut()
        .unwrap()
        .remove("force_path_style");
    assert!(
        !decode_request(&missing)
            .unwrap()
            .task_spec
            .source_backend
            .force_path_style()
    );

    let mut null = request_value();
    null["task_spec"]["source_backend"]["force_path_style"] = Value::Null;
    assert!(
        !decode_request(&null)
            .unwrap()
            .task_spec
            .source_backend
            .force_path_style()
    );

    let mut enabled = request_value();
    enabled["task_spec"]["source_backend"]["force_path_style"] = json!(true);
    assert!(
        decode_request(&enabled)
            .unwrap()
            .task_spec
            .source_backend
            .force_path_style()
    );
}

#[test]
fn cipher_and_iv_use_existing_encryption_validation() {
    for (cipher_type, key_len) in [
        ("aes128_ctr", 16),
        ("aes192_ctr", 24),
        ("aes256_ctr", 32),
        ("sm4_ctr", 16),
    ] {
        let mut value = request_value();
        first_source(&mut value)["cipher_iv"] = json!(encoded(&[7; 16]));
        value["runtime_access"]["cipher"] = json!({
            "type": cipher_type,
            "key": encoded(&vec![3; key_len])
        });
        decode_request(&value).unwrap();
    }

    let mut iv_without_cipher = request_value();
    first_source(&mut iv_without_cipher)["cipher_iv"] = json!(encoded(&[7; 16]));
    assert_eq!(
        request_error(&iv_without_cipher),
        WorkerProtocolErrorKind::Malformed,
    );

    let mut cipher_without_iv = request_value();
    cipher_without_iv["runtime_access"]["cipher"] =
        json!({"type": "aes128_ctr", "key": encoded(&[3; 16])});
    assert_eq!(
        request_error(&cipher_without_iv),
        WorkerProtocolErrorKind::Malformed,
    );

    let mut wrong_key = request_value();
    first_source(&mut wrong_key)["cipher_iv"] = json!(encoded(&[7; 16]));
    wrong_key["runtime_access"]["cipher"] = json!({"type": "aes128_ctr", "key": encoded(&[3; 15])});
    assert_eq!(
        request_error(&wrong_key),
        WorkerProtocolErrorKind::Malformed
    );

    let mut wrong_iv = request_value();
    first_source(&mut wrong_iv)["cipher_iv"] = json!(encoded(&[7; 15]));
    wrong_iv["runtime_access"]["cipher"] = json!({"type": "aes128_ctr", "key": encoded(&[3; 16])});
    assert_eq!(request_error(&wrong_iv), WorkerProtocolErrorKind::Malformed);
}

#[test]
fn timestamp_and_unsigned_integer_fields_are_preserved() {
    let mut value = request_value();
    value["task_spec"]["target_cluster_id"] = json!(u64::MAX);
    first_source(&mut value)["length"] = json!(u64::MAX);
    first_source(&mut value)["rewrite_rule"]["new_timestamp"] = json!(u64::MAX);
    let request = decode_request(&value).unwrap();
    assert_eq!(request.task_spec.target_cluster_id, u64::MAX);
    assert_eq!(request.task_spec.source_ssts[0].length, u64::MAX);
    assert_eq!(
        request.task_spec.source_ssts[0].rewrite_rule.new_timestamp,
        u64::MAX,
    );

    for replacement in ["-1", "1.5", r#""1""#, "18446744073709551616"] {
        let raw = GOLDEN_REQUEST.replacen("1001", replacement, 1);
        assert_eq!(
            decode_prepare_task_request(raw.as_bytes(), PrepareRequestDecodePolicy::production(),)
                .unwrap_err()
                .kind(),
            WorkerProtocolErrorKind::Malformed,
        );
    }
}

#[test]
fn request_body_and_source_count_are_bounded() {
    let oversized = vec![b' '; MAX_PREPARE_REQUEST_BYTES + 1];
    assert_eq!(
        decode_prepare_task_request(&oversized, PrepareRequestDecodePolicy::production())
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::TooLarge,
    );

    let mut request = decode_prepare_task_request(
        GOLDEN_REQUEST.as_bytes(),
        PrepareRequestDecodePolicy::production(),
    )
    .unwrap();
    request.task_spec.source_ssts =
        vec![request.task_spec.source_ssts[0].clone(); MAX_SOURCE_SSTS + 1];
    assert_eq!(
        request
            .validate(PrepareRequestDecodePolicy::production())
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn prepare_task_result_round_trip_and_schema_compatibility() {
    let result = decode_prepare_task_result(GOLDEN_RESULT.as_bytes()).unwrap();
    assert_eq!(result.outputs[0].file_id, 123);
    assert_eq!(result.outputs[0].smallest, &[1, 2, 3]);
    assert_eq!(result.max_ts, 100);
    assert_eq!(
        decode_prepare_task_result(&encode_prepare_task_result(&result).unwrap()).unwrap(),
        result
    );

    let with_unknown = r#"{
        "future": true,
        "max_ts": 100,
        "outputs": [{
            "file_id": 123,
            "smallest": "AQID",
            "biggest": "BAUG",
            "meta_offset": 4096,
            "future_output": null
        }]
    }"#;
    assert_eq!(
        decode_prepare_task_result(with_unknown.as_bytes()).unwrap(),
        result
    );

    let duplicate =
        GOLDEN_RESULT.replacen(r#""file_id": 123"#, r#""file_id": 123, "file_id": 123"#, 1);
    assert_eq!(
        decode_prepare_task_result(duplicate.as_bytes())
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::Malformed,
    );

    for empty_boundary in [
        GOLDEN_RESULT.replacen(r#""smallest": "AQID""#, r#""smallest": """#, 1),
        GOLDEN_RESULT.replacen(r#""biggest": "BAUG""#, r#""biggest": """#, 1),
    ] {
        assert_eq!(
            decode_prepare_task_result(empty_boundary.as_bytes())
                .unwrap_err()
                .kind(),
            WorkerProtocolErrorKind::Malformed,
        );
    }
}

#[test]
fn prepare_task_result_invariants_are_checked_once() {
    let output = BuiltSst {
        file_id: 1,
        smallest: b"a".to_vec(),
        biggest: b"b".to_vec(),
        meta_offset: 1,
    };
    let valid = PrepareTaskResult {
        outputs: vec![
            output.clone(),
            BuiltSst {
                file_id: 2,
                smallest: b"c".to_vec(),
                biggest: b"d".to_vec(),
                meta_offset: 2,
            },
        ],
        max_ts: 10,
    };
    valid.validate().unwrap();

    let cases = [
        PrepareTaskResult {
            outputs: Vec::new(),
            max_ts: 1,
        },
        PrepareTaskResult {
            outputs: vec![BuiltSst {
                file_id: 0,
                ..output.clone()
            }],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![BuiltSst {
                meta_offset: 0,
                ..output.clone()
            }],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![BuiltSst {
                smallest: Vec::new(),
                ..output.clone()
            }],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![BuiltSst {
                biggest: Vec::new(),
                ..output.clone()
            }],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![BuiltSst {
                smallest: b"z".to_vec(),
                biggest: b"a".to_vec(),
                ..output.clone()
            }],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![output.clone(), output.clone()],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![
                output.clone(),
                BuiltSst {
                    file_id: 2,
                    smallest: b"b".to_vec(),
                    biggest: b"c".to_vec(),
                    meta_offset: 2,
                },
            ],
            max_ts: 0,
        },
        PrepareTaskResult {
            outputs: vec![
                BuiltSst {
                    file_id: 1,
                    smallest: b"c".to_vec(),
                    biggest: b"d".to_vec(),
                    meta_offset: 1,
                },
                BuiltSst {
                    file_id: 2,
                    smallest: b"a".to_vec(),
                    biggest: b"b".to_vec(),
                    meta_offset: 2,
                },
            ],
            max_ts: 0,
        },
    ];
    for result in cases {
        assert_eq!(
            result.validate().unwrap_err().kind(),
            WorkerProtocolErrorKind::Malformed,
        );
    }

    let too_many = PrepareTaskResult {
        outputs: vec![output; MAX_BUILD_OUTPUTS + 1],
        max_ts: 0,
    };
    assert_eq!(
        too_many.validate().unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn prepare_task_result_body_is_bounded_after_serialization() {
    let result = PrepareTaskResult {
        outputs: vec![BuiltSst {
            file_id: 1,
            smallest: vec![0; MAX_BUILD_RESULT_BYTES],
            biggest: vec![1; MAX_BUILD_RESULT_BYTES],
            meta_offset: 1,
        }],
        max_ts: 0,
    };
    assert_eq!(
        encode_prepare_task_result(&result).unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );

    let oversized = vec![b' '; MAX_BUILD_RESULT_BYTES + 1];
    assert_eq!(
        decode_prepare_task_result(&oversized).unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn prepare_task_result_builder_tracks_exact_wire_size_and_rejects_atomically() {
    let first = BuiltSst {
        file_id: 9,
        smallest: b"a".to_vec(),
        biggest: b"b".to_vec(),
        meta_offset: 9,
    };
    let second = BuiltSst {
        file_id: u64::MAX,
        smallest: b"content/c".to_vec(),
        biggest: b"content/z".to_vec(),
        meta_offset: u32::MAX,
    };
    let expected = PrepareTaskResult {
        outputs: vec![first.clone(), second.clone()],
        max_ts: 10_000,
    };
    let exact_wire_len = encode_prepare_task_result(&expected).unwrap().len();

    let mut exact = PrepareTaskResultBuilder::with_limit(exact_wire_len);
    exact.try_push(first.clone(), 9).unwrap();
    exact.try_push(second.clone(), 10_000).unwrap();
    assert_eq!(exact.finish(), expected);

    let mut too_small = PrepareTaskResultBuilder::with_limit(exact_wire_len - 1);
    too_small.try_push(first.clone(), 9).unwrap();
    assert_eq!(
        too_small.try_push(second, 10_000).unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
    assert_eq!(
        too_small.finish(),
        PrepareTaskResult {
            outputs: vec![first],
            max_ts: 9,
        }
    );
}

#[test]
fn error_response_uses_the_same_thin_codec() {
    let response = ErrorResponse::from_safe_message("safe diagnostic").unwrap();
    assert_eq!(response.error(), "safe diagnostic");
    let mut value: Value =
        serde_json::from_slice(&encode_error_response(&response).unwrap()).unwrap();
    value["future"] = json!(true);
    assert_eq!(
        decode_error_response(&serde_json::to_vec(&value).unwrap()).unwrap(),
        response,
    );
    assert_eq!(
        decode_error_response(br#"{"error":""}"#)
            .unwrap_err()
            .kind(),
        WorkerProtocolErrorKind::Malformed,
    );

    let oversized = vec![b' '; MAX_ERROR_RESPONSE_BYTES + 1];
    assert_eq!(
        decode_error_response(&oversized).unwrap_err().kind(),
        WorkerProtocolErrorKind::TooLarge,
    );
}

#[test]
fn debug_output_redacts_wire_secrets() {
    let mut value = request_value();
    first_source(&mut value)["name"] = json!("object-name-sentinel");
    first_source(&mut value)["range"]["start"] =
        json!(encoded(b"new-prefix-sentinel/start-sentinel"));
    first_source(&mut value)["range"]["end"] =
        json!(encoded(b"new-prefix-sentinel/z-end-sentinel"));
    first_source(&mut value)["rewrite_rule"]["old_key_prefix"] =
        json!(encoded(b"old-prefix-sentinel/"));
    first_source(&mut value)["rewrite_rule"]["new_key_prefix"] =
        json!(encoded(b"new-prefix-sentinel/"));
    first_source(&mut value)["cipher_iv"] = json!(encoded(b"iv-secret-123456"));
    value["runtime_access"]["source_credentials"] = json!({
        "access_key": "access-key-sentinel",
        "secret_access_key": "secret-key-sentinel",
        "session_token": "session-token-sentinel"
    });
    value["runtime_access"]["cipher"] = json!({
        "type": "aes128_ctr",
        "key": encoded(b"cipher-secret-16")
    });
    let request = decode_request(&value).unwrap();

    let mut debug = format!("{request:?}");
    debug.push_str(&format!(" {:?}", request.task_spec));
    debug.push_str(&format!(" {:?}", request.task_spec.source_backend));
    debug.push_str(&format!(" {:?}", request.task_spec.source_ssts[0]));
    debug.push_str(&format!(" {:?}", request.runtime_access));
    debug.push_str(&format!(
        " {:?}",
        request.runtime_access.source_credentials.as_ref().unwrap()
    ));
    debug.push_str(&format!(
        " {:?}",
        request.runtime_access.cipher.as_ref().unwrap()
    ));
    for secret in [
        "object-name-sentinel",
        "start-sentinel",
        "z-end-sentinel",
        "old-prefix-sentinel",
        "new-prefix-sentinel",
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
        assert!(!debug.contains(&encoded(secret.as_bytes())));
    }

    let result = PrepareTaskResult {
        outputs: vec![BuiltSst {
            file_id: 1,
            smallest: b"smallest-sentinel".to_vec(),
            biggest: b"z-sentinel".to_vec(),
            meta_offset: 1,
        }],
        max_ts: 0,
    };
    let result_debug = format!("{result:?} {:?}", result.outputs[0]);
    assert!(!result_debug.contains("smallest-sentinel"));
    assert!(!result_debug.contains("z-sentinel"));

    let response = ErrorResponse::from_safe_message("error-secret-sentinel").unwrap();
    assert!(!format!("{response:?}").contains("error-secret-sentinel"));
}

#[test]
fn test_error_retry_contract_rejects_mismatched_and_unknown_categories() {
    let response = ErrorResponse::from_safe_message("dependency failed")
        .unwrap()
        .with_reason(ErrorReason::DependencyUnavailable);
    let encoded = encode_error_response(&response).unwrap();
    assert_eq!(
        decode_error_response(&encoded).unwrap().reason(),
        Some(ErrorReason::DependencyUnavailable)
    );
    for body in [
        r#"{"code":"unavailable","reason":"permission_denied","error":"failed"}"#,
        r#"{"code":"busy","reason":"future_reason","error":"failed"}"#,
        r#"{"code":"busy","error":"failed"}"#,
    ] {
        decode_error_response(body.as_bytes()).unwrap_err();
    }
    assert_eq!(
        decode_error_response(br#"{"error":"old worker"}"#)
            .unwrap()
            .reason(),
        None
    );
}
