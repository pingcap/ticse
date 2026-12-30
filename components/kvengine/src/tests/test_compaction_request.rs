// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use crate::{
    CompactionRequest,
    compaction::{
        MAX_SUPPORTED_COMPACTOR_PROTOCOL, MIN_SUPPORTED_COMPACTOR_PROTOCOL,
        SPLIT_COLUMNS_BLOCK_MIN_COMPACTOR_PROTOCOL,
    },
    table::sstable::BlockFormat,
};

#[test]
fn test_compaction_request_block_format_serde_compatibility() {
    assert_eq!(serde_json::to_value(BlockFormat::BlockV1).unwrap(), "block");
    assert_eq!(
        serde_json::from_value::<BlockFormat>(serde_json::json!("block")).unwrap(),
        BlockFormat::BlockV1
    );

    let req = CompactionRequest {
        block_format: BlockFormat::SplitColumnsBlock,
        ..Default::default()
    };
    let mut json = serde_json::to_value(&req).unwrap();
    assert_eq!(json["block-format"], "split-columns-block");

    let decoded: CompactionRequest = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.block_format, BlockFormat::SplitColumnsBlock);

    let block_v1 = CompactionRequest {
        block_format: BlockFormat::BlockV1,
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_value(block_v1).unwrap()["block-format"],
        "block"
    );

    json["compactor-version"] = serde_json::json!(MIN_SUPPORTED_COMPACTOR_PROTOCOL);
    json.as_object_mut().unwrap().remove("block-format");
    let decoded: CompactionRequest = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.block_format, BlockFormat::BlockV1);
    decoded.validate_compactor_compatibility().unwrap();

    json["block-format"] = serde_json::json!("block");
    let decoded: CompactionRequest = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.block_format, BlockFormat::BlockV1);

    json["block-format"] = serde_json::json!("block-v1");
    let decoded: CompactionRequest = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.block_format, BlockFormat::BlockV1);

    json["future-optional-field"] = serde_json::json!({ "value": 1 });
    let decoded: CompactionRequest = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.compactor_version, MIN_SUPPORTED_COMPACTOR_PROTOCOL);
    assert_eq!(decoded.block_format, BlockFormat::BlockV1);
    decoded.validate_compactor_compatibility().unwrap();
    json.as_object_mut()
        .unwrap()
        .remove("future-optional-field");

    json.as_object_mut().unwrap().remove("compactor-version");
    let decoded: CompactionRequest = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.compactor_version, 0);
    assert!(decoded.validate_compactor_compatibility().is_err());

    json["block-format"] = serde_json::json!("unknown");
    serde_json::from_value::<CompactionRequest>(json).unwrap_err();
}

#[test]
fn test_compaction_request_validates_protocol_format_matrix() {
    let mut req = CompactionRequest::default();

    // Block V1 remains compatible with the oldest request wire still
    // understood by the executor, but not with removed legacy protocols.
    req.block_format = BlockFormat::BlockV1;
    for version in 0..MIN_SUPPORTED_COMPACTOR_PROTOCOL {
        req.compactor_version = version;
        let err = req.validate_compactor_compatibility().unwrap_err();
        assert!(
            err.to_string().contains("unsupported compactor_version"),
            "unexpected legacy-version error for v{}: {}",
            version,
            err,
        );
    }
    for version in MIN_SUPPORTED_COMPACTOR_PROTOCOL..=MAX_SUPPORTED_COMPACTOR_PROTOCOL {
        req.compactor_version = version;
        req.validate_compactor_compatibility().unwrap();
    }

    // Split is a v4 wire capability and must never be inferred for an older
    // request during a mixed-version rollout.
    req.block_format = BlockFormat::SplitColumnsBlock;
    for version in 0..MIN_SUPPORTED_COMPACTOR_PROTOCOL {
        req.compactor_version = version;
        let err = req.validate_compactor_compatibility().unwrap_err();
        assert!(
            err.to_string().contains("unsupported compactor_version"),
            "unexpected legacy-version error for v{}: {}",
            version,
            err,
        );
    }
    for version in MIN_SUPPORTED_COMPACTOR_PROTOCOL..SPLIT_COLUMNS_BLOCK_MIN_COMPACTOR_PROTOCOL {
        req.compactor_version = version;
        let err = req.validate_compactor_compatibility().unwrap_err();
        assert!(
            err.to_string()
                .contains("SplitColumnsBlock requires compactor protocol"),
            "unexpected Split protocol error for v{}: {}",
            version,
            err,
        );
    }
    req.compactor_version = SPLIT_COLUMNS_BLOCK_MIN_COMPACTOR_PROTOCOL;
    req.validate_compactor_compatibility().unwrap();

    for block_format in [BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock] {
        req.block_format = block_format;
        req.compactor_version = MAX_SUPPORTED_COMPACTOR_PROTOCOL + 1;
        let err = req.validate_compactor_compatibility().unwrap_err();
        assert!(
            err.to_string().contains("unsupported compactor_version"),
            "unexpected newer-version error for {:?}: {}",
            block_format,
            err,
        );
    }
}
