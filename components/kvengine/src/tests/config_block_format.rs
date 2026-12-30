// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use super::*;
use crate::compaction::{
    MAX_SUPPORTED_COMPACTOR_PROTOCOL, MIN_SUPPORTED_COMPACTOR_PROTOCOL,
    SPLIT_COLUMNS_BLOCK_MIN_COMPACTOR_PROTOCOL,
};

#[test]
fn test_block_format_defaults_to_block_v1() {
    let config = Config::default();
    assert_eq!(config.block_format, BlockFormat::BlockV1);
    assert_eq!(
        config.compaction_request_version,
        MIN_SUPPORTED_COMPACTOR_PROTOCOL
    );
    assert_eq!(
        crate::Options::default().block_format(),
        BlockFormat::BlockV1
    );
    config.validate().unwrap();

    assert_eq!(
        BlockFormat::try_from(ConfigValue::String("block".to_owned())).unwrap(),
        BlockFormat::BlockV1
    );
}

#[test]
fn test_validate_block_format_and_compactor_protocol() {
    let mut config = Config {
        compaction_request_version: SPLIT_COLUMNS_BLOCK_MIN_COMPACTOR_PROTOCOL - 1,
        block_format: BlockFormat::BlockV1,
        ..Default::default()
    };
    config.validate().unwrap();

    config.block_format = BlockFormat::SplitColumnsBlock;
    let error = config.validate().unwrap_err().to_string();
    assert!(
        error.contains("kvengine.block-format")
            && error.contains("kvengine.compaction-request-version"),
        "unexpected incompatible block format error: {}",
        error,
    );

    config.compaction_request_version = SPLIT_COLUMNS_BLOCK_MIN_COMPACTOR_PROTOCOL;
    config.validate().unwrap();

    config.compaction_request_version = MAX_SUPPORTED_COMPACTOR_PROTOCOL + 1;
    let error = config.validate().unwrap_err().to_string();
    assert!(
        error.contains("unsupported compactor_version"),
        "unexpected unsupported protocol error: {}",
        error,
    );

    config.block_format = BlockFormat::BlockV1;
    config.compaction_request_version = MIN_SUPPORTED_COMPACTOR_PROTOCOL - 1;
    let error = config.validate().unwrap_err().to_string();
    assert!(
        error.contains("unsupported compactor_version"),
        "unexpected legacy protocol error: {}",
        error,
    );
}
