// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! White-box tests for private incremental result state.

use super::*;
use crate::store::classic_restore::worker_protocol::{
    WorkerProtocolErrorKind, encode_build_result,
};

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
