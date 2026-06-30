// Copyright 2026 PingCAP, Inc.

use rfstore::store::test_util::assert_stale_prepare_txn_file_result_is_ignored_after_registration;
use tikv::storage::txn::commands::assert_txn_file_stale_lock_metadata_detection_cases;

#[test]
fn test_stale_prepare_txn_file_result_is_ignored_after_registration() {
    test_util::init_log_for_test();
    assert_stale_prepare_txn_file_result_is_ignored_after_registration();
}

#[test]
fn test_txn_file_stale_lock_metadata_detection_cases() {
    test_util::init_log_for_test();
    assert_txn_file_stale_lock_metadata_detection_cases();
}
