// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use rfstore::store::test_util::assert_stale_prepare_txn_file_result_is_ignored_after_registration;

#[test]
fn test_stale_prepare_txn_file_result_is_ignored_after_registration() {
    test_util::init_log_for_test();
    assert_stale_prepare_txn_file_result_is_ignored_after_registration();
}
