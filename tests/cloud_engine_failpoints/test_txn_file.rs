// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use rfstore::store::test_util::{
    assert_prepare_txn_file_pending_files_are_cleared_on_destroy_cleanup,
    assert_prepare_txn_file_pending_files_are_cleared_on_registration_cleanup,
    assert_stale_prepare_txn_file_result_is_ignored_after_registration,
};

#[test]
fn test_prepare_txn_file_tracks_pending_files_before_registration_cleanup() {
    test_util::init_log_for_test();
    assert_prepare_txn_file_pending_files_are_cleared_on_registration_cleanup();
}

#[test]
fn test_prepare_txn_file_tracks_pending_files_before_destroy_cleanup() {
    test_util::init_log_for_test();
    assert_prepare_txn_file_pending_files_are_cleared_on_destroy_cleanup();
}

#[test]
fn test_stale_prepare_txn_file_result_is_ignored_after_registration() {
    test_util::init_log_for_test();
    assert_stale_prepare_txn_file_result_is_ignored_after_registration();
}
