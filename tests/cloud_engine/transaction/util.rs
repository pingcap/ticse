// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::mpsc, thread, time::Duration};

use test_cloud_server::{
    client::{ClusterClient, TxnMutations},
    ServerCluster,
};
use tikv_util::info;
use txn_types::TimeStamp;

use super::helper::*;
use crate::{alloc_node_id_vec, i_to_key, i_to_val};

pub(crate) fn ts(ts: u64) -> TimeStamp {
    TimeStamp::compose(ts, 0)
}

#[derive(Debug, Clone)]
pub(crate) enum TestOperation {
    Get {
        ts: TimeStamp,
    },
    PessimisticLock {
        start_ts: TimeStamp,
        for_update_ts: TimeStamp,
    },
    AsyncPessimisticLock {
        start_ts: TimeStamp,
        for_update_ts: TimeStamp,
        timeout_ms: u64,
    },
    Sleep {
        duration_ms: u64,
    },
    Prewrite {
        start_ts: TimeStamp,
        expired: bool,
    },
    Commit {
        start_ts: TimeStamp,
        commit_ts: TimeStamp,
    },
    Rollback {
        start_ts: TimeStamp,
    },
    CheckTxnStatus {
        lock_ts: TimeStamp,
        caller_start_ts: TimeStamp,
        current_ts: TimeStamp,
    },
    Concurrent {
        sequences: Vec<ConcurrentSequence>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ExpectedResult {
    Success,
    Fail,
    Timeout,
}

#[derive(Debug, Clone)]
pub(crate) struct TestCase {
    pub(crate) operations: Vec<TestOperation>,
    pub(crate) expected: ExpectedResult,
}

#[derive(Debug, Clone)]
pub(crate) struct ConcurrentSequence {
    pub(crate) operations: Vec<TestOperation>,
    pub(crate) expected: ExpectedResult,
}

macro_rules! get {
    ($ts:expr) => {
        TestOperation::Get { ts: ts($ts) }
    };
}

macro_rules! prewrite {
    ($start_ts:expr) => {
        TestOperation::Prewrite {
            start_ts: ts($start_ts),
            expired: false,
        }
    };
    ($start_ts:expr,expire) => {
        TestOperation::Prewrite {
            start_ts: ts($start_ts),
            expired: true,
        }
    };
}

macro_rules! commit {
    ($start_ts:expr, $commit_ts:expr) => {
        TestOperation::Commit {
            start_ts: ts($start_ts),
            commit_ts: ts($commit_ts),
        }
    };
}

macro_rules! lock {
    ($start_ts:expr, $for_update_ts:expr) => {
        TestOperation::PessimisticLock {
            start_ts: ts($start_ts),
            for_update_ts: ts($for_update_ts),
        }
    };
    ($start_ts:expr, $for_update_ts:expr,async, $timeout_ms:expr) => {
        TestOperation::AsyncPessimisticLock {
            start_ts: ts($start_ts),
            for_update_ts: ts($for_update_ts),
            timeout_ms: $timeout_ms,
        }
    };
}

macro_rules! sleep {
    ($duration_ms:expr) => {
        TestOperation::Sleep {
            duration_ms: $duration_ms,
        }
    };
}

macro_rules! check_txn_status {
    ($lock_ts:expr, $caller_start_ts:expr, $current_ts:expr) => {
        TestOperation::CheckTxnStatus {
            lock_ts: ts($lock_ts),
            caller_start_ts: ts($caller_start_ts),
            current_ts: ts($current_ts),
        }
    };
}

macro_rules! rollback {
    ($start_ts:expr) => {
        TestOperation::Rollback {
            start_ts: ts($start_ts),
        }
    };
}

macro_rules! ok {
    () => {
        ExpectedResult::Success
    };
}

macro_rules! fail {
    () => {
        ExpectedResult::Fail
    };
}

macro_rules! timeout {
    () => {
        ExpectedResult::Timeout
    };
}

macro_rules! case {
    ($($ops:expr),+ ; $expected:expr) => {
        TestCase {
            operations: vec![$($ops),+],
            expected: $expected,
        }
    };
}

macro_rules! concurrent {
    ($($seq:expr),+) => {
        TestOperation::Concurrent {
            sequences: vec![$($seq),+],
        }
    };
}

macro_rules! sequence {
    ($($ops:expr),+ ; $expected:expr) => {
        ConcurrentSequence {
            operations: vec![$($ops),+],
            expected: $expected,
        }
    };
}

fn execute_operation(
    client: &mut ClusterClient,
    key: &[u8],
    operation: &TestOperation,
) -> ExpectedResult {
    match operation {
        TestOperation::Concurrent { sequences } => {
            let mut handles = vec![];

            for sequence in sequences {
                let key_clone = key.to_vec();
                let ops_clone = sequence.operations.clone();
                let expected_clone = sequence.expected.clone();
                let mut client_clone = client.clone();

                let handle = thread::spawn(move || {
                    let mut last_result = ExpectedResult::Success;
                    for op in &ops_clone {
                        last_result = execute_single_operation(&mut client_clone, &key_clone, op);
                        info!("Concurrent operation result: {:?}", last_result);
                    }

                    (last_result, expected_clone)
                });

                handles.push(handle);
            }

            let mut all_success = true;
            for handle in handles {
                match handle.join() {
                    Ok((actual_result, expected_result)) => {
                        if actual_result != expected_result {
                            info!(
                                "Concurrent sequence failed: expected {:?}, got {:?}",
                                expected_result, actual_result
                            );
                            all_success = false;
                        }
                    }
                    Err(_) => {
                        info!("Concurrent thread panicked");
                        all_success = false;
                    }
                }
            }

            if all_success {
                ExpectedResult::Success
            } else {
                ExpectedResult::Fail
            }
        }
        _ => execute_single_operation(client, key, operation),
    }
}

fn execute_single_operation(
    client: &mut ClusterClient,
    key: &[u8],
    operation: &TestOperation,
) -> ExpectedResult {
    match operation {
        TestOperation::Get { ts } => match client.kv_get(key, ts.into_inner()) {
            Ok(_) => ExpectedResult::Success,
            Err(_) => ExpectedResult::Fail,
        },
        TestOperation::PessimisticLock {
            start_ts,
            for_update_ts,
        } => {
            let mutations = vec![new_pessimistic_lock_mutation(key.to_vec())];
            match client.kv_pessimistic_lock(
                mutations,
                key.to_vec().into(),
                *start_ts,
                20000,
                *for_update_ts,
                None,
            ) {
                Ok((_, key_errors)) => {
                    if key_errors.is_empty() {
                        ExpectedResult::Success
                    } else {
                        ExpectedResult::Fail
                    }
                }
                Err(_) => ExpectedResult::Fail,
            }
        }
        TestOperation::AsyncPessimisticLock {
            start_ts,
            for_update_ts,
            timeout_ms,
        } => {
            let (tx, rx) = mpsc::channel();
            let key_clone = key.to_vec();
            let start_ts_clone = *start_ts;
            let for_update_ts_clone = *for_update_ts;

            // Clone the client for the new thread
            let mut client_clone = client.clone();

            thread::spawn(move || {
                let mutations = vec![new_pessimistic_lock_mutation(key_clone.clone())];
                let result = client_clone.kv_pessimistic_lock(
                    mutations,
                    key_clone.into(),
                    start_ts_clone,
                    20000,
                    for_update_ts_clone,
                    None,
                );

                let expected_result = match result {
                    Ok((_, key_errors)) => {
                        if key_errors.is_empty() {
                            ExpectedResult::Success
                        } else {
                            ExpectedResult::Fail
                        }
                    }
                    Err(_) => ExpectedResult::Fail,
                };

                let _ = tx.send(expected_result);
            });

            match rx.recv_timeout(Duration::from_millis(*timeout_ms)) {
                Ok(result) => result,
                Err(_) => ExpectedResult::Timeout,
            }
        }
        TestOperation::Sleep { duration_ms } => {
            info!("Sleeping for {} ms", duration_ms);
            thread::sleep(Duration::from_millis(*duration_ms));
            ExpectedResult::Success
        }
        TestOperation::Prewrite { start_ts, expired } => {
            let mutations = vec![new_put_mutation(key.to_vec(), i_to_val(2))];
            let txn_muts = TxnMutations::from_normal(mutations);
            let ttl = if *expired { 1 } else { 20000 };
            match client.kv_prewrite_with_retry_opt(
                key.to_vec().into(),
                None,
                txn_muts,
                *start_ts,
                false,
                ttl,
                TimeStamp::zero(),
            ) {
                Ok(_) => ExpectedResult::Success,
                Err(e) => {
                    info!("prewrite failed: {:?}", e);
                    ExpectedResult::Fail
                }
            }
        }
        TestOperation::Commit {
            start_ts,
            commit_ts,
        } => {
            let mutations = vec![new_put_mutation(key.to_vec(), i_to_val(2))];
            let txn_muts = TxnMutations::from_normal(mutations);
            match client.kv_commit(txn_muts, *start_ts, *commit_ts) {
                Ok(_) => ExpectedResult::Success,
                Err(_) => ExpectedResult::Fail,
            }
        }
        TestOperation::Rollback { start_ts } => {
            let mutations = vec![new_put_mutation(key.to_vec(), i_to_val(2))];
            let txn_muts = TxnMutations::from_normal(mutations);
            match client.kv_rollback(txn_muts, *start_ts) {
                Ok(_) => ExpectedResult::Success,
                Err(_) => ExpectedResult::Fail,
            }
        }
        TestOperation::CheckTxnStatus {
            lock_ts,
            caller_start_ts,
            current_ts,
        } => {
            let resp = client.kv_check_txn_status(
                key,
                lock_ts.into_inner(),
                caller_start_ts.into_inner(),
                current_ts.into_inner(),
                false,
                false,
                true,
                false,
            );
            info!("check_txn_status resp: {:?}", resp);
            match resp {
                Ok(_) => ExpectedResult::Success,
                Err(_) => ExpectedResult::Fail,
            }
        }
        TestOperation::Concurrent { .. } => unreachable!(),
    }
}

pub(crate) fn run_test_cases(cases: Vec<TestCase>) {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    for (i, case) in cases.iter().enumerate() {
        info!("Running test case {}: {:?}", i + 1, case);

        let key = i_to_key(i + 1);

        // Execute all operations except the last one
        let setup_ops = &case.operations[..case.operations.len() - 1];
        for (j, op) in setup_ops.iter().enumerate() {
            let result = execute_operation(&mut client, &key, op);
            assert_eq!(
                result,
                ExpectedResult::Success,
                "Setup operation {} in test case {} failed: {:?}",
                j + 1,
                i + 1,
                op
            );
        }

        // Execute the last operation and assert the result
        let last_op = &case.operations[case.operations.len() - 1];
        let actual = execute_operation(&mut client, &key, last_op);

        assert_eq!(
            actual,
            case.expected,
            "Test case {} failed: expected {:?}, got {:?}",
            i + 1,
            case.expected,
            actual
        );

        info!("Test case {} passed", i + 1);
    }

    cluster.stop();
}
