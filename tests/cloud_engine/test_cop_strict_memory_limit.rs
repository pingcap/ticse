// Copyright 2026 PingCAP, Inc.

//! Integration test for the cop-path strict SST memory quota wrap.
//!
//! Verifies the cross-crate `kvengine::strict_memory` API behavior that
//! `Shard::prepare_file` relies on: `reserve_quota_async` admission, the
//! `WithQuota` wrap with `Bytes::from_owner` refcount semantics, and that
//! concurrent saturation under `FastFail` produces deterministic timeouts
//! without leaking quota.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use kvengine::{
    strict_memory::{WaitPolicy, WithQuota, reserve_quota_async},
    table::Error as TableError,
};
use tikv_util::memory::MemoryQuota;

const QUOTA_CAP: usize = 50 * 1024 * 1024; // 50 MiB
const PER_FILE: usize = 12 * 1024 * 1024; // 12 MiB — 4 fit, 5+ saturates

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_cop_strict_memory_limit_concurrent_saturation() {
    let quota = Arc::new(MemoryQuota::new(QUOTA_CAP));
    let policy = WaitPolicy {
        timeout: Duration::from_millis(300),
        ..WaitPolicy::FAST_FAIL
    };

    // 8 concurrent "downloads" against a 50 MiB quota with 12 MiB per file —
    // at most 4 can fit. At least 4 must time out.
    let mut handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let quota = quota.clone();
        handles.push(tokio::spawn(async move {
            match reserve_quota_async(&quota, PER_FILE, policy, "test").await {
                Ok(guard) => {
                    // Wrap a payload as the cop-path does, so the guard travels
                    // with the cloned Bytes through Bytes::from_owner.
                    let bytes = Bytes::from_owner(WithQuota {
                        data: Bytes::from(vec![0u8; 1024]),
                        _quota: guard,
                    });
                    // Hold the wrapped bytes briefly to simulate downstream
                    // use, then drop — quota releases on last Bytes drop.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    drop(bytes);
                    Ok(())
                }
                Err(e @ TableError::MemoryQuotaWaitTimeout { .. }) => Err(e),
                Err(e) => panic!("unexpected error: {:?}", e),
            }
        }));
    }

    let mut ok_count = 0usize;
    let mut timeout_count = 0usize;
    for h in handles {
        match h.await.unwrap() {
            Ok(()) => ok_count += 1,
            Err(_) => timeout_count += 1,
        }
    }

    assert!(
        ok_count > 0,
        "expected at least one reservation to succeed, ok={}, timeout={}",
        ok_count,
        timeout_count
    );
    assert!(
        timeout_count > 0,
        "expected at least one timeout, ok={}, timeout={}",
        ok_count,
        timeout_count
    );
    assert!(
        ok_count <= 4,
        "more than the quota allows succeeded: ok={}, cap={} bytes, per_file={} bytes",
        ok_count,
        QUOTA_CAP,
        PER_FILE
    );

    // After every task finishes and drops its wrapped Bytes, the quota must
    // settle back to zero. No leak across the WithQuota wrap.
    assert_eq!(quota.in_use(), 0, "quota leaked after all tasks completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_file_with_quota_clone_keeps_guard_alive() {
    let quota = Arc::new(MemoryQuota::new(QUOTA_CAP));
    let policy = WaitPolicy {
        timeout: Duration::from_millis(100),
        ..WaitPolicy::FAST_FAIL
    };

    let guard = reserve_quota_async(&quota, PER_FILE, policy, "test")
        .await
        .unwrap();
    let bytes = Bytes::from_owner(WithQuota {
        data: Bytes::from(vec![1u8; 4096]),
        _quota: guard,
    });
    assert_eq!(quota.in_use(), PER_FILE);

    // Clone — quota still held by the original via Arc inside Bytes::from_owner.
    let clone = bytes.clone();
    assert_eq!(quota.in_use(), PER_FILE);

    drop(bytes);
    // Last clone still holds the owner.
    assert_eq!(quota.in_use(), PER_FILE);

    drop(clone);
    assert_eq!(quota.in_use(), 0);
}
