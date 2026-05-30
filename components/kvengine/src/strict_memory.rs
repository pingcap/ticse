// Copyright 2026 PingCAP, Inc.

//! Strict SST memory quota: a per-process, admission-controlled upper bound
//! on heap-resident `Bytes` and `Vec<u8>` flowing through kvengine hot paths
//! (cop IA-disable reads, compaction input load, Builder output upload).
//!
//! Layered on top of the existing soft `MemoryLimiter` as a hard ceiling that
//! admission waits on. Mechanics mirror the dedicated-branch PR #5006
//! `CacheFs` model: caller reserves an `OwnedAllocated` guard from a shared
//! `MemoryQuota`, downloads bytes, and wraps the result in
//! `Bytes::from_owner(FileWithQuota { bytes, _quota: guard })`. Every
//! `Bytes::clone` shares the same Arc; the last drop releases the quota.
//!
//! Two wait policies:
//! - `FastFail` — cop hot path: short timeout so TiDB can retry elsewhere.
//! - `SlowPatient` — compaction path: long exponential backoff because the
//!   shard must complete locally; falling back would cause L0 backlog.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use lazy_static::lazy_static;
use prometheus::{
    HistogramVec, IntCounterVec, IntGauge, exponential_buckets, register_histogram_vec,
    register_int_counter_vec, register_int_gauge,
};
use rand::Rng;
use tikv_util::memory::{MemoryQuota, OwnedAllocated};

use crate::table::Error;

/// Wraps `Bytes` together with the `OwnedAllocated` guard that reserved the
/// quota for those bytes. Used via `Bytes::from_owner` so the guard lives as
/// long as any `Bytes::clone` of the wrapped data.
pub struct FileWithQuota {
    pub bytes: Bytes,
    pub _quota: OwnedAllocated,
}

impl AsRef<[u8]> for FileWithQuota {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

/// Wraps a `Vec<u8>` together with its `OwnedAllocated` guard. Used to
/// account caller-allocated upload buffers (compaction output) against the
/// strict quota for the upload's lifetime.
pub struct BufWithQuota {
    pub vec: Vec<u8>,
    pub _quota: OwnedAllocated,
}

impl AsRef<[u8]> for BufWithQuota {
    fn as_ref(&self) -> &[u8] {
        self.vec.as_ref()
    }
}

/// How `reserve_quota_async` should behave when the quota is saturated.
#[derive(Clone, Copy, Debug)]
pub enum WaitPolicy {
    /// Short timeout for the cop hot path: fail fast so TiDB can retry.
    FastFail { timeout: Duration },
    /// Long exponential backoff for the compaction path: the shard must
    /// complete locally and cannot fall back to another worker.
    SlowPatient {
        max_total: Duration,
        base: Duration,
        cap: Duration,
    },
}

impl WaitPolicy {
    fn timeout(self) -> Duration {
        match self {
            WaitPolicy::FastFail { timeout } => timeout,
            WaitPolicy::SlowPatient { max_total, .. } => max_total,
        }
    }

    fn base(self) -> Duration {
        match self {
            WaitPolicy::FastFail { .. } => Duration::from_millis(10),
            WaitPolicy::SlowPatient { base, .. } => base,
        }
    }

    fn cap(self) -> Duration {
        match self {
            WaitPolicy::FastFail { .. } => Duration::from_millis(200),
            WaitPolicy::SlowPatient { cap, .. } => cap,
        }
    }

    pub fn path_label(self) -> &'static str {
        match self {
            WaitPolicy::FastFail { .. } => "cop",
            WaitPolicy::SlowPatient { .. } => "compaction",
        }
    }
}

fn try_reserve(quota: &Arc<MemoryQuota>, size: usize) -> Option<OwnedAllocated> {
    let mut guard = OwnedAllocated::new(quota.clone());
    guard.alloc(size).ok().map(|_| guard)
}

fn next_backoff(prev: Duration, policy: WaitPolicy, remaining: Duration) -> Duration {
    let base_ms = if prev.is_zero() {
        policy.base().as_millis() as u64
    } else {
        (prev.as_millis() as u64 * 2).min(policy.cap().as_millis() as u64)
    };
    let jitter = rand::thread_rng().gen_range(0.8f64..=1.2f64);
    let sleep_ms = ((base_ms as f64) * jitter) as u64;
    Duration::from_millis(sleep_ms).min(remaining)
}

/// Reserve `size` bytes from `quota`, waiting up to the policy's timeout
/// using decorrelated exponential backoff. Returns the `OwnedAllocated` guard
/// on success or `Error::MemoryQuotaWaitTimeout` after timeout. Uses the
/// policy's default path label (`"cop"` for FastFail, `"compaction"` for
/// SlowPatient); callers that need a finer-grained label (e.g.
/// `compaction_persist_sst`) should use [`reserve_quota_async_labeled`].
pub async fn reserve_quota_async(
    quota: &Arc<MemoryQuota>,
    size: usize,
    policy: WaitPolicy,
) -> Result<OwnedAllocated, Error> {
    reserve_quota_async_labeled(quota, size, policy, policy.path_label()).await
}

/// Same as [`reserve_quota_async`] but the metric path label is supplied by
/// the caller so the histogram / counter can distinguish per-stage saturation
/// (e.g. `compaction_input`, `compaction_persist_sst`,
/// `compaction_persist_blob`, `compaction_persist_columnar`).
pub async fn reserve_quota_async_labeled(
    quota: &Arc<MemoryQuota>,
    size: usize,
    policy: WaitPolicy,
    path: &'static str,
) -> Result<OwnedAllocated, Error> {
    let start = std::time::Instant::now();
    let mut prev = Duration::ZERO;
    loop {
        if let Some(g) = try_reserve(quota, size) {
            if !prev.is_zero() {
                STRICT_SST_MEMORY_QUOTA_WAIT_SECONDS
                    .with_label_values(&[path])
                    .observe(start.elapsed().as_secs_f64());
            }
            return Ok(g);
        }
        let elapsed = start.elapsed();
        let remaining = policy.timeout().saturating_sub(elapsed);
        if remaining.is_zero() {
            STRICT_SST_MEMORY_QUOTA_WAIT_TIMEOUT_TOTAL
                .with_label_values(&[path])
                .inc();
            STRICT_SST_MEMORY_QUOTA_WAIT_SECONDS
                .with_label_values(&[path])
                .observe(elapsed.as_secs_f64());
            return Err(Error::MemoryQuotaWaitTimeout {
                requested_size: size as u64,
                waited_ms: elapsed.as_millis() as u64,
            });
        }
        let sleep = next_backoff(prev, policy, remaining);
        tokio::time::sleep(sleep).await;
        prev = sleep;
    }
}

// Note on `in_use_bytes`: a gauge of currently reserved bytes would require a
// background poller calling `MemoryQuota::in_use()` on a tick, since the
// counter is updated without a metric write-back hook. v3 ships without that
// poller to keep the scope tight; operators rely on the saturation signals
// below (`wait_seconds`, `wait_timeout_total{path}`) instead. See plan §7.
lazy_static! {
    pub static ref STRICT_SST_MEMORY_QUOTA_CAPACITY_BYTES: IntGauge = register_int_gauge!(
        "kv_engine_strict_sst_memory_quota_capacity_bytes",
        "Configured capacity of the strict SST memory quota."
    )
    .unwrap();
    pub static ref STRICT_SST_MEMORY_QUOTA_WAIT_SECONDS: HistogramVec = register_histogram_vec!(
        "kv_engine_strict_sst_memory_quota_wait_seconds",
        "Wait time before a strict SST memory quota reservation succeeded or timed out, by path.",
        &["path"],
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref STRICT_SST_MEMORY_QUOTA_WAIT_TIMEOUT_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "kv_engine_strict_sst_memory_quota_wait_timeout_total",
            "Strict SST memory quota waits that exceeded their policy timeout, by path.",
            &["path"]
        )
        .unwrap();
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn fast(timeout_ms: u64) -> WaitPolicy {
        WaitPolicy::FastFail {
            timeout: Duration::from_millis(timeout_ms),
        }
    }

    fn slow(total_ms: u64) -> WaitPolicy {
        WaitPolicy::SlowPatient {
            max_total: Duration::from_millis(total_ms),
            base: Duration::from_millis(5),
            cap: Duration::from_millis(50),
        }
    }

    #[tokio::test]
    async fn test_fast_fail_timeout() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let _holder = reserve_quota_async(&quota, 1024 * 1024, fast(500))
            .await
            .unwrap();
        let start = std::time::Instant::now();
        let err = reserve_quota_async(&quota, 1024, fast(500)).await.err();
        assert!(
            matches!(err, Some(Error::MemoryQuotaWaitTimeout { .. })),
            "expected MemoryQuotaWaitTimeout, got {:?}",
            err
        );
        assert!(
            start.elapsed() >= Duration::from_millis(450),
            "elapsed {:?} < 450ms",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn test_slow_patient_eventually_succeeds() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let holder = reserve_quota_async(&quota, 1024 * 1024, slow(2000))
            .await
            .unwrap();
        let quota2 = quota.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(holder);
            let _ = quota2.in_use();
        });
        let guard = reserve_quota_async(&quota, 256 * 1024, slow(2000))
            .await
            .unwrap();
        assert_eq!(quota.in_use(), 256 * 1024);
        drop(guard);
        assert_eq!(quota.in_use(), 0);
    }

    #[tokio::test]
    async fn test_file_with_quota_clone_drop_releases() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let guard = reserve_quota_async(&quota, 512 * 1024, fast(100))
            .await
            .unwrap();
        let bytes = Bytes::from_owner(FileWithQuota {
            bytes: Bytes::from(vec![0u8; 512]),
            _quota: guard,
        });
        let clone1 = bytes.clone();
        let clone2 = bytes.clone();
        assert_eq!(quota.in_use(), 512 * 1024);
        drop(clone1);
        assert_eq!(quota.in_use(), 512 * 1024);
        drop(clone2);
        assert_eq!(quota.in_use(), 512 * 1024);
        drop(bytes);
        assert_eq!(quota.in_use(), 0);
    }

    #[tokio::test]
    async fn test_buf_with_quota_drop_releases() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let guard = reserve_quota_async(&quota, 256 * 1024, fast(100))
            .await
            .unwrap();
        let wrapped = BufWithQuota {
            vec: vec![0u8; 256],
            _quota: guard,
        };
        assert_eq!(quota.in_use(), 256 * 1024);
        drop(wrapped);
        assert_eq!(quota.in_use(), 0);
    }

    #[tokio::test]
    async fn test_decorrelated_backoff_bounded() {
        // Verify that backoff never exceeds cap.
        let policy = WaitPolicy::SlowPatient {
            max_total: Duration::from_secs(60),
            base: Duration::from_millis(100),
            cap: Duration::from_secs(10),
        };
        let mut prev = Duration::ZERO;
        for _ in 0..20 {
            let next = next_backoff(prev, policy, Duration::from_secs(60));
            assert!(
                next <= Duration::from_secs(10),
                "backoff {:?} exceeded cap",
                next
            );
            prev = next;
        }
    }
}
