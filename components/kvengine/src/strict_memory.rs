// Copyright 2026 PingCAP, Inc.

//! Strict SST memory quota: a per-process, admission-controlled upper bound
//! on heap-resident `Bytes` and `Vec<u8>` flowing through kvengine hot paths
//! (cop IA-disable reads, compaction input load, Builder output upload).
//!
//! Layered on top of the existing soft `MemoryLimiter` as a hard ceiling that
//! admission waits on. Mechanics mirror the dedicated-branch PR #5006
//! `CacheFs` model: caller reserves an `OwnedAllocated` guard from a shared
//! `MemoryQuota`, downloads bytes, and wraps the result in
//! `Bytes::from_owner(WithQuota { data, _quota: guard })`. Every
//! `Bytes::clone` shares the same Arc; the last drop releases the quota.
//!
//! Two wait policies:
//! - `FastFail` — cop hot path: short timeout so TiDB can retry elsewhere.
//! - `SlowPatient` — compaction path: long exponential backoff because the
//!   shard must complete locally; falling back would cause L0 backlog.

use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use bytes::Bytes;
use lazy_static::lazy_static;
use prometheus::{
    HistogramVec, IntCounterVec, IntGauge, exponential_buckets, register_histogram_vec,
    register_int_counter_vec, register_int_gauge,
};
use rand::Rng;
use tikv_util::memory::{MemoryQuota, OwnedAllocated};

use crate::table::Error;

pub type SharedQuota = Arc<MemoryQuota>;
pub type Result<T> = std::result::Result<T, Error>;

// Process-wide strict SST memory quota. tikv-worker / cop-worker startup calls
// `init_strict_sst_quota` once; every kvengine SST block read goes through
// `strict_sst_quota()`. Tests and offline tools that never initialize fall
// back to an unbounded quota so reservations succeed instantly. Pattern
// mirrors `pd_client::metrics::STORE_SIZE_METRIC`.
static STRICT_SST_QUOTA: OnceLock<SharedQuota> = OnceLock::new();

/// Initialize the process-wide strict SST memory quota. Called once at
/// startup by the cloud worker; subsequent calls are no-ops.
pub fn init_strict_sst_quota(quota: SharedQuota) {
    let _ = STRICT_SST_QUOTA.set(quota);
}

/// Fetch the process-wide strict SST memory quota, lazily initializing an
/// unbounded quota for tests and offline tools that never called
/// `init_strict_sst_quota`.
pub fn strict_sst_quota() -> &'static SharedQuota {
    STRICT_SST_QUOTA.get_or_init(|| Arc::new(MemoryQuota::new(usize::MAX)))
}

/// Wraps a byte payload together with the `OwnedAllocated` guard that reserved
/// the quota for those bytes. Used via `Bytes::from_owner` so the guard lives
/// as long as any `Bytes::clone` of the wrapped data. `T` is typically `Bytes`
/// (file downloads) or `Vec<u8>` (compaction output buffers).
pub struct WithQuota<T> {
    pub data: T,
    pub _quota: OwnedAllocated,
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for WithQuota<T> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_ref()
    }
}

/// Backoff parameters used by `reserve_quota_async` when the quota is
/// saturated. Two preset policies cover all production needs:
/// - [`WaitPolicy::FAST_FAIL`] — cop hot path: 2 s timeout so TiDB can retry
///   elsewhere.
/// - [`WaitPolicy::SLOW_PATIENT`] — compaction path: 30 min timeout since the
///   shard must complete locally and falling back would cause L0 backlog.
#[derive(Clone, Copy, Debug)]
pub struct WaitPolicy {
    pub timeout: Duration,
    pub base: Duration,
    pub cap: Duration,
}

impl WaitPolicy {
    pub const FAST_FAIL: Self = Self {
        timeout: Duration::from_secs(2),
        base: Duration::from_millis(10),
        cap: Duration::from_millis(200),
    };

    pub const SLOW_PATIENT: Self = Self {
        timeout: Duration::from_secs(30 * 60),
        base: Duration::from_millis(100),
        cap: Duration::from_secs(10),
    };
}

fn next_backoff(prev: Duration, policy: WaitPolicy, remaining: Duration) -> Duration {
    let base_ms = if prev.is_zero() {
        policy.base.as_millis() as u64
    } else {
        (prev.as_millis() as u64 * 2).min(policy.cap.as_millis() as u64)
    };
    let jitter = rand::thread_rng().gen_range(0.8f64..=1.2f64);
    let sleep_ms = ((base_ms as f64) * jitter) as u64;
    Duration::from_millis(sleep_ms).min(remaining)
}

/// Reserve `size` bytes from `quota`, waiting up to the policy's timeout
/// using decorrelated exponential backoff. Returns the `OwnedAllocated`
/// guard on success or `Error::MemoryQuotaWaitTimeout` after timeout. The
/// `path` label distinguishes per-stage saturation in metrics (e.g.
/// `cop`, `compaction_input`, `compaction_persist_sst`).
pub async fn reserve_quota_async(
    quota: &SharedQuota,
    size: usize,
    policy: WaitPolicy,
    path: &'static str,
) -> Result<OwnedAllocated> {
    let start = std::time::Instant::now();
    let mut prev = Duration::ZERO;
    loop {
        let mut guard = OwnedAllocated::new(quota.clone());
        if guard.alloc(size).is_ok() {
            if !prev.is_zero() {
                STRICT_SST_MEMORY_QUOTA_WAIT_SECONDS
                    .with_label_values(&[path])
                    .observe(start.elapsed().as_secs_f64());
            }
            return Ok(guard);
        }
        let elapsed = start.elapsed();
        let remaining = policy.timeout.saturating_sub(elapsed);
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
        WaitPolicy {
            timeout: Duration::from_millis(timeout_ms),
            ..WaitPolicy::FAST_FAIL
        }
    }

    fn slow(total_ms: u64) -> WaitPolicy {
        WaitPolicy {
            timeout: Duration::from_millis(total_ms),
            base: Duration::from_millis(5),
            cap: Duration::from_millis(50),
        }
    }

    #[tokio::test]
    async fn test_fast_fail_timeout() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let _holder = reserve_quota_async(&quota, 1024 * 1024, fast(500), "test")
            .await
            .unwrap();
        let start = std::time::Instant::now();
        let err = reserve_quota_async(&quota, 1024, fast(500), "test")
            .await
            .err();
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
        let holder = reserve_quota_async(&quota, 1024 * 1024, slow(2000), "test")
            .await
            .unwrap();
        let quota2 = quota.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(holder);
            let _ = quota2.in_use();
        });
        let guard = reserve_quota_async(&quota, 256 * 1024, slow(2000), "test")
            .await
            .unwrap();
        assert_eq!(quota.in_use(), 256 * 1024);
        drop(guard);
        assert_eq!(quota.in_use(), 0);
    }

    #[tokio::test]
    async fn test_with_quota_bytes_clone_drop_releases() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let guard = reserve_quota_async(&quota, 512 * 1024, fast(100), "test")
            .await
            .unwrap();
        let bytes = Bytes::from_owner(WithQuota {
            data: Bytes::from(vec![0u8; 512]),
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
    async fn test_with_quota_vec_drop_releases() {
        let quota = Arc::new(MemoryQuota::new(1024 * 1024));
        let guard = reserve_quota_async(&quota, 256 * 1024, fast(100), "test")
            .await
            .unwrap();
        let wrapped = WithQuota {
            data: vec![0u8; 256],
            _quota: guard,
        };
        assert_eq!(quota.in_use(), 256 * 1024);
        drop(wrapped);
        assert_eq!(quota.in_use(), 0);
    }

    #[tokio::test]
    async fn test_decorrelated_backoff_bounded() {
        let policy = WaitPolicy::SLOW_PATIENT;
        let mut prev = Duration::ZERO;
        for _ in 0..20 {
            let next = next_backoff(prev, policy, Duration::from_secs(60));
            assert!(
                next <= policy.cap,
                "backoff {:?} exceeded cap {:?}",
                next,
                policy.cap
            );
            prev = next;
        }
    }
}
