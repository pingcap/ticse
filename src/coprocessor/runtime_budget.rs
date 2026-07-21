// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use resource_control::{
    CPU_THROTTLE_FAIR_LOW_PRIORITY_DAG_WAIT_DURATION_HISTOGRAM,
    CPU_THROTTLE_LOW_PRIORITY_DAG_ALLOCATIONS, CpuThrottleManager, CpuTokenHandle, ReadLimiter,
    ThrottleError,
};
use tidb_query_common::{Result, error::StorageError};
use tidb_query_executors::interface::CoprRuntimeBudget;
use tikv_util::retry::sleep_async;

use crate::coprocessor::Error;

/// DAG batch-level CPU budget backed by the request's CPU token handle.
pub struct CpuTokenRuntimeBudget {
    token_handle: Arc<CpuTokenHandle>,
    consumed_cpu_us: AtomicU64,
}

impl CpuTokenRuntimeBudget {
    pub fn new(token_handle: Arc<CpuTokenHandle>) -> Self {
        Self {
            token_handle,
            consumed_cpu_us: AtomicU64::new(0),
        }
    }
}

#[async_trait]
impl CoprRuntimeBudget for CpuTokenRuntimeBudget {
    async fn on_batch(&self, cpu_delta_us: u64) -> Result<()> {
        let consumed_cpu_us = self
            .consumed_cpu_us
            .fetch_add(cpu_delta_us, Ordering::AcqRel)
            + cpu_delta_us;
        self.token_handle.record_actual_usage(consumed_cpu_us);
        let per_allocation_us = self
            .token_handle
            .get_runtime_config()
            .map(|(_, _, per_allocation_us)| per_allocation_us)
            .unwrap_or(0);
        let target_cpu_us = consumed_cpu_us.saturating_add(per_allocation_us);

        loop {
            let allocated_us = self.token_handle.allocated();
            if target_cpu_us <= allocated_us {
                return Ok(());
            }

            let additional_needed_us = target_cpu_us - allocated_us;
            let allocation_us = runtime_allocation_us(
                additional_needed_us,
                per_allocation_us,
                self.token_handle.max_single_runtime_allocation_us(),
            );

            match self
                .token_handle
                .allocate_more_with_wait(allocation_us)
                .await
            {
                Ok(_) => {}
                Err(ThrottleError::RequestTimeout) => {
                    warn!(
                        "[CPU throttle] Runtime CPU token allocation timeout at DAG batch boundary";
                        "keyspace_id" => self.token_handle.keyspace_id(),
                        "allocated_us" => self.token_handle.allocated(),
                        "consumed_cpu_us" => consumed_cpu_us,
                        "additional_needed_us" => additional_needed_us,
                        "allocation_us" => allocation_us,
                    );
                    return Err(cpu_throttled(
                        "[CPU throttle] Request timeout waiting for runtime CPU tokens",
                    ));
                }
                Err(err) => {
                    warn!(
                        "[CPU throttle] Runtime CPU token allocation failed at DAG batch boundary";
                        "keyspace_id" => self.token_handle.keyspace_id(),
                        "allocated_us" => self.token_handle.allocated(),
                        "consumed_cpu_us" => consumed_cpu_us,
                        "additional_needed_us" => additional_needed_us,
                        "allocation_us" => allocation_us,
                        "error" => ?err,
                    );
                    return Err(cpu_throttled(format!(
                        "[CPU throttle] Failed to allocate runtime CPU tokens: {:?}",
                        err
                    )));
                }
            }
        }
    }
}

/// Actual-CPU budget for low-priority local DAG requests in the fair read pool.
///
/// The fair read-pool permit owns global CPU accounting. This budget is a
/// secondary priority cap and therefore charges only the low-priority DAG
/// bucket at batch boundaries, then reconciles residual CPU at request end.
pub struct FairLowPriorityDagCpuRuntimeBudget {
    manager: Arc<CpuThrottleManager>,
    read_limiter: ReadLimiter,
    request_deadline: Instant,
    keyspace_id: u32,
    region_id: u64,
    consumed_cpu_us: AtomicU64,
}

impl FairLowPriorityDagCpuRuntimeBudget {
    pub fn new(
        read_limiter: ReadLimiter,
        request_deadline: Instant,
        keyspace_id: u32,
        region_id: u64,
    ) -> Option<Self> {
        let manager = read_limiter.get_cpu_throttle_manager()?;
        if !manager.is_low_priority_dag_cpu_throttle_enabled() {
            return None;
        }
        Some(Self {
            manager,
            read_limiter,
            request_deadline,
            keyspace_id,
            region_id,
            consumed_cpu_us: AtomicU64::new(0),
        })
    }

    /// Wait until the low-priority bucket has a positive signed balance.
    ///
    /// Direct local requests call this before execution. Remote requests call
    /// it only after the remote attempt fails and local fallback is selected.
    pub async fn wait_until_ready(&self) -> Result<()> {
        self.wait_for_refill("admission").await
    }

    async fn wait_for_refill(&self, stage: &str) -> Result<()> {
        let wait_start = Instant::now();
        loop {
            let retry_at = self.manager.fair_low_priority_dag_cpu_retry_at();
            if retry_at.is_none() || self.read_limiter.is_dry_run() {
                self.observe_wait(wait_start.elapsed(), stage, "success");
                return Ok(());
            }

            let now = Instant::now();
            if now >= self.request_deadline {
                self.observe_wait(wait_start.elapsed(), stage, "timeout");
                CPU_THROTTLE_LOW_PRIORITY_DAG_ALLOCATIONS
                    .with_label_values(&["fair_timeout"])
                    .inc();
                warn!(
                    "[CPU throttle] Fair low-priority DAG CPU wait timed out";
                    "keyspace_id" => self.keyspace_id,
                    "region_id" => self.region_id,
                    "debt_us" => self.manager.low_priority_dag_debt(),
                );
                return Err(cpu_throttled(
                    "[CPU throttle] Low priority DAG global CPU quota exhausted (timeout waiting for fair runtime tokens)",
                ));
            }

            let wake_at = retry_at.unwrap().min(self.request_deadline);
            let sleep_duration = wake_at.saturating_duration_since(now);
            sleep_async(if sleep_duration.is_zero() {
                Duration::from_millis(1)
            } else {
                sleep_duration
            })
            .await;
        }
    }

    fn observe_wait(&self, wait_duration: Duration, stage: &str, result: &str) {
        CPU_THROTTLE_FAIR_LOW_PRIORITY_DAG_WAIT_DURATION_HISTOGRAM
            .with_label_values(&[stage, result])
            .observe(wait_duration.as_secs_f64());
    }
}

#[async_trait]
impl CoprRuntimeBudget for FairLowPriorityDagCpuRuntimeBudget {
    async fn on_batch(&self, cpu_delta_us: u64) -> Result<()> {
        self.consumed_cpu_us
            .fetch_add(cpu_delta_us, Ordering::AcqRel);
        let has_debt = self.manager.consume_fair_low_priority_dag_cpu(cpu_delta_us);
        if !has_debt || self.read_limiter.is_dry_run() {
            return Ok(());
        }
        self.wait_for_refill("runtime").await
    }

    async fn on_request_end(&self, cpu_total_us: u64) -> Result<()> {
        let consumed_cpu_us = self.consumed_cpu_us.load(Ordering::Acquire);
        let residual_cpu_us = cpu_total_us.saturating_sub(consumed_cpu_us);
        if residual_cpu_us == 0 {
            return Ok(());
        }
        self.on_batch(residual_cpu_us).await
    }
}

fn runtime_allocation_us(
    additional_needed_us: u64,
    per_allocation_us: u64,
    max_allocation_us: u64,
) -> u64 {
    let allocation_us = if per_allocation_us > 0 {
        additional_needed_us.max(per_allocation_us)
    } else {
        additional_needed_us
    };
    allocation_us.min(max_allocation_us.max(1))
}

fn cpu_throttled(message: impl Into<String>) -> tidb_query_common::Error {
    StorageError::from(Error::CpuThrottled(message.into())).into()
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc, time::Instant};

    use resource_control::{Config, CpuThrottleConfig, CpuThrottleManager, ReadLimiter};
    use tidb_query_executors::interface::CoprRuntimeBudget;

    use super::{FairLowPriorityDagCpuRuntimeBudget, runtime_allocation_us};

    fn fair_low_priority_budget(
        dry_run: bool,
        request_deadline: Instant,
    ) -> (FairLowPriorityDagCpuRuntimeBudget, Arc<CpuThrottleManager>) {
        let mut throttle_config = CpuThrottleConfig::default();
        throttle_config.low_priority_dag_global_enabled = true;
        throttle_config.low_priority_dag_global_ratio = 1.0;
        throttle_config.refill_interval_ms = 100;
        throttle_config.burst_window_ms = 100;
        let manager = Arc::new(CpuThrottleManager::new(
            throttle_config,
            100,
            HashMap::new(),
        ));
        let mut config = Config::default();
        config.dry_run = dry_run;
        let read_limiter = ReadLimiter::new(config);
        read_limiter.set_cpu_throttle_manager(manager.clone());
        let budget =
            FairLowPriorityDagCpuRuntimeBudget::new(read_limiter, request_deadline, 1, 2).unwrap();
        (budget, manager)
    }

    #[test]
    fn test_runtime_allocation_covers_deficit_in_one_chunk() {
        assert_eq!(runtime_allocation_us(8_000, 2_000, 20_000), 8_000);
    }

    #[test]
    fn test_runtime_allocation_preserves_min_chunk() {
        assert_eq!(runtime_allocation_us(500, 2_000, 20_000), 2_000);
    }

    #[test]
    fn test_runtime_allocation_caps_single_bucket_attempt() {
        assert_eq!(runtime_allocation_us(30_000, 2_000, 10_000), 10_000);
    }

    #[tokio::test]
    async fn test_fair_low_priority_runtime_budget_charges_only_low_bucket() {
        let (budget, manager) =
            fair_low_priority_budget(false, Instant::now() + std::time::Duration::from_secs(1));

        budget.on_batch(40).await.unwrap();
        budget.on_request_end(70).await.unwrap();

        assert_eq!(manager.low_priority_dag_available(), 30);
        assert_eq!(manager.low_priority_dag_debt(), 0);
        assert_eq!(manager.global_available(), 100);
    }

    #[tokio::test]
    async fn test_fair_low_priority_runtime_budget_dry_run_tracks_debt_without_waiting() {
        let (budget, manager) =
            fair_low_priority_budget(true, Instant::now() + std::time::Duration::from_secs(1));

        budget.on_batch(150).await.unwrap();

        assert_eq!(manager.low_priority_dag_available(), 0);
        assert_eq!(manager.low_priority_dag_debt(), 50);
        assert_eq!(manager.global_available(), 100);
    }

    #[tokio::test]
    async fn test_fair_low_priority_runtime_budget_initial_wait_respects_deadline() {
        let (budget, manager) = fair_low_priority_budget(false, Instant::now());
        assert!(!manager.consume_fair_low_priority_dag_cpu(100));

        assert!(budget.wait_until_ready().await.is_err());
        assert_eq!(manager.low_priority_dag_available(), 0);
    }
}
