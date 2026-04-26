// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;

use super::CommandKind;

const EWMA_ALPHA: f64 = 0.2;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CostReconcile {
    pub actual_cost: u64,
    pub refund: u64,
    pub debt: u64,
}

#[derive(Debug)]
pub struct WriteCostEstimator {
    cost_alpha_per_key: AtomicU64,
    cost_beta_per_request: AtomicU64,
    ewma_estimators: DashMap<CommandKind, EwmaEstimator>,
    ewma_cold_start_factor_bits: AtomicU64,
    ewma_min_samples_for_debt: AtomicU64,
}

impl WriteCostEstimator {
    pub fn new(
        cost_alpha_per_key: u64,
        cost_beta_per_request: u64,
        ewma_cold_start_factor: f64,
        ewma_min_samples_for_debt: u64,
    ) -> Self {
        WriteCostEstimator {
            cost_alpha_per_key: AtomicU64::new(cost_alpha_per_key),
            cost_beta_per_request: AtomicU64::new(cost_beta_per_request),
            ewma_estimators: DashMap::new(),
            ewma_cold_start_factor_bits: AtomicU64::new(ewma_cold_start_factor.to_bits()),
            ewma_min_samples_for_debt: AtomicU64::new(ewma_min_samples_for_debt),
        }
    }

    pub fn estimate(&self, estimated_write_bytes: u64, estimated_key_count: u64) -> u64 {
        self.cost(
            estimated_write_bytes,
            estimated_key_count,
            self.cost_alpha_per_key(),
            self.cost_beta_per_request(),
        )
    }

    pub fn actual_cost(&self, actual_write_bytes: u64, actual_key_count: u64) -> u64 {
        self.cost(
            actual_write_bytes,
            actual_key_count,
            self.cost_alpha_per_key(),
            self.cost_beta_per_request(),
        )
    }

    pub fn reconcile(
        &self,
        cmd_kind: CommandKind,
        estimated_cost: u64,
        actual_write_bytes: u64,
        actual_key_count: u64,
    ) -> CostReconcile {
        let actual_cost = self.actual_cost(actual_write_bytes, actual_key_count);
        let enough_samples = self.has_enough_samples(cmd_kind);
        self.observe(cmd_kind, actual_cost);

        if actual_cost < estimated_cost {
            CostReconcile {
                actual_cost,
                refund: estimated_cost - actual_cost,
                debt: 0,
            }
        } else if actual_cost > estimated_cost && enough_samples {
            CostReconcile {
                actual_cost,
                refund: 0,
                debt: actual_cost - estimated_cost,
            }
        } else {
            CostReconcile {
                actual_cost,
                refund: 0,
                debt: 0,
            }
        }
    }

    pub fn observe(&self, cmd_kind: CommandKind, actual_cost: u64) {
        let entry = self
            .ewma_estimators
            .entry(cmd_kind)
            .or_insert_with(|| EwmaEstimator::new(actual_cost, EWMA_ALPHA));
        entry.observe(actual_cost);
    }

    pub fn update_config(
        &self,
        cost_alpha_per_key: u64,
        cost_beta_per_request: u64,
        ewma_cold_start_factor: f64,
        ewma_min_samples_for_debt: u64,
    ) {
        self.cost_alpha_per_key
            .store(cost_alpha_per_key, Ordering::Release);
        self.cost_beta_per_request
            .store(cost_beta_per_request, Ordering::Release);
        self.ewma_cold_start_factor_bits
            .store(ewma_cold_start_factor.to_bits(), Ordering::Release);
        self.ewma_min_samples_for_debt
            .store(ewma_min_samples_for_debt, Ordering::Release);
    }

    pub fn cost_alpha_per_key(&self) -> u64 {
        self.cost_alpha_per_key.load(Ordering::Acquire)
    }

    pub fn cost_beta_per_request(&self) -> u64 {
        self.cost_beta_per_request.load(Ordering::Acquire)
    }

    pub fn ewma_estimate(&self, cmd_kind: CommandKind) -> Option<u64> {
        self.ewma_estimators
            .get(&cmd_kind)
            .map(|entry| entry.estimate())
    }

    fn has_enough_samples(&self, cmd_kind: CommandKind) -> bool {
        self.ewma_estimators
            .get(&cmd_kind)
            .map(|entry| {
                entry.sample_count() >= self.ewma_min_samples_for_debt.load(Ordering::Acquire)
            })
            .unwrap_or(false)
    }

    fn cost(&self, write_bytes: u64, key_count: u64, alpha: u64, beta: u64) -> u64 {
        write_bytes
            .saturating_add(alpha.saturating_mul(key_count))
            .saturating_add(beta)
    }
}

impl Default for WriteCostEstimator {
    fn default() -> Self {
        WriteCostEstimator::new(1024, 256, 1.2, 100)
    }
}

#[derive(Debug)]
pub struct EwmaEstimator {
    estimate: AtomicU64,
    sample_count: AtomicU64,
    alpha_bits: AtomicU64,
}

impl EwmaEstimator {
    fn new(initial_estimate: u64, alpha: f64) -> Self {
        EwmaEstimator {
            estimate: AtomicU64::new(initial_estimate.max(1)),
            sample_count: AtomicU64::new(0),
            alpha_bits: AtomicU64::new(alpha.to_bits()),
        }
    }

    fn observe(&self, actual_cost: u64) {
        let alpha = f64::from_bits(self.alpha_bits.load(Ordering::Acquire));
        loop {
            let current = self.estimate.load(Ordering::Acquire);
            let next =
                (current as f64 * (1.0 - alpha) + actual_cost as f64 * alpha).max(1.0) as u64;
            if self
                .estimate
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.sample_count.fetch_add(1, Ordering::AcqRel);
                return;
            }
        }
    }

    fn estimate(&self) -> u64 {
        self.estimate.load(Ordering::Acquire)
    }

    fn sample_count(&self) -> u64 {
        self.sample_count.load(Ordering::Acquire)
    }
}
