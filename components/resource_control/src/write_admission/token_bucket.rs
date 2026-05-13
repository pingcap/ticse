// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use super::util::f64_to_u64_saturating;

pub struct BucketReservation {
    bucket: Arc<WriteTokenBucket>,
    reserved_tokens: AtomicU64,
    reserved_debt: AtomicU64,
}

impl BucketReservation {
    pub(crate) fn new(
        bucket: Arc<WriteTokenBucket>,
        reserved_tokens: u64,
        reserved_debt: u64,
    ) -> Self {
        BucketReservation {
            bucket,
            reserved_tokens: AtomicU64::new(reserved_tokens),
            reserved_debt: AtomicU64::new(reserved_debt),
        }
    }

    pub fn bucket(&self) -> Arc<WriteTokenBucket> {
        Arc::clone(&self.bucket)
    }

    pub fn reserved_tokens(&self) -> u64 {
        self.reserved_tokens.load(Ordering::Acquire)
    }

    pub fn reserved_debt(&self) -> u64 {
        self.reserved_debt.load(Ordering::Acquire)
    }

    pub(crate) fn rollback(&self) {
        let reserved_debt = self.reserved_debt.swap(0, Ordering::AcqRel);
        let reserved_tokens = self.reserved_tokens.swap(0, Ordering::AcqRel);
        self.bucket
            .cancel_reserved_cost(reserved_tokens, reserved_debt);
    }

    pub(crate) fn refund_cost(&self, refund_cost: u64) {
        let debt_refund = take_reserved(&self.reserved_debt, refund_cost);
        if debt_refund > 0 {
            self.bucket.sub_debt(debt_refund);
        }
        let token_refund = refund_cost.saturating_sub(debt_refund);
        let token_refund = take_reserved(&self.reserved_tokens, token_refund);
        if token_refund != 0 {
            self.bucket.release(token_refund);
        }
    }
}

#[derive(Debug)]
pub struct WriteTokenBucket {
    capacity: AtomicU64,
    available_tokens: AtomicU64,
    base_refill_rate: AtomicU64,
    current_refill_rate: AtomicU64,
    bucket_burst_seconds_bits: AtomicU64,
    debt: AtomicU64,
    enabled: AtomicBool,
    retired: AtomicBool,
}

impl WriteTokenBucket {
    pub fn new(refill_rate: u64, bucket_burst_seconds: f64) -> Arc<Self> {
        let capacity = capacity_for_rate(refill_rate, bucket_burst_seconds);
        Arc::new(WriteTokenBucket {
            capacity: AtomicU64::new(capacity),
            available_tokens: AtomicU64::new(capacity),
            base_refill_rate: AtomicU64::new(refill_rate),
            current_refill_rate: AtomicU64::new(refill_rate),
            bucket_burst_seconds_bits: AtomicU64::new(bucket_burst_seconds.to_bits()),
            debt: AtomicU64::new(0),
            enabled: AtomicBool::new(true),
            retired: AtomicBool::new(false),
        })
    }

    pub fn with_initial_tokens(
        refill_rate: u64,
        bucket_burst_seconds: f64,
        initial_tokens: u64,
    ) -> Arc<Self> {
        let bucket = Self::new(refill_rate, bucket_burst_seconds);
        bucket.set_available_tokens(initial_tokens);
        bucket
    }

    pub fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Acquire)
    }

    pub fn available_tokens(&self) -> u64 {
        self.available_tokens.load(Ordering::Acquire)
    }

    pub fn debt(&self) -> u64 {
        self.debt.load(Ordering::Acquire)
    }

    pub fn current_refill_rate(&self) -> u64 {
        self.current_refill_rate.load(Ordering::Acquire)
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }

    pub fn try_consume(self: &Arc<Self>, cost: u64) -> Option<BucketReservation> {
        if !self.enabled.load(Ordering::Acquire) || self.retired.load(Ordering::Acquire) {
            return None;
        }
        loop {
            let available = self.available_tokens.load(Ordering::Acquire);
            if available < cost {
                return None;
            }
            let next = available - cost;
            if self
                .available_tokens
                .compare_exchange(available, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(BucketReservation::new(Arc::clone(self), cost, 0));
            }
        }
    }

    pub fn try_reserve(
        self: &Arc<Self>,
        cost: u64,
        allow_overdraft: bool,
        max_overdraft_ratio: f64,
    ) -> Option<BucketReservation> {
        if let Some(reservation) = self.try_consume(cost) {
            return Some(reservation);
        }
        if !allow_overdraft {
            return None;
        }
        self.try_overdraft(cost, max_overdraft_ratio)
    }

    fn try_overdraft(
        self: &Arc<Self>,
        cost: u64,
        max_overdraft_ratio: f64,
    ) -> Option<BucketReservation> {
        if !self.enabled.load(Ordering::Acquire) || self.retired.load(Ordering::Acquire) {
            return None;
        }
        if self.debt() != 0 {
            return None;
        }
        let capacity = self.capacity();
        if capacity == 0 || cost > overdraft_limit(capacity, max_overdraft_ratio) {
            return None;
        }
        loop {
            let current = self.available_tokens.load(Ordering::Acquire);
            if current >= cost {
                return self.try_consume(cost);
            }
            // Reserve whatever tokens are currently available and account for
            // the remainder as debt. This lets an oversized queue-head request
            // make bounded progress without requiring the bucket to be exactly
            // full at dispatch time.
            if self
                .available_tokens
                .compare_exchange(current, 0, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            let reserved_debt = cost - current;
            if self
                .debt
                .compare_exchange(0, reserved_debt, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(BucketReservation::new(
                    Arc::clone(self),
                    current,
                    reserved_debt,
                ));
            }
            self.release(current);
            return None;
        }
    }

    pub fn release(&self, tokens: u64) {
        if tokens == 0 {
            return;
        }
        let capacity = self.capacity();
        loop {
            let current = self.available_tokens.load(Ordering::Acquire);
            let next = current.saturating_add(tokens).min(capacity);
            if self
                .available_tokens
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    pub fn refill(&self, interval: Duration) {
        if !self.enabled.load(Ordering::Acquire) || self.retired.load(Ordering::Acquire) {
            return;
        }
        let refill = refill_tokens(self.current_refill_rate(), interval);
        if refill == 0 {
            return;
        }
        let remaining = self.pay_debt(refill);
        if remaining > 0 {
            self.release(remaining);
        }
    }

    pub fn update_rate(&self, new_refill_rate: u64) {
        self.current_refill_rate
            .store(new_refill_rate, Ordering::Release);
        let capacity = capacity_for_rate(new_refill_rate, self.bucket_burst_seconds());
        self.capacity.store(capacity, Ordering::Release);
        self.clamp_available_to_capacity(capacity);
    }

    pub fn update_base_refill_rate(&self, new_base_refill_rate: u64) {
        self.base_refill_rate
            .store(new_base_refill_rate, Ordering::Release);
    }

    pub fn add_debt(&self, amount: u64) {
        if amount == 0 {
            return;
        }
        self.debt.fetch_add(amount, Ordering::AcqRel);
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub(crate) fn set_available_tokens(&self, tokens: u64) {
        self.available_tokens
            .store(tokens.min(self.capacity()), Ordering::Release);
    }

    fn cancel_reserved_cost(&self, reserved_tokens: u64, reserved_debt: u64) {
        if reserved_debt > 0 {
            self.sub_debt(reserved_debt);
        }
        if reserved_tokens > 0 {
            self.release(reserved_tokens);
        }
    }

    fn sub_debt(&self, amount: u64) {
        loop {
            let current = self.debt.load(Ordering::Acquire);
            let next = current.saturating_sub(amount);
            if self
                .debt
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    fn pay_debt(&self, refill: u64) -> u64 {
        loop {
            let current = self.debt.load(Ordering::Acquire);
            if current == 0 {
                return refill;
            }
            let paid = refill.min(current);
            let next = current - paid;
            if self
                .debt
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return refill - paid;
            }
        }
    }

    fn clamp_available_to_capacity(&self, capacity: u64) {
        loop {
            let current = self.available_tokens.load(Ordering::Acquire);
            if current <= capacity {
                return;
            }
            if self
                .available_tokens
                .compare_exchange(current, capacity, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    fn bucket_burst_seconds(&self) -> f64 {
        f64::from_bits(self.bucket_burst_seconds_bits.load(Ordering::Acquire))
    }
}

fn capacity_for_rate(refill_rate: u64, bucket_burst_seconds: f64) -> u64 {
    f64_to_u64_saturating(refill_rate as f64 * bucket_burst_seconds.max(0.0))
}

fn refill_tokens(refill_rate: u64, interval: Duration) -> u64 {
    f64_to_u64_saturating(refill_rate as f64 * interval.as_secs_f64())
}

fn overdraft_limit(capacity: u64, max_overdraft_ratio: f64) -> u64 {
    f64_to_u64_saturating(capacity as f64 * max_overdraft_ratio.max(1.0))
}

fn take_reserved(counter: &AtomicU64, requested: u64) -> u64 {
    if requested == 0 {
        return 0;
    }
    loop {
        let current = counter.load(Ordering::Acquire);
        if current == 0 {
            return 0;
        }
        let taken = current.min(requested);
        let next = current - taken;
        if counter
            .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return taken;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_refunds_track_remaining_reserved_debt_and_tokens() {
        let bucket = WriteTokenBucket::new(100, 1.0);
        let reservation = bucket.try_reserve(150, true, 2.0).unwrap();
        assert_eq!(bucket.debt(), 50);
        assert_eq!(bucket.available_tokens(), 0);

        reservation.refund_cost(30);
        assert_eq!(bucket.debt(), 20);
        assert_eq!(bucket.available_tokens(), 0);

        reservation.refund_cost(30);
        assert_eq!(bucket.debt(), 0);
        assert_eq!(bucket.available_tokens(), 10);

        reservation.rollback();
        assert_eq!(bucket.available_tokens(), 100);
        assert_eq!(bucket.debt(), 0);
    }

    #[test]
    fn overdraft_reserves_partial_available_tokens() {
        let bucket = WriteTokenBucket::new(100, 1.0);
        let existing = bucket.try_consume(60).unwrap();
        assert_eq!(bucket.available_tokens(), 40);

        let reservation = bucket.try_reserve(80, true, 2.0).unwrap();

        assert_eq!(reservation.reserved_tokens(), 40);
        assert_eq!(reservation.reserved_debt(), 40);
        assert_eq!(bucket.available_tokens(), 0);
        assert_eq!(bucket.debt(), 40);

        reservation.rollback();
        assert_eq!(bucket.available_tokens(), 40);
        assert_eq!(bucket.debt(), 0);
        existing.rollback();
        assert_eq!(bucket.available_tokens(), 100);
    }
}
