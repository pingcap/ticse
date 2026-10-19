// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Startup-fixed SQL classification and measured-CPU budgets for fair pools.
//! Class zero is the tenant aggregate; unclassified work charges that parent
//! without a child cap. These budgets never borrow from another class or the
//! global bucket, even when the legacy CPU throttle permits bursting.

use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::{Duration, Instant},
};

use prometheus::{IntCounter, IntGauge};
use serde::Deserialize;

use crate::{
    CpuTokenBucket,
    cpu_throttle::refill_rate_to_capacity,
    metrics::{
        CPU_THROTTLE_SQL_CLASS_AVAILABLE, CPU_THROTTLE_SQL_CLASS_CAPACITY,
        CPU_THROTTLE_SQL_CLASS_CPU, CPU_THROTTLE_SQL_CLASS_DEBT,
        CPU_THROTTLE_SQL_CLASS_REFILL_RATE, CPU_THROTTLE_SQL_CLASS_WAITS,
    },
};

const MAX_LIMITS: usize = 1024;
const MAX_CLASSES_PER_KEYSPACE: usize = 32;
const MAX_SELECTORS_PER_CLASS: usize = 64;
const MAX_CONFIG_BYTES: usize = 1024 * 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SqlClassLimit {
    keyspace_id: u32,
    class_id: u32,
    name: String,
    max_ratio: f64,
    #[serde(default)]
    resource_groups: Vec<String>,
    #[serde(default)]
    sql_digests: Vec<String>,
}

fn parse_limits(value: &str) -> Result<Vec<SqlClassLimit>, String> {
    if value.len() > MAX_CONFIG_BYTES {
        return Err("sql-class-cpu-limits exceeds 1 MiB".into());
    }
    let limits: Vec<SqlClassLimit> = serde_json::from_str(value)
        .map_err(|err| format!("invalid sql-class-cpu-limits: {err}"))?;
    if limits.len() > MAX_LIMITS {
        return Err(format!(
            "sql-class-cpu-limits supports at most {MAX_LIMITS} classes"
        ));
    }
    let mut ids = HashSet::new();
    let mut names = HashSet::new();
    let mut groups = HashSet::new();
    let mut digests = HashSet::new();
    let mut counts = HashMap::<u32, usize>::new();
    for limit in &limits {
        if limit.class_id == 0 || !ids.insert((limit.keyspace_id, limit.class_id)) {
            return Err("SQL class IDs must be nonzero and unique within a keyspace".into());
        }
        if limit.name.is_empty()
            || limit.name.len() > 64
            || limit.name.trim() != limit.name
            || !names.insert((limit.keyspace_id, &limit.name))
        {
            return Err("SQL class names must be unique within a keyspace and contain 1..=64 bytes without surrounding whitespace".into());
        }
        if !(limit.max_ratio.is_finite() && 0.0 < limit.max_ratio && limit.max_ratio <= 1.0) {
            return Err("SQL class max_ratio must be finite and in (0, 1]".into());
        }
        let count = counts.entry(limit.keyspace_id).or_default();
        *count += 1;
        if *count > MAX_CLASSES_PER_KEYSPACE {
            return Err(format!(
                "a keyspace supports at most {MAX_CLASSES_PER_KEYSPACE} SQL classes"
            ));
        }
        let selectors = limit.resource_groups.len() + limit.sql_digests.len();
        if selectors == 0 || selectors > MAX_SELECTORS_PER_CLASS {
            return Err(format!(
                "a SQL class needs 1..={MAX_SELECTORS_PER_CLASS} selectors"
            ));
        }
        for group in &limit.resource_groups {
            if group.is_empty()
                || group.len() > 128
                || group.trim() != group
                || !groups.insert((limit.keyspace_id, group))
            {
                return Err("resource-group selectors must be unique within a keyspace and contain 1..=128 bytes without surrounding whitespace".into());
            }
        }
        for digest in &limit.sql_digests {
            let bytes = decode_digest(digest)?;
            if !digests.insert((limit.keyspace_id, bytes)) {
                return Err("SQL digest selectors must be unique within a keyspace".into());
            }
        }
    }
    Ok(limits)
}

fn decode_digest(value: &str) -> Result<Vec<u8>, String> {
    if value.len() != 64 {
        return Err("SQL digest selectors must contain exactly 64 hexadecimal characters".into());
    }
    hex::decode(value).map_err(|_| "SQL digest selectors must be hexadecimal".into())
}

/// Validates policy and recognizes empty arrays regardless of JSON whitespace.
pub fn has_sql_class_cpu_limits(value: &str) -> Result<bool, String> {
    parse_limits(value).map(|limits| !limits.is_empty())
}

/// Validates policy and returns the tenants that require a finite CPU quota.
pub fn sql_class_keyspaces(value: &str) -> Result<HashSet<u32>, String> {
    parse_limits(value).map(|limits| limits.into_iter().map(|limit| limit.keyspace_id).collect())
}

struct BudgetMetrics {
    cpu: IntCounter,
    waits: IntCounter,
    available: IntGauge,
    debt: IntGauge,
    capacity: IntGauge,
    refill_rate: IntGauge,
}

impl BudgetMetrics {
    fn new(keyspace_id: u32, class_id: u32) -> Self {
        let keyspace = keyspace_id.to_string();
        let class = class_id.to_string();
        let labels = &[keyspace.as_str(), class.as_str()];
        Self {
            cpu: CPU_THROTTLE_SQL_CLASS_CPU.with_label_values(labels),
            waits: CPU_THROTTLE_SQL_CLASS_WAITS.with_label_values(labels),
            available: CPU_THROTTLE_SQL_CLASS_AVAILABLE.with_label_values(labels),
            debt: CPU_THROTTLE_SQL_CLASS_DEBT.with_label_values(labels),
            capacity: CPU_THROTTLE_SQL_CLASS_CAPACITY.with_label_values(labels),
            refill_rate: CPU_THROTTLE_SQL_CLASS_REFILL_RATE.with_label_values(labels),
        }
    }

    fn update(&self, bucket: &CpuTokenBucket) {
        let gauge = |value: u64| value.min(i64::MAX as u64) as i64;
        self.available.set(gauge(bucket.available()));
        self.debt.set(gauge(bucket.debt()));
        self.capacity.set(gauge(bucket.capacity()));
        self.refill_rate.set(gauge(bucket.base_refill_rate()));
    }
}

struct Budget {
    ratio: f64,
    bucket: CpuTokenBucket,
    metrics: BudgetMetrics,
}

impl Budget {
    fn new(keyspace_id: u32, class_id: u32, ratio: f64, interval: Duration) -> Self {
        Self {
            ratio,
            bucket: CpuTokenBucket::new(0, 0, interval, 0),
            metrics: BudgetMetrics::new(keyspace_id, class_id),
        }
    }

    fn update_quota(&self, parent_quota: u64, interval_ms: u64, burst_ms: u64) {
        // Whole-microsecond buckets have at most 1us of rounding error per
        // refill. Keep a positive parent usable even when its class share is
        // below 1us, while an unknown/zero parent remains unavailable.
        let quota = if parent_quota == 0 || self.ratio == 1.0 {
            parent_quota
        } else {
            ((parent_quota as f64 * self.ratio).floor() as u64)
                .max(1)
                .min(parent_quota)
        };
        if self.bucket.base_refill_rate() != quota {
            // Settle elapsed time at the old rate before replacing it. The
            // bucket stays alive so a quota change cannot erase CPU debt.
            self.bucket.refill();
            self.bucket
                .update_quota(refill_rate_to_capacity(quota, interval_ms, burst_ms), quota);
        }
        self.bucket.refill();
        self.metrics.update(&self.bucket);
    }

    fn refill(&self) {
        if self.bucket.refill() {
            self.metrics.update(&self.bucket);
        }
    }

    fn charge(&self, cpu_us: u64) -> bool {
        self.bucket.allocate_with_debt(cpu_us);
        self.metrics.cpu.inc_by(cpu_us);
        self.metrics.update(&self.bucket);
        !self.bucket.has_positive_available_with_debt()
    }

    fn retry_at(&self) -> Option<Instant> {
        if self.bucket.has_positive_available_with_debt() {
            None
        } else {
            self.metrics.waits.inc();
            Some(self.bucket.next_refill_deadline())
        }
    }
}

struct TenantLedger {
    parent: Budget,
    children: HashMap<u32, Budget>,
}

impl TenantLedger {
    fn prepare(&self, quota: Option<u64>, class_id: u32, interval_ms: u64, burst_ms: u64) {
        // A ratio of an unknown or unlimited quota has no finite definition.
        // Keep the tenant blocked until a finite parent quota is available.
        let quota = quota.filter(|q| *q != u64::MAX).unwrap_or(0);
        if self.parent.bucket.base_refill_rate() != quota {
            self.parent.update_quota(quota, interval_ms, burst_ms);
            for budget in self.children.values() {
                budget.update_quota(quota, interval_ms, burst_ms);
            }
        } else {
            self.parent.refill();
            if let Some(child) = self.children.get(&class_id) {
                child.refill();
            }
        }
    }
}

struct TenantPolicy {
    resource_groups: HashMap<String, u32>,
    sql_digests: HashMap<Vec<u8>, u32>,
    ledger: Mutex<TenantLedger>,
}

/// Bounded, startup-fixed classification rules with one serialized ledger per
/// configured tenant. At most 1024 classes and 32 classes per tenant are kept.
/// Class zero denotes the shared tenant parent, not an additional child quota.
pub struct SqlClassCpuLimits {
    tenants: HashMap<u32, TenantPolicy>,
    refill_interval_ms: u64,
    burst_window_ms: u64,
}

impl SqlClassCpuLimits {
    /// Builds immutable selectors and initially unavailable CPU budgets.
    pub fn new(value: &str, refill_interval_ms: u64, burst_window_ms: u64) -> Result<Self, String> {
        let limits = parse_limits(value)?;
        let interval = Duration::from_millis(refill_interval_ms);
        let mut tenants = HashMap::<u32, TenantPolicy>::new();
        for limit in limits {
            let tenant = tenants
                .entry(limit.keyspace_id)
                .or_insert_with(|| TenantPolicy {
                    resource_groups: HashMap::new(),
                    sql_digests: HashMap::new(),
                    ledger: Mutex::new(TenantLedger {
                        parent: Budget::new(limit.keyspace_id, 0, 1.0, interval),
                        children: HashMap::new(),
                    }),
                });
            tenant.ledger.get_mut().unwrap().children.insert(
                limit.class_id,
                Budget::new(limit.keyspace_id, limit.class_id, limit.max_ratio, interval),
            );
            tenant.resource_groups.extend(
                limit
                    .resource_groups
                    .into_iter()
                    .map(|group| (group, limit.class_id)),
            );
            for digest in limit.sql_digests {
                tenant
                    .sql_digests
                    .insert(decode_digest(&digest)?, limit.class_id);
            }
        }
        Ok(Self {
            tenants,
            refill_interval_ms,
            burst_window_ms,
        })
    }

    /// Whether no tenant has configured SQL class limits.
    pub fn is_empty(&self) -> bool {
        self.tenants.is_empty()
    }

    /// Whether the keyspace has a policy, including for its default class.
    pub fn contains_keyspace(&self, keyspace_id: u32) -> bool {
        self.tenants.contains_key(&keyspace_id)
    }

    /// Enumerates the immutable tenant set for proactive quota discovery.
    pub fn keyspace_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.tenants.keys().copied()
    }

    /// Resource-group matches take precedence over digest matches. Selectors
    /// are exact and scoped to the keyspace; zero denotes unclassified work.
    pub fn classify(&self, keyspace_id: u32, resource_group: &str, digest: &[u8]) -> u32 {
        let Some(tenant) = self.tenants.get(&keyspace_id) else {
            return 0;
        };
        tenant
            .resource_groups
            .get(resource_group)
            .or_else(|| tenant.sql_digests.get(digest))
            .copied()
            .unwrap_or(0)
    }

    /// Reconciles a published parent-quota change immediately, before future
    /// refill intervals can accrue at the previous rate. Read the authoritative
    /// quota under the ledger lock, as for admission and measured CPU charges.
    pub fn synchronize_quota(&self, keyspace_id: u32, quota: impl FnOnce() -> Option<u64>) {
        let Some(tenant) = self.tenants.get(&keyspace_id) else {
            return;
        };
        tenant.ledger.lock().unwrap().prepare(
            quota(),
            0,
            self.refill_interval_ms,
            self.burst_window_ms,
        );
    }

    /// Freezes every SQL budget's refill clock for deterministic manager tests.
    #[cfg(test)]
    pub fn set_elapsed_ms_for_test(&self, elapsed_ms: u64) {
        for tenant in self.tenants.values() {
            let ledger = tenant.ledger.lock().unwrap();
            for budget in std::iter::once(&ledger.parent).chain(ledger.children.values()) {
                budget.bucket.set_elapsed_ms_for_test(elapsed_ms);
            }
        }
    }

    /// Checks the tenant and selected class against one current parent quota.
    /// The quota is read under the ledger lock so concurrent callers cannot
    /// restore a stale quota after another caller has reconciled a newer value.
    pub fn retry_at(
        &self,
        keyspace_id: u32,
        class_id: u32,
        quota: impl FnOnce() -> Option<u64>,
    ) -> Option<Instant> {
        let tenant = self.tenants.get(&keyspace_id)?;
        let ledger = tenant.ledger.lock().unwrap();
        ledger.prepare(
            quota(),
            class_id,
            self.refill_interval_ms,
            self.burst_window_ms,
        );
        let parent = ledger.parent.retry_at();
        let child = if class_id == 0 {
            None
        } else {
            match ledger.children.get(&class_id) {
                Some(budget) => budget.retry_at(),
                // Metadata must originate from this process's classifier.
                // An invalid nonzero identity must not bypass child admission.
                None => Some(ledger.parent.bucket.next_refill_deadline()),
            }
        };
        parent.into_iter().chain(child).max()
    }

    /// Charges measured CPU to the parent and child atomically, retaining debt
    /// for the next admission check. No request reservation needs refunding.
    pub fn consume(
        &self,
        keyspace_id: u32,
        class_id: u32,
        cpu_us: u64,
        quota: impl FnOnce() -> Option<u64>,
    ) -> bool {
        let Some(tenant) = self.tenants.get(&keyspace_id) else {
            return false;
        };
        let ledger = tenant.ledger.lock().unwrap();
        ledger.prepare(
            quota(),
            class_id,
            self.refill_interval_ms,
            self.burst_window_ms,
        );
        let parent_exhausted = ledger.parent.charge(cpu_us);
        let child_exhausted = class_id != 0
            && ledger
                .children
                .get(&class_id)
                .is_none_or(|budget| budget.charge(cpu_us));
        parent_exhausted || child_exhausted
    }

    /// Clears only simulated accounting when leaving registered dry-run mode.
    pub fn reset_after_dry_run(&self) {
        for tenant in self.tenants.values() {
            let ledger = tenant.ledger.lock().unwrap();
            for budget in std::iter::once(&ledger.parent).chain(ledger.children.values()) {
                budget.bucket.reset_to_capacity();
                budget.metrics.update(&budget.bucket);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLICY: &str = r#"[
        {"keyspace_id":1,"class_id":7,"name":"batch","max_ratio":0.8,
         "resource_groups":["batch"],"sql_digests":["1111111111111111111111111111111111111111111111111111111111111111"]},
        {"keyspace_id":1,"class_id":9,"name":"report","max_ratio":0.7,
         "resource_groups":["report"]},
        {"keyspace_id":2,"class_id":7,"name":"batch","max_ratio":0.8,
         "resource_groups":["batch"]}
    ]"#;

    fn limits() -> SqlClassCpuLimits {
        limits_with_timing(60_000, 60_000)
    }

    fn limits_with_timing(interval_ms: u64, burst_ms: u64) -> SqlClassCpuLimits {
        let limits = SqlClassCpuLimits::new(POLICY, interval_ms, burst_ms).unwrap();
        set_elapsed_ms(&limits, 0);
        limits
    }

    fn set_elapsed_ms(limits: &SqlClassCpuLimits, elapsed_ms: u64) {
        limits.set_elapsed_ms_for_test(elapsed_ms);
    }

    #[test]
    fn test_seventy_and_eighty_percent_caps_stop_at_exact_cpu_boundary() {
        for (class_id, class_quota) in [(9, 700), (7, 800)] {
            let limits = limits_with_timing(10, 10);
            assert!(!limits.consume(1, class_id, class_quota - 1, || Some(1_000)));
            assert!(limits.retry_at(1, class_id, || Some(1_000)).is_none());
            assert!(limits.consume(1, class_id, 1, || Some(1_000)));
            assert!(limits.retry_at(1, class_id, || Some(1_000)).is_some());

            // The capped class cannot borrow the parent's remaining CPU, but
            // the default class can consume it up to the exact parent cap.
            assert!(limits.retry_at(1, 0, || Some(1_000)).is_none());
            assert!(!limits.consume(1, 0, 1_000 - class_quota - 1, || Some(1_000)));
            assert!(limits.consume(1, 0, 1, || Some(1_000)));
            assert!(limits.retry_at(1, 0, || Some(1_000)).is_some());
            let ledger = limits.tenants[&1].ledger.lock().unwrap();
            assert_eq!(ledger.parent.bucket.debt(), 0);
            assert_eq!(ledger.children[&class_id].bucket.debt(), 0);
        }
    }

    #[test]
    fn test_repeated_refills_repay_cpu_debt_and_preserve_class_ratio() {
        for (class_id, class_quota) in [(9, 700), (7, 800)] {
            let limits = limits_with_timing(10, 10);
            let mut class_cpu = 0;
            let mut parent_cpu = 0;
            for interval in 0..100 {
                set_elapsed_ms(&limits, interval * 10);
                assert!(limits.retry_at(1, class_id, || Some(1_000)).is_none());
                // A running task overshoots its initial cap by 17us. The next
                // refill must repay that debt before making new CPU available.
                let cpu = match interval {
                    0 => class_quota + 17,
                    1 => class_quota - 17,
                    _ => class_quota,
                };
                assert!(limits.consume(1, class_id, cpu, || Some(1_000)));
                assert!(limits.retry_at(1, class_id, || Some(1_000)).is_some());
                assert!(limits.consume(1, 0, 1_000 - cpu, || Some(1_000)));
                assert!(limits.retry_at(1, 0, || Some(1_000)).is_some());
                class_cpu += cpu;
                parent_cpu += 1_000;
            }
            assert_eq!(class_cpu, class_quota * 100);
            assert_eq!(parent_cpu, 100_000);
            let ledger = limits.tenants[&1].ledger.lock().unwrap();
            assert_eq!(ledger.children[&class_id].bucket.debt(), 0);
        }
    }

    #[test]
    fn test_burst_window_bounds_saved_cpu_without_changing_refill_rate() {
        for burst_ms in [10, 30, 100] {
            for (class_id, class_quota) in [(9, 700), (7, 800)] {
                let limits = limits_with_timing(10, burst_ms);
                let parent_capacity = 1_000 * burst_ms / 10;
                let class_capacity = class_quota * burst_ms / 10;
                assert!(limits.consume(1, class_id, class_capacity, || Some(1_000)));
                assert!(limits.consume(1, 0, parent_capacity - class_capacity, || Some(1_000)));

                set_elapsed_ms(&limits, 9);
                assert!(limits.retry_at(1, class_id, || Some(1_000)).is_some());
                set_elapsed_ms(&limits, 10);
                assert!(limits.retry_at(1, class_id, || Some(1_000)).is_none());
                assert!(limits.consume(1, class_id, class_quota, || Some(1_000)));
                assert!(limits.consume(1, 0, 1_000 - class_quota, || Some(1_000)));

                // Long idle periods replenish only the configured burst
                // window, even after many complete refill intervals elapse.
                set_elapsed_ms(&limits, 10_000);
                assert!(limits.retry_at(1, class_id, || Some(1_000)).is_none());
                let ledger = limits.tenants[&1].ledger.lock().unwrap();
                assert_eq!(ledger.parent.bucket.available(), parent_capacity);
                assert_eq!(
                    ledger.children[&class_id].bucket.available(),
                    class_capacity
                );
                assert_eq!(
                    ledger.children[&class_id].bucket.base_refill_rate(),
                    class_quota
                );
            }
        }
    }

    #[test]
    fn test_quota_resize_preserves_debt_and_dry_run_reset_restores_new_budget() {
        for (class_id, class_quota) in [(9, 700), (7, 800)] {
            let limits = limits_with_timing(10, 10);
            let consumed = class_quota + 100;
            assert!(limits.consume(1, class_id, consumed, || Some(1_000)));
            set_elapsed_ms(&limits, 5);
            assert!(limits.retry_at(1, class_id, || Some(500)).is_some());
            {
                let ledger = limits.tenants[&1].ledger.lock().unwrap();
                assert_eq!(ledger.parent.bucket.debt(), consumed - 500);
                assert_eq!(
                    ledger.children[&class_id].bucket.debt(),
                    consumed - class_quota / 2
                );
            }
            assert!(limits.retry_at(1, class_id, || Some(2_000)).is_none());
            assert!(limits.consume(1, class_id, 2 * class_quota - consumed + 1, || Some(2_000)));
            assert!(limits.retry_at(1, class_id, || Some(500)).is_some());

            limits.reset_after_dry_run();
            assert!(limits.retry_at(1, class_id, || Some(500)).is_none());
            assert!(limits.consume(1, class_id, class_quota / 2, || Some(500)));
            assert!(limits.consume(1, 0, 500 - class_quota / 2, || Some(500)));
            set_elapsed_ms(&limits, 14);
            assert!(limits.retry_at(1, class_id, || Some(500)).is_some());
            set_elapsed_ms(&limits, 15);
            assert!(limits.retry_at(1, class_id, || Some(500)).is_none());
            // Recovery must retain the resized rate instead of restoring the
            // initial quota or refilling a second time at the same boundary.
            assert!(limits.consume(1, class_id, class_quota / 2, || Some(500)));
            assert!(limits.retry_at(1, class_id, || Some(500)).is_some());
        }
    }

    #[test]
    fn test_classification_is_tenant_scoped_with_explicit_group_precedence() {
        let limits = limits();
        assert_eq!(limits.classify(1, "", &[0x11; 32]), 7);
        assert_eq!(limits.classify(1, "report", &[0x11; 32]), 9);
        assert_eq!(limits.classify(2, "report", &[0x11; 32]), 0);
        assert_eq!(limits.classify(2, "batch", &[]), 7);
        assert_eq!(limits.classify(3, "batch", &[0x11; 32]), 0);
        assert_eq!(limits.classify(1, "batch ", &[]), 0);
    }

    #[test]
    fn test_rejects_ambiguous_or_unbounded_sql_class_rules() {
        for value in ["", "{}", "null", "[{\"unknown\":1}]"] {
            sql_class_keyspaces(value).expect_err(value);
        }
        assert!(!has_sql_class_cpu_limits(" [ ] ").unwrap());
        assert!(has_sql_class_cpu_limits(POLICY).unwrap());
        let original: serde_json::Value = serde_json::from_str(POLICY).unwrap();
        for (field, value) in [
            ("unknown", serde_json::json!(true)),
            ("class_id", serde_json::json!(0)),
            ("max_ratio", serde_json::json!(0)),
            ("max_ratio", serde_json::json!(1.01)),
            ("name", serde_json::json!("")),
            ("resource_groups", serde_json::json!(["x".repeat(129)])),
            ("sql_digests", serde_json::json!(["12"])),
            ("sql_digests", serde_json::json!(["g".repeat(64)])),
        ] {
            let mut invalid = original.clone();
            invalid[0][field] = value;
            sql_class_keyspaces(&invalid.to_string()).expect_err(field);
        }
        for field in ["class_id", "name", "resource_groups", "sql_digests"] {
            let mut invalid = original.clone();
            invalid[1][field] = invalid[0][field].clone();
            sql_class_keyspaces(&invalid.to_string()).expect_err(field);
        }
        let mut duplicate_digest = original.clone();
        duplicate_digest[0]["sql_digests"] = serde_json::json!(["ab".repeat(32)]);
        duplicate_digest[1]["sql_digests"] = serde_json::json!(["AB".repeat(32)]);
        sql_class_keyspaces(&duplicate_digest.to_string()).unwrap_err();
        let mut too_many = original[0].clone();
        too_many["resource_groups"] =
            serde_json::json!((0..65).map(|i| format!("group{i}")).collect::<Vec<_>>());
        sql_class_keyspaces(&serde_json::json!([too_many]).to_string()).unwrap_err();
    }

    #[test]
    fn test_sql_class_count_limits_accept_boundary_and_reject_one_more() {
        let rule = |keyspace_id, class_id| {
            serde_json::json!({
                "keyspace_id": keyspace_id,
                "class_id": class_id,
                "name": format!("class{class_id}"),
                "max_ratio": 0.8,
                "resource_groups": [format!("group{class_id}")],
            })
        };
        let mut one_tenant: Vec<_> = (1..=32).map(|class_id| rule(1, class_id)).collect();
        sql_class_keyspaces(&serde_json::to_string(&one_tenant).unwrap()).unwrap();
        one_tenant.push(rule(1, 33));
        sql_class_keyspaces(&serde_json::to_string(&one_tenant).unwrap()).unwrap_err();

        // Use small generated rules rather than a large static fixture. Each
        // tenant remains within its own bound when exercising the global cap.
        let mut all_tenants: Vec<_> = (0..1_024)
            .map(|index| rule(index / 32, index % 32 + 1))
            .collect();
        sql_class_keyspaces(&serde_json::to_string(&all_tenants).unwrap()).unwrap();
        all_tenants.push(rule(32, 1));
        sql_class_keyspaces(&serde_json::to_string(&all_tenants).unwrap()).unwrap_err();
    }

    #[test]
    fn test_child_exhaustion_leaves_sibling_budget_but_parent_limits_aggregate() {
        let limits = limits();
        assert!(limits.retry_at(1, 7, || Some(1_000)).is_none());
        assert!(limits.consume(1, 7, 801, || Some(1_000)));
        assert!(limits.retry_at(1, 7, || Some(1_000)).is_some());
        assert!(limits.retry_at(1, 9, || Some(1_000)).is_none());
        assert!(!limits.consume(1, 9, 198, || Some(1_000)));
        assert!(limits.consume(1, 0, 1, || Some(1_000)));
        assert!(limits.retry_at(1, 9, || Some(1_000)).is_some());
        assert!(limits.retry_at(2, 7, || Some(1_000)).is_none());
    }

    #[test]
    fn test_unconfigured_tenants_are_noop_and_unknown_parent_fails_closed() {
        let limits = limits();
        assert!(limits.retry_at(1, 0, || None).is_some());
        assert!(limits.retry_at(1, 7, || Some(u64::MAX)).is_some());
        assert!(limits.retry_at(1, 7, || Some(1_000)).is_none());
        assert!(limits.retry_at(1, 7, || None).is_some());
        assert!(limits.retry_at(1, 7, || Some(1_000)).is_none());
        assert!(limits.retry_at(1, 999, || Some(1_000)).is_some());
        assert!(
            limits
                .retry_at(3, 7, || panic!("unconfigured quota lookup"))
                .is_none()
        );
        assert!(!limits.consume(3, 7, u64::MAX, || panic!("unconfigured quota lookup")));
    }

    #[test]
    fn test_quota_changes_and_removal_preserve_actual_cpu_debt() {
        let limits = limits();
        assert!(limits.consume(1, 7, 900, || Some(1_000)));
        let tenant = limits.tenants.get(&1).unwrap();
        assert_eq!(
            tenant.ledger.lock().unwrap().children[&7].bucket.debt(),
            100
        );
        assert!(limits.retry_at(1, 7, || Some(500)).is_some());
        assert_eq!(
            tenant.ledger.lock().unwrap().children[&7].bucket.debt(),
            500
        );
        assert!(limits.retry_at(1, 7, || None).is_some());
        assert_eq!(
            tenant.ledger.lock().unwrap().children[&7].bucket.debt(),
            900
        );
        assert!(limits.retry_at(1, 7, || Some(1_000)).is_some());
        assert_eq!(
            tenant.ledger.lock().unwrap().children[&7].bucket.debt(),
            100
        );
        // Returning to a previous quota must not recreate a full bucket.
        assert!(limits.consume(1, 7, 17, || Some(1_000)));
        assert_eq!(
            tenant.ledger.lock().unwrap().children[&7].bucket.debt(),
            117
        );
    }

    #[test]
    fn test_inflight_cpu_tail_charged_while_quota_unknown_survives_restoration() {
        for (class_id, class_quota) in [(9, 700), (7, 800)] {
            let limits = limits_with_timing(10, 10);
            assert!(limits.consume(1, class_id, class_quota + 1, || Some(1_000)));
            assert!(limits.retry_at(1, class_id, || None).is_some());

            // PD can remove the parent while a previously admitted poll is
            // still executing. Its final CPU tail must remain chargeable.
            assert!(limits.consume(1, class_id, 17, || None));
            assert!(limits.retry_at(1, class_id, || Some(1_000)).is_some());
            assert!(limits.retry_at(1, 0, || Some(1_000)).is_none());
            {
                let ledger = limits.tenants[&1].ledger.lock().unwrap();
                assert_eq!(ledger.parent.bucket.available(), 1_000 - class_quota - 18);
                assert_eq!(ledger.children[&class_id].bucket.debt(), 18);
            }

            set_elapsed_ms(&limits, 10);
            assert!(limits.retry_at(1, class_id, || Some(1_000)).is_none());
            assert!(limits.consume(1, class_id, class_quota - 18, || Some(1_000)));
            let ledger = limits.tenants[&1].ledger.lock().unwrap();
            assert_eq!(ledger.children[&class_id].bucket.debt(), 0);
        }
    }

    #[test]
    fn test_submicrosecond_class_share_keeps_positive_parent_usable() {
        let limits = limits();
        assert!(limits.retry_at(1, 7, || Some(1)).is_none());
        {
            let ledger = limits.tenants[&1].ledger.lock().unwrap();
            assert_eq!(ledger.parent.bucket.base_refill_rate(), 1);
            assert_eq!(ledger.children[&7].bucket.base_refill_rate(), 1);
            assert_eq!(ledger.children[&7].bucket.available(), 1);
        }
        assert!(limits.consume(1, 7, 1, || Some(1)));
        assert!(limits.retry_at(1, 7, || Some(1)).is_some());
        assert!(limits.retry_at(1, 7, || None).is_some());
        assert_eq!(
            limits.tenants[&1].ledger.lock().unwrap().children[&7]
                .bucket
                .base_refill_rate(),
            0
        );
    }

    #[test]
    fn test_concurrent_charges_and_final_tail_are_not_lost() {
        let limits = limits();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..100 {
                        limits.consume(1, 7, 1, || Some(1_000));
                    }
                });
            }
        });
        assert!(limits.consume(1, 7, 13, || Some(1_000)));
        let ledger = limits.tenants[&1].ledger.lock().unwrap();
        assert_eq!(ledger.parent.bucket.available(), 187);
        assert_eq!(ledger.children[&7].bucket.debt(), 13);
    }

    #[test]
    fn test_dry_run_reset_clears_parent_and_child_simulated_debt() {
        let limits = limits();
        assert!(limits.consume(1, 7, 1_500, || Some(1_000)));
        limits.reset_after_dry_run();
        assert!(limits.retry_at(1, 7, || Some(1_000)).is_none());
        let ledger = limits.tenants[&1].ledger.lock().unwrap();
        assert_eq!(ledger.parent.bucket.available(), 1_000);
        assert_eq!(ledger.children[&7].bucket.available(), 800);
    }
}
