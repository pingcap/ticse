// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::{
    GaugeVec, HistogramVec, IntCounter, IntCounterVec, exponential_buckets, register_gauge_vec,
    register_histogram_vec, register_int_counter, register_int_counter_vec,
};

use super::controller::{Controller, Health, LSM_MAX_AGE, Mode, Pressure, SAMPLE_INTERVAL, State};

lazy_static! {
    static ref STATE: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_state",
        "Current admission mode/state (one-hot)",
        &["kind", "value"]
    )
    .unwrap();
    static ref RESOURCES: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_resources",
        "Admission resources and relative cost budget",
        &["kind"]
    )
    .unwrap();
    static ref PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_storage_write_admission_pressure",
        "Pressure domain: unknown=-1, healthy=0, pressured=1",
        &["domain"]
    )
    .unwrap();
    pub static ref ADMITTED_COST: IntCounter = register_int_counter!(
        "tikv_storage_write_admission_admitted_cost_total",
        "Relative cost actually admitted by Auto"
    )
    .unwrap();
    pub static ref OBSERVED_COST: IntCounter = register_int_counter!(
        "tikv_storage_write_admission_observed_cost_total",
        "Actual relative write cost observed in dryrun"
    )
    .unwrap();
    pub static ref OUTCOMES: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_requests_total",
        "Admission decisions",
        &["outcome"]
    )
    .unwrap();
    pub static ref WAIT: HistogramVec = register_histogram_vec!(
        "tikv_storage_write_admission_wait_seconds",
        "Pre-latch admission waiting time",
        &["outcome"],
        exponential_buckets(0.00001, 2.0, 21).unwrap()
    )
    .unwrap();
}

pub fn record<T>(c: &Controller<T>, p: Pressure) {
    for (name, mode) in [
        ("off", Mode::Off),
        ("dryrun", Mode::DryRun),
        ("auto", Mode::Auto),
    ] {
        STATE
            .with_label_values(&["mode", name])
            .set(if c.mode == mode { 1.0 } else { 0.0 });
    }
    for (name, state) in [
        ("bootstrap", State::Bootstrap),
        ("open", State::Open),
        ("regulated", State::Regulated),
    ] {
        STATE
            .with_label_values(&["state", name])
            .set(if c.state == state { 1.0 } else { 0.0 });
    }
    for reason in [
        "disabled",
        "mode_change",
        "idle",
        "unknown_pressure",
        "wal",
        "apply",
        "lsm",
        "budget_precision",
        "healthy",
        "healthy_probe",
    ] {
        STATE
            .with_label_values(&["reason", reason])
            .set(if c.reason == reason { 1.0 } else { 0.0 });
    }
    for (name, value) in [
        ("rate", c.rate.unwrap_or(0.0)),
        ("tokens", c.tokens),
        ("memory_pressure", if c.memory_pressure { 1.0 } else { 0.0 }),
        ("pending_bytes", c.pending_bytes as f64),
        ("pending_count", c.pending_count() as f64),
        ("inflight_bytes", c.inflight_bytes as f64),
        ("inflight_count", c.inflight_count as f64),
        ("active_keyspaces", c.active_tenants() as f64),
    ] {
        RESOURCES.with_label_values(&[name]).set(value);
    }
    for (name, sample) in [("wal", p.wal), ("apply", p.apply), ("lsm", p.lsm)] {
        let max_age = if name == "lsm" {
            LSM_MAX_AGE
        } else {
            SAMPLE_INTERVAL * 5
        };
        let health = if sample.at.elapsed() > max_age {
            Health::Unknown
        } else {
            sample.health
        };
        PRESSURE.with_label_values(&[name]).set(match health {
            Health::Unknown => -1.0,
            Health::Healthy => 0.0,
            Health::Pressured => 1.0,
        });
    }
}

pub fn outcome(outcome: &str, waited: std::time::Duration) {
    OUTCOMES.with_label_values(&[outcome]).inc();
    WAIT.with_label_values(&[outcome])
        .observe(waited.as_secs_f64());
}
