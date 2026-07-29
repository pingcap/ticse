// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;

make_static_metric! {
    pub label_enum LocalTxnMetricOperation {
        prefetch,
        begin,
        get,
        scan,
        pessimistic_lock,
        mutate,
        savepoint,
        commit,
        rollback,
        allocate_id,
        evidence,
        shutdown,
    }

    pub label_enum LocalTxnMetricOutcome {
        success,
        disabled,
        unavailable,
        invalid_state,
        limit_exceeded,
        stale_pin,
        capacity_unknown,
        capacity_throttle,
        capacity_reject,
        storage_error,
        one_pc_fallback,
        undetermined,
    }

    pub struct LocalTxnOperationCounterVec: IntCounter {
        "operation" => LocalTxnMetricOperation,
        "outcome" => LocalTxnMetricOutcome,
    }

    pub struct LocalTxnDurationHistogramVec: Histogram {
        "operation" => LocalTxnMetricOperation,
    }

    pub label_enum LocalTxnMetricMode {
        optimistic,
        pessimistic,
    }

    pub label_enum LocalTxnMetricState {
        active,
        committing,
        rolling_back,
        committed,
        rolled_back,
        undetermined,
    }

    pub struct LocalTxnStateCounterVec: IntCounter {
        "mode" => LocalTxnMetricMode,
        "state" => LocalTxnMetricState,
    }

    pub label_enum LocalTxnMetricPath {
        hit,
        disabled,
        not_ready,
        registry_unavailable,
        region_unavailable,
        not_local_leader,
        stale_authority,
        stale_epoch,
        stale_range,
        stale_leader,
        stale_store,
        wrong_keyspace,
        key_outside_region,
        capacity_unknown,
        capacity_throttle,
        capacity_reject,
        lease_unavailable,
        lease_exhausted,
        measurement_refill,
        shutdown,
    }

    pub struct LocalTxnPathCounterVec: IntCounter {
        "path" => LocalTxnMetricPath,
    }

    pub label_enum LocalTxnMetricLeaseKind {
        timestamp,
        object_id,
    }

    pub label_enum LocalTxnMetricLeaseEvent {
        prefetch,
        install,
        switch_window,
        allocate,
        exhaust,
        refill,
        reject,
    }

    pub struct LocalTxnLeaseCounterVec: IntCounter {
        "kind" => LocalTxnMetricLeaseKind,
        "event" => LocalTxnMetricLeaseEvent,
    }

    pub label_enum LocalTxnMetricParticipant {
        zero,
        one,
        multiple,
    }

    pub label_enum LocalTxnMetricProtocol {
        read_only,
        one_pc,
        fallback,
        two_pc,
        undetermined,
    }

    pub struct LocalTxnCommitCounterVec: IntCounter {
        "participant" => LocalTxnMetricParticipant,
        "protocol" => LocalTxnMetricProtocol,
    }

    pub label_enum LocalTxnMetricCallbackStage {
        queued,
        submitted,
        proposed,
        persisted,
        applied,
        cleanup,
        lost,
    }

    pub struct LocalTxnCallbackCounterVec: IntCounter {
        "stage" => LocalTxnMetricCallbackStage,
        "outcome" => LocalTxnMetricOutcome,
    }
}

lazy_static! {
    pub static ref LOCAL_TXN_OPERATION_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_operations_total",
        "Total local transaction operations by fixed operation and outcome.",
        &["operation", "outcome"]
    )
    .unwrap();
    pub static ref LOCAL_TXN_OPERATION_TOTAL: LocalTxnOperationCounterVec =
        LocalTxnOperationCounterVec::from(&LOCAL_TXN_OPERATION_TOTAL_VEC);
    pub static ref LOCAL_TXN_DURATION_SECONDS_VEC: HistogramVec = register_histogram_vec!(
        "tikv_local_transaction_duration_seconds",
        "Local transaction operation latency by fixed operation.",
        &["operation"],
        exponential_buckets(0.000001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref LOCAL_TXN_DURATION_SECONDS: LocalTxnDurationHistogramVec =
        LocalTxnDurationHistogramVec::from(&LOCAL_TXN_DURATION_SECONDS_VEC);
    pub static ref LOCAL_TXN_STATE_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_states_total",
        "Local transaction states by fixed mode and state.",
        &["mode", "state"]
    )
    .unwrap();
    pub static ref LOCAL_TXN_STATE_TOTAL: LocalTxnStateCounterVec =
        LocalTxnStateCounterVec::from(&LOCAL_TXN_STATE_TOTAL_VEC);
    pub static ref LOCAL_TXN_PATH_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_path_total",
        "Local transaction path decisions by fixed hit or miss reason.",
        &["path"]
    )
    .unwrap();
    pub static ref LOCAL_TXN_PATH_TOTAL: LocalTxnPathCounterVec =
        LocalTxnPathCounterVec::from(&LOCAL_TXN_PATH_TOTAL_VEC);
    pub static ref LOCAL_TXN_LEASE_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_lease_events_total",
        "Local transaction lease events by fixed kind and event.",
        &["kind", "event"]
    )
    .unwrap();
    pub static ref LOCAL_TXN_LEASE_TOTAL: LocalTxnLeaseCounterVec =
        LocalTxnLeaseCounterVec::from(&LOCAL_TXN_LEASE_TOTAL_VEC);
    pub static ref LOCAL_TXN_COMMIT_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_commits_total",
        "Local transaction commits by fixed participant and protocol class.",
        &["participant", "protocol"]
    )
    .unwrap();
    pub static ref LOCAL_TXN_COMMIT_TOTAL: LocalTxnCommitCounterVec =
        LocalTxnCommitCounterVec::from(&LOCAL_TXN_COMMIT_TOTAL_VEC);
    pub static ref LOCAL_TXN_CALLBACK_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_callbacks_total",
        "Local transaction callbacks by fixed stage and outcome.",
        &["stage", "outcome"]
    )
    .unwrap();
    pub static ref LOCAL_TXN_CALLBACK_TOTAL: LocalTxnCallbackCounterVec =
        LocalTxnCallbackCounterVec::from(&LOCAL_TXN_CALLBACK_TOTAL_VEC);
    pub static ref LOCAL_TXN_STORAGE_ERROR_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_local_transaction_storage_errors_total",
        "Total local transaction read failures by fixed operation and redacted Storage error class.",
        &["operation", "error"]
    )
    .unwrap();
}

#[cfg(test)]
mod tests {
    use prometheus::core::Collector;

    use super::*;

    #[test]
    fn local_transaction_metrics_use_only_fixed_bounded_labels() {
        let descriptors = [
            (
                LOCAL_TXN_OPERATION_TOTAL_VEC.desc(),
                vec!["operation", "outcome"],
            ),
            (LOCAL_TXN_DURATION_SECONDS_VEC.desc(), vec!["operation"]),
            (LOCAL_TXN_STATE_TOTAL_VEC.desc(), vec!["mode", "state"]),
            (LOCAL_TXN_PATH_TOTAL_VEC.desc(), vec!["path"]),
            (LOCAL_TXN_LEASE_TOTAL_VEC.desc(), vec!["kind", "event"]),
            (
                LOCAL_TXN_COMMIT_TOTAL_VEC.desc(),
                vec!["participant", "protocol"],
            ),
            (
                LOCAL_TXN_CALLBACK_TOTAL_VEC.desc(),
                vec!["stage", "outcome"],
            ),
            (
                LOCAL_TXN_STORAGE_ERROR_TOTAL_VEC.desc(),
                vec!["operation", "error"],
            ),
        ];

        for (descriptors, expected_labels) in descriptors {
            assert_eq!(descriptors.len(), 1);
            assert_eq!(descriptors[0].variable_labels, expected_labels);
        }
    }
}
