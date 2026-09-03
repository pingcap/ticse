// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{cell::RefCell, time::Instant};

use prometheus::{local::*, *};
use prometheus_static_metric::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DeviceIoLimiterWaitReason {
    Feedback,
    Iops,
    Bandwidth,
    Both,
}

impl DeviceIoLimiterWaitReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Feedback => "feedback",
            Self::Iops => "iops",
            Self::Bandwidth => "bandwidth",
            Self::Both => "both",
        }
    }

    fn metrics(self) -> &'static DeviceIoLimiterWaitMetrics {
        match self {
            Self::Feedback => &DEVICE_IO_LIMITER_LOW_WAIT_FEEDBACK,
            Self::Iops => &DEVICE_IO_LIMITER_LOW_WAIT_IOPS,
            Self::Bandwidth => &DEVICE_IO_LIMITER_LOW_WAIT_BANDWIDTH,
            Self::Both => &DEVICE_IO_LIMITER_LOW_WAIT_BOTH,
        }
    }
}

struct DeviceIoLimiterWaitMetrics {
    duration: Histogram,
    waiters: IntGauge,
}

impl DeviceIoLimiterWaitMetrics {
    fn new(reason: &'static str) -> Self {
        Self {
            duration: DEVICE_IO_LIMITER_LOW_WAIT_DURATION.with_label_values(&[reason]),
            waiters: DEVICE_IO_LIMITER_LOW_WAITERS.with_label_values(&[reason]),
        }
    }
}

make_static_metric! {
    pub label_enum IoType {
        other,
        foreground_read,
        foreground_write,
        flush,
        compaction,
        level_zero_compaction,
        replication,
        replica_movement,
        load_balance,
        gc,
        import,
        export,
    }

    pub label_enum IoOp {
        read,
        write,
    }

    pub struct IoLatencyVec : Histogram {
        "type" => IoType,
        "op" => IoOp,
    }

    pub struct IoBytesVec : IntCounter {
        "type" => IoType,
        "op" => IoOp,
    }

}

lazy_static! {
    pub static ref IO_BYTES_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_io_bytes",
        "Bytes of disk tikv io",
        &["type", "op"]
    ).unwrap();

    pub static ref IO_LATENCY_MICROS_VEC: IoLatencyVec =
        register_static_histogram_vec!(
            IoLatencyVec,
            "tikv_io_latency_micros",
            "Duration of disk tikv io.",
            &["type", "op"],
            exponential_buckets(1.0, 2.0, 22).unwrap() // max 4s
        ).unwrap();

    pub static ref RATE_LIMITER_REQUEST_WAIT_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_rate_limiter_request_wait_duration_seconds",
        "Bucketed histogram of IO rate limiter request wait duration",
        &["type"],
        exponential_buckets(0.001, 1.8, 20).unwrap()
    )
    .unwrap();

    pub static ref DEVICE_IO_LIMITER_LOW_WAIT_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_io_rate_limiter_low_wait_duration_seconds",
        "Wall time blocked by a device Low I/O reservation, grouped by its initial dominant reason",
        &["reason"],
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    )
    .unwrap();

    pub static ref DEVICE_IO_LIMITER_LOW_WAITERS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_rate_limiter_low_waiters",
        "Current device Low I/O limiter waiters, grouped by their latest dominant reason",
        &["reason"]
    )
    .unwrap();
    static ref DEVICE_IO_LIMITER_LOW_WAIT_FEEDBACK: DeviceIoLimiterWaitMetrics =
        DeviceIoLimiterWaitMetrics::new("feedback");
    static ref DEVICE_IO_LIMITER_LOW_WAIT_IOPS: DeviceIoLimiterWaitMetrics =
        DeviceIoLimiterWaitMetrics::new("iops");
    static ref DEVICE_IO_LIMITER_LOW_WAIT_BANDWIDTH: DeviceIoLimiterWaitMetrics =
        DeviceIoLimiterWaitMetrics::new("bandwidth");
    static ref DEVICE_IO_LIMITER_LOW_WAIT_BOTH: DeviceIoLimiterWaitMetrics =
        DeviceIoLimiterWaitMetrics::new("both");
}

pub(crate) struct DeviceIoLimiterWaitGuard {
    duration: &'static Histogram,
    waiters: &'static IntGauge,
    current_reason: &'static str,
    started_at: Instant,
}

impl DeviceIoLimiterWaitGuard {
    pub(crate) fn new(reason: DeviceIoLimiterWaitReason, started_at: Instant) -> Self {
        Self::new_with_metrics(reason.as_str(), reason.metrics(), started_at)
    }

    fn new_with_metrics(
        reason: &'static str,
        metrics: &'static DeviceIoLimiterWaitMetrics,
        started_at: Instant,
    ) -> Self {
        metrics.waiters.inc();
        Self {
            duration: &metrics.duration,
            waiters: &metrics.waiters,
            current_reason: reason,
            started_at,
        }
    }

    pub(crate) fn update_reason(&mut self, reason: DeviceIoLimiterWaitReason) {
        self.update_metrics(reason.as_str(), reason.metrics());
    }

    fn update_metrics(
        &mut self,
        reason: &'static str,
        metrics: &'static DeviceIoLimiterWaitMetrics,
    ) {
        if self.current_reason == reason {
            return;
        }
        self.waiters.dec();
        metrics.waiters.inc();
        self.waiters = &metrics.waiters;
        self.current_reason = reason;
    }
}

impl Drop for DeviceIoLimiterWaitGuard {
    fn drop(&mut self) {
        self.waiters.dec();
        self.duration
            .observe(tikv_util::time::duration_to_sec(self.started_at.elapsed()));
    }
}

/// Initializes the fixed metric children before any device state lock is held.
pub(crate) fn init_device_io_limiter_wait_metrics() {
    lazy_static::initialize(&DEVICE_IO_LIMITER_LOW_WAIT_FEEDBACK);
    lazy_static::initialize(&DEVICE_IO_LIMITER_LOW_WAIT_IOPS);
    lazy_static::initialize(&DEVICE_IO_LIMITER_LOW_WAIT_BANDWIDTH);
    lazy_static::initialize(&DEVICE_IO_LIMITER_LOW_WAIT_BOTH);
}

pub struct FileSystemLocalMetrics {
    rate_limiter_request_wait_duration: LocalHistogramVec,
}

thread_local! {
    static TLS_FILE_SYSTEM_METRICS: RefCell<FileSystemLocalMetrics> = RefCell::new(
        FileSystemLocalMetrics {
            rate_limiter_request_wait_duration: RATE_LIMITER_REQUEST_WAIT_DURATION.local(),
        }
   );
}

pub fn tls_flush() {
    TLS_FILE_SYSTEM_METRICS.with(|m| {
        let m = m.borrow();
        m.rate_limiter_request_wait_duration.flush();
    });
}

#[inline]
pub fn tls_collect_rate_limiter_request_wait(limiter_type: &str, duration: std::time::Duration) {
    TLS_FILE_SYSTEM_METRICS.with(|m| {
        m.borrow_mut()
            .rate_limiter_request_wait_duration
            .with_label_values(&[limiter_type])
            .observe(tikv_util::time::duration_to_sec(duration))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    lazy_static! {
        static ref TEST_INITIAL_WAIT_METRICS: DeviceIoLimiterWaitMetrics =
            DeviceIoLimiterWaitMetrics::new("test_initial");
        static ref TEST_NEXT_WAIT_METRICS: DeviceIoLimiterWaitMetrics =
            DeviceIoLimiterWaitMetrics::new("test_next");
    }

    #[test]
    fn device_io_limiter_wait_guard_tracks_reason_changes_and_duration() {
        let initial_reason = "test_initial";
        let next_reason = "test_next";
        let initial_waiters_before = TEST_INITIAL_WAIT_METRICS.waiters.get();
        let next_waiters_before = TEST_NEXT_WAIT_METRICS.waiters.get();
        let initial_samples_before = TEST_INITIAL_WAIT_METRICS.duration.get_sample_count();
        let next_samples_before = TEST_NEXT_WAIT_METRICS.duration.get_sample_count();

        {
            let mut guard = DeviceIoLimiterWaitGuard::new_with_metrics(
                initial_reason,
                &TEST_INITIAL_WAIT_METRICS,
                Instant::now(),
            );
            assert_eq!(
                TEST_INITIAL_WAIT_METRICS.waiters.get(),
                initial_waiters_before + 1
            );
            assert_eq!(TEST_NEXT_WAIT_METRICS.waiters.get(), next_waiters_before);

            guard.update_metrics(next_reason, &TEST_NEXT_WAIT_METRICS);
            assert_eq!(
                TEST_INITIAL_WAIT_METRICS.waiters.get(),
                initial_waiters_before
            );
            assert_eq!(
                TEST_NEXT_WAIT_METRICS.waiters.get(),
                next_waiters_before + 1
            );
        }

        assert_eq!(
            TEST_INITIAL_WAIT_METRICS.waiters.get(),
            initial_waiters_before
        );
        assert_eq!(TEST_NEXT_WAIT_METRICS.waiters.get(), next_waiters_before);
        assert_eq!(
            TEST_INITIAL_WAIT_METRICS.duration.get_sample_count(),
            initial_samples_before + 1
        );
        assert_eq!(
            TEST_NEXT_WAIT_METRICS.duration.get_sample_count(),
            next_samples_before
        );
    }
}
