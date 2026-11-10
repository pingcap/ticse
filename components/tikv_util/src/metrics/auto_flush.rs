// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::Cell, thread::LocalKey, time::Duration};

use prometheus::{
    Histogram,
    local::{LocalHistogram, LocalMetric, MayFlush},
    timer,
};

/// An auto-flushing thread-local view of a histogram without variable labels.
///
/// Use `auto_flush_from!(histogram, AutoFlushHistogram)` with both this type
/// and `AutoFlushHistogramInner` in scope. Observations trigger a flush at most
/// once per second by default. Idle threads need an explicit flush to publish
/// their remaining samples before thread exit.
pub struct AutoFlushHistogram {
    inner: &'static LocalKey<AutoFlushHistogramInner>,
}

impl AutoFlushHistogram {
    /// Wraps the thread-local storage created by `auto_flush_from!`.
    pub fn from(inner: &'static LocalKey<AutoFlushHistogramInner>) -> Self {
        timer::ensure_updater();
        Self { inner }
    }

    /// Records a sample locally and flushes if the configured interval elapsed.
    #[inline]
    pub fn observe(&self, value: f64) {
        self.inner.with(|inner| {
            inner.histogram.observe(value);
            inner.may_flush();
        });
    }

    /// Publishes pending samples from the calling thread only.
    pub fn flush(&self) {
        self.inner.with(|inner| inner.flush());
    }
}

/// Per-thread state constructed by `auto_flush_from!` for `AutoFlushHistogram`.
/// The contained `LocalHistogram` flushes any remaining samples on drop.
pub struct AutoFlushHistogramInner {
    histogram: LocalHistogram,
    last_flush: Cell<u64>,
    flush_millis: u64,
}

impl AutoFlushHistogramInner {
    /// Creates local storage using the macro-generated metrics' one-second
    /// default.
    pub fn from(histogram: &Histogram) -> Self {
        Self {
            histogram: histogram.local(),
            last_flush: Cell::new(timer::now_millis()),
            flush_millis: 1000,
        }
    }

    /// Supports the optional flush duration argument of `auto_flush_from!`.
    pub fn with_flush_duration(mut self, duration: Duration) -> Self {
        self.flush_millis = timer::duration_to_millis(duration);
        self
    }
}

impl LocalMetric for AutoFlushHistogramInner {
    fn flush(&self) {
        self.histogram.flush();
    }
}

impl MayFlush for AutoFlushHistogramInner {
    #[inline]
    fn may_flush(&self) {
        self.try_flush(&self.last_flush, self.flush_millis);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use lazy_static::lazy_static;
    use prometheus::{HistogramOpts, core::Metric};
    use prometheus_static_metric::auto_flush_from;

    use super::*;

    #[test]
    fn test_explicit_flush_preserves_samples_and_buckets() {
        lazy_static! {
            static ref HISTOGRAM: Histogram = Histogram::with_opts(
                HistogramOpts::new("test_explicit_flush", "test histogram").buckets(vec![1.0, 2.0])
            )
            .unwrap();
            static ref LOCAL: AutoFlushHistogram =
                auto_flush_from!(HISTOGRAM, AutoFlushHistogram, Duration::from_secs(3600));
        }

        LOCAL.observe(0.5);
        LOCAL.observe(1.5);
        LOCAL.observe(3.0);
        assert_eq!(HISTOGRAM.get_sample_count(), 0);
        LOCAL.flush();
        LOCAL.flush();

        let metric = HISTOGRAM.metric();
        assert!(metric.get_label().is_empty());
        let histogram = metric.get_histogram();
        assert_eq!(histogram.get_sample_count(), 3);
        assert_eq!(histogram.get_sample_sum(), 5.0);
        assert_eq!(histogram.get_bucket()[0].get_upper_bound(), 1.0);
        assert_eq!(histogram.get_bucket()[0].get_cumulative_count(), 1);
        assert_eq!(histogram.get_bucket()[1].get_upper_bound(), 2.0);
        assert_eq!(histogram.get_bucket()[1].get_cumulative_count(), 2);
    }

    #[test]
    fn test_auto_flush_from_uses_default_and_custom_intervals() {
        lazy_static! {
            static ref HISTOGRAM: Histogram =
                Histogram::with_opts(HistogramOpts::new("test_automatic_flush", "test histogram"))
                    .unwrap();
            static ref LOCAL: AutoFlushHistogram = auto_flush_from!(HISTOGRAM, AutoFlushHistogram);
            static ref IMMEDIATE: AutoFlushHistogram =
                auto_flush_from!(HISTOGRAM, AutoFlushHistogram, Duration::ZERO);
        }

        LOCAL.inner.with(|inner| {
            assert_eq!(inner.flush_millis, 1000);
        });
        // A zero interval exercises the same observe-triggered flush deterministically.
        IMMEDIATE.observe(1.0);
        assert_eq!(HISTOGRAM.get_sample_count(), 1);
        IMMEDIATE.observe(2.0);
        assert_eq!(HISTOGRAM.get_sample_count(), 2);
        assert_eq!(HISTOGRAM.get_sample_sum(), 3.0);
    }

    #[test]
    fn test_flush_is_thread_local_and_thread_exit_flushes_remainder() {
        lazy_static! {
            static ref HISTOGRAM: Histogram = Histogram::with_opts(HistogramOpts::new(
                "test_thread_local_flush",
                "test histogram"
            ))
            .unwrap();
            static ref LOCAL: AutoFlushHistogram =
                auto_flush_from!(HISTOGRAM, AutoFlushHistogram, Duration::from_secs(3600));
        }

        LOCAL.observe(1.0);
        let barrier = Arc::new(Barrier::new(2));
        let worker_barrier = barrier.clone();
        let worker = std::thread::spawn(move || {
            LOCAL.observe(2.0);
            worker_barrier.wait();
            worker_barrier.wait();
        });
        barrier.wait();
        LOCAL.flush();
        let count_after_local_flush = HISTOGRAM.get_sample_count();
        let sum_after_local_flush = HISTOGRAM.get_sample_sum();
        barrier.wait();
        worker.join().unwrap();

        assert_eq!(count_after_local_flush, 1);
        assert_eq!(sum_after_local_flush, 1.0);
        assert_eq!(HISTOGRAM.get_sample_count(), 2);
        assert_eq!(HISTOGRAM.get_sample_sum(), 3.0);
    }
}
