// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use tikv_util::{config::ReadableSize, deadline::Deadline, time::Limiter};

use crate::metrics::{
    ENGINE_IA_IO_THROTTLE_DURATION, ENGINE_IA_IO_THROUGHPUT_BYTES, ENGINE_IA_IO_THROUGHPUT_CAP,
};

#[derive(Clone)]
pub(crate) struct IaIoRateLimiter {
    remote_read: Arc<Limiter>,
    local_write: Arc<Limiter>,
}

impl IaIoRateLimiter {
    pub(crate) fn unlimited() -> Self {
        Self::new(ReadableSize(0), ReadableSize(0))
    }

    pub(crate) fn new(
        remote_read_max_throughput: ReadableSize,
        local_write_max_throughput: ReadableSize,
    ) -> Self {
        let limiter = Self {
            remote_read: Self::new_limiter(remote_read_max_throughput),
            local_write: Self::new_limiter(local_write_max_throughput),
        };
        limiter.record_remote_read_cap(remote_read_max_throughput);
        limiter.record_local_write_cap(local_write_max_throughput);
        limiter
    }

    pub(crate) fn update(
        &self,
        remote_read_max_throughput: ReadableSize,
        local_write_max_throughput: ReadableSize,
    ) {
        self.update_remote_read(remote_read_max_throughput);
        self.update_local_write(local_write_max_throughput);
    }

    pub(crate) fn update_remote_read(&self, remote_read_max_throughput: ReadableSize) {
        self.record_remote_read_cap(remote_read_max_throughput);
        Self::update_limiter("remote read", &self.remote_read, remote_read_max_throughput);
    }

    pub(crate) fn update_local_write(&self, local_write_max_throughput: ReadableSize) {
        self.record_local_write_cap(local_write_max_throughput);
        Self::update_limiter("local write", &self.local_write, local_write_max_throughput);
    }

    pub(crate) async fn throttle_remote_read(
        &self,
        bytes: u64,
        deadline: Option<Deadline>,
    ) -> bool {
        if deadline.is_some_and(|d| d.check().is_err()) {
            return false;
        }
        let bytes = bytes as usize;
        let duration = self.remote_read.consume_duration(bytes);
        if !duration.is_zero() {
            if let Some(deadline) = deadline {
                match deadline.check() {
                    Ok(left) if duration < left => {}
                    _ => {
                        self.remote_read.unconsume(bytes);
                        return false;
                    }
                }
            }
            tokio::time::sleep(duration).await;
            if deadline.is_some_and(|d| d.check().is_err()) {
                self.remote_read.unconsume(bytes);
                return false;
            }
            ENGINE_IA_IO_THROTTLE_DURATION
                .remote_read
                .observe(duration.as_secs_f64());
        }
        ENGINE_IA_IO_THROUGHPUT_BYTES
            .remote_read
            .inc_by(bytes as u64);
        true
    }

    pub(crate) fn throttle_local_write(&self, bytes: u64) {
        ENGINE_IA_IO_THROUGHPUT_BYTES.local_write.inc_by(bytes);
        let duration = self.local_write.consume_duration(bytes as usize);
        if !duration.is_zero() {
            std::thread::sleep(duration);
            ENGINE_IA_IO_THROTTLE_DURATION
                .local_write
                .observe(duration.as_secs_f64());
        }
    }

    fn new_limiter(max_throughput: ReadableSize) -> Arc<Limiter> {
        Arc::new(
            <Limiter>::builder(Self::speed_limit(max_throughput))
                .refill(Duration::from_millis(10))
                .build(),
        )
    }

    fn update_limiter(name: &str, limiter: &Limiter, max_throughput: ReadableSize) {
        let speed_limit = Self::speed_limit(max_throughput);
        let old_speed_limit = limiter.speed_limit();
        if speed_limit != old_speed_limit {
            info!(
                "update IA IO rate limiter";
                "name" => name,
                "old_speed_limit" => old_speed_limit,
                "speed_limit" => speed_limit,
            );
            limiter.set_speed_limit(speed_limit);
        }
    }

    fn speed_limit(max_throughput: ReadableSize) -> f64 {
        if max_throughput.0 == 0 {
            f64::INFINITY
        } else {
            max_throughput.0 as f64
        }
    }

    fn record_remote_read_cap(&self, max_throughput: ReadableSize) {
        ENGINE_IA_IO_THROUGHPUT_CAP
            .remote_read
            .set(max_throughput.0 as i64);
    }

    fn record_local_write_cap(&self, max_throughput: ReadableSize) {
        ENGINE_IA_IO_THROUGHPUT_CAP
            .local_write
            .set(max_throughput.0 as i64);
    }

    #[cfg(test)]
    pub(crate) fn remote_read_speed_limit(&self) -> f64 {
        self.remote_read.speed_limit()
    }

    #[cfg(test)]
    pub(crate) fn local_write_speed_limit(&self) -> f64 {
        self.local_write.speed_limit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    lazy_static::lazy_static! {
        static ref METRICS_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    }

    #[test]
    fn test_ia_io_rate_limiter_records_metrics() {
        let _guard = METRICS_TEST_LOCK.lock().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let limiter = IaIoRateLimiter::new(ReadableSize::gb(1), ReadableSize::gb(1));
        let bytes = 11 * 1024 * 1024;

        assert_eq!(
            ENGINE_IA_IO_THROUGHPUT_CAP.remote_read.get(),
            ReadableSize::gb(1).0 as i64
        );
        assert_eq!(
            ENGINE_IA_IO_THROUGHPUT_CAP.local_write.get(),
            ReadableSize::gb(1).0 as i64
        );

        let remote_read_bytes = ENGINE_IA_IO_THROUGHPUT_BYTES.remote_read.get();
        let local_write_bytes = ENGINE_IA_IO_THROUGHPUT_BYTES.local_write.get();
        let remote_read_throttle_count = ENGINE_IA_IO_THROTTLE_DURATION
            .remote_read
            .get_sample_count();
        let local_write_throttle_count = ENGINE_IA_IO_THROTTLE_DURATION
            .local_write
            .get_sample_count();

        assert!(runtime.block_on(limiter.throttle_remote_read(bytes, None)));
        limiter.throttle_local_write(bytes);

        assert_eq!(
            ENGINE_IA_IO_THROUGHPUT_BYTES.remote_read.get(),
            remote_read_bytes + bytes
        );
        assert_eq!(
            ENGINE_IA_IO_THROUGHPUT_BYTES.local_write.get(),
            local_write_bytes + bytes
        );
        assert_eq!(
            ENGINE_IA_IO_THROTTLE_DURATION
                .remote_read
                .get_sample_count(),
            remote_read_throttle_count + 1
        );
        assert_eq!(
            ENGINE_IA_IO_THROTTLE_DURATION
                .local_write
                .get_sample_count(),
            local_write_throttle_count + 1
        );

        limiter.update_remote_read(ReadableSize::mb(512));
        limiter.update_local_write(ReadableSize(0));
        assert_eq!(
            ENGINE_IA_IO_THROUGHPUT_CAP.remote_read.get(),
            ReadableSize::mb(512).0 as i64
        );
        assert_eq!(ENGINE_IA_IO_THROUGHPUT_CAP.local_write.get(), 0);
    }

    #[test]
    fn test_ia_remote_read_throttle_respects_deadline() {
        let _guard = METRICS_TEST_LOCK.lock().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let limiter = IaIoRateLimiter::new(ReadableSize::kb(1), ReadableSize(0));
        let bytes = 1024 * 1024;

        let remote_read_bytes = ENGINE_IA_IO_THROUGHPUT_BYTES.remote_read.get();
        let remote_read_throttle_count = ENGINE_IA_IO_THROTTLE_DURATION
            .remote_read
            .get_sample_count();

        let allowed = runtime.block_on(
            limiter.throttle_remote_read(bytes, Some(Deadline::from_now(Duration::from_millis(1)))),
        );

        assert!(!allowed);
        assert_eq!(
            ENGINE_IA_IO_THROUGHPUT_BYTES.remote_read.get(),
            remote_read_bytes
        );
        assert_eq!(
            ENGINE_IA_IO_THROTTLE_DURATION
                .remote_read
                .get_sample_count(),
            remote_read_throttle_count
        );
    }
}
