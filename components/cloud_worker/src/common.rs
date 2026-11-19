// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    borrow::Cow,
    collections::HashMap,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use http::{Response, StatusCode, header};
use hyper::Body;
use tikv_util::memory::{MemoryLimiter, MemoryLimiterGuard};

/// One upload charge, including endpoint attribution. Payload owners must drop
/// before releasing their charge; never wait for quota with a partial build.
pub(crate) struct UploadMemoryReservation {
    // Fields drop in declaration order: attribution remains charged until the
    // underlying quota has actually been released.
    guard: MemoryLimiterGuard,
    metric: UploadReservedBytes,
    endpoint: &'static str,
}

struct UploadReservedBytes {
    bytes: usize,
    gauge: prometheus::IntGauge,
}

impl UploadMemoryReservation {
    /// Check shared usage before receiving the body, even though no bytes are
    /// reserved yet. Completed responses can push usage above capacity.
    pub(crate) fn new(
        limiter: &MemoryLimiter,
        endpoint: &'static str,
    ) -> Result<Self, Response<Body>> {
        let guard = limiter
            .acquire(0)
            .map_err(|_| Self::reject(endpoint, "memory_receive"))?;
        Ok(Self {
            guard,
            metric: UploadReservedBytes {
                bytes: 0,
                gauge: crate::metrics::UPLOAD_RESERVED_BYTES.with_label_values(&[endpoint]),
            },
            endpoint,
        })
    }

    pub(crate) fn try_grow_to(
        &mut self,
        total: usize,
        reason: &'static str,
    ) -> Result<(), Response<Body>> {
        self.try_resize_to(total.max(self.metric.bytes), reason)
    }

    /// Release up to `bytes` of the held charge after its payload owner has
    /// dropped.
    pub(crate) fn try_release(&mut self, bytes: usize) {
        let bytes = bytes.min(self.metric.bytes);
        drop(self.guard.split(bytes as u64));
        self.metric.gauge.sub(bytes as i64);
        self.metric.bytes -= bytes;
    }

    /// Resize the charge to exactly `total`, preserving it if growth fails.
    /// Payload owners must drop before reducing their charge.
    pub(crate) fn try_resize_to(
        &mut self,
        total: usize,
        reason: &'static str,
    ) -> Result<(), Response<Body>> {
        if total == self.metric.bytes {
            return Ok(());
        }
        if total > i64::MAX as usize {
            return Err(Self::reject(self.endpoint, reason));
        }
        self.guard
            .try_resize_to(total as u64)
            .map_err(|_| Self::reject(self.endpoint, reason))?;
        self.metric
            .gauge
            .add(total as i64 - self.metric.bytes as i64);
        self.metric.bytes = total;
        Ok(())
    }

    pub(crate) fn reject(endpoint: &'static str, reason: &'static str) -> Response<Body> {
        crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
            .with_label_values(&[endpoint, reason])
            .inc();
        make_response(StatusCode::SERVICE_UNAVAILABLE, reason)
    }
}

impl Drop for UploadReservedBytes {
    fn drop(&mut self) {
        self.gauge.sub(self.bytes as i64);
    }
}

pub(crate) fn get_param<T: FromStr>(
    query_pairs: &HashMap<Cow<'_, str>, Cow<'_, str>>,
    name: &str,
) -> Option<T> {
    query_pairs.get(name).and_then(|x| T::from_str(x).ok())
}

pub(crate) fn make_response<T>(status_code: StatusCode, message: T) -> Response<Body>
where
    T: Into<Body>,
{
    Response::builder()
        .status(status_code)
        .body(message.into())
        .unwrap()
}

/// Returns 400 and records one rejection using bounded endpoint/reason labels.
pub(crate) fn reject_upload(
    endpoint: &'static str,
    reason: &'static str,
    message: impl Into<String>,
) -> Response<Body> {
    crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
        .with_label_values(&[endpoint, reason])
        .inc();
    make_response(StatusCode::BAD_REQUEST, message.into())
}

pub(crate) fn make_json_response<T>(status_code: StatusCode, resp: &T) -> Response<Body>
where
    T: ?Sized + serde::Serialize,
{
    let json = serde_json::to_string(resp).unwrap();
    Response::builder()
        .status(status_code)
        .header(header::CONTENT_TYPE, "application/json")
        .body(json.into())
        .unwrap()
}

pub struct RunningController(Arc<AtomicBool>);

impl Default for RunningController {
    fn default() -> Self {
        Self(Arc::new(AtomicBool::new(true)))
    }
}

impl RunningController {
    pub fn stop(&self) {
        self.0.store(false, Ordering::Release);
    }

    pub fn handle(&self) -> Running {
        Running(self.0.clone())
    }
}

impl Drop for RunningController {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone)]
pub struct Running(Arc<AtomicBool>);

impl Running {
    pub fn get(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_initial_upload_admission_rejects_when_shared_quota_is_exceeded() {
        let limiter = MemoryLimiter::new(64, None);
        let other = limiter.charge(72);
        let Err(response) = UploadMemoryReservation::new(&limiter, "txn_chunk") else {
            panic!("upload must not start when shared usage exceeds capacity");
        };
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            hyper::body::to_bytes(response.into_body()).await.unwrap(),
            "memory_receive"
        );
        assert_eq!(limiter.used(), 72);
        drop(other);
        drop(UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap());
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_upload_reservation_release_updates_quota_and_attribution() {
        let limiter = MemoryLimiter::new(1024, None);
        let mut memory = UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        // Isolate attribution assertions from concurrently running upload tests.
        memory.metric.gauge =
            prometheus::IntGauge::new("test_upload_reserved_bytes", "test").unwrap();
        let gauge = memory.metric.gauge.clone();
        memory.try_grow_to(320, "memory_build").unwrap();
        let other = limiter.acquire(704).unwrap();

        // Releasing dropped payload storage never needs additional headroom.
        memory.try_release(192);
        assert_eq!(limiter.used(), 832);
        assert_eq!(gauge.get(), 128);
        let reused = limiter.acquire(192).unwrap();
        memory.try_release(0);
        assert_eq!(limiter.used(), 1024);
        assert_eq!(gauge.get(), 128);
        memory.try_release(usize::MAX);
        assert_eq!(limiter.used(), 896);
        assert_eq!(gauge.get(), 0);
        drop(memory);
        assert_eq!(limiter.used(), 896);
        drop((other, reused));
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_upload_reservation_resize_updates_quota_and_attribution() {
        let limiter = MemoryLimiter::new(1024, None);
        let mut memory = UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        // Isolate attribution assertions from concurrently running upload tests.
        memory.metric.gauge =
            prometheus::IntGauge::new("test_upload_reserved_bytes", "test").unwrap();
        let gauge = memory.metric.gauge.clone();
        memory.try_grow_to(1024, "memory_receive").unwrap();
        memory.try_resize_to(256, "memory_finish").unwrap();
        assert_eq!(limiter.used(), 256);
        assert_eq!(gauge.get(), 256);
        let other = limiter.acquire(768).unwrap();
        assert!(memory.try_resize_to(257, "memory_finish").is_err());
        assert_eq!(limiter.used(), 1024);
        assert_eq!(gauge.get(), 256);
        memory.try_resize_to(256, "memory_finish").unwrap();
        memory.try_grow_to(0, "memory_receive").unwrap();
        assert_eq!(gauge.get(), 256);
        drop(other);
        memory.try_resize_to(512, "memory_finish").unwrap();
        assert_eq!(limiter.used(), 512);
        assert_eq!(gauge.get(), 512);
        assert!(
            memory
                .try_resize_to(i64::MAX as usize + 1, "memory_finish")
                .is_err()
        );
        assert_eq!(limiter.used(), 512);
        assert_eq!(gauge.get(), 512);
        memory.try_resize_to(0, "memory_finish").unwrap();
        assert_eq!(limiter.used(), 0);
        assert_eq!(gauge.get(), 0);
        memory.try_grow_to(128, "memory_receive").unwrap();
        drop(memory);
        assert_eq!(limiter.used(), 0);
        assert_eq!(gauge.get(), 0);
    }
}
