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

/// One monotonic upload charge, including endpoint attribution. Payload owners
/// must drop before this reservation; never wait for quota with a partial
/// build.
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
        total: Option<usize>,
        reason: &'static str,
    ) -> Result<(), Response<Body>> {
        let total = total
            .filter(|&n| n <= i64::MAX as usize)
            .ok_or_else(|| Self::reject(self.endpoint, reason))?;
        if total <= self.metric.bytes {
            return Ok(());
        }
        self.guard
            .try_grow_to(total as u64)
            .map_err(|_| Self::reject(self.endpoint, reason))?;
        self.metric.gauge.add((total - self.metric.bytes) as i64);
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
