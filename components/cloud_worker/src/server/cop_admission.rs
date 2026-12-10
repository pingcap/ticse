// Copyright 2026 PingCAP, Inc.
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

//! Receive the bounded identity prefix before charging the rest of a V1 body.
//! Transport and group reservations follow the returned Bytes through every
//! slice.

use std::{convert::TryFrom, sync::Arc};

use bytes::{Buf, Bytes};
use hyper::{Body, Response, StatusCode, body::HttpBody};
use kvengine::context::IaCtx;
use kvproto::coprocessor::Request;
use tikv::coprocessor::{
    CopIdentity,
    remote_dispatcher::{REMOTE_COP_FORMAT_V1, decode_remote_cop_request},
};
use tikv_util::{
    memory::{MemoryLimiter, MemoryLimiterGuard},
    yatp_pool::cop_fairness::{CopFairness, CopLimits, CopRequest},
};

use super::{CoprocessorBuffer, DEFAULT_COP_TIMEOUT};

const MAX_PREFIX: usize = 64 * 1024;

pub(super) struct Received {
    pub bytes: Bytes,
    pub decoded: Option<Request>,
    pub scan: Option<Arc<CopRequest>>,
    pub start: Option<tikv_util::time::Instant>,
}

/// Old clients treat this as a normal retryable 503. Updated TiKV bounds the
/// retries for this specific response separately from transport failures.
pub(super) fn busy() -> Response<Body> {
    let mut response = crate::common::make_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "coprocessor scan group is full",
    );
    response.headers_mut().insert(
        tikv::coprocessor::remote_dispatcher::COP_GROUP_BUSY_HEADER,
        http::HeaderValue::from_static("1"),
    );
    response
}

fn body_timeout() -> Response<Body> {
    crate::common::make_response(StatusCode::SERVICE_UNAVAILABLE, "body read timeout")
}

fn bad() -> Response<Body> {
    crate::common::make_response(StatusCode::BAD_REQUEST, "invalid coprocessor body")
}

async fn acquire(
    limiter: &MemoryLimiter,
    ia: &IaCtx,
    bytes: u64,
) -> Result<MemoryLimiterGuard, Response<Body>> {
    match ia {
        IaCtx::Enabled(manager, _) => manager.acquire_memory(bytes, limiter).await,
        _ => limiter.acquire(bytes),
    }
    .map_err(|_| super::memory_pressure_response())
}

struct Reader {
    body: Body,
    pending: Bytes,
}

impl Reader {
    async fn next(&mut self) -> Result<Option<Bytes>, Response<Body>> {
        if !self.pending.is_empty() {
            return Ok(Some(std::mem::take(&mut self.pending)));
        }
        while let Some(chunk) = self.body.data().await {
            let chunk = chunk.map_err(|_| bad())?;
            if !chunk.is_empty() {
                return Ok(Some(chunk));
            }
        }
        Ok(None)
    }
    async fn prefix(&mut self, out: &mut Vec<u8>, size: usize) -> Result<(), Response<Body>> {
        while out.len() < size {
            let mut chunk = self.next().await?.ok_or_else(bad)?;
            let n = chunk.len().min(size - out.len());
            out.extend_from_slice(&chunk[..n]);
            chunk.advance(n);
            self.pending = chunk;
        }
        Ok(())
    }
}

fn admit(
    controller: &Arc<CopFairness>,
    request: Option<&Request>,
    limits: CopLimits,
) -> Result<Arc<CopRequest>, Response<Body>> {
    let id = request.map(|r| CopIdentity::from_context(r.get_context(), r.get_start_ts()));
    controller
        .admit(
            id.map_or(u32::MAX, |i| i.keyspace),
            id.and_then(|i| i.digest),
            id.and_then(|i| i.statement),
            0,
            limits,
        )
        .ok_or_else(busy)
}

pub(super) async fn receive(
    body: Body,
    limiter: &MemoryLimiter,
    ia: &IaCtx,
    controller: &Arc<CopFairness>,
    limits: CopLimits,
) -> Result<Received, Response<Body>> {
    let receive = async {
        let start = tikv_util::time::Instant::now_coarse();
        let permit = controller.try_prefix().ok_or_else(busy)?;
        let expected = body.size_hint().exact();
        if expected.is_some_and(|n| n > limiter.capacity()) {
            return Err(super::memory_pressure_response());
        }
        let prefix_cap = expected
            .unwrap_or(MAX_PREFIX as u64)
            .min(MAX_PREFIX as u64)
            .min(limiter.capacity());
        if prefix_cap < 8 {
            return Err(bad());
        }
        let mut quota = acquire(limiter, ia, prefix_cap).await?;
        let mut reader = Reader {
            body,
            pending: Bytes::new(),
        };
        let mut data = Vec::new();
        reader.prefix(&mut data, 8).await?;
        let mut header = data.as_slice();
        if header.get_u32_le() != REMOTE_COP_FORMAT_V1 {
            return Err(bad());
        }
        let meta_end = 8u64 + u64::from(header.get_u32_le());
        if expected.is_some_and(|n| meta_end > n) {
            return Err(bad());
        }
        let mut decoded = if meta_end <= prefix_cap {
            reader.prefix(&mut data, meta_end as usize).await?;
            Some(protobuf::parse_from_bytes::<Request>(&data[8..]).map_err(|_| bad())?)
        } else {
            None
        };
        let ms = decoded
            .as_ref()
            .map_or(0, |req| req.get_context().get_max_execution_duration_ms());
        let timeout = if ms == 0 {
            DEFAULT_COP_TIMEOUT
        } else {
            std::time::Duration::from_millis(ms).min(DEFAULT_COP_TIMEOUT)
        };
        let deadline = tikv_util::deadline::Deadline::new(start + timeout);
        let remaining = deadline.check().map_err(|_| body_timeout())?;
        tokio::time::timeout(remaining, async {
            let mut scan = admit(controller, decoded.as_ref(), limits)?;
            let mut group = scan.memory();
            drop(permit);
            let mut charged = expected.unwrap_or(data.len() as u64);
            if !group.resize(charged) {
                return Err(busy());
            }
            if charged > prefix_cap {
                quota.merge(acquire(limiter, ia, charged - prefix_cap).await?);
            } else {
                quota.try_resize_to(charged).map_err(|_| busy())?;
            }
            data.try_reserve_exact(usize::try_from(charged).map_err(|_| busy())? - data.len())
                .map_err(|_| busy())?;
            while let Some(chunk) = reader.next().await? {
                let needed = (data.len() as u64)
                    .checked_add(chunk.len() as u64)
                    .ok_or_else(bad)?;
                if expected.is_some_and(|n| needed > n) {
                    return Err(bad());
                }
                if needed > charged {
                    if needed > limiter.capacity() {
                        return Err(super::memory_pressure_response());
                    }
                    let target = needed
                        .max(charged.saturating_mul(2))
                        .min(limiter.capacity());
                    let target = if group.resize(target) {
                        target
                    } else if group.resize(needed) {
                        needed
                    } else {
                        return Err(busy());
                    };
                    let (target, more) = match acquire(limiter, ia, target - charged).await {
                        Ok(more) => (target, more),
                        Err(_) if target > needed => {
                            group.resize(needed);
                            (needed, acquire(limiter, ia, needed - charged).await?)
                        }
                        Err(response) => return Err(response),
                    };
                    quota.merge(more);
                    data.try_reserve_exact(
                        usize::try_from(target).map_err(|_| busy())? - data.len(),
                    )
                    .map_err(|_| busy())?;
                    charged = target;
                }
                data.extend_from_slice(&chunk);
            }
            if expected.is_some_and(|n| data.len() as u64 != n) {
                return Err(bad());
            }
            if decoded.is_none() {
                // Oversized metadata first shares the anonymous probe envelope. At
                // this point the global charge covers the buffer throughout rebinding.
                let (req, ..) = decode_remote_cop_request(&data).map_err(|_| bad())?;
                let actual = protobuf::parse_from_bytes::<Request>(req).map_err(|_| bad())?;
                drop(group);
                drop(scan);
                scan = admit(controller, Some(&actual), limits)?;
                group = scan.memory();
                if !group.resize(charged) {
                    return Err(busy());
                }
                decoded = Some(actual);
            }
            let bytes = Bytes::from_owner(CoprocessorBuffer {
                data: data.into(),
                _memory_guard: quota,
                _group_memory: Some(group),
            });
            Ok(Received {
                bytes,
                decoded,
                scan: Some(scan),
                start: Some(start),
            })
        })
        .await
        .map_err(|_| body_timeout())?
    };
    tokio::time::timeout(DEFAULT_COP_TIMEOUT, receive)
        .await
        .map_err(|_| body_timeout())?
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use protobuf::Message;
    use tikv::{config::FairnessConfig, coprocessor::remote_dispatcher::encode_remote_cop_request};
    use tikv_util::yatp_pool::cop_fairness::{CopFairnessConfig, CopFairnessMode};

    use super::*;
    use crate::coprocessor_pool::CoprocessorPool;

    #[test]
    fn test_cop_fairness_known_and_chunked_body_release_after_last_slice() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let pool = CoprocessorPool::new(
            FairnessConfig {
                enabled: true,
                cop: CopFairnessConfig {
                    mode: CopFairnessMode::Enforce,
                    ..Default::default()
                },
                ..Default::default()
            },
            1,
            false,
            rt.handle().clone(),
        );
        let handle = pool.handle();
        let controller = handle.cop_fairness.as_ref().unwrap();
        let ia = IaCtx::disabled(&Default::default());
        let limits = CopLimits {
            inflight: 256,
            waiting: 128,
            executing: 16,
            bytes: 1024,
        };
        let limiter = MemoryLimiter::new(1024, None);
        let mut req = Request::new();
        req.mut_context().set_keyspace_id(9);
        let proto = req.write_to_bytes().unwrap();
        let data = encode_remote_cop_request(&proto, b"memtable", b"snapshot");
        rt.block_on(async {
            let chunks = data
                .chunks(3)
                .map(|c| Ok::<_, Infallible>(Bytes::copy_from_slice(c)))
                .collect::<Vec<_>>();
            for body in [
                Body::from(data.clone()),
                Body::wrap_stream(futures::stream::iter(chunks)),
            ] {
                let received = receive(body, &limiter, &ia, controller, limits)
                    .await
                    .unwrap();
                assert_eq!(
                    received
                        .decoded
                        .as_ref()
                        .unwrap()
                        .get_context()
                        .get_keyspace_id(),
                    9
                );
                assert_eq!(received.bytes.as_ref(), data.as_slice());
                let slice = received.bytes.slice(8..);
                drop(received);
                assert!(limiter.used() >= data.len() as u64);
                drop(slice);
                assert_eq!(limiter.used(), 0);
            }
            let big = encode_remote_cop_request(&proto, &[1; 256], b"");
            let refusal = receive(Body::from(big), &limiter, &ia, controller, limits)
                .await
                .err()
                .unwrap();
            assert_eq!(refusal.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(
                refusal
                    .headers()
                    .contains_key(tikv::coprocessor::remote_dispatcher::COP_GROUP_BUSY_HEADER)
            );
            assert_eq!(limiter.used(), 0);
            let malformed = receive(Body::from(vec![0; 8]), &limiter, &ia, controller, limits)
                .await
                .err()
                .unwrap();
            assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
        });
    }
}
