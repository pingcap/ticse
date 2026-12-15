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

use std::{collections::HashSet, sync::Arc};

use bytes::{BufMut, Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use hyper::{Body, Request, Response, StatusCode, body::HttpBody, header};
use serde::{Deserialize, Serialize};
use tikv_util::sys::SysQuota;

use super::{
    ONLINE_SNAPSHOT_MAX_RESPONSE_BYTES, OnlineSnapshotShardRequest, StatusContext, StatusServer,
    make_response, online_snapshot_dump_concurrency,
};

/// V1 frames contain little-endian `(u64 region_id, u32 HTTP status, u32 len)`
/// followed by `len` payload bytes. A zero-length frame completes one Region's
/// response. Only completed Regions may survive a transport failure.
pub const ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE: &str = "application/x-tikv-online-snapshot-batch-v1";
pub const ONLINE_SNAPSHOT_BATCH_HEADER_BYTES: usize = 16;
pub const ONLINE_SNAPSHOT_BATCH_MAX_REGIONS: usize = 64;
pub const ONLINE_SNAPSHOT_BATCH_MAX_REGION_BYTES: usize = ONLINE_SNAPSHOT_MAX_RESPONSE_BYTES;
const MAX_REQUEST_BYTES: usize = 1024 * 1024;

/// A Region's expected data epoch; leadership and preparation are checked by
/// the receiving Store before capturing its snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnlineSnapshotBatchRegion {
    pub shard_id: u64,
    pub shard_ver: u64,
}

/// Captures multiple Regions on one leader Store at a shared backup boundary.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnlineSnapshotBatchRequest {
    pub branch_ts: u64,
    pub regions: Vec<OnlineSnapshotBatchRegion>,
}

impl OnlineSnapshotBatchRequest {
    fn validate(&self) -> std::result::Result<(), &'static str> {
        if self.branch_ts == 0 || self.branch_ts == u64::MAX {
            return Err("branch_ts must exclude zero and maximum timestamps");
        }
        if self.regions.is_empty() || self.regions.len() > ONLINE_SNAPSHOT_BATCH_MAX_REGIONS {
            return Err("capture batch requires between 1 and 64 Regions");
        }
        let mut ids = HashSet::with_capacity(self.regions.len());
        if self
            .regions
            .iter()
            .any(|region| region.shard_id == 0 || !ids.insert(region.shard_id))
        {
            return Err("capture batch requires unique nonzero Region IDs");
        }
        Ok(())
    }
}

fn frame_header(shard_id: u64, status: StatusCode, len: usize) -> Bytes {
    let mut header = BytesMut::with_capacity(ONLINE_SNAPSHOT_BATCH_HEADER_BYTES);
    header.put_u64_le(shard_id);
    header.put_u32_le(status.as_u16() as u32);
    header.put_u32_le(len as u32);
    header.freeze()
}

impl StatusServer {
    pub(super) async fn capture_online_snapshot_batch(
        req: Request<Body>,
        ctx: Arc<StatusContext>,
    ) -> hyper::Result<Response<Body>> {
        let mut body = req.into_body();
        let mut data = BytesMut::new();
        while let Some(chunk) = body.data().await {
            let chunk = chunk?;
            if chunk.len() > MAX_REQUEST_BYTES.saturating_sub(data.len()) {
                return Ok(make_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "online snapshot batch request exceeds 1 MiB",
                ));
            }
            data.extend_from_slice(&chunk);
        }
        let request: OnlineSnapshotBatchRequest = match serde_json::from_slice(&data) {
            Ok(request) => request,
            Err(err) => return Ok(make_response(StatusCode::BAD_REQUEST, err.to_string())),
        };
        if let Err(err) = request.validate() {
            return Ok(make_response(StatusCode::BAD_REQUEST, err));
        }
        fail_point!("online_snapshot_batch_request");
        let branch_ts = request.branch_ts;
        // Prefetch under the existing Store CPU and memory admission limits.
        // Completed responses may arrive in any order. Flattening keeps each
        // memory permit with its Region's body and propagates backpressure
        // rather than collecting the batch before starting the response.
        let responses = futures::stream::iter(request.regions)
            .map(move |region| {
                let ctx = ctx.clone();
                async move {
                    fail_point!("online_snapshot_batch_region_start");
                    fail_point!("online_snapshot_batch_region", |_| {
                        Ok((
                            region.shard_id,
                            make_response(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "injected capture failure",
                            ),
                        ))
                    });
                    Self::capture_online_snapshot_region(
                        ctx,
                        OnlineSnapshotShardRequest {
                            shard_id: region.shard_id,
                            shard_ver: region.shard_ver,
                            branch_ts: Some(branch_ts),
                        },
                        branch_ts,
                    )
                    .await
                    .map(|response| (region.shard_id, response))
                }
            })
            .buffer_unordered(online_snapshot_dump_concurrency(SysQuota::cpu_cores_quota()))
            .map_ok(|(shard_id, response)| {
                let status = response.status();
                let chunks = response
                    .into_body()
                    .try_filter(|chunk| futures::future::ready(!chunk.is_empty()))
                    .map_ok(move |chunk| {
                        futures::stream::iter([
                            Ok::<_, hyper::Error>(frame_header(shard_id, status, chunk.len())),
                            Ok(chunk),
                        ])
                    });
                chunks
                    .try_flatten()
                    .chain(futures::stream::once(async move {
                        Ok(frame_header(shard_id, status, 0))
                    }))
            })
            .try_flatten();
        Ok(Response::builder()
            .header(header::CONTENT_TYPE, ONLINE_SNAPSHOT_BATCH_CONTENT_TYPE)
            .body(Body::wrap_stream(responses))
            .unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_capture_rejects_invalid_timestamp_and_region_sets() {
        let mut request = OnlineSnapshotBatchRequest {
            branch_ts: 100,
            regions: vec![OnlineSnapshotBatchRegion {
                shard_id: 1,
                shard_ver: 2,
            }],
        };
        request.validate().unwrap();
        for ts in [0, u64::MAX] {
            request.branch_ts = ts;
            assert!(request.validate().is_err());
        }
        request.branch_ts = 100;
        request.regions.push(request.regions[0].clone());
        assert!(request.validate().is_err());
        request.regions.clear();
        assert!(request.validate().is_err());
        request.regions = (1..=ONLINE_SNAPSHOT_BATCH_MAX_REGIONS as u64 + 1)
            .map(|shard_id| OnlineSnapshotBatchRegion {
                shard_id,
                shard_ver: 2,
            })
            .collect();
        assert!(request.validate().is_err());
    }
}
