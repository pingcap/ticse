// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use kvproto::{kvrpcpb, tikvpb::*};
use protobuf::RepeatedField;
use tikv_alloc::{MemoryChargeSet, trace::MemoryTraceGuard};
use tikv_util::time::Instant;

use crate::server::metrics::*;

const GRPC_MSG_MAX_BATCH_SIZE: usize = 128;

pub mod batch_commands_response {
    pub type Response = kvproto::tikvpb::BatchCommandsResponseResponse;

    pub mod response {
        pub type Cmd = kvproto::tikvpb::BatchCommandsResponse_Response_oneof_cmd;
    }
}

pub mod batch_commands_request {
    pub type Request = kvproto::tikvpb::BatchCommandsRequestRequest;

    pub mod request {
        pub type Cmd = kvproto::tikvpb::BatchCommandsRequest_Request_oneof_cmd;
    }
}

/// To measure execute time for a given request.
#[derive(Debug)]
pub struct GrpcRequestDuration {
    pub begin: Instant,
    pub label: GrpcTypeKind,
    pub source: String,
    pub sent: Instant,
}
impl GrpcRequestDuration {
    pub fn new(begin: Instant, label: GrpcTypeKind, source: String) -> Self {
        let sent = match begin {
            Instant::Monotonic(_) => Instant::now(),
            Instant::MonotonicCoarse(_) => Instant::now_coarse(),
        };
        GrpcRequestDuration {
            begin,
            label,
            source,
            sent,
        }
    }
}

/// One BatchCommands response with its request identity, memory trace and
/// timing.
///
/// Payload estimation is deferred until batching needs it. The estimate drives
/// byte-based batching and codec offloading without calculating protobuf sizes.
#[derive(Debug)]
pub struct MeasuredSingleResponse {
    /// Request ID used to match this response with its client request.
    pub id: u64,
    /// Keeps the response's existing memory trace until it is consumed or
    /// dropped.
    pub resp: MemoryTraceGuard<batch_commands_response::Response>,
    /// Timing information carried into the batch alongside this response.
    pub measure: GrpcRequestDuration,
    /// Zero means not yet estimated. Computed estimates include a nonzero
    /// response-struct baseline, so even empty payloads can be cached.
    pub estimated_bytes: usize,
}
impl MeasuredSingleResponse {
    const RESPONSE_STRUCT_SIZE: usize = size_of::<BatchCommandsResponseResponse>();

    /// Wraps a response without consuming its guard or traversing its payload.
    pub fn new<T>(id: u64, resp: T, measure: GrpcRequestDuration) -> Self
    where
        MemoryTraceGuard<batch_commands_response::Response>: From<T>,
    {
        let resp = resp.into();
        MeasuredSingleResponse {
            id,
            resp,
            measure,
            estimated_bytes: 0,
        }
    }

    /// Returns and caches selected payload lengths plus the response struct
    /// size.
    ///
    /// This is neither the protobuf wire size nor the guard's traced allocation
    /// size: vector capacities, wire framing and unlisted payload fields are
    /// not counted. Protobuf cached sizes are neither read nor updated.
    ///
    /// Estimate before consuming the guard if the result is not already cached.
    /// Later calls reuse the saved value; mutating the response does not
    /// invalidate it.
    pub fn estimated_bytes(&mut self) -> usize {
        if self.estimated_bytes > 0 {
            return self.estimated_bytes;
        }
        self.estimated_bytes = Self::estimate_response_bytes(&self.resp);
        self.estimated_bytes
    }

    /// Counts known variable-length data: payload bytes, lock lists and every
    /// lock info carried by a key error. Variants without a known payload (raw
    /// scans, raw coprocessor data) receive only the fixed struct baseline;
    /// this deliberately avoids full protobuf size traversal.
    fn estimate_response_bytes(resp: &batch_commands_response::Response) -> usize {
        (match resp.cmd.as_ref() {
            Some(batch_commands_response::response::Cmd::Get(resp)) => {
                resp.value.len().saturating_add(
                    resp.error
                        .as_ref()
                        .map_or(0, Self::estimate_key_error_bytes),
                )
            }
            Some(batch_commands_response::response::Cmd::Scan(resp)) => {
                Self::estimate_pairs_bytes(&resp.pairs).saturating_add(
                    resp.error
                        .as_ref()
                        .map_or(0, Self::estimate_key_error_bytes),
                )
            }
            Some(batch_commands_response::response::Cmd::Prewrite(resp)) => {
                Self::estimate_key_errors_bytes(&resp.errors)
            }
            Some(batch_commands_response::response::Cmd::Commit(resp)) => resp
                .error
                .as_ref()
                .map_or(0, Self::estimate_key_error_bytes),
            Some(batch_commands_response::response::Cmd::Cleanup(resp)) => resp
                .error
                .as_ref()
                .map_or(0, Self::estimate_key_error_bytes),
            Some(batch_commands_response::response::Cmd::BatchGet(resp)) => {
                Self::estimate_pairs_bytes(&resp.pairs).saturating_add(
                    resp.error
                        .as_ref()
                        .map_or(0, Self::estimate_key_error_bytes),
                )
            }
            Some(batch_commands_response::response::Cmd::BatchRollback(resp)) => resp
                .error
                .as_ref()
                .map_or(0, Self::estimate_key_error_bytes),
            Some(batch_commands_response::response::Cmd::ScanLock(resp)) => {
                let mut size = resp
                    .error
                    .as_ref()
                    .map_or(0, Self::estimate_key_error_bytes);
                for lock in &resp.locks {
                    size = size.saturating_add(Self::estimate_lock_info_bytes(lock));
                }
                size
            }
            Some(batch_commands_response::response::Cmd::ResolveLock(resp)) => resp
                .error
                .as_ref()
                .map_or(0, Self::estimate_key_error_bytes),
            Some(batch_commands_response::response::Cmd::Gc(resp)) => resp
                .error
                .as_ref()
                .map_or(0, Self::estimate_key_error_bytes),
            Some(batch_commands_response::response::Cmd::Coprocessor(resp)) => {
                let mut size = resp.data.len();
                for child in &resp.batch_responses {
                    size = size.saturating_add(child.data.len());
                }
                size
            }
            Some(batch_commands_response::response::Cmd::PessimisticLock(resp)) => {
                let mut size = resp.value.len();
                for value in &resp.values {
                    size = size.saturating_add(value.len());
                }
                for result in &resp.results {
                    size = size.saturating_add(result.value.len());
                }
                size.saturating_add(Self::estimate_key_errors_bytes(&resp.errors))
            }
            Some(batch_commands_response::response::Cmd::PessimisticRollback(resp)) => {
                Self::estimate_key_errors_bytes(&resp.errors)
            }
            Some(batch_commands_response::response::Cmd::CheckTxnStatus(resp)) => resp
                .lock_info
                .as_ref()
                .map_or(0, Self::estimate_lock_info_bytes)
                .saturating_add(
                    resp.error
                        .as_ref()
                        .map_or(0, Self::estimate_key_error_bytes),
                ),
            Some(batch_commands_response::response::Cmd::TxnHeartBeat(resp)) => resp
                .error
                .as_ref()
                .map_or(0, Self::estimate_key_error_bytes),
            Some(batch_commands_response::response::Cmd::CheckSecondaryLocks(resp)) => {
                let mut size = resp
                    .error
                    .as_ref()
                    .map_or(0, Self::estimate_key_error_bytes);
                for lock in &resp.locks {
                    size = size.saturating_add(Self::estimate_lock_info_bytes(lock));
                }
                size
            }
            Some(batch_commands_response::response::Cmd::Flush(resp)) => {
                Self::estimate_key_errors_bytes(&resp.errors)
            }
            Some(batch_commands_response::response::Cmd::BufferBatchGet(resp)) => {
                Self::estimate_pairs_bytes(&resp.pairs).saturating_add(
                    resp.error
                        .as_ref()
                        .map_or(0, Self::estimate_key_error_bytes),
                )
            }
            _ => 0,
        })
        .saturating_add(Self::RESPONSE_STRUCT_SIZE)
    }

    /// Counts key and value bytes, including lock keys carried by per-key
    /// errors.
    #[inline]
    fn estimate_pairs_bytes(pairs: &RepeatedField<kvrpcpb::KvPair>) -> usize {
        let mut size = 0usize;
        for pair in pairs {
            size = size.saturating_add(pair.key.len() + pair.value.len());
            if let Some(lock) = pair.error.as_ref().and_then(|error| error.locked.as_ref()) {
                size = size.saturating_add(Self::estimate_lock_info_bytes(lock));
            }
        }
        size
    }

    /// Includes async-commit secondaries and recursively nested shared locks.
    #[inline]
    fn estimate_lock_info_bytes(lock_info: &kvrpcpb::LockInfo) -> usize {
        let mut size = lock_info
            .key
            .len()
            .saturating_add(lock_info.primary_lock.len());
        for key in &lock_info.secondaries {
            size = size.saturating_add(key.len());
        }
        for lock in &lock_info.shared_lock_infos {
            size = size.saturating_add(Self::estimate_lock_info_bytes(lock));
        }
        size
    }

    /// Counts the lock info carried by one key error, when present.
    #[inline]
    fn estimate_key_error_bytes(error: &kvrpcpb::KeyError) -> usize {
        error
            .locked
            .as_ref()
            .map_or(0, Self::estimate_lock_info_bytes)
    }

    /// Counts the lock infos carried by every key error in a response.
    #[inline]
    fn estimate_key_errors_bytes(errors: &RepeatedField<kvrpcpb::KeyError>) -> usize {
        let mut size = 0usize;
        for error in errors {
            size = size.saturating_add(Self::estimate_key_error_bytes(error));
        }
        size
    }
}

/// A batch response.
pub struct MeasuredBatchResponse {
    max_batch_bytes: usize,
    pub batch_resp: BatchCommandsResponse,
    pub measures: Vec<GrpcRequestDuration>,
    /// Ownership of local coprocessor output, independent of `estimated_bytes`.
    pub memory_charges: MemoryChargeSet,
    pub estimated_bytes: usize,
}

impl MeasuredBatchResponse {
    pub fn new(resp: MeasuredSingleResponse, max_batch_bytes: usize) -> Self {
        let mut v = Self {
            max_batch_bytes,
            batch_resp: Default::default(),
            measures: Vec::with_capacity(GRPC_MSG_MAX_BATCH_SIZE),
            memory_charges: MemoryChargeSet::default(),
            estimated_bytes: 0,
        };
        v.add_response(resp);
        v
    }

    /// Adds a response unless the merged estimate would reach or exceed the
    /// enabled byte limit. Rejected responses are returned without consumption
    /// so they can initialize the next batch. Zero disables this limit.
    pub fn collect(&mut self, mut resp: MeasuredSingleResponse) -> Option<MeasuredSingleResponse> {
        if self.max_batch_bytes > 0
            && self.estimated_bytes.saturating_add(resp.estimated_bytes()) >= self.max_batch_bytes
        {
            return Some(resp);
        }
        self.add_response(resp);
        None
    }

    fn add_response(&mut self, mut resp: MeasuredSingleResponse) {
        if self.max_batch_bytes > 0 {
            // Only estimate when byte-based batching is enabled, and do it
            // before consume replaces an unestimated response with its default.
            self.estimated_bytes = self.estimated_bytes.saturating_add(resp.estimated_bytes());
        }
        self.batch_resp.mut_request_ids().push(resp.id);
        let (response, memory_charges) = resp.resp.consume_with_memory_charges();
        self.batch_resp.mut_responses().push(response);
        self.memory_charges.append(memory_charges);
        self.measures.push(resp.measure);
    }
}

/// Wraps a forwarded batch without fabricating local duration measurements.
impl From<BatchCommandsResponse> for MeasuredBatchResponse {
    fn from(batch_resp: BatchCommandsResponse) -> Self {
        let mut estimated_size = 0usize;
        for response in &batch_resp.responses {
            estimated_size = estimated_size
                .saturating_add(MeasuredSingleResponse::estimate_response_bytes(response));
        }
        Self {
            max_batch_bytes: 0,
            batch_resp,
            measures: Vec::new(),
            estimated_bytes: estimated_size,
            memory_charges: MemoryChargeSet::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll};

    use futures::StreamExt;
    use kvproto::coprocessor;
    use tikv_util::{
        config::ReadableSize,
        mpsc::future::{BatchReceiver, WakePolicy, unbounded},
    };

    use super::{batch_commands_response::response::Cmd, *};
    use crate::server::config::{RpcWorkerConfig, RpcWorkerRuntimeConfig, RpcWorkerTasks};

    const RESPONSE_BASELINE: usize = size_of::<batch_commands_response::Response>();

    fn measure(id: u64) -> GrpcRequestDuration {
        GrpcRequestDuration::new(
            Instant::now_coarse(),
            GrpcTypeKind::invalid,
            format!("request-{id}"),
        )
    }

    fn response(id: u64, cmd: Option<Cmd>) -> MeasuredSingleResponse {
        MeasuredSingleResponse::new(
            id,
            batch_commands_response::Response {
                cmd,
                ..Default::default()
            },
            measure(id),
        )
    }

    fn get_response(id: u64, payload_bytes: usize) -> MeasuredSingleResponse {
        response(
            id,
            Some(Cmd::Get(kvrpcpb::GetResponse {
                value: vec![0; payload_bytes],
                ..Default::default()
            })),
        )
    }

    fn collect_batches(
        responses: &[(u64, usize)],
        max_batch_bytes: usize,
    ) -> Vec<MeasuredBatchResponse> {
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        for &(id, size) in responses {
            tx.send(get_response(id, size)).unwrap();
        }
        drop(tx);
        let mut stream = BatchReceiver::new(
            rx,
            GRPC_MSG_MAX_BATCH_SIZE,
            |resp| MeasuredBatchResponse::new(resp, max_batch_bytes),
            MeasuredBatchResponse::collect,
        );
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut batches = Vec::new();
        for _ in 0..=responses.len() {
            match stream.poll_next_unpin(&mut cx) {
                Poll::Ready(Some(batch)) => batches.push(batch),
                Poll::Ready(None) => return batches,
                Poll::Pending => panic!("preloaded closed channel must not wait"),
            }
        }
        panic!("produced more batches than responses");
    }

    fn assert_payload_estimate(cmd: Cmd, payload_bytes: usize) {
        let mut measured = response(42, Some(cmd));
        assert_eq!(measured.estimated_bytes, 0);
        assert_eq!(
            measured.estimated_bytes(),
            RESPONSE_BASELINE + payload_bytes
        );
        assert_eq!(measured.estimated_bytes, RESPONSE_BASELINE + payload_bytes);
    }

    fn nested_lock() -> kvrpcpb::LockInfo {
        let grandchild = kvrpcpb::LockInfo {
            primary_lock: vec![0; 23],
            key: vec![0; 29],
            secondaries: vec![vec![0; 31]].into(),
            ..Default::default()
        };
        let child = kvrpcpb::LockInfo {
            primary_lock: vec![0; 13],
            key: vec![0; 17],
            secondaries: vec![vec![0; 19]].into(),
            shared_lock_infos: vec![grandchild].into(),
            ..Default::default()
        };
        kvrpcpb::LockInfo {
            primary_lock: vec![0; 3],
            key: vec![0; 5],
            secondaries: vec![vec![0; 7], vec![0; 11]].into(),
            shared_lock_infos: vec![child].into(),
            ..Default::default()
        }
    }

    fn key_error(locked: kvrpcpb::LockInfo) -> kvrpcpb::KeyError {
        kvrpcpb::KeyError {
            locked: Some(locked).into(),
            ..Default::default()
        }
    }

    #[test]
    fn test_response_estimates() {
        for cmd in [
            None,
            Some(Cmd::Get(Default::default())),
            Some(Cmd::BatchGet(Default::default())),
            Some(Cmd::Coprocessor(Default::default())),
            Some(Cmd::Scan(Default::default())),
            Some(Cmd::ScanLock(Default::default())),
            Some(Cmd::PessimisticLock(Default::default())),
            Some(Cmd::CheckSecondaryLocks(Default::default())),
            Some(Cmd::CheckTxnStatus(Default::default())),
            Some(Cmd::Commit(Default::default())),
            Some(Cmd::Prewrite(Default::default())),
        ] {
            let mut measured = response(42, cmd);
            assert_eq!(measured.estimated_bytes, 0);
            assert_eq!(measured.estimated_bytes(), RESPONSE_BASELINE);
            assert_eq!(measured.estimated_bytes, RESPONSE_BASELINE);
            assert!(measured.estimated_bytes > 0);
            assert_eq!(measured.estimated_bytes(), RESPONSE_BASELINE);
        }

        assert_payload_estimate(
            Cmd::Get(kvrpcpb::GetResponse {
                value: vec![0; 5],
                ..Default::default()
            }),
            5,
        );

        let pairs: RepeatedField<_> = vec![
            kvrpcpb::KvPair {
                key: vec![0; 3],
                value: vec![0; 5],
                ..Default::default()
            },
            kvrpcpb::KvPair {
                key: vec![0; 7],
                value: vec![0; 11],
                ..Default::default()
            },
        ]
        .into();
        assert_payload_estimate(
            Cmd::BatchGet(kvrpcpb::BatchGetResponse {
                pairs: pairs.clone(),
                ..Default::default()
            }),
            26,
        );
        assert_payload_estimate(
            Cmd::Scan(kvrpcpb::ScanResponse {
                pairs,
                ..Default::default()
            }),
            26,
        );

        assert_payload_estimate(
            Cmd::Coprocessor(coprocessor::Response {
                data: vec![0; 5],
                batch_responses: vec![
                    coprocessor::StoreBatchTaskResponse {
                        data: vec![0; 7],
                        ..Default::default()
                    },
                    coprocessor::StoreBatchTaskResponse {
                        data_merged_into_response: true,
                        ..Default::default()
                    },
                    coprocessor::StoreBatchTaskResponse {
                        data: vec![0; 11],
                        ..Default::default()
                    },
                ]
                .into(),
                ..Default::default()
            }),
            23,
        );

        assert_payload_estimate(
            Cmd::PessimisticLock(kvrpcpb::PessimisticLockResponse {
                value: vec![0; 2],
                values: vec![vec![0; 3], Vec::new(), vec![0; 5]].into(),
                results: vec![
                    kvrpcpb::PessimisticLockKeyResult {
                        value: vec![0; 7],
                        ..Default::default()
                    },
                    kvrpcpb::PessimisticLockKeyResult {
                        value: vec![0; 11],
                        ..Default::default()
                    },
                ]
                .into(),
                ..Default::default()
            }),
            28,
        );

        // The nested lock contains 158 bytes across three levels. The other
        // lock contributes 121 bytes, including its secondary key.
        let nested = nested_lock();
        let other = kvrpcpb::LockInfo {
            primary_lock: vec![0; 37],
            key: vec![0; 41],
            secondaries: vec![vec![0; 43]].into(),
            ..Default::default()
        };
        assert_payload_estimate(
            Cmd::ScanLock(kvrpcpb::ScanLockResponse {
                locks: vec![nested.clone(), other.clone()].into(),
                ..Default::default()
            }),
            279,
        );
        assert_payload_estimate(
            Cmd::CheckSecondaryLocks(kvrpcpb::CheckSecondaryLocksResponse {
                locks: vec![nested.clone(), other.clone()].into(),
                ..Default::default()
            }),
            279,
        );
        assert_payload_estimate(
            Cmd::CheckTxnStatus(kvrpcpb::CheckTxnStatusResponse {
                lock_info: Some(nested.clone()).into(),
                ..Default::default()
            }),
            158,
        );

        // Key error lock infos are counted in both singular and repeated fields.
        assert_payload_estimate(
            Cmd::Get(kvrpcpb::GetResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            158,
        );
        for cmd in [
            Cmd::Commit(kvrpcpb::CommitResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::Cleanup(kvrpcpb::CleanupResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::BatchRollback(kvrpcpb::BatchRollbackResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::ResolveLock(kvrpcpb::ResolveLockResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::Gc(kvrpcpb::GcResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::TxnHeartBeat(kvrpcpb::TxnHeartBeatResponse {
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::Flush(kvrpcpb::FlushResponse {
                errors: vec![key_error(nested.clone())].into(),
                ..Default::default()
            }),
        ] {
            assert_payload_estimate(cmd, 158);
        }
        assert_payload_estimate(
            Cmd::PessimisticRollback(kvrpcpb::PessimisticRollbackResponse {
                errors: vec![key_error(nested.clone()), key_error(other.clone())].into(),
                ..Default::default()
            }),
            279,
        );
        assert_payload_estimate(
            Cmd::ScanLock(kvrpcpb::ScanLockResponse {
                locks: vec![nested.clone()].into(),
                error: Some(key_error(other.clone())).into(),
                ..Default::default()
            }),
            279,
        );
        assert_payload_estimate(
            Cmd::CheckSecondaryLocks(kvrpcpb::CheckSecondaryLocksResponse {
                locks: vec![nested.clone()].into(),
                error: Some(key_error(other.clone())).into(),
                ..Default::default()
            }),
            279,
        );
        assert_payload_estimate(
            Cmd::CheckTxnStatus(kvrpcpb::CheckTxnStatusResponse {
                lock_info: Some(nested.clone()).into(),
                error: Some(key_error(other.clone())).into(),
                ..Default::default()
            }),
            279,
        );
        assert_payload_estimate(
            Cmd::PessimisticLock(kvrpcpb::PessimisticLockResponse {
                value: vec![0; 2],
                errors: vec![key_error(nested.clone())].into(),
                ..Default::default()
            }),
            2 + 158,
        );
        for cmd in [
            Cmd::Scan(kvrpcpb::ScanResponse {
                pairs: vec![kvrpcpb::KvPair {
                    key: vec![0; 3],
                    value: vec![0; 5],
                    ..Default::default()
                }]
                .into(),
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::BatchGet(kvrpcpb::BatchGetResponse {
                pairs: vec![kvrpcpb::KvPair {
                    key: vec![0; 3],
                    value: vec![0; 5],
                    ..Default::default()
                }]
                .into(),
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
            Cmd::BufferBatchGet(kvrpcpb::BufferBatchGetResponse {
                pairs: vec![kvrpcpb::KvPair {
                    key: vec![0; 3],
                    value: vec![0; 5],
                    ..Default::default()
                }]
                .into(),
                error: Some(key_error(nested.clone())).into(),
                ..Default::default()
            }),
        ] {
            assert_payload_estimate(cmd, 8 + 158);
        }
    }

    #[test]
    fn test_lock_error_payload_reaches_the_offload_threshold() {
        let threshold = 1024u64;
        let runtime = RpcWorkerRuntimeConfig::new(
            &RpcWorkerConfig {
                tasks: RpcWorkerTasks::HEAVY_CODEC,
                heavy_codec_threshold: ReadableSize(threshold),
                ..Default::default()
            },
            1,
        );
        let lock = kvrpcpb::LockInfo {
            key: vec![0; 512],
            primary_lock: vec![0; 512],
            secondaries: vec![vec![0; 512]].into(),
            ..Default::default()
        };

        // A commit that only reports a lock error must still be estimated from
        // its lock info, so the encode can be offloaded.
        let mut locked = response(
            42,
            Some(Cmd::Commit(kvrpcpb::CommitResponse {
                error: Some(key_error(lock)).into(),
                ..Default::default()
            })),
        );
        let bytes = locked.estimated_bytes();
        assert!(bytes as u64 >= threshold, "{} < {}", bytes, threshold);
        assert!(runtime.should_offload_codec(bytes));

        // Without a lock the same response stays below the threshold.
        let mut unlocked = response(43, Some(Cmd::Commit(Default::default())));
        assert!(!runtime.should_offload_codec(unlocked.estimated_bytes()));
    }

    #[test]
    fn test_estimate_preserves_payload_and_cached_sizes() {
        let mut value = Vec::with_capacity(1024);
        value.extend_from_slice(b"value");
        let get = kvrpcpb::GetResponse {
            value,
            ..Default::default()
        };
        get.cached_size.set(888);
        let mut measured = response(42, Some(Cmd::Get(get)));
        measured.resp.cached_size.set(999);

        assert_eq!(measured.estimated_bytes(), RESPONSE_BASELINE + 5);
        assert_eq!(measured.resp.cached_size.get(), 999);
        let Some(Cmd::Get(get)) = measured.resp.cmd.as_ref() else {
            panic!("response type changed during estimation");
        };
        assert_eq!(get.cached_size.get(), 888);
        assert!(get.value.capacity() >= 1024);
        assert_eq!(get.value.as_slice(), b"value");

        let consumed = measured.resp.consume();
        assert!(measured.resp.cmd.is_none());
        assert_eq!(measured.estimated_bytes(), RESPONSE_BASELINE + 5);
        assert!(matches!(consumed.cmd, Some(Cmd::Get(get)) if get.value == b"value"));
    }

    #[test]
    fn test_collect_accepts_merged_estimate_below_byte_limit() {
        let merged_size = RESPONSE_BASELINE * 2 + 17 + 19;
        let first = get_response(7, 17);
        assert_eq!(first.estimated_bytes, 0);

        // An uncached response must be estimated before batching consumes it.
        let mut batch = MeasuredBatchResponse::new(first, merged_size + 1);
        assert_eq!(batch.estimated_bytes, RESPONSE_BASELINE + 17);

        assert!(batch.collect(get_response(8, 19)).is_none());
        assert_eq!(batch.estimated_bytes, merged_size);
        assert_eq!(batch.batch_resp.request_ids, vec![7, 8]);
        assert!(matches!(
            batch.batch_resp.responses[0].cmd.as_ref(),
            Some(Cmd::Get(get)) if get.value.len() == 17
        ));
        assert!(matches!(
            batch.batch_resp.responses[1].cmd.as_ref(),
            Some(Cmd::Get(get)) if get.value.len() == 19
        ));
        assert_eq!(batch.measures.len(), 2);
        assert_eq!(batch.measures[0].source, "request-7");
        assert_eq!(batch.measures[1].source, "request-8");
    }

    #[test]
    fn test_prewrite_lock_errors_split_batches_at_byte_limit() {
        let mut prewrite = kvrpcpb::PrewriteResponse::default();
        for _ in 0..2 {
            prewrite
                .mut_errors()
                .push_default()
                .set_locked(nested_lock());
        }
        let make_response = |id| response(id, Some(Cmd::Prewrite(prewrite.clone())));
        // Each nested lock carries 158 bytes of keys across three levels.
        let single_bytes = RESPONSE_BASELINE + 2 * 158;
        let limit = 2 * single_bytes;
        let mut first = MeasuredBatchResponse::new(make_response(7), limit);
        let rejected = first
            .collect(make_response(8))
            .expect("batch at byte limit");
        let second = MeasuredBatchResponse::new(rejected, limit);
        assert_eq!(first.batch_resp.request_ids, [7]);
        assert_eq!(second.batch_resp.request_ids, [8]);
        assert_eq!(first.estimated_bytes, single_bytes);
        assert_eq!(second.estimated_bytes, single_bytes);
    }

    #[test]
    fn test_batch_get_lock_errors_split_batches_at_byte_limit() {
        let mut batch_get = kvrpcpb::BatchGetResponse::default();
        let pairs = batch_get.mut_pairs();
        pairs.push_default().set_value(vec![0; 11]);
        pairs.push_default().mut_error().set_locked(nested_lock());

        // The successful value and the nested lock's keys both count.
        let single_bytes = RESPONSE_BASELINE + 11 + 158;
        let limit = 2 * single_bytes;
        let mut first =
            MeasuredBatchResponse::new(response(7, Some(Cmd::BatchGet(batch_get.clone()))), limit);
        let rejected = first
            .collect(response(8, Some(Cmd::BatchGet(batch_get))))
            .expect("two BatchGet responses reach the byte limit");
        assert_eq!(first.estimated_bytes, single_bytes);
        assert_eq!(rejected.estimated_bytes, single_bytes);
    }

    #[test]
    fn test_collect_rejects_exact_byte_limit_without_consuming_response() {
        let limit = RESPONSE_BASELINE * 2 + 17 + 19;
        let mut batch = MeasuredBatchResponse::new(get_response(7, 17), limit);
        let before = batch.batch_resp.clone();
        let incoming = get_response(8, 19);

        let rejected = batch
            .collect(incoming)
            .expect("exact limit must be rejected");
        assert_eq!(batch.batch_resp, before);
        assert_eq!(batch.estimated_bytes, RESPONSE_BASELINE + 17);
        assert_eq!(batch.measures.len(), 1);
        assert_eq!(batch.measures[0].source, "request-7");
        assert_eq!(rejected.id, 8);
        assert_eq!(rejected.measure.source, "request-8");
        assert_eq!(rejected.estimated_bytes, RESPONSE_BASELINE + 19);
        assert!(matches!(
            rejected.resp.cmd.as_ref(),
            Some(Cmd::Get(get)) if get.value.len() == 19
        ));
        let next = MeasuredBatchResponse::new(rejected, limit);
        assert_eq!(next.estimated_bytes, RESPONSE_BASELINE + 19);
        assert_eq!(next.batch_resp.request_ids, vec![8]);
        assert_eq!(next.measures[0].source, "request-8");
    }

    #[test]
    fn test_collect_rejects_merged_estimate_above_byte_limit() {
        let merged_size = RESPONSE_BASELINE * 2 + 17 + 19;
        let limit = merged_size - 1;
        let mut batch = MeasuredBatchResponse::new(get_response(7, 17), limit);
        let mut incoming = get_response(8, 19);
        let incoming_size = incoming.estimated_bytes();
        assert!(batch.estimated_bytes < limit);
        assert!(incoming_size < limit);
        assert!(batch.estimated_bytes + incoming_size > limit);
        let before = batch.batch_resp.clone();

        let rejected = batch
            .collect(incoming)
            .expect("merged estimate exceeds the limit");
        assert_eq!(batch.batch_resp, before);
        assert_eq!(batch.estimated_bytes, RESPONSE_BASELINE + 17);
        assert_eq!(batch.measures.len(), 1);
        assert_eq!(batch.measures[0].source, "request-7");
        assert_eq!(rejected.id, 8);
        assert_eq!(rejected.measure.source, "request-8");
        assert_eq!(rejected.estimated_bytes, RESPONSE_BASELINE + 19);
        assert!(matches!(
            rejected.resp.cmd.as_ref(),
            Some(Cmd::Get(get)) if get.value.len() == 19
        ));
    }

    #[test]
    fn test_oversized_response_is_its_own_batch_and_stream_drains() {
        let limit = RESPONSE_BASELINE * 3;
        let inputs = [(7, 3), (8, limit), (9, 5)];
        let batches = collect_batches(&inputs, limit);

        assert_eq!(batches.len(), 3);
        for ((id, payload_bytes), batch) in inputs.iter().zip(&batches) {
            assert_eq!(batch.batch_resp.request_ids, vec![*id]);
            assert_eq!(batch.estimated_bytes, RESPONSE_BASELINE + *payload_bytes);
            assert!(matches!(
                batch.batch_resp.responses[0].cmd.as_ref(),
                Some(Cmd::Get(get)) if get.value.len() == *payload_bytes
            ));
            assert_eq!(batch.measures.len(), 1);
            assert_eq!(batch.measures[0].source, format!("request-{id}"));
        }
        assert!(batches[1].estimated_bytes > limit);
    }

    #[test]
    fn test_byte_limit_keeps_rejected_response_charge_with_next_batch() {
        use tikv_alloc::{CopRequestMemoryCategory, CopRequestMemoryTracker};

        let tracker = std::sync::Arc::new(CopRequestMemoryTracker::new(1));
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        for (id, bytes) in [(7, 41), (8, 17), (9, 23)] {
            let mut response = response(id, None);
            let mut charges = MemoryChargeSet::default();
            charges.push(tracker.charge_for_owner(bytes, CopRequestMemoryCategory::Output));
            response.resp.append_memory_charges(charges);
            tx.send(response).unwrap();
        }
        drop(tx);
        let mut stream = BatchReceiver::new(
            rx,
            GRPC_MSG_MAX_BATCH_SIZE,
            |resp| MeasuredBatchResponse::new(resp, 3 * RESPONSE_BASELINE),
            MeasuredBatchResponse::collect,
        );
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        let Poll::Ready(Some(first)) = stream.poll_next_unpin(&mut cx) else {
            panic!("expected first batch");
        };
        assert_eq!(first.batch_resp.request_ids, vec![7, 8]);
        assert_eq!(first.estimated_bytes, 2 * RESPONSE_BASELINE);
        assert_eq!(first.memory_charges.bytes(), 41 + 17);
        assert_eq!(tracker.current_bytes(), 41 + 17 + 23);
        drop(first);
        assert_eq!(tracker.current_bytes(), 23);

        let Poll::Ready(Some(second)) = stream.poll_next_unpin(&mut cx) else {
            panic!("expected next batch");
        };
        assert_eq!(second.batch_resp.request_ids, vec![9]);
        assert_eq!(second.memory_charges.bytes(), 23);
        drop(second);
        assert_eq!(tracker.current_bytes(), 0);
        assert!(matches!(stream.poll_next_unpin(&mut cx), Poll::Ready(None)));
    }

    #[test]
    fn test_zero_batch_byte_limit_preserves_responses_without_accumulating_size() {
        let first = response(
            7,
            Some(Cmd::Get(kvrpcpb::GetResponse {
                value: vec![0; 17],
                ..Default::default()
            })),
        );
        let second = response(
            8,
            Some(Cmd::Get(kvrpcpb::GetResponse {
                value: vec![0; 19],
                ..Default::default()
            })),
        );
        assert_eq!(first.estimated_bytes, 0);
        assert_eq!(second.estimated_bytes, 0);

        let mut batch = MeasuredBatchResponse::new(first, 0);
        assert!(batch.collect(second).is_none());
        assert_eq!(batch.estimated_bytes, 0);
        assert_eq!(batch.batch_resp.request_ids, vec![7, 8]);
        assert!(matches!(
            batch.batch_resp.responses[0].cmd.as_ref(),
            Some(Cmd::Get(get)) if get.value.len() == 17
        ));
        assert!(matches!(
            batch.batch_resp.responses[1].cmd.as_ref(),
            Some(Cmd::Get(get)) if get.value.len() == 19
        ));
        assert_eq!(batch.measures.len(), 2);
        assert_eq!(batch.measures[0].source, "request-7");
        assert_eq!(batch.measures[1].source, "request-8");
    }

    #[test]
    fn test_forwarded_batch_uses_estimates_without_local_measures() {
        let forwarded = BatchCommandsResponse {
            request_ids: vec![7, 8],
            responses: vec![
                batch_commands_response::Response {
                    cmd: Some(Cmd::Get(kvrpcpb::GetResponse {
                        value: vec![0; 17],
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                batch_commands_response::Response::default(),
            ]
            .into(),
            ..Default::default()
        };
        let measured = MeasuredBatchResponse::from(forwarded);
        assert_eq!(measured.estimated_bytes, RESPONSE_BASELINE * 2 + 17);
        assert_eq!(measured.batch_resp.request_ids, vec![7, 8]);
        assert_eq!(measured.batch_resp.responses.len(), 2);
        assert!(measured.measures.is_empty());
        assert_eq!(measured.memory_charges.bytes(), 0);
    }
}
