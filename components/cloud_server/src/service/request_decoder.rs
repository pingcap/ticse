// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::sync::{Arc, Mutex, OnceLock, RwLock};

use api_version::KvFormat;
use collections::HashMap;
use futures::StreamExt;
use grpcio::{
    Marshaller, MessageReader, Method, MethodType, RpcStatus, RpcStatusCode, Service,
    ServiceBuilder,
};
use kvproto::{coprocessor, disaggregated, kvrpcpb, mpp, tikvpb::BatchCommandsRequest};
use protobuf::{CodedInputStream, Message};
use rfstore::router::RaftStoreRouter;
use tikv::{
    read_pool::ReadPoolHandle,
    server::{
        Config,
        rpc_serde::{RpcBodyKind, RpcSerdeLimiter},
    },
    storage::lock_manager::LockManager,
};
use tikv_util::config::VersionTrack;

use super::{
    KvService,
    kv::batch_commands_request,
    rpc_context::{BatchKeyspace, BatchRpcContext, FairRpcContext, FairRpcPool, RpcContext},
    rpc_serde::{LimitedBatchSink, LimitedUnarySink},
};

/// Shared observations of nonzero keyspace IDs by remote client address.
#[derive(Default)]
struct ClientKeyspaces {
    keyspaces: RwLock<HashMap<String, u32>>,
}

impl ClientKeyspaces {
    fn get(&self, peer: &str) -> Option<u32> {
        self.keyspaces.read().unwrap().get(peer).copied()
    }

    // Use the RPC's cached observation for the fast path. When it changes,
    // update the shared map under the write lock and log the actual transition.
    fn observe(&self, peer: &str, previous: Option<u32>, keyspace_id: u32) {
        if keyspace_id == 0 {
            return;
        }
        if previous == Some(keyspace_id) {
            return;
        }
        let old_keyspace_id = {
            let mut keyspaces = self.keyspaces.write().unwrap();
            match keyspaces.get_mut(peer) {
                Some(old) => Some(std::mem::replace(old, keyspace_id)),
                None => {
                    keyspaces.insert(peer.to_owned(), keyspace_id);
                    None
                }
            }
        };
        match old_keyspace_id {
            None => info!("learned client keyspace mapping";
                "client_address" => peer,
                "keyspace_id" => keyspace_id,
            ),
            Some(old) if old != keyspace_id => warn!("client keyspace mapping changed";
                "client_address" => peer,
                "previous_keyspace_id" => old,
                "keyspace_id" => keyspace_id,
            ),
            _ => {}
        }
    }
}

fn batch_request_keyspace_id(request: &batch_commands_request::Request) -> u32 {
    use batch_commands_request::request::Cmd;

    macro_rules! contexts {
        ($($cmd:ident),+ $(,)?) => {
            match request.cmd.as_ref() {
                $(Some(Cmd::$cmd(req)) => req.get_context().get_keyspace_id(),)+
                // Import and Empty do not carry a keyspace context.
                _ => 0,
            }
        };
    }
    contexts!(
        Get,
        Scan,
        Prewrite,
        Commit,
        Cleanup,
        BatchGet,
        BatchRollback,
        ScanLock,
        ResolveLock,
        Gc,
        DeleteRange,
        RawGet,
        RawBatchGet,
        RawPut,
        RawBatchPut,
        RawDelete,
        RawBatchDelete,
        RawScan,
        RawDeleteRange,
        RawBatchScan,
        Coprocessor,
        PessimisticLock,
        PessimisticRollback,
        CheckTxnStatus,
        TxnHeartBeat,
        CheckSecondaryLocks,
        RawCoprocessor,
        FlashbackToVersion,
        PrepareFlashbackToVersion,
        Flush,
        BufferBatchGet,
        GetHealthFeedback,
        BroadcastTxnStatus,
    )
}

/// Decode a request on the calling thread using the same protobuf reader as
/// grpcio.
fn deserialize_request<T: Message>(mut reader: MessageReader) -> grpcio::Result<T> {
    let mut event = grpcio::diagnostics::Event {
        operation: reader.diagnostic_operation(),
        value: reader.len() as u64,
        ..grpcio::diagnostics::Event::new("rpc_decode_begin")
    };
    grpcio::diagnostics::record(event);
    let result = (|| {
        let mut input = CodedInputStream::from_buffered_reader(&mut reader);
        let mut request = T::new();
        request.merge_from(&mut input)?;
        Ok(request)
    })();
    event.event = "rpc_decode_end";
    event.value2 = u64::from(result.is_ok());
    grpcio::diagnostics::record(event);
    result
}

/// Hold admission only around protobuf decoding, including decode errors.
async fn deserialize_limited_request<T: Message>(
    reader: MessageReader,
    limiter: Option<&Arc<RpcSerdeLimiter>>,
    keyspace_id: u32,
) -> grpcio::Result<T> {
    let mut admission = grpcio::diagnostics::Event {
        operation: reader.diagnostic_operation(),
        value: reader.len() as u64,
        value2: u64::from(keyspace_id),
        ..grpcio::diagnostics::Event::new("rpc_request_admission_begin")
    };
    grpcio::diagnostics::record(admission);
    let permit = match limiter {
        Some(limiter) => limiter.acquire(reader.len() as u64, keyspace_id).await,
        None => None,
    };
    admission.event = "rpc_request_admission_end";
    grpcio::diagnostics::record(admission);
    let request = deserialize_request::<T>(reader);
    drop(permit);
    request
}

// Handlers receive the owned payload without protobuf decoding. The
// request serializer is required by Method but never used by a server handler.
fn raw_request_method<Resp: Message>(
    ty: MethodType,
    name: &'static str,
) -> Method<MessageReader, Resp> {
    Method {
        ty,
        name,
        req_mar: Marshaller {
            ser: |_, _| {
                Err(grpcio::Error::Codec(
                    "raw request marshaller is server-only".into(),
                ))
            },
            de: Ok,
        },
        resp_mar: Marshaller {
            ser: grpcio::pb_ser,
            de: grpcio::pb_de,
        },
    }
}

// RpcContext borrows a completion queue. Copy only the metadata needed by the
// business handler on cache hits, then drop the original context on its CQ.
fn dispatch<S, H, Req>(
    service: &mut S,
    ctx: grpcio::RpcContext<'_>,
    fair_ctx: Option<FairRpcContext>,
    reader: MessageReader,
    limiter: Option<Arc<RpcSerdeLimiter>>,
    handler: H,
) where
    S: 'static,
    Req: Message + Send + 'static,
    H: for<'a> FnOnce(&mut S, RpcContext<'a>, grpcio::Result<Req>) + Send + 'static,
{
    let _diagnostic_scope = grpcio::diagnostics::Request {
        call: ctx.diagnostic_id(),
        request: 0,
    }
    .enter();
    match fair_ctx {
        Some(ctx) => {
            let keyspace_id = ctx.keyspace_id();
            let prepare = async move {
                deserialize_limited_request::<Req>(reader, limiter.as_ref(), keyspace_id).await
            };
            ctx.dispatch(prepare, move |service, ctx, request| {
                handler(service, RpcContext::Fair(ctx), request);
            });
        }
        None => handler(
            service,
            RpcContext::Grpc(ctx),
            deserialize_request::<Req>(reader),
        ),
    }
}

/// Override unary and BatchCommands request decoding with the local decoder.
///
/// Register this after the generated TiKV service so these handlers replace the
/// generated ones. Other streaming RPCs retain their generated handlers.
/// Request fairness alone queries and updates the peer cache; cache hits
/// dispatch decoding to YATP. Large unary cache misses also use YATP with
/// keyspace zero so permit waits never block the CQ. Response fairness uses the
/// decoded request ID, including on decoding-cache misses. BatchCommands
/// identifies its tenant from the first subrequest of each message. Unary
/// settings are snapshotted per RPC; existing BatchCommands tasks follow online
/// changes at poll boundaries. Decode errors retain their existing handling,
/// and responses retain their generated protobuf encoding.
pub fn create_request_decoder_service<T, L, F>(
    service: KvService<T, L, F>,
    config: Arc<VersionTrack<Config>>,
    read_pool: ReadPoolHandle,
    limiter: Arc<RpcSerdeLimiter>,
) -> Service
where
    T: RaftStoreRouter + 'static,
    L: LockManager,
    F: KvFormat,
{
    let mut builder = ServiceBuilder::new();
    let client_keyspaces = Arc::new(ClientKeyspaces::default());
    let (threads, use_read_pool) = {
        let cfg = config.value();
        let threads = if cfg.grpc_fairness_pool_size == 0 {
            cfg.grpc_concurrency
        } else {
            cfg.grpc_fairness_pool_size
        };
        (threads, cfg.grpc_fairness_use_read_pool)
    };
    assert!(!use_read_pool || read_pool.uses_keyspace_fair_queue());
    // An online enable can initialize the shared pool even when both switches
    // were disabled at startup. Keep it alive across later disable/enable cycles.
    let lazy_pool = OnceLock::<Arc<FairRpcPool>>::new();
    let pool_service = Mutex::new(service.clone());
    let pool: Arc<dyn Fn() -> Arc<FairRpcPool> + Send + Sync> = Arc::new(move || {
        lazy_pool
            .get_or_init(|| {
                let service = pool_service.lock().unwrap();
                Arc::new(if use_read_pool {
                    FairRpcPool::with_read_pool(read_pool.clone(), &*service)
                } else {
                    FairRpcPool::new(threads, &*service)
                })
            })
            .clone()
    });
    macro_rules! unary {
        ($rpc:ident, $name:literal, $req_ty:ty) => {
            unary!($rpc, $name, $req_ty, req, req.get_context().get_keyspace_id());
        };
        ($rpc:ident, $name:literal, $req_ty:ty, $req:ident, $keyspace_id:expr) => {{
            let method =
                raw_request_method(MethodType::Unary, concat!("/tikvpb.Tikv/", $name));
            let mut service = service.clone();
            let client_keyspaces = client_keyspaces.clone();
            let pool = pool.clone();
            let limiter = limiter.clone();
            let mut config_tracker = config.clone().tracker("grpc-serde".to_owned());
            let mut flags = {
                let cfg = config.value();
                (cfg.grpc_request_use_fairness_pool, cfg.grpc_response_use_fairness_pool)
            };
            builder = builder.add_unary_handler(&method, move |ctx, reader, sink| {
                if let Some(cfg) = config_tracker.any_new() {
                    flags = (cfg.grpc_request_use_fairness_pool, cfg.grpc_response_use_fairness_pool);
                }
                let (request_use_fairness_pool, response_use_fairness_pool) = flags;
                let observation = request_use_fairness_pool.then(|| {
                    let peer = ctx.peer();
                    let previous = client_keyspaces.get(&peer);
                    (peer, previous, client_keyspaces.clone())
                });
                let fair_ctx = observation.as_ref().and_then(|(peer, previous, _)| {
                    // Large cache misses must also leave the CQ to wait for a
                    // permit. Charge their initial decode to keyspace zero.
                    previous.or_else(|| limiter.is_large(reader.len() as u64).then_some(0)).map(|keyspace_id| {
                        FairRpcContext::new(&ctx, peer, keyspace_id, pool(), response_use_fairness_pool)
                    })
                });
                let response_pool = response_use_fairness_pool.then(|| pool.clone());
                let request_limiter = request_use_fairness_pool.then(|| limiter.clone());
                let check_response_size = response_use_fairness_pool
                    && matches!(stringify!($rpc), "coprocessor" | "delegate_coprocessor" | "kv_batch_get");
                let size_observer = limiter.clone();
                let request_size = reader.len() as u64;
                dispatch(&mut service, ctx, fair_ctx, reader, request_limiter, move |service, ctx, request: grpcio::Result<$req_ty>| {
                    match request {
                        Ok($req) => {
                            let keyspace_id = $keyspace_id;
                            size_observer.observe_body_size(request_size, keyspace_id, RpcBodyKind::GrpcRequest);
                            let sink = LimitedUnarySink::new(sink, Some(size_observer), keyspace_id, check_response_size);
                            if let Some((peer, previous, client_keyspaces)) = &observation {
                                if keyspace_id != 0 && Some(keyspace_id) != *previous {
                                    client_keyspaces.observe(peer, *previous, keyspace_id);
                                }
                            }
                            let ctx = if let Some(pool) = response_pool {
                                ctx.with_response_keyspace(keyspace_id, pool())
                            } else {
                                ctx
                            };
                            paste::paste! { service.[<handle_ $rpc>](ctx, $req, sink); }
                        },
                        Err(err) => {
                            size_observer.observe_body_size(request_size, 0, RpcBodyKind::GrpcRequest);
                            // Preserve grpcio's existing decode-error text, including
                            // its reference to a response rather than a request.
                            let status = RpcStatus::with_message(
                                RpcStatusCode::INTERNAL,
                                format!("Failed to deserialize response message: {:?}", err),
                            );
                            ctx.spawn(async move {
                                if let Err(err) = sink.fail(status).await {
                                    debug!("failed to send request decode error"; "err" => ?err);
                                }
                            });
                        }
                    }
                });
            });
        }};
    }

    unary!(kv_get, "KvGet", kvrpcpb::GetRequest);
    unary!(kv_scan, "KvScan", kvrpcpb::ScanRequest);
    unary!(kv_prewrite, "KvPrewrite", kvrpcpb::PrewriteRequest);
    unary!(
        kv_pessimistic_lock,
        "KvPessimisticLock",
        kvrpcpb::PessimisticLockRequest
    );
    unary!(
        kv_pessimistic_rollback,
        "KVPessimisticRollback",
        kvrpcpb::PessimisticRollbackRequest
    );
    unary!(
        kv_txn_heart_beat,
        "KvTxnHeartBeat",
        kvrpcpb::TxnHeartBeatRequest
    );
    unary!(
        kv_check_txn_status,
        "KvCheckTxnStatus",
        kvrpcpb::CheckTxnStatusRequest
    );
    unary!(
        kv_check_secondary_locks,
        "KvCheckSecondaryLocks",
        kvrpcpb::CheckSecondaryLocksRequest
    );
    unary!(kv_commit, "KvCommit", kvrpcpb::CommitRequest);
    unary!(kv_import, "KvImport", kvrpcpb::ImportRequest, req, 0);
    unary!(kv_cleanup, "KvCleanup", kvrpcpb::CleanupRequest);
    unary!(kv_batch_get, "KvBatchGet", kvrpcpb::BatchGetRequest);
    unary!(
        kv_batch_rollback,
        "KvBatchRollback",
        kvrpcpb::BatchRollbackRequest
    );
    unary!(kv_scan_lock, "KvScanLock", kvrpcpb::ScanLockRequest);
    unary!(
        kv_resolve_lock,
        "KvResolveLock",
        kvrpcpb::ResolveLockRequest
    );
    unary!(kv_gc, "KvGC", kvrpcpb::GcRequest);
    unary!(
        kv_delete_range,
        "KvDeleteRange",
        kvrpcpb::DeleteRangeRequest
    );
    unary!(
        kv_prepare_flashback_to_version,
        "KvPrepareFlashbackToVersion",
        kvrpcpb::PrepareFlashbackToVersionRequest
    );
    unary!(
        kv_flashback_to_version,
        "KvFlashbackToVersion",
        kvrpcpb::FlashbackToVersionRequest
    );
    unary!(kv_flush, "KvFlush", kvrpcpb::FlushRequest);
    unary!(
        kv_buffer_batch_get,
        "KvBufferBatchGet",
        kvrpcpb::BufferBatchGetRequest
    );
    unary!(raw_get, "RawGet", kvrpcpb::RawGetRequest);
    unary!(raw_batch_get, "RawBatchGet", kvrpcpb::RawBatchGetRequest);
    unary!(raw_put, "RawPut", kvrpcpb::RawPutRequest);
    unary!(raw_batch_put, "RawBatchPut", kvrpcpb::RawBatchPutRequest);
    unary!(raw_delete, "RawDelete", kvrpcpb::RawDeleteRequest);
    unary!(
        raw_batch_delete,
        "RawBatchDelete",
        kvrpcpb::RawBatchDeleteRequest
    );
    unary!(raw_scan, "RawScan", kvrpcpb::RawScanRequest);
    unary!(
        raw_delete_range,
        "RawDeleteRange",
        kvrpcpb::RawDeleteRangeRequest
    );
    unary!(raw_batch_scan, "RawBatchScan", kvrpcpb::RawBatchScanRequest);
    unary!(
        raw_get_key_ttl,
        "RawGetKeyTTL",
        kvrpcpb::RawGetKeyTtlRequest
    );
    unary!(
        raw_compare_and_swap,
        "RawCompareAndSwap",
        kvrpcpb::RawCasRequest
    );
    unary!(raw_checksum, "RawChecksum", kvrpcpb::RawChecksumRequest);
    unary!(
        unsafe_destroy_range,
        "UnsafeDestroyRange",
        kvrpcpb::UnsafeDestroyRangeRequest
    );
    unary!(
        register_lock_observer,
        "RegisterLockObserver",
        kvrpcpb::RegisterLockObserverRequest
    );
    unary!(
        check_lock_observer,
        "CheckLockObserver",
        kvrpcpb::CheckLockObserverRequest
    );
    unary!(
        remove_lock_observer,
        "RemoveLockObserver",
        kvrpcpb::RemoveLockObserverRequest
    );
    unary!(
        physical_scan_lock,
        "PhysicalScanLock",
        kvrpcpb::PhysicalScanLockRequest
    );
    unary!(coprocessor, "Coprocessor", coprocessor::Request);
    unary!(
        delegate_coprocessor,
        "DelegateCoprocessor",
        coprocessor::DelegateRequest
    );
    unary!(
        raw_coprocessor,
        "RawCoprocessor",
        kvrpcpb::RawCoprocessorRequest
    );
    unary!(split_region, "SplitRegion", kvrpcpb::SplitRegionRequest);
    unary!(read_index, "ReadIndex", kvrpcpb::ReadIndexRequest);
    unary!(
        mvcc_get_by_key,
        "MvccGetByKey",
        kvrpcpb::MvccGetByKeyRequest
    );
    unary!(
        mvcc_get_by_start_ts,
        "MvccGetByStartTs",
        kvrpcpb::MvccGetByStartTsRequest
    );
    unary!(
        dispatch_mpp_task,
        "DispatchMPPTask",
        mpp::DispatchTaskRequest,
        req,
        req.get_meta().get_keyspace_id()
    );
    unary!(
        cancel_mpp_task,
        "CancelMPPTask",
        mpp::CancelTaskRequest,
        req,
        req.get_meta().get_keyspace_id()
    );
    unary!(is_alive, "IsAlive", mpp::IsAliveRequest, req, 0);
    unary!(
        report_mpp_task_status,
        "ReportMPPTaskStatus",
        mpp::ReportTaskStatusRequest,
        req,
        req.get_meta().get_keyspace_id()
    );
    unary!(
        check_leader,
        "CheckLeader",
        kvrpcpb::CheckLeaderRequest,
        req,
        0
    );
    unary!(
        get_store_safe_ts,
        "GetStoreSafeTS",
        kvrpcpb::StoreSafeTsRequest,
        req,
        0
    );
    unary!(
        get_lock_wait_info,
        "GetLockWaitInfo",
        kvrpcpb::GetLockWaitInfoRequest
    );
    unary!(
        compact,
        "Compact",
        kvrpcpb::CompactRequest,
        req,
        req.get_keyspace_id()
    );
    unary!(
        get_lock_wait_history,
        "GetLockWaitHistory",
        kvrpcpb::GetLockWaitHistoryRequest
    );
    unary!(
        get_ti_flash_system_table,
        "GetTiFlashSystemTable",
        kvrpcpb::TiFlashSystemTableRequest,
        req,
        0
    );
    unary!(
        get_estimate_ti_ci_count,
        "GetEstimateTiCICount",
        coprocessor::TiCiEstimateCountRequest
    );
    unary!(
        try_add_lock,
        "tryAddLock",
        disaggregated::TryAddLockRequest,
        req,
        0
    );
    unary!(
        try_mark_delete,
        "tryMarkDelete",
        disaggregated::TryMarkDeleteRequest,
        req,
        0
    );
    unary!(
        establish_disagg_task,
        "EstablishDisaggTask",
        disaggregated::EstablishDisaggTaskRequest,
        req,
        req.get_meta().get_keyspace_id()
    );
    unary!(
        cancel_disagg_task,
        "CancelDisaggTask",
        disaggregated::CancelDisaggTaskRequest,
        req,
        req.get_meta().get_keyspace_id()
    );
    unary!(
        get_disagg_config,
        "GetDisaggConfig",
        disaggregated::GetDisaggConfigRequest,
        req,
        0
    );
    unary!(
        get_health_feedback,
        "GetHealthFeedback",
        kvrpcpb::GetHealthFeedbackRequest
    );
    unary!(
        broadcast_txn_status,
        "BroadcastTxnStatus",
        kvrpcpb::BroadcastTxnStatusRequest
    );

    let method = raw_request_method(MethodType::Duplex, "/tikvpb.Tikv/BatchCommands");
    let batch_pool = pool;
    let mut service = service;
    builder = builder.add_duplex_streaming_handler(&method, move |ctx, stream, sink| {
        // Retain the address once so this stream can enable request fairness
        // later. The peer map is accessed only while request fairness is on.
        let peer = Arc::new(ctx.peer());
        let keyspace = Arc::new(BatchKeyspace::default());
        let request_keyspace = {
            let peer = peer.clone();
            let client_keyspaces = client_keyspaces.clone();
            Arc::new(move || client_keyspaces.get(&peer))
        };
        let batch_ctx = Arc::new(BatchRpcContext::new(
            &ctx,
            config.clone(),
            batch_pool.clone(),
            request_keyspace,
            keyspace.clone(),
        ));
        let mut config_tracker = config.clone().tracker("grpc-serde-batch-decode".to_owned());
        let mut request_use_fairness_pool = config.value().grpc_request_use_fairness_pool;
        let client_keyspaces = client_keyspaces.clone();
        let response_sink = LimitedBatchSink::new(
            sink,
            Some((limiter.clone(), config.clone())),
            keyspace.clone(),
        );
        let limiter = limiter.clone();
        let stream = stream
            .then(move |reader| {
                if let Some(config) = config_tracker.any_new() {
                    request_use_fairness_pool = config.grpc_request_use_fairness_pool;
                }
                let limiter = limiter.clone();
                let client_keyspaces = client_keyspaces.clone();
                let peer = peer.clone();
                let keyspace = keyspace.clone();
                async move {
                    let reader = reader?;
                    let size = reader.len() as u64;
                    let operation = reader.diagnostic_operation();
                    // Match the tenant hint used by request scheduling. The
                    // first message may not have a known tenant yet.
                    let decode_keyspace_id = if request_use_fairness_pool {
                        client_keyspaces.get(&peer).unwrap_or(0)
                    } else {
                        0
                    };
                    let request = deserialize_limited_request::<BatchCommandsRequest>(
                        reader,
                        request_use_fairness_pool.then_some(&limiter),
                        decode_keyspace_id,
                    )
                    .await;
                    let id = request
                        .as_ref()
                        .ok()
                        .and_then(|request| request.get_requests().first())
                        .map(batch_request_keyspace_id)
                        .unwrap_or(0);
                    limiter.observe_body_size(size, id, RpcBodyKind::GrpcRequest);
                    let request = request?;
                    if grpcio::diagnostics::enabled() {
                        for id in request.get_request_ids() {
                            grpcio::diagnostics::record(grpcio::diagnostics::Event {
                                request: *id,
                                operation,
                                value: request.get_request_ids().len() as u64,
                                ..grpcio::diagnostics::Event::new("rpc_decode_bind")
                            });
                        }
                    }
                    keyspace.set(id);
                    if request_use_fairness_pool {
                        let previous = client_keyspaces.get(&peer);
                        client_keyspaces.observe(&peer, previous, id);
                    }
                    Ok(request)
                }
            })
            .boxed();
        service.handle_dispatched_batch_commands(
            RpcContext::Batch(ctx, batch_ctx),
            stream,
            response_sink,
        );
    });
    builder.build()
}
