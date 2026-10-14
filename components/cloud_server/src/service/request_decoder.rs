// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::sync::{Arc, OnceLock, RwLock};

use api_version::KvFormat;
use collections::HashMap;
use futures::{StreamExt, channel::oneshot};
use grpcio::{
    Marshaller, MessageReader, Method, MethodType, RpcStatus, RpcStatusCode, Service,
    ServiceBuilder,
};
use kvproto::{coprocessor, disaggregated, kvrpcpb, mpp, tikvpb::BatchCommandsRequest};
use protobuf::{CodedInputStream, Message};
use rfstore::router::RaftStoreRouter;
use tikv::{server::Config, storage::lock_manager::LockManager};
use tikv_util::config::VersionTrack;

use super::{
    KvService,
    kv::batch_commands_request,
    rpc_context::{DeferredResponse, FairRpcContext, FairRpcPool, RpcContext},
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
    let mut input = CodedInputStream::from_buffered_reader(&mut reader);
    let mut request = T::new();
    request.merge_from(&mut input)?;
    Ok(request)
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
fn dispatch<S, H>(
    service: &mut S,
    ctx: grpcio::RpcContext<'_>,
    fair_ctx: Option<FairRpcContext>,
    handler: H,
) where
    S: 'static,
    H: for<'a> FnOnce(&mut S, RpcContext<'a>) + Send + 'static,
{
    match fair_ctx {
        Some(ctx) => {
            ctx.dispatch(move |service, ctx| {
                handler(service, RpcContext::Fair(ctx));
            });
        }
        None => handler(service, RpcContext::Grpc(ctx)),
    }
}

/// Override unary and BatchCommands request decoding with the local decoder.
///
/// Register this after the generated TiKV service so these handlers replace the
/// generated ones. Other streaming RPCs retain their generated handlers.
/// Request fairness alone queries and updates the peer cache; cache hits
/// dispatch decoding to YATP. Response fairness uses the decoded request ID,
/// including on decoding-cache misses. BatchCommands identifies its response
/// keyspace from its first batch. Online settings are snapshotted per RPC.
/// Decode errors retain their existing handling, and responses retain their
/// generated protobuf encoding.
pub fn create_request_decoder_service<T, L, F>(
    service: KvService<T, L, F>,
    config: Arc<VersionTrack<Config>>,
) -> Service
where
    T: RaftStoreRouter + 'static,
    L: LockManager,
    F: KvFormat,
{
    let mut builder = ServiceBuilder::new();
    let client_keyspaces = Arc::new(ClientKeyspaces::default());
    let threads = config.value().grpc_concurrency;
    // An online enable can initialize the shared pool even when both switches
    // were disabled at startup. Keep it alive across later disable/enable cycles.
    let pool = Arc::new(OnceLock::<Arc<FairRpcPool>>::new());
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
                    previous.map(|keyspace_id| {
                        let pool = pool.get_or_init(|| Arc::new(FairRpcPool::new(threads, &service)));
                        FairRpcContext::new(&ctx, peer, keyspace_id, pool.clone(), response_use_fairness_pool)
                    })
                });
                let response_pool = response_use_fairness_pool.then(|| pool.clone());
                dispatch(&mut service, ctx, fair_ctx, move |service, ctx| {
                    match deserialize_request::<$req_ty>(reader) {
                        Ok($req) => {
                            let keyspace_id = $keyspace_id;
                            if let Some((peer, previous, client_keyspaces)) = &observation {
                                if keyspace_id != 0 && Some(keyspace_id) != *previous {
                                    client_keyspaces.observe(peer, *previous, keyspace_id);
                                }
                            }
                            let ctx = if let Some(pool) = response_pool {
                                let pool = pool.get_or_init(|| Arc::new(FairRpcPool::new(threads, service)));
                                ctx.with_response_keyspace(keyspace_id, pool.clone())
                            } else {
                                ctx
                            };
                            paste::paste! { service.[<handle_ $rpc>](ctx, $req, sink); }
                        },
                        Err(err) => {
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
    let mut service = service;
    let mut config_tracker = config.clone().tracker("grpc-serde-batch".to_owned());
    let mut flags = {
        let cfg = config.value();
        (
            cfg.grpc_request_use_fairness_pool,
            cfg.grpc_response_use_fairness_pool,
        )
    };
    builder = builder.add_duplex_streaming_handler(&method, move |ctx, stream, sink| {
        if let Some(cfg) = config_tracker.any_new() {
            flags = (
                cfg.grpc_request_use_fairness_pool,
                cfg.grpc_response_use_fairness_pool,
            );
        }
        let (request_use_fairness_pool, response_use_fairness_pool) = flags;
        let observation = request_use_fairness_pool.then(|| {
            let peer = ctx.peer();
            let previous = client_keyspaces.get(&peer);
            (peer, previous, client_keyspaces.clone())
        });
        let fair_ctx = observation.as_ref().and_then(|(peer, previous, _)| {
            previous.map(|keyspace_id| {
                let pool = pool.get_or_init(|| Arc::new(FairRpcPool::new(threads, &service)));
                FairRpcContext::new(
                    &ctx,
                    peer,
                    keyspace_id,
                    pool.clone(),
                    response_use_fairness_pool,
                )
            })
        });
        let response = response_use_fairness_pool.then(|| {
            let (tx, rx) = oneshot::channel();
            let response = DeferredResponse::new(&ctx, rx);
            let pool = pool
                .get_or_init(|| Arc::new(FairRpcPool::new(threads, &service)))
                .clone();
            (tx, response, pool)
        });
        dispatch(&mut service, ctx, fair_ctx, move |service, ctx| {
            let (ctx, mut response_keyspace) = match response {
                Some((tx, response, pool)) => {
                    (ctx.with_deferred_response(response, pool), Some(tx))
                }
                None => (ctx, None),
            };
            let stream = stream.enumerate().map(move |(index, reader)| {
                let request = reader.and_then(deserialize_request::<BatchCommandsRequest>)?;
                // Inspect only the first batch in each RPC. Response routing
                // uses this decoded ID independently of the peer cache.
                if index == 0 && (observation.is_some() || response_keyspace.is_some()) {
                    let keyspace_id = request
                        .get_requests()
                        .iter()
                        .map(batch_request_keyspace_id)
                        .find(|&id| id != 0)
                        .unwrap_or(0);
                    if let Some((peer, previous, client_keyspaces)) = &observation {
                        if keyspace_id != 0 && Some(keyspace_id) != *previous {
                            client_keyspaces.observe(peer, *previous, keyspace_id);
                        }
                    }
                    if let Some(tx) = response_keyspace.take() {
                        let _ = tx.send(keyspace_id);
                    }
                }
                Ok(request)
            });
            service.handle_dispatched_batch_commands(ctx, stream, sink);
        });
    });
    builder.build()
}
