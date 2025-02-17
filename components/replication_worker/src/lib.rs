// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

mod apply_observer;
mod worker;

use std::{
    borrow::Cow,
    collections::HashMap,
    fmt::format,
    fs,
    io::Read,
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command},
    str::FromStr,
    sync::Arc,
    thread::sleep,
    time::Duration,
};

use api_version::{api_v2::KEYSPACE_PREFIX_LEN, ApiV2};
use bytes::{Buf, Bytes, BytesMut};
use cdc::{Conn, ConnId, Downstream, MemoryQuota, Task};
use futures::{executor::block_on, future, SinkExt, TryFutureExt, TryStreamExt};
use grpcio::{
    ChannelBuilder, DuplexSink, EnvBuilder, RequestStream, RpcContext, RpcStatus, RpcStatusCode,
    ServerBuilder, UnarySink, WriteFlags,
};
use grpcio_health::{create_health, HealthService, ServingStatus};
use hyper::http;
use kvengine::{
    dfs::{Dfs, S3Fs},
    Shard, LOCK_CF, WRITE_CF,
};
use kvproto::{
    cdcpb::{create_change_data, ChangeDataEvent, ChangeDataRequest, EventRow},
    cdcpb_grpc::ChangeData,
    errorpb::{EpochNotMatch, RegionNotFound},
    kvrpcpb::{
        GetRequest, GetResponse, KeyError, ScanLockRequest, ScanLockResponse, ScanRequest,
        ScanResponse,
    },
    metapb,
    metapb::{NodeState, RegionEpoch},
    pdpb::StoreStats,
    tikvpb::create_tikv,
    tikvpb_grpc::Tikv,
};
use merged_engine::{MergedEngine, MergedEngineConfig, MergedEngineContext};
use native_br::common::get_latest_backup_meta;
use pd_client::{PdClient, RegionStat};
use resolved_ts::Resolver;
use rfengine::RfEngine;
use security::{SecurityConfig, SecurityManager};
use serde_derive::{Deserialize, Serialize};
use tidb_query_datatype::codec::{datum::skip_n, table::encode_row_key_prefix};
use tikv::storage::{errors::extract_key_error, txn::check_locks};
use tikv_util::{codec, error, info, thd_name, warn};
use txn_types::{Key, Lock, TsSet};
pub use worker::ReplicationWorker;

use crate::apply_observer::RegionEvents;

#[derive(Clone, Debug)]
pub struct ReplicationTask {
    pub keyspace_id: u32,
    pub start_ts: u64,
    pub change_feed_id: String,
}

impl ReplicationTask {
    pub fn new(keyspace_id: u32, start_ts: u64, change_feed_id: String) -> Self {
        ReplicationTask {
            keyspace_id,
            start_ts,
            change_feed_id,
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicationConfig {
    pub grpc_addr: String,
    // used for local mode.
    pub pd_bin_path: String,
    pub cdc_bin_path: String,
    pub base_port: u16,

    // used for test.
    pub tidb_bin_path: String,

    // used for k8s mode.
    pub pd_sts_name: String,
    pub cdc_sts_name: String,

    pub merged_engine: MergedEngineConfig,
}

impl ReplicationConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("PD_BIN", &mut self.pd_bin_path);
        Self::env_or_default("CDC_BIN", &mut self.cdc_bin_path);
        Self::env_or_default("TIDB_BIN", &mut self.tidb_bin_path);
        Self::env_or_default("PD_STS_NAME", &mut self.pd_sts_name);
        Self::env_or_default("CDC_STS_NAME", &mut self.cdc_sts_name);
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }
}

pub enum CdcMsg {
    NewTask(ReplicationTask),
    OpenConn(cdc::Conn),
    Register {
        request: ChangeDataRequest,
        conn_id: ConnId,
    },
    Applied {
        region_id: u64,
        region_events: RegionEvents,
    },
    Deregister(ConnId),
    RemoveTask {
        keyspace_id: u32,
        change_feed_id: String,
    },
    Stop,
}

#[derive(Clone)]
struct ReplicationService {
    kv: kvengine::Engine,
    scheduler: tikv_util::mpsc::Sender<CdcMsg>,
    memory_quota: MemoryQuota,
}

impl ReplicationService {
    pub fn new(kv: kvengine::Engine, scheduler: tikv_util::mpsc::Sender<CdcMsg>) -> Self {
        Self {
            kv,
            scheduler,
            memory_quota: MemoryQuota::new(1024 * 1024 * 1024),
        }
    }

    fn prepend_keyspace_prefix(shard: &Shard, req_key: &[u8]) -> Option<Bytes> {
        if req_key.is_empty() {
            None
        } else {
            let mut outer_req_key = ApiV2::get_keyspace_prefix_by_id(shard.keyspace_id);
            outer_req_key.extend_from_slice(req_key);
            Some(outer_req_key.into())
        }
    }
}

static CDC_CHANNEL_CAPACITY: usize = 128;

impl ChangeData for ReplicationService {
    fn event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        mut sink: DuplexSink<ChangeDataEvent>,
    ) {
        let (event_sink, mut event_drain) =
            cdc::channel(CDC_CHANNEL_CAPACITY, self.memory_quota.clone());
        let peer = ctx.peer();
        let conn = Conn::new(event_sink, peer);
        let conn_id = conn.get_id();

        if let Err(status) = self.scheduler.send(CdcMsg::OpenConn(conn)).map_err(|e| {
            RpcStatus::with_message(RpcStatusCode::INVALID_ARGUMENT, format!("{:?}", e))
        }) {
            error!("cdc connection initiate failed"; "error" => ?status);
            ctx.spawn(
                sink.fail(status)
                    .unwrap_or_else(|e| error!("cdc failed to send error"; "error" => ?e)),
            );
            return;
        }

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();
        let recv_req = stream.try_for_each(move |request| {
            info!("got event feed request {:?}", request);
            let region_epoch = request.get_region_epoch().clone();
            let req_id = request.get_request_id();
            let req_kvapi = request.get_kv_api();
            let downstream = Downstream::new(
                peer.clone(),
                region_epoch,
                req_id,
                conn_id,
                req_kvapi,
                request.filter_loop,
            );
            let ret = scheduler
                .send(CdcMsg::Register { request, conn_id })
                .map_err(|e| {
                    grpcio::Error::RpcFailure(RpcStatus::with_message(
                        RpcStatusCode::INVALID_ARGUMENT,
                        format!("{:?}", e),
                    ))
                });
            future::ready(ret)
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();
        ctx.spawn(async move {
            let res = recv_req.await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(conn_id)) {
                error!("cdc deregister failed"; "error" => ?e, "conn_id" => ?conn_id);
            }
            match res {
                Ok(()) => {
                    info!("cdc receive closed"; "downstream" => peer, "conn_id" => ?conn_id);
                }
                Err(e) => {
                    warn!("cdc receive failed"; "error" => ?e, "downstream" => peer, "conn_id" => ?conn_id);
                }
            }
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();

        ctx.spawn(async move {
            #[cfg(feature = "failpoints")]
            sleep_before_drain_change_event().await;

            let res = event_drain.forward(&mut sink).await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(conn_id)) {
                error!("cdc deregister failed"; "error" => ?e);
            }
            match res {
                Ok(_s) => {
                    info!("cdc send closed"; "downstream" => peer, "conn_id" => ?conn_id);
                    let _ = sink.close().await;
                }
                Err(e) => {
                    warn!("cdc send failed"; "error" => ?e, "downstream" => peer, "conn_id" => ?conn_id);
                }
            }
        });
        info!("cdc event feed started");
    }
}

impl Tikv for ReplicationService {
    fn kv_scan(&mut self, _ctx: RpcContext<'_>, req: ScanRequest, sink: UnarySink<ScanResponse>) {
        debug_assert!(!req.reverse);
        let mut resp = ScanResponse::default();
        let region_id = req.get_context().get_region_id();
        let region_version = req.get_context().get_region_epoch().get_version();
        let res = self.kv.get_shard_with_ver(region_id, region_version);
        if res.is_err() {
            let mut region_err = kvproto::errorpb::Error::default();
            let epoch_not_match = EpochNotMatch::default();
            region_err.set_epoch_not_match(epoch_not_match);
            resp.set_region_error(region_err);
            sink.success(resp);
            return;
        }
        let shard = res.unwrap();
        let outer_start_key = Self::prepend_keyspace_prefix(&shard, req.get_start_key())
            .unwrap_or_else(|| shard.outer_start.clone());
        let outer_end_key = Self::prepend_keyspace_prefix(&shard, req.get_end_key())
            .unwrap_or_else(|| shard.outer_end.clone());
        let read_ts = Some(req.get_version());
        let snap_access = shard.new_snap_access();
        // TODO: handle locks.
        let mut iter = snap_access.new_iterator(WRITE_CF, false, false, read_ts, false);
        iter.set_range(outer_start_key, outer_end_key);
        let mut kv_pairs = vec![];
        let keyspace_prefix_len = ApiV2::get_keyspace_prefix_by_id(shard.keyspace_id).len();
        while iter.valid() {
            if kv_pairs.len() == req.get_limit() as usize {
                break;
            }
            let mut kv_pair = kvproto::kvrpcpb::KvPair::default();
            let key = iter.key();
            // trim keyspace prefix.
            kv_pair.set_key((&key[keyspace_prefix_len..]).to_vec());
            let val = iter.val();
            if val.is_empty() {
                continue;
            }
            kv_pair.set_value(val.to_vec());
            kv_pairs.push(kv_pair);
            iter.next();
        }
        resp.set_pairs(kv_pairs.into());
        sink.success(resp);
    }

    fn kv_get(&mut self, _ctx: RpcContext<'_>, req: GetRequest, sink: UnarySink<GetResponse>) {
        let mut resp = GetResponse::default();
        let region_id = req.get_context().get_region_id();
        let region_version = req.get_context().get_region_epoch().get_version();
        let res = self.kv.get_shard_with_ver(region_id, region_version);
        if res.is_err() {
            let mut region_err = kvproto::errorpb::Error::default();
            let epoch_not_match = EpochNotMatch::default();
            region_err.set_epoch_not_match(epoch_not_match);
            resp.set_region_error(region_err);
            sink.success(resp);
            return;
        }
        let shard = res.unwrap();
        let snap_access = shard.new_snap_access();
        let key = Self::prepend_keyspace_prefix(&shard, req.get_key()).unwrap();
        // TODO: handle locks.
        let item = snap_access.get(WRITE_CF, &key, req.get_version());
        if !item.get_value().is_empty() {
            resp.set_value(item.get_value().to_vec());
        } else {
            resp.set_not_found(true);
        }
        sink.success(resp);
    }

    fn kv_scan_lock(
        &mut self,
        _ctx: RpcContext<'_>,
        req: ScanLockRequest,
        sink: UnarySink<ScanLockResponse>,
    ) {
        // TODO: forward resolve lock request to upstream.
        warn!("received scan lock from CDC {:?}", req);
        let scan_lock_resp = ScanLockResponse::new();
        sink.success(scan_lock_resp);
    }
}
