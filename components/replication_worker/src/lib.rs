// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(let_chains)]

mod apply_observer;
mod delegate;
mod error;
mod kube;
mod metrics;
mod provisioned;
mod safepoint;
mod scheduler;
mod ticdc_util;
mod util;
mod wal;
mod wal_fetcher;
mod wal_spool;
mod worker;

use std::{
    collections::{HashMap, HashMap as StdHashMap},
    sync::Arc,
};

use api_version::ApiV2;
use apply_observer::is_index_key;
pub use apply_observer::{CdcApplyObserver, RegionEvents};
use async_trait::async_trait;
use bytes::Bytes;
use cdc::{Conn, ConnId, MemoryQuota};
pub use error::{Error, Result};
use futures::{SinkExt, TryFutureExt, TryStreamExt, future};
use grpcio::{DuplexSink, RequestStream, RpcContext, RpcStatus, RpcStatusCode, UnarySink};
use http::StatusCode;
use kvengine::{LOCK_CF, Shard, ShardMeta, ShardTag, SnapAccess, table::SnapVersion};
use kvproto::{
    cdcpb,
    cdcpb::{ChangeDataEvent, ChangeDataRequest},
    cdcpb_grpc::ChangeData,
    errorpb::EpochNotMatch,
    kvrpcpb::{
        GetRequest, GetResponse, ScanLockRequest, ScanLockResponse, ScanRequest, ScanResponse,
    },
    metapb,
    metapb::{NodeState, RegionEpoch},
    raft_cmdpb::AdminRequest,
    tikvpb_grpc::Tikv,
};
use merged_engine::MergedEngineConfig;
use pd_client::PdClient;
#[cfg(feature = "testexport")]
pub use provisioned::local_provider::LocalProvider;
use raftstore::{RegionInfoAccessor, coprocessor::RegionInfoProvider};
pub use scheduler::*;
use security::SecurityConfig;
use serde_derive::{Deserialize, Serialize};
use tikv::tikv_build_version;
use tikv_client::{
    Error as TikvClientError, Timestamp as TxnTimestamp, TimestampExt as _,
    TransactionClient as TxnClient, TransactionOptions, backoff::OPTIMISTIC_BACKOFF,
    transaction::ProtoLockInfo as TxnLockInfo,
};
use tikv_util::{box_err, box_try, config::ReadableDuration, debug, error, info, warn};
use txn_types::{Lock, LockType, TimeStamp};
pub use wal::WalConfig;
pub use worker::ReplicationWorker;

use crate::{
    delegate::{InitId, RequestId},
    metrics::{REP_LIVE_LOCKS, REP_RESOLVED_LOCKS},
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicationWorkerConfig {
    pub enabled: bool,

    pub grpc_addr: String,
    pub advertise_addr: String,

    // used for k8s mode.
    pub pd_sts_name: String,
    pub cdc_sts_name: String,
    pub namespace: String,

    /// The maximum concurrency for incremental scan.
    ///
    /// For default value 1024, the maximum memory usage of incremental scan is
    /// about:
    ///
    /// 1152(MB) = 128 * 1MB (in channel) + 1024 * 1MB (waiting for channel).
    pub incr_scan_concurrency_limit: usize,

    /// The interval to sync changes from WAL.
    pub sync_interval: ReadableDuration,
    pub report_region_interval: ReadableDuration,
    pub local_file_gc_timeout: ReadableDuration,

    /// The address keywords of stores to be skipped during replication.
    pub skip_store_addr_keywords: Vec<String>,

    /// Whether to resolve locks in `kv_scan_lock`.
    pub enable_resolve_lock: bool,

    pub wal: WalConfig,
    pub safepoint: SafepointConfig,
    pub merged_engine: MergedEngineConfig,
}

impl Default for ReplicationWorkerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            grpc_addr: "".to_string(),
            advertise_addr: "".to_string(),
            pd_sts_name: "".to_string(),
            cdc_sts_name: "".to_string(),
            namespace: "".to_string(),
            incr_scan_concurrency_limit: 1024,
            sync_interval: ReadableDuration::secs(3),
            report_region_interval: ReadableDuration::secs(60),
            local_file_gc_timeout: ReadableDuration::minutes(10),
            skip_store_addr_keywords: vec![],
            enable_resolve_lock: false,
            wal: Default::default(),
            safepoint: Default::default(),
            merged_engine: Default::default(),
        }
    }
}

impl ReplicationWorkerConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("PD_STS_NAME", &mut self.pd_sts_name);
        Self::env_or_default("CDC_STS_NAME", &mut self.cdc_sts_name);
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }

    pub fn is_kube_mode(&self) -> bool {
        const K8S_SERVICE_HOST: &str = "KUBERNETES_SERVICE_HOST";

        !self.pd_sts_name.is_empty()
            && !self.cdc_sts_name.is_empty()
            && !self.namespace.is_empty()
            && std::env::var(K8S_SERVICE_HOST).is_ok()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SafepointConfig {
    /// `gc_ttl` is the time-to-live when replication worker set service
    /// safepoint. It is defined the same as `gc-ttl` of TiCDC.
    pub gc_ttl: ReadableDuration,
    /// The time-to-live when replication worker set service safepoint during
    /// creating changefeed to ensure that the `start_ts` of the changefeed is
    /// available during changefeed initialization.
    ///
    /// The value should not be too small, or the safepoint will expire before
    /// changefeed initialized.
    ///
    /// And the value should not be too large, as we do not remove the safepoint
    /// for easier.
    pub create_changefeed_gc_ttl: ReadableDuration,
    /// The interval to sync GC safepoint of changefeeds from TiCDC.
    pub sync_safepoint_interval: ReadableDuration,
    pub sync_ticdc_timeout: ReadableDuration,
}

impl Default for SafepointConfig {
    fn default() -> Self {
        Self {
            gc_ttl: ReadableDuration::hours(24),
            create_changefeed_gc_ttl: ReadableDuration::minutes(10),
            sync_safepoint_interval: ReadableDuration::minutes(1),
            sync_ticdc_timeout: ReadableDuration::secs(30),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct KeyspaceStates {
    pub(crate) feeds: HashMap<String, String>,
    pub(crate) pd_url: String,
    pub(crate) cdc_addr: String,

    // used in k8s.
    pub(crate) pd_sts_name: String,
    pub(crate) cdc_sts_name: String,
}

impl KeyspaceStates {
    #[cfg(feature = "testexport")]
    pub fn new_provisioned(pd_url: String, cdc_addr: String) -> Self {
        let mut states = Self::default();
        states.pd_url = pd_url;
        states.cdc_addr = cdc_addr;
        states
    }

    pub(crate) fn marshal(&self) -> Bytes {
        serde_json::to_vec(self).unwrap().into()
    }

    pub(crate) fn is_provisioned(&self) -> bool {
        self.pd_sts_name.is_empty()
    }
}

#[async_trait]
pub trait KeyspaceService: Send {
    fn keyspace_id(&self) -> u32;

    async fn start(&mut self) -> Result<()>;

    async fn destroy(&mut self) -> Result<()>;

    fn get_states(&self) -> &KeyspaceStates;

    fn get_states_mut(&mut self) -> &mut KeyspaceStates;

    fn get_pd_client(&self) -> Arc<dyn PdClient>;
}

pub enum CdcMsg {
    AddKeyspace {
        keyspace_id: u32,
        pd_url: String,
        cdc_addr: String,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    LoadKeyspaceShards {
        keyspace_id: u32,
        task_service: Box<dyn KeyspaceService>,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    LoadKeyspaceShardMetas {
        keyspace_id: u32,
        cb: Box<dyn FnOnce(Result<StdHashMap<u64 /* region_id */, ShardMeta>>) + Send>,
    },
    NewTask {
        keyspace_id: u32,
        changefeed_id: String,
        start_ts: u64,
        body: Bytes,
        cb: Box<dyn FnOnce(Result<(StatusCode, Bytes)>) + Send>,
    },
    OpenConn(cdc::Conn),
    Register {
        request: ChangeDataRequest,
        conn_id: ConnId,
    },
    SpawnRegisterHandler {
        request: ChangeDataRequest,
        conn_id: ConnId,
        snap_access: SnapAccess,
    },
    ResumeRegister {
        conn_id: ConnId,
        request_id: RequestId,
        snap_access: SnapAccess,
        init_id: InitId,
    },
    RegisterResult {
        region_id: u64,
        conn_id: ConnId,
        request_id: RequestId,
        init_id: InitId,
        err_opt: Option<cdc::Error>,
    },
    SpawnScanLocks {
        snap_access: SnapAccess,
    },
    ScanLocksResult {
        region_id: u64,
        locks: Result<Vec<(Vec<u8>, TimeStamp)>>,
        snap_version: SnapVersion,
    },
    Applied {
        region_id: u64,
        region_events: RegionEvents,
    },
    AppliedAdmin {
        region_id: u64,
        region_version: u64,
        admin: AdminRequest,
    },
    Deregister(Deregister),
    RemoveTask {
        keyspace_id: u32,
        changefeed_id: String,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    RemoveKeyspace {
        keyspace_id: u32,
        force: bool,
        cb: Box<dyn FnOnce(Result<()>) + Send>,
    },
    GetKeyspaces {
        cb: Box<dyn FnOnce(Vec<u32>) + Send>,
    },
    Stop,
}

pub enum Deregister {
    Conn(ConnId),
    Request {
        conn_id: ConnId,
        request_id: RequestId,
    },
    Region {
        conn_id: ConnId,
        request_id: RequestId,
        region_id: u64,
    },
}

#[derive(Clone)]
struct ReplicationService {
    kv: kvengine::Engine,
    region_info_accessor: RegionInfoAccessor,
    scheduler: tikv_util::mpsc::Sender<CdcMsg>,
    memory_quota: MemoryQuota,
    runtime: tokio::runtime::Handle,
    txn_client: Arc<TxnClient>,
    enable_resolve_lock: bool,
}

trait KvReadResponse {
    fn set_region_error_pb(&mut self, err: kvproto::errorpb::Error);
    fn set_key_error_pb(&mut self, err: kvproto::kvrpcpb::KeyError);
}

impl KvReadResponse for GetResponse {
    fn set_region_error_pb(&mut self, err: kvproto::errorpb::Error) {
        self.set_region_error(err);
    }

    fn set_key_error_pb(&mut self, err: kvproto::kvrpcpb::KeyError) {
        self.set_error(err);
    }
}

impl KvReadResponse for ScanResponse {
    fn set_region_error_pb(&mut self, err: kvproto::errorpb::Error) {
        self.set_region_error(err);
    }

    fn set_key_error_pb(&mut self, err: kvproto::kvrpcpb::KeyError) {
        self.set_error(err);
    }
}

impl ReplicationService {
    pub fn new(
        kv: kvengine::Engine,
        region_info_accessor: RegionInfoAccessor,
        scheduler: tikv_util::mpsc::Sender<CdcMsg>,
        runtime: tokio::runtime::Handle,
        pd_endpoints: Vec<String>,
        security_config: SecurityConfig,
        enable_resolve_lock: bool,
    ) -> Result<Self> {
        const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024; // 128MB

        let mut client_config = tikv_client::Config::default()
            .with_grpc_max_decoding_message_size(DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE);
        if !security_config.ca_path.is_empty()
            || !security_config.cert_path.is_empty()
            || !security_config.key_path.is_empty()
        {
            let SecurityConfig {
                ca_path,
                cert_path,
                key_path,
                ..
            } = security_config;
            client_config = client_config.with_security(ca_path, cert_path, key_path);
        }
        let txn_client = box_try!(
            runtime.block_on(TxnClient::new_with_config_api_v2_no_prefix(
                pd_endpoints.clone(),
                client_config.clone(),
            ))
        );
        Ok(Self {
            kv,
            region_info_accessor,
            scheduler,
            memory_quota: MemoryQuota::new(1024 * 1024 * 1024),
            runtime,
            txn_client: Arc::new(txn_client),
            enable_resolve_lock,
        })
    }

    fn validate_region_ctx(
        region_info_accessor: &RegionInfoAccessor,
        ctx: &kvproto::kvrpcpb::Context,
    ) -> std::result::Result<raftstore::RegionInfo, kvproto::errorpb::Error> {
        let region_id = ctx.get_region_id();
        let Some(info) = region_info_accessor.find_region_by_id(region_id) else {
            let mut region_err = kvproto::errorpb::Error::default();
            region_err.mut_region_not_found().set_region_id(region_id);
            return Err(region_err);
        };
        if info.region.get_region_epoch().get_version() != ctx.get_region_epoch().get_version() {
            let mut region_err = kvproto::errorpb::Error::default();
            let mut epoch_not_match = EpochNotMatch::default();
            epoch_not_match
                .mut_current_regions()
                .push(info.region.clone());
            region_err.set_epoch_not_match(epoch_not_match);
            return Err(region_err);
        }
        Ok(info)
    }

    fn get_region_keyspace_id(region: &metapb::Region) -> u32 {
        ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default()
    }

    fn encode_txn_key_by_keyspace_id(keyspace_id: u32, key: &[u8]) -> Vec<u8> {
        let mut encoded = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        encoded.extend_from_slice(key);
        encoded
    }

    fn encode_txn_key_by_keyspace_id_opt(keyspace_id: u32, req_key: &[u8]) -> Option<Bytes> {
        if req_key.is_empty() {
            None
        } else {
            Some(Self::encode_txn_key_by_keyspace_id(keyspace_id, req_key).into())
        }
    }

    fn encode_txn_scan_range_by_keyspace_id(
        keyspace_id: u32,
        start_key: &[u8],
        end_key: &[u8],
    ) -> (Vec<u8>, Vec<u8>) {
        let encoded_start = Self::encode_txn_key_by_keyspace_id(keyspace_id, start_key);
        let encoded_end = if end_key.is_empty() {
            ApiV2::get_keyspace_end_by_id(keyspace_id)
        } else {
            Self::encode_txn_key_by_keyspace_id(keyspace_id, end_key)
        };
        (encoded_start, encoded_end)
    }

    fn trim_txn_keyspace_prefix_by_keyspace_id(
        keyspace_id: u32,
        encoded_key: &[u8],
    ) -> Result<Vec<u8>> {
        let prefix_len = crate::util::keyspace_prefix_len(keyspace_id);
        if prefix_len == 0 {
            return Ok(encoded_key.to_vec());
        }
        if encoded_key.len() < prefix_len {
            return Err(box_err!(
                "key too short for keyspace prefix: {} < {}",
                encoded_key.len(),
                prefix_len
            ));
        }
        Ok(encoded_key[prefix_len..].to_vec())
    }

    fn convert_prost_to_protobuf<From: prost::Message, To: protobuf::Message + Default>(
        msg: &From,
    ) -> Result<To> {
        let bytes = msg.encode_to_vec();
        let mut out = To::default();
        box_try!(out.merge_from_bytes(&bytes));
        Ok(out)
    }

    fn handle_upstream_kv_error(
        resp: &mut impl KvReadResponse,
        op: &'static str,
        err: TikvClientError,
    ) -> Result<()> {
        match err {
            TikvClientError::RegionError(e) => {
                let region_err =
                    Self::convert_prost_to_protobuf::<_, kvproto::errorpb::Error>(e.as_ref())?;
                resp.set_region_error_pb(region_err);
                Ok(())
            }
            TikvClientError::KeyError(e) => {
                let key_err =
                    Self::convert_prost_to_protobuf::<_, kvproto::kvrpcpb::KeyError>(e.as_ref())?;
                resp.set_key_error_pb(key_err);
                Ok(())
            }
            TikvClientError::ResolveLockError(mut locks) => {
                let Some(lock) = locks.pop() else {
                    return Err(box_err!(
                        "{} from upstream failed: empty ResolveLockError",
                        op
                    ));
                };
                let locked =
                    Self::convert_prost_to_protobuf::<_, kvproto::kvrpcpb::LockInfo>(&lock)?;
                let mut key_err = kvproto::kvrpcpb::KeyError::default();
                key_err.set_locked(locked);
                resp.set_key_error_pb(key_err);
                Ok(())
            }
            err => Err(box_err!("{} from upstream failed: {:?}", op, err)),
        }
    }

    async fn kv_get_impl(
        region_info_accessor: RegionInfoAccessor,
        txn_client: Arc<TxnClient>,
        req: GetRequest,
    ) -> Result<GetResponse> {
        let region_id = req.get_context().get_region_id();
        tikv_util::set_current_region(region_id);

        let mut resp = GetResponse::default();
        if req.get_key().is_empty() {
            return Err(box_err!("kv_get: empty key"));
        }

        let keyspace_id = match Self::validate_region_ctx(&region_info_accessor, req.get_context())
        {
            Ok(info) => Self::get_region_keyspace_id(&info.region),
            Err(region_err) => {
                resp.set_region_error(region_err);
                return Ok(resp);
            }
        };
        let encoded_key = Self::encode_txn_key_by_keyspace_id(keyspace_id, req.get_key());
        let ts = TxnTimestamp::from_version(req.get_version());
        let mut snapshot = txn_client.snapshot(ts, TransactionOptions::default());

        match snapshot.get(encoded_key).await {
            Ok(Some(value)) => resp.set_value(value),
            Ok(None) => resp.set_not_found(true),
            Err(err) => {
                Self::handle_upstream_kv_error(&mut resp, "kv_get", err)?;
            }
        }
        Ok(resp)
    }

    async fn kv_scan_impl(
        region_info_accessor: RegionInfoAccessor,
        txn_client: Arc<TxnClient>,
        req: ScanRequest,
    ) -> Result<ScanResponse> {
        let region_id = req.get_context().get_region_id();
        tikv_util::set_current_region(region_id);

        let mut resp = ScanResponse::default();
        let keyspace_id = match Self::validate_region_ctx(&region_info_accessor, req.get_context())
        {
            Ok(info) => Self::get_region_keyspace_id(&info.region),
            Err(region_err) => {
                resp.set_region_error(region_err);
                return Ok(resp);
            }
        };
        let (encoded_start, encoded_end) = Self::encode_txn_scan_range_by_keyspace_id(
            keyspace_id,
            req.get_start_key(),
            req.get_end_key(),
        );
        let ts = TxnTimestamp::from_version(req.get_version());
        let mut snapshot = txn_client.snapshot(ts, TransactionOptions::default());

        let mut kv_pairs = Vec::with_capacity(req.get_limit() as usize);
        if req.get_key_only() {
            let keys = match snapshot
                .scan_keys(encoded_start..encoded_end, req.get_limit())
                .await
            {
                Ok(keys) => keys,
                Err(err) => {
                    Self::handle_upstream_kv_error(&mut resp, "kv_scan", err)?;
                    return Ok(resp);
                }
            };
            for key in keys {
                let key: Vec<u8> = key.into();
                let trimmed_key = Self::trim_txn_keyspace_prefix_by_keyspace_id(keyspace_id, &key)?;

                let mut kv_pair = kvproto::kvrpcpb::KvPair::default();
                kv_pair.set_key(trimmed_key);
                kv_pairs.push(kv_pair);
            }
        } else {
            let pairs = match snapshot
                .scan(encoded_start..encoded_end, req.get_limit())
                .await
            {
                Ok(pairs) => pairs,
                Err(err) => {
                    Self::handle_upstream_kv_error(&mut resp, "kv_scan", err)?;
                    return Ok(resp);
                }
            };
            for pair in pairs {
                let (key, value): (tikv_client::Key, tikv_client::Value) = pair.into();
                let key: Vec<u8> = key.into();
                let trimmed_key = Self::trim_txn_keyspace_prefix_by_keyspace_id(keyspace_id, &key)?;

                let mut kv_pair = kvproto::kvrpcpb::KvPair::default();
                kv_pair.set_key(trimmed_key);
                kv_pair.set_value(value);
                kv_pairs.push(kv_pair);
            }
        }
        resp.set_pairs(kv_pairs.into());
        Ok(resp)
    }

    fn get_shard(
        kv: &kvengine::Engine,
        ctx: &kvproto::kvrpcpb::Context,
    ) -> std::result::Result<Arc<Shard>, kvproto::errorpb::Error> {
        let region_id = ctx.get_region_id();
        let shard = match kv.get_shard(region_id) {
            Some(shard) => shard,
            None => {
                let mut region_err = kvproto::errorpb::Error::default();
                region_err.mut_region_not_found().set_region_id(region_id);
                return Err(region_err);
            }
        };
        if shard.ver != ctx.get_region_epoch().get_version() {
            let mut region_err = kvproto::errorpb::Error::default();
            let mut epoch_not_match = EpochNotMatch::default();

            let mut current_region = metapb::Region::default();
            current_region.set_id(region_id);
            current_region.set_start_key(shard.inner_start().to_vec());
            current_region.set_end_key(shard.inner_end().to_vec());

            let mut peer = metapb::Peer::default();
            peer.set_id(region_id);
            peer.set_store_id(kv.get_engine_id());
            current_region.mut_peers().push(peer);

            let mut region_epoch = RegionEpoch::default();
            region_epoch.set_conf_ver(1);
            region_epoch.set_version(shard.ver);
            current_region.set_region_epoch(region_epoch);

            epoch_not_match.mut_current_regions().push(current_region);
            region_err.set_epoch_not_match(epoch_not_match);
            return Err(region_err);
        }
        Ok(shard)
    }

    async fn kv_scan_lock_impl(
        runtime: tokio::runtime::Handle,
        kv: kvengine::Engine,
        txn_client: Arc<TxnClient>,
        req: ScanLockRequest,
    ) -> Result<ScanLockResponse> {
        const SCAN_LOCKS_MAX_LIMIT: usize = 65536;

        let region_id = req.get_context().get_region_id();
        tikv_util::set_current_region(region_id);

        let mut resp = ScanLockResponse::default();
        let shard = match Self::get_shard(&kv, req.get_context()) {
            Ok(shard) => shard,
            Err(region_err) => {
                resp.set_region_error(region_err);
                return Ok(resp);
            }
        };
        let tag = shard.tag();
        let keyspace_id = shard.keyspace_id;
        let outer_start_key =
            Self::encode_txn_key_by_keyspace_id_opt(keyspace_id, req.get_start_key())
                .unwrap_or_else(|| shard.outer_start.clone());
        let outer_end_key = Self::encode_txn_key_by_keyspace_id_opt(keyspace_id, req.get_end_key())
            .unwrap_or_else(|| shard.outer_end.clone());
        let max_version = req.max_version.into();
        let limit = (req.limit as usize).min(SCAN_LOCKS_MAX_LIMIT);

        let snap_access = shard.new_snap_access();
        let keyspace_prefix_len = ApiV2::get_keyspace_prefix_by_id(keyspace_id).len();

        let locks = match runtime
            .spawn_blocking(move || {
                tikv_util::init_task_local_sync(|| {
                    tikv_util::set_current_region(region_id);
                    Self::scan_locks(
                        snap_access,
                        keyspace_prefix_len,
                        outer_start_key,
                        outer_end_key,
                        max_version,
                        limit,
                    )
                })
            })
            .await
        {
            Ok(Ok(locks)) => locks,
            Ok(Err(err)) => return Err(box_err!(err)),
            Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
            Err(err) => return Err(box_err!(err)),
        };
        if locks.is_empty() {
            return Ok(ScanLockResponse::default());
        }
        let total_locks_count = locks.len();
        debug!("{} kv_scan_lock: resolving locks", tag;
            "count" => total_locks_count, "locks" => ?&locks[..locks.len().min(5)]);

        // Use a zero start_ts to avoid push `min_commit_ts`.
        let caller_start_ts = TxnTimestamp::from_version(0);
        let client_locks = locks.into_iter().map(convert_lock_info).collect::<Vec<_>>();
        let live_locks = box_try!(
            txn_client
                .resolve_locks(client_locks, caller_start_ts, OPTIMISTIC_BACKOFF)
                .await
        );

        let resolved_locks_count = total_locks_count.saturating_sub(live_locks.len());
        REP_RESOLVED_LOCKS.inc_by(resolved_locks_count as u64);

        if !live_locks.is_empty() {
            warn!("{} kv_scan_lock: still has live locks", tag;
                "live_locks" => live_locks.len(), "resolved_locks" => resolved_locks_count);
            debug!(
                "{} kv_scan_lock: live locks {:?}",
                tag,
                &live_locks[..live_locks.len().min(5)]
            );
            REP_LIVE_LOCKS.inc_by(live_locks.len() as u64);
        } else {
            info!("{} kv_scan_lock: locks resolved", tag; "resolved_locks" => resolved_locks_count);
        }
        Ok(ScanLockResponse::default())
    }

    fn scan_locks(
        snap_access: SnapAccess,
        keyspace_prefix_len: usize,
        outer_start_key: Bytes,
        outer_end_key: Bytes,
        max_version: TimeStamp,
        limit: usize,
    ) -> Result<Vec<kvproto::kvrpcpb::LockInfo>> {
        let mut lock_iter = snap_access.new_iterator(LOCK_CF, false, false, None, false);
        lock_iter.set_range(outer_start_key, outer_end_key);
        let mut locks = Vec::new();
        while lock_iter.valid() && locks.len() < limit {
            let key = lock_iter.key().to_vec();
            let inner_lock_key = &key[keyspace_prefix_len..];
            if is_index_key(inner_lock_key) {
                lock_iter.next();
                continue;
            }
            let lock = box_try!(Lock::parse(lock_iter.val()).map_err(|e| {
                debug_assert!(false, "failed to parse lock: {:?}", e);
                e
            }));
            // Only Put/Delete locks need to be resolved.
            if lock.ts <= max_version && matches!(lock.lock_type, LockType::Put | LockType::Delete)
            {
                locks.push(lock.into_lock_info(key));
            }
            lock_iter.next();
        }
        Ok(locks)
    }
}

impl ReplicationService {
    fn handle_event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        mut sink: DuplexSink<ChangeDataEvent>,
        _event_feed_v2: bool,
    ) {
        const CDC_CHANNEL_CAPACITY: usize = 128;

        // TODO: parse header for event_feed_v2.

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

        let scheduler = self.scheduler.clone();
        let recv_req = stream.try_for_each(move |request| {
            info!("got event feed request {:?}", request);
            let ret = Self::handle_request(&scheduler, request, conn_id)
                .map_err(|rpc_status| grpcio::Error::RpcFailure(rpc_status));
            future::ready(ret)
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();
        ctx.spawn(async move {
            let res = recv_req.await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(Deregister::Conn(conn_id))) {
                error!("cdc deregister failed"; "error" => ?e, "conn" => ?conn_id);
            }
            match res {
                Ok(()) => {
                    info!("cdc receive closed"; "downstream" => peer, "conn" => ?conn_id);
                }
                Err(e) => {
                    warn!("cdc receive failed"; "error" => ?e, "downstream" => peer, "conn" => ?conn_id);
                }
            }
        });

        let peer = ctx.peer();
        let scheduler = self.scheduler.clone();

        ctx.spawn(async move {
            let res = event_drain.forward(&mut sink).await;
            // Unregister this downstream only.
            if let Err(e) = scheduler.send(CdcMsg::Deregister(Deregister::Conn(conn_id))) {
                error!("cdc deregister failed"; "error" => ?e, "conn" => ?conn_id);
            }
            match res {
                Ok(_s) => {
                    info!("cdc send closed"; "downstream" => peer, "conn" => ?conn_id);
                    let _ = sink.close().await;
                }
                Err(e) => {
                    warn!("cdc send failed"; "error" => ?e, "downstream" => peer, "conn" => ?conn_id);
                }
            }
        });
        info!("cdc event feed started"; "conn" => ?conn_id);
    }

    fn handle_request(
        scheduler: &tikv_util::mpsc::Sender<CdcMsg>,
        request: ChangeDataRequest,
        conn_id: ConnId,
    ) -> std::result::Result<(), RpcStatus> {
        match request.request {
            None | Some(cdcpb::ChangeDataRequest_oneof_request::Register(_)) => scheduler
                .send(CdcMsg::Register { request, conn_id })
                .map_err(|e| {
                    RpcStatus::with_message(
                        RpcStatusCode::RESOURCE_EXHAUSTED,
                        format!("replication worker is busy: {:?}", e),
                    )
                }),
            Some(cdcpb::ChangeDataRequest_oneof_request::Deregister(_)) => {
                let deregister = if request.region_id == 0 {
                    Deregister::Request {
                        conn_id,
                        request_id: request.request_id.into(),
                    }
                } else {
                    Deregister::Region {
                        conn_id,
                        request_id: request.request_id.into(),
                        region_id: request.region_id,
                    }
                };
                scheduler.send(CdcMsg::Deregister(deregister)).map_err(|e| {
                    RpcStatus::with_message(
                        RpcStatusCode::RESOURCE_EXHAUSTED,
                        format!("replication worker is busy: {:?}", e),
                    )
                })
            }
            _ => Err(RpcStatus::with_message(
                RpcStatusCode::INVALID_ARGUMENT,
                format!("request not supported: {:?}", request),
            )),
        }
    }
}

impl ChangeData for ReplicationService {
    fn event_feed(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        sink: DuplexSink<ChangeDataEvent>,
    ) {
        self.handle_event_feed(ctx, stream, sink, false);
    }

    fn event_feed_v2(
        &mut self,
        ctx: RpcContext<'_>,
        stream: RequestStream<ChangeDataRequest>,
        sink: DuplexSink<ChangeDataEvent>,
    ) {
        self.handle_event_feed(ctx, stream, sink, true);
    }
}

impl Tikv for ReplicationService {
    fn kv_scan(&mut self, ctx: RpcContext<'_>, req: ScanRequest, sink: UnarySink<ScanResponse>) {
        if req.reverse {
            let status = RpcStatus::new(RpcStatusCode::INVALID_ARGUMENT);
            ctx.spawn(
                sink.fail(status.clone())
                    .unwrap_or_else(|e| error!("kv_scan failed"; "error" => ?e)),
            );
            return;
        }
        let tag = ShardTag::from_pb_ctx(req.get_context());
        info!("{} kv_scan", tag; "req" => ?req);
        let task = Self::kv_scan_impl(
            self.region_info_accessor.clone(),
            self.txn_client.clone(),
            req,
        );
        let resp = self.runtime.spawn(tikv_util::init_task_local(task));
        let fut = async move {
            match resp.await {
                Ok(Ok(resp)) => sink.success(resp).await,
                Ok(Err(err)) => {
                    error!("{} kv_scan failed", tag; "error" => ?err);
                    let mut resp = ScanResponse::default();
                    let mut region_err = kvproto::errorpb::Error::default();
                    region_err.set_message(format!("{}", err));
                    resp.set_region_error(region_err);
                    sink.success(resp).await
                }
                Err(err) if err.is_panic() => {
                    panic!("kv_scan panic");
                }
                Err(err) => {
                    sink.fail(RpcStatus::with_message(
                        RpcStatusCode::CANCELLED,
                        format!("{}", err),
                    ))
                    .await
                }
            }
            .unwrap_or_else(|e| {
                error!("kv_scan rpc failed"; "error" => ?e);
            });
        };
        ctx.spawn(fut);
    }

    fn kv_get(&mut self, ctx: RpcContext<'_>, req: GetRequest, sink: UnarySink<GetResponse>) {
        let tag = ShardTag::from_pb_ctx(req.get_context());
        info!("{} kv_get", tag; "req" => ?req);
        let task = Self::kv_get_impl(
            self.region_info_accessor.clone(),
            self.txn_client.clone(),
            req,
        );
        let resp = self.runtime.spawn(tikv_util::init_task_local(task));
        let fut = async move {
            match resp.await {
                Ok(Ok(resp)) => sink.success(resp).await,
                Ok(Err(err)) => {
                    error!("{} kv_get failed", tag; "error" => ?err);
                    let mut resp = GetResponse::default();
                    let mut region_err = kvproto::errorpb::Error::default();
                    region_err.set_message(format!("{}", err));
                    resp.set_region_error(region_err);
                    sink.success(resp).await
                }
                Err(err) if err.is_panic() => {
                    panic!("kv_get panic");
                }
                Err(err) => {
                    sink.fail(RpcStatus::with_message(
                        RpcStatusCode::CANCELLED,
                        format!("{}", err),
                    ))
                    .await
                }
            }
            .unwrap_or_else(|e| {
                error!("kv_get rpc failed"; "error" => ?e);
            });
        };
        ctx.spawn(fut);
    }

    fn kv_scan_lock(
        &mut self,
        ctx: RpcContext<'_>,
        req: ScanLockRequest,
        sink: UnarySink<ScanLockResponse>,
    ) {
        let tag = ShardTag::from_pb_ctx(req.get_context());
        info!("{} kv_scan_lock", tag; "req" => ?req);
        if !self.enable_resolve_lock {
            let fut = async move {
                sink.success(ScanLockResponse::default())
                    .await
                    .unwrap_or_else(|e| {
                        error!("{} kv_scan_lock failed", tag; "error" => ?e);
                    });
            };
            ctx.spawn(fut);
            return;
        }
        let task = Self::kv_scan_lock_impl(
            self.runtime.clone(),
            self.kv.clone(),
            self.txn_client.clone(),
            req,
        );
        let resp = self.runtime.spawn(tikv_util::init_task_local(task));
        let fut = async move {
            match resp.await {
                Ok(Ok(resp)) => sink.success(resp).await,
                Ok(Err(err)) => {
                    error!("{} kv_scan_lock failed", tag; "error" => ?err);
                    let mut resp = ScanLockResponse::default();
                    let mut region_err = kvproto::errorpb::Error::default();
                    region_err.set_message(format!("{}", err));
                    resp.set_region_error(region_err);
                    sink.success(resp).await
                }
                Err(err) if err.is_panic() => {
                    panic!("kv_scan_lock panic");
                }
                Err(err) => {
                    sink.fail(RpcStatus::with_message(
                        RpcStatusCode::CANCELLED,
                        format!("{}", err),
                    ))
                    .await
                }
            }
            .unwrap_or_else(|e| {
                error!("{} kv_scan_lock failed", tag; "error" => ?e);
            });
        };
        ctx.spawn(fut);
    }
}

pub async fn bootstrap(
    pd_client: Arc<dyn PdClient>,
    store_id: u64,
    advertise_addr: String,
) -> Result<()> {
    let bootstrapped = pd_client.is_cluster_bootstrapped()?;
    if !bootstrapped {
        let mut store = metapb::Store::new();
        store.set_id(store_id);
        store.set_node_state(NodeState::Serving);
        store.set_address(advertise_addr);
        store.set_version(tikv_build_version().to_string());
        let mut initial_region = metapb::Region::new();
        initial_region.set_id(1);
        let mut initial_peer = metapb::Peer::new();
        initial_peer.set_id(1);
        initial_peer.set_store_id(store_id);
        initial_region.set_peers(vec![initial_peer].into());
        let mut initial_epoch = RegionEpoch::new();
        initial_epoch.set_version(1);
        initial_epoch.set_conf_ver(1);
        initial_region.set_region_epoch(initial_epoch);
        pd_client.bootstrap_cluster(store, initial_region)?;
    }
    Ok(())
}

fn convert_lock_info(mut lock: kvproto::kvrpcpb::LockInfo) -> TxnLockInfo {
    TxnLockInfo {
        primary_lock: lock.take_primary_lock(),
        lock_version: lock.get_lock_version(),
        key: lock.take_key(),
        lock_ttl: lock.get_lock_ttl(),
        txn_size: lock.get_txn_size(),
        lock_type: lock.get_lock_type() as i32,
        lock_for_update_ts: lock.get_lock_for_update_ts(),
        use_async_commit: lock.get_use_async_commit(),
        min_commit_ts: lock.get_min_commit_ts(),
        secondaries: lock.take_secondaries().into_iter().collect(),
        duration_to_last_update_ms: lock.get_duration_to_last_update_ms(),
        is_txn_file: lock.get_is_txn_file(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_txn_key_by_keyspace_id() {
        let key = b"t123".to_vec();
        assert_eq!(
            ReplicationService::encode_txn_key_by_keyspace_id(0, &key),
            key
        );

        let keyspace_id = 1;
        let mut expected = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        expected.extend_from_slice(&key);
        assert_eq!(
            ReplicationService::encode_txn_key_by_keyspace_id(keyspace_id, &key),
            expected
        );
    }

    #[test]
    fn test_encode_txn_scan_range_by_keyspace_id_end_empty() {
        let keyspace_id = 1;
        let (start, end) =
            ReplicationService::encode_txn_scan_range_by_keyspace_id(keyspace_id, b"t0001", b"");

        let mut expected_start = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        expected_start.extend_from_slice(b"t0001");
        assert_eq!(start, expected_start);
        assert_eq!(end, ApiV2::get_keyspace_end_by_id(keyspace_id));
    }

    #[test]
    fn test_trim_txn_keyspace_prefix_by_keyspace_id() {
        let keyspace_id = 1;
        let mut encoded = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        encoded.extend_from_slice(b"t123");
        assert_eq!(
            ReplicationService::trim_txn_keyspace_prefix_by_keyspace_id(keyspace_id, &encoded)
                .unwrap(),
            b"t123".to_vec()
        );

        ReplicationService::trim_txn_keyspace_prefix_by_keyspace_id(keyspace_id, b"t12")
            .unwrap_err();

        assert_eq!(
            ReplicationService::trim_txn_keyspace_prefix_by_keyspace_id(0, b"t123").unwrap(),
            b"t123".to_vec()
        );
    }

    #[test]
    fn test_handle_upstream_kv_error_maps_region_and_key_error() {
        let mut region_error = tikv_client::ProtoRegionError::default();
        region_error.message = "region error".to_string();

        let mut get_resp = GetResponse::default();
        ReplicationService::handle_upstream_kv_error(
            &mut get_resp,
            "kv_get",
            TikvClientError::RegionError(Box::new(region_error)),
        )
        .unwrap();
        assert_eq!(get_resp.get_region_error().get_message(), "region error");

        let mut key_error = tikv_client::ProtoKeyError::default();
        key_error.retryable = "retryable".to_string();

        let mut scan_resp = ScanResponse::default();
        ReplicationService::handle_upstream_kv_error(
            &mut scan_resp,
            "kv_scan",
            TikvClientError::KeyError(Box::new(key_error)),
        )
        .unwrap();
        assert_eq!(scan_resp.get_error().get_retryable(), "retryable");
    }

    #[test]
    fn test_handle_upstream_kv_error_other_error_returns_err() {
        let mut resp = GetResponse::default();
        let err = ReplicationService::handle_upstream_kv_error(
            &mut resp,
            "kv_get",
            TikvClientError::Unimplemented,
        )
        .unwrap_err();
        assert!(format!("{err}").contains("kv_get from upstream failed"));
    }
}
