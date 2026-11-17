// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp,
    ops::Mul,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use collections::HashMap;
use grpcio::{CompressionAlgorithms, ResourceQuota};
use lazy_static::lazy_static;
use online_config::{ConfigChange, ConfigManager, OnlineConfig};
pub use raftstore::store::Config as RaftStoreConfig;
use regex::Regex;
use tikv_util::{
    config::{self, ReadableDuration, ReadableSize, VersionTrack, cpu_tier_for_default_config},
    sys::SysQuota,
};

use super::Result;
pub use crate::storage::config::Config as StorageConfig;
use crate::{
    rpc_worker_pool::RpcTaskType,
    server::metrics::{GRPC_COMPRESSION_TYPE_FOR_MSG, GRPC_COMPRESSION_TYPE_FOR_RAFT},
};

pub const DEFAULT_CLUSTER_ID: u64 = 0;
pub const DEFAULT_LISTENING_ADDR: &str = "127.0.0.1:20160";
const DEFAULT_ADVERTISE_LISTENING_ADDR: &str = "";
const DEFAULT_STATUS_ADDR: &str = "127.0.0.1:20180";

fn calculate_cpu_quota_base_num(cpu_quota: f64) -> usize {
    // Use 8c as the default quota unit for the limit calculations
    const DEFAULT_CPU_QUOTA_UNIT: usize = 8;
    cpu_tier_for_default_config(cpu_quota, DEFAULT_CPU_QUOTA_UNIT)
}

fn calculate_grpc_concurrency() -> usize {
    // Multiplier applied to the number of raft connections to determine base
    // concurrency.
    const GRPC_RAFT_CONN_MULTIPLIER: usize = 3;

    // Additional offset added to the calculated concurrency to ensure sufficient
    // threads for handling gRPC requests and system overhead.
    const GRPC_CONCURRENCY_OFFSET: usize = 2;

    DEFAULT_GRPC_RAFT_CONN_NUM.mul(GRPC_RAFT_CONN_MULTIPLIER) + GRPC_CONCURRENCY_OFFSET
}

// Default settings related to gRPC
lazy_static! {
     static ref DEFAULT_GRPC_RAFT_CONN_NUM: usize = {
        // Max count for the default setting of raft connection num is limited
        // to 4.
        calculate_cpu_quota_base_num(SysQuota::cpu_cores_quota()).clamp(1, 4)
    };

    static ref DEFAULT_GRPC_CONCURRENCY: usize = calculate_grpc_concurrency();
}
const DEFAULT_GRPC_CONCURRENT_STREAM: i32 = 10 * 1024;
const DEFAULT_GRPC_MEMORY_POOL_QUOTA: u64 = isize::MAX as u64;
const DEFAULT_GRPC_STREAM_INITIAL_WINDOW_SIZE: u64 = 2 * 1024 * 1024;
const DEFAULT_GRPC_GZIP_COMPRESSION_LEVEL: usize = 2;
const DEFAULT_GRPC_MIN_MESSAGE_SIZE_TO_COMPRESS: usize = 4096;
const DEFAULT_GRPC_CONNECTION_IDLE_SECS: u64 = 30 * 60;
const DEFAULT_DFS_FILE_READ_CONCURRENCY: usize = 64;

// Number of rows in each chunk.
const DEFAULT_ENDPOINT_BATCH_ROW_LIMIT: usize = 64;

// If a request has been handled for more than 60 seconds, the client should
// be timeout already, so it can be safely aborted.
const DEFAULT_ENDPOINT_REQUEST_MAX_HANDLE_SECS: u64 = 60;

// Number of rows in each chunk for streaming coprocessor.
const DEFAULT_ENDPOINT_STREAM_BATCH_ROW_LIMIT: usize = 128;

// By default, endpoint memory quota will be set to 12.5% of system memory.
//
// TPCC check test shows that:
// * The actual endpoint memory usage is about 3 times to memory quota.
// * Setting memory quota too low can lead to ServerIsBusy errors, which slow
//   down performance.
// * With 1000 warehouses and 1000 threads, the peak memory usage of the TPCC
//   check is 11.5 GiB, which is too large for common scenario 16GiB memory,
//   because default block cache takes about 45% memory (7.2GiB).
//
// The 12.5% default quota is a balance between efficient memory usage and
// maintaining performance under load.
const DEFAULT_ENDPOINT_MEMORY_QUOTA_RATIO: f64 = 0.125;

lazy_static! {
    static ref DEFAULT_ENDPOINT_MEMORY_QUOTA: ReadableSize = {
        let total_mem = SysQuota::memory_limit_in_bytes();
        let quota = (total_mem as f64) * DEFAULT_ENDPOINT_MEMORY_QUOTA_RATIO;
        // In order to ensure that coprocessor can function properly under low
        // memory conditions, we use 500MB as the minimum default value.
        ReadableSize(cmp::max(ReadableSize::mb(500).0, quota as _))
    };
}

const DEFAULT_SNAP_MAX_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;

const DEFAULT_MAX_GRPC_SEND_MSG_LEN: i32 = 10 * 1024 * 1024;

/// A clone of `grpc::CompressionAlgorithms` with serde supports.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GrpcCompressionType {
    None,
    Deflate,
    Gzip,
}

/// Shared runtime state for transaction-protocol admission.
///
/// The state remains separate from the persisted server configuration so KV
/// request handling can read it without taking the config tracker's lock.
#[derive(Clone, Debug)]
pub struct TxnProtocolAdmissionConfig {
    enabled: Arc<AtomicBool>,
}

impl TxnProtocolAdmissionConfig {
    /// Creates runtime state initialized from the persisted configuration.
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled: Arc::new(AtomicBool::new(enabled)),
        }
    }

    /// Returns whether incompatible transaction-protocol declarations are
    /// rejected.
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Updates the admission policy after an online configuration change.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }
}

/// RPC processing settings.
///
/// A dedicated group so future RPC-processing knobs can be added here.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RpcWorkerConfig {
    /// Enables offloading request decoding from the gRPC completion queue to
    /// the unified read pool.
    pub request_enabled: bool,
    /// Enables offloading response encoding from the gRPC completion queue to
    /// the unified read pool.
    pub response_enabled: bool,
}

/// Runtime switches for offloading RPC stream processing.
///
/// Each stream direction is switched independently and is read when the task
/// is spawned, so an online update applies to streams created afterwards.
#[derive(Clone, Debug, Default)]
pub struct RpcWorkerSwitches {
    request_enabled: Arc<AtomicBool>,
    response_enabled: Arc<AtomicBool>,
}

impl RpcWorkerSwitches {
    /// Creates switches initialized from the static configuration.
    pub fn new(config: &RpcWorkerConfig) -> Self {
        Self {
            request_enabled: Arc::new(AtomicBool::new(config.request_enabled)),
            response_enabled: Arc::new(AtomicBool::new(config.response_enabled)),
        }
    }

    pub fn request_enabled(&self) -> bool {
        self.request_enabled.load(Ordering::Relaxed)
    }

    pub fn response_enabled(&self) -> bool {
        self.response_enabled.load(Ordering::Relaxed)
    }

    pub fn set_request_enabled(&self, enabled: bool) {
        self.request_enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn set_response_enabled(&self, enabled: bool) {
        self.response_enabled.store(enabled, Ordering::Relaxed);
    }

    /// Returns whether the given stream direction should run on the unified
    /// read pool.
    pub fn enabled_for(&self, task_type: RpcTaskType) -> bool {
        match task_type {
            RpcTaskType::StreamRecv => self.request_enabled(),
            RpcTaskType::StreamSend => self.response_enabled(),
        }
    }
}

/// OnlineConfig for the `server` module.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    #[serde(skip)]
    #[online_config(skip)]
    pub cluster_id: u64,

    // Server listening address.
    #[online_config(skip)]
    pub addr: String,

    // Server advertise listening address for outer communication.
    // If not set, we will use listening address instead.
    #[online_config(skip)]
    pub advertise_addr: String,

    // These are related to TiKV status.
    #[online_config(skip)]
    pub status_addr: String,

    // Status server's advertise listening address for outer communication.
    // If not set, the status server's listening address will be used.
    #[online_config(skip)]
    pub advertise_status_addr: String,

    #[online_config(skip)]
    pub status_thread_pool_size: usize,

    /// Maximum number of concurrent `/dfs/<file_id>` read responses.
    pub dfs_file_read_concurrency: usize,

    pub max_grpc_send_msg_len: i32,

    // When merge raft messages into a batch message, leave a buffer.
    #[online_config(skip)]
    pub raft_client_grpc_send_msg_buffer: usize,
    #[online_config(skip)]
    pub raft_client_queue_size: usize,
    // Test only
    #[doc(hidden)]
    #[serde(skip_serializing)]
    #[online_config(skip)]
    pub raft_client_max_backoff: ReadableDuration,
    // Test only
    #[doc(hidden)]
    #[serde(skip_serializing)]
    #[online_config(skip)]
    pub raft_client_initial_reconnect_backoff: ReadableDuration,

    pub raft_msg_max_batch_size: usize,

    // TODO: use CompressionAlgorithms instead once it supports traits like Clone etc.
    #[online_config(skip)]
    pub grpc_compression_type: GrpcCompressionType,
    /// CompressionAlgorithms for Raft messages (send/receive).
    #[online_config(skip)]
    pub raft_client_grpc_compression_type: GrpcCompressionType,
    #[online_config(skip)]
    pub grpc_gzip_compression_level: usize,
    #[online_config(skip)]
    pub grpc_min_message_size_to_compress: usize,
    #[online_config(skip)]
    pub grpc_concurrency: usize,
    #[online_config(skip)]
    pub grpc_concurrent_stream: i32,
    #[online_config(skip)]
    pub grpc_raft_conn_num: usize,
    pub grpc_memory_pool_quota: ReadableSize,
    #[online_config(skip)]
    pub grpc_stream_initial_window_size: ReadableSize,
    #[online_config(skip)]
    pub grpc_keepalive_time: ReadableDuration,
    #[online_config(skip)]
    pub grpc_keepalive_timeout: ReadableDuration,
    /// Close idle gRPC connections after this duration. 0 disables it.
    #[online_config(skip)]
    pub grpc_connection_idle_time: ReadableDuration,
    // When the coprocessor response reached this value, we update paging_size to return early.
    pub cop_max_resp_size: ReadableSize,
    // Deprecated for nextgen.
    #[online_config(skip)]
    /// How many snapshots can be sent concurrently.
    pub concurrent_send_snap_limit: usize,
    // Deprecated for nextgen.
    #[online_config(skip)]
    /// How many snapshots can be recv concurrently.
    pub concurrent_recv_snap_limit: usize,
    #[online_config(skip)]
    pub end_point_recursion_limit: u32,
    #[online_config(skip)]
    pub end_point_stream_channel_size: usize,
    #[online_config(skip)]
    pub end_point_batch_row_limit: usize,
    #[online_config(skip)]
    pub end_point_stream_batch_row_limit: usize,
    #[online_config(skip)]
    pub end_point_enable_batch_if_possible: bool,
    #[online_config(skip)]
    pub end_point_request_max_handle_duration: ReadableDuration,
    // Deprecated for next-gen
    pub snap_max_write_bytes_per_sec: ReadableSize,
    pub end_point_memory_quota: ReadableSize,
    // Deprecated for next-gen
    pub snap_max_total_size: ReadableSize,
    #[online_config(skip)]
    pub stats_concurrency: usize,
    #[online_config(skip)]
    pub heavy_load_threshold: usize,
    #[online_config(skip)]
    pub heavy_load_wait_duration: Option<ReadableDuration>,
    #[online_config(skip)]
    pub enable_request_batch: bool,
    /// Rejects transaction RPCs whose protocol declaration is incompatible.
    ///
    /// Disable only as an emergency escape hatch after confirming that the
    /// callers are safe to execute with this server's protocol semantics.
    pub enable_txn_protocol_admission: bool,
    #[online_config(skip)]
    pub enable_index_lookup_pushdown: bool,
    #[online_config(skip)]
    pub background_thread_count: usize,
    // If handle time is larger than the threshold, it will print slow log in end point.
    #[online_config(skip)]
    pub end_point_slow_log_threshold: ReadableDuration,
    /// Max connections per address for forwarding request.
    #[online_config(skip)]
    pub forward_max_connections_per_address: usize,

    #[doc(hidden)]
    #[online_config(skip)]
    /// When TiKV memory usage reaches `memory_usage_high_water` it will try to
    /// limit memory increasing. For server layer some messages will be rejected
    /// or dropped, if they utilize memory more than
    /// `reject_messages_on_memory_ratio` * total.
    ///
    /// Set it to 0 can disable message rejecting.
    // By default it's 0.2. So for different memory capacity, messages are rejected when:
    // * system=8G,  memory_usage_limit=6G,  reject_at=1.2G
    // * system=16G, memory_usage_limit=12G, reject_at=2.4G
    // * system=32G, memory_usage_limit=24G, reject_at=4.8G
    pub reject_messages_on_memory_ratio: f64,

    // whether to compact metrics or not.
    #[doc(hidden)]
    pub simplify_metrics: bool,

    #[online_config(skip)]
    pub push_metrics_addr: String,

    #[online_config(skip)]
    pub push_metrics_interval: ReadableDuration,

    #[doc(hidden)]
    #[online_config(skip)]
    /// Minimum interval to send health feedback information in each
    /// `BatchCommands` gRPC stream. 0 to disable sending health feedback.
    pub health_feedback_interval: ReadableDuration,

    // Server labels to specify some attributes about this server.
    #[online_config(skip)]
    pub labels: HashMap<String, String>,

    // deprecated. use readpool.coprocessor.xx_concurrency.
    #[doc(hidden)]
    #[serde(skip_serializing)]
    #[online_config(skip)]
    pub end_point_concurrency: Option<usize>,

    // deprecated. use readpool.coprocessor.stack_size.
    #[doc(hidden)]
    #[serde(skip_serializing)]
    #[online_config(skip)]
    pub end_point_stack_size: Option<ReadableSize>,

    // deprecated. use readpool.coprocessor.max_tasks_per_worker_xx.
    #[doc(hidden)]
    #[serde(skip_serializing)]
    #[online_config(skip)]
    pub end_point_max_tasks: Option<usize>,

    /// Kept last: submodule tables must follow all scalar fields so TOML
    /// serialization does not hit `ValueAfterTable`.
    #[online_config(submodule)]
    pub rpc_worker: RpcWorkerConfig,
}

impl Default for Config {
    fn default() -> Config {
        let cpu_num = SysQuota::cpu_cores_quota();
        let background_thread_count = if cpu_num > 16.0 { 3 } else { 2 };
        Config {
            cluster_id: DEFAULT_CLUSTER_ID,
            addr: DEFAULT_LISTENING_ADDR.to_owned(),
            labels: HashMap::default(),
            advertise_addr: DEFAULT_ADVERTISE_LISTENING_ADDR.to_owned(),
            status_addr: DEFAULT_STATUS_ADDR.to_owned(),
            advertise_status_addr: DEFAULT_ADVERTISE_LISTENING_ADDR.to_owned(),
            status_thread_pool_size: 2,
            dfs_file_read_concurrency: DEFAULT_DFS_FILE_READ_CONCURRENCY,
            max_grpc_send_msg_len: DEFAULT_MAX_GRPC_SEND_MSG_LEN,
            raft_client_grpc_send_msg_buffer: 512 * 1024,
            raft_client_queue_size: 16384,
            raft_client_max_backoff: ReadableDuration::secs(5),
            raft_client_initial_reconnect_backoff: ReadableDuration::secs(1),
            raft_msg_max_batch_size: 256,
            grpc_compression_type: GrpcCompressionType::None,
            raft_client_grpc_compression_type: GrpcCompressionType::None,
            grpc_gzip_compression_level: DEFAULT_GRPC_GZIP_COMPRESSION_LEVEL,
            grpc_min_message_size_to_compress: DEFAULT_GRPC_MIN_MESSAGE_SIZE_TO_COMPRESS,
            grpc_concurrency: *DEFAULT_GRPC_CONCURRENCY,
            grpc_concurrent_stream: DEFAULT_GRPC_CONCURRENT_STREAM,
            grpc_raft_conn_num: *DEFAULT_GRPC_RAFT_CONN_NUM,
            grpc_stream_initial_window_size: ReadableSize(DEFAULT_GRPC_STREAM_INITIAL_WINDOW_SIZE),
            grpc_memory_pool_quota: ReadableSize(DEFAULT_GRPC_MEMORY_POOL_QUOTA),
            // There will be a heartbeat every secs, it's weird a connection will be idle for more
            // than 10 senconds.
            grpc_keepalive_time: ReadableDuration::secs(10),
            grpc_keepalive_timeout: ReadableDuration::secs(3),
            grpc_connection_idle_time: ReadableDuration::secs(DEFAULT_GRPC_CONNECTION_IDLE_SECS),
            cop_max_resp_size: ReadableSize::mb(32),
            concurrent_send_snap_limit: 32,
            concurrent_recv_snap_limit: 32,
            end_point_concurrency: None, // deprecated
            end_point_max_tasks: None,   // deprecated
            end_point_stack_size: None,  // deprecated
            end_point_recursion_limit: 1000,
            end_point_stream_channel_size: 8,
            end_point_batch_row_limit: DEFAULT_ENDPOINT_BATCH_ROW_LIMIT,
            end_point_stream_batch_row_limit: DEFAULT_ENDPOINT_STREAM_BATCH_ROW_LIMIT,
            end_point_enable_batch_if_possible: true,
            end_point_request_max_handle_duration: ReadableDuration::secs(
                DEFAULT_ENDPOINT_REQUEST_MAX_HANDLE_SECS,
            ),
            snap_max_write_bytes_per_sec: ReadableSize(DEFAULT_SNAP_MAX_BYTES_PER_SEC),
            end_point_memory_quota: *DEFAULT_ENDPOINT_MEMORY_QUOTA,
            snap_max_total_size: ReadableSize(0),
            stats_concurrency: 1,
            // 75 means a gRPC thread is under heavy load if its total CPU usage
            // is greater than 75%.
            heavy_load_threshold: 75,
            heavy_load_wait_duration: None,
            enable_request_batch: true,
            enable_txn_protocol_admission: true,
            rpc_worker: RpcWorkerConfig::default(),
            enable_index_lookup_pushdown: false,
            reject_messages_on_memory_ratio: 0.2,
            background_thread_count,
            end_point_slow_log_threshold: ReadableDuration::secs(1),
            // Go tikv client uses 4 as well.
            forward_max_connections_per_address: 4,
            simplify_metrics: false,
            push_metrics_addr: "".to_owned(),
            push_metrics_interval: ReadableDuration::secs(30),
            health_feedback_interval: ReadableDuration::secs(1),
        }
    }
}

impl Config {
    #[inline]
    pub fn heavy_load_wait_duration(&self) -> Duration {
        self.heavy_load_wait_duration
            .unwrap_or_else(|| ReadableDuration::micros(50))
            .0
    }

    /// Validates and normalizes the configuration without publishing metrics.
    pub fn validate(&mut self) -> Result<()> {
        box_try!(config::check_addr(&self.addr));
        if !self.advertise_addr.is_empty() {
            box_try!(config::check_addr(&self.advertise_addr));
        } else {
            info!(
                "no advertise-addr is specified, falling back to default addr";
                "addr" => %self.addr
            );
            self.advertise_addr = self.addr.clone();
        }
        if box_try!(config::check_addr(&self.advertise_addr)) {
            return Err(box_err!(
                "invalid advertise-addr: {:?}",
                self.advertise_addr
            ));
        }
        if self.status_addr.is_empty() && !self.advertise_status_addr.is_empty() {
            return Err(box_err!("status-addr can not be empty"));
        }
        if !self.status_addr.is_empty() {
            let status_addr_unspecified = box_try!(config::check_addr(&self.status_addr));
            if !self.advertise_status_addr.is_empty() {
                if box_try!(config::check_addr(&self.advertise_status_addr)) {
                    return Err(box_err!(
                        "invalid advertise-status-addr: {:?}",
                        self.advertise_status_addr
                    ));
                }
            } else if !status_addr_unspecified {
                info!(
                    "no advertise-status-addr is specified, falling back to status-addr";
                    "status-addr" => %self.status_addr
                );
                self.advertise_status_addr = self.status_addr.clone();
            } else {
                info!(
                    "no advertise-status-addr is specified, and we can't falling back to \
                    status-addr because it is invalid as advertise-status-addr";
                    "status-addr" => %self.status_addr
                );
            }
        }
        if self.advertise_status_addr == self.advertise_addr {
            return Err(box_err!(
                "advertise-status-addr has already been used: {:?}",
                self.advertise_addr
            ));
        }
        let non_zero_entries = vec![
            (
                "concurrent-send-snap-limit",
                self.concurrent_send_snap_limit,
            ),
            (
                "concurrent-recv-snap-limit",
                self.concurrent_recv_snap_limit,
            ),
            (
                "grpc-memory-pool-quota",
                self.grpc_memory_pool_quota.0 as usize,
            ),
            ("dfs-file-read-concurrency", self.dfs_file_read_concurrency),
        ];
        for (label, value) in non_zero_entries {
            if value == 0 {
                return Err(box_err!("server.{} should not be 0.", label));
            }
        }

        if self.end_point_recursion_limit < 100 {
            return Err(box_err!("server.end-point-recursion-limit is too small"));
        }

        if self.end_point_request_max_handle_duration.as_secs()
            < DEFAULT_ENDPOINT_REQUEST_MAX_HANDLE_SECS
        {
            return Err(box_err!(
                "server.end-point-request-max-handle-secs is too small."
            ));
        }

        if self.end_point_memory_quota == *DEFAULT_ENDPOINT_MEMORY_QUOTA {
            info!("using default coprocessor quota";
                "quota" => ?*DEFAULT_ENDPOINT_MEMORY_QUOTA);
        }

        if self.max_grpc_send_msg_len <= 0 {
            return Err(box_err!(
                "server.max-grpc-send-msg-len must be bigger than 0."
            ));
        }

        if self.grpc_stream_initial_window_size.0 > i32::MAX as u64 {
            return Err(box_err!(
                "server.grpc-stream-initial-window-size is too large."
            ));
        }

        for (k, v) in &self.labels {
            validate_label_key(k)?;
            validate_label_value(v)?;
        }

        if self.forward_max_connections_per_address == 0 {
            return Err(box_err!(
                "server.forward-max-connections-per-address can't be 0."
            ));
        }

        if self.reject_messages_on_memory_ratio < 0.0 {
            return Err(box_err!(
                "server.reject_messages_on_memory_ratio must be greater than 0"
            ));
        }

        if self.heavy_load_threshold > 100 {
            // The configuration has been changed to describe CPU usage of a single thread
            // instead of all threads. So migrate from the old style.
            self.heavy_load_threshold = 75;
        }

        Ok(())
    }

    /// Publishes compression metrics from the active configuration, never a
    /// candidate or historical configuration.
    pub fn record_compression_metrics(&self) {
        GRPC_COMPRESSION_TYPE_FOR_MSG.set(self.grpc_compression_type as i64);
        GRPC_COMPRESSION_TYPE_FOR_RAFT.set(self.raft_client_grpc_compression_type as i64);
    }

    /// Gets configured grpc compression algorithm.
    pub fn grpc_compression_algorithm(&self, for_raft_msg: bool) -> CompressionAlgorithms {
        let compression_type = if for_raft_msg {
            self.raft_client_grpc_compression_type
        } else {
            self.grpc_compression_type
        };
        match compression_type {
            GrpcCompressionType::None => CompressionAlgorithms::GRPC_COMPRESS_NONE,
            GrpcCompressionType::Deflate => CompressionAlgorithms::GRPC_COMPRESS_DEFLATE,
            GrpcCompressionType::Gzip => CompressionAlgorithms::GRPC_COMPRESS_GZIP,
        }
    }
}

pub struct ServerConfigManager {
    config: Arc<VersionTrack<Config>>,
    grpc_mem_quota: ResourceQuota,
    txn_protocol_admission: TxnProtocolAdmissionConfig,
    rpc_worker_switches: RpcWorkerSwitches,
    // for handling `cop_max_resp_size` and `end_point_memory_quota`
    copr_config_manager: Box<dyn ConfigManager>,
}

unsafe impl Send for ServerConfigManager {}
unsafe impl Sync for ServerConfigManager {}

impl ServerConfigManager {
    pub fn new(
        config: Arc<VersionTrack<Config>>,
        grpc_mem_quota: ResourceQuota,
        txn_protocol_admission: TxnProtocolAdmissionConfig,
        rpc_worker_switches: RpcWorkerSwitches,
        copr_config_manager: Box<dyn ConfigManager>,
    ) -> ServerConfigManager {
        ServerConfigManager {
            config,
            grpc_mem_quota,
            txn_protocol_admission,
            rpc_worker_switches,
            copr_config_manager,
        }
    }
}

impl ConfigManager for ServerConfigManager {
    fn precheck_reload(&self, change: &ConfigChange) -> online_config::Result<ConfigChange> {
        let mut unsupported = online_config::unsupported_reload_changes(
            change,
            &[
                "grpc_memory_pool_quota",
                "enable_txn_protocol_admission",
                "rpc_worker.request_enabled",
                "rpc_worker.response_enabled",
                "cop_max_resp_size",
            ],
        );
        if let Some(size) = change.get("cop_max_resp_size") {
            unsupported.extend(
                self.copr_config_manager
                    .precheck_reload(&ConfigChange::from([(
                        "cop_max_resp_size".to_owned(),
                        size.clone(),
                    )]))?,
            );
        }
        Ok(unsupported)
    }

    fn dispatch(&mut self, c: ConfigChange) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let change = c.clone();
        self.config.update(move |cfg| cfg.update(change))?;
        if let Some(value) = c.get("grpc_memory_pool_quota") {
            let mem_quota: ReadableSize = value.clone().into();
            // the resize is done inplace indeed, but grpc-rs's api need self, so we just
            // clone it here, but this no extra side effect here.
            self.grpc_mem_quota
                .clone()
                .resize_memory(mem_quota.0 as usize);
        }
        if let Some(online_config::ConfigValue::Bool(enabled)) =
            c.get("enable_txn_protocol_admission")
        {
            self.txn_protocol_admission.set_enabled(*enabled);
        }
        if let Some(online_config::ConfigValue::Module(rpc)) = c.get("rpc_worker") {
            if let Some(online_config::ConfigValue::Bool(enabled)) = rpc.get("request_enabled") {
                self.rpc_worker_switches.set_request_enabled(*enabled);
            }
            if let Some(online_config::ConfigValue::Bool(enabled)) = rpc.get("response_enabled") {
                self.rpc_worker_switches.set_response_enabled(*enabled);
            }
        }

        // Dispatch coprocessor config. Propagate errors so a failed online
        // update surfaces to the operator instead of being silently logged
        // while the outer dispatch reports success.
        self.copr_config_manager.dispatch(c.clone())?;

        info!("server configuration changed"; "change" => ?c);
        Ok(())
    }
}

lazy_static! {
    static ref LABEL_KEY_FORMAT: Regex =
        Regex::new("^[$]?[A-Za-z0-9]([-A-Za-z0-9_./]*[A-Za-z0-9])?$").unwrap();
    static ref LABEL_VALUE_FORMAT: Regex = Regex::new("^[-A-Za-z0-9_./]*$").unwrap();
}

fn validate_label_key(s: &str) -> Result<()> {
    if LABEL_KEY_FORMAT.is_match(s) {
        Ok(())
    } else {
        Err(box_err!(
            "store label key: {:?} not match {}",
            s,
            *LABEL_KEY_FORMAT
        ))
    }
}

fn validate_label_value(s: &str) -> Result<()> {
    if LABEL_VALUE_FORMAT.is_match(s) {
        Ok(())
    } else {
        Err(box_err!(
            "store label value: {:?} not match {}",
            s,
            *LABEL_VALUE_FORMAT
        ))
    }
}

#[cfg(test)]
mod tests {
    use tikv_util::config::ReadableDuration;

    use super::*;

    #[test]
    fn test_config_validate_does_not_record_addr_probe_failures() {
        use crate::server::metrics::ADVERTISE_ADDR_PROBE_FAILURE_COUNTER;

        let labels = [["store", "unresolved"], ["status", "unresolved"]];
        let before = labels.map(|labels| {
            ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                .with_label_values(&labels)
                .get()
        });

        let mut cfg = Config::default();
        cfg.advertise_addr = "store.invalid:20160".to_owned();
        cfg.advertise_status_addr = "status.invalid:20180".to_owned();
        cfg.validate().unwrap();

        for (labels, before) in labels.iter().zip(before) {
            assert_eq!(
                ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                    .with_label_values(labels)
                    .get(),
                before
            );
        }
    }

    #[test]
    fn test_config_validate() {
        let mut cfg = Config::default();
        assert!(cfg.advertise_addr.is_empty());
        assert!(cfg.advertise_status_addr.is_empty());
        cfg.validate().unwrap();
        assert_eq!(cfg.addr, cfg.advertise_addr);
        assert_eq!(cfg.status_addr, cfg.advertise_status_addr);
        let base_num = calculate_cpu_quota_base_num(SysQuota::cpu_cores_quota()).clamp(1, 4);
        assert_eq!(cfg.grpc_raft_conn_num, base_num);
        assert_eq!(cfg.grpc_concurrency, base_num * 3 + 2);

        let mut invalid_cfg = cfg.clone();
        invalid_cfg.concurrent_send_snap_limit = 0;
        invalid_cfg.validate().unwrap_err();

        let mut invalid_cfg = cfg.clone();
        invalid_cfg.concurrent_recv_snap_limit = 0;
        invalid_cfg.validate().unwrap_err();

        let mut invalid_cfg = cfg.clone();
        invalid_cfg.end_point_recursion_limit = 0;
        invalid_cfg.validate().unwrap_err();

        let mut invalid_cfg = cfg.clone();
        invalid_cfg.grpc_memory_pool_quota = ReadableSize::mb(0);
        invalid_cfg.validate().unwrap_err();

        let mut invalid_cfg = cfg.clone();
        invalid_cfg.end_point_request_max_handle_duration = ReadableDuration::secs(0);
        invalid_cfg.validate().unwrap_err();

        invalid_cfg = Config::default();
        invalid_cfg.addr = "0.0.0.0:1000".to_owned();
        invalid_cfg.validate().unwrap_err();
        invalid_cfg.advertise_addr = "127.0.0.1:1000".to_owned();
        invalid_cfg.validate().unwrap();

        invalid_cfg = Config::default();
        invalid_cfg.status_addr = "0.0.0.0:1000".to_owned();
        for _ in 0..10 {
            invalid_cfg.validate().unwrap();
        }
        assert!(invalid_cfg.advertise_status_addr.is_empty());
        invalid_cfg.advertise_status_addr = "0.0.0.0:1000".to_owned();
        invalid_cfg.validate().unwrap_err();

        invalid_cfg = Config::default();
        invalid_cfg.advertise_addr = "127.0.0.1:1000".to_owned();
        invalid_cfg.advertise_status_addr = "127.0.0.1:1000".to_owned();
        invalid_cfg.validate().unwrap_err();

        invalid_cfg = Config::default();
        invalid_cfg.max_grpc_send_msg_len = 0;
        invalid_cfg.validate().unwrap_err();

        invalid_cfg = Config::default();
        invalid_cfg.grpc_stream_initial_window_size = ReadableSize(i32::MAX as u64 + 1);
        invalid_cfg.validate().unwrap_err();

        cfg.labels.insert("k1".to_owned(), "v1".to_owned());
        cfg.validate().unwrap();
        cfg.labels.insert("k2".to_owned(), "v2?".to_owned());
        cfg.validate().unwrap_err();

        assert_eq!(
            cfg.grpc_compression_algorithm(true),
            CompressionAlgorithms::GRPC_COMPRESS_NONE
        );
        cfg.raft_client_grpc_compression_type = GrpcCompressionType::Gzip;
        assert_eq!(
            cfg.grpc_compression_algorithm(true),
            CompressionAlgorithms::GRPC_COMPRESS_GZIP
        );
    }

    #[test]
    fn test_reserved_cpu_does_not_lower_grpc_defaults() {
        assert_eq!(calculate_cpu_quota_base_num(7.0), 1);
        assert_eq!(calculate_cpu_quota_base_num(15.0), 2);
        assert_eq!(calculate_cpu_quota_base_num(31.0), 4);
        assert_eq!(calculate_cpu_quota_base_num(8.1), 1);
    }

    #[test]
    fn test_store_labels() {
        let cases = vec![
            ("", false, true),
            ("123*", false, false),
            (".123", false, true),
            ("💖", false, false),
            ("a", true, true),
            ("0", true, true),
            ("a.1-2", true, true),
            ("Cab", true, true),
            ("abC", true, true),
            ("b_1.2", true, true),
            ("cab-012", true, true),
            ("3ac.8b2", true, true),
            ("/abc", false, true),
            ("abc/", false, true),
            ("abc/def", true, true),
            ("-abc", false, true),
            ("abc-", false, true),
            ("abc$def", false, false),
            ("$abc", true, false),
            ("$a.b-c/d_e", true, false),
            (".-_/", false, true),
        ];

        for (text, can_be_key, can_be_value) in cases {
            assert_eq!(validate_label_key(text).is_ok(), can_be_key);
            assert_eq!(validate_label_value(text).is_ok(), can_be_value);
        }
    }

    #[test]
    fn test_rpc_worker_switches_control_directions_independently() {
        let switches = RpcWorkerSwitches::new(&RpcWorkerConfig::default());
        assert!(!switches.enabled_for(RpcTaskType::StreamRecv));
        assert!(!switches.enabled_for(RpcTaskType::StreamSend));

        switches.set_request_enabled(true);
        assert!(switches.enabled_for(RpcTaskType::StreamRecv));
        assert!(!switches.enabled_for(RpcTaskType::StreamSend));

        switches.set_response_enabled(true);
        assert!(switches.enabled_for(RpcTaskType::StreamRecv));
        assert!(switches.enabled_for(RpcTaskType::StreamSend));

        switches.set_request_enabled(false);
        assert!(!switches.enabled_for(RpcTaskType::StreamRecv));
        assert!(switches.enabled_for(RpcTaskType::StreamSend));

        let config = RpcWorkerConfig {
            request_enabled: true,
            response_enabled: false,
        };
        let switches = RpcWorkerSwitches::new(&config);
        assert!(switches.enabled_for(RpcTaskType::StreamRecv));
        assert!(!switches.enabled_for(RpcTaskType::StreamSend));
    }
}
