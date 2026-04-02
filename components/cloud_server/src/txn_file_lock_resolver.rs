// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb;
use rfstore::store::{
    ResolveTxnFileLocksTask, TxnFileLockResolveScheduler,
    metrics::{
        TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL, TXN_FILE_ACTIVE_RESOLVE_TASK_DURATION_HISTOGRAM,
    },
};
use security::SecurityConfig;
use tikv_client::{
    Config as TxnClientConfig, Timestamp as TxnTimestamp, TimestampExt as _, TransactionClient,
    backoff::OPTIMISTIC_BACKOFF, transaction::ProtoLockInfo,
};
use tikv_util::{box_try, error, info, time::Instant, warn, worker::Runnable};
use tokio::runtime::{Builder, Runtime};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024; // 128MB

struct FinishInFlightRegion {
    scheduler: TxnFileLockResolveScheduler,
    region_id: u64,
}

impl Drop for FinishInFlightRegion {
    fn drop(&mut self) {
        self.scheduler.finish(self.region_id);
    }
}

/// Background runner that reuses the normal online resolve-lock path.
pub(crate) struct TxnFileLockResolverRunner {
    runtime: Option<Runtime>,
    scheduler: TxnFileLockResolveScheduler,
    pd_endpoints: Vec<String>,
    client_config: TxnClientConfig,
    txn_client: Option<TransactionClient>,
}

impl TxnFileLockResolverRunner {
    pub(crate) fn new(
        pd_endpoints: Vec<String>,
        security_config: SecurityConfig,
        scheduler: TxnFileLockResolveScheduler,
    ) -> Result<Self> {
        let mut client_config = TxnClientConfig::default()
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

        Ok(Self {
            runtime: None,
            scheduler,
            pd_endpoints,
            client_config,
            txn_client: None,
        })
    }

    fn ensure_txn_client(&mut self) -> Result<()> {
        if self.runtime.is_none() {
            self.runtime = Some(box_try!(Builder::new_current_thread().enable_all().build()));
        }
        if self.txn_client.is_none() {
            let runtime = self.runtime.as_ref().unwrap();
            let txn_client = box_try!(runtime.block_on(
                TransactionClient::new_with_config_api_v2_no_prefix(
                    self.pd_endpoints.clone(),
                    self.client_config.clone(),
                )
            ));
            self.txn_client = Some(txn_client);
        }
        Ok(())
    }

    fn resolve_task(&mut self, task: ResolveTxnFileLocksTask) -> Result<usize> {
        let total_locks = task.locks.len();
        if total_locks == 0 {
            return Ok(0);
        }
        self.ensure_txn_client()?;

        let client_locks = task
            .locks
            .into_iter()
            .map(convert_lock_info)
            .collect::<Vec<_>>();

        // Use a zero start_ts to avoid pushing min_commit_ts, matching the
        // server-side resolve-lock flow used elsewhere in the repo.
        let runtime = self.runtime.as_ref().unwrap();
        let txn_client = self.txn_client.as_ref().unwrap();
        let live_locks = box_try!(runtime.block_on(txn_client.resolve_locks(
            client_locks,
            TxnTimestamp::from_version(0),
            OPTIMISTIC_BACKOFF,
        )));

        let live_locks = live_locks.len();
        let resolved_locks = total_locks.saturating_sub(live_locks);
        TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
            .with_label_values(&["resolved"])
            .inc_by(resolved_locks as u64);
        TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
            .with_label_values(&["live"])
            .inc_by(live_locks as u64);
        Ok(live_locks)
    }
}

impl Runnable for TxnFileLockResolverRunner {
    type Task = ResolveTxnFileLocksTask;

    fn run(&mut self, task: Self::Task) {
        let start = Instant::now_coarse();
        let tag = format!("[region {}]", task.region_id);
        let source = task.source;
        let total_locks = task.locks.len();
        let min_age_ms = task
            .locks
            .iter()
            .map(|lock| lock.get_duration_to_last_update_ms())
            .min()
            .unwrap_or(0);
        let max_age_ms = task
            .locks
            .iter()
            .map(|lock| lock.get_duration_to_last_update_ms())
            .max()
            .unwrap_or(0);
        let guard = FinishInFlightRegion {
            scheduler: self.scheduler.clone(),
            region_id: task.region_id,
        };

        match self.resolve_task(task) {
            Ok(live_locks) => {
                let resolved_locks = total_locks.saturating_sub(live_locks);
                if live_locks > 0 {
                    warn!("{} active resolve txn file locks completed with live locks", tag;
                        "source" => source.as_str(),
                        "total_locks" => total_locks,
                        "resolved_locks" => resolved_locks,
                        "live_locks" => live_locks,
                        "min_age_ms" => min_age_ms,
                        "max_age_ms" => max_age_ms,
                    );
                } else {
                    info!("{} active resolve txn file locks completed", tag;
                        "source" => source.as_str(),
                        "total_locks" => total_locks,
                        "resolved_locks" => resolved_locks,
                        "live_locks" => live_locks,
                        "min_age_ms" => min_age_ms,
                        "max_age_ms" => max_age_ms,
                    );
                }
            }
            Err(err) => {
                TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
                    .with_label_values(&["error"])
                    .inc_by(total_locks as u64);
                error!("{} active resolve txn file locks failed", tag;
                    "source" => source.as_str(),
                    "total_locks" => total_locks,
                    "min_age_ms" => min_age_ms,
                    "max_age_ms" => max_age_ms,
                    "err" => ?err,
                );
            }
        }

        TXN_FILE_ACTIVE_RESOLVE_TASK_DURATION_HISTOGRAM
            .observe(start.saturating_elapsed().as_secs_f64());
        drop(guard);
    }
}

fn convert_lock_info(mut lock: kvrpcpb::LockInfo) -> ProtoLockInfo {
    ProtoLockInfo {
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
