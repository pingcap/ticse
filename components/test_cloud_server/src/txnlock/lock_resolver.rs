// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    sync::Mutex,
    time::Duration,
};

use kvproto::kvrpcpb;
use rfstore::store::RegionIdVer;
use tikv::storage::mvcc::TimeStamp;
use tikv_util::{box_err, error, info, time::Instant};

use crate::{
    client::{ClusterClient, Error, Result},
    txnlock::lock::Lock,
};

#[derive(Debug, Clone, Default)]
pub struct TxnStatus {
    pub ttl: u64,
    pub commit_ts: u64,
    pub action: kvrpcpb::Action,
    pub primary_lock: Option<kvrpcpb::LockInfo>,
}

impl TxnStatus {
    pub fn is_committed(&self) -> bool {
        self.ttl == 0 && self.commit_ts > 0
    }

    /// `is_cacheable` checks whether the transaction status is certain. True
    /// will be returned if its status is certain:
    ///
    /// If transaction is already committed, the result could be cached.
    /// Otherwise:
    ///   If l.LockType is pessimistic lock type:
    ///   - if its primary lock is pessimistic too, the check txn status result
    ///     should not be cached.
    ///   - if its primary lock is prewrite lock type, the check txn status
    ///     could be cached.
    ///   If l.lockType is prewrite lock type:
    ///   - always cache the check txn status result.
    ///
    /// For prewrite locks, their primary keys should ALWAYS be the correct one
    /// and will NOT change.
    pub fn is_cacheable(&self) -> bool {
        if self.is_committed() {
            return true;
        }
        self.ttl == 0
            && matches!(
                self.action,
                kvrpcpb::Action::NoAction
                    | kvrpcpb::Action::LockNotExistRollback
                    | kvrpcpb::Action::TtlExpireRollback
            )
    }
}

pub struct ResolveLocksOptions {
    pub caller_start_ts: u64,
    pub locks: Vec<Lock>,
}

#[derive(Default)]
pub struct ResolveLockResult {
    pub ttl: u64,
}

impl ResolveLockResult {
    pub fn update(&mut self, mut lock_expire: i64) {
        if lock_expire < 0 {
            lock_expire = 0;
        }
        if (lock_expire as u64) < self.ttl {
            self.ttl = lock_expire as u64;
        }
    }
}

pub struct LockResolver {
    cluster_client: ClusterClient,
    resolved: Mutex<HashMap<u64 /* txn_id */, TxnStatus>>,
}

type CleanTxnsMap = HashMap<u64 /* txn_id */, HashSet<RegionIdVer>>;

impl LockResolver {
    pub fn new(cluster_client: ClusterClient) -> Self {
        Self {
            cluster_client,
            resolved: Default::default(),
        }
    }

    pub fn resolve_locks(&mut self, opts: ResolveLocksOptions) -> Result<ResolveLockResult> {
        let mut res = ResolveLockResult::default();

        // TxnID -> []Region, record resolved Regions.
        // TODO: Maybe put it in LockResolver and share by all txns.
        let mut clean_txns: CleanTxnsMap = CleanTxnsMap::new();
        // TODO: optimize for read.
        for lock in opts.locks {
            let status =
                self.resolve_single_lock(&lock, opts.caller_start_ts, false, &mut clean_txns)?;
            if status.ttl != 0 {
                let expire_ttl = self.lock_until_expired(lock.txn_id, status.ttl);
                res.update(expire_ttl);
            }
        }

        Ok(res)
    }

    fn resolve_single_lock(
        &mut self,
        lock: &Lock,
        caller_start_ts: u64,
        force_sync_commit: bool,
        clean_txns: &mut CleanTxnsMap,
    ) -> Result<TxnStatus> {
        let status = self.get_txn_status_from_lock(lock, caller_start_ts, force_sync_commit)?;
        if status.ttl != 0 {
            return Ok(status);
        }

        // If the lock is committed or rollbacked, resolve lock.
        let clean_regions = clean_txns.entry(lock.txn_id).or_default();
        if status.primary_lock.is_some()
            && status.primary_lock.as_ref().unwrap().use_async_commit
            && !force_sync_commit
        {
            // resolveAsyncCommitLock will resolve all locks of the transaction, so we
            // needn't resolve it again if it has been resolved once.
            if !clean_regions.is_empty() {
                return Ok(status);
            }
            // TODO: resolve_async_commit_lock
            panic!("resolve_async_commit_lock not implemented");
        }
        if lock.lock_type == kvrpcpb::Op::PessimisticLock {
            // The primary lock has been resolved by getTxnStatusFromLock.
            if lock.key != lock.primary {
                let for_update_ts = if lock.lock_for_update_ts == 0 {
                    u64::MAX
                } else {
                    lock.lock_for_update_ts
                };
                self.cluster_client.kv_resolve_pessimistic_lock(
                    lock.txn_id,
                    for_update_ts,
                    lock.key.clone(),
                )?;
            }
            Ok(status)
        } else {
            // TODO: async resolve for read
            let commit_version = status.is_committed().then_some(status.commit_ts);
            self.cluster_client.kv_resolve_lock(
                lock.txn_id,
                commit_version,
                lock.key.clone(),
                clean_regions,
            )?;
            Ok(status)
        }
    }

    fn get_txn_status_from_lock(
        &mut self,
        lock: &Lock,
        caller_start_ts: u64,
        force_sync_commit: bool,
    ) -> Result<TxnStatus> {
        let current_ts = if lock.ttl == 0 {
            // NOTE: l.TTL = 0 is a special protocol!!!
            // When the pessimistic txn prewrite meets locks of a txn, it should resolve the
            // lock **unconditionally**. In this case, TiKV use lock TTL = 0 to
            // notify TiDB, and TiDB should resolve the lock! Set currentTS to
            // max uint64 to make the lock expired.
            u64::MAX
        } else {
            self.cluster_client.get_ts().into_inner()
        };

        let mut rollback_if_not_exist = false;
        let start = Instant::now();
        let timeout = Duration::from_secs(5);
        let mut last_err = None;
        while start.saturating_elapsed() < timeout {
            match self.get_txn_status(
                lock.txn_id,
                &lock.primary,
                caller_start_ts,
                current_ts,
                rollback_if_not_exist,
                force_sync_commit,
                Some(lock),
            ) {
                Ok(status) => return Ok(status),
                Err(err @ Error::TxnNotFound(_)) => {
                    last_err = Some(err);
                    if self.lock_is_expired(lock.txn_id, lock.ttl) {
                        // For pessimistic lock resolving, if the primary lock does not exist and
                        // rollbackIfNotExist is true, the Action_LockNotExistDoNothing will be
                        // returned as the status.
                        rollback_if_not_exist = true;
                        continue;
                    } else {
                        // For the Rollback statement from user, the pessimistic locks will be
                        // rollbacked and the primary key in store has no related information. There
                        // are possibilities that some other transactions do checkTxnStatus on these
                        // locks and they will be blocked ttl time, so let the transaction retries
                        // to do pessimistic lock if txn not found and the lock does not expire yet.
                        if lock.lock_type == kvrpcpb::Op::PessimisticLock {
                            return Ok(TxnStatus {
                                ttl: lock.ttl,
                                ..Default::default()
                            });
                        }
                    }
                }
                Err(err) => return Err(err),
            }
        }
        panic!(
            "{} get_txn_status_from_lock failed, lock {:?}, error {:?}",
            lock.txn_id,
            lock,
            last_err.unwrap()
        );
    }

    /// `get_txn_status` sends the CheckTxnStatus request to the TiKV server.
    /// When rollbackIfNotExist is false, the caller should be careful with the
    /// txnNotFoundErr error.
    fn get_txn_status(
        &mut self,
        txn_id: u64,
        primary: &[u8],
        caller_start_ts: u64,
        current_ts: u64,
        rollback_if_not_exist: bool,
        force_sync_commit: bool,
        lock_info: Option<&Lock>,
    ) -> Result<TxnStatus> {
        if let Some(txn_status) = self.resolved.lock().unwrap().get(&txn_id) {
            return Ok(txn_status.clone());
        }

        // CheckTxnStatus may meet the following cases:
        // 1. LOCK
        // 1.1 Lock expired -- orphan lock, fail to update TTL, crash recovery etc.
        // 1.2 Lock TTL -- active transaction holding the lock.
        // 2. NO LOCK
        // 2.1 Txn Committed
        // 2.2 Txn Rollbacked -- rollback itself, rollback by others, GC tomb etc.
        // 2.3 No lock -- pessimistic lock rollback, concurrence prewrite.

        let resolving_pessimistic_lock =
            lock_info.map_or(false, |l| l.lock_type == kvrpcpb::Op::PessimisticLock);
        let mut resp = self.cluster_client.kv_check_txn_status(
            txn_id,
            primary,
            caller_start_ts,
            current_ts,
            rollback_if_not_exist,
            force_sync_commit,
            resolving_pessimistic_lock,
        )?;
        if resp.has_error() {
            let mut key_err = resp.take_error();
            if key_err.has_txn_not_found() {
                return Err(Error::TxnNotFound(key_err.take_txn_not_found()));
            }

            // TODO: Handle primary mismatch error.
            // Current version of kvproto don't have this kind of error.

            let err_msg = format!("txn {} get_txn_status error: {:?}", txn_id, key_err);
            error!("{}", err_msg);
            return Err(box_err!("{}", err_msg));
        }

        let mut status = TxnStatus {
            action: resp.action,
            primary_lock: resp.has_lock_info().then_some(resp.take_lock_info()),
            ..Default::default()
        };
        if status.primary_lock.is_some()
            && status.primary_lock.as_ref().unwrap().use_async_commit
            && !force_sync_commit
        {
            if !self.lock_is_expired(txn_id, resp.lock_ttl) {
                status.ttl = resp.lock_ttl
            }
        } else if resp.lock_ttl != 0 {
            status.ttl = resp.lock_ttl
        } else {
            status.commit_ts = resp.commit_version;
            if status.is_cacheable() {
                self.resolved.lock().unwrap().insert(txn_id, status.clone());
            }
        }
        info!("txn {} txn_status: {:?}", txn_id, status);
        Ok(status)
    }

    fn lock_is_expired(&self, lock_ts: u64, ttl: u64) -> bool {
        let last_ts = self.cluster_client.get_ts();
        let lock_ts = TimeStamp::from(lock_ts);
        last_ts.physical() >= lock_ts.physical() + ttl
    }

    // Seconds until lock expired.
    // <= 0 when lock has expired.
    fn lock_until_expired(&self, lock_ts: u64, ttl: u64) -> i64 {
        let last_ts = self.cluster_client.get_ts();
        let lock_ts = TimeStamp::from(lock_ts);
        lock_ts.physical() as i64 + ttl as i64 - last_ts.physical() as i64
    }
}
