// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! The concurrency manager is responsible for concurrency control of
//! transactions.
//!
//! The concurrency manager contains a lock table in memory. Lock information
//! can be stored in it and reading requests can check if these locks block
//! the read.
//!
//! In order to mutate the lock of a key stored in the lock table, it needs
//! to be locked first using `lock_key` or `lock_keys`.

use fail::fail_point;

mod key_handle;
mod lock_table;

use std::{
    convert::TryFrom,
    error::Error,
    fmt,
    fmt::Display,
    future::Future,
    mem::MaybeUninit,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use crossbeam::atomic::AtomicCell;
use lazy_static::lazy_static;
use mockall::automock;
use parking_lot::{Mutex, RwLock};
use pd_client::{PdClient, PdFuture};
use prometheus::{IntGauge, register_int_gauge};
use thiserror::Error;
use tikv_util::{
    error, retry::sleep_async, stream::block_on_external_io, time::Instant, txn_debug, warn,
};
use txn_types::{Key, Lock, TimeStamp};

pub use self::{
    key_handle::{KeyHandle, KeyHandleGuard},
    lock_table::LockTable,
};

lazy_static! {
    static ref MAX_TS_LIMIT_GAUGE: IntGauge = register_int_gauge!(
        "tikv_concurrency_manager_max_ts_limit",
        "Current value of max_ts_limit"
    )
    .unwrap();
    static ref MAX_TS_GAUGE: IntGauge =
        register_int_gauge!("tikv_concurrency_manager_max_ts", "Current value of max_ts").unwrap();
}

const DEFAULT_LIMIT_VALID_DURATION: Duration = Duration::from_secs(45);

// It is suggested that limit_valid_duration = sync_interval *
// LIMIT_VALID_TIME_MULTIPLIER, to balance between
// 1. tolerate temporary issues in updating the limit.
// 2. avoid long-term blocking of max_ts update caused by network partition
//    between TiKV and PD.
pub const LIMIT_VALID_TIME_MULTIPLIER: u32 = 3;

const TSO_TIMEOUT: Duration = Duration::from_secs(5);

fn block_on_timeout<F: Future>(fut: F, timeout: Duration) -> Result<F::Output, ()> {
    // Rare/slow path: only used when we suspect an invalid max_ts update.
    // Use a dedicated current-thread Tokio runtime to await with a timeout.
    block_on_external_io(async move { tokio::time::timeout(timeout, fut).await }).map_err(|_| ())
}

#[derive(Copy, Clone, PartialEq, Eq)]
struct MaxTsLimit {
    limit: TimeStamp,
    update_time: Instant,
}

#[automock]
pub trait TsoProvider: Send + Sync {
    fn get_tso(&self) -> PdFuture<TimeStamp>;
}

impl<T: PdClient> TsoProvider for T {
    fn get_tso(&self) -> PdFuture<TimeStamp> {
        PdClient::get_tso(self)
    }
}

// Wrapper that allows Arc<dyn PdClient> to be used as Arc<dyn TsoProvider>
struct PdClientTsoProviderWrapper(Arc<dyn PdClient>);

impl TsoProvider for PdClientTsoProviderWrapper {
    fn get_tso(&self) -> PdFuture<TimeStamp> {
        self.0.get_tso()
    }
}

// Extension trait to convert Arc<dyn PdClient> to Arc<dyn TsoProvider>
pub trait PdClientToTsoProvider {
    fn as_tso_provider(self) -> Arc<dyn TsoProvider>;
}

impl PdClientToTsoProvider for Arc<dyn PdClient> {
    fn as_tso_provider(self) -> Arc<dyn TsoProvider> {
        Arc::new(PdClientTsoProviderWrapper(self))
    }
}

// Pay attention that the async functions of ConcurrencyManager should not hold
// the mutex.
#[derive(Clone)]
pub struct ConcurrencyManager {
    max_ts: Arc<AtomicU64>,
    lock_table: LockTable,

    // max_ts_limit and its update time.
    //
    // max_ts_limit is an assertion: max_ts should not be updated to a value greater than this
    // limit.
    //
    // When the limit is not updated for a long time(exceeding the threshold), we use an
    // approximate limit.
    max_ts_limit: Arc<AtomicCell<MaxTsLimit>>,
    limit_valid_duration: Duration,
    action_on_invalid_max_ts_update: Arc<AtomicActionOnInvalidMaxTs>,

    max_ts_drift_allowance_ms: Arc<AtomicU64>,

    tso: Option<Arc<dyn TsoProvider>>,

    time_provider: Arc<dyn TimeProvider>,

    // CSE-only: backup_ts tracking.
    need_check_backup_ts: bool,
    latest_backup_ts: Arc<RwLock<TrackedBackupTs>>,
    old_backup_ts_set: TrackedBackupTsSet,
}

impl ConcurrencyManager {
    pub fn new(latest_ts: TimeStamp) -> Self {
        Self::new_with_config(
            latest_ts,
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            None,
            Duration::ZERO,
            false,
        )
    }

    /// This is ONLY used in tests, please do not use it elsewhere.
    /// To create a new concurrency manager, please use `new_with_config`
    /// instead.
    pub fn new_for_test(latest_ts: TimeStamp) -> Self {
        Self::new_with_config(
            latest_ts,
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            None,
            DEFAULT_LIMIT_VALID_DURATION + Duration::from_secs(1),
            false,
        )
    }

    pub fn new_with_config(
        latest_ts: TimeStamp,
        limit_valid_duration: Duration,
        action_on_invalid_max_ts_update: ActionOnInvalidMaxTs,
        tso: Option<Arc<dyn TsoProvider>>,
        max_ts_drift_allowance: Duration,
        need_check_backup_ts: bool,
    ) -> Self {
        let initial_limit = MaxTsLimit {
            limit: TimeStamp::new(0),
            update_time: Instant::now(),
        };

        if limit_valid_duration >= max_ts_drift_allowance {
            error!("improper setting: limit_valid_duration >= max_ts_drift_allowance; \
                consider increasing storage.max-ts.max-drift or decreasing storage.max-ts.cache-sync-interval";
                "limit_valid_duration" => ?limit_valid_duration,
                "max_ts_drift_allowance" => ?max_ts_drift_allowance,
            );
        }

        ConcurrencyManager {
            max_ts: Arc::new(AtomicU64::new(latest_ts.into_inner())),
            lock_table: LockTable::default(),
            max_ts_limit: Arc::new(AtomicCell::new(initial_limit)),
            action_on_invalid_max_ts_update: Arc::new(AtomicActionOnInvalidMaxTs::new(
                action_on_invalid_max_ts_update,
            )),
            limit_valid_duration,
            time_provider: Arc::new(CoarseInstantTimeProvider),
            tso,
            max_ts_drift_allowance_ms: Arc::new(AtomicU64::new(
                max_ts_drift_allowance.as_millis() as u64
            )),
            need_check_backup_ts,
            latest_backup_ts: Arc::new(RwLock::new(TrackedBackupTs::new(latest_ts))),
            old_backup_ts_set: TrackedBackupTsSet::default(),
        }
    }

    #[cfg(test)]
    fn new_with_time_provider(
        latest_ts: TimeStamp,
        limit_valid_duration: Duration,
        action_on_invalid_max_ts_update: ActionOnInvalidMaxTs,
        time_provider: Arc<dyn TimeProvider>,
        tso: Option<Arc<dyn TsoProvider>>,
        max_ts_drift_allowance: Duration,
    ) -> Self {
        let initial_limit = MaxTsLimit {
            limit: TimeStamp::new(0),
            update_time: time_provider.now(),
        };
        ConcurrencyManager {
            max_ts: Arc::new(AtomicU64::new(latest_ts.into_inner())),
            lock_table: LockTable::default(),
            max_ts_limit: Arc::new(AtomicCell::new(initial_limit)),
            action_on_invalid_max_ts_update: Arc::new(AtomicActionOnInvalidMaxTs::new(
                action_on_invalid_max_ts_update,
            )),
            limit_valid_duration,
            time_provider,
            tso,
            max_ts_drift_allowance_ms: Arc::new(AtomicU64::new(
                max_ts_drift_allowance.as_millis() as u64
            )),
            need_check_backup_ts: false,
            latest_backup_ts: Arc::new(RwLock::new(TrackedBackupTs::new(latest_ts))),
            old_backup_ts_set: TrackedBackupTsSet::default(),
        }
    }

    pub fn max_ts(&self) -> TimeStamp {
        TimeStamp::new(self.max_ts.load(Ordering::SeqCst))
    }

    /// Updates max_ts with the given new_ts. It has no effect if
    /// max_ts >= new_ts or new_ts is TimeStamp::max().
    ///
    /// To avoid invalid ts breaking the invariants, the new_ts should be
    /// less than or equal to the max_ts_limit.
    ///
    /// # Returns
    /// - Ok(()): If the update is successful or has no effect
    /// - Err(limit): If new_ts is greater than the max_ts_limit, returns the
    ///   current limit value
    pub fn update_max_ts(
        &self,
        new_ts: TimeStamp,
        source: impl IntoErrorSource + Clone,
    ) -> Result<(), InvalidMaxTsUpdate> {
        fail_point!("cm_before_update_max_ts", |_| Ok(()));
        if new_ts.is_max() {
            return Ok(());
        }

        let error_source = source.clone().into_error_source();
        let limit = self.max_ts_limit.load();

        // check that new_ts is less than or equal to the limit
        if !limit.limit.is_zero() && new_ts > limit.limit {
            let (upper, approximate) = self.effective_limit(limit);
            if new_ts > upper {
                self.double_check(new_ts, upper, source.into_error_source(), approximate)?;
            }
        }

        self.publish_max_ts(new_ts, error_source);
        Ok(())
    }

    // Advance a stale limit by the elapsed time since the last TSO refresh.
    fn effective_limit(&self, limit: MaxTsLimit) -> (TimeStamp, bool) {
        let last_update = limit.update_time;
        let now = self.time_provider.now();
        if now < last_update {
            warn!("clock went backwards"; "now" => ?now, "last_update" => ?last_update);
        }
        let age = now.saturating_duration_since(last_update);
        if age < self.limit_valid_duration {
            return (limit.limit, false);
        }
        let physical = limit.limit.physical() + age.as_millis() as u64;
        (TimeStamp::compose(physical, limit.limit.logical()), true)
    }

    /// Check a client-supplied snapshot timestamp before publishing it. The
    /// HTTP handler must await PD without nesting a runtime and return an error
    /// even when internal invalid timestamps are configured to panic or log.
    pub async fn update_max_ts_for_snapshot(
        &self,
        read_ts: TimeStamp,
    ) -> Result<(), SnapshotTimestampError> {
        if read_ts.is_max() || read_ts <= self.max_ts() {
            return Ok(());
        }
        let cached = self.max_ts_limit.load();
        let limit = if cached.limit.is_zero() {
            // The periodic TSO limit may be unavailable on this store.
            self.limit_with_drift(TimeStamp::now())
        } else if read_ts > cached.limit {
            self.effective_limit(cached).0
        } else {
            cached.limit
        };
        if read_ts > limit {
            // Confirm against PD in case the local clock or cached limit lags.
            let tso = self
                .tso
                .as_ref()
                .ok_or(SnapshotTimestampError::Unavailable)?;
            let ts = tokio::time::timeout(TSO_TIMEOUT, tso.get_tso())
                .await
                .map_err(|_| SnapshotTimestampError::Unavailable)?
                .map_err(|_| SnapshotTimestampError::Unavailable)?;
            let limit = self.limit_with_drift(ts);
            if read_ts > limit {
                return Err(InvalidMaxTsUpdate {
                    attempted_ts: read_ts,
                    limit,
                }
                .into());
            }
        }
        self.publish_max_ts(read_ts, "kvengine_snapshot");
        Ok(())
    }

    fn publish_max_ts(&self, new_ts: TimeStamp, error_source: impl ValueDisplay) {
        let old_max_ts =
            TimeStamp::new(self.max_ts.fetch_max(new_ts.into_inner(), Ordering::SeqCst));
        MAX_TS_GAUGE.set(old_max_ts.into_inner().max(new_ts.into_inner()) as i64);

        // Only log when max_ts is successfully updated to a larger value
        if new_ts > old_max_ts {
            txn_debug!(
                trace_event::types::Category::ReqResp,
                "ConcurrencyManager::update_max_ts successful";
                "new_ts" => ?new_ts,
                "old_max_ts" => ?old_max_ts,
                "source" => format!("{}", error_source)
            );
        }
    }

    // new_ts is greater than limit, or the approximate limit.
    // To avoid false positive and guarantee TiKV availability, we need to
    // double-check the new_ts with PD TSO.
    fn double_check(
        &self,
        new_ts: TimeStamp,
        limit: TimeStamp,
        source: impl slog::Value + Display,
        using_approximate: bool,
    ) -> Result<(), crate::InvalidMaxTsUpdate> {
        warn!("possible invalid max_ts update; double checking";
            "attempted_ts" => new_ts,
            "limit" => limit.into_inner(),
            "source" => &source,
            "using_approximate" => using_approximate,
            "TSO_TIMEOUT" => ?TSO_TIMEOUT,
        );
        let mut tso_confirmed = false;
        if let Some(tso) = &self.tso {
            match block_on_timeout(tso.get_tso(), TSO_TIMEOUT) {
                Ok(Ok(ts)) => {
                    self.set_max_ts_limit(ts);
                    tso_confirmed = true;
                }
                Ok(Err(e)) => {
                    error!("failed to fetch from TSO for double checking"; "err" => ?e);
                }
                Err(()) => {
                    error!("timeout when fetching from TSO for double checking"; "timeout" => ?TSO_TIMEOUT);
                }
            }
        }
        let new_limit = self.max_ts_limit.load();
        if new_ts > new_limit.limit {
            self.report_error(new_ts, new_limit, source, using_approximate, tso_confirmed)?;
        }
        Ok(())
    }

    fn report_error(
        &self,
        new_ts: TimeStamp,
        limit: MaxTsLimit,
        source: impl slog::Value + Display,
        using_approximate: bool,
        tso_confirmed: bool,
    ) -> Result<(), InvalidMaxTsUpdate> {
        if tso_confirmed {
            error!("invalid max_ts update";
                "attempted_ts" => new_ts,
                "limit" => limit.limit.into_inner(),
                "limit_update_time" => ?limit.update_time,
                "source" => &source,
                "using_approximate" => using_approximate,
            );
        } else {
            warn!("possible invalid max_ts update";
                "attempted_ts" => new_ts,
                "limit" => limit.limit.into_inner(),
                "limit_update_time" => ?limit.update_time,
                "source" => &source,
                "using_approximate" => using_approximate,
            );
        }

        match self.action_on_invalid_max_ts_update.load() {
            ActionOnInvalidMaxTs::Panic if tso_confirmed => {
                panic!(
                    "invalid max_ts update: {} exceeds the limit {}, source={}",
                    new_ts,
                    limit.limit.into_inner(),
                    source
                );
            }
            ActionOnInvalidMaxTs::Error if tso_confirmed => Err(InvalidMaxTsUpdate {
                attempted_ts: new_ts,
                limit: limit.limit,
            }),
            _ => Ok(()),
        }
    }

    fn limit_with_drift(&self, ts: TimeStamp) -> TimeStamp {
        TimeStamp::compose(
            ts.physical() + self.max_ts_drift_allowance_ms.load(Ordering::SeqCst),
            ts.logical(),
        )
    }

    /// Set the maximum allowed value for max_ts updates.
    /// The actual limit is calculated by adding a drift allowance to the
    /// provided timestamp to accommodate lag in TSO syncing.
    /// The limit must be updated regularly to prevent failure of updating
    /// max_ts.
    /// It prevents max_ts from being updated to an unreasonable
    /// value, which is usually caused by bugs or unsafe usages.
    ///
    /// # Note
    /// If the new limit is smaller than the current limit, this operation will
    /// have no effect and return silently.
    pub fn set_max_ts_limit(&self, ts_from_tso: TimeStamp) {
        if ts_from_tso.is_max() {
            error!("max_ts_limit cannot be set to u64::max");
            return;
        }

        let limit = self.limit_with_drift(ts_from_tso);

        loop {
            let current = self.max_ts_limit.load();

            if limit.into_inner() <= current.limit.into_inner() {
                break;
            }

            let new_state = MaxTsLimit {
                limit,
                update_time: self.time_provider.now(),
            };

            match self.max_ts_limit.compare_exchange(current, new_state) {
                Ok(_) => {
                    MAX_TS_LIMIT_GAUGE.set(limit.into_inner() as i64);
                    break;
                }
                Err(_) => {
                    continue;
                }
            }
        }
    }

    /// Acquires a mutex of the key and returns an RAII guard. When the guard
    /// goes out of scope, the mutex will be unlocked.
    ///
    /// The guard can be used to store Lock in the table. The stored lock
    /// is visible to `read_key_check` and `read_range_check`.
    pub async fn lock_key(&self, key: &Key) -> KeyHandleGuard {
        self.lock_table.lock_key(key).await
    }

    /// Acquires mutexes of the keys and returns the RAII guards. The order of
    /// the guards is the same with the given keys.
    ///
    /// The guards can be used to store Lock in the table. The stored lock
    /// is visible to `read_key_check` and `read_range_check`.
    pub async fn lock_keys(&self, keys: impl Iterator<Item = &Key>) -> Vec<KeyHandleGuard> {
        let mut keys_with_index: Vec<_> = keys.enumerate().collect();
        // To prevent deadlock, we sort the keys and lock them one by one.
        keys_with_index.sort_by_key(|(_, key)| *key);
        let mut result: Vec<MaybeUninit<KeyHandleGuard>> = Vec::new();
        result.resize_with(keys_with_index.len(), MaybeUninit::uninit);
        for (index, key) in keys_with_index {
            result[index] = MaybeUninit::new(self.lock_table.lock_key(key).await);
        }
        unsafe { tikv_util::memory::vec_transmute(result) }
    }

    /// Checks if there is a memory lock of the key which blocks the read.
    /// The given `check_fn` should return false iff the lock passed in
    /// blocks the read.
    pub fn read_key_check<E>(
        &self,
        key: &Key,
        check_fn: impl FnOnce(&Lock) -> Result<(), E>,
    ) -> Result<(), E> {
        let res = self.lock_table.check_key(key, check_fn);
        fail_point!("cm_after_read_key_check");
        res
    }

    /// Checks if there is a memory lock in the range which blocks the read.
    /// The given `check_fn` should return false iff the lock passed in
    /// blocks the read.
    pub fn read_range_check<E>(
        &self,
        start_key: Option<&Key>,
        end_key: Option<&Key>,
        check_fn: impl FnMut(&Key, &Lock) -> Result<(), E>,
    ) -> Result<(), E> {
        let res = self.lock_table.check_range(start_key, end_key, check_fn);
        fail_point!("cm_after_read_range_check");
        res
    }

    /// Find the minimum start_ts among all locks in memory.
    pub fn global_min_lock_ts(&self) -> Option<TimeStamp> {
        let mut min_lock_ts = None;
        // TODO: The iteration looks not so efficient. It's better to be optimized.
        self.lock_table.for_each(|handle| {
            if let Some(curr_ts) = handle.with_lock(|lock| lock.as_ref().map(|l| l.ts)) {
                if min_lock_ts.map(|ts| ts > curr_ts).unwrap_or(true) {
                    min_lock_ts = Some(curr_ts);
                }
            }
        });
        min_lock_ts
    }

    pub fn get_latest_backup_ts(&self) -> Option<TrackedBackupTs> {
        if self.need_check_backup_ts {
            Some(self.latest_backup_ts.read().clone())
        } else {
            None
        }
    }

    pub fn replace_backup_ts(&self, backup_ts: TimeStamp) -> bool /* replaced */ {
        // Hold the write lock when inserting into `old_backup_ts_set`.
        // Otherwise, a concurrent request can miss waiting for the old backup_ts.
        let mut current_backup_ts = self.latest_backup_ts.write();
        if current_backup_ts.get() < backup_ts {
            let old_backup_ts =
                std::mem::replace(&mut *current_backup_ts, TrackedBackupTs::new(backup_ts));
            // Once replaced, a marker with no external references cannot gain a reader.
            if old_backup_ts.external_ref_count() > 0 {
                self.old_backup_ts_set.insert(old_backup_ts);
            }
            true
        } else {
            false
        }
    }

    pub async fn wait_old_backup_ts_released(
        &self,
        current_backup_ts: TimeStamp,
        wait_timeout: Duration,
        ttl: Duration,
        retry_interval: Duration,
    ) -> bool /* ok */ {
        self.old_backup_ts_set
            .wait_released(current_backup_ts, wait_timeout, ttl, retry_interval)
            .await
    }

    pub fn global_min_lock(&self) -> Option<(TimeStamp, Key)> {
        let mut min_lock: Option<(TimeStamp, Key)> = None;
        // TODO: The iteration looks not so efficient. It's better to be optimized.
        self.lock_table.for_each_kv(|key, handle| {
            if let Some(curr_ts) = handle.with_lock(|lock| lock.as_ref().map(|l| l.ts)) {
                if min_lock
                    .as_ref()
                    .map(|(ts, _)| ts > &curr_ts)
                    .unwrap_or(true)
                {
                    min_lock = Some((curr_ts, key.clone()));
                }
            }
        });
        min_lock
    }

    pub fn set_action_on_invalid_max_ts_update(&self, action: ActionOnInvalidMaxTs) {
        self.action_on_invalid_max_ts_update.store(action);
    }

    pub fn set_max_ts_drift_allowance(&self, allowance: Duration) {
        self.max_ts_drift_allowance_ms
            .store(allowance.as_millis() as u64, Ordering::SeqCst);
    }
}

/// The backup timestamp using reference counting to track transactions that
/// have checked `commit_ts` against it but have not applied yet.
#[derive(Clone)]
pub struct TrackedBackupTs(Arc<TimeStamp>);

impl TrackedBackupTs {
    pub fn new(ts: TimeStamp) -> Self {
        TrackedBackupTs(Arc::new(ts))
    }

    pub fn get(&self) -> TimeStamp {
        *self.0
    }

    pub fn external_ref_count(&self) -> usize {
        Arc::strong_count(&self.0).saturating_sub(1)
    }

    pub fn elapsed_secs(&self, current_ts: TimeStamp) -> u64 {
        current_ts.physical().saturating_sub(self.get().physical()) / 1000
    }
}

#[derive(Clone, Default)]
struct TrackedBackupTsSet {
    inner: Arc<Mutex<Vec<TrackedBackupTs>>>,
}

impl TrackedBackupTsSet {
    fn insert(&self, backup_ts: TrackedBackupTs) {
        self.inner.lock().push(backup_ts);
    }

    /// Returns false when an old marker is still referenced after its TTL or
    /// the wait timeout expires.
    async fn wait_released(
        &self,
        current_backup_ts: TimeStamp,
        wait_timeout: Duration,
        ttl: Duration,
        retry_interval: Duration,
    ) -> bool /* ok */ {
        let ttl_secs = ttl.as_secs();

        let start_time = Instant::now_coarse();
        loop {
            {
                let mut set = self.inner.lock();

                // Transactions tracked on larger `backup_ts` must have larger `commit_ts` as
                // well.
                let Some(pos) = set.iter().position(|x| x.get() < current_backup_ts) else {
                    return true;
                };

                let ref_count = set[pos].external_ref_count();
                if ref_count == 0 {
                    set.remove(pos);
                } else if set[pos].elapsed_secs(current_backup_ts) >= ttl_secs {
                    warn!(
                        "backup_ts expired while still referenced: {}: ref count: {}",
                        set[pos].get(),
                        ref_count
                    );
                    // Keep the marker visible to later waiters. Removing it would make a
                    // retry interpret an outstanding apply as already released.
                    return false;
                } else if start_time.saturating_elapsed() > wait_timeout {
                    warn!(
                        "backup_ts: wait_released timeout: {}: ref count: {}",
                        set[pos].get(),
                        ref_count
                    );
                    return false; // timeout
                }

                if set.is_empty() {
                    return true;
                }
            }

            sleep_async(retry_interval).await;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ActionOnInvalidMaxTs {
    Panic,
    Error,
    Log,
}

#[derive(Debug)]
pub struct ParseActionError(String);

impl fmt::Display for ParseActionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Error for ParseActionError {}

impl TryFrom<&str> for ActionOnInvalidMaxTs {
    type Error = ParseActionError;

    fn try_from(value: &str) -> Result<Self, ParseActionError> {
        match value.to_lowercase().as_str() {
            "panic" => Ok(Self::Panic),
            "error" => Ok(Self::Error),
            "log" => Ok(Self::Log),
            _ => Err(ParseActionError(format!("invalid action value: {}", value))),
        }
    }
}

impl TryFrom<String> for ActionOnInvalidMaxTs {
    type Error = ParseActionError;

    fn try_from(value: String) -> Result<Self, ParseActionError> {
        Self::try_from(value.as_str())
    }
}

pub struct AtomicActionOnInvalidMaxTs {
    inner: AtomicUsize,
}

impl AtomicActionOnInvalidMaxTs {
    pub fn new(initial: ActionOnInvalidMaxTs) -> Self {
        Self {
            inner: AtomicUsize::new(match initial {
                ActionOnInvalidMaxTs::Panic => 0,
                ActionOnInvalidMaxTs::Error => 1,
                ActionOnInvalidMaxTs::Log => 2,
            }),
        }
    }

    pub fn store(&self, value: ActionOnInvalidMaxTs) {
        self.inner.store(
            match value {
                ActionOnInvalidMaxTs::Panic => 0,
                ActionOnInvalidMaxTs::Error => 1,
                ActionOnInvalidMaxTs::Log => 2,
            },
            Ordering::SeqCst,
        );
    }

    pub fn load(&self) -> ActionOnInvalidMaxTs {
        match self.inner.load(Ordering::SeqCst) {
            0 => ActionOnInvalidMaxTs::Panic,
            1 => ActionOnInvalidMaxTs::Error,
            2 => ActionOnInvalidMaxTs::Log,
            _ => unreachable!("Invalid atomic state"),
        }
    }
}

#[derive(Debug, Error, Clone)]
#[error("invalid max_ts update: {attempted_ts} exceeds the limit {limit}")]
pub struct InvalidMaxTsUpdate {
    pub attempted_ts: TimeStamp,
    pub limit: TimeStamp,
}

#[derive(Debug, Error)]
pub enum SnapshotTimestampError {
    #[error(transparent)]
    Invalid(#[from] InvalidMaxTsUpdate),
    #[error("could not verify snapshot timestamp with PD")]
    Unavailable,
}

pub trait ValueDisplay: slog::Value + Display {}
impl ValueDisplay for String {}
impl ValueDisplay for &str {}

mod sealed {
    pub trait Sealed {}
}

pub trait IntoErrorSource: sealed::Sealed {
    type Output: ValueDisplay;
    fn into_error_source(self) -> Self::Output;
}

// &str impl
impl sealed::Sealed for &str {}
impl<'a> IntoErrorSource for &'a str {
    type Output = &'a str;
    fn into_error_source(self) -> Self::Output {
        self
    }
}

// String impl
impl sealed::Sealed for String {}
impl IntoErrorSource for String {
    type Output = String;
    fn into_error_source(self) -> Self::Output {
        self
    }
}

// Closure impl
impl<F, T> sealed::Sealed for F
where
    F: FnOnce() -> T,
    T: ValueDisplay,
{
}
impl<F, T> IntoErrorSource for F
where
    F: FnOnce() -> T,
    T: ValueDisplay,
{
    type Output = T;
    fn into_error_source(self) -> T {
        self()
    }
}

/// Trait to abstract time-related functionality, for a monotonic clock
trait TimeProvider: Send + Sync {
    /// Returns the current instant.
    fn now(&self) -> Instant;
}

struct CoarseInstantTimeProvider;

impl TimeProvider for CoarseInstantTimeProvider {
    fn now(&self) -> Instant {
        Instant::now_coarse()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::ready,
        sync::{Barrier, Mutex},
        thread,
    };

    use futures::FutureExt;
    use txn_types::LockType;

    use super::*;

    #[derive(Clone)]
    struct StubTimeProvider {
        current_time: Arc<Mutex<Instant>>,
    }

    impl StubTimeProvider {
        /// Creates a new MockTimeProvider initialized with the given instant.
        fn new(start_time: Instant) -> Self {
            StubTimeProvider {
                current_time: Arc::new(Mutex::new(start_time)),
            }
        }

        /// Advances the current time by the specified duration.
        fn advance(&self, duration: Duration) {
            let mut time = self.current_time.lock().unwrap();
            // Note: Instant doesn't support addition, so we mock behavior.
            // This simplistic approach assumes no overflow.
            *time += duration;
        }
    }

    impl TimeProvider for StubTimeProvider {
        fn now(&self) -> Instant {
            let time = self.current_time.lock().unwrap();
            *time
        }
    }

    #[tokio::test]
    async fn test_lock_keys_order() {
        let concurrency_manager = ConcurrencyManager::new(1.into());
        let keys: Vec<_> = [b"c", b"a", b"b"]
            .iter()
            .copied()
            .map(|k| Key::from_raw(k))
            .collect();
        let guards = concurrency_manager.lock_keys(keys.iter()).await;
        for (key, guard) in keys.iter().zip(&guards) {
            assert_eq!(key, guard.key());
        }
    }

    #[tokio::test]
    async fn test_update_max_ts() {
        let concurrency_manager = ConcurrencyManager::new(10.into());
        let _ = concurrency_manager.update_max_ts(20.into(), "");
        assert_eq!(concurrency_manager.max_ts(), 20.into());

        let _ = concurrency_manager.update_max_ts(5.into(), "");
        assert_eq!(concurrency_manager.max_ts(), 20.into());

        let _ = concurrency_manager.update_max_ts(TimeStamp::max(), "");
        assert_eq!(concurrency_manager.max_ts(), 20.into());
    }

    fn new_lock(ts: impl Into<TimeStamp>, primary: &[u8], lock_type: LockType) -> Lock {
        let ts = ts.into();
        Lock::new(lock_type, primary.to_vec(), ts, 0, None, 0.into(), 1, ts)
    }

    #[tokio::test]
    async fn test_global_min_lock_ts() {
        let concurrency_manager = ConcurrencyManager::new(1.into());

        assert_eq!(concurrency_manager.global_min_lock_ts(), None);
        let guard = concurrency_manager.lock_key(&Key::from_raw(b"a")).await;
        assert_eq!(concurrency_manager.global_min_lock_ts(), None);
        guard.with_lock(|l| *l = Some(new_lock(10, b"a", LockType::Put)));
        assert_eq!(concurrency_manager.global_min_lock_ts(), Some(10.into()));
        drop(guard);
        assert_eq!(concurrency_manager.global_min_lock_ts(), None);

        let ts_seqs = vec![
            vec![20, 30, 40],
            vec![40, 30, 20],
            vec![20, 40, 30],
            vec![30, 20, 40],
        ];
        let keys: Vec<_> = [b"a", b"b", b"c"]
            .iter()
            .copied()
            .map(|k| Key::from_raw(k))
            .collect();

        for ts_seq in ts_seqs {
            let guards = concurrency_manager.lock_keys(keys.iter()).await;
            assert_eq!(concurrency_manager.global_min_lock_ts(), None);
            for (ts, guard) in ts_seq.into_iter().zip(guards.iter()) {
                guard.with_lock(|l| *l = Some(new_lock(ts, b"pk", LockType::Put)));
            }
            assert_eq!(concurrency_manager.global_min_lock_ts(), Some(20.into()));
        }
    }

    #[test]
    fn test_unused_backup_timestamps_do_not_enter_the_wait_set() {
        let cm = ConcurrencyManager::new_with_config(
            10.into(),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            None,
            DEFAULT_LIMIT_VALID_DURATION + Duration::from_secs(1),
            true,
        );
        assert!(!cm.replace_backup_ts(1.into()));
        assert!(cm.replace_backup_ts(20.into()));
        assert!(cm.replace_backup_ts(30.into()));
        assert!(cm.old_backup_ts_set.inner.lock().is_empty());
    }

    #[tokio::test]
    async fn test_concurrent_backup_ts_replacements_track_old_readers() {
        let cm = ConcurrencyManager::new_with_config(
            10.into(),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            None,
            DEFAULT_LIMIT_VALID_DURATION + Duration::from_secs(1),
            true,
        );
        let initial_backup_ts = cm.get_latest_backup_ts().unwrap();
        let barrier = Arc::new(Barrier::new(3));

        thread::scope(|scope| {
            for backup_ts in [20, 30] {
                let cm = cm.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    cm.replace_backup_ts(backup_ts.into());
                });
            }
            barrier.wait();
        });

        assert_eq!(cm.get_latest_backup_ts().unwrap().get(), 30.into());
        assert!(
            !cm.wait_old_backup_ts_released(
                30.into(),
                Duration::from_millis(10),
                Duration::MAX,
                Duration::from_millis(1),
            )
            .await
        );

        drop(initial_backup_ts);
        assert!(
            cm.wait_old_backup_ts_released(
                30.into(),
                Duration::from_millis(10),
                Duration::MAX,
                Duration::from_millis(1),
            )
            .await
        );
    }

    #[tokio::test]
    async fn test_tracked_backup_ts_set() {
        let retry_interval = Duration::from_millis(100);
        let dur100ms = Duration::from_millis(100);
        let dur500ms = Duration::from_millis(500);
        let dur1s = Duration::from_secs(1);

        let set = TrackedBackupTsSet::default();

        let ts10 = TrackedBackupTs::new(make_ts(10));
        set.insert(ts10.clone());

        assert!(
            set.wait_released(make_ts(1), dur500ms, Duration::MAX, retry_interval)
                .await
        );

        let ts20 = make_ts(20);
        assert!(
            !set.wait_released(ts20, dur500ms, Duration::MAX, retry_interval)
                .await
        );
        drop(ts10);
        assert!(
            set.wait_released(ts20, dur500ms, Duration::MAX, retry_interval)
                .await
        );

        let bts20 = TrackedBackupTs::new(ts20);
        set.insert(bts20.clone());
        let ts30 = make_ts(30);
        assert!(
            !set.wait_released(ts30, dur500ms, Duration::MAX, retry_interval)
                .await
        );
        // TTL not expire.
        assert!(
            !set.wait_released(ts30, dur500ms, Duration::from_secs(11), retry_interval)
                .await
        );
        // TTL expired.
        assert!(
            !set.wait_released(ts30, Duration::MAX, Duration::from_secs(10), retry_interval)
                .await
        );
        // An expired marker with an outstanding reference must remain visible to
        // retries.
        assert!(
            !set.wait_released(ts30, Duration::MAX, Duration::from_secs(10), retry_interval)
                .await
        );
        drop(bts20);
        assert!(
            set.wait_released(ts30, Duration::MAX, Duration::MAX, retry_interval)
                .await
        );

        // Test parallel.
        let bts30 = TrackedBackupTs::new(ts30);
        set.insert(bts30.clone());
        let ts50 = make_ts(50);
        assert!(
            !set.wait_released(ts50, dur500ms, Duration::MAX, retry_interval)
                .await
        );
        let mut js = tokio::task::JoinSet::new();
        for _ in 0..5 {
            let set = set.clone();
            js.spawn(async move {
                set.wait_released(ts50, dur1s, Duration::MAX, retry_interval)
                    .await
            });
        }
        tokio::time::sleep(dur100ms).await;
        drop(bts30);
        while let Some(res) = js.join_next().await {
            assert!(res.unwrap());
        }
    }

    fn make_ts(secs: u64) -> TimeStamp {
        TimeStamp::compose(secs * 1000, 0)
    }

    #[tokio::test]
    async fn test_snapshot_timestamp_checks_pd_before_publication() {
        let mut pd = MockTsoProvider::new();
        pd.expect_get_tso()
            .times(2)
            .returning(|| ready(Ok(make_ts(200))).boxed());
        let manager = ConcurrencyManager::new_with_config(
            make_ts(100),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            Some(Arc::new(pd)),
            Duration::from_secs(60),
            false,
        );
        manager.set_max_ts_limit(make_ts(100));
        manager
            .update_max_ts_for_snapshot(make_ts(160))
            .await
            .unwrap();
        manager
            .update_max_ts_for_snapshot(make_ts(260))
            .await
            .unwrap();
        let error = manager
            .update_max_ts_for_snapshot(make_ts(261))
            .await
            .unwrap_err();
        let SnapshotTimestampError::Invalid(error) = error else {
            panic!("PD should confirm the timestamp limit");
        };
        assert_eq!(error.limit, make_ts(260));
        assert_eq!(manager.max_ts(), make_ts(260));
    }

    #[tokio::test]
    async fn test_snapshot_timestamp_requires_confirmation_above_limit() {
        let manager = ConcurrencyManager::new(make_ts(100));
        manager.set_max_ts_limit(make_ts(200));
        let result = manager.update_max_ts_for_snapshot(make_ts(201)).await;
        assert!(matches!(result, Err(SnapshotTimestampError::Unavailable)));
        assert_eq!(manager.max_ts(), make_ts(100));
    }

    #[test]
    fn test_max_ts_limit() {
        let mut stub_pd = MockTsoProvider::new();
        stub_pd
            .expect_get_tso()
            .return_once(|| ready(Ok(160.into())).boxed());
        let stub_pd = Arc::new(stub_pd);
        let cm = ConcurrencyManager::new_with_config(
            TimeStamp::new(100),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Error,
            Some(stub_pd),
            Duration::ZERO,
            false,
        );

        // Initially limit should be 0
        cm.update_max_ts(TimeStamp::new(150), "").unwrap();

        // Set initial limit to 200
        cm.set_max_ts_limit(TimeStamp::new(200));

        // Try to lower limit to 150 - should be ignored
        cm.set_max_ts_limit(TimeStamp::new(150));
        cm.update_max_ts(TimeStamp::new(180), "").unwrap(); // Should still work up to 200
        assert!(cm.update_max_ts(TimeStamp::new(250), "").is_err()); // Should fail above 200

        // Increase limit to 300 - should work
        cm.set_max_ts_limit(TimeStamp::new(300));
        cm.update_max_ts(TimeStamp::new(250), "").unwrap();
    }

    #[test]
    fn test_max_ts_limit_edge_cases() {
        let cm = ConcurrencyManager::new(TimeStamp::new(100));

        // Test transition from zero limit
        assert_eq!(cm.max_ts_limit.load().limit, 0.into());
        cm.set_max_ts_limit(TimeStamp::new(1000));
        assert_eq!(cm.max_ts_limit.load().limit, 1000.into());

        // Try to lower from 1000 to 500 - should be ignored
        cm.set_max_ts_limit(TimeStamp::new(500));
        assert_eq!(cm.max_ts_limit.load().limit, 1000.into());

        // Test setting limit to max, should have no effect
        cm.set_max_ts_limit(TimeStamp::max());
        assert_eq!(cm.max_ts_limit.load().limit, 1000.into());
    }

    #[test]
    fn test_max_ts_updates_with_monotonic_limit() {
        let mut stub_pd = MockTsoProvider::new();
        // Assertion: should fail to update max_ts to 250 and query PD
        stub_pd
            .expect_get_tso()
            .return_once(|| ready(Ok(201.into())).boxed());
        let stub_pd = Arc::new(stub_pd);
        let cm = ConcurrencyManager::new_with_config(
            TimeStamp::new(100),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Error,
            Some(stub_pd),
            Duration::ZERO,
            false,
        );

        // Set limit to 200
        cm.set_max_ts_limit(TimeStamp::new(200));

        // Update max_ts to 150
        cm.update_max_ts(TimeStamp::new(150), "").unwrap();
        assert_eq!(cm.max_ts(), TimeStamp::new(150));

        // Try to lower limit to 180 - should be ignored
        cm.set_max_ts_limit(TimeStamp::new(180));

        // Should still fail for values above 200
        let result = cm.update_max_ts(TimeStamp::new(250), "");
        assert!(result.is_err());
        if let Err(e) = result {
            assert_eq!(e.attempted_ts, TimeStamp::new(250));
            assert_eq!(e.limit, TimeStamp::new(201));
        }
    }

    #[test]
    fn test_limit_valid_duration_boundary() {
        let start_time = Instant::now();
        let stub_time = StubTimeProvider::new(start_time);
        let time_provider = Arc::new(stub_time.clone());
        let mut stub_pd = MockTsoProvider::new();
        stub_pd
            .expect_get_tso()
            .return_once(|| ready(Ok(200.into())).boxed());
        let stub_pd = Arc::new(stub_pd);

        let cm = ConcurrencyManager::new_with_time_provider(
            TimeStamp::new(100),
            Duration::from_secs(60),
            ActionOnInvalidMaxTs::Error,
            time_provider.clone(),
            Some(stub_pd),
            Duration::ZERO,
        );

        cm.set_max_ts_limit(TimeStamp::new(200));

        time_provider.advance(Duration::from_secs(59));
        assert!(cm.update_max_ts(TimeStamp::new(250), "").is_err());

        time_provider.advance(Duration::from_secs(1));
        cm.update_max_ts(TimeStamp::new(250), "").unwrap();
        assert_eq!(cm.max_ts().into_inner(), 250);
    }

    #[test]
    fn test_max_ts_limit_expired_allows_update() {
        let start_time = Instant::now();
        let stub_time = StubTimeProvider::new(start_time);
        let time_provider = Arc::new(stub_time.clone());

        let cm = ConcurrencyManager::new_with_time_provider(
            TimeStamp::new(100),
            Duration::from_secs(60),
            ActionOnInvalidMaxTs::Error,
            time_provider.clone(),
            None,
            Duration::ZERO,
        );

        cm.set_max_ts_limit(TimeStamp::new(200));

        stub_time.advance(Duration::from_secs(61));

        // Updating to 250 should be allowed, since the limit should be invalidated
        cm.update_max_ts(TimeStamp::new(250), "test_source".to_string())
            .unwrap();
        assert_eq!(cm.max_ts().into_inner(), 250);
    }

    #[test]
    #[should_panic(expected = "invalid max_ts update")]
    fn test_panic_on_invalid_max_ts_enabled() {
        let mut stub_pd = MockTsoProvider::new();
        stub_pd
            .expect_get_tso()
            .return_once(|| ready(Ok(201.into())).boxed());
        let stub_pd = Arc::new(stub_pd);
        let cm = ConcurrencyManager::new_with_config(
            TimeStamp::new(100),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            Some(stub_pd),
            Duration::ZERO,
            false,
        );

        cm.set_max_ts_limit(TimeStamp::new(200));

        // should panic
        cm.update_max_ts(TimeStamp::new(250), "test_source".to_string())
            .unwrap();
    }

    #[test]
    fn test_update_max_ts_without_limit() {
        let cm = ConcurrencyManager::new(TimeStamp::new(100));

        cm.update_max_ts(TimeStamp::new(500), "test_source".to_string())
            .unwrap();
        assert_eq!(cm.max_ts().into_inner(), 500);
    }

    #[test]
    fn test_pd_tso_jump_not_panic() {
        let mut stub_pd = MockTsoProvider::new();
        // The double check procedure gets latest_ts=300 from TSO
        stub_pd
            .expect_get_tso()
            .return_once(|| ready(Ok(300.into())).boxed());
        let stub_pd = Arc::new(stub_pd);
        let cm = ConcurrencyManager::new_with_config(
            TimeStamp::new(100),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            Some(stub_pd.clone()),
            Duration::ZERO,
            false,
        );

        cm.set_max_ts_limit(TimeStamp::new(200));
        // PD TSO jumps from 100 to 300
        cm.update_max_ts(TimeStamp::new(300), "test_source".to_string())
            .unwrap();
    }

    #[test]
    fn test_do_not_panic_under_pd_tso_jump_and_network_partition() {
        let mut stub_pd = MockTsoProvider::new();
        // Network partition between PD and TiKV
        stub_pd
            .expect_get_tso()
            .return_once(|| std::future::pending().boxed());
        let stub_pd = Arc::new(stub_pd);
        let cm = ConcurrencyManager::new_with_config(
            TimeStamp::new(100),
            DEFAULT_LIMIT_VALID_DURATION,
            ActionOnInvalidMaxTs::Panic,
            Some(stub_pd.clone()),
            Duration::ZERO,
            false,
        );
        cm.set_max_ts_limit(200.into());

        // PD TSO jumps from 100 to 300
        cm.update_max_ts(TimeStamp::new(300), "test_source".to_string())
            .unwrap();
    }
}
