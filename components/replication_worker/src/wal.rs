// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp, collections::VecDeque, sync::Arc, time::Duration};

use chrono::NaiveDateTime;
use collections::{HashMap, HashMapExt};
use kvengine::dfs::S3Fs;
use kvproto::metapb;
use merged_engine::StoreProgress;
use native_br::{common::get_all_incremental_backups, wal::AssembledWalData};
use parking_lot::Mutex;
use pd_client::{util::get_all_stores_except_tiflash_async, PdClient};
use protobuf::Message;
use rfengine::service_worker::WalProgress;
use security::HttpClient;
use tikv_util::{box_err, box_try, box_try_join, debug, error, info, time::Instant, warn};
use tokio::task::JoinSet;
use txn_types::TimeStamp;

use crate::{
    metrics::REP_FEATCH_WAL_TARGET_COUNTER,
    util::{send_request_to_store, ArcTimeStamp},
    Error, ReplicationWorkerConfig, Result,
};

const MAX_PENDING_TARGETS: usize = 64;

// The minimal target time span to avoid fetch the same backup and dead loop.
const MIN_TARGET_TIME_SPAN: Duration = Duration::from_secs(3);

// None: When the store is not ready.
pub(crate) type StoreWalProgresses = HashMap<u64 /* store_id */, Option<StoreProgress>>;

#[derive(Debug)]
pub(crate) struct StoreTargetAndLag {
    pub(crate) target: Option<StoreProgress>,
    pub(crate) epoch_lag: u32,
    pub(crate) offset_lag: i64, // Can be negative.
}

impl StoreTargetAndLag {
    pub(crate) fn compare(&self, other: &Self) -> cmp::Ordering {
        self.epoch_lag
            .cmp(&other.epoch_lag)
            .then_with(|| self.offset_lag.cmp(&other.offset_lag))
    }
}

#[derive(Clone, Default)]
pub(crate) struct WalProgressTargets {
    queue: Arc<Mutex<VecDeque<(TimeStamp, StoreWalProgresses)>>>,
}

impl WalProgressTargets {
    pub(crate) fn push_back(&self, target: (TimeStamp, StoreWalProgresses)) {
        // TODO: limit the queue length.
        self.queue.lock().push_back(target);
    }

    pub(crate) fn pop_front(&self) -> Option<(TimeStamp, StoreWalProgresses)> {
        self.queue.lock().pop_front()
    }

    pub(crate) fn front(&self) -> Option<(TimeStamp, StoreWalProgresses)> {
        self.queue.lock().front().cloned()
    }

    pub(crate) fn back(&self) -> Option<(TimeStamp, StoreWalProgresses)> {
        self.queue.lock().back().cloned()
    }

    pub(crate) fn len(&self) -> usize {
        self.queue.lock().len()
    }
}

pub(crate) struct WalProgressFetcher {
    pd: Arc<dyn PdClient>,
    synced_target_ts: ArcTimeStamp,
    timeout: Duration,
    tolerate_store_err: bool,
    thread_pool: tokio::runtime::Handle,
    fs: Arc<S3Fs>,
    http_client: HttpClient,

    skip_store_addr_keywords: Vec<String>,

    /// The maximum time span of a target since the last one.
    ///
    /// Time span exceed this limit will not be safe. We would miss the
    /// stores scale up then down during this period.
    ///
    /// As the targets fetched from rfengine are always of the current time, if
    /// the last target is too old, target will be fetched from backup.
    max_target_time_span: Duration,

    fetch_wal_target_from_backup: bool,
}

impl WalProgressFetcher {
    pub(crate) fn run(
        pd: Arc<dyn PdClient>,
        synced_target_ts: ArcTimeStamp,
        timeout: Duration,
        config: &ReplicationWorkerConfig,
        thread_pool: tokio::runtime::Handle,
        fs: Arc<S3Fs>,
        targets: WalProgressTargets,
    ) {
        let interval = config.sync_interval.0;
        let fetcher = Arc::new(Self::new(
            pd,
            synced_target_ts,
            timeout,
            config.tolerate_store_err,
            thread_pool.clone(),
            fs.clone(),
            config.skip_store_addr_keywords.clone(),
            config.max_wal_target_time_span.0,
            config.fetch_wal_target_from_backup,
        ));
        thread_pool.spawn(async move {
            loop {
                let start_time = Instant::now_coarse();

                match fetcher.fetch_target_ts_and_progress(&targets).await {
                    Ok(Some((ts, progress))) => {
                        targets.push_back((ts, progress));
                    }
                    Ok(None) => {
                        REP_FEATCH_WAL_TARGET_COUNTER
                            .with_label_values(&["none", ""])
                            .inc();
                    }
                    Err(err) => {
                        error!("fetch_target_ts_and_progress: failed: {:?}", err);
                        REP_FEATCH_WAL_TARGET_COUNTER
                            .with_label_values(&["error", ""])
                            .inc();
                    }
                }

                let elapsed = start_time.saturating_elapsed();
                tokio::time::sleep(interval.saturating_sub(elapsed)).await;
            }
        });
    }

    fn new(
        pd: Arc<dyn PdClient>,
        synced_target_ts: ArcTimeStamp,
        timeout: Duration,
        tolerate_store_err: bool,
        thread_pool: tokio::runtime::Handle,
        fs: Arc<S3Fs>,
        skip_store_addr_keywords: Vec<String>,
        max_target_time_span: Duration,
        fetch_wal_target_from_backup: bool,
    ) -> Self {
        let http_client = pd
            .get_security_mgr()
            .http_client(hyper::Client::builder())
            .unwrap();
        Self {
            pd,
            synced_target_ts,
            timeout,
            tolerate_store_err,
            http_client,
            thread_pool,
            fs,
            skip_store_addr_keywords,
            max_target_time_span,
            fetch_wal_target_from_backup,
        }
    }

    fn tolerate_store_err(&self) -> usize {
        self.tolerate_store_err as usize
    }

    async fn fetch_target_ts_and_progress(
        self: &Arc<Self>,
        targets: &WalProgressTargets,
    ) -> Result<Option<(TimeStamp, StoreWalProgresses)>> {
        if targets.len() >= MAX_PENDING_TARGETS {
            debug!(
                "WalProgressFetcher: skip fetch, too many pending targets: {}",
                targets.len()
            );
            REP_FEATCH_WAL_TARGET_COUNTER
                .with_label_values(&["warn", "too_many_pending"])
                .inc();
            return Ok(None);
        }

        let last_target_ts = if let Some(last_target) = targets.back() {
            last_target.0
        } else {
            self.synced_target_ts.get()
        };
        debug_assert!(!last_target_ts.is_zero());

        if self.should_fetch_from_backup(last_target_ts) {
            self.fetch_from_backup(last_target_ts).await
        } else {
            self.fetch_from_rfengine(last_target_ts)
                .await
                .map(|x| Some(x))
        }
    }

    fn should_fetch_from_backup(&self, last_target_ts: TimeStamp) -> bool {
        self.fetch_wal_target_from_backup
            && TimeStamp::now()
                .physical()
                .saturating_sub(last_target_ts.physical())
                >= self.max_target_time_span.as_millis() as u64
    }

    async fn fetch_from_rfengine(
        self: &Arc<Self>,
        last_target_ts: TimeStamp,
    ) -> Result<(TimeStamp, StoreWalProgresses)> {
        let ori_stores = get_all_stores_except_tiflash_async(self.pd.as_ref()).await?;
        let stores = filter_stores(&self.skip_store_addr_keywords, ori_stores);
        let target_ts = self.pd.get_min_tso().await?;

        let mut errors = vec![];
        let mut progresses = HashMap::with_capacity(stores.len());
        let mut join_set = JoinSet::new();
        for store in stores {
            let fetcher = self.clone();
            join_set.spawn_on(
                async move {
                    let res = fetcher.track_store_wal_progress(&store, target_ts).await;
                    (store.id, res)
                },
                &self.thread_pool,
            );
        }

        while let Some(task) = join_set.join_next().await {
            let (store_id, res) = box_try_join!(task);
            match res {
                Ok(wal_progress) => {
                    progresses.insert(
                        store_id,
                        Some(StoreProgress {
                            store_id,
                            epoch: wal_progress.epoch,
                            offset: wal_progress.offset,
                        }),
                    );
                }
                Err(err) => {
                    warn!("track_store_wal_progress: failed: {:?}", err; "store" => store_id);
                    progresses.insert(store_id, None);
                    errors.push(err);
                }
            }
        }

        if errors.len() > self.tolerate_store_err() {
            return Err(errors.pop().unwrap());
        }

        debug!("WalProgressFetcher: fetched from rfengine";
            "target_ts" => ?target_ts,
            "last_target_ts" => ?last_target_ts,
            "progresses" => ?progresses,
        );
        REP_FEATCH_WAL_TARGET_COUNTER
            .with_label_values(&["ok", "from_rfengine"])
            .inc();
        Ok((target_ts, progresses))
    }

    async fn track_store_wal_progress(
        &self,
        store: &metapb::Store,
        ts: TimeStamp,
    ) -> Result<StoreProgress> {
        let security_mgr = self.pd.get_security_mgr();
        let uri = security_mgr
            .build_uri(format!(
                "{}/rfengine/track_wal_progress",
                &store.status_address
            ))
            .unwrap();
        let track_req = cloud_server::TrackWalProgressRequest {
            ts: ts.into_inner(),
        };
        let req = http::Request::post(&uri)
            .body(serde_json::to_vec(&track_req).unwrap().into())
            .unwrap();
        let (status, data) = send_request_to_store(req, &self.http_client, self.timeout).await?;
        if !status.is_success() {
            let err_str = String::from_utf8_lossy(&data);
            return Err(box_err!("track_store_wal_progress: {}", err_str));
        }
        let progress: WalProgress = serde_json::from_slice(&data).map_err(|e| -> Error {
            box_err!(
                "track_store_wal_progress: decode error: {}, store {}",
                e,
                store.id
            )
        })?;
        debug_assert_ne!(progress.offset, 0); // 0 will be conflict with "read to end" during dump WAL.
        Ok(StoreProgress {
            store_id: store.id,
            epoch: progress.epoch,
            offset: progress.offset,
        })
    }

    async fn fetch_from_backup(
        self: &Arc<Self>,
        last_target_ts: TimeStamp,
    ) -> Result<Option<(TimeStamp, StoreWalProgresses)>> {
        // Fallback 3s as start time of `get_all_incremental_backups` is exclusive.
        let mut time_span = cmp::max(
            self.max_target_time_span
                .saturating_sub(Duration::from_secs(3)),
            MIN_TARGET_TIME_SPAN,
        );
        loop {
            let timestamp_ms = last_target_ts.physical() as i64 + time_span.as_millis() as i64;
            let start_datetime = NaiveDateTime::from_timestamp_millis(timestamp_ms).unwrap();
            let (files, _) = box_try!(
                get_all_incremental_backups(
                    &self.fs,
                    &start_datetime.date(),
                    Some(&start_datetime.time()),
                    1
                )
                .await
            );
            let Some(backup_file) = files.into_iter().next() else {
                warn!("WalProgressFetcher: no backup"; "last_target_ts" => ?last_target_ts, "start_datetime" => ?start_datetime);
                REP_FEATCH_WAL_TARGET_COUNTER
                    .with_label_values(&["warn", "no_backup"])
                    .inc();
                return Ok(None);
            };
            let full_path = backup_file.full_path(&self.fs.get_prefix());
            let object = box_try!(
                self.fs
                    .get_object(
                        full_path.clone(),
                        full_path.clone(),
                        engine_traits::GetObjectOptions::default()
                    )
                    .await
            );
            let mut meta = rfenginepb::ClusterBackupMeta::new();
            box_try!(meta.merge_from_bytes(&object));

            // The `backup_ts` must be larger than `last_target_ts`. See
            // `IncrementalBackupFile::from_backup_ts`.
            if !meta.is_lightweight || meta.backup_ts <= last_target_ts.into_inner() {
                // Will dead loop here.
                // Blacklist the backup and try another ?
                error!("WalProgressFetcher: invalid backup meta";
                    "backup" => backup_file.name(), "meta" => %meta,
                    "last_target_ts" => ?last_target_ts,
                );
                debug_assert!(false);
                REP_FEATCH_WAL_TARGET_COUNTER
                    .with_label_values(&["fatal", "invalid_backup"])
                    .inc();
                return Err(box_err!("invalid backup meta"));
            }

            if meta.safe_ts > last_target_ts.into_inner() {
                // Try previous backup.
                let origin_span = time_span;
                time_span = origin_span.saturating_sub(origin_span / 2);
                if time_span < MIN_TARGET_TIME_SPAN {
                    error!("WalProgressFetcher: no valid backup found, safe_ts always > last_target_ts";
                        "backup" => backup_file.name(), "meta" => %meta,
                        "last_target_ts" => ?last_target_ts,
                    );
                    // Nothing to do, and the replication will stop.
                    // Should send an alarm.
                    REP_FEATCH_WAL_TARGET_COUNTER
                        .with_label_values(&["fatal", "no_valid_backup"])
                        .inc();
                    return Err(Error::NoValidBackup("invalid safe_ts".into()));
                }
                warn!("WalProgressFetcher: backup safe_ts too large, retry";
                    "backup" => backup_file.name(), "meta" => %meta,
                    "origin_span" => ?origin_span, "new_span" => ?time_span);
                REP_FEATCH_WAL_TARGET_COUNTER
                    .with_label_values(&["warn", "retry_previous_backup"])
                    .inc();
                continue;
            }

            let stores = meta.get_stores();
            let mut progresses = HashMap::with_capacity(stores.len() + meta.tolerated_err as usize);
            if meta.tolerated_err > 0 {
                let error_stores = meta.get_tolerated_err_stores();
                if error_stores.len() == meta.tolerated_err as usize {
                    for &store_id in error_stores {
                        progresses.insert(store_id, None);
                    }
                } else {
                    // Backward compatibility. Use fake store id.
                    for i in 0..meta.tolerated_err as u64 {
                        progresses.insert(u64::MAX - i, None);
                    }
                }
            }

            for store in stores {
                progresses.insert(
                    store.store_id,
                    Some(StoreProgress {
                        store_id: store.store_id,
                        epoch: store.epoch,
                        offset: store.offset,
                    }),
                );
            }

            let target_ts = TimeStamp::new(meta.backup_ts);
            info!("WalProgressFetcher: fetched from backup";
                "backup" => backup_file.name(),
                "target_ts" => ?target_ts,
                "last_target_ts" => ?last_target_ts,
                "safe_ts" => ?TimeStamp::new(meta.safe_ts),
                "progresses" => ?progresses,
            );
            REP_FEATCH_WAL_TARGET_COUNTER
                .with_label_values(&["ok", "from_backup"])
                .inc();
            return Ok(Some((target_ts, progresses)));
        }
    }
}

#[derive(Default)]
pub(crate) struct WalCache {
    inner: HashMap<u64 /* store_id */, Option<(u32 /* epoch_id */, AssembledWalData)>>,
}

impl WalCache {
    pub(crate) fn get_mut(&mut self, store_id: u64, epoch: u32) -> Option<&mut AssembledWalData> {
        let entry = self.inner.get_mut(&store_id)?.as_mut()?;
        if entry.0 != epoch {
            debug_assert!(false);
            None
        } else {
            Some(&mut entry.1)
        }
    }

    pub(crate) fn insert(&mut self, store_id: u64, epoch: u32, wal_data: AssembledWalData) {
        self.inner.insert(store_id, Some((epoch, wal_data)));
    }

    pub(crate) fn remove_cache(&mut self, store_id: u64) {
        if let Some(entry) = self.inner.get_mut(&store_id) {
            entry.take();
        }
    }

    pub(crate) fn contains_store(&self, store_id: u64) -> bool {
        self.inner.contains_key(&store_id)
    }
}

#[derive(Debug)]
pub(crate) enum UpdateWalResult {
    Finished { wal_size: u64 },
    NotFinished { wal_size: u64 },
}

impl UpdateWalResult {
    pub(crate) fn metric_label(&self) -> &'static str {
        match self {
            Self::Finished { .. } => "finished",
            Self::NotFinished { .. } => "not_finished",
        }
    }
}

fn filter_stores(
    skip_store_addr_keywords: &[String],
    stores: Vec<metapb::Store>,
) -> Vec<metapb::Store> {
    if skip_store_addr_keywords.is_empty() {
        return stores;
    }
    stores
        .into_iter()
        .filter(|store| {
            // Store address NOT contains ANY keyword.
            !skip_store_addr_keywords
                .iter()
                .any(|keyword| store.get_address().contains(keyword))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_filter_stores() {
        let store_addrs = vec![
            "tikv-p0-tikv-0",
            "tikv-p1-tikv-0",
            "tikv-poc-p0-tikv-0",
            "tikv-poc-p1-tikv-0",
            "tikv-poc-p2-tikv-0",
            "tikv-p2-tikv-0",
            "tikv-hot-p0-tikv-0",
            "tikv-hot-p1-tikv-0",
            "tikv-hot-p2-tikv-0",
        ];
        let stores = store_addrs
            .into_iter()
            .enumerate()
            .map(|(i, addr)| {
                let mut store = metapb::Store::default();
                store.set_id(i as u64);
                store.set_address(addr.to_string());
                store
            })
            .collect::<Vec<_>>();

        let skip_keywords = vec!["poc".to_string(), "hot".to_string()];
        let filtered_stores = filter_stores(&skip_keywords, stores);
        let filtered_addrs: Vec<&str> = filtered_stores
            .iter()
            .map(|store| store.get_address())
            .collect();
        let expected_addrs = vec!["tikv-p0-tikv-0", "tikv-p1-tikv-0", "tikv-p2-tikv-0"];
        assert_eq!(filtered_addrs, expected_addrs);
    }
}
