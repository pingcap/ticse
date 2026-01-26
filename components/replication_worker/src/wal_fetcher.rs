// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use collections::{HashMap, HashMapEntry, HashMapExt};
use http::StatusCode;
use kvengine::dfs::Dfs;
use merged_engine::StoreProgress;
use native_br::{
    common::{
        CollectWalChunksContext, TempLocalObject, assemble_wal_chunks,
        collect_wal_chunks_with_retry,
    },
    error::Error as BrError,
    wal::AssembledWalData,
};
use parking_lot::Mutex;
use pd_client::{PdClient, util::get_all_stores_except_tiflash_async};
use rfengine::MIN_EPOCH_ROTATE_LEN;
use tikv_util::{box_err, box_try, info, warn};
use tokio::sync::{
    mpsc::{self, error::TryRecvError},
    watch,
};
use txn_types::TimeStamp;

use crate::{
    Error, ReplicationWorkerConfig, Result,
    error::error_label,
    metrics::*,
    util::send_request_to_store_with_writer,
    wal::{
        StoreTargetAndLag, StoreWalProgresses, UpdateWalError, WalTarget, WalTargetFetcher,
        WalTargetFetcherHandle, WalTargetReceiver, wal_target_channel,
    },
    wal_spool::{TempLocalObjectWriter, create_temp_wal_spool_object, spool_dir_for_store},
};

const FETCH_WAL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestFetchPhase {
    Init,
    Appended,
    Synced,
}

#[derive(Clone, Debug)]
pub(crate) enum WalFetcherRequest {
    Fetch {
        phase: RequestFetchPhase,
        store_progresses: Vec<StoreProgress>,
        advanced_target_ts: Option<TimeStamp>,
    },
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WalFetchSource {
    Store,
    Dfs,
}

impl WalFetchSource {
    fn as_str(&self) -> &'static str {
        match self {
            WalFetchSource::Store => "store",
            WalFetchSource::Dfs => "dfs",
        }
    }
}

pub(crate) enum FetchedWalItem {
    Wal {
        store_id: u64,
        epoch: u32,
        start_off: u64,
        end_off: u64,
        rotate: bool,
        size: u64,
        source: WalFetchSource,
        data: FetchedWalData,
    },
    ForceAdvance {
        store_id: u64,
        epoch: u32,
        offset: u64,
    },
}

pub(crate) enum FetchedWalData {
    Spool(TempLocalObject),
    SharedSpool(SharedWal),
}

pub(crate) type SharedWal = Arc<Mutex<AssembledWalData>>;

pub(crate) struct FetchedWalsBatch {
    pub(crate) items: Vec<FetchedWalItem>,
    pub(crate) advance_to: Option<TimeStamp>,
}

pub(crate) struct WalFetcherHandle {
    request_tx: mpsc::UnboundedSender<WalFetcherRequest>,
    wals_batch_rx: mpsc::UnboundedReceiver<FetchedWalsBatch>,
    join_handle: tokio::task::JoinHandle<()>,

    stop_tx: watch::Sender<bool>,
    target_fetcher: WalTargetFetcherHandle,
}

impl WalFetcherHandle {
    pub(crate) fn request_tx(&self) -> &mpsc::UnboundedSender<WalFetcherRequest> {
        &self.request_tx
    }

    pub(crate) fn try_recv_batch(&mut self) -> Result<Option<FetchedWalsBatch>> {
        match self.wals_batch_rx.try_recv() {
            Ok(batch) => Ok(Some(batch)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(Error::Stopped("WalFetcher stopped".into())),
        }
    }

    pub(crate) async fn shutdown(self) {
        let _ = self.request_tx.send(WalFetcherRequest::Stop);
        let _ = self.stop_tx.send(true);

        let join_res = self.join_handle.await;

        self.target_fetcher.wait().await;

        if let Err(err) = join_res
            && err.is_panic()
        {
            panic!("WalFetcher panic: {err:?}");
        }
    }
}

pub(crate) fn spawn_wal_fetcher(
    pd: Arc<dyn PdClient>,
    fs: Arc<dyn Dfs>,
    http_client: Arc<security::HttpClient>,
    worker_dir: PathBuf,
    synced_target_ts: TimeStamp,
    config: &ReplicationWorkerConfig,
    handle: tokio::runtime::Handle,
) -> WalFetcherHandle {
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    let (wals_batch_tx, wals_batch_rx) = mpsc::unbounded_channel();

    let (target_tx, target_rx) = wal_target_channel();
    let (stop_tx, stop_rx) = watch::channel(false);
    let target_fetcher = WalTargetFetcher::spawn(
        pd.clone(),
        synced_target_ts,
        config,
        handle.clone(),
        fs.clone(),
        target_tx,
        stop_rx.clone(),
    );

    let io = Arc::new(RealWalFetcherIo::new(
        pd.clone(),
        fs,
        http_client,
        worker_dir.clone(),
    ));

    let wal_config = &config.wal;
    let fetcher = WalFetcher::new(
        io,
        pd,
        worker_dir,
        target_rx,
        wal_config.tolerate_store_err as usize,
        wal_config.update_stores_wal_size_limit.as_memory_size(),
        wal_config.tikv_rfengine_wal_size.0,
        wal_config.max_fetch_concurrency,
        wals_batch_tx,
        request_rx,
        stop_rx,
    );
    let join_handle = handle.spawn(fetcher.run());

    WalFetcherHandle {
        request_tx,
        wals_batch_rx,
        join_handle,
        stop_tx,
        target_fetcher,
    }
}

struct ActiveTarget {
    ts: TimeStamp,
    store_targets: StoreWalProgresses,
    rr_cursor: usize,
    store_status_addr: HashMap<u64, String>,
    errors: HashMap<u64, UpdateWalError>,
}

impl ActiveTarget {
    fn store_count(&self) -> usize {
        self.store_targets.len()
    }
}

#[async_trait]
trait WalFetcherIo: Send + Sync {
    async fn fetch_from_store(
        &self,
        store_id: u64,
        status_address: &str,
        epoch_id: u32,
        start_off: u64,
        end_off: u64,
        spool_dir: &Path,
    ) -> Result<(StatusCode, TempLocalObject, u64 /* read_len */)>;

    async fn fetch_from_dfs(
        &self,
        store_id: u64,
        epoch_id: u32,
        target: StoreProgress,
    ) -> Result<(
        SharedWal,
        u64,  // end_off
        bool, // rotate
    )>;
}

struct RealWalFetcherIo {
    inner: Arc<RealWalFetcherIoInner>,
}

#[derive(Default)]
struct WalCache {
    inner: HashMap<u64 /* store_id */, Option<(u32 /* epoch_id */, SharedWal)>>,
}

impl WalCache {
    fn ensure_store(&mut self, store_id: u64) {
        self.inner.entry(store_id).or_insert(None);
    }

    fn get(&self, store_id: u64, epoch: u32) -> Option<SharedWal> {
        let entry = self.inner.get(&store_id)?.as_ref()?;
        if entry.0 != epoch {
            return None;
        }
        Some(entry.1.clone())
    }

    fn put(&mut self, store_id: u64, epoch: u32, wal_data: SharedWal) {
        self.inner.insert(store_id, Some((epoch, wal_data)));
    }

    fn remove_cache(&mut self, store_id: u64) {
        if let Some(entry) = self.inner.get_mut(&store_id) {
            entry.take();
        }
    }

    fn contains_store(&self, store_id: u64) -> bool {
        self.inner.contains_key(&store_id)
    }
}

impl RealWalFetcherIo {
    fn new(
        pd: Arc<dyn PdClient>,
        fs: Arc<dyn Dfs>,
        http_client: Arc<security::HttpClient>,
        worker_dir: PathBuf,
    ) -> Self {
        Self {
            inner: Arc::new(RealWalFetcherIoInner {
                pd,
                fs,
                http_client,
                worker_dir,
                wal_cache: Mutex::new(WalCache::default()),
            }),
        }
    }

    fn store_cache_dir(&self, store_id: u64) -> PathBuf {
        self.inner
            .worker_dir
            .join(store_id.to_string())
            .join("cache")
    }

    fn take_or_fetch_epoch_wal_from_dfs(&self, store_id: u64, epoch_id: u32) -> Result<SharedWal> {
        if let Some(wal) = self.inner.wal_cache.lock().get(store_id, epoch_id) {
            return Ok(wal);
        }

        let cache_dir = self.store_cache_dir(store_id);
        if !self.inner.wal_cache.lock().contains_store(store_id) {
            box_try!(std::fs::create_dir_all(&cache_dir));
            self.inner.wal_cache.lock().ensure_store(store_id);
        }

        let collect_ctx = CollectWalChunksContext {
            pd_client: self.inner.pd.clone(),
            dfs: self.inner.fs.clone(),
            store_id,
            complete_wal_chunks: true,
            fetch_wal_timeout: FETCH_WAL_TIMEOUT,
            cache_dir: Some(cache_dir),
            wal_chunks_cache: None,
            retry_for_wal_chunk_integrity_error: false,
        };
        let tag = format!("{}:{}", store_id, epoch_id);
        let (chunks, online_chunk, has_last_chunk) =
            collect_wal_chunks_with_retry(&tag, &collect_ctx, epoch_id, epoch_id, u64::MAX)?;
        debug_assert!(online_chunk.is_none());
        debug_assert!(has_last_chunk);

        let mut epoch_wal = assemble_wal_chunks(chunks, false)?;
        epoch_wal.freeze();
        let wal_data = Arc::new(Mutex::new(epoch_wal));
        self.inner
            .wal_cache
            .lock()
            .put(store_id, epoch_id, wal_data.clone());
        Ok(wal_data)
    }
}

struct RealWalFetcherIoInner {
    pd: Arc<dyn PdClient>,
    fs: Arc<dyn Dfs>,
    http_client: Arc<security::HttpClient>,
    worker_dir: PathBuf,
    wal_cache: Mutex<WalCache>,
}

#[async_trait]
impl WalFetcherIo for RealWalFetcherIo {
    async fn fetch_from_store(
        &self,
        store_id: u64,
        status_address: &str,
        epoch_id: u32,
        start_off: u64,
        end_off: u64,
        spool_dir: &Path,
    ) -> Result<(StatusCode, TempLocalObject, u64)> {
        let security_mgr = self.inner.pd.get_security_mgr();
        let uri = security_mgr
            .build_uri(format!(
                "{}/rfengine/wal_chunk?epoch_id={}&start_off={}&end_off={}",
                status_address, epoch_id, start_off, end_off
            ))
            .unwrap();
        let req = http::Request::get(uri).body(hyper::Body::empty()).unwrap();

        let (status, writer, read_len) = send_request_to_store_with_writer(
            req,
            self.inner.http_client.as_ref(),
            FETCH_WAL_TIMEOUT,
            || {
                let obj = create_temp_wal_spool_object(spool_dir, store_id, epoch_id, start_off)?;
                Ok(TempLocalObjectWriter::new(obj))
            },
        )
        .await?;

        let mut obj = writer.into_inner();
        obj.close();
        Ok((status, obj, read_len))
    }

    async fn fetch_from_dfs(
        &self,
        store_id: u64,
        epoch_id: u32,
        target: StoreProgress,
    ) -> Result<(SharedWal, u64, bool)> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || -> Result<(SharedWal, u64, bool)> {
            let io = RealWalFetcherIo { inner };

            let wal_data = io.take_or_fetch_epoch_wal_from_dfs(store_id, epoch_id)?;
            let wal_len = { wal_data.lock().len() };
            let end_off = if epoch_id == target.epoch {
                target.offset
            } else {
                wal_len
            };
            let rotate = end_off == wal_len; // `wal_data` must be a complete epoch.

            // Keep the per-store epoch cache unless we are sure this epoch is complete.
            if rotate {
                io.inner.wal_cache.lock().remove_cache(store_id);
            }

            Ok((wal_data, end_off, rotate))
        })
        .await
        .map_err(|e| -> Error { box_err!("fetch wal from dfs task join failed: {:?}", e) })?
    }
}

struct WalFetcher {
    io: Arc<dyn WalFetcherIo>,
    pd: Arc<dyn PdClient>,
    worker_dir: PathBuf,
    target_rx: WalTargetReceiver,

    tolerate_store_err: usize,
    max_bytes_per_batch: u64,
    max_single_fetch_bytes: u64,
    max_fetch_concurrency: usize,

    wals_batch_tx: mpsc::UnboundedSender<FetchedWalsBatch>,
    request_rx: mpsc::UnboundedReceiver<WalFetcherRequest>,
    stop_rx: watch::Receiver<bool>,

    active: Option<ActiveTarget>,
    /// True once a batch has been emitted and must not be followed by another
    /// batch until the replication worker reports a successful
    /// `sync_merged` via `RequestFetchPhase::Synced`.
    ///
    /// This is the key backpressure boundary: the fetch stage must not get
    /// ahead of the apply stage, otherwise the fetcher can compute
    /// overlapping `(start_off, end_off)` ranges (because
    /// it hasn't observed apply feedback yet), which will trigger
    /// `MergedEngine::update_wal` `StoreProgressMismatch` on apply.
    batch_inflight: bool,
    store_progresses: HashMap<u64, StoreProgress>,
}

impl WalFetcher {
    fn new(
        io: Arc<dyn WalFetcherIo>,
        pd: Arc<dyn PdClient>,
        worker_dir: PathBuf,
        target_rx: WalTargetReceiver,
        tolerate_store_err: usize,
        max_bytes_per_batch: u64,
        max_single_fetch_bytes: u64,
        max_fetch_concurrency: usize,
        wals_batch_tx: mpsc::UnboundedSender<FetchedWalsBatch>,
        request_rx: mpsc::UnboundedReceiver<WalFetcherRequest>,
        stop_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            io,
            pd,
            worker_dir,
            target_rx,
            tolerate_store_err,
            max_bytes_per_batch,
            max_single_fetch_bytes,
            max_fetch_concurrency: max_fetch_concurrency.max(1),
            wals_batch_tx,
            request_rx,
            stop_rx,
            active: None,
            batch_inflight: false,
            store_progresses: HashMap::default(),
        }
    }

    async fn run(mut self) {
        while let Some(req) = self.request_rx.recv().await {
            match req {
                WalFetcherRequest::Fetch {
                    phase,
                    store_progresses,
                    advanced_target_ts,
                } => match self
                    .handle_fetch_request(phase, store_progresses, advanced_target_ts)
                    .await
                {
                    Ok(()) => {}
                    Err(Error::Stopped(msg)) => {
                        info!("WalFetcher exit"; "cause" => msg);
                        return;
                    }
                    Err(err) => {
                        warn!("WalFetcher: handle request failed: {:?}", err);
                    }
                },
                WalFetcherRequest::Stop => {
                    info!("WalFetcher exit");
                    return;
                }
            }
        }
    }

    async fn handle_fetch_request(
        &mut self,
        phase: RequestFetchPhase,
        store_progresses: Vec<StoreProgress>,
        advanced_target_ts: Option<TimeStamp>,
    ) -> Result<()> {
        self.merge_store_progresses(store_progresses);

        if phase == RequestFetchPhase::Synced {
            self.batch_inflight = false;
            if let Some(ts) = advanced_target_ts {
                if self.active.as_ref().is_some_and(|t| t.ts == ts) {
                    self.active = None;
                }
            }
        }

        match phase {
            RequestFetchPhase::Init => {
                if self.batch_inflight {
                    return Ok(());
                }
                self.ensure_active_target().await?;
                self.emit_next_batch().await
            }
            RequestFetchPhase::Synced => {
                self.ensure_active_target().await?;
                self.emit_next_batch().await
            }
            RequestFetchPhase::Appended => Ok(()),
        }
    }

    fn merge_store_progresses(&mut self, progresses: Vec<StoreProgress>) {
        for p in progresses {
            match self.store_progresses.entry(p.store_id) {
                HashMapEntry::Occupied(mut e) => {
                    if p.epoch > e.get().epoch
                        || (p.epoch == e.get().epoch && p.offset > e.get().offset)
                    {
                        e.insert(p);
                    }
                }
                HashMapEntry::Vacant(e) => {
                    e.insert(p);
                }
            }
        }
    }

    async fn ensure_active_target(&mut self) -> Result<()> {
        if self.active.is_some() {
            return Ok(());
        }
        loop {
            tokio::select! {
                item = self.target_rx.recv() => {
                    match item {
                        Some(WalTarget { ts, store_targets }) => {
                            let store_status_addr = self.refresh_store_status_address_map().await?;
                            self.active = Some(ActiveTarget {
                                ts,
                                store_targets,
                                rr_cursor: 0,
                                store_status_addr,
                                errors: HashMap::default(),
                            });
                            return Ok(());
                        }
                        None => return Err(Error::Stopped("WalTargetFetcher stopped".into())),
                    }
                }
                _ = tokio::time::sleep(Duration::from_secs(10)) => {
                    warn!("WalFetcher: no target");
                }
            };
        }
    }

    async fn refresh_store_status_address_map(&self) -> Result<HashMap<u64, String>> {
        let mut stop_rx = self.stop_rx.clone();
        let mut retry_backoff = Duration::from_millis(200);
        let max_backoff = Duration::from_secs(5);
        loop {
            if *stop_rx.borrow() {
                return Err(Error::Stopped("WalFetcher stopped".into()));
            }

            let stores = tokio::select! {
                res = get_all_stores_except_tiflash_async(self.pd.as_ref(), true) => res,
                res = stop_rx.changed() => {
                    if res.is_err() || *stop_rx.borrow() {
                        return Err(Error::Stopped("WalFetcher stopped".into()));
                    }
                    continue;
                }
            };

            match stores {
                Ok(stores) => {
                    let mut map = HashMap::with_capacity(stores.len());
                    for store in stores {
                        map.insert(store.id, store.status_address);
                    }
                    return Ok(map);
                }
                Err(err) => {
                    warn!(
                        "WalFetcher: refresh store status address map failed: {:?}",
                        err
                    );
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(retry_backoff) => {}
                res = stop_rx.changed() => {
                    if res.is_err() || *stop_rx.borrow() {
                        return Err(Error::Stopped("WalFetcher stopped".into()));
                    }
                }
            }
            retry_backoff = retry_backoff.saturating_mul(2).min(max_backoff);
        }
    }

    fn effective_concurrency(&self, store_count: usize) -> usize {
        effective_concurrency(
            self.max_bytes_per_batch,
            self.max_single_fetch_bytes,
            self.max_fetch_concurrency,
            store_count,
        )
    }

    async fn emit_next_batch(&mut self) -> Result<()> {
        let Some(mut active) = self.active.take() else {
            debug_assert!(false);
            return Ok(());
        };

        let (mut items, decision) = self.build_batch(&mut active).await?;
        let advance_to = match decision {
            TargetDecision::Advance(target_ts) => {
                // Encode force-advances for errors with explicit targets.
                for err in active.errors.values() {
                    if let Some(target) = err.target
                        && err.err_is_force_advance_eligible()
                    {
                        items.push(FetchedWalItem::ForceAdvance {
                            store_id: target.store_id,
                            epoch: target.epoch,
                            offset: target.offset,
                        });
                    }
                }
                info!("WalFetcher: target finished"; "target_ts" => ?target_ts);
                Some(target_ts)
            }
            TargetDecision::Drop => {
                warn!("WalFetcher: drop target"; "target_ts" => ?active.ts);
                None
            }
            TargetDecision::Keep => {
                self.active = Some(active);
                None
            }
        };

        if let Err(err) = self
            .wals_batch_tx
            .send(FetchedWalsBatch { items, advance_to })
        {
            return Err(Error::Stopped(format!("send apply batch failed: {err}")));
        }

        self.batch_inflight = true;

        Ok(())
    }

    async fn build_batch(
        &mut self,
        active: &mut ActiveTarget,
    ) -> Result<(Vec<FetchedWalItem>, TargetDecision)> {
        if active.store_targets.is_empty() {
            // All stores are filter out.
            return Ok((Vec::new(), TargetDecision::Advance(active.ts)));
        }

        let effective_concurrency = self.effective_concurrency(active.store_count());
        let targets_and_lags =
            get_decreasing_stores_lag(&active.store_targets, &self.store_progresses);
        let selected = select_round_robin_stores(
            &targets_and_lags,
            effective_concurrency,
            &self.store_progresses,
            &active.store_targets,
            &mut active.rr_cursor,
        );

        let mut predicted = HashMap::default();
        predicted.extend(self.store_progresses.iter().map(|(&k, &v)| (k, v)));

        // Pre-fill target-none errors.
        for (&store_id, target) in &active.store_targets {
            if target.is_none() {
                active.errors.insert(
                    store_id,
                    UpdateWalError {
                        err: Error::StoreUnhealthy { store_id },
                        target: None,
                    },
                );
            }
        }

        // Target-level drop: store-unhealthy beyond tolerance cannot be recovered for
        // this target.
        let unhealthy_cnt = active
            .store_targets
            .values()
            .filter(|t| t.is_none())
            .count();
        if unhealthy_cnt > self.tolerate_store_err {
            // WAL target fetcher should not return such target.
            debug_assert!(false);
            return Ok((Vec::new(), TargetDecision::Drop));
        }

        let spool_dir_base = &self.worker_dir;
        let mut join_set = tokio::task::JoinSet::new();
        for store_id in selected {
            let Some(target) = active.store_targets.get(&store_id).copied().flatten() else {
                continue;
            };

            let current = predicted.get(&store_id).copied().unwrap_or(StoreProgress {
                store_id,
                epoch: 1,
                offset: 0,
            });
            if current >= target {
                active.errors.remove(&store_id);
                continue;
            }

            let store_status_addr = active.store_status_addr.get(&store_id).cloned();
            let io = self.io.clone();
            let spool_dir = spool_dir_for_store(spool_dir_base, store_id);
            join_set.spawn(async move {
                fetch_one_store(io, store_id, store_status_addr, current, target, spool_dir).await
            });
        }

        let mut items = Vec::new();
        while let Some(task) = join_set.join_next().await {
            match task {
                Ok(Ok(item)) => {
                    // Update predicted progress for finish decision.
                    if let FetchedWalItem::Wal {
                        store_id,
                        epoch,
                        end_off,
                        rotate,
                        ..
                    } = &item
                    {
                        let next = if *rotate {
                            StoreProgress {
                                store_id: *store_id,
                                epoch: epoch + 1,
                                offset: 0,
                            }
                        } else {
                            StoreProgress {
                                store_id: *store_id,
                                epoch: *epoch,
                                offset: *end_off,
                            }
                        };
                        predicted.insert(*store_id, next);
                        active.errors.remove(store_id);
                    }
                    items.push(item);
                }
                Ok(Err((store_id, target, err))) => {
                    warn!("WalFetcher: fetch failed: {:?}", err; "store" => store_id);
                    let eligible =
                        matches!(err, Error::BrError(BrError::WalChunkIntegrityError(_)));
                    active.errors.insert(
                        store_id,
                        UpdateWalError {
                            err,
                            target: eligible.then_some(target),
                        },
                    );
                }
                Err(join_err) if join_err.is_panic() => {
                    panic!("WalFetcher: fetch task panicked: {:?}", join_err);
                }
                Err(_join_err) => return Err(Error::Stopped("task cancelled".into())),
            }
        }

        // Decide whether the target can be advanced after applying this batch.
        let decision = decide_advance_to(
            active.ts,
            &active.store_targets,
            &predicted,
            &mut active.errors,
            self.tolerate_store_err,
        );
        Ok((items, decision))
    }
}

fn effective_concurrency(
    max_bytes_per_batch: u64,
    max_single_fetch_bytes: u64,
    max_fetch_concurrency: usize,
    store_count: usize,
) -> usize {
    let by_budget = if max_single_fetch_bytes == 0 {
        1
    } else {
        cmp::max(1, (max_bytes_per_batch / max_single_fetch_bytes) as usize)
    };
    cmp::min(
        cmp::min(by_budget, store_count.max(1)),
        max_fetch_concurrency.max(1),
    )
    .max(1)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetDecision {
    Advance(TimeStamp),
    Keep,
    Drop,
}

async fn fetch_one_store(
    io: Arc<dyn WalFetcherIo>,
    store_id: u64,
    store_status_addr: Option<String>,
    current: StoreProgress,
    target: StoreProgress,
    spool_dir: PathBuf,
) -> std::result::Result<FetchedWalItem, (u64, StoreProgress, Error)> {
    crate::metrics::REP_UPDATE_STORE_FETCH_INFLIGHT.inc();
    tikv_util::defer!({
        crate::metrics::REP_UPDATE_STORE_FETCH_INFLIGHT.dec();
    });
    let start_time = tikv_util::time::Instant::now_coarse();

    let store_id_str = store_id.to_string();
    let record_store_metrics = |result: &'static str| {
        crate::metrics::REP_UPDATE_STORE_COUNTER
            .with_label_values(&[&store_id_str, result])
            .inc();
        crate::metrics::REP_UPDATE_STORE_DURATION
            .with_label_values(&[&store_id_str])
            .observe(start_time.saturating_elapsed().as_secs_f64());
    };

    let (epoch_id, start_off) = (current.epoch, current.offset);
    let end_off = if epoch_id < target.epoch {
        0
    } else {
        target.offset
    };

    // Use DFS when store is missing or WAL is near overwritten.
    if store_status_addr.is_none()
        || epoch_id <= near_overwritten_epoch(target.epoch, MIN_EPOCH_ROTATE_LEN)
    {
        return match io.fetch_from_dfs(store_id, epoch_id, target).await {
            Ok((wal_data, effective_end_off, rotate)) => {
                let size = effective_end_off.saturating_sub(start_off);
                crate::metrics::REP_UPDATE_STORE_FETCH_DURATION
                    .with_label_values(&[WalFetchSource::Dfs.as_str()])
                    .observe(start_time.saturating_elapsed().as_secs_f64());
                crate::metrics::REP_UPDATE_STORE_FETCH_BYTES
                    .with_label_values(&[WalFetchSource::Dfs.as_str()])
                    .inc_by(size);
                Ok(FetchedWalItem::Wal {
                    store_id,
                    epoch: epoch_id,
                    start_off,
                    end_off: effective_end_off,
                    rotate,
                    size,
                    source: WalFetchSource::Dfs,
                    data: FetchedWalData::SharedSpool(wal_data),
                })
            }
            Err(err) => {
                record_store_metrics(error_label(&err));
                Err((store_id, target, err))
            }
        };
    }

    let status_addr = store_status_addr.unwrap();
    let (status, spool, read_len) = match io
        .fetch_from_store(
            store_id,
            &status_addr,
            epoch_id,
            start_off,
            end_off,
            &spool_dir,
        )
        .await
    {
        Ok(res) => res,
        Err(err) => {
            record_store_metrics(error_label(&err));
            return Err((store_id, target, err));
        }
    };

    if status == StatusCode::GONE {
        drop(spool);
        let (wal_data, effective_end_off, rotate) =
            match io.fetch_from_dfs(store_id, epoch_id, target).await {
                Ok(res) => res,
                Err(err) => {
                    record_store_metrics(error_label(&err));
                    return Err((store_id, target, err));
                }
            };
        let size = effective_end_off.saturating_sub(start_off);
        crate::metrics::REP_UPDATE_STORE_FETCH_DURATION
            .with_label_values(&[WalFetchSource::Dfs.as_str()])
            .observe(start_time.saturating_elapsed().as_secs_f64());
        crate::metrics::REP_UPDATE_STORE_FETCH_BYTES
            .with_label_values(&[WalFetchSource::Dfs.as_str()])
            .inc_by(size);
        return Ok(FetchedWalItem::Wal {
            store_id,
            epoch: epoch_id,
            start_off,
            end_off: effective_end_off,
            rotate,
            size,
            source: WalFetchSource::Dfs,
            data: FetchedWalData::SharedSpool(wal_data),
        });
    }

    if !status.is_success() {
        // Keep allocation bounded for unexpected large error bodies.
        let err_prefix = read_file_prefix(spool.path.as_ref(), 8 * 1024)
            .unwrap_or_else(|_| "<failed to read error body>".to_string());
        drop(spool);
        record_store_metrics("error");
        return Err((
            store_id,
            target,
            box_err!("store {} dump wal_chunk failed: {}", store_id, err_prefix),
        ));
    }

    let effective_end_off = start_off + read_len;
    let rotate = if epoch_id < target.epoch {
        debug_assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        true
    } else {
        status == StatusCode::OK
    };
    crate::metrics::REP_UPDATE_STORE_FETCH_DURATION
        .with_label_values(&[WalFetchSource::Store.as_str()])
        .observe(start_time.saturating_elapsed().as_secs_f64());
    crate::metrics::REP_UPDATE_STORE_FETCH_BYTES
        .with_label_values(&[WalFetchSource::Store.as_str()])
        .inc_by(read_len);
    Ok(FetchedWalItem::Wal {
        store_id,
        epoch: epoch_id,
        start_off,
        end_off: effective_end_off,
        rotate,
        size: read_len,
        source: WalFetchSource::Store,
        data: FetchedWalData::Spool(spool),
    })
}

fn read_file_prefix(path: &Path, max_len: usize) -> io::Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut buf = vec![0u8; max_len];
    let n = file.read(&mut buf)?;
    buf.truncate(n);
    Ok(String::from_utf8_lossy(&buf).to_string())
}

// Ref: ObjectStorageWorker::near_overwritten_epoch
fn near_overwritten_epoch(current_epoch: u32, epoch_rotate_len: usize) -> u32 {
    current_epoch.saturating_sub(epoch_rotate_len as u32 - 2)
}

fn get_decreasing_stores_lag(
    targets: &StoreWalProgresses,
    store_progresses: &HashMap<u64, StoreProgress>,
) -> Vec<(u64, StoreTargetAndLag)> {
    let mut lags = Vec::with_capacity(targets.len());
    for (&store_id, target) in targets {
        let target_and_lag = if let Some(target) = target {
            let current = store_progresses
                .get(&store_id)
                .copied()
                .unwrap_or(StoreProgress {
                    store_id,
                    epoch: 1,
                    offset: 0,
                });
            let epoch_lag = target.epoch.saturating_sub(current.epoch);
            let offset_lag = target.offset as i64 - current.offset as i64;
            StoreTargetAndLag {
                epoch_lag,
                offset_lag,
            }
        } else {
            StoreTargetAndLag {
                epoch_lag: 0,
                offset_lag: 0,
            }
        };
        lags.push((store_id, target_and_lag));
    }
    lags.sort_by(|m, n| n.1.compare(&m.1)); // Decreasing sort.

    // Report lags.
    for (store_id, lag) in &lags {
        if targets.get(store_id).is_some_and(|t| t.is_some()) {
            let store_id_str = store_id.to_string();
            REP_UPDATE_STORE_EPOCH_LAG
                .with_label_values(&[&store_id_str])
                .set(lag.epoch_lag as i64);
        }
    }

    lags
}

fn select_round_robin_stores(
    targets_and_lags: &[(u64, StoreTargetAndLag)],
    max_count: usize,
    store_progresses: &HashMap<u64, StoreProgress>,
    targets: &StoreWalProgresses,
    rr_cursor: &mut usize,
) -> Vec<u64> {
    if max_count == 0 || targets_and_lags.is_empty() {
        return Vec::new();
    }

    let mut selected = Vec::with_capacity(max_count);
    let mut idx = *rr_cursor % targets_and_lags.len();
    let mut visited = 0usize;
    while selected.len() < max_count && visited < targets_and_lags.len() {
        let store_id = targets_and_lags[idx].0;
        idx = (idx + 1) % targets_and_lags.len();
        visited += 1;

        let Some(target) = targets.get(&store_id).copied().flatten() else {
            continue;
        };
        let current = store_progresses
            .get(&store_id)
            .copied()
            .unwrap_or(StoreProgress {
                store_id,
                epoch: 1,
                offset: 0,
            });
        if current < target {
            selected.push(store_id);
        }
    }
    *rr_cursor = idx;
    selected
}

fn decide_advance_to(
    target_ts: TimeStamp,
    targets: &StoreWalProgresses,
    predicted: &HashMap<u64, StoreProgress>,
    errors: &mut HashMap<u64, UpdateWalError>,
    tolerate_store_err: usize,
) -> TargetDecision {
    let mut error_count = 0usize;
    let mut behind_cont = 0usize;
    let mut has_store_unhealthy = false;

    for (&store_id, target) in targets {
        let Some(target) = target else {
            has_store_unhealthy = true;
            error_count += 1;
            continue;
        };

        let current = predicted.get(&store_id).copied().unwrap_or(StoreProgress {
            store_id,
            epoch: 1,
            offset: 0,
        });
        if current >= *target {
            errors.remove(&store_id);
            continue;
        }

        if errors.contains_key(&store_id) {
            error_count += 1;
        } else {
            behind_cont += 1;
        }
    }

    if behind_cont > 0 {
        return TargetDecision::Keep;
    }

    if error_count <= tolerate_store_err {
        return TargetDecision::Advance(target_ts);
    }

    // Beyond tolerance:
    // - StoreUnhealthy is not retryable for this target: drop target and leaving
    //   `active` cleared by the caller.
    // - Other errors are retryable: keep the current target active.
    if has_store_unhealthy {
        return TargetDecision::Drop;
    }
    TargetDecision::Keep
}

impl UpdateWalError {
    fn err_is_force_advance_eligible(&self) -> bool {
        matches!(self.err, Error::BrError(BrError::WalChunkIntegrityError(_)))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use test_pd_client::TestPdClient;

    use super::*;

    #[test]
    fn test_effective_concurrency_by_budget() {
        // Budget < single fetch bytes => concurrency 1.
        assert_eq!(
            effective_concurrency(64 * 1024 * 1024, 512 * 1024 * 1024, 8, 20),
            1
        );

        // Budget >= 2 * single fetch bytes => concurrency 2 (bounded by store count and
        // max cap).
        assert_eq!(
            effective_concurrency(2 * 512 * 1024 * 1024, 512 * 1024 * 1024, 8, 20),
            2
        );
    }

    #[test]
    fn test_round_robin_selection_only_picks_behind_stores() {
        let mut targets = StoreWalProgresses::default();
        targets.insert(
            1,
            Some(StoreProgress {
                store_id: 1,
                epoch: 1,
                offset: 10,
            }),
        );
        targets.insert(
            2,
            Some(StoreProgress {
                store_id: 2,
                epoch: 1,
                offset: 10,
            }),
        );
        let mut progresses = HashMap::default();
        progresses.insert(
            1,
            StoreProgress {
                store_id: 1,
                epoch: 1,
                offset: 10,
            },
        );
        progresses.insert(
            2,
            StoreProgress {
                store_id: 2,
                epoch: 1,
                offset: 0,
            },
        );
        let lags = get_decreasing_stores_lag(&targets, &progresses);
        let mut rr = 0;
        let picked = select_round_robin_stores(&lags, 2, &progresses, &targets, &mut rr);
        assert_eq!(picked, vec![2]);
    }

    #[test]
    fn test_decide_advance_to_drop_on_store_unhealthy_beyond_tolerance() {
        let target_ts = TimeStamp::new(42);
        let mut targets = StoreWalProgresses::default();
        targets.insert(1, None);
        targets.insert(
            2,
            Some(StoreProgress {
                store_id: 2,
                epoch: 2,
                offset: 10,
            }),
        );

        let mut predicted = HashMap::default();
        predicted.insert(
            2,
            StoreProgress {
                store_id: 2,
                epoch: 2,
                offset: 10,
            },
        );

        let mut errors = HashMap::default();
        errors.insert(
            1,
            UpdateWalError {
                err: Error::StoreUnhealthy { store_id: 1 },
                target: None,
            },
        );

        let decision = decide_advance_to(target_ts, &targets, &predicted, &mut errors, 0);
        assert_eq!(decision, TargetDecision::Drop);
    }

    #[test]
    fn test_force_advance_eligible_only_for_integrity_error() {
        let err = UpdateWalError {
            err: Error::BrError(BrError::WalChunkIntegrityError("oops".to_string())),
            target: Some(StoreProgress {
                store_id: 7,
                epoch: 3,
                offset: 123,
            }),
        };
        assert!(err.err_is_force_advance_eligible());

        let err = UpdateWalError {
            err: Error::StoreTimeout("timeout".to_string()),
            target: Some(StoreProgress {
                store_id: 7,
                epoch: 3,
                offset: 123,
            }),
        };
        assert!(!err.err_is_force_advance_eligible());
    }

    struct FakeIo;

    #[async_trait]
    impl WalFetcherIo for FakeIo {
        async fn fetch_from_store(
            &self,
            store_id: u64,
            _status_address: &str,
            epoch_id: u32,
            start_off: u64,
            end_off: u64,
            spool_dir: &Path,
        ) -> Result<(StatusCode, TempLocalObject, u64)> {
            let read_len = end_off.saturating_sub(start_off);
            let mut obj = create_temp_wal_spool_object(spool_dir, store_id, epoch_id, start_off)?;
            let mut remaining = read_len;
            let buf = [0u8; 4096];
            while remaining > 0 {
                let n = (buf.len() as u64).min(remaining) as usize;
                obj.write_all(&buf[..n])
                    .map_err(|e| -> Error { box_err!("write fake spool failed: {:?}", e) })?;
                remaining -= n as u64;
            }
            obj.flush()
                .map_err(|e| -> Error { box_err!("flush fake spool failed: {:?}", e) })?;
            obj.close();
            Ok((StatusCode::PARTIAL_CONTENT, obj, read_len))
        }

        async fn fetch_from_dfs(
            &self,
            _store_id: u64,
            _epoch_id: u32,
            _target: StoreProgress,
        ) -> Result<(SharedWal, u64, bool)> {
            Err(box_err!("unexpected dfs fetch in test"))
        }
    }

    #[tokio::test]
    async fn test_no_duplicate_emit_before_synced() {
        let dir = test_util::temp_dir(Some("wal_fetcher_no_dup_emit"), false);

        let target_ts = TimeStamp::new(42);
        let store_id = 6;
        let start_off = 32 * 1024;
        let end_off = 96 * 1024;

        let mut store_targets = StoreWalProgresses::default();
        store_targets.insert(
            store_id,
            Some(StoreProgress {
                store_id,
                epoch: 1,
                offset: end_off,
            }),
        );

        let (wal_targets_tx, wal_targets_rx) = wal_target_channel();
        wal_targets_tx
            .send_target(target_ts, store_targets.clone())
            .unwrap();

        let (apply_batch_tx, mut apply_batch_rx) = mpsc::unbounded_channel();
        let (_request_tx, request_rx) = mpsc::unbounded_channel();

        let (_stop_tx, stop_rx) = watch::channel(false);
        let mut fetcher = WalFetcher::new(
            Arc::new(FakeIo),
            Arc::new(TestPdClient::new(1, false)),
            dir.path().to_path_buf(),
            wal_targets_rx,
            // tolerate_store_err
            0,
            // max_bytes_per_batch
            1024 * 1024,
            // max_single_fetch_bytes
            1024 * 1024,
            // max_fetch_concurrency
            8,
            apply_batch_tx,
            request_rx,
            stop_rx,
        );

        // Pre-seed an active target and store address map to avoid PD calls in unit
        // tests.
        let mut store_status_addr = HashMap::default();
        store_status_addr.insert(store_id, "http://127.0.0.1:0".to_string());
        fetcher.active = Some(ActiveTarget {
            ts: target_ts,
            store_targets,
            rr_cursor: 0,
            store_status_addr,
            errors: HashMap::default(),
        });

        // First Init => emit one batch.
        fetcher
            .handle_fetch_request(
                RequestFetchPhase::Init,
                vec![StoreProgress {
                    store_id,
                    epoch: 1,
                    offset: start_off,
                }],
                None,
            )
            .await
            .unwrap();
        let _batch1 = apply_batch_rx.recv().await.unwrap();

        // Second Init before Synced => must not emit another batch, even though the
        // apply channel has been drained (the worker "received" the first batch
        // but hasn't synced yet).
        fetcher
            .handle_fetch_request(
                RequestFetchPhase::Init,
                vec![StoreProgress {
                    store_id,
                    epoch: 1,
                    offset: start_off,
                }],
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            apply_batch_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn test_merge_store_progresses_never_regresses() {
        let dir = test_util::temp_dir(Some("wal_fetcher_merge_progress"), false);
        let (_wal_targets_tx, wal_targets_rx) = wal_target_channel();
        let (apply_batch_tx, _apply_batch_rx) = mpsc::unbounded_channel();
        let (_request_tx, request_rx) = mpsc::unbounded_channel();

        let (_stop_tx, stop_rx) = watch::channel(false);
        let mut fetcher = WalFetcher::new(
            Arc::new(FakeIo),
            Arc::new(TestPdClient::new(1, false)),
            dir.path().to_path_buf(),
            wal_targets_rx,
            0,
            1,
            1,
            1,
            apply_batch_tx,
            request_rx,
            stop_rx,
        );

        fetcher.merge_store_progresses(vec![StoreProgress {
            store_id: 1,
            epoch: 1,
            offset: 100,
        }]);
        fetcher.merge_store_progresses(vec![StoreProgress {
            store_id: 1,
            epoch: 1,
            offset: 50,
        }]);
        assert_eq!(fetcher.store_progresses.get(&1).unwrap().offset, 100);

        fetcher.merge_store_progresses(vec![StoreProgress {
            store_id: 1,
            epoch: 2,
            offset: 0,
        }]);
        fetcher.merge_store_progresses(vec![StoreProgress {
            store_id: 1,
            epoch: 1,
            offset: 200,
        }]);
        assert_eq!(fetcher.store_progresses.get(&1).unwrap().epoch, 2);
    }
}
