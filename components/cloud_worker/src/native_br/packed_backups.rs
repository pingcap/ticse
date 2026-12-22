// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::Dfs;
use kvenginepb::PackedBackup;
use native_br::{backup::ONLINE_PACKED_BACKUP_PREFIX, packing::OnlinePackTrigger};
use pd_client::PdClient;
use protobuf::Message;
use serde::{Deserialize, Serialize};
use tikv_util::box_err;

use super::{
    NativeBrManager, TimeStamp,
    packed_backup_schedule::ScheduleStore,
    v1x::{PackKeyspaceResult, PackedBackupView},
};
use crate::error::{Error, Result};

const LOAD_PAGE_SIZE: u32 = 1000;

/// Worker-local state for packed backup scheduling, publication, and queries.
#[derive(Default)]
pub(super) struct PackedBackupContext {
    // Loads DFS state once; the mutex serializes configuration and next-run updates.
    pub(super) schedule_store: tokio::sync::OnceCell<tokio::sync::Mutex<ScheduleStore>>,
    // Historical IO never holds the catalog lock or gates backup execution.
    catalog: tokio::sync::Mutex<Catalog>,
    catalog_loaded: tokio::sync::OnceCell<()>,
    pub(super) progress: Arc<OnlinePackProgress>,
}

impl PackedBackupContext {
    /// Load history once, retrying failed scans without blocking live
    /// publications. Queries wait for a complete scan rather than returning
    /// a partial catalog.
    pub(super) async fn ensure_catalog_loaded(&self, dfs: &dyn Dfs) -> Result<()> {
        self.catalog_loaded
            .get_or_try_init(|| async {
                let now = Utc::now();
                let loaded = Catalog::load(dfs, now).await?;
                let mut catalog = self.catalog.lock().await;
                catalog.complete_from = catalog.complete_from.max(cutoff_ts(now));
                // Retain successful packs recorded before or during the scan.
                for (id, backups) in loaded.keyspaces {
                    let entries = catalog.keyspaces.entry(id).or_default();
                    for (ts, backup) in backups {
                        entries.entry(ts).or_insert(backup);
                    }
                }
                Result::Ok(())
            })
            .await?;
        Ok(())
    }

    /// Record live publications on the blocking pack thread, including during
    /// initialization.
    pub(super) fn record_results(&self, results: &[PackKeyspaceResult]) {
        self.catalog.blocking_lock().record_results(results);
    }

    /// Evict expired entries on the maintenance thread without loading history.
    pub(super) fn prune_catalog(&self, now: DateTime<Utc>) {
        self.catalog.blocking_lock().prune(now);
    }

    #[cfg(test)]
    pub(super) fn is_catalog_loaded(&self) -> bool {
        self.catalog_loaded.initialized()
    }
}

/// Matching published online backups, ordered by keyspace ID and timestamp.
#[derive(Debug, Serialize, Deserialize)]
pub struct ListPackedBackupResponse {
    pub data: Vec<PackedBackupView>,
}

/// Exclusive upper bound for incremental online-backup consumption on this
/// worker. Published restore points below it are available through the listing
/// API.
#[derive(Debug, Serialize, Deserialize)]
pub struct OnlinePackResolvedTsResponse {
    pub resolved_ts: u64,
}

/// Published online packs from the last 72 hours. This catalog is not
/// persisted.
#[derive(Default)]
struct Catalog {
    // Each (keyspace_id, backup_ts) identifies one restore point. If multiple
    // attempts publish it, any one of their manifest paths can represent it.
    keyspaces: BTreeMap<u32, BTreeMap<u64, PackedBackupView>>,
    // Inclusive lower bound of complete coverage after initialization. A clock
    // rollback cannot restore history excluded by initialization or pruning.
    complete_from: u64,
}

fn cutoff_ts(now: DateTime<Utc>) -> u64 {
    TimeStamp::compose(
        (now - chrono::Duration::days(3)).timestamp_millis() as u64,
        0,
    )
    .into_inner()
}

/// Incremental-query frontier for online packs published by this worker.
/// Registration precedes the pack's own TSO request, so each bound is
/// conservative.
#[derive(Default)]
pub(super) struct OnlinePackProgress {
    state: Mutex<OnlinePackState>,
}

#[derive(Default)]
struct OnlinePackState {
    resolved_ts: u64,
    // Delayed registrations may share the last published frontier as a bound.
    active: BTreeMap<u64, usize>,
}

/// Keeps a batch registered until execution and successful catalog updates
/// finish. The blocking operation owns this guard even if its async waiter is
/// cancelled.
pub(super) struct OnlinePackGuard {
    progress: Arc<OnlinePackProgress>,
    lower_bound: u64,
}

impl OnlinePackProgress {
    /// Registers a batch before it may request its actual backup timestamp.
    pub(super) async fn begin(self: &Arc<Self>, pd: &dyn PdClient) -> Result<OnlinePackGuard> {
        let ts = pd.get_min_tso().await?.into_inner();
        let mut state = self.state.lock().unwrap();
        // A frontier query may have overtaken this PD request. Registration
        // still precedes the pack's actual TSO request, so that frontier is also
        // a valid lower bound for the pack.
        let lower_bound = ts.max(state.resolved_ts);
        *state.active.entry(lower_bound).or_default() += 1;
        Ok(OnlinePackGuard {
            progress: self.clone(),
            lower_bound,
        })
    }

    /// Returns an exclusive upper bound for incrementally listing successful
    /// packs.
    pub(super) async fn resolved_ts(&self, pd: &dyn PdClient) -> Result<u64> {
        let now = pd.get_min_tso().await?.into_inner();
        let mut state = self.state.lock().unwrap();
        let candidate = state
            .active
            .first_key_value()
            .map(|(ts, _)| *ts)
            .unwrap_or(now)
            .min(now);
        // Concurrent PD requests may finish out of order. Existing bounds are
        // at least the published frontier, and registration clamps new ones.
        state.resolved_ts = state.resolved_ts.max(candidate);
        Ok(state.resolved_ts)
    }
}

impl Drop for OnlinePackGuard {
    fn drop(&mut self) {
        let mut state = self.progress.state.lock().unwrap();
        let count = state.active.get_mut(&self.lower_bound).unwrap();
        *count -= 1;
        if *count == 0 {
            state.active.remove(&self.lower_bound);
        }
    }
}

/// Query older history from DFS without retaining it in the recent cache.
pub(super) async fn list(
    br: &NativeBrManager,
    ids: &[u32],
    ts: u64,
) -> Result<ListPackedBackupResponse> {
    let dfs = br.context.dfs.as_ref();
    let packed_backup = &br.context.packed_backup;
    if ts >= cutoff_ts(Utc::now()) {
        packed_backup.ensure_catalog_loaded(dfs).await?;
        let catalog = packed_backup.catalog.lock().await;
        let now = Utc::now();
        // Initialization or lock contention may have aged the cursor out of
        // the cache. Fall back to DFS rather than silently skipping history.
        if ts >= cutoff_ts(now).max(catalog.complete_from) {
            return Ok(catalog.list(ids, ts, now));
        }
    }
    let mut history = Catalog::load_range(dfs, ids, ts).await?;
    let recent = packed_backup.catalog.lock().await.list(ids, ts, Utc::now());
    let bucket_prefix = format!("{}/", dfs.get_storage_name());
    for backup in recent.data {
        let entries = history.keyspaces.entry(backup.keyspace_id).or_default();
        if let std::collections::btree_map::Entry::Vacant(slot) = entries.entry(backup.backup_ts) {
            // A cache-only manifest may have appeared behind the scan cursor
            // or been deleted before the scan. Check only these candidates.
            let key = backup.path.strip_prefix(&bucket_prefix).ok_or_else(|| {
                Error::Other(box_err!("unexpected packed backup path {}", backup.path))
            })?;
            if dfs.exist(key.to_owned(), key.to_owned()).await? {
                slot.insert(backup);
            }
        }
    }
    Ok(ListPackedBackupResponse {
        data: history
            .keyspaces
            .into_values()
            .flat_map(|backups| backups.into_values())
            .collect(),
    })
}

/// Use DFS if a clock rollback exposes history missing from the recent catalog.
pub(super) async fn latest(br: &NativeBrManager, id: u32) -> Result<PackedBackupView> {
    let packed_backup = &br.context.packed_backup;
    packed_backup
        .ensure_catalog_loaded(br.context.dfs.as_ref())
        .await?;
    let catalog = packed_backup.catalog.lock().await;
    let now = Utc::now();
    let cached = catalog.latest(id, now);
    let cutoff = cutoff_ts(now);
    if cached.is_ok() || cutoff >= catalog.complete_from {
        return cached;
    }
    drop(catalog);
    list(br, &[id], cutoff).await?.data.pop().map_or(cached, Ok)
}

/// Parse published online manifest names; ignore temporary and unrelated
/// objects.
fn manifest_identity(relative_key: &str) -> Option<(u32, u64)> {
    let key = OnlinePackTrigger::ALL
        .iter()
        .find_map(|trigger| relative_key.strip_prefix(trigger.directory_prefix()))?;
    let (keyspace, filename) = key.split_once('/')?;
    let (ts, attempt) = filename.strip_suffix(".packed.meta")?.split_once('-')?;
    uuid::Uuid::parse_str(attempt).ok()?;
    if ts.len() != 20 || !ts.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((keyspace.parse().ok()?, ts.parse().ok()?))
}

async fn load(dfs: &dyn Dfs, key: String, identity: (u32, u64)) -> Result<PackedBackupView> {
    let bytes = dfs
        .get_object(key.clone(), key.clone(), Default::default())
        .await?;
    let mut packed = PackedBackup::default();
    packed
        .merge_from_bytes(&bytes)
        .map_err(|err| Error::Other(box_err!("invalid packed backup {}: {}", key, err)))?;
    if (packed.keyspace_id, packed.backup_ts) != identity {
        return Err(Error::Other(box_err!(
            "packed backup metadata does not match path {}",
            key
        )));
    }
    Ok(PackedBackupView::from_manifest(
        &packed,
        format!("{}/{}", dfs.get_storage_name(), key),
    ))
}

impl Catalog {
    async fn load(dfs: &dyn Dfs, now: DateTime<Utc>) -> Result<Self> {
        Self::load_range(dfs, &[], cutoff_ts(now)).await
    }

    async fn load_range(dfs: &dyn Dfs, ids: &[u32], from_ts: u64) -> Result<Self> {
        let prefix = dfs.get_prefix();
        // Publication trims boundary slashes, whereas DFS listing preserves them.
        if prefix != prefix.trim_matches('/') {
            return Err(Error::CheckError(
                "packed backup listing requires a DFS prefix without leading or trailing '/'"
                    .into(),
            ));
        }
        let full_prefix = format!("{prefix}/{ONLINE_PACKED_BACKUP_PREFIX}");
        let mut catalog = Self::default();
        let ids: BTreeSet<_> = ids.iter().copied().collect();
        let prefixes = if ids.is_empty() {
            vec![ONLINE_PACKED_BACKUP_PREFIX.to_owned()]
        } else {
            ids.iter()
                .flat_map(|id| {
                    OnlinePackTrigger::ALL.map(|trigger| {
                        let dir = trigger.directory_prefix();
                        format!("{ONLINE_PACKED_BACKUP_PREFIX}{dir}{id}/")
                    })
                })
                .collect()
        };
        for scan_prefix in prefixes {
            let mut cursor = if !ids.is_empty() && from_ts > 0 {
                // Listing starts after the cursor. Every attempt at from_ts sorts
                // after this prefix, so the lower bound stays inclusive.
                format!("{from_ts:020}-")
            } else {
                String::new()
            };
            loop {
                let (objects, _, next) = dfs
                    .list(&cursor, Some(&scan_prefix), Some(LOAD_PAGE_SIZE))
                    .await?;
                let candidates = objects.into_iter().filter_map(|object| {
                    let identity = manifest_identity(object.key.strip_prefix(&full_prefix)?)?;
                    (identity.1 >= from_ts && (ids.is_empty() || ids.contains(&identity.0)))
                        .then_some((object.key, identity))
                });
                // Skip old objects before downloading manifests.
                let page: Vec<_> = stream::iter(candidates)
                    .map(|(key, identity)| load(dfs, key, identity))
                    .buffered(16)
                    .try_collect()
                    .await?;
                for backup in page {
                    catalog.insert(backup);
                }
                match next {
                    Some(next) => cursor = next,
                    None => break,
                }
            }
        }
        Ok(catalog)
    }

    fn insert(&mut self, backup: PackedBackupView) {
        self.keyspaces
            .entry(backup.keyspace_id)
            .or_default()
            .insert(backup.backup_ts, backup);
    }

    fn prune(&mut self, now: DateTime<Utc>) {
        let cutoff = cutoff_ts(now);
        self.complete_from = self.complete_from.max(cutoff);
        self.keyspaces.retain(|_, backups| {
            while backups
                .first_key_value()
                .is_some_and(|(ts, _)| *ts < cutoff)
            {
                backups.pop_first();
            }
            !backups.is_empty()
        });
    }

    fn record_results(&mut self, results: &[PackKeyspaceResult]) {
        for result in results {
            if let PackKeyspaceResult::Succeeded { backup, .. } = result {
                if backup.backup_ts >= self.complete_from {
                    self.insert(backup.clone());
                }
            }
        }
    }

    fn list(&self, keyspace_ids: &[u32], ts: u64, now: DateTime<Utc>) -> ListPackedBackupResponse {
        let ts = ts.max(cutoff_ts(now));
        let mut data = Vec::new();
        let mut append = |backups: &BTreeMap<u64, PackedBackupView>| {
            data.extend(backups.range(ts..).map(|(_, backup)| backup.clone()));
        };
        if keyspace_ids.is_empty() {
            for backups in self.keyspaces.values() {
                append(backups);
            }
        } else {
            let mut ids = keyspace_ids.to_vec();
            ids.sort_unstable();
            ids.dedup();
            for id in ids {
                if let Some(backups) = self.keyspaces.get(&id) {
                    append(backups);
                }
            }
        }
        ListPackedBackupResponse { data }
    }

    fn latest(&self, keyspace_id: u32, now: DateTime<Utc>) -> Result<PackedBackupView> {
        let cutoff = cutoff_ts(now).max(self.complete_from);
        self.keyspaces
            .get(&keyspace_id)
            .and_then(|backups| backups.last_key_value())
            .filter(|(ts, _)| **ts >= cutoff)
            .map(|(_, backup)| backup.clone())
            .ok_or_else(|| Error::identitied_not_found("packed_backup", keyspace_id))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use engine_traits::ListObjectContent;
    use futures::FutureExt;
    use hyper::{Body, Method, Request, StatusCode};
    use kvengine::dfs::{self, InMemFs, Options};

    use super::*;

    #[derive(Default)]
    struct ProgressPd {
        next: std::sync::atomic::AtomicU64,
        fail: AtomicBool,
        pause: AtomicBool,
        started: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
    }

    impl security::GetSecurityManager for ProgressPd {}

    impl PdClient for ProgressPd {
        // Keep the default group one physical second ahead of the minimum.
        fn get_tso(&self) -> pd_client::PdFuture<TimeStamp> {
            let ts = self.next.load(Ordering::SeqCst) + (1000 << 18);
            futures::future::ready(Ok(ts.into())).boxed()
        }

        fn get_min_tso(&self) -> pd_client::PdFuture<TimeStamp> {
            if self.fail.load(Ordering::Relaxed) {
                let err = grpcio::Error::RpcFailure(grpcio::RpcStatus::new(
                    grpcio::RpcStatusCode::UNIMPLEMENTED,
                ));
                return futures::future::ready(Err(err.into())).boxed();
            }
            let ts = TimeStamp::new(self.next.fetch_add(1, Ordering::SeqCst) + 1);
            let pause = self.pause.swap(false, Ordering::Relaxed);
            let started = self.started.clone();
            let resume = self.resume.clone();
            async move {
                if pause {
                    started.notify_one();
                    resume.notified().await;
                }
                Ok(ts)
            }
            .boxed()
        }
    }

    #[tokio::test]
    async fn test_frontier_tracks_overlapping_packs_and_pd_failure() {
        let pd = ProgressPd::default();
        let progress = Arc::new(OnlinePackProgress::default());
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 1);
        let first = progress.begin(&pd).await.unwrap();
        let second = progress.begin(&pd).await.unwrap();
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 2);
        drop(second);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 2);
        drop(first);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 6);
        pd.fail.store(true, Ordering::Relaxed);
        progress.begin(&pd).await.err().unwrap();
        progress.resolved_ts(&pd).await.unwrap_err();
        assert!(progress.state.lock().unwrap().active.is_empty());
    }

    #[tokio::test]
    async fn test_cancelled_waiter_does_not_release_blocking_pack_frontier() {
        let pd = ProgressPd::default();
        let progress = Arc::new(OnlinePackProgress::default());
        let guard = progress.begin(&pd).await.unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let task = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            started.send(()).unwrap();
            rx.recv().unwrap();
        });
        ready.await.unwrap();
        task.abort();
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 1);
        tx.send(()).unwrap();
        task.await.unwrap();
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn test_delayed_registrations_share_frontier_without_releasing_each_other() {
        let pd = ProgressPd::default();
        let progress = Arc::new(OnlinePackProgress::default());
        pd.pause.store(true, Ordering::Relaxed);
        let first = progress.begin(&pd);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        pd.started.notified().await;
        pd.pause.store(true, Ordering::Relaxed);
        let second = progress.begin(&pd);
        tokio::pin!(second);
        assert!(futures::poll!(&mut second).is_pending());
        pd.started.notified().await;

        // PD responses for both registrations are delayed behind this read.
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 3);
        pd.resume.notify_waiters();
        let first = first.await.unwrap();
        let second = second.await.unwrap();
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 3);
        drop(first);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 3);
        drop(second);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 6);
    }

    #[tokio::test]
    async fn test_delayed_frontier_read_does_not_block_packs_or_move_frontier_backwards() {
        let pd = ProgressPd::default();
        let progress = Arc::new(OnlinePackProgress::default());
        let first = progress.begin(&pd).await.unwrap();
        pd.pause.store(true, Ordering::Relaxed);
        let delayed = progress.resolved_ts(&pd);
        tokio::pin!(delayed);
        assert!(futures::poll!(&mut delayed).is_pending());
        pd.started.notified().await;

        // Completion and new registrations do not wait for PD IO.
        drop(first);
        let second = progress.begin(&pd).await.unwrap();
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 3);
        pd.resume.notify_one();
        assert_eq!(delayed.await.unwrap(), 3);
        drop(second);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn test_frontier_advances_when_earlier_task_exits() {
        let pd = ProgressPd::default();
        let progress = Arc::new(OnlinePackProgress::default());
        let earlier = progress.begin(&pd).await.unwrap();
        let later = progress.begin(&pd).await.unwrap();
        drop(earlier);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 2);
        drop(later);
        assert_eq!(progress.resolved_ts(&pd).await.unwrap(), 4);
    }

    #[test]
    fn test_cursor_polling_keeps_late_keyspaces_and_out_of_order_batches() {
        let dfs = Arc::new(CatalogDfs::default());
        let pd = Arc::new(ProgressPd::default());
        pd.next.store(tso(Utc::now()), Ordering::SeqCst);
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        let context = Arc::get_mut(&mut br.context).unwrap();
        context.dfs = dfs.clone();
        context.pd_client = pd.clone();
        br.context.runtime.block_on(async {
            let progress = &br.context.packed_backup.progress;
            let mut cursor = 0;
            let mut consumed = Vec::new();

            // Establish the initial cursor through the same read-then-list
            // protocol used in later rounds, including historical ts=0.
            let upper = progress.resolved_ts(pd.as_ref()).await.unwrap();
            assert!(list(&br, &[], cursor).await.unwrap().data.is_empty());
            cursor = upper;

            let earlier = progress.begin(pd.as_ref()).await.unwrap();
            let earlier_ts = pd.get_min_tso().await.unwrap().into_inner();
            assert!(earlier_ts < pd.get_tso().await.unwrap().into_inner());
            let later = progress.begin(pd.as_ref()).await.unwrap();
            let later_ts = pd.get_min_tso().await.unwrap().into_inner();
            for (id, ts) in [(1, earlier_ts), (3, later_ts)] {
                record_publication(&br, dfs.as_ref(), id, ts).await;
            }
            drop(later);

            // A later batch is visible before the earlier batch's second
            // keyspace. Neither batch may be consumed past the frontier yet.
            let upper = progress.resolved_ts(pd.as_ref()).await.unwrap();
            let listed = list(&br, &[], cursor).await.unwrap().data;
            assert_eq!(listed.len(), 2);
            consumed.extend(listed.into_iter().filter(|b| b.backup_ts < upper));
            assert!(consumed.is_empty());
            cursor = upper;
            record_publication(&br, dfs.as_ref(), 2, earlier_ts).await;
            drop(earlier);

            let upper = progress.resolved_ts(pd.as_ref()).await.unwrap();
            consumed.extend(
                list(&br, &[], cursor)
                    .await
                    .unwrap()
                    .data
                    .into_iter()
                    .filter(|b| b.backup_ts < upper),
            );
            assert_eq!(
                consumed
                    .iter()
                    .map(|b| (b.keyspace_id, b.backup_ts))
                    .collect::<Vec<_>>(),
                vec![(1, earlier_ts), (2, earlier_ts), (3, later_ts)]
            );
            cursor = upper;

            // New batches follow the saved cursor without repeating consumed backups.
            let next = progress.begin(pd.as_ref()).await.unwrap();
            let next_ts = pd.get_min_tso().await.unwrap().into_inner();
            assert!(next_ts >= cursor);
            record_publication(&br, dfs.as_ref(), 1, next_ts).await;
            drop(next);
            let upper = progress.resolved_ts(pd.as_ref()).await.unwrap();
            let entries = list(&br, &[], cursor).await.unwrap().data;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].backup_ts, next_ts);
            assert!(entries[0].backup_ts < upper);
            assert!(list(&br, &[], upper).await.unwrap().data.is_empty());
        });
    }

    async fn record_publication(br: &NativeBrManager, dfs: &CatalogDfs, id: u32, ts: u64) {
        let key = dfs.publish(id, ts);
        let backup = load(dfs, key, (id, ts)).await.unwrap();
        br.context
            .packed_backup
            .catalog
            .lock()
            .await
            .record_results(&[PackKeyspaceResult::Succeeded {
                keyspace_name: backup.keyspace_name.clone(),
                backup,
            }]);
    }

    #[test]
    fn test_frontier_http_tracks_packs_without_schedules_or_dfs() {
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        let pd = Arc::new(ProgressPd::default());
        Arc::get_mut(&mut br.context).unwrap().pd_client = pd.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let request = |method| {
                Request::builder()
                    .method(method)
                    .uri("/api/v1/x/packed_backups/resolved_ts")
                    .body(Body::empty())
                    .unwrap()
            };
            let mut guard = Some(
                br.context
                    .packed_backup
                    .progress
                    .begin(pd.as_ref())
                    .await
                    .unwrap(),
            );
            for expected in [1, 3] {
                let response = super::super::v1x::serve(br.clone(), request(Method::GET))
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let response: OnlinePackResolvedTsResponse = serde_json::from_slice(
                    &hyper::body::to_bytes(response.into_body()).await.unwrap(),
                )
                .unwrap();
                assert_eq!(response.resolved_ts, expected);
                drop(guard.take());
            }
            pd.fail.store(true, Ordering::Relaxed);
            assert_eq!(
                super::super::v1x::serve(br.clone(), request(Method::GET))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::INTERNAL_SERVER_ERROR
            );
            assert_eq!(
                super::super::v1x::serve(br.clone(), request(Method::POST))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::METHOD_NOT_ALLOWED
            );
            assert!(br.context.packed_backup.schedule_store.get().is_none());
            assert!(!br.context.packed_backup.is_catalog_loaded());
        });
    }

    #[derive(Default)]
    struct CatalogDfs {
        inner: InMemFs,
        objects: Mutex<BTreeMap<String, Bytes>>,
        reads: AtomicUsize,
        lists: AtomicUsize,
        fail_lists: AtomicBool,
        pause_reads: AtomicBool,
        read_started: tokio::sync::Notify,
        resume_reads: tokio::sync::Notify,
    }

    impl CatalogDfs {
        fn publish(&self, keyspace_id: u32, backup_ts: u64) -> String {
            self.publish_attempt("manual/", keyspace_id, backup_ts, 0)
        }

        fn publish_attempt(
            &self,
            dir: &str,
            keyspace_id: u32,
            backup_ts: u64,
            attempt: u128,
        ) -> String {
            let packed = PackedBackup {
                keyspace_id,
                backup_ts,
                safe_ts: backup_ts,
                keyspace_name: format!("tenant-{keyspace_id}"),
                cluster_id: 42,
                ..Default::default()
            };
            let attempt = uuid::Uuid::from_u128(attempt);
            let key = format!(
                "catalog/{ONLINE_PACKED_BACKUP_PREFIX}{dir}{keyspace_id}/{backup_ts:020}-{attempt}.packed.meta"
            );
            self.objects
                .lock()
                .unwrap()
                .insert(key.clone(), packed.write_to_bytes().unwrap().into());
            key
        }
    }

    #[async_trait]
    impl Dfs for CatalogDfs {
        async fn exists(&self, id: u64, opts: Options) -> dfs::Result<bool> {
            self.inner.exists(id, opts).await
        }
        async fn size(&self, id: u64, opts: Options) -> dfs::Result<u64> {
            self.inner.size(id, opts).await
        }
        async fn read_file(&self, id: u64, opts: Options) -> dfs::Result<Bytes> {
            self.inner.read_file(id, opts).await
        }
        async fn create(&self, id: u64, bytes: Bytes, opts: Options) -> dfs::Result<()> {
            self.inner.create(id, bytes, opts).await
        }
        async fn remove(&self, id: u64, len: Option<u64>, opts: Options) {
            self.inner.remove(id, len, opts).await;
        }
        async fn permanently_remove(&self, id: u64, opts: Options) -> dfs::Result<()> {
            self.inner.permanently_remove(id, opts).await
        }
        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            self.inner.get_runtime()
        }
        fn get_prefix(&self) -> String {
            "catalog".into()
        }
        fn get_storage_name(&self) -> String {
            "bucket".into()
        }
        async fn exist(&self, key: String, _name: String) -> dfs::Result<bool> {
            Ok(self.objects.lock().unwrap().contains_key(&key))
        }
        async fn get_object(
            &self,
            key: String,
            _name: String,
            _opts: engine_traits::GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if self.pause_reads.swap(false, Ordering::Relaxed) {
                self.read_started.notify_one();
                self.resume_reads.notified().await;
            }
            self.objects
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .ok_or(dfs::Error::NoSuchKey(key))
        }
        async fn list(
            &self,
            start_after: &str,
            prefix: Option<&str>,
            max_keys: Option<u32>,
        ) -> dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
            self.lists.fetch_add(1, Ordering::Relaxed);
            if self.fail_lists.load(Ordering::Relaxed) {
                return Err(dfs::Error::S3("listing unavailable".into()));
            }
            let prefix = format!("catalog/{}", prefix.unwrap_or_default());
            // Force backend pagination even when the caller requests a large page.
            let limit = max_keys.unwrap_or(1000).min(2) as usize;
            let objects = self.objects.lock().unwrap();
            let mut matches = objects.keys().filter(|key| {
                key.strip_prefix(&prefix)
                    .is_some_and(|key| key > start_after)
            });
            let page: Vec<_> = matches
                .by_ref()
                .take(limit)
                .map(|key| ListObjectContent {
                    key: key.clone(),
                    ..Default::default()
                })
                .collect();
            let more = matches.next().is_some();
            let next = more.then(|| page.last().unwrap().key[prefix.len()..].to_owned());
            Ok((page, more, next))
        }
    }

    fn tso(now: DateTime<Utc>) -> u64 {
        TimeStamp::compose(now.timestamp_millis() as u64, 7).into_inner()
    }

    #[test]
    fn test_recent_catalog_loads_recent_manifests_and_filters_multiple_keyspaces_inclusively() {
        let dfs = CatalogDfs::default();
        let now = Utc::now();
        let cutoff = tso(now - chrono::Duration::days(3));
        let recent = tso(now - chrono::Duration::hours(1));
        let old = dfs.publish(1, tso(now - chrono::Duration::days(4)));
        dfs.objects
            .lock()
            .unwrap()
            .insert(old, Bytes::from_static(b"old corrupt manifest"));
        let boundary_key = dfs.publish(1, cutoff);
        dfs.publish_attempt("scheduled/", 2, recent, 0);
        dfs.publish(10, recent);
        for key in [
            "manual/1/invalid.packed.meta",
            "manual/1/18446744073709551615.packed.meta",
            "manual/1/18446744073709551615-invalid.packed.meta",
            "manual/1/nested/00000000000000000999.packed.meta",
            "manual/1/00000000000000000000.tmp",
        ] {
            dfs.objects.lock().unwrap().insert(
                format!("catalog/{ONLINE_PACKED_BACKUP_PREFIX}{key}"),
                Bytes::new(),
            );
        }
        dfs.get_runtime().block_on(async {
            let catalog = Catalog::load(&dfs, now).await.unwrap();
            assert_eq!(dfs.reads.load(Ordering::Relaxed), 3);
            let listed = catalog.list(&[2, 1, 2, 99], cutoff, now);
            assert_eq!(
                listed
                    .data
                    .iter()
                    .map(|b| (b.keyspace_id, b.backup_ts))
                    .collect::<Vec<_>>(),
                vec![(1, cutoff), (2, recent)]
            );
            assert_eq!(listed.data[0].path, format!("bucket/{boundary_key}"));
            assert_eq!(catalog.list(&[1, 2], cutoff + 1, now).data.len(), 1);
            assert_eq!(catalog.list(&[], 0, now).data.len(), 3);
            assert!(catalog.list(&[], recent + 1, now).data.is_empty());
            assert_eq!(catalog.latest(2, now).unwrap().backup_ts, recent);
            let lists = dfs.lists.load(Ordering::Relaxed);
            let reads = dfs.reads.load(Ordering::Relaxed);
            dfs.fail_lists.store(true, Ordering::Relaxed);
            catalog.list(&[1, 2], 0, now);
            catalog.latest(1, now).unwrap();
            assert_eq!(dfs.lists.load(Ordering::Relaxed), lists);
            assert_eq!(dfs.reads.load(Ordering::Relaxed), reads);
        });
    }

    #[test]
    fn test_recent_catalog_records_successes_and_expires_old_entries() {
        let dfs = CatalogDfs::default();
        let now = Utc::now();
        let boundary = cutoff_ts(now);
        dfs.publish(1, boundary);
        dfs.get_runtime().block_on(async {
            let mut catalog = Catalog::load(&dfs, now).await.unwrap();
            let recent = tso(now);
            let key = dfs.publish(2, recent);
            let backup = load(&dfs, key, (2, recent)).await.unwrap();
            let results = vec![
                PackKeyspaceResult::Succeeded {
                    keyspace_name: "tenant-2".into(),
                    backup,
                },
                PackKeyspaceResult::Failed {
                    keyspace_name: "tenant-3".into(),
                    error: "unavailable".into(),
                },
            ];
            catalog.record_results(&results);
            catalog.record_results(&results);
            assert_eq!(catalog.list(&[], 0, now).data.len(), 2);
            assert_eq!(catalog.latest(1, now).unwrap().backup_ts, boundary);
            let later = now + chrono::Duration::hours(1);
            // Queries enforce the cutoff even before the maintenance thread runs.
            assert!(matches!(
                catalog.latest(1, later),
                Err(Error::NotFound { .. })
            ));
            assert!(catalog.list(&[1], 0, later).data.is_empty());
            assert_eq!(catalog.latest(2, later).unwrap().backup_ts, recent);
            assert_eq!(catalog.list(&[], 0, later).data.len(), 1);
            assert!(catalog.keyspaces.contains_key(&1));
            catalog.prune(later);
            assert!(!catalog.keyspaces.contains_key(&1));
            catalog.prune(now + chrono::Duration::days(4));
            assert!(catalog.keyspaces.is_empty());
        });
    }

    #[test]
    fn test_recent_catalog_rejects_corrupt_and_mismatched_recent_manifests() {
        let dfs = CatalogDfs::default();
        let now = Utc::now();
        let ts = tso(now);
        let key = dfs.publish(1, ts);
        dfs.get_runtime().block_on(async {
            dfs.objects
                .lock()
                .unwrap()
                .insert(key.clone(), Bytes::from_static(b"invalid"));
            Catalog::load(&dfs, now).await.err().unwrap();
            let mismatched = PackedBackup {
                keyspace_id: 2,
                backup_ts: ts,
                ..Default::default()
            };
            dfs.objects
                .lock()
                .unwrap()
                .insert(key.clone(), mismatched.write_to_bytes().unwrap().into());
            Catalog::load(&dfs, now).await.err().unwrap();
            dfs.objects.lock().unwrap().remove(&key);
            load(&dfs, key, (1, ts)).await.unwrap_err();
            dfs.fail_lists.store(true, Ordering::Relaxed);
            Catalog::load(&dfs, now).await.err().unwrap();
        });
    }

    #[test]
    fn test_clock_rollback_lists_evicted_publication_below_resolved_ts() {
        let dfs = Arc::new(CatalogDfs::default());
        let now = Utc::now();
        let ahead = now + chrono::Duration::hours(1);
        let cursor = cutoff_ts(now + chrono::Duration::minutes(30));
        let boundary = cutoff_ts(ahead);
        dfs.publish(1, cursor);
        dfs.publish(2, boundary);
        let pd = ProgressPd::default();
        pd.next.store(tso(now), Ordering::SeqCst);
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        br.context.runtime.block_on(async {
            assert_eq!(
                list(&br, &[1], cursor).await.unwrap().data[0].backup_ts,
                cursor
            );
            {
                let mut cache = br.context.packed_backup.catalog.lock().await;
                cache.prune(ahead);
                cache.prune(now);
                assert!(!cache.keyspaces.contains_key(&1));
            }
            let resolved = br
                .context
                .packed_backup
                .progress
                .resolved_ts(&pd)
                .await
                .unwrap();
            assert!(cursor < resolved);
            let rows = list(&br, &[1], cursor).await.unwrap().data;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].backup_ts, cursor);
            assert_eq!(latest(&br, 1).await.unwrap().backup_ts, cursor);

            // Equality at the coverage bound and a known newer latest use memory.
            dfs.fail_lists.store(true, Ordering::Relaxed);
            assert_eq!(
                list(&br, &[2], boundary).await.unwrap().data[0].backup_ts,
                boundary
            );
            assert_eq!(latest(&br, 2).await.unwrap().backup_ts, boundary);
            list(&br, &[1], cursor).await.unwrap_err();
            assert!(matches!(latest(&br, 1).await, Err(Error::DfsError(_))));
        });
    }

    #[test]
    fn test_historical_queries_read_filtered_dfs_history_without_expanding_cache() {
        let dfs = Arc::new(CatalogDfs::default());
        let now = Utc::now();
        let older = tso(now - chrono::Duration::days(5));
        let old = tso(now - chrono::Duration::days(4));
        let recent = tso(now - chrono::Duration::hours(1));
        dfs.publish(1, older);
        dfs.publish_attempt("scheduled/", 1, old, 0);
        dfs.publish(1, recent);
        let other = dfs.publish(2, old);
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        br.context.runtime.block_on(async {
            // Recent initialization skips old manifests. Historical queries
            // must still find them without adding them to the shared cache.
            br.context
                .packed_backup
                .ensure_catalog_loaded(dfs.as_ref())
                .await
                .unwrap();
            let entries = list(&br, &[1, 1, 99], old).await.unwrap().data;
            assert_eq!(
                entries.iter().map(|b| b.backup_ts).collect::<Vec<_>>(),
                vec![old, recent]
            );
            assert_eq!(list(&br, &[1], old + 1).await.unwrap().data.len(), 1);
            assert_eq!(list(&br, &[1], 0).await.unwrap().data.len(), 3);
            let all = list(&br, &[], 0).await.unwrap().data;
            assert_eq!(
                all.iter()
                    .map(|b| (b.keyspace_id, b.backup_ts))
                    .collect::<Vec<_>>(),
                vec![(1, older), (1, old), (1, recent), (2, old)]
            );
            assert_eq!(
                br.context
                    .packed_backup
                    .catalog
                    .lock()
                    .await
                    .list(&[], 0, now)
                    .data
                    .len(),
                1
            );

            // Corruption outside the requested keyspace/range is irrelevant;
            // corruption inside it must fail rather than return partial data.
            let too_old = dfs.publish(1, older);
            for key in [other, too_old] {
                dfs.objects
                    .lock()
                    .unwrap()
                    .insert(key, Bytes::from_static(b"invalid"));
            }
            assert_eq!(list(&br, &[1], old).await.unwrap().data.len(), 2);
            list(&br, &[], 0).await.unwrap_err();
            dfs.fail_lists.store(true, Ordering::Relaxed);
            list(&br, &[1], old).await.unwrap_err();
            assert_eq!(list(&br, &[1], recent).await.unwrap().data.len(), 1);
        });
    }

    #[test]
    fn test_listing_http_defaults_to_last_24_hours_and_preserves_explicit_ts() {
        let dfs = Arc::new(CatalogDfs::default());
        let now = Utc::now();
        let timestamps = [96, 25, 23, 1].map(|hours| tso(now - chrono::Duration::hours(hours)));
        for ts in timestamps {
            dfs.publish(1, ts);
        }
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            for (query, expected) in [
                ("?keyspace_id=1".to_owned(), timestamps[2..].to_vec()),
                ("?keyspace_id=1&ts=0".to_owned(), timestamps.to_vec()),
                (
                    format!("?keyspace_id=1&ts={}", timestamps[1]),
                    timestamps[1..].to_vec(),
                ),
            ] {
                let request = Request::get(format!("/api/v1/x/packed_backups{query}"))
                    .body(Body::empty())
                    .unwrap();
                let response = super::super::v1x::serve(br.clone(), request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let listed: ListPackedBackupResponse = serde_json::from_slice(
                    &hyper::body::to_bytes(response.into_body()).await.unwrap(),
                )
                .unwrap();
                assert_eq!(
                    listed.data.iter().map(|b| b.backup_ts).collect::<Vec<_>>(),
                    expected
                );
            }
            let lists = dfs.lists.load(Ordering::Relaxed);
            dfs.fail_lists.store(true, Ordering::Relaxed);
            let response = super::super::v1x::serve(
                br.clone(),
                Request::get("/api/v1/x/packed_backups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(dfs.lists.load(Ordering::Relaxed), lists);
        });
    }

    #[test]
    fn test_historical_http_reads_explicit_zero_and_merges_live_publications() {
        let dfs = Arc::new(CatalogDfs::default());
        let now = Utc::now();
        let old = tso(now - chrono::Duration::days(4));
        dfs.publish(1, old);
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let request = |query: &str| {
                Request::get(format!("/api/v1/x/packed_backups{query}"))
                    .body(Body::empty())
                    .unwrap()
            };
            dfs.pause_reads.store(true, Ordering::Relaxed);
            let scan = super::super::v1x::serve(br.clone(), request("?keyspace_id=1&ts=0"));
            tokio::pin!(scan);
            tokio::select! {
                result = &mut scan => panic!("history scan must pause: {}", result.is_ok()),
                () = dfs.read_started.notified() => {},
            }
            // The scan has listed the manual directory. Publish two manual
            // attempts that it can only discover through the live catalog.
            let live_ts = tso(now);
            record_publication(&br, &dfs, 1, live_ts).await;
            let live_key = dfs.publish_attempt("manual/", 1, live_ts, 1);
            let backup = load(dfs.as_ref(), live_key.clone(), (1, live_ts))
                .await
                .unwrap();
            br.context
                .packed_backup
                .catalog
                .lock()
                .await
                .record_results(&[PackKeyspaceResult::Succeeded {
                    keyspace_name: backup.keyspace_name.clone(),
                    backup,
                }]);
            let live = br
                .context
                .packed_backup
                .catalog
                .lock()
                .await
                .list(&[1], live_ts, now);
            assert_eq!(live.data.len(), 1);
            assert_eq!(live.data[0].path, format!("bucket/{live_key}"));
            dfs.resume_reads.notify_one();
            let response = scan.await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let response: ListPackedBackupResponse =
                serde_json::from_slice(&hyper::body::to_bytes(response.into_body()).await.unwrap())
                    .unwrap();
            assert_eq!(
                response
                    .data
                    .iter()
                    .map(|b| b.backup_ts)
                    .collect::<Vec<_>>(),
                vec![old, live_ts]
            );
            assert!(!br.context.packed_backup.is_catalog_loaded());
            assert_eq!(response.data[1].path, live.data[0].path);
            // Rebuilding from both manifests also yields one restore point.
            let rebuilt = Catalog::load(dfs.as_ref(), now).await.unwrap();
            assert_eq!(rebuilt.list(&[1], live_ts, now).data.len(), 1);
            // A later historical scan must omit a cached manifest removed by retention.
            dfs.objects.lock().unwrap().remove(&live_key).unwrap();
            let response = super::super::v1x::serve(br.clone(), request("?ts=0"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let response: ListPackedBackupResponse =
                serde_json::from_slice(&hyper::body::to_bytes(response.into_body()).await.unwrap())
                    .unwrap();
            assert_eq!(response.data.len(), 2);
            assert_eq!(response.data[0].backup_ts, old);
            assert_eq!(response.data[1].backup_ts, live_ts);
            assert_ne!(response.data[1].path, live.data[0].path);
            let remaining_key = response.data[1].path.strip_prefix("bucket/").unwrap();
            dfs.objects.lock().unwrap().remove(remaining_key).unwrap();
            assert_eq!(list(&br, &[1], 0).await.unwrap().data.len(), 1);
            dfs.fail_lists.store(true, Ordering::Relaxed);
            let response = super::super::v1x::serve(br.clone(), request("?ts=0"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        });
    }

    #[test]
    fn test_catalog_retry_merges_publications_without_blocking_on_history() {
        let dfs = Arc::new(CatalogDfs::default());
        let now = Utc::now();
        let old_ts = tso(now - chrono::Duration::hours(1));
        dfs.publish(1, old_ts);
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        br.context.runtime.block_on(async {
            dfs.fail_lists.store(true, Ordering::Relaxed);
            br.context
                .packed_backup
                .ensure_catalog_loaded(dfs.as_ref())
                .await
                .unwrap_err();
            assert!(!br.context.packed_backup.is_catalog_loaded());

            // A slow retry must allow live results to be recorded immediately.
            dfs.fail_lists.store(false, Ordering::Relaxed);
            dfs.pause_reads.store(true, Ordering::Relaxed);
            let retry = br.context.packed_backup.ensure_catalog_loaded(dfs.as_ref());
            tokio::pin!(retry);
            tokio::select! {
                result = &mut retry => panic!("history scan must pause: {}", result.is_ok()),
                () = dfs.read_started.notified() => {},
            }
            // Prune while the scan is paused. Publications at the bound are
            // cached immediately, while older ones remain available in DFS.
            let ahead = now + chrono::Duration::days(3);
            let boundary = cutoff_ts(ahead);
            br.context.packed_backup.catalog.lock().await.prune(ahead);
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                record_publication(&br, &dfs, 2, boundary),
            )
            .await
            .expect("publication must not wait for historical IO");
            let skipped_ts = old_ts + 1;
            record_publication(&br, &dfs, 1, skipped_ts).await;
            dfs.resume_reads.notify_one();
            retry.await.unwrap();
            let catalog = br.context.packed_backup.catalog.lock().await;
            assert_eq!(catalog.complete_from, boundary);
            let listed = catalog.list(&[], 0, now);
            assert_eq!(listed.data.len(), 2);
            assert_eq!(listed.data[0].backup_ts, old_ts);
            assert_eq!(listed.data[1].backup_ts, boundary);
            drop(catalog);
            // After the clock rolls back, the older cached hit must not hide the newer
            // backup.
            assert_eq!(latest(&br, 1).await.unwrap().backup_ts, skipped_ts);
            assert!(br.context.packed_backup.is_catalog_loaded());
            assert!(br.context.packed_backup.schedule_store.get().is_none());
        });
    }

    #[test]
    fn test_recent_catalog_http_filters_ts_and_retries_initialization() {
        let dfs = Arc::new(CatalogDfs::default());
        let now = Utc::now();
        let ts = tso(now - chrono::Duration::hours(1));
        dfs.publish(1, ts);
        dfs.publish(2, ts);
        for _ in 0..2 {
            let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
            Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
            let br = Arc::new(br);
            br.context.runtime.block_on(async {
                let request = |suffix: String| {
                    Request::get(format!("/api/v1/x/packed_backups{suffix}"))
                        .body(Body::empty())
                        .unwrap()
                };
                dfs.fail_lists.store(true, Ordering::Relaxed);
                let response = super::super::v1x::serve(br.clone(), request(String::new()))
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
                dfs.fail_lists.store(false, Ordering::Relaxed);
                let response = super::super::v1x::serve(
                    br.clone(),
                    request(format!("?keyspace_ids=2,1,2&ts={ts}")),
                )
                .await
                .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let listed: ListPackedBackupResponse = serde_json::from_slice(
                    &hyper::body::to_bytes(response.into_body()).await.unwrap(),
                )
                .unwrap();
                assert_eq!(listed.data.len(), 2);
                let reads = dfs.reads.load(Ordering::Relaxed);
                let lists = dfs.lists.load(Ordering::Relaxed);
                dfs.fail_lists.store(true, Ordering::Relaxed);
                let response = super::super::v1x::serve(
                    br.clone(),
                    request(format!("?keyspace_ids=1,2&ts={}", ts + 1)),
                )
                .await
                .unwrap();
                let listed: ListPackedBackupResponse = serde_json::from_slice(
                    &hyper::body::to_bytes(response.into_body()).await.unwrap(),
                )
                .unwrap();
                assert!(listed.data.is_empty());
                let single_query = format!("?keyspace_id=1&ts={ts}");
                let all_query = format!("?ts={ts}");
                for (method, suffix, status) in [
                    (Method::GET, single_query.as_str(), StatusCode::OK),
                    (Method::GET, all_query.as_str(), StatusCode::OK),
                    (Method::GET, "/latest?keyspace_id=1", StatusCode::OK),
                    (Method::GET, "/latest?keyspace_id=99", StatusCode::NOT_FOUND),
                    (Method::GET, "/latest", StatusCode::BAD_REQUEST),
                    (
                        Method::GET,
                        "?keyspace_ids=1,invalid",
                        StatusCode::BAD_REQUEST,
                    ),
                    (Method::GET, "?keyspace_ids=1,,2", StatusCode::BAD_REQUEST),
                    (Method::GET, "?keyspace_id=invalid", StatusCode::BAD_REQUEST),
                    (Method::GET, "?ts=invalid", StatusCode::BAD_REQUEST),
                    (Method::GET, "?ts=-1", StatusCode::BAD_REQUEST),
                    (Method::GET, "?max_count=1", StatusCode::BAD_REQUEST),
                    (Method::PUT, "", StatusCode::METHOD_NOT_ALLOWED),
                ] {
                    let req = Request::builder()
                        .method(method)
                        .uri(format!("/api/v1/x/packed_backups{suffix}"))
                        .body(Body::empty())
                        .unwrap();
                    let response = super::super::v1x::serve(br.clone(), req).await.unwrap();
                    assert_eq!(response.status(), status, "{suffix}");
                }
                assert_eq!(dfs.reads.load(Ordering::Relaxed), reads);
                assert_eq!(dfs.lists.load(Ordering::Relaxed), lists);
            });
        }
    }
}
