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

use std::{collections::BTreeMap, ops::Bound, sync::Arc, time::Duration};

use chrono::{DateTime, FixedOffset, TimeZone, Timelike, Utc};
use hyper::{Body, Method, Request, Response, StatusCode, body::HttpBody};
use kvengine::dfs::{self, Dfs};
use serde::{Deserialize, Serialize};
use tikv_util::{HandyRwLock, box_err, info, warn};

use super::{NativeBrManager, v1x};
use crate::{
    common::{make_json_response, make_response},
    error::{Error, Result},
    metrics::NATIVE_BR_COUNTER_VEC,
    worker_limiter::WorkerLifecycle,
};

const SCHEDULED_PACK_BATCH_SIZE: usize = 1000;
const POLL_INTERVAL: Duration = Duration::from_secs(30);
const MAX_CONFIG_BYTES: usize = 64 * 1024 * 1024;
const SCHEDULE_STATE_PATH: &str = "packed-backup-schedule/state.json";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ScheduleConfig {
    interval_minutes: i64,
    start_time: DateTime<FixedOffset>,
}

impl ScheduleConfig {
    fn validate(&self) -> Result<()> {
        if self.start_time.second() != 0 || self.start_time.nanosecond() != 0 {
            return Err(Error::CheckError(
                "start_time must have zero seconds and fractional seconds".into(),
            ));
        }
        self.start_time
            .checked_add_signed(self.interval()?)
            .ok_or_else(|| Error::CheckError("backup interval is out of range".into()))?;
        Ok(())
    }

    fn interval(&self) -> Result<chrono::Duration> {
        if self.interval_minutes < 1 {
            return Err(Error::CheckError(
                "interval_minutes must be at least 1".into(),
            ));
        }
        self.interval_minutes
            .checked_mul(60_000)
            .map(chrono::Duration::milliseconds)
            .ok_or_else(|| Error::CheckError("interval_minutes is out of range".into()))
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchedulerConfig {
    keyspaces: BTreeMap<String, ScheduleConfig>,
}

impl SchedulerConfig {
    fn validate(&self) -> Result<()> {
        for (name, config) in &self.keyspaces {
            validate_keyspace(name, Some(config))?;
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchedulerPatch {
    // Omitted names are unchanged; null removes that keyspace's schedule.
    #[serde(default)]
    keyspaces: BTreeMap<String, Option<ScheduleConfig>>,
}

impl SchedulerPatch {
    fn validate(&self) -> Result<()> {
        for (name, config) in &self.keyspaces {
            validate_keyspace(name, config.as_ref())?;
        }
        Ok(())
    }
}

fn validate_keyspace(name: &str, config: Option<&ScheduleConfig>) -> Result<()> {
    if name.is_empty() {
        return Err(Error::CheckError("keyspace name must be nonempty".into()));
    }
    if let Some(config) = config {
        config.validate()?;
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ScheduledJob {
    config: ScheduleConfig,
    next_run: DateTime<Utc>,
}

impl ScheduledJob {
    fn reconcile(previous: Option<Self>, config: ScheduleConfig) -> Self {
        let next_run = previous
            .filter(|previous| previous.config == config)
            .map_or(config.start_time.with_timezone(&Utc), |previous| {
                previous.next_run
            });
        Self { config, next_run }
    }

    /// Coalesce missed periods and advance to the first slot after the
    /// reference time.
    fn claim(&mut self, reference_time: DateTime<Utc>) -> Result<Option<DateTime<Utc>>> {
        if self.next_run > reference_time {
            return Ok(None);
        }
        let interval = self.config.interval()?;
        let missed = (reference_time - self.next_run).num_seconds() / interval.num_seconds();
        let scheduled_at = self
            .next_run
            .checked_add_signed(chrono::Duration::seconds(missed * interval.num_seconds()))
            .ok_or_else(|| Error::CheckError("schedule time is out of range".into()))?;
        self.next_run = scheduled_at
            .checked_add_signed(interval)
            .ok_or_else(|| Error::CheckError("next schedule time is out of range".into()))?;
        Ok(Some(scheduled_at))
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct ScheduleState {
    keyspaces: BTreeMap<String, ScheduledJob>,
    // Tracks unsaved next_run updates; configuration changes are saved directly.
    #[serde(skip)]
    changed: bool,
}

impl ScheduleState {
    async fn save(&mut self, dfs: &dyn Dfs, key: &str) -> Result<()> {
        dfs.put_object(
            key.to_owned(),
            serde_json::to_vec(self)?.into(),
            key.to_owned(),
        )
        .await?;
        self.changed = false;
        Ok(())
    }

    /// Collect one batch after the last attempted name, including only jobs due
    /// at tick start.
    fn due_backups(
        &self,
        now: DateTime<Utc>,
        after: Option<&str>,
    ) -> Vec<(String, ScheduleConfig)> {
        self.keyspaces
            .range::<str, _>((
                after.map_or(Bound::Unbounded, Bound::Excluded),
                Bound::Unbounded,
            ))
            .filter(|(_, job)| job.next_run <= now)
            .take(SCHEDULED_PACK_BATCH_SIZE)
            .map(|(name, job)| (name.clone(), job.config.clone()))
            .collect()
    }

    /// Claim slots through batch start for successful keyspaces. Failed
    /// keyspaces remain due for the next tick.
    fn finish_backups(
        &mut self,
        due: &[(String, ScheduleConfig)],
        started_at: DateTime<Utc>,
        result: Result<Vec<v1x::PackKeyspaceResult>>,
    ) -> Result<()> {
        let results = match result {
            Ok(results) => results,
            Err(err) => {
                warn!("scheduled online pack failed"; "err" => ?err);
                return Ok(());
            }
        };
        if results.len() != due.len() {
            return Err(Error::Other(box_err!(
                "online pack returned {} results for {} scheduled keyspaces",
                results.len(),
                due.len()
            )));
        }
        // Online pack preserves the input order.
        for ((name, config), result) in due.iter().zip(results) {
            match result {
                v1x::PackKeyspaceResult::Succeeded { backup, .. } => {
                    info!("scheduled online pack keyspace succeeded";
                        "keyspace" => name, "path" => &backup.path, "backup_ts" => backup.backup_ts);
                    if let Some(job) = self.keyspaces.get_mut(name) {
<<<<<<< HEAD
                        if job.config == *config {
                            // The TSO's physical component is milliseconds since the epoch.
                            let backup_time = Utc
                                .timestamp_millis_opt(
                                    TimeStamp::new(backup.backup_ts).physical() as i64
                                )
                                .single()
                                .expect("PD physical timestamp fits a UTC datetime");
                            if job.claim(backup_time)?.is_some() {
                                self.changed = true;
                            }
=======
                        if job.config == *config && job.claim(started_at)?.is_some() {
                            self.changed = true;
>>>>>>> 81b56618f5 (native_br: fix restore lock resolution and use the minimum TSO for online snapshots (#7385))
                        }
                    }
                }
                v1x::PackKeyspaceResult::Failed { error, .. } => {
                    warn!("scheduled online pack keyspace failed";
                        "keyspace" => name, "error" => error);
                }
            }
        }
        Ok(())
    }

    fn replace_config(&mut self, config: SchedulerConfig) {
        let mut previous = std::mem::take(&mut self.keyspaces);
        self.keyspaces = config
            .keyspaces
            .into_iter()
            .map(|(name, config)| {
                let job = ScheduledJob::reconcile(previous.remove(&name), config);
                (name, job)
            })
            .collect();
    }

    /// Apply explicit changes while retaining progress for omitted or unchanged
    /// schedules. Deleting a missing schedule is idempotent.
    fn patch_config(&mut self, patch: SchedulerPatch) {
        for (name, config) in patch.keyspaces {
            let previous = self.keyspaces.remove(&name);
            if let Some(config) = config {
                self.keyspaces
                    .insert(name, ScheduledJob::reconcile(previous, config));
            }
        }
    }
}

// Initialized once per worker. Its mutex serializes configuration changes
// and scheduling progress. Tick persistence is best effort.
pub(super) struct ScheduleStore {
    dfs: Arc<dyn Dfs>,
    key: String,
    state: Option<ScheduleState>,
}

impl ScheduleStore {
    async fn load(dfs: Arc<dyn Dfs>) -> Result<Self> {
        let key = format!(
            "{}/{}",
            dfs.get_prefix().trim_end_matches('/'),
            SCHEDULE_STATE_PATH
        );
        let state = match dfs
            .get_object(key.clone(), key.clone(), Default::default())
            .await
        {
            Ok(bytes) => Some(serde_json::from_slice(&bytes)?),
            Err(dfs::Error::NoSuchKey(_)) => None,
            Err(err) => return Err(err.into()),
        };
        Ok(Self { dfs, key, state })
    }

    /// Apply validated changes in memory and persist even an identical API
    /// retry.
    async fn update(&mut self, apply: impl FnOnce(&mut ScheduleState)) -> Result<&ScheduleState> {
        let state = self.state.get_or_insert_default();
        apply(state);
        state.save(self.dfs.as_ref(), &self.key).await?;
        Ok(state)
    }

    async fn flush(&mut self) -> Result<()> {
        if let Some(state) = &mut self.state {
            if state.changed {
                state.save(self.dfs.as_ref(), &self.key).await?;
            }
        }
        Ok(())
    }

    async fn delete(&mut self) -> Result<()> {
        self.state = None;
        match self
            .dfs
            .delete_object(self.key.clone(), self.key.clone())
            .await
        {
            Ok(()) | Err(dfs::Error::NoSuchKey(_)) => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

async fn schedule_store(br: &NativeBrManager) -> Result<&tokio::sync::Mutex<ScheduleStore>> {
    br.context
        .packed_backup
        .schedule_store
        .get_or_try_init(|| async {
            let store = ScheduleStore::load(br.context.dfs.clone()).await?;
            Ok(tokio::sync::Mutex::new(store))
        })
        .await
}

async fn read_json<T: serde::de::DeserializeOwned>(mut body: Body) -> Result<T> {
    let mut bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        if chunk.len() > MAX_CONFIG_BYTES - bytes.len() {
            return Err(Error::CheckError("schedule body exceeds 64 MiB".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|err| Error::CheckError(format!("invalid schedule JSON: {err}")))
}

async fn read_config(body: Body) -> Result<SchedulerConfig> {
    let config: SchedulerConfig = read_json(body).await?;
    config.validate()?;
    Ok(config)
}

pub(super) async fn serve(br: Arc<NativeBrManager>, req: Request<Body>) -> Response<Body> {
    let runtime = br.context.runtime.clone();
    let result = runtime
        .spawn(handle(br, req))
        .await
        .map_err(|err| Error::Other(box_err!("schedule request task failed: {}", err)))
        .and_then(|result| result);
    match result {
        Ok(response) => response,
        Err(err) => v1x::HttpError::from(err).into_response(),
    }
}

async fn handle(br: Arc<NativeBrManager>, req: Request<Body>) -> Result<Response<Body>> {
    match *req.method() {
        Method::PUT => {
            let config = read_config(req.into_body()).await?;
            update_schedule(&br, |state| state.replace_config(config)).await
        }
        Method::PATCH => {
            let patch: SchedulerPatch = read_json(req.into_body()).await?;
            patch.validate()?;
            update_schedule(&br, |state| state.patch_config(patch)).await
        }
        Method::GET => {
            let keyspace =
                url::form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
                    .find(|(name, _)| name == "keyspace")
                    .map(|(_, value)| value.into_owned());
            let store = schedule_store(&br).await?.lock().await;
            let state = store.state.as_ref().ok_or_else(|| {
                Error::noted_not_found("packed_backup_schedule", "no schedule configured")
            })?;
            if let Some(name) = keyspace {
                let view = ScheduleState {
                    keyspaces: state
                        .keyspaces
                        .get(&name)
                        .map(|job| (name, job.clone()))
                        .into_iter()
                        .collect(),
                    ..Default::default()
                };
                Ok(make_json_response(StatusCode::OK, &view))
            } else {
                Ok(make_json_response(StatusCode::OK, state))
            }
        }
        Method::DELETE => {
            schedule_store(&br).await?.lock().await.delete().await?;
            Ok(make_response(StatusCode::NO_CONTENT, Body::empty()))
        }
        _ => Ok(make_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "Invalid method",
        )),
    }
}

/// Serialize configuration updates with scheduling claims and progress writes.
async fn update_schedule(
    br: &NativeBrManager,
    apply: impl FnOnce(&mut ScheduleState),
) -> Result<Response<Body>> {
    let mut store = schedule_store(br).await?.lock().await;
    Ok(make_json_response(
        StatusCode::OK,
        store.update(apply).await?,
    ))
}

pub(crate) fn start_packed_backup_scheduler(br: Arc<NativeBrManager>, lifecycle: WorkerLifecycle) {
    if !br.config.rl().native_br.packed_backup_schedule_enabled {
        return;
    }
    let context = br.context.clone();
    let catalog_lifecycle = lifecycle.clone();
    br.context.runtime.clone().spawn(async move {
        while catalog_lifecycle.is_accepting() {
            match context
                .packed_backup
                .ensure_catalog_loaded(context.dfs.as_ref())
                .await
            {
                Ok(()) => return,
                Err(err) => warn!("packed backup catalog initialization failed"; "err" => ?err),
            }
            tokio::select! {
                _ = catalog_lifecycle.closed() => return,
                _ = tokio::time::sleep(POLL_INTERVAL) => {}
            }
        }
    });
    br.context.runtime.clone().spawn(async move {
        while lifecycle.is_accepting() {
            if let Err(err) = tick(&br, &lifecycle).await {
                warn!("packed backup scheduler failed"; "err" => ?err);
                NATIVE_BR_COUNTER_VEC
                    .with_label_values(&["scheduled_pack_fail"])
                    .inc();
            }
            tokio::select! {
                _ = lifecycle.closed() => return,
                _ = tokio::time::sleep(POLL_INTERVAL) => {}
            }
        }
    });
}

/// Dispatch jobs due at tick start in sequential batches.
async fn run_due_backups(
    br: &Arc<NativeBrManager>,
    store: &tokio::sync::Mutex<ScheduleStore>,
    lifecycle: &WorkerLifecycle,
) -> Result<()> {
    let tick_start = Utc::now();
    let mut after = None;
    while lifecycle.is_accepting() {
        let (started_at, due) = {
            let store = store.lock().await;
            let Some(state) = &store.state else { break };
            let started_at = Utc::now();
            // A clock rollback can put a previously due slot ahead of this batch.
            (
                started_at,
                state.due_backups(tick_start.min(started_at), after.as_deref()),
            )
        };
        let Some((last, _)) = due.last() else { break };
        // Advance past failures as well. They remain due for the following tick.
        after = Some(last.clone());
        let keyspace_count = due.len();
        let names = due.iter().map(|(name, _)| name.clone()).collect();
        info!("scheduled online pack started"; "started_at" => %started_at,
            "keyspace_count" => keyspace_count);
        // Wait for this batch before another tick can claim the same keyspaces.
        let result = br
            .context
            .runtime
            .spawn(v1x::run_scheduled_pack(br.clone(), names))
            .await
            .map_err(|err| Error::Other(box_err!("scheduled pack task failed: {}", err)))
            .and_then(|result| result);
        let successes = result.as_ref().map_or(0, |results| {
            results
                .iter()
                .filter(|result| matches!(result, v1x::PackKeyspaceResult::Succeeded { .. }))
                .count()
        });
        if let Some(state) = store.lock().await.state.as_mut() {
            state.finish_backups(&due, started_at, result)?;
        }
        info!("scheduled online pack completed"; "started_at" => %started_at,
            "keyspace_count" => keyspace_count, "succeeded" => successes,
            "failed" => keyspace_count - successes);
        let metric = if successes == keyspace_count {
            "scheduled_pack_success"
        } else {
            "scheduled_pack_fail"
        };
        NATIVE_BR_COUNTER_VEC.with_label_values(&[metric]).inc();
        if keyspace_count < SCHEDULED_PACK_BATCH_SIZE {
            break;
        }
    }
    Ok(())
}

async fn tick(br: &Arc<NativeBrManager>, lifecycle: &WorkerLifecycle) -> Result<()> {
    // Keep the worker runtimes alive through execution and progress persistence.
    let Some(_work) = lifecycle.try_admit() else {
        return Ok(());
    };
    let store = schedule_store(br).await?;
    if let Err(err) = run_due_backups(br, store, lifecycle).await {
        warn!("scheduled online pack failed"; "err" => ?err);
        NATIVE_BR_COUNTER_VEC
            .with_label_values(&["scheduled_pack_fail"])
            .inc();
    }
    // Keep progress in memory even when DFS is unavailable. The next tick
    // claims from this state and tries to persist its latest times again.
    if let Err(err) = store.lock().await.flush().await {
        warn!("packed backup schedule persistence failed"; "err" => ?err);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use engine_traits::ListObjectContent;
    use kvengine::dfs::{InMemFs, Options};
    use tikv::storage::mvcc::TimeStamp;
    use tikv_util::config::ReadableDuration;

    use super::*;

    struct TestDfs {
        inner: InMemFs,
        objects: Mutex<BTreeMap<String, Bytes>>,
        fail_reads: AtomicBool,
        fail_writes: AtomicBool,
        lose_write_response: AtomicBool,
        fail_lists: AtomicBool,
        reads: AtomicUsize,
        writes: AtomicUsize,
    }

    impl Default for TestDfs {
        fn default() -> Self {
            Self {
                inner: InMemFs::new(),
                objects: Mutex::new(BTreeMap::new()),
                fail_reads: AtomicBool::new(false),
                fail_writes: AtomicBool::new(false),
                lose_write_response: AtomicBool::new(false),
                fail_lists: AtomicBool::new(false),
                reads: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
            }
        }
    }

    impl TestDfs {
        fn write_response(&self) -> dfs::Result<()> {
            if self.lose_write_response.load(Ordering::Relaxed) {
                return Err(dfs::Error::S3("response lost".into()));
            }
            Ok(())
        }
    }

    #[async_trait]
    impl Dfs for TestDfs {
        async fn exists(&self, id: u64, opts: Options) -> dfs::Result<bool> {
            self.inner.exists(id, opts).await
        }
        async fn size(&self, id: u64, opts: Options) -> dfs::Result<u64> {
            self.inner.size(id, opts).await
        }
        async fn read_file(&self, id: u64, opts: Options) -> dfs::Result<Bytes> {
            self.inner.read_file(id, opts).await
        }
        async fn create(&self, id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
            self.inner.create(id, data, opts).await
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
            "schedule-test".into()
        }
        async fn list(
            &self,
            _start: &str,
            _prefix: Option<&str>,
            _max: Option<u32>,
        ) -> dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
            if self.fail_lists.load(Ordering::Relaxed) {
                return Err(dfs::Error::S3("listing unavailable".into()));
            }
            Ok((Vec::new(), false, None))
        }
        async fn get_object(
            &self,
            key: String,
            _name: String,
            _opts: engine_traits::GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if self.fail_reads.load(Ordering::Relaxed) {
                return Err(dfs::Error::S3("unavailable".into()));
            }
            self.objects
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .ok_or(dfs::Error::NoSuchKey(key))
        }
        async fn put_object(&self, key: String, data: Bytes, _name: String) -> dfs::Result<()> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(dfs::Error::S3("unavailable".into()));
            }
            self.objects.lock().unwrap().insert(key, data);
            self.write_response()
        }
        async fn delete_object(&self, key: String, _name: String) -> dfs::Result<()> {
            if self.fail_writes.load(Ordering::Relaxed) {
                return Err(dfs::Error::S3("unavailable".into()));
            }
            self.objects
                .lock()
                .unwrap()
                .remove(&key)
                .ok_or(dfs::Error::NoSuchKey(key))?;
            self.write_response()
        }
    }

    fn scheduler_config() -> SchedulerConfig {
        SchedulerConfig {
            keyspaces: BTreeMap::from([("tenant".into(), config("2026-11-05T18:00:00Z", 1))]),
        }
    }

    fn successful_pack(name: &str, backup_time: DateTime<Utc>) -> v1x::PackKeyspaceResult {
        let backup_ts = TimeStamp::compose(backup_time.timestamp_millis() as u64, 42).into_inner();
        v1x::PackKeyspaceResult::Succeeded {
            keyspace_name: name.into(),
            backup: v1x::PackedBackupView {
                cluster_id: 42,
                keyspace_id: 42,
                backup_ts,
                safe_ts: backup_ts,
                keyspace_name: name.into(),
                resolved_ts: backup_ts,
                engine_size: 1,
                keyspace_size: 1,
                path: format!("bucket/{name}.packed.meta"),
            },
        }
    }

    async fn store_for_keyspaces(dfs: Arc<TestDfs>, names: &[&str]) -> ScheduleStore {
        let mut store = ScheduleStore::load(dfs).await.unwrap();
        let config = SchedulerConfig {
            keyspaces: names
                .iter()
                .map(|name| ((*name).to_owned(), config("2020-01-01T00:00:00Z", 1)))
                .collect(),
        };
        store
            .update(|state| state.replace_config(config))
            .await
            .unwrap();
        store
    }

    #[test]
    fn test_schedule_attempts_every_due_batch_after_pack_failure() {
        #[derive(Default)]
        struct UnavailablePd(AtomicUsize);
        impl security::GetSecurityManager for UnavailablePd {}
        impl pd_client::PdClient for UnavailablePd {
            fn get_min_tso(&self) -> pd_client::PdFuture<TimeStamp> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Box::pin(std::future::ready(Err(pd_client::Error::Other(box_err!(
                    "PD unavailable"
                )))))
            }
        }

        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        let pd = Arc::new(UnavailablePd::default());
        let context = Arc::get_mut(&mut br.context).unwrap();
        context.pd_client = pd.clone();
        context.dfs = Arc::new(TestDfs::default());
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let config = SchedulerConfig {
                keyspaces: (0..2001)
                    .map(|i| (format!("ks-{i:04}"), config("2020-01-01T00:00:00Z", 1)))
                    .collect(),
            };
            let store = schedule_store(&br).await.unwrap();
            {
                let mut store = store.lock().await;
                let state = store
                    .update(|state| state.replace_config(config))
                    .await
                    .unwrap();
                let now = Utc::now();
                assert_eq!(state.due_backups(now, None).len(), 1000);
                let last = state.due_backups(now, Some("ks-1999"));
                assert_eq!(last.len(), 1);
                assert_eq!(last[0].0, "ks-2000");
            }
            let lifecycle = WorkerLifecycle::default();
            // A failed pack registration leaves the slots due. Each tick still
            // dispatches every batch once without a separate scheduling TSO read.
            for expected_attempts in [3, 6] {
                tick(&br, &lifecycle).await.unwrap();
                assert_eq!(pd.0.load(Ordering::Relaxed), expected_attempts);
            }
        });
    }

    #[test]
    fn test_online_pack_schedule_retries_only_failed_keyspaces_and_restores_progress() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            let mut store = store_for_keyspaces(dfs.clone(), &["a", "b", "c"]).await;
            let state = store.state.as_mut().unwrap();
            let now = Utc::now();
            let previous_due = state.keyspaces["b"].next_run;
            let due = state.due_backups(now, None);
            state
                .finish_backups(
                    &due,
                    now,
                    Ok(vec![
                        successful_pack("a", now),
                        v1x::PackKeyspaceResult::Failed {
                            keyspace_name: "b".into(),
                            error: "source was merged".into(),
                        },
                        successful_pack("c", now),
                    ]),
                )
                .unwrap();
            assert!(state.keyspaces["a"].next_run > now);
            assert!(state.keyspaces["c"].next_run > now);
            assert_eq!(state.keyspaces["b"].next_run, previous_due);
            let due = state.due_backups(now, None);
            assert_eq!(
                due.iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
                vec!["b"]
            );
            state
                .finish_backups(&due, now, Ok(vec![successful_pack("b", now)]))
                .unwrap();
            assert!(state.due_backups(now, None).is_empty());
            store.flush().await.unwrap();

            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(
                serde_json::to_value(&restored.state).unwrap(),
                serde_json::to_value(&store.state).unwrap()
            );
            let objects = dfs.objects.lock().unwrap();
            let persisted: serde_json::Value =
                serde_json::from_slice(&objects[&store.key]).unwrap();
            assert!(persisted.get("changed").is_none());
            for name in ["a", "b", "c"] {
                let job = persisted["keyspaces"][name].as_object().unwrap();
                assert_eq!(job.len(), 2);
                assert!(job.contains_key("config"));
                assert!(job.contains_key("next_run"));
            }
        });
    }

    #[test]
    fn test_online_pack_next_run_follows_batch_start_when_snapshot_lags() {
        let mut state = ScheduleState::default();
        state.replace_config(SchedulerConfig {
            keyspaces: BTreeMap::from([("tenant".into(), config("2026-11-13T18:30:00+08:00", 2))]),
        });
        let backup_time = "2026-11-13T18:29:59+08:00".parse().unwrap();
        let started_at = "2026-11-13T18:35:12.345+08:00".parse().unwrap();
        let completed_at = "2026-11-13T23:45:00+08:00".parse().unwrap();
        let due = state.due_backups(started_at, None);
        state
            .finish_backups(
                &due,
                started_at,
                Ok(vec![successful_pack("tenant", backup_time)]),
            )
            .unwrap();
        assert_eq!(
            state.keyspaces["tenant"].next_run,
            "2026-11-13T18:36:00+08:00"
                .parse::<DateTime<Utc>>()
                .unwrap()
        );
        // Slots that elapsed while the pack ran are due on the following tick.
        assert_eq!(state.due_backups(completed_at, None).len(), 1);
    }

    #[test]
    fn test_online_pack_result_count_mismatch_leaves_all_keyspaces_due() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            for result_count in [1, 3] {
                let mut store = store_for_keyspaces(dfs.clone(), &["a", "b"]).await;
                let state = store.state.as_mut().unwrap();
                let now = Utc::now();
                let due = state.due_backups(now, None);
                let results = ["a", "b", "extra"]
                    .iter()
                    .copied()
                    .take(result_count)
                    .map(|name| successful_pack(name, now))
                    .collect();
                state.finish_backups(&due, now, Ok(results)).unwrap_err();
                assert_eq!(state.due_backups(now, None), due);
            }
        });
    }

    #[test]
    fn test_online_pack_common_failure_keeps_all_keyspaces_due() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            let mut store = store_for_keyspaces(dfs.clone(), &["a", "b"]).await;
            let state = store.state.as_mut().unwrap();
            let now = Utc::now();
            let due = state.due_backups(now, None);
            state
                .finish_backups(
                    &due,
                    now,
                    Err(Error::CheckError("timestamp unavailable".into())),
                )
                .unwrap();
            assert_eq!(state.due_backups(now, None), due);
        });
    }

    #[test]
    fn test_online_pack_completion_preserves_changed_and_removed_schedules() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            let mut store = store_for_keyspaces(dfs.clone(), &["a", "b"]).await;
            let state = store.state.as_mut().unwrap();
            let now = Utc::now();
            let due = state.due_backups(now, None);
            state.patch_config(SchedulerPatch {
                keyspaces: BTreeMap::from([
                    ("a".into(), Some(config("2099-01-01T00:00:00Z", 2))),
                    ("b".into(), None),
                ]),
            });
            let changed_next = state.keyspaces["a"].next_run;
            state
                .finish_backups(
                    &due,
                    now,
                    Ok(vec![successful_pack("a", now), successful_pack("b", now)]),
                )
                .unwrap();
            assert_eq!(state.keyspaces["a"].next_run, changed_next);
            assert!(!state.keyspaces.contains_key("b"));
        });
    }

    #[test]
    fn test_schedule_store_restores_cached_progress_from_one_object() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            let mut store = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert!(store.state.is_none());
            store
                .update(|state| state.replace_config(scheduler_config()))
                .await
                .unwrap();
            let now = "2026-11-05T21:00:00Z".parse().unwrap();
            let state = store.state.as_mut().unwrap();
            let due = state.due_backups(now, None);
            state
                .finish_backups(&due, now, Ok(vec![successful_pack("tenant", now)]))
                .unwrap();
            let next_run = state.keyspaces["tenant"].next_run;
            store.flush().await.unwrap();
            assert_eq!(dfs.reads.load(Ordering::Relaxed), 1);
            {
                let objects = dfs.objects.lock().unwrap();
                assert_eq!(objects.len(), 1);
                assert!(objects.contains_key("schedule-test/packed-backup-schedule/state.json"));
            }
            let mut restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            let state = restored.state.as_mut().unwrap();
            assert_eq!(state.keyspaces["tenant"].next_run, next_run);
            assert!(state.due_backups(now, None).is_empty());
            restored.delete().await.unwrap();
            assert!(restored.state.is_none());
            restored.delete().await.unwrap();
        });
    }

    #[test]
    fn test_schedule_flush_skips_unchanged_progress() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            let mut store = ScheduleStore::load(dfs.clone()).await.unwrap();
            store.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 0);
            store
                .update(|state| state.replace_config(scheduler_config()))
                .await
                .unwrap();
            store.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 1);

            let mut restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            restored.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 1);
            let now = "2026-11-05T19:00:00Z".parse().unwrap();
            let state = restored.state.as_mut().unwrap();
            let due = state.due_backups(now, None);
            state
                .finish_backups(&due, now, Err(Error::CheckError("unavailable".into())))
                .unwrap();
            restored.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 1);

            let state = restored.state.as_mut().unwrap();
            state
                .finish_backups(&due, now, Ok(vec![successful_pack("tenant", now)]))
                .unwrap();
            restored
                .update(|state| state.replace_config(scheduler_config()))
                .await
                .unwrap();
            restored.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn test_schedule_keeps_memory_progress_when_tick_persistence_fails() {
        let dfs = Arc::new(TestDfs::default());
        dfs.get_runtime().block_on(async {
            let mut store = store_for_keyspaces(dfs.clone(), &["a", "b"]).await;
            let now = Utc::now();
            let state = store.state.as_mut().unwrap();
            let previous_due = state.keyspaces["a"].next_run;
            let due = state.due_backups(now, None);
            state
                .finish_backups(
                    &due,
                    now,
                    Ok(vec![
                        successful_pack("a", now),
                        v1x::PackKeyspaceResult::Failed {
                            keyspace_name: "b".into(),
                            error: "unavailable".into(),
                        },
                    ]),
                )
                .unwrap();
            let next_run = state.keyspaces["a"].next_run;
            dfs.fail_writes.store(true, Ordering::Relaxed);
            store.flush().await.unwrap_err();
            assert!(store.state.as_ref().unwrap().changed);
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 2);
            let due = store.state.as_ref().unwrap().due_backups(now, None);
            assert_eq!(
                due.iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
                vec!["b"]
            );
            assert_eq!(
                store.state.as_ref().unwrap().keyspaces["a"].next_run,
                next_run
            );
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(
                restored.state.as_ref().unwrap().keyspaces["a"].next_run,
                previous_due
            );

            dfs.fail_writes.store(false, Ordering::Relaxed);
            store.flush().await.unwrap();
            store.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 3);
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(
                restored.state.as_ref().unwrap().keyspaces["a"].next_run,
                next_run
            );
            assert_eq!(restored.state.as_ref().unwrap().due_backups(now, None), due);
        });
    }

    #[test]
    fn test_schedule_tick_ignores_persistence_failure_and_flushes_latest_state() {
        let dfs = Arc::new(TestDfs::default());
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let store = schedule_store(&br).await.unwrap();
            let config = SchedulerConfig {
                keyspaces: BTreeMap::from([("tenant".into(), config("2099-01-01T00:00:00Z", 1))]),
            };
            store
                .lock()
                .await
                .update(|state| state.replace_config(config))
                .await
                .unwrap();
            let next_run = "2099-01-02T00:00:00Z".parse().unwrap();
            store
                .lock()
                .await
                .state
                .as_mut()
                .unwrap()
                .keyspaces
                .get_mut("tenant")
                .unwrap()
                .next_run = next_run;
            store.lock().await.state.as_mut().unwrap().changed = true;
            let lifecycle = crate::worker_limiter::WorkerLifecycle::default();
            dfs.fail_writes.store(true, Ordering::Relaxed);
            // A failed configuration write preserves the pending progress flush.
            store
                .lock()
                .await
                .update(|state| {
                    state.keyspaces.remove("absent");
                })
                .await
                .unwrap_err();
            tick(&br, &lifecycle).await.unwrap();
            assert_eq!(
                store.lock().await.state.as_ref().unwrap().keyspaces["tenant"].next_run,
                next_run
            );
            dfs.fail_writes.store(false, Ordering::Relaxed);
            tick(&br, &lifecycle).await.unwrap();
            tick(&br, &lifecycle).await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 4);
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(
                restored.state.as_ref().unwrap().keyspaces["tenant"].next_run,
                next_run
            );
        });
    }

    #[test]
    fn test_schedule_store_propagates_initial_read_and_decode_errors() {
        let dfs = Arc::new(TestDfs::default());
        dfs.fail_reads.store(true, Ordering::Relaxed);
        let Err(err) = dfs.get_runtime().block_on(ScheduleStore::load(dfs.clone())) else {
            panic!("initial read failure must be returned");
        };
        assert!(matches!(err, Error::DfsError(_)));
        dfs.fail_reads.store(false, Ordering::Relaxed);
        dfs.objects.lock().unwrap().insert(
            "schedule-test/packed-backup-schedule/state.json".into(),
            Bytes::from_static(b"bad state"),
        );
        let Err(err) = dfs.get_runtime().block_on(ScheduleStore::load(dfs.clone())) else {
            panic!("corrupt state must not initialize an empty cache");
        };
        assert!(matches!(err, Error::SerdeJsonError(_)));
    }

    #[test]
    fn test_schedule_http_uses_dfs_without_cluster_id_or_id_allocation() {
        let dfs = Arc::new(TestDfs::default());
        // PUT can replace a decodable stored schedule with an invalid cadence.
        dfs.objects.lock().unwrap().insert(
            "schedule-test/packed-backup-schedule/state.json".into(),
            Bytes::from_static(br#"{"keyspaces":{"tenant":{"config":{"start_time":"2026-11-05T18:00:00Z","interval_minutes":0},"next_run":"2026-11-05T18:00:00Z"}},"dfsgc":{"config":{"interval_minutes":1,"start_time":"2026-11-05T00:15:00Z"},"next_run":"2026-11-06T00:15:00Z"}}"#),
        );
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let lifecycle = crate::worker_limiter::WorkerLifecycle::default();
            for (method, body, status) in [
                (Method::PUT, r#"{"keyspaces":{"tenant":{"start_time":"2099-11-05T18:00:00Z","interval_minutes":1}}}"#, StatusCode::OK),
                (Method::PUT, r#"{"keyspaces":{"tenant":{"start_time":"2099-11-05T18:07:00Z","interval_minutes":1}}}"#, StatusCode::OK),
                (Method::GET, "", StatusCode::OK),
                (Method::DELETE, "", StatusCode::NO_CONTENT),
                (Method::GET, "", StatusCode::NOT_FOUND),
                (Method::DELETE, "", StatusCode::NO_CONTENT),
            ] {
                let req = Request::builder().method(method).uri("/api/v1/x/packed_backup_schedule")
                    .body(Body::from(body)).unwrap();
                let response = serve(br.clone(), req).await;
                assert_eq!(response.status(), status);
                // All later API calls and idle ticks must use the cache even
                // if DFS reads become unavailable after initialization.
                dfs.fail_reads.store(true, Ordering::Relaxed);
                tick(&br, &lifecycle).await.unwrap();
            }
            assert_eq!(dfs.reads.load(Ordering::Relaxed), 1);
        });
    }

    #[test]
    fn test_schedule_put_and_delete_take_effect_on_write_error_and_persist_on_api_retry() {
        const CONFIG: &str = r#"{"keyspaces":{"tenant":{"start_time":"2099-01-01T00:00:00Z","interval_minutes":1}}}"#;
        for response_lost in [false, true] {
            let dfs = Arc::new(TestDfs::default());
            let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
            Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
            let br = Arc::new(br);
            br.context.runtime.block_on(async {
                let request = async |method, body: &'static str| {
                    let req = Request::builder()
                        .method(method)
                        .uri("/api/v1/x/packed_backup_schedule")
                        .body(Body::from(body))
                        .unwrap();
                    serve(br.clone(), req).await.status()
                };
                let persisted = async || ScheduleStore::load(dfs.clone()).await.unwrap().state;
                let fault = if response_lost {
                    &dfs.lose_write_response
                } else {
                    &dfs.fail_writes
                };
                fault.store(true, Ordering::Relaxed);
                assert_eq!(
                    request(Method::PUT, CONFIG).await,
                    StatusCode::INTERNAL_SERVER_ERROR
                );
                assert_eq!(request(Method::GET, "").await, StatusCode::OK);
                assert_eq!(persisted().await.is_some(), response_lost);

                // Only the caller's repeated PUT writes an idle schedule again.
                fault.store(false, Ordering::Relaxed);
                tick(&br, &WorkerLifecycle::default()).await.unwrap();
                assert_eq!(dfs.writes.load(Ordering::Relaxed), 1);
                assert_eq!(request(Method::PUT, CONFIG).await, StatusCode::OK);
                assert_eq!(dfs.writes.load(Ordering::Relaxed), 2);
                assert!(persisted().await.unwrap().keyspaces.contains_key("tenant"));

                fault.store(true, Ordering::Relaxed);
                assert_eq!(
                    request(Method::DELETE, "").await,
                    StatusCode::INTERNAL_SERVER_ERROR
                );
                assert_eq!(request(Method::GET, "").await, StatusCode::NOT_FOUND);
                assert_eq!(persisted().await.is_none(), response_lost);
                fault.store(false, Ordering::Relaxed);
                assert_eq!(request(Method::DELETE, "").await, StatusCode::NO_CONTENT);
                assert!(persisted().await.is_none());
            });
        }
    }

    #[test]
    fn test_schedule_patch_updates_atomically_and_persists_disjoint_changes() {
        let dfs = Arc::new(TestDfs::default());
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let request = |method, body: &'static str| {
                Request::builder()
                    .method(method)
                    .uri("/api/v1/x/packed_backup_schedule")
                    .body(Body::from(body))
                    .unwrap()
            };
            let response = serve(br.clone(), request(Method::PATCH, r#"{
                "keyspaces": {
                    "tenant": {"interval_minutes":1,"start_time":"2099-11-05T18:00:00Z"},
                    "other": {"interval_minutes":2,"start_time":"2099-11-05T19:00:00Z"}
                }
            }"#)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let original = hyper::body::to_bytes(response.into_body()).await.unwrap();

            // Reject the entire patch even when an earlier entry is valid.
            for body in [
                r#"{"keyspaces":{"tenant":null,"zzz":{"interval_minutes":0,"start_time":"2099-11-05T18:00:00Z"}}}"#,
                r#"{"keyspaces":{"":null}}"#,
                r#"{"keyspaces":null}"#,
                r#"{"dfsgc":null}"#,
                r#"{"keyspaces":{"tenant":{"interval_minutes":2}}}"#,
                r#"{"typo":null}"#,
            ] {
                let response = serve(br.clone(), request(Method::PATCH, body)).await;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
            }
            let response = serve(br.clone(), request(Method::GET, "")).await;
            assert_eq!(hyper::body::to_bytes(response.into_body()).await.unwrap(), original);

            // GET sees the applied patch even when its DFS write fails.
            dfs.fail_writes.store(true, Ordering::Relaxed);
            let deletion = r#"{"keyspaces":{"tenant":null}}"#;
            let response = serve(br.clone(), request(Method::PATCH, deletion)).await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let response = serve(br.clone(), request(Method::GET, "")).await;
            let applied = hyper::body::to_bytes(response.into_body()).await.unwrap();
            let state: ScheduleState = serde_json::from_slice(&applied).unwrap();
            assert_eq!(state.keyspaces.len(), 1);
            assert!(state.keyspaces.contains_key("other"));
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert!(restored.state.unwrap().keyspaces.contains_key("tenant"));
            dfs.fail_writes.store(false, Ordering::Relaxed);

            // Null removes only the named schedules; repeated deletion is safe.
            for _ in 0..2 {
                let response = serve(br.clone(), request(Method::PATCH, deletion)).await;
                assert_eq!(response.status(), StatusCode::OK);
                let state: ScheduleState = serde_json::from_slice(
                    &hyper::body::to_bytes(response.into_body()).await.unwrap(),
                ).unwrap();
                assert_eq!(state.keyspaces.len(), 1);
                assert!(state.keyspaces.contains_key("other"));
            }

            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(serde_json::to_vec(&restored.state.unwrap()).unwrap(), applied);

            // Serialized read-modify-write preserves concurrent disjoint patches.
            let first = serve(br.clone(), request(Method::PATCH,
                r#"{"keyspaces":{"first":{"interval_minutes":1,"start_time":"2099-11-05T18:07:00Z"}}}"#));
            let second = serve(br.clone(), request(Method::PATCH,
                r#"{"keyspaces":{"second":{"interval_minutes":3,"start_time":"2099-11-05T20:23:00Z"}}}"#));
            let (first, second) = tokio::join!(first, second);
            assert_eq!(first.status(), StatusCode::OK);
            assert_eq!(second.status(), StatusCode::OK);
            let response = serve(br.clone(), request(Method::PATCH, "{}")).await;
            assert_eq!(response.status(), StatusCode::OK);
            let state: ScheduleState = serde_json::from_slice(
                &hyper::body::to_bytes(response.into_body()).await.unwrap(),
            ).unwrap();
            assert_eq!(state.keyspaces.len(), 3);
            assert_eq!(state.keyspaces["second"].config.interval_minutes, 3);
            assert!(state.keyspaces.contains_key("other"));
            assert!(state.keyspaces.contains_key("first"));
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(serde_json::to_value(restored.state.unwrap()).unwrap(),
                serde_json::to_value(state).unwrap());

            // Deleting absent entries still creates an empty configuration.
            let response = serve(br.clone(), request(Method::DELETE, "")).await;
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            let response = serve(br.clone(), request(Method::PATCH, deletion)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let response = serve(br.clone(), request(Method::GET, "")).await;
            assert_eq!(response.status(), StatusCode::OK);
            let state: ScheduleState = serde_json::from_slice(
                &hyper::body::to_bytes(response.into_body()).await.unwrap(),
            ).unwrap();
            assert!(state.keyspaces.is_empty());
        });
    }

    #[test]
    fn test_catalog_failure_does_not_block_schedule_control_or_ticks() {
        let dfs = Arc::new(TestDfs::default());
        dfs.fail_lists.store(true, Ordering::Relaxed);
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs;
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            br.context.packed_backup.ensure_catalog_loaded(br.context.dfs.as_ref()).await.unwrap_err();
            let lifecycle = WorkerLifecycle::default();
            for (method, body, status) in [
                (Method::PUT, r#"{"keyspaces":{"tenant":{"start_time":"2099-11-05T18:00:00Z","interval_minutes":1}}}"#, StatusCode::OK),
                (Method::GET, "", StatusCode::OK),
                (Method::PATCH, r#"{"keyspaces":{"tenant":null}}"#, StatusCode::OK),
                (Method::DELETE, "", StatusCode::NO_CONTENT),
            ] {
                let req = Request::builder()
                    .method(method)
                    .uri("/api/v1/x/packed_backup_schedule")
                    .body(Body::from(body))
                    .unwrap();
                assert_eq!(serve(br.clone(), req).await.status(), status);
                tick(&br, &lifecycle).await.unwrap();
            }
            assert!(!br.context.packed_backup.is_catalog_loaded());
        });
    }

    #[test]
    fn test_schedule_cache_retries_initialization_after_dfs_recovers() {
        let dfs = Arc::new(TestDfs::default());
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        br.context.runtime.block_on(async {
            dfs.fail_reads.store(true, Ordering::Relaxed);
            let Err(_) = schedule_store(&br).await else {
                panic!("initialization must fail");
            };
            assert!(br.context.packed_backup.schedule_store.get().is_none());
            dfs.fail_reads.store(false, Ordering::Relaxed);
            let store = schedule_store(&br).await.unwrap();
            assert!(store.lock().await.state.is_none());
            schedule_store(&br).await.unwrap();
            assert_eq!(dfs.reads.load(Ordering::Relaxed), 2);
        });
    }

    fn config(time: &str, interval_minutes: i64) -> ScheduleConfig {
        ScheduleConfig {
            interval_minutes,
            start_time: time.parse().unwrap(),
        }
    }

    #[test]
    fn test_schedule_accepts_any_whole_minute() {
        for minute in 0..60 {
            let start_time = format!("2026-10-30T18:{minute:02}:00+05:30");
            config(&start_time, 1).validate().unwrap();
        }
        for start_time in [
            "2026-10-30T18:07:01Z",
            "2026-10-30T18:07:00.001Z",
            "2016-12-31T23:59:60Z",
        ] {
            config(start_time, 1).validate().unwrap_err();
        }
        for minutes in [-1, 0, i64::MAX] {
            config("2026-10-30T18:07:00Z", minutes)
                .validate()
                .unwrap_err();
        }
    }

    #[test]
    fn test_schedule_preserves_phase_and_coalesces_missed_minutes() {
        let mut job: ScheduledJob =
            ScheduledJob::reconcile(None, config("2026-11-05T23:30:00+08:00", 7));
        assert_eq!(
            job.claim("2026-11-05T15:29:59Z".parse().unwrap()).unwrap(),
            None
        );
        assert!(
            job.claim("2026-11-05T15:30:00Z".parse().unwrap())
                .unwrap()
                .is_some()
        );
        let bytes = serde_json::to_vec(&job).unwrap();
        let mut job: ScheduledJob = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            job.claim("2026-11-05T16:07:00Z".parse().unwrap()).unwrap(),
            Some("2026-11-05T16:05:00Z".parse().unwrap())
        );
        assert_eq!(
            job.next_run,
            "2026-11-05T16:12:00Z".parse::<DateTime<Utc>>().unwrap()
        );
    }

    #[test]
    fn test_schedule_update_preserves_other_keyspace_progress() {
        let first = config("2026-10-30T18:00:00Z", 1);
        let second = config("2026-10-30T21:00:00+08:00", 3);
        let mut state = ScheduleState::default();
        state.replace_config(SchedulerConfig {
            keyspaces: BTreeMap::from([("first".into(), first), ("second".into(), second.clone())]),
        });
        let now = "2026-11-05T22:00:00Z".parse().unwrap();
        for job in state.keyspaces.values_mut() {
            job.claim(now).unwrap();
        }
        let second_next = state.keyspaces["second"].next_run;
        let changed = config("2026-11-06T19:00:00Z", 2);
        state.replace_config(SchedulerConfig {
            keyspaces: BTreeMap::from([
                ("first".into(), changed.clone()),
                ("second".into(), second),
            ]),
        });
        assert_eq!(
            state.keyspaces["first"].next_run,
            changed.start_time.with_timezone(&Utc)
        );
        assert_eq!(state.keyspaces["second"].next_run, second_next);
        state.replace_config(SchedulerConfig::default());
        assert!(state.keyspaces.is_empty());
    }

    #[test]
    fn test_schedule_patch_preserves_omitted_and_unchanged_progress() {
        let initial = config("2026-10-30T18:00:00Z", 1);
        let mut state = ScheduleState::default();
        state.replace_config(SchedulerConfig {
            keyspaces: ["changed", "unchanged", "omitted", "removed"]
                .iter()
                .map(|name| (name.to_string(), initial.clone()))
                .collect(),
        });
        let now = "2026-11-05T22:00:00Z".parse().unwrap();
        for job in state.keyspaces.values_mut() {
            job.claim(now).unwrap();
        }
        let next_run = state.keyspaces["omitted"].next_run;
        let patch: SchedulerPatch = serde_json::from_str(
            r#"{
            "keyspaces": {
                "changed": {"interval_minutes":2,"start_time":"2026-11-07T19:00:00Z"},
                "unchanged": {"interval_minutes":1,"start_time":"2026-10-30T18:00:00Z"},
                "added": {"interval_minutes":3,"start_time":"2026-11-08T20:00:00Z"},
                "removed": null,
                "missing": null
            }
        }"#,
        )
        .unwrap();
        patch.validate().unwrap();
        state.patch_config(patch);
        assert_eq!(state.keyspaces.len(), 4);
        assert_eq!(state.keyspaces["unchanged"].next_run, next_run);
        assert_eq!(state.keyspaces["omitted"].next_run, next_run);
        assert!(!state.keyspaces.contains_key("removed"));
        assert!(!state.keyspaces.contains_key("missing"));
        for name in ["changed", "added"] {
            assert_eq!(
                state.keyspaces[name].next_run,
                state.keyspaces[name].config.start_time.with_timezone(&Utc)
            );
        }
    }

    #[test]
    fn test_schedule_accepts_periodic_lightweight_backups() {
        let mut config = crate::Config::default();
        config.native_br.packed_backup_schedule_enabled = true;
        config.native_br.backup_interval = ReadableDuration::minutes(1);
        config.validate().unwrap();
    }

    #[tokio::test]
    async fn test_schedule_reads_large_config_with_independent_timing() {
        let config = SchedulerConfig {
            keyspaces: (0..100_000)
                .map(|i| {
                    (
                        format!("keyspace-{i}, [literal]"),
                        config("2026-10-30T18:00:00+08:00", i % 7 + 1),
                    )
                })
                .collect(),
        };
        let bytes = serde_json::to_vec(&config).unwrap();
        assert!(bytes.len() > 2 * 1024 * 1024);
        let decoded = read_config(Body::from(bytes)).await.unwrap();
        assert_eq!(decoded.keyspaces, config.keyspaces);
        for body in [
            r#"{"keyspaces":{"ks":{"interval_minutes":0,"start_time":"2026-10-30T18:00:00Z"}}}"#,
            r#"{"keyspaces":{"":{"interval_minutes":1,"start_time":"2026-10-30T18:00:00Z"}}}"#,
            r#"{"keyspaces":{},"dfsgc":{"interval_minutes":1,"start_time":"2026-10-30T18:00:00Z"}}"#,
            r#"{"keyspaces":{"ks":{"interval_minutes":1.5,"start_time":"2026-10-30T18:00:00Z"}}}"#,
            r#"{"keyspaces":{},"typo":1}"#,
        ] {
            read_config(Body::from(body)).await.unwrap_err();
        }
    }
}
