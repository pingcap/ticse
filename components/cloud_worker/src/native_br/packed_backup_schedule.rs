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

use chrono::{DateTime, FixedOffset, Timelike, Utc};
use hyper::{Body, Method, Request, Response, StatusCode, body::HttpBody};
use kvengine::dfs::{self, Dfs};
use native_br::{
    common::DFS_GC_MIN_START_TIME_SAFE_INTERVAL,
    dfs_gc::{GcOptions, run_gc},
};
use serde::{Deserialize, Serialize};
use tikv_util::{HandyRwLock, box_err, config::ReadableDuration, info, warn};

use super::{NativeBrManager, TimeStamp, packed_backups, v1x};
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
const PACK_START_MINUTES: [u32; 2] = [0, 30];
const GC_START_MINUTES: [u32; 2] = [15, 45];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct ScheduleConfig {
    interval_minutes: i64,
    start_time: DateTime<FixedOffset>,
}

impl ScheduleConfig {
    /// Validate allowed start minutes in the configured fixed-offset timezone.
    fn validate(&self, start_minutes: &[u32]) -> Result<()> {
        if !start_minutes.contains(&self.start_time.minute())
            || self.start_time.second() != 0
            || self.start_time.nanosecond() != 0
        {
            return Err(Error::CheckError(format!(
                "start_time minute must be one of {start_minutes:?}, with zero seconds and fractional seconds"
            )));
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
        chrono::Duration::try_minutes(self.interval_minutes)
            .ok_or_else(|| Error::CheckError("interval_minutes is out of range".into()))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct GcScheduleConfig {
    interval_minutes: i64,
    start_time: DateTime<FixedOffset>,
    #[serde(default = "default_gc_safe_interval")]
    start_time_safe_interval: ReadableDuration,
}

fn default_gc_safe_interval() -> ReadableDuration {
    ReadableDuration::days(1)
}

impl GcScheduleConfig {
    fn validate(&self) -> Result<()> {
        self.timing().validate(&GC_START_MINUTES)?;
        if self.start_time_safe_interval.0 < DFS_GC_MIN_START_TIME_SAFE_INTERVAL {
            return Err(Error::CheckError(
                "dfsgc.start_time_safe_interval must be at least 30m".into(),
            ));
        }
        let interval =
            chrono::Duration::from_std(self.start_time_safe_interval.0).map_err(|_| {
                Error::CheckError("dfsgc.start_time_safe_interval is out of range".into())
            })?;
        Utc::now().checked_sub_signed(interval).ok_or_else(|| {
            Error::CheckError("dfsgc.start_time_safe_interval is out of range".into())
        })?;
        Ok(())
    }
}

/// Separate cadence from execution options so changing GC's protection window
/// preserves its next run, while changing cadence resets it.
trait JobSchedule {
    fn timing(&self) -> ScheduleConfig;
}

impl JobSchedule for ScheduleConfig {
    fn timing(&self) -> ScheduleConfig {
        self.clone()
    }
}

impl JobSchedule for GcScheduleConfig {
    fn timing(&self) -> ScheduleConfig {
        ScheduleConfig {
            interval_minutes: self.interval_minutes,
            start_time: self.start_time,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchedulerConfig {
    keyspaces: BTreeMap<String, ScheduleConfig>,
    dfsgc: Option<GcScheduleConfig>,
}

impl SchedulerConfig {
    fn validate(&self) -> Result<()> {
        for (name, config) in &self.keyspaces {
            validate_keyspace(name, Some(config))?;
        }
        if let Some(gc) = &self.dfsgc {
            gc.validate()?;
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
    // Distinguish an omitted field (unchanged) from explicit null (remove).
    #[serde(
        default,
        deserialize_with = "serde_with::rust::double_option::deserialize"
    )]
    dfsgc: Option<Option<GcScheduleConfig>>,
}

impl SchedulerPatch {
    fn validate(&self) -> Result<()> {
        for (name, config) in &self.keyspaces {
            validate_keyspace(name, config.as_ref())?;
        }
        if let Some(Some(gc)) = &self.dfsgc {
            gc.validate()?;
        }
        Ok(())
    }
}

fn validate_keyspace(name: &str, config: Option<&ScheduleConfig>) -> Result<()> {
    if name.is_empty() {
        return Err(Error::CheckError("keyspace name must be nonempty".into()));
    }
    if let Some(config) = config {
        config.validate(&PACK_START_MINUTES)?;
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ScheduledJob<C = ScheduleConfig> {
    config: C,
    next_run: DateTime<Utc>,
}

impl<C: JobSchedule> ScheduledJob<C> {
    fn reconcile(previous: Option<Self>, config: C) -> Self {
        let timing = config.timing();
        let next_run = previous
            .filter(|previous| previous.config.timing() == timing)
            .map_or(timing.start_time.with_timezone(&Utc), |previous| {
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
        let interval = self.config.timing().interval()?;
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
    dfsgc: Option<ScheduledJob<GcScheduleConfig>>,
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

    /// Advance successful schedules from their backup timestamps, retaining
    /// cadence. Failed keyspaces remain due for the next tick.
    fn finish_backups(
        &mut self,
        due: &[(String, ScheduleConfig)],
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
                        if job.config == *config {
                            // The TSO's physical component is milliseconds since the epoch.
                            let backup_time = DateTime::from_timestamp_millis(
                                TimeStamp::new(backup.backup_ts).physical() as i64,
                            )
                            .expect("PD physical timestamp fits a UTC datetime");
                            if job.claim(backup_time)?.is_some() {
                                self.changed = true;
                            }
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

    fn claim_gc(
        &mut self,
        now: DateTime<Utc>,
    ) -> Result<Option<(DateTime<Utc>, GcScheduleConfig)>> {
        let Some(job) = &mut self.dfsgc else {
            return Ok(None);
        };
        let due = job.claim(now)?;
        if due.is_some() {
            self.changed = true;
        }
        Ok(due.map(|scheduled_at| (scheduled_at, job.config.clone())))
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
        self.dfsgc = config
            .dfsgc
            .map(|config| ScheduledJob::reconcile(self.dfsgc.take(), config));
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
        if let Some(config) = patch.dfsgc {
            self.dfsgc = config.map(|config| ScheduledJob::reconcile(self.dfsgc.take(), config));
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
                    dfsgc: state.dfsgc.clone(),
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
    let catalog_br = br.clone();
    let catalog_lifecycle = lifecycle.clone();
    br.context.runtime.clone().spawn(async move {
        while catalog_lifecycle.is_accepting() {
            match packed_backups::catalog(&catalog_br).await {
                Ok(_) => return,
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

async fn tick(br: &Arc<NativeBrManager>, lifecycle: &WorkerLifecycle) -> Result<()> {
    // Keep the worker runtimes alive through execution and progress persistence.
    let Some(_work) = lifecycle.try_admit() else {
        return Ok(());
    };
    let store = schedule_store(br).await?;
    let tick_start = Utc::now();
    let mut after = None;
    while lifecycle.is_accepting() {
        let due = {
            let store = store.lock().await;
            let Some(state) = &store.state else { break };
            state.due_backups(tick_start, after.as_deref())
        };
        let Some((last, _)) = due.last() else { break };
        // Advance past failures as well. They remain due for the following tick.
        after = Some(last.clone());
        let started_at = Utc::now();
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
            state.finish_backups(&due, result)?;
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
    let gc_due = if lifecycle.is_accepting() {
        let mut store = store.lock().await;
        match store.state.as_mut() {
            Some(state) => state.claim_gc(Utc::now())?,
            None => None,
        }
    } else {
        None
    };
    if let Some((scheduled_at, config)) = gc_due {
        // Blocking work owns exclusion until all GC requests have drained.
        let guard = br.context.online_pack_gc_lock.clone().write_owned().await;
        let runtime = br.context.runtime.clone();
        let br = br.clone();
        info!("scheduled DFS GC started"; "scheduled_at" => %scheduled_at,
            "start_time_safe_interval" => %config.start_time_safe_interval);
        let result = runtime
            .spawn_blocking(move || {
                let _guard = guard;
                run_gc(
                    br.context.pd_client.clone(),
                    br.context.dfs.clone(),
                    br.context.data_dir.join("dfsgc.progress"),
                    GcOptions::scheduled(config.start_time_safe_interval.0),
                )
                .map_err(Error::from)
            })
            .await
            .map_err(|err| Error::Other(box_err!("DFS GC task failed: {}", err)))
            .and_then(|result| result);
        match result {
            Ok(()) => info!("scheduled DFS GC completed"; "scheduled_at" => %scheduled_at),
            Err(err) => {
                warn!("scheduled DFS GC failed"; "scheduled_at" => %scheduled_at, "err" => ?err)
            }
        }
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
            dfsgc: Some(gc_config("2026-11-05T20:45:00Z", 20)),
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
            dfsgc: None,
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
            fn get_tso(&self) -> pd_client::PdFuture<TimeStamp> {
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
                dfsgc: None,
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
            // A common error leaves each batch due, including the first one.
            // Each tick still reaches the last batch exactly once.
            let lifecycle = WorkerLifecycle::default();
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
                .finish_backups(&due, Ok(vec![successful_pack("b", now)]))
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
    fn test_online_pack_next_run_uses_backup_timestamp_when_completion_crosses_periods() {
        let mut state = ScheduleState::default();
        state.replace_config(SchedulerConfig {
            keyspaces: BTreeMap::from([("tenant".into(), config("2026-11-13T18:30:00+08:00", 2))]),
            dfsgc: None,
        });
        let backup_time = "2026-11-13T18:35:12.345+08:00".parse().unwrap();
        let completed_at = "2026-11-13T23:45:00+08:00".parse().unwrap();
        let due = state.due_backups(backup_time, None);
        state
            .finish_backups(&due, Ok(vec![successful_pack("tenant", backup_time)]))
            .unwrap();
        assert_eq!(
            state.keyspaces["tenant"].next_run,
            "2026-11-13T18:36:00+08:00"
                .parse::<DateTime<Utc>>()
                .unwrap()
        );
        // Completion time does not skip periods after the captured snapshot.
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
                state.finish_backups(&due, Ok(results)).unwrap_err();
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
                .finish_backups(&due, Err(Error::CheckError("timestamp unavailable".into())))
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
                dfsgc: None,
            });
            let changed_next = state.keyspaces["a"].next_run;
            state
                .finish_backups(
                    &due,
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
                .finish_backups(&due, Ok(vec![successful_pack("tenant", now)]))
                .unwrap();
            assert_eq!(
                state.claim_gc(now).unwrap().map(|(time, _)| time),
                Some("2026-11-05T20:45:00Z".parse().unwrap())
            );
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
            assert!(state.claim_gc(now).unwrap().is_none());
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
                .finish_backups(&due, Err(Error::CheckError("unavailable".into())))
                .unwrap();
            assert!(state.claim_gc(now).unwrap().is_none());
            restored.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 1);

            let state = restored.state.as_mut().unwrap();
            state
                .finish_backups(&due, Ok(vec![successful_pack("tenant", now)]))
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
                dfsgc: Some(gc_config("2099-01-01T00:15:00Z", 1)),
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
                .update(|state| state.dfsgc = None)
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
            assert!(restored.state.as_ref().unwrap().dfsgc.is_none());
            assert_eq!(
                restored.state.as_ref().unwrap().keyspaces["tenant"].next_run,
                next_run
            );
        });
    }

    #[test]
    fn test_schedule_tick_waits_for_gc_before_saving_progress() {
        struct EmptyPd;
        impl pd_client::PdClient for EmptyPd {
            fn get_all_stores_async(
                &self,
                _exclude_tombstone: bool,
            ) -> pd_client::PdFuture<Vec<kvproto::metapb::Store>> {
                Box::pin(async { Ok(Vec::new()) })
            }
        }
        impl security::GetSecurityManager for EmptyPd {}

        let dfs = Arc::new(TestDfs::default());
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        let context = Arc::get_mut(&mut br.context).unwrap();
        context.dfs = dfs.clone();
        context.pd_client = Arc::new(EmptyPd);
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let store = schedule_store(&br).await.unwrap();
            let gc = gc_config("2020-01-01T00:15:00Z", 1);
            let previous_due = gc.start_time.with_timezone(&Utc);
            let config = SchedulerConfig {
                keyspaces: BTreeMap::new(),
                dfsgc: Some(gc),
            };
            store
                .lock()
                .await
                .update(|state| state.replace_config(config))
                .await
                .unwrap();

            // A concurrent pack holds GC off while its cadence advances in memory.
            let guard = br.context.online_pack_gc_lock.clone().read_owned().await;
            let task_br = br.clone();
            let task_lifecycle = crate::worker_limiter::WorkerLifecycle::default();
            let task = br
                .context
                .runtime
                .spawn(async move { tick(&task_br, &task_lifecycle).await });
            tokio::time::timeout(Duration::from_secs(5), async {
                while store
                    .lock()
                    .await
                    .state
                    .as_ref()
                    .unwrap()
                    .dfsgc
                    .as_ref()
                    .unwrap()
                    .next_run
                    <= Utc::now()
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(!task.is_finished());
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(
                restored
                    .state
                    .as_ref()
                    .unwrap()
                    .dfsgc
                    .as_ref()
                    .unwrap()
                    .next_run,
                previous_due
            );

            drop(guard);
            task.await.unwrap().unwrap();
            store.lock().await.flush().await.unwrap();
            assert_eq!(dfs.writes.load(Ordering::Relaxed), 2);
            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert!(
                restored
                    .state
                    .as_ref()
                    .unwrap()
                    .dfsgc
                    .as_ref()
                    .unwrap()
                    .next_run
                    > Utc::now()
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
            Bytes::from_static(br#"{"keyspaces":{"tenant":{"config":{"start_time":"2026-11-05T18:00:00Z","interval_minutes":0},"next_run":"2026-11-05T18:00:00Z"}}}"#),
        );
        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        Arc::get_mut(&mut br.context).unwrap().dfs = dfs.clone();
        let br = Arc::new(br);
        br.context.runtime.block_on(async {
            let lifecycle = crate::worker_limiter::WorkerLifecycle::default();
            for (method, body, status) in [
                (Method::PUT, r#"{"keyspaces":{"tenant":{"start_time":"2099-11-05T18:00:00Z","interval_minutes":1}},"dfsgc":{"start_time":"2099-11-05T20:45:00Z","interval_minutes":1}}"#, StatusCode::OK),
                (Method::PUT, r#"{"keyspaces":{"tenant":{"start_time":"2099-11-05T18:30:00Z","interval_minutes":1}},"dfsgc":{"start_time":"2099-11-05T20:15:00Z","interval_minutes":1}}"#, StatusCode::OK),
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
                },
                "dfsgc": {"interval_minutes":1,"start_time":"2099-11-05T20:45:00Z"}
            }"#)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let original = hyper::body::to_bytes(response.into_body()).await.unwrap();

            // Reject the entire patch even when an earlier entry is valid.
            for body in [
                r#"{"keyspaces":{"tenant":null},"dfsgc":{"interval_minutes":0,"start_time":"2099-11-05T20:45:00Z"}}"#,
                r#"{"keyspaces":{"":null}}"#,
                r#"{"keyspaces":null}"#,
                r#"{"keyspaces":{"tenant":{"interval_minutes":2}}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:00:00Z"}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:30:00Z"}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:45:01Z"}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:45:00.001Z"}}"#,
                r#"{"keyspaces":{"tenant":null},"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:45:00Z","start_time_safe_interval":"29m"}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:45:00Z","start_time_safe_interval":"invalid"}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:45:00Z","start_time_safe_interval":"1000000000d"}}"#,
                r#"{"keyspaces":{"tenant":{"interval_minutes":1,"start_time":"2099-11-05T18:45:00Z"}}}"#,
                r#"{"keyspaces":{"tenant":{"interval_minutes":1,"start_time":"2099-11-05T18:15:00Z"}}}"#,
                r#"{"dfsgc":{"interval_minutes":1,"start_time":"2099-11-05T20:45:00Z","typo":1}}"#,
                r#"{"typo":null}"#,
            ] {
                let response = serve(br.clone(), request(Method::PATCH, body)).await;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
            }
            let response = serve(br.clone(), request(Method::GET, "")).await;
            assert_eq!(hyper::body::to_bytes(response.into_body()).await.unwrap(), original);

            // GET sees the applied patch even when its DFS write fails.
            dfs.fail_writes.store(true, Ordering::Relaxed);
            let deletion = r#"{"keyspaces":{"tenant":null},"dfsgc":null}"#;
            let response = serve(br.clone(), request(Method::PATCH, deletion)).await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let response = serve(br.clone(), request(Method::GET, "")).await;
            let applied = hyper::body::to_bytes(response.into_body()).await.unwrap();
            let state: ScheduleState = serde_json::from_slice(&applied).unwrap();
            assert_eq!(state.keyspaces.len(), 1);
            assert!(state.keyspaces.contains_key("other"));
            assert!(state.dfsgc.is_none());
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
                assert!(state.dfsgc.is_none());
            }

            let restored = ScheduleStore::load(dfs.clone()).await.unwrap();
            assert_eq!(serde_json::to_vec(&restored.state.unwrap()).unwrap(), applied);

            // Serialized read-modify-write preserves concurrent disjoint patches.
            let first = serve(br.clone(), request(Method::PATCH,
                r#"{"keyspaces":{"first":{"interval_minutes":1,"start_time":"2099-11-05T18:30:00Z"}}}"#));
            let second = serve(br.clone(), request(Method::PATCH,
                r#"{"dfsgc":{"interval_minutes":3,"start_time":"2099-11-05T20:15:00Z","start_time_safe_interval":"2d"}}"#));
            let (first, second) = tokio::join!(first, second);
            assert_eq!(first.status(), StatusCode::OK);
            assert_eq!(second.status(), StatusCode::OK);
            let response = serve(br.clone(), request(Method::PATCH, "{}")).await;
            assert_eq!(response.status(), StatusCode::OK);
            let state: ScheduleState = serde_json::from_slice(
                &hyper::body::to_bytes(response.into_body()).await.unwrap(),
            ).unwrap();
            assert_eq!(state.keyspaces.len(), 2);
            assert!(state.keyspaces.contains_key("other"));
            assert!(state.keyspaces.contains_key("first"));
            assert_eq!(state.dfsgc.as_ref().unwrap().config.interval_minutes, 3);
            assert_eq!(
                state.dfsgc.as_ref().unwrap().config.start_time_safe_interval,
                ReadableDuration::days(2)
            );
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
            assert!(state.dfsgc.is_none());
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
            assert!(packed_backups::catalog(&br).await.is_err());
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
            assert!(br.context.packed_backups_loaded.get().is_none());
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
            assert!(br.context.schedule_store.get().is_none());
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

    fn gc_config(time: &str, interval_minutes: i64) -> GcScheduleConfig {
        GcScheduleConfig {
            interval_minutes,
            start_time: time.parse().unwrap(),
            start_time_safe_interval: default_gc_safe_interval(),
        }
    }

    #[test]
    fn test_gc_protection_window_defaults_and_updates_preserve_progress() {
        // An omitted protection window defaults to one day.
        let mut state: ScheduleState = serde_json::from_str(
            r#"{
                "keyspaces": {},
                "dfsgc": {
                    "config": {"interval_minutes":1,"start_time":"2026-10-30T18:45:00Z"},
                    "next_run": "2026-11-07T18:45:00Z"
                }
            }"#,
        )
        .unwrap();
        let next_run = state.dfsgc.as_ref().unwrap().next_run;
        assert_eq!(
            state
                .dfsgc
                .as_ref()
                .unwrap()
                .config
                .start_time_safe_interval,
            ReadableDuration::days(1)
        );
        let patch: SchedulerPatch = serde_json::from_str(
            r#"{"dfsgc":{"interval_minutes":1,"start_time":"2026-10-30T18:45:00Z","start_time_safe_interval":"2d"}}"#,
        )
        .unwrap();
        patch.validate().unwrap();
        state.patch_config(patch);
        let gc = state.dfsgc.as_ref().unwrap();
        assert_eq!(gc.next_run, next_run);
        assert_eq!(
            gc.config.start_time_safe_interval,
            ReadableDuration::days(2)
        );
        let mut restored: ScheduleState =
            serde_json::from_slice(&serde_json::to_vec(&state).unwrap()).unwrap();
        let gc = restored.dfsgc.as_mut().unwrap();
        assert_eq!(gc.claim(next_run).unwrap(), Some(next_run));
        assert_eq!(gc.next_run, next_run + chrono::Duration::minutes(1));
        assert_eq!(
            gc.config.start_time_safe_interval,
            ReadableDuration::days(2)
        );

        for interval in ["30m", "12h", "1d", "2d"] {
            let mut config = gc_config("2026-10-30T18:45:00Z", 1);
            config.start_time_safe_interval = interval.parse().unwrap();
            config.validate().unwrap();
        }
        for interval in ["0s", "29m", "1000000000d"] {
            let mut config = gc_config("2026-10-30T18:45:00Z", 1);
            config.start_time_safe_interval = interval.parse().unwrap();
            config.validate().unwrap_err();
        }
    }

    #[test]
    fn test_schedule_accepts_only_expected_local_minutes() {
        for start_minutes in [PACK_START_MINUTES, GC_START_MINUTES] {
            for start_minute in start_minutes {
                for hour in 0..24 {
                    config(
                        &format!("2026-10-30T{hour:02}:{start_minute:02}:00+05:30"),
                        1,
                    )
                    .validate(&start_minutes)
                    .unwrap();
                }
                for suffix in ["01Z", "00.001Z"] {
                    config(&format!("2026-10-30T18:{start_minute:02}:{suffix}"), 1)
                        .validate(&start_minutes)
                        .unwrap_err();
                }
                for minutes in [-1, 0, i64::MAX] {
                    config(&format!("2026-10-30T18:{start_minute:02}:00Z"), minutes)
                        .validate(&start_minutes)
                        .unwrap_err();
                }
            }
            for minute in 0..60 {
                assert_eq!(
                    config(&format!("2026-10-30T18:{minute:02}:00Z"), 1)
                        .validate(&start_minutes)
                        .is_ok(),
                    start_minutes.contains(&minute)
                );
            }
            config("2016-12-31T23:59:60Z", 1)
                .validate(&start_minutes)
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
    fn test_schedule_update_preserves_other_keyspace_and_gc_progress() {
        let first = config("2026-10-30T18:00:00Z", 1);
        let second = config("2026-10-30T21:00:00+08:00", 3);
        let gc = gc_config("2026-10-30T18:45:00Z", 1);
        let mut state = ScheduleState::default();
        state.replace_config(SchedulerConfig {
            keyspaces: BTreeMap::from([("first".into(), first), ("second".into(), second.clone())]),
            dfsgc: Some(gc.clone()),
        });
        let now = "2026-11-05T22:00:00Z".parse().unwrap();
        for job in state.keyspaces.values_mut() {
            job.claim(now).unwrap();
        }
        state.dfsgc.as_mut().unwrap().claim(now).unwrap();
        let second_next = state.keyspaces["second"].next_run;
        let gc_next = state.dfsgc.as_ref().unwrap().next_run;
        let changed = config("2026-11-06T19:00:00Z", 2);
        state.replace_config(SchedulerConfig {
            keyspaces: BTreeMap::from([
                ("first".into(), changed.clone()),
                ("second".into(), second),
            ]),
            dfsgc: Some(gc),
        });
        assert_eq!(
            state.keyspaces["first"].next_run,
            changed.start_time.with_timezone(&Utc)
        );
        assert_eq!(state.keyspaces["second"].next_run, second_next);
        assert_eq!(state.dfsgc.as_ref().unwrap().next_run, gc_next);
        state.replace_config(SchedulerConfig::default());
        assert!(state.keyspaces.is_empty());
        assert!(state.dfsgc.is_none());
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
            dfsgc: Some(gc_config("2026-10-30T18:45:00Z", 1)),
        });
        let now = "2026-11-05T22:00:00Z".parse().unwrap();
        for job in state.keyspaces.values_mut() {
            job.claim(now).unwrap();
        }
        state.dfsgc.as_mut().unwrap().claim(now).unwrap();
        let next_run = state.keyspaces["omitted"].next_run;
        let gc_next_run = state.dfsgc.as_ref().unwrap().next_run;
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
        assert_eq!(state.dfsgc.as_ref().unwrap().next_run, gc_next_run);
        assert!(!state.keyspaces.contains_key("removed"));
        assert!(!state.keyspaces.contains_key("missing"));
        for name in ["changed", "added"] {
            assert_eq!(
                state.keyspaces[name].next_run,
                state.keyspaces[name].config.start_time.with_timezone(&Utc)
            );
        }

        // Explicitly resubmitting the GC config also preserves claimed progress.
        state.patch_config(
            serde_json::from_str(
                r#"{
            "dfsgc": {"interval_minutes":1,"start_time":"2026-10-30T18:45:00Z"}
        }"#,
            )
            .unwrap(),
        );
        assert_eq!(state.dfsgc.as_ref().unwrap().next_run, gc_next_run);
        state.patch_config(
            serde_json::from_str(
                r#"{
            "dfsgc": {"interval_minutes":2,"start_time":"2026-11-07T19:45:00Z"}
        }"#,
            )
            .unwrap(),
        );
        assert_eq!(
            state.dfsgc.as_ref().unwrap().next_run,
            "2026-11-07T19:45:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        state.patch_config(serde_json::from_str(r#"{"dfsgc":null}"#).unwrap());
        assert!(state.dfsgc.is_none());
        assert_eq!(state.keyspaces["omitted"].next_run, next_run);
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
            dfsgc: Some(gc_config("2026-10-31T03:45:00+08:00", 2)),
        };
        let bytes = serde_json::to_vec(&config).unwrap();
        assert!(bytes.len() > 2 * 1024 * 1024);
        let decoded = read_config(Body::from(bytes)).await.unwrap();
        assert_eq!(decoded.keyspaces, config.keyspaces);
        assert_eq!(decoded.dfsgc, config.dfsgc);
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
