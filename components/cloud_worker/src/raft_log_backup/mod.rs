// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup scheduling and GC protection from PD keyspace config.

use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    mem,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures::{FutureExt, StreamExt, TryStreamExt, future::BoxFuture, stream::FuturesUnordered};
use native_br::{
    error::{Error, Result, SharedError},
    gc::SERVICE_SAFE_POINT_TTL,
    metrics::{
        RAFT_LOG_BACKUP_INCREMENTAL_INTERVAL_EXCEEDED, RAFT_LOG_BACKUP_KEYSPACE_DURATION_SECONDS,
        RAFT_LOG_BACKUP_MANIFEST_CHANGES, RAFT_LOG_BACKUP_MANIFEST_GC, RAFT_LOG_BACKUP_MANIFESTS,
    },
    raft_log_backup::{
        BackupStorageExt, EnumerateBackupMetasOptions, PreparedBackupBatch, RaftLogBackupClient,
    },
};
use pd_client::keyspace_config::KeyspaceConfigProvider;
use rfstore::store::raft_log_backup::policy::BackupPolicy;
use tikv::storage::mvcc::TimeStamp;
use tikv_util::{backoff::ExponentialBackoff, error, warn};
use tokio::{
    runtime::Handle,
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval, sleep},
};

use crate::native_br::NativeBrConfig;

const GC_REFRESH_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Owns automatic backup scheduling and GC protection from PD policy.
pub struct RaftLogBackupController {
    task: JoinHandle<()>,
}

impl RaftLogBackupController {
    /// Starts scheduling from PD keyspace metadata and future changes.
    pub fn new(runtime: &Handle, client: RaftLogBackupClient, native_br: &NativeBrConfig) -> Self {
        let batch_interval = native_br.raft_log_backup_batch_interval.0;
        let config = Arc::new(KeyspaceConfigProvider::default());
        let watch_config = config.clone().run(client.pd_client().clone());
        let runner = BackupRunner::new(BackupPolicy::new(config), Arc::new(client), native_br);
        let task = runtime.spawn(async move {
            tokio::select! {
                _ = watch_config => warn!("raft-log backup keyspace config provider exited unexpectedly"),
                _ = runner.run(batch_interval) => {}
            }
        });
        Self { task }
    }
}

impl Drop for RaftLogBackupController {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct BackupRunner {
    policy: BackupPolicy,
    client: Arc<RaftLogBackupClient>,
    max_incremental_interval: Duration,
    manifest_gc_interval: Duration,
    keyspaces: HashMap<u32, KeyspaceState>,
    tasks: FuturesUnordered<BoxFuture<'static, (u32, BackupSchedule)>>,
}

#[derive(Default)]
struct ManifestInventory {
    count: usize,
    latest_manifest_ts: Option<TimeStamp>,
}

#[derive(Default)]
struct DueTasks {
    manifest_gc: bool,
    backup: bool,
}

impl DueTasks {
    fn nothing_to_do(&self) -> bool {
        !self.backup && !self.manifest_gc
    }
}

impl BackupRunner {
    fn new(
        policy: BackupPolicy,
        client: Arc<RaftLogBackupClient>,
        native_br: &NativeBrConfig,
    ) -> Self {
        Self {
            policy,
            client,
            max_incremental_interval: native_br.raft_log_backup_max_incremental_interval.0,
            manifest_gc_interval: native_br.raft_log_backup_manifest_gc_interval.0,
            keyspaces: HashMap::new(),
            tasks: FuturesUnordered::new(),
        }
    }

    async fn run(mut self, batch_interval: Duration) {
        let mut changes = self.policy.subscribe();
        let mut tick = interval(batch_interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        self.reconcile_keyspaces();
        loop {
            tokio::select! {
                changed = changes.changed() => {
                    if let Err(err) = changed {
                        warn!("raft-log backup scheduler lost its keyspace config watch"; "err" => ?err);
                        return;
                    }
                    self.reconcile_keyspaces();
                }
                _ = tick.tick() => self.schedule_tasks(),
                Some((id, result)) = self.tasks.next(), if !self.tasks.is_empty() => {
                    self.apply_task_result(id, result);
                }
            }
        }
    }

    fn reconcile_keyspaces(&mut self) {
        let enabled = self.policy.enabled_keyspaces();
        // Keep the slot and its GC protection until the operation finishes.
        // A rapid disable/enable must not overlap a new backup with an old GC.
        self.keyspaces
            .retain(|id, state| state.schedule.is_none() || enabled.contains(id));
        let now = Instant::now();
        for id in enabled {
            if let Entry::Vacant(entry) = self.keyspaces.entry(id) {
                let ctx = KeyspaceBackupContext::new(id, self.policy.clone(), self.client.clone());
                let state = entry.insert(KeyspaceState::new(ctx));
                let ctx = state.ctx.clone();
                // Load S3 state before joining a batch. An initial listing may
                // be slow and must never expire manifests.
                self.tasks.push(
                    async move {
                        let mut schedule = BackupSchedule::new(now);
                        let result = Self::reconcile_manifests(&ctx, None).await;
                        schedule.finish_manifest_scan(id, result);
                        (id, schedule)
                    }
                    .boxed(),
                );
            }
        }
    }

    fn schedule_tasks(&mut self) {
        let now = Instant::now();
        // Shared is lazy: a tick with no due backups never contacts PD or Stores.
        let prepare = self
            .client
            .clone()
            .prepare_batch()
            .map(|result| result.map(Arc::new).map_err(SharedError::from))
            .shared();
        for (&id, state) in &mut self.keyspaces {
            let Some(schedule) = &state.schedule else {
                continue;
            };
            let tasks = schedule.due_tasks(now, &state.ctx);
            if tasks.nothing_to_do() {
                continue;
            }
            // Reserve the keyspace before the future is first polled.
            let mut schedule = state.schedule.take().unwrap();
            let ctx = state.ctx.clone();
            let batch = prepare.clone();
            let max_interval = self.max_incremental_interval;
            let gc_interval = self.manifest_gc_interval;
            self.tasks.push(
                async move {
                    if tasks.backup {
                        let periodic_refresh = schedule.periodic_refresh_due(&ctx);
                        let backup = async {
                            let batch = batch.await?;
                            schedule
                                .run_backup(&batch, &ctx, periodic_refresh, max_interval)
                                .await
                        };
                        let result = time_keyspace_operation("backup", backup).await;
                        schedule.finish_backup(&ctx, result, periodic_refresh, gc_interval);
                    }
                    // A slow retention sweep must not consume the shared barrier's
                    // deadline before this keyspace has captured its Regions.
                    if tasks.manifest_gc && ctx.policy.export_enabled(id) {
                        let expiration = ctx.policy.manifest_expiration(id);
                        let result = Self::reconcile_manifests(&ctx, expiration).await;
                        schedule.finish_manifest_scan(id, result);
                        schedule.next_manifest_gc = Some(Instant::now() + gc_interval);
                    }
                    (id, schedule)
                }
                .boxed(),
            );
        }
    }

    /// Apply expiration and collect the retained inventory in one S3 pass.
    /// Startup passes no expiration so discovery stays read-only.
    async fn reconcile_manifests(
        ctx: &KeyspaceBackupContext,
        expiration: Option<Duration>,
    ) -> Result<ManifestInventory> {
        let scan = async {
            let cutoff = match expiration {
                Some(ttl) => {
                    let now = ctx.client.pd_client().get_min_tso().await?;
                    Duration::from_millis(now.physical()).saturating_sub(ttl)
                }
                None => Duration::ZERO,
            };
            let dfs = ctx.client.dfs();
            let manifests = dfs.enumerate_backup_metas(EnumerateBackupMetasOptions::Keyspace {
                keyspace_id: ctx.keyspace_id,
                min_ts: 0,
            });
            futures::pin_mut!(manifests);
            let mut inventory = ManifestInventory::default();
            while let Some(manifest) = manifests.try_next().await? {
                let ts = TimeStamp::new(manifest.value.backup_ts);
                if Duration::from_millis(ts.physical()) < cutoff {
                    dfs.delete_backup_meta(&manifest.value).await?;
                    RAFT_LOG_BACKUP_MANIFEST_CHANGES
                        .with_label_values(&["expired"])
                        .inc();
                    continue;
                }
                inventory.count += 1;
                inventory.latest_manifest_ts = inventory.latest_manifest_ts.max(Some(ts));
            }
            Ok(inventory)
        };
        time_keyspace_operation("manifest_gc", scan).await
    }

    fn apply_task_result(&mut self, id: u32, schedule: BackupSchedule) {
        if !self.policy.export_enabled(id) {
            self.keyspaces.remove(&id);
            return;
        }
        let state = self
            .keyspaces
            .get_mut(&id)
            .expect("busy keyspace retained until completion");
        state.schedule = Some(schedule);
    }
}

struct KeyspaceState {
    ctx: Arc<KeyspaceBackupContext>,
    renewal: JoinHandle<()>,
    /// `Some` means idle. `None` marks the keyspace busy while the initial
    /// S3 scan builds its schedule or a backup/GC future owns it. Even
    /// after the future completes, the keyspace stays busy until
    /// `apply_task_result` restores the schedule or removes the entry.
    ///
    /// Reconciliation must keep a busy entry and its safe point renewal
    /// alive across disable/enable. Recreating it would give a second task
    /// a fresh schedule while the first could still be deleting manifests.
    schedule: Option<BackupSchedule>,
}

impl KeyspaceState {
    fn new(ctx: KeyspaceBackupContext) -> Self {
        let ctx = Arc::new(ctx);
        let renewal = tokio::spawn(ctx.clone().renew_gc_safe_point());
        Self {
            ctx,
            renewal,
            schedule: None,
        }
    }
}

impl Drop for KeyspaceState {
    fn drop(&mut self) {
        self.renewal.abort();
    }
}

struct BackupSchedule {
    last_backup_at: Instant,
    retry_at: Instant,
    backoff: ExponentialBackoff,
    backups_since_snapshot_request: u64,
    next_manifest_gc: Option<Instant>,
    manifest_count: usize,
    latest_manifest_ts: Option<TimeStamp>,
}

impl BackupSchedule {
    fn new(now: Instant) -> Self {
        Self {
            last_backup_at: now,
            retry_at: now,
            backoff: retry_backoff(),
            backups_since_snapshot_request: 0,
            next_manifest_gc: None,
            manifest_count: 0,
            latest_manifest_ts: None,
        }
    }

    fn due_tasks(&self, now: Instant, ctx: &KeyspaceBackupContext) -> DueTasks {
        // The renewal task loads the initial PD safe point asynchronously.
        if ctx.gc_safe_point.get().is_none() {
            return DueTasks::default();
        }
        // A tick may win the select before the config notification.
        let Some(interval) = ctx.policy.backup_interval(ctx.keyspace_id) else {
            return DueTasks::default();
        };
        let backup = now >= (self.last_backup_at + interval).max(self.retry_at);
        let manifest_gc = match self.next_manifest_gc {
            Some(next) => now >= next,
            // Startup already listed S3 without deleting anything. Before
            // the first publication, repeat that listing only if retention
            // can expire existing manifests.
            None => ctx.policy.manifest_expiration(ctx.keyspace_id).is_some(),
        };
        DueTasks {
            manifest_gc,
            backup,
        }
    }

    fn periodic_refresh_due(&self, ctx: &KeyspaceBackupContext) -> bool {
        ctx.policy
            .initial_snapshot_interval(ctx.keyspace_id)
            .is_some_and(|interval| self.backups_since_snapshot_request >= interval.get() - 1)
    }

    fn finish_manifest_scan(&mut self, id: u32, result: Result<ManifestInventory>) {
        let inventory = match result {
            Ok(retained) => {
                RAFT_LOG_BACKUP_MANIFEST_GC
                    .with_label_values(&["success"])
                    .inc();
                retained
            }
            Err(err) => {
                // Initial discovery failed or a partial sweep removed the last
                // manifest. Force a fresh snapshot until publication succeeds.
                RAFT_LOG_BACKUP_MANIFEST_GC
                    .with_label_values(&["error"])
                    .inc();
                warn!("raft-log manifest scan failed"; "keyspace_id" => id, "err" => ?err);
                ManifestInventory::default()
            }
        };
        self.set_manifest_count(inventory.count);
        self.latest_manifest_ts = inventory.latest_manifest_ts;
    }

    async fn run_backup(
        &self,
        batch: &PreparedBackupBatch,
        ctx: &KeyspaceBackupContext,
        periodic_refresh: bool,
        max_interval: Duration,
    ) -> Result<TimeStamp> {
        ctx.check_cutoff(batch)?;
        let backup_ts = batch.backup_ts();
        let force_refresh =
            self.needs_fresh_snapshot(ctx.keyspace_id, backup_ts, max_interval) || periodic_refresh;
        batch.backup(ctx.keyspace_id, force_refresh).await?;
        Ok(backup_ts)
    }

    fn needs_fresh_snapshot(
        &self,
        keyspace_id: u32,
        backup_ts: TimeStamp,
        max_interval: Duration,
    ) -> bool {
        let Some(latest) = self.latest_manifest_ts else {
            // The first backup and an empty manifest set both need a new base.
            return true;
        };
        let gap = Duration::from_millis(backup_ts.physical().saturating_sub(latest.physical()));
        if gap < max_interval {
            return false;
        }
        // DFS GC grace normally covers unpublished exports. Only an unusually
        // long outage should leave Store progress pointing at reclaimed segments.
        RAFT_LOG_BACKUP_INCREMENTAL_INTERVAL_EXCEEDED.inc();
        warn!("raft-log backup reached maximum incremental interval, forcing fresh snapshots";
            "keyspace_id" => keyspace_id,
            "latest_manifest_ts" => latest.into_inner(),
            "backup_ts" => backup_ts.into_inner(),
            "gap" => ?gap,
            "max_incremental_interval" => ?max_interval);
        true
    }

    fn finish_backup(
        &mut self,
        ctx: &KeyspaceBackupContext,
        result: Result<TimeStamp>,
        periodic_refresh: bool,
        gc_interval: Duration,
    ) {
        let backup_ts = match result {
            Ok(ts) => ts,
            Err(err) => {
                warn!("raft-log backup failed"; "keyspace_id" => ctx.keyspace_id, "err" => ?err);
                self.retry_at = Instant::now() + self.backoff.next_delay().unwrap();
                return;
            }
        };
        ctx.gc_safe_point()
            .store(backup_ts.into_inner(), Ordering::Relaxed);
        self.latest_manifest_ts = Some(backup_ts);
        self.last_backup_at = Instant::now();
        // Without retention, the initial listing already supplied the manifest
        // inventory. Start periodic reconciliation after the first publication.
        self.next_manifest_gc
            .get_or_insert(self.last_backup_at + gc_interval);
        self.retry_at = self.last_backup_at;
        self.backoff = retry_backoff();
        self.set_manifest_count(self.manifest_count + 1);
        // The count can grow indefinitely while periodic refresh is disabled.
        self.backups_since_snapshot_request = if periodic_refresh {
            0
        } else {
            self.backups_since_snapshot_request.saturating_add(1)
        };
    }

    // Each keyspace contributes to one worker-wide gauge without a keyspace label.
    fn set_manifest_count(&mut self, count: usize) {
        RAFT_LOG_BACKUP_MANIFESTS.add(count as i64 - self.manifest_count as i64);
        self.manifest_count = count;
    }
}

impl Drop for BackupSchedule {
    fn drop(&mut self) {
        self.set_manifest_count(0);
    }
}

/// Shared by the scheduler, the active operation and the independent
/// safe point renewal task. The last owner handles checkpoint cleanup.
struct KeyspaceBackupContext {
    keyspace_id: u32,
    policy: BackupPolicy,
    client: Arc<RaftLogBackupClient>,
    checkpoint_id: String,
    gc_safe_point: OnceLock<AtomicU64>,
}

impl KeyspaceBackupContext {
    fn new(keyspace_id: u32, policy: BackupPolicy, client: Arc<RaftLogBackupClient>) -> Self {
        Self {
            keyspace_id,
            policy,
            client,
            gc_safe_point: OnceLock::new(),
            checkpoint_id: format!("raft_log_backup_{:032x}", rand::random::<u128>()),
        }
    }

    fn gc_safe_point(&self) -> &AtomicU64 {
        self.gc_safe_point
            .get()
            .expect("GC safe point initialized before scheduling")
    }

    fn check_cutoff(&self, batch: &PreparedBackupBatch) -> Result<()> {
        let keyspace_id = self.keyspace_id;
        let pd_gc_safe_point = batch.keyspace_gc_safe_point(keyspace_id)?;
        // PD can advance past the renewal target if the service safe point expires.
        let previous_safe_backup_ts = self
            .gc_safe_point()
            .fetch_max(pd_gc_safe_point, Ordering::Relaxed);
        if pd_gc_safe_point > previous_safe_backup_ts {
            error!("raft-log backup GC safe point advanced beyond the retention timestamp";
                "keyspace_id" => keyspace_id,
                "last_safe_backup_ts" => previous_safe_backup_ts,
                "pd_gc_safe_point" => pd_gc_safe_point);
        }
        let retained_ts = previous_safe_backup_ts.max(pd_gc_safe_point);
        let backup_ts = batch.backup_ts();
        if backup_ts.into_inner() <= retained_ts {
            return Err(Error::BackupError(format!(
                "minimum TSO {backup_ts} has not advanced past the retained timestamp {retained_ts}"
            )));
        }
        Ok(())
    }

    async fn load_initial_gc_safe_point(&self) -> u64 {
        let mut backoff = retry_backoff();
        loop {
            match self.client.keyspace_gc_safe_point(self.keyspace_id).await {
                Ok(safe_point) => return safe_point,
                Err(err) => {
                    warn!("failed to read initial raft-log backup GC safe point";
                        "keyspace_id" => self.keyspace_id, "err" => ?err);
                    sleep(backoff.next_delay().unwrap()).await;
                }
            }
        }
    }

    async fn renew_gc_safe_point(self: Arc<Self>) {
        let initial = self.load_initial_gc_safe_point().await;
        let last_safe_backup_ts = self.gc_safe_point.get_or_init(|| AtomicU64::new(initial));
        let mut backoff = retry_backoff();
        loop {
            let safe_point = last_safe_backup_ts.load(Ordering::Relaxed);
            let result = self
                .client
                .pd_client()
                .update_keyspace_service_safe_point(
                    self.keyspace_id,
                    self.checkpoint_id.clone(),
                    safe_point.into(),
                    SERVICE_SAFE_POINT_TTL,
                )
                .await;
            let delay = match result {
                Ok(_) => {
                    backoff = retry_backoff();
                    GC_REFRESH_INTERVAL
                }
                Err(err) => {
                    warn!("failed to renew raft-log backup GC safe point";
                        "keyspace_id" => self.keyspace_id, "checkpoint_id" => &self.checkpoint_id,
                        "safe_point" => safe_point, "err" => ?err);
                    backoff.next_delay().unwrap()
                }
            };
            sleep(delay).await;
        }
    }
}

impl Drop for KeyspaceBackupContext {
    fn drop(&mut self) {
        if self.policy.backup_interval(self.keyspace_id).is_some() {
            // Preserve GC protection across a worker handoff until the TTL expires.
            return;
        }
        let runtime = match Handle::try_current() {
            Ok(runtime) => runtime,
            Err(err) => {
                // Runtime shutdown can drop tasks without an active runtime context.
                warn!("raft-log backup GC safe point cleanup skipped without an active runtime";
                    "keyspace_id" => self.keyspace_id, "checkpoint_id" => &self.checkpoint_id,
                    "err" => ?err);
                return;
            }
        };
        let keyspace_id = self.keyspace_id;
        let checkpoint_id = mem::take(&mut self.checkpoint_id);
        let pd_client = self.client.pd_client().clone();
        let cleanup_task = runtime.spawn(async move {
            let mut backoff = retry_backoff();
            while let Err(err) = pd_client
                .remove_keyspace_service_safe_point(keyspace_id, checkpoint_id.clone())
                .await
            {
                warn!("failed to remove raft-log backup GC safe point";
                    "keyspace_id" => keyspace_id, "checkpoint_id" => &checkpoint_id,
                    "err" => ?err);
                sleep(backoff.next_delay().unwrap()).await;
            }
        });
        drop(cleanup_task);
    }
}

async fn time_keyspace_operation<T>(
    operation: &'static str,
    task: impl Future<Output = Result<T>>,
) -> Result<T> {
    let start = Instant::now();
    let result = task.await;
    let outcome = if result.is_ok() { "success" } else { "error" };
    RAFT_LOG_BACKUP_KEYSPACE_DURATION_SECONDS
        .with_label_values(&[operation, outcome])
        .observe(start.elapsed().as_secs_f64());
    result
}

fn retry_backoff() -> ExponentialBackoff {
    ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60), usize::MAX)
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, atomic::AtomicUsize};

    use futures::channel::mpsc::unbounded;
    use kvengine::dfs::InMemFs;
    use kvproto::{keyspacepb::KeyspaceMeta, metapb::Store};
    use pd_client::{KeyspacesStream, PdClient, PdFuture};
    use rfstore::store::raft_log_backup::policy::RAFT_LOG_BACKUP_INTERVAL;
    use security::GetSecurityManager;
    use tokio::{sync::mpsc, time::timeout};
    use txn_types::{ClusterGcStates, GcState};

    use super::*;

    struct TestPd {
        changes: Mutex<Option<KeyspacesStream>>,
        removals: mpsc::UnboundedSender<u32>,
        tso_calls: AtomicUsize,
        prepare_calls: AtomicUsize,
        capture_calls: AtomicUsize,
    }

    impl GetSecurityManager for TestPd {}

    impl PdClient for TestPd {
        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(1)
        }

        fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
            let changes = self.changes.lock().unwrap().take().unwrap();
            Box::pin(async move { Ok(changes) })
        }

        fn get_all_keyspaces_gc_states(&self) -> PdFuture<ClusterGcStates> {
            let states = (1..=2).map(|id| (id, GcState::default(id))).collect();
            Box::pin(async move {
                Ok(ClusterGcStates::new(
                    states,
                    tikv_util::time::Instant::now_coarse(),
                ))
            })
        }

        fn get_min_tso(&self) -> PdFuture<TimeStamp> {
            self.tso_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(TimeStamp::new(100)) })
        }

        fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<Store>> {
            // An empty Store list fails preparation. Each keyspace should
            // still try capture independently and back off on missing coverage.
            if exclude_tombstone {
                self.capture_calls.fetch_add(1, Ordering::Relaxed);
            } else {
                self.prepare_calls.fetch_add(1, Ordering::Relaxed);
            }
            Box::pin(async { Ok(Vec::new()) })
        }

        fn update_keyspace_service_safe_point(
            &self,
            _: u32,
            _: String,
            _: TimeStamp,
            _: Duration,
        ) -> PdFuture<u64> {
            Box::pin(async { Ok(0) })
        }

        fn remove_keyspace_service_safe_point(&self, keyspace_id: u32, _: String) -> PdFuture<u64> {
            self.removals.send(keyspace_id).unwrap();
            Box::pin(async { Ok(0) })
        }
    }

    fn keyspace(id: u32, enabled: bool) -> KeyspaceMeta {
        let mut meta = KeyspaceMeta::default();
        meta.set_id(id);
        if enabled {
            meta.config
                .insert(RAFT_LOG_BACKUP_INTERVAL.to_owned(), "10s".to_owned());
        }
        meta
    }

    #[test]
    fn test_shared_prepare_and_disable_during_capture() {
        let (changes, stream) = unbounded();
        let (removals, mut removed) = mpsc::unbounded_channel();
        let pd = Arc::new(TestPd {
            changes: Mutex::new(Some(stream.boxed())),
            removals,
            tso_calls: AtomicUsize::new(0),
            prepare_calls: AtomicUsize::new(0),
            capture_calls: AtomicUsize::new(0),
        });
        let client = Arc::new(
            RaftLogBackupClient::new(
                pd.clone(),
                Arc::new(InMemFs::new()),
                native_br::raft_log_backup::RaftLogBackupClientConfig {
                    check_backup_ts: true,
                    max_retries: 0,
                    ..Default::default()
                },
            )
            .unwrap(),
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let config = Arc::new(KeyspaceConfigProvider::default());
                let policy = BackupPolicy::new(config.clone());
                let mut applied = policy.subscribe();
                let watch_config = tokio::spawn(config.run(client.pd_client().clone()));
                let mut runner = BackupRunner::new(policy, client, &NativeBrConfig::default());
                changes
                    .unbounded_send(Ok(vec![keyspace(1, true), keyspace(2, true)]))
                    .unwrap();
                applied.changed().await.unwrap();
                runner.reconcile_keyspaces();
                // Both initial listings must finish before joining the batch.
                while let Some((id, schedule)) = runner.tasks.next().await {
                    runner.apply_task_result(id, schedule);
                }
                sleep(Duration::from_secs(10)).await;
                runner.schedule_tasks();
                assert_eq!(runner.tasks.len(), 2);

                // Hold one completed schedule while the other task is still
                // queued. Both keyspaces stay busy through a racing tick.
                let (completed_id, completed) = runner.tasks.next().await.unwrap();
                let retry_at = completed.retry_at;
                assert!(retry_at > Instant::now());
                changes
                    .unbounded_send(Ok(vec![keyspace(1, false), keyspace(2, false)]))
                    .unwrap();
                applied.changed().await.unwrap();
                runner.reconcile_keyspaces();
                changes
                    .unbounded_send(Ok(vec![keyspace(completed_id, true)]))
                    .unwrap();
                applied.changed().await.unwrap();
                runner.reconcile_keyspaces();
                sleep(Duration::from_secs(10)).await;
                runner.schedule_tasks();
                assert_eq!(runner.tasks.len(), 1);
                assert_eq!(
                    removed.try_recv().unwrap_err(),
                    mpsc::error::TryRecvError::Empty
                );

                runner.apply_task_result(completed_id, completed);
                let (disabled_id, result) = runner.tasks.next().await.unwrap();
                runner.apply_task_result(disabled_id, result);
                assert_eq!(pd.tso_calls.load(Ordering::Relaxed), 1);
                assert_eq!(pd.prepare_calls.load(Ordering::Relaxed), 1);
                assert_eq!(pd.capture_calls.load(Ordering::Relaxed), 2);
                assert_eq!(runner.keyspaces.len(), 1);
                let active = &runner.keyspaces[&completed_id];
                assert_eq!(active.schedule.as_ref().unwrap().retry_at, retry_at);
                assert_eq!(
                    timeout(Duration::from_secs(1), removed.recv())
                        .await
                        .unwrap(),
                    Some(disabled_id)
                );

                // A worker handoff keeps the enabled keyspace's safe point.
                drop(runner);
                timeout(Duration::from_secs(1), removed.recv())
                    .await
                    .expect_err("drop must preserve the safe point while backup is enabled");
                watch_config.abort();
            });
    }
}
