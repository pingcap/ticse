// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    any::Any,
    cmp,
    marker::PhantomData,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use rand::{Rng, prelude::SliceRandom};
use tikv_util::info;
use tokio::runtime::Runtime;

use crate::{
    client::ClusterClient,
    sync_diff_inspector::SyncDiffer,
    ticdc::{CdcCli, CdcServer, CdcServerConfig},
    tidb::{ConnParams, LocalTidb},
    util::unused_local_port,
};

/// Keyspace-scoped changefeed metadata used by CDC chaos actions.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CdcChangefeedRef {
    pub keyspace_name: String,
    pub changefeed_id: String,
}

/// Token returned by the random test after it stops one TiKV node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActivatedTikvChaos {
    pub node_id: u16,
}

/// Configuration for reusable CDC chaos waves.
#[derive(Clone, Debug)]
pub struct CdcChaosConfig {
    pub max_cdc_servers: usize,
    pub min_cdc_servers: usize,
    pub wave_interval_range: Range<Duration>,
    pub max_actions_per_wave: usize,
    pub cdc_healthy_timeout: Duration,
    pub downstream_healthy_timeout: Duration,
    pub changefeed_state_timeout: Duration,
    pub capture_count_timeout: Duration,
    pub activated_chaos_duration_range: Range<Duration>,
    pub max_activated_chaos_per_wave: usize,
}

impl Default for CdcChaosConfig {
    fn default() -> Self {
        Self {
            max_cdc_servers: 3,
            min_cdc_servers: 1,
            wave_interval_range: Duration::from_secs(3)..Duration::from_secs(17),
            max_actions_per_wave: 2,
            cdc_healthy_timeout: Duration::from_secs(60),
            downstream_healthy_timeout: Duration::from_secs(60),
            changefeed_state_timeout: Duration::from_secs(60),
            capture_count_timeout: Duration::from_secs(60),
            activated_chaos_duration_range: Duration::from_secs(3)..Duration::from_secs(17),
            max_activated_chaos_per_wave: 2,
        }
    }
}

impl CdcChaosConfig {
    fn validate(&self) {
        assert!(self.min_cdc_servers >= 1, "min_cdc_servers must be >= 1");
        assert!(
            self.max_cdc_servers >= self.min_cdc_servers,
            "max_cdc_servers must be >= min_cdc_servers"
        );
        assert!(
            self.max_actions_per_wave >= 1,
            "max_actions_per_wave must be >= 1"
        );
        assert!(
            self.max_activated_chaos_per_wave >= 1,
            "max_activated_chaos_per_wave must be >= 1"
        );
        assert!(
            self.max_activated_chaos_per_wave <= self.max_actions_per_wave,
            "max_activated_chaos_per_wave must be <= max_actions_per_wave"
        );
        assert!(
            self.wave_interval_range.start < self.wave_interval_range.end,
            "wave_interval_range must be non-empty"
        );
        assert!(
            self.activated_chaos_duration_range.start < self.activated_chaos_duration_range.end,
            "activated_chaos_duration_range must be non-empty"
        );
    }
}

/// CDC chaos counters printed by the random CDC test.
#[derive(Clone, Debug, Default)]
pub struct CdcChaosStats {
    pub tikv_restart_count: usize,
    pub cdc_scale_out_count: usize,
    pub cdc_scale_in_count: usize,
    pub cdc_graceful_restart_count: usize,
    pub cdc_brute_restart_count: usize,
    pub downstream_tidb_restart_count: usize,
    pub changefeed_pause_resume_count: usize,
    pub tikv_two_phase_count: usize,
    pub changefeed_two_phase_count: usize,
    pub wave_count: usize,
}

/// Borrowed inputs needed to run one bounded CDC chaos wave.
pub struct CdcChaosContext<'a> {
    pub runtime: &'a Runtime,
    pub client: &'a ClusterClient,
    pub changefeeds: &'a [CdcChangefeedRef],
    pub sync_differs: &'a [SyncDiffer],
    pub start_tikv_chaos: &'a mut dyn FnMut(Duration) -> Option<ActivatedTikvChaos>,
    pub restore_tikv_chaos: &'a mut dyn FnMut(ActivatedTikvChaos),
    pub remaining_workload_time: Duration,
}

/// Execution context passed to one concrete CDC chaos action.
pub struct CdcChaosActionContext<'a, 'ctx> {
    wave: usize,
    ctx: &'a mut CdcChaosContext<'ctx>,
    sync_guard: &'a mut SyncDiffBoundary,
    remaining: Duration,
}

/// Pluggable CDC chaos action used by [`CdcChaosController`].
pub trait CdcChaos: std::fmt::Debug + Sync {
    /// Stable action name used in logs.
    fn name(&self) -> &'static str;

    /// Returns whether this action can currently run.
    fn is_eligible(&self, runtime: &CdcChaosRuntime) -> bool;

    /// Returns whether this action has a start phase and a later restore phase.
    fn is_activated_chaos(&self) -> bool {
        false
    }

    /// Activates this chaos. Returning state schedules a later
    /// [`Self::deactivate`].
    fn activate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>>;

    /// Restores this chaos from state returned by [`Self::activate`].
    fn deactivate(
        &'static self,
        _runtime: &mut CdcChaosRuntime,
        _state: Box<dyn Any>,
        _started_at: Instant,
        _restore_deadline: Instant,
        _ctx: &mut CdcChaosActionContext<'_, '_>,
    ) {
        panic!("{} does not support CDC chaos deactivation", self.name());
    }
}

/// Provides the chaos candidates used by a controller.
pub trait CdcChaosCandidateSet {
    /// Returns all chaos candidates considered by each wave.
    fn candidates() -> Vec<&'static dyn CdcChaos>;
}

/// Owns CDC-side processes and runs reusable CDC chaos waves.
pub struct CdcChaosController<C: CdcChaosCandidateSet = DefaultCdcChaosCandidates> {
    runtime: CdcChaosRuntime,
    activated: Vec<ActivatedChaos>,
    chaos_marker: PhantomData<C>,
}

/// Shared mutable CDC chaos runtime state.
pub struct CdcChaosRuntime {
    config: CdcChaosConfig,
    cdc_bin: String,
    pd_endpoints: Vec<String>,
    log_level: String,
    cdc_config: CdcServerConfig,
    artifact_dir: PathBuf,
    next_instance_id: usize,
    active_api_index: usize,
    instances: Vec<CdcInstance>,
    downstream: RestartableLocalTidb,
    stats: CdcChaosStats,
}

impl CdcChaosController {
    /// Starts the downstream TiDB and the initial TiCDC process set.
    pub fn start(
        runtime: &Runtime,
        config: CdcChaosConfig,
        downstream_bin: PathBuf,
        downstream_data_dir: PathBuf,
        artifact_dir: PathBuf,
        cdc_bin: String,
        pd_endpoints: Vec<String>,
        log_level: String,
        cdc_config: CdcServerConfig,
    ) -> Self {
        Self::start_with_chaos(
            runtime,
            config,
            downstream_bin,
            downstream_data_dir,
            artifact_dir,
            cdc_bin,
            pd_endpoints,
            log_level,
            cdc_config,
        )
    }
}

impl<C: CdcChaosCandidateSet> CdcChaosController<C> {
    /// Starts the downstream TiDB and the initial TiCDC process set for a
    /// custom chaos action type.
    pub fn start_with_chaos(
        runtime: &Runtime,
        config: CdcChaosConfig,
        downstream_bin: PathBuf,
        downstream_data_dir: PathBuf,
        artifact_dir: PathBuf,
        cdc_bin: String,
        pd_endpoints: Vec<String>,
        log_level: String,
        cdc_config: CdcServerConfig,
    ) -> Self {
        config.validate();
        let downstream = RestartableLocalTidb::start(
            runtime,
            downstream_bin,
            downstream_data_dir,
            artifact_dir.clone(),
            log_level.clone(),
            config.downstream_healthy_timeout,
        );
        let first = CdcInstance::start(
            0,
            &artifact_dir,
            &cdc_bin,
            &pd_endpoints,
            &log_level,
            &cdc_config,
        );
        runtime.block_on(first.server.wait_healthy());
        Self {
            runtime: CdcChaosRuntime {
                config,
                cdc_bin,
                pd_endpoints,
                log_level,
                cdc_config,
                artifact_dir,
                next_instance_id: 1,
                active_api_index: 0,
                instances: vec![first],
                downstream,
                stats: CdcChaosStats::default(),
            },
            activated: Vec::new(),
            chaos_marker: PhantomData,
        }
    }

    /// Creates a TiCDC OpenAPI helper from the current active API endpoint.
    pub fn cdc_cli(&self, keyspace_name: String) -> CdcCli {
        self.runtime.active_server().cdc_cli(keyspace_name)
    }

    /// Returns downstream connection parameters, preserving the original sink
    /// port.
    pub fn downstream_conn_params(&self) -> ConnParams {
        self.runtime.downstream.conn_params()
    }

    /// Returns a copy of current CDC chaos counters.
    pub fn stats(&self) -> CdcChaosStats {
        self.runtime.stats.clone()
    }

    /// Runs one bounded random chaos wave.
    pub fn run_one_wave(&mut self, mut ctx: CdcChaosContext<'_>) {
        if ctx.remaining_workload_time.is_zero() {
            return;
        }
        let wave = self.runtime.stats.wave_count + 1;
        let wave_start = Instant::now();
        let delay = cmp::min(
            random_duration(&self.runtime.config.wave_interval_range),
            ctx.remaining_workload_time,
        );
        thread::sleep(delay);
        let remaining = ctx.remaining_workload_time.saturating_sub(delay);
        if remaining.is_zero() {
            self.runtime.stats.wave_count += 1;
            info!("cdc chaos wave no-op"; "wave" => wave, "reason" => "no remaining workload time");
            return;
        }

        let selected = self.select_actions();
        if selected.is_empty() {
            self.runtime.stats.wave_count += 1;
            info!("cdc chaos wave no-op"; "wave" => wave, "reason" => "no eligible action");
            return;
        }
        let selected_names = selected
            .iter()
            .map(|action| action.name())
            .collect::<Vec<_>>();
        info!("cdc chaos wave start"; "wave" => wave, "actions" => ?selected_names, "cdc_instance_count" => self.runtime.instances.len(), "keyspace_count" => ctx.changefeeds.len());

        let has_activated = selected.iter().any(|action| action.is_activated_chaos());
        let mut sync_guard = SyncDiffBoundary::new();
        if has_activated {
            sync_guard.suppress(ctx.runtime, ctx.sync_differs);
        }

        for action in selected {
            self.activate_chaos(wave, action, &mut ctx, &mut sync_guard, remaining);
        }

        if !self.activated.is_empty() {
            let activated_duration = cmp::min(
                random_duration(&self.runtime.config.activated_chaos_duration_range),
                remaining,
            );
            thread::sleep(activated_duration);
            self.restore_activated(wave, &mut ctx, &mut sync_guard, remaining);
        }
        sync_guard.release(ctx.runtime, ctx.sync_differs);
        self.runtime.stats.wave_count += 1;
        info!("cdc chaos wave finished"; "wave" => wave, "duration" => ?wave_start.elapsed(), "stats" => ?self.runtime.stats);
    }

    /// Stops all owned TiCDC instances and the downstream TiDB process.
    pub fn stop(mut self) {
        assert!(
            self.activated.is_empty(),
            "CDC chaos still has activated entries during stop: {:?}",
            self.activated
        );
        for instance in self.runtime.instances.drain(..) {
            instance.server.stop();
        }
        self.runtime.downstream.stop();
    }

    fn activate_chaos(
        &mut self,
        wave: usize,
        chaos: &'static dyn CdcChaos,
        ctx: &mut CdcChaosContext<'_>,
        sync_guard: &mut SyncDiffBoundary,
        remaining: Duration,
    ) {
        let mut action_ctx = CdcChaosActionContext {
            wave,
            ctx,
            sync_guard,
            remaining,
        };
        if let Some(state) = chaos.activate(&mut self.runtime, &mut action_ctx) {
            self.activated.push(ActivatedChaos {
                chaos,
                state,
                started_at: Instant::now(),
                restore_deadline: Instant::now() + remaining,
            });
        }
    }

    fn restore_activated(
        &mut self,
        wave: usize,
        ctx: &mut CdcChaosContext<'_>,
        sync_guard: &mut SyncDiffBoundary,
        remaining: Duration,
    ) {
        let activated = std::mem::take(&mut self.activated);
        for entry in activated {
            let mut action_ctx = CdcChaosActionContext {
                wave,
                ctx,
                sync_guard,
                remaining,
            };
            entry.chaos.deactivate(
                &mut self.runtime,
                entry.state,
                entry.started_at,
                entry.restore_deadline,
                &mut action_ctx,
            );
        }
    }

    fn select_actions(&self) -> Vec<&'static dyn CdcChaos> {
        let mut eligible = self.eligible_actions();
        if eligible.is_empty() {
            return eligible;
        }
        let max = cmp::min(self.runtime.config.max_actions_per_wave, eligible.len());
        let count = rand::thread_rng().gen_range(1..=max);
        eligible.shuffle(&mut rand::thread_rng());
        eligible.truncate(count);
        if eligible
            .iter()
            .filter(|action| action.is_activated_chaos())
            .count()
            > self.runtime.config.max_activated_chaos_per_wave
        {
            let mut activated_seen = 0;
            eligible.retain(|action| {
                if !action.is_activated_chaos() {
                    return true;
                }
                activated_seen += 1;
                activated_seen <= self.runtime.config.max_activated_chaos_per_wave
            });
        }
        eligible
    }

    fn eligible_actions(&self) -> Vec<&'static dyn CdcChaos> {
        C::candidates()
            .into_iter()
            .filter(|action| action.is_eligible(&self.runtime))
            .collect()
    }
}

impl CdcChaosRuntime {
    fn active_server(&self) -> &CdcServer {
        &self.instances[self.active_api_index].server
    }

    fn cdc_cli(&self, keyspace_name: String) -> CdcCli {
        self.active_server().cdc_cli(keyspace_name)
    }

    fn wait_changefeeds_normal(&self, ctx: &CdcChaosContext<'_>) {
        for changefeed in ctx.changefeeds {
            let cli = self.cdc_cli(changefeed.keyspace_name.clone());
            ctx.runtime
                .block_on(cli.wait_changefeed_normal(&changefeed.changefeed_id));
        }
    }
}

struct CdcInstance {
    id: usize,
    server: CdcServer,
}

impl CdcInstance {
    fn start(
        id: usize,
        artifact_dir: &std::path::Path,
        cdc_bin: &str,
        pd_endpoints: &[String],
        log_level: &str,
        config: &CdcServerConfig,
    ) -> Self {
        let data_dir = artifact_dir.join(format!("cdc-{id}"));
        let log_file = artifact_dir.join(format!("cdc-{id}.log"));
        let server = CdcServer::start(
            data_dir,
            log_file,
            cdc_bin.to_string(),
            pd_endpoints.to_vec(),
            log_level.to_string(),
            config.clone(),
        );
        Self { id, server }
    }
}

struct RestartableLocalTidb {
    bin_path: PathBuf,
    data_dir: PathBuf,
    artifact_dir: PathBuf,
    log_level: String,
    port: u16,
    status_port: u16,
    healthy_timeout: Duration,
    current: Option<LocalTidb>,
}

impl RestartableLocalTidb {
    fn start(
        runtime: &Runtime,
        bin_path: PathBuf,
        data_dir: PathBuf,
        artifact_dir: PathBuf,
        log_level: String,
        healthy_timeout: Duration,
    ) -> Self {
        let port = unused_local_port();
        let status_port = unused_local_port();
        let current = Self::start_current(
            runtime,
            &bin_path,
            &data_dir,
            &artifact_dir,
            &log_level,
            port,
            status_port,
            healthy_timeout,
        );
        Self {
            bin_path,
            data_dir,
            artifact_dir,
            log_level,
            port,
            status_port,
            healthy_timeout,
            current: Some(current),
        }
    }

    fn conn_params(&self) -> ConnParams {
        self.current.as_ref().unwrap().conn_params()
    }

    fn restart<F>(&mut self, runtime: &Runtime, on_stopped: F)
    where
        F: FnOnce(),
    {
        let current = self.current.take().unwrap();
        current.stop();
        on_stopped();
        let current = Self::start_current(
            runtime,
            &self.bin_path,
            &self.data_dir,
            &self.artifact_dir,
            &self.log_level,
            self.port,
            self.status_port,
            self.healthy_timeout,
        );
        self.current = Some(current);
    }

    fn stop(mut self) {
        if let Some(current) = self.current.take() {
            current.stop();
        }
    }

    fn start_current(
        runtime: &Runtime,
        bin_path: &std::path::Path,
        data_dir: &std::path::Path,
        artifact_dir: &std::path::Path,
        log_level: &str,
        port: u16,
        status_port: u16,
        healthy_timeout: Duration,
    ) -> LocalTidb {
        let start = Instant::now();
        loop {
            let tidb = match catch_unwind(AssertUnwindSafe(|| {
                LocalTidb::start_with_ports(
                    bin_path.to_path_buf(),
                    data_dir.to_path_buf(),
                    artifact_dir.to_path_buf(),
                    log_level.to_string(),
                    port,
                    status_port,
                )
            })) {
                Ok(tidb) => tidb,
                Err(panic_err) if start.elapsed() < healthy_timeout => {
                    info!("retry local TiDB start with preserved ports"; "port" => port, "status_port" => status_port, "elapsed" => ?start.elapsed());
                    drop(panic_err);
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
                Err(panic_err) => std::panic::resume_unwind(panic_err),
            };
            match catch_unwind(AssertUnwindSafe(|| {
                runtime.block_on(async {
                    tidb.wait_healthy(healthy_timeout).await;
                    tidb.init_gc_safe_point().await;
                });
            })) {
                Ok(()) => return tidb,
                Err(panic_err) if start.elapsed() < healthy_timeout => {
                    info!("retry local TiDB health check with preserved ports"; "port" => port, "status_port" => status_port, "elapsed" => ?start.elapsed());
                    tidb.stop();
                    drop(panic_err);
                    thread::sleep(Duration::from_millis(100));
                }
                Err(panic_err) => {
                    tidb.stop();
                    std::panic::resume_unwind(panic_err);
                }
            }
        }
    }
}

struct ActivatedChaos {
    chaos: &'static dyn CdcChaos,
    state: Box<dyn Any>,
    started_at: Instant,
    restore_deadline: Instant,
}

impl std::fmt::Debug for ActivatedChaos {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActivatedChaos")
            .field("chaos", &self.chaos.name())
            .field("started_at", &self.started_at)
            .field("restore_deadline", &self.restore_deadline)
            .finish_non_exhaustive()
    }
}

/// Default mixed CDC chaos candidate set used by random CDC tests.
#[derive(Debug)]
pub struct DefaultCdcChaosCandidates;

impl CdcChaosCandidateSet for DefaultCdcChaosCandidates {
    fn candidates() -> Vec<&'static dyn CdcChaos> {
        vec![
            &*RESTART_TIKV,
            &*RESTART_CDC_GRACEFULLY,
            &*RESTART_CDC_BRUTALLY,
            &*RESTART_DOWNSTREAM,
            &*PAUSE_RESUME_CHANGEFEED,
            &*SCALE_OUT_CDC,
            &*SCALE_IN_CDC,
        ]
    }
}

lazy_static::lazy_static! {
    static ref RESTART_TIKV: RestartTikv = RestartTikv;
    static ref SCALE_OUT_CDC: ScaleOutCdc = ScaleOutCdc;
    static ref SCALE_IN_CDC: ScaleInCdc = ScaleInCdc;
    static ref RESTART_CDC_GRACEFULLY: RestartCdc = RestartCdc { brute: false };
    static ref RESTART_CDC_BRUTALLY: RestartCdc = RestartCdc { brute: true };
    static ref RESTART_DOWNSTREAM: RestartDownstream = RestartDownstream;
    static ref PAUSE_RESUME_CHANGEFEED: PauseResumeChangefeed = PauseResumeChangefeed;
}

/// Stops one TiKV node and restores it later in the same wave.
#[derive(Debug)]
pub struct RestartTikv;

struct RestartTikvState {
    token: ActivatedTikvChaos,
}

impl CdcChaos for RestartTikv {
    fn name(&self) -> &'static str {
        "tikv_stop_start"
    }

    fn is_eligible(&self, _runtime: &CdcChaosRuntime) -> bool {
        true
    }

    fn is_activated_chaos(&self) -> bool {
        true
    }

    fn activate(
        &'static self,
        _runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>> {
        info!("cdc chaos phase start"; "wave" => ctx.wave, "action" => self.name(), "phase" => "chaos_start");
        let Some(token) = (ctx.ctx.start_tikv_chaos)(ctx.remaining) else {
            info!("cdc chaos action skipped"; "wave" => ctx.wave, "action" => self.name());
            return None;
        };
        Some(Box::new(RestartTikvState { token }))
    }

    fn deactivate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        state: Box<dyn Any>,
        started_at: Instant,
        restore_deadline: Instant,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) {
        let state = *state.downcast::<RestartTikvState>().unwrap();
        info!("cdc chaos phase start"; "wave" => ctx.wave, "action" => self.name(), "phase" => "restore", "target" => state.token.node_id, "activated_for" => ?started_at.elapsed(), "restore_deadline" => ?restore_deadline);
        (ctx.ctx.restore_tikv_chaos)(state.token);
        let resume_ts = ctx.ctx.client.get_ts().into_inner();
        ctx.sync_guard.record_boundary(resume_ts);
        runtime.stats.tikv_restart_count += 1;
        runtime.stats.tikv_two_phase_count += 1;
        info!("cdc chaos phase finished"; "wave" => ctx.wave, "action" => self.name(), "phase" => "restore", "target" => state.token.node_id, "counter" => runtime.stats.tikv_two_phase_count);
    }
}

/// Starts one extra TiCDC process.
#[derive(Debug)]
pub struct ScaleOutCdc;

impl CdcChaos for ScaleOutCdc {
    fn name(&self) -> &'static str {
        "cdc_scale_out"
    }

    fn is_eligible(&self, runtime: &CdcChaosRuntime) -> bool {
        runtime.instances.len() < runtime.config.max_cdc_servers
    }

    fn activate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>> {
        let id = runtime.next_instance_id;
        runtime.next_instance_id += 1;
        info!("cdc chaos action start"; "wave" => ctx.wave, "action" => self.name(), "count" => runtime.instances.len());
        let instance = CdcInstance::start(
            id,
            &runtime.artifact_dir,
            &runtime.cdc_bin,
            &runtime.pd_endpoints,
            &runtime.log_level,
            &runtime.cdc_config,
        );
        ctx.ctx.runtime.block_on(instance.server.wait_healthy());
        runtime.instances.push(instance);
        ctx.ctx
            .runtime
            .block_on(runtime.active_server().wait_capture_count(
                runtime.instances.len(),
                runtime.config.capture_count_timeout,
            ));
        runtime.stats.cdc_scale_out_count += 1;
        info!("cdc chaos action finished"; "wave" => ctx.wave, "action" => self.name(), "counter" => runtime.stats.cdc_scale_out_count);
        None
    }
}

/// Stops one running TiCDC process.
#[derive(Debug)]
pub struct ScaleInCdc;

impl CdcChaos for ScaleInCdc {
    fn name(&self) -> &'static str {
        "cdc_scale_in"
    }

    fn is_eligible(&self, runtime: &CdcChaosRuntime) -> bool {
        runtime.instances.len() > runtime.config.min_cdc_servers
    }

    fn activate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>> {
        let mut rng = rand::thread_rng();
        let index = rng.gen_range(0..runtime.instances.len());
        info!("cdc chaos action start"; "wave" => ctx.wave, "action" => self.name(), "target" => runtime.instances[index].id, "count" => runtime.instances.len());
        let removed = runtime.instances.swap_remove(index);
        if runtime.active_api_index == index || runtime.active_api_index >= runtime.instances.len()
        {
            runtime.active_api_index = 0;
        }
        removed.server.stop();
        ctx.ctx
            .runtime
            .block_on(runtime.active_server().wait_capture_count(
                runtime.instances.len(),
                runtime.config.capture_count_timeout,
            ));
        runtime.stats.cdc_scale_in_count += 1;
        info!("cdc chaos action finished"; "wave" => ctx.wave, "action" => self.name(), "counter" => runtime.stats.cdc_scale_in_count);
        None
    }
}

/// Restarts one TiCDC process.
#[derive(Debug)]
pub struct RestartCdc {
    brute: bool,
}

impl CdcChaos for RestartCdc {
    fn name(&self) -> &'static str {
        if self.brute {
            "cdc_brute_restart"
        } else {
            "cdc_graceful_restart"
        }
    }

    fn is_eligible(&self, _runtime: &CdcChaosRuntime) -> bool {
        true
    }

    fn activate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>> {
        let mut rng = rand::thread_rng();
        let index = rng.gen_range(0..runtime.instances.len());
        info!("cdc chaos action start"; "wave" => ctx.wave, "action" => self.name(), "target" => runtime.instances[index].id);
        let mut boundary_ts = None;
        let server = &runtime.instances[index].server;
        let on_stopped = || {
            let resume_ts = ctx.ctx.client.get_ts().into_inner();
            boundary_ts = Some(resume_ts);
            if !ctx.sync_guard.is_suppressed() {
                skip_all(ctx.ctx.runtime, ctx.ctx.sync_differs, resume_ts);
            }
        };
        if self.brute {
            server.restart_brutally_with_boundary(on_stopped);
        } else {
            server.restart_gracefully_with_boundary(on_stopped);
        }
        if let Some(ts) = boundary_ts {
            ctx.sync_guard.record_boundary(ts);
        }
        ctx.ctx.runtime.block_on(server.wait_healthy());
        runtime.wait_changefeeds_normal(ctx.ctx);
        if self.brute {
            runtime.stats.cdc_brute_restart_count += 1;
            info!("cdc chaos action finished"; "wave" => ctx.wave, "action" => self.name(), "counter" => runtime.stats.cdc_brute_restart_count);
        } else {
            runtime.stats.cdc_graceful_restart_count += 1;
            info!("cdc chaos action finished"; "wave" => ctx.wave, "action" => self.name(), "counter" => runtime.stats.cdc_graceful_restart_count);
        }
        None
    }
}

/// Restarts the downstream TiDB process while preserving sink ports.
#[derive(Debug)]
pub struct RestartDownstream;

impl CdcChaos for RestartDownstream {
    fn name(&self) -> &'static str {
        "downstream_tidb_restart"
    }

    fn is_eligible(&self, _runtime: &CdcChaosRuntime) -> bool {
        true
    }

    fn activate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>> {
        info!("cdc chaos action start"; "wave" => ctx.wave, "action" => self.name());
        let mut boundary_ts = None;
        runtime.downstream.restart(ctx.ctx.runtime, || {
            let resume_ts = ctx.ctx.client.get_ts().into_inner();
            boundary_ts = Some(resume_ts);
            if !ctx.sync_guard.is_suppressed() {
                skip_all(ctx.ctx.runtime, ctx.ctx.sync_differs, resume_ts);
            }
        });
        if let Some(ts) = boundary_ts {
            ctx.sync_guard.record_boundary(ts);
        }
        runtime.wait_changefeeds_normal(ctx.ctx);
        runtime.stats.downstream_tidb_restart_count += 1;
        info!("cdc chaos action finished"; "wave" => ctx.wave, "action" => self.name(), "counter" => runtime.stats.downstream_tidb_restart_count);
        None
    }
}

/// Pauses all changefeeds and resumes them later in the same wave.
#[derive(Debug)]
pub struct PauseResumeChangefeed;

struct PauseResumeChangefeedState {
    changefeeds: Vec<CdcChangefeedRef>,
}

impl CdcChaos for PauseResumeChangefeed {
    fn name(&self) -> &'static str {
        "changefeed_pause_resume"
    }

    fn is_eligible(&self, _runtime: &CdcChaosRuntime) -> bool {
        true
    }

    fn is_activated_chaos(&self) -> bool {
        true
    }

    fn activate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) -> Option<Box<dyn Any>> {
        if ctx.ctx.changefeeds.is_empty() {
            return None;
        }
        info!("cdc chaos phase start"; "wave" => ctx.wave, "action" => self.name(), "phase" => "chaos_start", "changefeed_count" => ctx.ctx.changefeeds.len());
        for changefeed in ctx.ctx.changefeeds {
            let cli = runtime.cdc_cli(changefeed.keyspace_name.clone());
            ctx.ctx.runtime.block_on(async {
                cli.pause_changefeed(&changefeed.changefeed_id).await;
                cli.wait_changefeed_stopped(&changefeed.changefeed_id).await;
            });
        }
        Some(Box::new(PauseResumeChangefeedState {
            changefeeds: ctx.ctx.changefeeds.to_vec(),
        }))
    }

    fn deactivate(
        &'static self,
        runtime: &mut CdcChaosRuntime,
        state: Box<dyn Any>,
        started_at: Instant,
        restore_deadline: Instant,
        ctx: &mut CdcChaosActionContext<'_, '_>,
    ) {
        let state = *state.downcast::<PauseResumeChangefeedState>().unwrap();
        let resume_ts = ctx.ctx.client.get_ts().into_inner();
        ctx.sync_guard.record_boundary(resume_ts);
        info!("cdc chaos phase start"; "wave" => ctx.wave, "action" => self.name(), "phase" => "restore", "resume_ts" => resume_ts, "activated_for" => ?started_at.elapsed(), "restore_deadline" => ?restore_deadline);
        for changefeed in &state.changefeeds {
            let cli = runtime.cdc_cli(changefeed.keyspace_name.clone());
            ctx.ctx.runtime.block_on(async {
                cli.resume_changefeed(&changefeed.changefeed_id).await;
                cli.wait_changefeed_normal_pending_or_warning(&changefeed.changefeed_id)
                    .await;
                cli.wait_changefeed_normal(&changefeed.changefeed_id).await;
            });
        }
        runtime.stats.changefeed_pause_resume_count += 1;
        runtime.stats.changefeed_two_phase_count += 1;
        info!("cdc chaos phase finished"; "wave" => ctx.wave, "action" => self.name(), "phase" => "restore", "counter" => runtime.stats.changefeed_two_phase_count);
    }
}

struct SyncDiffBoundary {
    suppressed: bool,
    release_ts: Option<u64>,
}

impl SyncDiffBoundary {
    fn new() -> Self {
        Self {
            suppressed: false,
            release_ts: None,
        }
    }

    fn is_suppressed(&self) -> bool {
        self.suppressed
    }

    fn suppress(&mut self, runtime: &Runtime, sync_differs: &[SyncDiffer]) {
        if !self.suppressed {
            skip_all(runtime, sync_differs, u64::MAX);
            self.suppressed = true;
        }
    }

    fn record_boundary(&mut self, ts: u64) {
        self.release_ts = Some(self.release_ts.map_or(ts, |existing| existing.max(ts)));
    }

    fn release(&mut self, runtime: &Runtime, sync_differs: &[SyncDiffer]) {
        if self.suppressed {
            skip_all(runtime, sync_differs, self.release_ts.take().unwrap_or(0));
        }
        self.suppressed = false;
    }
}

fn skip_all(runtime: &Runtime, sync_differs: &[SyncDiffer], ts: u64) {
    runtime.block_on(async {
        for sync_differ in sync_differs {
            sync_differ.skip_until(ts).await;
        }
    });
}

fn random_duration(range: &Range<Duration>) -> Duration {
    let start = range.start.as_millis();
    let end = range.end.as_millis();
    let millis = rand::thread_rng().gen_range(start..end);
    Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_validation_accepts_defaults() {
        CdcChaosConfig::default().validate();
    }

    #[test]
    #[should_panic(expected = "max_cdc_servers must be >= min_cdc_servers")]
    fn test_config_validation_rejects_invalid_server_bounds() {
        CdcChaosConfig {
            max_cdc_servers: 1,
            min_cdc_servers: 2,
            ..Default::default()
        }
        .validate();
    }

    #[test]
    fn test_sync_diff_boundary_keeps_max_release_ts() {
        let mut boundary = SyncDiffBoundary::new();
        boundary.record_boundary(10);
        boundary.record_boundary(7);
        boundary.record_boundary(12);
        assert_eq!(boundary.release_ts, Some(12));
    }

    #[test]
    fn test_sync_diff_boundary_release_without_boundary_clears_suppression() {
        let mut boundary = SyncDiffBoundary::new();
        boundary.suppressed = true;
        let runtime = Runtime::new().unwrap();
        boundary.release(&runtime, &[]);
        assert!(!boundary.suppressed);
        assert_eq!(boundary.release_ts, None);
    }
}
