// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    cmp,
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
pub struct ActiveTikvChaos {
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
    pub active_chaos_duration_range: Range<Duration>,
    pub max_active_chaos_per_wave: usize,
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
            active_chaos_duration_range: Duration::from_secs(3)..Duration::from_secs(17),
            max_active_chaos_per_wave: 2,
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
            self.max_active_chaos_per_wave >= 1,
            "max_active_chaos_per_wave must be >= 1"
        );
        assert!(
            self.max_active_chaos_per_wave <= self.max_actions_per_wave,
            "max_active_chaos_per_wave must be <= max_actions_per_wave"
        );
        assert!(
            self.wave_interval_range.start < self.wave_interval_range.end,
            "wave_interval_range must be non-empty"
        );
        assert!(
            self.active_chaos_duration_range.start < self.active_chaos_duration_range.end,
            "active_chaos_duration_range must be non-empty"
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
    pub start_tikv_chaos: &'a mut dyn FnMut(Duration) -> Option<ActiveTikvChaos>,
    pub restore_tikv_chaos: &'a mut dyn FnMut(ActiveTikvChaos),
    pub remaining_workload_time: Duration,
}

/// Owns CDC-side processes and runs reusable CDC chaos waves.
pub struct CdcChaosController {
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
    active: Vec<ActiveChaos>,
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
            active: Vec::new(),
            stats: CdcChaosStats::default(),
        }
    }

    /// Creates a TiCDC OpenAPI helper from the current active API endpoint.
    pub fn cdc_cli(&self, keyspace_name: String) -> CdcCli {
        self.active_server().cdc_cli(keyspace_name)
    }

    /// Returns downstream connection parameters, preserving the original sink
    /// port.
    pub fn downstream_conn_params(&self) -> ConnParams {
        self.downstream.conn_params()
    }

    /// Returns a copy of current CDC chaos counters.
    pub fn stats(&self) -> CdcChaosStats {
        self.stats.clone()
    }

    /// Runs one bounded random chaos wave.
    pub fn run_one_wave(&mut self, mut ctx: CdcChaosContext<'_>) {
        if ctx.remaining_workload_time.is_zero() {
            return;
        }
        let wave = self.stats.wave_count + 1;
        let wave_start = Instant::now();
        let delay = cmp::min(
            random_duration(&self.config.wave_interval_range),
            ctx.remaining_workload_time,
        );
        thread::sleep(delay);
        let remaining = ctx.remaining_workload_time.saturating_sub(delay);
        if remaining.is_zero() {
            self.stats.wave_count += 1;
            info!("cdc chaos wave no-op"; "wave" => wave, "reason" => "no remaining workload time");
            return;
        }

        let selected = self.select_actions();
        if selected.is_empty() {
            self.stats.wave_count += 1;
            info!("cdc chaos wave no-op"; "wave" => wave, "reason" => "no eligible action");
            return;
        }
        info!("cdc chaos wave start"; "wave" => wave, "actions" => ?selected, "cdc_instance_count" => self.instances.len(), "keyspace_count" => ctx.changefeeds.len());

        let has_active = selected.iter().any(|action| action.is_two_phase());
        let mut sync_guard = SyncDiffBoundary::new();
        if has_active {
            sync_guard.suppress(ctx.runtime, ctx.sync_differs);
        }

        for action in selected {
            self.run_action(wave, action, &mut ctx, &mut sync_guard, remaining);
        }

        if !self.active.is_empty() {
            let active_duration = cmp::min(
                random_duration(&self.config.active_chaos_duration_range),
                remaining,
            );
            thread::sleep(active_duration);
            self.restore_active(wave, &mut ctx, &mut sync_guard);
        }
        sync_guard.release(ctx.runtime, ctx.sync_differs);
        self.stats.wave_count += 1;
        info!("cdc chaos wave finished"; "wave" => wave, "duration" => ?wave_start.elapsed(), "stats" => ?self.stats);
    }

    /// Stops all owned TiCDC instances and the downstream TiDB process.
    pub fn stop(mut self) {
        assert!(
            self.active.is_empty(),
            "CDC chaos still has active entries during stop: {:?}",
            self.active
        );
        for instance in self.instances.drain(..) {
            instance.server.stop();
        }
        self.downstream.stop();
    }

    fn run_action(
        &mut self,
        wave: usize,
        action: CdcChaosAction,
        ctx: &mut CdcChaosContext<'_>,
        sync_guard: &mut SyncDiffBoundary,
        remaining: Duration,
    ) {
        match action {
            CdcChaosAction::TikvStopStart => self.start_tikv_two_phase(wave, ctx, remaining),
            CdcChaosAction::ChangefeedPauseResume => {
                self.start_changefeed_two_phase(wave, ctx, remaining)
            }
            CdcChaosAction::CdcScaleOut => self.scale_out_cdc(wave, ctx.runtime),
            CdcChaosAction::CdcScaleIn => self.scale_in_cdc(wave, ctx.runtime),
            CdcChaosAction::CdcGracefulRestart => self.restart_cdc(wave, ctx, sync_guard, false),
            CdcChaosAction::CdcBruteRestart => self.restart_cdc(wave, ctx, sync_guard, true),
            CdcChaosAction::DownstreamTidbRestart => self.restart_downstream(wave, ctx, sync_guard),
        }
    }

    fn start_tikv_two_phase(
        &mut self,
        wave: usize,
        ctx: &mut CdcChaosContext<'_>,
        remaining: Duration,
    ) {
        if self.active.len() >= self.config.max_active_chaos_per_wave {
            return;
        }
        info!("cdc chaos phase start"; "wave" => wave, "action" => "tikv_stop_start", "phase" => "chaos_start");
        let Some(token) = (ctx.start_tikv_chaos)(remaining) else {
            info!("cdc chaos action skipped"; "wave" => wave, "action" => "tikv_stop_start");
            return;
        };
        let restore_deadline = Instant::now() + remaining;
        self.active.push(ActiveChaos::TikvNodeStopped {
            token,
            started_at: Instant::now(),
            restore_deadline,
        });
    }

    fn start_changefeed_two_phase(
        &mut self,
        wave: usize,
        ctx: &mut CdcChaosContext<'_>,
        remaining: Duration,
    ) {
        if ctx.changefeeds.is_empty() || self.active.len() >= self.config.max_active_chaos_per_wave
        {
            return;
        }
        info!("cdc chaos phase start"; "wave" => wave, "action" => "changefeed_pause_resume", "phase" => "chaos_start", "changefeed_count" => ctx.changefeeds.len());
        for changefeed in ctx.changefeeds {
            let cli = self.cdc_cli(changefeed.keyspace_name.clone());
            ctx.runtime.block_on(async {
                cli.pause_changefeed(&changefeed.changefeed_id).await;
                cli.wait_changefeed_stopped(&changefeed.changefeed_id).await;
            });
        }
        self.active.push(ActiveChaos::ChangefeedsPaused {
            changefeeds: ctx.changefeeds.to_vec(),
            started_at: Instant::now(),
            restore_deadline: Instant::now() + remaining,
        });
    }

    fn restore_active(
        &mut self,
        wave: usize,
        ctx: &mut CdcChaosContext<'_>,
        sync_guard: &mut SyncDiffBoundary,
    ) {
        let active = std::mem::take(&mut self.active);
        for entry in active {
            match entry {
                ActiveChaos::TikvNodeStopped {
                    token,
                    started_at,
                    restore_deadline,
                } => {
                    info!("cdc chaos phase start"; "wave" => wave, "action" => "tikv_stop_start", "phase" => "restore", "target" => token.node_id, "active_for" => ?started_at.elapsed(), "restore_deadline" => ?restore_deadline);
                    (ctx.restore_tikv_chaos)(token);
                    let resume_ts = ctx.client.get_ts().into_inner();
                    sync_guard.record_boundary(resume_ts);
                    self.stats.tikv_restart_count += 1;
                    self.stats.tikv_two_phase_count += 1;
                    info!("cdc chaos phase finished"; "wave" => wave, "action" => "tikv_stop_start", "phase" => "restore", "target" => token.node_id, "counter" => self.stats.tikv_two_phase_count);
                }
                ActiveChaos::ChangefeedsPaused {
                    changefeeds,
                    started_at,
                    restore_deadline,
                } => {
                    let resume_ts = ctx.client.get_ts().into_inner();
                    sync_guard.record_boundary(resume_ts);
                    info!("cdc chaos phase start"; "wave" => wave, "action" => "changefeed_pause_resume", "phase" => "restore", "resume_ts" => resume_ts, "active_for" => ?started_at.elapsed(), "restore_deadline" => ?restore_deadline);
                    for changefeed in &changefeeds {
                        let cli = self.cdc_cli(changefeed.keyspace_name.clone());
                        ctx.runtime.block_on(async {
                            cli.resume_changefeed(&changefeed.changefeed_id).await;
                            cli.wait_changefeed_normal_pending_or_warning(
                                &changefeed.changefeed_id,
                            )
                            .await;
                            cli.wait_changefeed_normal(&changefeed.changefeed_id).await;
                        });
                    }
                    self.stats.changefeed_pause_resume_count += 1;
                    self.stats.changefeed_two_phase_count += 1;
                    info!("cdc chaos phase finished"; "wave" => wave, "action" => "changefeed_pause_resume", "phase" => "restore", "counter" => self.stats.changefeed_two_phase_count);
                }
            }
        }
    }

    fn scale_out_cdc(&mut self, wave: usize, runtime: &Runtime) {
        if self.instances.len() >= self.config.max_cdc_servers {
            return;
        }
        let id = self.next_instance_id;
        self.next_instance_id += 1;
        info!("cdc chaos action start"; "wave" => wave, "action" => "cdc_scale_out", "count" => self.instances.len());
        let instance = CdcInstance::start(
            id,
            &self.artifact_dir,
            &self.cdc_bin,
            &self.pd_endpoints,
            &self.log_level,
            &self.cdc_config,
        );
        runtime.block_on(instance.server.wait_healthy());
        self.instances.push(instance);
        runtime.block_on(
            self.active_server()
                .wait_capture_count(self.instances.len(), self.config.capture_count_timeout),
        );
        self.stats.cdc_scale_out_count += 1;
        info!("cdc chaos action finished"; "wave" => wave, "action" => "cdc_scale_out", "counter" => self.stats.cdc_scale_out_count);
    }

    fn scale_in_cdc(&mut self, wave: usize, runtime: &Runtime) {
        if self.instances.len() <= self.config.min_cdc_servers {
            return;
        }
        let mut rng = rand::thread_rng();
        let index = rng.gen_range(0..self.instances.len());
        info!("cdc chaos action start"; "wave" => wave, "action" => "cdc_scale_in", "target" => self.instances[index].id, "count" => self.instances.len());
        let removed = self.instances.swap_remove(index);
        if self.active_api_index == index || self.active_api_index >= self.instances.len() {
            self.active_api_index = 0;
        }
        removed.server.stop();
        runtime.block_on(
            self.active_server()
                .wait_capture_count(self.instances.len(), self.config.capture_count_timeout),
        );
        self.stats.cdc_scale_in_count += 1;
        info!("cdc chaos action finished"; "wave" => wave, "action" => "cdc_scale_in", "counter" => self.stats.cdc_scale_in_count);
    }

    fn restart_cdc(
        &mut self,
        wave: usize,
        ctx: &CdcChaosContext<'_>,
        sync_guard: &mut SyncDiffBoundary,
        brute: bool,
    ) {
        let mut rng = rand::thread_rng();
        let index = rng.gen_range(0..self.instances.len());
        let action = if brute {
            "cdc_brute_restart"
        } else {
            "cdc_graceful_restart"
        };
        info!("cdc chaos action start"; "wave" => wave, "action" => action, "target" => self.instances[index].id);
        let mut boundary_ts = None;
        let server = &self.instances[index].server;
        let on_stopped = || {
            let resume_ts = ctx.client.get_ts().into_inner();
            boundary_ts = Some(resume_ts);
            if !sync_guard.is_suppressed() {
                skip_all(ctx.runtime, ctx.sync_differs, resume_ts);
            }
        };
        if brute {
            server.restart_brutally_with_boundary(on_stopped);
        } else {
            server.restart_gracefully_with_boundary(on_stopped);
        }
        if let Some(ts) = boundary_ts {
            sync_guard.record_boundary(ts);
        }
        ctx.runtime.block_on(server.wait_healthy());
        self.wait_changefeeds_normal(ctx);
        if brute {
            self.stats.cdc_brute_restart_count += 1;
            info!("cdc chaos action finished"; "wave" => wave, "action" => action, "counter" => self.stats.cdc_brute_restart_count);
        } else {
            self.stats.cdc_graceful_restart_count += 1;
            info!("cdc chaos action finished"; "wave" => wave, "action" => action, "counter" => self.stats.cdc_graceful_restart_count);
        }
    }

    fn restart_downstream(
        &mut self,
        wave: usize,
        ctx: &CdcChaosContext<'_>,
        sync_guard: &mut SyncDiffBoundary,
    ) {
        info!("cdc chaos action start"; "wave" => wave, "action" => "downstream_tidb_restart");
        let mut boundary_ts = None;
        self.downstream.restart(ctx.runtime, || {
            let resume_ts = ctx.client.get_ts().into_inner();
            boundary_ts = Some(resume_ts);
            if !sync_guard.is_suppressed() {
                skip_all(ctx.runtime, ctx.sync_differs, resume_ts);
            }
        });
        if let Some(ts) = boundary_ts {
            sync_guard.record_boundary(ts);
        }
        self.wait_changefeeds_normal(ctx);
        self.stats.downstream_tidb_restart_count += 1;
        info!("cdc chaos action finished"; "wave" => wave, "action" => "downstream_tidb_restart", "counter" => self.stats.downstream_tidb_restart_count);
    }

    fn wait_changefeeds_normal(&self, ctx: &CdcChaosContext<'_>) {
        for changefeed in ctx.changefeeds {
            let cli = self.cdc_cli(changefeed.keyspace_name.clone());
            ctx.runtime
                .block_on(cli.wait_changefeed_normal(&changefeed.changefeed_id));
        }
    }

    fn select_actions(&self) -> Vec<CdcChaosAction> {
        let mut eligible = self.eligible_actions();
        if eligible.is_empty() {
            return eligible;
        }
        let max = cmp::min(self.config.max_actions_per_wave, eligible.len());
        let count = rand::thread_rng().gen_range(1..=max);
        eligible.shuffle(&mut rand::thread_rng());
        eligible.truncate(count);
        if eligible
            .iter()
            .filter(|action| action.is_two_phase())
            .count()
            > self.config.max_active_chaos_per_wave
        {
            let mut active_seen = 0;
            eligible.retain(|action| {
                if !action.is_two_phase() {
                    return true;
                }
                active_seen += 1;
                active_seen <= self.config.max_active_chaos_per_wave
            });
        }
        eligible
    }

    fn eligible_actions(&self) -> Vec<CdcChaosAction> {
        let mut actions = vec![
            CdcChaosAction::TikvStopStart,
            CdcChaosAction::CdcGracefulRestart,
            CdcChaosAction::CdcBruteRestart,
            CdcChaosAction::DownstreamTidbRestart,
            CdcChaosAction::ChangefeedPauseResume,
        ];
        if self.instances.len() < self.config.max_cdc_servers {
            actions.push(CdcChaosAction::CdcScaleOut);
        }
        if self.instances.len() > self.config.min_cdc_servers {
            actions.push(CdcChaosAction::CdcScaleIn);
        }
        actions
    }

    fn active_server(&self) -> &CdcServer {
        &self.instances[self.active_api_index].server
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

#[derive(Debug)]
enum ActiveChaos {
    TikvNodeStopped {
        token: ActiveTikvChaos,
        started_at: Instant,
        restore_deadline: Instant,
    },
    ChangefeedsPaused {
        changefeeds: Vec<CdcChangefeedRef>,
        started_at: Instant,
        restore_deadline: Instant,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CdcChaosAction {
    TikvStopStart,
    CdcScaleOut,
    CdcScaleIn,
    CdcGracefulRestart,
    CdcBruteRestart,
    DownstreamTidbRestart,
    ChangefeedPauseResume,
}

impl CdcChaosAction {
    fn is_two_phase(self) -> bool {
        matches!(self, Self::TikvStopStart | Self::ChangefeedPauseResume)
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
