// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use async_trait::async_trait;
use pd_client::PdClient;
use security::SecurityConfig;

use crate::{
    KeyspaceService, KeyspaceStates, ReplicationWorkerConfig, Result, bootstrap,
    util::new_keyspace_pd_client,
};

pub(crate) struct KeyspaceProvisionedService {
    keyspace_id: u32,
    conf: ReplicationWorkerConfig,
    sec_conf: SecurityConfig,
    pub(crate) states: KeyspaceStates,
    pd_client: Option<Arc<dyn PdClient>>,
}

impl KeyspaceProvisionedService {
    pub(crate) fn new(
        keyspace_id: u32,
        conf: &ReplicationWorkerConfig,
        sec_conf: &SecurityConfig,
        states: KeyspaceStates,
    ) -> Self {
        Self {
            keyspace_id,
            conf: conf.clone(),
            sec_conf: sec_conf.clone(),
            states,
            pd_client: None,
        }
    }
}

#[async_trait]
impl KeyspaceService for KeyspaceProvisionedService {
    fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    async fn start(&mut self) -> Result<()> {
        let pd_url = self.states.pd_url.clone();
        let pd_client = new_keyspace_pd_client(pd_url, &self.sec_conf).await;
        bootstrap(
            pd_client.clone(),
            self.conf.merged_engine.merged_store_id,
            self.conf.advertise_addr.clone(),
        )
        .await?;
        self.pd_client = Some(pd_client);
        Ok(())
    }

    async fn destroy(&mut self) -> Result<()> {
        Ok(())
    }

    fn get_states(&self) -> &KeyspaceStates {
        &self.states
    }

    fn get_states_mut(&mut self) -> &mut KeyspaceStates {
        &mut self.states
    }

    fn get_pd_client(&self) -> Arc<dyn PdClient> {
        self.pd_client.as_ref().unwrap().clone()
    }
}

#[cfg(feature = "testexport")]
pub mod local_provider {
    use std::{
        fmt, fs, io,
        os::unix::process::{CommandExt, ExitStatusExt},
        path::PathBuf,
        process::{Child, Command, ExitStatus},
        sync::{
            Arc,
            atomic::{AtomicU32, Ordering},
            mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
        },
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    };

    use futures::executor::block_on;
    use nix::{
        errno::Errno,
        libc::{self, pid_t},
        sys::signal::{Signal, kill},
        unistd::Pid,
    };
    use pd_client::pd_control::PdControl;
    use security::{RestfulClient, SecurityConfig, SecurityManager};
    use serde_derive::{Deserialize, Serialize};
    use tikv_util::{
        box_err, info, retry::try_wait_result_async, sys::thread::StdThreadBuildWrapper,
    };

    use crate::Result;

    const POLL_INTERVAL: Duration = Duration::from_millis(100);
    const STOP_POLL_INTERVAL: Duration = Duration::from_millis(50);
    const STOP_TIMEOUT: Duration = Duration::from_secs(10);
    const FORCE_KILL_REAP_TIMEOUT: Duration = Duration::from_secs(1);

    type SupervisorResult<T> = std::result::Result<T, ProcessFailure>;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum ProcessKind {
        Pd,
        Cdc,
        Tidb,
    }

    impl ProcessKind {
        fn process_name(self) -> &'static str {
            match self {
                Self::Pd => "rep-pd",
                Self::Cdc => "rep-cdc",
                Self::Tidb => "rep-tidb",
            }
        }

        fn thread_name(self) -> &'static str {
            match self {
                Self::Pd => "rep-proc-pd",
                Self::Cdc => "rep-proc-cdc",
                Self::Tidb => "rep-proc-tidb",
            }
        }
    }

    impl fmt::Display for ProcessKind {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.process_name())
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum StopReason {
        Destroy,
        Restart,
    }

    impl fmt::Display for StopReason {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(match self {
                Self::Destroy => "destroy",
                Self::Restart => "restart",
            })
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum ChildState {
        Running,
        Stopping { reason: StopReason },
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum ObservedExit {
        Code(i32),
        Signal(i32),
        Unknown,
    }

    impl fmt::Display for ObservedExit {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::Code(code) => write!(f, "code {code}"),
                Self::Signal(signal) => write!(f, "signal {signal}"),
                Self::Unknown => f.write_str("unknown status"),
            }
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    enum ProcessFailureKind {
        UnexpectedExit {
            status: ObservedExit,
        },
        BadStopExit {
            reason: StopReason,
            status: ObservedExit,
        },
        StopTimeout {
            reason: StopReason,
            timeout: Duration,
        },
        SpawnFailed {
            error: String,
            command: String,
        },
        SignalFailed {
            reason: StopReason,
            signal: &'static str,
            error: String,
        },
        WaitFailed {
            op: &'static str,
            error: String,
        },
        ChannelClosed {
            op: &'static str,
        },
        JoinFailed {
            op: &'static str,
        },
    }

    impl fmt::Display for ProcessFailureKind {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::UnexpectedExit { status } => write!(f, "unexpected exit with {status}"),
                Self::BadStopExit { reason, status } => {
                    write!(f, "{reason} exited with {status}")
                }
                Self::StopTimeout { reason, timeout } => {
                    write!(f, "{reason} timed out after {timeout:?}; forced SIGKILL")
                }
                Self::SpawnFailed { error, command } => {
                    write!(f, "failed to spawn {command}: {error}")
                }
                Self::SignalFailed {
                    reason,
                    signal,
                    error,
                } => write!(f, "failed to send {signal} during {reason}: {error}"),
                Self::WaitFailed { op, error } => write!(f, "{op} failed: {error}"),
                Self::ChannelClosed { op } => write!(f, "channel closed while {op}"),
                Self::JoinFailed { op } => write!(f, "watcher join failed while {op}"),
            }
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct ProcessFailure {
        kind: ProcessKind,
        pid: Option<u32>,
        log_file: PathBuf,
        failure: ProcessFailureKind,
    }

    impl fmt::Display for ProcessFailure {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            writeln!(f, "local provider process failure:")?;
            writeln!(f, "- process: {}", self.kind)?;
            match self.pid {
                Some(pid) => writeln!(f, "- pid: {pid}")?,
                None => writeln!(f, "- pid: <unknown>")?,
            }
            writeln!(f, "- failure: {}", self.failure)?;
            write!(f, "- log_file: {}", self.log_file.display())
        }
    }

    #[derive(Clone, Debug)]
    struct ProcessSpawnSpec {
        kind: ProcessKind,
        program: String,
        args: Vec<String>,
        log_file: PathBuf,
    }

    impl ProcessSpawnSpec {
        fn new(kind: ProcessKind, program: String, args: Vec<String>, log_file: PathBuf) -> Self {
            Self {
                kind,
                program,
                args,
                log_file,
            }
        }

        fn command_text(&self) -> String {
            let mut command = String::new();
            append_debug_arg(&mut command, &self.program);
            for arg in &self.args {
                append_debug_arg(&mut command, arg);
            }
            command
        }

        fn build_command(&self) -> Command {
            let mut cmd = Command::new(&self.program);
            cmd.args(&self.args);
            with_parent_death_signal(&mut cmd);
            cmd
        }
    }

    enum SupervisorCmd {
        Stop {
            reason: StopReason,
            reply: SyncSender<SupervisorResult<()>>,
        },
        Restart {
            reply: SyncSender<SupervisorResult<()>>,
        },
    }

    struct ChildSupervisorHandle {
        kind: ProcessKind,
        tx: mpsc::Sender<SupervisorCmd>,
        join: JoinHandle<()>,
        log_file: PathBuf,
        pid: Arc<AtomicU32>,
    }

    impl ChildSupervisorHandle {
        fn request_stop(&self, reason: StopReason) -> SupervisorResult<()> {
            let (reply_tx, reply_rx) = mpsc::sync_channel(0);
            self.tx
                .send(SupervisorCmd::Stop {
                    reason,
                    reply: reply_tx,
                })
                .map_err(|_| self.channel_closed("sending stop command"))?;
            reply_rx
                .recv()
                .map_err(|_| self.channel_closed("waiting for stop reply"))?
        }

        fn request_restart(&self) -> SupervisorResult<()> {
            let (reply_tx, reply_rx) = mpsc::sync_channel(0);
            self.tx
                .send(SupervisorCmd::Restart { reply: reply_tx })
                .map_err(|_| self.channel_closed("sending restart command"))?;
            reply_rx
                .recv()
                .map_err(|_| self.channel_closed("waiting for restart reply"))?
        }

        fn join(self) -> SupervisorResult<()> {
            let ChildSupervisorHandle {
                kind,
                join,
                log_file,
                pid,
                ..
            } = self;
            join.join().map_err(|_| ProcessFailure {
                kind,
                pid: pid_value(&pid),
                log_file,
                failure: ProcessFailureKind::JoinFailed {
                    op: "joining watcher thread",
                },
            })
        }

        fn channel_closed(&self, op: &'static str) -> ProcessFailure {
            ProcessFailure {
                kind: self.kind,
                pid: pid_value(&self.pid),
                log_file: self.log_file.clone(),
                failure: ProcessFailureKind::ChannelClosed { op },
            }
        }
    }

    struct ChildSupervisor {
        kind: ProcessKind,
        child: Child,
        state: ChildState,
        spawn_spec: ProcessSpawnSpec,
        poll_interval: Duration,
        stop_poll_interval: Duration,
        stop_timeout: Duration,
        force_kill_reap_timeout: Duration,
        pid: Arc<AtomicU32>,
    }

    impl ChildSupervisor {
        fn new(spawn_spec: ProcessSpawnSpec, child: Child, pid: Arc<AtomicU32>) -> Self {
            pid.store(child.id(), Ordering::Relaxed);
            Self {
                kind: spawn_spec.kind,
                child,
                state: ChildState::Running,
                spawn_spec,
                poll_interval: POLL_INTERVAL,
                stop_poll_interval: STOP_POLL_INTERVAL,
                stop_timeout: STOP_TIMEOUT,
                force_kill_reap_timeout: FORCE_KILL_REAP_TIMEOUT,
                pid,
            }
        }

        fn spawn(
            spawn_spec: ProcessSpawnSpec,
            pid: Arc<AtomicU32>,
        ) -> SupervisorResult<ChildSupervisor> {
            let child = spawn_child(&spawn_spec)?;
            Ok(Self::new(spawn_spec, child, pid))
        }

        fn run_loop(&mut self, rx: Receiver<SupervisorCmd>) -> SupervisorResult<()> {
            loop {
                match rx.recv_timeout(self.poll_interval) {
                    Ok(SupervisorCmd::Stop { reason, reply }) => {
                        let res = self.stop_child(reason);
                        let send_res = self.send_reply(reply, res.clone(), "sending stop reply");
                        match (res, send_res) {
                            (Ok(()), Ok(())) => return Ok(()),
                            (Err(err), _) => return Err(err),
                            (Ok(()), Err(err)) => return Err(err),
                        }
                    }
                    Ok(SupervisorCmd::Restart { reply }) => {
                        let res = self.restart_child();
                        let send_res = self.send_reply(reply, res.clone(), "sending restart reply");
                        match (res, send_res) {
                            (Ok(()), Ok(())) => {}
                            (Err(err), _) => return Err(err),
                            (Ok(()), Err(err)) => return Err(err),
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => self.poll_child()?,
                    Err(RecvTimeoutError::Disconnected) => {
                        return Err(self.failure(ProcessFailureKind::ChannelClosed {
                            op: "receiving supervisor commands",
                        }));
                    }
                }
            }
        }

        fn poll_child(&mut self) -> SupervisorResult<()> {
            let Some(status) = self
                .child
                .try_wait()
                .map_err(|err| self.wait_failed("try_wait", err))?
            else {
                return Ok(());
            };

            match self.state {
                ChildState::Running => Err(self.failure(ProcessFailureKind::UnexpectedExit {
                    status: observe_exit(status),
                })),
                ChildState::Stopping { reason } => self.validate_stop_exit(reason, status),
            }
        }

        fn stop_child(&mut self, reason: StopReason) -> SupervisorResult<()> {
            // Snapshot liveness before SIGTERM so an already-dead child is still
            // reported as an unexpected exit. A narrow kernel race remains
            // between this check and kill(2).
            if let Some(status) = self
                .child
                .try_wait()
                .map_err(|err| self.wait_failed("try_wait before stop", err))?
            {
                return Err(self.failure(ProcessFailureKind::UnexpectedExit {
                    status: observe_exit(status),
                }));
            }

            if let Err(err) = send_signal_to_child(&self.child, Signal::SIGTERM) {
                if err == Errno::ESRCH {
                    let status = self
                        .child
                        .wait()
                        .map_err(|wait_err| self.wait_failed("wait after ESRCH", wait_err))?;
                    return Err(self.failure(ProcessFailureKind::UnexpectedExit {
                        status: observe_exit(status),
                    }));
                }
                return Err(self.failure(ProcessFailureKind::SignalFailed {
                    reason,
                    signal: "SIGTERM",
                    error: err.to_string(),
                }));
            }

            self.state = ChildState::Stopping { reason };
            let deadline = Instant::now() + self.stop_timeout;
            loop {
                match self
                    .child
                    .try_wait()
                    .map_err(|err| self.wait_failed("try_wait during stop", err))?
                {
                    Some(status) => return self.validate_stop_exit(reason, status),
                    None if Instant::now() >= deadline => {
                        self.force_kill_and_reap_best_effort();
                        return Err(self.failure(ProcessFailureKind::StopTimeout {
                            reason,
                            timeout: self.stop_timeout,
                        }));
                    }
                    None => thread::sleep(self.stop_poll_interval),
                }
            }
        }

        fn restart_child(&mut self) -> SupervisorResult<()> {
            debug_assert_eq!(self.kind, ProcessKind::Pd);
            self.stop_child(StopReason::Restart)?;
            let child = spawn_child(&self.spawn_spec)?;
            self.pid.store(child.id(), Ordering::Relaxed);
            self.child = child;
            self.state = ChildState::Running;
            Ok(())
        }

        fn validate_stop_exit(
            &self,
            reason: StopReason,
            status: ExitStatus,
        ) -> SupervisorResult<()> {
            if status.success() {
                Ok(())
            } else {
                Err(self.failure(ProcessFailureKind::BadStopExit {
                    reason,
                    status: observe_exit(status),
                }))
            }
        }

        fn force_kill_and_reap_best_effort(&mut self) {
            let _ = send_signal_to_child(&self.child, Signal::SIGKILL);

            // Keep the timeout path bounded as well. A later parent exit will
            // still let init reap the child if the kernel never reports it.
            let deadline = Instant::now() + self.force_kill_reap_timeout;
            while Instant::now() < deadline {
                match self.child.try_wait() {
                    Ok(Some(_)) | Err(_) => break,
                    Ok(None) => thread::sleep(self.stop_poll_interval),
                }
            }
        }

        fn failure(&self, failure: ProcessFailureKind) -> ProcessFailure {
            ProcessFailure {
                kind: self.kind,
                pid: Some(self.child.id()),
                log_file: self.spawn_spec.log_file.clone(),
                failure,
            }
        }

        fn wait_failed(&self, op: &'static str, err: io::Error) -> ProcessFailure {
            self.failure(ProcessFailureKind::WaitFailed {
                op,
                error: err.to_string(),
            })
        }

        fn send_reply(
            &self,
            reply: SyncSender<SupervisorResult<()>>,
            res: SupervisorResult<()>,
            op: &'static str,
        ) -> SupervisorResult<()> {
            reply
                .send(res)
                .map_err(|_| self.failure(ProcessFailureKind::ChannelClosed { op }))
        }
    }

    /// Test-only process helper used by random replication tests in provisioned
    /// mode.
    pub struct LocalProvider {
        pub keyspace_id: u32,
        pub data_dir: PathBuf,
        pd_bin_path: String,
        cdc_bin_path: String,
        tidb_bin_path: String,
        base_port: u16,
        log_level: String, // E.g., "info", "debug".
        cdc_newarch: bool,

        pd: Option<ChildSupervisorHandle>,
        cdc: Option<ChildSupervisorHandle>,
        tidb: Option<ChildSupervisorHandle>,

        security_mgr: Arc<SecurityManager>,
    }

    impl LocalProvider {
        /// Creates a new local provider using the binary paths from the
        /// environment.
        pub fn new(
            keyspace_id: u32,
            data_dir: PathBuf,
            base_port: u16,
            log_level: String,
            cdc_newarch: bool,
        ) -> Self {
            let security_mgr = SecurityManager::new(&SecurityConfig::default()).unwrap();
            Self {
                keyspace_id,
                data_dir,
                pd_bin_path: std::env::var("REP_PD_BIN").unwrap(),
                cdc_bin_path: std::env::var("CDC_BIN").unwrap(),
                tidb_bin_path: std::env::var("TIDB_BIN").unwrap_or_default(),
                base_port,
                log_level,
                cdc_newarch,
                pd: None,
                cdc: None,
                tidb: None,
                security_mgr: Arc::new(security_mgr),
            }
        }

        /// Starts the local PD, TiCDC, and TiDB helper processes and waits for
        /// PD/TiDB health.
        pub fn start(&mut self, timeout: Duration) {
            assert!(
                self.pd.is_none() && self.cdc.is_none() && self.tidb.is_none(),
                "LocalProvider::start called twice",
            );

            self.pd = Some(unwrap_or_panic(self.spawn_pd_supervisor()));
            self.cdc = Some(unwrap_or_panic(self.spawn_cdc_supervisor()));
            self.tidb = Some(unwrap_or_panic(self.spawn_tidb_supervisor()));

            let wait_healthy = async {
                let (pd_res, tidb_res) = tokio::join!(
                    self.wait_pd_healthy(timeout),
                    self.wait_tidb_healthy(timeout)
                );
                pd_res.expect("Wait for PD health timeout");
                tidb_res.expect("Wait for TiDB health timeout");
            };
            block_on(wait_healthy);
        }

        fn pd_spawn_spec(&self) -> ProcessSpawnSpec {
            let name = format!("rep-pd-{}", self.keyspace_id);
            let data_dir = self.data_dir.join(&name);
            fs::create_dir_all(&data_dir).unwrap();
            let log_file = self.data_dir.join(format!("{}.log", name));
            let initial_cluster = format!("pd={}", self.local_pd_peer_url());
            let config_file = self.data_dir.join(format!("{}.toml", name));
            let pd_config = "[replication]\nmax-replicas = 1\n";
            fs::write(&config_file, pd_config).unwrap();
            ProcessSpawnSpec::new(
                ProcessKind::Pd,
                self.pd_bin_path.clone(),
                vec![
                    "--name=pd".to_string(),
                    format!("--data-dir={}", data_dir.display()),
                    format!("--log-file={}", log_file.display()),
                    format!("--log-level={}", self.log_level),
                    format!("--client-urls={}", self.pd_client_url()),
                    format!("--peer-urls={}", self.local_pd_peer_url()),
                    format!("--initial-cluster={initial_cluster}"),
                    format!("--config={}", config_file.display()),
                ],
                log_file,
            )
        }

        fn cdc_spawn_spec(&self) -> ProcessSpawnSpec {
            let keyspace_id = self.keyspace_id;
            let data_dir = self.data_dir.join(format!("cdc-{keyspace_id}"));
            fs::create_dir_all(&data_dir).unwrap();
            let log_file = self.data_dir.join(format!("cdc-{keyspace_id}.log"));
            let mut args = vec![
                "server".to_string(),
                format!("--addr={}", self.cdc_server_addr()),
                format!("--log-file={}", log_file.display()),
                format!("--log-level={}", self.log_level),
                format!("--data-dir={}", data_dir.display()),
                format!("--pd={}", self.pd_client_url()),
            ];
            if self.cdc_newarch {
                args.push("--newarch".to_string());
            }
            ProcessSpawnSpec::new(ProcessKind::Cdc, self.cdc_bin_path.clone(), args, log_file)
        }

        fn tidb_spawn_spec(&self) -> ProcessSpawnSpec {
            let keyspace_id = self.keyspace_id;
            let data_dir = self.data_dir.join(format!("tidb-{keyspace_id}"));
            fs::create_dir_all(&data_dir).unwrap();
            let log_file = self.data_dir.join(format!("rep-tidb-{keyspace_id}.log"));
            let slow_log_file = self
                .data_dir
                .join(format!("rep-tidb-slow-{keyspace_id}.log"));
            let config_file = self.data_dir.join(format!("rep-tidb-{keyspace_id}.toml"));
            let config = LocalTidbConfig::default();
            fs::write(&config_file, toml::to_string(&config).unwrap()).unwrap();
            ProcessSpawnSpec::new(
                ProcessKind::Tidb,
                self.tidb_bin_path.clone(),
                vec![
                    format!("--P={}", self.local_tidb_port()),
                    format!("--log-file={}", log_file.display()),
                    format!("--log-slow-query={}", slow_log_file.display()),
                    "--store=unistore".to_string(),
                    format!("--path={}", data_dir.display()),
                    format!("--status={}", self.local_tidb_status_port()),
                    format!("--config={}", config_file.display()),
                ],
                log_file,
            )
        }

        fn spawn_pd_supervisor(&self) -> SupervisorResult<ChildSupervisorHandle> {
            spawn_supervisor(self.pd_spawn_spec())
        }

        fn spawn_cdc_supervisor(&self) -> SupervisorResult<ChildSupervisorHandle> {
            spawn_supervisor(self.cdc_spawn_spec())
        }

        fn spawn_tidb_supervisor(&self) -> SupervisorResult<ChildSupervisorHandle> {
            spawn_supervisor(self.tidb_spawn_spec())
        }

        /// Returns the replication PD client URL.
        pub fn pd_client_url(&self) -> String {
            Self::local_proc_url(self.local_pd_client_port())
        }

        /// Returns the TiCDC listen address.
        pub fn cdc_server_addr(&self) -> String {
            Self::local_proc_addr(self.local_cdc_server_port())
        }

        fn local_pd_peer_url(&self) -> String {
            Self::local_proc_url(self.local_pd_peer_port())
        }

        fn local_cdc_server_port(&self) -> u16 {
            self.base_port + 2000 + self.keyspace_id as u16
        }

        fn local_pd_peer_port(&self) -> u16 {
            self.base_port + 1000 + self.keyspace_id as u16
        }

        fn local_pd_client_port(&self) -> u16 {
            self.base_port + self.keyspace_id as u16
        }

        fn local_proc_addr(port: u16) -> String {
            format!("127.0.0.1:{}", port)
        }

        fn local_proc_url(port: u16) -> String {
            format!("http://{}", Self::local_proc_addr(port))
        }

        fn local_tidb_port(&self) -> u16 {
            self.base_port + 3000 + self.keyspace_id as u16
        }

        fn local_tidb_status_port(&self) -> u16 {
            self.base_port + 4000 + self.keyspace_id as u16
        }

        /// Returns a PD control client for the local replication PD.
        ///
        /// Panics if the provider has not been started yet.
        pub fn get_pd_control(&self) -> PdControl {
            let endpoints = vec![self.pd_client_url()];
            let cfg = pd_client::Config::new(endpoints);
            let mgr = self.security_mgr.clone();
            PdControl::new(cfg, mgr).unwrap()
        }

        /// Stops all helper processes in `cdc -> pd -> tidb` order.
        ///
        /// Any stop-time failure is treated as fatal and panics immediately so
        /// the panic hook can terminate the whole test process.
        pub fn destroy(&mut self) -> Result<()> {
            info!("destroy local provider");
            if let Some(cdc) = self.cdc.take() {
                stop_and_join_supervisor(cdc, StopReason::Destroy);
            }
            if let Some(pd) = self.pd.take() {
                stop_and_join_supervisor(pd, StopReason::Destroy);
            }
            if let Some(tidb) = self.tidb.take() {
                stop_and_join_supervisor(tidb, StopReason::Destroy);
            }
            Ok(())
        }

        /// Restarts only the local replication PD process.
        ///
        /// Any restart-time failure is treated as fatal and panics immediately.
        pub fn restart_local_pd(&mut self) -> Result<()> {
            let pd = self
                .pd
                .as_ref()
                .unwrap_or_else(|| panic!("rep-pd is not started"));
            unwrap_or_panic(pd.request_restart());
            std::thread::sleep(Duration::from_secs(1));
            Ok(())
        }

        /// Waits until the local replication PD health endpoint reports
        /// healthy.
        pub async fn wait_pd_healthy(&self, timeout: Duration) -> Result<()> {
            let pd_ctl = Arc::new(self.get_pd_control());
            try_wait_result_async(
                || {
                    let pd_ctl = pd_ctl.clone();
                    Box::pin(async move {
                        match pd_ctl.health().await {
                            Ok(health) if health => Ok(()),
                            Ok(_) => Err("PD unhealthy".to_string()),
                            Err(e) => {
                                let err = Err(format!("check PD healthy failed: {:?}", e));
                                info!("{:?}", err);
                                err
                            }
                        }
                    })
                },
                timeout,
                || Duration::from_millis(200),
            )
            .await
            .map_err(|s| box_err!("{}", s))
        }

        /// Waits until the local TiDB health endpoint reports healthy.
        pub async fn wait_tidb_healthy(&self, timeout: Duration) -> Result<()> {
            let status_url = Self::local_proc_url(self.local_tidb_status_port());
            let tidb_ctl = Arc::new(
                RestfulClient::new("tidb-ctl", vec![status_url], self.security_mgr.clone())
                    .unwrap(),
            );
            try_wait_result_async(
                || {
                    let tidb_ctl = tidb_ctl.clone();
                    Box::pin(async move {
                        match tidb_ctl.get::<TidbHealth>("health").await {
                            Ok(health) if health.status == "up" => Ok(()),
                            Ok(_) => Err("TiDB is not healthy".into()),
                            Err(e) => Err(format!("failed to get TiDB health: {:?}", e)),
                        }
                    })
                },
                timeout,
                || Duration::from_millis(200),
            )
            .await
            .map_err(|s| box_err!("{}", s))
        }
    }

    // Ref: https://github.com/tidbcloud/tidb-cse/blob/release-7.1-keyspace/server/health_handler.go
    // {"status":"up","token":"keyspace_a"}
    #[derive(Default, Deserialize, Debug)]
    #[serde(default)]
    struct TidbHealth {
        status: String, // "up" or "down"
        token: String,  // keyspace name
    }

    #[derive(Default, Serialize)]
    #[serde(rename_all = "kebab-case")]
    struct LocalTidbConfig {
        split_table: bool, // Set to false.
        security: TidbConfigSecurity,
    }

    #[derive(Default, Serialize)]
    #[serde(rename_all = "kebab-case")]
    struct TidbConfigSecurity {
        enable_sem: bool, // Disable "sem" to update `mysql.tidb`.
    }

    fn observe_exit(status: ExitStatus) -> ObservedExit {
        if let Some(code) = status.code() {
            ObservedExit::Code(code)
        } else if let Some(signal) = status.signal() {
            ObservedExit::Signal(signal)
        } else {
            ObservedExit::Unknown
        }
    }

    fn format_failure(failure: &ProcessFailure) -> String {
        failure.to_string()
    }

    fn panic_process_failure(failure: ProcessFailure) -> ! {
        panic!("{}", format_failure(&failure));
    }

    fn unwrap_or_panic<T>(res: SupervisorResult<T>) -> T {
        match res {
            Ok(value) => value,
            Err(failure) => panic_process_failure(failure),
        }
    }

    fn append_debug_arg(command: &mut String, arg: &str) {
        if !command.is_empty() {
            command.push(' ');
        }
        command.push_str(&format!("{arg:?}"));
    }

    fn pid_value(pid: &Arc<AtomicU32>) -> Option<u32> {
        let pid = pid.load(Ordering::Relaxed);
        (pid != 0).then_some(pid)
    }

    fn with_parent_death_signal(cmd: &mut Command) {
        let parent_pid = unsafe { libc::getpid() };
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::getppid() != parent_pid {
                    return Err(io::Error::from_raw_os_error(libc::ESRCH));
                }
                Ok(())
            });
        }
    }

    fn spawn_child(spawn_spec: &ProcessSpawnSpec) -> SupervisorResult<Child> {
        let cmd_text = spawn_spec.command_text();
        let mut cmd = spawn_spec.build_command();
        info!("start local provider child"; "process" => spawn_spec.kind.process_name(), "cmd" => &cmd_text);
        cmd.spawn().map_err(|err| ProcessFailure {
            kind: spawn_spec.kind,
            pid: None,
            log_file: spawn_spec.log_file.clone(),
            failure: ProcessFailureKind::SpawnFailed {
                error: err.to_string(),
                command: cmd_text,
            },
        })
    }

    fn spawn_supervisor(spawn_spec: ProcessSpawnSpec) -> SupervisorResult<ChildSupervisorHandle> {
        let kind = spawn_spec.kind;
        let log_file = spawn_spec.log_file.clone();
        let pid = Arc::new(AtomicU32::new(0));
        let pid_for_thread = pid.clone();
        let (tx, rx) = mpsc::channel();
        let (ready_tx, ready_rx) = mpsc::sync_channel(0);
        let thread_name = kind.thread_name().to_string();

        let join = thread::Builder::new()
            .name(thread_name.clone())
            .spawn_wrapper(move || {
                let mut supervisor = match ChildSupervisor::spawn(spawn_spec, pid_for_thread) {
                    Ok(supervisor) => supervisor,
                    Err(failure) => {
                        let _ = ready_tx.send(Err(failure));
                        return;
                    }
                };
                if let Err(failure) = supervisor.poll_child() {
                    let _ = ready_tx.send(Err(failure));
                    return;
                }
                if ready_tx.send(Ok(())).is_err() {
                    return;
                }
                if let Err(failure) = supervisor.run_loop(rx) {
                    panic!("{}", format_failure(&failure));
                }
            })
            .map_err(|err| ProcessFailure {
                kind,
                pid: None,
                log_file: log_file.clone(),
                failure: ProcessFailureKind::SpawnFailed {
                    error: err.to_string(),
                    command: thread_name,
                },
            })?;

        ready_rx.recv().map_err(|_| ProcessFailure {
            kind,
            pid: pid_value(&pid),
            log_file: log_file.clone(),
            failure: ProcessFailureKind::ChannelClosed {
                op: "waiting for watcher startup",
            },
        })??;

        Ok(ChildSupervisorHandle {
            kind,
            tx,
            join,
            log_file,
            pid,
        })
    }

    fn stop_and_join_supervisor(handle: ChildSupervisorHandle, reason: StopReason) {
        unwrap_or_panic(handle.request_stop(reason));
        unwrap_or_panic(handle.join());
    }

    fn send_signal_to_child(child: &Child, signal: Signal) -> nix::Result<()> {
        let pid = Pid::from_raw(child.id() as pid_t);
        kill(pid, signal)
    }

    #[cfg(test)]
    mod tests {
        use std::{env, process::Command, sync::atomic::AtomicU32, time::Duration};

        use rstest::rstest;
        use tempfile::TempDir;

        use super::*;

        const PYTHON: &str = "python3";
        const FAILFAST_ENV: &str = "REPLICATION_WORKER_FAILFAST_SUBPROCESS";

        fn test_spawn_spec(kind: ProcessKind, script: &str, dir: &TempDir) -> ProcessSpawnSpec {
            ProcessSpawnSpec::new(
                kind,
                PYTHON.to_string(),
                vec!["-c".to_string(), script.to_string()],
                dir.path().join(format!("{}.log", kind.process_name())),
            )
        }

        fn test_supervisor<F>(kind: ProcessKind, build_script: F) -> (TempDir, ChildSupervisor)
        where
            F: FnOnce(&std::path::Path) -> String,
        {
            let dir = tempfile::Builder::new()
                .prefix("rep-local-provider-")
                .tempdir()
                .unwrap();
            let ready_file = dir.path().join(format!("{}.ready", kind.process_name()));
            let script = build_script(&ready_file);
            let spec = test_spawn_spec(kind, &script, &dir);
            let child = spawn_child(&spec).unwrap();
            let pid = Arc::new(AtomicU32::new(child.id()));
            let mut supervisor = ChildSupervisor::new(spec, child, pid);
            supervisor.poll_interval = Duration::from_millis(10);
            supervisor.stop_poll_interval = Duration::from_millis(10);
            supervisor.stop_timeout = Duration::from_secs(1);
            supervisor.force_kill_reap_timeout = Duration::from_secs(1);
            wait_for_path(&ready_file, Duration::from_secs(1));
            (dir, supervisor)
        }

        fn wait_for_exit(
            supervisor: &mut ChildSupervisor,
            timeout: Duration,
        ) -> Option<ExitStatus> {
            let deadline = Instant::now() + timeout;
            while Instant::now() < deadline {
                match supervisor.child.try_wait().unwrap() {
                    Some(status) => return Some(status),
                    None => thread::sleep(Duration::from_millis(10)),
                }
            }
            None
        }

        fn graceful_term_script(exit_code: i32, ready_file: &std::path::Path) -> String {
            format!(
                concat!(
                    "import signal, sys, time\n",
                    "from pathlib import Path\n",
                    "signal.signal(signal.SIGTERM, lambda *_: sys.exit({exit_code}))\n",
                    "Path({ready_file:?}).write_text('ready')\n",
                    "while True:\n",
                    "    time.sleep(1)\n",
                ),
                exit_code = exit_code,
                ready_file = ready_file,
            )
        }

        fn exit_script(exit_code: i32, ready_file: &std::path::Path) -> String {
            format!(
                concat!(
                    "from pathlib import Path\n",
                    "import sys\n",
                    "Path({ready_file:?}).write_text('ready')\n",
                    "sys.exit({exit_code})\n",
                ),
                exit_code = exit_code,
                ready_file = ready_file,
            )
        }

        fn ignore_term_script(ready_file: &std::path::Path) -> String {
            format!(
                concat!(
                    "import signal, time\n",
                    "from pathlib import Path\n",
                    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n",
                    "Path({ready_file:?}).write_text('ready')\n",
                    "while True:\n",
                    "    time.sleep(1)\n",
                ),
                ready_file = ready_file,
            )
        }

        fn wait_for_path(path: &std::path::Path, timeout: Duration) {
            let deadline = Instant::now() + timeout;
            while Instant::now() < deadline {
                if path.exists() {
                    return;
                }
                thread::sleep(Duration::from_millis(10));
            }
            panic!("timed out waiting for {}", path.display());
        }

        #[test]
        fn test_poll_child_reports_unexpected_exit_code_zero() {
            let (_dir, mut supervisor) =
                test_supervisor(ProcessKind::Pd, |ready| exit_script(0, ready));
            wait_for_exit(&mut supervisor, Duration::from_secs(1)).unwrap();
            let err = supervisor.poll_child().unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::UnexpectedExit {
                    status: ObservedExit::Code(0),
                }
            );
        }

        #[test]
        fn test_poll_child_reports_unexpected_exit_code_one_for_cdc() {
            let (_dir, mut supervisor) =
                test_supervisor(ProcessKind::Cdc, |ready| exit_script(1, ready));
            wait_for_exit(&mut supervisor, Duration::from_secs(1)).unwrap();
            let err = supervisor.poll_child().unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::UnexpectedExit {
                    status: ObservedExit::Code(1),
                }
            );
        }

        #[test]
        fn test_stop_child_accepts_exit_zero() {
            let (_dir, mut supervisor) =
                test_supervisor(ProcessKind::Pd, |ready| graceful_term_script(0, ready));
            supervisor.stop_child(StopReason::Destroy).unwrap();
            assert!(wait_for_exit(&mut supervisor, Duration::from_secs(1)).is_some());
        }

        #[rstest]
        #[case(ProcessKind::Cdc)]
        #[case(ProcessKind::Pd)]
        #[case(ProcessKind::Tidb)]
        fn test_stop_child_rejects_exit_one(#[case] kind: ProcessKind) {
            let (_dir, mut supervisor) =
                test_supervisor(kind, |ready| graceful_term_script(1, ready));
            let err = supervisor.stop_child(StopReason::Destroy).unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::BadStopExit {
                    reason: StopReason::Destroy,
                    status: ObservedExit::Code(1),
                }
            );
        }

        #[test]
        fn test_stop_child_reports_already_exited_process_as_unexpected() {
            let (_dir, mut supervisor) =
                test_supervisor(ProcessKind::Tidb, |ready| exit_script(0, ready));
            wait_for_exit(&mut supervisor, Duration::from_secs(1)).unwrap();
            let err = supervisor.stop_child(StopReason::Destroy).unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::UnexpectedExit {
                    status: ObservedExit::Code(0),
                }
            );
        }

        #[test]
        fn test_stop_child_times_out_and_forces_sigkill() {
            let (_dir, mut supervisor) = test_supervisor(ProcessKind::Cdc, ignore_term_script);
            supervisor.stop_timeout = Duration::from_millis(100);
            supervisor.force_kill_reap_timeout = Duration::from_secs(1);
            let err = supervisor.stop_child(StopReason::Destroy).unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::StopTimeout {
                    reason: StopReason::Destroy,
                    timeout: Duration::from_millis(100),
                }
            );
            assert!(wait_for_exit(&mut supervisor, Duration::from_secs(1)).is_some());
        }

        #[test]
        fn test_restart_child_restarts_pd_without_false_stop_error() {
            let (_dir, mut supervisor) =
                test_supervisor(ProcessKind::Pd, |ready| graceful_term_script(0, ready));
            supervisor.restart_child().unwrap();
            assert_eq!(supervisor.state, ChildState::Running);
            assert!(supervisor.child.try_wait().unwrap().is_none());
            thread::sleep(Duration::from_millis(50));
            supervisor.stop_child(StopReason::Destroy).unwrap();
        }

        #[test]
        fn test_restart_child_reports_spawn_failure() {
            let (_dir, mut supervisor) =
                test_supervisor(ProcessKind::Pd, |ready| graceful_term_script(0, ready));
            supervisor.spawn_spec.program = "/path/that/does/not/exist".to_string();
            let err = supervisor.restart_child().unwrap_err();
            match err.failure {
                ProcessFailureKind::SpawnFailed { .. } => {}
                other => panic!("unexpected failure: {other:?}"),
            }
        }

        #[test]
        fn test_request_stop_reports_channel_disconnect() {
            let (tx, reply_rx) = mpsc::channel::<SupervisorCmd>();
            drop(reply_rx);
            let handle = ChildSupervisorHandle {
                kind: ProcessKind::Pd,
                tx,
                join: thread::spawn(|| {}),
                log_file: PathBuf::from("/tmp/rep-pd.log"),
                pid: Arc::new(AtomicU32::new(42)),
            };
            let err = handle.request_stop(StopReason::Destroy).unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::ChannelClosed {
                    op: "sending stop command",
                }
            );
            handle.join().unwrap();
        }

        #[test]
        fn test_join_reports_watcher_panic() {
            let (tx, _rx) = mpsc::channel::<SupervisorCmd>();
            let handle = ChildSupervisorHandle {
                kind: ProcessKind::Pd,
                tx,
                join: thread::spawn(|| panic!("boom")),
                log_file: PathBuf::from("/tmp/rep-pd.log"),
                pid: Arc::new(AtomicU32::new(42)),
            };
            let err = handle.join().unwrap_err();
            assert_eq!(
                err.failure,
                ProcessFailureKind::JoinFailed {
                    op: "joining watcher thread",
                }
            );
        }

        #[test]
        fn test_supervisor_fail_fast_subprocess() {
            if env::var_os(FAILFAST_ENV).is_some() {
                run_failfast_subprocess();
                unreachable!("panic hook should terminate the subprocess");
            }

            let output = Command::new(env::current_exe().unwrap())
                .arg("--nocapture")
                .arg("test_supervisor_fail_fast_subprocess")
                .env(FAILFAST_ENV, "1")
                .env("RUST_TEST_THREADS", "1")
                .output()
                .unwrap();
            assert!(!output.status.success());

            let mut combined = String::from_utf8_lossy(&output.stdout).into_owned();
            combined.push_str(&String::from_utf8_lossy(&output.stderr));
            assert!(combined.contains("local provider process failure"));
            assert!(combined.contains("process: rep-cdc"));
            assert!(combined.contains("unexpected exit"));
        }

        fn run_failfast_subprocess() {
            test_util::init_log_for_test();
            let dir = tempfile::Builder::new()
                .prefix("rep-local-provider-subprocess-")
                .tempdir()
                .unwrap();
            tikv_util::set_panic_hook(false, dir.path().to_str().unwrap());

            let ready_file = dir.path().join("rep-cdc.ready");
            let spec = test_spawn_spec(
                ProcessKind::Cdc,
                &graceful_term_script(0, &ready_file),
                &dir,
            );
            let handle = spawn_supervisor(spec).unwrap();
            wait_for_path(&ready_file, Duration::from_secs(1));
            let pid = pid_value(&handle.pid).unwrap();
            send_signal_to_child_pid(pid, Signal::SIGTERM).unwrap();

            thread::sleep(Duration::from_secs(10));
            panic!("watcher did not fail fast");
        }

        fn send_signal_to_child_pid(pid: u32, signal: Signal) -> nix::Result<()> {
            kill(Pid::from_raw(pid as pid_t), signal)
        }
    }
}
