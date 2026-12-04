// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use core::panic;
use std::{
    collections::{HashMap, HashSet, btree_map::BTreeMap},
    convert::TryInto,
    ops::{
        Bound::{Excluded, Included, Unbounded},
        Deref, DerefMut,
    },
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicU64,
            Ordering::{self, SeqCst},
        },
    },
    thread::JoinHandle,
    time::Duration,
};

use api_version::ApiV2;
use concurrency_manager::ConcurrencyManager;
use fail::fail_point;
use health_controller::{
    HealthController,
    space_usage::{DiskUsageChecker, get_update_storage_stats_interval},
    types::InspectFactor,
};
use kvproto::{
    metapb::{self, Region, RegionEpoch},
    pdpb,
    raft_cmdpb::RaftCmdRequest,
    raft_serverpb::{ExtraMessageType, PeerState, RaftMessage, RegionLocalState},
};
use pd_client::{
    PdClient,
    metrics::{
        STORE_ENGINE_MEM_QUOTA_GAUGE, STORE_ENGINE_MEM_SIZE_GAUGE_VEC, STORE_ENGINE_SIZE_GAUGE_VEC,
        store_size_gauge_vec,
    },
};
use protobuf::Message;
use raft::{StateRole, eraftpb::ConfChangeType};
use raftstore::{
    coprocessor::{
        BoxAdminObserver, CoprocessorHost, RegionChangeEvent, RegionChangeReason,
        split_observer::SplitObserver,
    },
    store::{
        LocksStatus, RegionReadProgressRegistry,
        local_metrics::RaftMetrics,
        util::{self, is_initial_msg, is_region_initialized},
    },
};
use resource_control::ResourceController;
use resource_metering::CollectorRegHandle;
use rfengine::{REGION_META_KEY_BYTE, TRUNCATE_ALL_INDEX};
use sst_importer::SstImporter;
use tikv_util::{
    GLOBAL_SERVER_READINESS, RingQueue, box_err,
    codec::bytes::encode_bytes,
    config::{Tracker, VersionTrack},
    debug, error, info,
    mpsc::{Receiver, Sender},
    store::{find_peer, is_learner},
    sys::{disk, path_in_diff_mount_point, thread::StdThreadBuildWrapper},
    time::{Instant, Timespec, duration_to_sec, get_time},
    warn,
    worker::{Builder, LazyWorker, Scheduler, Worker},
};
use trace_event::types::TraceContext;

use super::{
    Config,
    recovery_dependency::{DependencyRelease, RecoveryDependency, RegionTrace},
    *,
};
use crate::{
    RaftRouter, RaftRouterReceiver, RaftStoreRouter, Result, raft_router_peer_channel,
    store::{
        config_manager::RfstoreConfigManager,
        metrics::*,
        worker::{DiskCheckRunner, DiskCheckTask, ReadRunner},
    },
};

pub const PENDING_MSG_CAP: usize = 100;
const UNREACHABLE_BACKOFF: Duration = Duration::from_secs(10);
// The minimal percent of region finishing applying pending logs.
// Only when the count of regions which finish applying logs exceed
// the threshold, can the raftstore supply service.
const STORE_CHECK_COMPLETE_APPLY_REGIONS_PERCENT: u64 = 99;
const SPLIT_CHECK_PENDING_CAPACITY: usize = 1;

struct Workers {
    pd_worker: LazyWorker<PdTask>,
    gc_worker: LazyWorker<GcTask>,
    schema_worker: LazyWorker<SchemaTask>,
    read_worker: tikv_util::worker::Worker,
    split_check_worker: tikv_util::worker::Worker,
    disk_check_dispatch_worker: tikv_util::worker::Worker,
    fail_fast_check_worker: tikv_util::worker::Worker,
    fail_fast_monitor: Option<FailFastMonitor>,
    coprocessor_host: CoprocessorHost,
}

pub struct RaftBatchSystem {
    conf: Arc<VersionTrack<Config>>,
    router: RaftRouter,

    // Change to some after spawn.
    workers: Option<Workers>,

    // Change to none after spawn.
    peer_receiver: Option<RaftRouterReceiver>,
    store_fsm: Option<StoreFsm>,
    join_handles: Vec<JoinHandle<()>>,
    io_sender: Option<Sender<Option<IoWorkerTask>>>,
    apply_pool: Option<tikv_util::yatp_pool::FuturePool>,
}

impl RaftBatchSystem {
    pub fn new(engines: &Engines, conf: Arc<VersionTrack<Config>>) -> Self {
        let (store_sender, store_receiver) =
            engines.meta_change_channel.lock().unwrap().take().unwrap();
        let (peer_sender, peer_receiver) = raft_router_peer_channel(conf.value().notify_capacity);
        let router = RaftRouter::new(peer_sender, store_sender);
        let store_fsm = StoreFsm::new(store_receiver, &conf.value());
        Self {
            conf,
            router,
            workers: None,
            peer_receiver: Some(peer_receiver),
            store_fsm: Some(store_fsm),
            join_handles: vec![],
            io_sender: None,
            apply_pool: None,
        }
    }

    pub fn router(&self) -> RaftRouter {
        self.router.clone()
    }

    // TODO: reduce arguments
    pub fn spawn(
        &mut self,
        meta: metapb::Store,
        engines: Engines,
        trans: Box<dyn Transport>,
        pd_client: Arc<dyn PdClient>,
        pd_worker: LazyWorker<PdTask>,
        txn_file_lock_resolve_scheduler: TxnFileLockResolveScheduler,
        background_worker: Worker,
        store_meta: Arc<Mutex<StoreMeta>>,
        mut coprocessor_host: CoprocessorHost,
        importer: Arc<SstImporter>,
        health_controller: HealthController,
        concurrency_manager: ConcurrencyManager,
        mut resource_controller: ResourceController,
        auto_split_controller: AutoSplitController,
        collector_reg_handle: CollectorRegHandle,
    ) -> Result<()> {
        assert!(self.workers.is_none());
        let cfg = self.conf.clone();

        let kvdb_dirs = engines.kv.db_dirs();
        let kvdb_wal_dir = engines.kv.wal_dir();
        assert!(!kvdb_dirs.is_empty() && kvdb_wal_dir.is_none());
        let (rfdb_dir, rf_wal_dir) = (engines.raft.db_dir(), engines.raft.wal_dir());
        assert!(rfdb_dir.is_some() && rf_wal_dir.is_some());
        let (rfdb_dir_str, rf_wal_dir_str) = (
            rfdb_dir.unwrap().to_str().unwrap(),
            rf_wal_dir.unwrap().to_str().unwrap(),
        );

        // Optimize Rfstore configurations if necessary.
        {
            cfg.update(|conf| {
                conf.optimize_for(rf_wal_dir_str, rfdb_dir_str, kvdb_dirs);
                Ok::<(), ()>(())
            })
            .unwrap();
        }
        // Create schedulers for inspecting latency jitters of disk I/O operations.
        let disk_check_dispatch_worker = Builder::new("disk_check_dispatcher")
            .thread_count(1)
            .create();
        let mut disk_check_schedulers = HashMap::new();
        {
            // Inspect disks of rfengine.
            let disk_check_runner = if path_in_diff_mount_point(rfdb_dir_str, rf_wal_dir_str) {
                DiskCheckRunner::new_multi(vec![
                    rfdb_dir.unwrap().to_path_buf(),
                    rf_wal_dir.unwrap().to_path_buf(),
                ])
            } else {
                DiskCheckRunner::new(rfdb_dir.unwrap().to_path_buf())
            };
            let disk_check_scheduler =
                disk_check_dispatch_worker.start("raft-disk-check-worker", disk_check_runner);
            disk_check_schedulers.insert(InspectFactor::RaftDisk as u8, disk_check_scheduler);
            // Inspect kvengine disks that are not on rfengine mounts.
            let independent_kvdb_dirs = kvdb_dirs
                .iter()
                .filter(|dir| {
                    dir.to_str().is_none_or(|dir| {
                        path_in_diff_mount_point(rfdb_dir_str, dir)
                            && path_in_diff_mount_point(rf_wal_dir_str, dir)
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
            if !independent_kvdb_dirs.is_empty() {
                let disk_check_runner = DiskCheckRunner::new_multi(independent_kvdb_dirs);
                let disk_check_scheduler =
                    disk_check_dispatch_worker.start("kvdb-disk-check-worker", disk_check_runner);
                disk_check_schedulers.insert(InspectFactor::KvDisk as u8, disk_check_scheduler);
            }
        }
        // TODO: we can get cluster meta regularly too later.

        // TODO load coprocessors from configuration
        coprocessor_host
            .registry
            .register_admin_observer(100, BoxAdminObserver::new(SplitObserver));

        let mut gc_worker = LazyWorker::new("gc-worker");
        let gc_runner = GcRunner::new_with_tracker(
            engines.kv.clone(),
            Some(importer.clone()),
            self.conf.value().local_file_gc_timeout.0,
            self.conf.clone().tracker("gc-runner".into()),
        );
        gc_runner.attach_worker(&gc_worker);
        gc_worker.start(gc_runner);
        let gc_scheduler = gc_worker.scheduler();

        let schema_worker_name = "schema-worker";
        let mut schema_worker = Builder::new(schema_worker_name)
            .thread_count(self.conf.value().schema_worker_count)
            .pending_capacity(256)
            .create()
            .lazy_build(schema_worker_name);
        let schema_scheduler = schema_worker.scheduler();
        let schema_runner = SchemaRunner::new(
            meta.get_id(),
            engines.kv.clone(),
            self.router.clone(),
            schema_scheduler.clone(),
        );
        schema_worker.start_with_timer(schema_runner);

        let read_worker = tikv_util::worker::Worker::new("async-read-worker");
        let read_runner = ReadRunner::new(engines.raft.clone(), self.router.clone());
        let read_scheduler = read_worker.start("async-read-worker", read_runner);

        let split_check_worker = Builder::new("split-check")
            .thread_count(1)
            .pending_capacity(SPLIT_CHECK_PENDING_CAPACITY)
            .create();
        let split_check_scheduler = SplitCheckScheduler::start(
            &split_check_worker,
            "split-check",
            engines.kv.clone(),
            self.router.clone(),
        );

        let last_raft_append_success_at_millis = Arc::new(AtomicU64::new(0));
        let mut workers = Workers {
            pd_worker,
            gc_worker,
            schema_worker,
            read_worker,
            split_check_worker,
            disk_check_dispatch_worker,
            fail_fast_check_worker: Builder::new("fail_fast_check").thread_count(1).create(),
            fail_fast_monitor: None,
            coprocessor_host: coprocessor_host.clone(),
        };
        let pd_scheduler = workers.pd_worker.scheduler();
        let cold_store_liveness = Arc::default();
        let ctx = GlobalContext {
            cfg: cfg.clone(),
            engines: engines.clone(),
            store: meta,
            readers: store_meta.lock().unwrap().readers.clone(),
            router: self.router.clone(),
            cold_store_liveness,
            trans,
            pd_scheduler,
            split_validator: SplitValidator::new(),
            gc_scheduler,
            schema_scheduler,
            split_check_scheduler,
            read_scheduler,
            txn_file_lock_resolve_scheduler,
            coprocessor_host,
            importer,
            disk_check_schedulers: Arc::new(disk_check_schedulers),
            destroying: HashSet::default(),
            engine_total_bytes_written: Arc::new(AtomicU64::new(0)),
            engine_total_keys_written: Arc::new(AtomicU64::new(0)),
            last_raft_append_success_at_millis,
            busy_apply_status: Arc::new(Mutex::new(BusyApplyStatus {
                busy_apply_peers: HashSet::default(),
                completed_apply_peers_count: Some(0),
            })),
        };
        let mut region_peers = {
            let mut store_meta_guard = store_meta.lock().unwrap();
            self.load_peers(&ctx, &mut store_meta_guard)?
        };
        let startup_batch_state = StartupBatchState::new(
            &ctx.cfg.value(),
            region_peers.iter().map(PeerFsm::region_id),
        );
        if startup_batch_state.enabled {
            GLOBAL_SERVER_READINESS
                .startup_peer_activation_completed
                .store(false, Ordering::SeqCst);
            for peer_fsm in &region_peers {
                peer_fsm.startup_state.manage_as_inactive();
            }
        }
        let readers = store_meta.lock().unwrap().readers.clone();
        let readers = readers.pin();
        for peer_fsm in &region_peers {
            let peer = peer_fsm.get_peer();
            readers.insert(peer_fsm.region_id(), ReadDelegate::from_peer(peer));
        }
        drop(readers);
        let mut store_ctx = StoreContext::new(
            RaftContext::new(ctx.clone()),
            store_meta,
            startup_batch_state,
        );
        let mut store_fsm = self.store_fsm.take().unwrap();
        for peer in region_peers.drain(..) {
            let mut store_handler = StoreMsgHandler::new(&mut store_fsm, &mut store_ctx);
            store_handler.register(peer);
        }
        let store_id = ctx.store.get_id();
        let raft_cpu_util_collector = CpuUtilCollector::new("rfstore".to_string());
        let cpu_util_ref = raft_cpu_util_collector.get_cpu_util_ref();
        let pd_runner = PdRunner::new(
            &ctx.cfg.value(),
            ctx.cfg.clone().tracker("pd-cold-region".to_owned()),
            store_id,
            pd_client,
            self.router.clone(),
            ctx.readers.clone(),
            ctx.cold_store_liveness.clone(),
            ctx.split_validator.clone(),
            workers.pd_worker.scheduler(),
            auto_split_controller,
            collector_reg_handle,
            concurrency_manager,
            workers.pd_worker.remote(),
            background_worker.remote(),
            ctx.engines.kv.clone(),
            raft_cpu_util_collector,
            resource_controller.get_transfer_leader_limiter().unwrap(),
            ctx.cfg.value().skip_storage_size_metrics_threshold.0,
            ctx.engines.kv.opts.enable_safe_point_v2,
            health_controller,
        );
        assert!(workers.pd_worker.start(pd_runner));

        #[derive(Clone)]
        struct ApplyPoolCtx {
            engine: kvengine::Engine,
            router: RaftRouter,
            schema_scheduler: Scheduler<SchemaTask>,
            host: CoprocessorHost,
        }

        // SAFETY: This is safe because `CoprocessorHost`'s `clone` method only clones
        // `Arc`s, which is a thread-safe operation. The `ApplyPoolCtx` is captured by
        // the `after_start` closure, which is required to be `Sync`. The closure is
        // executed in each new thread of the pool, and it only clones the context.
        // The context itself is not accessed concurrently across threads without
        // cloning. This `unsafe impl` is a workaround to satisfy the `Sync`
        // bound on the closure due to `CoprocessorHost` not being `Sync`.
        unsafe impl Sync for ApplyPoolCtx {}

        let max_apply_pool_size = get_max_apply_pool_size();
        let apply_pool_size = store_ctx.cfg.apply_batch_system.pool_size;
        let props = tikv_util::thread_group::current_properties();
        let apply_pool_ctx = ApplyPoolCtx {
            engine: ctx.engines.kv.clone(),
            router: ctx.router.clone(),
            schema_scheduler: ctx.schema_scheduler.clone(),
            host: ctx.coprocessor_host.clone(),
        };
        let apply_pool = tikv_util::yatp_pool::YatpPoolBuilder::new(tikv_util::yatp_pool::DefaultTicker)
            .name_prefix("apply")
            .stack_size(10 << 20) // 10MiB)
            .thread_count(1, apply_pool_size, max_apply_pool_size)
            .after_start(move || {
                tikv_util::thread_group::set_properties(props.clone());
                let apply_ctx = ApplyContext::new(
                    apply_pool_ctx.engine.clone(),
                    Some(apply_pool_ctx.router.clone()),
                    Some(apply_pool_ctx.schema_scheduler.clone()),
                    Some(apply_pool_ctx.host.clone()),
                );
                APPLY_CTX_STATE.with_borrow_mut(|c| {
                    // this is safe as `after_start` is ensured to be only called once.
                    c.write(apply_ctx);
                })
            })
            .before_stop(|| {
                // SAFETY: this is safe as we always initialize it in `after_start`.
                unsafe {
                    APPLY_CTX_STATE.with_borrow_mut(|c| {
                        c.assume_init_drop();
                    });
                }
            })
            .build_future_pool();
        self.apply_pool = Some(apply_pool);

        // Build one symmetric target list for the fail-fast monitor while
        // keeping the producer-side differences explicit:
        // - all sync WAL dirs share the aggregate `rfengine.persist` progress veto
        // - raft data is probed only when it lives on a different mount
        // - kv contributes one target per independent local dir
        let mut fail_fast_targets = ctx
            .engines
            .raft
            .sync_wal_dirs()
            .into_iter()
            .map(|dir| {
                FailFastTarget::raft_wal(
                    dir.to_path_buf(),
                    ctx.last_raft_append_success_at_millis.clone(),
                )
            })
            .collect::<Vec<_>>();
        if path_in_diff_mount_point(rfdb_dir_str, rf_wal_dir_str) {
            fail_fast_targets.push(FailFastTarget::raft_data(
                rfdb_dir.unwrap().to_path_buf(),
                ctx.engines.raft.async_wal_sync_success_at_millis(),
            ));
        }
        fail_fast_targets.extend(
            engines
                .kv
                .local_disk_sync_progress_targets()
                .into_iter()
                .filter(|(dir, _)| {
                    path_in_diff_mount_point(rfdb_dir.unwrap(), dir)
                        && path_in_diff_mount_point(rf_wal_dir.unwrap(), dir)
                })
                .map(|(dir, last_sync_success_at_millis)| {
                    FailFastTarget::kv(dir, last_sync_success_at_millis)
                }),
        );
        let fail_fast_monitor = FailFastMonitor::new(
            cfg.clone(),
            fail_fast_targets,
            workers.fail_fast_check_worker.clone(),
        )?;
        workers.fail_fast_monitor = Some(fail_fast_monitor);
        self.workers = Some(workers);

        let (mut io_worker, io_sender) = IoWorker::new(
            ctx.engines.raft.clone(),
            self.router.clone(),
            ctx.trans.clone(),
            ctx.cfg.value().raft_worker_max_batch_size.0 as usize,
            ctx.cfg.value().io_worker_min_write_duration.0,
            ctx.cfg.value().store_io_notify_capacity,
            ctx.cfg.value().waterfall_metrics,
            ctx.last_raft_append_success_at_millis.clone(),
            ctx.cfg.value().io_worker_keyspace_fairness,
        );
        self.io_sender = Some(io_sender.clone());
        let props = tikv_util::thread_group::current_properties();
        let handle = std::thread::Builder::new()
            .name("raft-io".to_string())
            .spawn_wrapper(move || {
                tikv_util::thread_group::set_properties(props);
                io_worker.run();
            })
            .unwrap();
        self.join_handles.push(handle);
        let peer_receiver = self.peer_receiver.take().unwrap();

        let mut rw = RaftWorker::new(
            store_ctx,
            peer_receiver,
            ctx.router.clone(),
            io_sender,
            store_fsm,
            cpu_util_ref.clone(),
            self.apply_pool.as_ref().unwrap().clone(),
        );
        let props = tikv_util::thread_group::current_properties();
        let handle = std::thread::Builder::new()
            .name(format!("{}-0", cpu_util_ref.thread_prefix()))
            .spawn_wrapper(move || {
                tikv_util::thread_group::set_properties(props);
                rw.run();
            })
            .unwrap();
        self.join_handles.push(handle);

        // Spawn statistics task in background worker to periodically update
        // metrics of storage usage
        self.init_store_usage_stats_task(engines, background_worker, &cfg.value());
        // Initialize disk stats before startup so the first store heartbeat does
        // not report a zero capacity.
        self.router.send_store(StoreMsg::Start {
            store: ctx.store.clone(),
        });
        Ok(())
    }

    pub fn get_rfstore_config_manager(
        &mut self,
        txn_file_limiter: TxnFileLockResolveLimiter,
    ) -> RfstoreConfigManager {
        assert!(self.io_sender.is_some() && self.apply_pool.is_some());
        RfstoreConfigManager::new(
            self.conf.clone(),
            self.io_sender.take().unwrap(),
            self.apply_pool.as_ref().unwrap().clone(),
            txn_file_limiter,
        )
    }

    pub fn shutdown(&mut self) {
        if self.workers.is_none() {
            return;
        }
        self.router.send_store(StoreMsg::Stop);
        for handle in self.join_handles.drain(..) {
            handle.join().unwrap();
        }
        self.apply_pool.as_ref().unwrap().shutdown();
        let mut workers = self.workers.take().unwrap();
        workers.split_check_worker.stop();
        // Wait all workers finish.
        workers.gc_worker.stop();
        workers.pd_worker.stop();
        workers.schema_worker.stop();
        workers.read_worker.stop();
        workers.disk_check_dispatch_worker.stop();
        if let Some(monitor) = workers.fail_fast_monitor.as_ref() {
            monitor.stop();
        }
        workers.fail_fast_check_worker.stop();
        fail_point!("after_shutdown_apply");
        workers.coprocessor_host.shutdown();
    }

    /// load_peers loads peers in this store. It scans the kv engine, loads all
    /// regions and their peers from it, and schedules snapshot worker if
    /// necessary. WARN: This store should not be used before initialized.
    fn load_peers(&self, ctx: &GlobalContext, store_meta: &mut StoreMeta) -> Result<Vec<PeerFsm>> {
        // Scan region meta to get saved regions.
        let mut local_states = vec![];
        let rfengine = &ctx.engines.raft;
        let mut regions_to_peers = rfengine.get_region_peer_map();
        if let Some(black_list) = store_meta.black_list.as_ref() {
            regions_to_peers.retain(|&region_id, _| !black_list.is_region_blocked(region_id));
        }
        for (_, peer_id) in regions_to_peers {
            rfengine.iterate_peer_states(peer_id, true, |key, val| {
                if key[0] != REGION_META_KEY_BYTE {
                    return true;
                }
                let mut local_state = RegionLocalState::default();
                local_state.merge_from_bytes(val).unwrap();
                if local_state.state != PeerState::Tombstone {
                    local_states.push(local_state);
                } else {
                    // Tombstone peers are not loaded below, so remove any recovered
                    // KV shard that no longer has an active Raft peer.
                    ctx.engines
                        .kv
                        .remove_shard(local_state.get_region().get_id());
                }
                false
            });
        }
        let mut peers = vec![];
        let store_id = ctx.store.id;
        for local_state in &local_states {
            let region = local_state.get_region();
            tikv_util::set_current_region_thread_local(region.get_id());
            let mut peer = PeerFsm::create(
                store_id,
                &ctx.cfg.value(),
                ctx.engines.clone(),
                region,
                ctx.read_scheduler.clone(),
            )?;
            if local_state.get_state() == PeerState::Merging {
                info!("{} region is merging", peer.peer.tag());
                peer.peer.pending_merge_state = Some(local_state.get_merge_state().to_owned());
            }
            store_meta.load_region(region.clone());
            store_meta
                .region_read_progress
                .insert(region.id, peer.peer.read_progress.clone());
            ctx.coprocessor_host.on_region_changed(
                region,
                RegionChangeEvent::Create,
                StateRole::Follower,
            );
            peers.push(peer);
        }
        Ok(peers)
    }

    fn init_store_usage_stats_task(&self, engines: Engines, bg_worker: Worker, config: &Config) {
        let config_disk_capacity: u64 = config.capacity.0;
        let reserve_space = disk::get_disk_reserved_space();
        let reserve_raft_space = disk::get_raft_disk_reserved_space();
        let need_update_disk_status = reserve_space != 0 || reserve_raft_space != 0;
        if !need_update_disk_status {
            info!("ignore updating disk status as no reserve space is set");
        }
        let kvdb_data_dirs = engines.kv.db_dirs().to_vec();
        assert!(!kvdb_data_dirs.is_empty());
        let (rfdb_data_dir, rfdb_wal_dir) = (
            engines.raft.db_dir().unwrap().to_path_buf(),
            engines.raft.wal_dir().unwrap().to_path_buf(),
        );
        let (rfdb_data_dir_str, rfdb_wal_dir_str) = (
            rfdb_data_dir.to_str().unwrap(),
            rfdb_wal_dir.to_str().unwrap(),
        );
        let separated_raft_mount_path = kvdb_data_dirs.iter().all(|dir| {
            dir.to_str()
                .is_none_or(|dir| path_in_diff_mount_point(rfdb_data_dir_str, dir))
        });
        let (separated_raft_auxillay_mount_path, separated_raft_auxiliary_with_kvdb) = {
            let seperated_with_kvdb = kvdb_data_dirs.iter().all(|dir| {
                dir.to_str()
                    .is_none_or(|dir| path_in_diff_mount_point(rfdb_wal_dir_str, dir))
            });
            let seperated_with_raft = path_in_diff_mount_point(rfdb_wal_dir_str, rfdb_data_dir_str);
            (
                seperated_with_kvdb && seperated_with_raft,
                seperated_with_kvdb,
            )
        };
        let disk_usage_checker = DiskUsageChecker::new(
            kvdb_data_dirs,
            rfdb_data_dir,
            Some(rfdb_wal_dir),
            separated_raft_mount_path,
            separated_raft_auxillay_mount_path,
            separated_raft_auxiliary_with_kvdb,
            reserve_space,
            reserve_raft_space,
            config_disk_capacity,
        );
        let router = self.router.clone();
        let mut last_disk_status = disk::get_disk_status(0);
        let mut last_capacity = disk::get_disk_capacity();
        let mut last_available = disk::get_disk_available_size();
        let mut update_storage_stats = move || {
            Self::update_store_usage_stats(
                &engines,
                &disk_usage_checker,
                &router,
                separated_raft_mount_path,
                need_update_disk_status,
                &mut last_disk_status,
                &mut last_capacity,
                &mut last_available,
            );
        };
        // Run once synchronously so disk stats are ready before the first store
        // heartbeat.
        update_storage_stats();
        // Then, schedule periodic storage stats updates. Since
        // initialization is already complete, trigger the task in
        // the next cycle using the configured interval delay.
        bg_worker.spawn_interval_task_with_delay(
            get_update_storage_stats_interval(),
            get_update_storage_stats_interval(),
            update_storage_stats,
        );
    }

    fn update_store_usage_stats(
        engines: &Engines,
        disk_usage_checker: &DiskUsageChecker,
        router: &RaftRouter,
        separated_raft_mount_path: bool,
        need_update_disk_status: bool,
        last_disk_status: &mut disk::DiskUsage,
        last_capacity: &mut u64,
        last_available: &mut u64,
    ) {
        let memtables_observed_at = tikv_util::time::Instant::now();
        let kv_store_usage_stats = engines.kv.collect_store_usage_stats();
        let kv_size = kv_store_usage_stats.row_size;
        let raft_size = engines.raft.get_engine_stats().disk_size;
        // Store used_size approximates durable local data: row SST catalog + raft.
        // Columnar/FTS/vector catalog physical size lives on S3 (FilePrepareType::Ia)
        // and is excluded here; their local cache is managed/observed via the IA
        // path, not folded into used_size.
        let used_size = kv_size + raft_size;
        if let Some((cur_disk_status, cur_kv_disk_status, raft_disk_status, capacity, available)) =
            disk_usage_checker.inspect()
        {
            if *last_disk_status != cur_disk_status {
                warn!(
                    "disk usage {:?}->{:?} (rfengine usage: {:?}, kvengine usage: {:?}), separated raft mount={}, kv available={}, kv={}, raft={}, capacity={}",
                    *last_disk_status,
                    cur_disk_status,
                    raft_disk_status,
                    cur_kv_disk_status,
                    separated_raft_mount_path,
                    available,
                    kv_size,
                    raft_size,
                    capacity
                );
            }
            if need_update_disk_status {
                disk::set_disk_status(cur_disk_status);
                // TODO: update disk full status to global context to enable the
                // checking of disk-full.
            }
            *last_disk_status = cur_disk_status;
            *last_capacity = capacity;
            *last_available = available;
        } else {
            warn!(
                "skip updating store disk capacity/available because disk usage inspection failed";
                "last_capacity" => *last_capacity,
                "last_available" => *last_available,
                "kv" => kv_size,
                "raft" => raft_size,
            );
        }
        disk::set_disk_capacity(*last_capacity);
        disk::set_disk_used_size(used_size);
        disk::set_disk_available_size(*last_available);
        engines.kv.set_available_space(*last_available);
        engines.kv.update_memtables_usage(
            kv_store_usage_stats.mem_tables_memory_usage,
            memtables_observed_at,
        );
        if let kvengine::context::IaCtx::Enabled(mgr, _) = engines.kv.ia_ctx() {
            // Online config only publishes desired IA cache settings. This
            // periodic stats task is the sole runtime reconciler of live caps.
            // IA subdirectories can be mounted separately from KV data paths.
            // Sample their physical total, without the store capacity limit.
            match disk::get_disks_stats(mgr.main_store_paths()) {
                Ok((total, available)) => {
                    if let Err(err) = mgr.notify_total_data_size(
                        kv_store_usage_stats.ia.data_size,
                        total,
                        available,
                    ) {
                        warn!("refresh IA disk cache capacity failed"; "err" => ?err);
                    }
                }
                Err(err) => warn!("sample IA disk capacity failed"; "err" => ?err),
            }
        }
        for &id_ver in &kv_store_usage_stats.ready_destroy_range_shards {
            if let Ok(shard) = engines.kv.get_shard_with_ver(id_ver.id, id_ver.ver) {
                if !shard.is_active() {
                    continue;
                }
                router.send(
                    shard.id,
                    PeerMsg::CasualMessage(CasualMessage::TriggerRefreshShardStates),
                );
            }
        }

        Self::update_store_usage_metrics(
            engines,
            &kv_store_usage_stats,
            used_size,
            *last_capacity,
            *last_available,
        );
    }

    fn update_store_usage_metrics(
        engines: &Engines,
        kv_store_usage_stats: &kvengine::StoreUsageStats,
        used_size: u64,
        capacity: u64,
        available: u64,
    ) {
        let metric = store_size_gauge_vec();
        metric
            .with_label_values(&["capacity", "", "", ""])
            .set(capacity as i64);
        metric
            .with_label_values(&["available", "", "", ""])
            .set(available as i64);
        // disk used size
        metric
            .with_label_values(&["all_used", "", "", ""])
            .set(used_size as i64);
        // Row size (local SST, all peers). Part of all_used together with raft.
        metric
            .with_label_values(&["row_size", "", "", ""])
            .set(kv_store_usage_stats.row_size as i64);
        // Leader-only physical sizes (S3-unique when summed across stores).
        // Columnar/FTS/vector are excluded from all_used; local cache is tracked
        // separately via the IA path.
        metric
            .with_label_values(&["leader_row_size", "", "", ""])
            .set(kv_store_usage_stats.leader_row_size as i64);
        metric
            .with_label_values(&["leader_columnar_size", "", "", ""])
            .set(kv_store_usage_stats.leader_columnar_size as i64);
        metric
            .with_label_values(&["leader_fts_size", "", "", ""])
            .set(kv_store_usage_stats.leader_fts_size as i64);
        metric
            .with_label_values(&["leader_vector_size", "", "", ""])
            .set(kv_store_usage_stats.leader_vector_size as i64);
        for (cf, level_size) in kv_store_usage_stats.cf_level_sizes.iter().enumerate() {
            STORE_ENGINE_SIZE_GAUGE_VEC
                .with_label_values(&["kv", kvengine::CF_NAMES[cf]])
                .set(level_size[..kvengine::CF_LEVELS[cf]].iter().sum::<u64>() as i64);
        }

        STORE_ENGINE_MEM_QUOTA_GAUGE.set(engines.kv.memtables_quota() as f64);
        STORE_ENGINE_MEM_SIZE_GAUGE_VEC
            .with_label_values(&["kv", "memtable"])
            .set(kv_store_usage_stats.mem_tables_memory_usage as i64);
        STORE_ENGINE_MEM_SIZE_GAUGE_VEC
            .with_label_values(&["kv", "block_cache"])
            .set(engines.kv.get_cache_size() as i64);

        STORE_ENGINE_SIZE_GAUGE_VEC
            .with_label_values(&["kv", "ia"])
            .set(kv_store_usage_stats.ia.data_size as i64);
        STORE_ENGINE_SIZE_GAUGE_VEC
            .with_label_values(&["kv", "ia_kv"])
            .set(kv_store_usage_stats.ia.kv_size as i64);

        let rf_engine_stats = engines.raft.get_engine_stats();
        STORE_ENGINE_SIZE_GAUGE_VEC
            .with_label_values(&["raft", "raft"])
            .set(rf_engine_stats.disk_size as i64);
        STORE_ENGINE_MEM_SIZE_GAUGE_VEC
            .with_label_values(&["raft", ""])
            .set(rf_engine_stats.total_mem_size as i64);
    }
}

#[cfg(feature = "testexport")]
impl RaftBatchSystem {
    pub fn replace_peer_receiver(
        &mut self,
        f: impl FnOnce(RaftRouterReceiver) -> RaftRouterReceiver,
    ) {
        let peer_receiver = self.peer_receiver.take().unwrap();
        self.peer_receiver = Some(f(peer_receiver));
    }
}

pub struct StoreInfo {
    pub kv_engine: kvengine::Engine,
    pub rf_engine: rfengine::RfEngine,
    pub capacity: u64,
}

/// A trait that provide the meta information that can be accessed outside
/// of raftstore.
pub trait StoreRegionMeta: Send {
    fn store_id(&self) -> u64;
    fn reader(&self, region_id: u64) -> Option<ReadDelegate>;
    fn region_read_progress(&self) -> &RegionReadProgressRegistry;
    // fn search_region(&self, start_key: &[u8], end_key: &[u8], visitor: impl
    // FnMut(&Region));
}

pub struct StoreMeta {
    /// store id
    pub store_id: Option<u64>,

    pub region_map: RegionMap,
    // Count local Regions contained within one keyspace, including followers.
    // Cross-keyspace merged Regions have no tenant name to keep cached.
    keyspace_region_counts: HashMap<u32, usize>,

    pub cop_host: Option<CoprocessorHost>,
    /// region_id -> reader
    pub readers: Arc<papaya::HashMap<u64, Arc<ReadDelegate>>>,
    // TODO: currently, the region_read_progress is not fully implemented.
    /// region_id -> `RegionReadProgress`
    pub region_read_progress: RegionReadProgressRegistry,
    /// `MsgRequestPreVote`, `MsgRequestVote` or `MsgAppend` messages from newly
    /// split Regions shouldn't be dropped if there is no such Region in
    /// this store now. So the messages are recorded temporarily and will be
    /// handled later.
    pub pending_msgs: RingQueue<RaftMessage>,

    pub black_list: Option<BlackList>,
}

impl StoreMeta {
    pub fn new(vote_capacity: usize) -> StoreMeta {
        StoreMeta {
            store_id: None,
            region_map: Default::default(),
            keyspace_region_counts: HashMap::new(),
            cop_host: None,
            readers: Arc::new(papaya::HashMap::new()),
            region_read_progress: RegionReadProgressRegistry::new(),
            pending_msgs: RingQueue::with_capacity(vote_capacity),
            black_list: None,
        }
    }

    // Called once per recovered Region during startup. Preserve names already
    // preloaded from PD; missing names use the ordinary lazy lookup.
    fn load_region(&mut self, region: Region) {
        if let Some(id) = Self::region_keyspace_id(&region) {
            *self.keyspace_region_counts.entry(id).or_default() += 1;
        }
        self.region_map.put(region);
    }

    fn keyspace_end_key(id: u32) -> Vec<u8> {
        let prefix = ApiV2::get_txn_keyspace_prefix(id);
        // Increment the whole prefix, including the last 24-bit ID.
        let next = u32::from_be_bytes(prefix.try_into().unwrap()) + 1;
        encode_bytes(&next.to_be_bytes())
    }

    // A merged Region spanning keyspaces has no single tenant name. In
    // particular, it must not keep the first keyspace's old cache entry alive.
    fn region_keyspace_id(region: &Region) -> Option<u32> {
        let id = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key())?;
        let upper_bound = Self::keyspace_end_key(id);
        if region.get_end_key().is_empty() || region.get_end_key() > upper_bound.as_slice() {
            return None;
        }
        Some(id)
    }

    fn remove_keyspace_region(&mut self, keyspace_id: u32) {
        let count = self.keyspace_region_counts.get_mut(&keyspace_id).unwrap();
        *count -= 1;
        if *count == 0 {
            self.keyspace_region_counts.remove(&keyspace_id);
            pd_client::keyspace::invalidate_keyspace_name(keyspace_id);
        }
    }

    // Runtime Region changes also invalidate or refresh the name cache when
    // local keyspace ownership changes.
    fn put_region(&mut self, region: Region, reason: RegionChangeReason) {
        let old_keyspace = self
            .region_map
            .get(region.get_id())
            .and_then(Self::region_keyspace_id);
        let new_keyspace = Self::region_keyspace_id(&region);
        let mut refresh_name = false;
        if old_keyspace != new_keyspace {
            if let Some(id) = old_keyspace {
                self.remove_keyspace_region(id);
            }
            if let Some(id) = new_keyspace {
                let count = self.keyspace_region_counts.entry(id).or_default();
                *count += 1;
                refresh_name = *count == 1;
            }
        }
        if let Some(id) = new_keyspace {
            // A split can form the new tenant's Region before an old local peer
            // is removed. Refresh even when the count has not reached zero.
            let complete_keyspace_split = reason == RegionChangeReason::Split
                && region.get_start_key() == encode_bytes(&ApiV2::get_txn_keyspace_prefix(id))
                && region.get_end_key() == Self::keyspace_end_key(id);
            if refresh_name || complete_keyspace_split {
                pd_client::keyspace::refresh_keyspace_name(id);
            }
        }
        self.region_map.put(region);
    }

    #[inline]
    pub(crate) fn set_region(
        &mut self,
        region: Region,
        peer: &mut crate::store::Peer,
        reason: RegionChangeReason,
    ) {
        let region_id = region.get_id();
        self.put_region(region.clone(), reason);
        let mut reader = ReadDelegate::from_peer(peer).as_ref().clone_for_update();
        peer.set_region(self.cop_host.as_ref().unwrap(), &mut reader, region, reason);
        let readers = self.readers.pin();
        readers.insert(region_id, Arc::new(reader));
    }

    pub(crate) fn destroy_region(&mut self, region: &Region, merged_target: Option<&Region>) {
        if let Some(id) = self
            .region_map
            .get(region.id)
            .and_then(Self::region_keyspace_id)
        {
            self.remove_keyspace_region(id);
        }
        self.region_map.remove(region.id);
        let readers = self.readers.pin();
        readers.remove(&region.id);
        // if the region is destroyed due to merge, we remove the region_read_progress
        // via  StoreMsgHandler::on_commit_merge_result to ensure the read ts
        // can be properly handle(even though it's not used currently).
        if merged_target.is_none() {
            self.region_read_progress.remove(&region.id);
        }
    }
}

impl StoreRegionMeta for StoreMeta {
    #[inline]
    fn store_id(&self) -> u64 {
        self.store_id.unwrap()
    }

    #[inline]
    fn region_read_progress(&self) -> &RegionReadProgressRegistry {
        &self.region_read_progress
    }

    #[inline]
    fn reader(&self, region_id: u64) -> Option<ReadDelegate> {
        let readers = self.readers.pin();
        // TODO: maybe we should return Arc<ReadDelegate> instead?
        readers.get(&region_id).map(|r| (**r).clone())
    }
}

#[derive(Default)]
pub struct RegionMap {
    /// region_end_key -> region_id
    /// It may have less entries than regions because some entries are removed
    /// on overlap.
    pub region_ranges: BTreeMap<Vec<u8>, u64>,
    /// region_id -> region
    pub regions: HashMap<u64, Region>,
}

impl RegionMap {
    pub fn put(&mut self, region: Region) {
        let region_id = region.get_id();
        self.update_region_ranges(&region);
        self.regions.insert(region_id, region);
    }

    fn update_region_ranges(&mut self, region: &Region) {
        if is_region_initialized(region) {
            if let Some(overlap_regions) = self.get_overlap_regions(region) {
                for (_, end_key) in overlap_regions {
                    self.region_ranges.remove(&end_key);
                }
            }
            self.region_ranges
                .insert(raw_end_key(region), region.get_id());
        }
    }

    fn get_overlap_regions(&mut self, new_region: &Region) -> Option<Vec<(u64, Vec<u8>)>> {
        let start_key = raw_start_key(new_region);
        let end_key = raw_end_key(new_region);
        let mut regions = vec![];
        let mut outdated_keys = vec![];
        for (range_end_key, region_id) in self.region_ranges.range((Excluded(start_key), Unbounded))
        {
            let region = self.regions.get(region_id);
            if region.is_none() {
                outdated_keys.push(range_end_key.clone());
                continue;
            }
            let region = region.unwrap();
            let region_start_key = raw_start_key(region);
            if region_start_key >= end_key {
                break;
            }
            if Self::current_region_is_newer(region, new_region) {
                return None;
            }
            let raw_end_key = raw_end_key(region);
            regions.push((*region_id, raw_end_key));
        }
        for outdated_key in outdated_keys {
            self.region_ranges.remove(&outdated_key);
        }
        Some(regions)
    }

    fn current_region_is_newer(current_region: &Region, new_region: &Region) -> bool {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let current_epoch = current_region.get_region_epoch();
        let new_epoch = new_region.get_region_epoch();
        match current_epoch.version.cmp(&new_epoch.version) {
            Greater => {
                warn!(
                    "region {:?} overlap {:?} has newer epoch version",
                    new_region, current_region
                );
                true
            }
            Equal => {
                if current_epoch.conf_ver >= new_epoch.conf_ver {
                    warn!(
                        "region {:?} overlap {:?} has newer or equal conf_ver",
                        new_region, current_region
                    );
                }
                // Return true to indicate that the current region do not need to be removed.
                true
            }
            Less => false,
        }
    }

    pub fn remove(&mut self, region_id: u64) {
        if let Some(region) = self.regions.remove(&region_id) {
            if is_region_initialized(&region) {
                let end_key = raw_end_key(&region);
                if let Some(&id) = self.region_ranges.get(&end_key) {
                    if id == region.id {
                        self.region_ranges.remove(&end_key);
                    }
                }
            }
        }
    }

    pub fn get(&self, region_id: u64) -> Option<&Region> {
        self.regions.get(&region_id)
    }

    pub fn len(&self) -> usize {
        self.regions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.regions.is_empty()
    }

    pub fn scan_regions(
        &self,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: usize,
        reverse: bool,
    ) -> Vec<&Region> {
        if start >= end {
            error!("scan regions failed, start key is greater than or equal to end key";
                "start" => ?start,
                "end" => ?end
            );
            return vec![];
        }
        let mut regions = vec![];
        let mut right_bound = Unbounded;
        let encoded_end = encode_bytes(&end);
        if let Some((region_end, region_id)) = self
            .region_ranges
            .range((Included(end.clone()), Unbounded))
            .next()
        {
            right_bound = Included(end);
            let region = self.regions.get(region_id);
            if let Some(region) = region {
                if region.start_key < encoded_end {
                    right_bound = Included(region_end.clone());
                }
            }
        }
        let mut iter: Box<dyn DoubleEndedIterator<Item = (&Vec<u8>, &u64)>> =
            Box::new(self.region_ranges.range((Excluded(start), right_bound)));
        if reverse {
            iter = Box::new(iter.rev());
        }
        for (_, region_id) in iter {
            if limit > 0 && regions.len() >= limit {
                break;
            }
            let region = self.regions.get(region_id);
            if region.is_none() {
                continue;
            }
            let region = region.unwrap();
            regions.push(region);
        }
        regions
    }
}

#[derive(Default)]
pub(crate) struct ColdStoreLiveness {
    state: Mutex<ColdStoreLivenessState>,
}

#[derive(Default)]
struct ColdStoreLivenessState {
    stale: HashMap<u64, i64>,
    down: HashMap<u64, ColdStoreLivenessObservation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ColdStoreLivenessObservation {
    pub(crate) last_heartbeat: i64,
    pub(crate) down_seconds: u64,
}

#[derive(Debug)]
pub(crate) struct ColdStoreLivenessSnapshot {
    pub(crate) down: Vec<(u64, ColdStoreLivenessObservation)>,
}

impl ColdStoreLiveness {
    pub(crate) fn update(
        &self,
        local_store_id: u64,
        grace_period: Duration,
        stores: &[metapb::Store],
    ) {
        let Some(reference_heartbeat) = stores
            .iter()
            .find(|store| store.get_id() == local_store_id)
            .map(|store| store.get_last_heartbeat())
            .filter(|heartbeat| *heartbeat > 0)
        else {
            return;
        };
        // Both timestamps come from PD. Requiring the same stale remote token in
        // two snapshots avoids acting on briefly stale metadata after PD changes
        // leader; a fresh token still clears confirmed-down state immediately.
        let grace_nanos = grace_period.as_nanos().min(i64::MAX as u128) as i64;
        let mut stale = HashMap::default();
        for store in stores {
            let store_id = store.get_id();
            let last_heartbeat = store.get_last_heartbeat();
            let elapsed_nanos = reference_heartbeat.saturating_sub(last_heartbeat);
            if store_id != local_store_id && last_heartbeat > 0 && elapsed_nanos >= grace_nanos {
                stale.insert(store_id, last_heartbeat);
            }
        }

        let mut state = self.state.lock().unwrap();
        let down = stale
            .iter()
            .filter_map(|(&store_id, &last_heartbeat)| {
                (state.stale.get(&store_id) == Some(&last_heartbeat)).then_some((
                    store_id,
                    ColdStoreLivenessObservation {
                        last_heartbeat,
                        down_seconds: reference_heartbeat.saturating_sub(last_heartbeat) as u64
                            / 1_000_000_000,
                    },
                ))
            })
            .collect();
        state.stale = stale;
        state.down = down;
    }

    pub(crate) fn snapshot(&self) -> ColdStoreLivenessSnapshot {
        let state = self.state.lock().unwrap();
        let mut down = state
            .down
            .iter()
            .map(|(&store_id, &observation)| (store_id, observation))
            .collect::<Vec<_>>();
        down.sort_unstable_by_key(|(store_id, _)| *store_id);
        ColdStoreLivenessSnapshot { down }
    }

    pub(crate) fn is_down(&self, store_id: u64) -> bool {
        self.state.lock().unwrap().down.contains_key(&store_id)
    }
}

#[derive(Clone)]
pub(crate) struct GlobalContext {
    pub(crate) cfg: Arc<VersionTrack<Config>>,
    pub(crate) engines: Engines,
    pub(crate) store: metapb::Store,
    pub(crate) readers: Arc<papaya::HashMap<u64, Arc<ReadDelegate>>>,
    pub(crate) router: RaftRouter,
    pub(crate) cold_store_liveness: Arc<ColdStoreLiveness>,
    pub(crate) trans: Box<dyn Transport>,
    pub(crate) pd_scheduler: Scheduler<PdTask>,
    pub(crate) split_validator: SplitValidator,
    pub(crate) gc_scheduler: Scheduler<GcTask>,
    pub(crate) schema_scheduler: Scheduler<SchemaTask>,
    pub(crate) split_check_scheduler: SplitCheckScheduler,
    pub(crate) read_scheduler: Scheduler<crate::store::worker::ReadTask>,
    pub(crate) txn_file_lock_resolve_scheduler: TxnFileLockResolveScheduler,
    pub(crate) coprocessor_host: CoprocessorHost,
    pub(crate) importer: Arc<SstImporter>,
    pub(crate) disk_check_schedulers: Arc<HashMap<u8, Scheduler<DiskCheckTask>>>, /* key is InspectFactor. */
    /// Saves destroying regions in one loop. It's used to solve the race
    /// between peer gc and split, i.e., split won't create a destroying
    /// region if they are in the same loop with checking it.
    pub(crate) destroying: HashSet<u64>,
    pub(crate) engine_total_bytes_written: Arc<AtomicU64>,
    pub(crate) engine_total_keys_written: Arc<AtomicU64>,
    pub(crate) last_raft_append_success_at_millis: Arc<AtomicU64>,
    pub(crate) busy_apply_status: Arc<Mutex<BusyApplyStatus>>,
}

pub(crate) struct BusyApplyStatus {
    /// Record peers are busy with applying logs
    /// (applied_index <= last_idx - leader_transfer_max_log_lag).
    /// `busy_apply_peers` and `completed_apply_peers_count` are used
    /// to record the accurate count of busy apply peers and peers complete
    /// applying logs
    pub(crate) busy_apply_peers: HashSet<u64>,
    /// Record the number of peers done for applying logs.
    /// Without `completed_apply_peers_count`, it's hard to know whether all
    /// peers are ready for applying logs.
    /// If None, it means the store is start from empty, no need to check and
    /// update it anymore.
    pub(crate) completed_apply_peers_count: Option<u64>,
}

impl BusyApplyStatus {
    #[inline]
    pub(crate) fn insert_busy_peer(&mut self, peer_id: u64) {
        self.busy_apply_peers.insert(peer_id);
    }

    #[inline]
    pub(crate) fn remove_busy_peer(&mut self, peer_id: u64) {
        self.busy_apply_peers.remove(&peer_id);
    }

    #[inline]
    pub(crate) fn mark_peer_apply_completed(&mut self, peer_id: u64) {
        self.remove_busy_peer(peer_id);
        if let Some(count) = self.completed_apply_peers_count.as_mut() {
            *count += 1;
        }
    }

    /// Updates busy-apply counters when a peer is being destroyed.
    ///
    /// `is_apply_tracking_enabled` indicates whether the peer is still in
    /// startup busy-on-apply tracking (`busy_on_apply.is_some()`).
    #[inline]
    pub(crate) fn on_peer_destroyed(&mut self, peer_id: u64, is_apply_tracking_enabled: bool) {
        if is_apply_tracking_enabled {
            self.mark_peer_apply_completed(peer_id);
        } else {
            self.remove_busy_peer(peer_id);
        }
    }

    /// Rearms apply tracking for a peer that had already been counted as
    /// completed.
    ///
    /// Returns true if store-level startup check is still enabled.
    #[inline]
    pub(crate) fn rearm_peer_apply_tracking(&mut self, peer_id: u64) -> bool {
        self.remove_busy_peer(peer_id);
        match self.completed_apply_peers_count.as_mut() {
            Some(count) => {
                *count = count.saturating_sub(1);
                true
            }
            None => false,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct StartupBatchState {
    pub(crate) local_peer_count: u64,
    pub(crate) batch_count: usize,
    pub(crate) enabled: bool,
    pub(crate) activation_completed: bool,
    batches: Vec<HashSet<u64>>,
    current_batch: Option<usize>,
    last_activated_batch: Option<usize>,
    current_batch_pending_activation_peers: HashSet<u64>,
    current_batch_connected_peers: HashSet<u64>,
    current_batch_wait_timeout: Option<Duration>,
    current_batch_started_at: Option<Instant>,
    current_batch_deadline: Option<Instant>,
}

impl StartupBatchState {
    #[inline]
    fn batch_id_for(region_id: u64, batch_count: usize) -> usize {
        debug_assert!(batch_count > 0);
        // Mix all bits before taking modulo so sequential or low-bit-skewed region IDs
        // still spread evenly across startup batches.
        let mut hash = region_id;
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        hash ^= hash >> 33;
        (hash % batch_count as u64) as usize
    }

    pub(crate) fn new(cfg: &Config, region_ids: impl IntoIterator<Item = u64>) -> Self {
        let region_ids = region_ids.into_iter().collect::<Vec<_>>();
        let local_peer_count_usize = region_ids.len();
        let local_peer_count = local_peer_count_usize as u64;
        let batch_count = if cfg.startup_peer_per_batch == 0 {
            1
        } else {
            local_peer_count_usize
                .div_ceil(cfg.startup_peer_per_batch)
                .max(1)
        };
        if batch_count <= 1 || local_peer_count <= cfg.startup_batch_region_threshold {
            return Self {
                local_peer_count,
                batch_count,
                enabled: false,
                activation_completed: true,
                ..Default::default()
            };
        }

        let mut batches = vec![HashSet::default(); batch_count];
        for region_id in region_ids {
            let batch_id = Self::batch_id_for(region_id, batch_count);
            batches[batch_id].insert(region_id);
        }
        Self {
            local_peer_count,
            batch_count,
            enabled: true,
            activation_completed: false,
            batches,
            ..Default::default()
        }
    }

    #[inline]
    pub(crate) fn current_batch(&self) -> Option<usize> {
        self.current_batch
    }

    #[inline]
    pub(crate) fn current_batch_size(&self) -> usize {
        self.current_batch
            .map(|batch_id| self.batches[batch_id].len())
            .unwrap_or_default()
    }

    #[inline]
    pub(crate) fn current_batch_connected_count(&self) -> usize {
        self.current_batch_connected_peers.len()
    }

    #[inline]
    pub(crate) fn current_batch_has_all_peers_connected(&self) -> bool {
        let batch_size = self.current_batch_size();
        self.current_batch.is_some() && self.current_batch_connected_count() >= batch_size
    }

    #[inline]
    pub(crate) fn current_batch_meets_connected_threshold(
        &self,
        connected_threshold_percent: u64,
    ) -> bool {
        let batch_size = self.current_batch_size();
        batch_size > 0
            && (self.current_batch_connected_count() as u128) * 100
                >= (batch_size as u128) * connected_threshold_percent as u128
    }

    #[inline]
    pub(crate) fn current_batch_is_fully_activated(&self) -> bool {
        self.current_batch.is_some() && self.current_batch_pending_activation_peers.is_empty()
    }

    #[inline]
    pub(crate) fn is_tracking(&self) -> bool {
        self.enabled && !self.activation_completed
    }

    fn next_batch_after(&self, current_batch: Option<usize>) -> Option<usize> {
        if !self.is_tracking() {
            return None;
        }
        let start = current_batch.map_or(0, |batch_id| batch_id + 1);
        (start..self.batches.len()).find(|&batch_id| !self.batches[batch_id].is_empty())
    }

    pub(crate) fn next_batch_to_activate(&self) -> Option<usize> {
        self.next_batch_after(self.current_batch.or(self.last_activated_batch))
    }

    pub(crate) fn has_pending_batch_after(&self, batch_id: usize) -> bool {
        self.next_batch_after(Some(batch_id)).is_some()
    }

    pub(crate) fn batch_peer_ids(&self, batch_id: usize) -> &HashSet<u64> {
        &self.batches[batch_id]
    }

    pub(crate) fn start_batch(&mut self, batch_id: usize, wait_timeout: Option<Duration>) {
        self.current_batch = Some(batch_id);
        self.last_activated_batch = Some(batch_id);
        self.current_batch_pending_activation_peers = self.batches[batch_id].clone();
        self.current_batch_connected_peers.clear();
        self.current_batch_wait_timeout = wait_timeout;
        self.current_batch_started_at = None;
        self.current_batch_deadline = None;
    }

    pub(crate) fn current_batch_started_at(&self) -> Option<Instant> {
        self.current_batch_started_at
    }

    pub(crate) fn current_batch_wait_timeout(&self) -> Option<Duration> {
        self.current_batch_wait_timeout
    }

    pub(crate) fn current_batch_deadline(&self) -> Option<Instant> {
        self.current_batch_deadline
    }

    #[inline]
    fn is_current_batch_peer(&self, region_id: u64) -> bool {
        self.current_batch
            .is_some_and(|batch_id| self.batch_id(region_id) == batch_id)
    }

    pub(crate) fn mark_peer_activated(&mut self, region_id: u64) -> bool {
        if !self.is_current_batch_peer(region_id) {
            return false;
        }
        self.current_batch_pending_activation_peers
            .remove(&region_id)
    }

    pub(crate) fn arm_current_batch_wait(&mut self, started_at: Instant) {
        if self.current_batch_started_at.is_some() {
            return;
        }
        self.current_batch_started_at = Some(started_at);
        self.current_batch_deadline = self
            .current_batch_wait_timeout
            .map(|timeout| started_at + timeout);
    }

    pub(crate) fn clear_current_batch(&mut self) {
        self.current_batch = None;
        self.current_batch_pending_activation_peers.clear();
        self.current_batch_connected_peers.clear();
        self.current_batch_wait_timeout = None;
        self.current_batch_started_at = None;
        self.current_batch_deadline = None;
    }

    pub(crate) fn mark_activation_completed(&mut self) {
        self.activation_completed = true;
        self.clear_current_batch();
        self.batches = vec![];
    }

    #[inline]
    fn batch_id(&self, region_id: u64) -> usize {
        Self::batch_id_for(region_id, self.batch_count)
    }

    #[inline]
    fn current_batch_contains_peer(&self, region_id: u64) -> bool {
        self.current_batch
            .and_then(|batch_id| self.batches.get(batch_id))
            .is_some_and(|batch| batch.contains(&region_id))
    }

    pub(crate) fn mark_peer_connected(&mut self, region_id: u64) -> bool {
        if !self.current_batch_contains_peer(region_id) {
            return false;
        }
        self.current_batch_connected_peers.insert(region_id)
    }

    pub(crate) fn remove_peer(&mut self, region_id: u64) -> bool {
        if !self.is_tracking() {
            return false;
        }
        let batch_id = self.batch_id(region_id);
        let removed_from_batch = self
            .batches
            .get_mut(batch_id)
            .is_some_and(|batch| batch.remove(&region_id));
        if self.current_batch == Some(batch_id) {
            let removed_from_current = self
                .current_batch_pending_activation_peers
                .remove(&region_id)
                || self.current_batch_connected_peers.remove(&region_id);
            return removed_from_batch || removed_from_current;
        }
        removed_from_batch
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartupBatchAdvanceReason {
    AllConnected,
    ConnectedThreshold,
    WaitTimeout,
}

impl StartupBatchAdvanceReason {
    #[inline]
    fn as_str(self) -> &'static str {
        match self {
            Self::AllConnected => "all_connected",
            Self::ConnectedThreshold => "connected_threshold",
            Self::WaitTimeout => "wait_timeout",
        }
    }
}

pub(crate) struct RaftContext {
    pub(crate) global: GlobalContext,
    pub(crate) apply_msgs: ApplyMsgs,
    pub(crate) persist: PersistBatch,
    pub(crate) current_time: Option<Timespec>,
    pub(crate) raft_metrics: RaftMetrics,
    pub(crate) cfg: Config,
    pub(crate) peer_tick_schedule_updates: Vec<PeerTickScheduleUpdate>,
    pub(crate) cfg_tracker: Tracker<Config>,
}

pub(crate) struct PeerTickScheduleUpdate {
    pub(crate) region_id: u64,
    pub(crate) cold: bool,
    pub(crate) cold_read_timeout_after: Option<Duration>,
    pub(crate) cold_leader_probe_task: Option<ColdLeaderProbeTask>,
}

// There is only one StoreContext owned by the main raft worker.
pub(crate) struct StoreContext {
    pub(crate) raft_ctx: RaftContext,
    pub(crate) peers: Vec<HashMap<u64, PeerStates>>,
    active_tick_regions: Vec<HashSet<u64>>,
    pub(crate) store_meta: Arc<Mutex<StoreMeta>>,
    pub(crate) startup_batch_state: StartupBatchState,
}

pub(crate) const PEER_SEGMENTS: usize = 128;

impl StoreContext {
    pub(crate) fn new(
        raft_ctx: RaftContext,
        store_meta: Arc<Mutex<StoreMeta>>,
        startup_batch_state: StartupBatchState,
    ) -> StoreContext {
        StoreContext {
            active_tick_regions: vec![HashSet::new(); PEER_SEGMENTS],
            raft_ctx,
            peers: vec![HashMap::new(); PEER_SEGMENTS],
            store_meta,
            startup_batch_state,
        }
    }

    pub(crate) fn try_get_peer(&self, region_id: u64) -> Option<PeerStates> {
        self.peers[Self::region_idx(region_id)]
            .get(&region_id)
            .cloned()
    }

    pub(crate) fn get_peer(&self, region_id: u64) -> PeerStates {
        self.peers[Self::region_idx(region_id)]
            .get(&region_id)
            .unwrap()
            .clone()
    }

    pub(crate) fn insert_peer(&mut self, region_id: u64, peer_state: PeerStates) {
        let idx = Self::region_idx(region_id);
        self.peers[idx].insert(region_id, peer_state);
        self.active_tick_regions[idx].insert(region_id);
    }

    pub(crate) fn remove_peer(&mut self, region_id: u64) {
        let idx = Self::region_idx(region_id);
        self.peers[idx].remove(&region_id);
        self.active_tick_regions[idx].remove(&region_id);
    }

    pub(crate) fn active_tick_regions(&self, segment: usize) -> &HashSet<u64> {
        &self.active_tick_regions[segment]
    }

    fn active_tick_region_ids(&self) -> Vec<u64> {
        self.active_tick_regions
            .iter()
            .flat_map(|segment| segment.iter().copied())
            .collect()
    }

    pub(crate) fn set_peer_regular_tick(&mut self, region_id: u64, active: bool) {
        let idx = Self::region_idx(region_id);
        if active {
            self.active_tick_regions[idx].insert(region_id);
        } else {
            self.active_tick_regions[idx].remove(&region_id);
        }
    }

    fn region_idx(region_id: u64) -> usize {
        crc32c::crc32c(&region_id.to_le_bytes()) as usize % PEER_SEGMENTS
    }
}

impl Deref for StoreContext {
    type Target = RaftContext;

    fn deref(&self) -> &Self::Target {
        &self.raft_ctx
    }
}

impl DerefMut for StoreContext {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.raft_ctx
    }
}

impl RaftContext {
    pub(crate) fn new(global: GlobalContext) -> Self {
        let cfg = global.cfg.value().clone();
        let cfg_tracker = global.cfg.clone().tracker("raft-context".to_string());
        Self {
            global,
            apply_msgs: ApplyMsgs { msgs: vec![] },
            persist: PersistBatch::new(),
            current_time: None,
            raft_metrics: RaftMetrics::new(cfg.waterfall_metrics),
            cfg,
            peer_tick_schedule_updates: vec![],
            cfg_tracker,
        }
    }

    pub fn maybe_refresh_raft_config(&mut self) {
        if let Some(cfg) = self.cfg_tracker.any_new() {
            self.cfg = cfg.clone();
        }
    }

    pub fn handle_stale_msg(
        &mut self,
        msg: &RaftMessage,
        cur_epoch: RegionEpoch,
        target_region: Option<metapb::Region>,
    ) {
        let region_id = msg.get_region_id();
        let from_peer = msg.get_from_peer();
        let to_peer = msg.get_to_peer();
        let msg_type = msg.get_message().get_msg_type();
        let tag = PeerTag::new(
            self.store_id(),
            RegionIdVer::new(region_id, cur_epoch.get_version()),
        );

        info!(
            "raft message is stale, tell to gc";
            "region" => tag,
            "current_region_epoch" => ?cur_epoch,
            "msg_type" => ?msg_type,
        );

        self.raft_metrics.message_dropped.stale_msg.inc();

        let mut gc_msg = RaftMessage::default();
        gc_msg.set_region_id(region_id);
        gc_msg.set_from_peer(to_peer.clone());
        gc_msg.set_to_peer(from_peer.clone());
        gc_msg.set_region_epoch(cur_epoch);
        if let Some(r) = target_region {
            gc_msg.set_merge_target(r);
        } else {
            gc_msg.set_is_tombstone(true);
        }
        if let Err(e) = self.global.trans.send(gc_msg) {
            error!(?e;
                "send gc message failed";
                "tag" => tag,
            );
        }
    }

    pub(crate) fn store_id(&self) -> u64 {
        self.global.store.get_id()
    }

    /// Removes a dependency after preceding IO and the current batch persist.
    ///
    /// The snapshot or tombstone that releases the dependency must already be
    /// prepared in this batch or submitted to IO. An empty batch is an ordering
    /// fence for an already independent peer. A pending snapshot alone is not
    /// enough to release the dependency.
    pub(super) fn defer_remove_dependent(&mut self, release: DependencyRelease) {
        self.persist.defer_remove_dependent(release);
    }
}

pub(crate) struct StoreFsm {
    pub(crate) start_time: Option<Timespec>,
    pub(crate) receiver: Receiver<StoreMsg>,
    pub(crate) ticker: Ticker,
    pub(crate) last_tick: Instant,
    pub(crate) tick_millis: u64,
    last_unreachable_report: HashMap<u64, Instant>,
    pub(crate) stopped: bool,
}

impl StoreFsm {
    pub fn new(receiver: Receiver<StoreMsg>, cfg: &Config) -> Self {
        Self {
            start_time: None,
            receiver,
            ticker: Ticker::new_store(cfg),
            last_tick: Instant::now(),
            tick_millis: cfg.raft_base_tick_interval.as_millis(),
            last_unreachable_report: HashMap::new(),
            stopped: false,
        }
    }
}

#[derive(Debug, PartialEq)]
enum CheckMsgStatus {
    // The message is the first message to an existing peer.
    FirstRequest,
    // The message can be dropped silently
    DropMsg,
    // Try to create the peer
    NewPeer,
    // Try to create the peer which is the first one of this region on local store.
    NewPeerFirst,
}

pub(crate) struct StoreMsgHandler<'a> {
    store: &'a mut StoreFsm,
    pub(crate) ctx: &'a mut StoreContext,
}

impl<'a> StoreMsgHandler<'a> {
    pub(crate) fn new(store: &'a mut StoreFsm, ctx: &'a mut StoreContext) -> StoreMsgHandler<'a> {
        Self { store, ctx }
    }

    pub(crate) fn handle_msg(&mut self, msg: StoreMsg) -> Option<u64> {
        let event_started_at = Instant::now_coarse();
        let mut apply_region = None;
        match msg {
            StoreMsg::Tick => self.on_tick(),
            StoreMsg::Start { store } => self.start(store),
            StoreMsg::StoreUnreachable { store_id } => self.on_store_unreachable(store_id),
            StoreMsg::GenerateEngineChangeSet(cs, cb) => {
                self.on_generate_engine_meta_change(cs, cb);
            }
            StoreMsg::ProposeEngineChangeSet {
                region_id,
                cs,
                expected_region_epoch,
                callback,
            } => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_propose_engine_change_set(region_id, cs, expected_region_epoch, callback);
            }
            StoreMsg::RaftMessage(msg) => {
                tikv_util::set_current_region_thread_local(msg.region_id);
                self.on_raft_message(msg)
            }
            StoreMsg::SnapshotReady(region_id) => {
                tikv_util::set_current_region_thread_local(region_id);
                apply_region = self.on_snapshot_ready(region_id);
            }
            StoreMsg::GetRegionsInRange {
                start,
                end,
                callback,
            } => {
                self.on_get_regions_in_range(start, end, callback);
            }
            StoreMsg::GetRegionById {
                region_id,
                callback,
            } => {
                self.on_get_region_by_id(region_id, callback);
            }
            StoreMsg::ApplyResult { region_id, peer_id } => {
                tikv_util::set_current_region_thread_local(region_id);
                apply_region = self.on_apply_result(region_id, peer_id);
            }
            StoreMsg::PeerStartupActivated(region_id) => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_peer_startup_activated(region_id);
            }
            StoreMsg::PeerStartupConnected(region_id) => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_peer_startup_connected(region_id);
            }
            StoreMsg::DependentsEmpty(region_id) => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_dependents_empty(region_id);
            }
            #[cfg(any(test, feature = "testexport"))]
            StoreMsg::DestroyPeerForTest {
                region_id,
                callback,
            } => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_destroy_peer(region_id, None);
                callback();
            }
            StoreMsg::PrepareMerge {
                region_id,
                req,
                callback,
            } => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_prepare_merge_request(region_id, req, callback);
            }
            StoreMsg::CheckMerge(region_id) => {
                tikv_util::set_current_region_thread_local(region_id);
                self.on_check_merge(region_id);
            }
            StoreMsg::LatencyInspect {
                factor,
                send_time,
                ttl,
                mut inspector,
            } => {
                let elapsed = send_time.saturating_elapsed();
                inspector.record_wait_duration(elapsed);
                // Send LatencyInspector to disk_check_scheduler to inspect latency.
                if let Some(scheduler) = self.ctx.global.disk_check_schedulers.get(&(factor as u8))
                {
                    if let Err(e) = scheduler.schedule(DiskCheckTask::InspectLatency {
                        start_ts: Instant::now(),
                        ttl: ttl.saturating_sub(elapsed),
                        inspector,
                    }) {
                        warn!(
                            "failed to schedule disk check task";
                            "error" => ?e,
                            "factor" => ?factor,
                            "store_id" => self.ctx.store_id()
                        );
                    }
                } else {
                    debug!(
                        "invalid or uninialized factor for inspector, factor: {:?}",
                        factor
                    );
                }
            }
            StoreMsg::Stop => {
                self.store.stopped = true;
            }
            #[cfg(any(test, feature = "testexport"))]
            StoreMsg::QueryColdPeerStates {
                region_ids,
                callback,
            } => {
                let mut snapshot = ColdPeerStateSnapshot::default();
                for peer_state in self.ctx.peers.iter().flat_map(|peers| peers.values()) {
                    let peer_fsm = peer_state.peer_fsm.lock().unwrap();
                    if !region_ids.contains(&peer_fsm.region_id()) {
                        continue;
                    }
                    snapshot.peer_count += 1;
                    let state = match peer_fsm.peer.cold_state() {
                        ColdPeerState::Cold => {
                            snapshot.cold_count += 1;
                            continue;
                        }
                        ColdPeerState::Regular => {
                            snapshot.regular_count += 1;
                            ColdPeerStateKind::Regular
                        }
                        ColdPeerState::TempRegular => {
                            snapshot.temp_regular_count += 1;
                            ColdPeerStateKind::TempRegular
                        }
                    };
                    snapshot.non_cold_peers.push(NonColdPeerState {
                        region_id: peer_fsm.region_id(),
                        peer_id: peer_fsm.peer_id(),
                        state,
                    });
                }
                callback(snapshot);
            }
            #[cfg(feature = "testexport")]
            StoreMsg::QueryPeerMemory {
                region_id,
                callback,
            } => {
                let snapshot = self.ctx.try_get_peer(region_id).map(|states| {
                    let fsm = states.peer_fsm.lock().unwrap();
                    let applier = states.applier.lock().unwrap();
                    let tasks = states.apply_task_state.lock().unwrap();
                    let (decryption_capacity, apply_bytes) = applier.cold_memory_sample();
                    PeerMemorySnapshot {
                        peer_id: fsm.peer_id(),
                        cold: fsm.peer.is_cold(),
                        apply_idle: !tasks.is_running && tasks.pending_msgs.is_empty(),
                        vec_allocated_bytes: fsm
                            .peer
                            .vec_allocated_bytes()
                            .zip(apply_bytes)
                            .map(|(peer, apply)| peer + apply),
                        encryption_capacity: fsm.peer.encryption_buf.capacity(),
                        decryption_capacity,
                        queues_released: fsm.peer.raft_group.raft.inflight_buffers_size() == 0
                            && tasks.pending_msgs.capacity() == 0
                            && applier.lock_cache.capacity() == 0,
                    }
                });
                callback(snapshot);
            }
            #[cfg(any(test, feature = "testexport"))]
            StoreMsg::PdStoreHeartbeatTick => {
                self.on_pd_heartbeat_tick();
            }
        }
        self.ctx
            .raft_metrics
            .event_time
            .store_msg
            .observe(duration_to_sec(event_started_at.saturating_elapsed()));
        apply_region
    }

    fn on_tick(&mut self) {
        self.store.ticker.update_store_ticker(&self.ctx.cfg);
        self.store.ticker.tick_clock();
        if self.store.ticker.is_on_store_tick(STORE_TICK_PD_HEARTBEAT) {
            let started_at = Instant::now_coarse();
            self.on_pd_heartbeat_tick();
            self.ctx
                .raft_metrics
                .event_time
                .pd_store_heartbeat
                .observe(duration_to_sec(started_at.saturating_elapsed()));
        }
        if self
            .store
            .ticker
            .is_on_store_tick(STORE_TICK_UPDATE_GC_SAFE_POINT)
        {
            let started_at = Instant::now_coarse();
            self.on_update_gc_safe_point();
            self.ctx
                .raft_metrics
                .event_time
                .update_gc_safe_point
                .observe(duration_to_sec(started_at.saturating_elapsed()));
        }
        if self.store.ticker.is_on_store_tick(STORE_TICK_LOCAL_FILE_GC) {
            let started_at = Instant::now_coarse();
            self.on_local_file_gc();
            self.ctx
                .raft_metrics
                .event_time
                .local_file_gc
                .observe(duration_to_sec(started_at.saturating_elapsed()));
        }
        if self.ctx.cfg.aux_worker_count > 0 {
            let _ = self
                .ctx
                .global
                .pd_scheduler
                .schedule(PdTask::UpdateRaftCpuUtil);
        }
        self.check_startup_batch_timeout();
    }

    fn update_startup_batch_metrics(&self) {
        let state = &self.ctx.startup_batch_state;
        STARTUP_BATCH_LOADED_PEERS_GAUGE.set(state.local_peer_count as i64);
        STARTUP_BATCH_ENABLED_GAUGE.set(state.enabled as i64);
        STARTUP_BATCH_CURRENT_BATCH_GAUGE.set(state.current_batch().map_or(-1, |id| id as i64));
        STARTUP_BATCH_CURRENT_BATCH_PEERS_GAUGE.set(state.current_batch_size() as i64);
        STARTUP_BATCH_CURRENT_BATCH_CONNECTED_PEERS_GAUGE
            .set(state.current_batch_connected_count() as i64);
    }

    fn mark_startup_activation_completed(&mut self) {
        if !self.ctx.startup_batch_state.activation_completed {
            self.ctx.startup_batch_state.mark_activation_completed();
        }
        self.update_startup_batch_metrics();
        if GLOBAL_SERVER_READINESS
            .startup_peer_activation_completed
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            info!("ServerReadiness: Startup peer activation batches are fully activated");
        }
    }

    fn start_all_loaded_peers(&mut self) {
        for peer_map in &self.ctx.peers {
            for region_id in peer_map.keys() {
                self.ctx.global.router.send(*region_id, PeerMsg::Start);
            }
        }
    }

    fn activate_next_startup_batch(&mut self) {
        let Some(batch_id) = self.ctx.startup_batch_state.next_batch_to_activate() else {
            self.mark_startup_activation_completed();
            return;
        };
        let has_following_batch = self
            .ctx
            .startup_batch_state
            .has_pending_batch_after(batch_id);
        let wait_timeout = has_following_batch.then_some(self.ctx.cfg.startup_batch_wait_timeout());
        let activated_peer_count = self.ctx.startup_batch_state.batch_peer_ids(batch_id).len();
        self.ctx
            .startup_batch_state
            .start_batch(batch_id, wait_timeout);
        self.update_startup_batch_metrics();
        info!(
            "activate startup peer batch";
            "store_id" => self.ctx.store_id(),
            "batch_id" => batch_id,
            "batch_peers" => activated_peer_count,
            "local_peer_count" => self.ctx.startup_batch_state.local_peer_count,
            "wait_timeout" => wait_timeout.map(|timeout| timeout.as_millis() as u64),
            "final_batch" => !has_following_batch,
        );
        let mut peer_ids = self
            .ctx
            .startup_batch_state
            .batch_peer_ids(batch_id)
            .iter()
            .copied()
            .collect::<Vec<_>>();
        // Start peers in order by region id.
        peer_ids.sort();
        for &region_id in &peer_ids {
            if let Some(peer) = self.ctx.try_get_peer(region_id) {
                if peer.startup_state.activate() {
                    self.ctx.global.router.send(region_id, PeerMsg::Start);
                }
            }
        }
    }

    fn current_startup_batch_advance_reason(
        &self,
        now: Instant,
        allow_timeout: bool,
    ) -> Option<StartupBatchAdvanceReason> {
        self.ctx.startup_batch_state.current_batch_started_at()?;
        if self
            .ctx
            .startup_batch_state
            .current_batch_has_all_peers_connected()
        {
            return Some(StartupBatchAdvanceReason::AllConnected);
        }
        if self
            .ctx
            .startup_batch_state
            .current_batch_meets_connected_threshold(
                self.ctx.cfg.startup_batch_connected_threshold_percent,
            )
        {
            return Some(StartupBatchAdvanceReason::ConnectedThreshold);
        }
        if allow_timeout
            && self
                .ctx
                .startup_batch_state
                .current_batch_deadline()
                .is_some_and(|deadline| now >= deadline)
        {
            return Some(StartupBatchAdvanceReason::WaitTimeout);
        }
        None
    }

    fn advance_current_startup_batch(&mut self, reason: StartupBatchAdvanceReason) {
        let batch_id = self.ctx.startup_batch_state.current_batch().unwrap();
        let batch_size = self.ctx.startup_batch_state.current_batch_size();
        let connected_peers = self.ctx.startup_batch_state.current_batch_connected_count();
        let wait_duration = self
            .ctx
            .startup_batch_state
            .current_batch_started_at()
            .map(|started_at| started_at.saturating_elapsed())
            .unwrap_or_default();
        if reason == StartupBatchAdvanceReason::WaitTimeout {
            STARTUP_BATCH_TIMEOUT_COUNTER.inc();
        }
        STARTUP_BATCH_WAIT_DURATION_HISTOGRAM.observe(duration_to_sec(wait_duration));
        match reason {
            StartupBatchAdvanceReason::ConnectedThreshold => info!(
                "startup peer batch reached connected threshold";
                "store_id" => self.ctx.store_id(),
                "batch_id" => batch_id,
                "batch_peers" => batch_size,
                "connected_peers" => connected_peers,
                "remaining_peers" => batch_size.saturating_sub(connected_peers),
                "wait_duration" => ?wait_duration,
                "reason" => reason.as_str(),
                "threshold_percent" => self
                    .ctx
                    .cfg
                    .startup_batch_connected_threshold_percent,
            ),
            StartupBatchAdvanceReason::AllConnected => info!(
                "startup peer batch completed";
                "store_id" => self.ctx.store_id(),
                "batch_id" => batch_id,
                "batch_peers" => batch_size,
                "connected_peers" => connected_peers,
                "remaining_peers" => batch_size.saturating_sub(connected_peers),
                "wait_duration" => ?wait_duration,
                "reason" => reason.as_str(),
            ),
            StartupBatchAdvanceReason::WaitTimeout => info!(
                "startup peer batch timed out";
                "store_id" => self.ctx.store_id(),
                "batch_id" => batch_id,
                "batch_peers" => batch_size,
                "connected_peers" => connected_peers,
                "remaining_peers" => batch_size.saturating_sub(connected_peers),
                "wait_duration" => ?wait_duration,
                "reason" => reason.as_str(),
            ),
        }
        self.ctx.startup_batch_state.clear_current_batch();
        self.update_startup_batch_metrics();
        self.activate_next_startup_batch();
    }

    fn maybe_progress_startup_batch(&mut self, now: Instant) {
        if !self.ctx.startup_batch_state.is_tracking() {
            return;
        }
        let Some(batch_id) = self.ctx.startup_batch_state.current_batch() else {
            return;
        };
        if !self
            .ctx
            .startup_batch_state
            .current_batch_is_fully_activated()
        {
            self.update_startup_batch_metrics();
            return;
        }

        let wait_timeout = self.ctx.startup_batch_state.current_batch_wait_timeout();
        if self
            .ctx
            .startup_batch_state
            .current_batch_started_at()
            .is_none()
        {
            self.ctx.startup_batch_state.arm_current_batch_wait(now);
            info!(
                "startup peer batch fully activated";
                "store_id" => self.ctx.store_id(),
                "batch_id" => batch_id,
                "batch_peers" => self.ctx.startup_batch_state.current_batch_size(),
                "final_batch" => wait_timeout.is_none(),
            );
            self.update_startup_batch_metrics();
        }

        if wait_timeout.is_none() {
            info!(
                "startup peer activation reached final batch";
                "store_id" => self.ctx.store_id(),
                "batch_id" => batch_id,
            );
            self.mark_startup_activation_completed();
            return;
        }

        let Some(reason) = self.current_startup_batch_advance_reason(now, false) else {
            return;
        };
        self.advance_current_startup_batch(reason);
    }

    fn on_peer_startup_activated(&mut self, region_id: u64) {
        if !self.ctx.startup_batch_state.is_tracking() {
            return;
        }
        if !self.ctx.startup_batch_state.mark_peer_activated(region_id) {
            return;
        }
        self.maybe_progress_startup_batch(Instant::now());
    }

    fn on_peer_startup_connected(&mut self, region_id: u64) {
        if !self.ctx.startup_batch_state.is_tracking() {
            return;
        }
        if !self.ctx.startup_batch_state.mark_peer_connected(region_id) {
            self.update_startup_batch_metrics();
            return;
        }
        self.maybe_progress_startup_batch(Instant::now());
    }

    fn check_startup_batch_timeout(&mut self) {
        if !self.ctx.startup_batch_state.is_tracking() {
            return;
        }
        let now = Instant::now();
        let Some(reason) = self.current_startup_batch_advance_reason(now, true) else {
            return;
        };
        self.advance_current_startup_batch(reason);
    }

    fn check_store_is_busy_on_apply(
        &self,
        start_ts_sec: u32,
        region_count: u64,
        busy_apply_peers_count: u64,
        completed_apply_peers_count: Option<u64>,
    ) -> bool {
        STORE_BUSY_ON_APPLY_REGIONS_GAUGE_VEC
            .busy_apply_peers
            .set(busy_apply_peers_count as i64);
        STORE_BUSY_ON_APPLY_REGIONS_GAUGE_VEC
            .completed_apply_peers
            .set(completed_apply_peers_count.unwrap_or_default() as i64);
        // No need to check busy status if there are no regions.
        if completed_apply_peers_count.is_none() || region_count == 0 {
            return false;
        }
        let completed_apply_peers_count = completed_apply_peers_count.unwrap();
        let during_check_window = {
            (get_time().sec as u32).saturating_sub(start_ts_sec)
                <= self.ctx.cfg.store_busy_apply_check_window.as_secs() as u32
        };
        // If the store is busy in handling applying logs when starting, it should not
        // be treated as a normal store for balance. Only when the store is
        // almost idle (no more pending regions on applying logs), it can be
        // regarded as the candidate for balancing leaders.
        if during_check_window {
            let completed_target_count = (|| {
                fail_point!("on_mock_store_completed_target_count", |_| 0);
                std::cmp::max(
                    1,
                    STORE_CHECK_COMPLETE_APPLY_REGIONS_PERCENT * region_count / 100,
                )
            })();
            // If the number of regions on completing applying logs does not occupy the
            // majority of regions, the store is regarded as busy.
            if completed_apply_peers_count < completed_target_count {
                debug!("check store is busy on apply";
                    "region_count" => region_count,
                    "completed_apply_peers_count" => completed_apply_peers_count,
                    "completed_target_count" => completed_target_count);
                true
            } else {
                let pending_target_count = std::cmp::min(
                    self.ctx.cfg.min_pending_apply_region_count,
                    region_count.saturating_sub(completed_target_count),
                );
                debug!("check store is busy on apply, has pending peers";
                    "region_count" => region_count,
                    "completed_apply_peers_count" => completed_apply_peers_count,
                    "completed_target_count" => completed_target_count,
                    "pending_target_count" => pending_target_count,
                    "busy_apply_peers_count" => busy_apply_peers_count,
                );
                pending_target_count > 0 && busy_apply_peers_count >= pending_target_count
            }
        } else {
            // Already started for a fairly long time.
            false
        }
    }

    fn store_heartbeat_pd(&mut self) {
        let start_time = self.store.start_time.unwrap().sec as u32;

        let mut stats = pdpb::StoreStats::default();
        stats.set_start_time(start_time);
        stats.set_store_id(self.ctx.store_id());
        stats.set_region_count(self.ctx.store_meta.lock().unwrap().region_map.len() as u32);

        stats.set_bytes_written(self.ctx.global.engine_total_bytes_written.swap(0, SeqCst));
        stats.set_keys_written(self.ctx.global.engine_total_keys_written.swap(0, SeqCst));

        // TODO: set is_busy in stats.
        let completed_apply_peers_count: Option<u64>;
        let busy_apply_peers_count: u64;
        {
            let meta = self.ctx.global.busy_apply_status.lock().unwrap();
            completed_apply_peers_count = meta.completed_apply_peers_count;
            busy_apply_peers_count = meta.busy_apply_peers.len() as u64;
        }

        let busy_on_apply = self.check_store_is_busy_on_apply(
            start_time,
            stats.get_region_count() as u64,
            busy_apply_peers_count,
            completed_apply_peers_count,
        );

        if !busy_on_apply {
            // If the store already passes the check, it should clear the
            // `completed_apply_peers_count` to skip the check next time.
            if completed_apply_peers_count.is_some() {
                let mut meta = self.ctx.global.busy_apply_status.lock().unwrap();
                meta.completed_apply_peers_count = None;
                meta.busy_apply_peers.clear();
            }

            if GLOBAL_SERVER_READINESS
                .raft_peers_caught_up
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                // Log when the server readiness condition changes.
                info!("ServerReadiness: Raft pending peers have caught up applying logs");
            }
        }
        stats.set_is_busy(busy_on_apply);
        STORE_PROCESS_BUSY_GAUGE_VEC
            .applystore_busy
            .set(busy_on_apply as i64);

        let store_info = StoreInfo {
            kv_engine: self.ctx.global.engines.kv.clone(),
            rf_engine: self.ctx.global.engines.raft.clone(),
            capacity: self.ctx.cfg.capacity.0,
        };

        let task = PdTask::StoreHeartbeat {
            stats,
            store_info,
            send_detailed_report: false,
        };
        if let Err(e) = self.ctx.global.pd_scheduler.schedule(task) {
            error!("notify pd failed";
                "store_id" => self.ctx.store_id(),
                "err" => ?e
            );
        }
    }

    fn on_pd_heartbeat_tick(&mut self) {
        fail_point!("on_store_pd_heartbeat_tick");
        self.store_heartbeat_pd();
        self.store.ticker.schedule_store(STORE_TICK_PD_HEARTBEAT);
    }

    fn on_update_gc_safe_point(&mut self) {
        fail_point!("on_update_gc_safe_point");
        if let Err(e) = self
            .ctx
            .global
            .pd_scheduler
            .schedule(PdTask::UpdateGcSafePoint)
        {
            error!("update GC safe point failed";
                "store_id" => self.ctx.store_id(),
                "err" => ?e
            );
        }
        self.store
            .ticker
            .schedule_store(STORE_TICK_UPDATE_GC_SAFE_POINT);
    }

    fn on_local_file_gc(&mut self) {
        fail_point!("on_local_file_gc");
        if let Err(e) = self.ctx.global.gc_scheduler.schedule(GcTask::Gc) {
            error!("local file gc failed";
                "store_id" => self.ctx.store_id(),
                "err" => ?e
            );
        }
        self.store.ticker.schedule_store(STORE_TICK_LOCAL_FILE_GC);
    }

    fn start(&mut self, store: metapb::Store) {
        if self.store.start_time.is_some() {
            panic!("store unable to start again");
        }
        assert_eq!(self.ctx.store_id(), store.id);
        self.store.start_time = Some(get_time());
        self.store_heartbeat_pd();
        self.store.ticker.schedule_store(STORE_TICK_PD_HEARTBEAT);
        self.store
            .ticker
            .schedule_store(STORE_TICK_UPDATE_GC_SAFE_POINT);
        self.store.ticker.schedule_store(STORE_TICK_LOCAL_FILE_GC);
        self.update_startup_batch_metrics();
        if !self.ctx.startup_batch_state.enabled {
            let disabled_reason = if self.ctx.startup_batch_state.batch_count <= 1 {
                "computed startup_batch_count <= 1"
            } else {
                "local peer count does not exceed threshold"
            };
            info!(
                "startup peer batching disabled";
                "store_id" => self.ctx.store_id(),
                "local_peer_count" => self.ctx.startup_batch_state.local_peer_count,
                "startup_peer_per_batch" => self.ctx.cfg.startup_peer_per_batch,
                "startup_batch_count" => self.ctx.startup_batch_state.batch_count,
                "startup_batch_region_threshold" => self.ctx.cfg.startup_batch_region_threshold,
                "startup_batch_connected_threshold_percent" => self
                    .ctx
                    .cfg
                    .startup_batch_connected_threshold_percent,
                "reason" => disabled_reason,
            );
            self.start_all_loaded_peers();
            self.mark_startup_activation_completed();
            return;
        }

        info!(
            "startup peer batching enabled";
            "store_id" => self.ctx.store_id(),
            "local_peer_count" => self.ctx.startup_batch_state.local_peer_count,
            "startup_peer_per_batch" => self.ctx.cfg.startup_peer_per_batch,
            "startup_batch_count" => self.ctx.startup_batch_state.batch_count,
            "startup_batch_region_threshold" => self.ctx.cfg.startup_batch_region_threshold,
            "startup_batch_connected_threshold_percent" => self
                .ctx
                .cfg
                .startup_batch_connected_threshold_percent,
            "startup_batch_wait_timeout" => self.ctx.cfg.startup_batch_wait_timeout().as_millis() as u64,
        );
        self.activate_next_startup_batch();
    }

    fn on_store_unreachable(&mut self, store_id: u64) {
        let now = Instant::now();
        if self
            .store
            .last_unreachable_report
            .get(&store_id)
            .map_or(UNREACHABLE_BACKOFF, |t| now.saturating_duration_since(*t))
            < UNREACHABLE_BACKOFF
        {
            return;
        }
        info!(
            "broadcasting unreachable";
            "store_id" => self.ctx.store_id(),
            "unreachable_store_id" => store_id,
        );
        self.store.last_unreachable_report.insert(store_id, now);
        let active_region_ids = self.ctx.active_tick_region_ids();
        let store_meta = self.ctx.store_meta.lock().unwrap();
        let affected_regions =
            active_region_ids
                .into_iter()
                .filter(|id| {
                    store_meta.region_map.regions.get(id).is_some_and(|region| {
                        region.get_peers().iter().any(|p| p.store_id == store_id)
                    })
                })
                .collect::<Vec<_>>();
        drop(store_meta);
        for id in affected_regions {
            // Cold peers are already excluded by the active tick set.
            self.ctx.global.router.report_unreachable(id, store_id);
        }
    }

    /// Checks if the message is targeting a stale peer.
    fn check_msg(&mut self, msg: &RaftMessage) -> Result<CheckMsgStatus> {
        let region_id = msg.get_region_id();
        let from_epoch = msg.get_region_epoch();
        let msg_type = msg.get_message().get_msg_type();
        let from_store_id = msg.get_from_peer().get_store_id();
        let to_peer_id = msg.get_to_peer().get_id();

        // Check if the target peer is tombstone.
        let local_state = match load_last_peer_state(&self.ctx.global.engines.raft, to_peer_id) {
            Some(state) => state,
            None => return Ok(CheckMsgStatus::NewPeerFirst),
        };
        let tag = PeerTag::new(
            self.ctx.store_id(),
            RegionIdVer::new(
                region_id,
                local_state.get_region().get_region_epoch().get_version(),
            ),
        );
        if local_state.get_state() != PeerState::Tombstone {
            // Maybe split, but not registered yet.
            if !util::is_first_message(msg.get_message()) {
                return Err(box_err!(
                    "[region {}] region not exist but not tombstone: {:?}",
                    tag,
                    local_state
                ));
            }
            info!(
                "region doesn't exist yet, wait for it to be split";
                "region" => tag
            );
            return Ok(CheckMsgStatus::FirstRequest);
        }
        debug!(
            "region is in tombstone state";
            "region" => tag,
            "region_local_state" => ?local_state,
        );
        let region = local_state.get_region();
        let region_epoch = region.get_region_epoch();
        if local_state.has_merge_state() {
            info!(
                "merged peer receives a stale message";
                "region" => tag,
                "current_region_epoch" => ?region_epoch,
                "msg_type" => ?msg_type,
            );

            let merge_target = if let Some(peer) = find_peer(region, from_store_id) {
                // Maybe the target is promoted from learner to voter, but the follower
                // doesn't know it. So we only compare peer id.
                if peer.get_id() < msg.get_from_peer().get_id() {
                    panic!(
                        "peer id increased after region is merged, message peer id {}, local peer id {}, region {:?}",
                        msg.get_from_peer().get_id(),
                        peer.get_id(),
                        region
                    );
                }
                // Let stale peer decides whether it should wait for merging or just remove
                // itself.
                Some(local_state.get_merge_state().get_target().to_owned())
            } else {
                // If a peer is isolated before prepare_merge and conf remove, it should just
                // remove itself.
                None
            };
            self.ctx
                .handle_stale_msg(msg, region_epoch.clone(), merge_target);
            return Ok(CheckMsgStatus::DropMsg);
        }
        // The region in this peer is already destroyed
        if util::is_epoch_stale(from_epoch, region_epoch) {
            info!(
                "tombstone peer receives a stale message";
                "region" => tag,
                "from_region_epoch" => ?from_epoch,
                "current_region_epoch" => ?region_epoch,
                "msg_type" => ?msg_type,
            );
            if find_peer(region, from_store_id).is_none() {
                self.ctx.handle_stale_msg(msg, region_epoch.clone(), None);
            } else {
                let mut need_gc_msg = util::is_vote_msg(msg.get_message());
                if msg.has_extra_msg() {
                    // A learner can't vote so it sends the check-stale-peer msg to others to find
                    // out whether it is removed due to conf change or merge.
                    need_gc_msg |=
                        msg.get_extra_msg().get_type() == ExtraMessageType::MsgCheckStalePeer;
                    // For backward compatibility
                    need_gc_msg |=
                        msg.get_extra_msg().get_type() == ExtraMessageType::MsgRegionWakeUp;
                }
                if need_gc_msg {
                    let mut send_msg = RaftMessage::default();
                    send_msg.set_region_id(region_id);
                    send_msg.set_from_peer(msg.get_to_peer().clone());
                    send_msg.set_to_peer(msg.get_from_peer().clone());
                    send_msg.set_region_epoch(region_epoch.clone());
                    let extra_msg = send_msg.mut_extra_msg();
                    extra_msg.set_type(ExtraMessageType::MsgCheckStalePeerResponse);
                    extra_msg.set_check_peers(region.get_peers().into());
                    if let Err(e) = self.ctx.global.trans.send(send_msg) {
                        error!(?e;
                            "send check stale peer response message failed";
                            "region" => tag,
                        );
                    }
                }
            }

            return Ok(CheckMsgStatus::DropMsg);
        }
        // A tombstone peer may not apply the conf change log which removes itself.
        // In this case, the local epoch is stale and the local peer can be found from
        // region. We can compare the local peer id with to_peer_id to verify
        // whether it is correct to create a new peer.
        if let Some(local_peer_id) = find_peer(region, self.ctx.store_id()).map(|r| r.get_id()) {
            if to_peer_id <= local_peer_id {
                self.ctx
                    .raft_metrics
                    .message_dropped
                    .region_tombstone_peer
                    .inc();
                info!(
                    "tombstone peer receives a stale message, local_peer_id >= to_peer_id in msg";
                    "tag" => tag,
                    "local_peer_id" => local_peer_id,
                    "to_peer_id" => to_peer_id,
                    "msg_type" => ?msg_type
                );
                return Ok(CheckMsgStatus::DropMsg);
            }
        }
        Ok(CheckMsgStatus::NewPeer)
    }

    fn on_raft_message(&mut self, msg: RaftMessage) {
        let region_id = msg.get_region_id();
        if let Some(black_list) = self.ctx.store_meta.lock().unwrap().black_list.as_ref() {
            if black_list.is_region_blocked(region_id) {
                debug!("region {} blocked by black list", region_id);
                return;
            }
            if let Some(keyspace_id) = ApiV2::get_u32_keyspace_id_by_key(msg.get_start_key()) {
                if black_list.is_keyspace_blocked(keyspace_id) {
                    debug!("keyspace {} blocked by black list", keyspace_id);
                    return;
                }
            }
            if let Some((keyspace_id, table_id)) = ApiV2::get_keyspace_table_id(msg.get_start_key())
            {
                if black_list.is_table_blocked(keyspace_id, table_id) {
                    debug!("table {} blocked by black list", table_id);
                    return;
                }
            }
        }
        let region_epoch = msg.get_region_epoch();
        let tag = PeerTag::new(
            self.ctx.store_id(),
            RegionIdVer::new(region_id, region_epoch.version),
        );
        info!("{} store handle raft message {}", tag, MsgDebug(&msg));

        if msg.get_to_peer().get_store_id() != self.ctx.store_id() {
            warn!(
                "store not match, ignore it";
                "to_store_id" => msg.get_to_peer().get_store_id(),
                "tag" => tag,
            );
            return;
        }
        if !msg.has_region_epoch() {
            error!(
                "missing epoch in raft message, ignore it";
                "tag" => tag,
            );
            return;
        }
        if msg.get_is_tombstone() || msg.has_merge_target() {
            // Target tombstone peer doesn't exist, so ignore it.
            return;
        }
        let check_msg_result = self.check_msg(&msg);
        if let Err(err) = check_msg_result {
            error!("{} failed to check message err:{:?}", tag, err);
            return;
        }
        let check_msg_status = check_msg_result.unwrap();
        let is_first_request = match check_msg_status {
            CheckMsgStatus::DropMsg => return,
            CheckMsgStatus::FirstRequest => true,
            CheckMsgStatus::NewPeer | CheckMsgStatus::NewPeerFirst => {
                if self.maybe_create_peer(
                    region_id,
                    region_epoch.clone(),
                    &msg,
                    check_msg_status == CheckMsgStatus::NewPeerFirst,
                ) {
                    // Peer created, send the message again.
                    // It is safe to forcedly send this triggering message, as it does not represent
                    // new un-admitted memory pressure.
                    self.ctx.global.router.force_send_raft_msg(msg);
                    return;
                }
                // Can't create peer, see if we should keep this message
                util::is_first_message(msg.get_message())
            }
        };
        if is_first_request {
            let mut store_meta = self.ctx.store_meta.lock().unwrap();
            // To void losing messages, either put it to pending_msg or force send.
            if !store_meta.region_map.regions.contains_key(&region_id) {
                // Save one pending message for a peer is enough, remove
                // the previous pending message of this peer
                store_meta
                    .pending_msgs
                    .swap_remove_front(|m| m.get_to_peer() == msg.get_to_peer());

                store_meta.pending_msgs.push(msg);
            } else {
                // It is safe to forcedly send this triggering message, as it does not represent
                // new un-admitted memory pressure.
                self.ctx.global.router.force_send_raft_msg(msg);
            }
        }
    }

    fn on_generate_engine_meta_change(&self, change_set: kvenginepb::ChangeSet, cb: Callback) {
        debug!("store on generate engine meta change {:?}", &change_set);
        // GenerateEngineMetaChange message is first sent to store handler,
        // Then send it to the router to create a raft log then propose this log,
        // replicate to followers.
        let id = change_set.get_shard_id();
        // GenerateEngineChangeSet callers wait for the callback, so delivery
        // failures must be reported instead of being silently dropped.
        self.ctx
            .global
            .router
            .send_engine_change_set(id, change_set, cb);
    }

    fn on_propose_engine_change_set(
        &mut self,
        region_id: u64,
        change_set: kvenginepb::ChangeSet,
        expected_region_epoch: Option<RegionEpoch>,
        callback: Callback,
    ) {
        if change_set.get_property_key() == kvengine::ENCRYPTION_META_KEY
            && change_set.get_property_value().is_empty()
        {
            let mut resp = kvproto::raft_cmdpb::RaftCmdResponse::default();
            resp.mut_header().mut_error().set_message(format!(
                "region {} empty encryption meta is invalid",
                region_id
            ));
            callback.invoke_with_response(resp);
            return;
        }
        let peer = match self.ctx.try_get_peer(region_id) {
            Some(peer) => peer,
            None => {
                callback.invoke_with_response(crate::store::cmd_resp::new_error(
                    crate::Error::RegionNotFound(region_id, None),
                ));
                return;
            }
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();

        let peer_meta = peer_fsm.peer.peer.clone();
        let region_epoch = expected_region_epoch
            .unwrap_or_else(|| peer_fsm.peer.region().get_region_epoch().clone());
        let term = peer_fsm.peer.term();

        let mut req = RaftCmdRequest::default();
        req.mut_header().set_region_id(region_id);
        req.mut_header().set_peer(peer_meta);
        req.mut_header().set_region_epoch(region_epoch);
        req.mut_header().set_term(term);

        let mut custom_builder = CustomBuilder::new();
        custom_builder.set_change_set(&change_set);
        req.set_custom_request(custom_builder.build());

        let was_cold = peer_fsm.peer.is_cold();
        let raft_ctx = &mut self.ctx.raft_ctx;
        let mut handler = PeerMsgHandler::new(&mut peer_fsm, raft_ctx);
        handler.propose_raft_command(req, TraceContext::default(), callback, None);
        // This Store path bypasses PeerInbox's cold-transition tracking.
        if was_cold && !peer_fsm.peer.is_cold() {
            raft_ctx
                .peer_tick_schedule_updates
                .push(PeerTickScheduleUpdate {
                    region_id,
                    cold: false,
                    cold_read_timeout_after: None,
                    cold_leader_probe_task: None,
                });
        }
    }

    /// If target peer doesn't exist, create it.
    ///
    /// return false to indicate that target peer is in invalid state or
    /// doesn't exist and can't be created.
    fn maybe_create_peer(
        &mut self,
        region_id: u64,
        region_epoch: metapb::RegionEpoch,
        msg: &RaftMessage,
        is_local_first: bool,
    ) -> bool {
        let tag = PeerTag::new(
            self.ctx.store_id(),
            RegionIdVer::new(region_id, region_epoch.version),
        );
        if !is_initial_msg(msg.get_message()) {
            info!(
                "target peer doesn't exist, stale message";
                "target_peer" => ?msg.get_to_peer(),
                "tag" => tag,
                "msg" => %MsgDebug(msg),
            );
            self.ctx.raft_metrics.message_dropped.stale_msg.inc();
            return false;
        }
        match self.maybe_create_peer_internal(region_id, region_epoch, msg, is_local_first) {
            Ok(created) => created,
            Err(err) => {
                error!("{} failed to create peer {:?}", tag, err);
                false
            }
        }
    }

    fn maybe_create_peer_internal(
        &mut self,
        region_id: u64,
        region_epoch: metapb::RegionEpoch,
        msg: &RaftMessage,
        _is_local_first: bool,
    ) -> Result<bool> {
        if self
            .ctx
            .store_meta
            .lock()
            .unwrap()
            .region_map
            .get(region_id)
            .is_some()
        {
            return Ok(true);
        }
        let target = msg.get_to_peer();
        // New created peers should know it's learner or not.
        let peer = PeerFsm::replicate(
            self.ctx.store_id(),
            &self.ctx.cfg,
            self.ctx.global.engines.clone(),
            region_id,
            region_epoch,
            target.clone(),
            self.ctx.global.read_scheduler.clone(),
        )?;
        fail_point!("after_acquire_store_meta_on_maybe_create_peer_internal");

        // TODO(x) handle overlap exisitng region.

        // WARNING: The checking code must be above this line.
        // Now all checking passed

        // Following snapshot may overlap, should insert into region_ranges after
        // snapshot is applied.
        {
            let mut store_meta = self.ctx.store_meta.lock().unwrap();
            store_meta
                .region_map
                .put(peer.get_peer().region().to_owned());
            store_meta
                .region_read_progress
                .insert(region_id, peer.peer.read_progress.clone());
        }
        self.register(peer);
        self.ctx.global.router.send(region_id, PeerMsg::Start);
        Ok(true)
    }

    pub(crate) fn register(&mut self, peer: PeerFsm) {
        let id = peer.peer.region().id;
        let tag = peer.peer.tag();
        info!(
            "register region {}, peer {}, encryption_key {:?}",
            tag,
            peer.peer.peer_id(),
            peer.peer.encryption_state,
        );
        let applier = Applier::new_from_peer(&peer);
        let new_peer = PeerStates::new(applier, peer);
        self.ctx.insert_peer(id, new_peer);
    }

    fn get_peer(&mut self, region_id: u64) -> PeerStates {
        self.ctx.get_peer(region_id)
    }

    fn try_get_peer(&mut self, region_id: u64) -> Option<PeerStates> {
        self.ctx.try_get_peer(region_id)
    }

    fn on_split_region(&mut self, regions: Vec<metapb::Region>) {
        fail_point!("on_split", self.ctx.store_id() == 3, |_| {});
        let derived = regions.last().unwrap().clone();
        let derived_peer = self.get_peer(derived.get_id());
        let mut peer_fsm = derived_peer.peer_fsm.lock().unwrap();
        let region_id = derived.get_id();
        let split_parent = RegionTrace::from_region(peer_fsm.peer.region());

        // Distribute in-memory pessimistic locks to new split regions.
        // This must happen before creating new peers so the locks are properly
        // distributed. The derived region keeps locks in its key range, while
        // new regions get their respective locks.
        let region_locks = {
            let mut pessimistic_locks = peer_fsm.peer.txn_ext.pessimistic_locks.write();
            // Update version for the derived region to ensure readers using old epoch
            // will fail with EpochNotMatch.
            pessimistic_locks.version = derived.get_region_epoch().get_version();
            // Group locks by their key ranges and distribute to new regions.
            // Locks that belong to the derived region stay in the original map.
            pessimistic_locks.group_by_regions(&regions, &derived)
        };

        fail_point!("on_split_invalidate_locks");

        self.ctx.store_meta.lock().unwrap().set_region(
            derived,
            &mut peer_fsm.peer,
            RegionChangeReason::Split,
        );

        let is_leader = peer_fsm.peer.is_leader();
        self.ctx
            .global
            .engines
            .kv
            .set_shard_active(region_id, is_leader);
        let tag = peer_fsm.peer.tag();
        if is_leader {
            peer_fsm.peer.heartbeat_pd(self.ctx, true);
            // Notify pd immediately to let it update the region meta.
            info!(
                "notify pd with split";
                "tag" => tag,
                "peer_id" => peer_fsm.peer_id(),
                "split_count" => regions.len(),
            );
            // Now pd only uses ReportBatchSplit for history operation show,
            // so we send it independently here.
            let task = PdTask::ReportBatchSplit {
                regions: regions.to_vec(),
            };
            if let Err(e) = self.ctx.global.pd_scheduler.schedule_force(task) {
                error!(
                    "failed to notify pd";
                    "tag" => tag,
                    "peer_id" => peer_fsm.peer_id(),
                    "err" => %e,
                );
            }
        }

        let mut new_peers = vec![];
        for (new_region, locks) in regions.into_iter().zip(region_locks) {
            let new_peer_id = get_peer_id_by_store_id(&new_region, self.ctx.store_id()).unwrap();
            let new_region_id = new_region.get_id();

            if new_region_id == region_id {
                continue;
            }
            if let Some(existing) = self.ctx.try_get_peer(new_region_id) {
                let peer_fsm = existing.peer_fsm.lock().unwrap();
                let tag = peer_fsm.peer.tag();
                let pending_snap = peer_fsm.peer.has_pending_snapshot();
                let initialized = peer_fsm.peer.is_initialized();
                let pending_remove = peer_fsm.peer.pending_remove;
                let existing_peer_id = peer_fsm.peer_id();
                let needs_split_parent = peer_fsm
                    .peer
                    .get_store()
                    .recovery_parent_id(&self.ctx.persist)
                    == Some(region_id);
                drop(peer_fsm);
                let peer_id_changed = !region_has_peer(&new_region, existing_peer_id);
                if pending_snap || initialized || pending_remove || peer_id_changed {
                    // We already received the snapshot, the snapshot must be newer than the newly
                    // split one, we should keep the newer peer.
                    info!(
                        "{} peer avoid replace by split, has pending snap {}, initialized {}, pending remove {}, peer_id changed {}",
                        tag, pending_snap, initialized, pending_remove, peer_id_changed,
                    );
                    if peer_id_changed && new_peer_id < existing_peer_id {
                        // Clear the stale peer created by `preprocess_pending_splits`.
                        // The scene happens when the split admin request applied after the peer has
                        // been created by add peer.
                        // Ref: https://github.com/tidbcloud/cloud-storage-engine/issues/4319
                        info!("{} clear stale peer created by split", tag;
                            "stale_peer" => new_peer_id, "existing_peer" => existing_peer_id);
                        self.clear_stale_peer(new_peer_id, &new_region);
                    }
                    // Keep real recovery dependencies until the replacement
                    // snapshot or tombstone is prepared. If the existing peer
                    // is already independent, fence its earlier IO before
                    // allowing parent cleanup.
                    if !needs_split_parent {
                        self.ctx.defer_remove_dependent(DependencyRelease::new(
                            RecoveryDependency {
                                parent: split_parent,
                                dependent: RegionTrace::from_region(&new_region),
                            },
                            "split_child_superseded",
                        ));
                    }
                    continue;
                }
            } else if load_last_peer_state(&self.ctx.global.engines.raft, new_peer_id)
                .map(|state| state.get_state() == PeerState::Tombstone)
                .unwrap_or(false)
                || self.ctx.global.destroying.contains(&new_region_id)
            {
                // The peer has been destroyed.
                info!("{} region {} avoid created by split", tag, new_region_id);
                self.ctx.defer_remove_dependent(DependencyRelease::new(
                    RecoveryDependency {
                        parent: split_parent,
                        dependent: RegionTrace::from_region(&new_region),
                    },
                    "split_child_destroyed",
                ));
                self.ctx.global.engines.kv.remove_shard(new_region_id);
                continue;
            }
            // Now all checking passed.
            // Insert new regions and validation
            info!(
                "split insert new region";
                "tag" => tag,
                "region_id" => new_region_id,
                "region" => ?new_region,
            );

            let mut new_peer = match PeerFsm::create(
                self.ctx.store_id(),
                &self.ctx.cfg,
                self.ctx.global.engines.clone(),
                &new_region,
                self.ctx.global.read_scheduler.clone(),
            ) {
                Ok(new_peer) => new_peer,
                Err(e) => {
                    // peer information is already written into db, can't recover.
                    // there is probably a bug.
                    panic!("create new split region {:?} err {:?}", new_region, e);
                }
            };

            let meta_peer = new_peer.peer.peer.clone();

            for p in new_region.get_peers() {
                // Add this peer to cache.
                new_peer.peer.insert_peer_cache(p.clone());
            }

            // New peer derive write flow from parent region,
            // this will be used by balance write flow.
            new_peer.peer.peer_stat = peer_fsm.peer.peer_stat.clone();
            new_peer.peer.need_campaign = is_leader;

            if is_leader {
                new_peer.peer.mark_region_meta_heartbeat_pending();
                // Transfer in-memory pessimistic locks to the new peer.
                // The locks were grouped by `group_by_regions` earlier.
                *new_peer.peer.txn_ext.pessimistic_locks.write() = locks;
                // The new peer is likely to become leader, send a heartbeat immediately to
                // reduce client query miss.
                new_peer.peer.heartbeat_pd(self.ctx, true);
            }
            self.ctx.global.coprocessor_host.on_region_changed(
                &new_region,
                RegionChangeEvent::Create,
                new_peer.peer.get_role(),
            );
            {
                let mut store_meta = self.ctx.store_meta.lock().unwrap();
                store_meta.put_region(new_region.clone(), RegionChangeReason::Split);
                let read_delegate = ReadDelegate::from_peer(new_peer.get_peer());
                let readers = store_meta.readers.pin();
                readers.insert(new_region_id, read_delegate);
                store_meta
                    .region_read_progress
                    .insert(new_region_id, new_peer.peer.read_progress.clone());
            }

            new_peers.push(new_peer);
            self.ctx.global.router.send(new_region_id, PeerMsg::Start);
            if is_leader {
                self.ctx.global.router.send(new_region_id, PeerMsg::Tick);
            }

            if !is_leader {
                if let Some(msg) = self
                    .ctx
                    .store_meta
                    .lock()
                    .unwrap()
                    .pending_msgs
                    .swap_remove_front(|m| m.get_to_peer() == &meta_peer)
                {
                    // It's safe to forcely send since these messages were already admitted and
                    // stored in pending_msgs.
                    debug_assert_eq!(new_region_id, msg.get_region_id());
                    self.ctx.global.router.force_send_raft_msg(msg);
                }
            }
        }
        for new_peer in new_peers {
            self.register(new_peer);
        }
        fail_point!("after_split", self.ctx.store_id() == 3, |_| {});
    }

    fn clear_stale_peer(&mut self, peer_id: u64, region: &metapb::Region) {
        // Clone to pass borrow check.
        let raft = self.ctx.global.engines.raft.clone();
        let raft_wb = self.ctx.persist.unclassified_writes();

        raft_wb.clear_peer(peer_id);
        let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&region.start_key).unwrap_or_default();
        raft.iterate_peer_states(peer_id, false, |k, _| {
            raft_wb.set_state_bytes(
                peer_id,
                region.id,
                keyspace_id,
                k.clone(),
                bytes::Bytes::new(),
            );
            true
        });
        write_peer_state(raft_wb, peer_id, region, PeerState::Tombstone, None);
        raft_wb.truncate_raft_log(peer_id, region.id, keyspace_id, TRUNCATE_ALL_INDEX);
    }

    fn on_change_peer(&mut self, cp: ChangePeer) -> bool {
        let region_id = cp.region.id;
        let peer = self.get_peer(region_id);
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();

        if cp.index >= peer_fsm.peer.raft_group.raft.raft_log.first_index() {
            match peer_fsm.peer.raft_group.apply_conf_change(&cp.conf_change) {
                Ok(_) => {}
                // PD could dispatch redundant conf changes.
                Err(raft::Error::NotExists { .. }) | Err(raft::Error::Exists { .. }) => {}
                _ => unreachable!(),
            }
        } else {
            // Please take a look at test case
            // test_redundant_conf_change_by_snapshot.
        }
        self.update_region(&mut peer_fsm, cp.region, RegionChangeReason::ChangePeer);

        fail_point!("change_peer_after_update_region");

        let now = Instant::now();
        let (mut remove_self, mut need_ping) = (false, false);
        for mut change in cp.changes {
            let (change_type, peer) = (change.get_change_type(), change.take_peer());
            let (store_id, peer_id) = (peer.get_store_id(), peer.get_id());
            match change_type {
                ConfChangeType::AddNode | ConfChangeType::AddLearnerNode => {
                    // Add this peer to peer_heartbeats.
                    peer_fsm.peer.peer_heartbeats.insert(peer_id, now);
                    if peer_fsm.peer.is_leader() {
                        need_ping = true;
                        peer_fsm.peer.peers_start_pending_time.push((peer_id, now));
                    }
                }
                ConfChangeType::RemoveNode => {
                    // Remove this peer from cache.
                    peer_fsm.peer.peer_heartbeats.remove(&peer_id);
                    if peer_fsm.peer.is_leader() {
                        peer_fsm
                            .peer
                            .peers_start_pending_time
                            .retain(|&(p, _)| p != peer_id);
                    }
                    peer_fsm.peer.remove_peer_from_cache(peer_id);
                    // We only care remove itself now.
                    if self.ctx.store_id() == store_id {
                        if peer_fsm.peer.peer_id() == peer_id {
                            remove_self = true;
                        } else {
                            panic!(
                                "{} trying to remove unknown peer {:?}",
                                peer_fsm.peer.tag(),
                                peer
                            );
                        }
                    }
                }
            }
        }

        // In pattern matching above, if the peer is the leader,
        // it will push the change peer into `peers_start_pending_time`
        // without checking if it is duplicated. We move `heartbeat_pd` here
        // to utilize `collect_pending_peers` in `heartbeat_pd` to avoid
        // adding the redundant peer.
        if peer_fsm.peer.is_leader() {
            // Notify pd immediately.
            info!(
                "notify pd with change peer region";
                "tag" => peer_fsm.peer.tag(),
                "peer_id" => peer_fsm.peer_id(),
                "region" => ?peer_fsm.peer.region(),
            );
            peer_fsm.peer.heartbeat_pd(self.ctx, true);

            // Remove or demote leader will cause this raft group unavailable
            // until new leader elected, but we can't revert this operation
            // because its result is already persisted in apply worker
            // TODO: should we transfer leader here?
            let demote_self = is_learner(&peer_fsm.peer.peer);
            if remove_self || demote_self {
                warn!(
                    "Removing or demoting leader";
                    "tag" => peer_fsm.peer.tag(),
                    "peer_id" => peer_fsm.peer_id(),
                    "remove" => remove_self,
                    "demote" => demote_self,
                );
                if demote_self {
                    let term = peer_fsm.peer.term();
                    peer_fsm
                        .peer
                        .raft_group
                        .raft
                        .become_follower(term, raft::INVALID_ID);
                }
                // Don't ping to speed up leader election
                need_ping = false;
            }
        }
        if need_ping {
            // Speed up snapshot instead of waiting another heartbeat.
            peer_fsm.peer.ping();
        }
        peer_fsm
            .peer
            .handle_raft_ready(&mut self.ctx.raft_ctx, None);
        if remove_self {
            drop(peer_fsm);
            self.on_destroy_peer(region_id, None);
        }
        remove_self
    }

    fn maybe_apply(&mut self, region_id: u64) -> Option<u64> {
        if !self.ctx.apply_msgs.msgs.is_empty() {
            Some(region_id)
        } else {
            None
        }
    }

    fn update_region(
        &mut self,
        peer_fsm: &mut PeerFsm,
        mut region: metapb::Region,
        reason: RegionChangeReason,
    ) {
        self.ctx
            .store_meta
            .lock()
            .unwrap()
            .set_region(region.clone(), &mut peer_fsm.peer, reason);
        peer_fsm.peer.read_progress.update_leader_info(
            peer_fsm.peer.leader_id(),
            peer_fsm.peer.term(),
            peer_fsm.peer.region(),
        );
        for peer in region.take_peers().into_iter() {
            if peer_fsm.peer.peer_id() == peer.get_id() {
                peer_fsm.peer.peer = peer.clone();
            }
            peer_fsm.peer.insert_peer_cache(peer);
        }
    }

    fn on_destroy_peer(&mut self, region_id: u64, merged_target: Option<Region>) {
        let peer = self.get_peer(region_id);
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        fail_point!("destroy_peer");
        info!(
            "starts destroy";
            "tag" => peer_fsm.peer.tag(),
            "peer_id" => peer_fsm.peer_id(),
        );
        let region_id = peer_fsm.region_id();
        // We can't destroy a peer which is applying snapshot.
        assert!(!peer_fsm.peer.is_applying_snapshot());

        // Mark itself as pending_remove
        peer_fsm.peer.pending_remove = true;

        // try to decrease the RAFT_ENABLE_UNPERSISTED_APPLY_GAUGE count.
        peer_fsm.peer.disable_apply_unpersisted_log(0);

        let recovery_dependency = peer_fsm
            .peer
            .get_store()
            .recovery_dependency(&self.ctx.persist);
        if !peer_fsm.peer.dependents_is_empty_or_only_self(self.ctx) {
            // A region can't be destroyed while other regions depend on it.
            // The peer still exists to prevent the region from moving back.
            info!(
                "delays destroy";
                "tag" => peer_fsm.peer.tag(),
                "peer_id" => peer_fsm.peer_id(),
            );
            peer_fsm.peer.delay_destroy = true;
            peer_fsm.peer.delay_destroy_merged_target = merged_target;
            return;
        }

        // Destroy read delegates.
        self.ctx
            .store_meta
            .lock()
            .unwrap()
            .destroy_region(peer_fsm.peer.region(), merged_target.as_ref());

        // Trigger region change observer
        self.ctx.global.coprocessor_host.on_region_changed(
            peer_fsm.peer.region(),
            RegionChangeEvent::Destroy,
            peer_fsm.peer.get_role(),
        );
        let startup_batch_updated = self.ctx.startup_batch_state.remove_peer(region_id);
        // Clear the busy apply status for this peer.
        {
            let mut meta = self.ctx.global.busy_apply_status.lock().unwrap();
            let peer_id = peer_fsm.peer_id();
            meta.on_peer_destroyed(peer_id, peer_fsm.peer.busy_on_apply.is_some());
        }
        let peer_tag = peer_fsm.peer.tag();
        let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(peer_fsm.peer.region().get_start_key());
        if let Err(e) = peer_fsm
            .peer
            .destroy(self.ctx.persist.unclassified_writes(), merged_target)
        {
            // If not panic here, the peer will be recreated in the next restart,
            // then it will be gc again. But if some overlap region is created
            // before restarting, the gc action will delete the overlap region's
            // data too.
            panic!("{} destroy err {:?}", peer_tag, e);
        }
        if let Some(edge) = recovery_dependency {
            self.ctx
                .defer_remove_dependent(DependencyRelease::new(edge, "peer_destroy"));
        }
        // The destroy gate permits only a self-dependency to remain. Clear it
        // after the tombstone persists even if current metadata has no parent.
        if let Some(version) = self
            .ctx
            .global
            .engines
            .raft
            .dependent_version(region_id, region_id)
            .filter(|&version| {
                recovery_dependency.map(|edge| edge.split_dependency())
                    != Some(rfengine::SplitDependency::new(
                        region_id, region_id, version,
                    ))
            })
        {
            self.ctx.defer_remove_dependent(DependencyRelease::new(
                RecoveryDependency {
                    parent: RegionTrace::with_version(region_id, version),
                    dependent: RegionTrace::from_region(peer_fsm.peer.region()),
                },
                "peer_destroy_self_dependency",
            ));
        }
        // Some places use `force_send().unwrap()` if the StoreMeta lock is held.
        // So in here, it's necessary to held the StoreMeta lock when closing the
        // router.

        peer_fsm.stop();
        self.ctx.remove_peer(region_id);
        self.ctx.global.engines.kv.remove_shard(region_id);
        self.ctx.global.destroying.insert(region_id);
        // Clear PD counters after the local peer and shard have been detached.
        let task = PdTask::DestroyPeer {
            region_id,
            keyspace_id,
        };
        if let Err(e) = self.ctx.global.pd_scheduler.schedule_force(task) {
            error!("{}: failed to schedule destroy peer task {:?}", peer_tag, e);
        }
        self.update_startup_batch_metrics();
        if startup_batch_updated && !self.ctx.startup_batch_state.activation_completed {
            self.maybe_progress_startup_batch(Instant::now());
        }
    }

    fn on_snapshot_ready(&mut self, region_id: u64) -> Option<u64> {
        let peer = self.get_peer(region_id);
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        let raft_ctx = &mut self.ctx.raft_ctx;
        {
            let mut store_meta = self.ctx.store_meta.lock().unwrap();
            peer_fsm
                .peer
                .handle_raft_ready(raft_ctx, Some(&mut *store_meta));
        }
        self.maybe_apply(region_id)
    }

    fn on_get_regions_in_range(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
        callback: Box<dyn FnOnce(Vec<RegionIdVer>) + Send>,
    ) {
        let regions = self
            .ctx
            .store_meta
            .lock()
            .unwrap()
            .region_map
            .scan_regions(start, end, 0, false)
            .into_iter()
            .map(|r| RegionIdVer::from_region(r))
            .collect();
        callback(regions)
    }

    fn on_get_region_by_id(
        &self,
        region_id: u64,
        callback: Box<dyn FnOnce(Option<metapb::Region>) + Send>,
    ) {
        let region_opt = self
            .ctx
            .store_meta
            .lock()
            .unwrap()
            .region_map
            .get(region_id)
            .cloned();
        callback(region_opt);
    }

    fn on_apply_result(&mut self, region_id: u64, peer_id: u64) -> Option<u64> {
        let peer = self.try_get_peer(region_id);
        if peer.is_none() {
            let peer_tag = PeerTag::new(self.ctx.store_id(), RegionIdVer::new(region_id, 0));
            warn!("{} apply result peer doesn't exist", peer_tag);
            return None;
        }
        let peer = peer.unwrap();
        let (apply_results, is_applying_snapshot) = {
            let mut peer_fsm = peer.peer_fsm.lock().unwrap();
            let current_peer_id = peer_fsm.peer_id();
            if peer_id != current_peer_id {
                let tag = peer_fsm.peer.tag();
                warn!(
                    "{} apply result peer id {} doesn't match current id {}",
                    tag, peer_id, current_peer_id
                );
                return None;
            }
            (
                std::mem::take(&mut peer_fsm.peer.pending_apply_results),
                peer_fsm.peer.is_applying_snapshot(),
            )
        };
        if apply_results.is_empty() || is_applying_snapshot {
            // The apply_results can be empty if a uninitialized peer received gc message
            // and later replaced by split.
            //
            // The apply result is stale if the peer is applying snapshot.
            return None;
        }
        for mut apply_result in apply_results {
            while let Some(result) = apply_result.results.pop_front() {
                match result {
                    ExecResult::ChangePeer(cp) => {
                        if cp.index != raft::INVALID_INDEX {
                            let remove_self = self.on_change_peer(cp);
                            if remove_self {
                                return None;
                            }
                        }
                    }
                    ExecResult::SplitRegion { regions } => {
                        self.on_split_region(regions);
                    }
                    ExecResult::DeleteRange { .. } => {
                        // TODO: clean user properties?
                    }
                    ExecResult::UnsafeDestroy => {
                        self.on_destroy_peer(region_id, None);
                        return None;
                    }
                    ExecResult::PrepareMerge { region } => {
                        self.on_prepare_merge_result(region);
                    }
                    ExecResult::CommitMerge {
                        index,
                        region,
                        source,
                    } => {
                        self.on_commit_merge_result(index, region, source);
                    }
                    ExecResult::RollbackMerge { region, commit } => {
                        self.on_rollback_merge(region, commit);
                    }
                    ExecResult::RestoreShard { cs } => {
                        self.on_restore_shard_result(cs);
                    }
                    ExecResult::TransferLeader { term } => {
                        // The new leader has applied the TransferLeader command.
                        // Send ack message back to the old leader with the context
                        // to signal that it's safe to proceed with the transfer.
                        // The message will be sent when handle_raft_ready is called below.
                        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
                        // Verify term hasn't changed since the command was proposed
                        if term == peer_fsm.peer.term() {
                            peer_fsm.peer.ack_transfer_leader_msg();
                        }
                    }
                    ExecResult::SyncEncryptionMeta { region_id } => {
                        self.on_sync_encryption_meta_result(region_id);
                    }
                }
            }
            {
                let mut peer_fsm = peer.peer_fsm.lock().unwrap();
                peer_fsm
                    .peer
                    .post_apply(&mut self.ctx.raft_ctx, &apply_result);
            }
        }
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        peer_fsm
            .peer
            .handle_raft_ready(&mut self.ctx.raft_ctx, None);
        self.maybe_apply(region_id)
    }

    fn on_dependents_empty(&mut self, region_id: u64) {
        let peer = match self.ctx.try_get_peer(region_id) {
            Some(peer) => peer,
            None => return,
        };
        let peer_fsm = peer.peer_fsm.lock().unwrap();
        if !peer_fsm.peer.delay_destroy {
            return;
        }
        assert!(peer_fsm.peer.pending_remove);
        info!(
            "Dependents become empty, continue to destroy peer";
            "tag" => peer_fsm.peer.tag(),
            "peer_id" => peer_fsm.peer_id(),
        );
        let merged_target = peer_fsm.peer.delay_destroy_merged_target.clone();
        drop(peer_fsm);
        let mut applier = peer.applier.lock().unwrap();
        applier.destroy();
        drop(applier);
        self.on_destroy_peer(region_id, merged_target);
    }

    fn on_prepare_merge_request(&mut self, region_id: u64, req: RaftCmdRequest, cb: Callback) {
        let peer = match self.ctx.try_get_peer(region_id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        let was_cold = peer_fsm.peer.is_cold();
        let raft_ctx = &mut self.ctx.raft_ctx;
        let mut store_meta = self.ctx.store_meta.lock().unwrap();
        let mut handler = PeerMsgHandler::new(&mut peer_fsm, raft_ctx);
        handler.propose_raft_command(req, TraceContext::default(), cb, Some(&mut *store_meta));
        // This Store path bypasses PeerInbox's cold-transition tracking.
        if was_cold && !peer_fsm.peer.is_cold() {
            raft_ctx
                .peer_tick_schedule_updates
                .push(PeerTickScheduleUpdate {
                    region_id,
                    cold: false,
                    cold_read_timeout_after: None,
                    cold_leader_probe_task: None,
                });
        }
        // If the fence is satisfied, clear it after we attempt PrepareMerge.
        // Even if prechecks fail, don't leave the region stuck rejecting proposals.
        let applied_index = peer_fsm.peer.get_store().applied_index();
        if peer_fsm.peer.prepare_merge_fence > 0
            && applied_index >= peer_fsm.peer.prepare_merge_fence
        {
            peer_fsm.peer.prepare_merge_fence = 0;
            peer_fsm.peer.pending_prepare_merge = None;
        }
    }

    fn on_prepare_merge_result(&mut self, region: Region) {
        let peer = match self.ctx.try_get_peer(region.id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        let is_leader = peer_fsm.peer.is_leader();
        self.ctx
            .global
            .engines
            .kv
            .set_shard_active(region.id, is_leader);
        self.ctx.store_meta.lock().unwrap().set_region(
            region,
            &mut peer_fsm.peer,
            RegionChangeReason::PrepareMerge,
        );
        if is_leader {
            peer_fsm.peer.heartbeat_pd(self.ctx, true);
            info!(
                "notify pd with prepare merge";
                "tag" => peer_fsm.peer.tag(),
                "peer_id" => peer_fsm.peer_id(),
            );
        }
    }

    fn on_check_merge(&mut self, region_id: u64) {
        let peer = match self.ctx.try_get_peer(region_id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        let mut store_meta = self.ctx.store_meta.lock().unwrap();
        let ctx = &mut self.ctx.raft_ctx;
        let mut handler = PeerMsgHandler::new(&mut peer_fsm, ctx);
        handler.on_check_merge(&mut store_meta);
    }

    fn on_commit_merge_result(&mut self, merge_index: u64, region: Region, source: Region) {
        let peer = match self.ctx.try_get_peer(region.id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        let is_leader = peer_fsm.peer.is_leader();
        self.ctx
            .global
            .engines
            .kv
            .set_shard_active(region.id, is_leader);
        self.ctx.store_meta.lock().unwrap().set_region(
            region.clone(),
            &mut peer_fsm.peer,
            RegionChangeReason::CommitMerge,
        );
        // The source leader on another store may have served reads at a ts newer than
        // this store's max ts, so re-sync max ts before async-commit or 1PC on the
        // merged range. Do it after `set_region` so the sync status carries the
        // merged epoch version.
        peer_fsm
            .peer
            .require_updating_max_ts(&self.ctx.global.pd_scheduler);

        // After the region commit merged, the region's key range is extended and the
        // region's `safe_ts` should reset to `min(source_safe_ts, target_safe_ts)`

        let source_read_progress = self
            .ctx
            .store_meta
            .lock()
            .unwrap()
            .region_read_progress
            .remove(&source.get_id());
        if let Some(source_read_progress) = source_read_progress {
            peer_fsm.peer.read_progress.merge_safe_ts(
                source_read_progress.safe_ts(),
                merge_index,
                self.ctx
                    .store_meta
                    .lock()
                    .unwrap()
                    .cop_host
                    .as_ref()
                    .unwrap(),
            );
        } else {
            // NOTE: this can happen if the source peer is destoryed via `on_stale_merge`
            // path because the source receive the stale raft message from other
            // peer(already destory) with merget_target when the apply
            // commit merge is slow on this store.

            // TODO: This may lead to incorrect saft_ts if source region is destory before
            // this function is called. We must fix this if we are going to use
            // `saft_ts`.
            warn!("source peer read_progres is missing at on_commit_merge_result, skip handle merge_safe_ts";
                    "source_peer_id" => source.get_id(), "peer_id" => peer_fsm.peer_id());
        }

        let tag = peer_fsm.peer.tag();
        if is_leader {
            peer_fsm.peer.heartbeat_pd(self.ctx, true);
            // Notify pd immediately to let it update the region meta.
            info!(
                "notify pd with commit merge";
                "tag" => tag,
                "peer_id" => peer_fsm.peer_id(),
            );
        }
        drop(peer_fsm);
        let source_id = source.get_id();
        if let Some(source_peer) = self.ctx.try_get_peer(source_id) {
            // The source peer may have dependents, we should not destroy it directly.
            // By sending a gc raft message, the source peer will call maybe_destory to
            // check dependents before destroy.
            let source_peer_fsm = source_peer.peer_fsm.lock().unwrap();
            let deps_empty_or_only_self = source_peer_fsm
                .get_peer()
                .dependents_is_empty_or_only_self(&self.ctx.raft_ctx);
            drop(source_peer_fsm);
            if deps_empty_or_only_self {
                let mut applier = source_peer.applier.lock().unwrap();
                applier.destroy();
            }
            self.on_destroy_peer(source.id, Some(region));
        }
    }

    fn on_rollback_merge(&mut self, region: Region, commit: u64) {
        let peer = match self.ctx.try_get_peer(region.id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        self.ctx.store_meta.lock().unwrap().set_region(
            region,
            &mut peer_fsm.peer,
            RegionChangeReason::RollbackMerge,
        );
        if peer_fsm.peer.is_leader() {
            info!(
                "notify pd with rollback merge";
                "tag" => peer_fsm.peer.tag(),
                "peer_id" => peer_fsm.peer_id(),
                "commit_index" => commit,
            );
            // Clear merge fence on rollback - this is critical to avoid liveness issues.
            // The fence was set when PrepareMerge started but now the merge is being
            // rolled back, so we must clear it to allow new proposals.
            peer_fsm.peer.prepare_merge_fence = 0;
            peer_fsm.peer.pending_prepare_merge = None;

            // Reset in-memory pessimistic lock status after rollback merge.
            // The locks were set to MergingRegion status before PrepareMerge.
            {
                let mut pessimistic_locks = peer_fsm.peer.txn_ext.pessimistic_locks.write();
                if pessimistic_locks.status == LocksStatus::MergingRegion {
                    pessimistic_locks.status = LocksStatus::Normal;
                }
            }
            peer_fsm.peer.heartbeat_pd(self.ctx, true);
        }
    }

    fn on_restore_shard_result(&mut self, cs: kvenginepb::ChangeSet) {
        let region_id = cs.shard_id;
        let ver = cs.shard_ver;

        let mut region = match self
            .ctx
            .store_meta
            .lock()
            .unwrap()
            .region_map
            .get(region_id)
        {
            Some(region) => region.clone(),
            None => return,
        };

        let peer = match self.ctx.try_get_peer(region.id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();
        let tag = peer_fsm.peer.tag();
        debug_assert_eq!(region.get_region_epoch().get_version(), ver, "{}", tag);

        region.mut_region_epoch().set_version(ver + 1);
        info!(
            "{} store_fsm::on_restore_shard_result: set region {:?}",
            tag, region
        );

        {
            let mut pessimistic_locks = peer_fsm.peer.txn_ext.pessimistic_locks.write();
            pessimistic_locks.clear();
            info!(
                "clear in-memory pessimistic locks in on_restore_shard_result, region {:?}",
                region
            );
        }

        let is_leader = peer_fsm.peer.is_leader();
        self.ctx.store_meta.lock().unwrap().set_region(
            region,
            &mut peer_fsm.peer,
            RegionChangeReason::RestoreShard,
        );

        if is_leader {
            let tag = peer_fsm.peer.tag();
            peer_fsm.peer.heartbeat_pd(self.ctx, true);
            info!(
                "{} store_fsm::on_restore_shard_result: notify pd, peer_id: {}",
                tag,
                peer_fsm.peer_id(),
            );
        }
    }

    fn on_sync_encryption_meta_result(&mut self, region_id: u64) {
        let peer = match self.ctx.try_get_peer(region_id) {
            Some(peer) => peer,
            None => return,
        };
        let mut peer_fsm = peer.peer_fsm.lock().unwrap();

        // Reload encryption_key from peer's store.
        peer_fsm.peer.encryption_state = peer_fsm.peer.get_store().get_encryption_state();

        info!(
            "{} store_fsm::on_sync_encryption_meta_result: encryption_key updated",
            peer_fsm.peer.tag(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_keyspace_region_classification() {
        for id in [0, 42, 255, 65535, 0xffffff] {
            let mut region = Region::default();
            region.set_start_key(encode_bytes(&ApiV2::get_txn_keyspace_prefix(id)));
            let next_prefix = ((u32::from(b'x') << 24) + id + 1).to_be_bytes();
            region.set_end_key(encode_bytes(&next_prefix));
            assert_eq!(StoreMeta::region_keyspace_id(&region), Some(id));

            let mut interior = ApiV2::get_txn_keyspace_prefix(id);
            interior.extend_from_slice(b"row");
            region.set_start_key(encode_bytes(&interior));
            assert_eq!(StoreMeta::region_keyspace_id(&region), Some(id));

            let mut beyond = next_prefix.to_vec();
            beyond.extend_from_slice(b"row");
            region.set_end_key(encode_bytes(&beyond));
            assert_eq!(StoreMeta::region_keyspace_id(&region), None);
            region.clear_end_key();
            assert_eq!(StoreMeta::region_keyspace_id(&region), None);
        }
        assert_eq!(StoreMeta::region_keyspace_id(&Region::default()), None);
    }

    #[test]
    fn test_local_keyspace_region_counts_follow_split_merge_and_restart() {
        fn region(id: u64, start: u32, end: u32) -> Region {
            let mut region = Region::default();
            region.set_id(id);
            region.set_start_key(encode_bytes(&ApiV2::get_txn_keyspace_prefix(start)));
            region.set_end_key(encode_bytes(&ApiV2::get_txn_keyspace_prefix(end)));
            region
        }
        let mut meta = StoreMeta::new(0);
        let first = region(10, 42, 43);
        let second = region(20, 43, 44);
        meta.load_region(first.clone());
        meta.load_region(second.clone());
        meta.put_region(first.clone(), RegionChangeReason::Other);
        assert_eq!(meta.keyspace_region_counts.get(&42), Some(&1));
        assert_eq!(meta.keyspace_region_counts.get(&43), Some(&1));

        // Losing one of several local Regions must keep the name cached.
        let mut left = first.clone();
        let mut middle = ApiV2::get_txn_keyspace_prefix(42);
        middle.extend_from_slice(b"middle");
        left.set_end_key(encode_bytes(&middle));
        let mut right = first.clone();
        right.set_id(30);
        right.set_start_key(left.get_end_key().to_vec());
        meta.put_region(left, RegionChangeReason::Other);
        meta.put_region(right.clone(), RegionChangeReason::Other);
        assert_eq!(meta.keyspace_region_counts.get(&42), Some(&2));
        meta.destroy_region(&right, None);
        assert_eq!(meta.keyspace_region_counts.get(&42), Some(&1));
        meta.put_region(first.clone(), RegionChangeReason::Other);

        // Updating the retained merge target removes its old tenant ownership.
        meta.put_region(region(10, 42, 44), RegionChangeReason::CommitMerge);
        meta.destroy_region(&second, Some(&first));
        assert!(meta.keyspace_region_counts.is_empty());
        meta.destroy_region(&second, Some(&first));

        // A later split reintroduces both keyspaces, even with a retained ID.
        meta.put_region(first.clone(), RegionChangeReason::Other);
        meta.put_region(second.clone(), RegionChangeReason::Other);
        let mut restarted = StoreMeta::new(0);
        restarted.load_region(first.clone());
        restarted.load_region(second);
        assert_eq!(
            meta.keyspace_region_counts,
            restarted.keyspace_region_counts
        );
        // Runtime removal must use the counts rebuilt at startup.
        restarted.destroy_region(&first, None);
        assert!(!restarted.keyspace_region_counts.contains_key(&42));
        assert_eq!(restarted.keyspace_region_counts.get(&43), Some(&1));
    }

    fn store(id: u64, last_heartbeat: i64) -> metapb::Store {
        let mut store = metapb::Store::default();
        store.set_id(id);
        store.set_last_heartbeat(last_heartbeat);
        store
    }

    #[test]
    fn test_cold_store_liveness_requires_stable_pd_heartbeat() {
        let liveness = ColdStoreLiveness::default();
        let second = 1_000_000_000;
        let grace = Duration::from_secs(10);

        liveness.update(1, grace, &[store(1, 100 * second), store(2, 80 * second)]);
        assert!(!liveness.is_down(2));
        liveness.update(1, grace, &[store(1, 101 * second), store(2, 80 * second)]);
        let first_snapshot = liveness.snapshot();
        assert_eq!(first_snapshot.down.len(), 1);
        assert_eq!(first_snapshot.down[0].0, 2);
        assert_eq!(first_snapshot.down[0].1.last_heartbeat, 80 * second);
        assert_eq!(first_snapshot.down[0].1.down_seconds, 21);
        assert!(liveness.is_down(2));

        // Unrelated PD store changes do not invalidate the target token.
        for local_heartbeat in 102..=104 {
            let unrelated_heartbeat = if local_heartbeat == 104 { 104 } else { 80 };
            liveness.update(
                1,
                grace,
                &[
                    store(1, local_heartbeat * second),
                    store(2, 80 * second),
                    store(3, unrelated_heartbeat * second),
                ],
            );
        }
        assert!(liveness.is_down(2));

        // Recovery clears the target immediately. A later failure must be
        // confirmed again with its new heartbeat value.
        liveness.update(1, grace, &[store(1, 105 * second), store(2, 105 * second)]);
        assert!(!liveness.is_down(2));
        liveness.update(1, grace, &[store(1, 120 * second), store(2, 105 * second)]);
        assert!(!liveness.is_down(2));
        liveness.update(1, grace, &[store(1, 121 * second), store(2, 105 * second)]);
        assert!(liveness.is_down(2));
    }

    #[test]
    fn test_current_region_is_newer() {
        // (current: (ver, conf_ver), new: (ver, conf_ver), expect)
        let cases = vec![
            ((2080, 74240), (2081, 74240), (false, true)),
            ((100, 1001), (100, 1000), (true, true)), // Consider newer when version is equal.
            ((100, 1000), (100, 1000), (true, true)),
        ];

        for (current, new, expect) in cases {
            let current_epoch = metapb::RegionEpoch {
                version: current.0,
                conf_ver: current.1,
                ..Default::default()
            };
            let mut current_region = metapb::Region::new();
            current_region.set_region_epoch(current_epoch);

            let new_epoch = metapb::RegionEpoch {
                version: new.0,
                conf_ver: new.1,
                ..Default::default()
            };
            let mut new_region = metapb::Region::new();
            new_region.set_region_epoch(new_epoch);

            assert_eq!(
                RegionMap::current_region_is_newer(&current_region, &new_region),
                expect.0,
            );
            assert_eq!(
                RegionMap::current_region_is_newer(&new_region, &current_region),
                expect.1,
            );
        }
    }

    #[test]
    fn test_busy_apply_status_rearm_and_complete() {
        let mut status = BusyApplyStatus {
            busy_apply_peers: HashSet::from([1]),
            completed_apply_peers_count: Some(2),
        };

        status.mark_peer_apply_completed(1);
        assert_eq!(status.completed_apply_peers_count, Some(3));
        assert!(status.busy_apply_peers.is_empty());

        assert!(status.rearm_peer_apply_tracking(1));
        assert_eq!(status.completed_apply_peers_count, Some(2));
        assert!(status.busy_apply_peers.is_empty());

        status.mark_peer_apply_completed(1);
        assert_eq!(status.completed_apply_peers_count, Some(3));
    }

    #[test]
    fn test_busy_apply_status_destroyed_peer_counting() {
        let mut status = BusyApplyStatus {
            busy_apply_peers: HashSet::from([1]),
            completed_apply_peers_count: Some(0),
        };

        // Peer is still tracked, destroy should count it as completed exactly once.
        status.on_peer_destroyed(1, true);
        assert_eq!(status.completed_apply_peers_count, Some(1));
        assert!(status.busy_apply_peers.is_empty());

        // A repeated cleanup with tracking disabled must not double count.
        status.on_peer_destroyed(1, false);
        assert_eq!(status.completed_apply_peers_count, Some(1));
        assert!(status.busy_apply_peers.is_empty());
    }

    #[test]
    fn test_busy_apply_status_rearm_when_check_disabled() {
        let mut status = BusyApplyStatus {
            busy_apply_peers: HashSet::from([1]),
            completed_apply_peers_count: None,
        };

        assert!(!status.rearm_peer_apply_tracking(1));
        assert!(status.busy_apply_peers.is_empty());
        assert_eq!(status.completed_apply_peers_count, None);
    }

    #[test]
    fn test_startup_batch_state_disabled_when_threshold_not_exceeded() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 1;
        cfg.startup_batch_region_threshold = 3;

        let state = StartupBatchState::new(&cfg, [1, 2, 3]);
        assert!(!state.enabled);
        assert!(state.activation_completed);
        assert_eq!(state.local_peer_count, 3);
    }

    #[test]
    fn test_startup_batch_state_progression_and_removal() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 2;
        cfg.startup_batch_region_threshold = 0;

        let mut state = StartupBatchState::new(&cfg, [1, 2, 3, 4, 5, 6, 7, 8]);
        assert!(state.enabled);
        let batch_count = state.batch_count;
        let batch_id = (0..batch_count)
            .find(|&batch_id| {
                state.batch_peer_ids(batch_id).len() >= 2 && state.has_pending_batch_after(batch_id)
            })
            .unwrap();
        let batch_peers = state
            .batch_peer_ids(batch_id)
            .iter()
            .copied()
            .collect::<Vec<_>>();

        state.start_batch(batch_id, Some(Duration::from_secs(1)));
        for region_id in batch_peers.iter().take(batch_peers.len() - 1) {
            assert!(state.mark_peer_activated(*region_id));
        }
        assert_eq!(state.current_batch_started_at(), None);
        assert!(state.remove_peer(*batch_peers.last().unwrap()));
        assert!(state.current_batch_is_fully_activated());
        let armed_at = Instant::now();
        state.arm_current_batch_wait(armed_at);
        assert_eq!(state.current_batch_started_at(), Some(armed_at));
        let remaining_peers = &batch_peers[..batch_peers.len() - 1];
        for region_id in remaining_peers
            .iter()
            .take(remaining_peers.len().saturating_sub(1))
        {
            assert!(state.mark_peer_connected(*region_id));
            assert!(!state.current_batch_has_all_peers_connected());
        }
        assert!(state.mark_peer_connected(*remaining_peers.last().unwrap()));
        assert!(state.current_batch_has_all_peers_connected());

        state.clear_current_batch();
        let next_batch = state.next_batch_to_activate().unwrap();
        assert!(next_batch > batch_id);
        assert_eq!(
            next_batch,
            ((batch_id + 1)..batch_count)
                .find(|&candidate| !state.batch_peer_ids(candidate).is_empty())
                .unwrap()
        );
    }

    #[test]
    fn test_startup_batch_state_disabled_when_batch_count_le_one() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 10_000;
        cfg.startup_batch_region_threshold = 0;

        let state = StartupBatchState::new(&cfg, [1, 2, 3, 4]);
        assert!(!state.enabled);
        assert!(state.activation_completed);
        assert_eq!(state.local_peer_count, 4);
    }

    #[test]
    fn test_startup_batch_state_completes_when_all_peers_connected() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 2;
        cfg.startup_batch_region_threshold = 0;

        let mut state = StartupBatchState::new(&cfg, [1, 2, 3, 4]);
        assert!(state.enabled);

        let batch0 = state.next_batch_to_activate().unwrap();
        let batch0_peers = state
            .batch_peer_ids(batch0)
            .iter()
            .copied()
            .collect::<Vec<_>>();
        state.start_batch(batch0, Some(Duration::from_secs(1)));
        for region_id in &batch0_peers {
            assert!(state.mark_peer_activated(*region_id));
        }
        let batch0_started_at = Instant::now();
        state.arm_current_batch_wait(batch0_started_at);
        for region_id in batch0_peers
            .iter()
            .take(batch0_peers.len().saturating_sub(1))
        {
            assert!(state.mark_peer_connected(*region_id));
            assert!(!state.current_batch_has_all_peers_connected());
        }
        assert!(state.mark_peer_connected(*batch0_peers.last().unwrap()));
        assert!(state.current_batch_has_all_peers_connected());
        state.clear_current_batch();

        let batch1 = state.next_batch_to_activate().unwrap();
        let batch1_peers = state
            .batch_peer_ids(batch1)
            .iter()
            .copied()
            .collect::<Vec<_>>();
        state.start_batch(batch1, Some(Duration::from_secs(1)));
        for region_id in &batch1_peers {
            assert!(state.mark_peer_activated(*region_id));
        }
        state.arm_current_batch_wait(Instant::now());
        assert!(!state.mark_peer_connected(batch0_peers[0]));
        for region_id in batch1_peers
            .iter()
            .take(batch1_peers.len().saturating_sub(1))
        {
            assert!(state.mark_peer_connected(*region_id));
            assert!(!state.current_batch_has_all_peers_connected());
        }
        assert!(state.mark_peer_connected(*batch1_peers.last().unwrap()));
        assert!(state.current_batch_has_all_peers_connected());
    }

    #[test]
    fn test_startup_batch_state_meets_connected_threshold() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 16;
        cfg.startup_batch_region_threshold = 0;

        let mut state = StartupBatchState::new(&cfg, 1..=32);
        let batch_count = state.batch_count;
        let batch_id = (0..batch_count)
            .find(|&batch_id| state.batch_peer_ids(batch_id).len() >= 10)
            .unwrap();
        let batch_peers = state
            .batch_peer_ids(batch_id)
            .iter()
            .copied()
            .collect::<Vec<_>>();

        state.start_batch(batch_id, Some(Duration::from_secs(1)));
        for region_id in &batch_peers {
            assert!(state.mark_peer_activated(*region_id));
        }
        state.arm_current_batch_wait(Instant::now());

        let connected_threshold = (batch_peers.len() * 90).div_ceil(100);
        for region_id in batch_peers
            .iter()
            .take(connected_threshold.saturating_sub(1))
        {
            assert!(state.mark_peer_connected(*region_id));
            assert!(!state.current_batch_meets_connected_threshold(90));
        }
        assert!(state.mark_peer_connected(batch_peers[connected_threshold - 1]));
        assert!(state.current_batch_meets_connected_threshold(90));
        assert!(!state.current_batch_has_all_peers_connected());
    }

    #[test]
    fn test_startup_batch_state_balances_low_bit_skewed_region_ids() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 1000;
        cfg.startup_batch_region_threshold = 0;

        let state = StartupBatchState::new(&cfg, (1..=20_000).step_by(2));
        assert_eq!(state.batch_count, 10);
        let batch_sizes: Vec<_> = (0..state.batch_count)
            .map(|batch_id| state.batch_peer_ids(batch_id).len())
            .collect();

        assert_eq!(batch_sizes.iter().sum::<usize>(), 10_000);
        assert!(batch_sizes.iter().all(|&size| (900..=1100).contains(&size)));
    }

    #[test]
    fn test_startup_batch_state_arms_wait_after_full_activation() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 2;
        cfg.startup_batch_region_threshold = 0;

        let mut state = StartupBatchState::new(&cfg, [1, 2, 3, 4]);
        let batch_id = state.next_batch_to_activate().unwrap();
        let batch_peers = state
            .batch_peer_ids(batch_id)
            .iter()
            .copied()
            .collect::<Vec<_>>();

        state.start_batch(batch_id, Some(Duration::from_secs(1)));
        for region_id in batch_peers.iter().take(batch_peers.len().saturating_sub(1)) {
            assert!(state.mark_peer_activated(*region_id));
            assert!(!state.current_batch_is_fully_activated());
            assert_eq!(state.current_batch_started_at(), None);
            assert_eq!(state.current_batch_deadline(), None);
        }

        assert!(state.mark_peer_activated(*batch_peers.last().unwrap()));
        assert!(state.current_batch_is_fully_activated());
        assert_eq!(state.current_batch_started_at(), None);
        assert_eq!(state.current_batch_deadline(), None);

        let armed_at = Instant::now();
        state.arm_current_batch_wait(armed_at);
        assert_eq!(state.current_batch_started_at(), Some(armed_at));
        assert_eq!(
            state.current_batch_deadline(),
            Some(armed_at + Duration::from_secs(1))
        );
    }

    #[test]
    fn test_startup_batch_state_remove_peer_ignores_untracked_peer() {
        let mut cfg = Config::new();
        cfg.startup_peer_per_batch = 1;
        cfg.startup_batch_region_threshold = 0;

        let mut state = StartupBatchState::new(&cfg, [1, 2, 3, 4]);
        let batch_id = state.next_batch_to_activate().unwrap();
        state.start_batch(batch_id, Some(Duration::from_secs(1)));

        let unrelated_region_id = (1..10_000)
            .find(|region_id| {
                !state.batch_peer_ids(batch_id).contains(region_id)
                    && StartupBatchState::batch_id_for(*region_id, state.batch_count) == batch_id
            })
            .unwrap();
        assert!(!state.remove_peer(unrelated_region_id));
        assert_eq!(
            state.current_batch_size(),
            state.batch_peer_ids(batch_id).len()
        );
    }
}
