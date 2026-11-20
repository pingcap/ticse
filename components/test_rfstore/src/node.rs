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
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex, RwLock},
};

use cloud_server::{Node, server::Result as ServerResult};
use collections::HashSet;
use concurrency_manager::ConcurrencyManager;
use health_controller::HealthController;
use kvproto::{raft_cmdpb::*, raft_serverpb::RaftMessage};
use pd_client::keyspace_config::KeyspaceConfigProvider;
use raftstore::{RegionInfoAccessor, coprocessor::CoprocessorHost, store::TxnExt};
use resource_control::{ResourceController, TransferLeaderLimiter};
use resource_metering::CollectorRegHandle;
use rfstore::{
    Error as RaftError, RaftRouter, Result,
    router::RaftStoreRouter,
    store::{
        Callback, Engines, LocalReader, RaftBatchSystem, StoreMeta, StoreMsg, Transport,
        TxnFileLockResolveLimiter, TxnFileLockResolveScheduler,
        config_manager::RfstoreConfigManager, worker::AutoSplitController,
    },
};
use sst_importer::SstImporter;
use test_pd_client::TestPdClient;
use test_raftstore::Config;
use tikv_util::{
    box_err,
    time::ThreadReadId,
    worker::{Builder as WorkerBuilder, LazyWorker},
};
use trace_event::types::TraceContext;

use crate::{Cluster, Filter, SimulateTransport, Simulator};

#[derive(Clone, Default)]
pub struct ChannelTransport {
    pub(crate) routers: Arc<Mutex<HashMap<u64, SimulateTransport<LocalReader>>>>,
}

impl Transport for ChannelTransport {
    fn send(&mut self, msg: RaftMessage) -> Result<()> {
        let to_store = msg.get_to_peer().get_store_id();
        let routers = self.routers.lock().unwrap();
        match routers.get(&to_store) {
            Some(h) => {
                h.send_raft_msg(msg);
                Ok(())
            }
            _ => Err(box_err!("missing sender for store {}", to_store)),
        }
    }

    fn need_flush(&self) -> bool {
        false
    }

    fn flush(&mut self) {}
}

type SimulateChannelTransport = SimulateTransport<ChannelTransport>;

pub struct NodeCluster {
    trans: ChannelTransport,
    pd_client: Arc<TestPdClient>,
    nodes: HashMap<u64, (Node, RegionInfoAccessor)>,
    local_readers: HashMap<u64, LocalReader>,
    simulate_trans: HashMap<u64, SimulateChannelTransport>,
    concurrency_managers: HashMap<u64, ConcurrencyManager>,
    txn_file_lock_resolve_limiters: HashMap<u64, TxnFileLockResolveLimiter>,
}

impl NodeCluster {
    pub fn new(pd_client: Arc<TestPdClient>) -> Self {
        Self {
            trans: ChannelTransport::default(),
            pd_client,
            nodes: HashMap::default(),
            local_readers: HashMap::default(),
            simulate_trans: HashMap::default(),
            concurrency_managers: HashMap::default(),
            txn_file_lock_resolve_limiters: HashMap::default(),
        }
    }

    pub fn get_node_router(&self, node_id: u64) -> SimulateTransport<LocalReader> {
        self.trans
            .routers
            .lock()
            .unwrap()
            .get(&node_id)
            .cloned()
            .unwrap()
    }

    pub fn get_node(&mut self, node_id: u64) -> Option<&mut Node> {
        self.nodes.get_mut(&node_id).map(|(node, _)| node)
    }

    pub fn get_concurrency_manager(&self, node_id: u64) -> ConcurrencyManager {
        self.concurrency_managers.get(&node_id).unwrap().clone()
    }

    /// Get the `TxnExt` of the region's peer on the node.
    pub fn get_txn_ext(&self, node_id: u64, region_id: u64) -> Option<Arc<TxnExt>> {
        self.local_readers.get(&node_id)?.get_txn_ext(region_id)
    }
}

impl Simulator for NodeCluster {
    fn run_node(
        &mut self,
        node_id: u64,
        cfg: Config,
        engines: Engines,
        store_meta: StoreMeta,
        router: RaftRouter,
        system: RaftBatchSystem,
    ) -> ServerResult<u64> {
        assert!(node_id == 0 || !self.nodes.contains_key(&node_id));
        let pd_worker = LazyWorker::new("test-pd-worker");

        let simulate_trans = SimulateTransport::new(self.trans.clone());
        let bg_worker = WorkerBuilder::new("background").thread_count(2).create();

        let mut rf_store_cfg = cfg.raft_store.clone();
        rf_store_cfg
            .validate(
                cfg.coprocessor.region_split_size,
                cfg.coprocessor.region_split_keys,
                cfg.coprocessor.enable_region_bucket,
                cfg.coprocessor.region_bucket_size,
            )
            .unwrap();

        let mut node = Node::new(
            system,
            &cfg.server,
            self.pd_client.clone(),
            bg_worker.clone(),
            "",
        );
        node.try_bootstrap_store(engines.clone())
            .unwrap_or_else(|e| panic!("failed to bootstrap node id: {}", e));

        // Create coprocessor.
        let mut coprocessor_host = CoprocessorHost::default();
        let region_info = RegionInfoAccessor::new(&mut coprocessor_host);

        let cm = ConcurrencyManager::new(1.into());
        let cm_clone = cm.clone();

        let store_path = Path::new(&cfg.storage.data_dir).to_owned();
        let importer = {
            let dir = store_path.join("import-sst");
            Arc::new(SstImporter::new(&cfg.import, dir, None, cfg.storage.api_version()).unwrap())
        };
        // self.importers.insert(node_id, importer.clone());

        let local_reader = LocalReader::new(
            engines.kv.clone(),
            store_meta.readers.clone(),
            router.clone(),
        );

        let mut resource_controller = ResourceController::new(Default::default());
        // Production nodes always install the transfer-leader limiter before rfstore
        // starts. Tests that boot rfstore directly need the same wiring to
        // avoid spawn-time unwraps.
        resource_controller
            .set_transfer_leader_limiter(TransferLeaderLimiter::new(cfg.resource_control.clone()));
        let (txn_file_lock_resolve_scheduler, _txn_file_lock_resolve_receiver) =
            tikv_util::worker::dummy_scheduler();
        let txn_file_lock_resolve_scheduler =
            TxnFileLockResolveScheduler::new(txn_file_lock_resolve_scheduler);
        let txn_file_lock_resolve_limiter =
            TxnFileLockResolveLimiter::new(rf_store_cfg.txn_file_lock_active_resolve.concurrency);

        let keyspace_config = Arc::new(KeyspaceConfigProvider::default());
        if cfg.pd.watch_keyspace_config {
            bg_worker.spawn_async_task(keyspace_config.clone().run(self.pd_client.clone()));
        }
        let started = node.start(
            engines,
            Box::new(simulate_trans.clone()),
            pd_worker,
            txn_file_lock_resolve_scheduler,
            Arc::new(Mutex::new(store_meta)),
            coprocessor_host,
            importer,
            cm,
            resource_controller,
            HealthController::default(),
            AutoSplitController::default(),
            CollectorRegHandle::new_for_test(),
            keyspace_config,
            region_info.clone(),
        );
        if started.is_err() {
            region_info.stop();
        }
        started?;
        assert!(node_id == 0 || node_id == node.id());

        let node_id = node.id();
        self.concurrency_managers.insert(node_id, cm_clone);
        self.txn_file_lock_resolve_limiters
            .insert(node_id, txn_file_lock_resolve_limiter);

        self.trans
            .routers
            .lock()
            .unwrap()
            .insert(node_id, SimulateTransport::new(local_reader.clone()));
        self.local_readers.insert(node_id, local_reader);
        self.nodes.insert(node_id, (node, region_info));
        self.simulate_trans.insert(node_id, simulate_trans);

        Ok(node_id)
    }

    fn stop_node(&mut self, node_id: u64) {
        if let Some((mut node, region_info)) = self.nodes.remove(&node_id) {
            node.stop();
            region_info.stop();
        }
        self.local_readers.remove(&node_id);
        self.txn_file_lock_resolve_limiters.remove(&node_id);
        self.trans.routers.lock().unwrap().remove(&node_id).unwrap();
    }

    fn get_rfstore_config_manager(&mut self, node_id: u64) -> RfstoreConfigManager {
        let txn_file_lock_resolve_limiter = self
            .txn_file_lock_resolve_limiters
            .get(&node_id)
            .unwrap()
            .clone();
        self.get_node(node_id)
            .unwrap()
            .mut_raft_batch_system()
            .get_rfstore_config_manager(txn_file_lock_resolve_limiter)
    }

    fn get_node_ids(&self) -> HashSet<u64> {
        self.nodes.keys().cloned().collect()
    }

    fn async_command_on_node(
        &self,
        node_id: u64,
        request: RaftCmdRequest,
        cb: Callback,
    ) -> Result<()> {
        if !self.trans.routers.lock().unwrap().contains_key(&node_id) {
            return Err(box_err!("missing sender for store {}", node_id));
        }

        let router = self
            .trans
            .routers
            .lock()
            .unwrap()
            .get(&node_id)
            .cloned()
            .unwrap();

        // PrepareMerge must sent as store message.
        let is_store_msg = request.has_admin_request()
            && request.get_admin_request().get_cmd_type() == AdminCmdType::PrepareMerge;
        if !is_store_msg {
            router.send_command(request, TraceContext::default(), cb);
        } else {
            router.send_store_msg(StoreMsg::PrepareMerge {
                region_id: request.get_header().region_id,
                req: request,
                callback: cb,
            });
        }
        Ok(())
    }

    fn send_raft_msg(&mut self, msg: RaftMessage) -> Result<()> {
        self.trans.send(msg)
    }

    fn get_router(&self, node_id: u64) -> Option<RaftRouter> {
        self.nodes.get(&node_id).map(|(node, _)| node.get_router())
    }

    fn add_send_filter(&mut self, node_id: u64, filter: Box<dyn Filter>) {
        self.simulate_trans
            .get_mut(&node_id)
            .unwrap()
            .add_filter(filter);
    }

    fn clear_send_filters(&mut self, node_id: u64) {
        self.simulate_trans
            .get_mut(&node_id)
            .unwrap()
            .clear_filters();
    }

    fn add_recv_filter(&mut self, node_id: u64, filter: Box<dyn Filter>) {
        let mut trans = self.trans.routers.lock().unwrap();
        trans.get_mut(&node_id).unwrap().add_filter(filter);
    }

    fn clear_recv_filters(&mut self, node_id: u64) {
        let mut trans = self.trans.routers.lock().unwrap();
        trans.get_mut(&node_id).unwrap().clear_filters();
    }

    fn async_read(
        &mut self,
        node_id: u64,
        batch_id: Option<ThreadReadId>,
        request: RaftCmdRequest,
        cb: Callback,
    ) {
        if !self.trans.routers.lock().unwrap().contains_key(&node_id) {
            let mut resp = RaftCmdResponse::default();
            let e: RaftError = box_err!("missing sender for store {}", node_id);
            resp.mut_header().set_error(e.into());
            cb.invoke_with_response(resp);
            return;
        }
        self.local_readers
            .get(&node_id)
            .unwrap()
            .read(batch_id, request, cb);
    }
}

// Compare to server cluster, node cluster does not have server layer and
// storage layer.
pub fn new_node_cluster(mut id: u16, count: usize) -> Cluster<NodeCluster> {
    // 0 is invalid cluster id.
    if id == 0 {
        id = 1;
    }
    let pd_client = Arc::new(TestPdClient::new(id as u64, false));
    let sim = Arc::new(RwLock::new(NodeCluster::new(Arc::clone(&pd_client))));
    Cluster::new(id, count, sim, pd_client)
}
