// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    fmt::{self, Display, Formatter},
    sync::{Arc, Mutex},
    time::Instant,
};

use collections::HashMap;
use pd_client::{PdClient, take_peer_address};
use rfstore::router::RaftStoreRouter;
use tikv::server::{Result, metrics::*, resolve::Callback};
use tikv_util::worker::{Runnable, Scheduler, Worker};

const STORE_ADDRESS_REFRESH_SECONDS: u64 = 60;

pub fn store_address_refresh_interval_secs() -> u64 {
    fail_point!("mock_store_refresh_interval_secs", |arg| arg
        .map_or(0, |e| e.parse().unwrap()));
    STORE_ADDRESS_REFRESH_SECONDS
}

/// A task for resolving store addresses.
pub struct Task {
    store_id: u64,
    cb: Callback,
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "resolve store {} address", self.store_id)
    }
}

struct StoreAddr {
    addr: String,
    // A failed refresh also advances this timestamp to bound PD retry traffic.
    last_refresh: Instant,
    refresh_pending: bool,
}

/// A runner for resolving store addresses.
struct Runner<RR>
where
    RR: RaftStoreRouter,
{
    pd_client: Arc<dyn PdClient>,
    store_addrs: Arc<Mutex<HashMap<u64, StoreAddr>>>,
    _router: RR,
}

impl<RR> Runner<RR>
where
    RR: RaftStoreRouter,
{
    fn resolve(&mut self, store_id: u64) -> Result<String> {
        if let Some(s) = self.store_addrs.lock().unwrap().get(&store_id) {
            // Coalesce cold lookups queued before the first PD response. A
            // scheduled refresh must still query PD even if it starts promptly.
            if !s.refresh_pending
                && s.last_refresh.elapsed().as_secs() < store_address_refresh_interval_secs()
            {
                return Ok(s.addr.clone());
            }
        }

        let result = self.get_address(store_id);
        let mut store_addrs = self.store_addrs.lock().unwrap();
        let addr = match result {
            Ok(addr) => addr,
            Err(e) => {
                // A transient PD outage does not invalidate a confirmed address.
                // Pace failed refreshes as well as successful ones.
                if let Some(s) = store_addrs.get_mut(&store_id) {
                    s.last_refresh = Instant::now();
                    s.refresh_pending = false;
                }
                return Err(e);
            }
        };

        let cache = StoreAddr {
            addr: addr.clone(),
            last_refresh: Instant::now(),
            refresh_pending: false,
        };
        store_addrs.insert(store_id, cache);

        Ok(addr)
    }

    fn get_address(&self, store_id: u64) -> Result<String> {
        let pd_client = Arc::clone(&self.pd_client);
        let mut s = match pd_client.get_store(store_id) {
            Ok(s) => s,
            // `get_store` will filter tombstone store, so here needs to handle
            // it explicitly.
            Err(pd_client::Error::StoreTombstone(_)) => {
                self.store_addrs.lock().unwrap().remove(&store_id);
                RESOLVE_STORE_COUNTER_STATIC.tombstone.inc();
                return Err(box_err!("store {} has been removed", store_id));
            }
            Err(e) => return Err(box_err!(e)),
        };
        // TODO
        // let mut group_id = None;
        // let mut state = self.state.lock().unwrap();
        // if state.status().get_mode() == ReplicationMode::DrAutoSync {
        // let state_id = state.status().get_dr_auto_sync().state_id;
        // if state.group.group_id(state_id, store_id).is_none() {
        // group_id = state.group.register_store(store_id, s.take_labels().into());
        // }
        // } else {
        // state.group.backup_store_labels(&mut s);
        // }
        // drop(state);
        // if let Some(group_id) = group_id {
        // self.router.report_resolved(store_id, group_id);
        // }
        let addr = take_peer_address(&mut s);
        // In some tests, we use empty address for store first,
        // so we should ignore here.
        // TODO: we may remove this check after we refactor the test.
        if addr.is_empty() {
            self.store_addrs.lock().unwrap().remove(&store_id);
            return Err(box_err!("invalid empty address for store {}", store_id));
        }
        Ok(addr)
    }
}

impl<RR> Runnable for Runner<RR>
where
    RR: RaftStoreRouter,
{
    type Task = Task;
    fn run(&mut self, task: Task) {
        let store_id = task.store_id;
        let resp = self.resolve(store_id);
        (task.cb)(resp)
    }
}

/// A store address resolver which is backed by a `PDClient`.
#[derive(Clone)]
pub struct PdStoreAddrResolver {
    sched: Scheduler<Task>,
    store_addrs: Arc<Mutex<HashMap<u64, StoreAddr>>>,
}

/// Creates a new `PdStoreAddrResolver`.
pub fn new_resolver<RR>(
    pd_client: Arc<dyn PdClient>,
    worker: &Worker,
    router: RR,
) -> PdStoreAddrResolver
where
    RR: RaftStoreRouter + 'static,
{
    let store_addrs = Arc::new(Mutex::new(HashMap::default()));
    let runner = Runner {
        pd_client,
        store_addrs: store_addrs.clone(),
        _router: router,
    };
    let scheduler = worker.start("addr-resolver", runner);

    PdStoreAddrResolver {
        sched: scheduler,
        store_addrs,
    }
}

impl tikv::server::StoreAddrResolver for PdStoreAddrResolver {
    fn resolve(
        &self,
        store_id: u64,
        cb: tikv::server::resolve::Callback,
    ) -> tikv::server::Result<()> {
        let cached = self
            .store_addrs
            .lock()
            .unwrap()
            .get_mut(&store_id)
            .map(|s| {
                let refresh = !s.refresh_pending
                    && s.last_refresh.elapsed().as_secs() >= store_address_refresh_interval_secs();
                if refresh {
                    s.refresh_pending = true;
                }
                (s.addr.clone(), refresh)
            });
        if let Some((addr, refresh)) = cached {
            if refresh {
                // Never put a known-address callback behind a blocking PD
                // lookup, including a lookup for a different Store. Elections
                // and recovery must be able to reconnect without PD.
                let task = Task {
                    store_id,
                    cb: Box::new(move |result| {
                        if let Err(e) = result {
                            warn!("refresh store address failed"; "store_id" => store_id, "err" => ?e);
                        }
                    }),
                };
                if let Err(e) = self.sched.schedule(task) {
                    if let Some(s) = self.store_addrs.lock().unwrap().get_mut(&store_id) {
                        s.refresh_pending = false;
                        s.last_refresh = Instant::now();
                    }
                    warn!("schedule store address refresh failed"; "store_id" => store_id, "err" => ?e);
                }
            }
            // Callers may reenter the resolver; do not hold the cache mutex.
            cb(Ok(addr));
            return Ok(());
        }
        let task = Task { store_id, cb };
        box_try!(self.sched.schedule(task));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::SocketAddr,
        ops::Sub,
        str::FromStr,
        sync::{Arc, Condvar, Mutex, mpsc},
        thread,
        time::{Duration, Instant},
    };

    use collections::HashMap;
    use futures::{StreamExt, channel::oneshot, executor::block_on};
    use grpcio::{Environment, ServerBuilder};
    use kvproto::{
        metapb,
        raft_serverpb::{Done, RaftMessage},
        tikvpb::{BatchRaftMessage, Tikv},
        tikvpb_grpc::create_tikv,
    };
    use pd_client::{PdClient, Result};
    use rfstore::router::RaftStoreBlackHole;
    use security::{GetSecurityManager, SecurityManager};
    use tikv::server::{Config, StoreAddrResolver, load_statistics::ThreadLoadPool};
    use tikv_util::config::{ReadableDuration, VersionTrack};

    use super::*;
    use crate::raft_client::{ConnectionBuilder, RaftClient};

    const STORE_ADDRESS_REFRESH_SECONDS: u64 = 60;

    struct MockPdClient {
        start: Instant,
        store: metapb::Store,
    }

    impl GetSecurityManager for MockPdClient {}

    impl PdClient for MockPdClient {
        fn get_store(&self, _: u64) -> Result<metapb::Store> {
            if self.store.get_state() == metapb::StoreState::Tombstone {
                // Simulate the behavior of `get_store` in pd client.
                return Err(pd_client::Error::StoreTombstone(format!(
                    "{:?}",
                    self.store
                )));
            }
            // The store address will be changed every millisecond.
            let mut store = self.store.clone();
            let mut sock = SocketAddr::from_str(store.get_address()).unwrap();
            sock.set_port(tikv_util::time::duration_to_ms(self.start.elapsed()) as u16);
            store.set_address(format!("{}:{}", sock.ip(), sock.port()));
            Ok(store)
        }
    }

    fn new_store(addr: &str, state: metapb::StoreState) -> metapb::Store {
        let mut store = metapb::Store::default();
        store.set_id(1);
        store.set_state(state);
        store.set_address(addr.into());
        store
    }

    fn new_runner(store: metapb::Store) -> Runner<RaftStoreBlackHole> {
        let client = MockPdClient {
            start: Instant::now(),
            store,
        };
        Runner {
            pd_client: Arc::new(client),
            store_addrs: Arc::default(),
            _router: RaftStoreBlackHole,
        }
    }

    const STORE_ADDR: &str = "127.0.0.1:12345";

    #[test]
    fn test_resolve_store_state_up() {
        let store = new_store(STORE_ADDR, metapb::StoreState::Up);
        let runner = new_runner(store);
        runner.get_address(0).unwrap();
    }

    #[test]
    fn test_resolve_store_state_offline() {
        let store = new_store(STORE_ADDR, metapb::StoreState::Offline);
        let runner = new_runner(store);
        runner.get_address(0).unwrap();
    }

    #[test]
    fn test_resolve_store_state_tombstone() {
        let store = new_store(STORE_ADDR, metapb::StoreState::Tombstone);
        let runner = new_runner(store);
        runner.get_address(0).unwrap_err();
    }

    #[test]
    fn test_resolve_store_peer_addr() {
        let mut store = new_store("127.0.0.1:12345", metapb::StoreState::Up);
        store.set_peer_address("127.0.0.1:22345".to_string());
        let runner = new_runner(store);
        assert_eq!(
            runner.get_address(0).unwrap(),
            "127.0.0.1:22345".to_string()
        );
    }

    #[test]
    fn test_store_address_refresh() {
        let store = new_store(STORE_ADDR, metapb::StoreState::Up);
        let store_id = store.get_id();
        let mut runner = new_runner(store);

        let interval = Duration::from_millis(2);

        let mut sock = runner.resolve(store_id).unwrap();

        thread::sleep(interval);
        // Expire the cache, and the address will be refreshed.
        {
            let mut store_addrs = runner.store_addrs.lock().unwrap();
            let s = store_addrs.get_mut(&store_id).unwrap();
            let now = Instant::now();
            s.last_refresh = now.sub(Duration::from_secs(STORE_ADDRESS_REFRESH_SECONDS + 1));
        }
        let mut new_sock = runner.resolve(store_id).unwrap();
        assert_ne!(sock, new_sock);

        thread::sleep(interval);
        // Remove the cache, and the address will be refreshed.
        runner.store_addrs.lock().unwrap().remove(&store_id);
        sock = new_sock;
        new_sock = runner.resolve(store_id).unwrap();
        assert_ne!(sock, new_sock);

        thread::sleep(interval);
        // Otherwise, the address will not be refreshed.
        sock = new_sock;
        new_sock = runner.resolve(store_id).unwrap();
        assert_eq!(sock, new_sock);
    }

    #[derive(Default)]
    struct PdState {
        stores: HashMap<u64, metapb::Store>,
        queries: Vec<u64>,
        blocked: bool,
        unavailable: bool,
    }

    #[derive(Default)]
    struct ControlledPdClient {
        state: Mutex<PdState>,
        changed: Condvar,
    }

    impl GetSecurityManager for ControlledPdClient {}

    impl PdClient for ControlledPdClient {
        fn get_store(&self, store_id: u64) -> Result<metapb::Store> {
            let mut state = self.state.lock().unwrap();
            state.queries.push(store_id);
            self.changed.notify_all();
            while state.blocked {
                state = self.changed.wait(state).unwrap();
            }
            if state.unavailable {
                return Err(pd_client::Error::Other(box_err!("PD unavailable")));
            }
            let store =
                state.stores.get(&store_id).cloned().ok_or_else(|| {
                    pd_client::Error::Other(box_err!("unknown store {}", store_id))
                })?;
            if store.get_state() == metapb::StoreState::Tombstone {
                return Err(pd_client::Error::StoreTombstone(store_id.to_string()));
            }
            Ok(store)
        }
    }

    struct ResolverSuite {
        worker: Worker,
        pd: Arc<ControlledPdClient>,
        resolver: PdStoreAddrResolver,
    }

    impl ResolverSuite {
        fn new(addr: &str) -> Self {
            let pd = Arc::new(ControlledPdClient::default());
            for id in [1, 2] {
                let mut store = new_store(addr, metapb::StoreState::Up);
                store.set_id(id);
                pd.state.lock().unwrap().stores.insert(id, store);
            }
            let worker = Worker::new("test-store-resolver");
            let resolver = new_resolver(pd.clone(), &worker, RaftStoreBlackHole);
            Self {
                worker,
                pd,
                resolver,
            }
        }

        fn lookup(&self, store_id: u64) -> tikv::server::Result<String> {
            let (tx, rx) = mpsc::channel();
            self.resolver.resolve(
                store_id,
                Box::new(move |result| {
                    let _ = tx.send(result);
                }),
            )?;
            rx.recv_timeout(Duration::from_secs(5)).unwrap()
        }

        // FIFO execution also waits for any earlier background refresh to finish.
        fn lookup_on_worker(&self, store_id: u64) -> tikv::server::Result<String> {
            let (tx, rx) = mpsc::channel();
            self.resolver
                .sched
                .schedule(Task {
                    store_id,
                    cb: Box::new(move |result| {
                        let _ = tx.send(result);
                    }),
                })
                .unwrap();
            rx.recv_timeout(Duration::from_secs(5)).unwrap()
        }

        fn expire(&self, store_id: u64) {
            self.resolver
                .store_addrs
                .lock()
                .unwrap()
                .get_mut(&store_id)
                .unwrap()
                .last_refresh =
                Instant::now() - Duration::from_secs(STORE_ADDRESS_REFRESH_SECONDS + 1);
        }

        fn wait_for_queries(&self, count: usize) {
            let state = self.pd.state.lock().unwrap();
            let (state, _) = self
                .pd
                .changed
                .wait_timeout_while(state, Duration::from_secs(5), |state| {
                    state.queries.len() < count
                })
                .unwrap();
            assert_eq!(state.queries.len(), count);
        }

        fn unblock_pd(&self) {
            self.pd.state.lock().unwrap().blocked = false;
            self.pd.changed.notify_all();
        }
    }

    impl Drop for ResolverSuite {
        fn drop(&mut self) {
            // An assertion failure must not leave the worker blocked in mock PD.
            self.unblock_pd();
            self.worker.stop();
        }
    }

    #[test]
    fn test_expired_addresses_bypass_blocked_pd_and_coalesce_refreshes() {
        let suite = ResolverSuite::new(STORE_ADDR);
        for id in [1, 2] {
            assert_eq!(suite.lookup(id).unwrap(), STORE_ADDR);
            suite.expire(id);
        }
        {
            let mut state = suite.pd.state.lock().unwrap();
            state.blocked = true;
            state.unavailable = true;
        }

        // The first refresh blocks the sole worker, but both known Stores and
        // all resolver clones must remain usable, even with expired addresses.
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
        suite.wait_for_queries(3);
        for _ in 0..32 {
            for id in [1, 2] {
                assert_eq!(suite.lookup(id).unwrap(), STORE_ADDR);
            }
        }
        let (tx, rx) = mpsc::channel();
        let resolver = suite.resolver.clone();
        suite
            .resolver
            .resolve(
                1,
                Box::new(move |result| {
                    result.unwrap();
                    resolver
                        .resolve(
                            2,
                            Box::new(move |nested| {
                                let _ = tx.send(nested);
                            }),
                        )
                        .unwrap();
                }),
            )
            .unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap(),
            STORE_ADDR
        );

        // An unknown Store cannot bypass PD or manufacture an address.
        let (tx, rx) = mpsc::channel();
        suite
            .resolver
            .resolve(
                3,
                Box::new(move |result| {
                    let _ = tx.send(result);
                }),
            )
            .unwrap();
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert_eq!(suite.pd.state.lock().unwrap().queries, vec![1, 2, 1]);
        suite.unblock_pd();
        assert!(
            rx.recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("PD unavailable")
        );

        // Failure keeps the confirmed addresses and throttles retries. Only one
        // refresh per known Store and the unknown lookup reached PD.
        for id in [1, 2] {
            assert_eq!(suite.lookup(id).unwrap(), STORE_ADDR);
            assert!(!suite.resolver.store_addrs.lock().unwrap()[&id].refresh_pending);
        }
        assert_eq!(suite.pd.state.lock().unwrap().queries, vec![1, 2, 1, 2, 3]);
    }

    #[test]
    fn test_background_refresh_replaces_confirmed_peer_address() {
        let suite = ResolverSuite::new(STORE_ADDR);
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
        suite
            .pd
            .state
            .lock()
            .unwrap()
            .stores
            .get_mut(&1)
            .unwrap()
            .set_peer_address("127.0.0.1:22345".into());
        suite.expire(1);
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
        assert_eq!(suite.lookup_on_worker(1).unwrap(), "127.0.0.1:22345");
        assert_eq!(suite.lookup(1).unwrap(), "127.0.0.1:22345");
        assert_eq!(suite.pd.state.lock().unwrap().queries, vec![1, 1]);
    }

    #[test]
    fn test_tombstone_refresh_invalidates_confirmed_address() {
        let suite = ResolverSuite::new(STORE_ADDR);
        suite.lookup(1).unwrap();
        suite
            .pd
            .state
            .lock()
            .unwrap()
            .stores
            .get_mut(&1)
            .unwrap()
            .set_state(metapb::StoreState::Tombstone);
        suite.expire(1);
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
        assert!(
            suite
                .lookup_on_worker(1)
                .unwrap_err()
                .to_string()
                .contains("has been removed")
        );
        assert!(!suite.resolver.store_addrs.lock().unwrap().contains_key(&1));
        suite.pd.state.lock().unwrap().unavailable = true;
        assert!(
            suite
                .lookup(1)
                .unwrap_err()
                .to_string()
                .contains("PD unavailable")
        );
    }

    #[test]
    fn test_empty_address_refresh_invalidates_confirmed_address() {
        let suite = ResolverSuite::new(STORE_ADDR);
        suite.lookup(1).unwrap();
        suite
            .pd
            .state
            .lock()
            .unwrap()
            .stores
            .get_mut(&1)
            .unwrap()
            .clear_address();
        suite.expire(1);
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
        assert!(
            suite
                .lookup_on_worker(1)
                .unwrap_err()
                .to_string()
                .contains("invalid empty address")
        );
        assert!(!suite.resolver.store_addrs.lock().unwrap().contains_key(&1));
        suite.pd.state.lock().unwrap().unavailable = true;
        assert!(
            suite
                .lookup(1)
                .unwrap_err()
                .to_string()
                .contains("PD unavailable")
        );
    }

    #[test]
    fn test_closed_refresh_queue_does_not_strand_known_address() {
        let suite = ResolverSuite::new(STORE_ADDR);
        suite.lookup(1).unwrap();
        suite.expire(1);
        suite.resolver.sched.stop();
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
        assert!(!suite.resolver.store_addrs.lock().unwrap()[&1].refresh_pending);
        assert_eq!(suite.lookup(1).unwrap(), STORE_ADDR);
    }

    #[derive(Clone)]
    struct ReconnectingRaftService {
        messages: mpsc::Sender<RaftMessage>,
        streams: mpsc::Sender<()>,
        disconnect: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
    }

    impl Tikv for ReconnectingRaftService {
        fn batch_raft(
            &mut self,
            ctx: grpcio::RpcContext<'_>,
            mut stream: grpcio::RequestStream<BatchRaftMessage>,
            sink: grpcio::ClientStreamingSink<Done>,
        ) {
            let messages = self.messages.clone();
            let mut disconnect = self.disconnect.lock().unwrap().take();
            self.streams.send(()).unwrap();
            ctx.spawn(async move {
                while let Some(batch) = stream.next().await {
                    let Ok(mut batch) = batch else {
                        return;
                    };
                    for msg in batch.take_msgs().into_iter() {
                        if messages.send(msg).is_err() {
                            return;
                        }
                    }
                    if let Some(disconnect) = disconnect.take() {
                        let _ = disconnect.await;
                        let _ = sink
                            .fail(grpcio::RpcStatus::new(grpcio::RpcStatusCode::UNAVAILABLE))
                            .await;
                        return;
                    }
                }
                let _ = sink.success(Done::default()).await;
            });
        }
    }

    #[test]
    fn test_raft_reconnects_with_expired_address_while_pd_is_blocked() {
        let env = Arc::new(Environment::new(1));
        let (messages, received) = mpsc::channel();
        let (streams, connected) = mpsc::channel();
        let (disconnect, disconnected) = oneshot::channel();
        let service = ReconnectingRaftService {
            messages,
            streams,
            disconnect: Arc::new(Mutex::new(Some(disconnected))),
        };
        let mut server = ServerBuilder::new(env.clone())
            .register_service(create_tikv(service))
            .bind("127.0.0.1", 0)
            .build()
            .unwrap();
        server.start();
        let (host, port) = server.bind_addrs().next().unwrap();
        let suite = ResolverSuite::new(&format!("{host}:{port}"));
        let cfg = Config {
            grpc_raft_conn_num: 1,
            raft_client_max_backoff: ReadableDuration::millis(100),
            ..Default::default()
        };
        let builder = ConnectionBuilder::new(
            env,
            Arc::new(VersionTrack::new(cfg)),
            Arc::new(SecurityManager::default()),
            suite.resolver.clone(),
            RaftStoreBlackHole,
            Arc::new(ThreadLoadPool::with_threshold(100)),
        );
        let mut client = RaftClient::new(builder);
        let mut message = RaftMessage::default();
        message.set_region_id(10);
        message.mut_to_peer().set_store_id(1);
        message
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgRequestPreVote);
        client.send(message.clone()).unwrap();
        client.flush();
        connected.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(
            received.recv_timeout(Duration::from_secs(5)).unwrap(),
            message
        );

        // Break a real streaming RPC after the resolver cache expires. The PD
        // refresh stays blocked throughout the second stream and vote delivery.
        suite.expire(1);
        {
            let mut state = suite.pd.state.lock().unwrap();
            state.blocked = true;
            state.unavailable = true;
        }
        disconnect.send(()).unwrap();
        suite.wait_for_queries(2);
        connected.recv_timeout(Duration::from_secs(5)).unwrap();
        message
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgRequestPreVoteResponse);
        client.send(message.clone()).unwrap();
        client.flush();
        assert_eq!(
            received.recv_timeout(Duration::from_secs(5)).unwrap(),
            message
        );
        assert!(suite.pd.state.lock().unwrap().blocked);
        assert_eq!(suite.pd.state.lock().unwrap().queries, vec![1, 1]);

        suite.unblock_pd();
        drop(client);
        let shutdown = server.shutdown();
        server.cancel_all_calls();
        block_on(shutdown).unwrap();
    }
}
