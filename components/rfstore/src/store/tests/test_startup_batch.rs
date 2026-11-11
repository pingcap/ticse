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

use std::sync::{Arc, Mutex, MutexGuard, atomic::Ordering};

use kvproto::metapb;
use tikv_util::{
    GLOBAL_SERVER_READINESS,
    thread_group::{GroupProperties, current_properties, mark_shutdown, set_properties},
};

use super::*;

static STARTUP_BATCH_TEST_MUTEX: Mutex<()> = Mutex::new(());

struct StartupBatchTestGuard {
    // Fields drop in declaration order, so restore readiness before releasing
    // the test mutex.
    _readiness_guard: ReadinessGuard,
    _properties_guard: ThreadGroupPropertiesGuard,
    _mutex_guard: MutexGuard<'static, ()>,
}

impl StartupBatchTestGuard {
    fn new() -> Self {
        let mutex_guard = STARTUP_BATCH_TEST_MUTEX.lock().unwrap();
        ::test_util::init_log_for_test();

        let properties_guard = ThreadGroupPropertiesGuard::capture();
        set_properties(Some(GroupProperties::default()));

        let readiness_guard = ReadinessGuard::capture();
        GLOBAL_SERVER_READINESS
            .startup_peer_activation_completed
            .store(false, Ordering::SeqCst);

        Self {
            _readiness_guard: readiness_guard,
            _properties_guard: properties_guard,
            _mutex_guard: mutex_guard,
        }
    }
}

struct ThreadGroupPropertiesGuard {
    properties: Option<GroupProperties>,
}

impl ThreadGroupPropertiesGuard {
    fn capture() -> Self {
        Self {
            properties: current_properties(),
        }
    }
}

impl Drop for ThreadGroupPropertiesGuard {
    fn drop(&mut self) {
        set_properties(self.properties.take());
    }
}

struct ReadinessGuard {
    startup_peer_activation_completed: bool,
    connected_to_pd: bool,
    raft_peers_caught_up: bool,
}

impl ReadinessGuard {
    fn capture() -> Self {
        Self {
            startup_peer_activation_completed: GLOBAL_SERVER_READINESS
                .startup_peer_activation_completed
                .load(Ordering::SeqCst),
            connected_to_pd: GLOBAL_SERVER_READINESS
                .connected_to_pd
                .load(Ordering::SeqCst),
            raft_peers_caught_up: GLOBAL_SERVER_READINESS
                .raft_peers_caught_up
                .load(Ordering::SeqCst),
        }
    }
}

impl Drop for ReadinessGuard {
    fn drop(&mut self) {
        GLOBAL_SERVER_READINESS
            .startup_peer_activation_completed
            .store(self.startup_peer_activation_completed, Ordering::SeqCst);
        GLOBAL_SERVER_READINESS
            .connected_to_pd
            .store(self.connected_to_pd, Ordering::SeqCst);
        GLOBAL_SERVER_READINESS
            .raft_peers_caught_up
            .store(self.raft_peers_caught_up, Ordering::SeqCst);
    }
}

#[test]
fn test_startup_batch_activates_and_advances_on_connected() {
    let _test_guard = StartupBatchTestGuard::new();

    let (engines, _tmp_dir) = new_test_engines();
    let mut raft_ctx = new_test_raft_ctx(engines, None);
    raft_ctx.global.store.set_id(1);
    raft_ctx.cfg.startup_peer_per_batch = 2;
    raft_ctx.cfg.startup_batch_region_threshold = 0;
    raft_ctx.cfg.startup_batch_connected_threshold_percent = 100;

    let region_ids = vec![4, 8, 1, 5, 2, 6];
    let startup_batch_state = StartupBatchState::new(&raft_ctx.cfg, region_ids.iter().copied());
    assert!(startup_batch_state.enabled);
    let first_batch = startup_batch_state.next_batch_to_activate().unwrap();
    let first_batch_peers = startup_batch_state
        .batch_peer_ids(first_batch)
        .iter()
        .copied()
        .collect::<Vec<_>>();
    let second_batch = ((first_batch + 1)..startup_batch_state.batch_count)
        .find(|&batch_id| !startup_batch_state.batch_peer_ids(batch_id).is_empty())
        .unwrap();
    let second_batch_peers = startup_batch_state
        .batch_peer_ids(second_batch)
        .iter()
        .copied()
        .collect::<Vec<_>>();

    let store_meta = Arc::new(Mutex::new(StoreMeta::new(PENDING_MSG_CAP)));
    let mut store_ctx = StoreContext::new(raft_ctx, store_meta, startup_batch_state);

    let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
    let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
    store_ctx.global.router = RaftRouter::new(peer_sender, store_sender);

    let (_store_tx, store_rx) = tikv_util::mpsc::unbounded();
    let mut store_fsm = StoreFsm::new(store_rx, &store_ctx.cfg);

    let mut epoch = metapb::RegionEpoch::default();
    epoch.set_version(INIT_EPOCH_VER);
    epoch.set_conf_ver(INIT_EPOCH_CONF_VER);

    for &region_id in &region_ids {
        let peer_id = 1000 + region_id;
        let peer = new_peer(1, peer_id);
        let peer_fsm = PeerFsm::replicate(
            1,
            &store_ctx.cfg,
            store_ctx.global.engines.clone(),
            region_id,
            epoch.clone(),
            peer,
            store_ctx.global.read_scheduler.clone(),
        )
        .unwrap();
        peer_fsm.startup_state.manage_as_inactive();
        let applier = Applier::new_from_peer(&peer_fsm);
        store_ctx.insert_peer(region_id, PeerStates::new(applier, peer_fsm));
    }

    let mut handler = StoreMsgHandler::new(&mut store_fsm, &mut store_ctx);
    let mut store = metapb::Store::default();
    store.set_id(1);

    handler.handle_msg(StoreMsg::Start { store });
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch(),
        Some(first_batch)
    );
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch_started_at(),
        None
    );
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch_deadline(),
        None
    );
    for region_id in &region_ids {
        let is_in_first_batch = first_batch_peers.contains(region_id);
        assert_eq!(
            handler.ctx.get_peer(*region_id).startup_state.is_inactive(),
            !is_in_first_batch,
        );
    }

    let mut started = vec![];
    while let Ok((region_id, msg)) = peer_receiver.try_recv() {
        if matches!(*msg, PeerMsg::Start) {
            started.push(region_id);
        }
    }
    started.sort_unstable();
    let mut expected_started = first_batch_peers.clone();
    expected_started.sort_unstable();
    assert_eq!(started, expected_started);

    for region_id in &first_batch_peers {
        handler.handle_msg(StoreMsg::PeerStartupActivated(*region_id));
    }
    assert!(
        handler
            .ctx
            .startup_batch_state
            .current_batch_started_at()
            .is_some()
    );
    assert!(
        handler
            .ctx
            .startup_batch_state
            .current_batch_deadline()
            .is_some()
    );

    for region_id in first_batch_peers
        .iter()
        .take(first_batch_peers.len().saturating_sub(1))
    {
        handler.handle_msg(StoreMsg::PeerStartupConnected(*region_id));
        assert_eq!(
            handler.ctx.startup_batch_state.current_batch(),
            Some(first_batch)
        );
    }
    handler.handle_msg(StoreMsg::PeerStartupConnected(
        *first_batch_peers.last().unwrap(),
    ));
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch(),
        Some(second_batch)
    );
    for region_id in &region_ids {
        let is_active =
            first_batch_peers.contains(region_id) || second_batch_peers.contains(region_id);
        assert_eq!(
            handler.ctx.get_peer(*region_id).startup_state.is_inactive(),
            !is_active,
        );
    }

    let mut started = vec![];
    while let Ok((region_id, msg)) = peer_receiver.try_recv() {
        if matches!(*msg, PeerMsg::Start) {
            started.push(region_id);
        }
    }
    started.sort_unstable();
    let mut expected_started = second_batch_peers.clone();
    expected_started.sort_unstable();
    assert_eq!(started, expected_started);

    mark_shutdown();
}

#[test]
fn test_cold_peer_completes_startup_batch_without_leader() {
    let _test_guard = StartupBatchTestGuard::new();

    let mut region = cold_test_region();
    region.mut_peers().push(new_peer(2, 2));
    region.mut_peers().push(new_peer(3, 3));
    let (engines, _tmp_dir) = new_test_engines_with_region(&region);
    let mut peer_fsm = new_test_peer_fsm(engines.clone(), &region).unwrap();
    peer_fsm.startup_state.manage_as_inactive();
    assert!(peer_fsm.startup_state.activate());

    let mut raft_ctx = new_test_raft_ctx(engines, None);
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
    let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
    raft_ctx.global.router = RaftRouter::new(peer_sender, store_sender);

    let mut msgs = vec![Box::new(PeerMsg::Start)];
    PeerMsgHandler::new(&mut peer_fsm, &mut raft_ctx).handle_msgs(&mut msgs);
    assert!(peer_fsm.peer.is_cold());
    assert_eq!(peer_fsm.peer.leader_id(), raft::INVALID_ID);

    peer_fsm.maybe_report_startup_connected(&mut raft_ctx);
    assert!(matches!(
        store_receiver.try_recv(),
        Ok(StoreMsg::PeerStartupActivated(1))
    ));
    assert!(matches!(
        store_receiver.try_recv(),
        Ok(StoreMsg::PeerStartupConnected(1))
    ));

    mark_shutdown();
}

#[test]
fn test_startup_batch_final_batch_waits_for_peer_activation_before_ready() {
    let _test_guard = StartupBatchTestGuard::new();

    let (engines, _tmp_dir) = new_test_engines();
    let mut raft_ctx = new_test_raft_ctx(engines, None);
    raft_ctx.global.store.set_id(1);
    raft_ctx.cfg.startup_peer_per_batch = 1;
    raft_ctx.cfg.startup_batch_region_threshold = 0;

    // Pick two region IDs that end up in the same startup batch so the first
    // activated batch is also the final batch (no connectivity progress needed
    // to complete activation).
    let mut chosen_region_ids = None;
    for first in 1..=1024 {
        for second in (first + 1)..=1024 {
            let state = StartupBatchState::new(&raft_ctx.cfg, [first, second]);
            if !state.enabled {
                continue;
            }
            let first_batch = state.next_batch_to_activate().unwrap();
            if !state.has_pending_batch_after(first_batch) {
                chosen_region_ids = Some(([first, second], state, first_batch));
                break;
            }
        }
        if chosen_region_ids.is_some() {
            break;
        }
    }
    let (region_ids, startup_batch_state, batch_id) =
        chosen_region_ids.expect("failed to find region ids that map into a single batch");

    let store_meta = Arc::new(Mutex::new(StoreMeta::new(PENDING_MSG_CAP)));
    let mut store_ctx = StoreContext::new(raft_ctx, store_meta, startup_batch_state);

    let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
    let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
    store_ctx.global.router = RaftRouter::new(peer_sender, store_sender);

    let (_store_tx, store_rx) = tikv_util::mpsc::unbounded();
    let mut store_fsm = StoreFsm::new(store_rx, &store_ctx.cfg);

    let mut epoch = metapb::RegionEpoch::default();
    epoch.set_version(INIT_EPOCH_VER);
    epoch.set_conf_ver(INIT_EPOCH_CONF_VER);

    for region_id in region_ids {
        let peer = new_peer(1, 1000 + region_id);
        let peer_fsm = PeerFsm::replicate(
            1,
            &store_ctx.cfg,
            store_ctx.global.engines.clone(),
            region_id,
            epoch.clone(),
            peer,
            store_ctx.global.read_scheduler.clone(),
        )
        .unwrap();
        peer_fsm.startup_state.manage_as_inactive();
        let applier = Applier::new_from_peer(&peer_fsm);
        store_ctx.insert_peer(region_id, PeerStates::new(applier, peer_fsm));
    }

    let mut handler = StoreMsgHandler::new(&mut store_fsm, &mut store_ctx);
    let mut store = metapb::Store::default();
    store.set_id(1);

    handler.handle_msg(StoreMsg::Start { store });
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch(),
        Some(batch_id)
    );
    assert!(
        !GLOBAL_SERVER_READINESS
            .startup_peer_activation_completed
            .load(Ordering::SeqCst)
    );

    let mut started = vec![];
    while let Ok((region_id, msg)) = peer_receiver.try_recv() {
        if matches!(*msg, PeerMsg::Start) {
            started.push(region_id);
        }
    }
    started.sort_unstable();
    let mut expected_started = region_ids.to_vec();
    expected_started.sort_unstable();
    assert_eq!(started, expected_started);
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch_started_at(),
        None
    );
    assert_eq!(
        handler.ctx.startup_batch_state.current_batch_deadline(),
        None
    );

    for region_id in region_ids {
        handler.handle_msg(StoreMsg::PeerStartupActivated(region_id));
    }
    assert!(
        GLOBAL_SERVER_READINESS
            .startup_peer_activation_completed
            .load(Ordering::SeqCst)
    );
    assert!(handler.ctx.startup_batch_state.activation_completed);
    assert_eq!(handler.ctx.startup_batch_state.current_batch(), None);

    mark_shutdown();
}
