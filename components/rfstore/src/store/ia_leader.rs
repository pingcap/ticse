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
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use kvproto::metapb;
use parking_lot::Mutex;
use pd_client::{
    PdClient,
    pd_control::{IaLeaderTransferPolicy, PdControl},
};
use resource_control::TransferLeaderLimiter;
use tikv_util::warn;

use super::{CasualMessage, PeerMsg};
use crate::RaftRouter;

const RETURNS_PER_SECOND: u32 = 32;
const POLICY_REFRESH_TIMEOUT: Duration = Duration::from_secs(3);

/// Selects one preferred data voter by rendezvous hashing stable Region and
/// Store IDs. Peer replacement on the same Store preserves cache affinity.
pub fn preferred_ia_leader(region: &metapb::Region) -> Option<&metapb::Peer> {
    region
        .get_peers()
        .iter()
        .filter(|p| p.role == metapb::PeerRole::Voter && !p.is_witness)
        .max_by_key(|p| {
            let mut key = [0; 16];
            key[..8].copy_from_slice(&region.id.to_le_bytes());
            key[8..].copy_from_slice(&p.store_id.to_le_bytes());
            (farmhash::fingerprint64(&key), p.store_id)
        })
}

struct ReturnRequest {
    target_store_id: u64,
    region: u64,
    epoch: metapb::RegionEpoch,
    term: u64,
}

#[derive(Default)]
struct RecoveryQueue {
    heartbeat_interval: Option<Duration>,
    policy: Option<(IaLeaderTransferPolicy, Instant)>,
    ids: HashSet<u64>,
    requests: VecDeque<ReturnRequest>,
}

impl RecoveryQueue {
    fn active_policy(&self) -> Option<&IaLeaderTransferPolicy> {
        let (policy, expires_at) = self.policy.as_ref()?;
        (Instant::now() < *expires_at).then_some(policy)
    }

    fn set_interval(&mut self, interval: Duration) {
        if self.heartbeat_interval != Some(interval) {
            self.heartbeat_interval = Some(interval);
            self.policy = None;
        }
    }

    fn can_return_to(&self, store_id: u64) -> bool {
        self.active_policy()
            .is_some_and(|p| !p.is_evicting(store_id))
    }

    /// Keep the FIFO head until it can use the shared transfer allowance.
    fn next_request(&mut self, try_acquire_slot: impl Fn() -> bool) -> Option<ReturnRequest> {
        // Bound work under the queue lock if many destinations were just evicted.
        for _ in 0..RETURNS_PER_SECOND {
            let front = self.requests.front()?;
            let evicted = self.active_policy()?.is_evicting(front.target_store_id);
            if !evicted && !try_acquire_slot() {
                return None;
            }
            let req = self.requests.pop_front().unwrap();
            self.ids.remove(&req.region);
            if !evicted {
                return Some(req);
            }
        }
        None
    }
}

/// Shares the last successful eviction check across a Store and bounds the
/// number of elective transfers initiated after a rolling restart.
#[derive(Default)]
pub(crate) struct IaLeaderRecovery {
    polling: AtomicBool,
    queue: Mutex<RecoveryQueue>,
}

impl IaLeaderRecovery {
    pub(crate) fn can_return_to(&self, store_id: u64) -> bool {
        self.queue.lock().can_return_to(store_id)
    }

    pub(crate) fn accepts_leader(&self) -> bool {
        self.queue
            .lock()
            .active_policy()
            .is_some_and(|p| p.accepts_leader)
    }

    pub(crate) fn enqueue(&self, region: &metapb::Region, term: u64, target: &metapb::Peer) {
        let mut q = self.queue.lock();
        if q.can_return_to(target.store_id) && q.ids.insert(region.id) {
            q.requests.push_back(ReturnRequest {
                target_store_id: target.store_id,
                region: region.id,
                epoch: region.get_region_epoch().clone(),
                term,
            });
        }
    }

    pub(crate) fn disable(&self) {
        let mut q = self.queue.lock();
        if q.heartbeat_interval.is_some() {
            *q = RecoveryQueue::default();
        }
    }

    pub(crate) fn refresh(
        self: &Arc<Self>,
        store: u64,
        pd: Arc<dyn PdClient>,
        router: RaftRouter,
        limiter: TransferLeaderLimiter,
        runtime: &tokio::runtime::Runtime,
        heartbeat_interval: Duration,
    ) {
        self.queue.lock().set_interval(heartbeat_interval);
        if self.polling.swap(true, Ordering::AcqRel) {
            return;
        }
        let recovery = self.clone();
        runtime.spawn(async move {
            tikv_util::defer! { recovery.polling.store(false, Ordering::Release) }
            let result = recovery.run(store, &*pd, router, limiter).await;
            if let Err(err) = result {
                *recovery.queue.lock() = RecoveryQueue::default();
                warn!("failed to refresh IA leader return policy"; "store_id" => store, "err" => ?err);
            }
        });
    }

    async fn run(
        &self,
        store: u64,
        pd: &dyn PdClient,
        router: RaftRouter,
        limiter: TransferLeaderLimiter,
    ) -> pd_client::pd_control::Result<()> {
        let mut ctl = PdControl::new(
            pd_client::Config::new(pd.get_leader_client_urls()),
            pd.get_security_mgr(),
        )?;
        ctl.set_timeout(POLICY_REFRESH_TIMEOUT);
        let mut next_refresh = Instant::now();
        loop {
            let refresh_due = {
                let q = self.queue.lock();
                if q.heartbeat_interval.is_none() {
                    break;
                }
                q.policy.is_none() || Instant::now() >= next_refresh
            };
            if refresh_due {
                let meta = pd
                    .get_store_async(store)
                    .await
                    .map_err(|err| pd_client::pd_control::Error::PdOtherError(err.to_string()))?;
                let policy = ctl.ia_leader_transfer_policy(&meta).await?;
                let mut q = self.queue.lock();
                let (Some(policy), Some(interval)) = (policy, q.heartbeat_interval) else {
                    *q = RecoveryQueue::default();
                    break;
                };
                next_refresh = Instant::now() + interval;
                q.policy = Some((policy, next_refresh + POLICY_REFRESH_TIMEOUT));
            }
            let (request, more) = {
                let mut q = self.queue.lock();
                let request = q.next_request(|| limiter.allow_voluntary());
                (request, !q.requests.is_empty())
            };
            if let Some(req) = request {
                router.send(
                    req.region,
                    PeerMsg::CasualMessage(CasualMessage::CheckIaLeader {
                        epoch: req.epoch,
                        term: req.term,
                    }),
                );
            }
            if !more {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1) / RETURNS_PER_SECOND).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ia_return_ack_crosses_store_heartbeat() {
        use kvproto::raft_serverpb::RaftMessage;
        use raft::eraftpb::MessageType;
        use raftstore::store::LocksStatus;
        use schema::schema::{StorageClass, StorageClassSpec};
        use test_pd_client::{TestPdClient, TestPdControlServer};
        use tikv_util::{
            store::new_peer,
            thread_group::{GroupProperties, mark_shutdown, set_properties},
        };
        use txn_types::{Key, PessimisticLock};

        use super::super::peer::TRANSFER_LEADER_COMMAND_REPLY_CTX;
        use crate::store::{initial_region, peer_fsm::PeerMsgHandler, tests::*};

        let mut region = initial_region(1, 1, 1);
        region.mut_peers().push(new_peer(2, 2));
        region.mut_peers().push(new_peer(3, 3));
        while preferred_ia_leader(&region).unwrap().store_id == 1 {
            region.id += 1;
        }
        let target = preferred_ia_leader(&region).unwrap().clone();
        set_properties(Some(GroupProperties::default()));
        let (engines, _dir) = new_test_engines_with_options(&region, |_| {});
        let mut fsm = new_test_peer_fsm(engines.clone(), &region).unwrap();
        let mut ctx = new_test_raft_ctx(engines, None);
        tikv_util::defer! { mark_shutdown() }
        ctx.cfg.enable_ia_sticky_leader = true;
        ctx.cfg.ia_sticky_leader_return_delay.0 = Duration::ZERO;
        ctx.global.store.id = 1;
        let meta = fsm.peer.mut_store().shard_meta.as_mut().unwrap();
        meta.set_property(
            kvengine::STORAGE_CLASS_KEY,
            &StorageClassSpec::from(StorageClass::Ia).marshal(),
        );
        let term = fsm.peer.get_store().applied_index_term();
        fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
        fsm.peer.raft_group.raft.term = term;
        fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
        fsm.peer.ia_return_wait_since = Some(Instant::now());
        let txn_ext = fsm.peer.txn_ext.clone();
        {
            let lock = PessimisticLock {
                primary: vec![b'p'; 640].into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 3000,
                for_update_ts: 10.into(),
                min_commit_ts: 0.into(),
                last_change_ts: 0.into(),
                versions_to_last_change: 0,
            };
            let mut locks = txn_ext.pessimistic_locks.write();
            locks.status = LocksStatus::Normal;
            locks
                .insert(vec![
                    (Key::from_raw(b"a"), lock.clone()),
                    (Key::from_raw(b"b"), lock),
                ])
                .unwrap();
        }

        let rt = tokio::runtime::Runtime::new().unwrap();
        let pd = Arc::new(TestPdClient::new(1, false));
        let server = TestPdControlServer::start(&rt, pd.clone(), |_| None);
        pd.set_http_endpoint(server.endpoint().into());
        pd.set_bootstrap(true);
        pd.put_store(ctx.global.store.clone()).unwrap();
        let recovery = ctx.global.ia_leaders.clone();
        let router = ctx.global.router.clone();
        recovery.queue.lock().set_interval(Duration::from_secs(10));
        let limiter = TransferLeaderLimiter::new(Default::default());
        let heartbeat = || {
            rt.block_on(recovery.run(1, &*pd, router.clone(), limiter.clone()))
                .unwrap()
        };
        let check = || {
            Box::new(PeerMsg::CasualMessage(CasualMessage::CheckIaLeader {
                epoch: region.get_region_epoch().clone(),
                term,
            }))
        };

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut ctx);
        let send_probe = |handler: &mut PeerMsgHandler<'_>| {
            handler.handle_msgs(&mut vec![check()]);
            let mut probe = std::mem::take(&mut handler.peer.raft_group.raft.msgs)
                .into_iter()
                .find(|m| m.get_msg_type() == MessageType::MsgTransferLeader)
                .expect("expected an outbound IA probe");
            probe.set_from(target.id);
            probe.set_to(handler.peer.peer_id());
            probe.set_index(handler.peer.get_store().applied_index());

            let mut ack = RaftMessage::default();
            ack.set_region_id(region.id);
            ack.set_region_epoch(region.get_region_epoch().clone());
            ack.set_from_peer(target.clone());
            ack.set_to_peer(handler.peer.peer.clone());
            ack.set_message(probe);
            ack
        };
        let reply = |ack| Box::new(PeerMsg::RaftMessage(ack));

        // An eviction learned after sending the probe invalidates the handshake.
        heartbeat();
        let ack = send_probe(&mut handler);
        pd.set_slow_store_evictions(&[target.store_id]);
        heartbeat();
        handler.handle_msgs(&mut vec![reply(ack)]);
        assert!(handler.peer.pending_leader_transfer.is_none());
        assert!(handler.peer.raft_group.raft.lead_transferee.is_none());

        // Each lock fits by itself. Rejecting their combined entry must also suppress
        // its fence.
        pd.set_slow_store_evictions(&[]);
        heartbeat();
        let lock_index = handler.peer.next_proposal_index();
        let entry_limit = std::mem::replace(&mut handler.ctx.cfg.raft_entry_max_size.0, 1024);
        let ack = send_probe(&mut handler);
        handler.handle_msgs(&mut vec![reply(ack)]);
        assert_eq!(handler.peer.next_proposal_index(), lock_index);
        assert!(handler.peer.pending_leader_transfer.is_none());
        assert!(handler.peer.raft_group.raft.lead_transferee.is_none());
        {
            let locks = txn_ext.pessimistic_locks.read();
            assert_eq!(locks.status, LocksStatus::Normal);
            assert_eq!(locks.len(), 2);
        }

        // Retry after the batch fits. A healthy refresh and a duplicate tick preserve
        // the probe.
        handler.ctx.cfg.raft_entry_max_size.0 = entry_limit;
        let mut ack = send_probe(&mut handler);
        heartbeat();
        handler.handle_msgs(&mut vec![check(), reply(ack.clone())]);

        // The target must have applied the new lock fence, even across another
        // heartbeat.
        let pending = handler.peer.pending_leader_transfer.as_ref().unwrap();
        let fence = pending.ia_fence_index.unwrap();
        assert_eq!(fence, lock_index + 1);
        ack.mut_message()
            .set_context(bytes::Bytes::from_static(TRANSFER_LEADER_COMMAND_REPLY_CTX));
        ack.mut_message().set_index(fence - 1);
        handler.handle_msgs(&mut vec![reply(ack.clone())]);
        assert!(handler.peer.raft_group.raft.lead_transferee.is_none());
        heartbeat();
        ack.mut_message().set_index(fence);
        handler.handle_msgs(&mut vec![reply(ack)]);
        assert_eq!(
            handler.peer.raft_group.raft.lead_transferee,
            Some(target.id)
        );
    }

    #[test]
    fn test_ia_queue_preserves_throttled_requests_and_expires_store_policy() {
        use test_pd_client::{TestPdClient, TestPdControlServer};

        let rt = tokio::runtime::Runtime::new().unwrap();
        let pd = Arc::new(TestPdClient::new(1, false));
        let server = TestPdControlServer::start(&rt, pd.clone(), |_| None);
        let ctl = PdControl::new(
            pd_client::Config::new(vec![server.endpoint().into()]),
            Default::default(),
        )
        .unwrap();
        let policy = rt
            .block_on(ctl.ia_leader_transfer_policy(&metapb::Store::default()))
            .unwrap()
            .unwrap();
        let recovery = IaLeaderRecovery::default();
        let interval = Duration::from_secs(10);
        let target = tikv_util::store::new_peer(1, 1);
        {
            let mut queue = recovery.queue.lock();
            queue.set_interval(interval);
            queue.policy = Some((policy, Instant::now() + interval));
        }
        let mut region = metapb::Region::default();
        for id in [11, 11, 12] {
            region.id = id;
            recovery.enqueue(&region, 1, &target);
        }
        let mut queue = recovery.queue.lock();
        assert!(queue.next_request(|| false).is_none());
        for region in [11, 12] {
            assert_eq!(queue.next_request(|| true).unwrap().region, region);
            assert!(!queue.ids.contains(&region));
        }

        assert!(queue.can_return_to(1));
        queue.policy.as_mut().unwrap().1 = Instant::now();
        assert!(!queue.can_return_to(1));

        queue.set_interval(interval * 2);
        assert!(queue.policy.is_none());
        assert_eq!(queue.heartbeat_interval, Some(interval * 2));
    }

    #[test]
    fn test_preferred_voter_affinity_and_distribution() {
        let mut region = metapb::Region::default();
        for id in 1..=5 {
            let mut peer = tikv_util::store::new_peer(id, 100 + id);
            if id == 4 {
                peer.role = metapb::PeerRole::Learner;
            }
            peer.is_witness = id == 5;
            region.mut_peers().push(peer);
        }
        let mut counts = [0; 3];
        for id in 1..=12_000 {
            region.id = id;
            let store = preferred_ia_leader(&region).unwrap().store_id;
            counts[(store - 1) as usize] += 1;
            region.mut_peers().reverse();
            for p in region.mut_peers().iter_mut() {
                p.id += 5;
            }
            assert_eq!(preferred_ia_leader(&region).unwrap().store_id, store);
        }
        assert!(
            counts.iter().all(|n| (3700..4300).contains(n)),
            "{:?}",
            counts
        );
    }
}
