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
    // Allow a short overlap for Store polling. A transfer handshake must finish
    // in the same Store policy window in which it started.
    fn active_policy(&self, approved_until: Option<Instant>) -> Option<&IaLeaderTransferPolicy> {
        let (policy, refresh_at) = self.policy.as_ref()?;
        let deadline = match approved_until {
            Some(until) if until != *refresh_at => return None,
            Some(until) => until,
            None => *refresh_at + POLICY_REFRESH_TIMEOUT,
        };
        (Instant::now() < deadline).then_some(policy)
    }

    fn set_interval(&mut self, interval: Duration) {
        if self.heartbeat_interval != Some(interval) {
            self.heartbeat_interval = Some(interval);
            self.policy = None;
        }
    }

    fn can_return_to(&self, store_id: u64, approved_until: Option<Instant>) -> bool {
        self.active_policy(approved_until)
            .is_some_and(|p| !p.is_evicting(store_id))
    }

    /// Keep the FIFO head until it can use the shared transfer allowance.
    fn next_request(
        &mut self,
        window: Instant,
        try_acquire_slot: impl Fn() -> bool,
    ) -> Option<ReturnRequest> {
        // Bound work under the queue lock if many destinations were just evicted.
        for _ in 0..RETURNS_PER_SECOND {
            let front = self.requests.front()?;
            let evicted = self
                .active_policy(Some(window))?
                .is_evicting(front.target_store_id);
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
    pub(crate) fn can_return_to(&self, store_id: u64, approved_until: Option<Instant>) -> bool {
        self.queue.lock().can_return_to(store_id, approved_until)
    }

    pub(crate) fn accepts_leader(&self) -> bool {
        self.queue
            .lock()
            .active_policy(None)
            .is_some_and(|p| p.accepts_leader)
    }

    pub(crate) fn enqueue(&self, region: &metapb::Region, term: u64, target: &metapb::Peer) {
        let mut q = self.queue.lock();
        if q.can_return_to(target.store_id, None) && q.ids.insert(region.id) {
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
                let policy = ctl.ia_leader_transfer_policy(pd, &meta).await?;
                let mut q = self.queue.lock();
                let (Some(policy), Some(interval)) = (policy, q.heartbeat_interval) else {
                    *q = RecoveryQueue::default();
                    break;
                };
                next_refresh = Instant::now() + interval;
                q.policy = Some((policy, next_refresh));
            }
            let (request, more) = {
                let mut q = self.queue.lock();
                let request = q.next_request(next_refresh, || limiter.allow_voluntary());
                (request, !q.requests.is_empty())
            };
            if let Some(req) = request {
                router.send(
                    req.region,
                    PeerMsg::CasualMessage(CasualMessage::CheckIaLeader {
                        epoch: req.epoch,
                        term: req.term,
                        approved_until: next_refresh,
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
    fn test_superseded_ia_transfer_drops_reordered_replies() {
        use super::super::peer::{PendingLeaderTransfer, TRANSFER_LEADER_COMMAND_REPLY_CTX};
        let until = Some(Instant::now() + Duration::from_secs(60));
        let mut pending = PendingLeaderTransfer::new(2, 8, until);
        let first = pending.probe_context.clone();
        pending = PendingLeaderTransfer::new(2, 8, until);
        let current = pending.probe_context.clone();
        assert!(!pending.accepts(2, 8, &first));
        assert!(!pending.accepts(2, 8, &[]));
        assert!(!pending.accepts(2, 8, TRANSFER_LEADER_COMMAND_REPLY_CTX));
        assert!(pending.accepts(2, 8, &current));
        assert!(pending.accepts(2, 8, TRANSFER_LEADER_COMMAND_REPLY_CTX));

        // Forced evacuation to C supersedes B, including B's delayed lock fence.
        pending = PendingLeaderTransfer::new(3, 8, None);
        for reply in [&[][..], &current, TRANSFER_LEADER_COMMAND_REPLY_CTX] {
            assert!(!pending.accepts(2, 8, reply));
        }
        assert!(!pending.accepts(3, 7, &[]));
        assert!(!pending.accepts(3, 8, &current));
        assert!(pending.accepts(3, 8, &[]));
        assert!(pending.accepts(3, 8, TRANSFER_LEADER_COMMAND_REPLY_CTX));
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
            .block_on(ctl.ia_leader_transfer_policy(&*pd, &metapb::Store::default()))
            .unwrap()
            .unwrap();
        let mut queue = RecoveryQueue::default();
        let interval = Duration::from_secs(10);
        queue.set_interval(interval);
        let deadline = Instant::now() + interval;
        queue.policy = Some((policy, deadline));

        // A priority PD transfer can occupy the slot while Regions are queued.
        for region in [11, 12] {
            queue.ids.insert(region);
            queue.requests.push_back(ReturnRequest {
                target_store_id: 1,
                region,
                epoch: Default::default(),
                term: 1,
            });
        }
        assert!(queue.next_request(deadline, || false).is_none());
        for region in [11, 12] {
            assert_eq!(
                queue.next_request(deadline, || true).unwrap().region,
                region
            );
            assert!(!queue.ids.contains(&region));
        }

        assert!(queue.can_return_to(1, Some(deadline)));
        queue.policy.as_mut().unwrap().1 += interval;
        assert!(!queue.can_return_to(1, Some(deadline)));
        let expired = Instant::now();
        queue.policy.as_mut().unwrap().1 = expired;
        assert!(!queue.can_return_to(1, Some(expired)));
        assert!(queue.can_return_to(1, None));
        queue.policy.as_mut().unwrap().1 -= POLICY_REFRESH_TIMEOUT;
        assert!(!queue.can_return_to(1, None));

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
