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
use tikv_util::{debug, warn};

use super::{CasualMessage, PeerMsg};
use crate::RaftRouter;

const RETURNS_PER_BATCH: usize = 32;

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
    target: u64,
    region: u64,
    epoch: metapb::RegionEpoch,
    term: u64,
}

#[derive(Default)]
struct RecoveryQueue {
    open_until: Option<Instant>,
    accepts_leader: bool,
    ids: HashSet<u64>,
    requests: VecDeque<ReturnRequest>,
}

impl RecoveryQueue {
    fn is_open(&self) -> bool {
        self.open_until.is_some_and(|end| Instant::now() < end)
    }
}

/// Shares the last successful eviction check across a Store and bounds the
/// number of elective transfers initiated after a rolling restart.
#[derive(Default)]
pub(crate) struct IaLeaderRecovery {
    polling: AtomicBool,
    enabled: AtomicBool,
    queue: Mutex<RecoveryQueue>,
}

impl IaLeaderRecovery {
    pub(crate) fn is_open(&self) -> bool {
        self.queue.lock().is_open()
    }

    pub(crate) fn accepts_leader(&self) -> bool {
        let q = self.queue.lock();
        q.accepts_leader && q.is_open()
    }

    pub(crate) fn enqueue(&self, region: &metapb::Region, term: u64, target: u64) {
        let mut q = self.queue.lock();
        if q.is_open() && q.ids.insert(region.id) {
            q.requests.push_back(ReturnRequest {
                target,
                region: region.id,
                epoch: region.get_region_epoch().clone(),
                term,
            });
        }
    }

    pub(crate) fn disable(&self) {
        if self.enabled.swap(false, Ordering::AcqRel) {
            *self.queue.lock() = RecoveryQueue::default();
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
        self.enabled.store(true, Ordering::Release);
        if self.polling.swap(true, Ordering::AcqRel) {
            return;
        }
        let recovery = self.clone();
        runtime.spawn(async move {
            tikv_util::defer! { recovery.polling.store(false, Ordering::Release) }
            let result = recovery.run(store, &*pd, router, limiter, heartbeat_interval).await;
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
        heartbeat_interval: Duration,
    ) -> pd_client::pd_control::Result<()> {
        let mut ctl = PdControl::new(
            pd_client::Config::new(pd.get_leader_client_urls()),
            pd.get_security_mgr(),
        )?;
        let timeout = Duration::from_secs(3);
        ctl.set_timeout(timeout);
        let mut next_refresh = Instant::now();
        loop {
            if Instant::now() >= next_refresh {
                let meta = pd
                    .get_store_async(store)
                    .await
                    .map_err(|err| pd_client::pd_control::Error::PdOtherError(err.to_string()))?;
                let policy = ctl.ia_leader_transfer_policy(&meta).await?;
                let mut q = self.queue.lock();
                if policy == IaLeaderTransferPolicy::Paused || !self.enabled.load(Ordering::Acquire)
                {
                    *q = RecoveryQueue::default();
                    break;
                }
                next_refresh = Instant::now() + heartbeat_interval;
                q.open_until = Some(next_refresh + timeout);
                q.accepts_leader = policy == IaLeaderTransferPolicy::TransferInOrOut;
            }
            let requests: Vec<_> = {
                let mut q = self.queue.lock();
                if !q.is_open() || q.requests.is_empty() {
                    break;
                }
                let n = RETURNS_PER_BATCH.min(q.requests.len());
                q.requests.drain(..n).collect()
            };
            for req in requests {
                if !self.is_open() {
                    self.queue.lock().ids.remove(&req.region);
                    continue;
                }
                match ctl.allows_ia_region_return(req.region, req.target).await {
                    Ok(true) if self.is_open() && limiter.allow() => router.send(
                        req.region,
                        PeerMsg::CasualMessage(CasualMessage::CheckIaLeader {
                            epoch: req.epoch,
                            term: req.term,
                        }),
                    ),
                    Err(err) => {
                        debug!("unavailable IA Region return policy"; "region_id" => req.region, "err" => ?err)
                    }
                    _ => {}
                }
                self.queue.lock().ids.remove(&req.region);
            }
            if self.queue.lock().requests.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_superseded_ia_transfer_drops_reordered_replies() {
        use super::super::peer::{
            IA_LEADER_RETURN_CTX, PendingLeaderTransfer, TRANSFER_LEADER_COMMAND_REPLY_CTX,
        };
        let mut pending = PendingLeaderTransfer::new(2, 8, true);
        assert!(!pending.accepts(2, 8, &[]));
        assert!(!pending.accepts(2, 8, TRANSFER_LEADER_COMMAND_REPLY_CTX));
        assert!(pending.accepts(2, 8, IA_LEADER_RETURN_CTX));
        assert!(pending.accepts(2, 8, TRANSFER_LEADER_COMMAND_REPLY_CTX));

        // Forced evacuation to C supersedes B, including B's delayed lock fence.
        pending = PendingLeaderTransfer::new(3, 8, false);
        for reply in [
            &[][..],
            IA_LEADER_RETURN_CTX,
            TRANSFER_LEADER_COMMAND_REPLY_CTX,
        ] {
            assert!(!pending.accepts(2, 8, reply));
        }
        assert!(!pending.accepts(3, 7, &[]));
        assert!(!pending.accepts(3, 8, IA_LEADER_RETURN_CTX));
        assert!(pending.accepts(3, 8, &[]));
        assert!(pending.accepts(3, 8, TRANSFER_LEADER_COMMAND_REPLY_CTX));
    }

    #[test]
    fn test_preferred_voter_affinity_and_distribution() {
        let mut region = metapb::Region::default();
        for id in 1..=5 {
            let mut peer = metapb::Peer::default();
            peer.id = 100 + id;
            peer.store_id = id;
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
