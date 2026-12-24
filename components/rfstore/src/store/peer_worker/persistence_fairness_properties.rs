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

//! Selection-count liveness properties for the production queue.
use super::*;

#[test]
fn test_random_eligible_heads_obey_parametric_no_starvation_oracle() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    let mut rng = StdRng::seed_from_u64(0x7426);
    for minimum in [1, IO_FAIR_MIN_UNIT_COST, 16 * 1024] {
        for _ in 0..128 {
            let tenants = rng.gen_range(2..=9u32);
            let target = rng.gen_range(0..tenants);
            let fenced = rng.gen_bool(0.5);
            let mut queue = ThroughputFairQueue::new(minimum, IO_FAIR_MAX_REJOIN_LAG);
            for id in 0..tenants {
                queue.push(
                    Some((u64::from(id) + 1, id)),
                    rng.gen_range(1..=2 * 1024 * 1024),
                    id,
                );
                queue.keyspaces.get_mut(&id).unwrap().throughput =
                    rng.gen_range(0..50) * minimum as u64;
            }
            queue.max_throughput = queue
                .keyspaces
                .values()
                .map(|q| q.throughput)
                .max()
                .unwrap();
            if fenced {
                queue.push(None, 1, tenants);
                queue.push(Some((100, 100)), 1, 100);
            }
            // A is the target's current charge. Only heads preceding the
            // earliest fence are eligible. The fixed minimum is injected into
            // both the production queue and the mathematical bound.
            let fence = queue.barrier_sequence();
            let a = queue.keyspaces[&target].throughput;
            let bound = 1 + queue
                .keyspaces
                .iter()
                .filter(|(id, q)| **id != target && q.tasks.front().unwrap().sequence < fence)
                .map(|(_, q)| {
                    if q.throughput > a {
                        0
                    } else {
                        (a - q.throughput) / minimum as u64 + 1
                    }
                })
                .sum::<u64>();
            let mut visits = 0;
            loop {
                let (expected, winner) = queue
                    .keyspaces
                    .iter()
                    .filter(|(_, q)| {
                        q.tasks
                            .front()
                            .is_some_and(|t| t.sequence < queue.barrier_sequence())
                    })
                    .map(|(&id, q)| ((q.throughput, q.tasks.front().unwrap().sequence, id), id))
                    .min()
                    .unwrap();
                let before_len = queue.len;
                let before_charge = queue.keyspaces[&winner].throughput;
                if rng.gen_bool(0.5) {
                    assert!(queue.pop(Some(0)).is_none());
                    assert_eq!(queue.len, before_len);
                    assert_eq!(queue.keyspaces[&winner].throughput, before_charge);
                    assert_eq!(
                        queue.keyspaces[&winner].tasks.front().unwrap().sequence,
                        expected.1
                    );
                }
                let (id, barrier, ..) = queue.pop(None).unwrap();
                assert_eq!(
                    id, winner,
                    "tie-break must be (throughput, sequence, keyspace)"
                );
                assert!(!barrier);
                visits += 1;
                assert!(
                    visits <= bound,
                    "minimum={}, A={}, target={}, visits={}, bound={}",
                    minimum,
                    a,
                    target,
                    visits,
                    bound
                );
                if id == target {
                    break;
                }
                queue.push(
                    Some((u64::from(id) + 1, id)),
                    rng.gen_range(1..=2 * 1024 * 1024),
                    id,
                );
            }
        }
    }
}

#[test]
fn test_continuously_eligible_tenant_is_served_within_derived_bound() {
    let minimum = IO_FAIR_MIN_UNIT_COST as u64;
    for tenants in [2, 5, 17, 65] {
        for cost in [0, IO_FAIR_MIN_UNIT_COST, 256 * 1024, 2 * 1024 * 1024] {
            for target in 0..tenants {
                let mut queue =
                    ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
                for id in 0..tenants {
                    queue.push(Some((id as u64 + 1, id)), cost, id);
                    queue.keyspaces.get_mut(&id).unwrap().throughput = u64::from(id % 5) * minimum;
                }
                // Fix the set of eligible tenants and their initial charges.
                // Every competing visit adds at least minimum until it exceeds A.
                let a = queue.keyspaces[&target].throughput;
                let bound = 1 + queue
                    .keyspaces
                    .iter()
                    .filter(|(id, _)| **id != target)
                    .map(|(_, q)| {
                        if q.throughput > a {
                            0
                        } else {
                            (a - q.throughput) / minimum + 1
                        }
                    })
                    .sum::<u64>();
                let mut served = false;
                for _ in 0..bound {
                    let (id, barrier, charged, _) = queue.pop(None).unwrap();
                    assert!(!barrier);
                    assert_eq!(charged, (cost as u64).max(minimum));
                    if id == target {
                        served = true;
                        break;
                    }
                    // Keep competitors backlogged. Each requeued item is younger
                    // than the target, including after charge saturation.
                    queue.push(Some((id as u64 + 1, id)), cost, id);
                }
                assert!(
                    served,
                    "tenants={}, target={}, cost={}, bound={}",
                    tenants, target, cost, bound
                );
            }
        }
    }
}

#[test]
fn test_saturated_charges_and_idle_reentry_cannot_starve_existing_heads() {
    for saturated in [false, true] {
        let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
        for id in 0..65 {
            queue.push(Some((u64::from(id) + 1, id)), 0, id);
        }
        if saturated {
            queue.max_throughput = u64::MAX;
            for q in queue.keyspaces.values_mut() {
                q.throughput = u64::MAX;
            }
        }
        let mut seen = HashSet::new();
        for _ in 0..65 {
            let id = queue.pop(None).unwrap().0;
            assert!(seen.insert(id), "a younger task overtook an eligible head");
            queue.push(Some((u64::from(id) + 1, id)), 0, id);
        }
        assert_eq!(seen.len(), 65);
        while queue.pop(None).is_some() {}
        let expired = StdInstant::now() - IO_FAIR_LEDGER_TTL - Duration::from_secs(1);
        for q in queue.keyspaces.values_mut() {
            q.last_active = expired;
        }
        queue.pushes_since_cleanup = IO_FAIR_LEDGER_CLEANUP_INTERVAL - 1;
        queue.push(Some((100, 100)), 0, 100);
        assert_eq!(queue.keyspaces.len(), 1);
        queue.push(Some((1, 0)), 0, 0);
        assert!(
            queue.keyspaces[&0].throughput
                >= queue
                    .max_throughput
                    .saturating_sub(IO_FAIR_MAX_REJOIN_LAG as u64)
        );
        assert_eq!(queue.pop(None).unwrap().0, 100);
        assert_eq!(queue.pop(None).unwrap().0, 0);
    }
}

#[test]
fn test_nonfitting_oversize_head_and_barrier_eventually_drain() {
    let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
    queue.push(Some((1, 1)), 2 * 1024 * 1024, 1);
    queue.push(None, 0, 2);
    queue.push(Some((2, 2)), 0, 3);
    let initial_charge = queue.keyspaces[&1].throughput;
    assert!(queue.pop(Some(256 * 1024)).is_none());
    assert_eq!(queue.keyspaces[&1].throughput, initial_charge);
    assert_eq!(queue.len, 3);
    assert_eq!(queue.pop(None).unwrap().0, 1);
    let (id, barrier, ..) = queue.pop(None).unwrap();
    assert_eq!(id, 2);
    assert!(barrier);
    queue.finish_barrier(StdInstant::now());
    assert_eq!(queue.pop(None).unwrap().0, 3);
    assert!(queue.pop(None).is_none());
    assert!(queue.pending_peers.is_empty());
}
