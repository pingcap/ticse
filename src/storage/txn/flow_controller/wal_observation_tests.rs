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

//! WAL observations never install a byte rate or change byte ownership.

use super::*;

fn pressure(now: Instant, rate: f64, usage: u64) -> Pressure {
    Pressure {
        usage,
        soft: 1000,
        hard: 2000,
        min_rate: 100.0,
        rate,
        observed_at: now,
        age: Duration::ZERO,
        process_pressure: false,
    }
}

fn wal(current: u32, compacted: u32) -> WalPressureSnapshot {
    WalPressureSnapshot {
        current_epoch_id: current,
        compacted_epoch_id: compacted,
        epoch_rotate_len: 4,
        wait_events: 0,
    }
}

#[test]
fn test_wal_observation_never_estimates_capacity_or_limits_grants() {
    let now = Instant::now();
    let mut p = Policy::new(Duration::from_millis(5), 1 << 20, now);
    for second in 0..10 {
        let at = now + Duration::from_secs(second);
        p.set_wal_pressure(Some(wal(12 + second as u32, 9)));
        let id = p.enqueue(1, 4096, at).unwrap();
        let mut grants = p.tick(at, pressure(at, f64::INFINITY, 500), true);
        assert_eq!(grants.len(), 1);
        let grant = grants.pop().unwrap();
        assert_eq!(grant.id, id);
        assert!(p.snapshot().total_rate.is_infinite());
        assert!(p.raft_io_shadow_load(at, 100.0).safety_rate.is_infinite());
        assert!(p.snapshot().wal_source_available);
        assert_eq!(p.snapshot().wal_current_epoch, 12 + second as u32);
        p.refund(grant, at);
        assert!(p.drained());
    }
}

#[test]
fn test_wal_performance_recovery_requires_continuous_healthy_margin() {
    let now = Instant::now();
    let mut p = Policy::new(Duration::from_millis(5), 1 << 20, now);
    p.set_wal_pressure(Some(wal(12, 10)));
    p.tick(now, pressure(now, f64::INFINITY, 500), true);
    assert!(!p.wal_recovery_allowed());
    for second in 1..=6 {
        let at = now + Duration::from_secs(second);
        p.set_wal_pressure(Some(wal(12, 11)));
        p.tick(at, pressure(at, f64::INFINITY, 500), true);
        assert_eq!(p.wal_recovery_allowed(), second == 6);
    }
    let reset = now + Duration::from_secs(7);
    p.set_wal_pressure(Some(wal(13, 11)));
    p.tick(reset, pressure(reset, f64::INFINITY, 500), true);
    assert!(!p.wal_recovery_allowed());
    for second in 8..=13 {
        let at = now + Duration::from_secs(second);
        p.set_wal_pressure(Some(wal(13, 12)));
        p.tick(at, pressure(at, f64::INFINITY, 500), true);
        assert_eq!(p.wal_recovery_allowed(), second == 13);
    }
}

#[test]
fn test_low_wal_margin_does_not_hold_memory_emergency_exit() {
    let now = Instant::now();
    let mut p = Policy::new(Duration::from_millis(5), 1 << 20, now);
    p.set_wal_pressure(Some(wal(12, 9)));
    p.tick(now, pressure(now, 0.0, 2000), true);
    assert!(p.snapshot().global_fallback);
    for second in 1..=12 {
        let at = now + Duration::from_secs(second);
        p.tick(at, pressure(at, f64::INFINITY, 500), true);
    }
    assert!(!p.snapshot().global_fallback);
    assert!(p.snapshot().total_rate.is_infinite());
    assert!(!p.wal_recovery_allowed());
}
