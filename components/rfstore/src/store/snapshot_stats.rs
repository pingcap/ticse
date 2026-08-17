// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Mutex, time::Duration};

use kvproto::pdpb::SnapshotStat;
use tikv_util::time::Instant;

use super::metrics::{SNAPSHOT_STAT_COUNTER_VEC, SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC};

const SNAPSHOT_TIMING_CONTEXT_MAGIC: &[u8; 4] = b"CSES";
const SNAPSHOT_TIMING_CONTEXT_VERSION: u8 = 1;
const SNAPSHOT_TIMING_CONTEXT_LEN: usize = 4 + 1 + 8;
const MAX_PENDING_SNAPSHOT_STATS: usize = 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) struct GeneratedSnapshotTiming {
    pub(crate) started_at: Instant,
    pub(crate) generate_duration: Duration,
    pub(crate) transport_size: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingSnapshotTiming {
    pub(crate) snapshot_index: u64,
    pub(crate) started_at: Instant,
    pub(crate) sent_at: Instant,
    pub(crate) generate_duration: Duration,
    pub(crate) source_wait_duration: Duration,
    pub(crate) transport_size: u64,
}

impl PendingSnapshotTiming {
    pub(crate) fn new(
        snapshot_index: u64,
        generated: GeneratedSnapshotTiming,
        sent_at: Instant,
    ) -> Self {
        let elapsed_before_send = sent_at.saturating_duration_since(generated.started_at);
        Self {
            snapshot_index,
            started_at: generated.started_at,
            sent_at,
            generate_duration: generated.generate_duration,
            source_wait_duration: elapsed_before_send.saturating_sub(generated.generate_duration),
            transport_size: generated.transport_size,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SnapshotApplyTiming {
    pub(crate) wait_duration: Duration,
    pub(crate) queued_at: Instant,
}

impl SnapshotApplyTiming {
    pub(crate) fn from_wait_duration(wait_duration: Duration, queued_at: Instant) -> Self {
        Self {
            wait_duration,
            queued_at,
        }
    }

    pub(crate) fn finish_waiting(self, apply_started_at: Instant) -> Duration {
        self.wait_duration
            .saturating_add(apply_started_at.saturating_duration_since(self.queued_at))
    }
}

pub(crate) fn encode_target_wait_duration(wait_duration: Duration) -> Vec<u8> {
    let wait_micros = wait_duration.as_micros().min(u64::MAX as u128) as u64;
    let mut context = Vec::with_capacity(SNAPSHOT_TIMING_CONTEXT_LEN);
    context.extend_from_slice(SNAPSHOT_TIMING_CONTEXT_MAGIC);
    context.push(SNAPSHOT_TIMING_CONTEXT_VERSION);
    context.extend_from_slice(&wait_micros.to_le_bytes());
    context
}

pub(crate) fn decode_target_wait_duration(context: &[u8]) -> Option<Duration> {
    if context.len() != SNAPSHOT_TIMING_CONTEXT_LEN
        || &context[..4] != SNAPSHOT_TIMING_CONTEXT_MAGIC
        || context[4] != SNAPSHOT_TIMING_CONTEXT_VERSION
    {
        return None;
    }
    let mut wait_micros = [0; 8];
    wait_micros.copy_from_slice(&context[5..]);
    Some(Duration::from_micros(u64::from_le_bytes(wait_micros)))
}

pub(crate) fn build_snapshot_stat(
    region_id: u64,
    pending: PendingSnapshotTiming,
    target_wait_duration: Duration,
    finished_at: Instant,
) -> Option<SnapshotStat> {
    let total_duration = finished_at.saturating_duration_since(pending.started_at);
    if total_duration < Duration::from_secs(1) {
        return None;
    }

    let explicit_wait_duration = pending
        .source_wait_duration
        .saturating_add(target_wait_duration);
    let send_duration = total_duration
        .saturating_sub(pending.generate_duration)
        .saturating_sub(explicit_wait_duration);
    let execution_duration = pending.generate_duration.saturating_add(send_duration);
    let waiting_duration = total_duration.saturating_sub(execution_duration);

    let mut stat = SnapshotStat::default();
    stat.set_region_id(region_id);
    stat.set_generate_duration_sec(pending.generate_duration.as_secs());
    stat.set_send_duration_sec(send_duration.as_secs());
    stat.set_total_duration_sec(total_duration.as_secs());
    stat.set_transport_size(pending.transport_size);
    SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
        .execution
        .observe(execution_duration.as_secs_f64());
    SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
        .waiting
        .observe(waiting_duration.as_secs_f64());
    SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
        .total
        .observe(total_duration.as_secs_f64());
    Some(stat)
}

#[derive(Default)]
pub(crate) struct SnapshotStatsCollector {
    pending: Mutex<VecDeque<SnapshotStat>>,
}

impl SnapshotStatsCollector {
    pub(crate) fn collect(&self, stat: SnapshotStat) {
        let mut pending = self.pending.lock().unwrap();
        if pending.len() == MAX_PENDING_SNAPSHOT_STATS {
            pending.pop_front();
            SNAPSHOT_STAT_COUNTER_VEC.dropped.inc();
        }
        pending.push_back(stat);
        SNAPSHOT_STAT_COUNTER_VEC.collected.inc();
    }

    pub(crate) fn drain_for_heartbeat(&self) -> Vec<SnapshotStat> {
        let mut pending = self.pending.lock().unwrap();
        let stats = pending.drain(..).collect::<Vec<_>>();
        SNAPSHOT_STAT_COUNTER_VEC.drained.inc_by(stats.len() as u64);
        stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_target_wait_context_round_trip() {
        let duration = Duration::from_micros(12_345_678);
        let context = encode_target_wait_duration(duration);
        assert_eq!(decode_target_wait_duration(&context), Some(duration));
        assert_eq!(decode_target_wait_duration(b"not-cse-timing"), None);
    }

    #[test]
    fn test_snapshot_stat_excludes_waiting_from_send_duration() {
        let execution_sum = SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
            .execution
            .get_sample_sum();
        let waiting_sum = SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
            .waiting
            .get_sample_sum();
        let total_sum = SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC.total.get_sample_sum();
        let started_at = Instant::now_coarse();
        let pending = PendingSnapshotTiming {
            snapshot_index: 42,
            started_at,
            sent_at: started_at + Duration::from_secs(5),
            generate_duration: Duration::from_secs(2),
            source_wait_duration: Duration::from_secs(3),
            transport_size: 1024,
        };
        let stat = build_snapshot_stat(
            7,
            pending,
            Duration::from_secs(5),
            started_at + Duration::from_secs(20),
        )
        .unwrap();

        assert_eq!(stat.get_region_id(), 7);
        assert_eq!(stat.get_generate_duration_sec(), 2);
        assert_eq!(stat.get_send_duration_sec(), 10);
        assert_eq!(stat.get_total_duration_sec(), 20);
        assert_eq!(stat.get_transport_size(), 1024);
        assert_eq!(
            SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
                .execution
                .get_sample_sum(),
            execution_sum + 12.0
        );
        assert_eq!(
            SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC
                .waiting
                .get_sample_sum(),
            waiting_sum + 8.0
        );
        assert_eq!(
            SNAPSHOT_STAT_DURATION_HISTOGRAM_VEC.total.get_sample_sum(),
            total_sum + 20.0
        );
    }

    #[test]
    fn test_snapshot_stats_are_drained_once() {
        let collector = SnapshotStatsCollector::default();
        for region_id in 0..3 {
            let mut stat = SnapshotStat::default();
            stat.set_region_id(region_id);
            collector.collect(stat);
        }

        assert_eq!(collector.drain_for_heartbeat().len(), 3);
        assert!(collector.drain_for_heartbeat().is_empty());
    }

    #[test]
    fn test_snapshot_apply_timing_adds_only_explicit_queue_waits() {
        let started_at = Instant::now_coarse();
        let timing = SnapshotApplyTiming::from_wait_duration(
            Duration::from_secs(7),
            started_at + Duration::from_secs(13),
        );

        assert_eq!(
            timing.finish_waiting(started_at + Duration::from_secs(18)),
            Duration::from_secs(12)
        );
    }

    #[test]
    fn test_snapshot_stats_drop_oldest_and_drain_all() {
        let collector = SnapshotStatsCollector::default();
        for region_id in 0..MAX_PENDING_SNAPSHOT_STATS as u64 + 2 {
            let mut stat = SnapshotStat::default();
            stat.set_region_id(region_id);
            collector.collect(stat);
        }

        let stats = collector.drain_for_heartbeat();
        assert_eq!(stats.len(), MAX_PENDING_SNAPSHOT_STATS);
        assert_eq!(stats.first().unwrap().get_region_id(), 2);
        assert_eq!(
            stats.last().unwrap().get_region_id(),
            MAX_PENDING_SNAPSHOT_STATS as u64 + 1
        );
    }
}
