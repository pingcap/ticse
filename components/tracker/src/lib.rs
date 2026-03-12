// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

mod metrics;
mod slab;
mod tls;

use std::time::Instant;

use kvproto::kvrpcpb as pb;

pub use self::{
    slab::{GLOBAL_TRACKERS, INVALID_TRACKER_TOKEN, TrackerToken},
    tls::*,
};

#[derive(Debug)]
pub struct Tracker {
    pub req_info: RequestInfo,
    pub metrics: RequestMetrics,
    // TODO: Add request stage info
    // pub current_stage: RequestStage,
}

impl Tracker {
    pub fn new(req_info: RequestInfo) -> Self {
        Self {
            req_info,
            metrics: Default::default(),
        }
    }

    pub fn write_scan_detail(&self, detail_v2: &mut pb::ScanDetailV2) {
        detail_v2.set_rocksdb_block_read_byte(self.metrics.block_read_byte);
        detail_v2.set_rocksdb_block_read_count(self.metrics.block_read_count);
        detail_v2.set_rocksdb_block_read_nanos(self.metrics.block_read_nanos);
        detail_v2.set_rocksdb_block_cache_hit_count(self.metrics.block_cache_hit_count);
        detail_v2.set_rocksdb_key_skipped_count(self.metrics.internal_key_skipped_count);
        detail_v2.set_rocksdb_delete_skipped_count(self.metrics.deleted_key_skipped_count);
        detail_v2.set_get_snapshot_nanos(self.metrics.get_snapshot_nanos);
        detail_v2.set_read_index_propose_wait_nanos(self.metrics.read_index_propose_wait_nanos);
        detail_v2.set_read_index_confirm_wait_nanos(self.metrics.read_index_confirm_wait_nanos);
        detail_v2.set_read_pool_schedule_wait_nanos(self.metrics.read_pool_schedule_wait_nanos);
        detail_v2.set_ia_read_segment_count(self.metrics.ia_read_segment_count);
        detail_v2.set_ia_read_segment_bytes(self.metrics.ia_read_segment_bytes);
        detail_v2.set_ia_read_segment_nanos(self.metrics.ia_read_segment_nanos);
        detail_v2.set_ia_cache_miss_count(self.metrics.ia_cache_miss_count);
        detail_v2.set_ia_cache_hit_count(self.metrics.ia_cache_hit_count);
    }

    pub fn write_write_detail(&self, detail: &mut pb::WriteDetail) {
        detail.set_pessimistic_lock_wait_nanos(self.metrics.pessimistic_lock_wait_nanos);
        detail.set_store_batch_wait_nanos(self.metrics.wf_batch_wait_nanos);
        detail.set_propose_send_wait_nanos(
            self.metrics
                .wf_send_proposal_nanos
                .saturating_sub(self.metrics.wf_send_to_queue_nanos),
        );
        detail.set_persist_log_nanos(
            self.metrics.wf_persist_log_nanos - self.metrics.wf_send_to_queue_nanos,
        );
        detail.set_raft_db_write_leader_wait_nanos(
            self.metrics.store_mutex_lock_nanos + self.metrics.store_thread_wait_nanos,
        );
        detail.set_raft_db_sync_log_nanos(self.metrics.store_write_wal_nanos);
        detail.set_raft_db_write_memtable_nanos(self.metrics.store_write_memtable_nanos);
        // It's an approximation considering generating proposal is fast CPU operation.
        // And note that the time before flushing the raft message to the RPC channel is
        // also counted in this value (to be improved in the future).
        detail.set_commit_log_nanos(
            self.metrics.wf_commit_log_nanos - self.metrics.wf_batch_wait_nanos,
        );
        detail.set_apply_batch_wait_nanos(self.metrics.apply_wait_nanos);
        detail.set_apply_log_nanos(self.metrics.apply_time_nanos - self.metrics.apply_wait_nanos);
        detail.set_apply_mutex_lock_nanos(self.metrics.apply_mutex_lock_nanos);
        detail.set_apply_write_leader_wait_nanos(self.metrics.apply_thread_wait_nanos);
        detail.set_apply_write_wal_nanos(self.metrics.apply_wait_nanos);
        detail.set_apply_write_memtable_nanos(self.metrics.apply_write_memtable_nanos);
    }
}

#[derive(Debug, Default)]
pub struct RequestInfo {
    pub region_id: u64,
    pub start_ts: u64,
    pub task_id: u64,
    pub resource_group_tag: Vec<u8>,
    pub request_type: RequestType,
    pub is_remote: bool,
}

impl RequestInfo {
    pub fn new(ctx: &pb::Context, request_type: RequestType, start_ts: u64) -> RequestInfo {
        RequestInfo {
            region_id: ctx.get_region_id(),
            start_ts,
            task_id: ctx.get_task_id(),
            resource_group_tag: ctx.get_resource_group_tag().to_vec(),
            request_type,
            is_remote: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum RequestType {
    #[default]
    Unknown,
    KvGet,
    KvBatchGet,
    KvBatchGetCommand,
    KvScan,
    KvScanLock,
    KvPrewrite,
    KvCommit,
    KvPessimisticLock,
    KvCheckTxnStatus,
    KvCheckSecondaryLocks,
    KvCleanup,
    KvResolveLock,
    KvTxnHeartBeat,
    KvRollback,
    KvPessimisticRollback,
    KvFlashbackToVersion,
    CoprocessorDag,
    CoprocessorAnalyze,
    CoprocessorChecksum,
}

#[derive(Debug, Default, Clone)]
pub struct RequestMetrics {
    pub get_snapshot_nanos: u64,
    pub read_index_propose_wait_nanos: u64,
    pub read_index_confirm_wait_nanos: u64,
    pub read_pool_schedule_wait_nanos: u64,
    pub block_cache_hit_count: u64,
    pub block_read_count: u64,
    pub block_read_byte: u64,
    pub block_read_nanos: u64,
    pub internal_key_skipped_count: u64,
    pub deleted_key_skipped_count: u64,
    pub ia_read_segment_count: u64,
    pub ia_read_segment_bytes: u64,
    pub ia_read_segment_nanos: u64,
    pub ia_cache_miss_count: u64,
    pub ia_cache_hit_count: u64,
    pub pessimistic_lock_wait_nanos: u64,
    // temp instant used in raftstore metrics, first be the instant when creating the write
    // callback, then reset when it is ready to apply
    pub write_instant: Option<Instant>,
    pub wf_batch_wait_nanos: u64,
    pub wf_send_to_queue_nanos: u64,
    pub wf_send_proposal_nanos: u64,
    pub wf_persist_log_nanos: u64,
    pub wf_before_write_nanos: u64,
    pub wf_write_end_nanos: u64,
    pub wf_kvdb_end_nanos: u64,
    pub wf_commit_log_nanos: u64,
    pub commit_not_persisted: bool,
    pub store_mutex_lock_nanos: u64, // should be 0 if using raft-engine
    pub store_thread_wait_nanos: u64,
    pub store_write_wal_nanos: u64,
    pub store_write_memtable_nanos: u64,
    pub store_time_nanos: u64,
    pub apply_wait_nanos: u64,
    pub apply_time_nanos: u64,
    pub apply_mutex_lock_nanos: u64,
    pub apply_thread_wait_nanos: u64,
    pub apply_write_wal_nanos: u64,
    pub apply_write_memtable_nanos: u64,
}

pub fn tls_collect_ia_read_stats(
    read_segment_count: u64,
    read_segment_bytes: u64,
    read_segment_nanos: u64,
    cache_miss_count: u64,
    cache_hit_count: u64,
) {
    if read_segment_count == 0
        && read_segment_bytes == 0
        && read_segment_nanos == 0
        && cache_miss_count == 0
        && cache_hit_count == 0
    {
        return;
    }
    with_tls_tracker(|tracker| {
        tracker.metrics.ia_read_segment_count = tracker
            .metrics
            .ia_read_segment_count
            .saturating_add(read_segment_count);
        tracker.metrics.ia_read_segment_bytes = tracker
            .metrics
            .ia_read_segment_bytes
            .saturating_add(read_segment_bytes);
        tracker.metrics.ia_read_segment_nanos = tracker
            .metrics
            .ia_read_segment_nanos
            .saturating_add(read_segment_nanos);
        tracker.metrics.ia_cache_miss_count = tracker
            .metrics
            .ia_cache_miss_count
            .saturating_add(cache_miss_count);
        tracker.metrics.ia_cache_hit_count = tracker
            .metrics
            .ia_cache_hit_count
            .saturating_add(cache_hit_count);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_write_scan_detail_includes_ia_fields() {
        let mut tracker = Tracker::new(RequestInfo {
            region_id: 0,
            start_ts: 0,
            task_id: 0,
            resource_group_tag: vec![],
            request_type: RequestType::Unknown,
            is_remote: false,
        });
        tracker.metrics.ia_read_segment_count = 3;
        tracker.metrics.ia_read_segment_bytes = 1024;
        tracker.metrics.ia_read_segment_nanos = 88;
        tracker.metrics.ia_cache_miss_count = 2;
        tracker.metrics.ia_cache_hit_count = 1;

        let mut detail = pb::ScanDetailV2::default();
        tracker.write_scan_detail(&mut detail);

        assert_eq!(detail.get_ia_read_segment_count(), 3);
        assert_eq!(detail.get_ia_read_segment_bytes(), 1024);
        assert_eq!(detail.get_ia_read_segment_nanos(), 88);
        assert_eq!(detail.get_ia_cache_miss_count(), 2);
        assert_eq!(detail.get_ia_cache_hit_count(), 1);
    }
}
