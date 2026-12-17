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
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use kvenginepb as pb;
use tikv_util::time::{monotonic_raw_now, timespec_to_ns};

use crate::{
    IdVer,
    compaction::CompactionPriority,
    dfs::{self, FileType},
    engine::{Engine, EngineCore},
    metrics::{
        ENGINE_COLUMNAR_GC_RATIO_HISTOGRAM, ENGINE_COLUMNAR_GC_STALE_DISCARD_COUNTER,
        ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER,
    },
    shard::Shard,
    table::{BoundedDataSet, columnar::ColumnarMvccStats},
};

/// Scheduling score for automatic columnar L2 GC, strictly below foreground
/// compactions (> 1.0) and row file-level GC ([0.69, 0.90]).
pub(crate) fn columnar_l2_gc_priority_score(ratio: f64) -> f64 {
    0.3 + 0.2 * ratio.clamp(0.0, 1.0)
}

/// A contiguous set of non-shared, mature L2 columnar files selected for
/// in-place GC compaction.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnarL2GcCandidate {
    pub file_ids: Vec<u64>,
    pub total_size: u64,
    pub ratio: f64,
    pub schema_version: i64,
    pub restore_version: u64,
    pub update_counter: u64,
}

const MAX_PENDING_PROOFS_PER_SHARD: usize = 32;

/// Process-local validation proof for an in-flight automatic columnar L2 GC
/// compaction result. Kept off the wire ChangeSet for rolling-upgrade safety
/// and validated on the leader right before Raft proposal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ColumnarL2GcProof {
    pub(crate) shard_id: u64,
    pub(crate) shard_ver: u64,
    pub(crate) schema_version: i64,
    pub(crate) restore_version: u64,
    pub(crate) update_counter: u64,
    pub(crate) input_file_ids: Vec<u64>,
    pub(crate) created_file_ids: Vec<u64>,
    pub(crate) request_gc_safe_point: u64,
    pub(crate) invalidated_reason: Option<&'static str>,
}

impl ColumnarL2GcProof {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        shard_id: u64,
        shard_ver: u64,
        schema_version: i64,
        restore_version: u64,
        update_counter: u64,
        mut input_file_ids: Vec<u64>,
        mut created_file_ids: Vec<u64>,
        request_gc_safe_point: u64,
    ) -> Self {
        input_file_ids.sort_unstable();
        created_file_ids.sort_unstable();
        Self {
            shard_id,
            shard_ver,
            schema_version,
            restore_version,
            update_counter,
            input_file_ids,
            created_file_ids,
            request_gc_safe_point,
            invalidated_reason: None,
        }
    }

    pub(crate) fn matches_change_set(&self, cs: &pb::ChangeSet) -> bool {
        if cs.get_shard_id() != self.shard_id
            || cs.get_shard_ver() != self.shard_ver
            || !cs.has_columnar_compaction()
        {
            return false;
        }
        let col_comp = cs.get_columnar_compaction();
        if col_comp.get_is_manual_major_compaction()
            || col_comp.get_target_level() != 2
            || col_comp.get_snap_version() == 0
        {
            return false;
        }
        let col_change = col_comp.get_columnar_change();
        let mut delete_ids: Vec<u64> = col_change
            .get_columnar_deletes()
            .iter()
            .map(|d| d.get_id())
            .collect();
        delete_ids.sort_unstable();
        if delete_ids != self.input_file_ids {
            return false;
        }
        let mut create_ids: Vec<u64> = col_change
            .get_columnar_creates()
            .iter()
            .map(|c| c.get_id())
            .collect();
        create_ids.sort_unstable();
        create_ids == self.created_file_ids
    }
}

/// RAII guard for the per-node single concurrency slot dedicated to automatic
/// columnar L2 GC compaction. Always releases the slot on drop.
pub(crate) struct ColumnarGcSlotGuard {
    inflight: Arc<AtomicBool>,
}

impl Drop for ColumnarGcSlotGuard {
    fn drop(&mut self) {
        self.inflight.store(false, Ordering::Release);
    }
}

struct L2OverlapGroup {
    start_idx: usize,
    end_idx: usize,
    total_size: u64,
    reclaimable_rows: u64,
    ratio: f64,
    eligible: bool,
}

impl Shard {
    pub fn is_columnar_gc_in_cooldown(&self, now_ns: u64, cooldown_ns: u64) -> bool {
        if cooldown_ns == 0 {
            return false;
        }
        let last = self.last_columnar_gc_trigger_ns.load(Ordering::Acquire);
        last != 0 && now_ns < last.saturating_add(cooldown_ns)
    }

    pub fn record_columnar_gc_trigger(&self, now_ns: u64) {
        self.last_columnar_gc_trigger_ns
            .store(now_ns, Ordering::Release);
    }

    /// Returns whether this shard has no higher-priority or in-flight
    /// compaction work that automatic columnar L2 GC must yield to.
    pub fn can_accept_columnar_l2_gc(&self) -> bool {
        self.ready_to_compact()
            && !self.is_compacting()
            && !self.has_compaction_priority()
            && !self.has_pending_manual_major_compaction()
            && self.get_del_prefixes().is_empty()
            && self.get_truncate_ts().is_none()
            && !self.get_trim_over_bound()
    }

    /// Fast zero-allocation precheck filtering out shards without mature L2
    /// files carrying persisted MVCC stats and reclaimable rows.
    pub(crate) fn has_mature_l2_files_with_stats(
        &self,
        data: &crate::shard::ShardData,
        gc_safe_point: u64,
    ) -> bool {
        if data.schema_file.is_none()
            || data.columnar_table_ids.is_empty()
            || data.col_levels.l2_snap_version.is_zero()
            || data.has_unconverted_l0s()
        {
            return false;
        }
        let l2_files = &data.col_levels.levels[2].files;
        if l2_files.is_empty() {
            return false;
        }
        let ratio_threshold = self.opt.columnar_gc_ratio();
        l2_files.iter().any(|f| {
            f.get_max_version() <= gc_safe_point
                && f.mvcc_stats().is_some_and(|s| {
                    s.total_rows > 0 && (ratio_threshold <= 0.0 || s.reclaimable_rows() > 0)
                })
        })
    }

    /// Inspects in-memory cached L2 file metadata (no file I/O) and selects a
    /// contiguous range of non-shared, mature L2 files eligible for automatic
    /// in-place GC compaction.
    pub fn find_columnar_l2_gc_candidate(
        &self,
        gc_safe_point: u64,
    ) -> Option<ColumnarL2GcCandidate> {
        if !self.opt.enable_columnar_gc()
            || !self.opt.build_columnar()
            || self.opt.ignore_columnar_table_load
            || gc_safe_point == 0
        {
            return None;
        }
        let data = self.get_data();
        if !self.has_mature_l2_files_with_stats(&data, gc_safe_point) {
            return None;
        }
        let schema_file = data.schema_file.as_ref()?;
        let (tables_to_add, tables_to_clear) =
            self.get_table_ids_need_columnar_major_compaction(&data);
        if !tables_to_add.is_empty() || !tables_to_clear.is_empty() {
            return None;
        }
        let l2_files = &data.col_levels.levels[2].files;

        let shard_bound = data.data_bound();
        let ratio_threshold = self.opt.columnar_gc_ratio();
        let max_input_bytes = self.opt.columnar_gc_max_input_bytes();
        let tracked_tables: HashSet<i64> = data.columnar_table_ids.iter().copied().collect();

        // Partition sorted L2 files into maximal contiguous overlapping components.
        // Overlapping L2 files (possible from legacy splits/writes before handle
        // boundary alignment) must always be rewritten atomically together.
        let mut groups = Vec::new();
        let mut start_idx = 0;
        while start_idx < l2_files.len() {
            let mut end_idx = start_idx + 1;
            let mut group_biggest = l2_files[start_idx].get_biggest();
            while end_idx < l2_files.len() && l2_files[end_idx].get_smallest() <= group_biggest {
                if l2_files[end_idx].get_biggest() > group_biggest {
                    group_biggest = l2_files[end_idx].get_biggest();
                }
                end_idx += 1;
            }

            let group_slice = &l2_files[start_idx..end_idx];
            let mut total_size = 0u64;
            let mut stats_sum = ColumnarMvccStats::default();
            let mut eligible = true;

            for file in group_slice {
                total_size = total_size.saturating_add(file.get_file().size());
                if max_input_bytes > 0 && total_size > max_input_bytes {
                    eligible = false;
                    break;
                }
                if !shard_bound.contains_bound(file.data_bound()) {
                    eligible = false;
                    break;
                }
                if file.get_max_version() > gc_safe_point {
                    eligible = false;
                    break;
                }
                let Some(stats) = file.mvcc_stats() else {
                    // Legacy file without persisted MVCC stats: skip conservatively.
                    eligible = false;
                    break;
                };
                if !file.iter_tables().all(|tid| {
                    tracked_tables.contains(tid) && schema_file.get_table(*tid).is_some()
                }) {
                    eligible = false;
                    break;
                }
                stats_sum.add(stats);
            }

            let (ratio, reclaimable_rows) = if eligible {
                match stats_sum.reclaimable_ratio() {
                    Some(ratio) if ratio >= ratio_threshold => {
                        (ratio, stats_sum.reclaimable_rows())
                    }
                    _ => {
                        eligible = false;
                        (0.0, 0)
                    }
                }
            } else {
                (0.0, 0)
            };

            groups.push(L2OverlapGroup {
                start_idx,
                end_idx,
                total_size,
                reclaimable_rows,
                ratio,
                eligible,
            });
            start_idx = end_idx;
        }

        // Choose the highest-ratio eligible overlapping group, breaking ties by
        // reclaimable row count and then key order.
        let mut best_group_idx: Option<usize> = None;
        for (idx, group) in groups.iter().enumerate() {
            if !group.eligible {
                continue;
            }
            let replace = match best_group_idx {
                None => true,
                Some(best_idx) => {
                    let best = &groups[best_idx];
                    group.ratio > best.ratio
                        || (group.ratio == best.ratio
                            && group.reclaimable_rows > best.reclaimable_rows)
                }
            };
            if replace {
                best_group_idx = Some(idx);
            }
        }
        let best_idx = best_group_idx?;

        // Greedily batch immediately adjacent eligible groups within
        // `max_input_bytes`. Keeping the selected slice contiguous guarantees
        // output L2 files stay strictly disjoint from all untouched L2 files.
        let range_start = groups[best_idx].start_idx;
        let mut range_end = groups[best_idx].end_idx;
        let mut total_size = groups[best_idx].total_size;
        let mut total_reclaimable = groups[best_idx].reclaimable_rows;
        let mut total_rows = l2_files[range_start..range_end]
            .iter()
            .map(|f| f.mvcc_stats().unwrap().total_rows)
            .sum::<u64>();

        for next_group in &groups[best_idx + 1..] {
            if !next_group.eligible {
                break;
            }
            let next_total_size = total_size.saturating_add(next_group.total_size);
            if max_input_bytes > 0 && next_total_size > max_input_bytes {
                break;
            }
            total_size = next_total_size;
            range_end = next_group.end_idx;
            total_reclaimable = total_reclaimable.saturating_add(next_group.reclaimable_rows);
            total_rows = total_rows.saturating_add(
                l2_files[next_group.start_idx..next_group.end_idx]
                    .iter()
                    .map(|f| f.mvcc_stats().unwrap().total_rows)
                    .sum::<u64>(),
            );
        }

        let file_ids = l2_files[range_start..range_end]
            .iter()
            .map(|f| f.id())
            .collect();
        let ratio = if total_rows > 0 {
            total_reclaimable as f64 / total_rows as f64
        } else {
            groups[best_idx].ratio
        };

        Some(ColumnarL2GcCandidate {
            file_ids,
            total_size,
            ratio,
            schema_version: data.schema_version,
            restore_version: data.restore_version,
            update_counter: data.update_counter,
        })
    }

    /// Installs `CompactionPriority::ColumnarL2Gc` only if no other priority
    /// or higher-priority pending op is active and the shard data has not
    /// changed since candidate selection.
    pub fn try_set_columnar_l2_gc_priority(
        &self,
        candidate: &ColumnarL2GcCandidate,
        gc_safe_point: u64,
    ) -> bool {
        let mut priority = self.compaction_priority.write().unwrap();
        if priority.is_some()
            || !self.ready_to_compact()
            || self.is_compacting()
            || self.has_pending_manual_major_compaction()
            || !self.get_del_prefixes().is_empty()
            || self.get_truncate_ts().is_some()
            || self.get_trim_over_bound()
        {
            return false;
        }
        let data = self.get_data();
        if data.update_counter != candidate.update_counter
            || data.schema_version != candidate.schema_version
            || data.restore_version != candidate.restore_version
            || data.has_unconverted_l0s()
        {
            return false;
        }
        *priority = Some(CompactionPriority::ColumnarL2Gc {
            score: columnar_l2_gc_priority_score(candidate.ratio),
            file_ids: candidate.file_ids.clone(),
            gc_safe_point,
            schema_version: candidate.schema_version,
            restore_version: candidate.restore_version,
            update_counter: candidate.update_counter,
        });
        true
    }
}

impl EngineCore {
    pub(crate) fn clear_pending_columnar_l2_gc_proof(&self, id_ver: IdVer) {
        self.pending_columnar_l2_gc_proofs
            .lock()
            .unwrap()
            .remove(&id_ver);
    }

    pub(crate) fn invalidate_pending_columnar_l2_gc_proofs(
        &self,
        id_ver: IdVer,
        reason: &'static str,
    ) {
        let mut guard = self.pending_columnar_l2_gc_proofs.lock().unwrap();
        if let Some(proofs) = guard.get_mut(&id_ver) {
            for proof in proofs.iter_mut() {
                if proof.invalidated_reason.is_none() {
                    proof.invalidated_reason = Some(reason);
                }
            }
        }
    }

    pub(crate) fn take_pending_columnar_l2_gc_proof_if_matches(
        &self,
        cs: &pb::ChangeSet,
    ) -> Option<ColumnarL2GcProof> {
        if !cs.has_columnar_compaction() {
            return None;
        }
        let id_ver = IdVer::new(cs.get_shard_id(), cs.get_shard_ver());
        let mut guard = self.pending_columnar_l2_gc_proofs.lock().unwrap();
        let proofs = guard.get_mut(&id_ver)?;
        let pos = proofs
            .iter()
            .position(|proof| proof.matches_change_set(cs))?;
        let proof = proofs.swap_remove(pos);
        if proofs.is_empty() {
            guard.remove(&id_ver);
        }
        Some(proof)
    }

    pub(crate) fn clear_pending_columnar_l2_gc_proof_if_matches(&self, cs: &pb::ChangeSet) {
        let _ = self.take_pending_columnar_l2_gc_proof_if_matches(cs);
    }
}

impl Engine {
    pub(crate) fn try_acquire_columnar_gc_slot(&self) -> Option<ColumnarGcSlotGuard> {
        self.columnar_gc_inflight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| ColumnarGcSlotGuard {
                inflight: self.columnar_gc_inflight.clone(),
            })
    }

    pub fn is_columnar_gc_inflight(&self) -> bool {
        self.columnar_gc_inflight.load(Ordering::Acquire)
    }

    pub fn is_columnar_gc_trigger_rate_limited(&self) -> bool {
        let interval_ns = self.opts.columnar_gc_min_interval_ns();
        let now_ns = timespec_to_ns(monotonic_raw_now());
        self.columnar_gc_trigger_limiter
            .is_rate_limited(now_ns, interval_ns)
    }

    pub fn try_trigger_columnar_gc(&self) -> bool {
        let interval_ns = self.opts.columnar_gc_min_interval_ns();
        let now_ns = timespec_to_ns(monotonic_raw_now());
        self.columnar_gc_trigger_limiter
            .try_trigger(now_ns, interval_ns)
    }

    pub(crate) fn record_pending_columnar_l2_gc_proof(&self, proof: ColumnarL2GcProof) {
        let id_ver = IdVer::new(proof.shard_id, proof.shard_ver);
        let mut guard = self.pending_columnar_l2_gc_proofs.lock().unwrap();
        let proofs = guard.entry(id_ver).or_default();
        proofs.retain(|p| {
            p.input_file_ids != proof.input_file_ids || p.created_file_ids != proof.created_file_ids
        });
        if proofs.len() >= MAX_PENDING_PROOFS_PER_SHARD {
            if let Some(pos) = proofs.iter().position(|p| p.invalidated_reason.is_some()) {
                proofs.remove(pos);
            } else {
                proofs.remove(0);
            }
        }
        proofs.push(proof);
    }

    /// Discards an obsolete or old-term automatic columnar L2 GC ChangeSet
    /// whose proof is still locally pending, cleaning up its newly uploaded
    /// DFS outputs asynchronously.
    pub(crate) fn discard_obsolete_columnar_l2_gc_if_matches(
        &self,
        cs: &pb::ChangeSet,
        reason: &'static str,
    ) -> bool {
        let Some(proof) = self.take_pending_columnar_l2_gc_proof_if_matches(cs) else {
            return false;
        };
        ENGINE_COLUMNAR_GC_STALE_DISCARD_COUNTER
            .with_label_values(&[reason])
            .inc();
        warn!(
            "discard obsolete columnar L2 GC change set";
            "shard_id" => proof.shard_id,
            "shard_ver" => proof.shard_ver,
            "reason" => reason,
            "input_files" => ?proof.input_file_ids,
            "request_safe_point" => proof.request_gc_safe_point,
        );
        self.spawn_cleanup_discarded_columnar_l2_gc(cs);
        true
    }

    /// Validates an automatic columnar L2 GC proof against current live shard
    /// metadata and effective GC safe point without performing any file I/O.
    pub(crate) fn validate_columnar_l2_gc_state(
        &self,
        proof: &ColumnarL2GcProof,
    ) -> std::result::Result<(), &'static str> {
        let Ok(shard) = self.get_shard_with_ver(proof.shard_id, proof.shard_ver) else {
            return Err("epoch_mismatch");
        };
        if !shard.is_active() {
            return Err("shard_inactive");
        }
        let data = shard.get_data();
        if data.schema_version != proof.schema_version {
            return Err("schema_version_mismatch");
        }
        if data.restore_version != proof.restore_version {
            return Err("restore_version_mismatch");
        }
        if data.update_counter != proof.update_counter {
            return Err("update_counter_mismatch");
        }
        if data.schema_file.is_none() {
            return Err("schema_missing");
        }
        if data.col_levels.l2_snap_version.is_zero() {
            return Err("l2_snap_version_zero");
        }
        let shard_bound = data.data_bound();
        let l2_files = &data.col_levels.levels[2].files;
        for &fid in &proof.input_file_ids {
            let Some(file) = l2_files.iter().find(|f| f.id() == fid) else {
                return Err("input_files_mismatch");
            };
            if !shard_bound.contains_bound(file.data_bound()) {
                return Err("input_file_shared");
            }
        }
        let current_safe_point = self.get_gc_safe_point(shard.keyspace_id).into_inner();
        if current_safe_point < proof.request_gc_safe_point {
            return Err("safe_point_regressed");
        }
        Ok(())
    }

    /// Validates a pending automatic columnar L2 GC ChangeSet on the leader
    /// right before Raft proposal. Non-L2-GC ChangeSets pass untouched.
    ///
    /// Never performs synchronous file I/O; discarded output files are cleaned
    /// up asynchronously on the DFS runtime.
    pub fn validate_columnar_l2_gc_before_propose(
        &self,
        cs: &pb::ChangeSet,
        is_leader: bool,
        region_epoch_version: u64,
        preprocessed_epoch_version: u64,
    ) -> std::result::Result<(), &'static str> {
        if !cs.has_columnar_compaction() {
            return Ok(());
        }
        let id_ver = IdVer::new(cs.get_shard_id(), cs.get_shard_ver());
        let proof = {
            let guard = self.pending_columnar_l2_gc_proofs.lock().unwrap();
            match guard
                .get(&id_ver)
                .and_then(|proofs| proofs.iter().find(|p| p.matches_change_set(cs)))
            {
                Some(proof) => proof.clone(),
                None => return Ok(()),
            }
        };

        let result = if !is_leader {
            Err("not_leader")
        } else if let Some(reason) = proof.invalidated_reason {
            Err(reason)
        } else if region_epoch_version != proof.shard_ver
            || preprocessed_epoch_version != proof.shard_ver
        {
            Err("epoch_mismatch")
        } else {
            self.validate_columnar_l2_gc_state(&proof)
        };

        if let Err(reason) = result {
            self.clear_pending_columnar_l2_gc_proof_if_matches(cs);
            ENGINE_COLUMNAR_GC_STALE_DISCARD_COUNTER
                .with_label_values(&[reason])
                .inc();
            warn!(
                "discard stale columnar L2 GC change set before propose";
                "shard_id" => proof.shard_id,
                "shard_ver" => proof.shard_ver,
                "reason" => reason,
                "input_files" => ?proof.input_file_ids,
                "request_safe_point" => proof.request_gc_safe_point,
            );
            self.spawn_cleanup_discarded_columnar_l2_gc(cs);
            return Err(reason);
        }
        Ok(())
    }

    /// Best-effort asynchronous cleanup of newly produced columnar files when
    /// an L2 GC result is discarded before Raft proposal.
    pub(crate) fn spawn_cleanup_discarded_columnar_l2_gc(&self, cs: &pb::ChangeSet) {
        let creates = cs
            .get_columnar_compaction()
            .get_columnar_change()
            .get_columnar_creates();
        if creates.is_empty() {
            return;
        }
        let file_ids: Vec<u64> = creates.iter().map(|c| c.get_id()).collect();
        let dfs_opts = dfs::Options::default()
            .with_shard(cs.get_shard_id(), cs.get_shard_ver())
            .with_type(FileType::Columnar);
        let fs = self.fs.clone();
        self.fs.get_runtime().spawn(async move {
            for id in file_ids {
                fs.remove(id, None, dfs_opts).await;
            }
        });
    }

    /// Evaluates low-priority automatic columnar L2 GC for `shard` and triggers
    /// compaction if all gates pass. Safe to call on both regular and cold
    /// leaders; reads only resident metadata (no file I/O).
    pub fn try_schedule_columnar_l2_gc(&self, shard: &Shard, gc_safe_point: u64) -> bool {
        if !self.opts.enable_columnar_gc()
            || !self.opts.build_columnar()
            || self.opts.ignore_columnar_table_load
            || gc_safe_point == 0
        {
            return false;
        }
        if !shard.can_accept_columnar_l2_gc() {
            return false;
        }
        {
            let data = shard.get_data();
            if !shard.has_mature_l2_files_with_stats(&data, gc_safe_point) {
                return false;
            }
        }
        let bump_skip = |reason: &str| {
            ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
                .with_label_values(&[reason])
                .inc();
        };
        if self.is_critical_low_space() {
            bump_skip("critical_low_space");
            return false;
        }
        if self.is_columnar_gc_inflight() {
            bump_skip("slot_busy");
            return false;
        }
        let now_ns = timespec_to_ns(monotonic_raw_now());
        if shard.is_columnar_gc_in_cooldown(now_ns, self.opts.columnar_gc_shard_cooldown_ns()) {
            bump_skip("shard_cooldown");
            return false;
        }
        if self.is_columnar_gc_trigger_rate_limited() {
            bump_skip("rate_limited");
            return false;
        }
        let Some(candidate) = shard.find_columnar_l2_gc_candidate(gc_safe_point) else {
            return false;
        };
        if !shard.can_accept_columnar_l2_gc() {
            return false;
        }
        if self.is_columnar_gc_inflight() {
            bump_skip("slot_busy");
            return false;
        }
        if !self.try_trigger_columnar_gc() {
            bump_skip("rate_limited");
            return false;
        }
        if !shard.try_set_columnar_l2_gc_priority(&candidate, gc_safe_point) {
            return false;
        }
        shard.record_columnar_gc_trigger(now_ns);
        ENGINE_COLUMNAR_GC_RATIO_HISTOGRAM.observe(candidate.ratio);
        info!(
            "{} schedule automatic columnar L2 GC", shard.tag();
            "file_ids" => ?candidate.file_ids,
            "total_size" => candidate.total_size,
            "ratio" => candidate.ratio,
            "gc_safe_point" => gc_safe_point,
        );
        self.trigger_compact(shard.id_ver());
        true
    }
}

#[cfg(any(test, feature = "testexport"))]
pub mod test_helpers {
    use std::sync::Arc;

    use bytes::Bytes;
    use kvenginepb as pb;
    use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};
    use tipb::ColumnInfo;

    use super::ColumnarL2GcProof;
    use crate::{
        Engine,
        table::{
            columnar::{
                Block, ColumnarFile, ColumnarFileBuilder, ColumnarMetaCache,
                ColumnarTableBuildOptions, ColumnarTableBuilder, new_int_handle_column_info,
                new_version_column_info,
            },
            file::InMemFile,
            schema_file::{Schema, SchemaBuf, build_schema_file},
        },
    };

    /// Builds a minimal schema file and an all-tombstone L2 columnar file for
    /// cross-crate rfstore tests.
    pub fn build_test_tombstone_l2_fixture(
        keyspace_id: u32,
        schema_version: i64,
        table_id: i64,
        l2_file_id: u64,
        version: u64,
        handles: &[i64],
    ) -> (Bytes, Bytes, pb::ColumnarCreate) {
        let mut col1 = ColumnInfo::new();
        col1.set_column_id(1);
        col1.set_tp(FieldTypeTp::LongLong as i32);
        col1.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
        let schema = Schema::new(SchemaBuf::new(
            table_id,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![col1],
            vec![],
            1,
            vec![],
            vec![],
            Default::default(),
            None,
        ));
        let schema_bytes = Bytes::from(build_schema_file(
            keyspace_id,
            schema_version,
            vec![schema.clone()],
            0,
        ));
        let mut block = Block::new(&schema);
        for &h in handles {
            block.handles.push_value(&h.to_le_bytes());
            block.versions.push_version(version, true);
            block.columns[0].push_value(&h.to_le_bytes());
        }
        let mut tbl_builder = ColumnarTableBuilder::new(
            schema,
            ColumnarTableBuildOptions::default(),
            None,
            l2_file_id,
            2,
        );
        tbl_builder.append_block(&block, 0);
        let mut file_builder = ColumnarFileBuilder::new(l2_file_id, None, None);
        file_builder.add_table(tbl_builder);
        let (l2_data, _) = file_builder.build();
        let l2_bytes = Bytes::from(l2_data);
        let col_file = ColumnarFile::open(
            Arc::new(InMemFile::new(l2_file_id, l2_bytes.clone())),
            None,
            ColumnarMetaCache::default(),
        )
        .unwrap();
        (schema_bytes, l2_bytes, col_file.to_columnar_create(2))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_test_columnar_l2_gc_proof(
        engine: &Engine,
        shard_id: u64,
        shard_ver: u64,
        schema_version: i64,
        restore_version: u64,
        update_counter: u64,
        input_file_ids: Vec<u64>,
        created_file_ids: Vec<u64>,
        request_gc_safe_point: u64,
    ) {
        engine.record_pending_columnar_l2_gc_proof(ColumnarL2GcProof::new(
            shard_id,
            shard_ver,
            schema_version,
            restore_version,
            update_counter,
            input_file_ids,
            created_file_ids,
            request_gc_safe_point,
        ));
    }
}
