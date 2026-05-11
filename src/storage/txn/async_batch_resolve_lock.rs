// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use collections::HashMap;
use kvproto::{
    kvrpcpb::{ApiVersion, CommandPri, Context},
    metapb::RegionEpoch,
};
use txn_types::TimeStamp;

use crate::storage::txn::{
    commands::{ResolveLockReadPhase, TypedCommand},
    Error, ErrorInner,
};

/// Stable key for batching async resolve lock signals.
///
/// Region id alone is not enough because requests for different API versions,
/// keyspaces, stores, or local peers must not share a resolve-lock context.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct AsyncResolveLockBatchKey {
    api_version: ApiVersion,
    keyspace_id: u32,
    store_id: u64,
    region_id: u64,
    peer_id: u64,
}

impl AsyncResolveLockBatchKey {
    /// Extracts the batch key from the request context.
    fn from_context(ctx: &Context) -> Self {
        let peer = ctx.get_peer();
        Self {
            api_version: ctx.get_api_version(),
            keyspace_id: ctx.get_keyspace_id(),
            store_id: peer.get_store_id(),
            region_id: ctx.get_region_id(),
            peer_id: peer.get_id(),
        }
    }

    /// Returns the API version part of the batch key.
    pub fn api_version(&self) -> ApiVersion {
        self.api_version
    }

    /// Returns the keyspace id part of the batch key.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the store id part of the batch key.
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    /// Returns the region id part of the batch key.
    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    /// Returns the peer id part of the batch key.
    pub fn peer_id(&self) -> u64 {
        self.peer_id
    }
}

/// Pending async resolve batch for one API version, keyspace, store, region,
/// and peer.
#[derive(Debug)]
pub struct AsyncResolveLockBatch {
    /// Context reused when the batch is eventually converted to
    /// `ResolveLockReadPhase`.
    ctx: Context,
    /// Merged txn final statuses.
    /// The key is lock ts and the value is commit ts, where 0 means rollback.
    txn_status: HashMap<TimeStamp, TimeStamp>,
    /// The time when the pending batch was first created.
    /// Merge operations do not refresh it.
    first_seen: Instant,
}

impl AsyncResolveLockBatch {
    /// Creates a pending batch with a fixed first-seen timestamp.
    #[inline]
    fn new(ctx: &Context, txn_status: HashMap<TimeStamp, TimeStamp>, first_seen: Instant) -> Self {
        Self {
            ctx: Self::new_batch_context(ctx),
            txn_status,
            first_seen,
        }
    }

    /// Builds the minimal context needed by background resolve-lock execution.
    ///
    /// The background task is detached from the original RPC, so it keeps only
    /// fields that are required to route the resolve-lock request to the same
    /// region peer and keyspace:
    /// - `region_id`, `region_epoch`, and `peer` are checked by raftstore.
    /// - `api_version`, `keyspace_id`, and `keyspace_name` select the same user
    ///   key encoding and keyspace metadata as the original request.
    ///
    /// Other RPC-scoped fields intentionally stay at protobuf defaults. For
    /// example, `term` is filled from the local read snapshot later, and
    /// `buckets_version`, isolation level, replica-read flags, resource groups,
    /// and request extensions should not be synthesized from one arbitrary
    /// foreground request in a merged background batch.
    ///
    /// Cache and scheduling fields are normalized for this background work:
    /// low priority avoids competing with foreground traffic, and
    /// `not_fill_cache` prevents resolve-lock reads from polluting block cache.
    #[inline]
    fn new_batch_context(ctx: &Context) -> Context {
        let mut batch_ctx = Context::default();
        batch_ctx.set_region_id(ctx.get_region_id());
        batch_ctx.set_region_epoch(ctx.get_region_epoch().clone());
        batch_ctx.set_peer(ctx.get_peer().clone());
        batch_ctx.set_api_version(ctx.get_api_version());
        batch_ctx.set_keyspace_id(ctx.get_keyspace_id());
        batch_ctx.set_keyspace_name(ctx.get_keyspace_name().to_owned());
        batch_ctx.set_priority(CommandPri::Low);
        batch_ctx.set_not_fill_cache(true);
        batch_ctx.set_request_source("internal_async_batch_resolve_lock".to_owned());
        batch_ctx
    }

    /// Rebuilds the queue key from the batch context.
    #[inline]
    pub fn key(&self) -> AsyncResolveLockBatchKey {
        AsyncResolveLockBatchKey::from_context(&self.ctx)
    }

    /// Returns the target region id of this batch.
    #[inline]
    pub fn region_id(&self) -> u64 {
        self.ctx.region_id
    }

    /// Returns the number of unique txn statuses currently merged into this
    /// batch.
    #[inline]
    pub fn txn_count(&self) -> usize {
        self.txn_status.len()
    }

    /// Returns whether `incoming` can replace `current` as a strictly newer
    /// epoch without synthesizing a state from unrelated epoch fields.
    #[inline]
    fn is_epoch_strictly_newer(incoming: &RegionEpoch, current: &RegionEpoch) -> bool {
        incoming.get_conf_ver() >= current.get_conf_ver()
            && incoming.get_version() >= current.get_version()
            && (incoming.get_conf_ver() > current.get_conf_ver()
                || incoming.get_version() > current.get_version())
    }

    /// Updates the stored context with a strictly newer epoch from the incoming
    /// request while keeping other context fields stable.
    #[inline]
    fn maybe_update_context(&mut self, ctx: &Context) {
        let current_epoch = self.ctx.get_region_epoch();
        let incoming_epoch = ctx.get_region_epoch();
        if Self::is_epoch_strictly_newer(incoming_epoch, current_epoch) {
            self.ctx.set_region_epoch(incoming_epoch.clone());
        }
    }

    /// Merges txn final statuses into this pending batch.
    ///
    /// Duplicate `start_ts -> commit_ts` pairs are ignored. Conflicting
    /// statuses for the same `start_ts` are logged and the existing status
    /// wins.
    fn merge_txn_status(
        &mut self,
        ctx: &Context,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> usize {
        debug_assert_eq!(self.key(), AsyncResolveLockBatchKey::from_context(ctx));
        self.maybe_update_context(ctx);

        let mut inserted = 0;
        for (start_ts, commit_ts) in txn_status {
            match self.txn_status.get(&start_ts) {
                Some(existing_commit_ts) if *existing_commit_ts == commit_ts => {}
                Some(existing_commit_ts) => {
                    warn!(
                        "async resolve lock signal has conflicting txn status";
                        "key" => ?self.key(),
                        "start_ts" => ?start_ts,
                        "existing_status" => ?existing_commit_ts,
                        "incoming_status" => ?commit_ts,
                    );
                }
                None => {
                    self.txn_status.insert(start_ts, commit_ts);
                    inserted += 1;
                }
            }
        }
        inserted
    }

    /// Converts this pending batch into the existing region-level resolve lock
    /// read phase.
    #[inline]
    pub fn into_command(self) -> TypedCommand<()> {
        ResolveLockReadPhase::new(self.txn_status, None, self.ctx)
    }
}

/// Completion token for one dispatched async resolve batch.
///
/// Multiple inflight batches can exist for the same batch key, so completion
/// must carry both the key and a unique id.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AsyncResolveLockInflightToken {
    /// Batch key shared by the dispatched batch and future completion callback.
    key: AsyncResolveLockBatchKey,
    /// Per-worker unique id used to remove exactly one inflight batch.
    id: u64,
}

/// Txn statuses of one dispatched async resolve batch.
#[derive(Debug)]
struct AsyncResolveLockInflightBatch {
    /// Id matched by `AsyncResolveLockInflightToken`.
    id: u64,
    /// Txn final statuses already being resolved by this inflight batch.
    txn_status: HashMap<TimeStamp, TimeStamp>,
    /// Time when the batch was dispatched to the transaction scheduler.
    dispatched_at: Instant,
}

/// Single-threaded in-memory queue owned by `run_async_resolve_lock_worker`.
///
/// The queue has three layers:
/// - `pending_by_key` stores at most one mergeable pending batch per key.
/// - `region_queue` keeps pending keys in insertion order for periodic
///   dispatch.
/// - `inflight_by_key` tracks dispatched batches so new duplicate txn statuses
///   can be filtered while still allowing multiple inflight batches for one
///   key.
#[derive(Default)]
pub struct AsyncResolveLockQueue {
    /// Clock override used by tests.
    #[cfg(test)]
    now_fn: Option<Box<dyn Fn() -> Instant>>,

    /// Pending merge state keyed by API version, keyspace, store, region, and
    /// peer.
    ///
    /// Each key has at most one pending batch. New signals for the same key
    /// merge into this batch until it becomes ready by time or size.
    pending_by_key: HashMap<AsyncResolveLockBatchKey, AsyncResolveLockBatch>,
    /// Insertion-order index of pending batch keys.
    ///
    /// A key appears at most once. When the pending batch is dispatched, the
    /// key is removed from this queue and from `pending_by_key` together.
    region_queue: VecDeque<AsyncResolveLockBatchKey>,
    /// Dispatched batches that have not completed yet, grouped by batch key.
    ///
    /// Multiple inflight batches are allowed for one key. This lets a large
    /// pending batch dispatch even if an older batch for the same region is
    /// still running, while still filtering duplicate or conflicting txn
    /// statuses.
    inflight_by_key: HashMap<AsyncResolveLockBatchKey, Vec<AsyncResolveLockInflightBatch>>,
    /// Number of unique txn statuses currently stored in all pending batches.
    ///
    /// This does not include txn statuses in inflight batches.
    pending_txn_count: usize,
    /// Number of inflight resolve lock tasks.
    inflight_task_count: usize,
    /// Monotonic id generator for inflight completion tokens.
    ///
    /// The id only needs to be unique within this worker process lifetime.
    next_inflight_id: u64,
}

impl AsyncResolveLockQueue {
    /// Creates an empty async resolve lock queue.
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    #[inline]
    pub fn pending_batch_count(&self) -> usize {
        self.pending_by_key.len()
    }

    /// Returns the number of unique txn statuses currently pending.
    pub fn pending_txn_count(&self) -> usize {
        self.pending_txn_count
    }

    /// Returns the number of dispatched batches that have not completed yet.
    pub fn inflight_task_count(&self) -> usize {
        self.inflight_task_count
    }

    /// Inserts one async resolve signal into the pending queue.
    ///
    /// Returns the pending batch when at least one txn status is accepted.
    /// Otherwise all incoming txn statuses have been covered by inflight or
    /// pending batches.
    pub fn insert_for_batch(
        &mut self,
        ctx: &Context,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> Result<Option<(AsyncResolveLockBatchKey, &AsyncResolveLockBatch)>, Error> {
        if txn_status.is_empty() {
            return Err(ErrorInner::Other(box_err!("txn_status is empty")).into());
        }

        let key = AsyncResolveLockBatchKey::from_context(ctx);
        let txn_status = self.filter_inflight_txn_status(&key, txn_status);
        if txn_status.is_empty() {
            return Ok(None);
        }

        let inserted = if let Some(batch) = self.pending_by_key.get_mut(&key) {
            let inserted = batch.merge_txn_status(ctx, txn_status);
            self.pending_txn_count += inserted;
            inserted
        } else {
            let batch = AsyncResolveLockBatch::new(ctx, txn_status, self.now());
            let inserted = batch.txn_count();
            self.pending_txn_count += inserted;
            self.pending_by_key.insert(key.clone(), batch);
            self.region_queue.push_back(key.clone());
            inserted
        };
        if inserted == 0 {
            return Ok(None);
        }
        Ok(self.pending_by_key.get(&key).map(|batch| (key, batch)))
    }

    /// Removes a pending batch immediately and drops its queued key.
    pub fn take_pending_batch(
        &mut self,
        key: &AsyncResolveLockBatchKey,
    ) -> Option<AsyncResolveLockBatch> {
        self.region_queue.retain(|queued_key| queued_key != key);
        self.remove_pending_batch_from_map(key)
    }

    /// Marks a dispatched batch as inflight and returns its completion token.
    pub fn mark_inflight(
        &mut self,
        batch: &AsyncResolveLockBatch,
    ) -> AsyncResolveLockInflightToken {
        let key = batch.key();
        let id = self.next_inflight_id;
        let dispatched_at = self.now();
        self.next_inflight_id = self.next_inflight_id.wrapping_add(1);
        self.inflight_by_key
            .entry(key.clone())
            .or_default()
            .push(AsyncResolveLockInflightBatch {
                id,
                txn_status: batch.txn_status.clone(),
                dispatched_at,
            });
        self.inflight_task_count += 1;
        AsyncResolveLockInflightToken { key, id }
    }

    /// Pops the first pending batch if it has been pending for at least
    /// `interval`.
    pub fn pop_front_due_pending_batch(
        &mut self,
        interval: Duration,
    ) -> Option<(AsyncResolveLockBatchKey, AsyncResolveLockBatch)> {
        let ready_before = self.now().checked_sub(interval)?;
        let key = self.region_queue.front()?;
        let batch = self.pending_by_key.get(key)?;
        if batch.first_seen > ready_before {
            return None;
        }

        let key = self.region_queue.pop_front()?;
        self.remove_pending_batch_from_map(&key)
            .map(|batch| (key, batch))
    }

    /// Removes one completed inflight batch identified by its completion token.
    pub fn complete_inflight(&mut self, token: &AsyncResolveLockInflightToken) {
        let Some(inflight_batches) = self.inflight_by_key.get_mut(&token.key) else {
            return;
        };
        let prev_cnt = inflight_batches.len();
        inflight_batches.retain(|batch| batch.id != token.id);
        self.inflight_task_count -= prev_cnt - inflight_batches.len();
        if inflight_batches.is_empty() {
            self.inflight_by_key.remove(&token.key);
        }
    }

    /// Removes a pending batch by key and updates the aggregate pending txn
    /// count.
    fn remove_pending_batch_from_map(
        &mut self,
        key: &AsyncResolveLockBatchKey,
    ) -> Option<AsyncResolveLockBatch> {
        let batch = self.pending_by_key.remove(key)?;
        self.pending_txn_count -= batch.txn_count();
        Some(batch)
    }

    #[inline]
    fn now(&self) -> Instant {
        #[cfg(test)]
        {
            if let Some(now_fn) = self.now_fn.as_ref() {
                return now_fn();
            }
        }
        Instant::now()
    }

    #[cfg(test)]
    fn set_now_fn(&mut self, now_fn: Box<dyn Fn() -> Instant>) {
        self.now_fn = Some(now_fn)
    }

    /// Drops txn statuses already covered by inflight batches of the same key.
    ///
    /// If the same `start_ts` is inflight with a different final status, the
    /// incoming status is treated as conflicting and is ignored.
    fn filter_inflight_txn_status(
        &self,
        key: &AsyncResolveLockBatchKey,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> HashMap<TimeStamp, TimeStamp> {
        let Some(inflight_batches) = self.inflight_by_key.get(key) else {
            return txn_status;
        };

        txn_status
            .into_iter()
            .filter_map(|(start_ts, commit_ts)| {
                for inflight_batch in inflight_batches {
                    if let Some(existing_commit_ts) = inflight_batch.txn_status.get(&start_ts) {
                        if *existing_commit_ts != commit_ts {
                            warn!(
                                "async resolve lock signal conflicts with inflight txn status";
                                "key" => ?key,
                                "start_ts" => ?start_ts,
                                "inflight_status" => ?existing_commit_ts,
                                "incoming_status" => ?commit_ts,
                            );
                        }
                        return None;
                    }
                }
                Some((start_ts, commit_ts))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use kvproto::metapb::Peer;
    use protobuf::SingularPtrField;

    use super::*;
    use crate::storage::txn::commands::Command;

    fn region_epoch(conf_ver: u64, version: u64) -> RegionEpoch {
        RegionEpoch {
            conf_ver,
            version,
            ..Default::default()
        }
    }

    fn peer(store_id: u64, peer_id: u64) -> Peer {
        Peer {
            id: peer_id,
            store_id,
            ..Default::default()
        }
    }

    fn new_test_req_ctx(region_id: u64) -> Context {
        Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id,
            region_epoch: SingularPtrField::some(region_epoch(2, 3)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        }
    }

    fn ts(ts: u64) -> TimeStamp {
        TimeStamp::new(ts)
    }

    fn txn_status(pairs: &[(u64, u64)]) -> HashMap<TimeStamp, TimeStamp> {
        let mut txn_status = HashMap::default();
        for (start_ts, commit_ts) in pairs {
            txn_status.insert(ts(*start_ts), ts(*commit_ts));
        }
        txn_status
    }

    fn assert_epoch(epoch: &RegionEpoch, conf_ver: u64, version: u64) {
        assert_eq!(epoch.get_conf_ver(), conf_ver);
        assert_eq!(epoch.get_version(), version);
    }

    #[test]
    fn test_batch_key_uses_api_keyspace_store_region_peer() {
        let ctx = new_test_req_ctx(2002);

        let key = AsyncResolveLockBatchKey::from_context(&ctx);

        assert_eq!(key.api_version(), ApiVersion::V2);
        assert_eq!(key.keyspace_id(), 42);
        assert_eq!(key.store_id(), 1001);
        assert_eq!(key.region_id(), 2002);
        assert_eq!(key.peer_id(), 3003);
    }

    #[test]
    fn test_batch_context_keeps_required_fields_and_normalizes_background_fields() {
        let ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(4, 5)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            term: 99,
            buckets_version: 88,
            priority: CommandPri::High,
            not_fill_cache: false,
            request_source: "foreground_resolve_lock".to_owned(),
            ..Default::default()
        };

        let first_seen = Instant::now();
        let batch = AsyncResolveLockBatch::new(&ctx, txn_status(&[(10, 20)]), first_seen);
        let batch_ctx = &batch.ctx;

        assert_eq!(batch.key(), AsyncResolveLockBatchKey::from_context(&ctx));
        assert_eq!(batch.region_id(), 2002);
        assert_eq!(batch.txn_count(), 1);
        assert_eq!(batch.first_seen, first_seen);

        assert_eq!(batch_ctx.get_region_id(), 2002);
        assert_epoch(batch_ctx.get_region_epoch(), 4, 5);
        assert_eq!(batch_ctx.get_peer().get_store_id(), 1001);
        assert_eq!(batch_ctx.get_peer().get_id(), 3003);
        assert_eq!(batch_ctx.get_api_version(), ApiVersion::V2);
        assert_eq!(batch_ctx.get_keyspace_id(), 42);
        assert_eq!(batch_ctx.get_keyspace_name(), "ks42");

        assert_eq!(batch_ctx.get_priority(), CommandPri::Low);
        assert!(batch_ctx.get_not_fill_cache());
        assert_eq!(
            batch_ctx.get_request_source(),
            "internal_async_batch_resolve_lock"
        );

        assert_eq!(batch_ctx.get_term(), 0);
        assert_eq!(batch_ctx.buckets_version, 0);
    }

    #[test]
    fn test_epoch_comparison_requires_componentwise_strictly_newer() {
        let current = region_epoch(2, 3);

        assert!(AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(2, 4),
            &current
        ));
        assert!(AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(3, 3),
            &current
        ));
        assert!(AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(3, 4),
            &current
        ));

        assert!(!AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(2, 3),
            &current
        ));
        assert!(!AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(2, 2),
            &current
        ));
        assert!(!AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(1, 4),
            &current
        ));
        assert!(!AsyncResolveLockBatch::is_epoch_strictly_newer(
            &region_epoch(3, 2),
            &current
        ));
    }

    #[test]
    fn test_newer_epoch_updates_only_region_epoch() {
        let ctx = new_test_req_ctx(2002);
        let mut batch = AsyncResolveLockBatch::new(&ctx, txn_status(&[(10, 20)]), Instant::now());

        let incoming = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "changed".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(3, 4)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            term: 99,
            priority: CommandPri::High,
            not_fill_cache: false,
            request_source: "foreground_resolve_lock".to_owned(),
            ..Default::default()
        };

        batch.maybe_update_context(&incoming);

        assert_epoch(batch.ctx.get_region_epoch(), 3, 4);
        assert_eq!(batch.ctx.get_keyspace_name(), "ks42");
        assert_eq!(batch.ctx.get_priority(), CommandPri::Low);
        assert!(batch.ctx.get_not_fill_cache());
        assert_eq!(
            batch.ctx.get_request_source(),
            "internal_async_batch_resolve_lock"
        );
        assert_eq!(batch.ctx.get_term(), 0);

        let incomparable = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "changed".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(4, 3)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };
        batch.maybe_update_context(&incomparable);
        assert_epoch(batch.ctx.get_region_epoch(), 3, 4);

        let older = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "changed".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(3, 3)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };
        batch.maybe_update_context(&older);
        assert_epoch(batch.ctx.get_region_epoch(), 3, 4);
    }

    #[test]
    fn test_merge_txn_status_inserts_duplicates_and_conflicts() {
        let ctx = new_test_req_ctx(2002);
        let mut batch = AsyncResolveLockBatch::new(&ctx, txn_status(&[(9, 19)]), Instant::now());

        assert_eq!(
            batch.merge_txn_status(&ctx, txn_status(&[(10, 20), (11, 0)])),
            2
        );
        assert_eq!(batch.txn_count(), 3);

        assert_eq!(
            batch.merge_txn_status(&ctx, txn_status(&[(10, 20), (12, 30)])),
            1
        );
        assert_eq!(batch.txn_count(), 4);

        assert_eq!(batch.merge_txn_status(&ctx, txn_status(&[(10, 21)])), 0);
        assert_eq!(batch.txn_count(), 4);
        assert_eq!(batch.txn_status.get(&ts(9)), Some(&ts(19)));
        assert_eq!(batch.txn_status.get(&ts(10)), Some(&ts(20)));
    }

    #[test]
    fn test_into_command_builds_resolve_lock_read_phase() {
        let ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(3, 4)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            term: 99,
            priority: CommandPri::High,
            not_fill_cache: false,
            request_source: "foreground_resolve_lock".to_owned(),
            ..Default::default()
        };
        let batch =
            AsyncResolveLockBatch::new(&ctx, txn_status(&[(10, 20), (11, 0)]), Instant::now());

        let typed_cmd = batch.into_command();
        let Command::ResolveLockReadPhase(cmd) = typed_cmd.cmd else {
            panic!("expect resolve lock read phase command");
        };

        assert_eq!(cmd.txn_status, txn_status(&[(10, 20), (11, 0)]));
        assert!(cmd.scan_key.is_none());

        assert_eq!(cmd.ctx.get_region_id(), 2002);
        assert_epoch(cmd.ctx.get_region_epoch(), 3, 4);
        assert_eq!(cmd.ctx.get_peer().get_store_id(), 1001);
        assert_eq!(cmd.ctx.get_peer().get_id(), 3003);
        assert_eq!(cmd.ctx.get_api_version(), ApiVersion::V2);
        assert_eq!(cmd.ctx.get_keyspace_id(), 42);
        assert_eq!(cmd.ctx.get_keyspace_name(), "ks42");

        assert_eq!(cmd.ctx.get_priority(), CommandPri::Low);
        assert!(cmd.ctx.get_not_fill_cache());
        assert_eq!(
            cmd.ctx.get_request_source(),
            "internal_async_batch_resolve_lock"
        );
        assert_eq!(cmd.ctx.get_term(), 0);
    }

    #[test]
    fn test_queue_insert_for_batch_creates_and_merges_pending_batch() {
        let ctx = new_test_req_ctx(2002);
        let first_seen1 = Instant::now();
        let mut queue = AsyncResolveLockQueue::new();
        queue.set_now_fn(Box::new(move || first_seen1));
        assert_eq!(queue.pending_txn_count(), 0);

        // case: inserting the first task creates one pending batch.
        let (key, txn_count, batch_first_seen) = {
            let (key, batch) = queue
                .insert_for_batch(&ctx, txn_status(&[(10, 20)]))
                .unwrap()
                .unwrap();
            (key, batch.txn_count(), batch.first_seen)
        };
        assert_eq!(key, AsyncResolveLockBatchKey::from_context(&ctx));
        assert_eq!(txn_count, 1);
        assert_eq!(batch_first_seen, first_seen1);
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);
        assert_eq!(queue.region_queue.len(), 1);
        assert_eq!(queue.region_queue.front(), Some(&key));

        // case: inserting the same region with a new txn status merges into the
        // existing batch.
        let first_seen2 = first_seen1 + Duration::from_secs(10);
        queue.set_now_fn(Box::new(move || first_seen2));
        let (merged_key, merged_txn_count, merged_first_seen) = {
            let (merged_key, batch) = queue
                .insert_for_batch(&ctx, txn_status(&[(10, 20), (11, 0)]))
                .unwrap()
                .unwrap();
            (merged_key, batch.txn_count(), batch.first_seen)
        };
        assert_eq!(merged_key, key);
        assert_eq!(merged_txn_count, 2);
        assert_eq!(merged_first_seen, first_seen1);
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 2);
        assert_eq!(queue.region_queue.len(), 1);

        // case: inserting only duplicate txn status does not create new pending work.
        assert!(
            queue
                .insert_for_batch(&ctx, txn_status(&[(10, 20)]))
                .unwrap()
                .is_none()
        );
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 2);
        assert_eq!(queue.region_queue.len(), 1);

        // case: inserting a different region creates a separate pending batch.
        let other_region_ctx = new_test_req_ctx(2003);
        let (other_region_key, other_region_txn_count, other_region_first_seen) = {
            let (other_region_key, batch) = queue
                .insert_for_batch(&other_region_ctx, txn_status(&[(20, 40)]))
                .unwrap()
                .unwrap();
            (other_region_key, batch.txn_count(), batch.first_seen)
        };
        assert_eq!(
            other_region_key,
            AsyncResolveLockBatchKey::from_context(&other_region_ctx)
        );
        assert_ne!(other_region_key, key);
        assert_eq!(other_region_txn_count, 1);
        assert_eq!(other_region_first_seen, first_seen2);
        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 3);
        assert_eq!(queue.region_queue.len(), 2);
        assert_eq!(queue.region_queue.front(), Some(&key));
        assert_eq!(queue.region_queue.back(), Some(&other_region_key));

        // case: inserting the same region with a newer epoch updates the merged batch
        // context.
        let newer_epoch_ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(3, 4)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };
        let (newer_epoch_key, newer_epoch_txn_count) = {
            let (newer_epoch_key, batch) = queue
                .insert_for_batch(&newer_epoch_ctx, txn_status(&[(12, 30)]))
                .unwrap()
                .unwrap();
            assert_epoch(batch.ctx.get_region_epoch(), 3, 4);
            (newer_epoch_key, batch.txn_count())
        };
        assert_eq!(newer_epoch_key, key);
        assert_eq!(newer_epoch_txn_count, 3);
        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 4);
        assert_eq!(queue.region_queue.len(), 2);

        // case: inserting the same region with an older epoch keeps the newer batch
        // context.
        let older_epoch_ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(2, 2)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };
        let (older_epoch_key, older_epoch_txn_count) = {
            let (older_epoch_key, batch) = queue
                .insert_for_batch(&older_epoch_ctx, txn_status(&[(13, 0)]))
                .unwrap()
                .unwrap();
            assert_epoch(batch.ctx.get_region_epoch(), 3, 4);
            (older_epoch_key, batch.txn_count())
        };
        assert_eq!(older_epoch_key, key);
        assert_eq!(older_epoch_txn_count, 4);
        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 5);
        assert_eq!(queue.region_queue.len(), 2);
    }

    #[test]
    fn test_queue_take_pending_batch_removes_batch_and_updates_pending_state() {
        let ctx = new_test_req_ctx(2002);
        let other_region_ctx = new_test_req_ctx(2003);
        let first_seen = Instant::now();
        let mut queue = AsyncResolveLockQueue::new();
        queue.set_now_fn(Box::new(move || first_seen));

        // Prepare two pending batches so taking one must preserve the other.
        let key = queue
            .insert_for_batch(&ctx, txn_status(&[(10, 20), (11, 0)]))
            .unwrap()
            .unwrap()
            .0;
        let other_region_key = queue
            .insert_for_batch(&other_region_ctx, txn_status(&[(20, 40)]))
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 3);
        assert_eq!(queue.region_queue.len(), 2);

        // case: taking an existing key returns its batch and removes its queued key.
        let batch = queue.take_pending_batch(&key).unwrap();
        assert_eq!(batch.key(), key);
        assert_eq!(batch.txn_count(), 2);
        assert_eq!(batch.txn_status.get(&ts(10)), Some(&ts(20)));
        assert_eq!(batch.txn_status.get(&ts(11)), Some(&ts(0)));
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);
        assert_eq!(queue.region_queue.len(), 1);
        assert_eq!(queue.region_queue.front(), Some(&other_region_key));

        // case: taking the same key again returns None and leaves pending state
        // unchanged.
        assert!(queue.take_pending_batch(&key).is_none());
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);
        assert_eq!(queue.region_queue.len(), 1);

        // case: taking a missing key returns None and leaves pending state unchanged.
        let missing_key = AsyncResolveLockBatchKey::from_context(&new_test_req_ctx(2004));
        assert!(queue.take_pending_batch(&missing_key).is_none());
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);
        assert_eq!(queue.region_queue.len(), 1);

        // case: taking the last remaining key leaves the pending queue empty.
        let batch = queue.take_pending_batch(&other_region_key).unwrap();
        assert_eq!(batch.key(), other_region_key);
        assert_eq!(batch.txn_count(), 1);
        assert_eq!(queue.pending_batch_count(), 0);
        assert_eq!(queue.pending_txn_count(), 0);
        assert!(queue.region_queue.is_empty());
    }

    #[test]
    fn test_queue_mark_inflight_tracks_dispatched_batches() {
        let ctx = new_test_req_ctx(2002);
        let other_region_ctx = new_test_req_ctx(2003);
        let first_seen = Instant::now();
        let batch = AsyncResolveLockBatch::new(&ctx, txn_status(&[(10, 20)]), first_seen);
        let same_region_batch =
            AsyncResolveLockBatch::new(&ctx, txn_status(&[(11, 0)]), first_seen);
        let other_region_batch =
            AsyncResolveLockBatch::new(&other_region_ctx, txn_status(&[(20, 40)]), first_seen);
        let dispatched_at1 = first_seen + Duration::from_secs(1);
        let dispatched_at2 = first_seen + Duration::from_secs(2);
        let dispatched_at3 = first_seen + Duration::from_secs(3);
        let mut queue = AsyncResolveLockQueue::new();

        // case: marking the first batch creates one inflight record and token.
        queue.set_now_fn(Box::new(move || dispatched_at1));
        let token = queue.mark_inflight(&batch);
        assert_eq!(token.key, batch.key());
        assert_eq!(token.id, 0);
        assert_eq!(queue.inflight_task_count(), 1);
        assert_eq!(queue.inflight_by_key.len(), 1);
        let inflight_batches = queue.inflight_by_key.get(&token.key).unwrap();
        assert_eq!(inflight_batches.len(), 1);
        assert_eq!(inflight_batches[0].id, token.id);
        assert_eq!(inflight_batches[0].txn_status.get(&ts(10)), Some(&ts(20)));
        assert_eq!(inflight_batches[0].dispatched_at, dispatched_at1);
        assert_eq!(queue.pending_batch_count(), 0);
        assert_eq!(queue.pending_txn_count(), 0);

        // case: marking another batch for the same region keeps both inflight records.
        queue.set_now_fn(Box::new(move || dispatched_at2));
        let same_region_token = queue.mark_inflight(&same_region_batch);
        assert_eq!(same_region_token.key, token.key);
        assert_eq!(same_region_token.id, 1);
        assert_eq!(queue.inflight_task_count(), 2);
        let inflight_batches = queue.inflight_by_key.get(&token.key).unwrap();
        assert_eq!(inflight_batches.len(), 2);
        assert_eq!(inflight_batches[1].id, same_region_token.id);
        assert_eq!(inflight_batches[1].txn_status.get(&ts(11)), Some(&ts(0)));

        // case: marking a batch for another region creates a separate inflight group.
        queue.set_now_fn(Box::new(move || dispatched_at3));
        let other_region_token = queue.mark_inflight(&other_region_batch);
        assert_eq!(other_region_token.key, other_region_batch.key());
        assert_eq!(other_region_token.id, 2);
        assert_eq!(queue.inflight_task_count(), 3);
        assert_eq!(queue.inflight_by_key.len(), 2);
        assert_eq!(
            queue
                .inflight_by_key
                .get(&other_region_token.key)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn test_queue_pop_front_due_pending_batch_pops_only_due_front_batch() {
        let ctx = new_test_req_ctx(2002);
        let other_region_ctx = new_test_req_ctx(2003);
        let first_seen = Instant::now() + Duration::from_secs(60);
        let second_seen = first_seen + Duration::from_secs(10);
        let mut queue = AsyncResolveLockQueue::new();

        // Prepare two pending batches with deterministic first-seen timestamps.
        queue.set_now_fn(Box::new(move || first_seen));
        let key = queue
            .insert_for_batch(&ctx, txn_status(&[(10, 20), (11, 0)]))
            .unwrap()
            .unwrap()
            .0;
        queue.set_now_fn(Box::new(move || second_seen));
        let other_region_key = queue
            .insert_for_batch(&other_region_ctx, txn_status(&[(20, 40)]))
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 3);
        assert_eq!(queue.region_queue.front(), Some(&key));

        // case: when the front batch is not due, no batch is popped.
        let before_first_due = first_seen + Duration::from_secs(4);
        queue.set_now_fn(Box::new(move || before_first_due));
        assert!(
            queue
                .pop_front_due_pending_batch(Duration::from_secs(5))
                .is_none()
        );
        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 3);
        assert_eq!(queue.region_queue.front(), Some(&key));

        // case: when the front batch is due, only the front batch is popped.
        let first_due = first_seen + Duration::from_secs(5);
        queue.set_now_fn(Box::new(move || first_due));
        let (popped_key, batch) = queue
            .pop_front_due_pending_batch(Duration::from_secs(5))
            .unwrap();
        assert_eq!(popped_key, key);
        assert_eq!(batch.key(), key);
        assert_eq!(batch.txn_count(), 2);
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);
        assert_eq!(queue.region_queue.front(), Some(&other_region_key));

        // case: returning None means the remaining queued batches are not due.
        let before_second_due = second_seen + Duration::from_secs(4);
        queue.set_now_fn(Box::new(move || before_second_due));
        assert!(
            queue
                .pop_front_due_pending_batch(Duration::from_secs(5))
                .is_none()
        );
        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);
        assert_eq!(queue.region_queue.front(), Some(&other_region_key));

        // case: the next front batch can be popped after it becomes due.
        let second_due = second_seen + Duration::from_secs(5);
        queue.set_now_fn(Box::new(move || second_due));
        let (popped_key, batch) = queue
            .pop_front_due_pending_batch(Duration::from_secs(5))
            .unwrap();
        assert_eq!(popped_key, other_region_key);
        assert_eq!(batch.key(), other_region_key);
        assert_eq!(batch.txn_count(), 1);
        assert_eq!(queue.pending_batch_count(), 0);
        assert_eq!(queue.pending_txn_count(), 0);
        assert!(queue.region_queue.is_empty());

        // case: an empty queue has no due batch.
        assert!(
            queue
                .pop_front_due_pending_batch(Duration::from_secs(5))
                .is_none()
        );
    }

    #[test]
    fn test_queue_complete_inflight_removes_matching_token() {
        let ctx = new_test_req_ctx(2002);
        let other_region_ctx = new_test_req_ctx(2003);
        let first_seen = Instant::now();
        let batch = AsyncResolveLockBatch::new(&ctx, txn_status(&[(10, 20)]), first_seen);
        let same_region_batch =
            AsyncResolveLockBatch::new(&ctx, txn_status(&[(11, 0)]), first_seen);
        let other_region_batch =
            AsyncResolveLockBatch::new(&other_region_ctx, txn_status(&[(20, 40)]), first_seen);
        let mut queue = AsyncResolveLockQueue::new();

        // Prepare two inflight batches for one region and one inflight batch for
        // another.
        queue.set_now_fn(Box::new(move || first_seen));
        let token = queue.mark_inflight(&batch);
        let same_region_token = queue.mark_inflight(&same_region_batch);
        let other_region_token = queue.mark_inflight(&other_region_batch);
        assert_eq!(queue.inflight_task_count(), 3);
        assert_eq!(queue.inflight_by_key.len(), 2);

        // case: completing a missing key leaves inflight state unchanged.
        let missing_token = AsyncResolveLockInflightToken {
            key: AsyncResolveLockBatchKey::from_context(&new_test_req_ctx(2004)),
            id: token.id,
        };
        queue.complete_inflight(&missing_token);
        assert_eq!(queue.inflight_task_count(), 3);
        assert_eq!(queue.inflight_by_key.len(), 2);

        // case: completing a missing id under an existing key leaves inflight state
        // unchanged.
        let wrong_id_token = AsyncResolveLockInflightToken {
            key: token.key.clone(),
            id: other_region_token.id.wrapping_add(1),
        };
        queue.complete_inflight(&wrong_id_token);
        assert_eq!(queue.inflight_task_count(), 3);
        assert_eq!(queue.inflight_by_key.get(&token.key).unwrap().len(), 2);

        // case: completing one of several batches for the same key keeps the group.
        queue.complete_inflight(&token);
        assert_eq!(queue.inflight_task_count(), 2);
        let inflight_batches = queue.inflight_by_key.get(&same_region_token.key).unwrap();
        assert_eq!(inflight_batches.len(), 1);
        assert_eq!(inflight_batches[0].id, same_region_token.id);

        // case: completing the last batch for a key removes that key's group.
        queue.complete_inflight(&same_region_token);
        assert_eq!(queue.inflight_task_count(), 1);
        assert!(!queue.inflight_by_key.contains_key(&same_region_token.key));
        assert!(queue.inflight_by_key.contains_key(&other_region_token.key));

        // case: completing the last inflight batch leaves the inflight queue empty.
        queue.complete_inflight(&other_region_token);
        assert_eq!(queue.inflight_task_count(), 0);
        assert!(queue.inflight_by_key.is_empty());
    }
}
