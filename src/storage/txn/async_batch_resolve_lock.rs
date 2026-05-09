// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Instant;

use collections::HashMap;
use kvproto::{
    kvrpcpb::{ApiVersion, CommandPri, Context},
    metapb::RegionEpoch,
};
use txn_types::TimeStamp;

use crate::storage::txn::commands::{ResolveLockReadPhase, TypedCommand};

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
    /// Creates an empty pending batch with a fixed first-seen timestamp.
    #[inline]
    fn new(ctx: &Context, first_seen: Instant) -> Self {
        Self {
            ctx: Self::new_batch_context(ctx),
            txn_status: HashMap::default(),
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
        let ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(4, 5)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };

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
        let batch = AsyncResolveLockBatch::new(&ctx, first_seen);
        let batch_ctx = &batch.ctx;

        assert_eq!(batch.key(), AsyncResolveLockBatchKey::from_context(&ctx));
        assert_eq!(batch.region_id(), 2002);
        assert_eq!(batch.txn_count(), 0);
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
        let ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(2, 3)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };
        let mut batch = AsyncResolveLockBatch::new(&ctx, Instant::now());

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
        let ctx = Context {
            api_version: ApiVersion::V2,
            keyspace_id: 42,
            keyspace_name: "ks42".to_owned(),
            region_id: 2002,
            region_epoch: SingularPtrField::some(region_epoch(2, 3)),
            peer: SingularPtrField::some(peer(1001, 3003)),
            ..Default::default()
        };
        let mut batch = AsyncResolveLockBatch::new(&ctx, Instant::now());

        assert_eq!(
            batch.merge_txn_status(&ctx, txn_status(&[(10, 20), (11, 0)])),
            2
        );
        assert_eq!(batch.txn_count(), 2);

        assert_eq!(
            batch.merge_txn_status(&ctx, txn_status(&[(10, 20), (12, 30)])),
            1
        );
        assert_eq!(batch.txn_count(), 3);

        assert_eq!(batch.merge_txn_status(&ctx, txn_status(&[(10, 21)])), 0);
        assert_eq!(batch.txn_count(), 3);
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
        let mut batch = AsyncResolveLockBatch::new(&ctx, Instant::now());
        batch.txn_status = txn_status(&[(10, 20), (11, 0)]);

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
}
