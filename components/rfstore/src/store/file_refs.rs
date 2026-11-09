// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared DFS recovery references for Full and LogOnly peers. This reuses the
//! persisted ShardMeta and retained log suffix, including uncommitted entries.
//! Immutable recovery keys isolate new references from in-flight GC requests.
//! The collector must list each candidate page before collecting references.

use std::{collections::HashSet, convert::TryInto};

use kvengine::{
    ENCRYPTION_META_KEY, TXN_FILE_REF,
    dfs::{Dfs, FileType},
};
use kvenginepb::{ChangeSet, Properties, Snapshot};
use kvproto::{
    metapb::Region,
    raft_serverpb::{PeerState, RegionLocalState},
};
use protobuf::Message;
use raft_proto::eraftpb::{Message as RaftMessage, MessageType};
use rfengine::{
    IMMUTABLE_DFS_GC_REQUIRED_KEY, RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX, RfEngine, WriteBatch,
};
use serde::{Deserialize, Serialize};
use tikv_util::box_err;
use uuid::Uuid;

use crate::{
    Result,
    store::{load_engine_meta_from_wb, rlog},
};

/// Wire format required by the DFS GC collector; older endpoints are unsafe
/// because they omit peers that have no user Shard.
pub const GC_FILE_REFERENCES_VERSION: u32 = 2;

/// A transport failure does not prove that an older snapshot can no longer
/// arrive, so its root cannot be retired by timeout. Bound the number of
/// simultaneously retained generations per target; snapshot generation waits
/// once this limit is reached instead of creating unquotable Store state.
pub(crate) const MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET: usize = 8;

// Separate from DFS roots: ACKs may retire a root but never replenish this
// owner-bound lifetime allowance. Store0 retains the last owner/count per
// Region and target; only a different prepaid owner starts a new window.
const RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX: u8 = 15;
const RECOVERY_SNAPSHOT_BUDGET_BYTES: usize = 1 + 16 + 8;
const RECOVERY_SNAPSHOT_BUDGET_GC_LIMIT: usize = 64;

/// Whether a snapshot can be released after the caller's batch persists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoverySnapshotPlan {
    /// The message needs no new root, including a retry of a retained root.
    Unchanged,
    /// The batch pins the root and charges its owner-bound generation.
    Pinned,
    /// The finite concurrent or owner-lifetime allowance is exhausted.
    Blocked,
}

/// Store identity and file references for diagnostics and DFS GC admission.
#[derive(Debug, Serialize, Deserialize)]
pub struct GcFileReferences {
    pub version: u32,
    pub cluster_id: u64,
    pub store_id: u64,
    pub gc_fenced: bool,
    pub immutable_gc: bool,
    pub files: Vec<(u64, Vec<u64>)>,
}

/// Whether legacy inventories are unsafe after hosting a LogOnly peer or using
/// immutable recovery copies. This fence deliberately survives peer removal.
pub fn legacy_dfs_gc_fenced(raft: &RfEngine) -> bool {
    if raft
        .get_state(0, rfengine::WITNESS_DFS_GC_FENCE_KEY)
        .is_some()
        || raft.get_state(0, IMMUTABLE_DFS_GC_REQUIRED_KEY).is_some()
    {
        return true;
    }
    // Also recognize peers created by an earlier prototype without the sticky
    // marker, including tombstones that still retain metadata.
    let mut fenced = false;
    raft.iterate_all_states(true, |_, _, key, value| {
        if key.first() == Some(&rfengine::REGION_META_KEY_BYTE) && !value.is_empty() {
            let mut state = RegionLocalState::default();
            fenced |= state.merge_from_bytes(value).is_err()
                || state
                    .get_region()
                    .get_peers()
                    .iter()
                    .any(|p| p.get_is_witness());
        }
        !fenced
    });
    fenced
}

/// Collects Full and W metadata (including parent chains) and external
/// references from all retained entries. Missing or concurrently truncated logs
/// return an error, never a partial inventory. New references can still appear
/// after collection; immutable physical keys fence those concurrent
/// publications.
pub fn collect_raft_file_references(
    raft: &RfEngine,
    store_id: u64,
) -> Result<Vec<(u64, Vec<u64>)>> {
    let mut result = Vec::new();
    for (region_id, peer_id) in raft.get_region_peer_map() {
        if region_id == 0 {
            continue;
        }
        let states = raft.get_peer_all_states(peer_id, false);
        let mut wb = WriteBatch::new();
        for (key, value) in &states {
            wb.set_state_bytes(peer_id, region_id, 0, key.clone(), value.clone());
        }
        let Some(state) = wb.get_latest_peer_state(peer_id) else {
            return Err(box_err!("missing Region state for peer {}", peer_id));
        };
        if state.get_state() == PeerState::Tombstone {
            continue;
        }
        let mut ids = FileReferences::default();
        if let Some(meta) = load_engine_meta_from_wb(&wb, store_id, peer_id) {
            collect_change_set_files(&meta.to_change_set(), &mut ids)?;
        }
        let stats = raft.get_peer_stats(peer_id);
        let mut low = (stats.truncated_idx + 1).max(super::RAFT_INIT_LOG_INDEX + 1);
        while low <= stats.last_idx {
            let mut entries = Vec::new();
            raft.fetch_raft_entries_to(
                peer_id,
                low,
                stats.last_idx + 1,
                Some(1024 * 1024),
                &mut entries,
                None,
            )?;
            if entries.is_empty() {
                return Err(box_err!(
                    "missing retained logs for peer {} at {}",
                    peer_id,
                    low
                ));
            }
            for entry in &entries {
                collect_entry_files(entry, &mut ids)?;
            }
            low = entries.last().unwrap().index + 1;
        }
        // Detect metadata replacement/truncation during the two-part read.
        if states != raft.get_peer_all_states(peer_id, false) {
            return Err(box_err!(
                "peer {} changed during reference collection",
                peer_id
            ));
        }
        let mut files: Vec<_> = ids
            .files
            .into_iter()
            .map(|(id, _)| id)
            .filter(|id| *id != 0)
            .collect();
        files.sort_unstable();
        files.dedup();
        files.sort_unstable();
        result.push((region_id, files));
    }
    Ok(result)
}

/// Merges Full shard references and LogOnly references into a versioned,
/// identity-bound inventory. A fenced response is for inspection only.
pub fn collect_gc_file_references(
    kv: &kvengine::Engine,
    raft: &RfEngine,
) -> Result<GcFileReferences> {
    let ident = rfengine::load_store_ident(raft).ok_or_else(|| {
        crate::Error::Other(box_err!("missing StoreIdent for DFS reference collection"))
    })?;
    let mut files = Vec::new();
    for shard in kv.safe_collect_all_shards()?.into_values() {
        let mut ids = shard.get_all_files();
        ids.extend(shard.get_unapplied_pending_files());
        files.push((shard.id, ids));
    }
    files.extend(collect_raft_file_references(raft, ident.get_store_id())?);
    files.push((0, kv.get_files_in_blacklist().iter().copied().collect()));
    // Read outgoing snapshot roots after peer metadata: publishing a root
    // precedes replacing the metadata from which that snapshot was built.
    let mut snapshots = FileReferences::default();
    let mut error = None;
    raft.iterate_peer_states(0, false, |key, value| {
        if key.first() == Some(&RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX)
            && key.len() == 17
            && !value.is_empty()
        {
            let mut roots = kvenginepb::ChangeSets::default();
            let parsed = roots
                .merge_from_bytes(value)
                .map_err(crate::Error::from)
                .and_then(|_| {
                    for cs in roots.get_change_sets() {
                        collect_change_set_files(cs, &mut snapshots)?;
                    }
                    Ok(())
                });
            if let Err(err) = parsed {
                error = Some(err);
            }
        }
        true
    });
    if let Some(error) = error {
        return Err(error);
    }
    files.push((0, snapshots.files.into_iter().map(|(id, _)| id).collect()));
    Ok(GcFileReferences {
        version: GC_FILE_REFERENCES_VERSION,
        cluster_id: ident.get_cluster_id(),
        store_id: ident.get_store_id(),
        gc_fenced: legacy_dfs_gc_fenced(raft) && !kv.get_dfs().immutable_gc_enabled(),
        immutable_gc: kv.get_dfs().immutable_gc_enabled(),
        files,
    })
}

// Root peer state keys below this prefix survive source peer removal. A
// target's durable AppendResponse or committed removal retires its roots.

/// Once immutable recovery copies are used, disabling key resolution on
/// restart would make expired canonical keys unreadable. Persist the capability
/// before creating any copy, and reject an incompatible restart.
pub(crate) fn ensure_immutable_gc_mode(raft: &RfEngine, dfs: &dyn Dfs) -> Result<()> {
    let required = raft.get_state(0, IMMUTABLE_DFS_GC_REQUIRED_KEY).is_some();
    if required && !dfs.immutable_gc_enabled() {
        return Err(box_err!(
            "this store requires dfs.immutable-gc after using recovery copies"
        ));
    }
    if !required && dfs.immutable_gc_enabled() {
        let mut wb = WriteBatch::new();
        wb.set_state(0, 0, 0, IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        raft.write(wb)?;
    }
    Ok(())
}

#[derive(Default)]
struct FileReferences {
    files: HashSet<(u64, FileType)>,
}

impl FileReferences {
    fn insert(&mut self, id: u64, kind: FileType) {
        if id != 0 {
            self.files.insert((id, kind));
        }
    }

    fn extend(&mut self, ids: impl IntoIterator<Item = u64>, kind: FileType) {
        for id in ids {
            self.insert(id, kind);
        }
    }

    async fn protect(self, dfs: &dyn Dfs) -> Result<()> {
        use futures::{StreamExt, TryStreamExt};
        futures::stream::iter(self.files.into_iter().map(|(id, kind)| async move {
            dfs.protect_gc_reference(id, kind)
                .await
                .map_err(|err| crate::Error::Other(Box::new(err)))
        }))
        .buffer_unordered(16)
        .try_collect::<Vec<_>>()
        .await?;
        Ok(())
    }
}

fn collect_entry_files(entry: &raft_proto::eraftpb::Entry, ids: &mut FileReferences) -> Result<()> {
    if let Some(cmd) = super::get_preprocess_cmd(entry)? {
        if let Some(log) = rlog::get_custom_log(&cmd) {
            if rlog::is_engine_meta_log(log.get_raw()) {
                collect_change_set_files(&log.get_change_set()?, ids)?;
            } else if rlog::is_txn_file_ref(log.get_raw()) {
                ids.extend(
                    log.get_txn_file_ref()?.get_chunk_ids().iter().copied(),
                    FileType::TxnChunk,
                );
            }
        }
    }
    Ok(())
}

/// Protect incoming log/snapshot references before the IO worker persists the
/// batch or acknowledges it. Metadata checkpoints generated locally reuse the
/// protection established when their source log was received.
pub(crate) async fn protect_write_batch_references(
    dfs: &dyn Dfs,
    wb: &WriteBatch,
    snapshots: &[ChangeSet],
) -> Result<()> {
    if !dfs.immutable_gc_enabled() {
        return Ok(());
    }
    let mut ids = FileReferences::default();
    for cs in snapshots {
        collect_change_set_files(cs, &mut ids)?;
    }
    for (_, peer) in wb.get_region_peer_map() {
        let mut error = None;
        wb.read_peer_logs(peer, |logs| {
            for log in logs {
                if let Err(err) = collect_entry_files(&log.to_entry(), &mut ids) {
                    error = Some(err);
                    break;
                }
            }
        });
        if let Some(error) = error {
            return Err(error);
        }
    }
    ids.protect(dfs).await
}

/// Re-establish protection from ShardMeta and the retained suffix after a
/// restart, before the peer can acknowledge writes, recover another peer, or
/// GC.
pub(crate) fn protect_restarted_peer(
    engines: &super::Engines,
    peer: u64,
    meta: &kvengine::ShardMeta,
) -> Result<()> {
    let dfs = engines.kv.get_dfs();
    if !dfs.immutable_gc_enabled() {
        return Ok(());
    }
    let mut ids = FileReferences::default();
    collect_change_set_files(&meta.to_change_set(), &mut ids)?;
    let stats = engines.raft.get_peer_stats(peer);
    let mut low = (stats.truncated_idx + 1).max(super::RAFT_INIT_LOG_INDEX + 1);
    while low <= stats.last_idx {
        let mut entries = Vec::new();
        engines.raft.fetch_raft_entries_to(
            peer,
            low,
            stats.last_idx + 1,
            Some(1024 * 1024),
            &mut entries,
            None,
        )?;
        if entries.is_empty() {
            return Err(box_err!("missing restart logs for peer {}", peer));
        }
        for entry in &entries {
            collect_entry_files(entry, &mut ids)?;
        }
        low = entries.last().unwrap().index + 1;
    }
    dfs.get_runtime().block_on(ids.protect(dfs.as_ref()))
}

/// Persist the baseline's references before an outgoing snapshot can outlive
/// the current ShardMeta. This also survives a crash or source peer removal.
#[cfg(test)]
pub(crate) fn pin_recovery_snapshot(
    raft: &RfEngine,
    region: u64,
    to: u64,
    index: u64,
    cs: &ChangeSet,
) -> Result<()> {
    let mut wb = WriteBatch::new();
    match plan_recovery_snapshot_pin(raft, &mut wb, region, to, index, cs, None)? {
        RecoverySnapshotPlan::Pinned => {
            raft.write(wb)?;
        }
        RecoverySnapshotPlan::Unchanged => {}
        RecoverySnapshotPlan::Blocked => return Err(box_err!("snapshot generation limit reached")),
    }
    Ok(())
}

/// Append an outgoing snapshot root to the caller's persistence batch. The
/// caller must delay the snapshot message until this batch is durable. Keeping
/// the write in the Ready/owner batch makes physical admission and crash
/// ordering share one boundary instead of bypassing the Store owner.
pub(crate) fn plan_recovery_snapshot_pin(
    raft: &RfEngine,
    wb: &mut WriteBatch,
    region: u64,
    to: u64,
    index: u64,
    cs: &ChangeSet,
    owner: Option<Uuid>,
) -> Result<RecoverySnapshotPlan> {
    if cs.get_snapshot().get_data_sequence() != index {
        return Err(box_err!(
            "snapshot reference index does not match ShardMeta"
        ));
    }
    let durable_owner =
        super::witness_drain::DrainOwnerRecord::durable_snapshot_owner(raft, region)?;
    if owner
        .zip(durable_owner)
        .is_some_and(|(selected, durable)| selected != durable)
    {
        return Err(box_err!("stale recovery snapshot budget owner"));
    }
    // Omitting an in-memory UUID cannot bypass a durable owner's allowance.
    // The explicit UUID is needed only before the selected owner first persists.
    let owner = owner.or(durable_owner);
    let key = recovery_snapshot_key(region, to);
    let mut roots = load_recovery_snapshot_roots(raft, wb, &key)?;
    if roots.get_change_sets().iter().any(|old| old == cs) {
        return Ok(RecoverySnapshotPlan::Unchanged);
    }
    if roots.get_change_sets().len() >= MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET {
        return Ok(RecoverySnapshotPlan::Blocked);
    }
    let budget = if let Some(owner) = owner {
        if owner.is_nil() {
            return Err(box_err!("invalid recovery snapshot budget owner"));
        }
        let key = recovery_snapshot_budget_key(region, to);
        let used = match wb
            .get_state_bytes(0, &key)
            .or_else(|| raft.get_state(0, &key))
        {
            Some(value) => {
                let (previous, used) = decode_recovery_snapshot_budget(&value)?;
                if previous == owner { used } else { 0 }
            }
            _ => 0,
        };
        if used >= MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64 {
            return Ok(RecoverySnapshotPlan::Blocked);
        }
        let mut value = Vec::with_capacity(RECOVERY_SNAPSHOT_BUDGET_BYTES);
        value.push(1);
        value.extend_from_slice(owner.as_bytes());
        value.extend_from_slice(&(used + 1).to_le_bytes());
        Some((key, value))
    } else {
        None
    };
    roots.mut_change_sets().push(cs.clone());
    let roots = roots.write_to_bytes()?;
    // Validation and encoding precede either write: a rejected pin must not
    // leave a charged counter or an uncharged root in the caller's overlay.
    if let Some((key, value)) = budget {
        wb.set_state(0, 0, 0, &key, &value);
    }
    wb.set_state(0, 0, 0, &key, &roots);
    Ok(RecoverySnapshotPlan::Pinned)
}

fn decode_recovery_snapshot_budget(value: &[u8]) -> Result<(Uuid, u64)> {
    if value.len() != RECOVERY_SNAPSHOT_BUDGET_BYTES || value[0] != 1 {
        return Err(box_err!("invalid recovery snapshot budget format"));
    }
    let owner = Uuid::from_bytes(value[1..17].try_into().unwrap());
    let used = u64::from_le_bytes(value[17..].try_into().unwrap());
    if owner.is_nil() || used == 0 || used > MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64 {
        return Err(box_err!("invalid recovery snapshot budget count or owner"));
    }
    Ok((owner, used))
}

/// Validate the exact Store-owned generation record accepted by owner IO.
/// Generation records never carry DFS references or accept tombstones.
pub(crate) fn valid_recovery_snapshot_budget(key: &[u8], value: &[u8]) -> bool {
    key.first() == Some(&RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX)
        && key.len() == 17
        && decode_recovery_snapshot_budget(value).is_ok()
}

/// Plan a bounded cleanup after the Store owner has physically retired. The
/// caller must also fence in-memory owner selection and prepay an isolated
/// ordinary IO batch. Roots remain pinned independently of these counters.
pub(crate) fn plan_retired_recovery_snapshot_budget_cleanup(raft: &RfEngine) -> Result<WriteBatch> {
    let mut batch = WriteBatch::new();
    if raft.get_state(0, rfengine::DRAIN_OWNER_STATE_KEY).is_some() {
        return Ok(batch);
    }
    for (key, value) in raft.get_peer_states_in_range(
        0,
        &[RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX],
        &[RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX + 1],
        RECOVERY_SNAPSHOT_BUDGET_GC_LIMIT,
    ) {
        if !valid_recovery_snapshot_budget(&key, &value) {
            return Err(box_err!("invalid retired recovery snapshot budget"));
        }
        batch.set_state(0, 0, 0, &key, &[]);
    }
    Ok(batch)
}

fn recovery_snapshot_budget_key(region: u64, to: u64) -> Vec<u8> {
    let mut key = recovery_snapshot_key(region, to);
    key[0] = RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX;
    key
}

/// Add the DFS roots carried by one Raft snapshot message to the same batch
/// whose persistence will release that message. Immutable recovery mode is
/// persisted before peers start, so this check is stable across restart.
pub(crate) fn plan_recovery_snapshot_message(
    raft: &RfEngine,
    wb: &mut WriteBatch,
    source_region: &Region,
    message: &RaftMessage,
    owner: Option<Uuid>,
) -> Result<RecoverySnapshotPlan> {
    if message.get_msg_type() != MessageType::MsgSnapshot
        || raft.get_state(0, IMMUTABLE_DFS_GC_REQUIRED_KEY).is_none()
    {
        return Ok(RecoverySnapshotPlan::Unchanged);
    }
    let Some(target) = source_region
        .get_peers()
        .iter()
        .find(|peer| peer.get_id() == message.get_to())
    else {
        // Match the online send fence before decoding an obsolete payload.
        // Delayed work for a removed target is never part of this Ready.
        return Ok(RecoverySnapshotPlan::Unchanged);
    };
    let owner = owner.or(
        super::witness_drain::DrainOwnerRecord::durable_snapshot_owner(
            raft,
            source_region.get_id(),
        )?,
    );
    if owner.is_some()
        && (target.get_is_witness() || target.get_role() != kvproto::metapb::PeerRole::Voter)
    {
        // This owner's finite quote repairs only Full voters. New witnesses
        // and data learners wait for that Full to regain leadership.
        return Ok(RecoverySnapshotPlan::Blocked);
    }
    let snapshot = message.get_snapshot();
    let index = snapshot.get_metadata().get_index();
    let (region, change_set) = super::peer_storage::decode_snap_data(snapshot.get_data())?;
    if source_region.get_id() == 0
        || message.get_to() == 0
        || index == 0
        || region.get_id() != source_region.get_id()
        || change_set.get_shard_id() != source_region.get_id()
    {
        return Err(box_err!("invalid outgoing recovery snapshot identity"));
    }
    plan_recovery_snapshot_pin(
        raft,
        wb,
        source_region.get_id(),
        message.get_to(),
        index,
        &change_set,
        owner,
    )
}

/// Retire only targets removed by a committed membership change, in the same
/// batch as its Region metadata. A timeout, source-peer deletion or role change
/// is insufficient: a still-addressable target may receive an older snapshot.
/// Inspect only the previous members' exact keys, without a Store-wide scan.
pub(crate) fn plan_removed_recovery_snapshot_targets(
    raft: &RfEngine,
    wb: &mut WriteBatch,
    previous: &Region,
    current: &Region,
) {
    if previous.get_id() == 0
        || previous.get_id() != current.get_id()
        || previous.get_region_epoch().get_version() != current.get_region_epoch().get_version()
        || previous.get_region_epoch().get_conf_ver() >= current.get_region_epoch().get_conf_ver()
        || raft.get_state(0, IMMUTABLE_DFS_GC_REQUIRED_KEY).is_none()
    {
        return;
    }
    for peer in previous.get_peers() {
        if current
            .get_peers()
            .iter()
            .any(|member| member.get_id() == peer.get_id())
        {
            continue;
        }
        let key = recovery_snapshot_key(previous.get_id(), peer.get_id());
        if wb
            .get_state_bytes(0, &key)
            .or_else(|| raft.get_state(0, &key))
            .is_some_and(|value| !value.is_empty())
        {
            wb.set_state(0, 0, 0, &key, &[]);
        }
    }
}

/// Exact Store key for one source Region/target snapshot-root list. Admission
/// uses the same key to bound existing images without scanning other Regions.
pub(crate) fn recovery_snapshot_key(region: u64, to: u64) -> Vec<u8> {
    let mut key = vec![RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX];
    for value in [region, to] {
        key.extend_from_slice(&value.to_be_bytes());
    }
    key
}

fn load_recovery_snapshot_roots(
    raft: &RfEngine,
    wb: &WriteBatch,
    key: &[u8],
) -> Result<kvenginepb::ChangeSets> {
    let mut roots = kvenginepb::ChangeSets::default();
    if let Some(value) = wb
        .get_state_bytes(0, key)
        .or_else(|| raft.get_state(0, key))
    {
        roots.merge_from_bytes(&value)?;
    }
    Ok(roots)
}

/// Only a durable, non-rejected AppendResponse from the target transfers
/// ownership of the snapshot references. Timeouts alone never release roots.
#[cfg(test)]
pub(crate) fn release_recovery_snapshots(
    raft: &RfEngine,
    region: u64,
    to: u64,
    index: u64,
) -> Result<()> {
    let mut wb = WriteBatch::new();
    if plan_recovery_snapshot_release(raft, &mut wb, region, to, index)? {
        raft.write(wb)?;
    }
    Ok(())
}

/// Append acknowledgement-driven snapshot-root retirement to the caller's
/// batch. A crash before this batch is durable conservatively retains the old
/// root; an active witness owner funds the batch from its original finite
/// bundle instead of using normal IO headroom.
pub(crate) fn plan_recovery_snapshot_release(
    raft: &RfEngine,
    wb: &mut WriteBatch,
    region: u64,
    to: u64,
    index: u64,
) -> Result<bool> {
    let key = recovery_snapshot_key(region, to);
    // The common append path does one lookup and no global root scan.
    if wb
        .get_state_bytes(0, &key)
        .or_else(|| raft.get_state(0, &key))
        .is_none_or(|value| value.is_empty())
    {
        return Ok(false);
    }
    let mut roots = load_recovery_snapshot_roots(raft, wb, &key)?;
    let count = roots.get_change_sets().len();
    let mut retained = roots.take_change_sets().into_vec();
    retained.retain(|cs| cs.get_snapshot().get_data_sequence() > index);
    roots.set_change_sets(retained.into());
    if roots.get_change_sets().len() != count {
        wb.set_state(0, 0, 0, &key, &roots.write_to_bytes()?);
        return Ok(true);
    }
    Ok(false)
}

fn collect_properties(props: &Properties, ids: &mut FileReferences) -> Result<()> {
    if props.get_keys().len() != props.get_values().len() {
        return Err(box_err!("incomplete properties in DFS reference inventory"));
    }
    for (key, value) in props.get_keys().iter().zip(props.get_values()) {
        collect_property(key, value, ids)?;
    }
    Ok(())
}

fn collect_property(key: &str, value: &[u8], ids: &mut FileReferences) -> Result<()> {
    if key == TXN_FILE_REF {
        let mut refs = kvenginepb::TxnFileRefs::default();
        refs.merge_from_bytes(value)?;
        for txn in refs.get_txn_file_refs() {
            ids.extend(txn.get_chunk_ids().iter().copied(), FileType::TxnChunk);
        }
    } else if key == ENCRYPTION_META_KEY {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.merge_from_bytes(value)?;
        ids.insert(meta.get_current().get_file_id(), FileType::EncryptionDict);
        ids.extend(
            meta.get_history().iter().map(|epoch| epoch.get_file_id()),
            FileType::EncryptionDict,
        );
    }
    Ok(())
}

fn collect_snapshot_files(snap: &Snapshot, ids: &mut FileReferences) -> Result<()> {
    ids.extend(
        snap.get_l0_creates().iter().map(|f| f.get_id()),
        FileType::Sst,
    );
    ids.extend(
        snap.get_table_creates().iter().map(|f| f.get_id()),
        FileType::Sst,
    );
    ids.extend(
        snap.get_blob_creates().iter().map(|f| f.get_id()),
        FileType::Blob,
    );
    ids.extend(
        snap.get_columnar_creates().iter().map(|f| f.get_id()),
        FileType::Columnar,
    );
    ids.insert(snap.get_schema_meta().get_file_id(), FileType::Schema);
    for index in snap.get_vector_indexes() {
        ids.extend(
            index.get_files().iter().map(|f| f.get_id()),
            FileType::VectorIndex,
        );
    }
    ids.extend(
        snap.get_fts_l0_files().iter().map(|f| f.get_id()),
        FileType::FtsPackedFile,
    );
    ids.extend(
        snap.get_fts_l1_files().iter().map(|f| f.get_id()),
        FileType::FtsPackedFile,
    );
    ids.extend(
        snap.get_fts_l2_files().iter().map(|f| f.get_id()),
        FileType::FtsDedicatedFile,
    );
    collect_properties(snap.get_properties(), ids)
}

fn collect_change_set_files(cs: &ChangeSet, ids: &mut FileReferences) -> Result<()> {
    for snap in [
        cs.get_snapshot(),
        cs.get_snapshot_diff(),
        cs.get_initial_flush(),
        cs.get_restore_shard(),
    ] {
        collect_snapshot_files(snap, ids)?;
    }
    if cs.has_parent() {
        collect_change_set_files(cs.get_parent(), ids)?;
    }
    let flush = cs.get_flush();
    ids.insert(flush.get_l0_create().get_id(), FileType::Sst);
    ids.extend(
        flush.get_l0_creates().iter().map(|f| f.get_id()),
        FileType::Sst,
    );
    collect_properties(flush.get_properties(), ids)?;
    ids.extend(
        cs.get_compaction()
            .get_table_creates()
            .iter()
            .map(|f| f.get_id()),
        FileType::Sst,
    );
    ids.extend(
        cs.get_compaction()
            .get_blob_tables()
            .iter()
            .map(|f| f.get_id()),
        FileType::Blob,
    );
    let ingest = cs.get_ingest_files();
    ids.extend(
        ingest.get_l0_creates().iter().map(|f| f.get_id()),
        FileType::Sst,
    );
    ids.extend(
        ingest.get_table_creates().iter().map(|f| f.get_id()),
        FileType::Sst,
    );
    ids.extend(
        ingest.get_blob_creates().iter().map(|f| f.get_id()),
        FileType::Blob,
    );
    collect_properties(ingest.get_properties(), ids)?;
    for change in [
        cs.get_destroy_range(),
        cs.get_truncate_ts(),
        cs.get_trim_over_bound(),
        cs.get_major_compaction().get_sstable_change(),
        cs.get_columnar_compaction().get_columnar_change(),
    ] {
        ids.extend(
            change.get_table_creates().iter().map(|f| f.get_id()),
            FileType::Sst,
        );
        ids.extend(
            change.get_columnar_creates().iter().map(|f| f.get_id()),
            FileType::Columnar,
        );
    }
    ids.extend(
        cs.get_major_compaction()
            .get_new_blob_tables()
            .iter()
            .map(|f| f.get_id()),
        FileType::Blob,
    );
    ids.insert(cs.get_update_schema_meta().get_file_id(), FileType::Schema);
    ids.extend(
        cs.get_update_vector_index()
            .get_added()
            .iter()
            .map(|f| f.get_id()),
        FileType::VectorIndex,
    );
    let fts = cs.get_fts_update();
    ids.extend(
        fts.get_l0_add_files().iter().map(|f| f.get_id()),
        FileType::FtsPackedFile,
    );
    ids.extend(
        fts.get_l1_add_files().iter().map(|f| f.get_id()),
        FileType::FtsPackedFile,
    );
    ids.extend(
        fts.get_l2_add_files().iter().map(|f| f.get_id()),
        FileType::FtsDedicatedFile,
    );
    for props in cs.get_split().get_new_shards() {
        collect_properties(props, ids)?;
    }
    collect_property(cs.get_property_key(), cs.get_property_value(), ids)
}

#[cfg(test)]
mod tests {
    use kvproto::raft_cmdpb::RaftCmdRequest;
    use raft_proto::eraftpb::Entry;

    use super::*;
    use crate::store::{
        ProposalContext, initial_region, load_engine_meta, rlog::CustomBuilder,
        tests::new_test_engines, write_engine_meta, write_peer_state,
    };

    fn append_external_log(wb: &mut WriteBatch, index: u64, mut builder: CustomBuilder) {
        let mut cmd = RaftCmdRequest::default();
        cmd.set_custom_request(builder.build());
        wb.append_raft_log(
            1,
            1,
            0,
            &Entry {
                term: 6,
                index,
                context: ProposalContext::PRE_PROCESS.to_vec().into(),
                data: cmd.write_to_bytes().unwrap().into(),
                ..Default::default()
            },
        );
    }

    #[test]
    fn test_witness_references_include_metadata_parents_and_uncommitted_logs() {
        let (engines, _dir) = new_test_engines();
        let raft = &engines.raft;
        assert!(!legacy_dfs_gc_fenced(raft));
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let mut wb = WriteBatch::new();
        write_peer_state(&mut wb, 1, &region, PeerState::Normal, None);
        let mut meta = load_engine_meta(raft, 1, 1).unwrap();
        let mut snap = meta.to_change_set();
        snap.mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 101,
                ..Default::default()
            });
        snap.mut_snapshot().mut_schema_meta().set_file_id(102);
        let mut parent = meta.to_change_set();
        parent
            .mut_snapshot()
            .mut_blob_creates()
            .push(kvenginepb::BlobCreate {
                id: 103,
                ..Default::default()
            });
        snap.set_parent(parent);
        meta = kvengine::ShardMeta::new(1, &snap);
        write_engine_meta(&mut wb, 1, &meta);

        let mut cs = ChangeSet::default();
        cs.mut_flush().mut_l0_create().set_id(201);
        cs.mut_ingest_files()
            .mut_blob_creates()
            .push(kvenginepb::BlobCreate {
                id: 202,
                ..Default::default()
            });
        cs.mut_update_vector_index()
            .mut_added()
            .push(kvenginepb::VectorIndexFile {
                id: 203,
                ..Default::default()
            });
        cs.mut_fts_update()
            .mut_l0_add_files()
            .push(kvenginepb::FtsPackedFileInfo {
                id: 204,
                ..Default::default()
            });
        cs.mut_fts_update()
            .mut_l2_add_files()
            .push(kvenginepb::FtsDedFileInfo {
                id: 205,
                ..Default::default()
            });
        cs.mut_columnar_compaction()
            .mut_columnar_change()
            .mut_columnar_creates()
            .push(kvenginepb::ColumnarCreate {
                id: 206,
                ..Default::default()
            });
        let mut encryption = kvenginepb::EncryptionMeta::default();
        encryption.mut_current().set_file_id(207);
        encryption.mut_history().push(kvenginepb::EncryptionEpoch {
            file_id: 208,
            ..Default::default()
        });
        cs.set_property_key(ENCRYPTION_META_KEY.to_owned());
        cs.set_property_value(encryption.write_to_bytes().unwrap());
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&cs);
        append_external_log(&mut wb, 6, builder);
        let mut txn = kvenginepb::TxnFileRef::default();
        txn.set_chunk_ids(vec![301, 302]);
        let mut builder = CustomBuilder::new();
        builder.set_txn_file(&txn);
        append_external_log(&mut wb, 7, builder);
        raft.write(wb).unwrap();
        // Neither external log is committed or preprocessed into ShardMeta.
        let refs = collect_raft_file_references(raft, 1).unwrap();
        assert_eq!(
            refs,
            vec![(
                1,
                vec![
                    101, 102, 103, 201, 202, 203, 204, 205, 206, 207, 208, 301, 302
                ]
            )]
        );
        assert!(legacy_dfs_gc_fenced(raft));

        // Conflicting uncommitted tails and peer removal cannot release the
        // store fence; old recovery/snapshot users may still need the files.
        let mut wb = WriteBatch::new();
        wb.append_raft_log(
            1,
            1,
            0,
            &Entry {
                term: 7,
                index: 6,
                ..Default::default()
            },
        );
        raft.write(wb).unwrap();
        let refs = collect_raft_file_references(raft, 1).unwrap();
        assert_eq!(refs, vec![(1, vec![101, 102, 103])]);
        let mut wb = WriteBatch::new();
        wb.truncate_raft_log(1, 1, 0, rfengine::TRUNCATE_ALL_INDEX);
        raft.write(wb).unwrap();
        assert!(collect_raft_file_references(raft, 1).unwrap().is_empty());
        assert!(legacy_dfs_gc_fenced(raft));
    }

    #[test]
    fn test_witness_gc_fence_survives_concurrent_reference_replacement() {
        let (engines, _dir) = new_test_engines();
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let mut wb = WriteBatch::new();
        write_peer_state(&mut wb, 1, &region, PeerState::Normal, None);
        engines.raft.write(wb).unwrap();
        let raft = engines.raft.clone();
        let writer = std::thread::spawn(move || {
            for index in 6..106 {
                let mut wb = WriteBatch::new();
                let mut txn = kvenginepb::TxnFileRef::default();
                txn.set_chunk_ids(vec![index + 1000]);
                let mut builder = CustomBuilder::new();
                builder.set_txn_file(&txn);
                append_external_log(&mut wb, index, builder);
                raft.write(wb).unwrap();
            }
        });
        for _ in 0..100 {
            // A concurrent inventory is informational; a true fence always
            // forbids GC, including when collection races or returns an error.
            assert!(legacy_dfs_gc_fenced(&engines.raft));
            let _ = collect_raft_file_references(&engines.raft, 1);
        }
        writer.join().unwrap();
        assert!(legacy_dfs_gc_fenced(&engines.raft));
        let refs = collect_raft_file_references(&engines.raft, 1).unwrap();
        assert_eq!(refs[0].1, (1006..1106).collect::<Vec<_>>());
    }

    #[test]
    fn test_witness_gc_snapshot_roots_preserve_metadata_generations_until_ack() {
        let (engines, _dir) = new_test_engines();
        let raft = &engines.raft;
        let mut ident = kvproto::raft_serverpb::StoreIdent::default();
        ident.set_cluster_id(1);
        ident.set_store_id(1);
        let mut wb = WriteBatch::new();
        wb.set_state(
            0,
            0,
            0,
            rfengine::STORE_IDENT_KEY,
            &ident.write_to_bytes().unwrap(),
        );
        raft.write(wb).unwrap();
        let mut cs = ChangeSet::default();
        cs.set_sequence(6);
        cs.mut_snapshot().set_data_sequence(10);
        cs.mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 101,
                ..Default::default()
            });
        let mut planned = WriteBatch::new();
        assert_eq!(
            plan_recovery_snapshot_pin(raft, &mut planned, 1, 2, 10, &cs, None).unwrap(),
            RecoverySnapshotPlan::Pinned
        );
        assert_eq!(
            plan_recovery_snapshot_pin(raft, &mut planned, 1, 2, 10, &cs, None).unwrap(),
            RecoverySnapshotPlan::Unchanged
        );
        assert!(raft.get_state(0, &recovery_snapshot_key(1, 2)).is_none());
        raft.write(planned).unwrap();
        cs.set_sequence(7);
        cs.mut_snapshot().mut_l0_creates()[0].set_id(102);
        pin_recovery_snapshot(raft, 1, 2, 10, &cs).unwrap();
        cs.mut_snapshot().mut_l0_creates()[0].set_id(103);
        cs.mut_snapshot().set_data_sequence(12);
        pin_recovery_snapshot(raft, 1, 3, 12, &cs).unwrap();
        let ids = || {
            collect_gc_file_references(&engines.kv, raft)
                .unwrap()
                .files
                .into_iter()
                .flat_map(|(_, files)| files)
                .collect::<HashSet<_>>()
        };
        assert!(ids().is_superset(&[101, 102, 103].iter().copied().collect()));
        // Source deletion and a stale/other-target acknowledgement cannot
        // release an in-flight snapshot's references.
        let mut wb = WriteBatch::new();
        wb.truncate_raft_log(1, 1, 0, rfengine::TRUNCATE_ALL_INDEX);
        raft.write(wb).unwrap();
        release_recovery_snapshots(raft, 1, 2, 9).unwrap();
        assert!(ids().is_superset(&[101, 102, 103].iter().copied().collect()));
        let mut released = WriteBatch::new();
        assert!(plan_recovery_snapshot_release(raft, &mut released, 1, 2, 10).unwrap());
        assert!(ids().is_superset(&[101, 102, 103].iter().copied().collect()));
        raft.write(released).unwrap();
        assert_eq!(ids(), [103].iter().copied().collect());
        release_recovery_snapshots(raft, 1, 3, 12).unwrap();
        assert!(ids().is_empty());
    }

    #[test]
    fn test_recovery_snapshot_concurrent_roots_are_bounded() {
        let (engines, _dir) = new_test_engines();
        let raft = &engines.raft;
        let mut planned = WriteBatch::new();
        for generation in 0..MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET {
            let mut cs = ChangeSet::default();
            cs.set_shard_id(1);
            cs.set_sequence(generation as u64 + 1);
            cs.mut_snapshot().set_data_sequence(10);
            cs.mut_snapshot()
                .mut_l0_creates()
                .push(kvenginepb::L0Create {
                    id: generation as u64 + 100,
                    ..Default::default()
                });
            assert_eq!(
                plan_recovery_snapshot_pin(raft, &mut planned, 1, 2, 10, &cs, None).unwrap(),
                RecoverySnapshotPlan::Pinned
            );
        }
        let mut overflow = ChangeSet::default();
        overflow.set_shard_id(1);
        overflow.set_sequence(MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64 + 1);
        overflow.mut_snapshot().set_data_sequence(10);
        assert_eq!(
            plan_recovery_snapshot_pin(raft, &mut planned, 1, 2, 10, &overflow, None).unwrap(),
            RecoverySnapshotPlan::Blocked
        );

        let key = recovery_snapshot_key(1, 2);
        let roots = load_recovery_snapshot_roots(raft, &planned, &key).unwrap();
        assert_eq!(
            roots.get_change_sets().len(),
            MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET
        );
    }

    fn snapshot_generation(sequence: u64) -> ChangeSet {
        let mut change = ChangeSet::default();
        change.set_shard_id(1);
        change.set_sequence(sequence);
        change.mut_snapshot().set_data_sequence(10);
        change
    }

    #[test]
    fn test_owned_snapshot_budget_cannot_pin_unquoted_witness_or_learner_targets() {
        let (engines, _directory) = new_test_engines();
        let mut batch = WriteBatch::new();
        batch.set_state(0, 0, 0, IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        engines.raft.write(batch).unwrap();
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        region.mut_peers().push(tikv_util::store::new_peer(2, 2));
        let mut learner = tikv_util::store::new_peer(3, 3);
        learner.set_role(kvproto::metapb::PeerRole::Learner);
        region.mut_peers().push(learner);
        let mut witness = tikv_util::store::new_peer(4, 4);
        witness.set_is_witness(true);
        region.mut_peers().push(witness.clone());
        witness.set_id(5);
        witness.set_store_id(5);
        witness.set_role(kvproto::metapb::PeerRole::Learner);
        region.mut_peers().push(witness);
        let owner = Uuid::new_v4();
        let mut message = RaftMessage::default();
        message.set_msg_type(MessageType::MsgSnapshot);
        message.mut_snapshot().mut_metadata().set_index(10);
        message
            .mut_snapshot()
            .set_data(super::super::peer_storage::encode_snap_data(
                &region,
                &snapshot_generation(1),
            ));
        for to in [2, 3, 4, 5] {
            message.set_to(to);
            let mut pending = WriteBatch::new();
            assert_eq!(
                plan_recovery_snapshot_message(
                    &engines.raft,
                    &mut pending,
                    &region,
                    &message,
                    Some(owner)
                )
                .unwrap(),
                if to == 2 {
                    RecoverySnapshotPlan::Pinned
                } else {
                    RecoverySnapshotPlan::Blocked
                }
            );
            assert_eq!(pending.is_empty(), to != 2);
        }
        // A Full leader with no finite W owner still uses its normal snapshot
        // path to catch up data learners and provision new W peers.
        region.mut_peers()[0].set_is_witness(false);
        message.set_to(3);
        message
            .mut_snapshot()
            .set_data(super::super::peer_storage::encode_snap_data(
                &region,
                &snapshot_generation(1),
            ));
        let mut pending = WriteBatch::new();
        assert_eq!(
            plan_recovery_snapshot_message(&engines.raft, &mut pending, &region, &message, None)
                .unwrap(),
            RecoverySnapshotPlan::Pinned
        );
    }

    #[test]
    fn test_snapshot_ack_does_not_refund_owner_generation_budget() {
        let (engines, _directory) = new_test_engines();
        let raft = &engines.raft;
        let owner = Uuid::new_v4();
        let key = recovery_snapshot_budget_key(1, 2);
        for generation in 1..=MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64 {
            let change = snapshot_generation(generation);
            let mut pending = WriteBatch::new();
            assert_eq!(
                plan_recovery_snapshot_pin(raft, &mut pending, 1, 2, 10, &change, Some(owner))
                    .unwrap(),
                RecoverySnapshotPlan::Pinned
            );
            assert_eq!(
                decode_recovery_snapshot_budget(pending.get_state(0, &key).unwrap()).unwrap(),
                (owner, generation)
            );
            // A duplicate while still pinned costs neither a second pin nor
            // another quota record, including at the lifetime limit.
            assert_eq!(
                plan_recovery_snapshot_pin(raft, &mut pending, 1, 2, 10, &change, Some(owner))
                    .unwrap(),
                RecoverySnapshotPlan::Unchanged
            );
            raft.write(pending).unwrap();
            let mut acknowledged = WriteBatch::new();
            assert!(plan_recovery_snapshot_release(raft, &mut acknowledged, 1, 2, 10).unwrap());
            assert!(acknowledged.get_state(0, &key).is_none());
            raft.write(acknowledged).unwrap();
            assert_eq!(
                decode_recovery_snapshot_budget(&raft.get_state(0, &key).unwrap()).unwrap(),
                (owner, generation)
            );
        }
        let mut rejected = WriteBatch::new();
        assert_eq!(
            plan_recovery_snapshot_pin(
                raft,
                &mut rejected,
                1,
                2,
                10,
                &snapshot_generation(99),
                Some(owner)
            )
            .unwrap(),
            RecoverySnapshotPlan::Blocked
        );
        assert!(rejected.is_empty());

        // Targets have independent finite windows. Only a newly selected
        // owner, not an ACK or a term, can replace the previous UUID's window.
        assert_eq!(
            plan_recovery_snapshot_pin(
                raft,
                &mut rejected,
                1,
                3,
                10,
                &snapshot_generation(99),
                Some(owner)
            )
            .unwrap(),
            RecoverySnapshotPlan::Pinned
        );
        let next_owner = Uuid::new_v4();
        assert_eq!(
            plan_recovery_snapshot_pin(
                raft,
                &mut rejected,
                1,
                2,
                10,
                &snapshot_generation(99),
                Some(next_owner)
            )
            .unwrap(),
            RecoverySnapshotPlan::Pinned
        );
        assert_eq!(
            decode_recovery_snapshot_budget(rejected.get_state(0, &key).unwrap()).unwrap(),
            (next_owner, 1)
        );
    }

    #[test]
    fn test_snapshot_membership_removal_does_not_reset_owner_budget() {
        let (engines, _directory) = new_test_engines();
        let raft = &engines.raft;
        let owner = Uuid::new_v4();
        let mut previous = initial_region(1, 1, 1);
        previous.mut_peers().push(tikv_util::store::new_peer(2, 2));
        let mut pending = WriteBatch::new();
        pending.set_state(0, 0, 0, IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        raft.write(pending).unwrap();
        let mut pending = WriteBatch::new();
        assert_eq!(
            plan_recovery_snapshot_pin(
                raft,
                &mut pending,
                1,
                2,
                10,
                &snapshot_generation(1),
                Some(owner)
            )
            .unwrap(),
            RecoverySnapshotPlan::Pinned
        );
        let mut removed = previous.clone();
        removed.mut_peers().pop();
        removed.mut_region_epoch().set_conf_ver(2);
        plan_removed_recovery_snapshot_targets(raft, &mut pending, &previous, &removed);
        let key = recovery_snapshot_budget_key(1, 2);
        assert_eq!(
            decode_recovery_snapshot_budget(pending.get_state(0, &key).unwrap()).unwrap(),
            (owner, 1)
        );
        // Even a later pin for a reused target ID cannot reclaim that credit.
        assert_eq!(
            plan_recovery_snapshot_pin(
                raft,
                &mut pending,
                1,
                2,
                10,
                &snapshot_generation(2),
                Some(owner)
            )
            .unwrap(),
            RecoverySnapshotPlan::Pinned
        );
        assert_eq!(
            decode_recovery_snapshot_budget(pending.get_state(0, &key).unwrap()).unwrap(),
            (owner, 2)
        );
    }

    #[test]
    fn test_invalid_snapshot_budget_rejects_pin_without_partial_writes() {
        let (engines, _directory) = new_test_engines();
        let owner = Uuid::new_v4();
        let key = recovery_snapshot_budget_key(1, 2);
        let mut valid = vec![1];
        valid.extend_from_slice(owner.as_bytes());
        valid.extend_from_slice(&1u64.to_le_bytes());
        let mut bad_version = valid.clone();
        bad_version[0] = 2;
        let mut nil_owner = valid.clone();
        nil_owner[1..17].fill(0);
        let mut bad_count = valid.clone();
        bad_count[17..].copy_from_slice(&9u64.to_le_bytes());
        let mut zero_count = valid.clone();
        zero_count[17..].fill(0);
        for value in [
            bad_version,
            nil_owner,
            bad_count,
            zero_count,
            valid[..24].to_vec(),
            vec![],
        ] {
            let mut pending = WriteBatch::new();
            pending.set_state(0, 0, 0, &key, &value);
            let before = pending.get_state(0, &key).unwrap().to_vec();
            plan_recovery_snapshot_pin(
                &engines.raft,
                &mut pending,
                1,
                2,
                10,
                &snapshot_generation(1),
                Some(owner),
            )
            .unwrap_err();
            assert_eq!(pending.get_state(0, &key).unwrap(), before);
            assert!(pending.get_state(0, &recovery_snapshot_key(1, 2)).is_none());
            assert!(!valid_recovery_snapshot_budget(&key, &value));
        }
    }

    #[test]
    fn test_retired_snapshot_budget_cleanup_is_bounded_and_preserves_roots() {
        let (engines, _directory) = new_test_engines();
        let raft = &engines.raft;
        let owner = Uuid::new_v4();
        let targets = RECOVERY_SNAPSHOT_BUDGET_GC_LIMIT as u64 + 2;
        let mut pending = WriteBatch::new();
        for target in 1..=targets {
            plan_recovery_snapshot_pin(
                raft,
                &mut pending,
                1,
                target,
                10,
                &snapshot_generation(1),
                Some(owner),
            )
            .unwrap();
        }
        raft.write(pending).unwrap();
        let roots = raft.get_peer_states_in_range(
            0,
            &[RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX],
            &[RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX + 1],
            targets as usize,
        );
        assert_eq!(roots.len(), targets as usize);
        for expected in [RECOVERY_SNAPSHOT_BUDGET_GC_LIMIT, 2, 0] {
            let cleanup = plan_retired_recovery_snapshot_budget_cleanup(raft).unwrap();
            let mut count = 0;
            cleanup.iterate_peer_states_bytes(0, |key, value| {
                assert_eq!(key[0], RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX);
                assert!(value.is_empty());
                count += 1;
            });
            assert_eq!(count, expected);
            raft.write(cleanup).unwrap();
            for (key, value) in &roots {
                assert_eq!(raft.get_state(0, key).as_ref(), Some(value));
            }
        }
    }

    #[test]
    fn test_retired_snapshot_budget_cleanup_waits_for_durable_owner_clear() {
        let (engines, _directory) = new_test_engines();
        let mut pending = WriteBatch::new();
        plan_recovery_snapshot_pin(
            &engines.raft,
            &mut pending,
            1,
            2,
            10,
            &snapshot_generation(1),
            Some(Uuid::new_v4()),
        )
        .unwrap();
        // Even an unreadable retained marker is not proof of retirement.
        pending.set_state(0, 0, 0, rfengine::DRAIN_OWNER_STATE_KEY, &[255]);
        engines.raft.write(pending).unwrap();
        assert!(
            plan_retired_recovery_snapshot_budget_cleanup(&engines.raft)
                .unwrap()
                .is_empty()
        );
        assert!(
            engines
                .raft
                .get_state(0, &recovery_snapshot_budget_key(1, 2))
                .is_some()
        );
    }

    #[test]
    fn test_retired_snapshot_budget_cleanup_rejects_corruption_without_partial_writes() {
        let (engines, _directory) = new_test_engines();
        let mut pending = WriteBatch::new();
        plan_recovery_snapshot_pin(
            &engines.raft,
            &mut pending,
            1,
            2,
            10,
            &snapshot_generation(1),
            Some(Uuid::new_v4()),
        )
        .unwrap();
        let valid = pending
            .get_state(0, &recovery_snapshot_budget_key(1, 2))
            .unwrap()
            .to_vec();
        pending.set_state(0, 0, 0, &[RECOVERY_SNAPSHOT_BUDGET_KEY_PREFIX, 255], &valid);
        engines.raft.write(pending).unwrap();
        assert!(plan_retired_recovery_snapshot_budget_cleanup(&engines.raft).is_err());
        assert_eq!(
            engines
                .raft
                .get_state(0, &recovery_snapshot_budget_key(1, 2))
                .unwrap()
                .as_ref(),
            valid.as_slice()
        );
        assert!(
            engines
                .raft
                .get_state(0, &recovery_snapshot_key(1, 2))
                .is_some()
        );
    }

    #[test]
    fn test_retired_snapshot_budget_cleanup_crash_child() {
        let Ok(marker) = std::env::var("CSE_WITNESS_BUDGET_GC_CRASH_MARKER") else {
            return;
        };
        let phase = std::env::var("CSE_WITNESS_BUDGET_GC_CRASH_PHASE").unwrap();
        let (engines, directory) = new_test_engines();
        std::fs::write(marker, directory.path().to_str().unwrap()).unwrap();
        let mut pending = WriteBatch::new();
        plan_recovery_snapshot_pin(
            &engines.raft,
            &mut pending,
            1,
            2,
            10,
            &snapshot_generation(1),
            Some(Uuid::from_bytes([1; 16])),
        )
        .unwrap();
        engines.raft.write(pending).unwrap();
        let cleanup = plan_retired_recovery_snapshot_budget_cleanup(&engines.raft).unwrap();
        match phase.as_str() {
            "after-apply" => {
                engines.raft.apply(&cleanup);
            }
            "after-persist" => {
                engines.raft.write(cleanup).unwrap();
            }
            "before-apply" => {}
            _ => panic!("unknown budget GC crash phase"),
        }
        std::process::exit(86);
    }

    #[test]
    fn test_retired_snapshot_budget_cleanup_recovers_after_crash_without_losing_roots() {
        let markers = test_util::temp_dir("snapshot_budget_gc_crash", true);
        for phase in ["before-apply", "after-apply", "after-persist"] {
            let marker = markers.path().join(phase);
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::file_refs::tests::test_retired_snapshot_budget_cleanup_crash_child",
                    "--nocapture",
                ])
                .env("CSE_WITNESS_BUDGET_GC_CRASH_MARKER", &marker)
                .env("CSE_WITNESS_BUDGET_GC_CRASH_PHASE", phase)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let directory = std::path::PathBuf::from(std::fs::read_to_string(marker).unwrap());
            let mut config = rfengine::RfEngineConfig::default();
            config.wal_sync_dir = directory.join("wal").to_str().unwrap().to_owned();
            let raft = RfEngine::open(&directory.join("rfengine"), &config, Some(&directory), None)
                .unwrap();
            assert_eq!(
                raft.get_state(0, &recovery_snapshot_budget_key(1, 2))
                    .is_none(),
                phase == "after-persist"
            );
            let roots = load_recovery_snapshot_roots(
                &raft,
                &WriteBatch::new(),
                &recovery_snapshot_key(1, 2),
            )
            .unwrap();
            assert_eq!(roots.get_change_sets(), &[snapshot_generation(1)]);
            raft.write(plan_retired_recovery_snapshot_budget_cleanup(&raft).unwrap())
                .unwrap();
            assert!(
                raft.get_state(0, &recovery_snapshot_budget_key(1, 2))
                    .is_none()
            );
            assert!(raft.get_state(0, &recovery_snapshot_key(1, 2)).is_some());
            raft.stop_worker(true);
            drop(raft);
            std::fs::remove_dir_all(directory).unwrap();
        }
    }

    #[test]
    fn test_snapshot_budget_crash_child() {
        let Ok(marker) = std::env::var("CSE_WITNESS_ROOT_BUDGET_CRASH_MARKER") else {
            return;
        };
        let phase = std::env::var("CSE_WITNESS_ROOT_BUDGET_CRASH_PHASE").unwrap();
        let (engines, directory) = new_test_engines();
        std::fs::write(marker, directory.path().to_str().unwrap()).unwrap();
        let owner = Uuid::from_bytes([1; 16]);
        let mut pending = WriteBatch::new();
        for generation in 1..MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64 {
            assert_eq!(
                plan_recovery_snapshot_pin(
                    &engines.raft,
                    &mut pending,
                    1,
                    2,
                    10,
                    &snapshot_generation(generation),
                    Some(owner)
                )
                .unwrap(),
                RecoverySnapshotPlan::Pinned
            );
            assert!(plan_recovery_snapshot_release(&engines.raft, &mut pending, 1, 2, 10).unwrap());
        }
        engines.raft.write(pending).unwrap();
        let mut final_pin = WriteBatch::new();
        assert_eq!(
            plan_recovery_snapshot_pin(
                &engines.raft,
                &mut final_pin,
                1,
                2,
                10,
                &snapshot_generation(8),
                Some(owner)
            )
            .unwrap(),
            RecoverySnapshotPlan::Pinned
        );
        if phase == "after-persist" {
            engines.raft.write(final_pin).unwrap();
        }
        std::process::exit(86);
    }

    #[test]
    fn test_snapshot_generation_budget_and_root_recover_atomically_after_crash() {
        let markers = test_util::temp_dir("snapshot_root_budget_crash", true);
        for phase in ["before-persist", "after-persist"] {
            let marker = markers.path().join(phase);
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::file_refs::tests::test_snapshot_budget_crash_child",
                    "--nocapture",
                ])
                .env("CSE_WITNESS_ROOT_BUDGET_CRASH_MARKER", &marker)
                .env("CSE_WITNESS_ROOT_BUDGET_CRASH_PHASE", phase)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let directory = std::path::PathBuf::from(std::fs::read_to_string(marker).unwrap());
            let mut config = rfengine::RfEngineConfig::default();
            config.wal_sync_dir = directory.join("wal").to_str().unwrap().to_owned();
            let raft = RfEngine::open(&directory.join("rfengine"), &config, Some(&directory), None)
                .unwrap();
            let used = if phase == "after-persist" { 8 } else { 7 };
            let key = recovery_snapshot_budget_key(1, 2);
            let (owner, recovered) =
                decode_recovery_snapshot_budget(&raft.get_state(0, &key).unwrap()).unwrap();
            assert_eq!(recovered, used);
            let roots = load_recovery_snapshot_roots(
                &raft,
                &WriteBatch::new(),
                &recovery_snapshot_key(1, 2),
            )
            .unwrap();
            assert_eq!(roots.get_change_sets().len(), usize::from(used == 8));
            // Retiring the restored root still cannot restore its last credit.
            let mut next = WriteBatch::new();
            plan_recovery_snapshot_release(&raft, &mut next, 1, 2, 10).unwrap();
            assert_eq!(
                plan_recovery_snapshot_pin(
                    &raft,
                    &mut next,
                    1,
                    2,
                    10,
                    &snapshot_generation(99),
                    Some(owner)
                )
                .unwrap(),
                if used == 8 {
                    RecoverySnapshotPlan::Blocked
                } else {
                    RecoverySnapshotPlan::Pinned
                }
            );
            raft.stop_worker(true);
            drop(raft);
            std::fs::remove_dir_all(directory).unwrap();
        }
    }

    #[test]
    fn test_removed_snapshot_target_roots_retire_with_committed_metadata() {
        let (engines, _dir) = new_test_engines();
        let raft = &engines.raft;
        let mut previous = initial_region(1, 1, 1);
        previous.mut_peers().push(tikv_util::store::new_peer(2, 2));
        previous.mut_peers().push(tikv_util::store::new_peer(3, 3));
        let mut wb = WriteBatch::new();
        wb.set_state(0, 0, 0, IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        raft.write(wb).unwrap();
        let mut cs = ChangeSet::default();
        cs.set_shard_id(1);
        cs.set_sequence(6);
        cs.mut_snapshot().set_data_sequence(6);
        for (region, target) in [(1, 2), (1, 3), (4, 2)] {
            let mut root = cs.clone();
            root.set_shard_id(region);
            pin_recovery_snapshot(raft, region, target, 6, &root).unwrap();
        }
        let mut current = previous.clone();
        current.set_peers(
            vec![
                previous.get_peers()[0].clone(),
                previous.get_peers()[2].clone(),
            ]
            .into(),
        );
        current.mut_region_epoch().set_conf_ver(2);

        // A private admission plan cannot release the durable GC root.
        let mut planned = WriteBatch::new();
        plan_removed_recovery_snapshot_targets(raft, &mut planned, &previous, &current);
        assert_eq!(
            planned.get_state(0, &recovery_snapshot_key(1, 2)),
            Some(&[][..])
        );
        assert_eq!(
            load_recovery_snapshot_roots(raft, &WriteBatch::new(), &recovery_snapshot_key(1, 2))
                .unwrap()
                .get_change_sets()
                .len(),
            1
        );
        drop(planned);

        // Persisting the membership and root tombstone retires only this
        // removed target; another target and another Region remain pinned.
        let mut committed = WriteBatch::new();
        write_peer_state(&mut committed, 1, &current, PeerState::Normal, None);
        plan_removed_recovery_snapshot_targets(raft, &mut committed, &previous, &current);
        raft.write(committed).unwrap();
        for (region, target, expected) in [(1, 2, 0), (1, 3, 1), (4, 2, 1)] {
            assert_eq!(
                load_recovery_snapshot_roots(
                    raft,
                    &WriteBatch::new(),
                    &recovery_snapshot_key(region, target),
                )
                .unwrap()
                .get_change_sets()
                .len(),
                expected
            );
        }
        let mut message = RaftMessage::default();
        message.set_msg_type(MessageType::MsgSnapshot);
        message.set_to(2);
        message.mut_snapshot().mut_metadata().set_index(6);
        message
            .mut_snapshot()
            .set_data(super::super::peer_storage::encode_snap_data(&previous, &cs));
        let mut delayed = WriteBatch::new();
        assert_eq!(
            plan_recovery_snapshot_message(raft, &mut delayed, &current, &message, None).unwrap(),
            RecoverySnapshotPlan::Unchanged
        );
        assert!(delayed.is_empty());
        message
            .mut_snapshot()
            .set_data(b"obsolete malformed snapshot".to_vec().into());
        assert_eq!(
            plan_recovery_snapshot_message(raft, &mut delayed, &current, &message, None).unwrap(),
            RecoverySnapshotPlan::Unchanged
        );
        assert!(delayed.is_empty());
    }

    #[test]
    fn test_snapshot_root_retirement_requires_exact_membership_removal() {
        let (engines, _dir) = new_test_engines();
        let raft = &engines.raft;
        let mut previous = initial_region(1, 1, 1);
        previous.mut_peers().push(tikv_util::store::new_peer(2, 2));
        let mut wb = WriteBatch::new();
        wb.set_state(0, 0, 0, IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        raft.write(wb).unwrap();
        let mut cs = ChangeSet::default();
        cs.set_shard_id(1);
        cs.mut_snapshot().set_data_sequence(6);
        pin_recovery_snapshot(raft, 1, 2, 6, &cs).unwrap();
        let mut changed = previous.clone();
        changed.mut_region_epoch().set_conf_ver(2);
        changed.mut_peers()[1].set_role(kvproto::metapb::PeerRole::Learner);
        let mut stale = previous.clone();
        stale.mut_peers().clear();
        let mut foreign = stale.clone();
        foreign.set_id(99);
        foreign.mut_region_epoch().set_conf_ver(2);
        for current in [&previous, &changed, &stale, &foreign] {
            let mut planned = WriteBatch::new();
            plan_removed_recovery_snapshot_targets(raft, &mut planned, &previous, current);
            assert!(planned.is_empty());
        }
        // A root added earlier in the same Ready must also be tombstoned.
        let mut current = previous.clone();
        current.mut_peers().pop();
        current.mut_region_epoch().set_conf_ver(2);
        let mut pending = WriteBatch::new();
        cs.set_sequence(7);
        plan_recovery_snapshot_pin(raft, &mut pending, 1, 2, 6, &cs, None).unwrap();
        plan_removed_recovery_snapshot_targets(raft, &mut pending, &previous, &current);
        assert!(
            load_recovery_snapshot_roots(raft, &pending, &recovery_snapshot_key(1, 2))
                .unwrap()
                .get_change_sets()
                .is_empty()
        );
    }

    #[test]
    fn test_recovery_snapshot_removal_crash_child() {
        let Ok(marker) = std::env::var("CSE_WITNESS_ROOT_REMOVAL_CRASH_MARKER") else {
            return;
        };
        let phase = std::env::var("CSE_WITNESS_ROOT_REMOVAL_CRASH_PHASE").unwrap();
        let (engines, directory) = new_test_engines();
        std::fs::write(marker, directory.path().to_str().unwrap()).unwrap();
        let raft = &engines.raft;
        let mut previous = initial_region(1, 1, 1);
        previous.mut_peers().push(tikv_util::store::new_peer(2, 2));
        let mut batch = WriteBatch::new();
        batch.set_state(0, 0, 0, IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        write_peer_state(&mut batch, 1, &previous, PeerState::Normal, None);
        raft.write(batch).unwrap();
        let mut cs = ChangeSet::default();
        cs.set_shard_id(1);
        cs.mut_snapshot().set_data_sequence(6);
        pin_recovery_snapshot(raft, 1, 2, 6, &cs).unwrap();
        let mut current = previous.clone();
        current.mut_peers().pop();
        current.mut_region_epoch().set_conf_ver(2);
        let mut committed = WriteBatch::new();
        write_peer_state(&mut committed, 1, &current, PeerState::Normal, None);
        plan_removed_recovery_snapshot_targets(raft, &mut committed, &previous, &current);
        if phase == "after-persist" {
            raft.write(committed).unwrap();
        }
        // No orderly engine shutdown or destructor may complete pending IO.
        std::process::exit(86);
    }

    #[test]
    fn test_snapshot_target_removal_recovers_atomically_after_crash() {
        let markers = test_util::temp_dir("snapshot_root_removal_crash", true);
        for phase in ["before-persist", "after-persist"] {
            let marker = markers.path().join(phase);
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::file_refs::tests::test_recovery_snapshot_removal_crash_child",
                    "--nocapture",
                ])
                .env("CSE_WITNESS_ROOT_REMOVAL_CRASH_MARKER", &marker)
                .env("CSE_WITNESS_ROOT_REMOVAL_CRASH_PHASE", phase)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let directory = std::path::PathBuf::from(std::fs::read_to_string(marker).unwrap());
            let mut config = rfengine::RfEngineConfig::default();
            config.wal_sync_dir = directory.join("wal").to_str().unwrap().to_owned();
            let raft = RfEngine::open(&directory.join("rfengine"), &config, Some(&directory), None)
                .unwrap();
            let state = crate::store::load_last_peer_state(&raft, 1).unwrap();
            let target_exists = state
                .get_region()
                .get_peers()
                .iter()
                .any(|peer| peer.get_id() == 2);
            let roots = load_recovery_snapshot_roots(
                &raft,
                &WriteBatch::new(),
                &recovery_snapshot_key(1, 2),
            )
            .unwrap();
            assert_eq!(target_exists, phase == "before-persist");
            assert_eq!(roots.get_change_sets().is_empty(), !target_exists);
            raft.stop_worker(true);
            drop(raft);
            std::fs::remove_dir_all(directory).unwrap();
        }
    }

    #[test]
    fn test_witness_gc_capability_rejects_disabling_key_resolution() {
        let (engines, _dir) = new_test_engines();
        let dfs = kvengine::dfs::S3Fs::new_from_config(kvengine::dfs::DFSConfig {
            immutable_gc: true,
            prefix: "test".to_owned(),
            s3_endpoint: "http://127.0.0.1:9".to_owned(),
            s3_bucket: "test".to_owned(),
            s3_key_id: "test".to_owned(),
            s3_secret_key: "test".to_owned(),
            s3_region: "local".to_owned(),
            ..Default::default()
        });
        ensure_immutable_gc_mode(&engines.raft, &dfs).unwrap();
        assert!(legacy_dfs_gc_fenced(&engines.raft));
        ensure_immutable_gc_mode(&engines.raft, engines.kv.get_dfs().as_ref()).unwrap_err();
    }
}
