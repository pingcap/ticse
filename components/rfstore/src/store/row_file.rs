// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use kvengine::{Shard, ShardMeta, dfs::FileType};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum RowFileType {
    Sst,
    Blob,
}
impl RowFileType {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Sst => "sst",
            Self::Blob => "blob",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct RowFileId {
    pub(crate) file_type: RowFileType,
    pub(crate) file_id: u64,
}
impl RowFileId {
    pub(crate) fn new(file_type: RowFileType, file_id: u64) -> Self {
        Self { file_type, file_id }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum RowFileState {
    Live,
    PendingGc,
}
impl RowFileState {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::PendingGc => "pending_gc",
        }
    }
}

#[derive(Clone, Debug, Default)]
struct OwnerRecord {
    references: BTreeMap<u64, u32>,
    pending: BTreeMap<u64, u32>,
}
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct ShardFiles {
    keyspace_id: u32,
    live: BTreeSet<RowFileId>,
    pending: BTreeMap<RowFileId, u32>,
}
#[derive(Debug, Default)]
struct LedgerState {
    files: BTreeMap<RowFileId, OwnerRecord>,
    shards: BTreeMap<u64, ShardFiles>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Attribution {
    Owned(u32, RowFileState),
    Conflict(BTreeSet<u32>),
}
#[derive(Debug)]
pub struct RowFileOwnership {
    state: Mutex<LedgerState>,
}

impl RowFileOwnership {
    pub(crate) fn empty() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(LedgerState::default()),
        })
    }
    fn row_file(file_type: FileType, file_id: u64) -> Option<RowFileId> {
        match file_type {
            FileType::Sst => Some(RowFileId::new(RowFileType::Sst, file_id)),
            FileType::Blob => Some(RowFileId::new(RowFileType::Blob, file_id)),
            _ => None,
        }
    }
    pub(crate) fn files_from_shard(shard: &Shard) -> BTreeSet<RowFileId> {
        shard
            .get_all_sst_files()
            .into_iter()
            .map(|id| RowFileId::new(RowFileType::Sst, id))
            .chain(
                shard
                    .get_all_blob_files()
                    .into_iter()
                    .map(|id| RowFileId::new(RowFileType::Blob, id)),
            )
            .collect()
    }
    fn files_from_meta(meta: &ShardMeta) -> BTreeSet<RowFileId> {
        meta.all_files()
            .iter()
            .filter_map(|(&id, file)| Self::row_file(file.file_type, id))
            .collect()
    }
    pub(crate) fn from_kv(kv: &kvengine::Engine) -> kvengine::Result<Arc<Self>> {
        let ownership = Self::empty();
        let shards = kv.safe_collect_all_shards()?.into_values().map(|shard| {
            (
                shard.id,
                (shard.range.keyspace_id, Self::files_from_shard(&shard)),
            )
        });
        ownership.reconcile_shards(shards.collect(), &BTreeSet::new());
        Ok(ownership)
    }

    pub(crate) fn update_shard_meta(&self, meta: &ShardMeta) {
        let files = Self::files_from_meta(meta);
        let mut state = self.state.lock().unwrap();
        Self::replace_shard(&mut state, meta.id, meta.range.keyspace_id, files);
    }

    fn replace_shard(state: &mut LedgerState, id: u64, keyspace: u32, live: BTreeSet<RowFileId>) {
        let old = state.shards.remove(&id).unwrap_or_default();
        for file in old.live.iter().chain(old.pending.keys()) {
            let empty = if let Some(r) = state.files.get_mut(file) {
                r.references.remove(&id);
                r.pending.remove(&id);
                r.references.is_empty() && r.pending.is_empty()
            } else {
                false
            };
            if empty {
                state.files.remove(file);
            }
        }
        let mut pending = old.pending;
        for file in old.live.difference(&live) {
            pending.entry(*file).or_insert(old.keyspace_id);
        }
        for file in &live {
            pending.remove(file);
        }
        state.shards.insert(
            id,
            ShardFiles {
                keyspace_id: keyspace,
                live: live.clone(),
                pending: pending.clone(),
            },
        );
        for (file, owner, active) in live
            .into_iter()
            .map(|f| (f, keyspace, true))
            .chain(pending.into_iter().map(|(f, owner)| (f, owner, false)))
        {
            let r = state.files.entry(file).or_default();
            if active {
                r.references.insert(id, owner);
            } else {
                r.pending.insert(id, owner);
            }
        }
    }

    pub(crate) fn reconcile_shards(
        &self,
        shards: BTreeMap<u64, (u32, BTreeSet<RowFileId>)>,
        known: &BTreeSet<u64>,
    ) {
        let mut state = self.state.lock().unwrap();
        let stale: Vec<_> = state
            .shards
            .iter()
            .filter(|(id, _)| !shards.contains_key(id) && !known.contains(id))
            .map(|(id, _)| *id)
            .collect();
        for id in stale {
            let s = state.shards[&id].clone();
            Self::replace_shard(&mut state, id, s.keyspace_id, BTreeSet::new());
            if state.shards[&id].pending.is_empty() {
                state.shards.remove(&id);
            }
        }
        for (id, (keyspace, files)) in shards {
            let same = state
                .shards
                .get(&id)
                .is_some_and(|s| s.keyspace_id == keyspace && s.live == files);
            if !same {
                Self::replace_shard(&mut state, id, keyspace, files);
            }
        }
    }

    fn remove_pending_locked(state: &mut LedgerState, file: RowFileId) {
        if state
            .files
            .get(&file)
            .is_none_or(|r| !r.references.is_empty())
        {
            return;
        }
        state.files.remove(&file);
        for s in state.shards.values_mut() {
            s.pending.remove(&file);
        }
    }
    pub(crate) fn remove_physical_file(&self, file: RowFileId) {
        Self::remove_pending_locked(&mut self.state.lock().unwrap(), file);
    }

    pub(crate) fn attribution(&self, file: RowFileId) -> Option<Attribution> {
        let state = self.state.lock().unwrap();
        let r = state.files.get(&file)?;
        let owners: BTreeSet<_> = r
            .references
            .values()
            .chain(r.pending.values())
            .copied()
            .collect();
        let &owner = owners.first()?;
        if owners.len() > 1 {
            Some(Attribution::Conflict(owners))
        } else {
            Some(Attribution::Owned(
                owner,
                if r.references.is_empty() {
                    RowFileState::PendingGc
                } else {
                    RowFileState::Live
                },
            ))
        }
    }
    pub(crate) fn keyspaces(&self) -> BTreeSet<u32> {
        let state = self.state.lock().unwrap();
        let mut keys: BTreeSet<_> = state.shards.values().map(|s| s.keyspace_id).collect();
        keys.extend(
            state
                .files
                .values()
                .flat_map(|r| r.references.values().chain(r.pending.values())),
        );
        keys
    }
    pub(crate) fn pending_files(&self) -> BTreeSet<RowFileId> {
        self.state
            .lock()
            .unwrap()
            .files
            .iter()
            .filter(|(_, r)| r.references.is_empty())
            .map(|(f, _)| *f)
            .collect()
    }
    pub(crate) fn remove_absent_pending(
        &self,
        candidates: &BTreeSet<RowFileId>,
        present: &BTreeSet<RowFileId>,
    ) {
        let mut state = self.state.lock().unwrap();
        let files: Vec<_> = state
            .files
            .iter()
            .filter(|(f, r)| {
                r.references.is_empty() && candidates.contains(f) && !present.contains(f)
            })
            .map(|(f, _)| *f)
            .collect();
        for file in files {
            Self::remove_pending_locked(&mut state, file);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn file(id: u64) -> RowFileId {
        RowFileId::new(RowFileType::Sst, id)
    }
    fn set(ids: &[u64]) -> BTreeSet<RowFileId> {
        ids.iter().copied().map(file).collect()
    }
    fn reconcile(o: &RowFileOwnership, values: &[(u64, u32, &[u64])]) {
        o.reconcile_shards(
            values
                .iter()
                .map(|(id, key, ids)| (*id, (*key, set(ids))))
                .collect(),
            &BTreeSet::new(),
        );
    }
    #[test]
    fn owner_lifecycle_and_conflict() {
        let o = RowFileOwnership::empty();
        reconcile(&o, &[(1, 7, &[11]), (2, 7, &[11])]);
        assert_eq!(
            o.attribution(file(11)),
            Some(Attribution::Owned(7, RowFileState::Live))
        );
        reconcile(&o, &[(1, 7, &[11]), (2, 8, &[11])]);
        assert_eq!(
            o.attribution(file(11)),
            Some(Attribution::Conflict(BTreeSet::from([7, 8])))
        );
        reconcile(&o, &[]);
        assert!(o.attribution(file(11)).is_some());
        o.remove_physical_file(file(11));
        assert!(o.attribution(file(11)).is_none());
    }
    #[test]
    fn pending_owner_survives_consecutive_gc_scans() {
        let o = RowFileOwnership::empty();
        reconcile(&o, &[(1, 7, &[11, 12])]);
        let before = o.pending_files();
        reconcile(&o, &[]);
        o.remove_absent_pending(&before, &BTreeSet::new());
        assert!(o.attribution(file(11)).is_some());
        let before = o.pending_files();
        o.remove_absent_pending(&before, &BTreeSet::new());
        assert!(o.attribution(file(11)).is_none());
        assert!(o.attribution(file(12)).is_none());
    }

    #[test]
    fn pending_file_keeps_last_live_owner() {
        let o = RowFileOwnership::empty();
        reconcile(&o, &[(1, 7, &[11])]);
        reconcile(&o, &[(1, 8, &[12])]);
        assert_eq!(
            o.attribution(file(11)),
            Some(Attribution::Owned(7, RowFileState::PendingGc))
        );
        assert_eq!(
            o.attribution(file(12)),
            Some(Attribution::Owned(8, RowFileState::Live))
        );
    }

    #[test]
    fn restart_rebuilds_live_owner_but_drops_pending_owner() {
        let before_restart = RowFileOwnership::empty();
        reconcile(&before_restart, &[(1, 7, &[11, 12])]);
        reconcile(&before_restart, &[(1, 7, &[12])]);

        let after_restart = RowFileOwnership::empty();
        reconcile(&after_restart, &[(1, 7, &[12])]);
        assert_eq!(after_restart.attribution(file(11)), None);
        assert_eq!(
            after_restart.attribution(file(12)),
            Some(Attribution::Owned(7, RowFileState::Live))
        );
    }
}
