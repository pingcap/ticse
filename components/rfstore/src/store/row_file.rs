// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use kvengine::{Shard, ShardMeta, dfs::FileType};
use protobuf::Message;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum RowFileType {
    Sst,
    Blob,
    Txn,
    Schema,
    Columnar,
    VectorIndex,
    FtsPacked,
    FtsDedicated,
    EncryptionDict,
}
impl RowFileType {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Sst => "sst",
            Self::Blob => "blob",
            Self::Txn => "txn",
            Self::Schema => "schema",
            Self::Columnar => "col",
            Self::VectorIndex => "vec",
            Self::FtsPacked => "ftspack",
            Self::FtsDedicated => "ftsded",
            Self::EncryptionDict => "encdict",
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
            FileType::TxnChunk => Some(RowFileId::new(RowFileType::Txn, file_id)),
            FileType::Schema => Some(RowFileId::new(RowFileType::Schema, file_id)),
            FileType::Columnar => Some(RowFileId::new(RowFileType::Columnar, file_id)),
            FileType::VectorIndex => Some(RowFileId::new(RowFileType::VectorIndex, file_id)),
            FileType::FtsPackedFile => Some(RowFileId::new(RowFileType::FtsPacked, file_id)),
            FileType::FtsDedicatedFile => Some(RowFileId::new(RowFileType::FtsDedicated, file_id)),
            FileType::EncryptionDict => Some(RowFileId::new(RowFileType::EncryptionDict, file_id)),
        }
    }
    fn encryption_dict_file(properties: Option<Bytes>) -> Option<RowFileId> {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.merge_from_bytes(&properties?).ok()?;
        let file_id = meta.get_current().get_file_id();
        (file_id > 0).then(|| RowFileId::new(RowFileType::EncryptionDict, file_id))
    }
    pub(crate) fn files_from_shard(shard: &Shard) -> BTreeSet<RowFileId> {
        shard
            .get_all_files_with_type()
            .into_iter()
            .filter_map(|(ty, id)| Self::row_file(ty, id))
            .chain(Self::encryption_dict_file(
                shard.get_property(kvengine::shard::ENCRYPTION_META_KEY),
            ))
            .collect()
    }
    fn files_from_meta(meta: &ShardMeta) -> BTreeSet<RowFileId> {
        meta.all_files()
            .iter()
            .filter_map(|(&id, file)| Self::row_file(file.file_type, id))
            .chain(
                (meta.schema.file_id() > 0)
                    .then(|| RowFileId::new(RowFileType::Schema, meta.schema.file_id())),
            )
            .chain(
                meta.fts_l0_files
                    .iter()
                    .map(|file| RowFileId::new(RowFileType::FtsPacked, file.get_id())),
            )
            .chain(
                meta.fts_l1_files
                    .iter()
                    .map(|file| RowFileId::new(RowFileType::FtsPacked, file.get_id())),
            )
            .chain(
                meta.fts_l2_files
                    .iter()
                    .map(|file| RowFileId::new(RowFileType::FtsDedicated, file.get_id())),
            )
            .chain(
                meta.all_txn_chunk_ids()
                    .into_iter()
                    .map(|id| RowFileId::new(RowFileType::Txn, id)),
            )
            .chain(Self::encryption_dict_file(
                meta.get_property(kvengine::shard::ENCRYPTION_META_KEY),
            ))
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

    fn metadata(
        id: u64,
        keyspace: u32,
        files: &[(u64, FileType)],
        txn_chunks: &[u64],
        encryption_file: Option<u64>,
    ) -> ShardMeta {
        let mut meta = ShardMeta::default();
        meta.id = id;
        meta.range.keyspace_id = keyspace;
        for &(file_id, file_type) in files {
            match file_type {
                FileType::Schema => meta.schema.update_by_restore(file_id, 0, 0),
                FileType::FtsPackedFile => {
                    let mut file = kvenginepb::FtsPackedFileInfo::new();
                    file.set_id(file_id);
                    meta.fts_l0_files.push(file);
                }
                FileType::FtsDedicatedFile => {
                    let mut file = kvenginepb::FtsDedFileInfo::new();
                    file.set_id(file_id);
                    meta.fts_l2_files.push(file);
                }
                FileType::TxnChunk | FileType::EncryptionDict => {}
                _ => meta.add_file(
                    file_id,
                    kvengine::FileMeta {
                        file_type,
                        ..Default::default()
                    },
                ),
            }
        }
        if !txn_chunks.is_empty() {
            let mut refs = kvenginepb::TxnFileRefs::new();
            let mut txn = kvenginepb::TxnFileRef::new();
            txn.set_chunk_ids(txn_chunks.to_vec());
            refs.mut_txn_file_refs().push(txn);
            meta.set_property(
                kvengine::shard::TXN_FILE_REF,
                &refs.write_to_bytes().unwrap(),
            );
        }
        if let Some(file_id) = encryption_file {
            let mut encryption = kvenginepb::EncryptionMeta::default();
            encryption.mut_current().set_file_id(file_id);
            meta.set_property(
                kvengine::shard::ENCRYPTION_META_KEY,
                &encryption.write_to_bytes().unwrap(),
            );
        }
        meta
    }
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

    #[test]
    fn maps_all_dfs_file_types_to_distinct_identities() {
        let types = [
            FileType::Sst,
            FileType::Blob,
            FileType::TxnChunk,
            FileType::Schema,
            FileType::Columnar,
            FileType::VectorIndex,
            FileType::FtsPackedFile,
            FileType::FtsDedicatedFile,
            FileType::EncryptionDict,
        ];
        let ids: BTreeSet<_> = types
            .iter()
            .copied()
            .filter_map(|ty| RowFileOwnership::row_file(ty, 42))
            .collect();
        assert_eq!(ids.len(), types.len());
    }

    #[test]
    fn maps_encryption_meta_to_dictionary_file() {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.mut_current().set_file_id(77);
        let bytes = Bytes::from(meta.write_to_bytes().unwrap());
        assert_eq!(
            RowFileOwnership::encryption_dict_file(Some(bytes)),
            Some(RowFileId::new(RowFileType::EncryptionDict, 77))
        );
    }

    #[test]
    fn metadata_files_include_encryption_dictionary_owner() {
        let mut meta = ShardMeta::default();
        let mut encryption = kvenginepb::EncryptionMeta::default();
        encryption.mut_current().set_file_id(88);
        meta.set_property(
            kvengine::shard::ENCRYPTION_META_KEY,
            &encryption.write_to_bytes().unwrap(),
        );
        let files = RowFileOwnership::files_from_meta(&meta);
        assert!(files.contains(&RowFileId::new(RowFileType::EncryptionDict, 88)));
    }

    #[test]
    fn metadata_files_include_real_metadata_file_types_and_txn_chunks() {
        let file_types = [
            FileType::Sst,
            FileType::Blob,
            FileType::TxnChunk,
            FileType::Schema,
            FileType::Columnar,
            FileType::VectorIndex,
            FileType::FtsPackedFile,
            FileType::FtsDedicatedFile,
            FileType::EncryptionDict,
        ];
        let files = metadata(
            1,
            7,
            &file_types
                .iter()
                .enumerate()
                .map(|(i, ty)| (i as u64 + 1, *ty))
                .collect::<Vec<_>>(),
            &[21, 22, 21],
            Some(33),
        );
        let actual = RowFileOwnership::files_from_meta(&files);
        assert_eq!(actual.len(), 10);
        for (i, ty) in file_types.iter().enumerate() {
            if !matches!(ty, FileType::TxnChunk | FileType::EncryptionDict) {
                assert!(actual.contains(&RowFileOwnership::row_file(*ty, i as u64 + 1).unwrap()));
            }
        }
        assert!(actual.contains(&RowFileId::new(RowFileType::Schema, 4)));
        assert!(actual.contains(&RowFileId::new(RowFileType::FtsPacked, 7)));
        assert!(actual.contains(&RowFileId::new(RowFileType::FtsDedicated, 8)));
        assert!(actual.contains(&RowFileId::new(RowFileType::Txn, 21)));
        assert!(actual.contains(&RowFileId::new(RowFileType::Txn, 22)));
        assert!(actual.contains(&RowFileId::new(RowFileType::EncryptionDict, 33)));
    }

    #[test]
    fn update_shard_meta_tracks_replaced_files_as_pending() {
        let ownership = RowFileOwnership::empty();
        let first = metadata(9, 7, &[(11, FileType::Sst)], &[21], Some(33));
        ownership.update_shard_meta(&first);
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Sst, 11)),
            Some(Attribution::Owned(7, RowFileState::Live))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Txn, 21)),
            Some(Attribution::Owned(7, RowFileState::Live))
        );

        let second = metadata(9, 8, &[(12, FileType::Blob)], &[], Some(44));
        ownership.update_shard_meta(&second);
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Sst, 11)),
            Some(Attribution::Owned(7, RowFileState::PendingGc))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Txn, 21)),
            Some(Attribution::Owned(7, RowFileState::PendingGc))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::EncryptionDict, 33)),
            Some(Attribution::Owned(7, RowFileState::PendingGc))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Blob, 12)),
            Some(Attribution::Owned(8, RowFileState::Live))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::EncryptionDict, 44)),
            Some(Attribution::Owned(8, RowFileState::Live))
        );

        let restored = metadata(9, 8, &[(11, FileType::Sst)], &[21], Some(33));
        ownership.update_shard_meta(&restored);
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Sst, 11)),
            Some(Attribution::Owned(8, RowFileState::Live))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::Txn, 21)),
            Some(Attribution::Owned(8, RowFileState::Live))
        );
        assert_eq!(
            ownership.attribution(RowFileId::new(RowFileType::EncryptionDict, 33)),
            Some(Attribution::Owned(8, RowFileState::Live))
        );
    }

    #[test]
    fn update_shard_meta_tracks_schema_and_fts_lifecycle() {
        let ownership = RowFileOwnership::empty();
        let first = metadata(
            10,
            7,
            &[
                (41, FileType::Schema),
                (42, FileType::FtsPackedFile),
                (43, FileType::FtsDedicatedFile),
            ],
            &[],
            None,
        );
        ownership.update_shard_meta(&first);
        for (ty, id) in [
            (RowFileType::Schema, 41),
            (RowFileType::FtsPacked, 42),
            (RowFileType::FtsDedicated, 43),
        ] {
            assert_eq!(
                ownership.attribution(RowFileId::new(ty, id)),
                Some(Attribution::Owned(7, RowFileState::Live))
            );
        }
        let second = metadata(10, 7, &[], &[], None);
        ownership.update_shard_meta(&second);
        for (ty, id) in [
            (RowFileType::Schema, 41),
            (RowFileType::FtsPacked, 42),
            (RowFileType::FtsDedicated, 43),
        ] {
            assert_eq!(
                ownership.attribution(RowFileId::new(ty, id)),
                Some(Attribution::Owned(7, RowFileState::PendingGc))
            );
        }
    }
}
