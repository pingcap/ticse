// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::{Arc, Weak},
};

use cloud_encryption::select_max_compatible_meta;
use kvengine::{ENCRYPTION_META_KEY, ShardMeta};
use protobuf::Message;

use crate::{
    Error, PeerMeta, Result, TRUNCATE_ALL_INDEX,
    peers::RaftPeers,
    utils::{KV_ENGINE_META_DIFF_KEY, KV_ENGINE_META_KEY, KV_ENGINE_META_SNAP_DIFF_KEY},
    write_batch::PeerBatch,
};

/// Compact RFEngine encryption metadata state ordered with the async WAL
/// worker.
///
/// The worker applies each `PeerBatch` only after writing it to the async WAL.
/// A following backup task therefore observes exactly the state represented by
/// its returned epoch and offset.
pub(crate) struct EncryptionMetaBackupState {
    peers: HashMap<u64, PeerEncryptionState>,
    interner: EncryptionMetaInterner,
}

struct PeerEncryptionState {
    keyspace_id: u32,
    truncated_idx: u64,
    encryption_meta: std::result::Result<Option<SharedEncryptionMeta>, String>,
}

type SharedEncryptionMeta = Arc<[u8]>;

#[derive(Default)]
struct EncryptionMetaInterner {
    entries: HashMap<u64, Vec<Weak<[u8]>>>,
}

impl EncryptionMetaBackupState {
    pub(crate) fn from_peers(raft_peers: &RaftPeers) -> Self {
        let pinned = raft_peers.peers.pin();
        let mut interner = EncryptionMetaInterner::default();
        let mut peers = HashMap::with_capacity(pinned.len());
        for (&peer_id, peer) in pinned.iter() {
            let peer = peer.read().unwrap();
            peers.insert(
                peer_id,
                PeerEncryptionState::from_peer(&peer, &mut interner),
            );
        }
        Self { peers, interner }
    }

    pub(crate) fn apply(&mut self, batches: &[PeerBatch]) {
        for batch in batches {
            match self.peers.get_mut(&batch.peer_id) {
                Some(peer) => peer.apply(batch, &mut self.interner),
                None => {
                    self.peers.insert(
                        batch.peer_id,
                        PeerEncryptionState::from_peer(&batch.meta, &mut self.interner),
                    );
                }
            }
        }
    }

    pub(crate) fn canonical_metas(&mut self, store_id: u64) -> Result<HashMap<u32, Vec<u8>>> {
        self.interner.prune();
        let mut metas_by_keyspace = HashMap::<u32, Vec<kvenginepb::EncryptionMeta>>::new();
        for (&peer_id, peer) in &self.peers {
            if peer.truncated_idx == TRUNCATE_ALL_INDEX {
                continue;
            }
            let Some(meta_bytes) = peer.encryption_meta().map_err(|err| {
                Error::Backup(format!(
                    "store {store_id} peer {peer_id} has invalid engine metadata: {err}"
                ))
            })?
            else {
                continue;
            };
            if meta_bytes.is_empty() {
                return Err(Error::Backup(format!(
                    "store {store_id} peer {peer_id} has empty {ENCRYPTION_META_KEY}"
                )));
            }
            let mut encryption_meta = kvenginepb::EncryptionMeta::default();
            encryption_meta
                .merge_from_bytes(meta_bytes.as_ref())
                .map_err(|err| {
                    Error::Backup(format!(
                        "store {store_id} peer {peer_id} has invalid {ENCRYPTION_META_KEY}: {err}"
                    ))
                })?;
            metas_by_keyspace
                .entry(peer.keyspace_id)
                .or_default()
                .push(encryption_meta);
        }

        let mut canonical_metas = HashMap::with_capacity(metas_by_keyspace.len());
        for (keyspace_id, metas) in metas_by_keyspace {
            let canonical = select_max_compatible_meta(&metas)
                .map_err(|err| {
                    Error::Backup(format!(
                        "store {store_id} keyspace {keyspace_id} has incompatible encryption metas: {err}"
                    ))
                })?
                .expect("a non-empty meta group must have a candidate");
            canonical_metas.insert(
                keyspace_id,
                canonical.write_to_bytes().map_err(|err| {
                    Error::Backup(format!(
                        "store {store_id} keyspace {keyspace_id} failed to encode encryption meta: {err}"
                    ))
                })?,
            );
        }
        Ok(canonical_metas)
    }
}

impl PeerEncryptionState {
    fn from_peer(peer: &PeerMeta, interner: &mut EncryptionMetaInterner) -> Self {
        Self {
            keyspace_id: peer.get_keyspace_id().unwrap_or_default(),
            truncated_idx: peer.truncated_idx,
            encryption_meta: load_peer_encryption_meta(peer)
                .map(|meta| meta.map(|meta| interner.intern(&meta))),
        }
    }

    fn apply(&mut self, batch: &PeerBatch, interner: &mut EncryptionMetaInterner) {
        if self.truncated_idx < batch.truncated_idx {
            self.truncated_idx = batch.truncated_idx;
        }
        if self.truncated_idx == TRUNCATE_ALL_INDEX
            && batch.truncated_idx > 0
            && batch.truncated_idx != TRUNCATE_ALL_INDEX
        {
            self.truncated_idx = batch.truncated_idx;
        }
        if let Some(keyspace_id) = batch.get_keyspace_id() {
            self.keyspace_id = keyspace_id;
        }
        if let Some(encryption_meta) = batch.encryption_meta_update() {
            self.encryption_meta = Ok(encryption_meta.map(|meta| interner.intern(meta)));
        }
    }

    fn encryption_meta(&self) -> std::result::Result<Option<&SharedEncryptionMeta>, &str> {
        self.encryption_meta
            .as_ref()
            .map(Option::as_ref)
            .map_err(String::as_str)
    }
}

fn load_peer_encryption_meta(peer: &PeerMeta) -> std::result::Result<Option<Vec<u8>>, String> {
    let Some(base) = peer
        .get_state(KV_ENGINE_META_KEY)
        .filter(|bytes| !bytes.is_empty())
    else {
        let has_diffs = [KV_ENGINE_META_DIFF_KEY, KV_ENGINE_META_SNAP_DIFF_KEY]
            .iter()
            .any(|key| peer.get_state(key).is_some_and(|bytes| !bytes.is_empty()));
        return if has_diffs {
            Err("engine meta diffs exist without a base snapshot".to_owned())
        } else {
            Ok(None)
        };
    };

    let mut base_change_set = kvenginepb::ChangeSet::default();
    base_change_set
        .merge_from_bytes(base)
        .map_err(|err| format!("invalid engine meta: {err}"))?;
    if kvenginepb::get_any_snap_from_changeset(&base_change_set).is_none() {
        return Err("engine meta has no snapshot".to_owned());
    }
    let mut shard_meta = ShardMeta::new(0, &base_change_set);

    let mut last_sequence = 0;
    if let Some(bytes) = peer
        .get_state(KV_ENGINE_META_DIFF_KEY)
        .filter(|bytes| !bytes.is_empty())
    {
        let mut change_sets = kvenginepb::ChangeSets::default();
        change_sets
            .merge_from_bytes(bytes)
            .map_err(|err| format!("invalid engine meta diffs: {err}"))?;
        for change_set in change_sets.get_change_sets() {
            shard_meta.apply_change_set(change_set);
            last_sequence = change_set.get_sequence();
        }
    }
    if let Some(bytes) = peer
        .get_state(KV_ENGINE_META_SNAP_DIFF_KEY)
        .filter(|bytes| !bytes.is_empty())
    {
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set
            .merge_from_bytes(bytes)
            .map_err(|err| format!("invalid engine snapshot diff: {err}"))?;
        if change_set.get_sequence() >= last_sequence {
            shard_meta.apply_change_set(&change_set);
        }
    }
    Ok(shard_meta
        .get_property(ENCRYPTION_META_KEY)
        .map(|meta| meta.to_vec()))
}

impl EncryptionMetaInterner {
    fn intern(&mut self, value: &[u8]) -> SharedEncryptionMeta {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        let entries = self.entries.entry(hasher.finish()).or_default();
        let mut existing = None;
        entries.retain(|candidate| {
            let Some(candidate) = candidate.upgrade() else {
                return false;
            };
            if existing.is_none() && candidate.as_ref() == value {
                existing = Some(candidate);
            }
            true
        });
        if let Some(existing) = existing {
            return existing;
        }
        let value = SharedEncryptionMeta::from(value);
        entries.push(Arc::downgrade(&value));
        value
    }

    fn prune(&mut self) {
        self.entries.retain(|_, entries| {
            entries.retain(|entry| entry.strong_count() > 0);
            !entries.is_empty()
        });
    }
}

#[cfg(test)]
mod tests {
    use api_version::ApiV2;
    use kvengine::{ShardMeta, ShardRange};

    use super::*;

    fn encryption_meta(file_id: u64, current_key_id: u32, key_ids: &[u32]) -> Vec<u8> {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.set_keyspace_id(7);
        meta.mut_current().set_file_id(file_id);
        meta.mut_current().set_data_key_id(current_key_id);
        meta.mut_master_key().set_vendor("test".to_owned());
        meta.mut_master_key().set_cmek_id("cmk".to_owned());
        meta.mut_master_key()
            .set_ciphertext(b"master-ciphertext".to_vec());
        for &key_id in key_ids {
            let mut key = kvenginepb::DataKey::default();
            key.set_ciphertext(format!("key-{key_id}").into_bytes());
            meta.mut_data_keys().insert(key_id, key);
        }
        meta.write_to_bytes().unwrap()
    }

    fn peer_meta(peer_id: u64, encryption_meta: &[u8]) -> (u64, PeerMeta) {
        let keyspace_id = 7;
        let region_id = peer_id + 100;
        let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let mut shard = ShardMeta::default();
        shard.id = region_id;
        shard.ver = 1;
        shard.seq = 1;
        shard.range = ShardRange::new(&start, &end);
        shard.set_property(ENCRYPTION_META_KEY, encryption_meta);

        let mut peer = PeerMeta::new(region_id, keyspace_id);
        peer.set_state(KV_ENGINE_META_KEY, &shard.marshal());
        (peer_id, peer)
    }

    fn backup_state(peers: impl IntoIterator<Item = (u64, PeerMeta)>) -> EncryptionMetaBackupState {
        let mut state = EncryptionMetaBackupState {
            peers: HashMap::new(),
            interner: EncryptionMetaInterner::default(),
        };
        for (peer_id, peer) in peers {
            state.peers.insert(
                peer_id,
                PeerEncryptionState::from_peer(&peer, &mut state.interner),
            );
        }
        state
    }

    #[test]
    fn test_canonical_metas_selects_latest_non_tombstone_peer() {
        let meta1 = encryption_meta(10, 1, &[1]);
        let meta2 = encryption_meta(20, 2, &[1, 2]);
        let (peer1_id, peer1) = peer_meta(1, &meta1);
        let (peer2_id, peer2) = peer_meta(2, &meta2);
        let (peer3_id, mut peer3) = peer_meta(3, &meta1);
        peer3.truncated_idx = TRUNCATE_ALL_INDEX;
        let mut state = backup_state([(peer1_id, peer1), (peer2_id, peer2), (peer3_id, peer3)]);

        let canonical = state.canonical_metas(42).unwrap();
        let mut selected = kvenginepb::EncryptionMeta::default();
        selected.merge_from_bytes(&canonical[&7]).unwrap();
        assert_eq!(selected.get_current().get_file_id(), 20);
        assert_eq!(selected.get_data_keys().len(), 2);
    }

    #[test]
    fn test_canonical_metas_ignores_empty_diff_states() {
        let meta = encryption_meta(10, 1, &[1]);
        let (peer_id, mut peer) = peer_meta(1, &meta);
        peer.set_state(KV_ENGINE_META_DIFF_KEY, &[]);
        peer.set_state(KV_ENGINE_META_SNAP_DIFF_KEY, &[]);
        let mut state = backup_state([(peer_id, peer)]);

        let canonical = state.canonical_metas(42).unwrap();
        let mut selected = kvenginepb::EncryptionMeta::default();
        selected.merge_from_bytes(&canonical[&7]).unwrap();
        assert_eq!(selected.get_current().get_file_id(), 10);
    }

    #[test]
    fn test_identical_peer_encryption_metas_share_storage() {
        let meta = encryption_meta(10, 1, &[1]);
        let (peer1_id, peer1) = peer_meta(1, &meta);
        let (peer2_id, peer2) = peer_meta(2, &meta);
        let state = backup_state([(peer1_id, peer1), (peer2_id, peer2)]);

        let meta1 = state.peers[&peer1_id].encryption_meta().unwrap().unwrap();
        let meta2 = state.peers[&peer2_id].encryption_meta().unwrap().unwrap();
        assert!(Arc::ptr_eq(meta1, meta2));
    }

    #[test]
    fn test_interner_prunes_dead_entries() {
        let mut interner = EncryptionMetaInterner::default();
        let expired = interner.intern(b"expired");
        let live = interner.intern(b"live");
        assert_eq!(interner.entries.len(), 2);

        drop(expired);
        interner.prune();

        assert_eq!(interner.entries.len(), 1);
        let shared_live = interner.intern(b"live");
        assert!(Arc::ptr_eq(&live, &shared_live));
    }

    #[test]
    fn test_apply_tracks_encryption_meta_sidecar_before_backup() {
        let meta1 = encryption_meta(10, 1, &[1]);
        let meta2 = encryption_meta(20, 2, &[1, 2]);
        let (peer_id, peer) = peer_meta(1, &meta1);
        let mut state = backup_state([(peer_id, peer)]);

        let mut batch = PeerBatch::new(peer_id, 101, 7);
        batch.encryption_meta = Some(Some(bytes::Bytes::from(meta2)));

        state.apply(&[batch]);

        let canonical = state.canonical_metas(42).unwrap();
        let mut selected = kvenginepb::EncryptionMeta::default();
        selected.merge_from_bytes(&canonical[&7]).unwrap();
        assert_eq!(selected.get_current().get_file_id(), 20);
    }

    #[test]
    fn test_apply_tracks_cleared_encryption_meta_sidecar() {
        let meta = encryption_meta(10, 1, &[1]);
        let (peer_id, peer) = peer_meta(1, &meta);
        let mut state = backup_state([(peer_id, peer)]);

        let mut batch = PeerBatch::new(peer_id, 101, 7);
        batch.encryption_meta = Some(None);

        state.apply(&[batch]);

        assert!(state.canonical_metas(42).unwrap().is_empty());
    }
}
