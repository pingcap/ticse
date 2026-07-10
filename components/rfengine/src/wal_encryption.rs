// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    convert::TryInto,
    sync::{Arc, RwLock},
};

use bytes::{Buf, BufMut, Bytes};
use cloud_encryption::{
    EncryptionKey, EncryptionKeyError, EncryptionKeyManager, EncryptionState, MasterKey,
};
use kvengine::{ShardMeta, encryption_state_from_shard_properties};
use protobuf::Message;
use rand::RngCore;
use tikv_util::warn;

use crate::{
    Error, KV_ENGINE_META_DIFF_KEY, KV_ENGINE_META_KEY, KV_ENGINE_META_SNAP_DIFF_KEY, PeerMeta,
    Result, log_batch::RaftLogOp, write_batch::PeerBatch,
};

pub(crate) const SEGMENTED_BATCH_ENCODING: u32 = 2;

const ENTRY_ENCRYPTED_FLAG: u8 = 0b0001_0000;
const NO_COMPRESSION: u32 = 0;
const LZ4_COMPRESSION: u32 = 1;
const MAX_DECOMPRESSED_BATCH_SIZE: usize = 256 * 1024 * 1024;

/// Encrypts WAL segments and resolves the data keys needed to decode them.
///
/// Peer metadata is accumulated independently from rfengine's in-memory peers
/// so WAL readers can register a rotated key before decoding a later segment.
pub(crate) struct WalEncryption {
    master_key: MasterKey,
    key_manager: Arc<EncryptionKeyManager>,
    peer_metas: RwLock<HashMap<u64, PeerMeta>>,
    peer_encryption_states: RwLock<HashMap<u64, EncryptionState>>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct SegmentKey {
    keyspace_id: u32,
    encryption_header: u32,
    // Legacy encryption headers do not identify a data key. The exported key
    // is master-key encrypted and provides a stable, safe segment identity.
    legacy_exported_key: Vec<u8>,
}

struct SegmentBuilder {
    key: EncryptionKey,
    plaintext_runs: Vec<PeerBatch>,
    original_runs: Vec<PeerBatch>,
}

struct EncodedSegment {
    key: SegmentKey,
    iv_high: u64,
    iv_low: u32,
    ciphertext: Vec<u8>,
}

struct ClassifiedLog {
    segment_key: Option<SegmentKey>,
    key: Option<EncryptionKey>,
    original: RaftLogOp,
    plaintext: RaftLogOp,
}

impl WalEncryption {
    pub(crate) fn new(master_key: MasterKey, key_manager: Arc<EncryptionKeyManager>) -> Self {
        Self {
            master_key,
            key_manager,
            peer_metas: RwLock::new(HashMap::new()),
            peer_encryption_states: RwLock::new(HashMap::new()),
        }
    }

    pub(crate) fn register_peer_meta(&self, peer_id: u64, meta: &PeerMeta) {
        self.update_peer_meta(peer_id, meta, false);
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.peer_encryption_states
            .read()
            .unwrap()
            .values()
            .any(|state| !matches!(state, EncryptionState::Disabled))
    }

    pub(crate) fn observe_batch(&self, batches: &[PeerBatch]) {
        self.update_peer_batches(batches);
    }

    fn update_peer_batches(&self, batches: &[PeerBatch]) {
        for batch in batches {
            self.update_peer_meta(batch.peer_id, &batch.meta, true);
        }
    }

    fn update_peer_meta(&self, peer_id: u64, incoming: &PeerMeta, keep_empty: bool) {
        let meta_keys = [
            KV_ENGINE_META_KEY,
            KV_ENGINE_META_DIFF_KEY,
            KV_ENGINE_META_SNAP_DIFF_KEY,
        ];
        let has_meta_update = meta_keys
            .iter()
            .any(|key| incoming.states.contains_key(*key));
        if !has_meta_update
            && self
                .peer_encryption_states
                .read()
                .unwrap()
                .contains_key(&peer_id)
        {
            return;
        }
        let merged = {
            let mut peer_metas = self.peer_metas.write().unwrap();
            let meta = peer_metas
                .entry(peer_id)
                .or_insert_with(|| PeerMeta::new(incoming.region_id, incoming.keyspace_id));
            if incoming.keyspace_id > 0 {
                meta.keyspace_id = incoming.keyspace_id;
            }
            for key in meta_keys {
                if let Some(value) = incoming.states.get(key) {
                    if keep_empty || !value.is_empty() {
                        meta.set_state_bytes(Bytes::copy_from_slice(key), value.clone());
                    } else {
                        meta.remove_state(key);
                    }
                }
            }
            meta.clone()
        };
        match self.encryption_state_from_peer_meta(&merged) {
            Ok(state) => {
                self.peer_encryption_states
                    .write()
                    .unwrap()
                    .insert(peer_id, state);
            }
            Err(err) => {
                warn!(
                    "failed to load WAL encryption state for peer {}: {}",
                    peer_id, err
                );
            }
        }
    }

    fn encryption_state_from_peer_meta(&self, meta: &PeerMeta) -> Result<EncryptionState> {
        let Some(base) = meta.get_state(KV_ENGINE_META_KEY) else {
            return Ok(EncryptionState::Disabled);
        };
        if base.is_empty() {
            return Ok(EncryptionState::Disabled);
        }

        let mut base_change_set = kvenginepb::ChangeSet::default();
        base_change_set
            .merge_from_bytes(base)
            .map_err(|err| Error::Other(format!("decode shard meta: {err}")))?;
        let mut shard_meta = ShardMeta::new(0, &base_change_set);

        let mut last_diff_sequence = 0;
        if let Some(diffs) = meta
            .get_state(KV_ENGINE_META_DIFF_KEY)
            .filter(|diffs| !diffs.is_empty())
        {
            let mut change_sets = kvenginepb::ChangeSets::default();
            change_sets
                .merge_from_bytes(diffs)
                .map_err(|err| Error::Other(format!("decode shard meta diffs: {err}")))?;
            for change_set in &change_sets.change_sets {
                shard_meta.apply_change_set(change_set);
                last_diff_sequence = change_set.get_sequence();
            }
        }
        if let Some(snapshot_diff) = meta
            .get_state(KV_ENGINE_META_SNAP_DIFF_KEY)
            .filter(|diff| !diff.is_empty())
        {
            let mut change_set = kvenginepb::ChangeSet::default();
            change_set
                .merge_from_bytes(snapshot_diff)
                .map_err(|err| Error::Other(format!("decode shard snapshot diff: {err}")))?;
            if change_set.get_sequence() >= last_diff_sequence {
                shard_meta.apply_change_set(&change_set);
            }
        }

        Ok(encryption_state_from_shard_properties(
            &shard_meta.get_properties_pb(),
            self.key_manager.clone(),
            &self.master_key,
            Some(meta.keyspace_id),
        ))
    }

    fn entry_key(
        &self,
        peer_id: u64,
        keyspace_id: u32,
        encryption_header: u32,
    ) -> cloud_encryption::Result<EncryptionKey> {
        if encryption_header != 0 {
            return self
                .key_manager
                .data_key_by_header(keyspace_id, encryption_header);
        }
        self.peer_encryption_states
            .read()
            .unwrap()
            .get(&peer_id)
            .ok_or_else(|| {
                EncryptionKeyError::InvalidEncryptionState(format!(
                    "encryption state is missing for peer {peer_id}"
                ))
            })?
            .switch_if_header_mismatch(encryption_header)
    }

    fn segment_key(&self, key: &SegmentKey) -> cloud_encryption::Result<EncryptionKey> {
        if !key.legacy_exported_key.is_empty() {
            return self
                .master_key
                .decrypt_encryption_key(&key.legacy_exported_key);
        }
        self.key_manager
            .data_key_by_header(key.keyspace_id, key.encryption_header)
    }

    /// Encodes a write batch into independently compressed and encrypted key
    /// segments. Returns `None` when no encrypted segment compresses smaller;
    /// callers should then use the legacy whole-batch encoding.
    pub(crate) fn encode_batch(
        &self,
        batches: &[PeerBatch],
        compression_threshold: usize,
    ) -> Result<Option<Vec<u8>>> {
        self.observe_batch(batches);

        let mut metadata_pieces = Vec::with_capacity(batches.len());
        let mut segment_builders = BTreeMap::<SegmentKey, SegmentBuilder>::new();
        for batch in batches {
            metadata_pieces.push(peer_state_piece(batch));
            let classified = batch
                .raft_logs
                .iter()
                .map(|log| self.classify_log(batch, log))
                .collect::<Vec<_>>();
            let mut start = 0;
            while start < classified.len() {
                let segment_key = classified[start].segment_key.clone();
                let mut end = start + 1;
                while end < classified.len() && classified[end].segment_key == segment_key {
                    end += 1;
                }
                let original_logs = classified[start..end]
                    .iter()
                    .map(|log| log.original.clone())
                    .collect::<Vec<_>>();
                if let Some(segment_key) = segment_key {
                    let plaintext_logs = classified[start..end]
                        .iter()
                        .map(|log| log.plaintext.clone())
                        .collect::<Vec<_>>();
                    let key = classified[start].key.clone().unwrap();
                    let builder =
                        segment_builders
                            .entry(segment_key)
                            .or_insert_with(|| SegmentBuilder {
                                key,
                                plaintext_runs: Vec::new(),
                                original_runs: Vec::new(),
                            });
                    builder
                        .plaintext_runs
                        .push(peer_log_piece(batch, plaintext_logs));
                    builder
                        .original_runs
                        .push(peer_log_piece(batch, original_logs));
                } else {
                    metadata_pieces.push(peer_log_piece(batch, original_logs));
                }
                start = end;
            }
        }

        let mut segments = Vec::with_capacity(segment_builders.len());
        for (segment_key, builder) in segment_builders {
            let plaintext = encode_peer_batch_pieces(&builder.plaintext_runs);
            let Some(compressed) = compress_if_smaller(&plaintext, compression_threshold) else {
                metadata_pieces.extend(builder.original_runs);
                continue;
            };
            let mut iv = [0u8; 12];
            rand::thread_rng().fill_bytes(&mut iv);
            let iv_high = u64::from_le_bytes(iv[..8].try_into().unwrap());
            let iv_low = u32::from_le_bytes(iv[8..].try_into().unwrap());
            let mut ciphertext =
                Vec::with_capacity(compressed.len() + builder.key.encryption_block_size());
            builder
                .key
                .encrypt(&compressed, iv_high, iv_low, &mut ciphertext);
            segments.push(EncodedSegment {
                key: segment_key,
                iv_high,
                iv_low,
                ciphertext,
            });
        }

        if segments.is_empty() {
            return Ok(None);
        }

        let metadata = encode_peer_batch_pieces(&metadata_pieces);
        let (metadata_compression, metadata) =
            match compress_if_smaller(&metadata, compression_threshold) {
                Some(compressed) => (LZ4_COMPRESSION, compressed),
                None => (NO_COMPRESSION, metadata),
            };
        let mut encoded = Vec::new();
        encoded.put_u32_le(SEGMENTED_BATCH_ENCODING);
        encoded.put_u32_le(metadata_compression);
        encoded.put_u32_le(metadata.len() as u32);
        encoded.put_slice(&metadata);
        encoded.put_u32_le(segments.len() as u32);
        for segment in segments {
            encoded.put_u32_le(segment.key.keyspace_id);
            encoded.put_u32_le(segment.key.encryption_header);
            encoded.put_u64_le(segment.iv_high);
            encoded.put_u32_le(segment.iv_low);
            encoded.put_u32_le(segment.key.legacy_exported_key.len() as u32);
            encoded.put_u32_le(segment.ciphertext.len() as u32);
            encoded.put_slice(&segment.key.legacy_exported_key);
            encoded.put_slice(&segment.ciphertext);
        }
        let legacy_raw_len = 4 + batches.iter().map(PeerBatch::encoded_len).sum::<usize>();
        if encoded.len() >= legacy_raw_len {
            return Ok(None);
        }
        Ok(Some(encoded))
    }

    fn classify_log(&self, batch: &PeerBatch, log: &RaftLogOp) -> ClassifiedLog {
        let fallback = || ClassifiedLog {
            segment_key: None,
            key: None,
            original: log.clone(),
            plaintext: log.clone(),
        };
        if log.context & ENTRY_ENCRYPTED_FLAG == 0 || log.data.len() < 4 {
            return fallback();
        }

        let mut encrypted_data = log.data.chunk();
        let encryption_header = encrypted_data.get_u32();
        let key = match self.entry_key(batch.peer_id, batch.keyspace_id, encryption_header) {
            Ok(key) if !key.is_noop() => key,
            Ok(_) => return fallback(),
            Err(err) => {
                warn!(
                    "failed to resolve WAL entry key, keeping legacy encoding";
                    "peer_id" => batch.peer_id,
                    "region_id" => batch.region_id,
                    "index" => log.index,
                    "err" => %err,
                );
                return fallback();
            }
        };
        let legacy_exported_key = if encryption_header == 0 {
            key.export()
        } else {
            Vec::new()
        };
        let mut plaintext = Vec::with_capacity(log.data.len());
        plaintext.put_u32(encryption_header);
        key.decrypt(
            encrypted_data,
            batch.region_id,
            log.index as u32,
            &mut plaintext,
        );
        let mut plaintext_log = log.clone();
        plaintext_log.data = Bytes::from(plaintext);
        ClassifiedLog {
            segment_key: Some(SegmentKey {
                keyspace_id: batch.keyspace_id,
                encryption_header,
                legacy_exported_key,
            }),
            key: Some(key),
            original: log.clone(),
            plaintext: plaintext_log,
        }
    }

    pub(crate) fn decode_batch(&self, mut encoded: &[u8]) -> Result<Bytes> {
        if take_u32(&mut encoded)? != SEGMENTED_BATCH_ENCODING {
            return Err(Error::Other("invalid segmented WAL batch marker".into()));
        }
        let metadata_compression = take_u32(&mut encoded)?;
        let metadata_len = take_u32(&mut encoded)? as usize;
        let metadata = take_bytes(&mut encoded, metadata_len)?;
        let metadata = match metadata_compression {
            NO_COMPRESSION => metadata.to_vec(),
            LZ4_COMPRESSION => decompress_lz4_bounded(metadata)?,
            compression => {
                return Err(Error::Other(format!(
                    "unknown WAL metadata compression {compression}"
                )));
            }
        };
        let mut pieces = decode_peer_batch_pieces(&metadata);
        self.update_peer_batches(&pieces);

        let segment_count = take_u32(&mut encoded)? as usize;
        for _ in 0..segment_count {
            let key = SegmentKey {
                keyspace_id: take_u32(&mut encoded)?,
                encryption_header: take_u32(&mut encoded)?,
                legacy_exported_key: Vec::new(),
            };
            let iv_high = take_u64(&mut encoded)?;
            let iv_low = take_u32(&mut encoded)?;
            let legacy_key_len = take_u32(&mut encoded)? as usize;
            let ciphertext_len = take_u32(&mut encoded)? as usize;
            let mut key = key;
            key.legacy_exported_key = take_bytes(&mut encoded, legacy_key_len)?.to_vec();
            let ciphertext = take_bytes(&mut encoded, ciphertext_len)?;
            let encryption_key = self
                .segment_key(&key)
                .map_err(|err| Error::Other(format!("resolve WAL segment key: {err}")))?;
            let mut compressed = Vec::with_capacity(ciphertext.len());
            encryption_key.decrypt(ciphertext, iv_high, iv_low, &mut compressed);
            let plaintext = decompress_lz4_bounded(&compressed)?;
            let mut segment_pieces = decode_peer_batch_pieces(&plaintext);
            for piece in &mut segment_pieces {
                let region_id = piece.region_id;
                for log in &mut piece.raft_logs {
                    if log.context & ENTRY_ENCRYPTED_FLAG == 0 || log.data.len() < 4 {
                        return Err(Error::Other(format!(
                            "unencrypted entry {} in encrypted WAL segment",
                            log.index
                        )));
                    }
                    let mut plaintext = log.data.chunk();
                    let entry_header = plaintext.get_u32();
                    if entry_header != key.encryption_header {
                        return Err(Error::Other(format!(
                            "WAL segment key header {} does not match entry {} header {}",
                            key.encryption_header, log.index, entry_header
                        )));
                    }
                    let mut encrypted = Vec::with_capacity(log.data.len());
                    encrypted.put_u32(entry_header);
                    encryption_key.encrypt(plaintext, region_id, log.index as u32, &mut encrypted);
                    log.data = Bytes::from(encrypted);
                }
            }
            pieces.extend(segment_pieces);
        }
        if !encoded.is_empty() {
            return Err(Error::Other(format!(
                "segmented WAL batch has {} trailing bytes",
                encoded.len()
            )));
        }

        let batches = reconstruct_peer_batches(pieces);
        Ok(Bytes::from(encode_peer_batch_pieces(&batches)))
    }
}

fn peer_state_piece(batch: &PeerBatch) -> PeerBatch {
    let mut piece = batch.clone();
    piece.raft_logs.clear();
    piece.raft_logs_encoded_len = 0;
    piece
}

fn peer_log_piece(batch: &PeerBatch, logs: Vec<RaftLogOp>) -> PeerBatch {
    let encoded_len = logs.iter().map(RaftLogOp::encoded_len).sum();
    let mut piece = PeerBatch::new(batch.peer_id, batch.region_id, batch.keyspace_id);
    piece.truncated_idx = batch.truncated_idx;
    piece.raft_logs = VecDeque::from(logs);
    piece.raft_logs_encoded_len = encoded_len;
    piece
}

fn encode_peer_batch_pieces(pieces: &[PeerBatch]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(pieces.iter().map(PeerBatch::encoded_len).sum());
    for piece in pieces {
        piece.encode_to(&mut encoded);
    }
    encoded
}

fn decode_peer_batch_pieces(mut encoded: &[u8]) -> Vec<PeerBatch> {
    let mut pieces = Vec::new();
    while !encoded.is_empty() {
        let piece = PeerBatch::decode(encoded);
        encoded = &encoded[piece.encoded_len()..];
        pieces.push(piece);
    }
    pieces
}

fn reconstruct_peer_batches(pieces: Vec<PeerBatch>) -> Vec<PeerBatch> {
    let mut peers = BTreeMap::<u64, (PeerMeta, Vec<RaftLogOp>)>::new();
    for mut piece in pieces {
        let entry = peers.entry(piece.peer_id).or_insert_with(|| {
            (
                PeerMeta::new(piece.region_id, piece.keyspace_id),
                Vec::new(),
            )
        });
        entry.0.merge(&piece.meta, true);
        entry.1.extend(piece.raft_logs.drain(..));
    }

    peers
        .into_iter()
        .map(|(peer_id, (meta, mut logs))| {
            logs.sort_unstable_by_key(|log| log.index);
            let truncated_idx = meta.truncated_idx;
            let mut batch = PeerBatch {
                peer_id,
                meta,
                raft_logs: VecDeque::new(),
                raft_logs_encoded_len: 0,
            };
            for log in logs {
                if log.index > truncated_idx {
                    batch.append_raft_log(log);
                }
            }
            batch
        })
        .collect()
}

fn compress_if_smaller(data: &[u8], threshold: usize) -> Option<Vec<u8>> {
    if data.len() < threshold {
        return None;
    }
    let compressed = lz4::block::compress(data, None, true).ok()?;
    (compressed.len() < data.len()).then_some(compressed)
}

fn decompress_lz4_bounded(data: &[u8]) -> Result<Vec<u8>> {
    if data.len() < 4 {
        return Err(Error::Other(
            "compressed WAL block has no size header".into(),
        ));
    }
    let decompressed_len = (&data[..4]).get_u32_le() as usize;
    if decompressed_len > MAX_DECOMPRESSED_BATCH_SIZE {
        return Err(Error::Other(format!(
            "compressed WAL block is too large: {decompressed_len}"
        )));
    }
    lz4::block::decompress(data, None).map_err(Error::from)
}

fn take_u32(data: &mut &[u8]) -> Result<u32> {
    if data.remaining() < 4 {
        return Err(Error::Other("segmented WAL batch is truncated".into()));
    }
    Ok(data.get_u32_le())
}

fn take_u64(data: &mut &[u8]) -> Result<u64> {
    if data.remaining() < 8 {
        return Err(Error::Other("segmented WAL batch is truncated".into()));
    }
    Ok(data.get_u64_le())
}

fn take_bytes<'a>(data: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if data.len() < len {
        return Err(Error::Other("segmented WAL batch is truncated".into()));
    }
    let (value, remaining) = data.split_at(len);
    *data = remaining;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;

    use protobuf::{Message, RepeatedField};
    use rand::{SeedableRng, rngs::StdRng};

    use super::*;
    use crate::{
        bg_service_worker::wal_file_name,
        config::Config,
        iterator::WalIterator,
        writer::{Version, WalWriter, WriterType, check_wal_header},
    };

    fn test_command() -> Vec<u8> {
        let mut command = vec![0; 2048];
        StdRng::seed_from_u64(42).fill_bytes(&mut command);
        command
    }

    fn encrypted_batch(
        key: &EncryptionKey,
        peer_id: u64,
        region_id: u64,
        log_count: u64,
    ) -> PeerBatch {
        let mut batch = PeerBatch::new(peer_id, region_id, 1);
        let command = test_command();
        let mut properties = kvenginepb::Properties::default();
        properties.set_shard_id(region_id);
        properties.set_keys(RepeatedField::from_slice(&[
            kvengine::ENCRYPTION_KEY.to_owned()
        ]));
        properties.set_values(RepeatedField::from_slice(&[key.export()]));
        let mut snapshot = kvenginepb::Snapshot::default();
        snapshot.set_properties(properties);
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set.set_shard_id(region_id);
        change_set.set_sequence(1);
        change_set.set_snapshot(snapshot);
        batch.set_state(KV_ENGINE_META_KEY, &change_set.write_to_bytes().unwrap());
        for index in 1..=log_count {
            let mut data = Vec::new();
            data.put_u32(key.encryption_header());
            key.encrypt(&command, region_id, index as u32, &mut data);
            batch.append_raft_log(RaftLogOp {
                index,
                term: 1,
                e_type: 0,
                context: ENTRY_ENCRYPTED_FLAG,
                data: Bytes::from(data),
            });
        }
        batch
    }

    #[test]
    fn test_compresses_entries_together_and_round_trips() {
        assert!(compress_if_smaller(&test_command(), 1).is_none());
        let master_key = MasterKey::new(&[7; 32]);
        let key = master_key.generate_encryption_key();
        let wal_encryption = WalEncryption::new(master_key, Arc::new(EncryptionKeyManager::new()));
        let batch = encrypted_batch(&key, 11, 22, 64);
        let original = encode_peer_batch_pieces(std::slice::from_ref(&batch));

        let encoded = wal_encryption.encode_batch(&[batch], 1).unwrap().unwrap();
        assert!(encoded.len() < original.len() / 4);
        assert_eq!(wal_encryption.decode_batch(&encoded).unwrap(), original);
    }

    #[test]
    fn test_falls_back_when_segment_does_not_reach_threshold() {
        let master_key = MasterKey::new(&[9; 32]);
        let key = master_key.generate_encryption_key();
        let wal_encryption = WalEncryption::new(master_key, Arc::new(EncryptionKeyManager::new()));
        let batch = encrypted_batch(&key, 33, 44, 1);

        assert!(
            wal_encryption
                .encode_batch(&[batch], usize::MAX)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_separates_entries_with_different_keys() {
        let master_key = MasterKey::new(&[3; 32]);
        let first_key = master_key.generate_encryption_key();
        let second_key = master_key.generate_encryption_key();
        let wal_encryption = WalEncryption::new(master_key, Arc::new(EncryptionKeyManager::new()));
        let batches = vec![
            encrypted_batch(&first_key, 11, 21, 16),
            encrypted_batch(&second_key, 12, 22, 16),
        ];
        let original = encode_peer_batch_pieces(&batches);

        let encoded = wal_encryption.encode_batch(&batches, 1).unwrap().unwrap();
        let mut header = &encoded[4..];
        let _metadata_compression = header.get_u32_le();
        let metadata_len = header.get_u32_le() as usize;
        header.advance(metadata_len);
        assert_eq!(header.get_u32_le(), 2);
        assert_eq!(wal_encryption.decode_batch(&encoded).unwrap(), original);
    }

    #[test]
    fn test_upgrades_to_segmented_wal_after_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::new(512 * 1024);
        config.batch_compression_threshold.0 = 1;
        config.enable_encrypted_wal_compression = true;
        let compacted_epoch = Arc::new(AtomicU32::new(0));
        let master_key = MasterKey::new(&[5; 32]);
        let key = master_key.generate_encryption_key();
        let wal_encryption = Arc::new(WalEncryption::new(
            master_key,
            Arc::new(EncryptionKeyManager::new()),
        ));

        let first = encrypted_batch(&key, 1, 101, 32);
        let second = encrypted_batch(&key, 2, 102, 32);
        let third = encrypted_batch(&key, 3, 103, 32);
        let fourth = encrypted_batch(&key, 4, 104, 32);

        let mut old_writer = WalWriter::new(
            dir.path(),
            &config,
            compacted_epoch.clone(),
            WriterType::CliMode,
        );
        old_writer.open_file(1, 0).unwrap();
        let (_, old_offset, _) = old_writer
            .write_batch(std::slice::from_ref(&first), false)
            .unwrap();
        drop(old_writer);

        let mut upgraded_writer = WalWriter::new_with_encryption(
            dir.path(),
            &config,
            compacted_epoch,
            WriterType::CliMode,
            Some(wal_encryption.clone()),
        );
        upgraded_writer.open_file(1, old_offset).unwrap();
        upgraded_writer
            .write_batch(std::slice::from_ref(&second), false)
            .unwrap();
        assert_eq!(
            check_wal_header(dir.path(), 1, config.epoch_rotate_len)
                .unwrap()
                .version,
            Version::V2
        );

        let mut v2_batches = Vec::new();
        WalIterator::new(dir.path(), 1, config.epoch_rotate_len)
            .unwrap()
            .iterate_batch(|batch, _| v2_batches.push(batch))
            .unwrap();
        assert_eq!(v2_batches[0], encode_peer_batch_pieces(&[first]));
        assert_eq!(v2_batches[1], encode_peer_batch_pieces(&[second]));

        upgraded_writer
            .write_batch(std::slice::from_ref(&third), true)
            .unwrap();
        upgraded_writer
            .write_batch(std::slice::from_ref(&fourth), false)
            .unwrap();
        assert_eq!(
            check_wal_header(dir.path(), 2, config.epoch_rotate_len)
                .unwrap()
                .version,
            Version::V3
        );

        let mut v3_batches = Vec::new();
        WalIterator::new_with_encryption(
            dir.path(),
            2,
            config.epoch_rotate_len,
            Some(wal_encryption.clone()),
        )
        .unwrap()
        .iterate_batch(|batch, _| v3_batches.push(batch))
        .unwrap();
        assert_eq!(v3_batches[0], encode_peer_batch_pieces(&[third]));
        assert_eq!(
            v3_batches[1],
            encode_peer_batch_pieces(std::slice::from_ref(&fourth))
        );

        let wal_data =
            std::fs::read(wal_file_name(dir.path(), 2, config.epoch_rotate_len)).unwrap();
        let mut offsets = Vec::new();
        WalIterator::new_from_reader_with_encryption(
            &wal_data[..],
            2,
            0,
            Some(wal_encryption.clone()),
        )
        .iterate_batch(|_, offset| offsets.push(offset))
        .unwrap();

        let second_batch_start = offsets[0] as usize;
        let mut ranged_batches = Vec::new();
        WalIterator::new_from_reader_with_encryption(
            &wal_data[second_batch_start..],
            2,
            offsets[0],
            Some(wal_encryption),
        )
        .iterate_batch(|batch, _| ranged_batches.push(batch))
        .unwrap();
        assert_eq!(
            ranged_batches,
            vec![encode_peer_batch_pieces(std::slice::from_ref(&fourth))]
        );
    }

    #[test]
    fn test_unencrypted_engine_keeps_v2_wal() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::new(512 * 1024);
        config.enable_encrypted_wal_compression = true;
        let wal_encryption = Arc::new(WalEncryption::new(
            MasterKey::new(&[]),
            Arc::new(EncryptionKeyManager::new()),
        ));
        let mut writer = WalWriter::new_with_encryption(
            dir.path(),
            &config,
            Arc::new(AtomicU32::new(0)),
            WriterType::CliMode,
            Some(wal_encryption),
        );

        writer.open_file(1, 0).unwrap();
        assert_eq!(
            check_wal_header(dir.path(), 1, config.epoch_rotate_len)
                .unwrap()
                .version,
            Version::V2
        );
    }

    #[test]
    fn test_encrypted_wal_compression_is_opt_in() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config::new(512 * 1024);
        let master_key = MasterKey::new(&[11; 32]);
        let key = master_key.generate_encryption_key();
        let wal_encryption = Arc::new(WalEncryption::new(
            master_key,
            Arc::new(EncryptionKeyManager::new()),
        ));
        wal_encryption.observe_batch(&[encrypted_batch(&key, 1, 2, 1)]);
        let mut writer = WalWriter::new_with_encryption(
            dir.path(),
            &config,
            Arc::new(AtomicU32::new(0)),
            WriterType::CliMode,
            Some(wal_encryption),
        );

        writer.open_file(1, 0).unwrap();
        assert_eq!(
            check_wal_header(dir.path(), 1, config.epoch_rotate_len)
                .unwrap()
                .version,
            Version::V2
        );
    }
}
