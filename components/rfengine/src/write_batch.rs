// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    ops::{Deref, DerefMut},
};

use bytes::{Buf, BufMut, Bytes};
use kvproto::raft_serverpb::RegionLocalState;
use raft_proto::eraftpb;

use crate::{PeerMeta, log_batch::RaftLogOp};

pub(crate) const PEER_BATCH_FLAG_PITR_DISABLED: u32 = 0x1;

/// `WriteBatch` contains multiple regions' `RegionBatch`.
#[derive(Default)]
pub struct WriteBatch {
    pub(crate) peers: HashMap<u64, PeerBatch>,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self {
            peers: Default::default(),
        }
    }

    pub(crate) fn get_peer_mut(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
    ) -> &mut PeerBatch {
        self.peers
            .entry(peer_id)
            .or_insert_with(|| PeerBatch::new(peer_id, region_id, keyspace_id))
    }

    pub(crate) fn get_peer(&self, peer_id: u64) -> Option<&PeerBatch> {
        self.peers.get(&peer_id)
    }

    pub fn append_raft_log(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        entry: &eraftpb::Entry,
    ) -> i64 /* delta_encoded_len */ {
        let op = RaftLogOp::new(entry);
        self.get_peer_mut(peer_id, region_id, keyspace_id)
            .append_raft_log(op)
    }

    pub fn truncate_raft_log(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        index: u64,
    ) -> i64 /* delta_encoded_len */ {
        self.get_peer_mut(peer_id, region_id, keyspace_id)
            .truncate(index)
    }

    pub fn set_state(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        key: &[u8],
        val: &[u8],
    ) {
        self.set_state_bytes(
            peer_id,
            region_id,
            keyspace_id,
            Bytes::copy_from_slice(key),
            Bytes::copy_from_slice(val),
        );
    }

    pub fn set_state_bytes(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        key: Bytes,
        val: Bytes,
    ) {
        let peer_batch = self.get_peer_mut(peer_id, region_id, keyspace_id);
        peer_batch.keyspace_id = keyspace_id;
        peer_batch.set_state_bytes(key, val);
    }

    pub fn set_pitr_disabled(
        &mut self,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        pitr_disabled: bool,
    ) {
        let peer_batch = self.get_peer_mut(peer_id, region_id, keyspace_id);
        peer_batch.keyspace_id = keyspace_id;
        peer_batch.pitr_disabled = pitr_disabled;
    }

    pub fn get_state(&self, peer_id: u64, key: &[u8]) -> Option<&[u8]> {
        self.get_peer(peer_id)?.get_state(key)
    }

    pub fn get_state_bytes(&self, peer_id: u64, key: &[u8]) -> Option<Bytes> {
        self.get_peer(peer_id)?.get_state_bytes(key)
    }

    pub fn get_latest_state(&self, peer_id: u64, key_prefix: &[u8]) -> Option<&[u8]> {
        self.get_peer(peer_id)?.get_latest_state(key_prefix)
    }

    pub fn get_latest_peer_state(&self, peer_id: u64) -> Option<RegionLocalState> {
        self.get_peer(peer_id)?.get_latest_peer_state()
    }

    pub fn get_truncated_idx(&self, peer_id: u64) -> Option<u64> {
        let peer_batch = self.peers.get(&peer_id)?;
        Some(peer_batch.truncated_idx)
    }

    pub fn clear_peer(&mut self, peer_id: u64) {
        self.peers.remove(&peer_id);
    }

    pub fn reset(&mut self) {
        self.peers.clear()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub(crate) fn merge_peer(&mut self, peer_batch: PeerBatch) {
        match self.peers.entry(peer_batch.peer_id) {
            Entry::Occupied(old_peer_batch) => {
                old_peer_batch.into_mut().merge(peer_batch);
            }
            Entry::Vacant(e) => {
                e.insert(peer_batch);
            }
        }
    }

    pub fn merge_write_batch(&mut self, other: WriteBatch) {
        for (_, peer_batch) in other.peers {
            self.merge_peer(peer_batch);
        }
    }

    pub fn iterate_peer_states(&self, peer_id: u64, mut f: impl FnMut(&[u8], &[u8])) {
        if let Some(peer_batch) = self.peers.get(&peer_id) {
            for (k, v) in &peer_batch.states {
                f(k.chunk(), v.chunk());
            }
        }
    }

    pub fn read_peer_logs(&self, peer_id: u64, mut f: impl FnMut(&VecDeque<RaftLogOp>)) {
        if let Some(peer_batch) = self.peers.get(&peer_id) {
            f(&peer_batch.raft_logs);
        }
    }

    pub fn get_region_peer_map(&self) -> HashMap<u64, u64> {
        self.peers.iter().map(|(k, v)| (v.region_id, *k)).collect()
    }

    pub fn estimated_size(&self) -> usize {
        self.peers.values().map(|b| b.encoded_len()).sum()
    }

    /// Convert `WriteBatch` into a vector of `PeerBatch` to make the iteration
    /// deterministic.
    pub(crate) fn into_vector(self) -> Vec<PeerBatch> {
        self.peers.into_values().collect()
    }
}

const PEER_BATCH_HEADER_LEN_V2: usize = 8 /* peer_id */
    + 8 /* region_id */
    + 8 /* truncated_idx */
    + 8 /* start_index */
    + 8 /* end_index */
    + 4 /* states_len */;

const PEER_BATCH_HEADER_LEN_V3: usize = 4 /* peer_batch_len */
    + 4 /* keyspace_id */
    + 8 /* peer_id */
    + 8 /* region_id */
    + 4 /* flags */
    + 8 /* truncated_idx */
    + 8 /* start_index */
    + 8 /* end_index */
    + 4 /* states_len */;

#[derive(Clone)]
/// `RegionBatch` is a batch of modifications in one region.
pub(crate) struct PeerBatch {
    pub(crate) peer_id: u64,
    pub(crate) meta: PeerMeta,
    pub(crate) raft_logs: VecDeque<RaftLogOp>,
    pub(crate) raft_logs_encoded_len: usize,
}

impl Deref for PeerBatch {
    type Target = PeerMeta;
    fn deref(&self) -> &Self::Target {
        &self.meta
    }
}

impl DerefMut for PeerBatch {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.meta
    }
}

impl PeerBatch {
    pub(crate) fn new(peer_id: u64, region_id: u64, keyspace_id: u32) -> Self {
        Self {
            peer_id,
            meta: PeerMeta::new(region_id, keyspace_id),
            raft_logs: Default::default(),
            raft_logs_encoded_len: 0,
        }
    }

    pub(crate) fn truncate(&mut self, idx: u64) -> i64 /* delta_encoded_len */ {
        if idx < self.truncated_idx {
            return 0;
        }
        let origin_encoded_len = self.raft_logs_encoded_len as i64;

        while let Some(true) = self.raft_logs.front().map(|l| l.index <= idx) {
            if let Some(old) = self.raft_logs.pop_front() {
                self.raft_logs_encoded_len -= old.encoded_len();
            }
        }
        self.truncated_idx = idx;

        self.raft_logs_encoded_len as i64 - origin_encoded_len
    }

    pub fn append_raft_log(&mut self, op: RaftLogOp) -> i64 /* delta_encoded_len */ {
        let origin_encoded_len = self.raft_logs_encoded_len as i64;

        debug_assert!(
            self.meta.truncated_idx < op.index,
            "{} {}",
            self.meta.truncated_idx,
            op.index
        );
        while let Some(true) = self.raft_logs.back().map(|l| l.index + 1 != op.index) {
            if let Some(old) = self.raft_logs.pop_back() {
                self.raft_logs_encoded_len -= old.encoded_len();
            }
        }
        debug_assert!(
            self.raft_logs.is_empty()
                || self
                    .raft_logs
                    .back()
                    .map(|l| l.index + 1 == op.index)
                    .unwrap()
        );
        self.raft_logs_encoded_len += op.encoded_len();
        self.raft_logs.push_back(op);

        self.raft_logs_encoded_len as i64 - origin_encoded_len
    }

    pub fn merge(&mut self, other: PeerBatch) {
        debug_assert_eq!(self.peer_id, other.peer_id);
        self.meta.merge(&other.meta, true);
        let truncated_idx = other.truncated_idx;
        for op in other.raft_logs {
            self.append_raft_log(op);
        }
        self.truncate(truncated_idx);
    }

    pub(crate) fn encoded_len(&self) -> usize {
        PEER_BATCH_HEADER_LEN_V3
            + self.states_encoded_len
            + self.raft_logs.len() * 4 /* log_end_offset */
            + self.raft_logs_encoded_len
    }

    pub(crate) fn encoded_len_v2(&self) -> usize {
        PEER_BATCH_HEADER_LEN_V2
            + self.states_encoded_len
            + self.raft_logs.len() * 4 /* log_end_offset */
            + self.raft_logs_encoded_len
    }

    pub(crate) fn encoded_len_with_version(&self, version: crate::writer::Version) -> usize {
        match version {
            crate::writer::Version::V2 => self.encoded_len_v2(),
            crate::writer::Version::V3 => self.encoded_len(),
        }
    }

    pub(crate) fn encode_to(&self, buf: &mut impl BufMut, version: crate::writer::Version) {
        let v3 = matches!(version, crate::writer::Version::V3);
        if v3 {
            buf.put_u32_le(self.encoded_len() as u32);
            buf.put_u32_le(self.keyspace_id);
        }
        buf.put_u64_le(self.peer_id);
        buf.put_u64_le(self.region_id);
        if v3 {
            let mut flags = 0;
            if self.pitr_disabled {
                flags |= PEER_BATCH_FLAG_PITR_DISABLED;
            }
            buf.put_u32_le(flags);
        }
        buf.put_u64_le(self.truncated_idx);
        let first = self.raft_logs.front().map_or(0, |x| x.index);
        let end = self.raft_logs.back().map_or(0, |x| x.index + 1);
        buf.put_u64_le(first);
        buf.put_u64_le(end);
        buf.put_u32_le(self.states.len() as u32);
        for (key, val) in &self.meta.states {
            buf.put_u16_le(key.len() as u16);
            buf.put_slice(key.chunk());
            buf.put_u32_le(val.len() as u32);
            buf.put_slice(val.chunk());
        }
        let mut end_off = 0;
        for op in &self.raft_logs {
            end_off += op.encoded_len() as u32;
            buf.put_u32_le(end_off);
        }
        for op in &self.raft_logs {
            op.encode_to(buf);
        }
    }

    pub(crate) fn decode(mut buf: &[u8], version: crate::writer::Version) -> Self {
        let mut batch = PeerBatch::new(0, 0, 0);
        if matches!(version, crate::writer::Version::V3) {
            if buf.len() < 4 {
                return Self::new(0, 0, 0);
            }
            let mut len_buf = buf;
            let batch_len = len_buf.get_u32_le() as usize;
            if batch_len < PEER_BATCH_HEADER_LEN_V3 || batch_len > buf.len() {
                return Self::new(0, 0, 0);
            }
            buf = &buf[4..batch_len];
            batch.keyspace_id = buf.get_u32_le();
        }
        batch.peer_id = buf.get_u64_le();
        batch.region_id = buf.get_u64_le();
        if matches!(version, crate::writer::Version::V3) {
            let flags = buf.get_u32_le();
            batch.pitr_disabled = flags & PEER_BATCH_FLAG_PITR_DISABLED != 0;
        }
        batch.truncated_idx = buf.get_u64_le();
        let first = buf.get_u64_le();
        let end = buf.get_u64_le();
        let states_len = buf.get_u32_le();
        for _ in 0..states_len {
            let key_len = buf.get_u16_le() as usize;
            let key = &buf[..key_len];
            buf = &buf[key_len..];
            let val_len = buf.get_u32_le() as usize;
            let val = &buf[..val_len];
            buf = &buf[val_len..];
            batch.set_state(key, val);
        }
        let num_logs = (end - first) as usize;
        let log_index_len = num_logs * 4;
        let mut log_index_buf = &buf[..log_index_len];
        buf = &buf[log_index_len..];
        let mut start_index = 0;
        for _ in 0..num_logs {
            let end_index = log_index_buf.get_u32_le() as usize;
            let log_op = RaftLogOp::decode(&buf[start_index..end_index]);
            start_index = end_index;
            batch.raft_logs_encoded_len += log_op.encoded_len();
            batch.raft_logs.push_back(log_op);
        }
        batch
    }
}

#[cfg(test)]
mod tests {
    use eraftpb::{Entry, EntryType};

    use super::*;

    fn new_raft_entry(tp: EntryType, term: u64, index: u64, data: &[u8], context: u8) -> Entry {
        let mut entry = Entry::new();
        entry.set_entry_type(tp);
        entry.set_term(term);
        entry.set_index(index);
        entry.set_data(data.to_vec().into());
        entry.set_context(vec![context].into());
        entry
    }

    #[test]
    fn test_region_batch() {
        let mut region_batch = PeerBatch::new(1, 2, 1);

        let mut logs = vec![];
        for i in 1..=10 {
            let log = RaftLogOp::new(&new_raft_entry(EntryType::EntryNormal, 1, i, b"data", 0));
            logs.push(log.clone());
            region_batch.append_raft_log(log);
        }
        assert_eq!(region_batch.raft_logs, logs);
        region_batch.set_state(b"k1", b"v1");
        region_batch.set_state(b"k2", b"v2");
        region_batch.set_state(b"k2", b"v222");
        region_batch.truncate(5);
        assert_eq!(region_batch.truncated_idx, 5);
        assert_eq!(region_batch.raft_logs, &logs[5..]);

        let mut buf = vec![];
        region_batch.encode_to(&mut buf, crate::writer::Version::V3);
        assert_eq!(buf.len(), region_batch.encoded_len());
        let decoded = PeerBatch::decode(&buf, crate::writer::Version::V3);
        assert_eq!(decoded.region_id, region_batch.region_id);
        assert_eq!(decoded.states, region_batch.states);
        assert_eq!(decoded.raft_logs, region_batch.raft_logs);

        // append conflicted log
        let log = RaftLogOp::new(&new_raft_entry(EntryType::EntryNormal, 1, 6, b"data", 0));
        region_batch.append_raft_log(log.clone());
        assert_eq!(region_batch.raft_logs.len(), 1);
        assert_eq!(region_batch.raft_logs[0], log);

        let mut region_batch = PeerBatch::new(1, 2, 1);
        for log in &logs[..5] {
            region_batch.append_raft_log(log.clone());
        }
        region_batch.set_state(b"k0", b"v0");
        region_batch.merge(decoded);
        assert_eq!(region_batch.raft_logs, logs[5..].to_vec());
        assert_eq!(region_batch.states.len(), 3);
        let mut buf = vec![];
        let encoded_len = region_batch.encoded_len();
        region_batch.encode_to(&mut buf, crate::writer::Version::V3);
        assert_eq!(buf.len(), encoded_len);
    }

    #[test]
    fn test_decode_v2_encoded_len() {
        let mut region_batch = PeerBatch::new(1, 2, 1);
        for i in 1..=3 {
            let log = RaftLogOp::new(&new_raft_entry(EntryType::EntryNormal, 1, i, b"v2", 0));
            region_batch.append_raft_log(log);
        }
        region_batch.set_state(b"k1", b"v1");

        let mut buf = vec![];
        buf.put_u64_le(region_batch.peer_id);
        buf.put_u64_le(region_batch.region_id);
        buf.put_u64_le(region_batch.truncated_idx);
        buf.put_u64_le(region_batch.raft_logs.front().map_or(0, |x| x.index));
        buf.put_u64_le(region_batch.raft_logs.back().map_or(0, |x| x.index + 1));
        buf.put_u32_le(region_batch.states.len() as u32);
        for (key, val) in &region_batch.states {
            buf.put_u16_le(key.len() as u16);
            buf.put_slice(key.chunk());
            buf.put_u32_le(val.len() as u32);
            buf.put_slice(val.chunk());
        }
        let mut end_off = 0;
        for op in &region_batch.raft_logs {
            end_off += op.encoded_len() as u32;
            buf.put_u32_le(end_off);
        }
        for op in &region_batch.raft_logs {
            op.encode_to(&mut buf);
        }

        let decoded = PeerBatch::decode(&buf, crate::writer::Version::V2);
        assert_eq!(decoded.encoded_len_v2(), buf.len());
        assert_eq!(decoded.peer_id, region_batch.peer_id);
        assert_eq!(decoded.region_id, region_batch.region_id);
        assert_eq!(decoded.states, region_batch.states);
        assert_eq!(decoded.raft_logs, region_batch.raft_logs);
    }

    #[test]
    fn test_decode_v3_invalid_len() {
        let decoded = PeerBatch::decode(&[0, 0, 0, 0], crate::writer::Version::V3);
        assert_eq!(decoded.peer_id, 0);
        assert_eq!(decoded.region_id, 0);

        let mut buf = vec![];
        buf.put_u32_le(4096);
        buf.extend_from_slice(&[1, 2, 3, 4]);
        let decoded = PeerBatch::decode(&buf, crate::writer::Version::V3);
        assert_eq!(decoded.peer_id, 0);
        assert_eq!(decoded.region_id, 0);
    }

    #[test]
    fn test_encode_v3_keyspace_before_peer() {
        let region_batch =
            PeerBatch::new(0x1122_3344_5566_7788, 0x8877_6655_4433_2211, 0x1020_3040);
        let mut buf = vec![];
        region_batch.encode_to(&mut buf, crate::writer::Version::V3);

        let mut encoded = &buf[..];
        assert_eq!(encoded.get_u32_le() as usize, buf.len());
        assert_eq!(encoded.get_u32_le(), region_batch.keyspace_id);
        assert_eq!(encoded.get_u64_le(), region_batch.peer_id);
        assert_eq!(encoded.get_u64_le(), region_batch.region_id);
    }
}
