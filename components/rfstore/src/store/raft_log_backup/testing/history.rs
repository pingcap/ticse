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

//! Committed command histories shared by archive producers and replay tests.

use std::{ops::Range, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::{
    EncryptionKey, EncryptionKeyManager, KeyspaceEncryptionConfig,
    current_data_key_from_encryption_meta_bytes,
};
use kvengine::{
    ENCRYPTION_META_KEY, GLOBAL_SHARD_END_KEY, UserMeta,
    dfs::{Dfs, FileType, Options},
    table::{InnerKey, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunkBuilder},
    test_engine::new_test_lock,
};
use kvenginepb::TxnFileRef;
use kvproto::{metapb::Region, raft_cmdpb::RaftCmdRequest};
use protobuf::Message;
use raft_proto::eraftpb::Entry;
use txn_types::Lock;

use crate::store::{
    peer::ProposalContext,
    rlog::{CustomBuilder, CustomRaftLogType, get_custom_log},
    worker::build_encryption_meta,
};

/// Encodes a command at an explicit Raft position and Region epoch.
/// Preprocessed commands carry the same context bit as proposals from a live
/// Peer.
fn custom_entry(index: u64, term: u64, epoch: u64, mut builder: CustomBuilder) -> Entry {
    let mut request = RaftCmdRequest::default();
    request.mut_header().mut_region_epoch().version = epoch;
    request.set_custom_request(builder.build());
    let custom = get_custom_log(&request).unwrap();
    let mut entry = Entry {
        index,
        term,
        data: request.write_to_bytes().unwrap().into(),
        ..Default::default()
    };
    if custom.get_type() == CustomRaftLogType::EngineMeta || custom.is_txn_file_ref() {
        entry.context = ProposalContext::PRE_PROCESS.to_vec().into();
    }
    entry
}

/// A contiguous Region history whose generated files are written to DFS.
/// Log indexes advance independently of MVCC timestamps.
pub struct History {
    dfs: Arc<dyn Dfs>,
    region: u64,
    epoch: u64,
    keyspace_id: u32,
    data_key: Option<EncryptionKey>,
    next_index: u64,
    term: u64,
    entries: Vec<Entry>,
}

impl History {
    /// Starts a history at the supplied Region epoch and Raft position.
    pub fn new(dfs: Arc<dyn Dfs>, region: &Region, first_index: u64, term: u64) -> Self {
        Self {
            dfs,
            region: region.id,
            epoch: region.get_region_epoch().version,
            keyspace_id: ApiV2::get_u32_keyspace_id_by_key(region.get_start_key())
                .unwrap_or_default(),
            data_key: None,
            next_index: first_index,
            term,
            entries: Vec::new(),
        }
    }

    fn append(mut self, entry: Entry) -> Self {
        self.entries.push(entry);
        self.next_index += 1;
        self
    }

    fn custom(self, builder: CustomBuilder) -> Self {
        let entry = custom_entry(self.next_index, self.term, self.epoch, builder);
        self.append(entry)
    }

    fn write_file(&self, kind: FileType, id: u64, data: Vec<u8>) {
        self.dfs
            .get_runtime()
            .block_on(
                self.dfs
                    .create(id, data.into(), Options::default().with_type(kind)),
            )
            .unwrap();
    }

    /// Writes a test CMEK dictionary and appends its property update.
    /// Subsequent transaction chunks use the dictionary's data key.
    pub fn enable_cmek(mut self, file_id: u64) -> Self {
        let runtime = self.dfs.get_runtime();
        let config = KeyspaceEncryptionConfig {
            enabled: true,
            cmek_id: Some("replay-test".into()),
            vendor: Some("test".into()),
            ..Default::default()
        };
        let meta = runtime
            .block_on(build_encryption_meta(
                self.keyspace_id,
                file_id,
                &config,
                runtime,
            ))
            .unwrap()
            .write_to_bytes()
            .unwrap();
        self.data_key = Some(
            current_data_key_from_encryption_meta_bytes(
                Arc::new(EncryptionKeyManager::new()),
                &meta,
                Some(self.keyspace_id),
            )
            .unwrap(),
        );
        self.write_file(FileType::EncryptionDict, file_id, meta.clone());
        let mut change = kvengine::new_change_set(self.region, self.epoch);
        change.set_property_key(ENCRYPTION_META_KEY.to_owned());
        change.set_property_value(meta);
        self.change_set(&change)
    }

    /// Appends a one-phase write with explicit start and commit timestamps
    /// (`timestamps.start` and `timestamps.end`). An empty value encodes
    /// deletion.
    pub fn put(self, key: &[u8], value: &[u8], timestamps: Range<u64>) -> Self {
        let mut builder = CustomBuilder::new();
        builder.set_type(CustomRaftLogType::OnePc);
        builder.append_one_pc(key, value, false, false, timestamps.start, timestamps.end);
        self.custom(builder)
    }

    /// Appends a prewrite containing the supplied lock.
    pub fn lock(self, lock: &Lock) -> Self {
        let mut builder = CustomBuilder::new();
        builder.set_type(CustomRaftLogType::Prewrite);
        builder.append_lock(&lock.primary, &lock.to_bytes());
        self.custom(builder)
    }

    /// Appends a commit for an earlier prewrite.
    pub fn commit(self, key: &[u8], commit_ts: u64) -> Self {
        let mut builder = CustomBuilder::new();
        builder.set_type(CustomRaftLogType::Commit);
        builder.append_commit(key, commit_ts);
        self.custom(builder)
    }

    /// Appends a literal transaction file reference for tests of Raft metadata.
    pub fn txn_file(self, file: &TxnFileRef) -> Self {
        let mut builder = CustomBuilder::new();
        builder.set_txn_file(file);
        self.custom(builder)
    }

    /// Writes one transaction chunk to DFS, then appends its prewrite and
    /// commit. `timestamps.start` is the start timestamp and
    /// `timestamps.end` is the commit timestamp.
    pub fn txn_file_put(
        self,
        chunk_id: u64,
        key: &[u8],
        value: &[u8],
        timestamps: Range<u64>,
    ) -> Self {
        let mut builder =
            TxnChunkBuilder::new(chunk_id, 64, self.data_key.clone(), TXN_FILE_FORMAT_V2);
        builder
            .add_entry(
                InnerKey::from_outer_key(key),
                OP_PUT,
                PessimisticAction::SkipCheck,
                value,
            )
            .unwrap();
        let mut chunk = Vec::new();
        builder.finish(&mut chunk).unwrap();
        self.write_file(FileType::TxnChunk, chunk_id, chunk);

        let mut lock = new_test_lock(key, timestamps.start, &[]);
        lock.short_value = None;
        lock.is_txn_file = true;
        let prewrite = TxnFileRef {
            shard_ver: self.epoch,
            start_ts: timestamps.start,
            chunk_ids: vec![chunk_id],
            lock_val_prefix: lock.to_bytes(),
            inner_upper_bound: GLOBAL_SHARD_END_KEY.to_vec(),
            ..Default::default()
        };
        let history = self.txn_file(&prewrite);
        let commit = TxnFileRef {
            version: timestamps.end,
            user_meta: UserMeta::new(timestamps.start, timestamps.end)
                .to_array()
                .to_vec(),
            lock_val_prefix: Vec::new(),
            ..prewrite
        };
        history.txn_file(&commit)
    }

    /// Appends a preprocessed engine metadata change.
    pub fn change_set(self, change: &kvenginepb::ChangeSet) -> Self {
        let mut builder = CustomBuilder::new();
        builder.set_change_set(change);
        self.custom(builder)
    }

    /// Appends the given number of empty Raft entries.
    pub fn empty(mut self, count: u64) -> Self {
        for _ in 0..count {
            let entry = Entry {
                index: self.next_index,
                term: self.term,
                ..Default::default()
            };
            self = self.append(entry);
        }
        self
    }

    /// Returns the Region identity and its ordered entries for archive or WAL
    /// publication.
    pub fn into_entries(self) -> (u64, Vec<Entry>) {
        (self.region, self.entries)
    }
}
