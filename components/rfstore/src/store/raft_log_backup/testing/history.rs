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

use std::ops::Range;

use kvproto::{metapb::Region, raft_cmdpb::RaftCmdRequest};
use protobuf::Message;
use raft_proto::eraftpb::Entry;
use txn_types::Lock;

use crate::store::{
    peer::ProposalContext,
    rlog::{CustomBuilder, CustomRaftLogType, get_custom_log},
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

/// A contiguous Region history. Log indexes advance independently of MVCC
/// timestamps. Region identity, epoch and initial term come from the scenario.
pub struct History {
    region: u64,
    epoch: u64,
    next_index: u64,
    term: u64,
    entries: Vec<Entry>,
}

impl History {
    /// Starts a history at the supplied Region epoch and Raft position.
    pub fn new(region: &Region, first_index: u64, term: u64) -> Self {
        Self {
            region: region.id,
            epoch: region.get_region_epoch().version,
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

    /// Appends a reference to transaction chunks already stored by the caller.
    pub fn txn_file(self, file: &kvenginepb::TxnFileRef) -> Self {
        let mut builder = CustomBuilder::new();
        builder.set_txn_file(file);
        self.custom(builder)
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
