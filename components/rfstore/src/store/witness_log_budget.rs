// Copyright 2026 PingCAP, Inc.

//! Payload accounting for the complete uncommitted suffix, including inherited
//! terms. The cache retains index/term/length only, never Entry payloads.

use std::collections::VecDeque;

use kvproto::{metapb::RegionEpoch, raft_cmdpb::RaftCmdRequest};
use raft::eraftpb::{ConfChange, ConfChangeType, ConfChangeV2, Entry, EntryType};

use super::witness_pressure::{MAX_UNCOMMITTED_BUSINESS_BYTES, MAX_UNCOMMITTED_BUSINESS_ENTRIES};

pub const REQUIRED_KEY: &[u8] = b"\x0fwitness-log-budget";

#[derive(Clone, Debug, PartialEq)]
pub struct TailIdentity {
    pub term: u64,
    pub epoch: RegionEpoch,
    pub committed: u64,
    pub last_index: u64,
    pub last_term: u64,
}

struct EntryBytes {
    index: u64,
    bytes: u64,
}

struct CachedTail {
    identity: TailIdentity,
    entries: VecDeque<EntryBytes>,
    bytes: u64,
}

#[derive(Default)]
pub struct WitnessLogBudget {
    cached: Option<CachedTail>,
    pending: Option<TailIdentity>,
}

impl WitnessLogBudget {
    /// Unknown, incomplete and oversized scans deny new business. Existing
    /// control entries can still commit the suffix and make the next scan fit.
    pub fn observe(
        &mut self,
        current: TailIdentity,
        fetch: impl FnOnce(u64, u64, u64) -> raft::Result<Vec<Entry>>,
    ) -> Option<u64> {
        if current.committed > current.last_index {
            self.clear();
            return None;
        }
        if current.committed == current.last_index {
            if let Some(cache) = self.cached.as_mut() {
                cache.identity = current;
                cache.entries.clear();
                cache.bytes = 0;
            } else {
                self.cached = Some(CachedTail {
                    identity: current,
                    entries: VecDeque::new(),
                    bytes: 0,
                });
            }
            self.pending = None;
            return Some(0);
        }
        if let Some(cache) = self.cached.as_mut().filter(|cache| {
            same_tip(&cache.identity, &current) && current.committed >= cache.identity.committed
        }) {
            trim_committed(cache, current.committed);
            return Some(cache.bytes);
        }
        self.cached = None;
        // A completion is consumed while PeerStorage's temporary fetched cache
        // is installed. A changed term/epoch/tip never reuses its old identity.
        let scan = self
            .pending
            .as_ref()
            .filter(|pending| same_tip(pending, &current) && current.committed >= pending.committed)
            .cloned()
            .unwrap_or_else(|| current.clone());
        let count = scan.last_index.checked_sub(scan.committed)?;
        if count > MAX_UNCOMMITTED_BUSINESS_ENTRIES {
            self.pending = None;
            return None;
        }
        self.pending = Some(scan.clone());
        let limit =
            MAX_UNCOMMITTED_BUSINESS_BYTES.checked_add(128 * MAX_UNCOMMITTED_BUSINESS_ENTRIES)?;
        let entries = fetch(
            scan.committed.checked_add(1)?,
            scan.last_index.checked_add(1)?,
            limit,
        )
        .ok()?;
        if entries.len() as u64 != count
            || entries
                .first()
                .is_none_or(|entry| entry.index != scan.committed + 1)
            || entries
                .last()
                .is_none_or(|entry| entry.index != scan.last_index || entry.term != scan.last_term)
            || entries
                .windows(2)
                .any(|pair| pair[0].index.checked_add(1) != Some(pair[1].index))
        {
            self.pending = None;
            return None;
        }
        let mut bytes = 0u64;
        let mut lengths = VecDeque::with_capacity(entries.len());
        for entry in entries {
            bytes = bytes.checked_add(entry.data.len() as u64)?;
            if bytes > MAX_UNCOMMITTED_BUSINESS_BYTES {
                self.pending = None;
                return None;
            }
            lengths.push_back(EntryBytes {
                index: entry.index,
                bytes: entry.data.len() as u64,
            });
        }
        let mut cache = CachedTail {
            identity: scan,
            entries: lengths,
            bytes,
        };
        trim_committed(&mut cache, current.committed);
        let bytes = cache.bytes;
        self.cached = Some(cache);
        self.pending = None;
        Some(bytes)
    }

    /// The common proposer records the actual encoded/encrypted bytes only
    /// after raft-rs accepts its entry. Unexpected mutations force a rescan.
    pub fn proposed(&mut self, term: u64, epoch: &RegionEpoch, index: u64, bytes: u64) {
        let Some(cache) = self.cached.as_mut() else {
            return;
        };
        if cache.identity.term != term
            || &cache.identity.epoch != epoch
            || cache.identity.last_index.checked_add(1) != Some(index)
            || cache.entries.len() as u64 >= MAX_UNCOMMITTED_BUSINESS_ENTRIES
        {
            self.clear();
            return;
        }
        let Some(total) = cache.bytes.checked_add(bytes) else {
            self.clear();
            return;
        };
        cache.bytes = total;
        cache.entries.push_back(EntryBytes { index, bytes });
        cache.identity.last_index = index;
        cache.identity.last_term = term;
    }

    pub fn has_pending_read(&self) -> bool {
        self.pending.is_some()
    }

    fn clear(&mut self) {
        self.cached = None;
        self.pending = None;
    }
}

fn same_tip(left: &TailIdentity, right: &TailIdentity) -> bool {
    left.term == right.term
        && left.epoch == right.epoch
        && left.last_index == right.last_index
        && left.last_term == right.last_term
}

fn trim_committed(cache: &mut CachedTail, committed: u64) {
    while cache
        .entries
        .front()
        .is_some_and(|entry| entry.index <= committed)
    {
        cache.bytes -= cache.entries.pop_front().unwrap().bytes;
    }
    cache.identity.committed = committed;
}

pub fn request_adds_witness(request: &RaftCmdRequest) -> bool {
    let admin = request.get_admin_request();
    if admin.has_change_peer() {
        let change = admin.get_change_peer();
        change.get_change_type() != ConfChangeType::RemoveNode && change.get_peer().get_is_witness()
    } else {
        admin
            .get_change_peer_v2()
            .get_changes()
            .iter()
            .any(|change| {
                change.get_change_type() != ConfChangeType::RemoveNode
                    && change.get_peer().get_is_witness()
            })
    }
}

/// ConfChange context is plaintext metadata, even with CMEK enabled. Normal
/// transaction entries are never decrypted or inspected by this classifier.
pub fn entry_adds_witness(entry: &Entry) -> bool {
    let context = match entry.get_entry_type() {
        EntryType::EntryConfChange => protobuf::parse_from_bytes::<ConfChange>(entry.get_data())
            .ok()
            .map(|mut change| change.take_context()),
        EntryType::EntryConfChangeV2 => {
            protobuf::parse_from_bytes::<ConfChangeV2>(entry.get_data())
                .ok()
                .map(|mut change| change.take_context())
        }
        _ => None,
    };
    context
        .and_then(|context| protobuf::parse_from_bytes::<RaftCmdRequest>(&context).ok())
        .is_some_and(|request| request_adds_witness(&request))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(term: u64, committed: u64, last: u64) -> TailIdentity {
        TailIdentity {
            term,
            epoch: RegionEpoch::default(),
            committed,
            last_index: last,
            last_term: term - 1,
        }
    }

    fn entry(index: u64, term: u64, bytes: usize) -> Entry {
        let mut entry = Entry::default();
        entry.set_index(index);
        entry.set_term(term);
        entry.set_data(vec![0; bytes].into());
        entry
    }

    #[test]
    fn test_inherited_payloads_cannot_borrow_another_term_budget() {
        let mut budget = WitnessLogBudget::default();
        // Many metadata records share one immutable payload; the test models
        // >256MiB of retained data without allocating that amount of memory.
        let payload = entry(6, 2, 1024 * 1024);
        let entries: Vec<_> = (6..263)
            .map(|index| {
                let mut entry = payload.clone();
                entry.set_index(index);
                entry.set_term(if index < 134 { 2 } else { 3 });
                entry
            })
            .collect();
        let identity = view(4, 5, 262);
        assert!(
            budget
                .observe(identity.clone(), |_, _, _| Ok(entries.clone()))
                .is_none()
        );
        let mut next_term = identity;
        next_term.term = 5;
        assert!(
            budget
                .observe(next_term.clone(), |_, _, _| Ok(entries.clone()))
                .is_none()
        );
        // Actual commit progress, not a term change or reset byte counter,
        // removes the old prefix from the outstanding promise.
        next_term.committed = 134;
        assert_eq!(
            budget.observe(next_term, |low, _, _| Ok(entries
                .iter()
                .filter(|entry| entry.index >= low)
                .cloned()
                .collect())),
            Some(128 * 1024 * 1024)
        );
    }

    #[test]
    fn test_cached_tail_trims_commit_and_rechecks_overwrites_and_epoch() {
        let mut budget = WitnessLogBudget::default();
        let identity = view(4, 5, 7);
        assert_eq!(
            budget.observe(identity.clone(), |_, _, _| Ok(vec![
                entry(6, 2, 10),
                entry(7, 3, 20)
            ])),
            Some(30)
        );
        let mut advanced = identity.clone();
        advanced.committed = 6;
        assert_eq!(
            budget.observe(advanced.clone(), |_, _, _| panic!(
                "cached lengths should suffice"
            )),
            Some(20)
        );
        budget.proposed(4, &advanced.epoch, 8, 40);
        advanced.last_index = 8;
        advanced.last_term = 4;
        assert_eq!(
            budget.observe(advanced.clone(), |_, _, _| panic!(
                "accepted proposal is accounted"
            )),
            Some(60)
        );
        advanced.term = 5;
        advanced.last_term = 5;
        assert_eq!(
            budget.observe(advanced.clone(), |_, _, _| Ok(vec![
                entry(7, 5, 7),
                entry(8, 5, 8)
            ])),
            Some(15)
        );
        advanced.epoch.set_version(2);
        assert_eq!(
            budget.observe(advanced, |_, _, _| Err(raft::Error::Store(
                raft::StorageError::LogTemporarilyUnavailable
            ))),
            None
        );
        assert!(budget.has_pending_read());
    }

    #[test]
    fn test_partial_or_stale_async_payload_never_funds_the_tail() {
        let mut budget = WitnessLogBudget::default();
        let identity = view(4, 5, 7);
        assert_eq!(
            budget.observe(identity.clone(), |_, _, _| Err(raft::Error::Store(
                raft::StorageError::LogTemporarilyUnavailable
            ))),
            None
        );
        assert_eq!(
            budget.observe(identity.clone(), |_, _, _| Ok(vec![entry(6, 2, 10)])),
            None
        );
        assert_eq!(
            budget.observe(identity.clone(), |_, _, _| Ok(vec![
                entry(6, 2, 10),
                entry(7, 2, 20)
            ])),
            None
        );
        assert_eq!(
            budget.observe(identity, |_, _, _| Ok(vec![
                entry(6, 2, 10),
                entry(7, 3, 20)
            ])),
            Some(30)
        );
        assert!(!budget.has_pending_read());
    }
}
