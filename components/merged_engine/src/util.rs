// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use rfengine::TRUNCATE_ALL_INDEX;
use rfstore::store::{AffectMemtable, PeerTag, RAFT_INIT_LOG_INDEX};

#[derive(Clone, Copy, Debug)]
pub(crate) struct RegionPersistProgress {
    /// Some(log_idx): There is no memtable writes since `log_idx`.
    none_memtable_since_idx: Option<u64>,

    /// The log index of latest data persistence (e.g. memtable flush).
    ///
    /// u64:MAX (TRUNCATE_ALL_INDEX) means all logs are truncated.
    persisted_idx: u64,
}

impl Default for RegionPersistProgress {
    fn default() -> Self {
        Self {
            none_memtable_since_idx: None,
            persisted_idx: RAFT_INIT_LOG_INDEX,
        }
    }
}

impl RegionPersistProgress {
    pub(crate) fn reset(&mut self, persisted_idx: u64) {
        self.none_memtable_since_idx = None;
        self.persisted_idx = persisted_idx;
    }

    // Note: `log_idx` may not be continuous, but the skipped indexes (e.g. conf
    // change) must have no memtable writes.
    pub(crate) fn update(
        &mut self,
        tag: PeerTag,
        log_idx: u64,
        affect_memtable: AffectMemtable,
        base_version: Option<u64>,
    ) {
        let affect_memtable = affect_memtable.try_convert_to_persist_for_index(tag, base_version);
        match affect_memtable {
            AffectMemtable::None => {
                self.none_memtable_since_idx.get_or_insert(log_idx);
                self.persisted_idx = self.data_persisted_log_index(log_idx);
            }
            AffectMemtable::Write => {
                self.none_memtable_since_idx = None;
            }
            AffectMemtable::PersistForIndex { data_seq } => {
                self.none_memtable_since_idx.get_or_insert(log_idx);
                self.persisted_idx = self.persisted_idx.max(data_seq);
                self.persisted_idx = self.data_persisted_log_index(log_idx);
            }
            AffectMemtable::PersistForVersion(_) => unreachable!(),
        }
    }

    /// `synced_idx` must be the current synced log index (e.g.
    /// `RegionProgress.synced_index`).
    ///
    /// Return TRUNCATE_ALL_INDEX if all logs are truncated.
    pub(crate) fn data_persisted_log_index(&self, synced_idx: u64) -> u64 {
        if self.persisted_idx == TRUNCATE_ALL_INDEX {
            return TRUNCATE_ALL_INDEX;
        }

        if self
            .none_memtable_since_idx
            .is_some_and(|since_idx| since_idx <= self.persisted_idx + 1)
        {
            synced_idx
        } else {
            self.persisted_idx
        }
    }

    pub(crate) fn truncate_all(&mut self) {
        self.persisted_idx = TRUNCATE_ALL_INDEX;
    }
}

#[cfg(test)]
mod tests {
    use rfstore::store::PeerTag;

    use super::*;

    #[test]
    fn test_region_persist_progress() {
        let mut progress = RegionPersistProgress::default();
        let base_version = Some(100);
        let cases = vec![
            (10, AffectMemtable::None, RAFT_INIT_LOG_INDEX),
            (11, AffectMemtable::None, RAFT_INIT_LOG_INDEX),
            (12, AffectMemtable::Write, RAFT_INIT_LOG_INDEX),
            (13, AffectMemtable::PersistForIndex { data_seq: 12 }, 13),
            (14, AffectMemtable::None, 14),
            (15, AffectMemtable::None, 15),
            (20, AffectMemtable::Write, 15),
            (21, AffectMemtable::None, 15),
            (22, AffectMemtable::Write, 15),
            (23, AffectMemtable::Write, 15), // version: 123
            (24, AffectMemtable::None, 15),
            (25, AffectMemtable::PersistForIndex { data_seq: 20 }, 20),
            (26, AffectMemtable::PersistForVersion(123.into()), 26),
            (30, AffectMemtable::None, 30),
        ];

        let tag = PeerTag::default();
        for (log_idx, affect, expected) in cases {
            progress.update(tag, log_idx, affect, base_version);
            assert_eq!(
                progress.data_persisted_log_index(log_idx),
                expected,
                "log_idx: {}, progress: {:?}",
                log_idx,
                progress
            );
        }
    }
}
