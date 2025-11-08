// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use kvenginepb::{FtsL0Info, FtsL1Info};

use super::packed_file::PackedFile;

/// The in-memory representation of a single FTS L0 file.
/// It is a light wrapper over PackedFile with some additional L0 metadata which
/// is not recorded in the file.
#[derive(Clone, Debug)]
pub struct L0File(PackedFile<FtsL0Info>);

impl L0File {
    /// Create a new L0 file wrapper from a PackedFile
    pub fn new(packed_file: PackedFile<FtsL0Info>) -> Self {
        Self(packed_file)
    }
}

impl std::ops::Deref for L0File {
    type Target = PackedFile<FtsL0Info>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// The in-memory representation of a single FTS L1 packed file.
#[derive(Clone, Debug)]
pub struct L1File(PackedFile<FtsL1Info>);

impl L1File {
    pub fn new(packed_file: PackedFile<FtsL1Info>) -> Self {
        Self(packed_file)
    }
}

impl std::ops::Deref for L1File {
    type Target = PackedFile<FtsL1Info>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Management structure for FTS files across all levels
#[derive(Clone, Default)]
pub struct FtsLevels {
    tracked_indexes: HashMap<i64 /* table_id */, HashSet<i64 /* index_id */>>,

    /// Incremental processing boundary: all L0 data <= this version has been
    /// processed. This enables clean separation between historical and
    /// incremental processing. This is a watermark and never moves backwards.
    pub l0_snap_version: u64,

    l0: Vec<L0File>, // Order by snap_version ascending
    l1: Vec<L1File>, // Order by smallest_lp_key ascending
}

impl std::fmt::Debug for FtsLevels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FtsLevels")
            .field("tracked_indexes", &self.tracked_indexes)
            .field("l0_snap_version", &self.l0_snap_version)
            .field(
                "l0_file_ids",
                &self.l0.iter().map(|file| file.id()).collect::<Vec<u64>>(),
            )
            .field(
                "l1_file_ids",
                &self.l1.iter().map(|file| file.id()).collect::<Vec<u64>>(),
            )
            .finish()
    }
}

impl FtsLevels {
    /// Use this function to modify the L0 files.
    /// After modification, snap_version will be updated accordingly
    /// (advance only).
    pub fn mut_l0(&mut self, f: impl FnOnce(&mut Vec<L0File>)) {
        f(&mut self.l0);
        self.l0.sort_by(|a, b| {
            a.info()
                .get_snap_version()
                .cmp(&b.info().get_snap_version())
        });

        // We only advance l0_snap_version and never move it backwards, because
        // l0_snap_version is a watermark for incremental indexing - what has
        // already been indexed should not be indexed again.
        // When new L0 files are added, l0_snap_version will be advanced.
        // When L0 files are removed, l0_snap_version remains unchanged.
        if let Some(new_version) = self.l0.last().map(|file| file.info().get_snap_version()) {
            if new_version > self.l0_snap_version {
                self.l0_snap_version = new_version;
            }
        }
    }

    /// Use this function to modify the L1 files.
    pub fn mut_l1(&mut self, f: impl FnOnce(&mut Vec<L1File>)) {
        f(&mut self.l1);
        self.l1.sort_by(|a, b| {
            a.info()
                .get_smallest_lp_key()
                .cmp(b.info().get_smallest_lp_key())
        });
        // Check that L1 files do not overlap after modification
        for i in 1..self.l1.len() {
            let prev = &self.l1[i - 1];
            let curr = &self.l1[i];
            if prev.info().get_largest_lp_key() >= curr.info().get_smallest_lp_key() {
                panic!(
                    "Overlapping L1 files after modification: id={} [{}, {}] overlap id={} [{}, {}]",
                    prev.id(),
                    hexhex::hex(prev.info().get_smallest_lp_key()),
                    hexhex::hex(prev.info().get_largest_lp_key()),
                    curr.id(),
                    hexhex::hex(curr.info().get_smallest_lp_key()),
                    hexhex::hex(curr.info().get_largest_lp_key()),
                );
            }
        }
    }

    pub fn l0(&self) -> &[L0File] {
        &self.l0
    }

    pub fn l1(&self) -> &[L1File] {
        &self.l1
    }

    /// Check if a specific index is tracked.
    pub fn has_tracked_index(&self, table_id: i64, index_id: i64) -> bool {
        self.tracked_indexes
            .get(&table_id)
            .map_or(false, |indexes| indexes.contains(&index_id))
    }

    /// Add a new FTS index for tracking.
    pub fn track_index(&mut self, table_id: i64, index_id: i64) {
        self.tracked_indexes
            .entry(table_id)
            .or_default()
            .insert(index_id);
    }

    /// Iterator over tracked indexes.
    pub fn iter_tracked_indexes(&self) -> impl Iterator<Item = (&i64, &HashSet<i64>)> {
        self.tracked_indexes.iter()
    }

    /// Check if incremental indexing is needed.
    pub fn needs_delta_indexing(&self, max_columnar_l0_version: u64) -> bool {
        !self.tracked_indexes.is_empty() && max_columnar_l0_version > self.l0_snap_version
    }

    /// Returns all tracked FTS file IDs grouped by level.
    /// The first entry contains L0 IDs, the second contains L1 IDs.
    pub fn get_all_file_ids(&self) -> [Vec<u64>; 2] {
        [
            self.l0.iter().map(|file| file.id()).collect(),
            self.l1.iter().map(|file| file.id()).collect(),
        ]
    }

    /// Retain only FTS indexes for tables that are still active.
    /// This cleans up index tracking for dropped tables and removes FTS files
    /// that no longer have active data.
    pub fn retain_for_tables(&mut self, active_table_ids: &[i64]) {
        let active_set: HashSet<i64> = active_table_ids.iter().copied().collect();

        // Clean up tracked indexes
        self.tracked_indexes
            .retain(|table_id, _| active_set.contains(table_id));

        // Clean up L0 files that belong to dropped tables
        self.l0.retain(|l0_file| {
            active_table_ids
                .iter()
                .any(|&table_id| l0_file.has_table(table_id))
        });

        // Clean up L1 files that belong to dropped tables
        self.l1.retain(|file| {
            active_table_ids
                .iter()
                .any(|&table_id| file.has_table(table_id))
        });
    }
}
