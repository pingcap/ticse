// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use kvenginepb::FtsL0File;

use super::packed_file::PackedFile;

/// The in-memory representation of a single FTS L0 file.
/// It is a light wrapper over PackedFile with some additional L0 metadata which
/// is not recorded in the file.
#[derive(Clone, Debug)]
pub struct L0Segment(PackedFile<FtsL0File>);

impl L0Segment {
    /// Create a new L0Segment from a PackedFile
    pub fn new(packed_file: PackedFile<FtsL0File>) -> Self {
        Self(packed_file)
    }
}

impl std::ops::Deref for L0Segment {
    type Target = PackedFile<FtsL0File>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Management structure for FTS files across all levels
#[derive(Clone, Default)]
pub struct FtsLevels {
    tracked_indexes: HashMap<i64 /* table_id */, HashSet<i64 /* index_id */>>,

    /// Incremental processing boundary: all L0 data <= this version has been
    /// processed This enables clean separation between historical and
    /// incremental processing
    pub l0_snap_version: u64,

    /// FTS L0 files - directly stored as a Vec since we only have L0 for now
    /// In the future, different levels will have different types
    l0: Vec<L0Segment>,
}

impl FtsLevels {
    /// Use this function to modify the L0 segments.
    /// After modification, snap_version will be updated accordingly.
    pub fn mut_l0(&mut self, f: impl FnOnce(&mut Vec<L0Segment>)) {
        f(&mut self.l0);
        self.l0.sort_by(|a, b| {
            a.info()
                .get_snap_version()
                .cmp(&b.info().get_snap_version())
        });
        self.l0_snap_version = self
            .l0
            .last()
            .map_or(0, |seg| seg.info().get_snap_version());
    }

    /// Check if a specific index is tracked.
    pub fn has_tracked_index(&self, table_id: i64, index_id: i64) -> bool {
        self.tracked_indexes
            .get(&table_id)
            .map_or(false, |indexes| indexes.contains(&index_id))
    }

    /// Add a new FTS index for tracking.
    pub fn add_tracked_index(&mut self, table_id: i64, index_id: i64) {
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

    /// Get all FTS L0 file IDs.
    pub fn get_all_l0_file_ids(&self) -> Vec<u64> {
        self.l0.iter().map(|l0_segment| l0_segment.id()).collect()
    }

    /// Retain only FTS indexes for tables that are still active
    /// This cleans up index tracking for dropped tables and removes L0 files
    /// from dropped tables
    pub fn retain_for_tables(&mut self, active_table_ids: &[i64]) {
        let active_set: HashSet<i64> = active_table_ids.iter().copied().collect();

        // Clean up tracked indexes
        self.tracked_indexes
            .retain(|table_id, _| active_set.contains(table_id));

        // Clean up L0 files that belong to dropped tables
        self.l0.retain(|l0_segment| {
            // Check if this L0 file contains data for any active tables
            active_table_ids
                .iter()
                .any(|&table_id| l0_segment.has_table(table_id))
        });
    }
}
