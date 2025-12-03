// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt,
    time::{Duration, SystemTime},
};

use crate::Vector;

/// Type alias for partition keys.
pub type PartitionKey = u64;
/// PARTITION_KEY_LEN is the size of a PartitionKey when encoded.
pub const PARTITION_KEY_LEN: usize = std::mem::size_of::<PartitionKey>();

/// Invalid partition key constant.
pub const INVALID_KEY: PartitionKey = 0;

/// PartitionState enumerates the possible states in the state machine that
/// governs building and maintaining a K-means tree in the SPFresh index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum PartitionState {
    // Missing indicates that the partition does not exist, either because it was deleted or
    // because it never existed in the first place.
    Missing = 0,
    // Ready indicates that the partition can be searched, can have vectors added or removed, and
    // can be split or merged.
    Ready = 1,
    // Splitting indicates that empty sub-partitions are being created to receive vectors from a
    // split of this partition. Searches, inserts, and deletes are still allowed, but not merges.
    Splitting = 2,
    // Merging indicates that the partition is actively moving vectors into other partitions at
    // the same level. Searches are allowed, but not inserts, deletes, or splits. An in-progress
    // merge can be continued in this state.
    Merging = 3,
    // Updating indicates that the partition is a target of an ongoing split or merge operation.
    // Searches, inserts, and deletes are allowed, but not splits or merges.
    Updating = 4,
    // DrainingForSplitState indicates that the partition is actively moving vectors to target
    // split sub-partitions. Searches are allowed, but not inserts or merges. An in-progress split
    // can be continued in this state.
    DrainingForSplit = 5,

    // 6 is reserved

    // AddingLevel indicates that a root partition has been drained after a split and has had its
    // level increased by one. What remains is to add the target split sub-partitions to the
    // partition. Searches, inserts, and deletes are allowed, but merges. An in-progress split can
    // be continued in this state.
    AddingLevel = 7,

    // 8 is reserved

    // DeletingForSplit indicates that a non-root splitting partition is about to be removed from
    // its tree and deleted. Searches are allowed, but not inserts or merges. An in-progress split
    // can be continued in this state.
    DeletingForSplit = 9,
}

impl PartitionState {
    /// from_u32 returns the given value as a PartitionState. If the value is
    /// not recognized, it returns Missing.
    pub fn from_u32(i: u32) -> PartitionState {
        match i {
            0 => PartitionState::Missing,
            1 => PartitionState::Ready,
            2 => PartitionState::Splitting,
            3 => PartitionState::Merging,
            4 => PartitionState::Updating,
            5 => PartitionState::DrainingForSplit,
            7 => PartitionState::AddingLevel,
            9 => PartitionState::DeletingForSplit,
            _ => PartitionState::Missing,
        }
    }

    /// AllowAdd returns true if vectors can be added to the partition in this
    /// state.
    pub fn allow_add(&self) -> bool {
        matches!(
            self,
            PartitionState::Ready
                | PartitionState::Splitting
                | PartitionState::Updating
                | PartitionState::AddingLevel
        )
    }

    /// CanSkipRemove returns true if there's no need to remove vectors from the
    /// partition because the partition is being drained or is about to be
    /// deleted.
    pub fn can_skip_remove(&self) -> bool {
        !self.allow_add()
    }

    /// AllowRemove returns true if vectors can be removed from the partition in
    /// this state.
    pub fn allow_remove(&self) -> bool {
        *self != PartitionState::Missing
    }

    /// AllowMerge returns true if vectors in the partition can be merged into
    /// sibling partitions.
    pub fn allow_merge(&self) -> bool {
        matches!(self, PartitionState::Ready | PartitionState::Merging)
    }
}

impl fmt::Display for PartitionState {
    /// String returns the state formatted as a string.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            PartitionState::Missing => "Missing",
            PartitionState::Ready => "Ready",
            PartitionState::Splitting => "Splitting",
            PartitionState::Merging => "Merging",
            PartitionState::Updating => "Updating",
            PartitionState::DrainingForSplit => "DrainingForSplit",
            PartitionState::DeletingForSplit => "DeletingForSplitState",
            PartitionState::AddingLevel => "AddingLevel",
        };
        write!(f, "{}", s)
    }
}

/// PartitionStateDetails records information about the current state of a
/// partition. It is embedded within PartitionMetadata.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionStateDetails {
    /// State is the current state of the partition state machine. See the above
    /// state machine diagram for details.
    pub state: PartitionState,
    /// Target1 is set differently depending on the state:
    /// - Splitting, DrainingForSplit, DeletingForSplit, AddingLevel: key of a
    ///   new partition which will contain a subset of the vectors in the
    ///   splitting partition.
    /// - DrainingForMerge (non-root): key of an existing partition at the same
    ///   level where vectors can be inserted if no better partition has been
    ///   found; this guarantees that inserts always find a target partition
    ///   that allows inserts, even when racing with other operations.
    /// - DrainingForMerge (root): key of the last remaining child partition
    ///   that will be merged into the root partition.
    pub target1: PartitionKey,
    /// Target2 is set the same way as Target1 for these states:
    /// SplittingState, DrainingForSplitState, DeletingForSplitState,
    /// AddingLevelState.
    pub target2: PartitionKey,
    /// Source is set differently depending on the state:
    /// - UpdatingState: key of the partition that is currently moving vectors
    ///   into this partition as part of a split or merge. One of the source
    ///   partition's targets points to this partition.
    pub source: PartitionKey,
    /// Timestamp is the time of the last state transition for the partition.
    pub timestamp: SystemTime,
}

impl Default for PartitionStateDetails {
    fn default() -> Self {
        PartitionStateDetails {
            state: PartitionState::Missing,
            target1: INVALID_KEY,
            target2: INVALID_KEY,
            source: INVALID_KEY,
            timestamp: SystemTime::UNIX_EPOCH,
        }
    }
}

/// getHigherTimestamp takes an existing timestamp (can be zero) and returns a
/// time that's greater than the existing timestamp. It prefers to use the
/// current time, but if that is not greater, it simply adds one nanosecond to
/// the existing time.
fn get_higher_timestamp(existing: SystemTime) -> SystemTime {
    let now = SystemTime::now();
    if now > existing {
        return now;
    }
    existing + Duration::from_nanos(1)
}

impl PartitionStateDetails {
    /// MakeReady sets Ready partition state details.
    pub fn make_ready(&mut self) {
        *self = PartitionStateDetails {
            state: PartitionState::Ready,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }

    /// MakeSplitting sets Splitting partition state details, including the two
    /// target sub-partitions to which vectors are copied.
    pub fn make_splitting(&mut self, target1: PartitionKey, target2: PartitionKey) {
        *self = PartitionStateDetails {
            state: PartitionState::Splitting,
            target1,
            target2,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }

    /// MakeMerging sets Merging partition state details.
    pub fn make_merging(&mut self) {
        *self = PartitionStateDetails {
            state: PartitionState::Merging,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }

    /// MakeDrainingForSplit sets DrainingForSplit partition state details,
    /// including the two target sub-partitions to which vectors are copied.
    pub fn make_draining_for_split(&mut self, target1: PartitionKey, target2: PartitionKey) {
        *self = PartitionStateDetails {
            state: PartitionState::DrainingForSplit,
            target1,
            target2,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }

    /// MakeUpdating sets Updating partition state details, including the source
    /// partition from which vectors are being copied.
    pub fn make_updating(&mut self, source: PartitionKey) {
        *self = PartitionStateDetails {
            state: PartitionState::Updating,
            source,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }

    /// MakeAddingLevel sets AddingLevel partition state details, including the
    /// target partitions which will become the new children of the root
    /// partition.
    pub fn make_adding_level(&mut self, target1: PartitionKey, target2: PartitionKey) {
        *self = PartitionStateDetails {
            state: PartitionState::AddingLevel,
            target1,
            target2,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }

    /// MakeDeletingForSplit sets DeletingForSplit partition state details.
    pub fn make_deleting_for_split(&mut self, target1: PartitionKey, target2: PartitionKey) {
        *self = PartitionStateDetails {
            state: PartitionState::DeletingForSplit,
            target1,
            target2,
            timestamp: get_higher_timestamp(self.timestamp),
            ..Default::default()
        };
    }
}

/// DefaultStalledOpTimeout specifies how long a split/merge operation can
/// remain in the same state before another worker may attempt to assist.
pub const DEFAULT_STALLED_OP_TIMEOUT: Duration = Duration::from_millis(100);

impl PartitionStateDetails {
    /// MaybeSplitStalled returns true if this partition has been in a splitting
    /// state for longer than the timeout, possibly indicating the fixup is
    /// stalled.
    pub fn maybe_split_stalled(&self, stalled_op_timeout: Duration) -> bool {
        match self.state {
            PartitionState::Splitting
            | PartitionState::DrainingForSplit
            | PartitionState::DeletingForSplit
            | PartitionState::AddingLevel => {
                SystemTime::now()
                    .duration_since(self.timestamp)
                    .unwrap_or_default()
                    > stalled_op_timeout
            }
            _ => false,
        }
    }

    /// MaybeMergeStalled returns true if this partition has been in a merging
    /// state for longer than the timeout, possibly indicating the fixup is
    /// stalled.
    pub fn maybe_merge_stalled(&self, stalled_op_timeout: Duration) -> bool {
        match self.state {
            PartitionState::Merging => {
                SystemTime::now()
                    .duration_since(self.timestamp)
                    .unwrap_or_default()
                    > stalled_op_timeout
            }
            _ => false,
        }
    }
}

impl fmt::Display for PartitionStateDetails {
    /// String returns the partition state details formatted as a string in this
    /// format:
    ///
    /// Ready
    /// Splitting:2,3
    /// Updating:4
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.state == PartitionState::Ready {
            // Short-circuit the common case.
            return write!(f, "Ready");
        }

        write!(f, "{}", self.state)?;
        if self.target1 != INVALID_KEY {
            write!(f, ":{}", self.target1)?;
            if self.target2 != INVALID_KEY {
                write!(f, ",{}", self.target2)?;
            }
        } else if self.source != INVALID_KEY {
            write!(f, ":{}", self.source)?;
        }
        Ok(())
    }
}

/// Level specifies a level in the K-means tree. Levels are numbered from leaf
/// to root, in ascending order, with the leaf level always equal to one.
pub type Level = u32;

/// InvalidLevel is the default (invalid) value for a K-means tree level.
pub const INVALID_LEVEL: Level = 0;
/// LeafLevel is the well-known identifier for the K-means leaf level.
pub const LEAF_LEVEL: Level = 1;
/// SecondLevel is the well-known identifier for the level above the leaf level.
pub const SECOND_LEVEL: Level = 2;
/// LEVEL_LEN is the size of a Level when encoded.
pub const LEVEL_LEN: usize = std::mem::size_of::<Level>();

/// PartitionMetadata contains metadata about the partition that is stored
/// alongside the data.
#[derive(Debug, Clone)]
pub struct PartitionMetadata {
    /// Level is the level of the partition in the K-means tree.
    pub level: Level,
    /// Centroid is the centroid for vectors in the partition. It is calculated
    /// once when the partition is created and never changes, even if additional
    /// vectors are added later.
    pub centroid: Vector,
    /// StateDetails records details about the partition's current state, used
    /// to track progress during splits and merges.
    pub state_details: PartitionStateDetails,
}

impl PartitionMetadata {
    /// MakeReadyPartitionMetadata returns metadata for the given level and
    /// centroid, in the Ready state.
    pub fn new_ready(level: Level, centroid: Vector) -> Self {
        let mut metadata = PartitionMetadata {
            level,
            centroid,
            state_details: PartitionStateDetails::default(),
        };
        metadata.state_details.make_ready();
        metadata
    }

    /// metadataEquals returns true if the two metadata structs are the same.
    pub fn equal(&self, other: &PartitionMetadata) -> bool {
        if self.level != other.level || self.state_details != other.state_details {
            return false;
        }

        let self_slice = self.centroid.as_ref().data();
        let other_slice = other.centroid.as_ref().data();
        if self_slice.len() == other_slice.len() && self_slice.as_ptr() == other_slice.as_ptr() {
            // Fast path for identical centroid buffers.
            return true;
        }

        self_slice == other_slice
    }

    /// HasSameTimestamp returns true if this metadata's timestamp is the same
    /// as the other's timestamp.
    pub fn has_same_timestamp(&self, other: &PartitionMetadata) -> bool {
        self.state_details.timestamp == other.state_details.timestamp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metadata_equals() {
        let mut meta1 = PartitionMetadata::new_ready(0, Vector::copy_from_f32(&[4.0, 5.0, 6.0]));
        let mut meta2 = PartitionMetadata::new_ready(0, Vector::copy_from_f32(&[4.0, 5.0, 6.0]));
        meta1.state_details.timestamp = SystemTime::UNIX_EPOCH;
        meta2.state_details.timestamp = SystemTime::UNIX_EPOCH;
        assert!(meta1.equal(&meta2));

        meta1.level = 2;
        assert!(!meta1.equal(&meta2));

        meta2.level = 2;
        assert!(meta1.equal(&meta2));

        meta2.state_details.state = PartitionState::Splitting;
        assert!(!meta1.equal(&meta2));

        meta1.state_details.state = PartitionState::Splitting;
        assert!(meta1.equal(&meta2));

        let centroid = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        meta1.centroid = centroid.clone();
        assert!(!meta1.equal(&meta2));

        meta2.centroid = centroid.clone();
        assert!(meta1.equal(&meta2));

        meta2.centroid = Vector::copy_from_f32(&[4.0, 5.0, 6.0]);
        assert!(!meta1.equal(&meta2));

        meta2.centroid = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        assert!(meta1.equal(&meta2));
    }

    #[test]
    fn test_state_details_transitions_update_fields_and_timestamp() {
        let mut details = PartitionStateDetails::default();
        details.timestamp = SystemTime::now() + Duration::from_secs(1);

        let mut prev_ts = details.timestamp;
        details.make_ready();
        assert_eq!(details.state, PartitionState::Ready);
        assert_eq!(details.target1, INVALID_KEY);
        assert_eq!(details.target2, INVALID_KEY);
        assert_eq!(details.source, INVALID_KEY);
        assert!(details.timestamp > prev_ts);

        prev_ts = details.timestamp;
        details.make_splitting(10, 20);
        assert_eq!(details.state, PartitionState::Splitting);
        assert_eq!(details.target1, 10);
        assert_eq!(details.target2, 20);
        assert_eq!(details.source, INVALID_KEY);
        assert!(details.timestamp > prev_ts);

        prev_ts = details.timestamp;
        details.make_draining_for_split(30, 40);
        assert_eq!(details.state, PartitionState::DrainingForSplit);
        assert_eq!(details.target1, 30);
        assert_eq!(details.target2, 40);
        assert_eq!(details.source, INVALID_KEY);
        assert!(details.timestamp > prev_ts);

        prev_ts = details.timestamp;
        details.make_deleting_for_split(50, 60);
        assert_eq!(details.state, PartitionState::DeletingForSplit);
        assert_eq!(details.target1, 50);
        assert_eq!(details.target2, 60);
        assert_eq!(details.source, INVALID_KEY);
        assert!(details.timestamp > prev_ts);

        prev_ts = details.timestamp;
        details.make_adding_level(70, 80);
        assert_eq!(details.state, PartitionState::AddingLevel);
        assert_eq!(details.target1, 70);
        assert_eq!(details.target2, 80);
        assert_eq!(details.source, INVALID_KEY);
        assert!(details.timestamp > prev_ts);

        prev_ts = details.timestamp;
        details.make_updating(90);
        assert_eq!(details.state, PartitionState::Updating);
        assert_eq!(details.target1, INVALID_KEY);
        assert_eq!(details.target2, INVALID_KEY);
        assert_eq!(details.source, 90);
        assert!(details.timestamp > prev_ts);

        prev_ts = details.timestamp;
        details.make_merging();
        assert_eq!(details.state, PartitionState::Merging);
        assert_eq!(details.target1, INVALID_KEY);
        assert_eq!(details.target2, INVALID_KEY);
        assert_eq!(details.source, INVALID_KEY);
        assert!(details.timestamp > prev_ts);
    }

    #[test]
    fn test_metadata_has_same_timestamp() {
        let mut meta1 = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[1.0]));
        let mut meta2 = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[1.0]));

        let ts = SystemTime::now();
        meta1.state_details.timestamp = ts;
        meta2.state_details.timestamp = ts;
        assert!(meta1.has_same_timestamp(&meta2));

        meta2.state_details.timestamp = ts + Duration::from_nanos(1);
        assert!(!meta1.has_same_timestamp(&meta2));
    }

    #[test]
    fn test_state_details_stalled_detection() {
        let mut details = PartitionStateDetails::default();

        details.state = PartitionState::Splitting;
        details.timestamp = SystemTime::now() - Duration::from_secs(1);
        assert!(details.maybe_split_stalled(Duration::from_millis(1)));
        assert!(!details.maybe_merge_stalled(Duration::from_millis(1)));

        details.state = PartitionState::Merging;
        details.timestamp = SystemTime::now() - Duration::from_secs(1);
        assert!(details.maybe_merge_stalled(Duration::from_millis(1)));
        assert!(!details.maybe_split_stalled(Duration::from_millis(1)));

        details.state = PartitionState::Ready;
        details.timestamp = SystemTime::now() - Duration::from_secs(1);
        assert!(!details.maybe_split_stalled(Duration::from_millis(1)));
        assert!(!details.maybe_merge_stalled(Duration::from_millis(1)));
    }

    #[test]
    fn test_partition_state_flags() {
        assert!(PartitionState::Ready.allow_add());
        assert!(PartitionState::Splitting.allow_add());
        assert!(PartitionState::Updating.allow_add());
        assert!(PartitionState::AddingLevel.allow_add());

        assert!(!PartitionState::Missing.allow_add());
        assert!(!PartitionState::Merging.allow_add());
        assert!(!PartitionState::DrainingForSplit.allow_add());
        assert!(!PartitionState::DeletingForSplit.allow_add());

        assert!(!PartitionState::Missing.allow_remove());
        assert!(PartitionState::Ready.allow_remove());
        assert!(PartitionState::DeletingForSplit.allow_remove());

        assert!(PartitionState::Ready.allow_merge());
        assert!(PartitionState::Merging.allow_merge());
        assert!(!PartitionState::Splitting.allow_merge());
    }

    #[test]
    fn test_partition_state_from_u32_unknown_maps_to_missing() {
        assert_eq!(PartitionState::from_u32(6), PartitionState::Missing);
        assert_eq!(PartitionState::from_u32(42), PartitionState::Missing);
    }

    #[test]
    fn test_state_details_display() {
        let mut details = PartitionStateDetails::default();
        details.make_ready();
        assert_eq!(details.to_string(), "Ready");

        details.make_splitting(2, 3);
        assert_eq!(details.to_string(), "Splitting:2,3");

        details.make_updating(4);
        assert_eq!(details.to_string(), "Updating:4");
    }
}
