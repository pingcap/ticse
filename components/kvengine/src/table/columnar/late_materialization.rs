// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Snapshot-local row identity and MVCC visibility for late materialization.
//!
//! This module intentionally has no production read-path caller yet. It owns
//! the storage contracts used by later late-materialization stages while the
//! existing eager reader remains the only query path.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BinaryHeap, HashSet},
    convert::TryFrom,
    mem::size_of,
    sync::Arc,
    time::Instant,
};

use cloud_encryption::EncryptionKey;

use super::{
    Block, ColumnarDeferredSourceReader, ColumnarFile, ColumnarReader, ColumnarTableReader,
    HANDLE_COL_ID, VERSION_COL_ID,
    filter::{FilterOpResult, FilterOperator},
};
use crate::{
    WRITE_CF,
    table::{self, memtable::CfTable, schema_file::Schema, sstable::L0Table},
};

const VISIBILITY_BATCH_ROWS: usize = 1024;
const CURSOR_HANDLE_BUFFER_ESTIMATE: u64 = 4096;

/// A snapshot-local physical source identifier.
///
/// IDs are dense catalog positions. They are meaningful only with the
/// [`SourceCatalog`] that assigned them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SourceId(u32);

impl SourceId {
    pub(crate) fn new(value: u32) -> Self {
        Self(value)
    }

    pub(crate) fn get(self) -> u32 {
        self.0
    }
}

/// The physical storage format of a catalog source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SourceKind {
    ColumnarFile,
    MemTable,
    UnconvertedL0,
}

/// Immutable identity used to make catalog ordering reproducible.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PhysicalSourceIdentity {
    ColumnarFile {
        level: u32,
        file_id: u64,
    },
    MemTable {
        snapshot_position: u32,
        snap_version: u64,
    },
    UnconvertedL0 {
        file_id: u64,
        snap_version: u64,
    },
}

#[derive(Clone)]
pub(crate) enum SourceBacking {
    ColumnarFile(ColumnarFile),
    MemTable(CfTable),
    UnconvertedL0(L0Table),
}

/// One immutable physical source captured by a [`SourceCatalog`].
#[derive(Clone)]
pub(crate) struct SourceDescriptor {
    id: SourceId,
    kind: SourceKind,
    stable_priority: u32,
    physical_table_id: i64,
    estimated_physical_rows: u64,
    identity: PhysicalSourceIdentity,
    backing: SourceBacking,
}

impl SourceDescriptor {
    pub(crate) fn columnar(
        level: u32,
        file: ColumnarFile,
        physical_table_id: i64,
    ) -> table::Result<Self> {
        let estimated_physical_rows =
            file.try_get_table(physical_table_id)?.handle_column.rows() as u64;
        Ok(Self {
            id: SourceId::new(0),
            kind: SourceKind::ColumnarFile,
            stable_priority: 0,
            physical_table_id,
            estimated_physical_rows,
            identity: PhysicalSourceIdentity::ColumnarFile {
                level,
                file_id: file.id(),
            },
            backing: SourceBacking::ColumnarFile(file),
        })
    }

    pub(crate) fn mem_table(
        snapshot_position: u32,
        table: CfTable,
        physical_table_id: i64,
    ) -> Self {
        let estimated_physical_rows = table.get_cf(WRITE_CF).skip_list_entries() as u64;
        let snap_version = table.get_snap_version().into_inner();
        Self {
            id: SourceId::new(0),
            kind: SourceKind::MemTable,
            stable_priority: 0,
            physical_table_id,
            estimated_physical_rows,
            identity: PhysicalSourceIdentity::MemTable {
                snapshot_position,
                snap_version,
            },
            backing: SourceBacking::MemTable(table),
        }
    }

    pub(crate) fn unconverted_l0(file: L0Table, physical_table_id: i64) -> Self {
        let file_id = file.id();
        let snap_version = file.snap_version().into_inner();
        let estimated_physical_rows = file.entries_write_cf() + file.old_entries_write_cf();
        Self {
            id: SourceId::new(0),
            kind: SourceKind::UnconvertedL0,
            stable_priority: 0,
            physical_table_id,
            estimated_physical_rows,
            identity: PhysicalSourceIdentity::UnconvertedL0 {
                file_id,
                snap_version,
            },
            backing: SourceBacking::UnconvertedL0(file),
        }
    }

    pub(crate) fn id(&self) -> SourceId {
        self.id
    }

    pub(crate) fn kind(&self) -> SourceKind {
        self.kind
    }

    pub(crate) fn stable_priority(&self) -> u32 {
        self.stable_priority
    }

    pub(crate) fn physical_table_id(&self) -> i64 {
        self.physical_table_id
    }

    pub(crate) fn estimated_physical_rows(&self) -> u64 {
        self.estimated_physical_rows
    }

    pub(crate) fn identity(&self) -> &PhysicalSourceIdentity {
        &self.identity
    }

    fn columnar_file(&self) -> Option<&ColumnarFile> {
        match &self.backing {
            SourceBacking::ColumnarFile(file) => Some(file),
            SourceBacking::MemTable(_) | SourceBacking::UnconvertedL0(_) => None,
        }
    }

    fn set_catalog_position(&mut self, position: usize) {
        let position = u32::try_from(position).expect("too many late-materialization sources");
        self.id = SourceId::new(position);
        self.stable_priority = position;
    }
}

/// Identity of the immutable storage snapshot captured by `SnapAccess`.
///
/// It is query-local and deliberately not serialized. Including the shard
/// data update counter distinguishes snapshots created from different
/// `ShardData` generations even when their Region epoch is unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotIdentity {
    pub(crate) engine_id: u64,
    pub(crate) shard_id: u64,
    pub(crate) shard_version: u64,
    pub(crate) meta_sequence: u64,
    pub(crate) write_sequence: u64,
    pub(crate) data_update_counter: u64,
}

/// Deterministic physical-source catalog for one snapshot and table scope.
///
/// Source IDs and priorities are assigned from the supplied storage
/// precedence order. The constructor never uses addresses or task order.
#[derive(Clone)]
pub(crate) struct SourceCatalog {
    snapshot_identity: SnapshotIdentity,
    physical_table_id: i64,
    sources: Vec<SourceDescriptor>,
}

impl SourceCatalog {
    pub(crate) fn new(
        snapshot_identity: SnapshotIdentity,
        physical_table_id: i64,
        mut sources: Vec<SourceDescriptor>,
    ) -> Self {
        for (position, source) in sources.iter_mut().enumerate() {
            source.set_catalog_position(position);
            debug_assert_eq!(source.physical_table_id, physical_table_id);
        }
        Self {
            snapshot_identity,
            physical_table_id,
            sources,
        }
    }

    pub(crate) fn snapshot_identity(&self) -> SnapshotIdentity {
        self.snapshot_identity
    }

    pub(crate) fn physical_table_id(&self) -> i64 {
        self.physical_table_id
    }

    pub(crate) fn sources(&self) -> &[SourceDescriptor] {
        &self.sources
    }

    pub(crate) fn source(&self, source_id: SourceId) -> Option<&SourceDescriptor> {
        self.sources.get(source_id.get() as usize)
    }

    pub(crate) fn contains_row_sources(&self) -> bool {
        self.sources
            .iter()
            .any(|source| source.kind != SourceKind::ColumnarFile)
    }

    pub(crate) fn estimated_memory_bytes(&self) -> u64 {
        let descriptor_bytes =
            (self.sources.capacity() as u64).saturating_mul(size_of::<SourceDescriptor>() as u64);
        descriptor_bytes.saturating_add(size_of::<Self>() as u64)
    }
}

/// A physical MVCC record within one snapshot source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct RowLocator {
    source_id: SourceId,
    source_row_ordinal: u64,
}

impl RowLocator {
    pub(crate) fn new(source_id: SourceId, source_row_ordinal: u64) -> Self {
        Self {
            source_id,
            source_row_ordinal,
        }
    }

    pub(crate) fn source_id(self) -> SourceId {
        self.source_id
    }

    pub(crate) fn source_row_ordinal(self) -> u64 {
        self.source_row_ordinal
    }
}

/// Dense membership mask for a contiguous ordinal span of one source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SourceMask {
    source_id: SourceId,
    base_ordinal: u64,
    row_count: u64,
    words: Vec<u64>,
    selected_rows: u64,
}

impl SourceMask {
    pub(crate) fn new(
        source_id: SourceId,
        base_ordinal: u64,
        row_count: u64,
    ) -> Result<Self, LateMaterializationUnavailable> {
        let word_count = row_count.checked_add(63).map(|bits| bits / 64).ok_or(
            LateMaterializationUnavailable::RowSetEstimateExceeded {
                estimated: u64::MAX,
                limit: u64::MAX,
            },
        )?;
        let word_count = usize::try_from(word_count).map_err(|_| {
            LateMaterializationUnavailable::RowSetEstimateExceeded {
                estimated: u64::MAX,
                limit: u64::MAX,
            }
        })?;
        Ok(Self {
            source_id,
            base_ordinal,
            row_count,
            words: vec![0; word_count],
            selected_rows: 0,
        })
    }

    pub(crate) fn source_id(&self) -> SourceId {
        self.source_id
    }

    pub(crate) fn base_ordinal(&self) -> u64 {
        self.base_ordinal
    }

    pub(crate) fn row_count(&self) -> u64 {
        self.row_count
    }

    pub(crate) fn selected_count(&self) -> u64 {
        self.selected_rows
    }

    pub(crate) fn memory_bytes(&self) -> u64 {
        (self.words.capacity() as u64)
            .saturating_mul(size_of::<u64>() as u64)
            .saturating_add(size_of::<Self>() as u64)
    }

    pub(crate) fn contains_ordinal(&self, ordinal: u64) -> bool {
        ordinal >= self.base_ordinal && ordinal < self.base_ordinal.saturating_add(self.row_count)
    }

    pub(crate) fn get(&self, ordinal: u64) -> Option<bool> {
        let relative = ordinal.checked_sub(self.base_ordinal)?;
        if relative >= self.row_count {
            return None;
        }
        let word = self.words[(relative / 64) as usize];
        Some(word & (1_u64 << (relative % 64)) != 0)
    }

    pub(crate) fn set(&mut self, ordinal: u64) -> bool {
        let Some(relative) = ordinal.checked_sub(self.base_ordinal) else {
            return false;
        };
        if relative >= self.row_count {
            return false;
        }
        let word = &mut self.words[(relative / 64) as usize];
        let bit = 1_u64 << (relative % 64);
        if *word & bit == 0 {
            *word |= bit;
            self.selected_rows += 1;
        }
        true
    }

    pub(crate) fn clear(&mut self, ordinal: u64) -> bool {
        let Some(relative) = ordinal.checked_sub(self.base_ordinal) else {
            return false;
        };
        if relative >= self.row_count {
            return false;
        }
        let word = &mut self.words[(relative / 64) as usize];
        let bit = 1_u64 << (relative % 64);
        if *word & bit != 0 {
            *word &= !bit;
            self.selected_rows -= 1;
        }
        true
    }

    pub(crate) fn selected_ordinals(&self) -> impl Iterator<Item = u64> + '_ {
        (0..self.row_count).filter_map(move |relative| {
            self.get(self.base_ordinal + relative)
                .filter(|selected| *selected)
                .map(|_| self.base_ordinal + relative)
        })
    }
}

/// Half-open handle range owned by one scan unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ScanRange {
    Int { start: i64, end: Option<i64> },
    Common { start: Vec<u8>, end: Vec<u8> },
}

impl ScanRange {
    pub(crate) fn int(start: i64, end: Option<i64>) -> Self {
        Self::Int { start, end }
    }

    pub(crate) fn common(start: Vec<u8>, end: Vec<u8>) -> Self {
        Self::Common { start, end }
    }

    fn start_handle_bytes(&self) -> Vec<u8> {
        match self {
            ScanRange::Int { start, .. } => start.to_le_bytes().to_vec(),
            ScanRange::Common { start, .. } => start.clone(),
        }
    }

    fn end_handle_bytes(&self) -> Option<Vec<u8>> {
        match self {
            ScanRange::Int { end, .. } => end.map(|end| end.to_le_bytes().to_vec()),
            ScanRange::Common { end, .. } => Some(end.clone()),
        }
    }

    fn contains_handle(&self, handle: &VisibilityHandle) -> bool {
        match (self, handle) {
            (ScanRange::Int { start, end }, VisibilityHandle::Int(handle)) => {
                handle >= start && end.is_none_or(|end| *handle < end)
            }
            (ScanRange::Common { start, end }, VisibilityHandle::Common(handle)) => {
                handle >= start && handle < end
            }
            _ => false,
        }
    }

    fn matches_schema(&self, schema: &Schema) -> bool {
        matches!(
            (self, schema.is_common_handle()),
            (ScanRange::Int { .. }, false) | (ScanRange::Common { .. }, true)
        )
    }
}

/// Snapshot- and scan-unit-scoped set of retained physical rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RowSet {
    snapshot_identity: SnapshotIdentity,
    physical_table_id: i64,
    scan_range: ScanRange,
    masks: Vec<SourceMask>,
    selected_rows: u64,
}

impl RowSet {
    fn new(
        snapshot_identity: SnapshotIdentity,
        physical_table_id: i64,
        scan_range: ScanRange,
        masks: Vec<SourceMask>,
    ) -> Self {
        Self {
            snapshot_identity,
            physical_table_id,
            scan_range,
            masks,
            selected_rows: 0,
        }
    }

    pub(crate) fn snapshot_identity(&self) -> SnapshotIdentity {
        self.snapshot_identity
    }

    pub(crate) fn scan_range(&self) -> &ScanRange {
        &self.scan_range
    }

    pub(crate) fn masks(&self) -> &[SourceMask] {
        &self.masks
    }

    pub(crate) fn selected_count(&self) -> u64 {
        self.selected_rows
    }

    pub(crate) fn estimate_memory(&self) -> u64 {
        self.masks
            .iter()
            .fold(size_of::<Self>() as u64, |total, mask| {
                total.saturating_add(mask.memory_bytes())
            })
    }

    pub(crate) fn get(&self, locator: RowLocator) -> Option<bool> {
        self.masks
            .get(locator.source_id.get() as usize)
            .filter(|mask| mask.source_id == locator.source_id)
            .and_then(|mask| mask.get(locator.source_row_ordinal))
    }

    pub(crate) fn set(&mut self, locator: RowLocator) -> bool {
        let Some(mask) = self.masks.get_mut(locator.source_id.get() as usize) else {
            return false;
        };
        if mask.source_id != locator.source_id {
            return false;
        }
        let was_selected = mask.get(locator.source_row_ordinal) == Some(true);
        if !mask.set(locator.source_row_ordinal) {
            return false;
        }
        if !was_selected {
            self.selected_rows += 1;
        }
        true
    }

    pub(crate) fn clear(&mut self, locator: RowLocator) -> bool {
        let Some(mask) = self.masks.get_mut(locator.source_id.get() as usize) else {
            return false;
        };
        if mask.source_id != locator.source_id {
            return false;
        }
        let was_selected = mask.get(locator.source_row_ordinal) == Some(true);
        if !mask.clear(locator.source_row_ordinal) {
            return false;
        }
        if was_selected {
            self.selected_rows -= 1;
        }
        true
    }

    pub(crate) fn selected_rows(
        &self,
        source_id: SourceId,
    ) -> Option<impl Iterator<Item = RowLocator> + '_> {
        let mask = self
            .masks
            .get(source_id.get() as usize)
            .filter(|mask| mask.source_id == source_id)?;
        Some(
            mask.selected_ordinals()
                .map(move |ordinal| RowLocator::new(source_id, ordinal)),
        )
    }

    /// Intersects visible rows with pack-level predicate candidates.
    ///
    /// This must be called only after global MVCC winner selection. A
    /// `FilterOpResult::None` can remove a whole pack; `Some` and `Unknown`
    /// remain candidates for the Stage 3 exact predicate.
    pub(crate) fn apply_post_mvcc_rough_check(
        &mut self,
        catalog: &SourceCatalog,
        filter_op: &FilterOperator,
    ) -> table::Result<RoughCheckStats> {
        self.validate_catalog(catalog)?;
        let mut stats = RoughCheckStats::default();
        for source in catalog.sources() {
            let file = source.columnar_file().ok_or_else(|| {
                table::Error::Other("rough-check cannot inspect a non-columnar source".to_owned())
            })?;
            let table_meta = file.try_get_table(source.physical_table_id)?;
            let results = filter_op.rough_check(&table_meta);
            let mask = &mut self.masks[source.id.get() as usize];
            for (pack_index, result) in results.into_iter().enumerate() {
                let (pack_start, pack_end) = table_meta.pack_row_range(pack_index);
                let selected = mask
                    .selected_ordinals()
                    .filter(|ordinal| *ordinal >= pack_start as u64 && *ordinal < pack_end as u64)
                    .collect::<Vec<_>>();
                if selected.is_empty() {
                    continue;
                }
                stats.input_packs += 1;
                match result {
                    FilterOpResult::None => {
                        stats.rejected_packs += 1;
                        stats.rejected_rows += selected.len() as u64;
                        for ordinal in selected {
                            let cleared = mask.clear(ordinal);
                            debug_assert!(cleared);
                            self.selected_rows -= 1;
                        }
                    }
                    FilterOpResult::Some | FilterOpResult::Unknown => {
                        stats.accepted_packs += 1;
                    }
                }
            }
        }
        Ok(stats)
    }

    /// Builds source- and pack-ordered physical runs.
    ///
    /// Each touched pack contributes one bounded run whose mask represents
    /// sparse survivors without turning them into row-at-a-time seeks.
    pub(crate) fn build_gather_plan(&self, catalog: &SourceCatalog) -> table::Result<GatherPlan> {
        self.validate_catalog(catalog)?;
        let mut runs = Vec::new();
        for mask in &self.masks {
            let source = catalog.source(mask.source_id).ok_or_else(|| {
                table::Error::Other("GatherPlan source is absent from SourceCatalog".to_owned())
            })?;
            let file = source.columnar_file().ok_or_else(|| {
                table::Error::Other(
                    "GatherPlan cannot materialize a non-columnar source".to_owned(),
                )
            })?;
            let table_meta = file.try_get_table(source.physical_table_id)?;
            let source_rows = table_meta.handle_column.rows() as u64;
            let mask_end = mask
                .base_ordinal
                .checked_add(mask.row_count)
                .ok_or_else(|| {
                    table::Error::Other("RowSet source ordinal span overflowed".to_owned())
                })?;
            if mask_end > source_rows {
                return Err(table::Error::Other(format!(
                    "RowSet ordinal span [{}, {}) exceeds source {} row count {}",
                    mask.base_ordinal,
                    mask_end,
                    mask.source_id.get(),
                    source_rows
                )));
            }

            let selected_ordinals = mask.selected_ordinals().collect::<Vec<_>>();
            let mut selected_index = 0;
            for pack_index in 0..table_meta.handle_column.pack_offsets.num_packs() {
                let (pack_start, pack_end) = table_meta.pack_row_range(pack_index);
                let first_ordinal = (pack_start as u64).max(mask.base_ordinal);
                let end_ordinal = (pack_end as u64).min(mask_end);
                if first_ordinal >= end_ordinal {
                    continue;
                }
                while selected_index < selected_ordinals.len()
                    && selected_ordinals[selected_index] < first_ordinal
                {
                    selected_index += 1;
                }
                let row_count = u32::try_from(end_ordinal - first_ordinal).map_err(|_| {
                    table::Error::Other(format!(
                        "late-materialization pack {} contains too many rows",
                        pack_index
                    ))
                })?;
                let mut selected_mask = RunMask::new(row_count);
                while selected_index < selected_ordinals.len()
                    && selected_ordinals[selected_index] < end_ordinal
                {
                    selected_mask.set((selected_ordinals[selected_index] - first_ordinal) as u32);
                    selected_index += 1;
                }
                if selected_mask.selected_count() == 0 {
                    continue;
                }
                runs.push(PhysicalRun {
                    source_id: mask.source_id,
                    first_ordinal,
                    row_count,
                    pack_index: pack_index as u32,
                    selected_mask,
                });
            }
        }
        Ok(GatherPlan {
            snapshot_identity: self.snapshot_identity,
            physical_runs: runs,
            scatter_positions: None,
            selected_rows: self.selected_rows,
        })
    }

    fn validate_catalog(&self, catalog: &SourceCatalog) -> table::Result<()> {
        if self.snapshot_identity != catalog.snapshot_identity {
            return Err(table::Error::Other(
                "RowSet and SourceCatalog snapshot identities differ".to_owned(),
            ));
        }
        if self.physical_table_id != catalog.physical_table_id {
            return Err(table::Error::Other(
                "RowSet and SourceCatalog physical table IDs differ".to_owned(),
            ));
        }
        if self.masks.len() != catalog.sources.len()
            || self
                .masks
                .iter()
                .zip(&catalog.sources)
                .any(|(mask, source)| mask.source_id != source.id)
        {
            return Err(table::Error::Other(
                "RowSet masks do not belong to the SourceCatalog".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RoughCheckStats {
    pub(crate) input_packs: u64,
    pub(crate) accepted_packs: u64,
    pub(crate) rejected_packs: u64,
    pub(crate) rejected_rows: u64,
}

/// Dense selected-row mask relative to one physical run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RunMask {
    row_count: u32,
    words: Vec<u64>,
    selected_rows: u32,
}

impl RunMask {
    fn new(row_count: u32) -> Self {
        Self {
            row_count,
            words: vec![0; (row_count as usize).div_ceil(64)],
            selected_rows: 0,
        }
    }

    fn set(&mut self, relative_ordinal: u32) {
        debug_assert!(relative_ordinal < self.row_count);
        let word = &mut self.words[relative_ordinal as usize / 64];
        let bit = 1_u64 << (relative_ordinal % 64);
        if *word & bit == 0 {
            *word |= bit;
            self.selected_rows += 1;
        }
    }

    pub(crate) fn get(&self, relative_ordinal: u32) -> bool {
        if relative_ordinal >= self.row_count {
            return false;
        }
        self.words[relative_ordinal as usize / 64] & (1_u64 << (relative_ordinal % 64)) != 0
    }

    pub(crate) fn selected_count(&self) -> u32 {
        self.selected_rows
    }
}

/// A pack-bounded source-local physical read run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PhysicalRun {
    pub(crate) source_id: SourceId,
    pub(crate) first_ordinal: u64,
    pub(crate) row_count: u32,
    pub(crate) pack_index: u32,
    pub(crate) selected_mask: RunMask,
}

/// Physical read order plus optional future logical scatter positions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GatherPlan {
    snapshot_identity: SnapshotIdentity,
    physical_runs: Vec<PhysicalRun>,
    scatter_positions: Option<Vec<u64>>,
    selected_rows: u64,
}

impl GatherPlan {
    pub(crate) fn physical_runs(&self) -> &[PhysicalRun] {
        &self.physical_runs
    }

    pub(crate) fn scatter_positions(&self) -> Option<&[u64]> {
        self.scatter_positions.as_deref()
    }

    pub(crate) fn selected_rows(&self) -> u64 {
        self.selected_rows
    }

    pub(crate) fn touched_packs(&self) -> usize {
        self.physical_runs.len()
    }
}

pub(crate) type ColumnId = i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LateMaterializationMode {
    VisibilityFirstWithoutFilter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReaderState {
    Created,
    PreparingVisibility,
    PreparingGatherPlan,
    ReadingDeferredColumns,
    Drained,
    Failed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ColumnarProjectionPath {
    PackClean,
    VisibilityFirst,
    #[default]
    Eager,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectionFallbackReason {
    VisibilityFirstDisabled,
    VisibilityFirstUnsupported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProjectionPathDecision {
    pub(crate) selected_path: ColumnarProjectionPath,
    pub(crate) fallback_reason: Option<ProjectionFallbackReason>,
}

/// Applies the Stage 2 path priority after the existing pack-clean guards have
/// been evaluated by the caller.
pub(crate) fn choose_projection_path(
    pack_clean_valid: bool,
    visibility_first_enabled: bool,
    visibility_first_supported: bool,
) -> ProjectionPathDecision {
    if pack_clean_valid {
        return ProjectionPathDecision {
            selected_path: ColumnarProjectionPath::PackClean,
            fallback_reason: None,
        };
    }
    if !visibility_first_enabled {
        return ProjectionPathDecision {
            selected_path: ColumnarProjectionPath::Eager,
            fallback_reason: Some(ProjectionFallbackReason::VisibilityFirstDisabled),
        };
    }
    if !visibility_first_supported {
        return ProjectionPathDecision {
            selected_path: ColumnarProjectionPath::Eager,
            fallback_reason: Some(ProjectionFallbackReason::VisibilityFirstUnsupported),
        };
    }
    ProjectionPathDecision {
        selected_path: ColumnarProjectionPath::VisibilityFirst,
        fallback_reason: None,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LateMaterializationStats {
    pub(crate) selected_path: ColumnarProjectionPath,
    pub(crate) fallback_reason: Option<ProjectionFallbackReason>,
    pub(crate) columnar_sources: u64,
    pub(crate) memtable_sources: u64,
    pub(crate) unconverted_l0_sources: u64,
    pub(crate) columnar_sources_by_level: BTreeMap<u32, u64>,
    pub(crate) mvcc_input_rows: u64,
    pub(crate) mvcc_visible_rows: u64,
    pub(crate) rowset_bytes: u64,
    pub(crate) rough_check: RoughCheckStats,
    pub(crate) gather_runs: u64,
    pub(crate) gather_packs: u64,
    pub(crate) deferred_physical_rows: u64,
    pub(crate) deferred_decoded_bytes_by_column: BTreeMap<ColumnId, u64>,
    pub(crate) output_rows: u64,
    pub(crate) output_bytes: u64,
    pub(crate) visibility_mvcc_ns: u64,
    pub(crate) gather_plan_ns: u64,
    pub(crate) deferred_read_ns: u64,
    pub(crate) assembly_ns: u64,
}

pub(crate) struct MaterializedBlock {
    pub(crate) physical_table_id: i64,
    pub(crate) block: Block,
}

/// Storage-internal Stage 2 reader. Production selection remains disabled
/// until the Stage 3 settings and FFI contract are available.
pub(crate) struct ColumnarLateMaterializationReader {
    mode: LateMaterializationMode,
    source_catalog: Arc<SourceCatalog>,
    mvcc_rowset: RowSet,
    final_rowset: RowSet,
    gather_plan: GatherPlan,
    schema: Schema,
    projected_columns: Vec<ColumnId>,
    read_handle: bool,
    read_version: bool,
    encryption_key: Option<EncryptionKey>,
    state: ReaderState,
    stats: LateMaterializationStats,
    run_index: usize,
    run_physical_offset: u32,
    source_reader: Option<(SourceId, ColumnarDeferredSourceReader)>,
    pending_block: Block,
    pending_row_offset: usize,
}

impl ColumnarLateMaterializationReader {
    const DEFERRED_READ_BATCH_ROWS: usize = 4096;

    pub(crate) async fn prepare_projection_only(
        source_catalog: Arc<SourceCatalog>,
        scan_range: ScanRange,
        read_ts: u64,
        rowset_memory_limit: u64,
        schema: Schema,
        projected_columns: Vec<ColumnId>,
        encryption_key: Option<EncryptionKey>,
        rough_check: Option<&FilterOperator>,
    ) -> table::Result<LateMaterializationDecision<Self>> {
        let mut stats = Self::source_stats(&source_catalog);
        let started = Instant::now();
        let decision = MvccRowSetBuilder::new(
            source_catalog.clone(),
            scan_range,
            read_ts,
            rowset_memory_limit,
            encryption_key.clone(),
        )
        .build()
        .await?;
        stats.visibility_mvcc_ns = elapsed_ns(started);
        let rowset = match decision {
            LateMaterializationDecision::Available(rowset) => rowset,
            LateMaterializationDecision::Unavailable(reason) => {
                return Ok(LateMaterializationDecision::Unavailable(reason));
            }
        };
        let reader = Self::from_mvcc_rowset(
            source_catalog,
            rowset,
            schema,
            projected_columns,
            encryption_key,
            rough_check,
            stats,
        )?;
        Ok(LateMaterializationDecision::Available(reader))
    }

    #[allow(clippy::too_many_arguments)]
    fn from_mvcc_rowset(
        source_catalog: Arc<SourceCatalog>,
        mvcc_rowset: RowSet,
        schema: Schema,
        projected_columns: Vec<ColumnId>,
        encryption_key: Option<EncryptionKey>,
        rough_check: Option<&FilterOperator>,
        mut stats: LateMaterializationStats,
    ) -> table::Result<Self> {
        Self::validate_projection(&schema, &projected_columns)?;
        let read_handle = projected_columns
            .iter()
            .any(|id| *id == HANDLE_COL_ID as i64 || *id == schema.handle_column.get_column_id());
        let read_version = projected_columns
            .iter()
            .any(|id| *id == VERSION_COL_ID as i64 || *id == schema.version_column.get_column_id());
        let mut final_rowset = mvcc_rowset.clone();
        let started = Instant::now();
        if let Some(filter_op) = rough_check {
            stats.rough_check =
                final_rowset.apply_post_mvcc_rough_check(&source_catalog, filter_op)?;
        }
        let gather_plan = final_rowset.build_gather_plan(&source_catalog)?;
        stats.gather_plan_ns = elapsed_ns(started);
        stats.mvcc_input_rows = mvcc_rowset.masks().iter().map(SourceMask::row_count).sum();
        stats.mvcc_visible_rows = mvcc_rowset.selected_count();
        stats.rowset_bytes = mvcc_rowset
            .estimate_memory()
            .saturating_add(final_rowset.estimate_memory());
        stats.gather_runs = gather_plan.physical_runs().len() as u64;
        stats.gather_packs = gather_plan.touched_packs() as u64;
        let pending_block = Block::new(&schema);
        Ok(Self {
            mode: LateMaterializationMode::VisibilityFirstWithoutFilter,
            source_catalog,
            mvcc_rowset,
            final_rowset,
            gather_plan,
            schema,
            projected_columns,
            read_handle,
            read_version,
            encryption_key,
            state: ReaderState::ReadingDeferredColumns,
            stats,
            run_index: 0,
            run_physical_offset: 0,
            source_reader: None,
            pending_block,
            pending_row_offset: 0,
        })
    }

    fn validate_projection(schema: &Schema, projected_columns: &[ColumnId]) -> table::Result<()> {
        let mut unique = HashSet::with_capacity(projected_columns.len());
        if projected_columns.iter().any(|id| !unique.insert(*id)) {
            return Err(table::Error::Other(
                "late-materialization projection contains duplicate column IDs".to_owned(),
            ));
        }
        let handle_id = schema.handle_column.get_column_id();
        let version_id = schema.version_column.get_column_id();
        let projected_payload = projected_columns
            .iter()
            .copied()
            .filter(|id| {
                *id != HANDLE_COL_ID as i64
                    && *id != VERSION_COL_ID as i64
                    && *id != handle_id
                    && *id != version_id
            })
            .collect::<HashSet<_>>();
        let schema_payload = schema
            .columns
            .iter()
            .map(|column| column.get_column_id())
            .collect::<HashSet<_>>();
        if projected_payload != schema_payload {
            return Err(table::Error::Other(format!(
                "late-materialization projected payload columns {:?} differ from schema columns {:?}",
                projected_payload, schema_payload
            )));
        }
        Ok(())
    }

    fn source_stats(catalog: &SourceCatalog) -> LateMaterializationStats {
        let mut stats = LateMaterializationStats {
            selected_path: ColumnarProjectionPath::VisibilityFirst,
            ..Default::default()
        };
        for source in catalog.sources() {
            match source.kind {
                SourceKind::ColumnarFile => {
                    stats.columnar_sources += 1;
                    if let PhysicalSourceIdentity::ColumnarFile { level, .. } = source.identity {
                        *stats.columnar_sources_by_level.entry(level).or_default() += 1;
                    }
                }
                SourceKind::MemTable => stats.memtable_sources += 1,
                SourceKind::UnconvertedL0 => stats.unconverted_l0_sources += 1,
            }
        }
        stats
    }

    pub(crate) fn mode(&self) -> LateMaterializationMode {
        self.mode
    }

    pub(crate) fn state(&self) -> ReaderState {
        self.state
    }

    pub(crate) fn mvcc_rowset(&self) -> &RowSet {
        &self.mvcc_rowset
    }

    pub(crate) fn final_rowset(&self) -> &RowSet {
        &self.final_rowset
    }

    pub(crate) fn gather_plan(&self) -> &GatherPlan {
        &self.gather_plan
    }

    pub(crate) fn stats(&self) -> &LateMaterializationStats {
        &self.stats
    }

    pub(crate) async fn materialize_columns(
        &mut self,
        columns: &[ColumnId],
        max_rows: usize,
        max_bytes: usize,
    ) -> table::Result<Option<MaterializedBlock>> {
        self.materialize_columns_with_cancellation(columns, max_rows, max_bytes, || false)
            .await
    }

    pub(crate) async fn materialize_columns_with_cancellation(
        &mut self,
        columns: &[ColumnId],
        max_rows: usize,
        max_bytes: usize,
        mut is_cancelled: impl FnMut() -> bool,
    ) -> table::Result<Option<MaterializedBlock>> {
        if self.state == ReaderState::Drained {
            return Ok(None);
        }
        if self.state != ReaderState::ReadingDeferredColumns {
            self.state = ReaderState::Failed;
            return Err(table::Error::Other(format!(
                "materialize_columns called in invalid state {:?}",
                self.state
            )));
        }
        if columns != self.projected_columns || max_rows == 0 || max_bytes == 0 {
            self.state = ReaderState::Failed;
            return Err(table::Error::Other(
                "late-materialization projection changed or output limit is zero".to_owned(),
            ));
        }
        let result = self
            .materialize_impl(max_rows, max_bytes, &mut is_cancelled)
            .await;
        if result.is_err() {
            self.state = ReaderState::Failed;
        }
        result
    }

    async fn materialize_impl(
        &mut self,
        max_rows: usize,
        max_bytes: usize,
        is_cancelled: &mut impl FnMut() -> bool,
    ) -> table::Result<Option<MaterializedBlock>> {
        let mut output = Block::new(&self.schema);
        loop {
            if is_cancelled() {
                return Err(table::Error::Other(
                    "late-materialization deferred read cancelled".to_owned(),
                ));
            }
            let assembly_started = Instant::now();
            while self.pending_row_offset < self.pending_block.length()
                && output.length() < max_rows
            {
                let old_len = output.length();
                output.append(
                    &self.pending_block,
                    self.pending_row_offset,
                    self.pending_row_offset + 1,
                );
                if output.total_byte_size() as usize > max_bytes && old_len > 0 {
                    output.truncate(old_len);
                    break;
                }
                self.pending_row_offset += 1;
            }
            self.stats.assembly_ns = self
                .stats
                .assembly_ns
                .saturating_add(elapsed_ns(assembly_started));
            if self.pending_row_offset == self.pending_block.length() {
                self.pending_block.reset();
                self.pending_row_offset = 0;
            }
            if output.length() == max_rows
                || (output.length() > 0 && output.total_byte_size() as usize >= max_bytes)
                || (output.length() > 0 && self.pending_block.length() > 0)
            {
                return Ok(Some(self.finish_output(output)));
            }

            if self.run_index >= self.gather_plan.physical_runs.len() {
                self.state = ReaderState::Drained;
                return if output.length() == 0 {
                    Ok(None)
                } else {
                    Ok(Some(self.finish_output(output)))
                };
            }

            let run = self.gather_plan.physical_runs[self.run_index].clone();
            if self.run_physical_offset == run.row_count {
                self.run_index += 1;
                self.run_physical_offset = 0;
                continue;
            }
            self.prepare_source_reader(run.source_id)?;
            let remaining = (run.row_count - self.run_physical_offset) as usize;
            let physical_rows = remaining.min(Self::DEFERRED_READ_BATCH_ROWS);
            let first_ordinal = usize::try_from(
                run.first_ordinal + self.run_physical_offset as u64,
            )
            .map_err(|_| {
                table::Error::Other(
                    "late-materialization source ordinal is not addressable".to_owned(),
                )
            })?;
            let mut decoded = Block::new(&self.schema);
            let read_started = Instant::now();
            self.source_reader
                .as_mut()
                .unwrap()
                .1
                .read_ordinal_range(first_ordinal, physical_rows, &mut decoded)
                .await?;
            self.stats.deferred_read_ns = self
                .stats
                .deferred_read_ns
                .saturating_add(elapsed_ns(read_started));
            self.stats.deferred_physical_rows = self
                .stats
                .deferred_physical_rows
                .saturating_add(physical_rows as u64);
            self.collect_decoded_bytes(&decoded);
            let mask_offset = self.run_physical_offset;
            decoded.retain_rows(|row_index| run.selected_mask.get(mask_offset + row_index as u32));
            self.run_physical_offset += physical_rows as u32;
            self.pending_block = decoded;
            self.pending_row_offset = 0;
        }
    }

    fn prepare_source_reader(&mut self, source_id: SourceId) -> table::Result<()> {
        if self
            .source_reader
            .as_ref()
            .is_some_and(|(current, _)| *current == source_id)
        {
            return Ok(());
        }
        let source = self.source_catalog.source(source_id).ok_or_else(|| {
            table::Error::Other("late-materialization gather source disappeared".to_owned())
        })?;
        let file = source.columnar_file().ok_or_else(|| {
            table::Error::Other(
                "late-materialization deferred read requires columnar sources".to_owned(),
            )
        })?;
        let reader = ColumnarDeferredSourceReader::new(
            file,
            self.schema.clone(),
            self.read_handle,
            self.read_version,
            self.encryption_key.clone(),
        )?;
        self.source_reader = Some((source_id, reader));
        Ok(())
    }

    fn collect_decoded_bytes(&mut self, block: &Block) {
        if self.read_handle {
            *self
                .stats
                .deferred_decoded_bytes_by_column
                .entry(self.schema.handle_column.get_column_id())
                .or_default() += block.handles.total_byte_size();
        }
        if self.read_version {
            *self
                .stats
                .deferred_decoded_bytes_by_column
                .entry(self.schema.version_column.get_column_id())
                .or_default() += block.versions.total_byte_size();
        }
        for column in &block.columns {
            *self
                .stats
                .deferred_decoded_bytes_by_column
                .entry(column.col_id() as i64)
                .or_default() += column.total_byte_size();
        }
    }

    fn finish_output(&mut self, block: Block) -> MaterializedBlock {
        self.stats.output_rows = self.stats.output_rows.saturating_add(block.length() as u64);
        self.stats.output_bytes = self
            .stats
            .output_bytes
            .saturating_add(block.total_byte_size());
        MaterializedBlock {
            physical_table_id: self.source_catalog.physical_table_id,
            block,
        }
    }
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// A typed reason for choosing the existing eager path before output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LateMaterializationUnavailable {
    Disabled,
    UnsupportedSource,
    RowSetEstimateExceeded { estimated: u64, limit: u64 },
    UnsupportedSchema,
}

/// Path-selection result separated from storage/cancellation errors.
#[derive(Debug)]
pub(crate) enum LateMaterializationDecision<T> {
    Available(T),
    Unavailable(LateMaterializationUnavailable),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum VisibilityHandle {
    Int(i64),
    Common(Vec<u8>),
}

impl Ord for VisibilityHandle {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Int(left), Self::Int(right)) => left.cmp(right),
            (Self::Common(left), Self::Common(right)) => left.cmp(right),
            (Self::Int(_), Self::Common(_)) => Ordering::Less,
            (Self::Common(_), Self::Int(_)) => Ordering::Greater,
        }
    }
}

impl PartialOrd for VisibilityHandle {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct VisibilityRecord {
    handle: VisibilityHandle,
    version: u64,
    is_delete: bool,
    locator: RowLocator,
    stable_source_priority: u32,
}

struct ColumnarVisibilityCursor {
    reader: ColumnarTableReader,
    schema: Schema,
    source_id: SourceId,
    stable_source_priority: u32,
    block: Block,
    block_row_index: usize,
    block_base_ordinal: u64,
}

impl ColumnarVisibilityCursor {
    fn new(
        source: &SourceDescriptor,
        encryption_key: Option<EncryptionKey>,
    ) -> table::Result<Self> {
        let file = source.columnar_file().ok_or_else(|| {
            table::Error::Other("visibility cursor requires a columnar source".to_owned())
        })?;
        let schema = file.infer_table_schema(source.physical_table_id)?;
        // `None` is deliberate: predicate rough-check must not participate in
        // visibility and this schema has no projected payload columns.
        let reader = ColumnarTableReader::new(file, schema.clone(), None, encryption_key)?;
        Ok(Self {
            reader,
            schema: schema.clone(),
            source_id: source.id,
            stable_source_priority: source.stable_priority,
            block: Block::new(&schema),
            block_row_index: 0,
            block_base_ordinal: 0,
        })
    }

    async fn seek(&mut self, range: &ScanRange) -> table::Result<u64> {
        if !range.matches_schema(&self.schema) {
            return Err(table::Error::Other(
                "late-materialization scan range does not match handle schema".to_owned(),
            ));
        }
        self.reader.seek(&range.start_handle_bytes()).await?;
        self.block.reset();
        self.block_row_index = 0;
        self.block_base_ordinal = self.reader.current_row_ordinal() as u64;
        Ok(self.block_base_ordinal)
    }

    async fn seek_span(
        &mut self,
        range: &ScanRange,
        estimated_physical_rows: u64,
    ) -> table::Result<(u64, u64)> {
        let base_ordinal = self.seek(range).await?;
        let end_ordinal = if let Some(end) = range.end_handle_bytes() {
            self.reader.seek(&end).await?;
            self.reader.current_row_ordinal() as u64
        } else {
            estimated_physical_rows
        };
        // Leave the cursor at the scan start so the subsequent merge consumes
        // exactly the same physical span whose mask was just sized.
        let restored_base = self.seek(range).await?;
        debug_assert_eq!(base_ordinal, restored_base);
        Ok((base_ordinal, end_ordinal.saturating_sub(base_ordinal)))
    }

    async fn next_record(&mut self, range: &ScanRange) -> table::Result<Option<VisibilityRecord>> {
        if self.block_row_index == self.block.length() {
            self.block.reset();
            self.block_base_ordinal = self.reader.current_row_ordinal() as u64;
            let read_rows = self
                .reader
                .read(&mut self.block, VISIBILITY_BATCH_ROWS)
                .await?;
            self.block_row_index = 0;
            if read_rows == 0 {
                return Ok(None);
            }
        }

        let row_index = self.block_row_index;
        let handle = if self.schema.is_common_handle() {
            VisibilityHandle::Common(self.block.handles.get_not_null_value(row_index).to_vec())
        } else {
            VisibilityHandle::Int(self.block.handles.get_int_handle_value(row_index))
        };
        if !range.contains_handle(&handle) {
            return Ok(None);
        }
        let record = VisibilityRecord {
            handle,
            version: self.block.versions.get_version(row_index),
            is_delete: self.block.versions.is_null(row_index),
            locator: RowLocator::new(self.source_id, self.block_base_ordinal + row_index as u64),
            stable_source_priority: self.stable_source_priority,
        };
        self.block_row_index += 1;
        Ok(Some(record))
    }
}

#[derive(Eq)]
struct HeapEntry {
    cursor_index: usize,
    record: VisibilityRecord,
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap is a max-heap, so reverse the desired MVCC ordering.
        other
            .record
            .handle
            .cmp(&self.record.handle)
            .then_with(|| self.record.version.cmp(&other.record.version))
            .then_with(|| {
                other
                    .record
                    .stable_source_priority
                    .cmp(&self.record.stable_source_priority)
            })
            .then_with(|| other.cursor_index.cmp(&self.cursor_index))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cursor_index == other.cursor_index && self.record == other.record
    }
}

/// Builds pure-columnar MVCC RowSets without changing the eager query path.
pub(crate) struct MvccRowSetBuilder {
    catalog: Arc<SourceCatalog>,
    scan_range: ScanRange,
    read_ts: u64,
    rowset_memory_limit: u64,
    encryption_key: Option<EncryptionKey>,
}

impl MvccRowSetBuilder {
    pub(crate) fn new(
        catalog: Arc<SourceCatalog>,
        scan_range: ScanRange,
        read_ts: u64,
        rowset_memory_limit: u64,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self {
            catalog,
            scan_range,
            read_ts,
            rowset_memory_limit,
            encryption_key,
        }
    }

    pub(crate) async fn build(self) -> table::Result<LateMaterializationDecision<RowSet>> {
        self.build_with_cancellation(|| false).await
    }

    pub(crate) async fn build_with_cancellation(
        self,
        mut is_cancelled: impl FnMut() -> bool,
    ) -> table::Result<LateMaterializationDecision<RowSet>> {
        if self.catalog.contains_row_sources() {
            return Ok(LateMaterializationDecision::Unavailable(
                LateMaterializationUnavailable::UnsupportedSource,
            ));
        }

        let mut cursors = Vec::with_capacity(self.catalog.sources.len());
        let mut mask_specs = Vec::with_capacity(self.catalog.sources.len());
        for source in &self.catalog.sources {
            let mut cursor = ColumnarVisibilityCursor::new(source, self.encryption_key.clone())?;
            if !self.scan_range.matches_schema(&cursor.schema) {
                return Ok(LateMaterializationDecision::Unavailable(
                    LateMaterializationUnavailable::UnsupportedSchema,
                ));
            }
            let (base_ordinal, row_count) = cursor
                .seek_span(&self.scan_range, source.estimated_physical_rows)
                .await?;
            mask_specs.push((source.id, base_ordinal, row_count));
            cursors.push(cursor);
        }

        let estimated = estimate_builder_memory(&self.catalog, &mask_specs);
        if estimated > self.rowset_memory_limit {
            return Ok(LateMaterializationDecision::Unavailable(
                LateMaterializationUnavailable::RowSetEstimateExceeded {
                    estimated,
                    limit: self.rowset_memory_limit,
                },
            ));
        }

        let mut masks = Vec::with_capacity(mask_specs.len());
        for (source_id, base_ordinal, row_count) in mask_specs {
            masks.push(
                SourceMask::new(source_id, base_ordinal, row_count).map_err(
                    |reason| match reason {
                        LateMaterializationUnavailable::RowSetEstimateExceeded { .. } => {
                            table::Error::Other(
                                "late-materialization RowSet allocation is not addressable"
                                    .to_owned(),
                            )
                        }
                        _ => unreachable!(),
                    },
                )?,
            );
        }
        let mut rowset = RowSet::new(
            self.catalog.snapshot_identity,
            self.catalog.physical_table_id,
            self.scan_range.clone(),
            masks,
        );

        let mut heap = BinaryHeap::with_capacity(cursors.len());
        for (cursor_index, cursor) in cursors.iter_mut().enumerate() {
            if let Some(record) = cursor.next_record(&self.scan_range).await? {
                heap.push(HeapEntry {
                    cursor_index,
                    record,
                });
            }
        }

        let mut current_handle = None;
        let mut current_handle_resolved = false;
        while let Some(entry) = heap.pop() {
            if is_cancelled() {
                return Err(table::Error::Other(
                    "late-materialization visibility build cancelled".to_owned(),
                ));
            }

            if current_handle.as_ref() != Some(&entry.record.handle) {
                current_handle = Some(entry.record.handle.clone());
                current_handle_resolved = false;
            }
            if !current_handle_resolved && entry.record.version <= self.read_ts {
                current_handle_resolved = true;
                if !entry.record.is_delete {
                    let did_set = rowset.set(entry.record.locator);
                    debug_assert!(did_set, "visibility locator must fit its source mask");
                }
            }

            let cursor_index = entry.cursor_index;
            if let Some(record) = cursors[cursor_index].next_record(&self.scan_range).await? {
                heap.push(HeapEntry {
                    cursor_index,
                    record,
                });
            }
        }

        Ok(LateMaterializationDecision::Available(rowset))
    }
}

fn estimate_builder_memory(catalog: &SourceCatalog, mask_specs: &[(SourceId, u64, u64)]) -> u64 {
    let mask_bytes = mask_specs.iter().fold(0_u64, |total, (_, _, rows)| {
        let words = rows.saturating_add(63) / 64;
        total
            .saturating_add(words.saturating_mul(size_of::<u64>() as u64))
            .saturating_add(size_of::<SourceMask>() as u64)
    });
    let cursor_bytes = (catalog.sources.len() as u64).saturating_mul(
        (size_of::<ColumnarVisibilityCursor>() as u64)
            .saturating_add(size_of::<HeapEntry>() as u64)
            .saturating_add(CURSOR_HANDLE_BUFFER_ESTIMATE),
    );
    catalog
        .estimated_memory_bytes()
        .saturating_add(mask_bytes)
        .saturating_add(cursor_bytes)
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use schema::schema::StorageClassSpec;

    use super::*;
    use crate::table::{
        columnar::{
            ColumnarFilterReader, ColumnarMergeReader, ColumnarMetaCache, ColumnarMvccReader,
            builder::{
                ColumnarFileBuilder, ColumnarTableBuildOptions, ColumnarTableBuilder,
                new_common_handle_column_info, new_int_handle_column_info, new_version_column_info,
            },
            filter::{CompareOperator, FilterType},
            tests::new_schema,
        },
        file::InMemFile,
        schema_file::SchemaBuf,
    };

    fn snapshot_identity() -> SnapshotIdentity {
        SnapshotIdentity {
            engine_id: 1,
            shard_id: 2,
            shard_version: 3,
            meta_sequence: 4,
            write_sequence: 5,
            data_update_counter: 6,
        }
    }

    fn handle_version_schema(table_id: i64) -> Schema {
        Schema::new(SchemaBuf::new(
            table_id,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![],
            vec![],
            0,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ))
    }

    fn common_handle_version_schema(table_id: i64) -> Schema {
        Schema::new(SchemaBuf::new(
            table_id,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![],
            vec![],
            0,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ))
    }

    fn build_columnar_file(
        file_id: u64,
        table_id: i64,
        rows: &[(i64, u64, bool)],
        pack_rows: usize,
        level: u32,
    ) -> ColumnarFile {
        let schema = handle_version_schema(table_id);
        let mut block = Block::new(&schema);
        for (handle, version, is_delete) in rows {
            block.handles.push_value(&handle.to_le_bytes());
            block.versions.push_version(*version, *is_delete);
        }
        let mut options = ColumnarTableBuildOptions::default();
        options.pack_max_row_count = pack_rows;
        options.pack_max_size = 1024 * 1024;
        let mut table_builder = ColumnarTableBuilder::new(schema, options, None, file_id, level);
        let mut offset = 0;
        while offset < block.length() {
            offset = table_builder.append_block(&block, offset);
        }
        let mut file_builder = ColumnarFileBuilder::new(file_id, Some(100.into()), None);
        file_builder.add_table(table_builder);
        let (bytes, _) = file_builder.build();
        ColumnarFile::open(
            Arc::new(InMemFile::new(file_id, bytes.into())),
            None,
            ColumnarMetaCache::default(),
        )
        .unwrap()
    }

    fn build_common_handle_columnar_file(
        file_id: u64,
        table_id: i64,
        rows: &[(&[u8], u64, bool)],
        pack_rows: usize,
        level: u32,
    ) -> ColumnarFile {
        let schema = common_handle_version_schema(table_id);
        let mut block = Block::new(&schema);
        for (handle, version, is_delete) in rows {
            block.handles.push_value(handle);
            block.versions.push_version(*version, *is_delete);
        }
        let mut options = ColumnarTableBuildOptions::default();
        options.pack_max_row_count = pack_rows;
        options.pack_max_size = 1024 * 1024;
        let mut table_builder = ColumnarTableBuilder::new(schema, options, None, file_id, level);
        let mut offset = 0;
        while offset < block.length() {
            offset = table_builder.append_block(&block, offset);
        }
        let mut file_builder = ColumnarFileBuilder::new(file_id, Some(100.into()), None);
        file_builder.add_table(table_builder);
        let (bytes, _) = file_builder.build();
        ColumnarFile::open(
            Arc::new(InMemFile::new(file_id, bytes.into())),
            None,
            ColumnarMetaCache::default(),
        )
        .unwrap()
    }

    fn build_payload_columnar_file(
        file_id: u64,
        table_id: i64,
        rows: &[(i64, u64, bool, i64, Option<&[u8]>)],
        pack_rows: usize,
        level: u32,
    ) -> ColumnarFile {
        let schema = new_schema(table_id, false);
        let mut block = Block::new(&schema);
        for (handle, version, is_delete, number, text) in rows {
            block.handles.push_value(&handle.to_le_bytes());
            block.versions.push_version(*version, *is_delete);
            block.columns[0].push_value(&number.to_le_bytes());
            if let Some(text) = text {
                block.columns[1].push_value(text);
            } else {
                block.columns[1].push_null();
            }
        }
        let mut options = ColumnarTableBuildOptions::default();
        options.pack_max_row_count = pack_rows;
        options.pack_max_size = 1024 * 1024;
        let mut table_builder = ColumnarTableBuilder::new(schema, options, None, file_id, level);
        let mut offset = 0;
        while offset < block.length() {
            offset = table_builder.append_block(&block, offset);
        }
        let mut file_builder = ColumnarFileBuilder::new(file_id, Some(100.into()), None);
        file_builder.add_table(table_builder);
        let (bytes, _) = file_builder.build();
        ColumnarFile::open(
            Arc::new(InMemFile::new(file_id, bytes.into())),
            None,
            ColumnarMetaCache::default(),
        )
        .unwrap()
    }

    fn catalog(table_id: i64, sources: Vec<(u32, ColumnarFile)>) -> Arc<SourceCatalog> {
        let descriptors = sources
            .into_iter()
            .map(|(level, file)| SourceDescriptor::columnar(level, file, table_id).unwrap())
            .collect();
        Arc::new(SourceCatalog::new(
            snapshot_identity(),
            table_id,
            descriptors,
        ))
    }

    fn available<T>(decision: LateMaterializationDecision<T>) -> T {
        match decision {
            LateMaterializationDecision::Available(value) => value,
            LateMaterializationDecision::Unavailable(reason) => {
                panic!("unexpected unavailable decision: {:?}", reason)
            }
        }
    }

    type PayloadRow = (VisibilityHandle, u64, Vec<Option<Vec<u8>>>);

    fn payload_rows(block: &Block, schema: &Schema) -> Vec<PayloadRow> {
        (0..block.length())
            .map(|row_index| {
                let handle = if schema.is_common_handle() {
                    VisibilityHandle::Common(block.handles.get_not_null_value(row_index).to_vec())
                } else {
                    VisibilityHandle::Int(block.handles.get_int_handle_value(row_index))
                };
                let columns = block
                    .columns
                    .iter()
                    .map(|column| {
                        (!column.is_null(row_index))
                            .then(|| column.get_not_null_value(row_index).to_vec())
                    })
                    .collect();
                (handle, block.versions.get_version(row_index), columns)
            })
            .collect()
    }

    async fn gather_selected_payload(
        catalog: &SourceCatalog,
        rowset: &RowSet,
        schema: &Schema,
    ) -> table::Result<Vec<PayloadRow>> {
        let mut rows = Vec::new();
        for source in catalog.sources() {
            let file = source.columnar_file().unwrap();
            let mut reader = ColumnarTableReader::new(file, schema.clone(), None, None)?;
            reader
                .seek(&rowset.scan_range().start_handle_bytes())
                .await?;
            'source_rows: loop {
                let block_base_ordinal = reader.current_row_ordinal() as u64;
                let mut block = Block::new(schema);
                if reader.read(&mut block, VISIBILITY_BATCH_ROWS).await? == 0 {
                    break;
                }
                for (row_index, payload) in payload_rows(&block, schema).into_iter().enumerate() {
                    if !rowset.scan_range().contains_handle(&payload.0) {
                        break 'source_rows;
                    }
                    let locator = RowLocator::new(source.id, block_base_ordinal + row_index as u64);
                    if rowset.get(locator) == Some(true) {
                        rows.push(payload);
                    }
                }
            }
        }
        Ok(rows)
    }

    #[test]
    fn source_mask_tracks_non_zero_ordinal_span() {
        let source_id = SourceId::new(3);
        let mut mask = SourceMask::new(source_id, 65, 130).unwrap();
        assert_eq!(mask.get(64), None);
        assert_eq!(mask.get(65), Some(false));
        assert!(mask.set(65));
        assert!(mask.set(129));
        assert!(mask.set(194));
        assert_eq!(mask.selected_count(), 3);
        assert_eq!(
            mask.selected_ordinals().collect::<Vec<_>>(),
            vec![65, 129, 194]
        );
        assert!(mask.clear(129));
        assert_eq!(mask.selected_count(), 2);
        assert!(!mask.set(195));
    }

    #[test]
    fn projection_path_policy_preserves_pack_clean_precedence() {
        assert_eq!(
            choose_projection_path(true, true, true),
            ProjectionPathDecision {
                selected_path: ColumnarProjectionPath::PackClean,
                fallback_reason: None,
            }
        );
        assert_eq!(
            choose_projection_path(false, true, true).selected_path,
            ColumnarProjectionPath::VisibilityFirst
        );
        assert_eq!(
            choose_projection_path(false, false, true),
            ProjectionPathDecision {
                selected_path: ColumnarProjectionPath::Eager,
                fallback_reason: Some(ProjectionFallbackReason::VisibilityFirstDisabled),
            }
        );
        assert_eq!(
            choose_projection_path(false, true, false),
            ProjectionPathDecision {
                selected_path: ColumnarProjectionPath::Eager,
                fallback_reason: Some(ProjectionFallbackReason::VisibilityFirstUnsupported),
            }
        );
    }

    #[test]
    fn rowset_builds_physical_runs_without_scatter() {
        let source = build_columnar_file(
            10,
            42,
            &[
                (1, 10, false),
                (2, 10, false),
                (3, 10, false),
                (4, 10, false),
                (5, 10, false),
                (6, 10, false),
                (7, 10, false),
                (8, 10, false),
            ],
            4,
            0,
        );
        let catalog = catalog(42, vec![(0, source)]);
        let mut rowset = RowSet::new(
            snapshot_identity(),
            42,
            ScanRange::int(i64::MIN, None),
            vec![SourceMask::new(SourceId::new(0), 0, 8).unwrap()],
        );
        for ordinal in [0, 1, 3, 4, 7] {
            assert!(rowset.set(RowLocator::new(SourceId::new(0), ordinal)));
        }
        let plan = rowset.build_gather_plan(&catalog).unwrap();
        assert_eq!(plan.physical_runs().len(), 2);
        let first = &plan.physical_runs()[0];
        assert_eq!(first.source_id, SourceId::new(0));
        assert_eq!(first.first_ordinal, 0);
        assert_eq!(first.row_count, 4);
        assert_eq!(first.pack_index, 0);
        assert_eq!(first.selected_mask.selected_count(), 3);
        assert!(first.selected_mask.get(0));
        assert!(first.selected_mask.get(1));
        assert!(!first.selected_mask.get(2));
        assert!(first.selected_mask.get(3));

        let second = &plan.physical_runs()[1];
        assert_eq!(second.source_id, SourceId::new(0));
        assert_eq!(second.first_ordinal, 4);
        assert_eq!(second.row_count, 4);
        assert_eq!(second.pack_index, 1);
        assert_eq!(second.selected_mask.selected_count(), 2);
        assert!(second.selected_mask.get(0));
        assert!(second.selected_mask.get(3));
        assert_eq!(plan.selected_rows(), 5);
        assert_eq!(plan.touched_packs(), 2);
        assert_eq!(plan.scatter_positions(), None);
    }

    #[test]
    fn mvcc_rowset_is_global_and_uses_stable_priority_for_ties() {
        let table_id = 42;
        let newer = build_columnar_file(
            10,
            table_id,
            &[
                (1, 120, false),
                (1, 100, false),
                (2, 90, true),
                (3, 80, false),
            ],
            2,
            0,
        );
        let older = build_columnar_file(
            11,
            table_id,
            &[
                (1, 100, false),
                (2, 70, false),
                (3, 80, false),
                (4, 60, false),
            ],
            2,
            1,
        );
        let catalog = catalog(table_id, vec![(0, newer), (1, older)]);
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(catalog, ScanRange::int(1, Some(5)), 100, u64::MAX, None)
                    .build(),
            )
            .unwrap(),
        );

        // h1 chooses source 0's equal version by stable priority; h2 is
        // deleted; h3 also chooses source 0; h4 comes from source 1.
        assert_eq!(rowset.selected_count(), 3);
        assert_eq!(rowset.get(RowLocator::new(SourceId::new(0), 1)), Some(true));
        assert_eq!(rowset.get(RowLocator::new(SourceId::new(0), 3)), Some(true));
        assert_eq!(
            rowset.get(RowLocator::new(SourceId::new(1), 2)),
            Some(false)
        );
        assert_eq!(rowset.get(RowLocator::new(SourceId::new(1), 3)), Some(true));
    }

    #[test]
    fn differential_visibility_matches_eager_mvcc_multiset() {
        let table_id = 42;
        let first = build_payload_columnar_file(
            10,
            table_id,
            &[
                (1, 110, false, 1110, Some(b"new-invisible")),
                (1, 90, false, 190, Some(b"l0-winner")),
                (2, 80, true, 280, Some(b"deleted")),
                (3, 70, false, 370, None),
            ],
            2,
            0,
        );
        let second = build_payload_columnar_file(
            11,
            table_id,
            &[
                (1, 85, false, 185, Some(b"shadowed")),
                (2, 60, false, 260, Some(b"shadowed-by-delete")),
                (4, 50, false, 450, Some(b"l1-winner")),
            ],
            2,
            1,
        );
        let third = build_payload_columnar_file(
            12,
            table_id,
            &[
                (3, 65, false, 365, Some(b"shadowed")),
                (5, 40, false, 540, Some(b"l2-winner")),
            ],
            2,
            2,
        );
        let catalog = catalog(table_id, vec![(0, first), (1, second), (2, third)]);
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(
                    catalog.clone(),
                    ScanRange::int(1, Some(6)),
                    100,
                    u64::MAX,
                    None,
                )
                .build(),
            )
            .unwrap(),
        );
        let schema = new_schema(table_id, false);
        let mut gathered = block_on(gather_selected_payload(&catalog, &rowset, &schema)).unwrap();

        let eager_sources = catalog
            .sources()
            .iter()
            .map(|source| {
                Box::new(
                    ColumnarTableReader::new(
                        source.columnar_file().unwrap(),
                        schema.clone(),
                        None,
                        None,
                    )
                    .unwrap(),
                ) as Box<dyn ColumnarReader>
            })
            .collect();
        let merge = ColumnarMergeReader::new(schema.clone(), eager_sources);
        let mut eager = ColumnarMvccReader::new(Box::new(merge), &schema, 100);
        block_on(eager.set_int_handle_range(1, Some(6))).unwrap();
        let eager_block = block_on(eager.read_all());
        let mut expected = payload_rows(&eager_block, &schema);

        gathered.sort();
        expected.sort();
        assert_eq!(gathered, expected);
    }

    #[test]
    fn snapshot_tso_and_delete_boundaries_match_current_mvcc_rules() {
        let table_id = 42;
        let file = build_columnar_file(
            10,
            table_id,
            &[
                (1, 110, false),
                (1, 100, false),
                (2, 110, true),
                (2, 90, false),
                (3, 100, true),
                (3, 80, false),
                (4, 101, false),
                (5, 99, false),
            ],
            3,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(catalog, ScanRange::int(1, Some(6)), 100, u64::MAX, None)
                    .build(),
            )
            .unwrap(),
        );

        // read_ts is before v110/v101, exactly at v100, and after v90/v99.
        // The invisible delete at h2 cannot hide v90; the visible delete at
        // h3 does hide its older value.
        assert_eq!(
            rowset.masks()[0].selected_ordinals().collect::<Vec<_>>(),
            vec![1, 3, 7]
        );
    }

    #[test]
    fn ordinals_remain_file_local_across_pack_and_range_boundaries() {
        let table_id = 42;
        let file = build_columnar_file(
            10,
            table_id,
            &[
                (0, 100, false),
                (1, 100, false),
                (2, 100, false),
                (3, 100, false),
                (4, 100, false),
                (5, 100, false),
            ],
            2,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(catalog, ScanRange::int(2, Some(5)), 100, u64::MAX, None)
                    .build(),
            )
            .unwrap(),
        );
        assert_eq!(rowset.masks()[0].base_ordinal(), 2);
        assert_eq!(rowset.masks()[0].row_count(), 3);
        assert_eq!(
            rowset.masks()[0].selected_ordinals().collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
    }

    #[test]
    fn budget_rejection_and_cancellation_are_typed() {
        let table_id = 42;
        let file = build_columnar_file(10, table_id, &[(1, 100, false), (2, 100, false)], 2, 0);
        let catalog = catalog(table_id, vec![(0, file)]);
        let decision = block_on(
            MvccRowSetBuilder::new(
                catalog.clone(),
                ScanRange::int(i64::MIN, None),
                100,
                1,
                None,
            )
            .build(),
        )
        .unwrap();
        assert!(matches!(
            decision,
            LateMaterializationDecision::Unavailable(
                LateMaterializationUnavailable::RowSetEstimateExceeded { .. }
            )
        ));

        let mut checks = 0;
        let error = block_on(
            MvccRowSetBuilder::new(catalog, ScanRange::int(i64::MIN, None), 100, u64::MAX, None)
                .build_with_cancellation(|| {
                    checks += 1;
                    checks > 1
                }),
        )
        .unwrap_err();
        assert!(error.to_string().contains("cancelled"));
    }

    #[test]
    fn unsupported_row_source_is_reported_before_rowset_allocation() {
        let table_id = 42;
        let memtable = CfTable::new();
        let source = SourceDescriptor::mem_table(0, memtable, table_id);
        let catalog = Arc::new(SourceCatalog::new(
            snapshot_identity(),
            table_id,
            vec![source],
        ));
        let decision = block_on(
            MvccRowSetBuilder::new(catalog, ScanRange::int(i64::MIN, None), 100, u64::MAX, None)
                .build(),
        )
        .unwrap();
        assert!(matches!(
            decision,
            LateMaterializationDecision::Unavailable(
                LateMaterializationUnavailable::UnsupportedSource
            )
        ));
    }

    #[test]
    fn empty_snapshot_builds_empty_rowset() {
        let catalog = Arc::new(SourceCatalog::new(snapshot_identity(), 42, vec![]));
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(
                    catalog,
                    ScanRange::int(i64::MIN, None),
                    100,
                    u64::MAX,
                    None,
                )
                .build(),
            )
            .unwrap(),
        );
        assert_eq!(rowset.selected_count(), 0);
        assert!(rowset.masks().is_empty());
    }

    #[test]
    fn empty_scan_range_keeps_a_zero_width_source_mask() {
        let table_id = 42;
        let file = build_columnar_file(10, table_id, &[(1, 100, false), (2, 100, false)], 1, 0);
        let catalog = catalog(table_id, vec![(0, file)]);
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(catalog, ScanRange::int(10, Some(20)), 100, u64::MAX, None)
                    .build(),
            )
            .unwrap(),
        );
        assert_eq!(rowset.selected_count(), 0);
        assert_eq!(rowset.masks()[0].base_ordinal(), 2);
        assert_eq!(rowset.masks()[0].row_count(), 0);
    }

    #[test]
    fn common_handle_range_is_half_open() {
        let table_id = 42;
        let file = build_common_handle_columnar_file(
            10,
            table_id,
            &[
                (b"a", 100, false),
                (b"b", 100, false),
                (b"c", 100, false),
                (b"d", 100, false),
            ],
            2,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let rowset = available(
            block_on(
                MvccRowSetBuilder::new(
                    catalog,
                    ScanRange::common(b"b".to_vec(), b"d".to_vec()),
                    100,
                    u64::MAX,
                    None,
                )
                .build(),
            )
            .unwrap(),
        );
        assert_eq!(
            rowset.masks()[0].selected_ordinals().collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn deferred_reader_materializes_nullable_variable_projection_in_physical_order() {
        let table_id = 42;
        let file = build_payload_columnar_file(
            10,
            table_id,
            &[
                (1, 110, false, 1110, Some(b"invisible")),
                (1, 90, false, 190, Some(b"visible")),
                (2, 80, true, 280, Some(b"deleted")),
                (3, 70, false, 370, None),
            ],
            2,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let full_schema = new_schema(table_id, false);
        let schema = Schema::new(
            full_schema
                .to_schema_buf()
                .retain_columns(|column| column.get_column_id() == 2),
        );
        let mut reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog,
                ScanRange::int(1, Some(4)),
                100,
                u64::MAX,
                schema,
                vec![2],
                None,
                None,
            ))
            .unwrap(),
        );

        let first = block_on(reader.materialize_columns(&[2], 1, usize::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(first.physical_table_id, table_id);
        assert_eq!(first.block.length(), 1);
        assert_eq!(
            first.block.columns[0].get_value(0),
            Some(b"visible".as_slice())
        );
        assert_eq!(first.block.handles.get_int_handle_value(0), 0);
        assert_eq!(first.block.versions.get_version(0), 0);

        let second = block_on(reader.materialize_columns(&[2], 8, 1))
            .unwrap()
            .unwrap();
        assert_eq!(second.block.length(), 1);
        assert!(second.block.columns[0].is_null(0));
        assert!(
            block_on(reader.materialize_columns(&[2], 8, usize::MAX))
                .unwrap()
                .is_none()
        );
        assert_eq!(reader.state(), ReaderState::Drained);
        assert_eq!(
            reader.mode(),
            LateMaterializationMode::VisibilityFirstWithoutFilter
        );
        assert_eq!(reader.stats().output_rows, 2);
        assert_eq!(reader.stats().gather_packs, 2);
        assert!(
            reader
                .stats()
                .deferred_decoded_bytes_by_column
                .contains_key(&2)
        );
        assert!(
            !reader
                .stats()
                .deferred_decoded_bytes_by_column
                .contains_key(&(HANDLE_COL_ID as i64))
        );
        assert!(
            !reader
                .stats()
                .deferred_decoded_bytes_by_column
                .contains_key(&(VERSION_COL_ID as i64))
        );
    }

    #[test]
    fn deferred_reader_supports_handle_version_and_zero_payload_projections() {
        let table_id = 42;
        let file = build_columnar_file(
            10,
            table_id,
            &[
                (1, 110, false),
                (1, 90, false),
                (2, 80, false),
                (3, 70, true),
            ],
            2,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let schema = handle_version_schema(table_id);
        let projected = vec![HANDLE_COL_ID as i64, VERSION_COL_ID as i64];
        let mut reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog.clone(),
                ScanRange::int(1, Some(4)),
                100,
                u64::MAX,
                schema.clone(),
                projected.clone(),
                None,
                None,
            ))
            .unwrap(),
        );
        let output = block_on(reader.materialize_columns(&projected, 8, usize::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(output.block.length(), 2);
        assert_eq!(output.block.handles.get_int_handle_value(0), 1);
        assert_eq!(output.block.versions.get_version(0), 90);
        assert_eq!(output.block.handles.get_int_handle_value(1), 2);
        assert_eq!(output.block.versions.get_version(1), 80);

        let mut count_only = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog,
                ScanRange::int(1, Some(4)),
                100,
                u64::MAX,
                schema,
                vec![],
                None,
                None,
            ))
            .unwrap(),
        );
        let output = block_on(count_only.materialize_columns(&[], 8, usize::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(output.block.length(), 2);
        assert!(
            count_only
                .stats()
                .deferred_decoded_bytes_by_column
                .is_empty()
        );
    }

    #[test]
    fn deferred_reader_uses_missing_column_defaults() {
        let table_id = 42;
        let file = build_columnar_file(10, table_id, &[(1, 100, false), (2, 100, false)], 1, 0);
        let catalog = catalog(table_id, vec![(0, file)]);
        let schema = new_schema(table_id, false);
        let mut reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog,
                ScanRange::int(1, Some(3)),
                100,
                u64::MAX,
                schema,
                vec![1, 2],
                None,
                None,
            ))
            .unwrap(),
        );
        let output = block_on(reader.materialize_columns(&[1, 2], 8, usize::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(output.block.length(), 2);
        assert!(output.block.columns[0].is_null(0));
        assert!(output.block.columns[1].is_null(0));
    }

    #[test]
    fn rough_check_is_post_mvcc_and_can_only_clear_visible_rows() {
        let table_id = 42;
        let file = build_payload_columnar_file(
            10,
            table_id,
            &[
                (1, 110, false, 1110, Some(b"invisible")),
                (1, 90, false, 190, Some(b"visible")),
                (2, 80, false, 280, Some(b"visible")),
            ],
            2,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let schema = new_schema(table_id, false);
        let reject_all = FilterOperator::new(FilterType::Or, vec![]);
        let reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog.clone(),
                ScanRange::int(1, Some(3)),
                100,
                u64::MAX,
                schema.clone(),
                vec![1, 2],
                None,
                Some(&reject_all),
            ))
            .unwrap(),
        );
        assert_eq!(reader.mvcc_rowset().selected_count(), 2);
        assert_eq!(reader.final_rowset().selected_count(), 0);
        assert_eq!(reader.stats().rough_check.input_packs, 2);
        assert_eq!(reader.stats().rough_check.rejected_packs, 2);
        assert_eq!(reader.stats().rough_check.rejected_rows, 2);

        let accept_all = FilterOperator::new(FilterType::And, vec![]);
        let reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog,
                ScanRange::int(1, Some(3)),
                100,
                u64::MAX,
                schema,
                vec![1, 2],
                None,
                Some(&accept_all),
            ))
            .unwrap(),
        );
        assert_eq!(reader.final_rowset().selected_count(), 2);
        assert_eq!(reader.stats().rough_check.accepted_packs, 2);
    }

    #[test]
    fn rough_check_rejects_only_definitely_non_matching_packs() {
        let table_id = 42;
        let file = build_payload_columnar_file(
            10,
            table_id,
            &[
                (1, 100, false, 10, Some(b"a")),
                (2, 100, false, 20, Some(b"b")),
                (3, 100, false, 100, Some(b"c")),
                (4, 100, false, 110, Some(b"d")),
            ],
            2,
            2,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let schema = new_schema(table_id, false);
        let partial = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![50_i64.to_le_bytes().to_vec()]),
        );
        let mut reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog,
                ScanRange::int(1, Some(5)),
                100,
                u64::MAX,
                schema,
                vec![1, 2],
                None,
                Some(&partial),
            ))
            .unwrap(),
        );
        assert_eq!(reader.mvcc_rowset().selected_count(), 4);
        assert_eq!(reader.final_rowset().selected_count(), 2);
        assert_eq!(reader.stats().rough_check.input_packs, 2);
        assert_eq!(reader.stats().rough_check.rejected_packs, 1);
        assert_eq!(reader.stats().rough_check.accepted_packs, 1);
        let output = block_on(reader.materialize_columns(&[1, 2], 8, usize::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(output.block.length(), 2);
        assert_eq!(
            output.block.columns[0].get_not_null_value(0),
            100_i64.to_le_bytes().as_slice()
        );
        assert_eq!(
            output.block.columns[0].get_not_null_value(1),
            110_i64.to_le_bytes().as_slice()
        );
    }

    #[test]
    fn deferred_reader_cancellation_is_fatal_between_runs() {
        let table_id = 42;
        let file = build_columnar_file(
            10,
            table_id,
            &[
                (1, 100, false),
                (2, 100, false),
                (3, 100, false),
                (4, 100, false),
            ],
            2,
            0,
        );
        let catalog = catalog(table_id, vec![(0, file)]);
        let schema = handle_version_schema(table_id);
        let projected = vec![HANDLE_COL_ID as i64];
        let mut reader = available(
            block_on(ColumnarLateMaterializationReader::prepare_projection_only(
                catalog,
                ScanRange::int(1, Some(5)),
                100,
                u64::MAX,
                schema,
                projected.clone(),
                None,
                None,
            ))
            .unwrap(),
        );
        let first = block_on(reader.materialize_columns(&projected, 2, usize::MAX))
            .unwrap()
            .unwrap();
        assert_eq!(first.block.length(), 2);
        let result = block_on(reader.materialize_columns_with_cancellation(
            &projected,
            2,
            usize::MAX,
            || true,
        ));
        let error = match result {
            Ok(_) => panic!("cancellation must fail the deferred reader"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("cancelled"));
        assert_eq!(reader.state(), ReaderState::Failed);
    }
}
