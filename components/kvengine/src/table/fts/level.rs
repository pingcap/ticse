// Copyright 2026 PingCAP, Inc.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
};

use anyhow::{Result, anyhow, bail};
use clara_fts::{IndexLayout, SingleFieldLayout};
use kvenginepb::fts::{
    FtsFieldLayout, FtsTrackedIndexMeta, FullTextAnalyzerType, FullTextIndexDef,
    FullTextIndexFieldOption,
};
use tantivy::schema::Field;

use super::{dedicated_file::EDedicatedFile, packed_file::PackedFile};
use crate::table::SnapVersion;

pub type TrackedFtsIndexMap =
    HashMap<i64 /* table_id */, HashMap<i64 /* index_id */, FtsTrackedIndexMeta>>;

pub fn fulltext_index_col_ids(index_def: &FullTextIndexDef) -> Vec<i64> {
    if !index_def.index_fields.is_empty() {
        index_def
            .index_fields
            .iter()
            .map(|field| field.col_id)
            .collect()
    } else if index_def.col_id != 0 {
        vec![index_def.col_id]
    } else {
        Vec::new()
    }
}

pub fn tracked_index_col_ids_for_layout(
    index_def: &FullTextIndexDef,
    field_layout: FtsFieldLayout,
) -> Vec<i64> {
    match field_layout {
        FtsFieldLayout::FtsFieldLayoutLegacyBody | FtsFieldLayout::FtsFieldLayoutUnspecified => {
            fulltext_index_col_ids(index_def)
                .into_iter()
                .take(1)
                .collect()
        }
        FtsFieldLayout::FtsFieldLayoutColIdString => fulltext_index_col_ids(index_def),
    }
}

fn normalize_tracked_col_ids(col_ids: &[i64], field_layout: FtsFieldLayout) {
    match field_layout {
        FtsFieldLayout::FtsFieldLayoutLegacyBody | FtsFieldLayout::FtsFieldLayoutUnspecified => {
            assert!(
                col_ids.len() <= 1,
                "legacy-body tracked index must contain at most one column, got {:?}",
                col_ids
            );
        }
        FtsFieldLayout::FtsFieldLayoutColIdString => {
            assert!(
                !col_ids.is_empty(),
                "col-id-string tracked index must contain at least one column"
            );
        }
    }
}

fn validate_tracked_col_ids(
    meta: &FtsTrackedIndexMeta,
    field_layout: FtsFieldLayout,
) -> Result<()> {
    match field_layout {
        FtsFieldLayout::FtsFieldLayoutLegacyBody | FtsFieldLayout::FtsFieldLayoutUnspecified => {
            if meta.get_col_ids().len() > 1 {
                bail!(
                    "legacy-body tracked index ({}, {}) has {} columns",
                    meta.get_table_id(),
                    meta.get_index_id(),
                    meta.get_col_ids().len()
                );
            }
        }
        FtsFieldLayout::FtsFieldLayoutColIdString => {
            if meta.get_col_ids().is_empty() {
                bail!(
                    "col-id-string tracked index ({}, {}) requires at least 1 column",
                    meta.get_table_id(),
                    meta.get_index_id(),
                );
            }
        }
    }
    Ok(())
}

pub fn new_tracked_index_meta(
    table_id: i64,
    index_id: i64,
    col_ids: Vec<i64>,
    mut field_layout: FtsFieldLayout,
) -> FtsTrackedIndexMeta {
    if field_layout == FtsFieldLayout::FtsFieldLayoutUnspecified {
        assert!(col_ids.len() <= 1);
        field_layout = FtsFieldLayout::FtsFieldLayoutLegacyBody;
    }
    normalize_tracked_col_ids(&col_ids, field_layout);
    let mut meta = FtsTrackedIndexMeta::new();
    meta.set_table_id(table_id);
    meta.set_index_id(index_id);
    meta.set_col_ids(col_ids);
    meta.set_field_layout(field_layout);
    meta
}

pub fn new_legacy_tracked_index_meta(table_id: i64, index_id: i64) -> FtsTrackedIndexMeta {
    new_tracked_index_meta(
        table_id,
        index_id,
        Vec::new(),
        FtsFieldLayout::FtsFieldLayoutLegacyBody,
    )
}

pub fn tracked_index_meta_from_index_def(
    table_id: i64,
    index_def: &FullTextIndexDef,
    field_layout: FtsFieldLayout,
) -> FtsTrackedIndexMeta {
    new_tracked_index_meta(
        table_id,
        index_def.get_index_id(),
        tracked_index_col_ids_for_layout(index_def, field_layout),
        field_layout,
    )
}

pub fn tracked_index_col_ids_from_meta_or_index_def(
    meta: &FtsTrackedIndexMeta,
    index_def: &FullTextIndexDef,
) -> Vec<i64> {
    if meta.get_col_ids().is_empty() {
        tracked_index_col_ids_for_layout(index_def, meta.get_field_layout())
    } else {
        meta.get_col_ids().to_vec()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TrackedIndexLayout {
    /// Tracked column ids retained for legacy metadata compatibility.
    pub col_ids: Vec<i64>,
    pub field_layout: FtsFieldLayout,
    /// Source SQL column id for each physical Tantivy field.
    pub field_col_ids: Vec<i64>,
    /// Proto field options in physical Tantivy field order. Legacy layouts
    /// leave this empty.
    pub field_options: Vec<FullTextIndexFieldOption>,
    pub index_layout: IndexLayout,
}

impl TrackedIndexLayout {
    pub fn physical_col_ids(&self) -> &[i64] {
        match self.field_layout {
            FtsFieldLayout::FtsFieldLayoutLegacyBody
            | FtsFieldLayout::FtsFieldLayoutUnspecified => &self.col_ids,
            FtsFieldLayout::FtsFieldLayoutColIdString => &self.field_col_ids,
        }
    }

    pub fn resolve_physical_col_ids<'a>(&'a self, index_def: &FullTextIndexDef) -> Cow<'a, [i64]> {
        let col_ids = self.physical_col_ids();
        if col_ids.is_empty() {
            Cow::Owned(tracked_index_col_ids_for_layout(
                index_def,
                self.field_layout,
            ))
        } else {
            Cow::Borrowed(col_ids)
        }
    }

    pub fn field_option(&self, field_idx: usize) -> Result<&FullTextIndexFieldOption> {
        self.field_options.get(field_idx).ok_or_else(|| {
            anyhow!(
                "FTS physical field {} is missing its index field option",
                field_idx
            )
        })
    }

    pub fn writer_tokenizer<'a>(&self, legacy_parser_type: &'a str) -> Result<&'a str> {
        match self.field_layout {
            FtsFieldLayout::FtsFieldLayoutLegacyBody
            | FtsFieldLayout::FtsFieldLayoutUnspecified => Ok(legacy_parser_type),
            FtsFieldLayout::FtsFieldLayoutColIdString => {
                analyzer_type_name(bm25_analyzer_type(&self.field_options)?)
            }
        }
    }

    pub fn select_field_layout(&self, query_col_id: i64) -> Result<SingleFieldLayout> {
        match self.field_layout {
            FtsFieldLayout::FtsFieldLayoutLegacyBody
            | FtsFieldLayout::FtsFieldLayoutUnspecified => self
                .index_layout
                .first_text_field()
                .cloned()
                .ok_or_else(|| anyhow!("legacy FTS layout has no text field")),
            FtsFieldLayout::FtsFieldLayoutColIdString => self
                .index_layout
                .fields()
                .iter()
                .enumerate()
                .find(|(field_idx, field)| {
                    field.is_text() && self.field_col_ids.get(*field_idx) == Some(&query_col_id)
                })
                .map(|(_, field)| field.clone())
                .ok_or_else(|| {
                    anyhow!(
                        "query column {} is not tracked by index columns {:?}",
                        query_col_id,
                        self.col_ids
                    )
                }),
        }
    }
}

fn bm25_analyzer_type(field_options: &[FullTextIndexFieldOption]) -> Result<FullTextAnalyzerType> {
    let mut bm25_analyzer = None;
    for option in field_options {
        if !option.get_enable_bm25() {
            continue;
        }
        let analyzer = option.get_analyzer_type();
        if let Some(existing) = bm25_analyzer {
            if existing != analyzer {
                bail!(
                    "inconsistent BM25 analyzers {:?} and {:?}; per-field text analyzers are not supported",
                    existing,
                    analyzer
                );
            }
        } else {
            bm25_analyzer = Some(analyzer);
        }
    }
    bm25_analyzer.ok_or_else(|| anyhow!("FTS index layout must contain at least one BM25 field"))
}

fn analyzer_type_name(analyzer: FullTextAnalyzerType) -> Result<&'static str> {
    match analyzer {
        FullTextAnalyzerType::FtsAnalyzerExactValueV1 => Ok("EXACT_VALUE_V1"),
        FullTextAnalyzerType::FtsAnalyzerStandardV1 => Ok("STANDARD_V1"),
        FullTextAnalyzerType::FtsAnalyzerMultilingualV1 => Ok("MULTILINGUAL_V1"),
        FullTextAnalyzerType::FtsAnalyzerNgramV1 => Ok("NGRAM_V1"),
        FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => Ok("PATH_HIERARCHY_V1"),
        FullTextAnalyzerType::FtsAnalyzerUnspecified => {
            bail!("BM25 field requires a specified analyzer")
        }
    }
}

fn build_index_layout(
    field_layout: FtsFieldLayout,
    index_def: Option<&FullTextIndexDef>,
) -> Result<(Vec<i64>, Vec<FullTextIndexFieldOption>, IndexLayout)> {
    let mut field_col_ids = Vec::new();
    let mut field_options = Vec::new();
    let mut fields = Vec::new();
    match field_layout {
        FtsFieldLayout::FtsFieldLayoutLegacyBody | FtsFieldLayout::FtsFieldLayoutUnspecified => {
            fields.push(SingleFieldLayout::new_with_field(
                Field::from_field_id(0),
                "body",
            ));
        }
        FtsFieldLayout::FtsFieldLayoutColIdString => {
            let Some(index_def) = index_def.filter(|index_def| !index_def.index_fields.is_empty())
            else {
                bail!("col-id-string FTS layout requires non-empty index_fields");
            };
            let mut bm25_col_ids = HashSet::new();
            let mut non_bm25_fields = HashSet::new();
            for index_field in index_def.get_index_fields() {
                let col_id = index_field.get_col_id();
                let option = index_field.get_index_field_option();
                let analyzer_type = option.get_analyzer_type();
                let field = Field::from_field_id(fields.len() as u32);
                field_col_ids.push(col_id);
                field_options.push(option.clone());
                if option.get_enable_bm25() {
                    if !bm25_col_ids.insert(col_id) {
                        bail!(
                            "multiple BM25 fields for column {} require explicit query field routing",
                            col_id
                        );
                    }
                    fields.push(SingleFieldLayout::new_text_with_field(
                        field,
                        col_id.to_string(),
                        true,
                    ));
                    continue;
                }

                let field_name = match analyzer_type {
                    FullTextAnalyzerType::FtsAnalyzerExactValueV1 => {
                        format!("{col_id}_exact_value_v1")
                    }
                    FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1 => {
                        if option.get_path_hierarchy().get_delimiter().is_empty() {
                            bail!(
                                "path hierarchy FTS field column {} requires a non-empty delimiter",
                                col_id
                            );
                        }
                        format!("{col_id}_path_hierarchy_v1")
                    }
                    analyzer => {
                        bail!(
                            "non-BM25 FTS field column {} has unsupported analyzer {:?}",
                            col_id,
                            analyzer
                        );
                    }
                };
                if !non_bm25_fields.insert((col_id, analyzer_type as i32)) {
                    bail!(
                        "duplicate non-BM25 FTS field for column {} and analyzer {:?}",
                        col_id,
                        analyzer_type
                    );
                }
                fields.push(SingleFieldLayout::new_bytes_with_field(field, field_name));
            }
            bm25_analyzer_type(&field_options)?;
        }
    }
    Ok((field_col_ids, field_options, IndexLayout::new(fields)))
}

pub fn tracked_index_layout_from_tracked_meta(
    meta: &FtsTrackedIndexMeta,
) -> Result<TrackedIndexLayout> {
    validate_tracked_col_ids(meta, meta.get_field_layout())?;
    let (field_col_ids, field_options, index_layout) =
        build_index_layout(meta.get_field_layout(), None)?;
    Ok(TrackedIndexLayout {
        col_ids: meta.get_col_ids().to_vec(),
        field_layout: meta.get_field_layout(),
        field_col_ids,
        field_options,
        index_layout,
    })
}

pub fn tracked_index_layout_from_tracked_meta_and_index_def(
    meta: &FtsTrackedIndexMeta,
    index_def: &FullTextIndexDef,
) -> Result<TrackedIndexLayout> {
    let col_ids = match meta.get_field_layout() {
        FtsFieldLayout::FtsFieldLayoutLegacyBody | FtsFieldLayout::FtsFieldLayoutUnspecified => {
            validate_tracked_col_ids(meta, meta.get_field_layout())?;
            tracked_index_col_ids_from_meta_or_index_def(meta, index_def)
        }
        FtsFieldLayout::FtsFieldLayoutColIdString => fulltext_index_col_ids(index_def),
    };
    let (field_col_ids, field_options, index_layout) =
        build_index_layout(meta.get_field_layout(), Some(index_def))?;
    Ok(TrackedIndexLayout {
        col_ids,
        field_layout: meta.get_field_layout(),
        field_col_ids,
        field_options,
        index_layout,
    })
}

/// Management structure for FTS files across all levels
#[derive(Clone, Default)]
pub struct FtsLevels {
    tracked_indexes: TrackedFtsIndexMap,

    /// Incremental processing boundary: all L0 data <= this version has been
    /// processed. This enables clean separation between historical and
    /// incremental processing. This is a watermark and never moves backwards.
    pub l0_snap_version: SnapVersion,
    /// Columnar L0 ids that still need incremental processing. This is mainly
    /// used after region merge when `l0_snap_version` has been advanced to the
    /// max of source/target, but some L0s are still unprocessed.
    pending_columnar_l0_ids: Vec<u64>,

    l0: Vec<PackedFile>,                        // Order by snap_version ascending
    l1: Vec<PackedFile>,                        // Order by smallest_lp_key ascending
    l2: BTreeMap<Vec<u8>, Vec<EDedicatedFile>>, // Grouped by LP key
}

impl std::fmt::Debug for FtsLevels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FtsLevels")
            .field("tracked_indexes", &self.tracked_indexes)
            .field("l0_snap_version", &self.l0_snap_version)
            .field("pending_columnar_l0_ids", &self.pending_columnar_l0_ids)
            .field_with("l0", |f| {
                let mut list = f.debug_list();
                for file in &self.l0 {
                    list.entry_with(|f| {
                        write!(f, "{} @{}", file.id(), file.props().get_snap_version())
                    });
                }
                list.finish()
            })
            .field_with("l1", |f| {
                let mut list = f.debug_list();
                for file in &self.l1 {
                    list.entry_with(|f| {
                        write!(
                            f,
                            "{} [{}, {}]",
                            file.id(),
                            hex::encode(file.props().get_smallest_lp_key()),
                            hex::encode(file.props().get_largest_lp_key())
                        )
                    });
                }
                list.finish()
            })
            .field_with("l2", |f| {
                let mut map = f.debug_map();
                for (lp_key, files) in &self.l2 {
                    map.entry(
                        &hex::encode(lp_key),
                        &files.iter().map(|file| file.id()).collect::<Vec<u64>>(),
                    );
                }
                map.finish()
            })
            .finish()
    }
}

impl FtsLevels {
    /// Use this function to modify the L0 files.
    /// After modification, snap_version will be updated accordingly
    /// (advance only).
    pub fn mut_l0(&mut self, f: impl FnOnce(&mut Vec<PackedFile>)) {
        f(&mut self.l0);
        self.l0.sort_by(|a, b| {
            a.props()
                .get_snap_version()
                .cmp(&b.props().get_snap_version())
        });

        // We only advance l0_snap_version and never move it backwards, because
        // l0_snap_version is a watermark for incremental indexing - what has
        // already been indexed should not be indexed again.
        // When new L0 files are added, l0_snap_version will be advanced.
        // When L0 files are removed, l0_snap_version remains unchanged.
        if let Some(new_version) = self
            .l0
            .last()
            .map(|file| file.props().get_snap_version().into())
        {
            if new_version > self.l0_snap_version {
                self.l0_snap_version = new_version;
            }
        }
    }

    /// Use this function to set the pending L0 ids that need additional
    /// incremental processing. Normally these are L0 files with
    /// snap_version <= l0_snap_version.
    pub fn mut_pending_columnar_l0_ids(&mut self, f: impl FnOnce(&mut Vec<u64>)) {
        f(&mut self.pending_columnar_l0_ids);
        self.pending_columnar_l0_ids.sort_unstable();
        self.pending_columnar_l0_ids.dedup();
    }

    /// Get the pending L0 ids that need additional incremental processing.
    pub fn pending_columnar_l0_ids(&self) -> &[u64] {
        &self.pending_columnar_l0_ids
    }

    /// Use this function to modify the L1 files.
    pub fn mut_l1(&mut self, f: impl FnOnce(&mut Vec<PackedFile>)) {
        f(&mut self.l1);
        // Sort by smallest_lp_key first, then by smallest_key when lp_key is the same
        self.l1.sort_by(|a, b| {
            (
                a.props().get_smallest_lp_key(),
                a.props().get_smallest_key(),
            )
                .cmp(&(
                    b.props().get_smallest_lp_key(),
                    b.props().get_smallest_key(),
                ))
        });
        // Check that L1 files do not have invalid overlaps after modification.
        // LP key overlap is allowed temporarily, but key ranges must be ordered
        // properly. The l1 files with overlapping lp key will be compacted
        // later.
        for w in self.l1.windows(2) {
            let (prev, curr) = (&w[0], &w[1]);
            let (prev_props, curr_props) = (prev.props(), curr.props());
            let has_invalid_overlap = (
                prev_props.get_largest_lp_key(),
                prev_props.get_biggest_key(),
            ) > (
                curr_props.get_smallest_lp_key(),
                curr_props.get_smallest_key(),
            );
            debug_assert!(
                !has_invalid_overlap,
                "Overlapping L1 files after modification: id={} [lp: {}, {}] [key: {}, {}] \
                 overlap id={} [lp: {}, {}] [key: {}, {}]",
                prev.id(),
                hex::encode(prev_props.get_smallest_lp_key()),
                hex::encode(prev_props.get_largest_lp_key()),
                hex::encode(prev_props.get_smallest_key()),
                hex::encode(prev_props.get_biggest_key()),
                curr.id(),
                hex::encode(curr_props.get_smallest_lp_key()),
                hex::encode(curr_props.get_largest_lp_key()),
                hex::encode(curr_props.get_smallest_key()),
                hex::encode(curr_props.get_biggest_key()),
            );
        }
    }

    pub fn l0(&self) -> &[PackedFile] {
        &self.l0
    }

    pub fn l1(&self) -> &[PackedFile] {
        &self.l1
    }

    pub fn l2(&self) -> &BTreeMap<Vec<u8>, Vec<EDedicatedFile>> {
        &self.l2
    }

    /// Inserts multiple new L2 files into the levels structure.
    pub fn insert_l2_files(&mut self, files: impl IntoIterator<Item = EDedicatedFile>) {
        let mut touched_lps = HashSet::new();
        for file in files.into_iter() {
            let lp_key = file.props().get_lp_key();
            touched_lps.insert(lp_key.to_vec());
            let files_in_lp = self.l2.entry(lp_key.to_vec()).or_default();
            files_in_lp.push(file);
        }
        for lp_key in touched_lps {
            self.l2.get_mut(&lp_key).unwrap().sort_by_key(|f| f.id());
        }
    }

    /// Inserts a new L2 file into the levels structure.
    pub fn insert_l2_file(&mut self, file: EDedicatedFile) {
        self.insert_l2_files(std::iter::once(file));
    }

    /// Removes multiple L2 files from the levels structure.
    pub fn remove_l2_files(&mut self, file_ids: impl IntoIterator<Item = u64>) {
        let id_set = file_ids.into_iter().collect::<HashSet<u64>>();
        for files in self.l2.values_mut() {
            files.retain(|file| !id_set.contains(&file.id()));
        }
        self.l2.retain(|_, files| !files.is_empty());
    }

    /// Removes a specific L2 file from the levels structure.
    pub fn remove_l2_file(&mut self, file_id: u64) {
        self.remove_l2_files(std::iter::once(file_id));
    }

    /// Check if a specific index is tracked.
    pub fn has_tracked_index(&self, table_id: i64, index_id: i64) -> bool {
        self.tracked_indexes
            .get(&table_id)
            .is_some_and(|indexes| indexes.contains_key(&index_id))
    }

    /// Add a new FTS index for tracking.
    pub fn track_index(&mut self, table_id: i64, index_id: i64) {
        self.track_legacy_index(table_id, index_id);
    }

    /// Add a legacy single-field FTS index for tracking.
    pub fn track_legacy_index(&mut self, table_id: i64, index_id: i64) {
        if self.has_tracked_index(table_id, index_id) {
            return;
        }
        self.track_index_meta(
            table_id,
            index_id,
            new_legacy_tracked_index_meta(table_id, index_id),
        );
    }

    /// Add a new FTS index metadata entry for tracking.
    pub fn track_index_meta(&mut self, table_id: i64, index_id: i64, meta: FtsTrackedIndexMeta) {
        let mut meta = meta;
        meta.set_table_id(table_id);
        meta.set_index_id(index_id);

        let indexes = self.tracked_indexes.entry(table_id).or_default();
        match indexes.get_mut(&index_id) {
            Some(existing) => {
                if existing.get_field_layout() == FtsFieldLayout::FtsFieldLayoutUnspecified
                    || (existing.get_col_ids().is_empty() && !meta.get_col_ids().is_empty())
                {
                    existing.set_field_layout(meta.get_field_layout());
                }
                if existing.get_col_ids().is_empty() && !meta.get_col_ids().is_empty() {
                    existing.set_col_ids(meta.get_col_ids().to_vec());
                } else if existing.get_col_ids() != meta.get_col_ids()
                    || existing.get_field_layout() != meta.get_field_layout()
                {
                    debug_assert!(
                        false,
                        "tracked FTS metadata changed in place for ({}, {}): {:?} -> {:?}",
                        table_id, index_id, existing, meta,
                    );
                    *existing = meta;
                }
            }
            None => {
                indexes.insert(index_id, meta);
            }
        }
    }

    /// Try to hydrate missing tracked column ids from the latest schema file.
    pub fn track_missing_fts_col_ids(
        &mut self,
        schema_file: Option<&crate::table::schema_file::SchemaFile>,
    ) {
        let Some(schema_file) = schema_file else {
            return;
        };
        for (&table_id, indexes) in &mut self.tracked_indexes {
            let Some(schema) = schema_file.get_table(table_id) else {
                continue;
            };
            for meta in indexes.values_mut() {
                if !meta.get_col_ids().is_empty() {
                    continue;
                }
                let Some(index_def) = schema
                    .fulltext_indexes
                    .iter()
                    .find(|index_def| index_def.get_index_id() == meta.get_index_id())
                else {
                    continue;
                };
                meta.set_col_ids(tracked_index_col_ids_for_layout(
                    index_def,
                    meta.get_field_layout(),
                ));
            }
        }
    }

    /// Get tracked metadata for a specific index.
    pub fn tracked_index_meta(&self, table_id: i64, index_id: i64) -> Option<&FtsTrackedIndexMeta> {
        self.tracked_indexes.get(&table_id)?.get(&index_id)
    }

    /// Remove an FTS index from tracking.
    pub fn untrack_index(&mut self, table_id: i64, index_id: i64) {
        let Some(indexes) = self.tracked_indexes.get_mut(&table_id) else {
            return;
        };
        indexes.remove(&index_id);
        if indexes.is_empty() {
            self.tracked_indexes.remove(&table_id);
        }
        if self.tracked_indexes.is_empty() {
            self.pending_columnar_l0_ids.clear();
        }
    }

    /// Iterator over tracked indexes.
    pub fn iter_tracked_indexes(
        &self,
    ) -> impl Iterator<Item = (&i64, &HashMap<i64, FtsTrackedIndexMeta>)> {
        self.tracked_indexes.iter()
    }

    /// Iterator over tracked index metadata.
    pub fn iter_tracked_index_metas(
        &self,
    ) -> impl Iterator<Item = (&i64, &i64, &FtsTrackedIndexMeta)> {
        self.tracked_indexes.iter().flat_map(|(table_id, indexes)| {
            indexes
                .iter()
                .map(move |(index_id, meta)| (table_id, index_id, meta))
        })
    }

    /// Reference to tracked indexes.
    pub fn tracked_indexes_ref(&self) -> &TrackedFtsIndexMap {
        &self.tracked_indexes
    }

    /// Check if incremental indexing is needed.
    pub fn needs_delta_indexing(&self, max_columnar_l0_version: SnapVersion) -> bool {
        !self.tracked_indexes.is_empty()
            && (max_columnar_l0_version > self.l0_snap_version
                || !self.pending_columnar_l0_ids.is_empty())
    }

    /// Check if the FTS levels are empty.
    pub fn is_empty(&self) -> bool {
        self.tracked_indexes.is_empty()
    }

    /// Returns whether a columnar L0 file is already covered by the current FTS
    /// index.
    ///
    /// A columnar L0 is considered tracked when:
    /// - Its `snap_version` is **not newer** than the incremental watermark
    ///   `l0_snap_version`; and
    /// - Its `file_id` is **not** listed in `pending_l0_ids` (used after region
    ///   merge when the watermark may have advanced beyond some unprocessed
    ///   files).
    pub fn is_columnar_l0_tracked(&self, file_id: u64, snap_version: SnapVersion) -> bool {
        if snap_version > self.l0_snap_version {
            return false;
        }
        if self.pending_columnar_l0_ids.is_empty() {
            return true;
        }
        self.pending_columnar_l0_ids
            .binary_search(&file_id)
            .is_err()
    }

    /// Returns all tracked FTS file IDs grouped by level.
    /// The first entry contains L0 IDs, the second contains L1 IDs.
    pub fn get_all_file_ids(&self) -> [Vec<u64>; 3] {
        [
            self.l0.iter().map(|file| file.id()).collect(),
            self.l1.iter().map(|file| file.id()).collect(),
            self.l2
                .values()
                .flat_map(|files| files.iter())
                .map(|file| file.id())
                .collect(),
        ]
    }

    /// Retain only FTS indexes for tables that are still active.
    /// This cleans up index tracking for dropped tables and removes FTS files
    /// that no longer have active data.
    pub fn retain_for_tables(&mut self, active_table_ids: &[i64], columnar_l0_file_ids: &[u64]) {
        let active_set: HashSet<i64> = active_table_ids.iter().copied().collect();

        // Clean up tracked indexes
        self.tracked_indexes
            .retain(|table_id, _| active_set.contains(table_id));

        // Clean up L0/L1/L2 files that belong to dropped tables
        self.l0.retain(|l0_file| {
            active_table_ids
                .iter()
                .any(|&table_id| l0_file.has_table(table_id))
        });
        self.l1.retain(|file| {
            active_table_ids
                .iter()
                .any(|&table_id| file.has_table(table_id))
        });
        self.l2.retain(|_, files| {
            files.retain(|file| active_table_ids.contains(&file.props().get_table_id()));
            !files.is_empty()
        });

        // Cleanup pending columnar L0 IDs according to latest columnar L0 files
        if active_set.is_empty() || self.tracked_indexes.is_empty() {
            self.pending_columnar_l0_ids.clear();
        } else {
            let l0_id_set: HashSet<u64> = columnar_l0_file_ids.iter().copied().collect();
            self.mut_pending_columnar_l0_ids(|ids| ids.retain(|id| l0_id_set.contains(id)));
        }
    }

    /// Returns file IDs for L1/L2 files that are no longer covered by any
    /// tracked index.
    pub fn collect_cleanup_candidates(&self) -> (Vec<u64>, Vec<u64>) {
        let tracked: HashSet<(i64, i64)> = self
            .iter_tracked_indexes()
            .flat_map(|(table_id, indexes)| {
                indexes.keys().map(move |index_id| (*table_id, *index_id))
            })
            .collect();
        if tracked.is_empty() {
            // No indexes are tracked (e.g. all FTS indexes were dropped). In this case,
            // all remaining FTS files are obsolete.
            let l1_remove = self.l1.iter().map(|file| file.id()).collect();
            let l2_remove = self
                .l2
                .values()
                .flat_map(|files| files.iter().map(|file| file.id()))
                .collect();
            return (l1_remove, l2_remove);
        }

        let mut l1_remove = Vec::new();
        for file in &self.l1 {
            if should_remove_l1(file, &tracked) {
                l1_remove.push(file.id());
            }
        }

        let mut l2_remove = Vec::new();
        for files in self.l2.values() {
            for file in files {
                let props = file.props();
                let pair = (props.get_table_id(), props.get_index_id());
                if !tracked.contains(&pair) {
                    l2_remove.push(file.id());
                }
            }
        }

        (l1_remove, l2_remove)
    }
}

fn should_remove_l1(file: &PackedFile, tracked: &HashSet<(i64, i64)>) -> bool {
    let props = file.props();
    debug_assert!(
        props.has_smallest_table_index() && props.has_largest_table_index(),
        "L1 file {} missing table/index bounds",
        file.id()
    );
    let smallest = props.get_smallest_table_index();
    let largest = props.get_largest_table_index();
    let min_pair = (smallest.get_table_id(), smallest.get_index_id());
    let max_pair = (largest.get_table_id(), largest.get_index_id());
    !tracked
        .iter()
        .any(|pair| *pair >= min_pair && *pair <= max_pair)
}

#[cfg(test)]
mod tests {
    use kvenginepb::fts::FullTextIndexFieldDef;

    use super::*;

    fn push_field(
        index_def: &mut FullTextIndexDef,
        col_id: i64,
        analyzer: FullTextAnalyzerType,
        enable_bm25: bool,
        delimiter: Option<&str>,
    ) {
        let mut option = kvenginepb::fts::FullTextIndexFieldOption::new();
        option.set_analyzer_type(analyzer);
        option.set_enable_bm25(enable_bm25);
        if let Some(delimiter) = delimiter {
            let mut path = kvenginepb::fts::PathHierarchyOption::new();
            path.set_delimiter(delimiter.to_string());
            option.set_path_hierarchy(path);
        }
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        field.set_index_field_option(option);
        index_def.mut_index_fields().push(field);
    }

    #[test]
    fn test_tracked_index_layout_from_tracked_meta_accepts_only_legacy_layout() {
        let legacy_meta = new_legacy_tracked_index_meta(11, 7);
        let legacy_layout = tracked_index_layout_from_tracked_meta(&legacy_meta).unwrap();
        assert_eq!(
            legacy_layout.index_layout.first_field().field_name(),
            "body"
        );
        assert_eq!(
            legacy_layout.select_field_layout(101).unwrap().field_name(),
            "body"
        );

        let col_id_string_meta =
            new_tracked_index_meta(11, 8, vec![101], FtsFieldLayout::FtsFieldLayoutColIdString);
        let err = tracked_index_layout_from_tracked_meta(&col_id_string_meta).unwrap_err();
        assert!(
            err.to_string()
                .contains("col-id-string FTS layout requires non-empty index_fields")
        );

        let err = tracked_index_layout_from_tracked_meta_and_index_def(
            &col_id_string_meta,
            &FullTextIndexDef::new(),
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("col-id-string FTS layout requires non-empty index_fields")
        );
    }

    #[test]
    fn test_fulltext_index_col_ids_uses_index_fields() {
        let mut index_def = FullTextIndexDef::new();
        index_def.set_col_id(7);
        let mut first_field = FullTextIndexFieldDef::new();
        first_field.set_col_id(11);
        index_def.mut_index_fields().push(first_field);
        let mut second_field = FullTextIndexFieldDef::new();
        second_field.set_col_id(13);
        index_def.mut_index_fields().push(second_field);

        assert_eq!(fulltext_index_col_ids(&index_def), vec![11, 13]);
    }

    #[test]
    fn test_fulltext_index_col_ids_falls_back_to_legacy_col_id() {
        let mut index_def = FullTextIndexDef::new();
        index_def.set_col_id(7);

        assert_eq!(fulltext_index_col_ids(&index_def), vec![7]);
    }

    #[test]
    fn test_index_layout_uses_index_fields_as_physical_schema() {
        let mut index_def = FullTextIndexDef::new();
        index_def.set_index_id(8);
        push_field(
            &mut index_def,
            101,
            FullTextAnalyzerType::FtsAnalyzerMultilingualV1,
            true,
            None,
        );
        push_field(
            &mut index_def,
            202,
            FullTextAnalyzerType::FtsAnalyzerExactValueV1,
            false,
            None,
        );
        push_field(
            &mut index_def,
            202,
            FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1,
            false,
            Some("/"),
        );

        let meta = new_tracked_index_meta(
            11,
            index_def.get_index_id(),
            vec![999],
            FtsFieldLayout::FtsFieldLayoutColIdString,
        );
        assert_eq!(meta.get_col_ids(), &[999]);
        let layout =
            tracked_index_layout_from_tracked_meta_and_index_def(&meta, &index_def).unwrap();

        assert_eq!(layout.col_ids, vec![101, 202, 202]);
        assert_eq!(layout.field_col_ids, vec![101, 202, 202]);
        assert_eq!(layout.physical_col_ids(), &[101, 202, 202]);
        assert_eq!(
            layout.select_field_layout(101).unwrap().field().field_id(),
            0
        );
        assert!(layout.index_layout.fields()[0].is_text());
        assert!(layout.index_layout.fields()[0].enable_bm25());
        assert!(layout.index_layout.fields()[1].is_bytes());
        assert!(layout.index_layout.fields()[2].is_bytes());
        assert_eq!(layout.field_options.len(), 3);
        assert_eq!(
            layout.field_options[1].get_analyzer_type(),
            FullTextAnalyzerType::FtsAnalyzerExactValueV1
        );
        assert_eq!(
            layout.field_options[2].get_analyzer_type(),
            FullTextAnalyzerType::FtsAnalyzerPathHierarchyV1
        );
        assert_eq!(
            layout.field_options[2].get_path_hierarchy().get_delimiter(),
            "/"
        );
    }

    #[test]
    fn test_new_layout_writer_tokenizer_comes_from_bm25_field() {
        let mut index_def = FullTextIndexDef::new();
        index_def.set_index_id(8);
        index_def.set_parser_type("EXACT_VALUE_V1".to_string());
        push_field(
            &mut index_def,
            101,
            FullTextAnalyzerType::FtsAnalyzerExactValueV1,
            false,
            None,
        );
        push_field(
            &mut index_def,
            202,
            FullTextAnalyzerType::FtsAnalyzerMultilingualV1,
            true,
            None,
        );
        let meta = new_tracked_index_meta(
            11,
            index_def.get_index_id(),
            vec![101, 202],
            FtsFieldLayout::FtsFieldLayoutColIdString,
        );

        let layout =
            tracked_index_layout_from_tracked_meta_and_index_def(&meta, &index_def).unwrap();

        assert_eq!(
            layout
                .writer_tokenizer(index_def.get_parser_type())
                .unwrap(),
            "MULTILINGUAL_V1"
        );
    }

    #[test]
    fn test_new_layout_rejects_inconsistent_bm25_analyzers() {
        let mut index_def = FullTextIndexDef::new();
        index_def.set_index_id(8);
        push_field(
            &mut index_def,
            101,
            FullTextAnalyzerType::FtsAnalyzerStandardV1,
            true,
            None,
        );
        push_field(
            &mut index_def,
            202,
            FullTextAnalyzerType::FtsAnalyzerMultilingualV1,
            true,
            None,
        );
        let meta = new_tracked_index_meta(
            11,
            index_def.get_index_id(),
            vec![101, 202],
            FtsFieldLayout::FtsFieldLayoutColIdString,
        );

        let err =
            tracked_index_layout_from_tracked_meta_and_index_def(&meta, &index_def).unwrap_err();

        assert!(err.to_string().contains("inconsistent BM25 analyzers"));
    }

    #[test]
    fn test_legacy_layout_writer_tokenizer_uses_parser_type() {
        let layout =
            tracked_index_layout_from_tracked_meta(&new_legacy_tracked_index_meta(11, 8)).unwrap();
        let mut index_def = FullTextIndexDef::new();
        index_def.set_col_id(101);

        assert_eq!(
            layout.writer_tokenizer("STANDARD_V1").unwrap(),
            "STANDARD_V1"
        );
        assert_eq!(layout.resolve_physical_col_ids(&index_def).as_ref(), &[101]);
    }
}
