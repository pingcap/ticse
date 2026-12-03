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

use std::{cmp::Reverse, marker::PhantomData, sync::Arc};

use anyhow::Result;
use bytes::Bytes;
use clara_fts::{IndexReader as ClaraIndexReader, Query};
use futures::stream::{FuturesUnordered, TryStreamExt};
use tidb_query_datatype::codec::table::{
    ID_LEN, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, TABLE_PREFIX_LEN,
};

use crate::table::fts::{
    compact::lp_key,
    dedicated_file::{DedicatedFile, EDedicatedFile, HBlockAccessor, HandlePosition},
    delta_cache::FtsDeltaSource,
    iter::{PkReader, PkType},
    level::FtsLevels,
    packed_file::{PackedFile, PackedFileLp},
};

pub struct FtsIndexReader<Pk: PkType> {
    levels: Arc<FtsLevels>,
    table_id: i64,
    read_ts: u64,
    index_layout: clara_fts::IndexLayout,

    start_pk: Option<Bytes>, // Inclusive
    end_pk: Option<Bytes>,   // Exclusive
    query: Query,

    lp_key: [u8; 16],

    _marker: PhantomData<Pk>,
}

impl<Pk: PkType> FtsIndexReader<Pk> {
    pub fn new(
        levels: Arc<FtsLevels>,
        table_id: i64,
        read_ts: u64,
        start_pk: Option<Bytes>,
        end_pk: Option<Bytes>,
        query: Query,
    ) -> Self {
        Self::new_with_layout(
            levels,
            table_id,
            read_ts,
            start_pk,
            end_pk,
            query,
            clara_fts::IndexLayout::legacy_body(),
        )
    }

    pub fn new_with_layout(
        levels: Arc<FtsLevels>,
        table_id: i64,
        read_ts: u64,
        start_pk: Option<Bytes>,
        end_pk: Option<Bytes>,
        query: Query,
        index_layout: clara_fts::IndexLayout,
    ) -> Self {
        Self {
            lp_key: lp_key(table_id, query.info().get_index_id()),
            levels,
            table_id,
            read_ts,
            index_layout,
            start_pk,
            end_pk,
            query,

            _marker: PhantomData,
        }
    }

    /// Searches both the official FTS levels and additional in-memory delta
    /// sources.
    ///
    /// Delta sources must be immutable sources that implement the same MVCC
    /// conflict resolution semantics as packed/dedicated files (via
    /// `has_newer_version` on their packed LP metadata).
    pub async fn search(&self, delta_sources: &[FtsDeltaSource]) -> Result<Vec<Hit>> {
        Ok(self.search_batch(delta_sources).await?.into_hits())
    }

    pub(super) async fn search_batch(
        &self,
        delta_sources: &[FtsDeltaSource],
    ) -> Result<HitBatch<Pk>> {
        let mut sources = self.collect_stable_sources().await?;
        for delta in delta_sources {
            delta
                .entry
                .index_reader()
                .validate_index_layout(&self.index_layout)?;
            let lp = delta.entry.lp().as_pk::<Pk>()?.clone();
            sources.push(SearchSource {
                reader: Arc::clone(delta.entry.index_reader()),
                lp: SourceLp::Packed(lp),
                level: 0,
                seq: delta.seq,
            });
        }
        sources.sort_unstable_by_key(|s| (s.level, Reverse(s.seq)));

        // Prepare global BM25 statistics so that scores from different Tantivy
        // indexes are on the same scale and can be compared directly.
        if !sources.is_empty()
            && self.query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore
            && self.query.prepared_bm25().is_none()
            && !self.query.bm25_terms().is_empty()
        {
            let mut stats = clara_fts::Bm25Stats::empty(&self.query);
            for src in &sources {
                src.reader.accumulate_bm25_stats(&self.query, &mut stats)?;
            }
            // Best-effort: ignore if another concurrent path already prepared it.
            let _ = self.query.prepare_bm25_once(stats)?;
        }

        self.collect_hits(&sources).await
    }

    /// Collect all Logical Partitions to be read.
    /// Results are ordered by (level, !seq).
    async fn collect_stable_sources(&self) -> Result<Vec<SearchSource<Pk>>> {
        let lp_key = self.lp_key.as_slice();
        let table_id = self.table_id;
        let index_id = self.query.info().get_index_id();

        let l0 = self
            .levels
            .l0()
            .iter()
            .filter(|file| self.is_packed_file_relevant(file))
            .cloned()
            .map(Source::L0);
        let l1 = self
            .find_covering_l1_files()
            .iter()
            .filter(|file| self.is_packed_file_relevant(file))
            .cloned()
            .map(Source::L1);
        let l2 = self
            .levels
            .l2()
            .get(lp_key)
            .into_iter()
            .flat_map(move |files| {
                files
                    .iter()
                    .filter(move |file| {
                        if file.props().get_table_id() != table_id
                            || file.props().get_index_id() != index_id
                        {
                            return false;
                        }
                        // If the filter range does not overlap with the file's key range, it means
                        // we can skip this file totally.
                        if let Some(start) = self.start_pk.as_deref() {
                            if let Some((f_table_id, f_pk)) =
                                decode_row_key(file.props().get_biggest_key())
                            {
                                if (table_id, start) > (f_table_id, f_pk) {
                                    return false;
                                }
                            }
                        }
                        if let Some(end) = self.end_pk.as_deref() {
                            if let Some((f_table_id, f_pk)) =
                                decode_row_key(file.props().get_smallest_key())
                            {
                                if (table_id, end) <= (f_table_id, f_pk) {
                                    return false;
                                }
                            }
                        }
                        true
                    })
                    .cloned()
                    .map(Source::L2)
            });
        let futures: FuturesUnordered<_> = l0
            .chain(l1)
            .chain(l2)
            .map(|task| Self::collect_source(task, lp_key, self.index_layout.clone()))
            .collect();
        let sources: Vec<_> = futures
            .try_filter_map(|maybe_source| async move { Ok(maybe_source) })
            .try_collect()
            .await?;
        Ok(sources)
    }

    async fn collect_source(
        task: Source,
        lp_key: &[u8],
        index_layout: clara_fts::IndexLayout,
    ) -> Result<Option<SearchSource<Pk>>> {
        match task {
            Source::L0(file) => {
                let Some(lp) = Self::load_packed_lp(&file, lp_key).await? else {
                    return Ok(None);
                };
                let reader = lp.cached_read_index()?;
                reader.validate_index_layout(&index_layout)?;
                Ok(Some(SearchSource {
                    reader,
                    lp: SourceLp::Packed(lp),
                    level: 0,
                    seq: file.props().get_snap_version(),
                }))
            }
            Source::L1(file) => {
                let Some(lp) = Self::load_packed_lp(&file, lp_key).await? else {
                    return Ok(None);
                };
                let reader = lp.cached_read_index()?;
                reader.validate_index_layout(&index_layout)?;
                Ok(Some(SearchSource {
                    reader,
                    lp: SourceLp::Packed(lp),
                    level: 1,
                    seq: file.id(),
                }))
            }
            Source::L2(file) => {
                let handle = SourceLp::Dedicated(file.as_pk::<Pk>()?.clone());
                let reader = file.cached_read_index().await?;
                reader.validate_index_layout(&index_layout)?;
                Ok(Some(SearchSource {
                    reader,
                    lp: handle,
                    level: 2,
                    seq: file.props().get_snap_version(),
                }))
            }
        }
    }

    async fn load_packed_lp(file: &PackedFile, lp_key: &[u8]) -> Result<Option<PackedFileLp<Pk>>> {
        let Some(raw_lp) = file.cached_get_lp(lp_key).await? else {
            return Ok(None);
        };
        Ok(Some(raw_lp.as_pk::<Pk>()?.clone()))
    }

    fn is_packed_file_relevant(&self, file: &PackedFile) -> bool {
        if !file.has_table(self.table_id)
            || !lp_covers_key(
                file.props().get_smallest_lp_key(),
                file.props().get_largest_lp_key(),
                &self.lp_key,
            )
        {
            return false;
        }
        // If the filter range does not overlap with the file's key range, it means
        // we can skip this file totally.
        if let Some(start) = self.start_pk.as_deref() {
            if let Some((f_table_id, f_pk)) = decode_row_key(file.props().get_biggest_key()) {
                if (self.table_id, start) > (f_table_id, f_pk) {
                    return false;
                }
            }
        }
        if let Some(end) = self.end_pk.as_deref() {
            if let Some((f_table_id, f_pk)) = decode_row_key(file.props().get_smallest_key()) {
                if (self.table_id, end) <= (f_table_id, f_pk) {
                    return false;
                }
            }
        }
        true
    }

    fn find_covering_l1_files(&self) -> &[PackedFile] {
        let files = self.levels.l1();
        if files.is_empty() {
            return &[];
        }
        let lp_key = self.lp_key.as_slice();
        let lower = files.partition_point(|f| f.props().get_largest_lp_key() < lp_key);
        let upper = files.partition_point(|f| f.props().get_smallest_lp_key() <= lp_key);
        if lower >= upper {
            &[]
        } else {
            &files[lower..upper]
        }
    }

    /// Collects Top K (or all, if TopK not specified) hits from all sources.
    /// The returned hits are not sorted.
    async fn collect_hits(&self, sources: &[SearchSource<Pk>]) -> Result<HitBatch<Pk>> {
        let top_k = super::effective_top_k(&self.query);
        let (shrink_threshold, shrink_to) = if let Some(top_k) = top_k {
            // We perform cross-source visibility check (`has_newer_versions`) after
            // collecting hits. For small K, shrinking to K*2 too early may
            // significantly reduce recall because many top-scoring hits can be
            // filtered out by the visibility check.
            //
            // Keep a soft limit with enough redundancy before the visibility check.
            const MIN_SOFT_LIMIT: usize = 1000;
            let shrink_to = std::cmp::max(MIN_SOFT_LIMIT, top_k.saturating_mul(2));
            let shrink_threshold = shrink_to.saturating_mul(2);
            (shrink_threshold, shrink_to)
        } else {
            (usize::MAX, usize::MAX)
        };

        fn shrink_top_k(hits: &mut Vec<CandidateHit>, k: usize) {
            if k == 0 || hits.len() <= k {
                return;
            }
            let pivot = k - 1;
            hits.select_nth_unstable_by(pivot, |a, b| {
                // Higher score first => compare b vs a
                b.score.total_cmp(&a.score)
            });
            hits.truncate(k);
        }

        let pk_in_range = |pk: &[u8]| {
            self.start_pk.as_deref().is_none_or(|start| pk >= start)
                && self.end_pk.as_deref().is_none_or(|end| pk < end)
        };
        let mut hits = Vec::new();
        // Retain each candidate's mmap through visibility checks and output.
        let mut packed_lps = Vec::new();
        let mut blocks = Vec::new();
        for (idx, src) in sources.iter().enumerate() {
            let results_iter = src.reader.search_new(&self.query)?;
            hits.reserve(results_iter.size_hint().0);
            // Check file-local visibility before considering hits for TopK.
            match &src.lp {
                SourceLp::Packed(lp) => {
                    let slot = packed_lps.len();
                    packed_lps.push(lp.clone());
                    for (doc_id, score) in results_iter {
                        if let Some((pk, version)) = lp.visible_at(doc_id as usize, self.read_ts)? {
                            if pk_in_range(pk) {
                                hits.push(CandidateHit {
                                    source_idx: idx,
                                    doc_id,
                                    score,
                                    pk: CandidatePk::Packed(slot),
                                    version,
                                });
                            }
                        }
                    }
                }
                SourceLp::Dedicated(file) => {
                    file.for_each_visible_hit(
                        results_iter,
                        self.read_ts,
                        &mut blocks,
                        |doc_id, score, pk, version, pos| {
                            if !pk_in_range(pk) {
                                return false;
                            }
                            hits.push(CandidateHit {
                                source_idx: idx,
                                doc_id,
                                score,
                                pk: CandidatePk::Dedicated(pos),
                                version,
                            });
                            true
                        },
                    )
                    .await?;
                }
            }
            // This still keeps overall O(N) time complexity while reducing peak memory.
            if hits.len() > shrink_threshold {
                shrink_top_k(&mut hits, shrink_to);
                retain_hit_blocks(&mut hits, &mut blocks);
            }
        }

        // Cap the candidate set before the full visibility check to bound the number of
        // `has_newer_versions` calls.
        if hits.len() > shrink_to {
            shrink_top_k(&mut hits, shrink_to);
            retain_hit_blocks(&mut hits, &mut blocks);
        }

        // Now perform a full visibility check for the candidates.
        // We do this in-place to avoid extra allocation.
        let candidates_before_visibility = hits.len();
        {
            let mut write_idx = 0;
            let mut i = 0;
            while i < candidates_before_visibility {
                let hit = &hits[i];
                let pk = hit.encoded_pk(&packed_lps, &blocks);
                let found =
                    has_newer_versions(sources, hit.source_idx, pk, hit.version, self.read_ts)
                        .await?;
                if !found {
                    if i != write_idx {
                        hits.swap(i, write_idx);
                    }
                    write_idx += 1;
                }
                i += 1;
            }
            hits.truncate(write_idx);
        }

        // Finally keep only TopK if needed.
        if let Some(top_k) = top_k {
            shrink_top_k(&mut hits, top_k);
        }
        if hits.len() < candidates_before_visibility {
            retain_hit_blocks(&mut hits, &mut blocks);
        }

        Ok(HitBatch {
            hits,
            packed_lps,
            blocks,
        })
    }
}

/// Search results that own the sources of their borrowed primary keys.
pub(super) struct HitBatch<Pk: PkType> {
    hits: Vec<CandidateHit>,
    packed_lps: Vec<PackedFileLp<Pk>>,
    blocks: Vec<Arc<HBlockAccessor<Pk>>>,
}

impl<Pk: PkType> HitBatch<Pk> {
    /// Yields the encoded primary key, version and score in handle order.
    pub(super) fn iter_by_pk(&mut self) -> impl Iterator<Item = (&[u8], u64, f32)> + '_ {
        let packed_lps = &self.packed_lps;
        let blocks = &self.blocks;
        self.hits.sort_unstable_by(|a, b| {
            a.encoded_pk(packed_lps, blocks)
                .cmp(b.encoded_pk(packed_lps, blocks))
        });
        self.hits
            .iter()
            .map(move |hit| (hit.encoded_pk(packed_lps, blocks), hit.version, hit.score))
    }

    fn into_hits(self) -> Vec<Hit> {
        let Self {
            hits,
            packed_lps,
            blocks,
        } = self;
        hits.into_iter()
            .map(|hit| Hit {
                doc_id: hit.doc_id,
                score: hit.score,
                pk: match hit.pk {
                    CandidatePk::Packed(slot) => {
                        packed_lps[slot].encoded_pk_at(hit.doc_id as usize)
                    }
                    CandidatePk::Dedicated(pos) => {
                        blocks[pos.block_slot].encoded_pk_at(pos.local_doc_id)
                    }
                },
                version: hit.version,
            })
            .collect()
    }
}

/// Drop mappings that no longer have candidates and remap the remaining hits.
fn retain_hit_blocks<Pk: PkType>(
    hits: &mut [CandidateHit],
    blocks: &mut Vec<Arc<HBlockAccessor<Pk>>>,
) {
    if blocks.is_empty() {
        return;
    }
    let mut slot_remap = vec![None; blocks.len()];
    for hit in hits.iter() {
        if let CandidatePk::Dedicated(pos) = hit.pk {
            slot_remap[pos.block_slot] = Some(pos.block_slot);
        }
    }

    // Compact in old slot order and record the new slot for each kept block.
    let mut kept = 0;
    for slot in slot_remap.iter_mut().flatten() {
        blocks.swap(*slot, kept);
        *slot = kept;
        kept += 1;
    }
    blocks.truncate(kept);

    for hit in hits {
        if let CandidatePk::Dedicated(pos) = &mut hit.pk {
            pos.block_slot = slot_remap[pos.block_slot].unwrap();
        }
    }
}

fn lp_covers_key(smallest: &[u8], largest: &[u8], key: &[u8]) -> bool {
    (smallest.is_empty() || smallest <= key) && (largest.is_empty() || key <= largest)
}

/// Decodes table ID and handle part from a full row key
/// (props.smallest_key/biggest_key).
#[inline]
fn decode_row_key(key: &[u8]) -> Option<(i64, &[u8])> {
    use codec::number::NumberDecoder;
    if key.len() < PREFIX_LEN {
        return None;
    }
    if &key[..TABLE_PREFIX_LEN] != TABLE_PREFIX {
        return None;
    }
    if &key[TABLE_PREFIX_LEN + ID_LEN..PREFIX_LEN] != RECORD_PREFIX_SEP {
        return None;
    }
    let table_id = (&key[TABLE_PREFIX_LEN..TABLE_PREFIX_LEN + ID_LEN])
        .read_i64()
        .unwrap(); // We have checked length above
    Some((table_id, &key[PREFIX_LEN..]))
}

/// Represents one searchable file plus metadata needed to resolve conflicts.
struct SearchSource<Pk: PkType> {
    reader: Arc<ClaraIndexReader>,
    lp: SourceLp<Pk>,

    level: u8,
    seq: u64,
}

enum Source {
    L0(PackedFile),
    L1(PackedFile),
    L2(EDedicatedFile),
}

/// Checks if there is a newer version for `(pk, ver)` in any *newer* file.
///
/// Newer files are defined as:
/// - For L0 file: any L0 file with strictly greater snap_version.
/// - For L1 file: all L0 files.
/// - For L2 file: all L0 files and any L2 file with strictly greater
///   snap_version.
///
/// The trick is that `sources` are sorted by (level, !seq), so we can easily
/// find which files are newer than the current one by just looking at all
/// files < src_idx for all levels.
#[inline]
async fn has_newer_versions<Pk: PkType>(
    sources: &[SearchSource<Pk>],
    src_idx: usize,
    pk: &[u8],
    ver: u64,
    read_ts: u64,
) -> Result<bool> {
    for i in 0..src_idx {
        if sources[i].lp.has_newer_version(pk, ver, read_ts).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

struct CandidateHit {
    source_idx: usize,
    doc_id: u32,
    score: f32,
    pk: CandidatePk,
    version: u64,
}

enum CandidatePk {
    Packed(usize), // LP slot in HitBatch; doc_id is local to that LP.
    Dedicated(HandlePosition),
}

impl CandidateHit {
    fn encoded_pk<'a, Pk: PkType>(
        &self,
        packed_lps: &'a [PackedFileLp<Pk>],
        blocks: &'a [Arc<HBlockAccessor<Pk>>],
    ) -> &'a [u8] {
        match self.pk {
            CandidatePk::Packed(slot) => packed_lps[slot].encoded_pk_ref_at(self.doc_id as usize),
            CandidatePk::Dedicated(pos) => {
                blocks[pos.block_slot].encoded_pk_ref_at(pos.local_doc_id)
            }
        }
    }
}

pub struct Hit {
    pub doc_id: u32,
    pub score: f32,
    pub pk: Bytes,
    pub version: u64,
}

enum SourceLp<Pk: PkType> {
    Packed(PackedFileLp<Pk>),
    Dedicated(DedicatedFile<Pk>),
}

impl<Pk: PkType> SourceLp<Pk> {
    #[inline]
    async fn has_newer_version(&self, pk: &[u8], ver: u64, max_ver: u64) -> Result<bool> {
        match self {
            Self::Packed(lp) => lp.has_newer_version(pk, ver, max_ver).await,
            Self::Dedicated(f) => f.has_newer_version(pk, ver, max_ver).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use anyhow::Result;
    use clara_fts::{
        index_for_test,
        test_util::{PlainFtsQueryInfo, make_scored_query, make_unscored_query},
    };

    use super::*;
    use crate::table::fts::{
        DedicatedFileBuilder, DedicatedFileBuilderOptions, IntPk,
        test_util::{new_ded, new_packed},
    };

    const TABLE_ID: i64 = 1;
    const INDEX_ID: i64 = 2;

    fn build_levels() -> FtsLevels {
        let mut levels = FtsLevels::default();
        levels.track_index(TABLE_ID, INDEX_ID);
        levels
    }

    fn assert_hits(hits: &[Hit], expected: &[(i64, u64)]) {
        let mut actual: Vec<_> = hits
            .iter()
            .map(|hit| (IntPk::decode(hit.pk.as_ref()).unwrap(), hit.version))
            .collect();
        actual.sort_unstable();
        let mut expect = expected.to_vec();
        expect.sort_unstable();
        assert_eq!(actual, expect);
    }

    #[tokio::test]
    async fn l0_filters_versions_and_bounds() {
        let l0 = new_packed(11, 100)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(5, 7, false, "alpha");
                d(10, 9, false, "alpha");
                d(10, 4, false, "alpha");
                d(12, 20, false, "alpha");
                d(15, 8, false, "noise"); // Unrelated term should not appear in results
                d(20, 5, true, "alpha");
                d(30, 6, false, "alpha");
                d(40, 2, false, "alpha");
            })
            .finish_as_file();
        let mut levels = build_levels();
        levels.mut_l0(|files| files.push(l0));

        let mut reader = FtsIndexReader::<IntPk>::new(
            Arc::new(levels),
            TABLE_ID,
            10,
            None,
            None,
            make_scored_query(&PlainFtsQueryInfo {
                query: "alpha".into(),
                top_k: 10,
                index_id: INDEX_ID,
                ..Default::default()
            }),
        );

        let sources = reader.collect_stable_sources().await.unwrap();
        assert_eq!(sources.len(), 1);

        reader.start_pk = Some(Bytes::copy_from_slice(&IntPk::encode(10)));
        reader.end_pk = Some(Bytes::copy_from_slice(&IntPk::encode(35)));

        let hits = reader.collect_hits(&sources).await.unwrap().into_hits();
        assert_eq!(hits.len(), 2);
        assert_hits(&hits, &[(10, 9), (30, 6)]);
    }

    #[tokio::test]
    async fn candidate_pruning_drops_unused_blocks_and_remaps_kept_positions() -> Result<()> {
        let mut blocks = Vec::new();
        let mut hits = Vec::new();
        for id in [1, 2] {
            let file = new_ded(id as u64)
                .lp(TABLE_ID, INDEX_ID, |d| d(id, 10, false, "kappa"))
                .finish_as_file();
            file.as_int()
                .unwrap()
                .for_each_visible_hit(
                    std::iter::once((0, id as f32)),
                    10,
                    &mut blocks,
                    |doc_id, score, _, version, pos| {
                        hits.push(CandidateHit {
                            source_idx: 0,
                            doc_id,
                            score,
                            pk: CandidatePk::Dedicated(pos),
                            version,
                        });
                        true
                    },
                )
                .await?;
        }
        let discarded_block = Arc::downgrade(&blocks[0]);
        hits.remove(0);
        retain_hit_blocks(&mut hits, &mut blocks);
        assert!(discarded_block.upgrade().is_none());
        assert_eq!(blocks.len(), 1);
        let CandidatePk::Dedicated(pos) = hits[0].pk else {
            unreachable!();
        };
        assert_eq!(pos.block_slot, 0);
        assert_eq!(
            IntPk::decode(blocks[0].encoded_pk_ref_at(pos.local_doc_id))?,
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn l0_and_l2_visibility_respects_read_ts() {
        let l0 = new_packed(21, 500)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 50, false, "kappa");
                d(2, 40, false, "kappa");
                d(4, 10, false, "lambda"); // Non-matching doc
            })
            .finish_as_file();
        let l2_shadowed = new_ded(202)
            .lp(TABLE_ID, INDEX_ID, |d| d(1, 30, false, "kappa"))
            .finish_as_file();
        let l2 = new_ded(201)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(3, 35, false, "kappa");
                d(5, 15, false, "lambda"); // Non-matching doc
            })
            .finish_as_file();
        let mut levels = build_levels();
        levels.mut_l0(|files| files.push(l0));
        levels.insert_l2_file(l2_shadowed);
        levels.insert_l2_file(l2);
        let levels = Arc::new(levels);

        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "kappa".into(),
            index_id: INDEX_ID,
            ..Default::default()
        });
        let fresh_reader =
            FtsIndexReader::<IntPk>::new(levels.clone(), TABLE_ID, 100, None, None, query.clone());
        let fresh_hits = fresh_reader.search_batch(&[]).await.unwrap();
        assert_eq!(fresh_hits.blocks.len(), 1);
        assert_hits(&fresh_hits.into_hits(), &[(1, 50), (2, 40), (3, 35)]);

        let stale_reader = FtsIndexReader::<IntPk>::new(levels, TABLE_ID, 45, None, None, query);
        let stale_hits = stale_reader.search_batch(&[]).await.unwrap();
        assert_eq!(stale_hits.blocks.len(), 2);
        assert_hits(&stale_hits.into_hits(), &[(1, 30), (2, 40), (3, 35)]);
    }

    #[tokio::test]
    async fn l2_visibility_orders_by_snap_version_not_file_id() {
        // Regression test: in-place compactions (e.g. trim_over_bound) can rewrite a
        // file and allocate a newer file_id while keeping old MVCC versions.
        // Visibility checks must rely on the dedicated file's snap_version (stable
        // across such rewrites), not file_id ordering.
        //
        // Setup:
        // - file_id 200 has an old visible version (v10), but an older snap_version
        // - file_id 100 has a newer delete marker (v20, deleted), and a newer
        //   snap_version
        //
        // At read_ts=30 the row should be deleted, even though the delete marker lives
        // in a smaller file_id.
        let l2_newer_delete = new_ded(100)
            .snap_version(200)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 20, true, "kappa");
            })
            .finish_as_file();
        let l2_older_row = new_ded(200)
            .snap_version(100)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 10, false, "kappa");
            })
            .finish_as_file();

        let mut levels = build_levels();
        levels.insert_l2_file(l2_newer_delete);
        levels.insert_l2_file(l2_older_row);

        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "kappa".into(),
            index_id: INDEX_ID,
            ..Default::default()
        });
        let reader =
            FtsIndexReader::<IntPk>::new(Arc::new(levels), TABLE_ID, 30, None, None, query);
        let hits = reader.search(&[]).await.unwrap();
        assert!(hits.is_empty(), "deleted row must not be returned");
    }

    #[tokio::test]
    async fn l0_and_l1_deduplicate_overlaps() {
        let l0 = new_packed(31, 600)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(10, 8, false, "theta");
                d(20, 6, false, "theta");
                d(30, 4, false, "iota"); // Non-matching doc
            })
            .finish_as_file();
        let l1_active = new_packed(32, 0)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(10, 6, false, "theta");
                d(11, 5, false, "theta");
                d(25, 3, false, "theta");
                d(35, 2, false, "iota"); // Non-matching doc
            })
            .finish_as_file();
        let l1_irrelevant = new_packed(33, 0)
            .lp(TABLE_ID, INDEX_ID + 1, |d| {
                d(50, 2, false, "theta");
            })
            .finish_as_file();

        let mut levels = build_levels();
        levels.mut_l0(|files| files.push(l0));
        levels.mut_l1(|files| {
            files.push(l1_irrelevant);
            files.push(l1_active);
        });
        let reader = FtsIndexReader::<IntPk>::new(
            Arc::new(levels),
            TABLE_ID,
            20,
            None,
            None,
            make_scored_query(&PlainFtsQueryInfo {
                query: "theta".into(),
                top_k: 10,
                index_id: INDEX_ID,
                ..Default::default()
            }),
        );
        let mut batch = reader.search_batch(&[]).await.unwrap();
        // The batch must still be able to read primary keys after FtsLevels is dropped.
        drop(reader);
        let ordered: Vec<_> = batch
            .iter_by_pk()
            .map(|(pk, version, _)| (IntPk::decode(pk).unwrap(), version))
            .collect();
        assert_eq!(ordered, [(10, 8), (11, 5), (20, 6), (25, 3)]);
        let hits = batch.into_hits();
        assert_hits(&hits, &[(10, 8), (11, 5), (20, 6), (25, 3)]);
        assert!(
            !hits
                .iter()
                .any(|hit| IntPk::decode(hit.pk.as_ref()).unwrap() == 10 && hit.version == 6),
            "older L1 version should be filtered out when L0 has a newer row"
        );
    }

    #[tokio::test]
    async fn with_score_top_k_limits_results() {
        let l0 = new_packed(41, 700)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 10, false, "zeta");
                d(2, 10, false, "zeta");
                d(3, 10, false, "zeta");
                d(4, 10, false, "zeta");
                d(5, 10, false, "zeta");
                d(100, 5, false, "upsilon"); // Non-matching doc
            })
            .finish_as_file();
        let mut levels = build_levels();
        levels.mut_l0(|files| files.push(l0));
        let reader = FtsIndexReader::<IntPk>::new(
            Arc::new(levels),
            TABLE_ID,
            20,
            None,
            None,
            make_scored_query(&PlainFtsQueryInfo {
                query: "zeta".into(),
                top_k: 1,
                index_id: INDEX_ID,
                ..Default::default()
            }),
        );
        let hits = reader.search(&[]).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert!(hits[0].score.is_finite());
    }

    #[tokio::test]
    async fn top_k_drops_middle_handle_block_and_remaps_later_hits() -> Result<()> {
        const ROWS_PER_BLOCK: usize = 700;
        let first_winner = 3;
        let last_winner = 2 * ROWS_PER_BLOCK + 17;
        // The outer blocks have enough better-scoring matches to fill the
        // soft TopK limit. Give each outer block one final TopK winner.
        let mut docs = vec!["alpha alpha beta beta"; 3 * ROWS_PER_BLOCK];
        docs[ROWS_PER_BLOCK..2 * ROWS_PER_BLOCK].fill("alpha beta beta beta");
        docs[first_winner] = "alpha alpha alpha beta";
        docs[last_winner] = "alpha alpha alpha alpha";
        let directory = index_for_test(&docs)?.finalize_as_dir()?;

        let mut buffer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: ROWS_PER_BLOCK * (8 + 8 + 1), // PK, version, delete flag
            ..Default::default()
        };
        let mut builder = DedicatedFileBuilder::<_, IntPk>::new(
            &mut buffer,
            options,
            TABLE_ID,
            INDEX_ID,
            &lp_key(TABLE_ID, INDEX_ID),
            1,
        )?;
        for pk in 0..docs.len() {
            builder.add_pk(pk as i64, pk as u64 + 1, false)?;
        }
        builder.finish(&directory)?;
        let mut levels = build_levels();
        levels.insert_l2_file(DedicatedFile::from_buffer(&buffer)?);
        let levels = Arc::new(levels);
        let reader = |top_k| {
            FtsIndexReader::<IntPk>::new(
                levels.clone(),
                TABLE_ID,
                u64::MAX,
                None,
                None,
                make_scored_query(&PlainFtsQueryInfo {
                    query: "alpha".into(),
                    top_k,
                    index_id: INDEX_ID,
                    ..Default::default()
                }),
            )
        };

        let all = reader(0).search_batch(&[]).await?;
        assert_eq!(all.hits.len(), docs.len());
        assert_eq!(all.blocks.len(), 3);
        drop(all);

        let mut batch = reader(2).search_batch(&[]).await?;
        assert_eq!(batch.blocks.len(), 2);
        let last = batch
            .hits
            .iter()
            .find(|hit| hit.doc_id as usize == last_winner)
            .unwrap();
        let CandidatePk::Dedicated(pos) = last.pk else {
            panic!("expected a dedicated hit");
        };
        assert_eq!(pos.block_slot, 1);
        assert_eq!(pos.local_doc_id, 17);
        let actual: Vec<_> = batch
            .iter_by_pk()
            .map(|(pk, version, _)| (IntPk::decode(pk).unwrap(), version))
            .collect();
        assert_eq!(
            actual,
            [first_winner, last_winner].map(|pk| (pk as i64, pk as u64 + 1))
        );

        let top_one = reader(1).search_batch(&[]).await?;
        assert_eq!(top_one.blocks.len(), 1);
        assert_hits(
            &top_one.into_hits(),
            &[(last_winner as i64, last_winner as u64 + 1)],
        );
        Ok(())
    }

    #[tokio::test]
    async fn top_k_soft_limit_keeps_candidates_after_visibility_filter() {
        // Regression test: When TopK is small, shrinking to `TopK*2` before visibility
        // filtering can drop all results if the top hits are shadowed by newer
        // versions.
        let l0_new = new_packed(71, 1_000)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 6, false, "noise");
                d(2, 6, false, "noise");
                d(4, 6, false, "noise");
                d(5, 6, false, "noise");
            })
            .finish_as_file();
        let l0_old = new_packed(72, 900)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(
                    1,
                    5,
                    false,
                    "alpha alpha alpha alpha alpha alpha alpha alpha alpha alpha",
                );
                d(
                    2,
                    5,
                    false,
                    "alpha alpha alpha alpha alpha alpha alpha alpha alpha",
                );
                d(3, 5, false, "alpha");
                d(4, 5, false, "alpha alpha");
                d(5, 5, false, "alpha alpha alpha");
            })
            .finish_as_file();

        let mut levels = build_levels();
        levels.mut_l0(|files| {
            files.push(l0_old);
            files.push(l0_new);
        });

        let reader = FtsIndexReader::<IntPk>::new(
            Arc::new(levels),
            TABLE_ID,
            10,
            None,
            None,
            make_scored_query(&PlainFtsQueryInfo {
                query: "alpha".into(),
                top_k: 1,
                index_id: INDEX_ID,
                ..Default::default()
            }),
        );
        let hits = reader.search(&[]).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(IntPk::decode(hits[0].pk.as_ref()).unwrap(), 3);
        assert_eq!(hits[0].version, 5);
        assert!(hits[0].score.is_finite());
    }

    #[tokio::test]
    async fn zero_top_k() {
        let l0 = new_packed(51, 800)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 5, false, "eta");
                d(2, 4, false, "omega"); // Non-matching doc
            })
            .finish_as_file();
        let mut levels = build_levels();
        levels.mut_l0(|files| files.push(l0));
        let reader = FtsIndexReader::<IntPk>::new(
            Arc::new(levels),
            TABLE_ID,
            10,
            None,
            None,
            make_scored_query(&PlainFtsQueryInfo {
                query: "eta".into(),
                top_k: 0,
                index_id: INDEX_ID,
                ..Default::default()
            }),
        );
        let hits = reader.search(&[]).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(IntPk::decode(hits[0].pk.as_ref()).unwrap(), 1);
        assert_eq!(hits[0].version, 5);
        assert!(hits[0].score.is_finite());
    }

    #[test]
    fn global_bm25_scores_match_combined_index() -> Result<()> {
        // Two independent indexes should produce the same scores as a single combined
        // index when using prepared global BM25 statistics.
        let docs_a = ["alpha beta beta", "alpha alpha", "gamma"];
        let docs_b = ["alpha beta", "beta", "delta alpha"];
        let docs_all: Vec<&str> = docs_a.iter().chain(docs_b.iter()).copied().collect();

        let idx_a = index_for_test(&docs_a)?.finalize()?;
        let idx_b = index_for_test(&docs_b)?.finalize()?;
        let idx_all = index_for_test(&docs_all)?.finalize()?;

        let reader_a = clara_fts::IndexReader::from_tantivy_index(idx_a)?;
        let reader_b = clara_fts::IndexReader::from_tantivy_index(idx_b)?;
        let reader_all = clara_fts::IndexReader::from_tantivy_index(idx_all)?;

        let plain_info = PlainFtsQueryInfo {
            query: "alpha beta beta".to_string(),
            tokenizer: "STANDARD_V1".to_string(),
            ..Default::default()
        };

        // Prepare global BM25 stats from (A + B).
        let query_prepared = make_scored_query(&plain_info);
        let mut stats = clara_fts::Bm25Stats::empty(&query_prepared);
        reader_a.accumulate_bm25_stats(&query_prepared, &mut stats)?;
        reader_b.accumulate_bm25_stats(&query_prepared, &mut stats)?;
        assert!(query_prepared.prepare_bm25_once(stats)?);

        let mut results_a = Vec::new();
        reader_a.search(&query_prepared, &mut results_a)?;
        let mut results_b = Vec::new();
        reader_b.search(&query_prepared, &mut results_b)?;

        // Combined index uses its own local BM25 statistics (which are already global).
        let query_combined = make_scored_query(&plain_info);
        let mut results_all = Vec::new();
        reader_all.search(&query_combined, &mut results_all)?;

        let mut score_all: HashMap<u32, f32> = HashMap::with_capacity(results_all.len());
        for r in results_all {
            score_all.insert(r.doc_id, r.score);
        }

        assert_eq!(score_all.len(), results_a.len() + results_b.len());
        for r in results_a {
            let expected = score_all.get(&r.doc_id).unwrap();
            assert!(
                (r.score - expected).abs() < 0.001,
                "doc {} score mismatch: split={} combined={}",
                r.doc_id,
                r.score,
                expected
            );
        }

        let offset = docs_a.len() as u32;
        for r in results_b {
            let combined_doc_id = r.doc_id + offset;
            let expected = score_all.get(&combined_doc_id).unwrap();
            assert!(
                (r.score - expected).abs() < 0.001,
                "doc {} (combined {}) score mismatch: split={} combined={}",
                r.doc_id,
                combined_doc_id,
                r.score,
                expected
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn prepares_global_bm25_for_with_score_query() {
        let l0 = new_packed(61, 900)
            .lp(TABLE_ID, INDEX_ID, |d| {
                d(1, 10, false, "alpha");
                d(2, 9, false, "alpha");
            })
            .finish_as_file();
        let mut levels = build_levels();
        levels.mut_l0(|files| files.push(l0));
        let levels = Arc::new(levels);

        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "alpha".into(),
            index_id: INDEX_ID,
            ..Default::default()
        });
        let reader = FtsIndexReader::<IntPk>::new(levels, TABLE_ID, 20, None, None, query.clone());
        let _ = reader.search(&[]).await.unwrap();
        assert!(
            query.prepared_bm25().is_some(),
            "FtsIndexReader should prepare global BM25 stats for WithScore queries"
        );
    }
}
