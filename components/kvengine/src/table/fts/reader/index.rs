// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Reverse, marker::PhantomData, sync::Arc};

use anyhow::Result;
use bytes::Bytes;
use clara_fts::{IndexReader as ClaraIndexReader, Query};
use futures::stream::{FuturesUnordered, TryStreamExt};
use tipb::FtsQueryType;

use crate::table::fts::{
    compact::lp_key,
    dedicated_file::{DedicatedFile, EDedicatedFile},
    iter::{PkReader, PkType},
    level::FtsLevels,
    packed_file::{PackedFile, PackedFileLp},
};

pub struct FtsIndexReader<Pk: PkType> {
    levels: Arc<FtsLevels>,
    table_id: i64,
    read_ts: u64,
    start_pk: Option<Vec<u8>>, // Inclusive
    end_pk: Option<Vec<u8>>,   // Exclusive
    query: Query,

    lp_key: [u8; 16],
    need_score: bool,

    _marker: PhantomData<Pk>,
}

impl<Pk: PkType> FtsIndexReader<Pk> {
    pub fn new(
        levels: Arc<FtsLevels>,
        table_id: i64,
        read_ts: u64,
        start_pk: Option<Vec<u8>>,
        end_pk: Option<Vec<u8>>,
        query: Query,
    ) -> Self {
        Self {
            lp_key: lp_key(table_id, query.info().get_index_id()),
            need_score: query.info().get_query_type() == FtsQueryType::FtsQueryTypeWithScore,
            levels,
            table_id,
            read_ts,
            start_pk,
            end_pk,
            query,

            _marker: PhantomData,
        }
    }

    pub async fn search(&self) -> Result<Vec<Hit>> {
        if self.need_score && self.query.info().get_top_k() == 0 {
            return Ok(Vec::new());
        }
        let sources = self.collect_sources().await?;
        if sources.is_empty() {
            return Ok(Vec::new());
        }
        self.collect_hits(&sources).await
    }

    /// Collect all Logical Partitions to be read.
    /// Results are ordered by (level, !seq).
    async fn collect_sources(&self) -> Result<Vec<SearchSource<Pk>>> {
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
                        if !file.props().get_table_id() == table_id
                            || !file.props().get_index_id() == index_id
                        {
                            return false;
                        }
                        if let Some(start) = &self.start_pk {
                            if file.props().get_biggest_key() < start.as_slice() {
                                return false;
                            }
                        }
                        if let Some(end) = &self.end_pk {
                            if file.props().get_smallest_key() >= end.as_slice() {
                                return false;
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
            .map(|task| Self::collect_source(task, lp_key))
            .collect();
        let mut sources: Vec<_> = futures
            .try_filter_map(|maybe_source| async move { Ok(maybe_source) })
            .try_collect()
            .await?;
        sources.sort_unstable_by_key(|s| (s.level, Reverse(s.seq)));
        Ok(sources)
    }

    async fn collect_source(task: Source, lp_key: &[u8]) -> Result<Option<SearchSource<Pk>>> {
        match task {
            Source::L0(file) => {
                let Some(lp) = Self::load_packed_lp(&file, lp_key).await? else {
                    return Ok(None);
                };
                Ok(Some(SearchSource {
                    reader: lp.cached_read_index()?,
                    lp: SourceLp::Packed(lp),
                    level: 0,
                    seq: file.props().get_snap_version(),
                }))
            }
            Source::L1(file) => {
                let Some(lp) = Self::load_packed_lp(&file, lp_key).await? else {
                    return Ok(None);
                };
                Ok(Some(SearchSource {
                    reader: lp.cached_read_index()?,
                    lp: SourceLp::Packed(lp),
                    level: 1,
                    seq: file.id(),
                }))
            }
            Source::L2(file) => {
                let handle = SourceLp::Dedicated(file.as_pk::<Pk>()?.clone());
                Ok(Some(SearchSource {
                    reader: file.cached_read_index().await?,
                    lp: handle,
                    level: 2,
                    seq: file.id(),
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
        if let Some(start) = &self.start_pk {
            if file.props().get_biggest_key() < start.as_slice() {
                return false;
            }
        }
        if let Some(end) = &self.end_pk {
            if file.props().get_smallest_key() >= end.as_slice() {
                return false;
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
    async fn collect_hits(&self, sources: &[SearchSource<Pk>]) -> Result<Vec<Hit>> {
        let top_k = self.query.info().get_top_k() as usize;
        let (shrink_threshold, shrink_to) = if self.need_score {
            // Keep TopK*2 final results, because some may be filtered out later due to
            // MVCC.
            (top_k * 4, top_k * 2)
        } else {
            (usize::MAX, usize::MAX)
        };

        fn shrink_top_k(hits: &mut Vec<Hit>, k: usize) {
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

        let mut hits = Vec::new();
        for (idx, src) in sources.iter().enumerate() {
            let results_iter = src.reader.search_new(&self.query)?;
            hits.reserve(results_iter.size_hint().0);
            for (doc_id, score) in results_iter {
                // Some fast visibility checks are performed for all possible results before
                // TopK.
                let (pk, version, is_deleted) = src.lp.async_at(doc_id as usize).await?;
                if version > self.read_ts || is_deleted != 0 {
                    continue;
                }
                if let Some(start) = &self.start_pk {
                    if pk.as_ref() < start.as_slice() {
                        continue;
                    }
                }
                if let Some(end) = &self.end_pk {
                    if pk.as_ref() >= end.as_slice() {
                        continue;
                    }
                }
                if doc_id > 0 {
                    // Exclude if we have a newer visible version in the same file.
                    let (p_pk, p_version, ..) = src.lp.async_at((doc_id - 1) as usize).await?;
                    if pk == p_pk && p_version <= self.read_ts {
                        continue;
                    }
                }
                hits.push(Hit {
                    source_idx: idx,
                    doc_id,
                    score,
                    pk,
                    version,
                });
            }
            // This still keeps overall O(N) time complexity while reducing peak memory.
            if hits.len() > shrink_threshold {
                shrink_top_k(&mut hits, shrink_to);
            }
        }

        // Now perform a full visibility check for the result K*2 results.
        // We do this in-place to avoid extra allocation.
        {
            let len = hits.len();
            let mut write_idx = 0;
            let mut i = 0;
            while i < len {
                let hit = &hits[i];
                let found =
                    has_newer_versions(sources, hit.source_idx, &hit.pk, hit.version, self.read_ts)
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
        if self.need_score {
            shrink_top_k(&mut hits, top_k);
        }

        Ok(hits)
    }
}

fn lp_covers_key(smallest: &[u8], largest: &[u8], key: &[u8]) -> bool {
    (smallest.is_empty() || smallest <= key) && (largest.is_empty() || key <= largest)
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
/// - For L2 file: all L0 files and any L2 file with strictly greater file_id.
///
/// The trick is that `sources` are sorted by (level, !seq), so we can
/// easily find which files are newer than the current one by just looking
/// at all files < src_idx for all levels. This is even true for L2 files,
/// because when something is found in L2 we suppose there will be no such LP in
/// L1, so checking all files < src_idx will correctly cover all L0 files and
/// all L2 files with greater file_id.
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

pub struct Hit {
    source_idx: usize,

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
    async fn async_at(&self, doc_id: usize) -> Result<(Bytes, u64, u8)> {
        match self {
            Self::Packed(lp) => lp.async_at(doc_id).await,
            Self::Dedicated(f) => f.async_at(doc_id).await,
        }
    }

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
    use std::{io::Cursor, sync::Arc};

    use clara_fts::test_util::{make_scored_query, PlainFtsQueryInfo};

    use super::*;
    use crate::table::{
        file::InMemFile,
        fts::{
            packed_file::{PackedFile, PackedFileBuilder, PackedFileBuilderOptions},
            FtsCache, IntPk,
        },
    };

    #[tokio::test]
    async fn test_basic_search_with_score() {
        let l0 = build_l0_file(
            1,
            2,
            &[(10, 5, false, "alpha beta"), (20, 10, false, "alpha gamma")],
        );
        let mut levels = FtsLevels::default();
        levels.track_index(1, 2);
        levels.mut_l0(|files| files.push(l0));
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "alpha".into(),
            index_id: 2,
            ..Default::default()
        });
        let reader = FtsIndexReader::<IntPk>::new(Arc::new(levels), 1, 100, None, None, query);
        let rows = reader.search().await.unwrap();
        assert_eq!(rows.len(), 2);
    }

    fn build_l0_file(table_id: i64, index_id: i64, docs: &[(i64, u64, bool, &str)]) -> PackedFile {
        // Create the buffer outside so we own it after the builder is done.
        let mut buffer = Vec::new();
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );

        builder
            .start_lp(table_id, index_id, true, &lp_key(table_id, index_id))
            .unwrap();
        let texts: Vec<_> = docs
            .iter()
            .map(|(h, v, d, t)| {
                builder.add_pk_int(*h, *v, *d).unwrap();
                *t
            })
            .collect();
        let dir = clara_fts::index_for_test(&texts)
            .unwrap()
            .finalize_as_dir()
            .unwrap();
        builder.finish_lp(&dir).unwrap();
        builder.finish(1).unwrap();

        // buffer now contains the data
        PackedFile::new(
            Arc::new(InMemFile::new(10, Bytes::from(buffer))),
            FtsCache::disabled(),
        )
        .unwrap()
    }
}
