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

//! Streamed compaction and coprocessor inputs. Forward scans read in key order,
//! so [`PrefetchedFile`] serves the data region from a small prefetch window of
//! segments fetched ahead of the cursor, and the meta tail from a copy
//! downloaded at open. One SST level shares one [`PrefetchBuffer`] per region;
//! each blob table gets its own.

use std::{collections::HashMap, mem::size_of, ops::Range, sync::Arc};

use bytes::Bytes;
use futures::future::try_join_all;
use schema::schema::StorageClass;
use tikv_util::time::Instant;
use tokio::{
    sync::{Mutex, Semaphore},
    task::JoinHandle,
};

use crate::{
    CompactionRequest, CompactionType, FileMeta,
    dfs::{self, Dfs, FileType},
    ia::{
        ia_file::{SegmentOffsets, blob_segment_offsets, sst_segment_offsets},
        types::FileSegmentIdent,
    },
    metrics::*,
    table::{
        Error, Result,
        blobtable::{BlobRef, blobtable::BlobTable, builder::BlobFooter},
        file::{File, FileMmapGuard, InMemFile, MmapData},
        search,
        sstable::{self, SsTable},
    },
};

#[cfg(test)]
mod metadata_tests;

enum Slot {
    Empty,
    InFlight(JoinHandle<Result<ResidentSegment>>),
    Ready(ResidentSegment),
}

#[derive(Clone, Copy)]
enum StreamingMetrics {
    Compaction,
    Coprocessor(&'static str),
}

/// A downloaded segment stays charged until its bytes leave the prefetch
/// buffer.
struct ResidentSegment(Bytes, StreamingMetrics);

impl ResidentSegment {
    fn new(data: Bytes, metrics: StreamingMetrics) -> Self {
        match metrics {
            StreamingMetrics::Compaction => {
                ENGINE_COMPACTION_STREAMING_RESIDENT_BYTES.add(data.len() as i64)
            }
            StreamingMetrics::Coprocessor(req_type) => ENGINE_COPROCESSOR_STREAMING_RESIDENT_BYTES
                .with_label_values(&[req_type])
                .add(data.len() as i64),
        }
        Self(data, metrics)
    }
}

impl Drop for ResidentSegment {
    fn drop(&mut self) {
        match self.1 {
            StreamingMetrics::Compaction => {
                ENGINE_COMPACTION_STREAMING_RESIDENT_BYTES.sub(self.0.len() as i64)
            }
            StreamingMetrics::Coprocessor(req_type) => ENGINE_COPROCESSOR_STREAMING_RESIDENT_BYTES
                .with_label_values(&[req_type])
                .sub(self.0.len() as i64),
        }
    }
}

/// Reads input segments straight from DFS. Compaction and coprocessor requests
/// share one fetcher per worker, including its download permits.
#[derive(Clone)]
pub struct SegmentFetcher {
    dfs: Arc<dyn Dfs>,
    dfs_concurrency: Arc<Semaphore>,
}

impl SegmentFetcher {
    pub fn new(dfs: Arc<dyn Dfs>, dfs_concurrency: usize) -> Self {
        Self {
            dfs,
            dfs_concurrency: Arc::new(Semaphore::new(dfs_concurrency)),
        }
    }

    /// Streamed inputs bypass IA caching and per-keyspace rate limits.
    /// Shared download permits and bounded prefetch windows control their IO.
    async fn fetch_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        metrics: StreamingMetrics,
    ) -> Result<Bytes> {
        // Safe: the semaphore lives as long as the fetcher and is never closed.
        let _permit = self.dfs_concurrency.acquire().await.unwrap();
        let opts = dfs::Options::default()
            .with_type(ftype)
            .with_start_off(ident.start_off)
            .with_end_off(ident.end_off);
        let data = self.dfs.read_file(ident.file_id, opts).await?;
        match metrics {
            StreamingMetrics::Compaction => {
                ENGINE_COMPACTION_STREAMING_FETCHED_BYTES_TOTAL.inc_by(ident.size())
            }
            StreamingMetrics::Coprocessor(req_type) => {
                ENGINE_COPROCESSOR_STREAMING_FETCHED_BYTES_TOTAL
                    .with_label_values(&[req_type])
                    .inc_by(ident.size())
            }
        }
        Ok(data)
    }
}

/// One ordered segment list, its prefetch window, and its cursor. Holds the
/// prefetched bytes, not just a position.
struct PrefetchBuffer {
    /// Concatenated across files, each file's part in ascending offset order.
    segments: Vec<FileSegmentIdent>,
    /// Where each file's segments sit in `segments`, so a read can binary
    /// search within its own file. File ids are not ordered across the list.
    file_ranges: HashMap<u64, Range<usize>>,
    /// Fixed `read-ahead-segments + 1` slots, plus one for coprocessor reads.
    /// Segment `i` lives in slot `i % window.len()`, so the resident
    /// segment count stays constant regardless of file size.
    window: Vec<Slot>,
    /// Index into `segments`; `None` until the first read picks the start.
    cursor: Option<usize>,
    ftype: FileType,
    segment_fetcher: SegmentFetcher,
    metrics: StreamingMetrics,
    window_start: Option<usize>,
}

/// Empties a slot and undoes its share of the in-flight gauge; its segment, if
/// any, gives back its resident bytes when dropped. All paths that clear a slot
/// go through here so the gauge cannot drift.
fn clear_slot(slot: &mut Slot, metrics: StreamingMetrics) {
    match std::mem::replace(slot, Slot::Empty) {
        Slot::InFlight(handle) => {
            handle.abort();
            if matches!(metrics, StreamingMetrics::Compaction) {
                ENGINE_COMPACTION_STREAMING_INFLIGHT_SEGMENTS.dec();
            }
        }
        Slot::Ready(_) if matches!(metrics, StreamingMetrics::Compaction) => {
            ENGINE_COMPACTION_STREAMING_INFLIGHT_SEGMENTS.dec()
        }
        Slot::Ready(_) => {}
        Slot::Empty => {}
    }
}

impl Drop for PrefetchBuffer {
    fn drop(&mut self) {
        // Dropping the last `PrefetchedFile` on this buffer must stop the
        // downloads: a failed compaction should not keep paying for segments
        // nobody will read.
        for slot in &mut self.window {
            clear_slot(slot, self.metrics);
        }
    }
}

impl PrefetchBuffer {
    #[cfg(test)]
    fn new(
        segments: Vec<FileSegmentIdent>,
        file_ranges: HashMap<u64, Range<usize>>,
        read_ahead_segments: usize,
        ftype: FileType,
        segment_fetcher: SegmentFetcher,
    ) -> Self {
        Self::new_with_metrics(
            segments,
            file_ranges,
            read_ahead_segments,
            ftype,
            segment_fetcher,
            StreamingMetrics::Compaction,
        )
    }

    fn new_with_metrics(
        segments: Vec<FileSegmentIdent>,
        file_ranges: HashMap<u64, Range<usize>>,
        read_ahead_segments: usize,
        ftype: FileType,
        segment_fetcher: SegmentFetcher,
        metrics: StreamingMetrics,
    ) -> Self {
        let retain_previous = matches!(metrics, StreamingMetrics::Coprocessor(_));
        let mut window = Vec::with_capacity(read_ahead_segments + 1 + usize::from(retain_previous));
        window.resize_with(
            read_ahead_segments + 1 + usize::from(retain_previous),
            || Slot::Empty,
        );
        Self {
            segments,
            file_ranges,
            window,
            cursor: None,
            ftype,
            segment_fetcher,
            metrics,
            window_start: None,
        }
    }

    fn spawn_fetch(&mut self, index: usize) {
        if index >= self.segments.len() {
            return;
        }
        let slot = index % self.window.len();
        debug_assert!(
            matches!(self.window[slot], Slot::Empty),
            "callers must release the slot before refilling it"
        );
        let ident = self.segments[index];
        let ftype = self.ftype;
        let segment_fetcher = self.segment_fetcher.clone();
        let metrics = self.metrics;
        // On the DFS runtime, like whole-file downloads: the merge keeps the
        // compaction runtime's threads busy, and the fetch should not queue
        // behind it.
        let runtime = self.segment_fetcher.dfs.get_runtime();
        self.window[slot] = Slot::InFlight(runtime.spawn(async move {
            let data = segment_fetcher.fetch_segment(ident, ftype, metrics).await?;
            Ok(ResidentSegment::new(data, metrics))
        }));
        if matches!(metrics, StreamingMetrics::Compaction) {
            ENGINE_COMPACTION_STREAMING_INFLIGHT_SEGMENTS.inc();
        }
    }

    /// Index of the segment holding `off` in `file_id`, or an error when the
    /// file is not in this buffer or the offset is past its data region.
    fn segment_index_of(&self, file_id: u64, off: u64) -> Result<usize> {
        let range = self.file_ranges.get(&file_id).cloned().ok_or_else(|| {
            Error::CompactionStreaming(format!("file {file_id} is not in this buffer"))
        })?;
        let slice = &self.segments[range.clone()];
        let pos = search(slice.len(), |i| off < slice[i].end_off);
        if pos == slice.len() {
            return Err(Error::CompactionStreaming(format!(
                "file {file_id} offset {off} is past its last segment"
            )));
        }
        if off < slice[pos].start_off {
            return Err(Error::CompactionStreaming(format!(
                "file {file_id} offset {off} is before its first segment"
            )));
        }
        Ok(range.start + pos)
    }

    /// Reads `[off, off + len)` from one segment. Coprocessor reads may revisit
    /// the retained previous segment; other backward reads are errors.
    async fn read(&mut self, file_id: u64, off: u64, len: usize) -> Result<Bytes> {
        let target_index = self.segment_index_of(file_id, off)?;
        match self.cursor {
            None => {
                // Start from the first read, not the head of the level, so a
                // merge that begins mid-level skips the tables before it.
                // `ConcatIterator::seek` rewinds its target table first, so
                // that read is the table's block 0.
                self.cursor = Some(target_index);
                let window_start = match self.metrics {
                    StreamingMetrics::Compaction => target_index,
                    StreamingMetrics::Coprocessor(_) => target_index.saturating_sub(1),
                };
                self.window_start = Some(window_start);
                for index in window_start..window_start + self.window.len() {
                    self.spawn_fetch(index);
                }
            }
            Some(cursor_index) if target_index < cursor_index => {
                if !matches!(self.metrics, StreamingMetrics::Coprocessor(_))
                    || target_index < self.window_start.unwrap()
                {
                    match self.metrics {
                        StreamingMetrics::Compaction => {
                            ENGINE_COMPACTION_STREAMING_BACKWARD_READ_TOTAL
                                .with_label_values(&[self.ftype.suffix()])
                                .inc()
                        }
                        StreamingMetrics::Coprocessor(req_type) => {
                            ENGINE_COPROCESSOR_STREAMING_BACKWARD_READ_TOTAL
                                .with_label_values(&[req_type])
                                .inc()
                        }
                    }
                    return Err(Error::CompactionStreaming(format!(
                        "backward read on file {file_id}: offset {off} is in segment {:?} but the cursor is at {:?}",
                        self.segments[target_index], self.segments[cursor_index]
                    )));
                }
            }
            Some(cursor_index) => self.skip_forward(cursor_index, target_index),
        }

        let segment_data = self.wait_for_segment(target_index).await?;
        let begin = (off - self.segments[target_index].start_off) as usize;
        // Segment boundaries only land on block starts, and every read is one
        // block or one blob entry, so a read never crosses one. A crossing read
        // means that invariant broke; fail instead of stitching over it.
        if begin + len > segment_data.len() {
            return Err(Error::CompactionStreaming(format!(
                "file {file_id} read of {len} bytes at {off} crosses a segment boundary"
            )));
        }
        Ok(segment_data.slice(begin..begin + len))
    }

    /// Moves the cursor from `cursor_index` forward to `target_index`,
    /// releasing the passed segments and refilling the window ahead of the
    /// new cursor.
    fn skip_forward(&mut self, cursor_index: usize, target_index: usize) {
        // Forward skips are normal: `ConcatIterator` abandons a table as
        // soon as it is exhausted and the merge stops at its end key, so
        // the tail of a level is often never read.
        let window_len = self.window.len();
        let old_start = self.window_start.unwrap();
        let new_start = match self.metrics {
            StreamingMetrics::Compaction => target_index,
            StreamingMetrics::Coprocessor(_) => target_index.saturating_sub(1).max(old_start),
        };
        // Only [old_start, window_end) can be in the window. The segment
        // at `cursor_index` was read, so it is not waste, and segments
        // past `window_end` were never fetched.
        let window_end = (old_start + window_len).min(self.segments.len());
        let released_end = new_start.min(window_end);
        for passed_index in old_start..released_end {
            let slot = &mut self.window[passed_index % window_len];
            // Only a finished download is waste; one still waiting for a
            // permit fetched nothing.
            let fetched = match slot {
                Slot::Ready(_) => true,
                Slot::InFlight(handle) => handle.is_finished(),
                Slot::Empty => false,
            };
            if passed_index > cursor_index
                && fetched
                && matches!(self.metrics, StreamingMetrics::Compaction)
            {
                ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL
                    .inc_by(self.segments[passed_index].size());
            }
            clear_slot(slot, self.metrics);
        }
        // Top the window back up from `new_start`.
        // Slots through `window_end` keep their segments, and
        // `spawn_fetch` no-ops past the end of the level, so a far skip
        // costs O(window) instead of one spawn-and-abort per passed segment.
        for index in new_start.max(window_end)..new_start + window_len {
            self.spawn_fetch(index);
        }
        self.cursor = Some(target_index);
        self.window_start = Some(new_start);
    }

    /// Waits for the segment at `index` and leaves it in the window, so a
    /// second read inside the same segment does not refetch it.
    async fn wait_for_segment(&mut self, index: usize) -> Result<Bytes> {
        let slot = index % self.window.len();
        if let Slot::Empty = self.window[slot] {
            self.spawn_fetch(index);
        }
        if let Slot::Ready(segment) = &self.window[slot] {
            return Ok(segment.0.clone());
        }
        let ident = self.segments[index];
        // A finished handle just has not been consumed yet; only an unfinished
        // one means the prefetch was late and the read has to block.
        let must_wait = matches!(&self.window[slot], Slot::InFlight(h) if !h.is_finished());
        let wait_start = Instant::now_coarse();
        // The handle stays in the slot while we await. If this future is
        // dropped mid-flight, `Drop for PrefetchBuffer` sees InFlight and
        // aborts; the gauges stay consistent.
        // The block releases the `&mut handle` borrow before the error paths
        // below call `clear_slot`, which also needs `&mut self.window[slot]`.
        let fetch_result = {
            let Slot::InFlight(handle) = &mut self.window[slot] else {
                unreachable!("an empty slot is refilled by spawn_fetch above")
            };
            handle.await
        };
        let segment = match fetch_result {
            Ok(Ok(segment)) => segment,
            Ok(Err(err)) => {
                clear_slot(&mut self.window[slot], self.metrics);
                return Err(Error::CompactionStreaming(format!(
                    "fetch of {ident:?} failed: {err}"
                )));
            }
            Err(err) => {
                clear_slot(&mut self.window[slot], self.metrics);
                return Err(Error::CompactionStreaming(format!(
                    "fetch of {ident:?} was cancelled: {err}"
                )));
            }
        };
        if must_wait {
            match self.metrics {
                StreamingMetrics::Compaction => ENGINE_COMPACTION_STREAMING_WAIT_SECONDS
                    .observe(wait_start.saturating_elapsed().as_secs_f64()),
                StreamingMetrics::Coprocessor(req_type) => {
                    ENGINE_COPROCESSOR_STREAMING_WAIT_SECONDS
                        .with_label_values(&[req_type])
                        .observe(wait_start.saturating_elapsed().as_secs_f64())
                }
            }
        }
        let data = segment.0.clone();
        self.window[slot] = Slot::Ready(segment);
        Ok(data)
    }
}

/// Streamed inputs, opened once before admission so the
/// reservation can use their real sizes.
pub struct StreamedInputs {
    files: HashMap<u64, Arc<dyn File>>,
    /// The most segment bytes all read streams hold at once, summed over the
    /// streams from `max_consecutive_segments_bytes`.
    pub max_prefetched_bytes: u64,
    /// Downloaded metadata tails retained by the opened files.
    pub meta_bytes: u64,
    /// Per level, the most one key's versions can take in the output builder:
    /// the larger of a file's main-region and old-block estimates from
    /// `sst_layout`, max over the level's files, summed over the levels.
    pub max_sst_block_uncompressed: u64,
    /// Largest single blob entry per blob table, in on-disk bytes because the
    /// builder takes entries compressed, summed over the tables.
    pub max_blob_block: u64,
    /// Main-region entries over every streamed input SST, and the on-disk data
    /// bytes they came from, which together give the inputs' entry density.
    pub sst_entries: u64,
    pub sst_data_size: u64,
    /// A Major after blob output was turned off or `min_blob_size` was raised
    /// reads blobs back inline, which the streamed estimate does not size.
    /// Both cases are rare, so `estimated_peak_memory` takes at least
    /// `input_size * 2` instead of adding code to size them.
    pub reads_blobs_back_inline: bool,
}

impl StreamedInputs {
    /// Stands in for the measured inputs before they are open: the streamed
    /// input files already drop out of the reservation's whole-read term
    /// while every figure below counts as zero, which is what makes the
    /// pre-open figure a lower bound on the measured one. `None` is the
    /// other thing entirely — no input is read by segment, so the whole
    /// input is resident.
    pub fn unmeasured() -> Self {
        Self {
            files: HashMap::new(),
            max_prefetched_bytes: 0,
            meta_bytes: 0,
            max_sst_block_uncompressed: 0,
            max_blob_block: 0,
            sst_entries: 0,
            sst_data_size: 0,
            reads_blobs_back_inline: false,
        }
    }

    /// The opened input for `id`, or `None` when this id is read whole.
    pub fn file(&self, id: u64) -> Option<&Arc<dyn File>> {
        self.files.get(&id)
    }
}

/// Opens snapshot inputs with Major read-ahead and one retained previous
/// segment. Metadata and maximum window bytes are measured before snapshot
/// admission.
pub async fn open_coprocessor_inputs(
    fetcher: &SegmentFetcher,
    segment_size: u64,
    sst_levels: &[Vec<(u64, FileMeta)>],
    blob_tables: &[(u64, FileMeta)],
    opts: dfs::Options,
    req_type: &'static str,
) -> Result<StreamedInputs> {
    let mut inputs = StreamedInputs::unmeasured();
    let metrics = StreamingMetrics::Coprocessor(req_type);
    for metas in sst_levels {
        open_sst_level(
            fetcher,
            segment_size,
            major_sst_read_ahead_segments(metas[0].1.level),
            metas,
            false,
            opts,
            &mut inputs,
            metrics,
        )
        .await?;
    }
    let bottom_ssts = sst_levels.last().map_or(&[][..], Vec::as_slice);
    open_blob_tables(
        fetcher,
        segment_size,
        bottom_ssts,
        blob_tables,
        opts,
        &mut inputs,
        metrics,
    )
    .await?;
    Ok(inputs)
}

/// Opens every streamed input of this compaction and measures what the
/// reservation needs, in the groups `CompactionRequest::streamed_input_metas`
/// gives. `None` when an input SST predates `old_kv_size`: its old blocks
/// cannot be sized, so the caller reads every input whole and reserves
/// `input_size * 2`.
pub async fn open_inputs(
    fetcher: &SegmentFetcher,
    segment_size: u64,
    req: &CompactionRequest,
    opts: dfs::Options,
) -> Result<Option<StreamedInputs>> {
    let streamed_metas = req.streamed_input_metas();
    // An id with no `FileMeta` means a request-building site missed its
    // `input_files` entry; ids that fail `can_stream_for_compaction` are expected.
    if !streamed_metas.ids_without_meta.is_empty() {
        warn!("compaction level ids have no input file meta, reading them whole";
            "ids" => ?streamed_metas.ids_without_meta);
    }
    // Only a Major without blob output reads the blobs back inline, see
    // `compact_for_cf`; every other compaction keeps an old blob ref a ref.
    // After `min_blob_size` is raised, a Major with blob output also inlines
    // the blobs below it, each under `min_blob_size`; those stay uncounted.
    let blobs_inlined =
        matches!(&req.compaction_tp, CompactionType::Major(c) if c.bt_config.is_none());
    let mut inputs = StreamedInputs::unmeasured();
    for metas in &streamed_metas.sst_levels {
        // Safe: `streamed_input_metas` drops empty groups, and one group is
        // one level.
        let read_ahead_segments = sst_read_ahead_segments(&req.compaction_tp, metas[0].1.level);
        let sized = open_sst_level(
            fetcher,
            segment_size,
            read_ahead_segments,
            metas,
            blobs_inlined,
            opts,
            &mut inputs,
            StreamingMetrics::Compaction,
        )
        .await?;
        if !sized {
            info!("compaction input predates old_kv_size, reading every input whole";
                "tag" => req.get_tag());
            return Ok(None);
        }
    }
    let mut min_input_blob_size = u32::MAX;
    if !streamed_metas.blob_tables.is_empty() {
        // Blob tables stream only in a Major; its deepest streamed level is the
        // bottom level their key ranges are measured against.
        let bottom_ssts = streamed_metas
            .sst_levels
            .iter()
            .max_by_key(|metas| metas[0].1.level)
            .map_or(&[][..], Vec::as_slice);
        min_input_blob_size = open_blob_tables(
            fetcher,
            segment_size,
            bottom_ssts,
            &streamed_metas.blob_tables,
            opts,
            &mut inputs,
            StreamingMetrics::Compaction,
        )
        .await?;
    }
    // Which blobs a Major reads back inline, see `compact_for_cf`.
    inputs.reads_blobs_back_inline = match &req.compaction_tp {
        CompactionType::Major(c) if !c.blob_tables.is_empty() => match &c.bt_config {
            // Blob output turned off: every blob is read back inline.
            None => true,
            // `min_blob_size` raised: the blobs below it are read back inline.
            Some(config) => min_input_blob_size < config.min_blob_size,
        },
        _ => false,
    };
    Ok(Some(inputs))
}

/// Bounds each stream by its heaviest consecutive window: current + read-ahead,
/// plus the previous segment for coprocessor reads. A hot key's old block can
/// occupy a whole segment; windows of three over 4, 4, 1600, 4, 4, 1600 MiB
/// hold at most 1608 MiB.
fn max_consecutive_segments_bytes(
    segments: &[FileSegmentIdent],
    read_ahead_segments: usize,
) -> u64 {
    let sizes: Vec<u64> = segments.iter().map(|s| s.size()).collect();
    // `windows` yields nothing when the stream is shorter than one window, and
    // then every segment is resident at once.
    sizes
        .windows(read_ahead_segments + 1)
        .map(|window| window.iter().sum())
        .max()
        .unwrap_or_else(|| sizes.iter().sum())
}

/// Segments one SST level's data region reads ahead. A compaction's deepest
/// level holds most of its bytes and is read fastest; the levels above it are
/// read slowly. A Major keys off the level number alone.
fn sst_read_ahead_segments(compaction_tp: &CompactionType, level: u8) -> usize {
    match compaction_tp {
        CompactionType::L1Plus(c) if usize::from(level) == c.level => 1,
        CompactionType::Major(_) => major_sst_read_ahead_segments(level),
        // An L0 compaction streams only L1; an L1Plus, its lower level.
        _ => 2,
    }
}

fn major_sst_read_ahead_segments(level: u8) -> usize {
    match level {
        1 => 1,
        2 => 2,
        _ => 4,
    }
}

/// Segments a blob table reads ahead. It is read while the merge crosses its
/// key range, so the fewer bottom-level SSTs that range spans, the faster it is
/// read. The cut at 10 follows the level size ratio and covers a GET p99 of
/// about 200 ms; upper levels are not counted, a narrow range overlaps one
/// file of each.
fn blob_read_ahead_segments(blob: &FileMeta, bottom_ssts: &[(u64, FileMeta)]) -> usize {
    let spanned_ssts = bottom_ssts
        .iter()
        .filter(|(_, sst)| sst.smallest <= blob.biggest && blob.smallest <= sst.biggest)
        .count();
    match spanned_ssts {
        ..=1 => 3,
        2..=9 => 2,
        _ => 1,
    }
}

/// All SSTs of one level share two buffers: new regions in one, old in the
/// other. `files` is sorted by `FileMeta.smallest` internally. Adds the level
/// to `inputs`; `false` when a file predates `old_kv_size`, see `open_inputs`.
async fn open_sst_level(
    fetcher: &SegmentFetcher,
    segment_size: u64,
    read_ahead_segments: usize,
    files: &[(u64, FileMeta)],
    blobs_inlined: bool,
    opts: dfs::Options,
    inputs: &mut StreamedInputs,
    metrics: StreamingMetrics,
) -> Result<bool> {
    let mut files = files.to_vec();
    files.sort_by(|a, b| a.1.smallest.cmp(&b.1.smallest));
    let metas = download_metas(&files, FileType::Sst, opts, fetcher.dfs.clone(), metrics).await?;

    let mut new_region = RegionSegments::default();
    let mut old_region = RegionSegments::default();
    let mut tails = Vec::with_capacity(files.len());
    let mut max_block = 0;
    for ((file_id, file_meta), meta) in files.iter().zip(metas) {
        inputs.meta_bytes += meta.len() as u64;
        let meta_off = file_meta.table_meta_off as u64;
        let Some(layout) = sst_layout(
            *file_id,
            &meta,
            meta_off,
            segment_size,
            blobs_inlined,
            matches!(metrics, StreamingMetrics::Compaction),
        )?
        else {
            return Ok(false);
        };
        let new_region_end = layout.new_region_end;
        max_block = max_block.max(layout.max_block_uncompressed);
        // The density is over every file: which level a key sat in says nothing
        // about how dense the output is. Main region on both sides: `entries`
        // counts only the main region, so the old region's bytes would dilute it.
        inputs.sst_entries += layout.entries;
        inputs.sst_data_size += new_region_end;
        let offsets = &layout.segments.offsets;
        // The two regions are physically disjoint and `footer.data_len()` is
        // an explicit boundary, so the split is exact.
        let split = offsets.partition_point(|&off| off <= new_region_end);
        new_region.push(*file_id, &offsets[..split]);
        if split < offsets.len() {
            // Start one back so the shared boundary opens the first old segment.
            old_region.push(*file_id, &offsets[split - 1..]);
        }
        tails.push((*file_id, meta_off, meta, new_region_end));
    }
    let (files, max_prefetched_bytes) = sst_level_files_with_metrics(
        fetcher,
        read_ahead_segments,
        new_region,
        old_region,
        tails,
        metrics,
    );
    inputs.max_prefetched_bytes += max_prefetched_bytes;
    // Summed over levels: a level's files do not overlap, so a key is in at
    // most one of them and one file's figure bounds what that key adds.
    inputs.max_sst_block_uncompressed = inputs.max_sst_block_uncompressed.saturating_add(max_block);
    inputs
        .files
        .extend(files.into_iter().map(|file| (file.id(), file)));
    Ok(true)
}

/// One region's segment list across a level's files, before it becomes a
/// buffer.
#[derive(Default)]
struct RegionSegments {
    segments: Vec<FileSegmentIdent>,
    ranges: HashMap<u64, Range<usize>>,
}

impl RegionSegments {
    fn push(&mut self, file_id: u64, offsets: &[u64]) {
        push_segments(file_id, offsets, &mut self.segments, &mut self.ranges);
    }
}

/// Builds a level's two shared buffers and one `PrefetchedFile` per input
/// over them. `tails` holds each file's id, meta offset, meta tail and main
/// region end. Returns the files and both buffers' largest segments sum.
#[cfg(test)]
fn sst_level_files(
    fetcher: &SegmentFetcher,
    read_ahead_segments: usize,
    new_region: RegionSegments,
    old_region: RegionSegments,
    tails: Vec<(u64, u64, Bytes, u64)>,
) -> (Vec<Arc<dyn File>>, u64) {
    sst_level_files_with_metrics(
        fetcher,
        read_ahead_segments,
        new_region,
        old_region,
        tails,
        StreamingMetrics::Compaction,
    )
}

fn sst_level_files_with_metrics(
    fetcher: &SegmentFetcher,
    read_ahead_segments: usize,
    new_region: RegionSegments,
    old_region: RegionSegments,
    tails: Vec<(u64, u64, Bytes, u64)>,
    metrics: StreamingMetrics,
) -> (Vec<Arc<dyn File>>, u64) {
    // A hot row's old block is one segment as large as the block, so a deeper
    // old window would hold more of them; old blocks are read slowly anyway.
    let old_read_ahead_segments = read_ahead_segments.min(2);
    // The shared boundary segment counts in both buffers: each holds its own
    // copy of it.
    let extra = usize::from(matches!(metrics, StreamingMetrics::Coprocessor(_)));
    let max_prefetched_bytes =
        max_consecutive_segments_bytes(&new_region.segments, read_ahead_segments + extra)
            + max_consecutive_segments_bytes(&old_region.segments, old_read_ahead_segments + extra);
    let new_buffer = Arc::new(Mutex::new(PrefetchBuffer::new_with_metrics(
        new_region.segments,
        new_region.ranges,
        read_ahead_segments,
        FileType::Sst,
        fetcher.clone(),
        metrics,
    )));
    // Skip the old-region buffer entirely when no input has an old region.
    let old_buffer = (!old_region.segments.is_empty()).then(|| {
        Arc::new(Mutex::new(PrefetchBuffer::new_with_metrics(
            old_region.segments,
            old_region.ranges,
            old_read_ahead_segments,
            FileType::Sst,
            fetcher.clone(),
            metrics,
        )))
    });
    let files = tails
        .into_iter()
        .map(|(file_id, meta_off, meta, new_region_end)| {
            let mut buffers = vec![new_buffer.clone()];
            buffers.extend(old_buffer.clone());
            Arc::new(PrefetchedFile {
                buffers,
                new_region_end,
                file_id,
                size: meta_off + meta.len() as u64,
                meta_off,
                meta,
            }) as Arc<dyn File>
        })
        .collect();
    (files, max_prefetched_bytes)
}

/// One buffer per blob table: a blob table's entries are written in key
/// order by the merge loop, so each table is read forward on its own. Adds
/// the tables to `inputs` and returns their lowest `min_blob_size`.
async fn open_blob_tables(
    fetcher: &SegmentFetcher,
    segment_size: u64,
    bottom_ssts: &[(u64, FileMeta)],
    files: &[(u64, FileMeta)],
    opts: dfs::Options,
    inputs: &mut StreamedInputs,
    metrics: StreamingMetrics,
) -> Result<u32> {
    let metas = download_metas(files, FileType::Blob, opts, fetcher.dfs.clone(), metrics).await?;
    let mut min_input_blob_size = u32::MAX;

    for ((file_id, file_meta), meta) in files.iter().zip(metas) {
        inputs.meta_bytes += meta.len() as u64;
        let meta_off = file_meta.table_meta_off as u64;
        let meta_file = InMemFile::new(*file_id, meta.clone());
        let footer_data = meta_file.read_footer(BlobTable::footer_size())?;
        let mut footer = BlobFooter::default();
        footer.unmarshal(&footer_data);
        if !footer.is_match() {
            return Err(Error::CompactionStreaming(format!(
                "blob table {file_id} footer not match"
            )));
        }
        if meta_off != footer.index_offset as u64 {
            return Err(Error::CompactionStreaming(format!(
                "blob table {file_id} meta offset {meta_off} does not match \
                 footer {}",
                footer.index_offset
            )));
        }
        // `index_len` is an unchecked subtraction, so a corrupt footer would
        // slice past the meta tail and panic instead of failing the request.
        footer.validate(meta_off + meta.len() as u64)?;
        min_input_blob_size = min_input_blob_size.min(footer.min_blob_size);
        let layout = blob_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
        // One largest block per table, summed: an output blob table passes
        // `max_blob_table_size` by one value, which can come from any input.
        inputs.max_blob_block += layout.max_block_size;
        let mut segments = vec![];
        let mut ranges = HashMap::new();
        push_segments(*file_id, &layout.offsets, &mut segments, &mut ranges);
        // Tables times bottom SSTs range checks, once at open: tens of blob
        // tables against tens to hundreds of SSTs.
        let read_ahead_segments = blob_read_ahead_segments(file_meta, bottom_ssts);
        inputs.max_prefetched_bytes += max_consecutive_segments_bytes(
            &segments,
            read_ahead_segments + usize::from(matches!(metrics, StreamingMetrics::Coprocessor(_))),
        );
        let size = meta_off + meta.len() as u64;
        let file = Arc::new(PrefetchedFile {
            buffers: vec![Arc::new(Mutex::new(PrefetchBuffer::new_with_metrics(
                segments,
                ranges,
                read_ahead_segments,
                FileType::Blob,
                fetcher.clone(),
                metrics,
            )))],
            // A blob table has one region, so every offset routes to it.
            new_region_end: u64::MAX,
            file_id: *file_id,
            size,
            meta_off,
            meta,
        });
        inputs.files.insert(*file_id, file);
    }
    Ok(min_input_blob_size)
}

/// One input SST's prefetch layout and what it adds to the reservation.
struct SstLayout {
    segments: SegmentOffsets,
    /// Where the new region ends. Its boundaries run up to and including this
    /// offset; the old region's follow.
    new_region_end: u64,
    /// Its largest block, in the uncompressed bytes the output builder holds.
    max_block_uncompressed: u64,
    /// Its main-region entries.
    entries: u64,
}

/// Parses an SST's meta tail into its prefetch layout and its reservation
/// figures. Returns `None` when `require_old_kv_size` is set and the file
/// predates that sizing property.
fn sst_layout(
    file_id: u64,
    meta: &Bytes,
    meta_off: u64,
    segment_size: u64,
    blobs_inlined: bool,
    require_old_kv_size: bool,
) -> Result<Option<SstLayout>> {
    let meta_file = InMemFile::new(file_id, meta.clone());
    let footer_data = meta_file.read_footer(SsTable::footer_size())?;
    let mut footer = sstable::Footer::default();
    footer.unmarshal(&footer_data);
    if !footer.is_match() {
        return Err(Error::CompactionStreaming(format!(
            "sst {file_id} footer not match"
        )));
    }
    // The meta offset comes from the request, and every offset below is read
    // relative to it; a wrong one would underflow instead of failing cleanly.
    if meta_off != footer.meta_offset() as u64 {
        return Err(Error::CompactionStreaming(format!(
            "sst {file_id} meta offset {meta_off} does not match footer {}",
            footer.meta_offset()
        )));
    }
    let table_size = meta_off as usize + meta.len();
    // `properties_len` and the index lengths are unchecked subtractions on the
    // footer's offsets, so a truncated tail would panic or ask for a huge read.
    footer.validate_offsets(table_size)?;
    let props = sstable::read_sizing_properties(&meta_file, meta_off, &footer, table_size)?;
    if require_old_kv_size && props.old_kv_size.is_none() {
        return Ok(None);
    }
    let old_kv_size = props.old_kv_size.unwrap_or(0);
    let segments = sst_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
    // The old region's total bounds one key's old block: versions share the key
    // as the block's common prefix, so each one's 16 bytes of framing fit in the
    // whole key `old_kv_size` counts (every TiDB key is 16+ bytes). A kept blob
    // ref costs the ref, not the blob `old_kv_size` counts; charging a ref per
    // old entry, blob or not, keeps this a bound.
    let old_block = if blobs_inlined {
        old_kv_size
    } else {
        old_kv_size.saturating_sub(props.old_blob_size)
            + u64::from(props.old_entries) * size_of::<BlobRef>() as u64
    };
    let main = uncompressed_block_size(segments.max_block_size, &props, footer.data_len() as u64);
    Ok(Some(SstLayout {
        max_block_uncompressed: main.max(old_block),
        segments,
        new_region_end: footer.data_len() as u64,
        entries: props.entries.into(),
    }))
}

/// The largest main-region block in the uncompressed bytes the output builder
/// holds, from the main region's `kv_size` ratio. Floored at the 2x this term
/// used to guess; a blob-bearing file's `kv_size` counts the blob, not the
/// 20-byte ref, so it takes the 2x too. The old region is bounded by
/// `old_kv_size` in `sst_layout`.
fn uncompressed_block_size(
    max_block_size: u64,
    props: &sstable::SizingProperties,
    data_len: u64,
) -> u64 {
    let guessed = max_block_size.saturating_mul(2);
    if data_len == 0 || props.in_use_total_blob_size > 0 {
        return guessed;
    }
    let uncompressed = (u128::from(max_block_size) * u128::from(props.kv_size))
        .div_ceil(u128::from(data_len))
        .min(u128::from(u64::MAX)) as u64;
    uncompressed.max(guessed)
}

/// Downloads every file's meta tail concurrently on the DFS runtime. Shared
/// HTTP connection drivers must not be spawned on the CPU-heavy compaction
/// runtime. Parsing the downloaded tails stays on the caller.
async fn download_metas(
    files: &[(u64, FileMeta)],
    ftype: FileType,
    opts: dfs::Options,
    dfs: Arc<dyn Dfs>,
    metrics: StreamingMetrics,
) -> Result<Vec<Bytes>> {
    let start = Instant::now_coarse();
    let files: Vec<_> = files
        .iter()
        .map(|(file_id, meta)| (*file_id, meta.table_meta_off as u64))
        .collect();
    let runtime = dfs.get_runtime().handle().clone();
    let task = runtime.spawn(async move {
        let reads = files.into_iter().map(|(file_id, meta_off)| {
            let opts = opts.with_type(ftype).with_start_off(meta_off);
            dfs.read_file(file_id, opts)
        });
        // One task owns the batch so an error drops sibling read futures,
        // rather than detaching separately spawned downloads.
        try_join_all(reads).await
    });
    let result = task.await;
    if matches!(metrics, StreamingMetrics::Compaction) {
        ENGINE_COMPACTION_STREAMING_META_SECONDS.observe(start.saturating_elapsed().as_secs_f64());
    }
    let result = result.map_err(|err| {
        Error::CompactionStreaming(format!("metadata download task failed: {err}"))
    })?;
    Ok(result?)
}

/// Appends one file's segment boundaries as idents and records where they
/// landed, so `segment_index_of` can binary search within this file only.
fn push_segments(
    file_id: u64,
    offsets: &[u64],
    segments: &mut Vec<FileSegmentIdent>,
    ranges: &mut HashMap<u64, Range<usize>>,
) {
    // `ranges.insert` overwrites, which would strand the earlier batch in
    // `segments` where no read can reach it.
    debug_assert!(
        !ranges.contains_key(&file_id),
        "a file's segments must be pushed once"
    );
    let start = segments.len();
    for pair in offsets.windows(2) {
        segments.push(FileSegmentIdent::new(file_id, pair[0], pair[1]));
    }
    ranges.insert(file_id, start..segments.len());
}

/// One streamed input. The data region comes from the prefetch
/// window; the meta tail was downloaded when the file was opened, which is what
/// lets the synchronous footer, index and filter reads work unchanged.
pub struct PrefetchedFile {
    /// `[new, old]` for an SST with an old region, `[new]` or `[data]`
    /// otherwise.
    buffers: Vec<Arc<Mutex<PrefetchBuffer>>>,
    /// SST only: offsets below this go to `buffers[0]`, at or above to the
    /// old-region buffer. The two regions are physically disjoint.
    new_region_end: u64,
    file_id: u64,
    size: u64,
    meta: Bytes,
    meta_off: u64,
}

impl PrefetchedFile {
    fn buffer_for_offset(&self, off: u64) -> &Arc<Mutex<PrefetchBuffer>> {
        match &self.buffers[..] {
            [_, old_region] if off >= self.new_region_end => old_region,
            _ => &self.buffers[0],
        }
    }
}

#[async_trait::async_trait]
impl File for PrefetchedFile {
    fn id(&self) -> u64 {
        self.file_id
    }

    fn size(&self) -> u64 {
        self.size
    }

    /// Routes `TableIterator` onto `next_async` and `SsTableCore` onto
    /// `read_async`, which is what makes segment reads happen at all.
    fn is_sync(&self) -> bool {
        false
    }

    /// Reaching a sync read means an iterator took the sync path over a
    /// streamed input. That is a bug, not a slow path, so do not block on
    /// the runtime here.
    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        Err(Error::CompactionStreaming(format!(
            "sync read on streamed input {}: offset {off}, length {length}",
            self.file_id
        )))
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        Err(Error::CompactionStreaming(format!(
            "sync read_at on streamed input {}: offset {offset}, length {}",
            self.file_id,
            buf.len()
        )))
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        if off < self.meta_off || off + length as u64 > self.size {
            return Err(Error::CompactionStreaming(format!(
                "file {} read table meta out of range: offset {off}, length {length}",
                self.file_id
            )));
        }
        let begin = (off - self.meta_off) as usize;
        Ok(self.meta.slice(begin..begin + length))
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        if off >= self.meta_off {
            return self.read_table_meta(off, length);
        }
        let buffer = self.buffer_for_offset(off);
        let mut buffer = buffer.lock().await;
        let result = buffer.read(self.file_id, off, length).await;
        if matches!(buffer.metrics, StreamingMetrics::Coprocessor(_)) {
            return Ok(
                result.unwrap_or_else(|err| panic!("coprocessor segment read failed: {}", err))
            );
        }
        result
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read_async(offset, buf.len()).await?;
        buf.copy_from_slice(&data);
        Ok(())
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!("streamed inputs are never mmapped")
    }

    fn mmap2(&self) -> Result<Bytes> {
        unimplemented!("streamed inputs are never mmapped")
    }

    async fn mmap_range(&self, _offset: u64, _length: usize) -> Result<(Bytes, FileMmapGuard)> {
        unimplemented!("streamed inputs are never mmapped")
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Ia
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

/// A fetcher over `fs` with more permits than any test has segments in flight,
/// so no test ever waits on one. Zero permits would hang instead of failing,
/// which is why the count lives here and not at every call site.
#[cfg(test)]
pub(crate) fn new_segment_fetcher_for_test(fs: Arc<dyn Dfs>) -> SegmentFetcher {
    SegmentFetcher::new(fs, 8)
}

/// Serializes tests that assert on the process-global streaming metrics.
/// Every test that reads or bumps those counters must hold it, in this module
/// and in the streaming compaction tests, or delta assertions race.
#[cfg(test)]
pub(crate) fn metrics_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cloud_encryption::EncryptionState;

    use super::*;
    use crate::{
        WRITE_CF,
        dfs::InMemFs,
        next_all_version_async,
        table::{
            InnerKey, Iterator, Value,
            sstable::{BlockCache, test_util::new_table_builder_for_test},
        },
    };

    const SEGMENT_SIZE: i64 = 16;
    const FILE_ID: u64 = 7;

    fn fetcher_over(runtime: &tokio::runtime::Runtime, data: Bytes) -> SegmentFetcher {
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(FILE_ID, data, dfs::Options::default()))
            .unwrap();
        new_segment_fetcher_for_test(fs)
    }

    /// Four 16-byte segments over a 64-byte file.
    fn four_segments() -> (Vec<FileSegmentIdent>, HashMap<u64, Range<usize>>) {
        let offsets: Vec<u64> = (0..=4).map(|i| i * SEGMENT_SIZE as u64).collect();
        let mut segments = vec![];
        let mut ranges = HashMap::new();
        push_segments(FILE_ID, &offsets, &mut segments, &mut ranges);
        (segments, ranges)
    }

    fn buffer_with(read_ahead_segments: usize, segment_fetcher: SegmentFetcher) -> PrefetchBuffer {
        let (segments, ranges) = four_segments();
        PrefetchBuffer::new(
            segments,
            ranges,
            read_ahead_segments,
            FileType::Sst,
            segment_fetcher,
        )
    }

    fn test_data() -> Bytes {
        Bytes::from((0u8..64).collect::<Vec<u8>>())
    }

    /// Yields until segment `index` has finished downloading, read or not.
    async fn wait_until_fetched(buffer: &PrefetchBuffer, index: usize) {
        loop {
            match &buffer.window[index % buffer.window.len()] {
                Slot::Ready(_) => return,
                Slot::InFlight(handle) if handle.is_finished() => return,
                _ => tokio::task::yield_now().await,
            }
        }
    }

    fn occupied_slot_count(buffer: &PrefetchBuffer) -> usize {
        buffer
            .window
            .iter()
            .filter(|s| !matches!(s, Slot::Empty))
            .count()
    }

    #[test]
    fn test_window_holds_at_most_read_ahead_segments_plus_one() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            let first = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&first[..], &[0, 1, 2, 3]);
            assert_eq!(buffer.window.len(), 2);
            assert_eq!(occupied_slot_count(&buffer), 2);

            // Stepping forward keeps the window the same size.
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert_eq!(occupied_slot_count(&buffer), 2);
            assert_eq!(buffer.cursor, Some(1));
        });
    }

    #[test]
    fn test_second_read_inside_one_segment_does_not_refetch() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(0, fetcher.clone());
            let first_read = buffer.read(FILE_ID, 0, 4).await.unwrap();
            let second_read = buffer.read(FILE_ID, 8, 4).await.unwrap();
            assert_eq!(&first_read[..], &[0, 1, 2, 3]);
            assert_eq!(&second_read[..], &[8, 9, 10, 11]);
            assert_eq!(buffer.cursor, Some(0));
        });
    }

    #[test]
    fn test_forward_skip_succeeds_and_refills() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.read(FILE_ID, 0, 1).await.unwrap();
            // Jump two segments ahead in one read: normal when a seek lands past
            // the tables the merge already finished with.
            let skipped = buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(&skipped[..], &[48, 49, 50, 51]);
            assert_eq!(buffer.cursor, Some(3));
            // Segments 0 and 1 were released; segment 4 is past the end of the level.
            assert_eq!(occupied_slot_count(&buffer), 1);
        });
    }

    #[test]
    fn test_backward_read_is_an_error() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.read(FILE_ID, 32, 4).await.unwrap();
            let err = buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            assert!(
                err.to_string().contains("backward read"),
                "unexpected error: {}",
                err
            );
        });
    }

    #[test]
    fn test_coprocessor_window_retains_one_previous_segment() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        let (segments, ranges) = four_segments();
        let mut buffer = PrefetchBuffer::new_with_metrics(
            segments,
            ranges,
            1,
            FileType::Sst,
            fetcher,
            StreamingMetrics::Coprocessor("analyze"),
        );
        runtime.block_on(async {
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert_eq!(buffer.window_start, Some(0));
            assert_eq!(
                &buffer.read(FILE_ID, 0, 4).await.unwrap()[..],
                &[0, 1, 2, 3]
            );
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            buffer.read(FILE_ID, 32, 4).await.unwrap();
            assert_eq!(buffer.window_start, Some(1));
            assert_eq!(
                &buffer.read(FILE_ID, 16, 4).await.unwrap()[..],
                &[16, 17, 18, 19]
            );
            assert!(
                buffer
                    .read(FILE_ID, 0, 4)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("backward read")
            );
        });
    }

    #[test]
    fn test_coprocessor_far_skip_keeps_previous_segment_and_bounds_window() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, Bytes::from((0u8..128).collect::<Vec<_>>()));
        let offsets: Vec<u64> = (0..=8).map(|i| i * SEGMENT_SIZE as u64).collect();
        let mut segments = vec![];
        let mut ranges = HashMap::new();
        push_segments(FILE_ID, &offsets, &mut segments, &mut ranges);
        let mut buffer = PrefetchBuffer::new_with_metrics(
            segments,
            ranges,
            1,
            FileType::Sst,
            fetcher,
            StreamingMetrics::Coprocessor("analyze"),
        );
        runtime.block_on(async {
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            // Jump past the entire old window, reusing all three ring slots.
            assert_eq!(
                &buffer.read(FILE_ID, 96, 4).await.unwrap()[..],
                &[96, 97, 98, 99]
            );
            assert_eq!(occupied_slot_count(&buffer), 3);
            assert_eq!(
                &buffer.read(FILE_ID, 80, 4).await.unwrap()[..],
                &[80, 81, 82, 83]
            );
            // A retained read must not rewind the forward cursor.
            assert_eq!(buffer.cursor, Some(6));
            assert_eq!(
                &buffer.read(FILE_ID, 112, 4).await.unwrap()[..],
                &[112, 113, 114, 115]
            );
            assert_eq!(occupied_slot_count(&buffer), 2);
            assert!(
                buffer
                    .read(FILE_ID, 80, 4)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("backward read")
            );
        });
    }

    #[test]
    fn test_read_across_segments_is_an_error() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(2, fetcher.clone());
            let err = buffer.read(FILE_ID, 8, 40).await.unwrap_err();
            assert!(
                err.to_string().contains("crosses a segment boundary"),
                "unexpected error: {}",
                err
            );
        });
    }

    #[test]
    fn test_consuming_a_finished_fetch_is_not_a_late_prefetch() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.cursor = Some(0);
            buffer.window_start = Some(0);
            buffer.spawn_fetch(0);
            // Wait until the fetch has finished but is still unconsumed.
            loop {
                let Slot::InFlight(handle) = &buffer.window[0] else {
                    unreachable!("spawn_fetch(0) always fills slot 0");
                };
                if handle.is_finished() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let before = ENGINE_COMPACTION_STREAMING_WAIT_SECONDS.get_sample_count();
            let data = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&data[..], &[0, 1, 2, 3]);
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_WAIT_SECONDS.get_sample_count(),
                before,
                "consuming a finished fetch is not a late prefetch"
            );
        });
    }

    #[test]
    fn test_wasted_bytes_skips_read_and_never_fetched_segments() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            // Ring of 2: window is {0, 1} after the first read.
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            let before = ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get();
            // Stepping to the next segment skips nothing: segment 0 was read.
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get(),
                before,
                "a fully-read segment is not waste"
            );
            // Jump from segment 1 over segment 2 (in the window) to segment 3:
            // only segment 2 was fetched and then skipped.
            wait_until_fetched(&buffer, 2).await;
            let before = ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get();
            buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get() - before,
                SEGMENT_SIZE as u64,
                "only the fetched-but-unread segment counts"
            );

            // Ring of 1: jump from segment 0 straight to 3. Segments 1 and 2
            // were never fetched, segment 0 was read, so nothing is wasted.
            let mut buffer = buffer_with(0, fetcher.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            let before = ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get();
            buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get(),
                before,
                "segments that were never fetched are not waste"
            );
        });
    }

    /// A skipped segment still waiting for a DFS permit downloaded nothing, so
    /// skipping it wastes nothing.
    #[test]
    fn test_wasted_bytes_skip_a_segment_still_waiting_for_a_permit() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let all_permits = fetcher.dfs_concurrency.available_permits() as u32;
            let held = fetcher
                .dfs_concurrency
                .clone()
                .acquire_many_owned(all_permits)
                .await
                .unwrap();
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.cursor = Some(0);
            buffer.window_start = Some(0);
            buffer.spawn_fetch(1);
            let before = ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get();
            buffer.skip_forward(0, 3);
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_WASTED_BYTES_TOTAL.get(),
                before,
                "a segment that never got a permit is not waste"
            );
            drop(buffer);
            drop(held);
        });
    }

    /// A read-ahead segment holds its bytes from the moment it arrives, read
    /// or not, and gives them back however its slot is released.
    #[test]
    fn test_resident_bytes_count_finished_read_ahead_segments() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let before = ENGINE_COMPACTION_STREAMING_RESIDENT_BYTES.get();
            // Ring of 3: reading segment 0 prefetches segments 1 and 2.
            let mut buffer = buffer_with(2, fetcher.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            wait_until_fetched(&buffer, 1).await;
            wait_until_fetched(&buffer, 2).await;
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_RESIDENT_BYTES.get() - before,
                3 * SEGMENT_SIZE,
                "one read segment and two fetched but unread ones are resident"
            );
            drop(buffer);
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_RESIDENT_BYTES.get(),
                before,
                "dropping the buffer gives back every resident byte"
            );
        });
    }

    #[test]
    fn test_fetch_failure_frees_the_inflight_segments_gauge() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // No file in the store, so every fetch fails.
        let fetcher = new_segment_fetcher_for_test(Arc::new(InMemFs::new()));
        runtime.block_on(async {
            let before = ENGINE_COMPACTION_STREAMING_INFLIGHT_SEGMENTS.get();
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            drop(buffer);
            assert_eq!(
                ENGINE_COMPACTION_STREAMING_INFLIGHT_SEGMENTS.get(),
                before,
                "a failed fetch must not leak the in-flight gauge"
            );
        });
    }

    #[test]
    fn test_out_of_range_reads_error_instead_of_panicking() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            // `size` is `meta_off + meta.len()`, the same rule `open_sst_level` uses.
            let file = PrefetchedFile {
                buffers: vec![],
                new_region_end: u64::MAX,
                file_id: FILE_ID,
                size: 100,
                meta: Bytes::from(vec![0u8; 20]),
                meta_off: 80,
            };
            file.read(0, 4).unwrap_err();
            file.read_at(&mut [0u8; 4], 0).unwrap_err();
            // Below the meta tail and past the end of the file.
            file.read_table_meta(79, 2).unwrap_err();
            file.read_table_meta(95, 10).unwrap_err();
            assert_eq!(file.read_table_meta(80, 20).unwrap().len(), 20);
            assert_eq!(file.read_async(85, 5).await.unwrap().len(), 5);

            // A buffer rejects files it does not hold and offsets past the end.
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.read(FILE_ID + 1, 0, 4).await.unwrap_err();
            buffer.read(FILE_ID, 64, 4).await.unwrap_err();
            // A read running past the last segment is an error, not a panic.
            buffer.read(FILE_ID, 56, 32).await.unwrap_err();
        });
    }

    #[test]
    fn test_streamed_sstable_iterates_fully_via_async_path() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let sst_id = 31;
        let mut builder = new_table_builder_for_test(sst_id);
        for i in 0..1000 {
            let key = format!("{:08}", i);
            // Two versions per key so the old region is populated and read.
            for version in [2u64, 1] {
                let value_buf = Value::encode_buf(0u8, &[0], version, key.as_bytes());
                let value = Value::decode(value_buf.as_slice());
                builder
                    .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
                    .unwrap();
            }
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        runtime
            .block_on(fs.create(sst_id, Bytes::from(buf), dfs::Options::default()))
            .unwrap();
        let fetcher = new_segment_fetcher_for_test(fs.clone());

        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: WRITE_CF as i8,
                level: 2,
                file_type: FileType::Sst,
                smallest: Bytes::copy_from_slice(&res.smallest),
                biggest: Bytes::copy_from_slice(&res.biggest),
                l0_size: 0,
                table_meta_off: res.meta_offset,
                snap_version: None,
            };
            let mut inputs = StreamedInputs::unmeasured();
            let sized = open_sst_level(
                &fetcher,
                SEGMENT_SIZE as u64,
                2,
                &[(sst_id, file_meta)],
                false,
                dfs::Options::default(),
                &mut inputs,
                StreamingMetrics::Compaction,
            )
            .await
            .unwrap();
            assert!(sized);
            let file = inputs.file(sst_id).unwrap().clone();
            assert!(!file.is_sync(), "streamed inputs must route to async reads");

            let table = SsTable::new(file, BlockCache::None, EncryptionState::Disabled).unwrap();
            let mut iter = table.new_iterator(false, false);
            iter.rewind_async().await;
            let mut entries = 0;
            while iter.valid() {
                entries += 1;
                next_all_version_async!(iter);
            }
            assert_eq!(
                entries, 2000,
                "every version of every key, old region included"
            );
        });
    }

    #[rstest::rstest]
    #[case::with_old_kv_size(false)]
    #[case::without_old_kv_size(true)]
    fn test_coprocessor_seek_can_read_the_previous_block_segment(#[case] skip_old_kv_size: bool) {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let file_id = 32;
        let mut builder = new_table_builder_for_test(file_id);
        if skip_old_kv_size {
            builder.skip_old_kv_size();
        }
        for i in 0..1000 {
            let key = format!("{i:08}");
            let value_buf = Value::encode_buf(0u8, &[0], 1, key.as_bytes());
            builder
                .add(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &Value::decode(&value_buf),
                    None,
                )
                .unwrap();
        }
        let mut bytes = Vec::with_capacity(builder.estimated_size());
        let built = builder.finish(0, &mut bytes).unwrap();
        runtime
            .block_on(fs.create(file_id, Bytes::from(bytes), dfs::Options::default()))
            .unwrap();
        let fetcher = new_segment_fetcher_for_test(fs);
        runtime.block_on(async {
            let meta = FileMeta {
                cf: WRITE_CF as i8,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: built.meta_offset,
                smallest: Bytes::from(built.smallest),
                biggest: Bytes::from(built.biggest),
                ..Default::default()
            };
            let mut inputs = StreamedInputs::unmeasured();
            open_sst_level(
                &fetcher,
                SEGMENT_SIZE as u64,
                2,
                &[(file_id, meta)],
                false,
                dfs::Options::default(),
                &mut inputs,
                StreamingMetrics::Coprocessor("analyze"),
            )
            .await
            .unwrap();
            let file = inputs.file(file_id).unwrap().clone();
            let table =
                SsTable::new(file.clone(), BlockCache::None, EncryptionState::Disabled).unwrap();
            let index = table.try_load_index(false).unwrap();
            assert!(index.num_blocks() > 3);
            let first = index.clone_block_key(2);
            let next = index.clone_block_key(3);
            let prefetched = file.as_any().downcast::<PrefetchedFile>().unwrap();
            let buffer = prefetched.buffers[0].lock().await;
            assert_eq!(
                buffer
                    .segment_index_of(file_id, index.get_block_addr(3).curr_off as u64)
                    .unwrap(),
                buffer
                    .segment_index_of(file_id, index.get_block_addr(2).curr_off as u64)
                    .unwrap()
                    + 1
            );
            drop(buffer);
            let before = ENGINE_COPROCESSOR_STREAMING_BACKWARD_READ_TOTAL
                .with_label_values(&["analyze"])
                .get();
            let mut iter = crate::table::AsyncMergeIterator::new(
                vec![table.new_iterator(false, false)],
                false,
                false,
            );
            iter.seek_async(first.as_ref()).await;
            while iter.valid() && iter.key() < next.as_ref() {
                next_all_version_async!(iter);
            }
            assert_eq!(iter.key(), next.as_ref());
            // The next range begins at a block's first key. Seek probes the
            // preceding block even though the scan is already at that key.
            iter.seek_async(next.as_ref()).await;
            assert_eq!(iter.key(), next.as_ref());
            assert_eq!(
                ENGINE_COPROCESSOR_STREAMING_BACKWARD_READ_TOTAL
                    .with_label_values(&["analyze"])
                    .get(),
                before
            );
        });
    }

    #[test]
    fn test_read_refetches_an_empty_slot_on_demand() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            // Cursor parked on segment 0 with nothing spawned.
            buffer.cursor = Some(0);
            buffer.window_start = Some(0);
            let data = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&data[..], &[0, 1, 2, 3]);
        });
    }

    #[test]
    fn test_cancelled_fetch_surfaces_as_an_error_not_a_hang() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.cursor = Some(0);
            buffer.window_start = Some(0);
            // Plant a fetch that never finishes: a real one can complete before
            // `abort()` lands, which would make this test race.
            let handle = tokio::spawn(std::future::pending::<Result<ResidentSegment>>());
            handle.abort();
            ENGINE_COMPACTION_STREAMING_INFLIGHT_SEGMENTS.inc();
            buffer.window[0] = Slot::InFlight(handle);
            let err = buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            assert!(
                err.to_string().contains("cancelled"),
                "unexpected error: {}",
                err
            );
        });
    }

    #[test]
    fn test_open_with_corrupt_meta_tail_errors() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                FILE_ID,
                Bytes::from(vec![0u8; 256]),
                dfs::Options::default(),
            ))
            .unwrap();
        let fetcher = new_segment_fetcher_for_test(fs.clone());
        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: 0,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: 64,
                ..Default::default()
            };
            let err = open_sst_level(
                &fetcher,
                SEGMENT_SIZE as u64,
                1,
                &[(FILE_ID, file_meta.clone())],
                false,
                dfs::Options::default(),
                &mut StreamedInputs::unmeasured(),
                StreamingMetrics::Compaction,
            )
            .await
            .err()
            .unwrap();
            assert!(
                err.to_string().contains("footer not match"),
                "unexpected error: {}",
                err
            );

            let blob_meta = FileMeta {
                file_type: FileType::Blob,
                ..file_meta
            };
            let err = open_blob_tables(
                &fetcher,
                SEGMENT_SIZE as u64,
                &[],
                &[(FILE_ID, blob_meta)],
                dfs::Options::default(),
                &mut StreamedInputs::unmeasured(),
                StreamingMetrics::Compaction,
            )
            .await
            .err()
            .unwrap();
            assert!(
                err.to_string().contains("footer not match"),
                "unexpected error: {}",
                err
            );
        });
    }

    #[test]
    fn test_prefetched_file_read_at_async_reads_the_data_region() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            // The data region below `meta_off` routes through a buffer over the
            // whole 64-byte file; the meta tail is served from the copy.
            let (segments, ranges) = four_segments();
            let file = Arc::new(PrefetchedFile {
                buffers: vec![Arc::new(Mutex::new(PrefetchBuffer::new(
                    segments,
                    ranges,
                    1,
                    FileType::Sst,
                    fetcher.clone(),
                )))],
                new_region_end: u64::MAX,
                file_id: FILE_ID,
                size: 84,
                meta: Bytes::from(vec![0u8; 20]),
                meta_off: 64,
            });
            let mut buf = [0u8; 4];
            file.read_at_async(&mut buf, 8).await.unwrap();
            assert_eq!(buf, [8, 9, 10, 11]);
        });
    }

    #[test]
    fn test_drop_aborts_inflight_fetches() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, fetcher.clone());
            buffer.cursor = Some(0);
            buffer.window_start = Some(0);
            buffer.spawn_fetch(0);
            let Slot::InFlight(handle) = &buffer.window[0] else {
                unreachable!("spawn_fetch(0) always fills slot 0");
            };
            let abort_handle = handle.abort_handle();
            drop(buffer);
            // Switching the fetch to `spawn_blocking` would silently break this
            // and nothing else would notice, so it gets its own test. Sleep
            // rather than yield: the cancellation is delivered by a worker
            // thread, which yielding inside this task does not let run.
            for _ in 0..4 {
                if abort_handle.is_finished() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            assert!(
                abort_handle.is_finished(),
                "dropping the buffer must abort its in-flight fetch"
            );
        });
    }

    #[test]
    fn test_open_rejects_a_meta_offset_that_disagrees_with_the_footer() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let sst_id = 41;
        let mut builder = new_table_builder_for_test(sst_id);
        for i in 0..100 {
            let key = format!("{:08}", i);
            let value_buf = Value::encode_buf(0u8, &[0], 1, key.as_bytes());
            builder
                .add(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &Value::decode(value_buf.as_slice()),
                    None,
                )
                .unwrap();
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        runtime
            .block_on(fs.create(sst_id, Bytes::from(buf), dfs::Options::default()))
            .unwrap();
        let fetcher = new_segment_fetcher_for_test(fs.clone());
        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: WRITE_CF as i8,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: res.meta_offset + 1,
                ..Default::default()
            };
            let err = open_sst_level(
                &fetcher,
                SEGMENT_SIZE as u64,
                2,
                &[(sst_id, file_meta)],
                false,
                dfs::Options::default(),
                &mut StreamedInputs::unmeasured(),
                StreamingMetrics::Compaction,
            )
            .await
            .err();
            assert!(
                matches!(&err, Some(Error::CompactionStreaming(msg)) if msg.contains("does not match footer")),
                "unexpected result: {:?}",
                err
            );
        });
    }

    #[test]
    fn test_fetch_segment_reads_the_range_and_counts_the_bytes() {
        let _serial = metrics_test_lock();

        let runtime = tokio::runtime::Runtime::new().unwrap();

        const SEGMENT_SIZE: u64 = 64 * 1024;
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![0u8; 2 * SEGMENT_SIZE as usize]),
                dfs::Options::default().with_type(FileType::Sst),
            ))
            .unwrap();

        let fetcher = new_segment_fetcher_for_test(fs);
        let ident = FileSegmentIdent::new(1, SEGMENT_SIZE, 2 * SEGMENT_SIZE);
        let before = ENGINE_COMPACTION_STREAMING_FETCHED_BYTES_TOTAL.get();

        let data = runtime
            .block_on(fetcher.fetch_segment(ident, FileType::Sst, StreamingMetrics::Compaction))
            .unwrap();

        assert_eq!(data.len(), SEGMENT_SIZE as usize);
        assert_eq!(
            ENGINE_COMPACTION_STREAMING_FETCHED_BYTES_TOTAL.get(),
            before + SEGMENT_SIZE,
        );
    }

    /// The reservation is denominated in what the output builder holds, so a
    /// well-compressing input has to measure far above its on-disk block. A
    /// measured ratio never lowers the term below the 2x it used to guess, and
    /// a blob-bearing file's `kv_size` is not a ratio at all.
    #[test]
    fn test_uncompressed_block_size_applies_each_files_own_ratio() {
        let props = |kv_size: u64, blob: u64| sstable::SizingProperties {
            kv_size,
            old_kv_size: None,
            entries: 0,
            in_use_total_blob_size: blob,
            ..Default::default()
        };
        assert_eq!(
            uncompressed_block_size(1000, &props(10_000, 0), 1_000),
            10_000
        );
        // Rounded up, never down.
        assert_eq!(
            uncompressed_block_size(1000, &props(10_001, 0), 1_000),
            10_001
        );
        assert_eq!(uncompressed_block_size(3, &props(10, 0), 3), 10);
        // `kv_size` leaves out the per-entry framing, so an incompressible
        // file measures a ratio just under one; the 2x floor holds.
        assert_eq!(uncompressed_block_size(1000, &props(990, 0), 1_000), 2_000);
        assert_eq!(uncompressed_block_size(1000, &props(10_000, 0), 0), 2_000);
        assert_eq!(
            uncompressed_block_size(1000, &props(10_000_000, 1), 1_000),
            2_000
        );
    }

    /// A window slides over consecutive segments, so two huge segments far
    /// apart are never resident together, while adjacent ones are.
    #[test]
    fn test_max_consecutive_segments_bytes_follows_the_sliding_window() {
        const MIB: u64 = 1024 * 1024;
        let segments_of = |sizes_mib: &[u64]| {
            let mut off = 0;
            sizes_mib
                .iter()
                .map(|size_mib| {
                    let ident = FileSegmentIdent::new(1, off, off + size_mib * MIB);
                    off += size_mib * MIB;
                    ident
                })
                .collect::<Vec<_>>()
        };
        let apart = segments_of(&[4, 4, 1600, 4, 4, 1600]);
        assert_eq!(max_consecutive_segments_bytes(&apart, 2), 1608 * MIB);
        let adjacent = segments_of(&[4, 1600, 1600, 4]);
        assert_eq!(max_consecutive_segments_bytes(&adjacent, 2), 3204 * MIB);
        // Fewer segments than slots: every segment is resident at once.
        assert_eq!(max_consecutive_segments_bytes(&apart[..2], 2), 8 * MIB);
        assert_eq!(max_consecutive_segments_bytes(&[], 2), 0);
    }

    /// Builds an LZ4 SST of TiDB-shaped 19-byte row keys in which row 500 has
    /// 2000 identical 1 KiB versions. Returns its layout and the bytes that
    /// row's old versions take in the old block's own encoding. Every other row
    /// has `other_versions` incompressible versions; row 0 is a blob ref when
    /// `with_blob_ref` is set.
    fn layout_with_hot_row(other_versions: u64, with_blob_ref: bool) -> (SstLayout, u64) {
        use crate::table::{ChecksumType, LZ4_COMPRESSION, blobtable::BlobRef, sstable::Builder};

        const HOT_VERSIONS: u64 = 2000;
        const VALUE_LEN: usize = 1024;
        let sst_id = 61;
        let row_key = |row: usize| format!("t{:08}_r{:08}", 1, row);
        let hot_key = row_key(500);
        let mut builder = Builder::new(
            sst_id,
            4096,
            LZ4_COMPRESSION,
            0,
            ChecksumType::default(),
            None,
        );
        // xorshift noise: deterministic, and incompressible for LZ4.
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut noise = || -> Vec<u8> {
            (0..VALUE_LEN)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed as u8
                })
                .collect()
        };
        let mut hot_old_block_bytes = 0;
        for i in 0..1000 {
            let key = row_key(i);
            let is_hot = key == hot_key;
            let versions = if is_hot { HOT_VERSIONS } else { other_versions };
            for version in (1..=versions).rev() {
                let payload = if is_hot {
                    vec![b'x'; VALUE_LEN]
                } else {
                    noise()
                };
                // Per old entry: offset 4, key suffix length 2 (the suffix is
                // empty, all versions share the key as prefix), meta 1,
                // version 8, user meta length 1, user meta 1, then the value.
                if is_hot && version < versions {
                    hot_old_block_bytes += (4 + 2 + 1 + 8 + 1 + 1 + VALUE_LEN) as u64;
                }
                let value_buf = Value::encode_buf(0u8, &[0], version, &payload);
                let mut value = Value::decode(value_buf.as_slice());
                let blob_ref = (with_blob_ref && i == 0).then(|| {
                    value.set_blob_ref();
                    BlobRef::new(7, 0, VALUE_LEN as u32, VALUE_LEN as u32)
                });
                builder
                    .add(InnerKey::from_inner_buf(key.as_bytes()), &value, blob_ref)
                    .unwrap();
            }
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let data = Bytes::from(buf);
        let meta_off = res.meta_offset as u64;
        let layout = sst_layout(
            sst_id,
            &data.slice(meta_off as usize..),
            meta_off,
            SEGMENT_SIZE as u64,
            false,
            true,
        )
        .unwrap()
        .unwrap();
        (layout, hot_old_block_bytes)
    }

    /// The output builder holds a key's old versions uncompressed until the key
    /// ends, so a hot row's block must be covered however the rest of the file
    /// compresses: alone, beside other rows' incompressible history, and in a
    /// file whose blob refs make `kv_size` useless as a ratio.
    #[rstest::rstest]
    #[case::only_the_hot_row(1, false)]
    #[case::mixed_old_region(2, false)]
    #[case::blob_ref_in_the_file(1, true)]
    fn test_sst_layout_bounds_a_hot_rows_old_block(
        #[case] other_versions: u64,
        #[case] with_blob_ref: bool,
    ) {
        let (layout, hot_old_block_bytes) = layout_with_hot_row(other_versions, with_blob_ref);
        assert!(
            layout.max_block_uncompressed >= hot_old_block_bytes,
            "estimate {} is below the hot row's old block {}",
            layout.max_block_uncompressed,
            hot_old_block_bytes
        );
    }

    /// `old_kv_size` counts an old blob ref at the blob's full length. A
    /// compaction that keeps the refs holds only the refs in its old block, so
    /// a long blob history must not be sized as the blobs; one that reads the
    /// blobs back inline must be.
    #[rstest::rstest]
    #[case::refs_kept(false)]
    #[case::blobs_inlined(true)]
    fn test_sst_layout_sizes_an_old_blob_history_as_the_compaction_writes_it(
        #[case] blobs_inlined: bool,
    ) {
        use crate::table::{ChecksumType, LZ4_COMPRESSION, sstable::Builder};

        const VERSIONS: u64 = 100;
        const BLOB_LEN: u32 = 1 << 20;
        let sst_id = 62;
        let key = format!("t{:08}_r{:08}", 1, 0);
        let mut builder = Builder::new(
            sst_id,
            4096,
            LZ4_COMPRESSION,
            0,
            ChecksumType::default(),
            None,
        );
        for version in (1..=VERSIONS).rev() {
            let value_buf = Value::encode_buf(0u8, &[0], version, &[0; 8]);
            let mut value = Value::decode(value_buf.as_slice());
            value.set_blob_ref();
            let blob_ref = BlobRef::new(7, 0, BLOB_LEN, BLOB_LEN);
            builder
                .add(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &value,
                    Some(blob_ref),
                )
                .unwrap();
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let data = Bytes::from(buf);
        let meta_off = res.meta_offset as u64;
        let layout = sst_layout(
            sst_id,
            &data.slice(meta_off as usize..),
            meta_off,
            SEGMENT_SIZE as u64,
            blobs_inlined,
            true,
        )
        .unwrap()
        .unwrap();

        let old_blobs = (VERSIONS - 1) * u64::from(BLOB_LEN);
        if blobs_inlined {
            assert!(
                layout.max_block_uncompressed >= old_blobs,
                "estimate {} is below the inlined blobs {}",
                layout.max_block_uncompressed,
                old_blobs
            );
            return;
        }
        // Per old entry: offset 4, key suffix length 2, meta 1, version 8,
        // user meta length 1, user meta 1, then the ref.
        let old_block_bytes =
            (VERSIONS - 1) * (4 + 2 + 1 + 8 + 1 + 1 + size_of::<BlobRef>() as u64);
        assert!(
            layout.max_block_uncompressed >= old_block_bytes,
            "estimate {} is below the old block of refs {}",
            layout.max_block_uncompressed,
            old_block_bytes
        );
        assert!(
            layout.max_block_uncompressed < u64::from(BLOB_LEN),
            "estimate {} sizes the refs as the blobs",
            layout.max_block_uncompressed
        );
    }

    #[test]
    fn test_sst_read_ahead_follows_the_level_place_in_the_compaction() {
        let l0 = CompactionType::L0(crate::L0Compaction::default());
        let l1_to_l2 = crate::l1_plus_compaction_for_test(vec![], vec![], 1);
        let l2_to_l3 = crate::l1_plus_compaction_for_test(vec![], vec![], 2);
        let major = CompactionType::Major(crate::MajorCompaction::default());
        let cases = [
            (&l0, 1, 2),
            (&l1_to_l2, 1, 1),
            (&l1_to_l2, 2, 2),
            (&l2_to_l3, 2, 1),
            (&l2_to_l3, 3, 2),
            (&major, 1, 1),
            (&major, 2, 2),
            (&major, 3, 4),
        ];
        for (compaction_tp, level, expected) in cases {
            assert_eq!(
                sst_read_ahead_segments(compaction_tp, level),
                expected,
                "{compaction_tp:?} L{level}"
            );
        }
    }

    #[test]
    fn test_old_version_region_reads_at_most_two_ahead() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fetcher = fetcher_over(&runtime, test_data());
        let mut new_region = RegionSegments::default();
        new_region.push(FILE_ID, &[0, 16, 32, 48, 64, 80, 96]);
        let mut old_region = RegionSegments::default();
        old_region.push(FILE_ID, &[96, 112, 128, 144, 160, 176, 192]);

        let (_, max_prefetched_bytes) =
            sst_level_files(&fetcher, 4, new_region, old_region, vec![]);
        // Data: the segment being read and 4 ahead. Old: the segment and 2 ahead.
        assert_eq!(max_prefetched_bytes, 5 * 16 + 3 * 16);
    }

    /// Built with the real builders, so the SST and blob key ranges compare as
    /// they do in a request.
    #[test]
    fn test_blob_read_ahead_follows_the_bottom_ssts_its_range_spans() {
        use crate::table::{
            NO_COMPRESSION,
            blobtable::{blobtable::BlobTable, builder::BlobTableBuilder},
            file::InMemFile,
        };

        let row_key = |row: usize| format!("t{:08}_r{:08}", 1, row);
        // Twenty one-row SSTs side by side, as the bottom level.
        let bottom_ssts: Vec<(u64, FileMeta)> = (0..20)
            .map(|row| {
                let mut builder = new_table_builder_for_test(row as u64);
                let value_buf = Value::encode_buf(0u8, &[0], 1, b"v");
                builder
                    .add(
                        InnerKey::from_inner_buf(row_key(row).as_bytes()),
                        &Value::decode(value_buf.as_slice()),
                        None,
                    )
                    .unwrap();
                let mut buf = vec![];
                let res = builder.finish(0, &mut buf).unwrap();
                let meta = FileMeta {
                    smallest: Bytes::copy_from_slice(&res.smallest),
                    biggest: Bytes::copy_from_slice(&res.biggest),
                    ..Default::default()
                };
                (row as u64, meta)
            })
            .collect();
        // A blob table holding the values of rows `first..=last`.
        let blob_meta = |first: usize, last: usize| {
            let mut builder = BlobTableBuilder::new(100, NO_COMPRESSION, 0, 0, 4096, None);
            for row in first..=last {
                builder
                    .add_blob(
                        InnerKey::from_inner_buf(row_key(row).as_bytes()),
                        0,
                        b"blob",
                        None,
                    )
                    .unwrap();
            }
            let table = BlobTable::new(Arc::new(InMemFile::new(100, builder.finish()))).unwrap();
            FileMeta::from_blob_table(&table.to_blob_create())
        };

        // (first row, last row, read-ahead): spans 1, 2, 9, 10 and 20 SSTs.
        for (first, last, expected) in [(5, 5, 3), (5, 6, 2), (5, 13, 2), (5, 14, 1), (0, 19, 1)] {
            assert_eq!(
                blob_read_ahead_segments(&blob_meta(first, last), &bottom_ssts),
                expected,
                "rows {first}..={last}"
            );
        }
        assert_eq!(
            blob_read_ahead_segments(&blob_meta(5, 5), &[]),
            3,
            "no streamed SST level"
        );
    }
}
