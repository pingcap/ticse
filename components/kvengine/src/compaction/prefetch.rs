// Copyright 2026 PingCAP, Inc.

//! IA compaction inputs.
//!
//! A merge walks its inputs in key order and reads each byte once, so an input
//! does not have to be resident as a whole. [`PrefetchedFile`] serves a file's
//! data region out of a small ring of segments that is refilled ahead of the
//! cursor, and its meta tail out of a copy downloaded when the file is opened.
//!
//! All files of one SST level share one [`PrefetchBuffer`] per region, because
//! the merge visits those files back to back in key order. Each blob table gets
//! its own buffer.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex as StdMutex},
};

use bytes::{Bytes, BytesMut};
use schema::schema::StorageClass;
use tokio::{sync::Mutex, task::JoinHandle};

use crate::{
    FileMeta,
    dfs::{self, Dfs, FileType},
    ia::{
        ia_file::{blob_segment_offsets, sst_segment_offsets},
        manager::IaManager,
        types::FileSegmentIdent,
    },
    metrics::*,
    table::{
        Error, Result,
        blobtable::{blobtable::BlobTable, builder::BlobFooter},
        file::{File, FileMmapGuard, InMemFile, MmapData},
        search,
        sstable::{self, SsTable},
    },
};

enum Slot {
    Empty,
    InFlight(JoinHandle<Result<Bytes>>),
    Ready(Bytes),
}

/// One ordered segment list, its prefetch ring, and its cursor. Holds the
/// prefetched bytes, not just a position.
struct PrefetchBuffer {
    /// Concatenated across files, each file's part in ascending offset order.
    segments: Vec<FileSegmentIdent>,
    /// Where each file's segments sit in `segments`, so a read can binary
    /// search within its own file. File ids are not ordered across the list.
    file_ranges: HashMap<u64, (usize, usize)>,
    /// `prefetch_segments + 1` slots. Segment `i` lives in slot
    /// `i % ring.len()`.
    ring: Vec<Slot>,
    /// Index into `segments`; `None` until the first read picks the start.
    cursor: Option<usize>,
    ftype: FileType,
    segment_source: IaManager,
}

/// Empties a slot and undoes its share of both gauges. The forward-skip path
/// and `Drop` both go through here so the two cannot drift apart.
fn clear_slot(slot: &mut Slot) {
    match std::mem::replace(slot, Slot::Empty) {
        Slot::InFlight(handle) => {
            handle.abort();
            COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.dec();
        }
        Slot::Ready(data) => {
            COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.dec();
            COMPACTION_PREFETCH_INFLIGHT_BYTES.sub(data.len() as i64);
        }
        Slot::Empty => {}
    }
}

impl Drop for PrefetchBuffer {
    fn drop(&mut self) {
        // Dropping the last `Arc<Prefetcher>` must stop the downloads: a failed
        // compaction should not keep paying for segments nobody will read.
        for slot in &mut self.ring {
            clear_slot(slot);
        }
    }
}

impl PrefetchBuffer {
    fn new(
        segments: Vec<FileSegmentIdent>,
        file_ranges: HashMap<u64, (usize, usize)>,
        prefetch_segments: usize,
        ftype: FileType,
        segment_source: IaManager,
    ) -> Self {
        let mut ring = Vec::with_capacity(prefetch_segments + 1);
        ring.resize_with(prefetch_segments + 1, || Slot::Empty);
        Self {
            segments,
            file_ranges,
            ring,
            cursor: None,
            ftype,
            segment_source,
        }
    }

    fn ring_slot_of(&self, index: usize) -> usize {
        index % self.ring.len()
    }

    fn spawn_fetch(&mut self, index: usize) {
        if index >= self.segments.len() {
            return;
        }
        let slot = self.ring_slot_of(index);
        let ident = self.segments[index];
        let ftype = self.ftype;
        let segment_source = self.segment_source.clone();
        self.ring[slot] = Slot::InFlight(tokio::spawn(async move {
            segment_source.fetch_segment(ident, ftype).await
        }));
        COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.inc();
    }

    /// Releases the segment at `index` without reading it.
    fn release_segment(&mut self, index: usize) {
        let slot = self.ring_slot_of(index);
        clear_slot(&mut self.ring[slot]);
    }

    /// Index of the segment holding `off` in `file_id`, or an error when the
    /// file is not in this buffer or the offset is past its data region.
    fn segment_index_of(&self, file_id: u64, off: u64) -> Result<usize> {
        let (start, end) = *self.file_ranges.get(&file_id).ok_or_else(|| {
            Error::IaMgr(format!("prefetch: file {file_id} is not in this buffer"))
        })?;
        let slice = &self.segments[start..end];
        let pos = search(slice.len(), |i| off < slice[i].end_off);
        if pos == slice.len() {
            return Err(Error::IaMgr(format!(
                "prefetch: file {file_id} offset {off} is past its last segment"
            )));
        }
        Ok(start + pos)
    }

    /// Reads `[off, off + len)` of `file_id`, stitching across segments when
    /// the range spans more than one. The cursor only moves forward;
    /// skipping over segments is normal and cheap, moving backwards is an
    /// error.
    async fn read(&mut self, file_id: u64, off: u64, len: usize) -> Result<Bytes> {
        let target_index = self.segment_index_of(file_id, off)?;
        match self.cursor {
            None => {
                // Start from the seek target rather than the head of the level:
                // a merge that begins mid-level must not download what precedes
                // it. This is why there is no separate seek hook.
                self.cursor = Some(target_index);
                for i in 0..self.ring.len() {
                    self.spawn_fetch(target_index + i);
                }
            }
            Some(cursor_index) if target_index < cursor_index => {
                COMPACTION_PREFETCH_BACKWARD_READ_TOTAL
                    .with_label_values(&[self.ftype.suffix()])
                    .inc();
                return Err(Error::IaMgr(format!(
                    "prefetch: backward read on file {file_id}: offset {off} is in segment {:?} \
                     but the cursor is at {:?}",
                    self.segments[target_index], self.segments[cursor_index]
                )));
            }
            Some(cursor_index) => {
                // Forward skips are normal: `ConcatIterator` abandons a table as
                // soon as it is exhausted and the merge stops at its end key, so
                // the tail of a level is often never read.
                let ring_len = self.ring.len();
                // Only [cursor_index, window_end) can be in the ring. The segment
                // at `cursor_index` was read, so it is not waste, and segments
                // past `window_end` were never fetched.
                let window_end = (cursor_index + ring_len).min(self.segments.len());
                let released_end = target_index.min(window_end);
                for passed_index in cursor_index + 1..released_end {
                    COMPACTION_PREFETCH_WASTED_BYTES_TOTAL
                        .inc_by(self.segments[passed_index].size());
                }
                for passed_index in cursor_index..released_end {
                    self.release_segment(passed_index);
                }
                // Top the window back up to [target_index, target_index + ring_len).
                // Slots for [target_index, window_end) keep their segments, and
                // `spawn_fetch` no-ops past the end of the level, so a far skip
                // costs O(ring) instead of one spawn-and-abort per passed segment.
                for index in target_index.max(window_end)..target_index + ring_len {
                    self.spawn_fetch(index);
                }
                self.cursor = Some(target_index);
            }
        }

        let mut remaining_len = len;
        let mut index = target_index;
        let mut read_off = off;
        let mut stitched: Option<BytesMut> = None;
        loop {
            let segment_data = self.wait_for_segment(index).await?;
            let begin = (read_off - self.segments[index].start_off) as usize;
            let take_len = remaining_len.min(segment_data.len() - begin);
            remaining_len -= take_len;
            if remaining_len == 0 && stitched.is_none() {
                return Ok(segment_data.slice(begin..begin + take_len));
            }
            let stitched_buf = stitched.get_or_insert_with(|| BytesMut::with_capacity(len));
            stitched_buf.extend_from_slice(&segment_data[begin..begin + take_len]);
            if remaining_len == 0 {
                return Ok(stitched_buf.split().freeze());
            }
            // A blob value can be larger than one segment. Walk on, which also
            // advances the cursor, so the ring keeps its window ahead.
            read_off += take_len as u64;
            self.release_segment(index);
            self.spawn_fetch(index + self.ring.len());
            index += 1;
            self.cursor = Some(index);
            if index >= self.segments.len() {
                return Err(Error::IaMgr(format!(
                    "prefetch: file {file_id} read of {len} bytes at {off} ran past the last \
                     segment"
                )));
            }
        }
    }

    /// Waits for the segment at `index` and leaves it in the ring, so a second
    /// read inside the same segment does not refetch it.
    async fn wait_for_segment(&mut self, index: usize) -> Result<Bytes> {
        let slot = self.ring_slot_of(index);
        if let Slot::Empty = self.ring[slot] {
            self.spawn_fetch(index);
        }
        let data = match std::mem::replace(&mut self.ring[slot], Slot::Empty) {
            Slot::Ready(data) => data,
            Slot::InFlight(handle) => {
                // A finished handle just has not been consumed yet; only an
                // actual wait means the window was empty.
                let starved = !handle.is_finished();
                if starved {
                    COMPACTION_PREFETCH_STARVED_TOTAL.inc();
                }
                let wait_start = tikv_util::time::Instant::now_coarse();
                // The slot is already Empty on the error paths, so `clear_slot`
                // will never see this fetch: undo its gauge share here.
                let data = match handle.await {
                    Ok(Ok(data)) => data,
                    Ok(Err(err)) => {
                        COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.dec();
                        return Err(Error::IaMgr(format!(
                            "prefetch: fetch of {:?} failed: {err}",
                            self.segments[index]
                        )));
                    }
                    Err(err) => {
                        COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.dec();
                        return Err(Error::IaMgr(format!(
                            "prefetch: fetch of {:?} was cancelled: {err}",
                            self.segments[index]
                        )));
                    }
                };
                if starved {
                    COMPACTION_PREFETCH_WAIT_SECONDS
                        .observe(wait_start.saturating_elapsed().as_secs_f64());
                }
                COMPACTION_PREFETCH_INFLIGHT_BYTES.add(data.len() as i64);
                data
            }
            Slot::Empty => unreachable!("just spawned"),
        };
        self.ring[slot] = Slot::Ready(data.clone());
        Ok(data)
    }
}

/// One per compaction. Owns every buffer for this request, so dropping it
/// aborts everything still in flight.
pub struct Prefetcher {
    buffers: StdMutex<Vec<Arc<Mutex<PrefetchBuffer>>>>,
    prefetch_segments: usize,
    segment_source: IaManager,
}

impl Prefetcher {
    pub fn new(segment_source: IaManager, prefetch_segments: usize) -> Self {
        Self {
            buffers: StdMutex::new(vec![]),
            prefetch_segments,
            segment_source,
        }
    }

    fn add_buffer(&self, buffer: PrefetchBuffer) -> usize {
        let mut buffers = self.buffers.lock().unwrap();
        buffers.push(Arc::new(Mutex::new(buffer)));
        buffers.len() - 1
    }

    fn buffer_by_id(&self, id: usize) -> Arc<Mutex<PrefetchBuffer>> {
        self.buffers.lock().unwrap()[id].clone()
    }

    /// All SSTs of one level share two buffers: new regions in one, old in the
    /// other. `files` is sorted by `FileMeta.smallest` internally, so callers
    /// do not have to pre-sort.
    pub async fn open_sst_level(
        self: &Arc<Self>,
        files: &[(u64, FileMeta)],
        opts: dfs::Options,
        dfs: &dyn Dfs,
    ) -> Result<Vec<Arc<dyn File>>> {
        // Without this a columnar input reaches `SstLayout::parse` and fails
        // with a footer mismatch, which reads like a corrupt file rather than
        // a routing bug.
        if let Some((file_id, fm)) = files.iter().find(|(_, fm)| fm.file_type != FileType::Sst) {
            return Err(Error::IaMgr(format!(
                "prefetch: IA compaction supports SST inputs only, but file {file_id} is {:?}",
                fm.file_type
            )));
        }
        let mut files = files.to_vec();
        files.sort_by(|a, b| a.1.smallest.cmp(&b.1.smallest));
        let metas = download_metas(&files, FileType::Sst, opts, dfs).await?;

        let segment_size = self.segment_source.segment_size() as u64;
        let mut new_segments = vec![];
        let mut new_ranges = HashMap::new();
        let mut old_segments = vec![];
        let mut old_ranges = HashMap::new();
        let mut opened = Vec::with_capacity(files.len());

        for ((file_id, file_meta), meta) in files.iter().zip(metas) {
            let meta_off = file_meta.table_meta_off as u64;
            let layout = SstLayout::parse(*file_id, &meta, meta_off, segment_size)?;
            push_segments(
                *file_id,
                layout.new_region(),
                &mut new_segments,
                &mut new_ranges,
            );
            if let Some(old_region) = layout.old_region() {
                push_segments(*file_id, old_region, &mut old_segments, &mut old_ranges);
            }
            opened.push((
                *file_id,
                meta_off + meta.len() as u64,
                meta,
                layout.new_region_end,
            ));
        }

        let new_buffer = self.add_buffer(PrefetchBuffer::new(
            new_segments,
            new_ranges,
            self.prefetch_segments,
            FileType::Sst,
            self.segment_source.clone(),
        ));
        // Skip the old-region buffer entirely when no input has an old region.
        let old_buffer = (!old_segments.is_empty()).then(|| {
            self.add_buffer(PrefetchBuffer::new(
                old_segments,
                old_ranges,
                self.prefetch_segments,
                FileType::Sst,
                self.segment_source.clone(),
            ))
        });

        Ok(opened
            .into_iter()
            .map(|(file_id, size, meta, new_region_end)| {
                let mut buffer_ids = vec![new_buffer];
                buffer_ids.extend(old_buffer);
                Arc::new(PrefetchedFile {
                    prefetcher: self.clone(),
                    buffer_ids,
                    new_region_end,
                    file_id,
                    size,
                    meta_off: size - meta.len() as u64,
                    meta,
                }) as Arc<dyn File>
            })
            .collect())
    }

    /// One buffer per blob table: a blob table's entries are written in key
    /// order by the merge loop, so each table is read forward on its own.
    pub async fn open_blob_tables(
        self: &Arc<Self>,
        files: &[(u64, FileMeta)],
        opts: dfs::Options,
        dfs: &dyn Dfs,
    ) -> Result<Vec<Arc<dyn File>>> {
        let metas = download_metas(files, FileType::Blob, opts, dfs).await?;
        let segment_size = self.segment_source.segment_size() as u64;
        let mut opened = Vec::with_capacity(files.len());

        for ((file_id, file_meta), meta) in files.iter().zip(metas) {
            let meta_off = file_meta.table_meta_off as u64;
            let meta_file = InMemFile::new(*file_id, meta.clone());
            let footer_data = meta_file.read_footer(BlobTable::footer_size())?;
            let mut footer = BlobFooter::default();
            footer.unmarshal(&footer_data);
            if !footer.is_match() {
                return Err(Error::IaMgr(format!(
                    "prefetch: blob table {file_id} footer not match"
                )));
            }
            if meta_off != footer.index_offset as u64 {
                return Err(Error::IaMgr(format!(
                    "prefetch: blob table {file_id} meta offset {meta_off} does not match footer {}",
                    footer.index_offset
                )));
            }
            let offsets = blob_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
            let mut segments = vec![];
            let mut ranges = HashMap::new();
            push_segments(*file_id, &offsets, &mut segments, &mut ranges);
            let buffer_id = self.add_buffer(PrefetchBuffer::new(
                segments,
                ranges,
                self.prefetch_segments,
                FileType::Blob,
                self.segment_source.clone(),
            ));
            let size = meta_off + meta.len() as u64;
            opened.push(Arc::new(PrefetchedFile {
                prefetcher: self.clone(),
                buffer_ids: vec![buffer_id],
                // A blob table has one region, so every offset routes to it.
                new_region_end: u64::MAX,
                file_id: *file_id,
                size,
                meta_off,
                meta,
            }) as Arc<dyn File>);
        }
        Ok(opened)
    }
}

/// One SST's segment boundaries, split at the boundary between its new and old
/// regions. The two regions are physically disjoint, and
/// `SegmentOffsetsBuilder` pushes `footer.data_len()` as an explicit boundary,
/// so the split is exact.
struct SstLayout {
    offsets: Vec<u64>,
    new_region_offset_count: usize,
    new_region_end: u64,
    has_old_region: bool,
}

impl SstLayout {
    fn parse(file_id: u64, meta: &Bytes, meta_off: u64, segment_size: u64) -> Result<Self> {
        let meta_file = InMemFile::new(file_id, meta.clone());
        let footer_data = meta_file.read_footer(SsTable::footer_size())?;
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        if !footer.is_match() {
            return Err(Error::IaMgr(format!(
                "prefetch: sst {file_id} footer not match"
            )));
        }
        // The meta offset comes from the request, and every offset below is read
        // relative to it; a wrong one would underflow instead of failing cleanly.
        if meta_off != footer.meta_offset() as u64 {
            return Err(Error::IaMgr(format!(
                "prefetch: sst {file_id} meta offset {meta_off} does not match footer {}",
                footer.meta_offset()
            )));
        }
        let offsets = sst_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
        let new_region_end = footer.data_len() as u64;
        Ok(Self {
            new_region_offset_count: offsets.partition_point(|&off| off <= new_region_end),
            offsets,
            new_region_end,
            has_old_region: footer.old_data_len() > 0,
        })
    }

    fn new_region(&self) -> &[u64] {
        &self.offsets[..self.new_region_offset_count]
    }

    fn old_region(&self) -> Option<&[u64]> {
        // Starts one back so the shared boundary opens the first old segment.
        self.has_old_region
            .then(|| &self.offsets[self.new_region_offset_count - 1..])
    }
}

/// Downloads every file's meta tail concurrently. This is the fixed cost paid
/// before any merge work starts.
async fn download_metas(
    files: &[(u64, FileMeta)],
    ftype: FileType,
    opts: dfs::Options,
    dfs: &dyn Dfs,
) -> Result<Vec<Bytes>> {
    let start = tikv_util::time::Instant::now_coarse();
    let reads = files.iter().map(|(file_id, file_meta)| {
        let opts = opts
            .with_type(ftype)
            .with_start_off(file_meta.table_meta_off as u64);
        dfs.read_file(*file_id, opts)
    });
    let metas = futures::future::try_join_all(reads).await?;
    COMPACTION_PREFETCH_META_SECONDS.observe(start.saturating_elapsed().as_secs_f64());
    Ok(metas)
}

/// Appends one file's segment boundaries as idents and records where they
/// landed, so `segment_index_of` can binary search within this file only.
fn push_segments(
    file_id: u64,
    offsets: &[u64],
    segments: &mut Vec<FileSegmentIdent>,
    ranges: &mut HashMap<u64, (usize, usize)>,
) {
    let start = segments.len();
    for pair in offsets.windows(2) {
        segments.push(FileSegmentIdent::new(file_id, pair[0], pair[1]));
    }
    ranges.insert(file_id, (start, segments.len()));
}

/// One IA compaction input. The data region comes from the prefetch
/// ring; the meta tail was downloaded when the file was opened, which is what
/// lets the synchronous footer, index and filter reads work unchanged.
pub struct PrefetchedFile {
    prefetcher: Arc<Prefetcher>,
    /// `[new, old]` for an SST with an old region, `[new]` or `[data]`
    /// otherwise.
    buffer_ids: Vec<usize>,
    /// SST only: offsets below this go to `buffer_ids[0]`, at or above to the
    /// old-region buffer. The two regions are physically disjoint.
    new_region_end: u64,
    file_id: u64,
    size: u64,
    meta: Bytes,
    meta_off: u64,
}

impl PrefetchedFile {
    fn buffer_for_offset(&self, off: u64) -> Arc<Mutex<PrefetchBuffer>> {
        let id = if off < self.new_region_end || self.buffer_ids.len() == 1 {
            self.buffer_ids[0]
        } else {
            self.buffer_ids[1]
        };
        self.prefetcher.buffer_by_id(id)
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

    /// Reaching a sync read means an iterator took the sync path over an IA
    /// input. That is a bug, not a slow path, so do not block on the runtime
    /// here.
    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        Err(Error::IaMgr(format!(
            "prefetch: sync read on IA input {}: offset {off}, length {length}",
            self.file_id
        )))
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        Err(Error::IaMgr(format!(
            "prefetch: sync read_at on IA input {}: offset {offset}, length {}",
            self.file_id,
            buf.len()
        )))
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        if off < self.meta_off || off + length as u64 > self.size {
            return Err(Error::IaMgr(format!(
                "prefetch: file {} read table meta out of range: offset {off}, length {length}",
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
        buffer.read(self.file_id, off, length).await
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read_async(offset, buf.len()).await?;
        buf.copy_from_slice(&data);
        Ok(())
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!("IA compaction inputs are never mmapped")
    }

    fn mmap2(&self) -> Result<Bytes> {
        unimplemented!("IA compaction inputs are never mmapped")
    }

    async fn mmap_range(&self, _offset: u64, _length: usize) -> Result<(Bytes, FileMmapGuard)> {
        unimplemented!("IA compaction inputs are never mmapped")
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Ia
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

/// Serializes tests that assert on the process-global prefetch metrics.
/// Every test that reads or bumps those counters must hold it, in this module
/// and in the IA-compaction tests, or delta assertions race.
#[cfg(test)]
pub(crate) fn metrics_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: StdMutex<()> = StdMutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dfs::InMemFs;

    const SEGMENT_SIZE: i64 = 16;
    const FILE_ID: u64 = 7;

    fn no_cache_manager_over(fs: Arc<InMemFs>, runtime: &tokio::runtime::Runtime) -> IaManager {
        let opts = crate::ia::util::IaConfig {
            mode: crate::ia::util::IaMode::NoCache,
            segment_size: SEGMENT_SIZE,
            ..Default::default()
        }
        .to_manager_options_no_cache()
        .unwrap();
        IaManager::new_no_cache(opts, fs, runtime.handle().clone().into()).unwrap()
    }

    fn no_cache_manager(runtime: &tokio::runtime::Runtime, data: Bytes) -> IaManager {
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(FILE_ID, data, dfs::Options::default()))
            .unwrap();
        no_cache_manager_over(fs, runtime)
    }

    /// Four 16-byte segments over a 64-byte file.
    fn buffer_with(prefetch_segments: usize, segment_source: IaManager) -> PrefetchBuffer {
        let offsets: Vec<u64> = (0..=4).map(|i| i * SEGMENT_SIZE as u64).collect();
        let mut segments = vec![];
        let mut ranges = HashMap::new();
        push_segments(FILE_ID, &offsets, &mut segments, &mut ranges);
        PrefetchBuffer::new(
            segments,
            ranges,
            prefetch_segments,
            FileType::Sst,
            segment_source,
        )
    }

    fn test_data() -> Bytes {
        Bytes::from((0u8..64).collect::<Vec<u8>>())
    }

    fn occupied_slot_count(buffer: &PrefetchBuffer) -> usize {
        buffer
            .ring
            .iter()
            .filter(|s| !matches!(s, Slot::Empty))
            .count()
    }

    #[test]
    fn test_ring_holds_at_most_prefetch_segments_plus_one() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            let first = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&first[..], &[0, 1, 2, 3]);
            assert_eq!(buffer.ring.len(), 2);
            assert!(occupied_slot_count(&buffer) <= 2);

            // Stepping forward keeps the window the same size.
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert!(occupied_slot_count(&buffer) <= 2);
            assert_eq!(buffer.cursor, Some(1));
        });
    }

    #[test]
    fn test_second_read_inside_one_segment_does_not_refetch() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(0, segment_source.clone());
            let a = buffer.read(FILE_ID, 0, 4).await.unwrap();
            let b = buffer.read(FILE_ID, 8, 4).await.unwrap();
            assert_eq!(&a[..], &[0, 1, 2, 3]);
            assert_eq!(&b[..], &[8, 9, 10, 11]);
            assert_eq!(buffer.cursor, Some(0));
        });
    }

    #[test]
    fn test_forward_skip_succeeds_and_refills() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.read(FILE_ID, 0, 1).await.unwrap();
            // Jump two segments ahead in one read: normal when a seek lands past
            // the tables the merge already finished with.
            let skipped = buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(&skipped[..], &[48, 49, 50, 51]);
            assert_eq!(buffer.cursor, Some(3));
            assert!(occupied_slot_count(&buffer) <= 2);
        });
    }

    #[test]
    fn test_backward_read_is_an_error() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.read(FILE_ID, 32, 4).await.unwrap();
            let err = buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            assert!(
                format!("{err}").contains("backward read"),
                "unexpected error: {}",
                err
            );
        });
    }

    #[test]
    fn test_read_stitches_across_segments() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(2, segment_source.clone());
            // A blob value larger than one segment spans three here.
            let data = buffer.read(FILE_ID, 8, 40).await.unwrap();
            assert_eq!(data.len(), 40);
            assert_eq!(&data[..], &(8u8..48).collect::<Vec<u8>>()[..]);
        });
    }

    #[test]
    fn test_starved_does_not_count_a_finished_fetch() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.cursor = Some(0);
            buffer.spawn_fetch(0);
            // Wait until the fetch has finished but is still unconsumed.
            loop {
                let Slot::InFlight(handle) = &buffer.ring[0] else {
                    unreachable!("spawn_fetch(0) always fills slot 0");
                };
                if handle.is_finished() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let before = COMPACTION_PREFETCH_STARVED_TOTAL.get();
            let data = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&data[..], &[0, 1, 2, 3]);
            assert_eq!(
                COMPACTION_PREFETCH_STARVED_TOTAL.get(),
                before,
                "consuming a finished fetch is not starvation"
            );
        });
    }

    #[test]
    fn test_wasted_bytes_skips_read_and_never_fetched_segments() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            // Ring of 2: window is {0, 1} after the first read.
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            let before = COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get();
            // Stepping to the next segment skips nothing: segment 0 was read.
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert_eq!(
                COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get(),
                before,
                "a fully-read segment is not waste"
            );
            // Jump from segment 1 over segment 2 (in the ring) to segment 3:
            // only segment 2 was fetched and then skipped.
            let before = COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get();
            buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(
                COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get() - before,
                SEGMENT_SIZE as u64,
                "only the fetched-but-unread segment counts"
            );

            // Ring of 1: jump from segment 0 straight to 3. Segments 1 and 2
            // were never fetched, segment 0 was read, so nothing is wasted.
            let mut buffer = buffer_with(0, segment_source.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            let before = COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get();
            buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(
                COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get(),
                before,
                "segments that were never fetched are not waste"
            );
        });
    }

    #[test]
    fn test_fetch_failure_frees_the_inflight_segments_gauge() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // No file in the store, so every fetch fails.
        let segment_source = no_cache_manager_over(Arc::new(InMemFs::new()), &runtime);
        runtime.block_on(async {
            let before = COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.get();
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            drop(buffer);
            assert_eq!(
                COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.get(),
                before,
                "a failed fetch must not leak the in-flight gauge"
            );
        });
    }

    /// The sync entry points and every malformed-range read must come back as
    /// errors, never panics: a compaction hitting them fails one request, not
    /// the worker.
    #[test]
    fn test_prefetched_file_bad_reads_error_instead_of_panicking() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let file = PrefetchedFile {
                prefetcher: Arc::new(Prefetcher::new(segment_source.clone(), 1)),
                buffer_ids: vec![],
                new_region_end: u64::MAX,
                file_id: FILE_ID,
                size: 100,
                meta: Bytes::from(vec![0u8; 20]),
                meta_off: 80,
            };
            assert!(file.read(0, 4).is_err());
            assert!(file.read_at(&mut [0u8; 4], 0).is_err());
            // Below the meta tail and past the end of the file.
            assert!(file.read_table_meta(79, 2).is_err());
            assert!(file.read_table_meta(95, 10).is_err());
            assert_eq!(file.read_table_meta(80, 20).unwrap().len(), 20);
            assert_eq!(file.read_async(85, 5).await.unwrap().len(), 5);

            // A buffer rejects files it does not hold and offsets past the end.
            let mut buffer = buffer_with(1, segment_source.clone());
            assert!(buffer.read(FILE_ID + 1, 0, 4).await.is_err());
            assert!(buffer.read(FILE_ID, 64, 4).await.is_err());
            // A read running past the last segment is an error, not a panic.
            assert!(buffer.read(FILE_ID, 56, 32).await.is_err());
        });
    }

    /// An IA-read SST must route iteration through the async path
    /// (`is_sync() == false`) and walk every version of every key — the old
    /// region included — without touching a sync read.
    #[test]
    fn test_ia_sstable_iterates_fully_via_async_path() {
        use cloud_encryption::EncryptionState;

        use crate::{
            WRITE_CF,
            table::{
                Iterator,
                sstable::{BlockCache, test_util::new_table_builder_for_test},
            },
        };

        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let sst_id = 31;
        let mut builder = new_table_builder_for_test(sst_id);
        for i in 0..1000 {
            let key = format!("{:08}", i);
            // Two versions per key so the old region is populated and read.
            for version in [2u64, 1] {
                let value_buf = crate::table::Value::encode_buf(0u8, &[0], version, key.as_bytes());
                let value = crate::table::Value::decode(value_buf.as_slice());
                builder
                    .add(
                        crate::table::InnerKey::from_inner_buf(key.as_bytes()),
                        &value,
                        None,
                    )
                    .unwrap();
            }
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        runtime
            .block_on(fs.create(sst_id, Bytes::from(buf), dfs::Options::default()))
            .unwrap();
        let segment_source = no_cache_manager_over(fs.clone(), &runtime);

        runtime.block_on(async {
            let segment_source = segment_source.clone();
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
            let prefetcher = Arc::new(Prefetcher::new(segment_source, 2));
            let file = prefetcher
                .open_sst_level(&[(sst_id, file_meta)], dfs::Options::default(), fs.as_ref())
                .await
                .unwrap()
                .pop()
                .unwrap();
            assert!(!file.is_sync(), "IA inputs must route to async reads");

            let table = SsTable::new(file, BlockCache::None, EncryptionState::Disabled).unwrap();
            let mut iter = table.new_iterator(false, false);
            iter.rewind_async().await;
            let mut entries = 0;
            while iter.valid() {
                entries += 1;
                crate::next_all_version_async!(iter);
            }
            assert_eq!(
                entries, 2000,
                "every version of every key, old region included"
            );
        });
    }

    /// A consumed-then-emptied slot refetches on demand instead of erroring.
    #[test]
    fn test_read_refetches_an_empty_slot_on_demand() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            // Cursor parked on segment 0 with nothing spawned.
            buffer.cursor = Some(0);
            let data = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&data[..], &[0, 1, 2, 3]);
        });
    }

    #[test]
    fn test_cancelled_fetch_surfaces_as_an_error_not_a_hang() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.cursor = Some(0);
            buffer.spawn_fetch(0);
            let Slot::InFlight(handle) = &buffer.ring[0] else {
                unreachable!("spawn_fetch(0) always fills slot 0");
            };
            handle.abort();
            let err = buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            assert!(
                format!("{err}").contains("cancelled"),
                "unexpected error: {}",
                err
            );
        });
    }

    /// A corrupt meta tail must fail the open with an error, not a panic, for
    /// both SSTs and blob tables.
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
        let segment_source = no_cache_manager_over(fs.clone(), &runtime);
        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: 0,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: 64,
                ..Default::default()
            };
            let prefetcher = Arc::new(Prefetcher::new(segment_source.clone(), 1));
            let err = prefetcher
                .open_sst_level(
                    &[(FILE_ID, file_meta.clone())],
                    dfs::Options::default(),
                    fs.as_ref(),
                )
                .await
                .err()
                .unwrap();
            assert!(format!("{err}").contains("footer not match"), "{}", err);

            let err = prefetcher
                .open_blob_tables(
                    &[(FILE_ID, file_meta)],
                    dfs::Options::default(),
                    fs.as_ref(),
                )
                .await
                .err()
                .unwrap();
            assert!(format!("{err}").contains("footer not match"), "{}", err);
        });
    }

    /// The rest of the `File` surface: byte-exact `read_at_async`, the IA
    /// storage class, downcast, and the never-mmapped contract.
    #[test]
    fn test_prefetched_file_small_surface() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let prefetcher = Arc::new(Prefetcher::new(segment_source.clone(), 1));
            // The data region below `meta_off` routes through a buffer over the
            // whole 64-byte file; the meta tail is served from the copy.
            let buffer_id = prefetcher.add_buffer(buffer_with(1, segment_source.clone()));
            let file = Arc::new(PrefetchedFile {
                prefetcher,
                buffer_ids: vec![buffer_id],
                new_region_end: u64::MAX,
                file_id: FILE_ID,
                size: 84,
                meta: Bytes::from(vec![0u8; 20]),
                meta_off: 64,
            });
            let mut buf = [0u8; 4];
            file.read_at_async(&mut buf, 8).await.unwrap();
            assert_eq!(buf, [8, 9, 10, 11]);
            assert!(matches!(file.storage_class(), StorageClass::Ia));
            let any = file.clone().as_any();
            assert!(any.downcast_ref::<PrefetchedFile>().is_some());
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    file.mmap().ok();
                }))
                .is_err()
            );
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    file.mmap2().ok();
                }))
                .is_err()
            );
            assert!(
                futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
                    file.mmap_range(0, 1)
                ))
                .await
                .is_err()
            );
        });
    }

    /// The no-cache manager errors by caller name on cached-only entry points
    /// instead of silently no-opping, and `IaConfig::disabled` stays disabled.
    #[test]
    fn test_no_cache_manager_rejects_cached_entry_points() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let segment_source = no_cache_manager(&runtime, test_data());
        let err = runtime
            .block_on(segment_source.flush_tasks(std::time::Duration::from_secs(1)))
            .unwrap_err();
        assert!(
            format!("{err}").contains("unavailable on a no-cache IA manager"),
            "{}",
            err
        );
        assert_eq!(
            crate::ia::util::IaConfig::disabled().mode,
            crate::ia::util::IaMode::Disabled
        );
    }

    #[test]
    fn test_drop_aborts_inflight_fetches() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let segment_source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, segment_source.clone());
            buffer.cursor = Some(0);
            buffer.spawn_fetch(0);
            let Slot::InFlight(handle) = &buffer.ring[0] else {
                unreachable!("spawn_fetch(0) always fills slot 0");
            };
            let abort_handle = handle.abort_handle();
            drop(buffer);
            // Switching the fetch to `spawn_blocking` would silently break this
            // and nothing else would notice, so it gets its own test. Sleep
            // rather than yield: the cancellation is delivered by a worker
            // thread, which yielding inside this task does not let run.
            for _ in 0..50 {
                if abort_handle.is_finished() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(
                abort_handle.is_finished(),
                "dropping the buffer must abort its in-flight fetch"
            );
        });
    }

    /// The meta offset comes from the request. One that disagrees with the
    /// footer must fail the open, not underflow the offset arithmetic.
    #[test]
    fn test_open_rejects_a_meta_offset_that_disagrees_with_the_footer() {
        use crate::{WRITE_CF, table::sstable::test_util::new_table_builder_for_test};

        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let sst_id = 41;
        let mut builder = new_table_builder_for_test(sst_id);
        for i in 0..100 {
            let key = format!("{:08}", i);
            let value_buf = crate::table::Value::encode_buf(0u8, &[0], 1, key.as_bytes());
            builder
                .add(
                    crate::table::InnerKey::from_inner_buf(key.as_bytes()),
                    &crate::table::Value::decode(value_buf.as_slice()),
                    None,
                )
                .unwrap();
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        runtime
            .block_on(fs.create(sst_id, Bytes::from(buf), dfs::Options::default()))
            .unwrap();
        let segment_source = no_cache_manager_over(fs.clone(), &runtime);
        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: WRITE_CF as i8,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: res.meta_offset + 1,
                ..Default::default()
            };
            let prefetcher = Arc::new(Prefetcher::new(segment_source, 2));
            let err = prefetcher
                .open_sst_level(&[(sst_id, file_meta)], dfs::Options::default(), fs.as_ref())
                .await
                .err();
            assert!(
                matches!(&err, Some(Error::IaMgr(msg)) if msg.contains("does not match footer")),
                "unexpected result: {err:?}"
            );
        });
    }

    /// A columnar input can only arrive here through a routing bug, so it must
    /// name the routing, not fail later as a footer mismatch.
    #[test]
    fn test_open_sst_level_rejects_non_sst_input() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let segment_source = no_cache_manager_over(fs.clone(), &runtime);
        let file_meta = FileMeta {
            cf: crate::WRITE_CF as i8,
            level: 1,
            file_type: FileType::Columnar,
            table_meta_off: 4096,
            ..Default::default()
        };
        runtime.block_on(async {
            let prefetcher = Arc::new(Prefetcher::new(segment_source, 2));
            let err = prefetcher
                .open_sst_level(&[(51, file_meta)], dfs::Options::default(), fs.as_ref())
                .await
                .err();
            assert!(
                matches!(&err, Some(Error::IaMgr(msg))
                    if msg.contains("SST inputs only") && msg.contains("Columnar")),
                "unexpected result: {err:?}"
            );
        });
    }
}
