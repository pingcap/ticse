// Copyright 2026 PingCAP, Inc.

//! Streamed compaction inputs.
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
    /// `depth + 1` slots. Segment `i` lives in `ring[i % ring.len()]`.
    ring: Vec<Slot>,
    /// Index into `segments`; `None` until the first read picks the start.
    cursor: Option<usize>,
    ftype: FileType,
    source: IaManager,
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
        depth: usize,
        ftype: FileType,
        source: IaManager,
    ) -> Self {
        let mut ring = Vec::with_capacity(depth + 1);
        ring.resize_with(depth + 1, || Slot::Empty);
        Self {
            segments,
            file_ranges,
            ring,
            cursor: None,
            ftype,
            source,
        }
    }

    fn slot_of(&self, index: usize) -> usize {
        index % self.ring.len()
    }

    fn spawn(&mut self, index: usize) {
        if index >= self.segments.len() {
            return;
        }
        let slot = self.slot_of(index);
        let ident = self.segments[index];
        let ftype = self.ftype;
        let source = self.source.clone();
        self.ring[slot] = Slot::InFlight(tokio::spawn(async move {
            source.fetch_segment(ident, ftype).await
        }));
        COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.inc();
    }

    /// Releases the segment at `index` without reading it.
    fn release(&mut self, index: usize) {
        let slot = self.slot_of(index);
        clear_slot(&mut self.ring[slot]);
    }

    /// Index of the segment holding `off` in `file_id`, or an error when the
    /// file is not in this buffer or the offset is past its data region.
    fn locate(&self, file_id: u64, off: u64) -> Result<usize> {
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
        let target = self.locate(file_id, off)?;
        match self.cursor {
            None => {
                // Start from the seek target rather than the head of the level:
                // a merge that begins mid-level must not download what precedes
                // it. This is why there is no separate seek hook.
                self.cursor = Some(target);
                for i in 0..self.ring.len() {
                    self.spawn(target + i);
                }
            }
            Some(current) if target < current => {
                COMPACTION_PREFETCH_BACKWARD_READ_TOTAL
                    .with_label_values(&[self.ftype.suffix()])
                    .inc();
                return Err(Error::IaMgr(format!(
                    "prefetch: backward read on file {file_id}: offset {off} is in segment {:?} \
                     but the cursor is at {:?}",
                    self.segments[target], self.segments[current]
                )));
            }
            Some(current) => {
                // Forward skips are normal: `ConcatIterator` abandons a table as
                // soon as it is exhausted and the merge stops at its end key, so
                // the tail of a level is often never read.
                for passed in current..target {
                    COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.inc_by(self.segments[passed].size());
                    self.release(passed);
                    self.spawn(passed + self.ring.len());
                }
                self.cursor = Some(target);
            }
        }

        let mut remaining = len;
        let mut index = target;
        let mut read_off = off;
        let mut stitched: Option<BytesMut> = None;
        loop {
            let data = self.take_ready(index).await?;
            let seg_start = self.segments[index].start_off;
            let begin = (read_off - seg_start) as usize;
            let take = remaining.min(data.len() - begin);
            remaining -= take;
            if remaining == 0 && stitched.is_none() {
                return Ok(data.slice(begin..begin + take));
            }
            stitched
                .get_or_insert_with(|| BytesMut::with_capacity(len))
                .extend_from_slice(&data[begin..begin + take]);
            if remaining == 0 {
                return Ok(stitched.take().unwrap().freeze());
            }
            // A blob value can be larger than one segment. Walk on, which also
            // advances the cursor, so the ring keeps its window ahead.
            read_off += take as u64;
            self.release(index);
            self.spawn(index + self.ring.len());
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
    async fn take_ready(&mut self, index: usize) -> Result<Bytes> {
        let slot = self.slot_of(index);
        if let Slot::Empty = self.ring[slot] {
            self.spawn(index);
        }
        let data = match std::mem::replace(&mut self.ring[slot], Slot::Empty) {
            Slot::Ready(data) => data,
            Slot::InFlight(handle) => {
                COMPACTION_PREFETCH_STARVED_TOTAL.inc();
                let wait_start = tikv_util::time::Instant::now_coarse();
                let data = handle
                    .await
                    .map_err(|err| {
                        Error::IaMgr(format!(
                            "prefetch: fetch of {:?} was cancelled: {err}",
                            self.segments[index]
                        ))
                    })?
                    .map_err(|err| {
                        Error::IaMgr(format!(
                            "prefetch: fetch of {:?} failed: {err}",
                            self.segments[index]
                        ))
                    })?;
                COMPACTION_PREFETCH_WAIT_SECONDS
                    .observe(wait_start.saturating_elapsed().as_secs_f64());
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
    depth: usize,
    source: IaManager,
}

impl Prefetcher {
    pub fn new(source: IaManager, depth: usize) -> Self {
        Self {
            buffers: StdMutex::new(vec![]),
            depth,
            source,
        }
    }

    fn add_buffer(&self, buffer: PrefetchBuffer) -> usize {
        let mut buffers = self.buffers.lock().unwrap();
        buffers.push(Arc::new(Mutex::new(buffer)));
        buffers.len() - 1
    }

    fn buffer(&self, id: usize) -> Arc<Mutex<PrefetchBuffer>> {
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
        let mut files = files.to_vec();
        files.sort_by(|a, b| a.1.smallest.cmp(&b.1.smallest));
        let metas = download_metas(&files, FileType::Sst, opts, dfs).await?;

        let segment_size = self.source.segment_size() as u64;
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
            self.depth,
            FileType::Sst,
            self.source.clone(),
        ));
        // Skip the old-region buffer entirely when no input has an old region.
        let old_buffer = (!old_segments.is_empty()).then(|| {
            self.add_buffer(PrefetchBuffer::new(
                old_segments,
                old_ranges,
                self.depth,
                FileType::Sst,
                self.source.clone(),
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
        let segment_size = self.source.segment_size() as u64;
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
            let offsets = blob_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
            let mut segments = vec![];
            let mut ranges = HashMap::new();
            push_segments(*file_id, &offsets, &mut segments, &mut ranges);
            let buffer_id = self.add_buffer(PrefetchBuffer::new(
                segments,
                ranges,
                self.depth,
                FileType::Blob,
                self.source.clone(),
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
    split: usize,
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
        let offsets = sst_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
        let new_region_end = footer.data_len() as u64;
        Ok(Self {
            split: offsets.partition_point(|&off| off <= new_region_end),
            offsets,
            new_region_end,
            has_old_region: footer.old_data_len() > 0,
        })
    }

    fn new_region(&self) -> &[u64] {
        &self.offsets[..self.split]
    }

    fn old_region(&self) -> Option<&[u64]> {
        // Starts one back so the shared boundary opens the first old segment.
        self.has_old_region.then(|| &self.offsets[self.split - 1..])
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
/// landed, so `locate` can binary search within this file only.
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

/// One input file read as a stream. The data region comes from the prefetch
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
    fn buffer_for(&self, off: u64) -> Arc<Mutex<PrefetchBuffer>> {
        let id = if off < self.new_region_end || self.buffer_ids.len() == 1 {
            self.buffer_ids[0]
        } else {
            self.buffer_ids[1]
        };
        self.prefetcher.buffer(id)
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
    /// `read_async`, which is what makes streaming happen at all.
    fn is_sync(&self) -> bool {
        false
    }

    /// Reaching a sync read means an iterator took the sync path over a
    /// streamed file. That is a bug, not a slow path, so do not block on
    /// the runtime here.
    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        Err(Error::IaMgr(format!(
            "prefetch: sync read on streamed file {}: offset {off}, length {length}",
            self.file_id
        )))
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        Err(Error::IaMgr(format!(
            "prefetch: sync read_at on streamed file {}: offset {offset}, length {}",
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
        let buffer = self.buffer_for(off);
        let mut buffer = buffer.lock().await;
        buffer.read(self.file_id, off, length).await
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read_async(offset, buf.len()).await?;
        buf.copy_from_slice(&data);
        Ok(())
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!("streamed compaction inputs are never mmapped")
    }

    fn mmap2(&self) -> Result<Bytes> {
        unimplemented!("streamed compaction inputs are never mmapped")
    }

    async fn mmap_range(&self, _offset: u64, _length: usize) -> Result<(Bytes, FileMmapGuard)> {
        unimplemented!("streamed compaction inputs are never mmapped")
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Ia
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dfs::InMemFs;

    const SEGMENT_SIZE: i64 = 16;
    const FILE_ID: u64 = 7;

    fn no_cache_manager(runtime: &tokio::runtime::Runtime, data: Bytes) -> IaManager {
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(FILE_ID, data, dfs::Options::default()))
            .unwrap();
        let opts = crate::ia::util::IaConfig {
            mode: crate::ia::util::IaMode::NoCache,
            segment_size: SEGMENT_SIZE,
            ..Default::default()
        }
        .to_manager_options_no_cache()
        .unwrap();
        IaManager::new_no_cache(opts, fs, runtime.handle().clone().into()).unwrap()
    }

    /// Four 16-byte segments over a 64-byte file.
    fn buffer_with(depth: usize, source: IaManager) -> PrefetchBuffer {
        let offsets: Vec<u64> = (0..=4).map(|i| i * SEGMENT_SIZE as u64).collect();
        let mut segments = vec![];
        let mut ranges = HashMap::new();
        push_segments(FILE_ID, &offsets, &mut segments, &mut ranges);
        PrefetchBuffer::new(segments, ranges, depth, FileType::Sst, source)
    }

    fn test_data() -> Bytes {
        Bytes::from((0u8..64).collect::<Vec<u8>>())
    }

    fn occupied(buffer: &PrefetchBuffer) -> usize {
        buffer
            .ring
            .iter()
            .filter(|s| !matches!(s, Slot::Empty))
            .count()
    }

    #[test]
    fn test_ring_holds_at_most_depth_plus_one_segments() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, source.clone());
            let first = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&first[..], &[0, 1, 2, 3]);
            assert_eq!(buffer.ring.len(), 2);
            assert!(occupied(&buffer) <= 2);

            // Stepping forward keeps the window the same size.
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert!(occupied(&buffer) <= 2);
            assert_eq!(buffer.cursor, Some(1));
        });
    }

    #[test]
    fn test_second_read_inside_one_segment_does_not_refetch() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(0, source.clone());
            let a = buffer.read(FILE_ID, 0, 4).await.unwrap();
            let b = buffer.read(FILE_ID, 8, 4).await.unwrap();
            assert_eq!(&a[..], &[0, 1, 2, 3]);
            assert_eq!(&b[..], &[8, 9, 10, 11]);
            assert_eq!(buffer.cursor, Some(0));
        });
    }

    #[test]
    fn test_forward_skip_succeeds_and_refills() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, source.clone());
            buffer.read(FILE_ID, 0, 1).await.unwrap();
            // Jump two segments ahead in one read: normal when a seek lands past
            // the tables the merge already finished with.
            let skipped = buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(&skipped[..], &[48, 49, 50, 51]);
            assert_eq!(buffer.cursor, Some(3));
            assert!(occupied(&buffer) <= 2);
        });
    }

    #[test]
    fn test_backward_read_is_an_error() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, source.clone());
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
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(2, source.clone());
            // A blob value larger than one segment spans three here.
            let data = buffer.read(FILE_ID, 8, 40).await.unwrap();
            assert_eq!(data.len(), 40);
            assert_eq!(&data[..], &(8u8..48).collect::<Vec<u8>>()[..]);
        });
    }

    #[test]
    fn test_drop_aborts_inflight_fetches() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let source = no_cache_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, source.clone());
            buffer.cursor = Some(0);
            buffer.spawn(0);
            let Slot::InFlight(handle) = &buffer.ring[0] else {
                panic!("expected an in-flight fetch");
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
}
