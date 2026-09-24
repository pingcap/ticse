// Copyright 2026 PingCAP, Inc.

//! IA compaction inputs. A merge reads each input byte once in key order, so
//! [`PrefetchedFile`] serves the data region from a small prefetch window of
//! segments fetched ahead of the cursor, and the meta tail from a copy
//! downloaded at open. One SST level shares one [`PrefetchBuffer`] per region;
//! each blob table gets its own.

use std::{collections::HashMap, ops::Range, sync::Arc};

use bytes::Bytes;
use futures::future::try_join_all;
use schema::schema::StorageClass;
use tikv_util::time::Instant;
use tokio::{sync::Mutex, task::JoinHandle};

#[cfg(test)]
use crate::ia::util::{IaConfig, IaMode};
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

/// One ordered segment list, its prefetch window, and its cursor. Holds the
/// prefetched bytes, not just a position.
struct PrefetchBuffer {
    /// Concatenated across files, each file's part in ascending offset order.
    segments: Vec<FileSegmentIdent>,
    /// Where each file's segments sit in `segments`, so a read can binary
    /// search within its own file. File ids are not ordered across the list.
    file_ranges: HashMap<u64, Range<usize>>,
    /// Fixed `ia_prefetch_segments + 1` slots. Segment `i` lives in slot
    /// `i % window.len()`, so the resident segment count stays constant
    /// regardless of file size.
    window: Vec<Slot>,
    /// Index into `segments`; `None` until the first read picks the start.
    cursor: Option<usize>,
    ftype: FileType,
    ia_mgr: IaManager,
}

/// Empties a slot and undoes its share of both gauges. All paths that clear a
/// slot go through here so the two gauges cannot drift apart.
fn clear_slot(slot: &mut Slot) {
    match std::mem::replace(slot, Slot::Empty) {
        Slot::InFlight(handle) => {
            handle.abort();
            ENGINE_COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.dec();
        }
        Slot::Ready(data) => {
            ENGINE_COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.dec();
            ENGINE_COMPACTION_PREFETCH_RESIDENT_BYTES.sub(data.len() as i64);
        }
        Slot::Empty => {}
    }
}

impl Drop for PrefetchBuffer {
    fn drop(&mut self) {
        // Dropping the last `PrefetchedFile` on this buffer must stop the
        // downloads: a failed compaction should not keep paying for segments
        // nobody will read.
        for slot in &mut self.window {
            clear_slot(slot);
        }
    }
}

impl PrefetchBuffer {
    fn new(
        segments: Vec<FileSegmentIdent>,
        file_ranges: HashMap<u64, Range<usize>>,
        prefetch_segments: usize,
        ftype: FileType,
        ia_mgr: IaManager,
    ) -> Self {
        let mut window = Vec::with_capacity(prefetch_segments + 1);
        window.resize_with(prefetch_segments + 1, || Slot::Empty);
        Self {
            segments,
            file_ranges,
            window,
            cursor: None,
            ftype,
            ia_mgr,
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
        let ia_mgr = self.ia_mgr.clone();
        self.window[slot] = Slot::InFlight(tokio::spawn(async move {
            ia_mgr.fetch_segment(ident, ftype).await
        }));
        ENGINE_COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.inc();
    }

    /// Releases the segment at `index` without reading it.
    fn release_segment(&mut self, index: usize) {
        let slot = index % self.window.len();
        clear_slot(&mut self.window[slot]);
    }

    /// Index of the segment holding `off` in `file_id`, or an error when the
    /// file is not in this buffer or the offset is past its data region.
    fn segment_index_of(&self, file_id: u64, off: u64) -> Result<usize> {
        let range = self.file_ranges.get(&file_id).cloned().ok_or_else(|| {
            Error::IaMgr(format!("prefetch: file {file_id} is not in this buffer"))
        })?;
        let slice = &self.segments[range.clone()];
        let pos = search(slice.len(), |i| off < slice[i].end_off);
        if pos == slice.len() {
            return Err(Error::IaMgr(format!(
                "prefetch: file {file_id} offset {off} is past its last segment"
            )));
        }
        if off < slice[pos].start_off {
            return Err(Error::IaMgr(format!(
                "prefetch: file {file_id} offset {off} is before its first segment"
            )));
        }
        Ok(range.start + pos)
    }

    /// Reads `[off, off + len)` of `file_id` from one segment. The cursor only
    /// moves forward; skipping over segments is normal and cheap, moving
    /// backwards is an error.
    async fn read(&mut self, file_id: u64, off: u64, len: usize) -> Result<Bytes> {
        let target_index = self.segment_index_of(file_id, off)?;
        match self.cursor {
            None => {
                // Start from the seek target rather than the head of the level:
                // a merge that begins mid-level must not download what precedes
                // it. This is why there is no separate seek hook.
                self.cursor = Some(target_index);
                for i in 0..self.window.len() {
                    self.spawn_fetch(target_index + i);
                }
            }
            Some(cursor_index) if target_index < cursor_index => {
                ENGINE_COMPACTION_PREFETCH_BACKWARD_READ_TOTAL
                    .with_label_values(&[self.ftype.suffix()])
                    .inc();
                return Err(Error::IaMgr(format!(
                    "prefetch: backward read on file {file_id}: offset {off} is in segment {:?} \
                     but the cursor is at {:?}",
                    self.segments[target_index], self.segments[cursor_index]
                )));
            }
            Some(cursor_index) => self.skip_forward(cursor_index, target_index),
        }

        let segment_data = self.wait_for_segment(target_index).await?;
        let begin = (off - self.segments[target_index].start_off) as usize;
        // Segment boundaries only land on block starts, and every read is one
        // block or one blob entry, so a read never crosses one. A crossing read
        // means that invariant broke; fail instead of stitching over it.
        if begin + len > segment_data.len() {
            return Err(Error::IaMgr(format!(
                "prefetch: file {file_id} read of {len} bytes at {off} crosses a segment boundary"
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
        // Only [cursor_index, window_end) can be in the window. The segment
        // at `cursor_index` was read, so it is not waste, and segments
        // past `window_end` were never fetched.
        let window_end = (cursor_index + window_len).min(self.segments.len());
        let released_end = target_index.min(window_end);
        for passed_index in cursor_index..released_end {
            if passed_index > cursor_index {
                ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL
                    .inc_by(self.segments[passed_index].size());
            }
            self.release_segment(passed_index);
        }
        // Top the window back up to [target_index, target_index + window_len).
        // Slots for [target_index, window_end) keep their segments, and
        // `spawn_fetch` no-ops past the end of the level, so a far skip
        // costs O(window) instead of one spawn-and-abort per passed segment.
        for index in target_index.max(window_end)..target_index + window_len {
            self.spawn_fetch(index);
        }
        self.cursor = Some(target_index);
    }

    /// Waits for the segment at `index` and leaves it in the window, so a
    /// second read inside the same segment does not refetch it.
    async fn wait_for_segment(&mut self, index: usize) -> Result<Bytes> {
        let slot = index % self.window.len();
        if let Slot::Empty = self.window[slot] {
            self.spawn_fetch(index);
        }
        if let Slot::Ready(data) = &self.window[slot] {
            return Ok(data.clone());
        }
        // Read ident before the await so the borrow on `self` ends before
        // we need `self.window[slot]` again for error handling below.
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
        let data = match fetch_result {
            Ok(Ok(data)) => data,
            Ok(Err(err)) => {
                clear_slot(&mut self.window[slot]);
                return Err(Error::IaMgr(format!(
                    "prefetch: fetch of {ident:?} failed: {err}"
                )));
            }
            Err(err) => {
                clear_slot(&mut self.window[slot]);
                return Err(Error::IaMgr(format!(
                    "prefetch: fetch of {ident:?} was cancelled: {err}"
                )));
            }
        };
        if must_wait {
            ENGINE_COMPACTION_PREFETCH_WAIT_SECONDS
                .observe(wait_start.saturating_elapsed().as_secs_f64());
        }
        ENGINE_COMPACTION_PREFETCH_RESIDENT_BYTES.add(data.len() as i64);
        self.window[slot] = Slot::Ready(data.clone());
        Ok(data)
    }
}

/// One per compaction. Hands out buffers to the files it opens; a buffer lives
/// as long as the `PrefetchedFile`s reading from it.
pub struct Prefetcher {
    prefetch_segments: usize,
    ia_mgr: IaManager,
}

impl Prefetcher {
    pub fn new(ia_mgr: IaManager, prefetch_segments: usize) -> Self {
        Self {
            prefetch_segments,
            ia_mgr,
        }
    }

    fn new_buffer(
        &self,
        segments: Vec<FileSegmentIdent>,
        file_ranges: HashMap<u64, Range<usize>>,
        ftype: FileType,
    ) -> Arc<Mutex<PrefetchBuffer>> {
        Arc::new(Mutex::new(PrefetchBuffer::new(
            segments,
            file_ranges,
            self.prefetch_segments,
            ftype,
            self.ia_mgr.clone(),
        )))
    }

    /// All SSTs of one level share two buffers: new regions in one, old in the
    /// other. `files` is sorted by `FileMeta.smallest` internally, so callers
    /// do not have to pre-sort.
    pub async fn open_sst_level(
        &self,
        files: &[(u64, FileMeta)],
        opts: dfs::Options,
        dfs: &dyn Dfs,
    ) -> Result<Vec<Arc<dyn File>>> {
        // Without this a columnar input reaches `sst_layout` and fails with a
        // footer mismatch, which reads like a corrupt file rather than a
        // routing bug.
        if let Some((file_id, file_meta)) = files
            .iter()
            .find(|(_, meta)| meta.file_type != FileType::Sst)
        {
            return Err(Error::IaMgr(format!(
                "prefetch: IA compaction supports SST inputs only, but file {file_id} is {:?}",
                file_meta.file_type
            )));
        }
        let mut files = files.to_vec();
        files.sort_by(|a, b| a.1.smallest.cmp(&b.1.smallest));
        let metas = download_metas(&files, FileType::Sst, opts, dfs).await?;

        let segment_size = self.ia_mgr.segment_size() as u64;
        let mut new_segments = vec![];
        let mut new_ranges = HashMap::new();
        let mut old_segments = vec![];
        let mut old_ranges = HashMap::new();
        let mut opened = Vec::with_capacity(files.len());

        for ((file_id, file_meta), meta) in files.iter().zip(metas) {
            let meta_off = file_meta.table_meta_off as u64;
            let (offsets, new_region_end) = sst_layout(*file_id, &meta, meta_off, segment_size)?;
            // The two regions are physically disjoint and `footer.data_len()` is
            // an explicit boundary, so the split is exact.
            let split = offsets.partition_point(|&off| off <= new_region_end);
            push_segments(
                *file_id,
                &offsets[..split],
                &mut new_segments,
                &mut new_ranges,
            );
            if split < offsets.len() {
                // Start one back so the shared boundary opens the first old segment.
                push_segments(
                    *file_id,
                    &offsets[split - 1..],
                    &mut old_segments,
                    &mut old_ranges,
                );
            }
            opened.push((*file_id, meta_off, meta, new_region_end));
        }

        let new_buffer = self.new_buffer(new_segments, new_ranges, FileType::Sst);
        // Skip the old-region buffer entirely when no input has an old region.
        let old_buffer = (!old_segments.is_empty())
            .then(|| self.new_buffer(old_segments, old_ranges, FileType::Sst));

        Ok(opened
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
            .collect())
    }

    /// One buffer per blob table: a blob table's entries are written in key
    /// order by the merge loop, so each table is read forward on its own.
    pub async fn open_blob_tables(
        &self,
        files: &[(u64, FileMeta)],
        opts: dfs::Options,
        dfs: &dyn Dfs,
    ) -> Result<Vec<Arc<dyn File>>> {
        // Guard against non-Blob inputs; otherwise footer parsing fails with a
        // misleading "footer not match" rather than a routing error.
        if let Some((file_id, file_meta)) = files
            .iter()
            .find(|(_, meta)| meta.file_type != FileType::Blob)
        {
            return Err(Error::IaMgr(format!(
                "prefetch: IA compaction supports Blob inputs only here, but file {file_id} \
                 is {:?}",
                file_meta.file_type
            )));
        }
        let metas = download_metas(files, FileType::Blob, opts, dfs).await?;
        let segment_size = self.ia_mgr.segment_size() as u64;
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
                    "prefetch: blob table {file_id} meta offset {meta_off} does not match \
                     footer {}",
                    footer.index_offset
                )));
            }
            let offsets = blob_segment_offsets(&meta_file, meta_off, &footer, segment_size)?;
            let mut segments = vec![];
            let mut ranges = HashMap::new();
            push_segments(*file_id, &offsets, &mut segments, &mut ranges);
            let size = meta_off + meta.len() as u64;
            opened.push(Arc::new(PrefetchedFile {
                buffers: vec![self.new_buffer(segments, ranges, FileType::Blob)],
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

/// Parses an SST's meta tail and returns its segment boundaries plus the offset
/// where the new region ends. The new region's boundaries run up to and
/// including that offset; the old region's follow.
fn sst_layout(
    file_id: u64,
    meta: &Bytes,
    meta_off: u64,
    segment_size: u64,
) -> Result<(Vec<u64>, u64)> {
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
    Ok((offsets, footer.data_len() as u64))
}

/// Downloads every file's meta tail concurrently. This is the fixed cost paid
/// before any merge work starts.
async fn download_metas(
    files: &[(u64, FileMeta)],
    ftype: FileType,
    opts: dfs::Options,
    dfs: &dyn Dfs,
) -> Result<Vec<Bytes>> {
    let start = Instant::now_coarse();
    let reads = files.iter().map(|(file_id, file_meta)| {
        let opts = opts
            .with_type(ftype)
            .with_start_off(file_meta.table_meta_off as u64);
        dfs.read_file(*file_id, opts)
    });
    let result = try_join_all(reads).await;
    ENGINE_COMPACTION_PREFETCH_META_SECONDS.observe(start.saturating_elapsed().as_secs_f64());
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

/// One IA compaction input. The data region comes from the prefetch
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

#[cfg(test)]
pub(crate) fn new_uncached_manager_for_test(
    fs: Arc<dyn Dfs>,
    segment_size: i64,
    runtime: &tokio::runtime::Runtime,
) -> IaManager {
    let opts = IaConfig {
        mode: Some(IaMode::Uncached),
        segment_size,
        ..Default::default()
    }
    .to_manager_options_uncached()
    .unwrap();
    IaManager::new_uncached(opts, fs, runtime.handle().clone().into()).unwrap()
}

/// Serializes tests that assert on the process-global prefetch metrics.
/// Every test that reads or bumps those counters must hold it, in this module
/// and in the IA-compaction tests, or delta assertions race.
#[cfg(test)]
pub(crate) fn metrics_test_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        time::Duration,
    };

    use cloud_encryption::EncryptionState;
    use futures::FutureExt;
    use tikv_util::config::ReadableSize;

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

    fn uncached_manager(runtime: &tokio::runtime::Runtime, data: Bytes) -> IaManager {
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(FILE_ID, data, dfs::Options::default()))
            .unwrap();
        new_uncached_manager_for_test(fs, SEGMENT_SIZE, runtime)
    }

    /// Four 16-byte segments over a 64-byte file.
    fn four_segments() -> (Vec<FileSegmentIdent>, HashMap<u64, Range<usize>>) {
        let offsets: Vec<u64> = (0..=4).map(|i| i * SEGMENT_SIZE as u64).collect();
        let mut segments = vec![];
        let mut ranges = HashMap::new();
        push_segments(FILE_ID, &offsets, &mut segments, &mut ranges);
        (segments, ranges)
    }

    fn buffer_with(prefetch_segments: usize, ia_mgr: IaManager) -> PrefetchBuffer {
        let (segments, ranges) = four_segments();
        PrefetchBuffer::new(segments, ranges, prefetch_segments, FileType::Sst, ia_mgr)
    }

    fn test_data() -> Bytes {
        Bytes::from((0u8..64).collect::<Vec<u8>>())
    }

    fn occupied_slot_count(buffer: &PrefetchBuffer) -> usize {
        buffer
            .window
            .iter()
            .filter(|s| !matches!(s, Slot::Empty))
            .count()
    }

    #[test]
    fn test_window_holds_at_most_prefetch_segments_plus_one() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        // Held by the test fn, not moved into the block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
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
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(0, ia_mgr.clone());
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
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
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
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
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
    fn test_read_across_segments_is_an_error() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(2, ia_mgr.clone());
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
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
            buffer.cursor = Some(0);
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
            let before = ENGINE_COMPACTION_PREFETCH_WAIT_SECONDS.get_sample_count();
            let data = buffer.read(FILE_ID, 0, 4).await.unwrap();
            assert_eq!(&data[..], &[0, 1, 2, 3]);
            assert_eq!(
                ENGINE_COMPACTION_PREFETCH_WAIT_SECONDS.get_sample_count(),
                before,
                "consuming a finished fetch is not a late prefetch"
            );
        });
    }

    #[test]
    fn test_wasted_bytes_skips_read_and_never_fetched_segments() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            // Ring of 2: window is {0, 1} after the first read.
            let mut buffer = buffer_with(1, ia_mgr.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            let before = ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get();
            // Stepping to the next segment skips nothing: segment 0 was read.
            buffer.read(FILE_ID, 16, 4).await.unwrap();
            assert_eq!(
                ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get(),
                before,
                "a fully-read segment is not waste"
            );
            // Jump from segment 1 over segment 2 (in the window) to segment 3:
            // only segment 2 was fetched and then skipped.
            let before = ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get();
            buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(
                ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get() - before,
                SEGMENT_SIZE as u64,
                "only the fetched-but-unread segment counts"
            );

            // Ring of 1: jump from segment 0 straight to 3. Segments 1 and 2
            // were never fetched, segment 0 was read, so nothing is wasted.
            let mut buffer = buffer_with(0, ia_mgr.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap();
            let before = ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get();
            buffer.read(FILE_ID, 48, 4).await.unwrap();
            assert_eq!(
                ENGINE_COMPACTION_PREFETCH_WASTED_BYTES_TOTAL.get(),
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
        let ia_mgr =
            new_uncached_manager_for_test(Arc::new(InMemFs::new()), SEGMENT_SIZE, &runtime);
        runtime.block_on(async {
            let before = ENGINE_COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.get();
            let mut buffer = buffer_with(1, ia_mgr.clone());
            buffer.read(FILE_ID, 0, 4).await.unwrap_err();
            drop(buffer);
            assert_eq!(
                ENGINE_COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.get(),
                before,
                "a failed fetch must not leak the in-flight gauge"
            );
        });
    }

    #[test]
    fn test_out_of_range_reads_error_instead_of_panicking() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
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
            let mut buffer = buffer_with(1, ia_mgr.clone());
            buffer.read(FILE_ID + 1, 0, 4).await.unwrap_err();
            buffer.read(FILE_ID, 64, 4).await.unwrap_err();
            // A read running past the last segment is an error, not a panic.
            buffer.read(FILE_ID, 56, 32).await.unwrap_err();
        });
    }

    #[test]
    fn test_ia_sstable_iterates_fully_via_async_path() {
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
        let ia_mgr = new_uncached_manager_for_test(fs.clone(), SEGMENT_SIZE, &runtime);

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
            let prefetcher = Prefetcher::new(ia_mgr, 2);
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
                next_all_version_async!(iter);
            }
            assert_eq!(
                entries, 2000,
                "every version of every key, old region included"
            );
        });
    }

    #[test]
    fn test_read_refetches_an_empty_slot_on_demand() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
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
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
            buffer.cursor = Some(0);
            // Plant a fetch that never finishes: a real one can complete before
            // `abort()` lands, which would make this test race.
            let handle = tokio::spawn(std::future::pending::<Result<Bytes>>());
            handle.abort();
            ENGINE_COMPACTION_PREFETCH_INFLIGHT_SEGMENTS.inc();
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
        let ia_mgr = new_uncached_manager_for_test(fs.clone(), SEGMENT_SIZE, &runtime);
        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: 0,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: 64,
                ..Default::default()
            };
            let prefetcher = Prefetcher::new(ia_mgr.clone(), 1);
            let err = prefetcher
                .open_sst_level(
                    &[(FILE_ID, file_meta.clone())],
                    dfs::Options::default(),
                    fs.as_ref(),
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
            let err = prefetcher
                .open_blob_tables(
                    &[(FILE_ID, blob_meta)],
                    dfs::Options::default(),
                    fs.as_ref(),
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
    fn test_prefetched_file_remaining_file_trait_methods() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let prefetcher = Prefetcher::new(ia_mgr.clone(), 1);
            // The data region below `meta_off` routes through a buffer over the
            // whole 64-byte file; the meta tail is served from the copy.
            let (segments, ranges) = four_segments();
            let file = Arc::new(PrefetchedFile {
                buffers: vec![prefetcher.new_buffer(segments, ranges, FileType::Sst)],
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
            assert!(catch_unwind(AssertUnwindSafe(|| file.mmap().ok())).is_err());
            catch_unwind(AssertUnwindSafe(|| file.mmap2().ok())).unwrap_err();
            assert!(
                AssertUnwindSafe(file.mmap_range(0, 1))
                    .catch_unwind()
                    .await
                    .is_err()
            );
        });
    }

    #[test]
    fn test_uncached_manager_rejects_cached_entry_points() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
        let err = runtime
            .block_on(ia_mgr.flush_tasks(Duration::from_secs(1)))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("unavailable on an uncached IA manager"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn test_drop_aborts_inflight_fetches() {
        let _serial = metrics_test_lock();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ia_mgr = uncached_manager(&runtime, test_data());
        runtime.block_on(async {
            let mut buffer = buffer_with(1, ia_mgr.clone());
            buffer.cursor = Some(0);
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
        let ia_mgr = new_uncached_manager_for_test(fs.clone(), SEGMENT_SIZE, &runtime);
        runtime.block_on(async {
            let file_meta = FileMeta {
                cf: WRITE_CF as i8,
                level: 2,
                file_type: FileType::Sst,
                table_meta_off: res.meta_offset + 1,
                ..Default::default()
            };
            let prefetcher = Prefetcher::new(ia_mgr, 2);
            let err = prefetcher
                .open_sst_level(&[(sst_id, file_meta)], dfs::Options::default(), fs.as_ref())
                .await
                .err();
            assert!(
                matches!(&err, Some(Error::IaMgr(msg)) if msg.contains("does not match footer")),
                "unexpected result: {:?}",
                err
            );
        });
    }

    #[test]
    fn test_open_sst_level_rejects_non_sst_input() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let ia_mgr = new_uncached_manager_for_test(fs.clone(), SEGMENT_SIZE, &runtime);
        let file_meta = FileMeta {
            cf: WRITE_CF as i8,
            level: 1,
            file_type: FileType::Columnar,
            table_meta_off: 4096,
            ..Default::default()
        };
        runtime.block_on(async {
            let prefetcher = Prefetcher::new(ia_mgr, 2);
            let err = prefetcher
                .open_sst_level(&[(51, file_meta)], dfs::Options::default(), fs.as_ref())
                .await
                .err();
            assert!(
                matches!(&err, Some(Error::IaMgr(msg))
                    if msg.contains("SST inputs only") && msg.contains("Columnar")),
                "unexpected result: {:?}",
                err
            );
        });
    }

    #[test]
    fn test_fetch_segment_ignores_remote_read_throttle() {
        let _serial = metrics_test_lock();

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        const SEGMENT_SIZE: u64 = 64 * 1024;
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![0u8; SEGMENT_SIZE as usize]),
                dfs::Options::default().with_type(FileType::Sst),
            ))
            .unwrap();

        let mgr = new_uncached_manager_for_test(fs, SEGMENT_SIZE as i64, &runtime);
        // Lower the remote-read cap to 1 KiB/s; the old throttle would have
        // slept ~64 s on a 64 KiB segment, far beyond the 2 s timeout below.
        mgr.update_remote_read_rate_limit(ReadableSize::kb(1));

        let ident = FileSegmentIdent::new(1, 0, SEGMENT_SIZE);
        let before = ENGINE_COMPACTION_PREFETCH_FETCHED_BYTES_TOTAL.get();

        runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                mgr.fetch_segment(ident, FileType::Sst),
            )
            .await
            .expect("fetch_segment must not be throttled by remote-read limiter")
            .unwrap();
        });

        assert_eq!(
            ENGINE_COMPACTION_PREFETCH_FETCHED_BYTES_TOTAL.get(),
            before + SEGMENT_SIZE,
        );
    }
}
