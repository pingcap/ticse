// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    assert_matches::debug_assert_matches,
    cmp,
    collections::HashMap,
    fmt,
    hash::Hash,
    io::SeekFrom,
    ops,
    path::PathBuf,
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
        Arc,
    },
};

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crossbeam_queue::ArrayQueue;
use dashmap::{mapref::entry::Entry, DashMap};
use engine_traits::GetObjectOptions;
use tikv_util::{
    codec::number::{U64_SIZE, U8_SIZE},
    time::Instant,
};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::{mpsc, Mutex, OwnedMutexGuard},
};

use super::{Error, Result};
use crate::{
    dfs::{FileType, S3Fs},
    table::file::File,
    IoContext,
};

// The channel size should not be too large. Otherwise, if enqueue is faster
// than evict worker, the capacity of the cache will be exceeded.
const EVICT_CHANNEL_SIZE_MIN: usize = 32;
const EVICT_CHANNEL_SIZE_MAX: usize = 1024;

/// Infrequent Access File.
///
/// Used for the scene where the data is infrequently accessed. The files are
/// not always kept in local disk/memory, but used some limited capacity through
/// the S3-FIFO algorithm to improve the efficiency of the capacity.
///
/// If the file is not exist in the local disk/memory, it will be downloaded
/// from the remote storage.
///
/// It's a tradeoff between the latency and the cost of local disk/memory.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1710 for more details.
pub struct IaFile {
    id: u64,
    size: u64,
    ftype: FileType,
    footer: Bytes,
    mgr: FileSegmentManager,
}

impl IaFile {
    pub async fn open(id: u64, ftype: FileType, mgr: &FileSegmentManager) -> Result<Self> {
        mgr.open_file(id, ftype).await
    }
}

#[async_trait]
impl File for IaFile {
    fn id(&self) -> u64 {
        self.id
    }

    fn size(&self) -> u64 {
        self.size
    }

    fn read(&self, _off: u64, _length: usize) -> Result<Bytes> {
        unimplemented!()
    }

    fn read_at(&self, _buf: &mut [u8], _offset: u64) -> Result<()> {
        unimplemented!()
    }

    fn footer(&self, length: usize) -> Result<Bytes> {
        if self.footer.len() < length {
            return Err(Error::Other(format!(
                "invalid footer length, expect {}, got {}",
                length,
                self.footer.len()
            )));
        }
        Ok(self.footer.slice(self.footer.len() - length..))
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        let end_off = off + length as u64;
        if end_off == self.size && length <= self.footer.len() {
            return self.footer(length);
        }

        let opt = ReadOption::Read {
            start_off: off,
            end_off,
        };
        self.mgr
            .read_range(self.id, self.ftype, self.size, opt)
            .await
            .map(|x| x.unwrap())
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let buf_len = buf.len();
        let end_off = offset + buf_len as u64;
        if end_off == self.size && buf_len <= self.footer.len() {
            buf.copy_from_slice(&self.footer(buf_len)?);
            return Ok(());
        }

        let opt = ReadOption::ReadAt { buf, offset };
        self.mgr
            .read_range(self.id, self.ftype, self.size, opt)
            .await
            .map(|_| ())
    }
}

// There are two kinds of read methods, `read` and `read_at`, and have different
// efficiency on different condition.
// `ReadOption` help to handle these two kinds uniformly to reduce memory copy &
// duplicated codes.
enum ReadOption<'a> {
    Read { start_off: u64, end_off: u64 },
    ReadAt { buf: &'a mut [u8], offset: u64 },
}

impl<'a> ReadOption<'a> {
    fn start_off(&self) -> u64 {
        match self {
            ReadOption::Read { start_off, .. } => *start_off,
            ReadOption::ReadAt { offset, .. } => *offset,
        }
    }

    fn end_off(&self) -> u64 {
        match self {
            ReadOption::Read { end_off, .. } => *end_off,
            ReadOption::ReadAt { buf, offset } => *offset + buf.len() as u64,
        }
    }
}

#[repr(C)]
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileSegmentIdent {
    pub file_id: u64,
    pub start_off: u64,
    pub end_off: u64,
}

impl FileSegmentIdent {
    fn fingerprint(&self) -> u32 {
        let ptr = unsafe {
            std::slice::from_raw_parts(self as *const _ as *const u8, std::mem::size_of::<Self>())
        };
        farmhash::fingerprint32(ptr)
    }

    pub fn size(&self) -> u64 {
        self.end_off - self.start_off
    }

    fn local_filename(&self) -> String {
        format!("{}-{}-{}.seg", self.file_id, self.start_off, self.end_off)
    }

    fn parse_local_filename(filename: &str) -> Option<Self> {
        let parts: Option<Vec<u64>> = filename
            .strip_suffix(".seg")?
            .split('-')
            .map(|x| x.parse::<u64>().ok())
            .collect();
        let parts = parts?;
        (parts.len() == 3).then(|| {
            let (file_id, start_off, end_off) = (parts[0], parts[1], parts[2]);
            Self {
                file_id,
                start_off,
                end_off,
            }
        })
    }
}

impl fmt::Display for FileSegmentIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.file_id, self.start_off, self.end_off)
    }
}

impl fmt::Debug for FileSegmentIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self)
    }
}

#[derive(Clone)]
pub struct FileSegmentManager {
    core: Arc<FileSegmentManagerCore>,
}

impl ops::Deref for FileSegmentManager {
    type Target = FileSegmentManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl FileSegmentManager {
    // Note that the `cache_capacity` is not strictly limited for performance. So
    // some additional buffer (maybe 10%) should be reserved.
    pub async fn new(
        local_dir: Option<PathBuf>,
        s3fs: S3Fs,
        cache_capacity: i64,
        segment_size: u64,
    ) -> Result<Self> {
        let store = if let Some(local_dir) = local_dir {
            Arc::new(LocalFileStore::new(local_dir)) as Arc<dyn LocalStore>
        } else {
            Arc::new(LocalMemoryStore::default()) as Arc<dyn LocalStore>
        };

        let segment_cnt = cache_capacity / segment_size as i64;

        let evict_channel_size =
            (segment_size as usize / 10).clamp(EVICT_CHANNEL_SIZE_MIN, EVICT_CHANNEL_SIZE_MAX);
        let (evict_tx, evict_rx) = mpsc::channel(evict_channel_size);

        // 4 x queue length as there are fragments of size less than segment_size.
        let queue_len = segment_cnt * 4;
        let core = Arc::new(FileSegmentManagerCore {
            segment_size,
            s3fs,
            store,
            local_segments: Default::default(),
            footers: Default::default(),
            fifo: S3Fifo::new(cache_capacity, queue_len as usize, evict_tx),
            cache_hit_counter: Default::default(),
            cache_miss_counter: Default::default(),
        });

        let mgr = Self { core };
        mgr.init().await?;
        tokio::spawn(evict_worker(mgr.clone(), evict_rx));

        Ok(mgr)
    }

    pub async fn open_file(&self, file_id: u64, ftype: FileType) -> Result<IaFile> {
        let (footer, total_size) = self.read_footer(file_id, ftype).await?;
        Ok(IaFile {
            id: file_id,
            size: total_size,
            ftype,
            footer,
            mgr: self.clone(),
        })
    }

    async fn read_range(
        &self,
        file_id: u64,
        ftype: FileType,
        total_size: u64,
        opt: ReadOption<'_>,
    ) -> Result<Option<Bytes>> {
        let (start_off, end_off) = (opt.start_off(), opt.end_off());
        let mut segments =
            split_to_segments(file_id, start_off, end_off, total_size, self.segment_size);
        debug!("read_range"; "start_off" => start_off, "end_off" => end_off, "segments" => ?segments);
        if segments.len() == 1 {
            self.read_segment(segments.pop().unwrap(), ftype, opt).await
        } else {
            let data = self
                .read_from_multi_segments(ftype, start_off, end_off, segments)
                .await?;
            match opt {
                ReadOption::Read { .. } => Ok(Some(data)),
                ReadOption::ReadAt { buf, .. } => {
                    buf.copy_from_slice(&data);
                    Ok(None)
                }
            }
        }
    }

    async fn read_from_multi_segments(
        &self,
        ftype: FileType,
        start_off: u64,
        end_off: u64,
        segments: Vec<FileSegmentIdent>,
    ) -> Result<Bytes> {
        let mut buf = BytesMut::new();
        buf.resize((end_off - start_off) as usize, 0);

        let segments_len = segments.len();
        let mut handles = Vec::with_capacity(segments_len);
        let mut buf_head = buf.split_to(0);
        debug!("read_from_multi_segments"; "start_off" => start_off, "end_off" => end_off, "segments" => ?segments);
        for (idx, ident) in segments.into_iter().enumerate() {
            let seg_start_off = if idx == 0 { start_off } else { ident.start_off };
            let seg_end_off = if idx == segments_len - 1 {
                end_off
            } else {
                ident.end_off
            };
            let mut seg_buf = buf.split_to((seg_end_off - seg_start_off) as usize);
            let mgr = self.clone();
            // We do not limit concurrency here as the segment size should be large
            // than block size of file, so there are at most 2 segments.
            handles.push(tokio::spawn(async move {
                mgr.read_segment(
                    ident,
                    ftype,
                    ReadOption::ReadAt {
                        buf: seg_buf.as_mut(),
                        offset: seg_start_off,
                    },
                )
                .await
                .map(|_| seg_buf)
            }));
        }
        for h in handles {
            let seg = h.await.unwrap()?;
            buf_head.unsplit(seg)
        }
        Ok(buf_head.freeze())
    }
}

pub struct FileSegmentManagerCore {
    segment_size: u64,
    s3fs: S3Fs,
    store: Arc<dyn LocalStore>,
    local_segments: LocalSegmentMap,
    footers: GuardMap<u64 /* file_id */, Option<FooterInfo>>,
    fifo: S3Fifo,

    cache_hit_counter: AtomicU64,
    cache_miss_counter: AtomicU64,
}

/// Note for implementation
///
/// * Should NOT cross async boundary when holding reference of `DashMap` to
///   avoid deadlock.
/// * Should always acquire segment lock first, then operate on `DashMap`.
impl FileSegmentManagerCore {
    async fn init(&self) -> Result<()> {
        self.store.init().await?;
        let mut entries = self.store.scan().await?;
        if let Some(footers) = entries.remove("footer") {
            self.init_footers(footers).await?;
        }
        if let Some(segments) = entries.remove("seg") {
            self.init_segments(segments).await?;
        }
        Ok(())
    }

    async fn init_footers(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(file_id) = FooterInfo::parse_local_filename(&k) {
                let (footer_info, _) =
                    FooterInfo::read_from_local(self.store.clone(), file_id).await?;
                self.footers.get_locked(file_id).await.replace(footer_info);
            }
        }
        Ok(())
    }

    async fn init_segments(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(ident) = FileSegmentIdent::parse_local_filename(&k) {
                let (segment, mut guard) = self.local_segments.get_locked(ident.clone()).await;
                let cb = move || guard.cached = true;
                self.fifo
                    .read(FifoItem { ident, segment }, Some(Box::new(cb)))
                    .await?;
            }
        }
        Ok(())
    }

    // `start_off` & `end_off` are absolute offsets of the file.
    async fn read_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        opt: ReadOption<'_>,
    ) -> Result<Option<Bytes>> {
        let (start_off, end_off) = (opt.start_off(), opt.end_off());
        if start_off >= end_off || start_off < ident.start_off || ident.end_off < end_off {
            debug_assert!(
                false,
                "invalid range, segment {:?}, range: {}-{}",
                ident, start_off, end_off
            );
            return Err(Error::Other(format!(
                "invalid range, ident: {:?}, range: {}-{}",
                ident, start_off, end_off
            )));
        }

        let start = Instant::now_coarse();
        let (segment, mut guard) = self.local_segments.get_locked(ident.clone()).await;
        debug!("read segment"; "ident" => %ident, "status" => ?guard, "start_off" => start_off, "end_off" => end_off);
        if !guard.cached {
            let data = self.read_segment_from_remote(&ident, ftype).await?;

            // Reserve the capacity for this segment first.
            let item = FifoItem {
                ident: ident.clone(),
                segment,
            };
            let cb = move || guard.cached = true;
            // Note: the `guard` must be moved in `fifo.read` and released before eviction.
            // Otherwise, the guard will block eviction and lead to deadlock.
            self.fifo.read(item.clone(), Some(Box::new(cb))).await?;

            if let Err(err) = self.save_segment_to_local(&ident, data.clone()).await {
                self.fifo.revert_read(&item).await;
                return Err(err);
            }

            let seg_data = data.slice(
                (start_off - ident.start_off) as usize..(end_off - ident.start_off) as usize,
            );
            let res = match opt {
                ReadOption::Read { .. } => Ok(Some(seg_data)),
                ReadOption::ReadAt { buf, .. } => {
                    buf.copy_from_slice(&seg_data);
                    Ok(None)
                }
            };

            self.cache_miss_counter.fetch_add(1, Relaxed);
            debug!("read segment finished (cache missed)";
                "ident" => %ident,
                "elapsed" => ?start.saturating_elapsed());
            res
        } else {
            let seg_data = match self.read_segment_from_local(&ident, opt).await {
                Ok(seg_data) => seg_data,
                Err(err) => {
                    error!("read segment from local failed"; "ident" => %ident, "err" => ?err);
                    guard.cached = false; // Reset status to acquire from remote on next time.
                    return Err(err);
                }
            };
            drop(guard);

            let item = FifoItem {
                ident: ident.clone(),
                segment,
            };
            self.fifo.read(item, None).await?;

            self.cache_hit_counter.fetch_add(1, Relaxed);
            debug!("read segment finished (cache hit)";
                "ident" => %ident,
                "elapsed" => ?start.saturating_elapsed());
            Ok(seg_data)
        }
    }

    async fn read_segment_from_remote(
        &self,
        ident: &FileSegmentIdent,
        ftype: FileType,
    ) -> Result<Bytes> {
        let opts = GetObjectOptions {
            start_off: Some(ident.start_off),
            end_off: Some(ident.end_off),
        };
        let file_key = self.s3fs.file_key(ident.file_id, ftype);
        let filename = format!("{ident}.seg");
        Ok(self.s3fs.get_object(file_key, filename, opts).await?)
    }

    async fn save_segment_to_local(&self, ident: &FileSegmentIdent, data: Bytes) -> Result<()> {
        self.store
            .save(ident.file_id, &ident.local_filename(), data)
            .await
    }

    async fn read_segment_from_local(
        &self,
        ident: &FileSegmentIdent,
        opt: ReadOption<'_>,
    ) -> Result<Option<Bytes>> {
        debug!("read segment from local"; "ident" => %ident);
        match opt {
            ReadOption::Read { start_off, end_off } => Ok(Some(
                self.store
                    .read(
                        ident.file_id,
                        &ident.local_filename(),
                        start_off - ident.start_off,
                        end_off - ident.start_off,
                    )
                    .await?,
            )),
            ReadOption::ReadAt { buf, offset } => {
                self.store
                    .read_at(
                        ident.file_id,
                        &ident.local_filename(),
                        buf,
                        offset - ident.start_off,
                    )
                    .await?;
                Ok(None)
            }
        }
    }

    async fn read_footer(
        &self,
        file_id: u64,
        ftype: FileType,
    ) -> Result<(Bytes, u64 /* total_size */)> {
        let mut guard = self.footers.get_locked(file_id).await;
        if let Some(footer_info) = guard.as_ref() {
            let (local_info, footer) =
                FooterInfo::read_from_local(self.store.clone(), footer_info.file_id).await?;
            debug_assert_eq!(local_info, *footer_info);
            Ok((footer, footer_info.file_total_size))
        } else {
            let (footer, total_size) = self.read_footer_from_remote(file_id, ftype).await?;
            if footer.len() != ftype.footer_size() {
                return Err(Error::Other(format!(
                    "invalid footer size, expect {}, got {}, file_id {}, footer {:?}",
                    ftype.footer_size(),
                    footer.len(),
                    file_id,
                    footer,
                )));
            }
            let footer_info = FooterInfo {
                file_id,
                ftype,
                file_total_size: total_size,
            };
            footer_info
                .save_to_local(self.store.clone(), &footer)
                .await?;
            *guard = Some(footer_info);
            Ok((footer, total_size))
        }
    }

    async fn read_footer_from_remote(
        &self,
        file_id: u64,
        ftype: FileType,
    ) -> Result<(Bytes, u64 /* total_size */)> {
        let opts = GetObjectOptions {
            start_off: None,
            end_off: Some(ftype.footer_size() as u64),
        };
        let file_key = self.s3fs.file_key(file_id, ftype);
        let filename = format!("{}.{}.footer", file_id, ftype.suffix());
        let (footer, total_size) = self
            .s3fs
            .get_object_ext(file_key, filename, opts, true)
            .await?;
        Ok((footer, total_size.unwrap()))
    }

    async fn evict(&self, item: FifoItem) -> bool {
        let mut queue_info = item.segment.lock_queue_info().await;
        debug!("evict item"; "ident" => %item.ident, "queue_info" => ?queue_info);
        match queue_info.pos {
            FifoItemPos::ToEvict => {
                queue_info.pos = FifoItemPos::Null;
                drop(queue_info);

                // The segment.status is a lock which will be kept for a long time. So
                // queue_info lock is acquired first.
                // And there are chances that the segment enqueue just before the following
                // removal. It's a rare condition and do not break the correctness.
                debug!("evict item: remove local segment"; "ident" => %item.ident);
                let (_, mut guard) = self.local_segments.get_locked(item.ident.clone()).await;
                let key = item.ident.local_filename();
                if let Err(err) = self.store.remove(item.ident.file_id, &key).await {
                    warn!("remove segment file failed";
                        "ident" => %item.ident,
                        "key" => key,
                        "err" => ?err);
                }
                guard.cached = false;
                true
            }
            FifoItemPos::Main | FifoItemPos::Small => {
                // The segment enqueue again before evict.
                false
            }
            FifoItemPos::Null => {
                info!("segment is already dropped, maybe reverted or duplicated evict"; "ident" => %item.ident);
                false
            }
        }
    }

    // Flush all evict tasks and wait for completion.
    // For test purpose.
    #[cfg(any(test, feature = "testexport"))]
    pub async fn flush_evict_tasks(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = move |evicted_cnt| {
            if let Err(err) = tx.send(evicted_cnt) {
                warn!("flush evict tasks send failed"; "err" => ?err);
            }
        };
        self.fifo
            .evict_tx
            .send(EvictTask {
                items: vec![],
                cb: Some(Box::new(cb)),
            })
            .await
            .unwrap();
        rx.await.unwrap();
    }

    #[cfg(any(test, feature = "testexport"))]
    pub async fn get_local_segments(&self) -> Vec<(FileSegmentIdent, FileSegmentStatus)> {
        let local_segments = self
            .local_segments
            .iter()
            .map(|r| (r.key().clone(), r.value().clone()))
            .collect::<Vec<_>>();
        let mut segments = Vec::with_capacity(local_segments.len());
        for (ident, seg) in local_segments {
            let guard = seg.lock().await;
            segments.push((ident, *guard));
        }
        segments
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn get_footers_file_id(&self) -> Vec<u64> {
        self.footers.iter().map(|r| *r.key()).collect()
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn cache_hit_rate(&self) -> f64 {
        let hit = self.cache_hit_counter.load(Relaxed);
        let miss = self.cache_miss_counter.load(Relaxed);
        if hit + miss > 0 {
            hit as f64 / (hit + miss) as f64
        } else {
            0.0
        }
    }
}

pub(crate) struct EvictTask {
    items: Vec<FifoItem>,
    cb: Option<Box<dyn FnOnce(usize /* evicted_cnt */) + Send>>,
}

impl fmt::Debug for EvictTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvictTask")
            .field("items", &self.items)
            .finish()
    }
}

async fn evict_worker(mgr: FileSegmentManager, mut evict_rx: mpsc::Receiver<EvictTask>) {
    while let Some(task) = evict_rx.recv().await {
        let mut evicted_cnt = 0;
        for item in task.items {
            evicted_cnt += mgr.evict(item).await as usize;
        }
        if let Some(cb) = task.cb {
            cb(evicted_cnt);
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FileSegmentStatus {
    pub cached: bool,
}

type FileSegmentGuard = OwnedMutexGuard<FileSegmentStatus>;

#[derive(Debug, Default)]
struct FileSegmentQueueInfo {
    freq: u8,
    pos: FifoItemPos,
}

type FileSegmentQueueGuard = OwnedMutexGuard<FileSegmentQueueInfo>;

#[derive(Clone, Default)]
struct FileSegmentInfo {
    // Used to block concurrent operations on the same local file/memory.
    status: Arc<Mutex<FileSegmentStatus>>,

    queue_info: Arc<Mutex<FileSegmentQueueInfo>>,
}

impl fmt::Debug for FileSegmentInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("FileSegmentInfo");
        if let Ok(queue_info) = self.queue_info.try_lock() {
            de.field("queue_info", &queue_info);
        } else {
            de.field("queue_info", &"<locked>");
        }
        de.finish()
    }
}

impl FileSegmentInfo {
    async fn lock(&self) -> FileSegmentGuard {
        self.status.clone().lock_owned().await
    }

    async fn lock_queue_info(&self) -> FileSegmentQueueGuard {
        self.queue_info.clone().lock_owned().await
    }
}

#[derive(Default)]
struct LocalSegmentMap {
    core: DashMap<FileSegmentIdent, FileSegmentInfo>,
}

impl ops::Deref for LocalSegmentMap {
    type Target = DashMap<FileSegmentIdent, FileSegmentInfo>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl LocalSegmentMap {
    async fn get_locked(&self, ident: FileSegmentIdent) -> (FileSegmentInfo, FileSegmentGuard) {
        match self.core.entry(ident) {
            Entry::Occupied(entry) => {
                let segment = entry.get().clone();
                drop(entry);
                let guard = segment.lock().await;
                (segment, guard)
            }
            Entry::Vacant(entry) => {
                let segment = FileSegmentInfo::default();
                let guard = segment.status.clone().try_lock_owned().unwrap();
                entry.insert(segment.clone());
                (segment, guard)
            }
        }
    }
}

#[derive(Default)]
struct GuardMap<K: Eq + Hash, V> {
    core: DashMap<K, Arc<Mutex<V>>>,
}

impl<K, V> ops::Deref for GuardMap<K, V>
where
    K: Eq + Hash,
{
    type Target = DashMap<K, Arc<Mutex<V>>>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl<K, V> GuardMap<K, V>
where
    K: Eq + Hash,
    V: Default,
{
    async fn get_locked(&self, key: K) -> OwnedMutexGuard<V> {
        match self.core.entry(key) {
            Entry::Occupied(entry) => {
                let value = entry.get().clone();
                drop(entry);
                value.lock_owned().await
            }
            Entry::Vacant(entry) => {
                let value = Arc::new(Mutex::new(Default::default()));
                let guard = value.clone().try_lock_owned().unwrap();
                entry.insert(value);
                guard
            }
        }
    }
}

const FOOTER_INFO_VER: u8 = 0; // reserved for future use.
const FOOTER_LEN_HINT: u64 = 64;

#[derive(PartialEq, Debug)]
struct FooterInfo {
    file_id: u64,
    ftype: FileType,
    file_total_size: u64,
}

impl FooterInfo {
    async fn read_from_local(store: Arc<dyn LocalStore>, file_id: u64) -> Result<(Self, Bytes)> {
        let mut data = Vec::with_capacity(FOOTER_LEN_HINT as usize);
        store
            .read_all(file_id, &Self::local_filename(file_id), &mut data)
            .await?;
        let data = Bytes::from(data);

        // ver + ftype + total_size
        let footer = data.slice(U8_SIZE + U8_SIZE + U64_SIZE..);

        let mut header = data.as_ref();
        let ver = header.get_u8();
        if ver != FOOTER_INFO_VER {
            return Err(Error::Other(format!(
                "invalid footer version, expect {}, got {}, file_id {}, data {:?}",
                FOOTER_INFO_VER, ver, file_id, data
            )));
        }
        let Some(ftype) = FileType::from_u8(header.get_u8()) else {
            return Err(Error::Other(format!(
                "invalid file type, file_id {}, data {:?}",
                file_id, data
            )));
        };
        let file_total_size = header.get_u64_le();
        let footer_info = Self {
            file_id,
            ftype,
            file_total_size,
        };

        Ok((footer_info, footer))
    }

    async fn save_to_local(&self, store: Arc<dyn LocalStore>, footer: &[u8]) -> Result<()> {
        // ver + ftype + total_size + footer
        let mut data = Vec::with_capacity(U8_SIZE + U8_SIZE + U64_SIZE + footer.len());
        data.put_u8(FOOTER_INFO_VER);
        data.put_u8(self.ftype as u8);
        data.put_u64_le(self.file_total_size);
        data.put(footer);

        store
            .save(
                self.file_id,
                &Self::local_filename(self.file_id),
                Bytes::from(data),
            )
            .await
    }

    fn local_filename(file_id: u64) -> String {
        format!("{}.footer", file_id)
    }

    fn parse_local_filename(filename: &str) -> Option<u64> {
        filename
            .strip_suffix(".footer")
            .and_then(|s| s.parse().ok())
    }
}

#[async_trait]
trait LocalStore: Send + Sync {
    async fn init(&self) -> Result<()>;

    async fn save(&self, file_id: u64, key: &str, data: Bytes) -> Result<()>;

    async fn read_at(&self, file_id: u64, key: &str, buf: &mut [u8], offset: u64) -> Result<()>;

    async fn read(&self, file_id: u64, key: &str, start_off: u64, end_off: u64) -> Result<Bytes>;

    async fn read_all(&self, file_id: u64, key: &str, buf: &mut Vec<u8>) -> Result<()>;

    async fn remove(&self, file_id: u64, key: &str) -> Result<()>;

    async fn scan(&self) -> Result<HashMap<String /* suffic */, Vec<String> /* keys */>>;
}

struct LocalFileStore {
    dir: PathBuf,
}

impl LocalFileStore {
    fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

#[async_trait]
impl LocalStore for LocalFileStore {
    async fn init(&self) -> Result<()> {
        fs::create_dir_all(&self.dir)
            .await
            .table_ctx(0, format!("create_dir.{:?}", self.dir))?;
        Ok(())
    }

    async fn save(&self, file_id: u64, key: &str, data: Bytes) -> Result<()> {
        lazy_static::lazy_static! {
            static ref TMP_ID: AtomicU64 = AtomicU64::new(0);
        }

        let tmp_filename = format!("{}.{}.tmp", key, TMP_ID.fetch_add(1, Relaxed));
        let tmp_path = self.dir.join(tmp_filename);
        let mut f = fs::File::create(&tmp_path)
            .await
            .table_ctx(file_id, format!("create_tmp.{key}"))?;

        f.write_all(&data)
            .await
            .table_ctx(file_id, format!("write_tmp.{key}"))?;

        let path = self.dir.join(key);
        fs::rename(&tmp_path, &path)
            .await
            .table_ctx(file_id, format!("rename.{key}"))?;

        debug!("FileDataStore.save"; "file_id" => file_id, "key" => key, "path" => ?path);
        Ok(())
    }

    async fn read_at(&self, file_id: u64, key: &str, buf: &mut [u8], offset: u64) -> Result<()> {
        let path = self.dir.join(key);
        debug!("FileDataStore.read_at"; "file_id" => file_id, "key" => key, "path" => ?path);
        let mut f = fs::File::open(&path)
            .await
            .table_ctx(file_id, format!("open.{key}"))?;
        if offset > 0 {
            f.seek(SeekFrom::Start(offset))
                .await
                .table_ctx(file_id, format!("seek.{key}"))?;
        }
        f.read_exact(buf)
            .await
            .table_ctx(file_id, format!("read_exact.{key}"))?;
        Ok(())
    }

    async fn read(&self, file_id: u64, key: &str, start_off: u64, end_off: u64) -> Result<Bytes> {
        let mut buf = vec![0; (end_off - start_off) as usize];
        self.read_at(file_id, key, &mut buf, start_off).await?;
        Ok(Bytes::from(buf))
    }

    async fn read_all(&self, file_id: u64, key: &str, buf: &mut Vec<u8>) -> Result<()> {
        let path = self.dir.join(key);
        let mut f = fs::File::open(&path)
            .await
            .table_ctx(file_id, format!("open.{key}"))?;
        f.read_to_end(buf)
            .await
            .table_ctx(file_id, format!("read_to_end.{key}"))?;
        Ok(())
    }

    async fn remove(&self, file_id: u64, key: &str) -> Result<()> {
        let path = self.dir.join(key);
        fs::remove_file(&path)
            .await
            .table_ctx(file_id, format!("remove.{key}"))?;
        Ok(())
    }

    async fn scan(&self) -> Result<HashMap<String /* suffix */, Vec<String> /* keys */>> {
        let mut entries = fs::read_dir(&self.dir)
            .await
            .table_ctx(0, format!("read_dir.{:?}", self.dir))?;
        let mut map = HashMap::new();
        while let Some(entry) = entries.next_entry().await.table_ctx(0, "next_entry")? {
            let path = entry.path();
            if path.is_file() {
                let key = path.file_name().unwrap().to_str().unwrap().to_owned();
                let suffix = path.extension().unwrap().to_str().unwrap().to_owned();
                map.entry(suffix).or_insert_with(Vec::new).push(key);
            }
        }
        Ok(map)
    }
}

#[derive(Default)]
struct LocalMemoryStore {
    m: DashMap<String, Bytes>,
}

impl LocalMemoryStore {
    fn get(&self, key: &str) -> Result<Bytes> {
        if let Some(data) = self.m.get(key) {
            Ok(data.clone())
        } else {
            Err(Error::Io(format!("key not found in store: {}", key)))
        }
    }

    fn get_with_check(&self, key: &str, end_off: u64) -> Result<Bytes> {
        let data = self.get(key)?;
        if end_off > data.len() as u64 {
            return Err(Error::Io(format!(
                "read out of range, key: {}, end_off: {}, data length: {}",
                key,
                end_off,
                data.len()
            )));
        }
        Ok(data)
    }
}

#[async_trait]
impl LocalStore for LocalMemoryStore {
    async fn init(&self) -> Result<()> {
        Ok(())
    }

    async fn save(&self, _file_id: u64, key: &str, data: Bytes) -> Result<()> {
        self.m.insert(key.to_owned(), data);
        Ok(())
    }

    async fn read_at(&self, _file_id: u64, key: &str, buf: &mut [u8], offset: u64) -> Result<()> {
        let end_off = offset + buf.len() as u64;
        let data = self.get_with_check(key, end_off)?;
        buf.copy_from_slice(&data[offset as usize..end_off as usize]);
        Ok(())
    }

    async fn read(&self, _file_id: u64, key: &str, start_off: u64, end_off: u64) -> Result<Bytes> {
        let data = self.get_with_check(key, end_off)?;
        Ok(data.slice(start_off as usize..end_off as usize))
    }

    async fn read_all(&self, _file_id: u64, key: &str, buf: &mut Vec<u8>) -> Result<()> {
        let data = self
            .m
            .get(key)
            .ok_or_else(|| Error::Io(format!("key not found in store: {}", key)))?
            .clone();
        buf.extend_from_slice(&data);
        Ok(())
    }

    async fn remove(&self, _file_id: u64, key: &str) -> Result<()> {
        self.m.remove(key);
        Ok(())
    }

    async fn scan(&self) -> Result<HashMap<String /* suffix */, Vec<String> /* keys */>> {
        Ok(HashMap::new())
    }
}

// Lifecycle of a segment:
// Init -> Small -> Main -> Out -> Init
#[repr(u8)]
#[derive(Debug, PartialEq, Default)]
enum FifoItemPos {
    #[default]
    Null, // The item is newly created of has been dropped.
    Small,
    Main,
    ToEvict,
}

#[derive(Clone)]
pub(crate) struct FifoItem {
    ident: FileSegmentIdent,
    segment: FileSegmentInfo,
}

impl fmt::Debug for FifoItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FifoItem {{ ident: {}, segment: {:?} }}",
            self.ident, self.segment
        )
    }
}

impl FifoItem {
    fn size(&self) -> u64 {
        self.ident.size()
    }
}

type OnEnqueueCallback = Box<dyn FnOnce() + Send>;

pub(crate) struct S3Fifo {
    main_queue: Queue,
    small_queue: Queue,
    ghost_queue: Vec<Mutex<Option<FileSegmentIdent>>>,
    evict_tx: mpsc::Sender<EvictTask>,
}

impl S3Fifo {
    /// `queue_length` is the length of Fifo queue. Normally it should be bigger
    /// than `capacity / average item size`.
    pub(crate) fn new(capacity: i64, queue_len: usize, evict_tx: mpsc::Sender<EvictTask>) -> Self {
        let small_cap = capacity / 10;
        let small_len = queue_len / 10;
        let mut ghost_queue = vec![];
        ghost_queue.resize_with(queue_len - small_len, || Mutex::new(None));
        Self {
            main_queue: Queue::new(capacity - small_cap, queue_len - small_len),
            small_queue: Queue::new(small_cap, small_len),
            ghost_queue,
            evict_tx,
        }
    }

    pub(crate) async fn read(
        &self,
        item: FifoItem,
        on_enqueue: Option<OnEnqueueCallback>,
    ) -> Result<()> {
        let ident = item.ident.clone();
        debug!("fifo.read"; "ident" => %ident);
        if item.ident.size() > self.small_queue.capacity() as u64 {
            return Err(Error::Other(format!(
                "too large item, ident: {:?}, size: {}",
                item.ident,
                item.ident.size()
            )));
        }
        let mut queue_info = item.segment.lock_queue_info().await;
        if matches!(queue_info.pos, FifoItemPos::Main | FifoItemPos::Small) {
            queue_info.freq = cmp::min(queue_info.freq + 1, 3);
        } else {
            queue_info.freq = 0;
            if self.is_in_ghost(&item.ident).await {
                self.insert_main(item, queue_info, on_enqueue).await;
            } else {
                self.insert_small(item, queue_info, on_enqueue).await;
            }
        }
        Ok(())
    }

    pub(crate) async fn revert_read(&self, item: &FifoItem) {
        let mut queue_info = item.segment.lock_queue_info().await;
        if queue_info.pos == FifoItemPos::Main {
            self.main_queue.revert_push(item);
        } else if queue_info.pos == FifoItemPos::Small {
            self.small_queue.revert_push(item);
        }
        queue_info.pos = FifoItemPos::Null;
    }

    async fn insert_small(
        &self,
        item: FifoItem,
        mut queue_info: FileSegmentQueueGuard,
        on_enqueue: Option<OnEnqueueCallback>,
    ) {
        let ident = item.ident.clone();
        queue_info.pos = FifoItemPos::Small;
        let tail_opt = self.small_queue.push(item);
        drop(queue_info);
        if let Some(cb) = on_enqueue {
            cb();
        }

        self.evict_small(tail_opt, ident).await;
    }

    async fn evict_small(&self, mut tail_opt: Option<FifoItem>, ident: FileSegmentIdent) {
        debug!("fifo.evict_small"; "tail_opt" => ?tail_opt, "for" => %ident);
        let mut evicted_items = vec![];

        while tail_opt.is_some() || self.small_queue.is_oversize() {
            if tail_opt.is_none() {
                tail_opt = self.small_queue.pop();
            }
            let Some(tail) = tail_opt.take() else {
                break;
            };

            let mut queue_info = tail.segment.lock_queue_info().await;
            debug_assert_matches!(queue_info.pos, FifoItemPos::Small);
            debug!("fifo.evict_tail (small)";
                "tail" => %tail.ident,
                "queue_info" => ?queue_info,
                "for" => %ident);
            if queue_info.freq > 1 {
                self.insert_main(tail, queue_info, None).await;
            } else {
                self.insert_ghost(tail.ident.clone()).await;
                queue_info.pos = FifoItemPos::ToEvict;
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_small send evict items"; "for" => %ident, "items" => ?evicted_items);
            self.send_evict_items(evicted_items).await;
        }
    }

    async fn insert_main(
        &self,
        item: FifoItem,
        mut queue_info: FileSegmentQueueGuard,
        on_enqueue: Option<OnEnqueueCallback>,
    ) {
        debug!("fifo.insert_main"; "ident" => %item.ident);
        let ident = item.ident.clone();

        queue_info.pos = FifoItemPos::Main;
        let tail_opt = self.main_queue.push(item);
        drop(queue_info);
        if let Some(cb) = on_enqueue {
            cb();
        }

        self.evict_main(tail_opt, ident).await;
    }

    async fn evict_main(&self, mut tail_opt: Option<FifoItem>, ident: FileSegmentIdent) {
        debug!("fifo.evict_main"; "tail_opt" => ?tail_opt, "for" => %ident);
        let mut evicted_items = vec![];

        while tail_opt.is_some() || self.main_queue.is_oversize() {
            if tail_opt.is_none() {
                tail_opt = self.main_queue.pop();
            }
            let Some(tail) = tail_opt.take() else {
                break;
            };
            let mut queue_info = tail.segment.lock_queue_info().await;
            debug_assert_matches!(queue_info.pos, FifoItemPos::Main);
            debug!("fifo.evict_tail (main)";
                "tail" => %tail.ident,
                "queue_info" => ?queue_info,
                "for" => %ident);
            if queue_info.freq > 0 {
                queue_info.freq -= 1;
                tail_opt = self.main_queue.push(tail);
            } else {
                queue_info.pos = FifoItemPos::ToEvict;
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_main send evicted items"; "for" => %ident, "items" => ?evicted_items);
            self.send_evict_items(evicted_items).await;
        }
    }

    async fn is_in_ghost(&self, ident: &FileSegmentIdent) -> bool {
        let fingerprint = ident.fingerprint();
        self.ghost_queue[fingerprint as usize % self.ghost_queue.len()]
            .lock()
            .await
            .as_ref()
            .map_or(false, |x| x == ident)
    }

    async fn insert_ghost(&self, ident: FileSegmentIdent) {
        let fingerprint = ident.fingerprint();
        let mut guard = self.ghost_queue[fingerprint as usize % self.ghost_queue.len()]
            .lock()
            .await;
        *guard = Some(ident);
    }

    async fn send_evict_items(&self, items: Vec<FifoItem>) {
        if let Err(err) = self.evict_tx.send(EvictTask { items, cb: None }).await {
            warn!("failed to send evict items to channel"; "err" => ?err);
        }
    }
}

struct Queue {
    queue: ArrayQueue<FifoItem>,
    cap: i64,
    total_size: AtomicI64,
}

impl Queue {
    fn new(cap: i64, queue_len: usize) -> Self {
        Self {
            queue: ArrayQueue::new(queue_len),
            cap,
            total_size: AtomicI64::new(0),
        }
    }

    fn push(&self, item: FifoItem) -> Option<FifoItem> {
        let mut delta = item.size() as i64;
        let tail = self.queue.force_push(item);
        delta -= tail.as_ref().map_or(0, |tail| tail.size() as i64);
        self.total_size.fetch_add(delta, Relaxed);
        tail
    }

    fn pop(&self) -> Option<FifoItem> {
        let tail = self.queue.pop();
        if let Some(item) = tail.as_ref() {
            self.total_size.fetch_sub(item.size() as i64, Relaxed);
        }
        tail
    }

    // Just revert the size.
    // It's not feasible to pop a item in the middle of the queue.
    fn revert_push(&self, item: &FifoItem) {
        self.total_size.fetch_sub(item.size() as i64, Relaxed);
    }

    fn is_oversize(&self) -> bool {
        self.total_size.load(Relaxed) > self.cap
    }

    fn capacity(&self) -> i64 {
        self.cap
    }
}

fn split_to_segments(
    file_id: u64,
    start_off: u64,
    end_off: u64,
    total_size: u64,
    segment_size: u64,
) -> Vec<FileSegmentIdent> {
    debug_assert!(start_off < end_off && end_off <= total_size);

    let mut start_floor = start_off / segment_size * segment_size;
    let end_ceil = (end_off + segment_size - 1) / segment_size * segment_size;
    let mut segs_cnt = (end_ceil - start_floor) / segment_size;

    // Round to the total_size.
    let half_segment_size = segment_size / 2;
    let seg_end = if total_size < end_ceil {
        if total_size + half_segment_size < end_ceil {
            if segs_cnt > 1 {
                segs_cnt -= 1;
            } else if start_floor >= segment_size {
                start_floor -= segment_size;
            }
        }
        total_size
    } else {
        if end_ceil + half_segment_size > total_size {
            total_size
        } else {
            end_ceil
        }
    };

    let mut start = start_floor;
    let mut segs = (0..segs_cnt)
        .map(|_| {
            let seg = FileSegmentIdent {
                file_id,
                start_off: start,
                end_off: start + segment_size,
            };
            start += segment_size;
            seg
        })
        .collect::<Vec<_>>();
    if let Some(last) = segs.last_mut() {
        last.end_off = seg_end;
    }
    segs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_to_segments() {
        let segment_size = 10;
        let cases = vec![
            // start_off, end_off, total_size, expected
            (0, 1, 100, vec![(0, 10)]),
            (0, 1, 100, vec![(0, 10)]),
            (0, 10, 100, vec![(0, 10)]),
            (0, 5, 100, vec![(0, 10)]),
            (0, 15, 100, vec![(0, 10), (10, 20)]),
            (5, 15, 20, vec![(0, 10), (10, 20)]),
            (5, 15, 30, vec![(0, 10), (10, 20)]),
            (5, 25, 28, vec![(0, 10), (10, 20), (20, 28)]),
            (5, 25, 30, vec![(0, 10), (10, 20), (20, 30)]),
            (5, 25, 34, vec![(0, 10), (10, 20), (20, 34)]),
            (5, 25, 35, vec![(0, 10), (10, 20), (20, 30)]),
            (1020, 1021, 1024, vec![(1010, 1024)]),
            (1010, 1021, 1021, vec![(1010, 1021)]),
            (1010, 1024, 1024, vec![(1010, 1024)]),
            (1010, 1025, 1025, vec![(1010, 1020), (1020, 1025)]),
        ];
        for (start, end, total_size, expected) in cases {
            let expected = expected
                .into_iter()
                .map(|(start_off, end_off)| FileSegmentIdent {
                    file_id: 1,
                    start_off,
                    end_off,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                split_to_segments(1, start, end, total_size, segment_size),
                expected,
            );
        }
    }

    #[test]
    fn test_file_segment_ident() {
        let ident = FileSegmentIdent {
            file_id: 1,
            start_off: 10,
            end_off: 20,
        };
        let fingerprint = ident.fingerprint();
        assert_eq!(ident.size(), 10);
        assert_eq!(fingerprint, 17319032);
        assert_eq!(ident.local_filename(), "1-10-20.seg");
        assert_eq!(
            FileSegmentIdent::parse_local_filename(&ident.local_filename()).as_ref(),
            Some(&ident)
        );

        assert_eq!(
            FileSegmentIdent {
                file_id: 1,
                start_off: 10,
                end_off: 20
            }
            .fingerprint(),
            fingerprint
        );
        assert_ne!(
            FileSegmentIdent {
                file_id: 1,
                start_off: 11,
                end_off: 20
            }
            .fingerprint(),
            fingerprint
        );
    }

    #[test]
    fn test_footer_info() {
        assert_eq!(FooterInfo::local_filename(1), "1.footer");
        assert_eq!(FooterInfo::parse_local_filename("1.footer"), Some(1));
    }
}
