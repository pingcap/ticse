// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    assert_matches::debug_assert_matches,
    fmt, ops,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use engine_traits::GetObjectOptions;
use tikv_util::time::Instant;
use tokio::sync::mpsc;

use crate::{
    dfs::{Dfs, FileType, S3Fs},
    ia::{
        ia_file::IaFile,
        queue::{FifoItem, FifoItemPos, S3Fifo},
        types::{
            FileSegmentGuard, FileSegmentIdent, FileSegmentInfo, FooterInfo, GuardMap,
            LocalSegmentMap, LocalStorePos,
        },
        util::{split_to_segments, LocalFileStore, LocalMemoryStore, LocalStore},
    },
    table::{Error, Result},
    try_some,
};

// The channel size should not be too large. Otherwise, if enqueue is faster
// than evict worker, the capacity of the cache will be exceeded.
const EVICT_CHANNEL_SIZE_MIN: usize = 32;
const EVICT_CHANNEL_SIZE_MAX: usize = 1024;

// There are two kinds of read methods, `read` and `read_at`, and have different
// efficiency on different condition.
// `ReadOption` help to handle these two kinds uniformly to reduce memory copy &
// duplicated codes.
pub(crate) enum ReadOption<'a> {
    Read {
        start_off: u64,
        end_off: u64,
        bytes: &'a mut Option<Bytes>,
    },
    ReadAt {
        buf: &'a mut [u8],
        offset: u64,
    },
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

    fn read_from_segment_bytes(&mut self, ident: &FileSegmentIdent, seg_data: &Bytes) {
        let (start_off, end_off) = (self.start_off(), self.end_off());
        debug_assert!(
            start_off < end_off && ident.start_off <= start_off && end_off <= ident.end_off
        );
        let seg_slice = seg_data
            .slice((start_off - ident.start_off) as usize..(end_off - ident.start_off) as usize);
        // Must make a copy. Otherwise, the range will reference the whole segment even
        // after the segment has been evicted.
        match self {
            ReadOption::Read { bytes, .. } => {
                let _ = bytes.insert(Bytes::copy_from_slice(&seg_slice));
            }
            ReadOption::ReadAt { buf, .. } => {
                buf.copy_from_slice(&seg_slice);
            }
        }
    }

    fn read_from_bytes(self, bs: &Bytes) {
        match self {
            ReadOption::Read { bytes, .. } => {
                let _ = bytes.insert(bs.clone());
            }
            ReadOption::ReadAt { buf, .. } => {
                buf.copy_from_slice(bs.as_ref());
            }
        }
    }
}

/// Note that the capacity is not strictly limited for performance. So some
/// additional buffer (maybe 10%) should be reserved.
#[derive(Default, Clone, Debug)]
pub struct QueueOptions {
    /// It means in memory when `path` is `None`.
    pub path: Option<PathBuf>,
    pub cap: i64,
}

#[derive(Default, Clone, Debug)]
pub struct IaManagerOptions {
    pub small_queue: QueueOptions,
    pub main_queue: QueueOptions,
    pub segment_size: i64,

    /// The minimum interval to update "freq" counter in queue.
    ///
    /// Used to handle the scene that a single request touch multiple slice of a
    /// segment and increase the freq unexpectedly.
    pub freq_update_interval: Duration,
}

impl IaManagerOptions {
    pub fn total_capacity(&self) -> i64 {
        self.small_queue.cap + self.main_queue.cap
    }
}

#[derive(Clone)]
pub struct IaManager {
    core: Arc<IaManagerCore>,
}

impl ops::Deref for IaManager {
    type Target = IaManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl IaManager {
    pub async fn new(
        opts: IaManagerOptions,
        s3fs: S3Fs,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self> {
        let main_store: Arc<dyn LocalStore> = if let Some(local_dir) = opts.main_queue.path.as_ref()
        {
            Arc::new(LocalFileStore::new(local_dir.to_path_buf())) as _
        } else {
            Arc::new(LocalMemoryStore::default()) as _
        };
        let small_store = if opts.small_queue.path == opts.main_queue.path {
            main_store.clone()
        } else if let Some(local_dir) = opts.small_queue.path.as_ref() {
            Arc::new(LocalFileStore::new(local_dir.to_path_buf())) as _
        } else {
            Arc::new(LocalMemoryStore::default()) as _
        };

        let main_queue_len = opts.main_queue.cap / opts.segment_size;
        let worker_channel_len =
            (main_queue_len as usize / 10).clamp(EVICT_CHANNEL_SIZE_MIN, EVICT_CHANNEL_SIZE_MAX);
        let (worker_tx, worker_rx) = mpsc::channel(worker_channel_len);

        // When the local store of small & main queue are different, manager need the
        // notify to move item to main store.
        let notify_items_move_to_main = opts.small_queue.path != opts.main_queue.path;

        let core = Arc::new(IaManagerCore {
            segment_size: opts.segment_size,
            s3fs,
            runtime,
            small_store,
            main_store,
            local_segments: Default::default(),
            footers: Default::default(),
            fifo: S3Fifo::new(
                opts.small_queue.cap,
                opts.main_queue.cap,
                opts.segment_size,
                worker_tx.clone(),
                notify_items_move_to_main,
                opts.freq_update_interval,
            ),
            worker_tx,
            cache_hit_counter: Default::default(),
            cache_miss_counter: Default::default(),
        });

        let mgr = Self { core };
        mgr.init().await?;
        mgr.runtime.spawn(start_worker(mgr.clone(), worker_rx));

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

    pub(crate) async fn read_range(
        &self,
        file_id: u64,
        ftype: FileType,
        total_size: u64,
        opt: ReadOption<'_>,
    ) -> Result<()> {
        let (start_off, end_off) = (opt.start_off(), opt.end_off());
        let mut segments = split_to_segments(
            file_id,
            start_off,
            end_off,
            total_size,
            self.segment_size as u64,
        );
        debug!("read_range"; "start_off" => start_off, "end_off" => end_off, "segments" => ?segments);
        if segments.len() == 1 {
            self.read_segment(segments.pop().unwrap(), ftype, opt).await
        } else {
            let data = self
                .read_from_multi_segments(ftype, start_off, end_off, segments)
                .await?;
            opt.read_from_bytes(&data);
            Ok(())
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
            // We do not limit concurrency here as the segment size should be larger
            // than block size of file, so there are at most 2 segments.
            handles.push(self.runtime.spawn(async move {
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

pub struct IaManagerCore {
    segment_size: i64,
    s3fs: S3Fs,
    runtime: tokio::runtime::Handle,
    small_store: Arc<dyn LocalStore>,
    main_store: Arc<dyn LocalStore>,
    local_segments: LocalSegmentMap,
    footers: GuardMap<u64 /* file_id */, Option<FooterInfo>>,
    fifo: S3Fifo,
    worker_tx: mpsc::Sender<WorkerTask>,

    cache_hit_counter: AtomicU64,
    cache_miss_counter: AtomicU64,
}

/// Note for implementation
///
/// - Should NOT cross async boundary when holding reference of `DashMap` to
///   avoid deadlock.
/// - Should always acquire segment lock first, then operate on `DashMap`.
impl IaManagerCore {
    async fn init(&self) -> Result<()> {
        let mut entries = self.main_store.init().await?;
        if let Some(footers) = entries.remove("footer") {
            self.init_footers(footers).await?;
        }
        if let Some(segments) = entries.remove("seg") {
            self.init_segments(segments, LocalStorePos::MainStore)
                .await?;
        }

        if self.small_store.path() != self.main_store.path() {
            let mut entries = self.small_store.init().await?;
            if let Some(segments) = entries.remove("seg") {
                self.init_segments(segments, LocalStorePos::SmallStore)
                    .await?;
            }
        }
        Ok(())
    }

    async fn init_footers(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(file_id) = FooterInfo::parse_local_filename(&k) {
                let (footer_info, _) = FooterInfo::read_from_local(
                    self.get_footer_store().clone(),
                    file_id,
                    None::<fn()>,
                )
                .await?;
                self.footers.get_locked(file_id).await.replace(footer_info);
            }
        }
        Ok(())
    }

    async fn init_segments(&self, keys: Vec<String>, pos: LocalStorePos) -> Result<()> {
        for k in keys {
            if let Some(ident) = FileSegmentIdent::parse_local_filename(&k) {
                let (segment, mut guard) = self.local_segments.get_locked(ident.clone()).await;
                guard.set_local_pos(pos);
                self.fifo
                    .read(
                        FifoItem { ident, segment },
                        pos == LocalStorePos::MainStore,
                        Some(move || drop(guard)),
                    )
                    .await?;
            }
        }
        Ok(())
    }

    fn get_store(&self, pos: LocalStorePos) -> Option<&Arc<dyn LocalStore>> {
        match pos {
            LocalStorePos::MainStore => Some(&self.main_store),
            LocalStorePos::SmallStore => Some(&self.small_store),
            LocalStorePos::Unknown => None,
        }
    }

    #[inline]
    fn get_footer_store(&self) -> &Arc<dyn LocalStore> {
        &self.main_store
    }

    /// Offset in `opt` are absolute offsets of the file.
    async fn read_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        mut opt: ReadOption<'_>,
    ) -> Result<()> {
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

        let start_time = Instant::now_coarse();
        let (segment, mut guard) = self.local_segments.get_locked(ident.clone()).await;
        // let segment = self.local_segments.get_segment(ident.clone());
        debug!("read segment"; "ident" => %ident, "status" => ?guard, "start_off" => start_off, "end_off" => end_off);
        if let Some(pos) = guard.get_cached() {
            if let Some(data) = guard.get_cached_data().cloned() {
                drop(guard);
                opt.read_from_segment_bytes(&ident, &data);
            } else {
                let res = self
                    .read_segment_from_local(pos, &ident, &mut opt, Some(|| drop(guard)))
                    .await;
                match res {
                    Err(err) => {
                        let _ = self.drop_segment_from_local(&ident).await;
                        error!("read segment from local failed"; "ident" => %ident, "err" => ?err);
                        return Err(err);
                    }
                    Ok(None) => {
                        let _ = self.drop_segment_from_local(&ident).await;
                        error!("read segment from local failed: not found"; "ident" => %ident);
                        return Err(Error::Other("segment not found".to_string()));
                    }
                    _ => {}
                }
            };

            let item = FifoItem {
                ident: ident.clone(),
                segment,
            };
            self.fifo.read(item, false, None::<fn()>).await?;

            self.cache_hit_counter.fetch_add(1, Relaxed);
            debug!("read segment finished (cache hit)";
                "ident" => %ident,
                "elapsed" => ?start_time.saturating_elapsed());
            return Ok(());
        } else {
            let data = self.read_segment_from_remote(&ident, ftype).await?;
            guard.set_unknown(data.clone());

            // Reserve the capacity for this segment first.
            let item = FifoItem {
                ident: ident.clone(),
                segment,
            };
            // Note: the `guard` must be moved in `fifo.read` and released before evict
            // other items. Otherwise, the guard will block eviction and lead to
            // deadlock.
            let item_pos = self
                .fifo
                .read(item.clone(), false, Some(move || drop(guard)))
                .await?;
            let pos = match item_pos {
                FifoItemPos::Main => LocalStorePos::MainStore,
                FifoItemPos::Small => LocalStorePos::SmallStore,
                _ => unreachable!(),
            };

            if let Err(err) = self.save_segment_to_local(pos, &ident, data.clone()).await {
                debug_assert!(
                    false,
                    "save segment to local failed, ident: {:?}, err: {:?}",
                    ident, err
                );

                // TODO: revert the occupied capacity in fifo.
                error!("save segment to local failed"; "ident" => %ident, "err" => ?err);
            }

            {
                let (_, mut guard) = self.local_segments.get_locked(ident.clone()).await;
                debug_assert_matches!(
                    guard.get_cached(),
                    Some(LocalStorePos::Unknown),
                    "ident {:?}, guard {:?}",
                    ident,
                    guard
                );
                guard.set_local_pos(pos);
            }

            opt.read_from_segment_bytes(&ident, &data);
            self.cache_miss_counter.fetch_add(1, Relaxed);
            debug!("read segment finished (cache missed)";
                "ident" => %ident,
                "elapsed" => ?start_time.saturating_elapsed());
            Ok(())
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
        let _enter = self.s3fs.get_runtime().enter();
        Ok(self.s3fs.get_object(file_key, filename, opts).await?)
    }

    async fn save_segment_to_local(
        &self,
        pos: LocalStorePos,
        ident: &FileSegmentIdent,
        data: Bytes,
    ) -> Result<()> {
        self.get_store(pos)
            .unwrap()
            .save(ident.file_id, &ident.local_filename(), data)
            .await
    }

    async fn read_segment_from_cache(
        &self,
        ident: &FileSegmentIdent,
        segment: &FileSegmentInfo,
        guard: FileSegmentGuard,
        opt: &mut ReadOption<'_>,
    ) -> Result<Option<()>> {
        // if let Some(data) = segment.segment_data() {
        //     opt.read_from_segment_bytes(&ident, &data);
        //     return Ok(Some(()));
        // }
        if let Some(data) = guard.get_cached_data().cloned() {
            drop(guard);
            opt.read_from_segment_bytes(&ident, &data);
            return Ok(Some(()));
        }

        let res = self
            .read_segment_from_local(LocalStorePos::MainStore, ident, opt, Some(|| drop(guard)))
            .await;
        if let Err(err) = &res {
            let _ = self.drop_segment_from_local(&ident).await;
            error!("read segment from local failed"; "ident" => %ident, "err" => ?err);
        }
        res
    }

    async fn read_segment_from_local(
        &self,
        pos: LocalStorePos,
        ident: &FileSegmentIdent,
        opt: &mut ReadOption<'_>,
        on_open: Option<impl FnOnce() + Send + 'static>,
    ) -> Result<Option<()>> {
        debug!("read segment from local"; "ident" => %ident);
        let on_open = on_open.map(|f| Box::new(f) as _);
        match opt {
            ReadOption::Read {
                start_off,
                end_off,
                bytes,
            } => {
                let data = self
                    .get_store(pos)
                    .unwrap()
                    .read(
                        ident.file_id,
                        &ident.local_filename(),
                        *start_off - ident.start_off,
                        *end_off - ident.start_off,
                        on_open,
                    )
                    .await?;
                let data = try_some!(data);
                let _ = bytes.insert(data);
                Ok(Some(()))
            }
            ReadOption::ReadAt { buf, offset } => {
                self.get_store(pos)
                    .unwrap()
                    .read_at(
                        ident.file_id,
                        &ident.local_filename(),
                        buf,
                        *offset - ident.start_off,
                        on_open,
                    )
                    .await
            }
        }
    }

    /// Use when meet error on opening/reading local segment.
    async fn drop_segment_from_local(&self, ident: &FileSegmentIdent) -> Result<()> {
        let (_, mut guard) = self.local_segments.get_locked(ident.clone()).await;
        if let Some(pos) = guard.get_cached_local_store() {
            let key = ident.local_filename();
            let res = self
                .get_store(pos)
                .unwrap()
                .remove(ident.file_id, &key)
                .await;
            guard.set_not_cached();

            if let Err(err) = res.as_ref() {
                warn!("drop segment from local failed";
                    "ident" => %ident,
                    "key" => key,
                    "err" => ?err);
            }
            res
        } else {
            Ok(())
        }
    }

    async fn read_footer(
        &self,
        file_id: u64,
        ftype: FileType,
    ) -> Result<(Bytes, u64 /* total_size */)> {
        let mut guard = self.footers.get_locked(file_id).await;
        if let Some(footer_info) = guard.clone() {
            match FooterInfo::read_from_local(
                self.get_footer_store().clone(),
                footer_info.file_id,
                Some(|| drop(guard)),
            )
            .await
            {
                Ok((local_info, footer)) => {
                    debug_assert_eq!(local_info, footer_info);
                    Ok((footer, footer_info.file_total_size))
                }
                Err(err) => {
                    error!("read footer from local failed"; "file_id" => file_id, "err" => ?err);
                    let _ = self.drop_footer_from_local(file_id).await;
                    Err(err)
                }
            }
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
            if let Err(err) = footer_info
                .save_to_local(self.get_footer_store().clone(), &footer)
                .await
            {
                error!("save footer to local failed"; "file_id" => file_id, "err" => ?err);
                debug_assert!(false);
            } else {
                *guard = Some(footer_info);
            }
            Ok((footer, total_size))
        }
    }

    /// Use when meet error on opening/reading local footer.
    async fn drop_footer_from_local(&self, file_id: u64) -> Result<()> {
        let mut guard = self.footers.get_locked(file_id).await;
        if let Some(footer_info) = guard.clone() {
            let res = footer_info
                .drop_from_local(self.get_footer_store().clone())
                .await;
            *guard = None;

            if let Err(err) = res.as_ref() {
                warn!("drop footer from local failed";
                    "footer" => ?footer_info,
                    "err" => ?err);
            }
            res
        } else {
            Ok(())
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

                // `queue_info` lock is acquired before `segment.status` because:
                //
                // - The `segment.status` is a heavy lock which will be kept for a long time.
                //
                // - In enqueue process we acquire `segment.status` then `queue_info`.
                //
                // Note: there are chances that the segment enqueue just before
                // the following removal. So we check the `segment.status` and
                // skip the removal in this case.

                debug!("evict item: remove local segment"; "ident" => %item.ident);
                let (_, mut guard) = self.local_segments.get_locked(item.ident.clone()).await;
                match guard.get_cached() {
                    Some(LocalStorePos::Unknown) => {
                        // Happens when the segment is evicted after read from remote but not saved
                        // to local yet.
                        warn!("evict item: skip remove local segment not saved to local yet. Retry later"; "ident" => %item.ident);
                        self.evict_later(item);
                        false
                    }
                    Some(pos @ LocalStorePos::MainStore | pos @ LocalStorePos::SmallStore) => {
                        let key = item.ident.local_filename();
                        if let Err(err) = self
                            .get_store(pos)
                            .unwrap()
                            .remove(item.ident.file_id, &key)
                            .await
                        {
                            warn!("evict item: remove segment file failed";
                                "ident" => %item.ident,
                                "key" => key,
                                "err" => ?err);
                        }
                        guard.set_not_cached();
                        true
                    }
                    None => false,
                }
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

    fn evict_later(&self, item: FifoItem) {
        let worker_tx = self.worker_tx.clone();
        self.runtime.spawn(async move {
            let mut queue_info = item.segment.lock_queue_info().await;
            if queue_info.pos == FifoItemPos::Null {
                queue_info.pos = FifoItemPos::ToEvict;
                drop(queue_info);
                let _ = worker_tx
                    .send(WorkerTask::Evict(EvictTask {
                        items: vec![item],
                        cb: None,
                    }))
                    .await;
            }
        });
    }

    async fn move_item_to_main_store(&self, item: &FifoItem) -> Result<()> {
        let queue_info = item.segment.lock_queue_info().await;
        info!("move item to main store"; "ident" => %item.ident, "queue_info" => ?queue_info);
        let queue_pos = queue_info.pos;
        drop(queue_info);
        if let FifoItemPos::Main = queue_pos {
            let (_, mut guard) = self.local_segments.get_locked(item.ident.clone()).await;
            match guard.get_cached() {
                Some(LocalStorePos::SmallStore) => {
                    let key = item.ident.local_filename();

                    let mut data = Vec::new();
                    self.small_store
                        .read_all(
                            item.ident.file_id,
                            &key,
                            &mut data,
                            None::<Box<dyn FnOnce() + Send>>,
                        )
                        .await?;

                    if let Err(err) = self.small_store.remove(item.ident.file_id, &key).await {
                        error!("move item to main store: remove from small store failed";
                            "ident" => %item.ident,
                            "key" => &key,
                            "err" => ?err);
                    }

                    self.main_store
                        .save(item.ident.file_id, &key, Bytes::from(data))
                        .await?;
                    guard.set_local_pos(LocalStorePos::MainStore);
                }
                Some(LocalStorePos::Unknown) => {
                    // Happens when the segment is moved to main queue after read from remote but
                    // not saved to local yet.
                    info!("move item to main store: skip move segment not saved to local yet. Retry later"; "ident" => %item.ident);
                    let worker_tx = self.worker_tx.clone();
                    let item = item.clone();
                    self.runtime.spawn(async move {
                        let _ = worker_tx
                            .send(WorkerTask::MoveMain(MoveMainTask { items: vec![item] }))
                            .await;
                    });
                }
                pos => {
                    info!("move item to main store: skip, not in small store"; "ident" => %item.ident, "pos" => ?pos);
                }
            }
        } else {
            info!("move item to main store: skip, not in main queue"; "ident" => %item.ident);
        }
        Ok(())
    }

    // Flush all evict tasks and wait for completion.
    // For test purpose.
    #[cfg(any(test, feature = "testexport"))]
    pub async fn flush_worker_tasks(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = move |evicted_cnt| {
            if let Err(err) = tx.send(evicted_cnt) {
                warn!("flush evict tasks send failed"; "err" => ?err);
            }
        };
        self.fifo
            .worker_tx
            .send(WorkerTask::Evict(EvictTask {
                items: vec![],
                cb: Some(Box::new(cb)),
            }))
            .await
            .unwrap();
        rx.await.unwrap();
    }

    #[cfg(any(test, feature = "testexport"))]
    pub async fn get_local_segments(
        &self,
    ) -> Vec<(
        FileSegmentIdent,
        crate::ia::types::FileSegmentStatus,
        crate::ia::types::FileSegmentQueueInfo,
    )> {
        let local_segments = self
            .local_segments
            .iter()
            .map(|r| (r.key().clone(), r.value().clone()))
            .collect::<Vec<_>>();
        let mut segments = Vec::with_capacity(local_segments.len());
        for (ident, seg) in local_segments {
            let status = seg.lock().await.clone();
            let queue_info = seg.lock_queue_info().await.clone();
            segments.push((ident, status, queue_info));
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

#[derive(Debug)]
pub(crate) enum WorkerTask {
    Evict(EvictTask),
    MoveMain(MoveMainTask),
}

pub(crate) struct EvictTask {
    pub(crate) items: Vec<FifoItem>,
    pub(crate) cb: Option<Box<dyn FnOnce(usize /* evicted_cnt */) + Send>>,
}

impl fmt::Debug for EvictTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvictTask")
            .field("items", &self.items)
            .finish()
    }
}

#[derive(Debug)]
pub(crate) struct MoveMainTask {
    pub(crate) items: Vec<FifoItem>,
}

async fn start_worker(mgr: IaManager, mut worker_rx: mpsc::Receiver<WorkerTask>) {
    while let Some(task) = worker_rx.recv().await {
        match task {
            WorkerTask::Evict(task) => {
                let mut evicted_cnt = 0;
                for item in task.items {
                    evicted_cnt += mgr.evict(item).await as usize;
                }
                if let Some(cb) = task.cb {
                    cb(evicted_cnt);
                }
            }
            WorkerTask::MoveMain(task) => {
                info!("move main task"; "task" => ?task);
                for item in task.items {
                    if let Err(err) = mgr.move_item_to_main_store(&item).await {
                        error!("move main task failed"; "item" => %item.ident, "err" => ?err);
                    }
                }
            }
        }
    }
}
