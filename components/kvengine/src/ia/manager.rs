// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp, ops,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use dashmap::{mapref::entry::Entry, DashSet};
use engine_traits::GetObjectOptions;
use tikv_util::time::Instant;
use tokio::sync::mpsc;

use crate::{
    dfs::{Dfs, FileType, S3Fs},
    ia::{
        ia_file::IaFile,
        queue::S3FifoHandle,
        types::{FileSegmentData, FileSegmentIdent, FooterInfo, GuardMap, LocalSegmentMap},
        util::{split_to_segments, LocalFileStore, LocalMemoryStore, LocalStore},
    },
    table::{Error, Result},
    try_some,
};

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
        assert!(
            opts.small_queue.path.is_none(),
            "small queue must be in memory"
        );

        let main_store: Arc<dyn LocalStore> = if let Some(local_dir) = opts.main_queue.path.as_ref()
        {
            Arc::new(LocalFileStore::new(local_dir.to_path_buf())) as _
        } else {
            Arc::new(LocalMemoryStore::default()) as _
        };
        let segments = Arc::new(LocalSegmentMap::default());
        let segment_data_ctx = SegmentDataContext {
            segments: segments.clone(),
            main_store: main_store.clone(),
        };
        let fifo = S3FifoHandle::new(
            opts.small_queue.cap,
            opts.main_queue.cap,
            opts.segment_size,
            opts.freq_update_interval,
            runtime.clone(),
            segment_data_ctx,
        );

        let core = Arc::new(IaManagerCore {
            segment_size: opts.segment_size,
            s3fs,
            runtime,
            main_store,
            loading_segments: Default::default(),
            segments,
            loading_footers: Default::default(),
            footers: Default::default(),
            fifo,
            cache_hit_counter: Default::default(),
            cache_miss_counter: Default::default(),
        });

        let mgr = Self { core };
        mgr.init().await?;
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

    pub async fn prepare_footers(
        &self,
        files: &[(u64 /* file_id */, FileType)],
        concurrency: usize,
    ) -> Result<()> {
        let (tx, mut rx) = mpsc::channel(cmp::min(concurrency, files.len()));
        let mut errs: Vec<Error> = vec![];
        let mut msg_count: usize = 0;
        for &(file_id, ftype) in files {
            if self.footers.contains(&file_id) {
                continue;
            }

            let mgr = self.clone();
            let task = async move {
                let _guard = mgr.loading_footers.get_locked(file_id).await;
                if mgr.footers.contains(&file_id) {
                    return Ok(());
                }

                let (footer, total_size) = mgr.read_footer_from_remote(file_id, ftype).await?;
                let footer_info = FooterInfo {
                    file_id,
                    ftype,
                    file_total_size: total_size,
                };
                footer_info
                    .save_to_local(mgr.get_footer_store().as_ref(), &footer)
                    .await?;
                mgr.footers.insert(file_id);
                Ok(())
            };
            let tx = tx.clone();
            self.runtime.spawn(async move {
                if let Err(err) = tx.send(task.await).await {
                    warn!("prepare footers: send error"; "file_id" => file_id, "err" => ?err);
                }
            });
            msg_count += 1;

            if msg_count >= concurrency {
                if let Some(Err(err)) = rx.recv().await {
                    errs.push(err);
                }
                msg_count -= 1;
            }
        }

        for _ in 0..msg_count {
            if let Some(Err(err)) = rx.recv().await {
                errs.push(err);
            }
        }

        if errs.is_empty() {
            Ok(())
        } else {
            Err(Error::IaMgr(format!("prepare footers failed: {:?}", errs)))
        }
    }
}

pub struct IaManagerCore {
    segment_size: i64,
    s3fs: S3Fs,
    runtime: tokio::runtime::Handle,
    main_store: Arc<dyn LocalStore>,

    loading_segments: GuardMap<FileSegmentIdent, ()>,
    segments: Arc<LocalSegmentMap>,

    loading_footers: GuardMap<u64 /* file_id */, ()>,
    footers: DashSet<u64 /* file_id */>,

    fifo: S3FifoHandle,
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
            self.init_segments(segments).await?;
        }

        Ok(())
    }

    async fn init_footers(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(file_id) = FooterInfo::parse_local_filename(&k) {
                self.footers.insert(file_id);
            }
        }
        Ok(())
    }

    async fn init_segments(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(ident) = FileSegmentIdent::parse_local_filename(&k) {
                self.segments
                    .set_segment_data(ident.clone(), FileSegmentData::InStore);
                self.fifo.read(ident, true)?;
            }
        }
        Ok(())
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
            return Err(Error::IaMgr(format!(
                "invalid range, ident: {:?}, range: {}-{}",
                ident, start_off, end_off
            )));
        }

        let start_time = Instant::now_coarse();
        debug!("read segment"; "ident" => %ident, "start_off" => start_off, "end_off" => end_off);
        if let Some(()) = self.read_segment_from_cache(&ident, &mut opt).await? {
            debug!("read segment finished (cache hit)";
                "ident" => %ident,
                "elapsed" => ?start_time.saturating_elapsed());
            return Ok(());
        }

        let data = {
            let _loading_guard = self.loading_segments.get_locked(ident.clone()).await;

            // Check cache again. Another thread may have filled the cache.
            if let Some(()) = self.read_segment_from_cache(&ident, &mut opt).await? {
                debug!("read segment finished (cache hit)";
                    "ident" => %ident,
                    "elapsed" => ?start_time.saturating_elapsed());
                return Ok(());
            }

            let data = self.read_segment_from_remote(&ident, ftype).await?;
            self.segments
                .set_segment_data(ident.clone(), FileSegmentData::InMem(data.clone()));
            data
        };

        self.fifo.read(ident.clone(), false)?;

        opt.read_from_segment_bytes(&ident, &data);
        self.cache_miss_counter.fetch_add(1, Relaxed);
        debug!("read segment finished (cache missed)";
            "ident" => %ident,
            "elapsed" => ?start_time.saturating_elapsed());
        Ok(())
    }

    async fn read_segment_from_remote(
        &self,
        ident: &FileSegmentIdent,
        ftype: FileType,
    ) -> Result<Bytes> {
        // TODO: rate limit

        let opts = GetObjectOptions {
            start_off: Some(ident.start_off),
            end_off: Some(ident.end_off),
        };
        let file_key = self.s3fs.file_key(ident.file_id, ftype);
        let filename = format!("{ident}.seg");
        let _enter = self.s3fs.get_runtime().enter();
        Ok(self.s3fs.get_object(file_key, filename, opts).await?)
    }

    async fn read_segment_from_cache(
        &self,
        ident: &FileSegmentIdent,
        opt: &mut ReadOption<'_>,
    ) -> Result<Option<()>> {
        let segment_data = try_some!(self.segments.get_segment(ident));
        let res = match &segment_data {
            FileSegmentData::InMem(data) => {
                opt.read_from_segment_bytes(ident, data);
                Some(())
            }
            FileSegmentData::InStore => self.read_segment_from_local_store(ident, opt).await?,
        };

        if res.is_some() {
            self.fifo.read(ident.clone(), false)?;
            self.cache_hit_counter.fetch_add(1, Relaxed);
        }
        Ok(res)
    }

    async fn read_segment_from_local_store(
        &self,
        ident: &FileSegmentIdent,
        opt: &mut ReadOption<'_>,
    ) -> Result<Option<()>> {
        debug!("read segment from local"; "ident" => %ident);
        match opt {
            ReadOption::Read {
                start_off,
                end_off,
                bytes,
            } => {
                let data = self
                    .main_store
                    .read(
                        ident.file_id,
                        &ident.local_filename(),
                        *start_off - ident.start_off,
                        *end_off - ident.start_off,
                    )
                    .await?;
                let data = try_some!(data);
                let _ = bytes.insert(data);
                Ok(Some(()))
            }
            ReadOption::ReadAt { buf, offset } => {
                self.main_store
                    .read_at(
                        ident.file_id,
                        &ident.local_filename(),
                        buf,
                        *offset - ident.start_off,
                    )
                    .await
            }
        }
    }

    async fn read_footer(
        &self,
        file_id: u64,
        ftype: FileType,
    ) -> Result<(Bytes, u64 /* total_size */)> {
        if !self.footers.contains(&file_id) {
            return Err(Error::IaMgr(format!(
                "footer not prepared: file_id: {file_id}, ftype: {ftype:?}"
            )));
        };

        match FooterInfo::read_from_local(self.get_footer_store().as_ref(), file_id).await {
            Ok((footer_info, footer)) => Ok((footer, footer_info.file_total_size)),
            Err(err) => {
                error!("read footer from local failed"; "file_id" => file_id, "err" => ?err);
                let _ = self.drop_footer_from_local(file_id).await;
                Err(err)
            }
        }
    }

    /// Use when meet error on opening/reading local footer.
    async fn drop_footer_from_local(&self, file_id: u64) -> Result<()> {
        if self.footers.remove(&file_id).is_some() {
            match FooterInfo::drop_from_local(file_id, self.get_footer_store().as_ref()).await {
                Ok(Some(())) => Ok(()),
                Ok(None) => {
                    warn!("drop footer from local failed: not existed";
                        "file_id" => file_id);
                    Ok(())
                }
                Err(err) => {
                    warn!("drop footer from local failed";
                        "file_id" => file_id,
                        "err" => ?err);
                    Err(err)
                }
            }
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

        let total_size = total_size.unwrap();
        if footer.len() != ftype.footer_size() {
            return Err(Error::IaMgr(format!(
                "invalid footer size, expect {}, got {}, file_id {}, footer {:?}, total_size {}",
                ftype.footer_size(),
                footer.len(),
                file_id,
                footer,
                total_size,
            )));
        }

        Ok((footer, total_size))
    }

    // Flush all tasks and wait for completion.
    // For test purpose.
    #[cfg(any(test, feature = "testexport"))]
    pub async fn flush_tasks(&self, timeout: Duration) -> Result<()> {
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < timeout {
            let pending_tasks = self.fifo.flush_tasks().await?;
            if pending_tasks == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(Error::IaMgr("wait for pending tasks timeout".to_string()))
    }

    #[cfg(any(test, feature = "testexport"))]
    pub async fn get_local_segments(
        &self,
    ) -> Vec<(
        FileSegmentIdent,
        crate::ia::types::FileSegmentData,
        Option<crate::ia::queue::QueueItem>,
    )> {
        let local_segments = self
            .segments
            .iter()
            .map(|r| (r.key().clone(), r.value().clone()))
            .collect::<Vec<_>>();
        let mut segments = Vec::with_capacity(local_segments.len());
        // TODO: find segments in queue but not in local store.
        for (ident, segment) in local_segments {
            let queue_item = self.fifo.get_item(ident.clone()).await.unwrap();
            segments.push((ident, segment, queue_item));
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

#[derive(Clone)]
pub(crate) struct SegmentDataContext {
    segments: Arc<LocalSegmentMap>,
    main_store: Arc<dyn LocalStore>,
}

impl SegmentDataContext {
    pub(crate) async fn evict(&self, ident: &FileSegmentIdent) {
        info!("evict"; "ident" => %ident);

        let prev = self.segments.remove_segment(ident);
        match prev {
            None => {
                warn!("evict: skip, not cached"; "ident" => %ident);
            }
            Some(FileSegmentData::InMem(_)) => {
                debug!("evict: removed from mem"; "ident" => %ident);
            }
            Some(FileSegmentData::InStore) => {
                // NOTE: there will be chances that another thread just get segment from
                // remote and save to local store, and then remove by the following dropping
                // segment. But it's not a problem as `read_segment` can handle this scene.
                match self
                    .main_store
                    .remove(ident.file_id, &ident.local_filename())
                    .await
                {
                    Ok(Some(())) => {
                        debug!("evict: removed from local store"; "ident" => %ident);
                    }
                    Ok(None) => {
                        warn!("evict: segment not in store"; "ident" => %ident);
                    }
                    Err(err) => {
                        warn!("evict: remove segment file failed";
                                "ident" => %ident,
                                "err" => ?err);
                    }
                }
            }
        }
    }

    pub(crate) async fn move_to_local_store(&self, ident: FileSegmentIdent) {
        info!("move item"; "ident" => %ident);
        let segment_data = self.segments.get_segment(&ident);
        match segment_data {
            None => {
                warn!("move item: skip, not cached"; "ident" => %ident);
            }
            Some(FileSegmentData::InMem(data)) => {
                let res = self
                    .main_store
                    .save(ident.file_id, &ident.local_filename(), data)
                    .await;
                if let Err(err) = res {
                    // The local store is full ?
                    // TODO: revert the occupied capacity in fifo.
                    error!("save segment to local failed"; "ident" => %ident, "err" => ?err);

                    debug_assert!(
                        false,
                        "save segment to local failed, ident: {:?}, err: {:?}",
                        ident, err
                    );

                    // Set to no cache as currently it's not able to change the position in
                    // queue. Otherwise, the segment would be in memory unexpectedly, and the
                    // capacity would be exceeded.
                    self.segments.remove_segment(&ident);
                } else {
                    match self.set_segment_data_from_mem_to_store(ident.clone()) {
                        Ok(()) => {
                            debug!("move item: done"; "ident" => %ident);
                        }
                        Err(Some(FileSegmentData::InMem(_))) => unreachable!(),
                        Err(Some(FileSegmentData::InStore)) => {
                            info!("move item: duplicated, already in local store"; "ident" => %ident);
                        }
                        Err(None) => {
                            // Aggressively remove from local store, as disk usage is more
                            // important.
                            warn!("move item: skip, segment has been evicted"; "ident" => %ident);
                            if let Err(err) = self
                                .main_store
                                .remove(ident.file_id, &ident.local_filename())
                                .await
                            {
                                error!("move item: remove failed"; "ident" => %ident, "err" => ?err);
                            }
                        }
                    }
                }
            }
            Some(FileSegmentData::InStore) => {
                info!("move item: skip, already in local store"; "ident" => %ident);
            }
        }
    }

    pub(crate) fn is_segment_in_mem(&self, ident: &FileSegmentIdent) -> bool {
        self.segments.is_segment_in_mem(ident)
    }

    #[inline]
    pub(crate) fn set_segment_data_from_mem_to_store(
        &self,
        ident: FileSegmentIdent,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        self.compare_and_change_segment_data_in_mem(ident, Some(FileSegmentData::InStore))
    }

    #[inline]
    pub(crate) fn remove_segment_data_from_mem(
        &self,
        ident: FileSegmentIdent,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        self.compare_and_change_segment_data_in_mem(ident, None)
    }

    fn compare_and_change_segment_data_in_mem(
        &self,
        ident: FileSegmentIdent,
        segment_data: Option<FileSegmentData>,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        match self.segments.entry(ident) {
            Entry::Occupied(mut entry) => {
                let prev = entry.get();
                if matches!(prev, FileSegmentData::InMem(_)) {
                    if let Some(segment_data) = segment_data {
                        entry.insert(segment_data);
                    } else {
                        entry.remove();
                    }
                    Ok(())
                } else {
                    Err(Some(prev.clone()))
                }
            }
            Entry::Vacant(_) => Err(None),
        }
    }
}
