// Copyright 2024 PingCAP, Inc.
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

use std::{
    cell::Cell,
    collections::HashSet,
    convert::TryFrom,
    fmt, fs,
    io::{ErrorKind, Write},
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use cloud_encryption::EncryptionState;
use log_wrappers::Value as LogValue;
use schema::schema::StorageClass;

use crate::{
    FileMeta, IoContext, dfs,
    dfs::{Dfs, FileType},
    disk_sync_progress::record_local_dir_sync_success,
    ia::{
        manager::{IaManager, ReadAt},
        types::{
            FileSegmentIdent, FileSegmentPosition, SegmentHandle, TABLE_META_LOCAL_FILE_SUFFIX,
        },
    },
    metrics::{
        ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER, ENGINE_IA_SYNC_READ_COUNTER, PREPARE_COUNTER_VEC,
    },
    new_blob_filename, new_columnar_filename, new_fts_dedicated_filename, new_fts_packed_filename,
    new_sst_filename, new_vector_index_filename,
    table::{
        Error, Result,
        blobtable::{self, blobtable::BlobTable},
        columnar::{ColumnarFileFooter, TableMeta, TableOffsets},
        file::{File, FileMmapGuard, InMemFile, MmapData},
        search, sstable,
        sstable::SsTable,
        tiny_meta::{SstTinyMeta, TypedTinyMeta},
        vector_index::VectorIndexFileFooter,
    },
};

thread_local! {
    static COP_WORKER_KEYSPACE: Cell<Option<u32>> = const { Cell::new(None) };
}

/// Identifies synchronous IA fallbacks during one cop-worker execution poll.
/// The context is restored on return or unwind and must not span an await.
pub fn with_cop_worker_read_context<T>(keyspace_id: u32, poll: impl FnOnce() -> T) -> T {
    let previous = COP_WORKER_KEYSPACE.replace(Some(keyspace_id));
    tikv_util::defer! {
        COP_WORKER_KEYSPACE.set(previous)
    }
    poll()
}

/// A file handle with the remote-read policy of its owning snapshot.
#[derive(Clone)]
pub struct IaFile {
    inner: Arc<IaFileInner>,
    from_ia_region: bool,
    /// The owning keyspace is per handle even when file metadata is shared.
    pub(crate) keyspace_id: u32,
}

/// Immutable file metadata shared by handles with different read policies.
/// Its `File` implementation only exposes the metadata tail for parsing.
pub struct IaFileInner {
    pub(crate) id: u64,
    pub(crate) size: u64,
    pub(crate) ftype: FileType,
    pub(crate) table_meta_off: u64,
    pub(crate) segment_offsets: Vec<u64>,
    pub(crate) table_meta_file: Arc<dyn File>,
    pub(crate) mgr: IaManager,
}

impl IaFileInner {
    /// Returns the memory weight of the prepared metadata.
    pub fn mem_size(&self) -> u64 {
        self.table_meta_file.size() + self.segment_offsets.len() as u64 * 8 + 8 * 3
    }

    fn generate_segment_offsets_for_sst(&mut self, footer: &sstable::Footer) -> Result<()> {
        self.segment_offsets = sst_segment_offsets(
            self.table_meta_file.as_ref(),
            self.table_meta_off,
            footer,
            self.mgr.segment_size() as u64,
        )?
        .offsets;
        debug!("generate segment offsets: {:?}", self.segment_offsets; "file_id" => self.id);
        Ok(())
    }

    fn unsupported_operation(&self, operation: &str) -> Error {
        Error::IaMgr(format!(
            "{} {operation} is unsupported on an IA metadata file",
            self.id
        ))
    }
}

#[async_trait]
impl File for IaFileInner {
    fn id(&self) -> u64 {
        self.id
    }

    fn size(&self) -> u64 {
        self.size
    }

    fn is_sync(&self) -> bool {
        false
    }

    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        if off < self.table_meta_off
            || off
                .checked_add(length as u64)
                .is_none_or(|end| end > self.size)
        {
            let id = self.id;
            error!("{} read table meta: out of range", id;
                "off" => off, "length" => length, "meta_offset" => self.table_meta_off,
                "file_size" => self.size);
            return Err(Error::IaMgr(format!("{id} read table meta: out of range")));
        }
        self.table_meta_file.read(off - self.table_meta_off, length)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read(offset, buf.len())?;
        buf.copy_from_slice(&data);
        Ok(())
    }

    fn mmap(&self) -> Result<MmapData> {
        Err(self.unsupported_operation("mmap"))
    }

    async fn mmap_async(&self) -> Result<MmapData> {
        Err(self.unsupported_operation("mmap_async"))
    }

    fn mmap2(&self) -> Result<Bytes> {
        Err(self.unsupported_operation("mmap2"))
    }

    async fn mmap_range(&self, _offset: u64, _length: usize) -> Result<(Bytes, FileMmapGuard)> {
        Err(self.unsupported_operation("mmap_range"))
    }

    fn get_remote_segments(
        &self,
        _ranges: &[(u64, u64)],
    ) -> Result<(Vec<FileSegmentIdent>, usize)> {
        Err(self.unsupported_operation("get_remote_segments"))
    }

    fn get_segment_ident(&self, _offset: u64) -> Result<FileSegmentIdent> {
        Err(self.unsupported_operation("get_segment_ident"))
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Ia
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn mem_size(&self) -> u64 {
        IaFileInner::mem_size(self)
    }
}

impl Deref for IaFile {
    type Target = IaFileInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl fmt::Debug for IaFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IaFile")
            .field("id", &self.id)
            .field("size", &self.size)
            .field("ftype", &self.ftype)
            .field("table_meta_off", &self.table_meta_off)
            .field("segment_offsets", &self.segment_offsets)
            .field("from_ia_region", &self.from_ia_region)
            .field("keyspace_id", &self.keyspace_id)
            .finish()
    }
}

impl IaFile {
    /// Binds a snapshot's read policy and keyspace to shared metadata.
    pub(crate) fn from_inner(
        inner: Arc<IaFileInner>,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Self {
        Self {
            inner,
            from_ia_region,
            keyspace_id,
        }
    }

    /// Returns the shared metadata independently of this handle's read policy.
    pub(crate) fn inner(&self) -> &Arc<IaFileInner> {
        &self.inner
    }

    pub fn open(
        id: u64,
        fm: &FileMeta,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        Self::open_with_tiny_meta(
            id,
            fm,
            table_meta_file,
            mgr,
            &TypedTinyMeta::default(),
            from_ia_region,
            keyspace_id,
        )
    }

    pub fn open_with_tiny_meta(
        id: u64,
        fm: &FileMeta,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        tiny_meta: &TypedTinyMeta,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        match fm.file_type {
            FileType::Sst => Self::open_for_sst(
                id,
                table_meta_file,
                mgr,
                tiny_meta.as_sst(),
                from_ia_region,
                keyspace_id,
            ),
            FileType::Columnar => {
                Self::open_for_columnar(id, table_meta_file, mgr, from_ia_region, keyspace_id)
            }
            FileType::VectorIndex => {
                Self::open_for_vector(id, fm, table_meta_file, mgr, from_ia_region, keyspace_id)
            }
            FileType::FtsPackedFile => {
                Self::open_for_fts_packed(id, fm, table_meta_file, mgr, from_ia_region, keyspace_id)
            }
            FileType::FtsDedicatedFile => Self::open_for_fts_dedicated(
                id,
                fm,
                table_meta_file,
                mgr,
                from_ia_region,
                keyspace_id,
            ),
            FileType::Blob => {
                Self::open_for_blob(id, table_meta_file, mgr, from_ia_region, keyspace_id)
            }
            _ => Err(Error::IaMgr(format!(
                "{id} open: file type not supported: {:?}",
                fm.file_type
            ))),
        }
    }

    pub(crate) fn open_for_sst(
        id: u64,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        tiny_meta_opt: Option<&SstTinyMeta>,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        let footer = match tiny_meta_opt {
            Some(tiny_meta) => tiny_meta.footer,
            None => {
                let footer_data = table_meta_file.read_footer(SsTable::footer_size())?;
                let mut footer = sstable::Footer::default();
                footer.unmarshal(&footer_data);
                if !footer.is_match() {
                    error!("{} open for sst: footer not match", id; "footer" => LogValue::value(&footer_data));
                    if let Some(path) = table_meta_file.path() {
                        if let Err(err) = std::fs::remove_file(path) {
                            warn!("{} open for sst: remove interrupted meta file: failed", id; "err" => ?err);
                        }
                    }
                    return Err(Error::IaMgr(
                        format!("{id} open for sst: footer not match",),
                    ));
                }
                footer
            }
        };

        let meta_size = table_meta_file.size();
        let table_meta_off = footer.meta_offset() as u64;
        let table_size = table_meta_off
            .checked_add(meta_size)
            .and_then(|size| usize::try_from(size).ok())
            .ok_or(Error::InvalidFileSize)?;
        footer.validate_offsets(table_size)?;
        let mut inner = IaFileInner {
            id,
            size: table_size as u64,
            ftype: FileType::Sst,
            table_meta_off,
            segment_offsets: vec![],
            table_meta_file,
            mgr,
        };

        match tiny_meta_opt.and_then(|tiny_meta| tiny_meta.segment_offsets.as_ref()) {
            Some(segment_offsets)
                if segment_offsets.len() >= 2
                    && segment_offsets.first() == Some(&0)
                    && segment_offsets.last().copied().map(u64::from) == Some(table_meta_off)
                    && segment_offsets.windows(2).all(|pair| pair[0] < pair[1]) =>
            {
                // Require at least two offsets to avoid out-of-bounds in align_to_segment.
                PREPARE_COUNTER_VEC.tiny_meta_segment_offsets_hit.inc();
                inner.segment_offsets = segment_offsets
                    .iter()
                    .map(|&offset| u64::from(offset))
                    .collect();
            }
            Some(segment_offsets) => {
                warn!(
                    "{} open for sst: invalid tiny meta segment offsets: {:?}",
                    id, segment_offsets
                );
                inner.generate_segment_offsets_for_sst(&footer)?;
            }
            None => {
                inner.generate_segment_offsets_for_sst(&footer)?;
            }
        }

        let f = Self::from_inner(Arc::new(inner), from_ia_region, keyspace_id);
        debug!("{} open for sst: {:?}", id, f);
        Ok(f)
    }

    fn open_for_columnar(
        id: u64,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        let footer_data = table_meta_file.read_footer(ColumnarFileFooter::compute_size())?;
        let footer = ColumnarFileFooter::parse(&footer_data)?;
        let meta_size = table_meta_file.size();
        let table_offsets_size = TableOffsets::compute_size(footer.number_tables as usize) as u64;
        let table_offsets_offset = meta_size
            .checked_sub(ColumnarFileFooter::compute_size() as u64 + table_offsets_size)
            .ok_or(Error::InvalidFileSize)?;
        let table_offsets_data =
            table_meta_file.read_table_meta(table_offsets_offset, table_offsets_size as usize)?;
        let table_offsets = TableOffsets::parse(&table_offsets_data, footer.number_tables)?;
        let table_meta_off = table_offsets.index_offset() as u64;
        let mut inner = IaFileInner {
            id,
            size: table_meta_off + meta_size,
            ftype: FileType::Columnar,
            table_meta_off,
            segment_offsets: vec![],
            table_meta_file,
            mgr,
        };

        let mut builder = SegmentOffsetsBuilder::new(inner.mgr.segment_size() as u64);
        for (i, &table_id) in table_offsets.table_ids.iter().enumerate() {
            let packs = table_offsets.pack_range(i);
            let (idx_start, idx_end) = table_offsets.get_index_range(i);
            let table_index_data = inner.read_table_meta(
                table_meta_off + idx_start as u64,
                (idx_end - idx_start) as usize,
            )?;
            let table_meta = TableMeta::parse(table_id, packs.clone(), &table_index_data)?;
            builder.push_from_columnar_table_meta(&table_meta);
            builder.finish_data_section(u64::from(packs.end))?;
        }
        inner.segment_offsets = builder.finish().offsets;

        let f = Self::from_inner(Arc::new(inner), from_ia_region, keyspace_id);
        debug!("{} ia open for columnar: {:?}", id, f);
        Ok(f)
    }

    // table_meta_file maybe the whole vector index file if table_offset is 0.
    fn open_for_vector(
        id: u64,
        fm: &FileMeta,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        let file_len = table_meta_file.size();
        let footer_size = VectorIndexFileFooter::size();
        let footer_data = table_meta_file.read_footer(footer_size)?;
        let mut footer = VectorIndexFileFooter::default();
        footer.unmarshal(&footer_data);
        let meta_size = footer.props_size() + footer_size;
        if meta_size as u64 > file_len {
            return Err(Error::InvalidFileSize);
        }
        let (file_size, meta_offset) = if fm.table_meta_off == 0 {
            // If the table_meta_off is 0, it means the vector index file is built by old
            // version, and the table_meta_file is the whole file.
            let meta_offset = file_len - meta_size as u64;
            (file_len, meta_offset)
        } else {
            (
                fm.table_meta_off as u64 + meta_size as u64,
                fm.table_meta_off as u64,
            )
        };
        // If the table_meta_file is the whole file, we need to truncate it from the
        // meta_offset to the end.
        // NOTE: If all the tikv-server & tikv-worker are upgraded to the new version,
        // we can remove this logic.
        let table_meta_file = if table_meta_file.size() > meta_size as u64 {
            let truncated_meta_data = table_meta_file.read_table_meta(meta_offset, meta_size)?;
            let truncated_meta_file: Arc<dyn File> =
                Arc::new(InMemFile::new(id, truncated_meta_data));
            truncated_meta_file
        } else {
            table_meta_file
        };
        let f = Self {
            inner: Arc::new(IaFileInner {
                id,
                size: file_size,
                ftype: FileType::VectorIndex,
                table_meta_off: meta_offset,
                segment_offsets: vec![meta_offset],
                table_meta_file,
                mgr,
            }),
            from_ia_region,
            keyspace_id,
        };

        debug!("{} ia open for vector: {:?}", id, f);
        Ok(f)
    }

    fn open_for_fts_packed(
        id: u64,
        _fm: &FileMeta,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        use crate::table::fts::{PackedFile, PackedFileFooter};
        let footer_size = PackedFileFooter::footer_size();
        let footer_data = table_meta_file.read_footer(footer_size)?;
        let footer = PackedFileFooter::unmarshal(&footer_data)
            .map_err(|e| Error::IaMgr(format!("{id} failed to unmarshal footer: {}", e)))?;

        let table_meta_off = footer.metadata_offset();
        let meta_size = table_meta_file.size();
        let total_file_size = table_meta_off + meta_size;

        let mut inner = IaFileInner {
            id,
            size: total_file_size,
            ftype: FileType::FtsPackedFile,
            table_meta_off,
            segment_offsets: vec![],
            table_meta_file,
            mgr,
        };
        inner.segment_offsets =
            PackedFile::generate_ia_segment_boundaries(&inner, inner.mgr.segment_size() as u64)
                .map_err(|e| {
                    Error::IaMgr(format!(
                        "{id} failed to generate ia segment boundaries: {e}"
                    ))
                })?;

        let f = Self::from_inner(Arc::new(inner), from_ia_region, keyspace_id);

        debug!("{} ia open for fts packed: {:?}", id, f);
        Ok(f)
    }

    fn open_for_fts_dedicated(
        id: u64,
        _fm: &FileMeta,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        use crate::table::fts::{DedicatedFile, DedicatedFileFooter};
        let footer_size = DedicatedFileFooter::footer_size();
        let footer_data = table_meta_file.read_footer(footer_size)?;
        let footer = DedicatedFileFooter::unmarshal(&footer_data)
            .map_err(|e| Error::IaMgr(format!("{id} failed to unmarshal footer: {}", e)))?;

        let table_meta_off = footer.metadata_offset();
        let meta_size = table_meta_file.size();
        let total_file_size = table_meta_off + meta_size;

        let mut inner = IaFileInner {
            id,
            size: total_file_size,
            ftype: FileType::FtsDedicatedFile,
            table_meta_off,
            segment_offsets: vec![],
            table_meta_file,
            mgr,
        };
        inner.segment_offsets =
            DedicatedFile::generate_ia_segment_boundaries(&inner, inner.mgr.segment_size() as u64)
                .map_err(|e| {
                    Error::IaMgr(format!(
                        "{id} failed to generate ia segment boundaries: {e}"
                    ))
                })?;

        let f = Self::from_inner(Arc::new(inner), from_ia_region, keyspace_id);

        debug!("{} ia open for fts dedicated: {:?}", id, f);
        Ok(f)
    }

    fn open_for_blob(
        id: u64,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        from_ia_region: bool,
        keyspace_id: u32,
    ) -> Result<Self> {
        let footer_data = table_meta_file.read_footer(BlobTable::footer_size())?;
        let mut footer = blobtable::builder::BlobFooter::default();
        footer.unmarshal(&footer_data);
        if !footer.is_match() {
            return Err(Error::IaMgr(format!(
                "{id} open for blob: footer not match"
            )));
        }

        let meta_size = table_meta_file.size();
        let table_meta_off = footer.index_offset as u64;
        footer.validate(table_meta_off + meta_size)?;
        let segment_size = mgr.segment_size() as u64;
        let segment_offsets = blob_segment_offsets(
            table_meta_file.as_ref(),
            table_meta_off,
            &footer,
            segment_size,
        )?
        .offsets;
        let f = Self {
            inner: Arc::new(IaFileInner {
                id,
                size: table_meta_off + meta_size,
                ftype: FileType::Blob,
                table_meta_off,
                segment_offsets,
                table_meta_file,
                mgr,
            }),
            from_ia_region,
            keyspace_id,
        };

        Ok(f)
    }

    fn data_segment(&self, start_off: u64, length: usize) -> Result<FileSegmentIdent> {
        let end_off = start_off
            .checked_add(length as u64)
            .ok_or(Error::InvalidFileSize)?;

        if end_off > self.table_meta_off {
            return Err(Error::InvalidFileSize);
        }

        self.align_to_segment(start_off, end_off)
    }

    async fn read_segment(&self, ident: FileSegmentIdent, read_at: &mut ReadAt<'_>) -> Result<()> {
        self.mgr
            .read_segment(
                ident,
                self.ftype,
                self.keyspace_id,
                None,
                None,
                read_at,
                None,
                self.from_ia_region,
            )
            .await
    }

    async fn get_segment_handle(&self, ident: FileSegmentIdent) -> Result<SegmentHandle> {
        self.mgr
            .get_segment_handle(
                ident,
                self.ftype,
                self.keyspace_id,
                None,
                self.from_ia_region,
                true,
            )
            .await
    }

    fn align_to_segment(&self, start_off: u64, end_off: u64) -> Result<FileSegmentIdent> {
        align_to_segment(self.id, &self.segment_offsets, start_off, end_off)
    }

    /// Used for remote-cop scene.
    ///
    /// When `dfs` is provided, the caller must poll this future on a runtime
    /// supported by that DFS implementation.
    pub async fn prepare_table_meta(
        file_id: u64,
        ftype: FileType,
        table_meta_off: u64,
        data_dir: &Path,
        opts: &dfs::Options,
        ia_mgr: &IaManager,
        dfs: Option<&dyn Dfs>,
    ) -> Result<Bytes> {
        let local_path = table_meta_file_local_path(file_id, ftype, data_dir);
        let local_path_cloned = local_path.clone();
        let runtime = ia_mgr.get_dfs().get_runtime();
        let read_result = runtime.spawn_blocking(move || fs::read(local_path_cloned));
        let ia_dfs = ia_mgr.get_dfs();
        let dfs = dfs.unwrap_or(ia_dfs);
        let table_meta_data = match read_result
            .await
            .map_err(|err| Error::Io(format!("{file_id} read table meta task: {err}")))?
        {
            Ok(bytes) => {
                let should_set_mtime = ia_mgr.access_table_meta(file_id);
                if should_set_mtime {
                    if let Err(err) =
                        filetime::set_file_mtime(&local_path, filetime::FileTime::now())
                    {
                        warn!("{} prepare meta: set file mtime failed", file_id; "err" => ?err);
                    }
                }
                Bytes::from(bytes)
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                let opts = opts.with_type(ftype).with_start_off(table_meta_off);
                let bytes = dfs.read_file(file_id, opts).await.map_err(|err| {
                    Error::IaMgr(format!("{} prepare meta: failed: {:?}", file_id, err))
                })?;
                let bytes_cloned = bytes.clone();
                let save_res = runtime.spawn_blocking(move || {
                    Self::save_table_meta(file_id, &local_path, &bytes_cloned)
                });
                if let Err(err) = save_res
                    .await
                    .map_err(|err| Error::Io(format!("{file_id} save table meta task: {err}")))?
                {
                    warn!("{} prepare meta: write failed", file_id; "err" => ?err);
                }
                ia_mgr.access_table_meta(file_id);
                bytes
            }
            Err(err) => {
                return Err(Error::IaMgr(format!(
                    "{} prepare meta: read failed: {:?}",
                    file_id, err
                )));
            }
        };
        Ok(table_meta_data)
    }

    fn save_table_meta(file_id: u64, local_path: &Path, data: &[u8]) -> Result<()> {
        lazy_static::lazy_static! {
            static ref TMP_ID: AtomicU64 = AtomicU64::new(0);
        }
        let tmp_path = local_path.with_extension(format!(
            "{}.{}.tmp",
            TABLE_META_LOCAL_FILE_SUFFIX,
            TMP_ID.fetch_add(1, Relaxed)
        ));
        let mut f = fs::File::create(&tmp_path).table_ctx(file_id, "create_tmp")?;
        f.write_all(data).table_ctx(file_id, "write_tmp")?;
        f.sync_data().table_ctx(file_id, "sync_tmp")?;
        fs::rename(&tmp_path, local_path).table_ctx(file_id, "rename")?;
        if let Some(local_dir) = local_path.parent() {
            record_local_dir_sync_success(local_dir);
        }
        Ok(())
    }

    pub(crate) fn table_meta_file(&self) -> &Arc<dyn File> {
        &self.table_meta_file
    }

    /// Mmaps part of a remote file.
    ///
    /// WARNING: The returned byte slice does not have any alignment guarantees
    /// because we will actually read by segments. However If your requested
    /// offset is properly aligned within a segment, then the returned slice
    /// will be properly aligned.
    ///
    /// WARNING: As a IaFile, the returned bytes may either be in-memory or
    /// on-disk. The returned bytes is always accessible. However it is not
    /// wise to keep the returned bytes for a long time, because data may
    /// be moved from memory into disk. If you keep the returned bytes,
    /// then the memory is always pinned in memory, which may cause
    /// OOM. Also, the data may be evicted on disk, but the disk space
    /// will not be released while bytes are still kept.
    /// For this reason, a `IaMmapSource` is additionally returned, so that
    /// you can check whether the returned bytes shall be dropped to free
    /// the underlying resource.
    pub async fn mmap_range(&self, offset: u64, length: usize) -> Result<(Bytes, IaMmapSource)> {
        let end = offset
            .checked_add(length as u64)
            .ok_or(Error::InvalidFileSize)?;
        let ident = self.align_to_segment(offset, end)?;
        let segment_handle = self.get_segment_handle(ident).await?;

        // The file here may be in-memory or on-disk. It will be never remote.
        let segment_file = segment_handle.into_inner();
        let mmap = segment_file.mmap2()?;

        // This is unexpected, possibly caused by wrong segment offsets.
        if mmap.len() as u64 != ident.size() {
            return Err(Error::IaMgr(format!(
                "{} mmap segment: out of range: offset {}, length {}, ident {}",
                self.id, offset, length, ident
            )));
        }

        let offset_in_segment = (offset - ident.start_off) as usize;
        let sliced = mmap.slice(offset_in_segment..(offset_in_segment + length));
        let source = IaMmapSource {
            ident,
            mgr: self.mgr.clone(),
            is_source_in_memory: segment_file.path().is_none(),
        };
        Ok((sliced, source))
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

    fn is_sync(&self) -> bool {
        false
    }

    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        let cop_worker_keyspace = COP_WORKER_KEYSPACE.get();
        if let Some(keyspace_id) = cop_worker_keyspace {
            // Count before blocking so a stuck fallback remains observable.
            // Keep keyspace in the log instead of an unbounded metric label.
            ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.inc();
            let bt = backtrace::Backtrace::new();
            warn!("sync IA read on cop-worker";
                "keyspace_id" => keyspace_id, "file_id" => self.id,
                "offset" => off, "length" => length, "bt" => ?bt);
        }
        fail::fail_point!("ia_file_sync_read");
        let (_guard, timeout) = self.mgr.acquire_sync_read()?;
        let handle = tokio::runtime::Handle::try_current().ok();
        if handle.as_ref().is_some_and(|handle| {
            handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread
        }) {
            return Err(Error::IaMgr(format!(
                "{} synchronous IA read on a current-thread runtime",
                self.id
            )));
        }
        let this = self.clone();
        let res = super::memory::without_memory_limit_abort(|| {
            tokio::task::block_in_place(move || {
                let task = async move {
                    let res = tokio::time::timeout(timeout, this.read_async(off, length)).await;
                    drop(_guard);
                    res
                };
                if let Some(handle) = handle {
                    handle.block_on(task)
                } else {
                    self.mgr.runtime_handle().block_on(task)
                }
            })
        })
        .map_err(|_| {
            Error::DeadlineExceeded(format!("{} sync read at {off}, length {length}", self.id))
        })?;

        ENGINE_IA_SYNC_READ_COUNTER.inc();
        if cop_worker_keyspace.is_none() {
            let bt = backtrace::Backtrace::new();
            warn!("sync read IA file"; "id" => self.id(), "off" => off, "len" => length, "bt" => ?bt);
        }
        res
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        if off >= self.table_meta_off {
            return self.read_table_meta(off, length);
        }

        let segment = self.data_segment(off, length)?;
        let mut buf = BytesMut::zeroed(length);
        self.read_segment(segment, &mut ReadAt::new(&mut buf, off, false))
            .await?;
        Ok(buf.freeze())
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read(offset, buf.len())?;
        buf.copy_from_slice(&data);
        Ok(())
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let buf_len = buf.len();
        if offset >= self.table_meta_off {
            buf.copy_from_slice(&self.read_table_meta(offset, buf_len)?);
            return Ok(());
        }

        let segment = self.data_segment(offset, buf_len)?;
        self.read_segment(segment, &mut ReadAt::new(buf, offset, false))
            .await
    }

    fn try_read_cached(&self, buf: &mut [u8], offset: u64) -> Result<bool> {
        if offset >= self.table_meta_off {
            buf.copy_from_slice(&self.read_table_meta(offset, buf.len())?);
            return Ok(true);
        }
        let ident = self.data_segment(offset, buf.len())?;
        self.mgr.try_read_cached(
            ident,
            self.keyspace_id,
            &mut ReadAt::new(buf, offset, false),
        )
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        self.inner.read_table_meta(off, length)
    }

    fn mmap(&self) -> Result<MmapData> {
        Err(Error::IaMgr(format!(
            "{} synchronous IA mmap is unsupported",
            self.id
        )))
    }

    async fn mmap_async(&self) -> Result<MmapData> {
        let file_size = self.size();
        if file_size == 0 {
            return Err(Error::Other("file size is 0".to_string()));
        }

        if self.table_meta_off == 0 {
            return Err(Error::InvalidFileSize);
        }
        let ident = FileSegmentIdent {
            file_id: self.id(),
            start_off: 0,
            end_off: self.table_meta_off,
        };

        let segment_handle = self.get_segment_handle(ident).await?;

        let file = segment_handle.into_inner();
        Ok(file.mmap()?.to_aligned())
    }

    fn mmap2(&self) -> Result<Bytes> {
        Err(Error::IaMgr(format!(
            "{} synchronous IA mmap2 is unsupported",
            self.id
        )))
    }

    async fn mmap_range(&self, offset: u64, length: usize) -> Result<(Bytes, FileMmapGuard)> {
        let (data, guard) = IaFile::mmap_range(self, offset, length).await?;
        Ok((data, FileMmapGuard::Ia(guard)))
    }

    fn get_remote_segments(
        &self,
        ranges: &[(u64 /* start_off */, u64 /* end_off */)],
    ) -> Result<(Vec<FileSegmentIdent>, usize /* total_segments */)> {
        if ranges.is_empty() {
            return Ok((vec![], 0));
        }
        let mut total_segments = 0;
        let mut segments = vec![];
        let mut ident_set = HashSet::new();
        for &(start_off, end_off) in ranges {
            let mut off = start_off;
            while off < end_off {
                let ident = self.align_to_segment(off, off + 1)?;
                off = ident.end_off;
                if ident_set.contains(&ident.start_off) {
                    continue;
                }
                ident_set.insert(ident.start_off);
                if !self.mgr.is_segment_cached(ident) {
                    segments.push(ident);
                }
                total_segments += 1;
            }
        }
        Ok((segments, total_segments))
    }

    fn get_segment_ident(&self, offset: u64) -> Result<FileSegmentIdent> {
        let end = offset.checked_add(1).ok_or(Error::InvalidFileSize)?;
        align_to_segment(self.id, &self.segment_offsets, offset, end)
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Ia
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn mem_size(&self) -> u64 {
        self.inner.mem_size() + 1
    }
}

/// Used to indicate whether the underlying entity of mmapped bytes from IaFile
/// are not valid any more. When the underlying entity is not valid, the mmapped
/// bytes is still accessible, but is encouraged to be dropped in order to free
/// memory or free file handle.
#[derive(Clone)]
pub struct IaMmapSource {
    ident: FileSegmentIdent,
    mgr: IaManager,
    is_source_in_memory: bool,
}

impl IaMmapSource {
    pub fn is_valid(&self) -> bool {
        match self.mgr.segment_cached_position(self.ident) {
            FileSegmentPosition::InMem => self.is_source_in_memory,
            FileSegmentPosition::InStore => !self.is_source_in_memory,
            FileSegmentPosition::NotExist => false,
        }
    }
}

/// Returns an SST's segment boundaries and largest current-version block, read
/// from the index in its meta tail. `meta_file` starts at `table_meta_off` in
/// the actual file; the caller must verify that `table_meta_off` matches
/// `footer.meta_offset()` before calling. The current-version section ends at
/// `footer.data_len()`; old-version blocks follow.
pub fn sst_segment_offsets(
    meta_file: &dyn File,
    table_meta_off: u64,
    footer: &sstable::Footer,
    segment_size: u64,
) -> Result<SegmentOffsets> {
    let read_meta = |off: u64, len: usize| {
        meta_file.read(
            off.checked_sub(table_meta_off)
                .ok_or(Error::InvalidFileSize)?,
            len,
        )
    };
    let mut builder = SegmentOffsetsBuilder::new(segment_size);

    let idx_data = read_meta(footer.index_offset as u64, footer.index_len())?;
    sstable::validate_checksum_with_fix(&idx_data, footer, meta_file, &EncryptionState::Disabled)?;
    builder.push_from_sstable_idx(&sstable::Index::new(idx_data)?);
    builder.finish_data_section(footer.data_len() as u64)?;
    // Old blocks are bounded by `old_kv_size`; a hot row's old block must not be
    // scaled again as if it held current-version entries.
    let max_main_block_size = builder.max_block_size;

    if footer.old_data_len() > 0 {
        if footer.old_index_len() == 0 {
            return Err(Error::InvalidFileSize);
        }
        let old_idx_data = read_meta(footer.old_index_offset as u64, footer.old_index_len())?;
        sstable::validate_checksum_with_fix(
            &old_idx_data,
            footer,
            meta_file,
            &EncryptionState::Disabled,
        )?;
        builder.push_from_sstable_idx(&sstable::Index::new(old_idx_data)?);
        builder.finish_data_section((footer.data_len() + footer.old_data_len()) as u64)?;
    }
    let mut segments = builder.finish();
    segments.max_block_size = max_main_block_size;
    Ok(segments)
}

/// Reads a blob table's index out of its meta tail and returns the file's
/// segment boundaries and largest block, which for a blob table is its largest
/// entry. `meta_file` is the meta tail downloaded at open; the caller must
/// verify that `table_meta_off` matches `footer.index_offset` before calling.
pub fn blob_segment_offsets(
    meta_file: &dyn File,
    table_meta_off: u64,
    footer: &blobtable::builder::BlobFooter,
    segment_size: u64,
) -> Result<SegmentOffsets> {
    // A blob table's meta tail starts at its index, so the index is at offset 0.
    let index_data = meta_file.read(0, footer.index_len())?;
    let index = BlobTable::parse_index(footer, index_data)?;
    let mut builder = SegmentOffsetsBuilder::new(segment_size);
    for pos in 0..index.num_blocks() {
        builder.push_block_off(index.get_block_addr_for_blob(pos) as u64);
    }
    builder.finish_data_section(table_meta_off)?;
    Ok(builder.finish())
}

/// What `SegmentOffsetsBuilder` produces for one file.
pub struct SegmentOffsets {
    /// The segment boundaries a read aligns to.
    pub offsets: Vec<u64>,
    /// The largest block in the current-version section of an SST or in a blob
    /// table. `offsets` cannot give it, so the builder tracks it as the blocks
    /// go in. Zero when no block was pushed, and meaningless for columnar.
    pub max_block_size: u64,
}

struct SegmentOffsetsBuilder {
    segment_size: u64,
    offsets: Vec<u64>,
    last_off: u64,
    /// Start of the block not yet closed, taken by the offset that ends it.
    open_block_off: Option<u64>,
    max_block_size: u64,
}

impl SegmentOffsetsBuilder {
    fn new(segment_size: u64) -> Self {
        debug_assert!(segment_size > 0);
        Self {
            segment_size,
            offsets: vec![0],
            last_off: 0,
            open_block_off: None,
            max_block_size: 0,
        }
    }

    fn push_block_off(&mut self, off: u64) {
        self.close_block(off);
        if off >= self.last_off + self.segment_size {
            self.push_boundary(off);
        }
        self.open_block_off = Some(off);
    }

    fn finish_data_section(&mut self, end_off: u64) -> Result<()> {
        if end_off < self.last_off || self.open_block_off.is_some_and(|start| start >= end_off) {
            return Err(Error::InvalidFileSize);
        }
        if end_off > self.last_off {
            self.push_boundary(end_off);
        }
        Ok(())
    }

    fn push_boundary(&mut self, off: u64) {
        debug_assert!(off > self.last_off);
        // The end of a data section closes its last block.
        // Coming from `push_block_off` this is a no-op: that block is closed
        // already, by the offset that is becoming this boundary.
        self.close_block(off);
        self.offsets.push(off);
        self.last_off = off;
    }

    fn close_block(&mut self, end_off: u64) {
        if let Some(start_off) = self.open_block_off.take() {
            self.max_block_size = self.max_block_size.max(end_off.saturating_sub(start_off));
        }
    }

    fn push_from_sstable_idx(&mut self, idx: &sstable::Index) {
        for pos in 0..idx.num_blocks() {
            let addr = idx.get_block_addr(pos);
            self.push_block_off(addr.curr_off as u64);
        }
    }

    fn push_from_columnar_table_meta(&mut self, meta: &TableMeta) {
        // Since the workload likely to read the whole column, we split the segment by
        // the column boundary.
        // handle column
        let (pack_start, _) = meta.handle_column.pack_offsets.get(0);
        self.push_block_off(pack_start as u64);
        // version column
        let (pack_start, _) = meta.version_column.pack_offsets.get(0);
        self.push_block_off(pack_start as u64);
        // columns
        let mut unordered_offsets = vec![];
        for col in meta.columns.values() {
            let (pack_start, _) = col.pack_offsets.get(0);
            unordered_offsets.push(pack_start as u64);
        }
        unordered_offsets.sort();
        for off in unordered_offsets {
            self.push_block_off(off);
        }
    }

    fn finish(self) -> SegmentOffsets {
        SegmentOffsets {
            offsets: self.offsets,
            max_block_size: self.max_block_size,
        }
    }
}

fn align_to_segment(
    file_id: u64,
    segment_offsets: &[u64],
    start_off: u64,
    end_off: u64,
) -> Result<FileSegmentIdent> {
    let segment_len = segment_offsets.len();
    if segment_len < 2
        || end_off <= start_off
        || start_off < segment_offsets[0]
        || segment_offsets[segment_len - 1] < end_off
    {
        return Err(Error::IaMgr(format!(
            "{} read out of range: start {}, end {}",
            file_id, start_off, end_off
        )));
    }

    let pos = search(segment_len, |i| start_off < segment_offsets[i]) - 1;
    if segment_offsets[pos + 1] < end_off {
        return Err(Error::IaMgr(format!(
            "{} read more than one segment: start {}, end {}",
            file_id, start_off, end_off
        )));
    }

    Ok(FileSegmentIdent {
        file_id,
        start_off: segment_offsets[pos],
        end_off: segment_offsets[pos + 1],
    })
}

pub fn table_meta_file_local_path(file_id: u64, file_type: FileType, data_dir: &Path) -> PathBuf {
    match file_type {
        FileType::Sst => data_dir.join(format!(
            "{}.{}",
            new_sst_filename(file_id).display(),
            TABLE_META_LOCAL_FILE_SUFFIX
        )),
        FileType::Columnar => data_dir.join(format!(
            "{}.{}",
            new_columnar_filename(file_id).display(),
            TABLE_META_LOCAL_FILE_SUFFIX
        )),
        FileType::VectorIndex => data_dir.join(format!(
            "{}.{}",
            new_vector_index_filename(file_id).display(),
            TABLE_META_LOCAL_FILE_SUFFIX
        )),
        FileType::FtsPackedFile => data_dir.join(format!(
            "{}.{}",
            new_fts_packed_filename(file_id).display(),
            TABLE_META_LOCAL_FILE_SUFFIX
        )),
        FileType::FtsDedicatedFile => data_dir.join(format!(
            "{}.{}",
            new_fts_dedicated_filename(file_id).display(),
            TABLE_META_LOCAL_FILE_SUFFIX
        )),
        FileType::Blob => data_dir.join(format!(
            "{}.{}",
            new_blob_filename(file_id).display(),
            TABLE_META_LOCAL_FILE_SUFFIX
        )),
        _ => unimplemented!("file type not supported: {:?}", file_type),
    }
}

// Format: {:016x}.{:file_type}.meta
pub fn parse_table_meta_filename(filename: &str) -> Option<(u64 /* file_id */, FileType)> {
    let parts: Vec<&str> = filename.split('.').collect();
    if parts.len() != 3 || parts[2] != TABLE_META_LOCAL_FILE_SUFFIX {
        return None;
    }
    let file_id = u64::from_str_radix(parts[0], 16).ok()?;
    let file_type = FileType::try_from(parts[1]).ok()?;
    Some((file_id, file_type))
}

#[cfg(any(test, feature = "testexport"))]
impl IaFile {
    pub fn open_in_path(id: u64, fm: &FileMeta, data_dir: &Path, mgr: IaManager) -> Result<Self> {
        use crate::table::file::LocalFile;

        // mtime is set during prepare.
        let table_meta_file =
            LocalFile::open(id, table_meta_file_local_path(id, fm.file_type, data_dir)).map_err(
                |err| Error::IaMgr(format!("{} open: open meta file failed: {:?}", id, err)),
            )?;
        Self::open(id, fm, Arc::new(table_meta_file), mgr, true, 0)
    }

    pub async fn multi_read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        let mut segments = vec![];
        let end_off = off
            .checked_add(length as u64)
            .ok_or(Error::InvalidFileSize)?;
        let mut seg_off = off;
        while seg_off < end_off {
            let ident = self.align_to_segment(seg_off, seg_off + 1)?;
            seg_off = ident.end_off;
            segments.push(ident);
        }

        Ok(if segments.len() == 1 {
            self.read_async(off, length).await?
        } else {
            let mut bytes = BytesMut::with_capacity(length);
            let segments_len = segments.len();
            let mut handles = Vec::with_capacity(segments_len);
            for (idx, ident) in segments.into_iter().enumerate() {
                let seg_start_off = if idx == 0 { off } else { ident.start_off };
                let seg_end_off = if idx == segments_len - 1 {
                    end_off
                } else {
                    ident.end_off
                };
                let seg_len = seg_end_off - seg_start_off;
                let ia_file = self.clone();
                let task = async move { ia_file.read_async(seg_start_off, seg_len as usize).await };
                handles.push(tokio::spawn(task));
            }

            let res = futures::future::try_join_all(handles)
                .await
                .map_err(|e| Error::IaMgr(e.to_string()))?;
            for r in res {
                let r = r?;
                bytes.extend_from_slice(&r);
            }
            bytes.freeze()
        })
    }

    pub async fn multi_read_at_async(&self, mut buf: &mut [u8], off: u64) -> Result<()> {
        use bytes::BufMut as _;

        let mut segments = vec![];
        let end_off = off
            .checked_add(buf.len() as u64)
            .ok_or(Error::InvalidFileSize)?;
        let mut seg_off = off;
        while seg_off < end_off {
            let ident = self.align_to_segment(seg_off, seg_off + 1)?;
            seg_off = ident.end_off;
            segments.push(ident);
        }

        if segments.len() == 1 {
            self.read_at_async(buf, off).await?;
        } else {
            let segments_len = segments.len();
            let mut handles = Vec::with_capacity(segments_len);
            for (idx, ident) in segments.into_iter().enumerate() {
                let seg_start_off = if idx == 0 { off } else { ident.start_off };
                let seg_end_off = if idx == segments_len - 1 {
                    end_off
                } else {
                    ident.end_off
                };
                let seg_len = seg_end_off - seg_start_off;
                let mut seg_buf = vec![0; seg_len as usize];
                let ia_file = self.clone();
                let task = async move {
                    ia_file
                        .read_at_async(seg_buf.as_mut_slice(), seg_start_off)
                        .await
                        .map(|()| seg_buf)
                };
                handles.push(tokio::spawn(task));
            }

            let res = futures::future::try_join_all(handles)
                .await
                .map_err(|e| Error::IaMgr(e.to_string()))?;
            for r in res {
                let r = r?;
                buf.put_slice(&r);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::{
        InnerKey, NO_COMPRESSION, Value,
        blobtable::{
            blobtable::BlobTable,
            builder::{BlobFooter, BlobTableBuilder},
        },
        sstable::{SsTable, test_util::new_table_builder_for_test},
    };

    #[test]
    fn test_columnar_segments_end_at_each_tables_pack_boundary() {
        use crate::table::columnar::{
            ColumnarFile, ColumnarMetaCache,
            tests::{build_mixed_table, new_schema},
        };
        let (engine, _) = crate::test_engine::new_test_engine();
        let mgr = engine.new_ia_manager(
            crate::ia::util::IaManagerOptionsBuilder::default()
                .build()
                .unwrap(),
        );
        let schemas = [new_schema(1, false), new_schema(2, true)];
        let (file, _) = build_mixed_table(10, &schemas, 0, 32, 3);
        let columnar =
            ColumnarFile::open(file.clone(), None, ColumnarMetaCache::default()).unwrap();
        let data_end = u64::from(columnar.get_meta_offset());
        let (second_start, _) = columnar
            .try_get_table(2)
            .unwrap()
            .handle_column
            .pack_offsets
            .get(0);
        let meta = file
            .read(data_end, (file.size() - data_end) as usize)
            .unwrap();
        let ia = IaFile::open_for_columnar(10, Arc::new(InMemFile::new(10, meta)), mgr, true, 0)
            .unwrap();
        assert!(ia.segment_offsets.contains(&u64::from(second_start)));
        assert_eq!(ia.segment_offsets.last(), Some(&data_end));
    }

    #[test]
    fn test_sst_segment_offsets_cover_both_sections() {
        let mut builder = new_table_builder_for_test(1);
        for i in 0..500 {
            let key = format!("{:08}", i);
            // Two versions per key: the older one lands in the old section.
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
        let meta_off = res.meta_offset as u64;
        let meta_file = InMemFile::new(1, Bytes::copy_from_slice(&buf[res.meta_offset as usize..]));
        let footer_data = meta_file.read_footer(SsTable::footer_size()).unwrap();
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        assert!(footer.is_match());
        assert!(
            footer.old_data_len() > 0,
            "want an old section in this test"
        );

        let offsets = sst_segment_offsets(&meta_file, meta_off, &footer, 1024)
            .unwrap()
            .offsets;
        assert_eq!(offsets[0], 0);
        assert!(offsets.windows(2).all(|w| w[0] < w[1]));
        let new_section_end = footer.data_len() as u64;
        let old_section_end = (footer.data_len() + footer.old_data_len()) as u64;
        assert!(offsets.contains(&new_section_end));
        assert_eq!(*offsets.last().unwrap(), old_section_end);
        assert!(offsets.len() > 3, "1 KiB segments over both sections");
    }

    #[test]
    fn test_blob_segment_offsets_end_at_the_meta_tail() {
        let mut builder = BlobTableBuilder::new(2, NO_COMPRESSION, 0, 0, 512, None);
        for i in 0..64 {
            let key = format!("{:08}", i);
            let blob = vec![i as u8; 200];
            builder
                .add_blob(InnerKey::from_inner_buf(key.as_bytes()), 0, &blob, None)
                .unwrap();
        }
        let data = builder.finish();
        let footer_data = &data[data.len() - BlobTable::footer_size()..];
        let mut footer = BlobFooter::default();
        footer.unmarshal(footer_data);
        assert!(footer.is_match());

        let meta_off = footer.index_offset as u64;
        let meta_file = InMemFile::new(2, data.slice(meta_off as usize..));
        let offsets = blob_segment_offsets(&meta_file, meta_off, &footer, 1024)
            .unwrap()
            .offsets;
        assert_eq!(offsets[0], 0);
        assert!(offsets.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(*offsets.last().unwrap(), meta_off);
        assert!(offsets.len() > 3, "1 KiB segments over the blob data");
    }

    #[test]
    fn test_segment_offsets_builder_tracks_the_largest_block() {
        // (segment size, [(block offsets of a section, that section's end)], want)
        let cases: [(u64, &[(&[u64], u64)], u64); 4] = [
            // One block: its size is the whole data section, not 0.
            (1024, &[(&[0], 700)], 700),
            // The largest block is the last one, which no block start follows.
            (1024, &[(&[0, 100, 200], 1200)], 1000),
            (1024, &[(&[0, 100, 900, 1000], 1100)], 800),
            // The largest block is in the old section.
            (64, &[(&[0, 100, 200], 300), (&[300, 400], 1000)], 600),
        ];
        for (segment_size, sections, want) in cases {
            let mut builder = SegmentOffsetsBuilder::new(segment_size);
            for (block_offs, section_end) in sections {
                for off in *block_offs {
                    builder.push_block_off(*off);
                }
                builder.finish_data_section(*section_end).unwrap();
            }
            assert_eq!(builder.finish().max_block_size, want, "{:?}", sections);
        }
    }

    /// The figure scales a main-section block by the file's `kv_size` ratio, so
    /// a hot row's old block must stay out of it: `old_kv_size` bounds that
    /// block.
    #[test]
    fn test_sst_segment_offsets_report_the_largest_main_block() {
        const MAIN_VALUE_LEN: usize = 8 * 1024;
        const OLD_VALUE_LEN: usize = 64 * 1024;
        let mut builder = new_table_builder_for_test(1);
        for i in 0..200 {
            let key = format!("{:08}", i);
            // The last key has the largest newest version and a much larger old
            // one, so the main section's last block, closed only by the section
            // end, is the largest main block and the old section's is larger.
            let (main_value_len, old_value_len) = if i == 199 {
                (MAIN_VALUE_LEN, OLD_VALUE_LEN)
            } else {
                (1, 1)
            };
            for (version, value_len) in [(2u64, main_value_len), (1, old_value_len)] {
                let value_buf = Value::encode_buf(0u8, &[0], version, &vec![b'v'; value_len]);
                let value = Value::decode(value_buf.as_slice());
                builder
                    .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
                    .unwrap();
            }
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let meta_off = res.meta_offset as u64;
        let meta_file = InMemFile::new(1, Bytes::copy_from_slice(&buf[res.meta_offset as usize..]));
        let footer_data = meta_file.read_footer(SsTable::footer_size()).unwrap();
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        assert!(footer.is_match());
        assert!(
            footer.old_data_len() > 0,
            "want an old section in this test"
        );

        let segments = sst_segment_offsets(&meta_file, meta_off, &footer, 1024).unwrap();
        assert!(
            segments.max_block_size > MAIN_VALUE_LEN as u64,
            "the main section's last block holds an 8 KiB value, got {}",
            segments.max_block_size
        );
        // A 1-byte segment puts a boundary on every block, so the largest gap up
        // to the main section's end is its largest block.
        let per_block = sst_segment_offsets(&meta_file, meta_off, &footer, 1).unwrap();
        let main_section_end = footer.data_len() as u64;
        let largest_main_gap = per_block
            .offsets
            .windows(2)
            .filter(|w| w[1] <= main_section_end)
            .map(|w| w[1] - w[0])
            .max()
            .unwrap();
        assert_eq!(segments.max_block_size, largest_main_gap);
    }

    #[test]
    fn test_blob_segment_offsets_report_the_largest_block() {
        const BIG_BLOB_LEN: usize = 8 * 1024;
        let mut builder = BlobTableBuilder::new(2, NO_COMPRESSION, 0, 0, 512, None);
        for i in 0..64 {
            let key = format!("{:08}", i);
            // The oversized entry is the last one, so its block is only closed by
            // the meta tail.
            let blob_len = if i == 63 { BIG_BLOB_LEN } else { 200 };
            builder
                .add_blob(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    0,
                    &vec![i as u8; blob_len],
                    None,
                )
                .unwrap();
        }
        let data = builder.finish();
        let footer_data = &data[data.len() - BlobTable::footer_size()..];
        let mut footer = BlobFooter::default();
        footer.unmarshal(footer_data);
        assert!(footer.is_match());

        let meta_off = footer.index_offset as u64;
        let meta_file = InMemFile::new(2, data.slice(meta_off as usize..));
        let segments = blob_segment_offsets(&meta_file, meta_off, &footer, 1024).unwrap();
        assert!(
            (BIG_BLOB_LEN as u64..2 * BIG_BLOB_LEN as u64).contains(&segments.max_block_size),
            "the last entry is the largest block, got {}",
            segments.max_block_size
        );
    }

    fn metadata_test_file() -> (tokio::runtime::Runtime, IaFile) {
        use crate::{
            dfs::InMemFs,
            ia::util::{IaCapacity, IaManagerOptionsBuilder},
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryCap(1024.into()))
            .segment_size(64)
            .build()
            .unwrap();
        let mgr = IaManager::new(
            options,
            Arc::new(InMemFs::new()),
            None,
            runtime.handle().clone().into(),
        )
        .unwrap();
        let file = IaFile {
            inner: Arc::new(IaFileInner {
                id: 1,
                size: 4,
                ftype: FileType::Sst,
                table_meta_off: 0,
                segment_offsets: vec![0, 4],
                table_meta_file: Arc::new(InMemFile::new(1, Bytes::from_static(b"meta"))),
                mgr,
            }),
            from_ia_region: true,
            keyspace_id: 0,
        };
        (runtime, file)
    }

    #[test]
    fn test_ia_reads_reject_overflow_before_allocation_or_io() {
        let (rt, mut file) = metadata_test_file();
        Arc::get_mut(&mut file.inner).unwrap().table_meta_off = 4;
        rt.block_on(async {
            let mut byte = [7];
            assert!(matches!(
                file.multi_read_at_async(&mut byte, u64::MAX).await,
                Err(Error::InvalidFileSize)
            ));
            assert_eq!(byte, [7]);
            assert!(matches!(
                file.read_async(1, usize::MAX).await,
                Err(Error::InvalidFileSize)
            ));
        });
    }

    #[test]
    fn test_sync_read_counter_only_counts_cop_worker_context() {
        let (_rt, file) = metadata_test_file();
        let before = ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get();
        with_cop_worker_read_context(42, || {
            assert_eq!(file.read(0, 4).unwrap().as_ref(), b"meta");
        });
        assert_eq!(ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get(), before + 1);
        // A later background or OFF read on the same thread is not attributed
        // to the fair pool. Returning from the poll must restore its context.
        assert_eq!(file.read(0, 4).unwrap().as_ref(), b"meta");
        assert_eq!(ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get(), before + 1);
    }

    #[test]
    fn test_align_to_segment() {
        align_to_segment(1, &[], 0, 1).unwrap_err();
        align_to_segment(1, &[0], 0, 1).unwrap_err();
        let segment_offsets = vec![0, 100, 200, 300];
        let cases = [
            // start_off, end_off, expected
            (0, 1, Some((0, 100))),
            (0, 100, Some((0, 100))),
            (0, 101, None),
            (99, 100, Some((0, 100))),
            (100, 101, Some((100, 200))),
            (101, 102, Some((100, 200))),
            (200, 300, Some((200, 300))),
            (299, 300, Some((200, 300))),
            (0, 300, None),
            (0, 1000, None),
            (1, 0, None),
        ];
        for (start, end, expected) in cases {
            let expected = expected.map(|(start_off, end_off)| FileSegmentIdent {
                file_id: 1,
                start_off,
                end_off,
            });
            assert_eq!(
                align_to_segment(1, &segment_offsets, start, end).ok(),
                expected,
            );
        }
    }

    #[test]
    fn test_table_meta_filename() {
        let data_dir = PathBuf::from("/data");
        let cases = vec![
            (42, FileType::Sst, "/data/000000000000002a.sst.meta"),
            (43, FileType::Columnar, "/data/000000000000002b.col.meta"),
        ];
        for (file_id, file_type, expected) in cases {
            let path = table_meta_file_local_path(file_id, file_type, &data_dir);
            assert_eq!(path.display().to_string(), expected);

            let filename = path.as_path().file_name().unwrap().to_str().unwrap();
            assert_eq!(
                parse_table_meta_filename(filename).unwrap(),
                (file_id, file_type)
            );
        }

        let invalid_cases = vec![
            "000000000000002a.sst",
            "000000000000002a.sst.meta1",
            "000000000000002a.s.meta",
            "x00000000000002a.sst.meta",
        ];
        for filename in invalid_cases {
            assert!(parse_table_meta_filename(filename).is_none());
        }
    }
}
