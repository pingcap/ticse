// Copyright 2025 PingCAP, Inc.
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

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::{
    convert::{TryFrom, TryInto},
    fmt, fs,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write},
    ops,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use bitflags::bitflags;
use bytes::{Buf, BufMut, Bytes};
use collections::{HashMap, HashSet};
use kvenginepb as pb;
use log_wrappers::Value as LogValue;
use protobuf::Message;
use tikv_util::{
    box_try,
    codec::number::{U8_SIZE, U32_SIZE, U64_SIZE},
    config::ReadableSize,
    mpsc::{Receiver, Sender, paired_callback},
    sys::thread::StdThreadBuildWrapper,
    time::Instant,
};

use crate::{
    IoContext,
    dfs::FileType,
    error::Result as KvResult,
    metrics::{META_PACK_ACTION_COUNTER_VEC, META_PACKER_METAS_COUNT},
    table::{
        Error, Result, sstable,
        sstable::{SsTable, validate_checksum},
    },
};

const FORCE_COMPACT_WRITTEN_BYTES: u64 = 100 * 1024 * 1024; // 100MB
const COMPACT_BUFFER_SIZE: usize = 64 * 1024;

bitflags! {
    #[derive(Default)]
    struct TinyMetaFlags: u8 {
        const SEGMENT_OFFSETS = 1 << 0;
    }
}

#[derive(Clone)]
pub struct TinyMeta {
    pub file_id: u64,
    pub footer_and_properties: Bytes,      // Footer + properties.
    pub segment_offsets: Option<Vec<u32>>, // For IA only.
}

impl fmt::Debug for TinyMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TinyMeta")
            .field("id", &self.file_id)
            .field("footer_and_properties", &self.footer_and_properties.len())
            .field(
                "segment_offsets",
                &self.segment_offsets.as_ref().map(Vec::len),
            )
            .finish()
    }
}

impl TinyMeta {
    pub fn try_convert_to(self, ftype: FileType) -> TypedTinyMeta {
        match ftype {
            FileType::Sst => SstTinyMeta::try_from(self)
                .map(TypedTinyMeta::Sst)
                .unwrap_or_default(),
            _ => TypedTinyMeta::None,
        }
    }

    fn read_footer(&self, footer_length: usize) -> Result<Bytes> {
        let data_len = self.footer_and_properties.len();
        let Some(off) = data_len.checked_sub(footer_length) else {
            error!("TinyMeta: read_footer: invalid file size";
                "file" => self.file_id, "data_len" => data_len, "footer_length" => footer_length);
            return Err(Error::InvalidFileSize);
        };
        Ok(self.footer_and_properties.slice(off..))
    }

    /// Encodes a record with a trailing CRC32C covering all preceding fields.
    pub fn marshal(&self) -> Result<Vec<u8>> {
        let include_segment_offsets = self.segment_offsets.is_some();
        let segment_offsets_len = self.segment_offsets.as_ref().map_or(0, Vec::len);
        let flag = if include_segment_offsets {
            TinyMetaFlags::SEGMENT_OFFSETS
        } else {
            Default::default()
        };

        // file_id + flag + footer_and_properties.len + footer_and_properties +
        // [segment_offsets.len + segment_offsets] + checksum
        let cap = U64_SIZE
            + U8_SIZE
            + U32_SIZE
            + self.footer_and_properties.len()
            + include_segment_offsets as usize * (U32_SIZE + segment_offsets_len * U32_SIZE)
            + U32_SIZE;
        let mut buf = Vec::with_capacity(cap);
        buf.put_u64_le(self.file_id);
        buf.put_u8(flag.bits());
        buf.put_u32_le(box_try!(self.footer_and_properties.len().try_into()));
        buf.put_slice(&self.footer_and_properties);
        if let Some(segment_offsets) = &self.segment_offsets {
            buf.put_u32_le(box_try!(segment_offsets.len().try_into()));
            for offset in segment_offsets {
                buf.put_u32_le(*offset);
            }
        }
        let checksum = crc32c::crc32c(&buf);
        buf.put_u32_le(checksum);
        Ok(buf)
    }

    /// Verifies the complete record before returning any cached metadata.
    pub fn unmarshal(buf: &mut &[u8]) -> Result<Self> {
        let record = *buf;
        let expected_len = U64_SIZE + U8_SIZE + U32_SIZE; // file_id + flag + footer_and_properties.len
        if buf.remaining() < expected_len {
            return Err(Error::CorruptedMetaPack(format!(
                "length mismatch: {} < {}",
                buf.remaining(),
                expected_len
            )));
        }
        let file_id = buf.get_u64_le();
        let flag_bits = buf.get_u8();
        let flag = TinyMetaFlags::from_bits(flag_bits).ok_or_else(|| {
            Error::CorruptedMetaPack(format!("unknown tiny meta flags: {flag_bits:#x}"))
        })?;
        let footer_and_properties_len = buf.get_u32_le() as usize;
        if buf.remaining() < footer_and_properties_len {
            return Err(Error::CorruptedMetaPack(format!(
                "data length mismatch: {} < {}",
                buf.remaining(),
                footer_and_properties_len
            )));
        }
        let (footer_and_properties, rest) = (*buf).split_at(footer_and_properties_len);
        *buf = rest;

        let segment_offsets = if !flag.contains(TinyMetaFlags::SEGMENT_OFFSETS) {
            None
        } else {
            if buf.remaining() < U32_SIZE {
                return Err(Error::CorruptedMetaPack(format!(
                    "segment offsets length mismatch: {} < {}",
                    buf.remaining(),
                    U32_SIZE
                )));
            }
            let segment_offsets_len = buf.get_u32_le() as usize;
            let segment_offsets_bytes =
                segment_offsets_len.checked_mul(U32_SIZE).ok_or_else(|| {
                    Error::CorruptedMetaPack(format!(
                        "segment offsets size overflow: {} * {}",
                        segment_offsets_len, U32_SIZE
                    ))
                })?;
            if buf.remaining() < segment_offsets_bytes {
                return Err(Error::CorruptedMetaPack(format!(
                    "segment offsets data length mismatch: {} < {}",
                    buf.remaining(),
                    segment_offsets_bytes
                )));
            }
            let (offsets, rest) = (*buf).split_at(segment_offsets_bytes);
            *buf = rest;
            Some(offsets)
        };

        let record_len = record.len() - buf.remaining();
        if buf.remaining() < U32_SIZE {
            return Err(Error::CorruptedMetaPack(
                "missing record checksum".to_owned(),
            ));
        }
        if buf.get_u32_le() != crc32c::crc32c(&record[..record_len]) {
            return Err(Error::CorruptedMetaPack(
                "record checksum mismatch".to_owned(),
            ));
        }

        Ok(TinyMeta {
            file_id,
            footer_and_properties: Bytes::copy_from_slice(footer_and_properties),
            segment_offsets: segment_offsets.map(|offsets| {
                offsets
                    .chunks_exact(U32_SIZE)
                    .map(|bytes| u32::from_le_bytes(bytes.try_into().unwrap()))
                    .collect()
            }),
        })
    }
}

#[derive(Default, Clone, Debug)]
pub enum TypedTinyMeta {
    #[default]
    None,
    Sst(SstTinyMeta),
}

impl TypedTinyMeta {
    pub fn meta_size(&self) -> Option<u64> {
        match self {
            TypedTinyMeta::None => None,
            TypedTinyMeta::Sst(sst_meta) => Some(sst_meta.meta_size()),
        }
    }

    pub fn file_size(&self) -> Option<u64> {
        match self {
            TypedTinyMeta::None => None,
            TypedTinyMeta::Sst(sst_meta) => Some(sst_meta.file_size()),
        }
    }

    pub fn into_sst(self) -> Option<SstTinyMeta> {
        match self {
            TypedTinyMeta::None => None,
            TypedTinyMeta::Sst(sst_meta) => Some(sst_meta),
        }
    }

    pub fn as_sst(&self) -> Option<&SstTinyMeta> {
        match self {
            TypedTinyMeta::None => None,
            TypedTinyMeta::Sst(sst_meta) => Some(sst_meta),
        }
    }

    pub fn into_inner(self) -> Option<TinyMeta> {
        match self {
            TypedTinyMeta::None => None,
            TypedTinyMeta::Sst(sst_meta) => Some(sst_meta.inner),
        }
    }
}

#[derive(Clone)]
pub struct SstTinyMeta {
    pub inner: TinyMeta,
    pub footer: sstable::Footer,
}

impl ops::Deref for SstTinyMeta {
    type Target = TinyMeta;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl fmt::Debug for SstTinyMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SstTinyMeta")
            .field("inner", &self.inner)
            .field("footer", &self.footer)
            .finish()
    }
}

impl TryFrom<TinyMeta> for SstTinyMeta {
    type Error = Error;

    fn try_from(tiny_meta: TinyMeta) -> Result<Self> {
        let footer_data = tiny_meta.read_footer(SsTable::footer_size())?;
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        if !footer.is_match() {
            error!("SstTinyMeta: footer not match";
                "file" => tiny_meta.file_id, "footer" => LogValue::value(&footer_data));
            return Err(Error::CorruptedMetaPack(format!(
                "SstTinyMeta: footer not match: {}",
                tiny_meta.file_id
            )));
        }

        Ok(SstTinyMeta {
            inner: tiny_meta,
            footer,
        })
    }
}

impl From<SstTinyMeta> for TinyMeta {
    fn from(sst_tiny_meta: SstTinyMeta) -> TinyMeta {
        sst_tiny_meta.inner
    }
}

impl SstTinyMeta {
    fn convert_segment_offsets(file_id: u64, offsets: &[u64]) -> Option<Vec<u32>> {
        let mut converted = Vec::with_capacity(offsets.len());
        for &offset in offsets {
            match u32::try_from(offset) {
                Ok(value) => converted.push(value),
                Err(_) => {
                    warn!("SstTinyMeta: segment offset overflow";
                        "file" => file_id, "offset" => offset);
                    return None;
                }
            }
        }
        Some(converted)
    }

    pub fn from_sstable(
        sstable: &SsTable,
        footer: sstable::Footer,
        properties_data: &[u8],
    ) -> Self {
        debug_assert_eq!(sstable.footer(), footer);

        let mut buf = Vec::with_capacity(properties_data.len() + SsTable::footer_size());
        buf.put_slice(properties_data);
        footer.marshal(&mut buf);

        let segment_offsets = sstable
            .try_get_ia_file()
            .and_then(|f| Self::convert_segment_offsets(sstable.id(), &f.segment_offsets))
            .or_else(|| {
                sstable.try_get_auto_ia_file().and_then(|f| {
                    Self::convert_segment_offsets(sstable.id(), &f.ia_file.segment_offsets)
                })
            });

        Self {
            inner: TinyMeta {
                file_id: sstable.id(),
                footer_and_properties: buf.into(),
                segment_offsets,
            },
            footer,
        }
    }

    /// Returns the cached footer and properties after validating their offsets
    /// and checksum.
    pub fn get_footer_and_properties(&self) -> Result<(sstable::Footer, Bytes)> {
        let file_size = self.checked_file_size()?;
        self.footer
            .validate_offsets(file_size)
            .map_err(|err| Error::CorruptedMetaPack(err.to_string()))?;
        // Tiny metadata contains only properties followed by the fixed-size footer.
        // validate_offsets above also checks that the footer fits in the payload.
        let props_len = self.footer_and_properties.len() - SsTable::footer_size();
        let props_data = self.footer_and_properties.slice(..props_len);

        box_try!(validate_checksum(self.file_id, &props_data, &self.footer));
        Ok((self.footer, props_data))
    }

    #[inline]
    pub fn file_size(&self) -> u64 {
        self.footer.tiny_meta_offset() as u64 + self.inner.footer_and_properties.len() as u64
    }

    #[inline]
    pub fn meta_size(&self) -> u64 {
        self.file_size() - self.footer.meta_offset() as u64
    }

    fn checked_file_size(&self) -> Result<usize> {
        let size = (self.footer.tiny_meta_offset() as usize)
            .checked_add(self.inner.footer_and_properties.len())
            .ok_or_else(|| Error::CorruptedMetaPack("SST file size overflow".to_owned()))?;
        u32::try_from(size).map_err(|_| {
            Error::CorruptedMetaPack("SST file size exceeds format limit".to_owned())
        })?;
        Ok(size)
    }
}

const META_PACK_V1: u32 = 1;

struct MetaPackHeader {
    // Use protobuf for easy future extension.
    inner: pb::MetaPackHeader,
}

impl Default for MetaPackHeader {
    fn default() -> Self {
        MetaPackHeader {
            inner: pb::MetaPackHeader {
                version: META_PACK_V1,
                ..Default::default()
            },
        }
    }
}

impl MetaPackHeader {
    fn marshal(&self) -> Vec<u8> {
        let header_len = self.inner.compute_size();
        let cap = U32_SIZE + header_len as usize;
        let mut buf = Vec::with_capacity(cap);
        buf.put_u32_le(header_len);
        self.inner.write_to_vec(&mut buf).unwrap();
        debug_assert_eq!(buf.len(), cap);
        buf
    }

    fn unmarshal(buf: &mut &[u8]) -> Result<Self> {
        if buf.remaining() < U32_SIZE {
            return Err(Error::CorruptedMetaPack(format!(
                "header length mismatch: {} < {}",
                buf.remaining(),
                U32_SIZE
            )));
        }

        let header_len = buf.get_u32_le() as usize;
        if buf.remaining() < header_len {
            return Err(Error::CorruptedMetaPack(format!(
                "header data length mismatch: {} < {}",
                buf.remaining(),
                header_len
            )));
        }

        let mut pb_header = pb::MetaPackHeader::new();
        pb_header
            .merge_from_bytes(&buf[..header_len])
            .map_err(|e| Error::CorruptedMetaPack(format!("failed to parse header: {}", e)))?;
        if pb_header.version != META_PACK_V1 {
            return Err(Error::CorruptedMetaPack(format!(
                "unsupported meta pack version: {}",
                pb_header.version
            )));
        }
        buf.advance(header_len);

        Ok(MetaPackHeader { inner: pb_header })
    }
}

#[derive(Clone, Default)]
pub struct MetaPackReader {
    core: Arc<ReaderCore>,
}

impl ops::Deref for MetaPackReader {
    type Target = ReaderCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl MetaPackReader {
    pub fn open(path: &Path, writable: bool) -> KvResult<Self> {
        let (core, _) = ReaderCore::open_core(path, writable)?;
        Ok(MetaPackReader {
            core: Arc::new(core),
        })
    }
}

#[derive(Default)]
pub struct ReaderCore {
    metas: HashMap<u64 /* file_id */, TinyMeta>,
}

impl ReaderCore {
    /// Returns the loaded records and the file size observed before repair.
    fn open_core(path: &Path, writable: bool) -> KvResult<(Self, u64 /* pack_size */)> {
        let start_time = Instant::now_coarse();
        let mut file = open_pack_file(
            path,
            OpenOptions::new()
                .read(true)
                .write(writable)
                .create(writable),
        )?;
        let mut buf = Vec::new();
        // Finish reading before any repair so an I/O error cannot truncate the pack.
        file.read_to_end(&mut buf).ctx("meta_reader.read")?;
        let pack_size = buf.len();
        let mut slice = buf.as_slice();

        if let Err(err) = MetaPackHeader::unmarshal(&mut slice) {
            if pack_size != 0 {
                warn!("TinyMetaReader: unmarshal header error: {:?}", err;
                    "pack_size" => pack_size);
            }
            if writable {
                file.set_len(0).ctx("meta_reader.truncate")?;
                file.seek(SeekFrom::Start(0))
                    .ctx("meta_reader.seek_header")?;
                let header_bytes = MetaPackHeader::default().marshal();
                file.write_all(&header_bytes)
                    .ctx("meta_reader.write_header")?;
            }
            return Ok((ReaderCore::default(), pack_size as u64));
        }

        let mut metas = HashMap::default();
        while slice.has_remaining() {
            let record_start = pack_size - slice.remaining();
            let meta = match TinyMeta::unmarshal(&mut slice) {
                Ok(meta) => meta,
                Err(err) => {
                    // A crash may leave an incomplete record at the end of the pack.
                    warn!(
                        "meta_reader.unmarshal error: {:?}, truncate len: {}",
                        err, record_start
                    );
                    if writable {
                        file.set_len(record_start as u64)
                            .ctx("meta_reader.truncate_incomplete")?;
                    }
                    break;
                }
            };
            metas.insert(meta.file_id, meta);
        }

        info!("TinyMetaReader: load pack";
            "metas" => metas.len(), "pack_size" => pack_size,
            "takes" => ?start_time.saturating_elapsed());

        Ok((ReaderCore { metas }, pack_size as u64))
    }

    pub fn get(&self, file_id: u64) -> Option<TinyMeta> {
        self.metas.get(&file_id).cloned()
    }

    pub fn len(&self) -> usize {
        self.metas.len()
    }

    pub fn is_empty(&self) -> bool {
        self.metas.is_empty()
    }
}

/// Opens a private regular file without following links or blocking on a FIFO.
fn open_pack_file(path: &Path, options: &mut OpenOptions) -> KvResult<File> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => validate_pack_file(path, &metadata)?,
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(crate::error::Error::Io {
                err,
                ctx: format!("meta_pack.symlink_metadata.{}", path.display()),
            });
        }
    }
    #[cfg(unix)]
    options
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .mode(0o600);
    let file = options
        .open(path)
        .ctx(format!("meta_pack.open.{}", path.display()))?;
    // Recheck the opened descriptor in case the path changed after the precheck.
    validate_pack_file(path, &file.metadata().ctx("meta_pack.metadata")?)?;
    Ok(file)
}

fn validate_pack_file(path: &Path, metadata: &fs::Metadata) -> KvResult<()> {
    if !metadata.file_type().is_file() {
        return Err(Error::CorruptedMetaPack(format!(
            "meta pack is not a regular file: {}",
            path.display()
        ))
        .into());
    }
    #[cfg(unix)]
    if metadata.nlink() != 1 {
        return Err(Error::CorruptedMetaPack(format!(
            "meta pack link count is {}: {}",
            metadata.nlink(),
            path.display()
        ))
        .into());
    }
    Ok(())
}

enum MetaPackTask {
    Pack(TinyMeta),
    Stop(Box<dyn FnOnce(Result<()>) + Send>),
}

struct SchedulerState {
    closed: AtomicBool,
    dropped_count: AtomicU64,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct MetaPackConfig {
    /// Whether to enable tables meta pack.
    ///
    /// When enabled, tables' tiny meta (footer + properties + ...) will be
    /// packed into a single file to reduce the IOPS and increase the speed
    /// for kvengine startup.
    pub enabled: bool,

    /// Maximum number of pending tasks in the channel.
    pub max_pending: usize,

    /// Try to compact after append `trigger_compact_threshold` bytes
    /// of meta data.
    pub try_compact_threshold: ReadableSize,

    /// The ratio of `all_files_in_pack / all_files_in_kvengine` when trigger a
    /// compaction.
    pub compact_ratio: f64,
}

impl Default for MetaPackConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_pending: 1_000_000, // 100MB as each meta is about 100 bytes.
            try_compact_threshold: ReadableSize::mb(64),
            compact_ratio: 4.0,
        }
    }
}

#[derive(Default, Clone)]
pub struct CompactKeeper(Arc<CompactKeeperCore>);

#[derive(Default)]
pub struct CompactKeeperCore {
    counter: Arc<()>,
}

pub struct CompactPauseGuard(Arc<()>);

impl CompactPauseGuard {
    pub fn is_paused(&self) -> bool {
        Arc::strong_count(&self.0) > 1
    }
}

impl CompactKeeperCore {
    pub fn pause(&self) -> CompactPauseGuard {
        CompactPauseGuard(self.counter.clone())
    }

    pub fn is_paused(&self) -> bool {
        Arc::strong_count(&self.counter) > 1
    }
}

impl ops::Deref for CompactKeeper {
    type Target = CompactKeeperCore;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

pub struct MetaPacker {
    config: MetaPackConfig,
    path: PathBuf,

    worker_tx: Sender<MetaPackTask>,
    worker_rx: Option<Receiver<MetaPackTask>>,

    reader: Option<MetaPackReader>,
    init_metas_count: usize,

    compact_keeper: CompactKeeper,
    scheduler_state: Arc<SchedulerState>,
    worker_running: bool,
    #[cfg(test)]
    test_hooks: tests::TestHooks,
}

impl MetaPacker {
    /// Flushes records queued before the stop task. Updates racing with
    /// shutdown may be discarded.
    pub fn stop(&mut self) {
        self.scheduler_state.closed.store(true, Ordering::Release);
        if !self.worker_running {
            self.drain_unstarted_tasks();
            return;
        }
        self.worker_running = false;
        let (cb, rx) = paired_callback();
        if let Err(err) = self.worker_tx.send(MetaPackTask::Stop(cb)) {
            warn!("MetaPacker stop send error: {:?}", err);
            return;
        }
        match rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => error!("MetaPacker stop error: {:?}", err),
            Err(err) => warn!("MetaPacker stop callback recv error: {:?}", err),
        }
    }

    fn drain_unstarted_tasks(&self) {
        if let Some(receiver) = self.worker_rx.as_ref() {
            while receiver.try_recv().is_ok() {}
        }
    }

    pub fn compact_keeper(&self) -> CompactKeeper {
        self.compact_keeper.clone()
    }
}

impl Drop for MetaPacker {
    fn drop(&mut self) {
        if self.worker_running {
            return;
        }
        self.scheduler_state.closed.store(true, Ordering::Release);
        self.drain_unstarted_tasks();
    }
}

#[derive(Clone)]
pub struct MetaPackScheduler {
    tx: Sender<MetaPackTask>,
    state: Arc<SchedulerState>,
}

impl MetaPackScheduler {
    /// Attempts to enqueue an update without blocking. An update racing with
    /// shutdown may be discarded even if enqueueing succeeds.
    pub fn try_pack(&self, meta: TinyMeta) -> bool {
        if self.state.closed.load(Ordering::Acquire) {
            return false;
        }
        match self.tx.try_send(MetaPackTask::Pack(meta)) {
            Ok(()) => true,
            Err(err) => {
                if !err.is_disconnected() {
                    META_PACK_ACTION_COUNTER_VEC.pending_count_drop.inc();
                    let dropped = self.state.dropped_count.fetch_add(1, Ordering::Relaxed) + 1;
                    if dropped.is_power_of_two() {
                        warn!("MetaPacker pack request dropped: {:?}", err;
                            "dropped_count" => dropped);
                    }
                }
                false
            }
        }
    }
}

impl MetaPacker {
    pub fn new(path: PathBuf, config: MetaPackConfig) -> KvResult<Self> {
        let reader = MetaPackReader::open(&path, true)?;
        let init_metas_count = reader.len();
        let (tx, rx) = tikv_util::mpsc::bounded(config.max_pending);
        let scheduler_state = Arc::new(SchedulerState {
            closed: AtomicBool::new(false),
            dropped_count: AtomicU64::new(0),
        });
        Ok(MetaPacker {
            config,
            path,
            worker_tx: tx,
            worker_rx: Some(rx),
            reader: Some(reader),
            init_metas_count,
            compact_keeper: CompactKeeper::default(),
            scheduler_state,
            worker_running: false,
            #[cfg(test)]
            test_hooks: tests::TestHooks::default(),
        })
    }

    pub fn take_reader(&mut self) -> Option<MetaPackReader> {
        self.reader.take()
    }

    pub fn get_scheduler(&self) -> MetaPackScheduler {
        MetaPackScheduler {
            tx: self.worker_tx.clone(),
            state: Arc::clone(&self.scheduler_state),
        }
    }

    pub fn start_worker(&mut self, kv: crate::Engine) -> KvResult<()> {
        if self.worker_rx.is_none() {
            // The worker has already started.
            return Ok(());
        }

        let f = open_pack_file(&self.path, OpenOptions::new().append(true))?;
        let writer = BufWriter::new(f);

        let mut worker = MetaPackWorker {
            config: self.config.clone(),
            path: self.path.clone(),
            rx: self.worker_rx.take().unwrap(),
            kv,
            compact_keeper: self.compact_keeper.clone(),
            writer: Some(writer),
            metas_count: self.init_metas_count,
            written_bytes_after_try_compact: 0,
            read_only: false,
            pack_failures: 0,
            compaction_failures: 0,
            #[cfg(test)]
            test_hooks: self.test_hooks.clone(),
        };
        #[cfg(test)]
        if self.test_hooks.spawn_failure {
            return Err(crate::error::Error::Io {
                err: std::io::Error::other("injected spawn failure"),
                ctx: "meta_worker.spawn".to_owned(),
            });
        }
        std::thread::Builder::new()
            .name("meta-packer".to_string())
            .spawn_wrapper(move || worker.run())
            .ctx("meta_worker.spawn")?;
        self.worker_running = true;
        Ok(())
    }
}

struct MetaPackWorker {
    config: MetaPackConfig,
    path: PathBuf,
    rx: Receiver<MetaPackTask>,
    kv: crate::Engine,
    compact_keeper: CompactKeeper,

    writer: Option<BufWriter<File>>,

    metas_count: usize,
    written_bytes_after_try_compact: u64,
    read_only: bool,
    pack_failures: u64,
    compaction_failures: u64,
    #[cfg(test)]
    test_hooks: tests::TestHooks,
}

impl Drop for MetaPackWorker {
    fn drop(&mut self) {
        while self.rx.try_recv().is_ok() {}
    }
}

impl MetaPackWorker {
    fn run(&mut self) {
        self.refresh_metrics();

        while let Ok(task) = self.rx.recv() {
            match task {
                MetaPackTask::Pack(_) if self.read_only => {}
                MetaPackTask::Pack(meta) => match self.handle_pack(meta) {
                    Ok(()) => self.try_compact(),
                    Err(err) => {
                        self.pack_failures += 1;
                        if self.pack_failures.is_power_of_two() {
                            error!("MetaPacker pack error: {:?}", err;
                                    "failure_count" => self.pack_failures);
                        }
                    }
                },
                MetaPackTask::Stop(cb) => {
                    let res = self.handle_stop();
                    cb(res);
                    return;
                }
            };
        }
    }

    fn handle_pack(&mut self, meta: TinyMeta) -> KvResult<()> {
        let data = box_try!(meta.marshal());
        let data_len = data.len() as u64;
        let Some(writer) = self.writer.as_mut() else {
            return Ok(());
        };
        self.written_bytes_after_try_compact = self
            .written_bytes_after_try_compact
            .saturating_add(data_len);
        let write_result = {
            #[cfg(test)]
            if let Some(prefix_len) = self.test_hooks.append_prefix_failure.take() {
                writer
                    .write_all(&data[..prefix_len.min(data.len())])
                    .and(Err(std::io::Error::other("injected append prefix failure")))
            } else {
                writer.write_all(&data)
            }
            #[cfg(not(test))]
            writer.write_all(&data)
        };
        if let Err(err) = write_result.ctx("handle_pack.write") {
            self.transition_read_only();
            self.refresh_metrics();
            return Err(err);
        }
        self.metas_count += 1;
        self.refresh_metrics();
        META_PACK_ACTION_COUNTER_VEC.pack.inc();
        Ok(())
    }

    fn transition_read_only(&mut self) {
        if !self.read_only {
            self.read_only = true;
            warn!("MetaPacker transitioned to read-only");
        }
    }

    fn handle_stop(&mut self) -> Result<()> {
        if let Some(mut writer) = self.writer.take() {
            box_try!(writer.flush());
            #[cfg(test)]
            if self.test_hooks.stop_failure {
                return Err(Error::Other("injected MetaPacker sync failure".to_owned()));
            }
            box_try!(writer.get_ref().sync_data());

            info!("MetaPacker stopped");
        }
        Ok(())
    }

    fn precheck_compact(&self) -> bool {
        Self::precheck_compact_impl(
            self.written_bytes_after_try_compact,
            &self.config,
            &self.compact_keeper,
        )
    }

    fn precheck_compact_impl(
        written_bytes_after_try_compact: u64,
        config: &MetaPackConfig,
        compact_keeper: &CompactKeeper,
    ) -> bool {
        written_bytes_after_try_compact >= FORCE_COMPACT_WRITTEN_BYTES
            || (written_bytes_after_try_compact >= config.try_compact_threshold.0
                && !compact_keeper.is_paused())
    }

    fn try_compact(&mut self) {
        if !self.precheck_compact() {
            return;
        }
        self.written_bytes_after_try_compact = 0;

        let exist_files = self.collect_exist_files();
        if (self.metas_count as f64) < (exist_files.len() as f64) * self.config.compact_ratio {
            return;
        }

        if let Err(err) = self.compact(exist_files) {
            self.compaction_failures += 1;
            if self.compaction_failures.is_power_of_two() {
                warn!("MetaPacker compact error: {:?}", err;
                    "failure_count" => self.compaction_failures);
            }
        }
    }

    fn compact(&mut self, mut exist_files: HashSet<u64>) -> KvResult<()> {
        #[cfg(test)]
        self.test_hooks
            .compaction_attempts
            .fetch_add(1, Ordering::Relaxed);
        let start_time = Instant::now_coarse();

        if let Some(writer) = self.writer.as_mut() {
            writer.flush().ctx("compact.writer_flush")?;
        } else {
            // Stopped.
            return Ok(());
        }

        let file = open_pack_file(&self.path, OpenOptions::new().read(true))?;
        let origin_pack_size = file.metadata().ctx("compact.metadata")?.len();
        let mut reader = BufReader::with_capacity(COMPACT_BUFFER_SIZE, file);

        let compact_path = self.path.with_extension("compact");
        remove_stale_compact_file(&compact_path)?;
        let mut compact_writer = {
            let f = open_pack_file(
                &compact_path,
                OpenOptions::new().write(true).create_new(true),
            )?;
            BufWriter::with_capacity(COMPACT_BUFFER_SIZE, f)
        };

        let exist_files_count = exist_files.len();
        let (origin_metas_count, new_metas_count) =
            copy_live_metas(&mut reader, &mut compact_writer, &mut exist_files)?;

        #[cfg(test)]
        if self.test_hooks.compaction_failure == Some(tests::CompactionFailure::BeforeFlush) {
            return Err(Error::Other("injected pre-flush compaction failure".to_owned()).into());
        }
        compact_writer.flush().ctx("compact.flush")?;
        let new_pack_size = compact_writer
            .get_ref()
            .metadata()
            .ctx("compact.metadata")?
            .len();
        #[cfg(test)]
        if self.test_hooks.compaction_failure == Some(tests::CompactionFailure::BeforeSync) {
            return Err(Error::Other("injected pre-sync compaction failure".to_owned()).into());
        }
        compact_writer
            .get_ref()
            .sync_data()
            .ctx("compact.sync_data")?;

        #[cfg(test)]
        if self.test_hooks.compaction_failure == Some(tests::CompactionFailure::BeforeRename) {
            return Err(Error::Other("injected pre-rename compaction failure".to_owned()).into());
        }

        fs::rename(&compact_path, &self.path).ctx("compact.rename")?;
        self.writer = Some(compact_writer);
        self.metas_count = new_metas_count;
        self.refresh_metrics();
        #[cfg(test)]
        if self.test_hooks.compaction_failure == Some(tests::CompactionFailure::AfterRename) {
            return Err(Error::Other("injected post-rename compaction failure".to_owned()).into());
        }
        if let Some(parent) = self.path.parent() {
            // The new writer is already installed. A directory sync error only
            // affects crash durability of this rebuildable cache, not append safety.
            file_system::sync_dir(parent).ctx("compact.sync_dir")?;
        }

        META_PACK_ACTION_COUNTER_VEC.compact.inc();

        info!("MetaPacker compacted";
            "exist_files" => exist_files_count,
            "origin_metas" => origin_metas_count,
            "new_metas" => new_metas_count,
            "origin_pack_size" => origin_pack_size,
            "new_pack_size" => new_pack_size,
            "drop_metas" => origin_metas_count - new_metas_count,
            "takes" => ?start_time.saturating_elapsed());
        Ok(())
    }

    fn collect_exist_files(&self) -> HashSet<u64> {
        let mut exist_files = HashSet::default();

        let blacklist = self.kv.get_files_in_blacklist();
        exist_files.extend(blacklist.as_ref());

        let shard_id_vers = self.kv.get_all_shard_id_vers();
        for id_ver in shard_id_vers {
            let Some(shard) = self.kv.get_shard(id_ver.id) else {
                continue;
            };
            let (local_files, ia_files) = shard.get_local_sst_files();
            exist_files.extend(local_files);
            exist_files.extend(ia_files);
            // TODO: Handle other file types.
        }

        exist_files
    }

    fn refresh_metrics(&self) {
        META_PACKER_METAS_COUNT.set(self.metas_count as i64);
    }
}

/// Copies the first record for each live SST without buffering record bodies.
/// SST contents are immutable; IA offsets absent from an older record can be
/// loaded again. Any malformed record or I/O error aborts the new generation.
fn copy_live_metas(
    reader: &mut impl BufRead,
    writer: &mut impl Write,
    live_files: &mut HashSet<u64>,
) -> KvResult<(usize /* read */, usize /* kept */)> {
    let mut len_bytes = [0; U32_SIZE];
    reader
        .read_exact(&mut len_bytes)
        .ctx("compact.read_header_len")?;
    let header_len = u32::from_le_bytes(len_bytes) as usize;
    // The current protobuf header is two bytes. Bound allocation even if its
    // length is corrupted, while leaving room for future header extensions.
    if header_len > COMPACT_BUFFER_SIZE {
        return Err(Error::CorruptedMetaPack("oversized header".to_owned()).into());
    }
    let mut header = len_bytes.to_vec();
    header.resize(U32_SIZE + header_len, 0);
    reader
        .read_exact(&mut header[U32_SIZE..])
        .ctx("compact.read_header")?;
    MetaPackHeader::unmarshal(&mut header.as_slice())?;
    writer
        .write_all(&MetaPackHeader::default().marshal())
        .ctx("compact.write_header")?;

    let mut read = 0;
    let mut kept = 0;
    while !reader.fill_buf().ctx("compact.read")?.is_empty() {
        let mut prefix = [0; U64_SIZE + U8_SIZE + U32_SIZE];
        reader.read_exact(&mut prefix).ctx("compact.read_prefix")?;
        let mut checksum = crc32c::crc32c(&prefix);
        let mut fields = prefix.as_slice();
        let file_id = fields.get_u64_le();
        let flags = TinyMetaFlags::from_bits(fields.get_u8())
            .ok_or_else(|| Error::CorruptedMetaPack("unknown tiny meta flags".to_owned()))?;
        let payload_len = u64::from(fields.get_u32_le());
        let keep = live_files.remove(&file_id);
        let mut sink = io::sink();
        let output: &mut dyn Write = if keep { writer } else { &mut sink };
        output.write_all(&prefix).ctx("compact.write_prefix")?;
        copy_meta_bytes(reader, output, payload_len, &mut checksum)?;
        if flags.contains(TinyMetaFlags::SEGMENT_OFFSETS) {
            reader
                .read_exact(&mut len_bytes)
                .ctx("compact.read_offsets_len")?;
            checksum = crc32c::crc32c_append(checksum, &len_bytes);
            output
                .write_all(&len_bytes)
                .ctx("compact.write_offsets_len")?;
            let offsets_bytes = u64::from(u32::from_le_bytes(len_bytes)) * U32_SIZE as u64;
            copy_meta_bytes(reader, output, offsets_bytes, &mut checksum)?;
        }
        reader
            .read_exact(&mut len_bytes)
            .ctx("compact.read_checksum")?;
        if u32::from_le_bytes(len_bytes) != checksum {
            return Err(Error::CorruptedMetaPack("record checksum mismatch".to_owned()).into());
        }
        output.write_all(&len_bytes).ctx("compact.write_checksum")?;
        read += 1;
        kept += usize::from(keep);
    }
    Ok((read, kept))
}

/// Copies and checksums a declared field using only the reader's buffer.
fn copy_meta_bytes(
    reader: &mut impl BufRead,
    writer: &mut dyn Write,
    mut len: u64,
    checksum: &mut u32,
) -> KvResult<()> {
    while len > 0 {
        let bytes = reader.fill_buf().ctx("compact.read_field")?;
        if bytes.is_empty() {
            return Err(Error::CorruptedMetaPack("truncated record".to_owned()).into());
        }
        let count = len.min(bytes.len() as u64) as usize;
        *checksum = crc32c::crc32c_append(*checksum, &bytes[..count]);
        writer
            .write_all(&bytes[..count])
            .ctx("compact.write_field")?;
        reader.consume(count);
        len -= count as u64;
    }
    Ok(())
}

fn remove_stale_compact_file(path: &Path) -> KvResult<()> {
    match open_pack_file(path, OpenOptions::new().read(true)) {
        Ok(file) => {
            drop(file);
            fs::remove_file(path).ctx("compact.remove_stale")?;
        }
        Err(crate::error::Error::Io { err, .. }) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    Ok(())
}

#[cfg(test)]
#[path = "sstable/tests/tiny_meta_block_format.rs"]
mod block_format_tests;

#[cfg(test)]
mod tests {
    use std::{
        iter::FromIterator,
        ops::Deref,
        sync::{Arc, Barrier, atomic::AtomicUsize},
    };

    use bytes::Bytes;
    use rand::prelude::*;
    use schema::schema::{StorageClass, StorageClassSpec};
    use tempfile::TempDir;

    use super::*;
    use crate::{
        LevelHandler, STORAGE_CLASS_KEY, ShardCf, ShardCfBuilder, ShardDataBuilder,
        ia::{ia_file::IaFile, manager::IaManager, util::IaManagerOptionsBuilder},
        table::{
            ChecksumType, InnerKey, NO_COMPRESSION, Value,
            file::InMemFile,
            sstable::{
                BlockCache, NewSsTableCtx, SsTable,
                builder::{FOOTER_SIZE, Footer, MAGIC_NUMBER, TABLE_FORMAT_V1},
            },
        },
    };

    /// Faults are configured before spawning; only the attempt counter is
    /// shared.
    #[derive(Clone, Default)]
    pub struct TestHooks {
        pub spawn_failure: bool,
        pub compaction_failure: Option<CompactionFailure>,
        pub append_prefix_failure: Option<usize>,
        pub stop_failure: bool,
        pub compaction_attempts: Arc<AtomicUsize>,
    }

    /// Compaction boundaries at which a test can inject an error.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub enum CompactionFailure {
        BeforeFlush,
        BeforeSync,
        BeforeRename,
        AfterRename,
    }

    #[test]
    fn test_tiny_meta() {
        // Test round-trip marshaling/unmarshaling.
        let footer_and_properties = Bytes::from_static(b"footer and properties data");
        let cases = [
            (98765, Some(vec![3, 7, 11])),
            (123, None),
            (456, Some(vec![])),
        ];

        for (file_id, segment_offsets) in cases {
            let original = TinyMeta {
                file_id,
                footer_and_properties: footer_and_properties.clone(),
                segment_offsets,
            };

            let marshaled = original.marshal().expect("marshal should succeed");
            assert!(!marshaled.is_empty());

            let mut slice: &[u8] = &marshaled;
            let restored = TinyMeta::unmarshal(&mut slice).expect("unmarshal should succeed");

            assert_eq!(restored.file_id, original.file_id);
            assert_eq!(
                restored.footer_and_properties,
                original.footer_and_properties
            );
            assert_eq!(restored.segment_offsets, original.segment_offsets);
            assert!(slice.is_empty()); // All data should be consumed.
        }
    }

    #[test]
    fn test_tiny_meta_unmarshal_insufficient_data() {
        {
            // Test unmarshal with insufficient data
            let mut slice: &[u8] = &[0u8; 5]; // Less than needed (U64_SIZE + U8_SIZE + U32_SIZE = 13)
            let result = TinyMeta::unmarshal(&mut slice);
            assert!(result.is_err());
            match result {
                Err(Error::CorruptedMetaPack(msg)) => {
                    assert!(msg.contains("length mismatch"));
                }
                _ => panic!("Expected CorruptedMetaPack error"),
            }
        }

        {
            // Test unmarshal with data length mismatch
            let mut buf = Vec::new();
            buf.put_u64_le(12345); // file_id
            buf.put_u8(0); // reserved
            buf.put_u32_le(100); // data_len (claiming 100 bytes)
            buf.put_slice(&[1u8; 50]); // But only provide 50 bytes

            let mut slice: &[u8] = &buf;
            let result = TinyMeta::unmarshal(&mut slice);
            assert!(result.is_err());
            match result {
                Err(Error::CorruptedMetaPack(msg)) => {
                    assert!(msg.contains("data length mismatch"));
                }
                _ => panic!("Expected CorruptedMetaPack error"),
            }
        }
    }

    #[test]
    fn test_typed_tiny_meta() {
        // Test TypedTinyMeta::None variant
        let none_meta = TypedTinyMeta::None;
        assert!(none_meta.meta_size().is_none());
        assert!(none_meta.file_size().is_none());
        assert!(none_meta.as_sst().is_none());
        assert!(none_meta.clone().into_sst().is_none());
        assert!(none_meta.into_inner().is_none());
    }

    #[test]
    fn test_sst_tiny_meta() {
        // Test successful conversion with valid SST data
        let file_id = 12345;
        let (tiny_meta, table_data, table_meta_off) = make_tiny_meta_ext(file_id, 20, false);
        let table_file_size = table_data.len() as u64;

        // Test TypedTinyMeta conversion
        let typed = tiny_meta.clone().try_convert_to(FileType::Sst);
        match &typed {
            TypedTinyMeta::Sst(sst_meta) => {
                assert_eq!(sst_meta.file_id, file_id);
                assert_eq!(
                    sst_meta.footer_and_properties,
                    tiny_meta.footer_and_properties
                );
                assert_eq!(sst_meta.segment_offsets, tiny_meta.segment_offsets);

                assert_eq!(sst_meta.file_size(), table_file_size);
                assert_eq!(sst_meta.meta_size(), table_file_size - table_meta_off);
                assert_eq!(
                    sst_meta.footer.tiny_meta_offset(),
                    table_file_size as u32 - tiny_meta.footer_and_properties.len() as u32
                );
            }
            _ => panic!("Should convert to Sst variant"),
        }
    }

    #[test]
    fn test_tiny_meta_unmarshal_rejects_unknown_record_flags() {
        let mut encoded = make_tiny_meta(12351, 20).marshal().unwrap();
        encoded[U64_SIZE] = 1 << 7;

        assert!(matches!(
            TinyMeta::unmarshal(&mut encoded.as_slice()),
            Err(Error::CorruptedMetaPack(_))
        ));
    }

    #[test]
    fn test_tiny_meta_rejects_corruption_in_every_record_field() {
        let meta = TinyMeta {
            file_id: 100,
            segment_offsets: Some(vec![0, 100, 200]),
            ..make_tiny_meta(100, 2)
        };
        let encoded = meta.marshal().unwrap();
        for pos in 0..encoded.len() {
            let mut corrupted = encoded.clone();
            corrupted[pos] ^= 1;
            TinyMeta::unmarshal(&mut corrupted.as_slice()).unwrap_err();

            // Compaction must reject corruption even in obsolete or duplicate
            // records, rather than publish them with a freshly computed checksum.
            for mut live in [
                HashSet::default(),
                HashSet::from_iter([100]),
                HashSet::from_iter([101]),
            ] {
                let mut bytes = MetaPackHeader::default().marshal();
                bytes.extend_from_slice(&corrupted);
                copy_live_metas(&mut bytes.as_slice(), &mut io::sink(), &mut live).unwrap_err();
            }
            let mut bytes = MetaPackHeader::default().marshal();
            bytes.extend_from_slice(&encoded);
            bytes.extend_from_slice(&corrupted);
            copy_live_metas(
                &mut bytes.as_slice(),
                &mut io::sink(),
                &mut HashSet::from_iter([100]),
            )
            .unwrap_err();
        }
    }

    #[test]
    fn test_corrupted_cached_file_id_preserves_sst_reads() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.pack");
        let mut tables = Vec::new();
        for (id, keys) in [(100, [b"a", b"b"]), (101, [b"x", b"z"])] {
            let mut builder =
                sstable::Builder::new(id, 4096, NO_COMPRESSION, 0, ChecksumType::default(), None);
            let value_buf = Value::encode_buf(0, &[0], 1, b"value");
            for key in keys {
                builder
                    .add(
                        InnerKey::from_inner_buf(key),
                        &Value::decode(&value_buf),
                        None,
                    )
                    .unwrap();
            }
            let mut bytes = Vec::new();
            builder.finish(0, &mut bytes).unwrap();
            let mut footer = sstable::Footer::default();
            footer.unmarshal(&bytes[bytes.len() - sstable::FOOTER_SIZE..]);
            let bytes = Bytes::from(bytes);
            let meta = TinyMeta {
                file_id: id,
                footer_and_properties: bytes.slice(footer.tiny_meta_offset() as usize..),
                segment_offsets: None,
            };
            tables.push((bytes, meta));
        }
        assert_eq!(tables[0].0.len(), tables[1].0.len());
        let mut encoded = tables[0].1.marshal().unwrap();
        encoded[0] ^= 1; // Change file ID 100 to 101 without changing properties.
        let header = MetaPackHeader::default().marshal();
        let mut bytes = header.clone();
        bytes.extend(encoded);
        fs::write(&path, &bytes).unwrap();

        for writable in [false, true] {
            let reader = MetaPackReader::open(&path, writable).unwrap();
            let mut ctx = NewSsTableCtx {
                tiny_meta: reader
                    .get(101)
                    .map(SstTinyMeta::try_from)
                    .transpose()
                    .unwrap(),
                ..Default::default()
            };
            let table = SsTable::new_with_ctx(
                Arc::new(InMemFile::new(101, tables[1].0.clone())),
                BlockCache::None,
                cloud_encryption::EncryptionState::Disabled,
                &mut ctx,
            )
            .unwrap();
            let level = LevelHandler::new(1, vec![table]);
            let mut value_buf = Vec::new();
            let value = level.get(
                InnerKey::from_inner_buf(b"x"),
                u64::MAX,
                farmhash::fingerprint64(b"x"),
                &mut value_buf,
            );
            assert_eq!(value.get_value(), b"value");
            assert!(reader.is_empty());
            assert_eq!(
                fs::read(&path).unwrap(),
                if writable { &header } else { &bytes }.as_slice()
            );
        }
    }

    #[test]
    fn test_sst_tiny_meta_try_from_invalid() {
        // Test failed conversion with invalid SST data
        let tiny_meta = make_invalid_tiny_meta(99999);

        let result = SstTinyMeta::try_from(tiny_meta);
        assert!(result.is_err());
        match result {
            Err(Error::CorruptedMetaPack(msg)) => {
                assert!(msg.contains("footer not match"));
            }
            _ => panic!("Expected CorruptedMetaPack error for invalid footer"),
        }
    }

    #[test]
    fn test_sst_tiny_meta_rejects_invalid_properties() {
        let meta = SstTinyMeta::try_from(make_tiny_meta(77777, 20)).unwrap();

        let mut invalid_offsets = meta.clone();
        invalid_offsets.footer.aux_index_offset = invalid_offsets.footer.properties_offset + 1;
        invalid_offsets.get_footer_and_properties().unwrap_err();

        let mut oversized = meta.clone();
        oversized.footer.properties_offset = u32::MAX;
        oversized.get_footer_and_properties().unwrap_err();

        let mut short = meta.clone();
        short.inner.footer_and_properties = Bytes::from_static(b"short");
        short.get_footer_and_properties().unwrap_err();

        let mut corrupt = meta;
        let mut bytes = corrupt.inner.footer_and_properties.to_vec();
        bytes[0] ^= 1;
        corrupt.inner.footer_and_properties = Bytes::from(bytes);
        corrupt.get_footer_and_properties().unwrap_err();
    }

    #[test]
    fn test_sst_tiny_meta_get_footer_and_properties() {
        let file_id = 88888;
        let tiny_meta = make_tiny_meta(file_id, 20);
        let sst_meta = SstTinyMeta::try_from(tiny_meta).expect("Should convert");

        // Test get_footer_and_properties
        let result = sst_meta.get_footer_and_properties();
        assert!(result.is_ok());
        let (footer, props_data) = result.unwrap();

        assert!(footer.is_match());
        assert_eq!(footer.magic, MAGIC_NUMBER);
        assert_eq!(footer.table_format_version, TABLE_FORMAT_V1);
        assert_eq!(
            props_data.len(),
            sst_meta
                .footer
                .properties_len(sst_meta.file_size() as usize)
        );
    }

    #[test]
    fn test_meta_pack() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();

        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");

        let config = pack_config();
        let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();

        let initial_reader = packer.take_reader().unwrap();
        assert!(packer.take_reader().is_none());
        assert!(initial_reader.is_empty());

        packer.start_worker(test_engine.deref().clone()).unwrap();
        packer.start_worker(test_engine.deref().clone()).unwrap(); // no-op (already started)
        let scheduler = packer.get_scheduler();

        let mut expected = HashMap::default();
        for file_id in 1..=20u64 {
            let meta = make_tiny_meta(file_id, 50);
            expected.insert(file_id, meta.clone());
            scheduler.try_pack(meta);
        }

        packer.stop();

        let mut restarted = MetaPacker::new(pack_path.clone(), config).unwrap();
        let reader = restarted.take_reader().unwrap();
        assert_eq!(reader.len(), expected.len());

        for (file_id, expected_meta) in expected {
            let got = reader.get(file_id).expect("meta should exist");
            assert_eq!(got.file_id, expected_meta.file_id);
            assert_eq!(
                got.footer_and_properties,
                expected_meta.footer_and_properties
            );
            assert_eq!(got.segment_offsets, expected_meta.segment_offsets);

            let sst_meta = SstTinyMeta::try_from(got).expect("sst meta should be valid");
            let (_footer, _props) = sst_meta
                .get_footer_and_properties()
                .expect("checksum should be valid");
        }
    }

    #[test]
    fn test_meta_pack_repairs_torn_records_before_appending() {
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let first = make_tiny_meta_ext(1, 10, false).0;
        let mut torn = make_tiny_meta_ext(2, 10, false).0;
        let next = make_tiny_meta_ext(3, 10, false).0;
        let next_bytes = next.marshal().unwrap();
        let mut valid_prefix = MetaPackHeader::default().marshal();
        valid_prefix.extend(first.marshal().unwrap());

        for offsets in [None, Some(vec![]), Some(vec![0, 100, 200])] {
            torn.segment_offsets = offsets;
            let encoded = torn.marshal().unwrap();
            for prefix_len in 1..encoded.len() {
                let mut bytes = valid_prefix.clone();
                bytes.extend_from_slice(&encoded[..prefix_len]);
                fs::write(&pack_path, &bytes).unwrap();

                // Read-only opens retain complete records without changing the file.
                let (reader, size) = ReaderCore::open_core(&pack_path, false).unwrap();
                assert!(reader.get(first.file_id).is_some());
                assert!(reader.get(torn.file_id).is_none(), "prefix: {}", prefix_len);
                assert_eq!(size, bytes.len() as u64);
                assert_eq!(fs::read(&pack_path).unwrap(), bytes);

                // Writable opens repair every torn boundary before the next append.
                let reader = MetaPackReader::open(&pack_path, true).unwrap();
                assert_eq!(reader.len(), 1);
                assert_eq!(fs::read(&pack_path).unwrap(), valid_prefix);
                OpenOptions::new()
                    .append(true)
                    .open(&pack_path)
                    .unwrap()
                    .write_all(&next_bytes)
                    .unwrap();

                let reader = MetaPackReader::open(&pack_path, false).unwrap();
                assert_eq!(reader.len(), 2);
                assert!(reader.get(first.file_id).is_some());
                assert!(reader.get(torn.file_id).is_none());
                assert_eq!(
                    reader.get(next.file_id).unwrap().footer_and_properties,
                    next.footer_and_properties
                );
            }
        }
    }

    #[test]
    fn test_meta_pack_appends_after_repairing_corrupted_headers() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let header = MetaPackHeader::default().marshal();
        let meta = make_tiny_meta(1, 20);
        let mut cases = vec![vec![0xABu8; 128]];
        cases.extend((1..U32_SIZE).map(|len| header[..len].to_vec()));

        for bytes in cases {
            fs::write(&pack_path, bytes).unwrap();
            let mut packer = MetaPacker::new(pack_path.clone(), pack_config()).unwrap();
            assert!(packer.take_reader().unwrap().is_empty());
            assert_eq!(fs::read(&pack_path).unwrap(), header);
            packer.start_worker(test_engine.deref().clone()).unwrap();
            assert!(packer.get_scheduler().try_pack(meta.clone()));
            packer.stop();

            let reader = MetaPackReader::open(&pack_path, false).unwrap();
            assert_eq!(reader.len(), 1);
            assert_eq!(
                reader.get(meta.file_id).unwrap().marshal().unwrap(),
                meta.marshal().unwrap()
            );
        }
    }

    #[test]
    fn test_meta_pack_compact() {
        ::test_util::init_log_for_test();
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();

        let shard = test_engine.get_shard(1).unwrap();
        let (meta1, data1, _) = make_tiny_meta_ext(1, 30, false);
        let (meta2, data2, _) = make_tiny_meta_ext(2, 30, false);
        let (meta3, data3, _) = make_tiny_meta_ext(3, 30, false);
        let t1 = make_sstable_from_data(1, data1);
        let t2 = make_sstable_from_data(2, data2);
        let t3 = make_sstable_from_data(3, data3);
        let mut cf_builder = ShardCfBuilder::new(0);
        cf_builder.add_table(t1.clone(), 1);
        cf_builder.add_table(t2.clone(), 1);
        cf_builder.add_table(t3.clone(), 1);
        let mut builder = ShardDataBuilder::new(shard.get_data());
        builder.set_cfs([cf_builder.build(), ShardCf::new(1), ShardCf::new(2)]);
        shard.set_data(builder.build());

        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");

        let mut metas = Vec::new();
        let mut keep = HashMap::default();
        for file_id in 1..=20u64 {
            let meta = match file_id {
                1 => meta1.clone(),
                2 => meta2.clone(),
                3 => meta3.clone(),
                _ => make_tiny_meta_ext(file_id, 30, false).0,
            };
            if file_id <= 3 {
                keep.insert(file_id, meta.clone());
            }
            metas.push(meta);
        }

        let total_bytes: usize = metas.iter().map(|m| m.marshal().unwrap().len()).sum();

        let config = MetaPackConfig {
            enabled: true,
            max_pending: 1024,
            try_compact_threshold: ReadableSize(total_bytes as u64),
            compact_ratio: 4.0,
        };

        let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();
        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();

        for meta in metas {
            scheduler.try_pack(meta);
        }
        packer.stop();

        let header_len = MetaPackHeader::default().marshal().len() as u64;
        let kept_bytes: u64 = keep
            .values()
            .map(|m| m.marshal().unwrap().len() as u64)
            .sum();
        let expected_pack_size = header_len + kept_bytes;
        assert_eq!(fs::metadata(&pack_path).unwrap().len(), expected_pack_size);

        let mut restarted = MetaPacker::new(pack_path.clone(), config).unwrap();
        let reader = restarted.take_reader().unwrap();
        assert_eq!(reader.len(), keep.len());
        for (file_id, expected_meta) in keep {
            let got = reader.get(file_id).expect("meta should exist");
            assert_eq!(
                got.footer_and_properties,
                expected_meta.footer_and_properties
            );
            assert_eq!(got.segment_offsets, expected_meta.segment_offsets);
            let sst_meta = SstTinyMeta::try_from(got).unwrap();
            sst_meta.get_footer_and_properties().unwrap();
        }
        for file_id in 4..=20u64 {
            assert!(reader.get(file_id).is_none());
        }

        // Transit to IA
        {
            let sc_spec: StorageClassSpec = StorageClass::Ia.into();
            shard.set_property(STORAGE_CLASS_KEY, &sc_spec.marshal());

            let ia_rt = tokio::runtime::Builder::new_multi_thread()
                .thread_name("ia-mgr")
                .enable_all()
                .worker_threads(1)
                .build()
                .unwrap();
            let options = IaManagerOptionsBuilder::default().build().unwrap();
            let mgr = IaManager::new(options, test_engine.fs.clone(), None, ia_rt.into()).unwrap();

            let (ia_meta21, ia_data21, _) = make_tiny_meta_ext(21, 30, true);
            let ia_t1 = convert_local_sst_to_ia(&t1, mgr.clone());
            let ia_t21 = convert_local_sst_to_ia(&make_sstable_from_data(21, ia_data21), mgr);
            let ia_file1 = ia_t1.try_get_ia_file().unwrap().clone();
            let mut ia_meta1 = meta1.clone();
            ia_meta1.segment_offsets =
                SstTinyMeta::convert_segment_offsets(1, &ia_file1.segment_offsets);

            let mut ia_cf_builder = ShardCfBuilder::new(0);
            ia_cf_builder.add_table(ia_t1, 1);
            ia_cf_builder.add_table(ia_t21, 1);
            let mut builder = ShardDataBuilder::new(shard.get_data());
            builder.set_cfs([ia_cf_builder.build(), ShardCf::new(1), ShardCf::new(2)]);
            shard.set_data(builder.build());

            let mut ia_metas = Vec::new();
            let mut ia_keep = HashMap::default();
            for meta in [ia_meta1, ia_meta21] {
                ia_keep.insert(meta.file_id, meta.clone());
                ia_metas.push(meta);
            }
            // The first record survives the local-to-IA transition; its offsets
            // can be regenerated from the same immutable SST.
            ia_keep.insert(1, meta1);

            let ia_total_bytes: usize = ia_metas.iter().map(|m| m.marshal().unwrap().len()).sum();
            let ia_config = MetaPackConfig {
                enabled: true,
                max_pending: 1024,
                try_compact_threshold: ReadableSize(ia_total_bytes as u64),
                compact_ratio: 1.0,
            };

            let mut packer = MetaPacker::new(pack_path.clone(), ia_config.clone()).unwrap();
            packer.start_worker(test_engine.deref().clone()).unwrap();
            let scheduler = packer.get_scheduler();

            for meta in ia_metas {
                scheduler.try_pack(meta);
            }
            packer.stop();

            let mut restarted = MetaPacker::new(pack_path, ia_config).unwrap();
            let reader = restarted.take_reader().unwrap();
            assert_eq!(reader.len(), ia_keep.len());
            let cached = SstTinyMeta::try_from(reader.get(1).unwrap()).unwrap();
            assert!(cached.segment_offsets.is_none());
            let reopened = IaFile::open_for_sst(
                1,
                ia_file1.table_meta_file.clone(),
                ia_file1.mgr.clone(),
                Some(&cached),
                true,
            )
            .unwrap();
            assert_eq!(reopened.segment_offsets, ia_file1.segment_offsets);
            for (file_id, expected_meta) in ia_keep {
                let got = reader.get(file_id).expect("meta should exist");
                assert_eq!(
                    got.footer_and_properties,
                    expected_meta.footer_and_properties
                );
                assert_eq!(got.segment_offsets, expected_meta.segment_offsets);
            }
            for file_id in 2..=20u64 {
                assert!(reader.get(file_id).is_none());
            }
        }
    }

    #[test]
    fn test_compact_copies_first_live_records_across_buffer_boundaries() {
        let normal = TinyMeta {
            file_id: 1,
            footer_and_properties: Bytes::from(vec![42; COMPACT_BUFFER_SIZE * 2 + 1]),
            segment_offsets: None,
        };
        let ia = TinyMeta {
            file_id: 2,
            segment_offsets: Some(vec![17; COMPACT_BUFFER_SIZE / U32_SIZE + 1]),
            ..normal.clone()
        };
        let mut bytes = MetaPackHeader::default().marshal();
        for meta in [
            TinyMeta {
                file_id: 3,
                ..normal.clone()
            },
            normal.clone(),
            ia.clone(),
            TinyMeta {
                file_id: 1,
                ..ia.clone()
            },
            TinyMeta {
                file_id: 2,
                ..normal.clone()
            },
        ] {
            bytes.extend(meta.marshal().unwrap());
        }
        let mut expected = MetaPackHeader::default().marshal();
        expected.extend(normal.marshal().unwrap());
        expected.extend(ia.marshal().unwrap());

        for capacity in [1, 17, COMPACT_BUFFER_SIZE] {
            let mut reader = BufReader::with_capacity(capacity, bytes.as_slice());
            let mut output = Vec::new();
            let mut live = HashSet::from_iter([1, 2, 4]);
            assert_eq!(
                copy_live_metas(&mut reader, &mut output, &mut live).unwrap(),
                (5, 2)
            );
            assert_eq!(output, expected);
            assert_eq!(live, HashSet::from_iter([4]));
        }
    }

    #[test]
    fn test_compact_rejects_malformed_source_and_io_errors() {
        struct ReadError;
        impl Read for ReadError {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("injected read failure"))
            }
        }

        let header = MetaPackHeader::default().marshal();
        let meta = TinyMeta {
            file_id: 1,
            footer_and_properties: Bytes::from_static(b"properties"),
            segment_offsets: Some(vec![1, 2]),
        };
        let mut bytes = header.clone();
        bytes.extend(meta.marshal().unwrap());
        let mut malformed: Vec<_> = (0..bytes.len())
            .filter(|&len| len != header.len()) // A header alone is a valid empty pack.
            .map(|len| bytes[..len].to_vec())
            .collect();
        let mut unknown_flags = bytes.clone();
        unknown_flags[header.len() + U64_SIZE] = 0x80;
        malformed.push(unknown_flags);
        let mut unknown_version = MetaPackHeader::default();
        unknown_version.inner.version += 1;
        malformed.push(unknown_version.marshal());
        for input in malformed.iter().map(Vec::as_slice) {
            for keep in [false, true] {
                let mut source = input;
                let mut live = if keep {
                    HashSet::from_iter([1])
                } else {
                    HashSet::default()
                };
                copy_live_metas(&mut source, &mut io::sink(), &mut live).unwrap_err();
            }
        }

        // A read failure after all live IDs were found must still abort compaction.
        let mut reader = BufReader::new(Read::chain(bytes.as_slice(), ReadError));
        copy_live_metas(&mut reader, &mut io::sink(), &mut HashSet::from_iter([1])).unwrap_err();
        // Exhaust the output during the checksum, after the header and payload.
        let mut output = vec![0; bytes.len() - 1];
        copy_live_metas(
            &mut bytes.as_slice(),
            &mut output.as_mut_slice(),
            &mut HashSet::from_iter([1]),
        )
        .unwrap_err();
    }

    #[test]
    fn test_compact_preserves_current_generation_on_malformed_source() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.pack");
        let config = MetaPackConfig {
            try_compact_threshold: ReadableSize(1),
            compact_ratio: 1.0,
            ..pack_config()
        };
        let mut packer = MetaPacker::new(path.clone(), config).unwrap();
        // Damage the source after startup repair, before the worker reads it.
        let mut bytes = MetaPackHeader::default().marshal();
        bytes.extend_from_slice(&[0xff; U64_SIZE + U8_SIZE + U32_SIZE]);
        fs::write(&path, &bytes).unwrap();
        packer.start_worker(test_engine.deref().clone()).unwrap();
        for id in [1, 2] {
            let meta = make_tiny_meta(id, 10);
            bytes.extend(meta.marshal().unwrap());
            assert!(packer.get_scheduler().try_pack(meta));
        }
        packer.stop();
        assert_eq!(
            packer
                .test_hooks
                .compaction_attempts
                .load(Ordering::Relaxed),
            2
        );
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn test_precheck_compact_impl_compact_keeper_pause() {
        let threshold = ReadableSize::kb(1).0;
        let config = MetaPackConfig {
            enabled: true,
            max_pending: 1,
            try_compact_threshold: ReadableSize(threshold),
            compact_ratio: 1.0,
        };
        let keeper = CompactKeeper::default();

        let cases = vec![
            ("below threshold", threshold - 1, false, false),
            ("at threshold unpaused", threshold, false, true),
            ("at threshold paused", threshold, true, false),
            (
                "force compact paused",
                FORCE_COMPACT_WRITTEN_BYTES,
                true,
                true,
            ),
        ];

        for (name, written_bytes, paused, expected) in cases {
            let _pause_guard = paused.then(|| keeper.pause());
            assert_eq!(
                MetaPackWorker::precheck_compact_impl(written_bytes, &config, &keeper),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn test_meta_pack_compact_pause() {
        ::test_util::init_log_for_test();
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();

        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");

        let meta1 = make_tiny_meta(1, 10);
        let meta2 = make_tiny_meta(2, 10);
        let threshold_bytes = std::cmp::min(
            meta1.marshal().unwrap().len(),
            meta2.marshal().unwrap().len(),
        );

        let config = MetaPackConfig {
            enabled: true,
            max_pending: 1024,
            try_compact_threshold: ReadableSize(threshold_bytes as u64),
            compact_ratio: 1.0,
        };

        {
            let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();
            let _pause_guard = packer.compact_keeper().pause();
            packer.start_worker(test_engine.deref().clone()).unwrap();
            let scheduler = packer.get_scheduler();

            // Should trigger compact but be paused.
            scheduler.try_pack(meta1);
            packer.stop();

            let reader_before = MetaPackReader::open(&pack_path, false).unwrap();
            assert_eq!(reader_before.len(), 1);
            assert!(reader_before.get(1).is_some());
        }

        {
            let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();
            let pause_guard = packer.compact_keeper().pause();
            packer.start_worker(test_engine.deref().clone()).unwrap();
            let scheduler = packer.get_scheduler();

            drop(pause_guard);
            // Should trigger compact.
            scheduler.try_pack(meta2);
            packer.stop();
        }

        let mut restarted = MetaPacker::new(pack_path, config).unwrap();
        let reader = restarted.take_reader().unwrap();
        assert!(reader.is_empty());
    }

    #[test]
    fn test_meta_pack_reader_keeps_last_complete_duplicate() {
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let first = make_tiny_meta(1, 100);
        let replacement = make_tiny_meta(1, 20);
        let mut bytes = MetaPackHeader::default().marshal();
        bytes.extend(first.marshal().unwrap());
        bytes.extend(replacement.marshal().unwrap());
        fs::write(&pack_path, &bytes).unwrap();

        let reader = MetaPackReader::open(&pack_path, false).unwrap();
        let restored = reader.get(1).unwrap();
        assert_eq!(
            restored.footer_and_properties,
            replacement.footer_and_properties
        );
        assert_eq!(restored.segment_offsets, replacement.segment_offsets);
    }

    #[test]
    fn test_meta_pack_reader_rejects_u32_max_declarations_before_allocation() {
        let tmp_dir = TempDir::new().unwrap();
        let header = MetaPackHeader::default().marshal();

        let cases = [
            ("header", u32::MAX.to_le_bytes().to_vec()),
            ("data", {
                let mut bytes = header.clone();
                bytes.put_u64_le(1);
                bytes.put_u8(0);
                bytes.put_u32_le(u32::MAX);
                bytes
            }),
            ("offsets", {
                let mut bytes = header.clone();
                bytes.put_u64_le(1);
                bytes.put_u8(TinyMetaFlags::SEGMENT_OFFSETS.bits());
                bytes.put_u32_le(0);
                bytes.put_u32_le(u32::MAX);
                bytes
            }),
        ];

        for (name, bytes) in cases {
            copy_live_metas(
                &mut bytes.as_slice(),
                &mut io::sink(),
                &mut HashSet::from_iter([1]),
            )
            .expect_err(name);
            let pack_path = tmp_dir.path().join(format!("{name}.pack"));
            fs::write(&pack_path, &bytes).unwrap();

            let (reader, pack_size) = ReaderCore::open_core(&pack_path, false).unwrap();

            assert!(reader.is_empty(), "{}", name);
            assert_eq!(pack_size, bytes.len() as u64, "{name}");
            assert_eq!(fs::read(&pack_path).unwrap(), bytes, "{name}");
        }
    }

    #[test]
    fn test_meta_pack_appends_after_repairing_incomplete_tail() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let first_meta = make_tiny_meta(1, 10);
        let next_meta = make_tiny_meta(2, 10);
        let mut bytes = MetaPackHeader::default().marshal();
        bytes.extend(first_meta.marshal().unwrap());
        let expected_size = bytes.len() as u64;
        bytes.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
        fs::write(&pack_path, bytes).unwrap();
        let expected_final_size = expected_size + next_meta.marshal().unwrap().len() as u64;
        let mut packer = MetaPacker::new(pack_path.clone(), pack_config()).unwrap();

        assert_eq!(fs::metadata(&pack_path).unwrap().len(), expected_size);
        packer.start_worker(test_engine.deref().clone()).unwrap();
        assert!(packer.get_scheduler().try_pack(next_meta.clone()));
        packer.stop();

        assert_eq!(fs::metadata(&pack_path).unwrap().len(), expected_final_size);
        let reader = MetaPackReader::open(&pack_path, false).unwrap();
        assert_eq!(reader.len(), 2);
        for meta in [first_meta, next_meta] {
            assert_eq!(
                reader.get(meta.file_id).unwrap().marshal().unwrap(),
                meta.marshal().unwrap()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_meta_pack_reader_rejects_links_and_non_regular_files() {
        use std::os::unix::fs::symlink;

        let tmp_dir = TempDir::new().unwrap();
        let target = tmp_dir.path().join("target.pack");
        let symlink_path = tmp_dir.path().join("symlink.pack");
        let hardlink_path = tmp_dir.path().join("hardlink.pack");
        let directory_path = tmp_dir.path().join("directory.pack");
        let original = MetaPackHeader::default().marshal();
        fs::write(&target, &original).unwrap();
        symlink(&target, &symlink_path).unwrap();
        fs::hard_link(&target, &hardlink_path).unwrap();
        fs::create_dir(&directory_path).unwrap();

        assert!(MetaPackReader::open(&symlink_path, true).is_err());
        assert!(MetaPackReader::open(&target, true).is_err());
        assert!(MetaPackReader::open(&directory_path, true).is_err());
        assert_eq!(fs::read(&hardlink_path).unwrap(), original);
    }

    #[test]
    fn test_meta_packer_reports_open_failure() {
        let tmp_dir = TempDir::new().unwrap();
        assert!(
            MetaPacker::new(
                tmp_dir.path().join("missing").join("meta.pack"),
                pack_config(),
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_meta_pack_stale_compact_cleanup_rejects_links() {
        use std::os::unix::fs::symlink;

        let tmp_dir = TempDir::new().unwrap();
        let compact_path = tmp_dir.path().join("meta.compact");
        fs::write(&compact_path, MetaPackHeader::default().marshal()).unwrap();
        remove_stale_compact_file(&compact_path).unwrap();
        assert!(!compact_path.exists());

        let target = tmp_dir.path().join("target");
        fs::write(&target, b"unchanged").unwrap();
        symlink(&target, &compact_path).unwrap();
        assert!(remove_stale_compact_file(&compact_path).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"unchanged");
        assert!(
            fs::symlink_metadata(&compact_path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[test]
    fn test_meta_pack_queue_rejects_full_and_closed_updates() {
        let tmp_dir = TempDir::new().unwrap();
        for stop_explicitly in [false, true] {
            let mut packer = MetaPacker::new(
                tmp_dir.path().join("meta.pack"),
                MetaPackConfig {
                    max_pending: 1,
                    ..pack_config()
                },
            )
            .unwrap();
            let scheduler = packer.get_scheduler();

            assert!(scheduler.try_pack(make_tiny_meta(1, 10)));
            assert!(!scheduler.try_pack(make_tiny_meta(2, 10)));
            assert_eq!(scheduler.tx.len(), 1);
            if stop_explicitly {
                packer.stop();
                packer.stop();
            } else {
                drop(packer);
            }
            assert!(scheduler.tx.is_empty());
            assert!(!scheduler.try_pack(make_tiny_meta(3, 10)));
        }
    }

    #[test]
    fn test_meta_pack_stop_with_concurrent_producer_keeps_complete_records() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let mut packer = MetaPacker::new(pack_path.clone(), pack_config()).unwrap();
        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();
        let meta = make_tiny_meta_ext(1, 10, false).0;
        assert!(scheduler.try_pack(meta.clone()));

        // Start shutdown once the producer has queued its first record.
        let producer_scheduler = scheduler.clone();
        let producer_meta = meta.clone();
        let barrier = Arc::new(Barrier::new(2));
        let producer_barrier = Arc::clone(&barrier);
        let producer = std::thread::spawn(move || {
            for file_id in 2..258 {
                let mut next = producer_meta.clone();
                next.file_id = file_id;
                let accepted = producer_scheduler.try_pack(next);
                if file_id == 2 {
                    assert!(accepted);
                    producer_barrier.wait();
                }
            }
        });
        barrier.wait();
        packer.stop();
        producer.join().unwrap();
        assert!(!scheduler.try_pack(meta.clone()));

        // Racing updates may be absent, but every persisted record must be complete.
        let reader = MetaPackReader::open(&pack_path, false).unwrap();
        assert!(reader.get(1).is_some());
        assert!(reader.get(2).is_some());
        assert_eq!(
            fs::metadata(&pack_path).unwrap().len() as usize,
            MetaPackHeader::default().marshal().len()
                + reader.len() * meta.marshal().unwrap().len()
        );
    }

    #[test]
    fn test_meta_pack_worker_spawn_and_append_open_errors_are_recoverable() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let spawn_path = tmp_dir.path().join("spawn.pack");
        let mut spawn_packer = MetaPacker::new(spawn_path, pack_config()).unwrap();
        spawn_packer.test_hooks.spawn_failure = true;
        let scheduler = spawn_packer.get_scheduler();
        assert!(scheduler.try_pack(make_tiny_meta(1, 10)));
        let spawn_result = spawn_packer.start_worker(test_engine.deref().clone());
        assert!(spawn_result.is_err());
        spawn_packer.stop();
        assert!(scheduler.tx.is_empty());
        assert!(!scheduler.try_pack(make_tiny_meta(2, 10)));

        let open_path = tmp_dir.path().join("open.pack");
        let mut open_packer = MetaPacker::new(open_path.clone(), pack_config()).unwrap();
        fs::remove_file(&open_path).unwrap();
        fs::create_dir(&open_path).unwrap();
        assert!(
            open_packer
                .start_worker(test_engine.deref().clone())
                .is_err()
        );
        open_packer.stop();
    }

    #[test]
    fn test_meta_pack_partial_write_stays_read_only() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let meta = make_tiny_meta(1, 10);
        let encoded_len = meta.marshal().unwrap().len();
        let header_len = MetaPackHeader::default().marshal().len() as u64;
        let prefix_len = encoded_len / 2 + 1;
        let mut packer = MetaPacker::new(pack_path.clone(), pack_config()).unwrap();
        packer.test_hooks.append_prefix_failure = Some(prefix_len);
        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();

        scheduler.try_pack(meta.clone());
        scheduler.try_pack(meta);
        packer.stop();

        assert_eq!(
            fs::metadata(pack_path).unwrap().len(),
            header_len + prefix_len as u64
        );
        assert_eq!(
            packer
                .test_hooks
                .compaction_attempts
                .load(Ordering::Acquire),
            0
        );
    }

    #[test]
    fn test_meta_pack_stop_handles_durability_error() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let mut packer = MetaPacker::new(pack_path, pack_config()).unwrap();
        packer.test_hooks.stop_failure = true;
        packer.start_worker(test_engine.deref().clone()).unwrap();

        packer.stop();
        packer.stop();
        assert!(!packer.worker_running);
    }

    #[test]
    fn test_meta_pack_compaction_failures_keep_current_generation_writable() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        for failure in [
            CompactionFailure::BeforeFlush,
            CompactionFailure::BeforeSync,
            CompactionFailure::BeforeRename,
            CompactionFailure::AfterRename,
        ] {
            let tmp_dir = TempDir::new().unwrap();
            let pack_path = tmp_dir.path().join("meta.pack");
            let compact_path = pack_path.with_extension("compact");
            let (mut first, ..) = make_tiny_meta_ext(1, 10, false);
            first.segment_offsets = Some(vec![0, 1, 2, 3, 4]);
            let (second, ..) = make_tiny_meta_ext(2, 10, false);
            let threshold = first.marshal().unwrap().len();
            assert!(second.marshal().unwrap().len() < threshold);
            let config = MetaPackConfig {
                enabled: true,
                try_compact_threshold: ReadableSize(threshold as u64),
                compact_ratio: 1.0,
                ..pack_config()
            };
            let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();
            packer.test_hooks.compaction_failure = Some(failure);
            packer.start_worker(test_engine.deref().clone()).unwrap();
            let scheduler = packer.get_scheduler();
            let mut retry_meta = first.clone();
            retry_meta.file_id = 3;
            assert!(scheduler.try_pack(first));
            let second_bytes = second.marshal().unwrap();
            assert!(scheduler.try_pack(second));
            packer.stop();

            // The smaller second record must not immediately retry compaction.
            assert_eq!(
                packer
                    .test_hooks
                    .compaction_attempts
                    .load(Ordering::Acquire),
                1
            );
            let reader = MetaPackReader::open(&pack_path, false).unwrap();
            match failure {
                CompactionFailure::BeforeFlush
                | CompactionFailure::BeforeSync
                | CompactionFailure::BeforeRename => {
                    assert!(reader.get(1).is_some());
                    assert!(reader.get(2).is_some());
                    assert!(compact_path.exists());

                    // The next compaction removes the abandoned temporary file.
                    let mut retry = MetaPacker::new(pack_path.clone(), config).unwrap();
                    retry.start_worker(test_engine.deref().clone()).unwrap();
                    assert!(retry.get_scheduler().try_pack(retry_meta));
                    retry.stop();
                    assert!(!compact_path.exists());
                    assert!(MetaPackReader::open(&pack_path, false).unwrap().is_empty());
                }
                CompactionFailure::AfterRename => {
                    assert!(!compact_path.exists());
                    assert!(reader.get(1).is_none());
                    assert!(reader.get(2).is_some());
                    assert_eq!(
                        fs::metadata(&pack_path).unwrap().len(),
                        (MetaPackHeader::default().marshal().len() + second_bytes.len()) as u64
                    );
                }
            }
        }
    }

    fn pack_config() -> MetaPackConfig {
        MetaPackConfig {
            enabled: true,
            max_pending: 1024,
            try_compact_threshold: ReadableSize::gb(1),
            compact_ratio: 1024.0,
        }
    }

    fn make_sstable_from_data(file_id: u64, data: Bytes) -> SsTable {
        let file = InMemFile::new(file_id, data);
        SsTable::new(
            Arc::new(file),
            BlockCache::None,
            cloud_encryption::EncryptionState::Disabled,
        )
        .unwrap()
    }

    fn make_sstable_data(
        file_id: u64,
        n: usize,
        key_len: usize,
        val_len: usize,
        multi_ver: bool,
    ) -> (
        Bytes, // file_data
        u64,   // tiny_meta_off
        u64,   // meta_off
    ) {
        let mut rng = thread_rng();

        let mut builder = sstable::Builder::new(
            file_id,
            4096,
            NO_COMPRESSION,
            0,
            ChecksumType::default(),
            None,
        );
        let mut val = vec![0; val_len];
        let mut ver = n as u64;
        let mut i = 0;
        for _ in 0..n {
            let key = format!("{:0key_len$}", i).into_bytes();
            rng.fill_bytes(val.as_mut_slice());
            let value_buf = Value::encode_buf(0u8, &[0], ver, &val);
            let value = Value::decode(&value_buf);
            builder
                .add(InnerKey::from_inner_buf(&key), &value, None)
                .unwrap();

            if multi_ver && rng.gen_ratio(1, 4) {
                ver -= 1;
            } else {
                i += 1;
                ver = n as u64;
            }
        }

        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&buf[buf.len() - sstable::FOOTER_SIZE..]);
        let tiny_meta_offset = footer.tiny_meta_offset() as u64;
        let file_data = Bytes::from(buf);
        (file_data, tiny_meta_offset, res.meta_offset as u64)
    }

    // Helper function to create a valid TinyMeta
    fn make_tiny_meta(file_id: u64, n: usize) -> TinyMeta {
        let with_offsets = thread_rng().gen_ratio(1, 2);
        let (tiny_meta, ..) = make_tiny_meta_ext(file_id, n, with_offsets);
        tiny_meta
    }

    fn make_tiny_meta_ext(
        file_id: u64,
        n: usize,
        with_offsets: bool,
    ) -> (
        TinyMeta,
        Bytes, // table_data
        u64,   // meta_off
    ) {
        let (table_data, tiny_meta_off, meta_off) = make_sstable_data(file_id, n, 7, 10, false);
        let mut rng = thread_rng();
        let amount = rng.gen_range(0..5);
        let meta_off_u32 = u32::try_from(meta_off).expect("meta_off should fit in u32");
        let segment_offsets =
            with_offsets.then(|| (0..meta_off_u32).choose_multiple(&mut rng, amount));
        (
            TinyMeta {
                file_id,
                footer_and_properties: table_data.slice(tiny_meta_off as usize..),
                segment_offsets,
            },
            table_data,
            meta_off,
        )
    }

    fn convert_local_sst_to_ia(t: &SsTable, mgr: IaManager) -> SsTable {
        let meta_data = t
            .file()
            .read(
                t.meta_offset() as u64,
                t.size() as usize - t.meta_offset() as usize,
            )
            .unwrap();
        let meta_file = InMemFile::new(t.id(), meta_data);
        let ia_file = IaFile::open_for_sst(t.id(), Arc::new(meta_file), mgr, None, true).unwrap();
        SsTable::new(
            Arc::new(ia_file),
            BlockCache::None,
            cloud_encryption::EncryptionState::Disabled,
        )
        .unwrap()
    }

    // Helper function to create a TinyMeta with invalid SST footer data
    fn make_invalid_tiny_meta(file_id: u64) -> TinyMeta {
        // Create footer with wrong magic number
        let mut footer = Footer::default();
        footer.magic = 0xDEADBEEF; // Invalid magic
        footer.table_format_version = TABLE_FORMAT_V1;

        // Use same structure as valid footer for consistency
        let data_size = 100;
        let index_size = 50;
        let properties_size = 80;

        footer.old_data_offset = 0;
        footer.index_offset = data_size as u32;
        footer.old_index_offset = 0;
        footer.aux_index_offset = 0;
        footer.properties_offset = (data_size + index_size) as u32;
        footer.compression_type = 0;
        footer.checksum_type = 1;

        let mut footer_data = Vec::new();
        footer.marshal(&mut footer_data);

        let total_size = data_size + index_size + properties_size + FOOTER_SIZE;
        let mut sst_data = vec![0u8; total_size];
        let footer_start = total_size - FOOTER_SIZE;
        sst_data[footer_start..].copy_from_slice(&footer_data);

        TinyMeta {
            file_id,
            footer_and_properties: Bytes::from(sst_data),
            segment_offsets: None,
        }
    }
}
