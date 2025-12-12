// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::{TryFrom, TryInto},
    fmt, fs,
    fs::{File, OpenOptions},
    io::{BufWriter, Read, Write},
    ops,
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::{Buf, BufMut, Bytes};
use collections::{HashMap, HashSet};
use kvenginepb as pb;
use log_wrappers::Value as LogValue;
use protobuf::Message;
use tikv_util::{
    box_try,
    codec::number::{U32_SIZE, U64_SIZE, U8_SIZE},
    config::ReadableSize,
    mpsc::{paired_callback, Receiver, Sender},
    time::Instant,
};

use crate::{
    dfs::FileType,
    error::Result as KvResult,
    table::{
        sstable,
        sstable::{validate_checksum, SsTable},
        Error, Result,
    },
    IoContext,
};

#[derive(Clone)]
pub struct TinyMeta {
    pub file_id: u64,
    pub _reserved: u8, // Reserved for future use, e.g. support L0 tables.
    pub data: Bytes,   // Footer + properties.
}

impl fmt::Debug for TinyMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TinyMeta")
            .field("id", &self.file_id)
            .field("data", &self.data.len())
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

    pub fn read_footer(&self, footer_length: usize) -> Result<Bytes> {
        let data_len = self.data.len();
        let Some(off) = data_len.checked_sub(footer_length) else {
            error!("TinyMeta: read_footer: invalid file size";
                "file_id" => self.file_id, "data_len" => data_len, "footer_length" => footer_length);
            return Err(Error::InvalidFileSize);
        };
        Ok(self.data.slice(off..))
    }

    pub fn from_table_data(
        file_id: u64,
        ftype: FileType,
        data: &[u8],
        is_table_meta_data: bool,
    ) -> Result<TypedTinyMeta> {
        match ftype {
            FileType::Sst => {
                let sst_meta = SstTinyMeta::from_table_data(file_id, data, is_table_meta_data)?;
                Ok(TypedTinyMeta::Sst(sst_meta))
            }
            _ => Ok(TypedTinyMeta::None),
        }
    }

    pub fn marshal(&self) -> Result<Vec<u8>> {
        let cap = U64_SIZE + U8_SIZE + U32_SIZE + self.data.len(); // file_id + reserved + data.len + data
        let mut buf = Vec::with_capacity(cap);
        buf.put_u64_le(self.file_id);
        buf.put_u8(self._reserved);
        buf.put_u32_le(box_try!(self.data.len().try_into()));
        buf.put_slice(&self.data);
        Ok(buf)
    }

    pub fn unmarshal(buf: &mut &[u8]) -> Result<Self> {
        let expected_len = U64_SIZE + U8_SIZE + U32_SIZE; // file_id + reserved + data.len
        if buf.remaining() < expected_len {
            return Err(Error::CorruptedMetaPack(format!(
                "length mismatch: {} < {}",
                buf.remaining(),
                expected_len
            )));
        }
        let file_id = buf.get_u64_le();
        let reserved = buf.get_u8();
        let data_len = buf.get_u32_le() as usize;
        if buf.remaining() < data_len {
            return Err(Error::CorruptedMetaPack(format!(
                "data length mismatch: {} < {}",
                buf.remaining(),
                data_len
            )));
        }
        let data = Bytes::copy_from_slice(&buf[..data_len]);
        buf.advance(data_len);
        Ok(TinyMeta {
            file_id,
            _reserved: reserved,
            data,
        })
    }
}

#[derive(Default)]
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

    pub fn try_into_sst(self) -> Option<SstTinyMeta> {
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
            debug_assert!(false);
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

impl SstTinyMeta {
    fn from_table_data(file_id: u64, data: &[u8], is_table_meta_data: bool) -> Result<Self> {
        let data_len = data.len();
        let Some(footer_off) = data_len.checked_sub(SsTable::footer_size()) else {
            error!("SstTinyMeta: extract_footer: invalid file size";
                "file" => file_id, "data_len" => data_len, "footer_length" => SsTable::footer_size());
            return Err(Error::InvalidFileSize);
        };
        let footer_data = &data[footer_off..];
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        if !footer.is_match() {
            error!("SstTinyMeta: footer not match";
                "file" => file_id, "footer" => LogValue::value(&footer_data));
            debug_assert!(false);
            return Err(Error::CorruptedMetaPack(format!(
                "SstTinyMeta: footer not match: {}",
                file_id
            )));
        }

        let off = if is_table_meta_data {
            let Some(off) = footer.tiny_meta_offset().checked_sub(footer.meta_offset()) else {
                error!("SstTinyMeta: extract_tiny_meta: invalid footer";
                    "file" => file_id, "footer" => LogValue::value(&footer_data));
                debug_assert!(false);
                return Err(Error::CorruptedMetaPack(format!(
                    "SstTinyMeta: invalid footer: {}",
                    file_id
                )));
            };
            off as usize
        } else {
            0
        };

        if data_len < off {
            error!("SstTinyMeta: extract_tiny_meta: invalid data length";
                "file" => file_id, "data_len" => data_len, "off" => off);
            debug_assert!(false);
            return Err(Error::CorruptedMetaPack(format!(
                "SstTinyMeta: invalid data length: {}",
                file_id
            )));
        }

        let tiny_meta_data = &data[off..];
        Ok(Self {
            inner: TinyMeta {
                file_id,
                _reserved: 0,
                data: Bytes::copy_from_slice(tiny_meta_data),
            },
            footer,
        })
    }

    fn try_read(&self, off: u64, length: usize) -> Option<Bytes> {
        let tiny_meta_off = self.footer.tiny_meta_offset() as u64;
        if off >= tiny_meta_off && off + length as u64 <= self.file_size() {
            let start = (off - tiny_meta_off) as usize;
            Some(self.data.slice(start..start + length))
        } else {
            None
        }
    }

    pub fn get_footer_and_properties(&self) -> Result<(sstable::Footer, Bytes)> {
        let props_off = self.footer.properties_offset;
        let props_len = self.footer.properties_len(self.file_size() as usize);

        let Some(props_data) = self.try_read(props_off as u64, props_len) else {
            warn!("SstTinyMeta: get_properties_data: invalid properties range";
                "file_id" => self.file_id, "props_off" => props_off, "props_len" => props_len);
            debug_assert!(false);
            return Err(Error::CorruptedMetaPack(format!(
                "invalid properties range: off={} len={}",
                props_off, props_len
            )));
        };

        box_try!(validate_checksum(self.file_id, &props_data, &self.footer));
        Ok((self.footer, props_data))
    }

    #[inline]
    pub fn file_size(&self) -> u64 {
        self.footer.tiny_meta_offset() as u64 + self.inner.data.len() as u64
    }

    #[inline]
    pub fn meta_size(&self) -> u64 {
        self.file_size() - self.footer.meta_offset() as u64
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
        assert_eq!(buf.len(), cap);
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
    fn open_core(path: &Path, writable: bool) -> KvResult<(Self, u64 /* pack_size */)> {
        let start_time = Instant::now_coarse();

        let mut metas = HashMap::default();
        let mut f = OpenOptions::new()
            .read(true)
            .write(writable)
            .create(writable)
            .open(path)
            .ctx(format!("meta_reader.open.{}", path.display()))?;

        let mut buf = vec![];
        f.read_to_end(&mut buf).ctx("meta_reader.read")?;
        let mut slice: &[u8] = &buf;
        let pack_size = slice.remaining();

        if let Err(err) = MetaPackHeader::unmarshal(&mut slice) {
            if pack_size != 0 {
                warn!("TinyMetaReader: unmarshal header error: {:?}", err;
                    "pack_size" => pack_size);
                if writable {
                    f.set_len(0).ctx("meta_reader.truncate")?;
                }
            }

            if writable {
                let header = MetaPackHeader::default();
                let header_bytes = header.marshal();
                f.write_all(&header_bytes).ctx("meta_reader.write_header")?;
            }
            return Ok((ReaderCore::default(), pack_size as u64));
        }

        while slice.has_remaining() {
            let last_remaining = slice.remaining();
            let meta = match TinyMeta::unmarshal(&mut slice) {
                Ok(meta) => meta,
                Err(err) => {
                    // The last entry may be incomplete due to crash during writing.
                    let read_len = pack_size - last_remaining;
                    warn!(
                        "meta_reader.unmarshal error: {:?}, truncate len: {}",
                        err, read_len
                    );
                    if writable {
                        f.set_len(read_len as u64)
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
}

pub enum MetaPackTask {
    Pack(TinyMeta),
    Stop(Box<dyn FnOnce(Result<()>) + Send>),
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct MetaPackConfig {
    /// Whether to enable tables meta pack.
    ///
    /// When enabled, tables' tiny meta (footer + properties) will be packed
    /// into a single file to reduce the IOPS and increase the speed for
    /// kvengine startup.
    pub enable: bool,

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
            enable: false,
            max_pending: 1_000_000, // 100MB as each meta is about 100 bytes.
            try_compact_threshold: ReadableSize::mb(1),
            compact_ratio: 4.0,
        }
    }
}

pub struct MetaPacker {
    config: MetaPackConfig,
    path: PathBuf,
    worker_tx: Sender<MetaPackTask>,
    worker_rx: Option<Receiver<MetaPackTask>>,
    reader: Option<MetaPackReader>,
    init_metas_count: usize,
}

impl MetaPacker {
    pub fn stop(&self) {
        let (cb, rx) = paired_callback();
        if self.worker_tx.send(MetaPackTask::Stop(cb)).is_ok() {
            match rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    error!("MetaPacker stop error: {:?}", err);
                    debug_assert!(false);
                }
                Err(err) => {
                    warn!("MetaPacker stop callback recv error: {:?}", err);
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct MetaPackScheduler {
    tx: Sender<MetaPackTask>,
}

impl MetaPackScheduler {
    pub fn try_pack(&self, meta: TinyMeta) {
        if let Err(err) = self.tx.try_send(MetaPackTask::Pack(meta))
            && !err.is_disconnected()
        {
            warn!("MetaPacker pack request dropped: {:?}", err);
        }
    }
}

impl MetaPacker {
    pub fn new(path: PathBuf, config: MetaPackConfig) -> KvResult<Self> {
        let reader = MetaPackReader::open(&path, true)?;
        let init_metas_count = reader.len();
        let (tx, rx) = tikv_util::mpsc::bounded(config.max_pending);
        Ok(MetaPacker {
            config,
            path,
            worker_tx: tx,
            worker_rx: Some(rx),
            reader: Some(reader),
            init_metas_count,
        })
    }

    pub fn take_reader(&mut self) -> Option<MetaPackReader> {
        self.reader.take()
    }

    pub fn get_scheduler(&self) -> MetaPackScheduler {
        MetaPackScheduler {
            tx: self.worker_tx.clone(),
        }
    }

    pub fn start_worker(&mut self, kv: crate::Engine) -> KvResult<()> {
        if self.worker_rx.is_none() {
            // The worker has already started.
            return Ok(());
        }

        let f = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .ctx(format!("meta_worker.open.{}", self.path.display()))?;
        let writer = BufWriter::new(f);

        let mut worker = MetasPackWorker {
            config: self.config.clone(),
            path: self.path.clone(),
            rx: self.worker_rx.take().unwrap(),
            kv,
            writer: Some(writer),
            metas_count: self.init_metas_count,
            written_bytes: 0,
        };
        std::thread::Builder::new()
            .name("metas-packer".to_string())
            .spawn(move || {
                worker.run();
            })
            .unwrap();
        Ok(())
    }
}

struct MetasPackWorker {
    config: MetaPackConfig,
    path: PathBuf,
    rx: Receiver<MetaPackTask>,
    kv: crate::Engine,

    writer: Option<BufWriter<File>>,

    metas_count: usize,
    written_bytes: u64,
}

impl MetasPackWorker {
    fn run(&mut self) {
        while let Ok(task) = self.rx.recv() {
            match task {
                MetaPackTask::Pack(meta) => {
                    if let Err(err) = self.handle_pack(meta) {
                        error!("MetaPacker pack error: {:?}", err);
                        continue;
                    }

                    if self.written_bytes >= self.config.try_compact_threshold.0 {
                        self.written_bytes = 0;
                        self.try_compact();
                    }
                }
                MetaPackTask::Stop(cb) => {
                    let res = self.handle_stop();
                    cb(res);
                    return;
                }
            };
        }
    }

    fn handle_pack(&mut self, meta: TinyMeta) -> KvResult<()> {
        if let Some(writer) = self.writer.as_mut() {
            let data = box_try!(meta.marshal());
            writer.write_all(&data).ctx("handle_pack.write")?;

            self.written_bytes += data.len() as u64;
            self.metas_count += 1;
        }
        Ok(())
    }

    fn handle_stop(&mut self) -> Result<()> {
        if let Some(mut writer) = self.writer.take() {
            box_try!(writer.flush());
            box_try!(writer.get_ref().sync_data());

            info!("MetaPacker stopped");
        }
        Ok(())
    }

    fn try_compact(&mut self) {
        let exist_files = self.collect_exist_files();
        if (self.metas_count as f64) >= (exist_files.len() as f64) * self.config.compact_ratio {
            if let Err(err) = self.compact(exist_files) {
                warn!("MetaPacker compact error: {:?}", err);
            }
        }
    }

    fn compact(&mut self, exist_files: HashSet<u64>) -> KvResult<()> {
        let start_time = Instant::now_coarse();

        if let Some(writer) = self.writer.as_mut() {
            writer.flush().ctx("compact.writer_flush")?;
        } else {
            // Stopped.
            return Ok(());
        }

        let (reader, origin_pack_size) = box_try!(ReaderCore::open_core(&self.path, false));
        let origin_metas_count = reader.metas.len();

        let compact_path = self.path.with_extension("compact");
        let mut compact_writer = {
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&compact_path)
                .ctx(format!("compact.open_compact.{}", self.path.display()))?;
            BufWriter::new(f)
        };

        let mut new_metas_count = 0usize;
        let mut new_pack_size = 0u64;
        let mut drop_metas_count = 0usize;

        let header = MetaPackHeader::default();
        let header_bytes = header.marshal();
        new_pack_size += header_bytes.len() as u64;
        compact_writer
            .write_all(&header_bytes)
            .ctx("compact.write_header")?;

        for tiny_meta in reader.metas.values() {
            if exist_files.contains(&tiny_meta.file_id) {
                match tiny_meta.marshal() {
                    Ok(data) => {
                        compact_writer.write_all(&data).ctx("compact.write")?;

                        new_metas_count += 1;
                        new_pack_size += data.len() as u64;
                    }
                    Err(err) => {
                        warn!("MetaPacker: compact: marshal failed: {:?}", err;
                            "file" => tiny_meta.file_id);
                        debug_assert!(false);
                    }
                };
            } else {
                drop_metas_count += 1;
            }
        }

        compact_writer.flush().ctx("compact.flush")?;
        compact_writer
            .get_ref()
            .sync_data()
            .ctx("compact.sync_data")?;

        fs::rename(compact_path, &self.path).ctx("compact.rename")?;
        if let Some(parent) = self.path.parent() {
            file_system::sync_dir(parent).ctx("compact.sync_dir")?;
        }

        let f = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .ctx(format!("meta_worker.open.{}", self.path.display()))?;
        let writer = BufWriter::new(f);
        self.writer = Some(writer);
        self.metas_count = new_metas_count;

        info!("MetaPacker compacted";
            "exist_files" => exist_files.len(),
            "origin_metas" => origin_metas_count,
            "new_metas" => new_metas_count,
            "origin_pack_size" => origin_pack_size,
            "new_pack_size" => new_pack_size,
            "drop_metas" => drop_metas_count,
            "takes" => ?start_time.saturating_elapsed());

        Ok(())
    }

    fn collect_exist_files(&self) -> HashSet<u64> {
        let mut exist_files = HashSet::default();

        exist_files.extend(self.kv.get_files_in_blacklist().as_ref());

        let shard_id_vers = self.kv.get_all_shard_id_vers();
        for id_ver in shard_id_vers {
            let Some(shard) = self.kv.get_shard(id_ver.id) else {
                continue;
            };
            exist_files.extend(shard.get_all_sst_files());
            // TODO: Handle other file types.
        }

        exist_files
    }
}
