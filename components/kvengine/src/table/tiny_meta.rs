// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    fmt,
    fs::{File, OpenOptions},
    io::{BufWriter, Read, Write},
    ops,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::channel,
        Arc,
    },
};

use bytes::{Buf, BufMut, Bytes};
use collections::HashMap;
use log_wrappers::Value as LogValue;
use tikv_util::{
    box_try,
    mpsc::{paired_callback, Receiver, Sender},
    thd_name,
    time::Instant,
};

use crate::{
    dfs::FileType,
    error::{Error as KvError, Result as KvResult},
    table::{
        sstable,
        sstable::{validate_checksum, SsTable},
        Error, Result,
    },
    IoContext, Shard,
};

#[derive(Clone)]
pub struct TinyMeta {
    pub file_id: u64,
    pub data: Bytes, // Footer + properties.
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

    pub fn marshal(&self) -> Vec<u8> {
        let cap = 8 + 8 + self.data.len(); // file_id + data.len + data
        let mut buf = Vec::with_capacity(cap);
        buf.put_u64_le(self.file_id);
        buf.put_u64_le(self.data.len() as u64);
        buf.put_slice(&self.data);
        buf
    }

    pub fn unmarshal(buf: &mut &[u8]) -> Result<Self> {
        let expected_len = 8 + 8; // file_id + data.len
        if buf.remaining() < expected_len {
            return Err(Error::CorruptedMetaPack(format!(
                "length mismatch: {} < {}",
                buf.remaining(),
                expected_len
            )));
        }
        let file_id = buf.get_u64_le();
        let data_len = buf.get_u64_le() as usize;
        if buf.remaining() < data_len {
            return Err(Error::CorruptedMetaPack(format!(
                "data length mismatch: {} < {}",
                buf.remaining(),
                data_len
            )));
        }
        let data = Bytes::copy_from_slice(&buf[..data_len]);
        buf.advance(data_len);
        Ok(TinyMeta { file_id, data })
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
                "{} SstTinyMeta: footer not match",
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

const META_PACK_V1: u8 = 1;
const META_PACK_HEADER_LEN: usize = 64;

pub struct MetaPackHeader {
    pub version: u8,
    pub reserved: [u8; 63],
}

impl Default for MetaPackHeader {
    fn default() -> Self {
        MetaPackHeader {
            version: META_PACK_V1,
            reserved: [0; 63],
        }
    }
}

impl MetaPackHeader {
    fn marshal(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(META_PACK_HEADER_LEN);
        buf.put_u8(self.version);
        buf.put_slice(&self.reserved);
        buf
    }

    fn unmarshal(buf: &mut &[u8]) -> Result<Self> {
        if buf.remaining() < META_PACK_HEADER_LEN {
            return Err(Error::CorruptedMetaPack(format!(
                "header length mismatch: {} < {}",
                buf.remaining(),
                META_PACK_HEADER_LEN
            )));
        }

        let version = buf.get_u8();
        if version != META_PACK_V1 {
            return Err(Error::CorruptedMetaPack(format!(
                "unsupported meta pack version: {}",
                version
            )));
        }

        let mut reserved = [0; 63];
        buf.copy_to_slice(&mut reserved);
        Ok(MetaPackHeader { version, reserved })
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
    pub fn open(path: &Path) -> KvResult<Self> {
        let start_time = Instant::now_coarse();

        let mut metas = HashMap::default();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)
            .ctx(format!("meta_reader.open.{}", path.display()))?;

        let mut buf = vec![];
        f.read_to_end(&mut buf).ctx("meta_reader.read")?;
        let mut slice: &[u8] = &buf;
        let total_len = slice.remaining();

        if let Err(err) = MetaPackHeader::unmarshal(&mut slice) {
            if total_len != 0 {
                warn!("TinyMetaReader: unmarshal header error: {:?}", err);
                f.set_len(0).ctx("meta_reader.truncate")?;
            }

            let header = MetaPackHeader::default();
            let header_bytes = header.marshal();
            f.write_all(&header_bytes).ctx("meta_reader.write_header")?;
            return Ok(MetaPackReader::default());
        }

        while slice.has_remaining() {
            let last_remaining = slice.remaining();
            let meta = match TinyMeta::unmarshal(&mut slice) {
                Ok(meta) => meta,
                Err(err) => {
                    // The last entry may be incomplete due to crash during writing.
                    let read_len = total_len - last_remaining;
                    warn!(
                        "meta_reader.unmarshal error: {:?}, truncate len: {}",
                        err, read_len
                    );
                    f.set_len(read_len as u64)
                        .ctx("meta_reader.truncate_incomplete")?;
                    break;
                }
            };
            metas.insert(meta.file_id, meta);
        }

        info!("TinyMetaReader: load pack";
            "metas" => metas.len(), "pack_size" => buf.len(),
            "takes" => ?start_time.saturating_elapsed());

        let core = ReaderCore { metas };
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
    pub fn get(&self, file_id: u64) -> Option<TinyMeta> {
        self.metas.get(&file_id).cloned()
    }
}

pub enum MetaPackTask {
    Pack(TinyMeta),
    Stop(Box<dyn FnOnce(Result<()>) + Send>),
}

pub struct MetaPacker {
    path: PathBuf,
    tx: Sender<MetaPackTask>,
    rx: Option<Receiver<MetaPackTask>>,
    reader: MetaPackReader,
}

#[derive(Clone)]
pub struct MetaPackScheduler {
    tx: Sender<MetaPackTask>,
}

impl MetaPackScheduler {
    pub fn pack(&self, meta: TinyMeta) {
        if let Err(err) = self.tx.send(MetaPackTask::Pack(meta)) {
            warn!("MetaPacker pack request dropped: {:?}", err);
        }
    }

    pub fn stop(&self) {
        let (cb, rx) = paired_callback();
        if self.tx.send(MetaPackTask::Stop(cb)).is_ok() {
            let _ = rx.recv();
        }
    }
}

impl MetaPacker {
    pub fn new(path: PathBuf, channel_cap: usize) -> KvResult<Self> {
        let reader = MetaPackReader::open(&path)?;
        let (tx, rx) = tikv_util::mpsc::bounded(channel_cap);
        Ok(MetaPacker {
            path,
            tx,
            rx: Some(rx),
            reader,
        })
    }

    pub fn get_reader(&self) -> MetaPackReader {
        self.reader.clone()
    }

    pub fn get_scheduler(&self) -> MetaPackScheduler {
        MetaPackScheduler {
            tx: self.tx.clone(),
        }
    }

    pub fn start_worker(&mut self, kv: crate::Engine) -> KvResult<()> {
        if self.rx.is_none() {
            // The worker has already started.
            return Ok(());
        }

        let f = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .ctx(format!("meta_worker.open.{}", self.path.display()))?;
        let writer = BufWriter::new(f);

        let mut worker = MetasPackWorker {
            path: self.path.clone(),
            writer: Some(writer),
            rx: self.rx.take().unwrap(),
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
    path: PathBuf,
    writer: Option<BufWriter<File>>,
    rx: Receiver<MetaPackTask>,
}

impl MetasPackWorker {
    fn run(&mut self) {
        while let Ok(task) = self.rx.recv() {
            match task {
                MetaPackTask::Pack(meta) => {
                    if let Err(err) = self.handle_pack(meta) {
                        error!("MetaPacker pack error: {:?}", err);
                    }
                }
                MetaPackTask::Stop(cb) => {
                    let res = self.handle_stop();
                    if let Err(e) = &res {
                        error!("MetaPacker stop error: {:?}", e);
                    }
                    cb(res);
                    info!("MetaPacker stopped");
                    return;
                }
            };
        }
    }

    fn handle_pack(&mut self, meta: TinyMeta) -> KvResult<()> {
        if let Some(writer) = self.writer.as_mut() {
            let buf = meta.marshal();
            writer.write_all(&buf).ctx("handle_pack.write")?;
        }
        Ok(())
    }

    fn handle_stop(&mut self) -> Result<()> {
        if let Some(mut writer) = self.writer.take() {
            box_try!(writer.flush());
            box_try!(writer.get_mut().sync_data())
        }
        Ok(())
    }
}
