// Copyright 2025 PingCAP, Inc.

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::{
    convert::{TryFrom, TryInto},
    fmt, fs,
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write},
    ops,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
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
    metrics::{META_PACK_ACTION_COUNTER_VEC, META_PACKER_METAS_COUNT, META_PACKER_PENDING_BYTES},
    table::{
        Error, Result, sstable,
        sstable::{SsTable, validate_checksum},
    },
};

const FORCE_COMPACT_WRITTEN_BYTES: u64 = 100 * 1024 * 1024; // 100MB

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
    fn encoded_len(&self) -> Result<usize> {
        let offsets_len = self.segment_offsets.as_ref().map_or(0, Vec::len);
        u32::try_from(self.footer_and_properties.len()).map_err(|_| {
            Error::CorruptedMetaPack("footer and properties are too large".to_owned())
        })?;
        u32::try_from(offsets_len)
            .map_err(|_| Error::CorruptedMetaPack("too many segment offsets".to_owned()))?;
        let offsets_bytes = offsets_len
            .checked_mul(U32_SIZE)
            .ok_or_else(|| Error::CorruptedMetaPack("segment offset size overflow".to_owned()))?;
        (U64_SIZE + U8_SIZE + U32_SIZE)
            .checked_add(self.footer_and_properties.len())
            .and_then(|size| {
                self.segment_offsets
                    .is_some()
                    .then_some(offsets_bytes)
                    .map_or(Some(size), |offsets_bytes| {
                        size.checked_add(U32_SIZE)
                            .and_then(|size| size.checked_add(offsets_bytes))
                    })
            })
            .ok_or_else(|| Error::CorruptedMetaPack("encoded record size overflow".to_owned()))
    }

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

    pub fn marshal(&self) -> Result<Vec<u8>> {
        let include_segment_offsets = self.segment_offsets.is_some();
        let flag = if include_segment_offsets {
            TinyMetaFlags::SEGMENT_OFFSETS
        } else {
            Default::default()
        };

        // file_id + flag + footer_and_properties.len + footer_and_properties +
        // [segment_offsets.len + segment_offsets]
        let cap = self.encoded_len()?;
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
        Ok(buf)
    }

    pub fn unmarshal(buf: &mut &[u8]) -> Result<Self> {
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
        let footer_and_properties = Bytes::copy_from_slice(&buf[..footer_and_properties_len]);
        buf.advance(footer_and_properties_len);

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
            let mut segment_offsets = Vec::with_capacity(segment_offsets_len);
            for _ in 0..segment_offsets_len {
                segment_offsets.push(buf.get_u32_le());
            }
            Some(segment_offsets)
        };

        Ok(TinyMeta {
            file_id,
            footer_and_properties,
            segment_offsets,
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

    fn try_read(&self, off: u64, length: usize) -> Option<Bytes> {
        let tiny_meta_off = self.footer.tiny_meta_offset() as u64;
        let end = off.checked_add(u64::try_from(length).ok()?)?;
        let file_size = u64::try_from(self.checked_file_size().ok()?).ok()?;
        if off < tiny_meta_off || end > file_size {
            None
        } else {
            let start = usize::try_from(off - tiny_meta_off).ok()?;
            let end = start.checked_add(length)?;
            Some(self.footer_and_properties.slice(start..end))
        }
    }

    pub fn get_footer_and_properties(&self) -> Result<(sstable::Footer, Bytes)> {
        let file_size = self.checked_file_size()?;
        self.footer
            .validate_offsets(file_size)
            .map_err(|err| Error::CorruptedMetaPack(err.to_string()))?;
        let props_off = self.footer.properties_offset;
        let props_len = self.footer.properties_len(file_size);

        let Some(props_data) = self.try_read(props_off as u64, props_len) else {
            warn!("SstTinyMeta: get_properties_data: invalid properties range";
                "file_id" => self.file_id, "props_off" => props_off, "props_len" => props_len);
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
    fn open_core(path: &Path, writable: bool) -> KvResult<(Self, u64 /* pack_size */)> {
        Self::open_core_impl(path, writable, None)
    }

    #[cfg(test)]
    fn open_core_with_reader(
        path: &Path,
        writable: bool,
        reader: &mut dyn Read,
    ) -> KvResult<(Self, u64 /* pack_size */)> {
        Self::open_core_impl(path, writable, Some(reader))
    }

    fn open_core_impl(
        path: &Path,
        writable: bool,
        injected_reader: Option<&mut dyn Read>,
    ) -> KvResult<(Self, u64 /* pack_size */)> {
        let start_time = Instant::now_coarse();
        let mut file = open_pack_file(path, writable, writable, false, false)
            .map_err(PackFileOpenError::into_error)?;
        let pack_size = file.metadata().ctx("meta_reader.metadata")?.len();
        let mut reader: Box<dyn Read + '_> = match injected_reader {
            Some(reader) => Box::new(reader),
            None => Box::new(BufReader::new(&file)),
        };
        let header_len = match read_pack_header(&mut reader, pack_size) {
            Ok(header_len) => header_len,
            Err(PackParseError::Corrupted(err)) => {
                drop(reader);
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
                    return Ok((ReaderCore::default(), header_bytes.len() as u64));
                }
                return Ok((ReaderCore::default(), pack_size));
            }
            Err(PackParseError::Io(err)) => {
                return Err(crate::error::Error::Io {
                    err,
                    ctx: "meta_reader.read_header".to_owned(),
                });
            }
        };

        let mut metas = HashMap::default();
        let mut effective_pack_size = pack_size;
        let mut consumed = header_len;
        while consumed < pack_size {
            let record_start = consumed;
            let meta = match read_tiny_meta(&mut reader, &mut consumed, pack_size) {
                Ok(meta) => meta,
                Err(PackParseError::Corrupted(err)) => {
                    drop(reader);
                    warn!(
                        "meta_reader.unmarshal error: {:?}, truncate len: {}",
                        err, record_start
                    );
                    if writable {
                        file.set_len(record_start)
                            .ctx("meta_reader.truncate_incomplete")?;
                        effective_pack_size = record_start;
                    }
                    break;
                }
                Err(PackParseError::Io(err)) => {
                    return Err(crate::error::Error::Io {
                        err,
                        ctx: "meta_reader.read_record".to_owned(),
                    });
                }
            };
            metas.insert(meta.file_id, meta);
        }

        info!("TinyMetaReader: load pack";
            "metas" => metas.len(), "pack_size" => pack_size,
            "takes" => ?start_time.saturating_elapsed());

        Ok((ReaderCore { metas }, effective_pack_size))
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

enum PackParseError {
    Corrupted(Error),
    Io(std::io::Error),
}

fn read_exact_or_eof(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<bool> {
    let mut read = 0;
    while read < buf.len() {
        match reader.read(&mut buf[read..]) {
            Ok(0) if read == 0 => return Ok(false),
            Ok(0) => return Err(std::io::Error::from(ErrorKind::UnexpectedEof)),
            Ok(count) => read += count,
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

fn read_pack_header(
    reader: &mut impl Read,
    pack_size: u64,
) -> std::result::Result<u64, PackParseError> {
    let mut length_bytes = [0; U32_SIZE];
    let has_header =
        read_exact_or_eof(reader, &mut length_bytes).map_err(|err| match err.kind() {
            ErrorKind::UnexpectedEof => PackParseError::Corrupted(Error::CorruptedMetaPack(
                "incomplete header length".to_owned(),
            )),
            _ => PackParseError::Io(err),
        })?;
    if !has_header {
        return Err(PackParseError::Corrupted(Error::CorruptedMetaPack(
            "missing header".to_owned(),
        )));
    }
    let header_len = u32::from_le_bytes(length_bytes) as u64;
    let total_len = U32_SIZE as u64 + header_len;
    if total_len > pack_size {
        return Err(PackParseError::Corrupted(Error::CorruptedMetaPack(
            format!("header data length mismatch: {} < {}", pack_size, total_len),
        )));
    }
    let mut header_bytes = vec![0; total_len as usize];
    header_bytes[..U32_SIZE].copy_from_slice(&length_bytes);
    read_exact_or_eof(reader, &mut header_bytes[U32_SIZE..]).map_err(PackParseError::Io)?;
    let mut slice = header_bytes.as_slice();
    MetaPackHeader::unmarshal(&mut slice).map_err(PackParseError::Corrupted)?;
    Ok(total_len)
}

fn read_tiny_meta(
    reader: &mut impl Read,
    consumed: &mut u64,
    pack_size: u64,
) -> std::result::Result<TinyMeta, PackParseError> {
    const RECORD_HEADER_SIZE: usize = U64_SIZE + U8_SIZE + U32_SIZE;
    let mut record_header = [0; RECORD_HEADER_SIZE];
    let has_record =
        read_exact_or_eof(reader, &mut record_header).map_err(|err| match err.kind() {
            ErrorKind::UnexpectedEof => PackParseError::Corrupted(Error::CorruptedMetaPack(
                "incomplete record header".to_owned(),
            )),
            _ => PackParseError::Io(err),
        })?;
    if !has_record {
        return Err(PackParseError::Corrupted(Error::CorruptedMetaPack(
            "record disappeared while reading".to_owned(),
        )));
    }
    *consumed += RECORD_HEADER_SIZE as u64;
    let mut header_slice = record_header.as_slice();
    let file_id = header_slice.get_u64_le();
    let flags = TinyMetaFlags::from_bits(header_slice.get_u8()).ok_or_else(|| {
        PackParseError::Corrupted(Error::CorruptedMetaPack("unknown record flags".to_owned()))
    })?;
    let data_len = header_slice.get_u32_le() as u64;
    if data_len > pack_size.saturating_sub(*consumed) {
        return Err(PackParseError::Corrupted(Error::CorruptedMetaPack(
            "incomplete record data".to_owned(),
        )));
    }
    let mut data = vec![0; data_len as usize];
    read_exact_or_eof(reader, &mut data).map_err(PackParseError::Io)?;
    *consumed += data_len;

    let segment_offsets = if flags.contains(TinyMetaFlags::SEGMENT_OFFSETS) {
        let mut count_bytes = [0; U32_SIZE];
        read_exact_or_eof(reader, &mut count_bytes).map_err(|err| match err.kind() {
            ErrorKind::UnexpectedEof => PackParseError::Corrupted(Error::CorruptedMetaPack(
                "incomplete segment offset count".to_owned(),
            )),
            _ => PackParseError::Io(err),
        })?;
        *consumed += U32_SIZE as u64;
        let count = u32::from_le_bytes(count_bytes) as usize;
        let bytes_len = count.checked_mul(U32_SIZE).ok_or_else(|| {
            PackParseError::Corrupted(Error::CorruptedMetaPack(
                "segment offset byte size overflow".to_owned(),
            ))
        })?;
        if bytes_len as u64 > pack_size.saturating_sub(*consumed) {
            return Err(PackParseError::Corrupted(Error::CorruptedMetaPack(
                "incomplete segment offsets".to_owned(),
            )));
        }
        let mut offsets = Vec::with_capacity(count);
        let mut offset_bytes = [0; U32_SIZE];
        for _ in 0..count {
            read_exact_or_eof(reader, &mut offset_bytes).map_err(PackParseError::Io)?;
            offsets.push(u32::from_le_bytes(offset_bytes));
        }
        *consumed += bytes_len as u64;
        Some(offsets)
    } else {
        None
    };
    Ok(TinyMeta {
        file_id,
        footer_and_properties: Bytes::from(data),
        segment_offsets,
    })
}

enum PackFileOpenError {
    Unsafe(crate::error::Error),
    Io(crate::error::Error),
}

impl PackFileOpenError {
    fn into_error(self) -> crate::error::Error {
        match self {
            Self::Unsafe(source) | Self::Io(source) => source,
        }
    }
}

fn open_pack_file(
    path: &Path,
    writable: bool,
    create: bool,
    append: bool,
    create_new: bool,
) -> std::result::Result<File, PackFileOpenError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.file_type().is_file() => {
            return Err(PackFileOpenError::Unsafe(
                Error::CorruptedMetaPack(format!(
                    "meta pack is not a regular file: {}",
                    path.display()
                ))
                .into(),
            ));
        }
        #[cfg(unix)]
        Ok(metadata) if metadata.nlink() != 1 => {
            return Err(PackFileOpenError::Unsafe(
                Error::CorruptedMetaPack(format!(
                    "meta pack link count is {}: {}",
                    metadata.nlink(),
                    path.display()
                ))
                .into(),
            ));
        }
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(PackFileOpenError::Io(crate::error::Error::Io {
                err,
                ctx: format!("meta_pack.symlink_metadata.{}", path.display()),
            }));
        }
    }
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(writable)
        .create(create)
        .append(append)
        .create_new(create_new);
    #[cfg(unix)]
    options
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .mode(0o600);
    let file = options.open(path).map_err(|io_error| {
        let error = crate::error::Error::Io {
            err: io_error,
            ctx: format!("meta_pack.open.{}", path.display()),
        };
        #[cfg(unix)]
        if matches!(
            &error,
            crate::error::Error::Io { err, .. } if err.raw_os_error() == Some(libc::ELOOP)
        ) {
            return PackFileOpenError::Unsafe(error);
        }
        PackFileOpenError::Io(error)
    })?;
    let metadata = file
        .metadata()
        .ctx("meta_pack.metadata")
        .map_err(PackFileOpenError::Io)?;
    if !metadata.file_type().is_file() {
        return Err(PackFileOpenError::Unsafe(
            Error::CorruptedMetaPack(format!(
                "meta pack is not a regular file: {}",
                path.display()
            ))
            .into(),
        ));
    }
    #[cfg(unix)]
    if metadata.nlink() != 1 {
        return Err(PackFileOpenError::Unsafe(
            Error::CorruptedMetaPack(format!(
                "meta pack link count is {}: {}",
                metadata.nlink(),
                path.display()
            ))
            .into(),
        ));
    }
    Ok(file)
}

enum MetaPackTask {
    Pack(TinyMeta, PendingBytesPermit),
    Stop(Box<dyn FnOnce(Result<()>) + Send>),
}

struct PendingBytes {
    used: AtomicU64,
    limit: u64,
}

impl PendingBytes {
    fn try_acquire(self: &Arc<Self>, bytes: u64) -> Option<PendingBytesPermit> {
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let next = used.checked_add(bytes)?;
            if next > self.limit {
                return None;
            }
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => {
                    META_PACKER_PENDING_BYTES.add(bytes as i64);
                    return Some(PendingBytesPermit {
                        owner: Arc::clone(self),
                        bytes,
                    });
                }
                Err(current) => used = current,
            }
        }
    }
}

struct PendingBytesPermit {
    owner: Arc<PendingBytes>,
    bytes: u64,
}

impl Drop for PendingBytesPermit {
    fn drop(&mut self) {
        self.owner.used.fetch_sub(self.bytes, Ordering::AcqRel);
        META_PACKER_PENDING_BYTES.sub(self.bytes as i64);
    }
}

struct SchedulerState {
    registrations: AtomicUsize,
    pending_bytes: Arc<PendingBytes>,
    dropped_count: AtomicU64,
}

struct InFlightGuard<'a>(&'a AtomicUsize);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

const SCHEDULER_CLOSED: usize = 1 << (usize::BITS - 1);
const SCHEDULER_IN_FLIGHT_MASK: usize = !SCHEDULER_CLOSED;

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

    /// Maximum encoded bytes queued for the writer.
    pub max_pending_bytes: ReadableSize,
}

impl Default for MetaPackConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_pending: 1_000_000, // 100MB as each meta is about 100 bytes.
            try_compact_threshold: ReadableSize::mb(1),
            compact_ratio: 4.0,
            max_pending_bytes: ReadableSize::mb(128),
        }
    }
}

impl MetaPackConfig {
    /// Validates the pending encoded-byte budget shared by every MetaPack
    /// owner.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.max_pending_bytes.0 == 0 {
            return Err("meta-pack.max-pending-bytes must be positive".to_owned());
        }
        Ok(())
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
    worker_running: AtomicBool,
    #[cfg(test)]
    compaction_failure: Option<CompactionFailure>,
    #[cfg(test)]
    append_prefix_failure: Option<usize>,
    #[cfg(test)]
    stop_failure: bool,
    #[cfg(test)]
    compaction_attempts: Arc<AtomicUsize>,
}

impl MetaPacker {
    pub fn stop(&self) {
        self.scheduler_state.close_and_wait_for_inflight();
        fail::fail_point!("meta_packer::stop_after_producer_fence");
        if !self.worker_running.swap(false, Ordering::AcqRel) {
            self.drain_unstarted_tasks();
            return;
        }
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
        if self.worker_running.load(Ordering::Acquire) {
            return;
        }
        self.scheduler_state.close_and_wait_for_inflight();
        self.drain_unstarted_tasks();
    }
}

#[derive(Clone)]
pub struct MetaPackScheduler {
    tx: Sender<MetaPackTask>,
    state: Arc<SchedulerState>,
}

impl MetaPackScheduler {
    pub fn try_pack(&self, meta: TinyMeta) -> bool {
        self.try_pack_impl(meta, || {})
    }

    fn try_pack_impl(&self, meta: TinyMeta, accepted: impl FnOnce()) -> bool {
        let Some(_in_flight) = self.state.try_register() else {
            return false;
        };
        let Ok(encoded_len) = meta.encoded_len() else {
            return false;
        };
        let Some(permit) = self.state.pending_bytes.try_acquire(encoded_len as u64) else {
            META_PACK_ACTION_COUNTER_VEC.pending_byte_drop.inc();
            return false;
        };
        accepted();
        match self.tx.try_send(MetaPackTask::Pack(meta, permit)) {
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

    pub fn close_and_wait_for_inflight(&self) {
        self.state.close_and_wait_for_inflight();
    }
}

impl SchedulerState {
    fn try_register(&self) -> Option<InFlightGuard<'_>> {
        self.try_register_with(|| {})
    }

    fn try_register_with(&self, before_first_cas: impl FnOnce()) -> Option<InFlightGuard<'_>> {
        let mut state = self.registrations.load(Ordering::Acquire);
        if state & SCHEDULER_CLOSED != 0 {
            return None;
        }
        before_first_cas();
        loop {
            if state & SCHEDULER_CLOSED != 0 {
                return None;
            }
            let in_flight = state & SCHEDULER_IN_FLIGHT_MASK;
            if in_flight == SCHEDULER_IN_FLIGHT_MASK {
                return None;
            }
            match self.registrations.compare_exchange_weak(
                state,
                state + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(InFlightGuard(&self.registrations)),
                Err(current) => state = current,
            }
        }
    }

    fn close_and_wait_for_inflight(&self) {
        self.registrations
            .fetch_or(SCHEDULER_CLOSED, Ordering::AcqRel);
        while self.registrations.load(Ordering::Acquire) & SCHEDULER_IN_FLIGHT_MASK != 0 {
            std::thread::yield_now();
        }
    }
}

impl MetaPacker {
    pub fn new(path: PathBuf, config: MetaPackConfig) -> KvResult<Self> {
        fail::fail_point!("meta_packer::open", |_| Err(Error::Other(
            "injected MetaPacker open failure".to_owned()
        )
        .into()));
        config
            .validate()
            .map_err(|reason| Error::CorruptedMetaPack(reason))?;
        let (reader_core, _) = ReaderCore::open_core(&path, true)?;
        let reader = MetaPackReader {
            core: Arc::new(reader_core),
        };
        let init_metas_count = reader.len();
        let (tx, rx) = tikv_util::mpsc::bounded(config.max_pending);
        let scheduler_state = Arc::new(SchedulerState {
            registrations: AtomicUsize::new(0),
            pending_bytes: Arc::new(PendingBytes {
                used: AtomicU64::new(0),
                limit: config.max_pending_bytes.0,
            }),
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
            worker_running: AtomicBool::new(false),
            #[cfg(test)]
            compaction_failure: None,
            #[cfg(test)]
            append_prefix_failure: None,
            #[cfg(test)]
            stop_failure: false,
            #[cfg(test)]
            compaction_attempts: Arc::new(AtomicUsize::new(0)),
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

    #[cfg(test)]
    fn set_compaction_failure(&mut self, failure: CompactionFailure) {
        self.compaction_failure = Some(failure);
    }

    #[cfg(test)]
    fn set_append_prefix_failure(&mut self, prefix_len: usize) {
        self.append_prefix_failure = Some(prefix_len);
    }

    #[cfg(test)]
    fn set_stop_failure(&mut self) {
        self.stop_failure = true;
    }

    pub fn start_worker(&mut self, kv: crate::Engine) -> KvResult<()> {
        fail::fail_point!("meta_packer::worker_spawn", |_| Err(Error::Other(
            "injected MetaPacker worker spawn failure".to_owned()
        )
        .into()));
        self.start_worker_with(kv, |mut worker| {
            std::thread::Builder::new()
                .name("meta-packer".to_string())
                .spawn_wrapper(move || worker.run())
                .map(|_| ())
        })
    }

    fn start_worker_with(
        &mut self,
        kv: crate::Engine,
        spawn: impl FnOnce(MetaPackWorker) -> std::io::Result<()>,
    ) -> KvResult<()> {
        if self.worker_rx.is_none() {
            // The worker has already started.
            return Ok(());
        }

        fail::fail_point!("meta_packer::append_open", |_| Err(Error::Other(
            "injected MetaPacker append open failure".to_owned()
        )
        .into()));
        let f = open_pack_file(&self.path, true, false, true, false)
            .map_err(PackFileOpenError::into_error)?;
        let writer = BufWriter::new(f);

        let worker = MetaPackWorker {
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
            compaction_failure: self.compaction_failure,
            #[cfg(test)]
            append_prefix_failure: self.append_prefix_failure,
            #[cfg(test)]
            stop_failure: self.stop_failure,
            #[cfg(test)]
            compaction_attempts: Arc::clone(&self.compaction_attempts),
        };
        spawn(worker).ctx("meta_worker.spawn")?;
        self.worker_running.store(true, Ordering::Release);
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
    compaction_failure: Option<CompactionFailure>,
    #[cfg(test)]
    append_prefix_failure: Option<usize>,
    #[cfg(test)]
    stop_failure: bool,
    #[cfg(test)]
    compaction_attempts: Arc<AtomicUsize>,
}

impl Drop for MetaPackWorker {
    fn drop(&mut self) {
        while self.rx.try_recv().is_ok() {}
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum CompactionFailure {
    BeforeFlush,
    BeforeSync,
    BeforeRename,
    AfterRename,
}

enum AppendOutcome {
    Appended,
    ReadOnly,
}

#[derive(Default)]
struct ExistedFiles {
    sst_files: HashSet<u64>,
    sst_ia_files: HashSet<u64>,
    blacklist: HashSet<u64>,
}

impl ExistedFiles {
    fn len(&self) -> usize {
        self.sst_files.len() + self.sst_ia_files.len() + self.blacklist.len()
    }

    fn contains(&self, tiny_meta: &TinyMeta) -> bool {
        let file_id = tiny_meta.file_id;
        if self.blacklist.contains(&file_id) {
            return true;
        }
        if tiny_meta.segment_offsets.is_some() {
            self.sst_ia_files.contains(&file_id)
        } else {
            self.sst_files.contains(&file_id)
        }
    }
}

impl MetaPackWorker {
    fn run(&mut self) {
        self.refresh_metrics();

        while let Ok(task) = self.rx.recv() {
            match task {
                MetaPackTask::Pack(meta, _permit) => match self.handle_pack(meta) {
                    Ok(AppendOutcome::Appended) => self.try_compact(),
                    Ok(AppendOutcome::ReadOnly) => {}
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

    fn handle_pack(&mut self, meta: TinyMeta) -> KvResult<AppendOutcome> {
        if self.read_only {
            return Ok(AppendOutcome::ReadOnly);
        }
        let data = box_try!(meta.marshal());
        let data_len = data.len() as u64;
        let Some(writer) = self.writer.as_mut() else {
            return Ok(AppendOutcome::ReadOnly);
        };
        self.written_bytes_after_try_compact = self
            .written_bytes_after_try_compact
            .saturating_add(data_len);
        #[cfg(test)]
        if let Some(prefix_len) = self.append_prefix_failure.take() {
            writer
                .write_all(&data[..prefix_len.min(data.len())])
                .ctx("handle_pack.write_prefix")?;
            self.transition_read_only();
            self.refresh_metrics();
            return Err(Error::Other("injected append prefix failure".to_owned()).into());
        }
        if let Err(err) = writer.write_all(&data).ctx("handle_pack.write") {
            self.transition_read_only();
            self.refresh_metrics();
            return Err(err);
        }
        self.metas_count += 1;
        self.refresh_metrics();
        META_PACK_ACTION_COUNTER_VEC.pack.inc();
        Ok(AppendOutcome::Appended)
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
            if self.stop_failure {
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

    fn compact(&mut self, exist_files: ExistedFiles) -> KvResult<()> {
        fail::fail_point!("meta_packer::compact", |_| Err(Error::Other(
            "injected MetaPacker compaction failure".to_owned()
        )
        .into()));
        #[cfg(test)]
        self.compaction_attempts.fetch_add(1, Ordering::Relaxed);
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
        remove_stale_compact_file(&compact_path)?;
        let mut compact_writer = {
            let f = open_pack_file(&compact_path, true, false, false, true)
                .map_err(PackFileOpenError::into_error)?;
            BufWriter::new(f)
        };
        let mut cleanup = CompactFileCleanup::new(compact_path.clone());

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
            if exist_files.contains(tiny_meta) {
                let data = box_try!(tiny_meta.marshal());
                new_pack_size = new_pack_size
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| {
                        Error::CorruptedMetaPack("compacted pack size overflow".to_owned())
                    })?;
                compact_writer.write_all(&data).ctx("compact.write")?;
                new_metas_count += 1;
            } else {
                drop_metas_count += 1;
            }
        }

        #[cfg(test)]
        if self.compaction_failure == Some(CompactionFailure::BeforeFlush) {
            return Err(Error::Other("injected pre-flush compaction failure".to_owned()).into());
        }
        compact_writer.flush().ctx("compact.flush")?;
        #[cfg(test)]
        if self.compaction_failure == Some(CompactionFailure::BeforeSync) {
            return Err(Error::Other("injected pre-sync compaction failure".to_owned()).into());
        }
        compact_writer
            .get_ref()
            .sync_data()
            .ctx("compact.sync_data")?;

        #[cfg(test)]
        if self.compaction_failure == Some(CompactionFailure::BeforeRename) {
            return Err(Error::Other("injected pre-rename compaction failure".to_owned()).into());
        }

        fs::rename(&compact_path, &self.path).ctx("compact.rename")?;
        cleanup.commit();
        self.writer = Some(compact_writer);
        self.metas_count = new_metas_count;
        #[cfg(test)]
        if self.compaction_failure == Some(CompactionFailure::AfterRename) {
            self.transition_read_only();
            return Err(Error::Other("injected post-rename compaction failure".to_owned()).into());
        }
        if let Some(parent) = self.path.parent() {
            if let Err(err) = file_system::sync_dir(parent).ctx("compact.sync_dir") {
                self.transition_read_only();
                return Err(err);
            }
        }

        self.refresh_metrics();
        META_PACK_ACTION_COUNTER_VEC.compact.inc();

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

    fn collect_exist_files(&self) -> ExistedFiles {
        let mut exist_files = ExistedFiles::default();

        let blacklist = self.kv.get_files_in_blacklist();
        exist_files.blacklist.extend(blacklist.as_ref());

        let shard_id_vers = self.kv.get_all_shard_id_vers();
        for id_ver in shard_id_vers {
            let Some(shard) = self.kv.get_shard(id_ver.id) else {
                continue;
            };
            let (local_files, ia_files) = shard.get_local_sst_files();
            exist_files.sst_files.extend(local_files);
            exist_files.sst_ia_files.extend(ia_files);
            // TODO: Handle other file types.
        }

        exist_files
    }

    fn refresh_metrics(&self) {
        META_PACKER_METAS_COUNT.set(self.metas_count as i64);
    }
}

struct CompactFileCleanup {
    path: PathBuf,
    committed: bool,
}

impl CompactFileCleanup {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for CompactFileCleanup {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn remove_stale_compact_file(path: &Path) -> KvResult<()> {
    match open_pack_file(path, false, false, false, false) {
        Ok(file) => {
            drop(file);
            fs::remove_file(path).ctx("compact.remove_stale")?;
        }
        Err(PackFileOpenError::Io(crate::error::Error::Io { err, .. }))
            if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err.into_error()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        ops::Deref,
        sync::{Arc, Barrier},
    };

    use bytes::Bytes;
    use rand::prelude::*;
    use schema::schema::{StorageClass, StorageClassSpec};
    use tempfile::TempDir;

    use super::*;
    use crate::{
        STORAGE_CLASS_KEY, ShardCf, ShardCfBuilder, ShardDataBuilder,
        ia::{ia_file::IaFile, manager::IaManager, util::IaManagerOptionsBuilder},
        table::{
            ChecksumType, InnerKey, NO_COMPRESSION, Value,
            file::InMemFile,
            sstable::{
                BlockCache, SsTable,
                builder::{FOOTER_SIZE, Footer, MAGIC_NUMBER, TABLE_FORMAT_V1},
            },
        },
    };

    struct ErrorAfter<'a> {
        bytes: &'a [u8],
        position: usize,
        fail_at: usize,
    }

    impl Read for ErrorAfter<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.position >= self.fail_at {
                return Err(io::Error::other("injected read failure"));
            }
            let count = buf
                .len()
                .min(self.fail_at - self.position)
                .min(self.bytes.len() - self.position);
            buf[..count].copy_from_slice(&self.bytes[self.position..self.position + count]);
            self.position += count;
            Ok(count)
        }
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
    fn test_sst_tiny_meta_try_read() {
        let file_id = 77777;
        let tiny_meta = make_tiny_meta(file_id, 20);
        let sst_meta = SstTinyMeta::try_from(tiny_meta).expect("Should convert");

        // Test try_read with valid offset (within tiny meta range)
        let props_off = sst_meta.footer.properties_offset as u64;
        let props_len = sst_meta
            .footer
            .properties_len(sst_meta.file_size() as usize);

        // Should be able to read properties data
        let read_result = sst_meta.try_read(props_off, props_len);
        assert!(read_result.is_some());
        let read_data = read_result.unwrap();
        assert_eq!(read_data.len(), props_len);

        // Test try_read with offset outside range
        let invalid_read = sst_meta.try_read(sst_meta.file_size() + 100, 10);
        assert!(invalid_read.is_none());

        // Test try_read with offset+length exceeding file size
        let overflow_read = sst_meta.try_read(sst_meta.file_size() - 5, 10);
        assert!(overflow_read.is_none());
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
    fn test_meta_pack_truncates_incomplete() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();

        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");

        let config = pack_config();
        let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();
        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();

        let mut expected = HashMap::default();
        for file_id in 1..=10u64 {
            let meta = make_tiny_meta(file_id, 40);
            expected.insert(file_id, meta.clone());
            scheduler.try_pack(meta);
        }
        packer.stop();

        let clean_size = fs::metadata(&pack_path).unwrap().len();

        let incomplete_file_id = 999u64;
        let incomplete = make_tiny_meta(incomplete_file_id, 10).marshal().unwrap();
        assert!(incomplete.len() > 5);

        {
            let mut f = OpenOptions::new().append(true).open(&pack_path).unwrap();
            f.write_all(&incomplete[..5]).unwrap();
            f.sync_data().unwrap();
        }

        let corrupted_size = fs::metadata(&pack_path).unwrap().len();
        assert!(corrupted_size > clean_size);

        let mut restarted = MetaPacker::new(pack_path.clone(), config).unwrap();
        let reader = restarted.take_reader().unwrap();

        let truncated_size = fs::metadata(&pack_path).unwrap().len();
        assert_eq!(truncated_size, clean_size);
        assert!(reader.get(incomplete_file_id).is_none());

        assert_eq!(reader.len(), expected.len());
        for (file_id, expected_meta) in expected {
            let got = reader.get(file_id).expect("meta should exist");
            assert_eq!(
                got.footer_and_properties,
                expected_meta.footer_and_properties
            );
            assert_eq!(got.segment_offsets, expected_meta.segment_offsets);
            SstTinyMeta::try_from(got).expect("sst meta should be valid");
        }
    }

    #[test]
    fn test_meta_pack_recovers_corrupted_header() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();

        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");

        fs::write(&pack_path, vec![0xABu8; 128]).unwrap();
        assert!(fs::metadata(&pack_path).unwrap().len() > 0);

        let config = pack_config();
        let header_len = MetaPackHeader::default().marshal().len() as u64;

        let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();
        assert_eq!(fs::metadata(&pack_path).unwrap().len(), header_len);

        let reader_after_repair = MetaPackReader::open(&pack_path, false).unwrap();
        assert!(reader_after_repair.is_empty());

        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();

        let mut expected = HashMap::default();
        for file_id in 1..=10u64 {
            let meta = make_tiny_meta(file_id, 20);
            expected.insert(file_id, meta.clone());
            scheduler.try_pack(meta);
        }
        packer.stop();

        let mut restarted = MetaPacker::new(pack_path, config).unwrap();
        let reader = restarted.take_reader().unwrap();
        assert_eq!(reader.len(), expected.len());

        for (file_id, expected_meta) in expected {
            let got = reader.get(file_id).expect("meta should exist");
            assert_eq!(
                got.footer_and_properties,
                expected_meta.footer_and_properties
            );
            assert_eq!(got.segment_offsets, expected_meta.segment_offsets);
            SstTinyMeta::try_from(got).expect("sst meta should be valid");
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
            ..Default::default()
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

            let (ia_meta1, ia_data1, _) = make_tiny_meta_ext(1, 30, true);
            let (ia_meta21, ia_data21, _) = make_tiny_meta_ext(21, 30, true);
            let ia_t1 = convert_local_sst_to_ia(&make_sstable_from_data(1, ia_data1), mgr.clone());
            let ia_t21 = convert_local_sst_to_ia(&make_sstable_from_data(21, ia_data21), mgr);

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

            let ia_total_bytes: usize = ia_metas.iter().map(|m| m.marshal().unwrap().len()).sum();
            let ia_config = MetaPackConfig {
                enabled: true,
                max_pending: 1024,
                try_compact_threshold: ReadableSize(ia_total_bytes as u64),
                compact_ratio: 1.0,
                ..Default::default()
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
    fn test_precheck_compact_impl_compact_keeper_pause() {
        let threshold = ReadableSize::kb(1).0;
        let config = MetaPackConfig {
            enabled: true,
            max_pending: 1,
            try_compact_threshold: ReadableSize(threshold),
            compact_ratio: 1.0,
            ..Default::default()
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
            ..Default::default()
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
    fn test_meta_pack_reader_repairs_torn_header_prefixes() {
        let tmp_dir = TempDir::new().unwrap();
        let header = MetaPackHeader::default().marshal();
        for prefix_len in 1..U32_SIZE {
            let pack_path = tmp_dir.path().join(format!("prefix-{prefix_len}.pack"));
            fs::write(&pack_path, &header[..prefix_len]).unwrap();

            let (reader, pack_size) = ReaderCore::open_core(&pack_path, true).unwrap();

            assert!(reader.is_empty());
            assert_eq!(pack_size, header.len() as u64);
            assert_eq!(fs::read(&pack_path).unwrap(), header);
        }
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
            let pack_path = tmp_dir.path().join(format!("{name}.pack"));
            fs::write(&pack_path, &bytes).unwrap();

            let (reader, pack_size) = ReaderCore::open_core(&pack_path, false).unwrap();

            assert!(reader.is_empty(), "{}", name);
            assert_eq!(pack_size, bytes.len() as u64, "{name}");
            assert_eq!(fs::read(&pack_path).unwrap(), bytes, "{name}");
        }
    }

    #[test]
    fn test_meta_pack_reader_propagates_non_eof_io_without_repairing_file() {
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let mut bytes = MetaPackHeader::default().marshal();
        bytes.extend(make_tiny_meta(1, 10).marshal().unwrap());
        fs::write(&pack_path, &bytes).unwrap();
        let original_len = bytes.len() as u64;
        let fail_at = MetaPackHeader::default().marshal().len() + U64_SIZE + U8_SIZE + U32_SIZE;
        let mut reader = ErrorAfter {
            bytes: &bytes,
            position: 0,
            fail_at,
        };

        let err = match ReaderCore::open_core_with_reader(&pack_path, true, &mut reader) {
            Ok(_) => panic!("expected injected read failure"),
            Err(err) => err,
        };

        match err {
            crate::error::Error::Io { err, ctx } => {
                assert_eq!(err.kind(), ErrorKind::Other);
                assert_eq!(ctx, "meta_reader.read_record");
            }
            other => panic!("expected ordinary I/O error, got {:?}", other),
        }
        assert_eq!(fs::metadata(&pack_path).unwrap().len(), original_len);
        assert_eq!(fs::read(&pack_path).unwrap(), bytes);
    }

    #[test]
    fn test_meta_pack_tail_repair_returns_effective_size() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let next_meta = make_tiny_meta(2, 10);
        let mut bytes = MetaPackHeader::default().marshal();
        bytes.extend(make_tiny_meta(1, 10).marshal().unwrap());
        let expected_size = bytes.len() as u64;
        bytes.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
        fs::write(&pack_path, bytes).unwrap();
        let expected_final_size = expected_size + next_meta.encoded_len().unwrap() as u64;
        let config = pack_config();

        let mut packer = MetaPacker::new(pack_path.clone(), config.clone()).unwrap();

        assert_eq!(fs::metadata(&pack_path).unwrap().len(), expected_size);
        packer.start_worker(test_engine.deref().clone()).unwrap();
        packer.get_scheduler().try_pack(next_meta);
        packer.stop();

        assert_eq!(fs::metadata(&pack_path).unwrap().len(), expected_final_size);
        let reader = MetaPackReader::open(&pack_path, false).unwrap();
        assert!(reader.get(1).is_some());
        assert!(reader.get(2).is_some());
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

    #[test]
    fn test_meta_pack_pending_byte_permits_release_on_every_drop_path() {
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let meta = make_tiny_meta(1, 10);
        let encoded_len = meta.encoded_len().unwrap() as u64;
        let config = MetaPackConfig {
            enabled: true,
            max_pending: 1,
            max_pending_bytes: ReadableSize(encoded_len * 2),
            ..pack_config()
        };
        let packer = MetaPacker::new(pack_path, config).unwrap();
        let scheduler = packer.get_scheduler();

        scheduler.try_pack(meta.clone());
        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            encoded_len
        );
        scheduler.try_pack(meta);
        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            encoded_len
        );

        drop(packer);
        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            0
        );
        scheduler.try_pack(make_tiny_meta(2, 10));
        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            0
        );

        let byte_path = tmp_dir.path().join("byte.pack");
        let byte_meta = make_tiny_meta(3, 10);
        let byte_meta_len = byte_meta.encoded_len().unwrap() as u64;
        let byte_config = MetaPackConfig {
            enabled: true,
            max_pending: 2,
            max_pending_bytes: ReadableSize(byte_meta_len),
            ..pack_config()
        };
        let byte_packer = MetaPacker::new(byte_path, byte_config).unwrap();
        let byte_scheduler = byte_packer.get_scheduler();
        byte_scheduler.try_pack(byte_meta.clone());
        let admitted = byte_scheduler
            .state
            .pending_bytes
            .used
            .load(Ordering::Acquire);
        assert!(admitted > 0);
        byte_scheduler.try_pack(byte_meta);
        assert_eq!(
            byte_scheduler
                .state
                .pending_bytes
                .used
                .load(Ordering::Acquire),
            admitted
        );
        drop(byte_packer);
        assert_eq!(
            byte_scheduler
                .state
                .pending_bytes
                .used
                .load(Ordering::Acquire),
            0
        );
    }

    #[test]
    fn test_meta_pack_pending_byte_permits_release_after_worker_consumption() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();

        let success_path = tmp_dir.path().join("success.pack");
        let mut success_packer = MetaPacker::new(success_path, pack_config()).unwrap();
        success_packer
            .start_worker(test_engine.deref().clone())
            .unwrap();
        let success_scheduler = success_packer.get_scheduler();
        assert!(success_scheduler.try_pack(make_tiny_meta(1, 10)));
        success_packer.stop();
        assert_eq!(
            success_scheduler
                .state
                .pending_bytes
                .used
                .load(Ordering::Acquire),
            0
        );

        let failure_path = tmp_dir.path().join("failure.pack");
        let mut failure_packer = MetaPacker::new(failure_path, pack_config()).unwrap();
        failure_packer.set_append_prefix_failure(1);
        failure_packer
            .start_worker(test_engine.deref().clone())
            .unwrap();
        let failure_scheduler = failure_packer.get_scheduler();
        assert!(failure_scheduler.try_pack(make_tiny_meta(2, 10)));
        failure_packer.stop();
        assert_eq!(
            failure_scheduler
                .state
                .pending_bytes
                .used
                .load(Ordering::Acquire),
            0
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
    fn test_meta_pack_scheduler_fences_producers_before_stop() {
        let state = Arc::new(SchedulerState {
            registrations: AtomicUsize::new(0),
            pending_bytes: Arc::new(PendingBytes {
                used: AtomicU64::new(0),
                limit: 1,
            }),
            dropped_count: AtomicU64::new(0),
        });
        let registration_barrier = Arc::new(Barrier::new(2));
        let producer_state = Arc::clone(&state);
        let producer_barrier = Arc::clone(&registration_barrier);
        let producer = std::thread::spawn(move || {
            producer_state
                .try_register_with(|| {
                    producer_barrier.wait();
                    producer_barrier.wait();
                })
                .is_some()
        });
        registration_barrier.wait();
        state.close_and_wait_for_inflight();
        registration_barrier.wait();
        assert!(!producer.join().unwrap());

        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let packer = MetaPacker::new(pack_path, pack_config()).unwrap();
        let scheduler = packer.get_scheduler();
        let producer_scheduler = scheduler.clone();
        let barrier = Arc::new(Barrier::new(2));
        let producer_barrier = Arc::clone(&barrier);
        let producer = std::thread::spawn(move || {
            producer_scheduler.try_pack_impl(make_tiny_meta(1, 10), || {
                producer_barrier.wait();
                producer_barrier.wait();
            })
        });
        barrier.wait();

        let closer_scheduler = scheduler.clone();
        let closer = std::thread::spawn(move || closer_scheduler.close_and_wait_for_inflight());
        while scheduler.state.registrations.load(Ordering::Acquire) & SCHEDULER_CLOSED == 0 {
            std::thread::yield_now();
        }
        assert!(!closer.is_finished());
        barrier.wait();
        assert!(producer.join().unwrap());
        closer.join().unwrap();
        assert_eq!(
            scheduler.state.registrations.load(Ordering::Acquire) & SCHEDULER_IN_FLIGHT_MASK,
            0
        );

        let admitted = scheduler.state.pending_bytes.used.load(Ordering::Acquire);
        assert!(admitted > 0);
        assert!(!scheduler.try_pack(make_tiny_meta(2, 10)));
        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            admitted
        );
        drop(packer);
        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            0
        );
    }

    #[test]
    fn test_meta_pack_worker_spawn_and_append_open_errors_are_recoverable() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let spawn_path = tmp_dir.path().join("spawn.pack");
        let mut spawn_packer = MetaPacker::new(spawn_path, pack_config()).unwrap();
        let spawn_result = spawn_packer.start_worker_with(test_engine.deref().clone(), |_| {
            Err(std::io::Error::other("injected spawn failure"))
        });
        assert!(spawn_result.is_err());
        spawn_packer.stop();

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
    fn test_meta_pack_unstarted_stop_drains_pending_permits() {
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let packer = MetaPacker::new(pack_path, pack_config()).unwrap();
        let scheduler = packer.get_scheduler();

        assert!(scheduler.try_pack(make_tiny_meta(1, 10)));
        assert!(scheduler.state.pending_bytes.used.load(Ordering::Acquire) > 0);

        let (): () = packer.stop();

        assert_eq!(
            scheduler.state.pending_bytes.used.load(Ordering::Acquire),
            0
        );
    }

    #[test]
    fn test_meta_pack_config_is_enabled_by_default() {
        assert!(MetaPackConfig::default().enabled);
    }

    #[test]
    fn test_meta_pack_config_validates_only_pending_bytes() {
        let mut config = MetaPackConfig::default();
        config.max_pending = 0;
        config.try_compact_threshold = ReadableSize(0);
        config.compact_ratio = f64::NAN;
        config.validate().unwrap();

        config.max_pending_bytes = ReadableSize(0);
        assert_eq!(
            config.validate(),
            Err("meta-pack.max-pending-bytes must be positive".to_owned())
        );
    }

    #[test]
    fn test_meta_pack_partial_write_stays_read_only() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let meta = make_tiny_meta(1, 10);
        let encoded_len = meta.encoded_len().unwrap();
        let header_len = MetaPackHeader::default().marshal().len() as u64;
        let prefix_len = encoded_len / 2 + 1;
        let mut packer = MetaPacker::new(pack_path.clone(), pack_config()).unwrap();
        packer.set_append_prefix_failure(prefix_len);
        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();

        scheduler.try_pack(meta.clone());
        scheduler.try_pack(meta);
        packer.stop();

        assert_eq!(
            fs::metadata(pack_path).unwrap().len(),
            header_len + prefix_len as u64
        );
        assert_eq!(packer.compaction_attempts.load(Ordering::Acquire), 0);
    }

    #[test]
    fn test_meta_pack_compaction_failure_preserves_retry_cadence() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let (mut first, ..) = make_tiny_meta_ext(1, 10, false);
        first.segment_offsets = Some(vec![0, 1, 2, 3, 4]);
        let (second, ..) = make_tiny_meta_ext(2, 1, false);
        let try_compact_threshold = first.encoded_len().unwrap();
        assert!(second.encoded_len().unwrap() < try_compact_threshold);
        let config = MetaPackConfig {
            try_compact_threshold: ReadableSize(try_compact_threshold as u64),
            compact_ratio: 1.0,
            ..pack_config()
        };
        let mut packer = MetaPacker::new(pack_path, config).unwrap();
        packer.set_compaction_failure(CompactionFailure::BeforeFlush);
        packer.start_worker(test_engine.deref().clone()).unwrap();
        let scheduler = packer.get_scheduler();

        assert!(scheduler.try_pack(first));
        assert!(scheduler.try_pack(second));
        packer.stop();

        assert_eq!(packer.compaction_attempts.load(Ordering::Acquire), 1);
    }

    #[test]
    fn test_meta_pack_stop_handles_durability_error() {
        let (test_engine, _applier_tx) = crate::test_engine::new_test_engine();
        let tmp_dir = TempDir::new().unwrap();
        let pack_path = tmp_dir.path().join("meta.pack");
        let mut packer = MetaPacker::new(pack_path, pack_config()).unwrap();
        packer.set_stop_failure();
        packer.start_worker(test_engine.deref().clone()).unwrap();

        let (): () = packer.stop();
        assert!(!packer.worker_running.load(Ordering::Acquire));
    }

    #[test]
    fn test_meta_pack_compaction_failures_preserve_committed_generation() {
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
            let threshold = first.encoded_len().unwrap();
            assert!(second.encoded_len().unwrap() < threshold);
            let config = MetaPackConfig {
                enabled: true,
                try_compact_threshold: ReadableSize(threshold as u64),
                compact_ratio: 1.0,
                ..pack_config()
            };
            let mut packer = MetaPacker::new(pack_path.clone(), config).unwrap();
            packer.set_compaction_failure(failure);
            packer.start_worker(test_engine.deref().clone()).unwrap();
            let scheduler = packer.get_scheduler();
            assert!(scheduler.try_pack(first));
            assert!(scheduler.try_pack(second));
            packer.stop();

            let reader = MetaPackReader::open(&pack_path, false).unwrap();
            assert!(!compact_path.exists());
            match failure {
                CompactionFailure::BeforeFlush
                | CompactionFailure::BeforeSync
                | CompactionFailure::BeforeRename => {
                    assert!(reader.get(1).is_some());
                    assert!(reader.get(2).is_some());
                }
                CompactionFailure::AfterRename => {
                    assert!(reader.is_empty());
                    assert_eq!(
                        fs::metadata(&pack_path).unwrap().len(),
                        MetaPackHeader::default().marshal().len() as u64
                    );
                    assert!(reader.get(2).is_none());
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
            ..Default::default()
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
        let file_data = Bytes::from(buf);
        (
            file_data,
            res.tiny_meta_offset as u64,
            res.meta_offset as u64,
        )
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
