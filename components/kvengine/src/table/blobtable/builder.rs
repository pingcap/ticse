use std::{mem, slice};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{BufMut, Bytes, BytesMut};

use crate::table::{
    sstable::builder::{LZ4_COMPRESSION, NO_COMPRESSION, ZSTD_COMPRESSION},
    Value,
};

pub type ValueLength = u32; // Max value length is 4GB
type BlobOffset = u32; // Max blob file size is 4GB
pub type Checksum = u32;

pub const BLOB_FORMAT_V1: u16 = 1;
pub const BLOB_MAGIC_NUMBER: u32 = 0xdeadbeef;
pub const CRC32C: u8 = 1;
pub const PROP_KEY_BIGGEST: &str = "biggest_key";
pub const PROP_KEY_SMALLEST: &str = "smallest_key";

// Blob file format:
//
// +---------------------------------+
// |          blob record 1          |
// +---------------------------------+
// |          blob record 2          |
// +---------------------------------+
// |             ...                 |
// +---------------------------------+
// |          blob record n          |
// +---------------------------------+
// |        blob record addrs        |
// +---------------------------------+
// |         blob properties         |
// +---------------------------------+
// |           blob footer           |
// +---------------------------------+
//
// Blob record format:
//
// +---------------------------------+
// |          checksum: u32          |
// +---------------------------------+
// |        value length: u32        |
// +---------------------------------+
// |          value: bytes           |
// +---------------------------------+

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct BlobFooter {
    pub properties_offset: u32,
    pub version: u64,
    pub total_blob_size: u32,
    pub compression_type: u8,
    pub checksum_type: u8,
    pub blob_format_version: u16,
    pub magic: u32,
}

pub const BLOB_FOOTER_SIZE: usize = mem::size_of::<BlobFooter>();

impl BlobFooter {
    pub fn data_len(&self) -> usize {
        self.properties_offset as usize
    }

    pub fn properties_len(&self, table_size: usize) -> usize {
        table_size - BLOB_FOOTER_SIZE - self.properties_offset as usize
    }

    pub fn unmarshal(&mut self, data: &[u8]) {
        let footer_ptr = data.as_ptr() as *const BlobFooter;
        *self = unsafe { *footer_ptr };
    }

    pub fn marshal(&self) -> &[u8] {
        let footer_ptr = self as *const BlobFooter as *const u8;
        unsafe { slice::from_raw_parts(footer_ptr, BLOB_FOOTER_SIZE) }
    }
}

#[derive(Default)]
pub struct BlobTableBuilder {
    fid: u64,
    buf: Vec<u8>,
    checksum_tp: u8,
    compression_tp: u8,
    compression_lvl: i32,
    compression_buf: Vec<u8>,
    total_blob_size: u32,
    smallest_key: Vec<u8>,
    last_key: Vec<u8>,
}

impl BlobTableBuilder {
    pub fn new(fid: u64, checksum_tp: u8, compression_tp: u8, compression_lvl: i32) -> Self {
        Self {
            fid,
            buf: vec![],
            checksum_tp,
            compression_tp,
            compression_lvl,
            compression_buf: vec![],
            total_blob_size: 0,
            smallest_key: vec![],
            last_key: vec![],
        }
    }

    pub fn reset(&mut self, fid: u64) {
        self.fid = fid;
        self.buf.clear();
        self.total_blob_size = 0;
        self.smallest_key.clear();
        self.last_key.clear();
    }

    pub fn add(&mut self, key: &[u8], value: &Value) -> u32 {
        if self.smallest_key.is_empty() {
            self.smallest_key = key.to_vec();
        }
        if !key.eq(&self.last_key) {
            // TODO: move old versions to a different section.
            self.last_key = key.to_vec();
        }
        let begin_off = self.buf.len();
        self.buf
            .resize(self.buf.len() + mem::size_of::<Checksum>(), 0);
        self.buf.put_u32_le(value.blob_size() as ValueLength);
        self.total_blob_size += value.blob_size() as BlobOffset;
        self.buf.extend_from_slice(value.get_blob());
        let mut checksum = 0u32;
        if self.checksum_tp == CRC32C {
            checksum = crc32c::crc32c(
                &self.buf
                    [(begin_off + mem::size_of::<Checksum>() + mem::size_of::<ValueLength>())..],
            );
        }
        let slice = self.buf.as_mut_slice();
        LittleEndian::write_u32(&mut slice[begin_off..], checksum); // put checksum at the reserved place.
        begin_off as u32
    }

    fn compress_lz4(&mut self) {
        unsafe {
            self.buf.put_u32_le(self.compression_buf.len() as u32);
            let buf_len = self.buf.len();
            let compress_bound = lz4::liblz4::LZ4_compressBound(self.compression_buf.len() as i32);
            self.buf.reserve(compress_bound as usize);
            let src = &self.compression_buf;
            let dst = &mut self.buf[buf_len..];
            let size = lz4::liblz4::LZ4_compress_default(
                src.as_ptr() as *const libc::c_char,
                dst.as_mut_ptr() as *mut libc::c_char,
                src.len() as i32,
                compress_bound,
            ) as usize;
            self.buf.set_len(buf_len + size);
        }
    }

    fn compress_zstd(&mut self) {
        unsafe {
            let buf_len = self.buf.len();
            let compress_bound = zstd_sys::ZSTD_compressBound(self.compression_buf.len());
            self.buf.reserve(compress_bound);
            let src = &self.compression_buf;
            let dst = &mut self.buf[buf_len..];
            let size = zstd_sys::ZSTD_compress(
                dst.as_mut_ptr() as *mut libc::c_void,
                compress_bound,
                src.as_ptr() as *const libc::c_void,
                src.len(),
                self.compression_lvl as libc::c_int,
            );
            self.buf.set_len(buf_len + size);
        }
    }

    fn add_property(buf: &mut BytesMut, key: &[u8], val: &[u8]) {
        buf.put_u16_le(key.len() as u16);
        buf.put_slice(key);
        buf.put_u32_le(val.len() as u32);
        buf.put_slice(val);
    }

    // Smallest and biggest key are used to indicate the key range of the blob file.
    pub fn finish(&mut self) -> Bytes {
        let mut buf = BytesMut::from(&self.buf[..]);

        match self.compression_tp {
            NO_COMPRESSION => (),
            LZ4_COMPRESSION => self.compress_lz4(),
            ZSTD_COMPRESSION => self.compress_zstd(),
            _ => panic!("unexpected compression type {}", self.compression_tp),
        }

        let properties_offset = buf.len();
        BlobTableBuilder::add_property(&mut buf, PROP_KEY_SMALLEST.as_bytes(), &self.smallest_key);
        BlobTableBuilder::add_property(&mut buf, PROP_KEY_BIGGEST.as_bytes(), &self.last_key);

        let mut footer = BlobFooter::default();
        footer.properties_offset = properties_offset as u32;
        footer.total_blob_size = self.total_blob_size;
        footer.compression_type = self.compression_tp;
        footer.checksum_type = self.checksum_tp;
        footer.blob_format_version = BLOB_FORMAT_V1;
        footer.magic = BLOB_MAGIC_NUMBER;
        buf.extend_from_slice(footer.marshal());
        buf.freeze()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn get_fid(&self) -> u64 {
        self.fid
    }

    pub fn total_blob_size(&self) -> u64 {
        self.total_blob_size as u64
    }

    pub fn smallest_biggest(&self) -> (&[u8], &[u8]) {
        (&self.smallest_key, &self.last_key)
    }
}
