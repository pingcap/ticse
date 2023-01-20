use std::{mem, slice};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{BufMut, Bytes, BytesMut};

use crate::table::{ExternalLink, Value};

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
    pub blob_addrs_offset: u32,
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
        self.blob_addrs_offset as usize
    }

    pub fn blob_addrs_len(&self) -> usize {
        self.properties_offset as usize - self.blob_addrs_offset as usize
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
    blob_fid: u64,
    version: u64,
    buf: Vec<u8>,
    blob_addrs: Vec<u32>, // for self-contained blob file.
    checksum_tp: u8,
    compression_tp: u8,
    total_blob_size: u32,
}

impl BlobTableBuilder {
    pub fn new(blob_fid: u64) -> Self {
        let mut builder: Self = Default::default();
        builder.blob_fid = blob_fid;
        builder
    }

    pub fn add(&mut self, value: Value) -> Option<ExternalLink> {
        assert!(!value.is_external_link());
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
        self.blob_addrs.push(begin_off as BlobOffset);
        let mut external_link = ExternalLink::new();
        external_link.fid = self.blob_fid;
        external_link.offset = begin_off as u32;
        external_link.len = value.blob_size() as u32;
        Some(external_link)
    }

    pub fn compress_lz4(&mut self) {}

    pub fn compress_zstd(&mut self) {}

    fn add_property(buf: &mut BytesMut, key: &[u8], val: &[u8]) {
        buf.put_u16_le(key.len() as u16);
        buf.put_slice(key);
        buf.put_u32_le(val.len() as u32);
        buf.put_slice(val);
    }

    // Smallest and biggest key are used to indicate the key range of the blob file.
    pub fn finish(&self, smallest_key: &[u8], biggest_key: &[u8]) -> Bytes {
        let mut buf = BytesMut::from(&self.buf[..]);
        let blob_addrs_offset = self.buf.len();
        for blob_addr in &self.blob_addrs {
            buf.put_u32_le(*blob_addr);
        }

        let properties_offset = buf.len();
        BlobTableBuilder::add_property(&mut buf, PROP_KEY_SMALLEST.as_bytes(), smallest_key);
        BlobTableBuilder::add_property(&mut buf, PROP_KEY_BIGGEST.as_bytes(), biggest_key);

        let mut footer = BlobFooter::default();
        footer.blob_addrs_offset = blob_addrs_offset as u32;
        footer.properties_offset = properties_offset as u32;
        footer.version = self.version;
        footer.total_blob_size = self.total_blob_size;
        footer.compression_type = self.compression_tp;
        footer.checksum_type = self.checksum_tp;
        footer.blob_format_version = BLOB_FORMAT_V1;
        footer.magic = BLOB_MAGIC_NUMBER;
        buf.extend_from_slice(footer.marshal());
        buf.freeze()
    }

    pub fn fid(&self) -> u64 {
        self.blob_fid
    }
}
