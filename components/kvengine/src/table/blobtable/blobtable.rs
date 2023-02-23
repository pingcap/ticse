use std::{mem, sync::Arc};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes};

use super::builder::*;
use crate::table::{sstable::File, Error, Result};

pub struct BlobTable {
    file: Arc<dyn File>,
    footer: BlobFooter,
    smallest_key: Bytes,
    biggest_key: Bytes,
}

impl BlobTable {
    pub fn new(file: Arc<dyn File>) -> Result<Self> {
        let mut footer = BlobFooter::default();
        let size = file.size();
        if size < BLOB_FOOTER_SIZE as u64 {
            return Err(Error::InvalidFileSize);
        }
        let footer_data = file.read(size - BLOB_FOOTER_SIZE as u64, BLOB_FOOTER_SIZE)?;
        footer.unmarshal(&footer_data);
        let props_data = file.read(
            footer.properties_offset as u64,
            footer.properties_len(size as usize),
        )?;
        let mut prop_slice = props_data.chunk();
        let mut smallest_key = Bytes::new();
        let mut biggest_key = Bytes::new();
        while !prop_slice.is_empty() {
            let (key, val, remain) = parse_prop_data(prop_slice);
            prop_slice = remain;
            if key == PROP_KEY_SMALLEST.as_bytes() {
                smallest_key = Bytes::copy_from_slice(val);
            } else if key == PROP_KEY_BIGGEST.as_bytes() {
                biggest_key = Bytes::copy_from_slice(val);
            }
        }
        Ok(Self {
            file,
            footer,
            smallest_key,
            biggest_key,
        })
    }

    pub fn get(&self, offset: u32, size: u32) -> Result<Bytes> {
        let mut data = self.file.read(
            offset as u64,
            size as usize + mem::size_of::<Checksum>() + mem::size_of::<ValueLength>(),
        )?;
        let checksum = LittleEndian::read_u32(&data);
        data.advance(4);
        let val_len = LittleEndian::read_u32(&data);
        data.advance(4);
        assert!(val_len == size);
        let val = data.chunk();
        if self.footer.checksum_type == CRC32C {
            if checksum != crc32c::crc32c(val) {
                return Err(Error::InvalidChecksum("blob checkusm mismatch".to_owned()));
            }
        }
        Ok(Bytes::copy_from_slice(val))
    }

    pub fn smallest_biggest_key(&self) -> (&[u8], &[u8]) {
        (self.smallest_key.chunk(), self.biggest_key.chunk())
    }

    pub fn total_blob_size(&self) -> u32 {
        self.footer.total_blob_size
    }
}

fn parse_prop_data(mut prop_data: &[u8]) -> (&[u8], &[u8], &[u8]) {
    let key_len = LittleEndian::read_u16(prop_data) as usize;
    prop_data = &prop_data[2..];
    let key = &prop_data[..key_len];
    prop_data = &prop_data[key_len..];
    let val_len = LittleEndian::read_u32(prop_data) as usize;
    prop_data = &prop_data[4..];
    let val = &prop_data[..val_len];
    let remained = &prop_data[val_len..];
    (key, val, remained)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::table::{sstable, Value};

    #[test]
    fn test_basic() {
        let mut builder = super::BlobTableBuilder::new(0, 0, 0);
        let mut offsets = Vec::new();
        for i in 0..100 {
            let key_str = format!("key_{}", i);
            let val_str = format!("val_{}", i);
            let val_buf = Value::encode_buf(b'A', &[0], 0, val_str.as_bytes());
            let offset = builder.add(key_str.as_bytes(), Value::decode(val_buf.as_slice()));
            offsets.push(offset);
        }
        let file = sstable::InMemFile::new(1, builder.finish());
        let table = super::BlobTable::new(Arc::new(file)).unwrap();
        for i in 0..100 {
            let expected_val = format!("val_{}", i);
            let val = table.get(offsets[i], expected_val.len() as u32).unwrap();
            assert_eq!(val, expected_val.as_bytes());
        }
        assert_eq!(table.smallest_key, format!("key_{}", 0).as_bytes());
        assert_eq!(table.biggest_key, format!("key_{}", 99).as_bytes());
    }
}
