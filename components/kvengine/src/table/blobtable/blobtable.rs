// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use std::{mem, sync::Arc};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes};

use super::builder::*;
use crate::table::{sstable::File, Error, Result};

#[allow(dead_code)]
#[derive(Clone)]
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

    pub fn get(&self, off: u32, len: u32) -> Result<Bytes> {
        let mut data = self.file.read(
            off as u64,
            len as usize + mem::size_of::<Checksum>() + mem::size_of::<ValueLength>(),
        )?;
        let checksum = LittleEndian::read_u32(&data);
        data.advance(4);
        let val_len = LittleEndian::read_u32(&data);
        data.advance(4);
        assert_eq!(val_len, len);
        let val = data.chunk();
        if self.footer.checksum_type == CRC32C && checksum != crc32c::crc32c(val) {
            return Err(Error::InvalidChecksum("blob checkusm mismatch".to_owned()));
        }
        Ok(Bytes::copy_from_slice(val))
    }

    pub fn id(&self) -> u64 {
        self.file.id()
    }

    pub fn version(&self) -> u64 {
        self.footer.version
    }

    pub fn smallest_key(&self) -> &[u8] {
        &self.smallest_key
    }

    pub fn biggest_key(&self) -> &[u8] {
        &self.biggest_key
    }
    pub fn size(&self) -> u64 {
        self.file.size()
    }

    pub fn total_blob_size(&self) -> u64 {
        self.footer.total_blob_size as u64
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

    use bytes::Bytes;
    use rand::{distributions::Alphanumeric, rngs::ThreadRng, Rng};

    use crate::table::{sstable, ExternalLink, Value};

    fn get_blob_text(max_len: usize, rng: &mut ThreadRng) -> String {
        let len = rng.gen_range(1..max_len);
        rng.sample_iter(&Alphanumeric)
            .take(len)
            .map(char::from)
            .collect()
    }

    struct TestData {
        value: Value,
        blob: String,
    }

    impl TestData {
        fn set_value(&mut self, blob: &Bytes) {
            self.value.set_value(blob);
        }
    }

    #[test]
    fn test_basic() {
        let mut rng = rand::thread_rng();
        let mut builder = super::BlobTableBuilder::new(0, 0, sstable::builder::NO_COMPRESSION, 0);
        let mut test_data = Vec::new();
        let meta: u8 = 0;

        for i in 0..128 {
            let key = format!("key_{}", i);
            let blob = get_blob_text(8192, &mut rng);
            let encoded = Value::encode_buf(meta, &[0], 0, blob.as_bytes());
            let mut value = Value::decode(encoded.as_slice());
            // In this test assume that all values are converted to external links.
            let mut external_link = ExternalLink::new();
            external_link.len = value.blob_size() as u32;
            external_link.offset = builder.add(key.as_bytes(), &value);
            value.set_external_link(&external_link);
            assert!(value.is_external_link());
            assert!(!value.is_external_data_loaded());
            assert!(value.link_len() > 0);
            assert!(value.get_external_link() == external_link);

            test_data.push(TestData { value, blob });
        }

        let file = sstable::InMemFile::new(1, builder.finish());
        let table = super::BlobTable::new(Arc::new(file)).unwrap();

        for td in &mut test_data {
            let external_link = td.value.get_external_link();
            let blob = table.get(external_link.offset, external_link.len).unwrap();
            td.set_value(&blob);
            assert!(td.value.is_external_data_loaded());
            assert_eq!(td.blob.as_bytes(), td.value.get_value());
        }

        assert_eq!(table.smallest_key, format!("key_{}", 0));
        assert_eq!(table.biggest_key, format!("key_{}", 127));
    }
}
