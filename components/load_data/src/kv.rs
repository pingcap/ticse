// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    path::PathBuf,
};

use bytes::Bytes;
use encryption::DecrypterReader;
use kvengine::{table::Value, UserMeta};
use serde_derive::{Deserialize, Serialize};

use crate::{check_point_storage::LocalFileReaderOffset, error::Error};

const MAX_DUP_SIZE: usize = 64 * 1024 * 1024;

pub struct KvPair {
    pub key: Bytes,
    pub val: Bytes,
}

impl KvPair {
    pub fn new(key: Bytes, val: Bytes) -> KvPair {
        Self { key, val }
    }
}

pub struct KvPairsReader {
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    val_base_len: usize,
    count: usize,
    idx: usize,
    buf_reader: BufReader<DecrypterReader<File>>,
    file_path: PathBuf,
}

impl KvPairsReader {
    pub fn new(
        start_ts: u64,
        commit_ts: u64,
        count: usize,
        reader: DecrypterReader<File>,
        path: PathBuf,
    ) -> Self {
        let buf_reader = BufReader::with_capacity(64 * 1024, reader);
        let um = UserMeta::new(start_ts, commit_ts);
        let val_buf = Value::encode_buf(0, &um.to_array(), commit_ts, &[]);
        let val_base_len = val_buf.len();
        Self {
            key_buf: vec![],
            val_buf,
            val_base_len,
            count,
            idx: 0,
            buf_reader,
            file_path: path,
        }
    }

    pub fn new_reader_by_idx_and_offset(
        start_ts: u64,
        commit_ts: u64,
        count: usize,
        reader: DecrypterReader<File>,
        idx: usize,
        offset: u64,
        file_path: PathBuf,
    ) -> Self {
        let mut buf_reader = BufReader::with_capacity(64 * 1024, reader);
        let um = UserMeta::new(start_ts, commit_ts);
        let val_buf = Value::encode_buf(0, &um.to_array(), commit_ts, &[]);
        let val_base_len = val_buf.len();
        buf_reader.seek(SeekFrom::Start(offset)).unwrap();
        Self {
            key_buf: vec![],
            val_buf,
            val_base_len,
            count,
            idx,
            buf_reader,
            file_path,
        }
    }

    fn key(&self) -> &[u8] {
        &self.key_buf
    }

    fn valid(&self) -> bool {
        self.idx <= self.count
    }

    fn next(&mut self) {
        self.idx += 1;
        if self.idx > self.count {
            println!("self.idx > self.count");
            return;
        }
        let mut key_len_buf = [0u8; 2];
        self.buf_reader.read_exact(&mut key_len_buf[..]).unwrap();
        let key_len = u16::from_le_bytes(key_len_buf);
        self.key_buf.resize(key_len as usize, 0);
        self.buf_reader.read_exact(&mut self.key_buf[..]).unwrap();
        let mut val_len_buf = [0u8; 4];
        self.buf_reader.read_exact(&mut val_len_buf[..]).unwrap();
        let val_len = u32::from_le_bytes(val_len_buf);
        self.val_buf.resize(self.val_base_len + val_len as usize, 0);
        self.buf_reader
            .read_exact(&mut self.val_buf[self.val_base_len..])
            .unwrap();
    }

    pub fn get_idx(&self) -> usize {
        self.idx
    }

    pub fn get_offset(&mut self) -> u64 {
        self.buf_reader.stream_position().unwrap()
    }

    pub fn get_file_path(&self) -> PathBuf {
        self.file_path.clone()
    }
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SstMeta {
    pub id: u64,
    pub smallest: Vec<u8>,
    pub biggest: Vec<u8>,
    pub size: usize,
    pub keys: usize,
}

pub struct MergeIterator {
    #[allow(clippy::vec_box)]
    heap: Vec<Box<KvPairsReader>>,
    prev_key: Vec<u8>,
    prev_val: Vec<u8>,
    key_prefix: Vec<u8>,
    pub(crate) duplicated_entries: Vec<DuplicateEntry>,
    pub(crate) duplicated_entries_size: usize,
    last_dup_entry_key: Vec<u8>,
    reader_offset_map:
        HashMap<PathBuf /* local_file_path */, LocalFileReaderOffset /* reader_offset */>,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct DuplicateEntry {
    pub key: String,
    pub values: Vec<String>,
}

impl MergeIterator {
    pub fn new(readers: Vec<KvPairsReader>, key_prefix: &[u8]) -> Self {
        let mut heap = Vec::with_capacity(readers.len());
        for mut reader in readers {
            reader.next();
            heap.push(Box::new(reader));
        }
        let mut it = Self {
            heap,
            prev_key: vec![],
            prev_val: vec![],
            key_prefix: key_prefix.to_vec(),
            duplicated_entries: vec![],
            duplicated_entries_size: 0,
            last_dup_entry_key: vec![],
            reader_offset_map: HashMap::new(),
        };
        it.init_heap();
        it.prev_key = it.key().to_vec();
        it.prev_val = it.value().to_vec();
        it
    }

    fn init_heap(&mut self) {
        for i in (0..self.heap.len() / 2).rev() {
            self.down(i);
        }
    }

    fn down(&mut self, i0: usize) -> bool {
        let n = self.heap.len();
        let mut i = i0;
        loop {
            let left = 2 * i + 1;
            if left >= n {
                break;
            }
            let right = left + 1;
            let j = if right < n && self.less(right, left) {
                right
            } else {
                left
            };
            if !self.less(j, i) {
                break;
            }
            self.heap.swap(i, j);
            i = j;
        }
        i > i0
    }

    fn less(&mut self, a: usize, b: usize) -> bool {
        self.heap[a].key() < self.heap[b].key()
    }

    pub fn key(&self) -> &[u8] {
        self.heap[0].key()
    }

    pub fn value(&self) -> &[u8] {
        &self.heap[0].val_buf
    }

    pub fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    pub fn next(&mut self) -> crate::Result<()> {
        loop {
            let dup = self.next_maybe_dup()?;
            if !dup {
                return Ok(());
            }
        }
    }

    pub fn update_readers_offset(&mut self) {
        let mut reader_offset_map: HashMap<
            PathBuf,               // local_file_path
            LocalFileReaderOffset, // reader_offset
        > = HashMap::new();
        for reader in self.heap.iter_mut() {
            let reader_offset = LocalFileReaderOffset {
                idx: reader.get_idx(),
                position: reader.get_offset(),
            };
            reader_offset_map.insert(reader.file_path.clone(), reader_offset);
        }
        self.reader_offset_map = reader_offset_map.clone();
    }

    pub fn get_readers_offset(
        &mut self,
    ) -> HashMap<PathBuf /* local_file_path */, LocalFileReaderOffset /* reader_offset */> {
        self.reader_offset_map.clone()
    }

    pub fn next_maybe_dup(&mut self) -> crate::Result<bool> {
        let heap_len = self.heap.len();
        if heap_len == 0 {
            return Ok(false);
        }
        let first = &mut self.heap[0];
        first.next();
        if !first.valid() {
            self.heap.swap(0, heap_len - 1);
            self.heap.pop();
            if !self.valid() {
                return Ok(false);
            }
        }
        self.down(0);
        let key = self.heap[0].key();
        let val = self.heap[0].val_buf.as_slice();
        let val_base_len = self.heap[0].val_base_len;
        if key == self.prev_key.as_slice() {
            if self.duplicated_entries_size > MAX_DUP_SIZE {
                return Err(Error::TooManyDuplicatedKeys(
                    self.duplicated_entries.len().to_string(),
                ));
            }
            let val_str = hex::encode(&val[val_base_len..]);
            if let Some(entry) = self.duplicated_entries.last_mut() {
                if self.last_dup_entry_key.as_slice() == key {
                    self.duplicated_entries_size += val.len();
                    entry.values.push(val_str);
                    return Ok(true);
                }
            }
            self.duplicated_entries_size += key.len() + self.prev_val.len() + val.len();
            let mut dup_key = self.key_prefix.clone();
            dup_key.extend_from_slice(key);
            let dup_entry = DuplicateEntry {
                key: hex::encode(dup_key),
                values: vec![hex::encode(&self.prev_val[val_base_len..]), val_str],
            };
            self.duplicated_entries.push(dup_entry);
            self.last_dup_entry_key = key.to_vec();
            return Ok(true);
        }
        self.prev_key.truncate(0);
        self.prev_key.extend_from_slice(key);
        self.prev_val.truncate(0);
        self.prev_val.extend_from_slice(val);
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, io::Write, path::PathBuf};

    use bytes::{Buf, BufMut};
    use encryption::{EncrypterWriter, Iv};
    use kvproto::encryptionpb::EncryptionMethod;

    use super::*;

    #[test]
    fn test_read_kv_pair_by_idx() {
        let path = PathBuf::from("test.txt");
        let (method, key) = (EncryptionMethod::Plaintext, "".as_bytes());
        let iv = Iv::Empty;
        let kv_count = 100;
        let expect_idx = 20;

        // Write file.
        write_file(path.clone(), method, key, iv, kv_count);
        // Read file from beginning and get idx.
        let file = fs::File::open(path.clone()).unwrap();
        let file_reader = DecrypterReader::new(file, method, key, iv).unwrap();
        let kv_reader = KvPairsReader::new(1_u64, 1_u64, kv_count, file_reader, path.clone());

        // Read part of file.
        let reader = &mut Box::new(kv_reader);

        for _i in 0..expect_idx {
            reader.next();
        }

        // Get reader offset.
        let idx = reader.get_idx();
        let offset = reader.get_offset();

        // Get expect key.
        reader.next();
        let expect_key = reader.key();

        // read file by idx.
        let file2 = fs::File::open(path.clone()).unwrap();
        let file_reader2 = DecrypterReader::new(file2, method, key, iv).unwrap();
        let kv_reader2 = KvPairsReader::new_reader_by_idx_and_offset(
            1_u64,
            1_u64,
            kv_count,
            file_reader2,
            idx,
            offset,
            path,
        );

        let reader2 = &mut Box::new(kv_reader2);

        // Get key by reader which is open by offset.
        reader2.next();
        let offset_reader_key = reader2.key();

        assert_eq!(expect_key, offset_reader_key);
    }

    #[test]
    fn test_read_kv_pair_by_idx2() {
        let path = PathBuf::from("test.txt");
        let (method, key) = (EncryptionMethod::Plaintext, "".as_bytes());
        let iv = Iv::Empty;
        let kv_count = 10;
        let expect_idx = 10;

        // Write file.
        write_file(path.clone(), method, key, iv, kv_count);
        // Read file from beginning and get idx.
        let file = fs::File::open(path.clone()).unwrap();
        let file_reader = DecrypterReader::new(file, method, key, iv).unwrap();
        let kv_reader = KvPairsReader::new(1_u64, 1_u64, kv_count, file_reader, path.clone());

        // Read part of file.
        let reader = &mut Box::new(kv_reader);

        // let mut readers =vec![];
        // readers.push(kv_reader);
        // let mut merge_iter = MergeIterator::new(readers, &self.task_ctx.key_prefix);

        for _i in 0..expect_idx {
            reader.next();
        }

        // Get reader offset.
        let idx = reader.get_idx();
        let offset = reader.get_offset();
        println!("idx:{}", idx);
        println!("offset:{}", offset);

        // Get expect key.
        reader.next();
        let expect_key = reader.key();

        // read file by idx.
        let file2 = fs::File::open(path.clone()).unwrap();
        let file_reader2 = DecrypterReader::new(file2, method, key, iv).unwrap();
        let kv_reader2 = KvPairsReader::new_reader_by_idx_and_offset(
            1_u64,
            1_u64,
            kv_count,
            file_reader2,
            idx,
            offset,
            path,
        );

        let reader2 = &mut Box::new(kv_reader2);

        // Get key by reader which is open by offset.
        reader2.next();
        let offset_reader_key = reader2.key();

        assert_eq!(expect_key, offset_reader_key);
    }

    fn write_file(path: PathBuf, method: EncryptionMethod, key: &[u8], iv: Iv, kv_count: usize) {
        // Creat and open file.
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .read(true)
            .open(path.as_path())
            .unwrap();

        // Make kv pairs.
        let mut buf: Vec<u8> = Vec::with_capacity(256 * 1024);
        let mut kv_pairs = vec![];

        for i in 0..kv_count {
            let key_str = format!("key_{}", i);
            let key_bytes = Bytes::copy_from_slice(key_str.as_bytes());
            let val_str = format!("val_{}", i);
            let val_bytes = Bytes::copy_from_slice(val_str.as_bytes());
            kv_pairs.push(KvPair::new(key_bytes, val_bytes));
        }

        // Write kv pairs to the file.
        let mut writer = EncrypterWriter::new(file, method, key, iv).unwrap();
        for pair in &kv_pairs {
            buf.put_u16_le(pair.key.len() as u16);
            buf.extend_from_slice(pair.key.chunk());
            buf.put_u32_le(pair.val.len() as u32);
            buf.extend_from_slice(pair.val.chunk());
            if buf.len() >= 128 * 1024 {
                writer.write_all(&buf).unwrap();
                buf.clear();
            }
        }
        if !buf.is_empty() {
            writer.write_all(&buf).unwrap();
        }
        writer.flush().unwrap();
    }
}
