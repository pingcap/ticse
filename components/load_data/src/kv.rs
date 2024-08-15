// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs::File, io::Read};

use bytes::Bytes;
use encryption::DecrypterReader;
use kvengine::{table::Value, UserMeta};
use rfengine::decompress_lz4_to_buffer;
use serde_derive::{Deserialize, Serialize};

use crate::error::Error;

const MAX_DUP_SIZE: usize = 64 * 1024 * 1024;

pub struct KvPair {
    pub key: Bytes,
    pub val: Bytes,
    pub row_id: Bytes,
}

impl KvPair {
    pub fn new(key: Bytes, val: Bytes, row_id: Bytes) -> KvPair {
        Self { key, val, row_id }
    }
}

pub struct KvPairsReader {
    key_buf_len: usize,
    val_buf: Vec<u8>,
    val_buf_len: usize,
    row_id_buf_len: usize,
    val_base_len: usize,
    count: usize,
    idx: usize,
    buf_readers: Option<Vec<Vec<u8>>>,
    buf_reader_idx: usize,
    offset: usize,
    reader: DecrypterReader<File>,
}

impl KvPairsReader {
    pub fn new(start_ts: u64, commit_ts: u64, count: usize, reader: DecrypterReader<File>) -> Self {
        let um = UserMeta::new(start_ts, commit_ts);
        let val_buf = Value::encode_buf(0, &um.to_array(), commit_ts, &[]);
        let val_base_len = val_buf.len();
        Self {
            key_buf_len: 0,
            val_buf,
            val_buf_len: 0,
            row_id_buf_len: 0,
            val_base_len,
            count,
            idx: 0,
            // lazy init
            buf_readers: None,
            buf_reader_idx: 0,
            offset: 0,
            reader,
        }
    }

    fn init(&mut self) -> crate::Result<()> {
        let buf_reader0 = Vec::with_capacity(4 * 1024 * 1024);
        let buf_reader1 = Vec::with_capacity(4 * 1024 * 1024);
        self.buf_readers = Some(vec![buf_reader0, buf_reader1]);

        for i in 0..2 {
            let mut compressed_size_buf = [0u8; 4];
            self.reader
                .read_exact(&mut compressed_size_buf[..])
                .unwrap();
            let compressed_size = u32::from_le_bytes(compressed_size_buf);
            let mut compressed_buf = Vec::with_capacity(compressed_size as usize);
            self.reader.read_exact(&mut compressed_buf).unwrap();

            let buf_reader = &mut self.buf_readers.as_mut().unwrap()[i];
            decompress_lz4_to_buffer(&compressed_buf, Some(compressed_size as i32), buf_reader)?;
        }
        Ok(())
    }

    fn key(&self) -> &[u8] {
        &self.buf_readers.as_ref().unwrap()[self.buf_reader_idx]
            [self.offset + 2..self.offset + 2 + self.key_buf_len]
    }

    fn row_id(&self) -> &[u8] {
        let offset = self.offset + 2 + self.key_buf_len + 4 + self.val_buf_len + 2;
        &self.buf_readers.as_ref().unwrap()[self.buf_reader_idx]
            [offset..offset + self.row_id_buf_len]
    }

    fn valid(&self) -> bool {
        self.idx <= self.count
    }

    fn next(&mut self) -> crate::Result<()> {
        self.idx += 1;
        if self.idx > self.count {
            return Ok(());
        }

        self.offset += 2 + self.key_buf_len + 4 + self.val_buf_len + 2 + self.row_id_buf_len;
        if self.offset == self.buf_readers.as_ref().unwrap()[self.buf_reader_idx].len() {
            if self.buf_reader_idx == 1 {
                for i in 0..2 {
                    self.buf_readers.as_mut().unwrap()[i].clear();
                    let mut compressed_size_buf = [0u8; 4];
                    self.reader
                        .read_exact(&mut compressed_size_buf[..])
                        .unwrap();
                    let compressed_size = u32::from_le_bytes(compressed_size_buf);
                    let mut compressed_buf = Vec::with_capacity(compressed_size as usize);
                    self.reader.read_exact(&mut compressed_buf).unwrap();

                    let buf_reader = &mut self.buf_readers.as_mut().unwrap()[i];
                    decompress_lz4_to_buffer(
                        &compressed_buf,
                        Some(compressed_size as i32),
                        buf_reader,
                    )?;
                }
                self.buf_reader_idx = 0;
            } else {
                self.buf_reader_idx += 1;
            }
            self.offset = 0;
        }

        let mut offset = self.offset;
        let buf_reader = &self.buf_readers.as_ref().unwrap()[self.buf_reader_idx];
        self.key_buf_len =
            u16::from_le_bytes(buf_reader[offset..offset + 2].try_into().unwrap()) as usize;
        offset += 2 + self.key_buf_len;
        self.val_buf_len =
            u32::from_le_bytes(buf_reader[offset..offset + 4].try_into().unwrap()) as usize;
        self.val_buf.resize(self.val_base_len, 0);
        self.val_buf
            .extend_from_slice(&buf_reader[offset + 4..offset + 4 + self.val_buf_len]);

        offset += 4 + self.val_buf_len;
        self.row_id_buf_len =
            u16::from_le_bytes(buf_reader[offset..offset + 2].try_into().unwrap()) as usize;

        Ok(())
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
    pub uncompressed_size: usize,
    pub keys: usize,
}

pub struct MergeIterator {
    #[allow(clippy::vec_box)]
    heap: Vec<Box<KvPairsReader>>,
    prev_key: Vec<u8>,
    prev_val: Vec<u8>,
    prev_row_id: Vec<u8>,
    key_prefix: Vec<u8>,
    pub(crate) duplicated_entries: Vec<DuplicateEntry>,
    pub(crate) duplicated_entries_size: usize,
    last_dup_entry_key: Vec<u8>,
    last_dup_entry_row_id: Vec<u8>,
    // TODO(zeminzhou): remove this field after all clients are updated.
    new_client: bool,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct DuplicateEntry {
    pub key: String,
    pub values: Vec<String>,
}

impl MergeIterator {
    pub fn new(readers: Vec<KvPairsReader>, key_prefix: &[u8], new_client: bool) -> Self {
        let mut heap = Vec::with_capacity(readers.len());
        for mut reader in readers {
            reader.init().unwrap();
            reader.next().unwrap();
            heap.push(Box::new(reader));
        }
        let mut it = Self {
            heap,
            prev_key: vec![],
            prev_val: vec![],
            prev_row_id: vec![],
            key_prefix: key_prefix.to_vec(),
            duplicated_entries: vec![],
            duplicated_entries_size: 0,
            last_dup_entry_key: vec![],
            last_dup_entry_row_id: vec![],
            new_client,
        };
        it.init_heap();
        it.prev_key = it.key().to_vec();
        it.prev_val = it.value().to_vec();
        it.prev_row_id = it.row_id().to_vec();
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
        match self.heap[a].key().cmp(self.heap[b].key()) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Equal => self.heap[a].row_id() < self.heap[b].row_id(),
            std::cmp::Ordering::Greater => false,
        }
    }

    pub fn key(&self) -> &[u8] {
        self.heap[0].key()
    }

    pub fn value(&self) -> &[u8] {
        &self.heap[0].val_buf
    }

    pub fn row_id(&self) -> &[u8] {
        self.heap[0].row_id()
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

    pub fn next_maybe_dup(&mut self) -> crate::Result<bool> {
        let heap_len = self.heap.len();
        if heap_len == 0 {
            return Ok(false);
        }
        let first = &mut self.heap[0];
        first.next()?;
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
        let row_id = self.heap[0].row_id();
        let val_base_len = self.heap[0].val_base_len;
        if key == self.prev_key.as_slice() {
            // For old load data client, the row_id is empty. So we only need
            // to compare row_id when it's not empty.
            //
            // TODO(zeminzhou): remove this check after all clients are updated.
            if self.new_client && row_id == self.prev_row_id.as_slice() {
                return Ok(true);
            }

            if self.duplicated_entries_size > MAX_DUP_SIZE {
                return Err(Error::TooManyDuplicatedKeys(
                    self.duplicated_entries.len().to_string(),
                ));
            }
            let val_str = hex::encode(&val[val_base_len..]);
            if let Some(entry) = self.duplicated_entries.last_mut() {
                // For old client, the row_id always is empty, and no repeated keys in
                // KvPairsReader. So we don't need to compare row_id.
                //
                // For new client, the row_id is not empty, and there may be repeated keys in
                // KvPairsReader. So we need to compare row_id to avoid adding the repeated
                // values.
                //
                // TODO(zeminzhou): remove this check after all clients are updated.
                if self.last_dup_entry_key.as_slice() == key {
                    if row_id.is_empty() || self.last_dup_entry_row_id.as_slice() != row_id {
                        self.duplicated_entries_size += val.len();
                        entry.values.push(val_str);
                    }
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
            self.last_dup_entry_row_id = row_id.to_vec();
            return Ok(true);
        }
        self.prev_key.truncate(0);
        self.prev_key.extend_from_slice(key);
        self.prev_val.truncate(0);
        self.prev_val.extend_from_slice(val);
        self.prev_row_id.truncate(0);
        self.prev_row_id.extend_from_slice(row_id);
        Ok(false)
    }
}
