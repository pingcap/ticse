// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::{Display, Formatter},
    iter::Iterator as StdIterator,
    ops::Deref,
    sync::Arc,
};

use bytes::{Buf, BufMut, Bytes};
use tikv_util::codec::number::NumberEncoder;

use crate::{
    table::{
        encode_val_to_outer_val_owner, search,
        sstable::{key_diff_idx, EntrySlice},
        InnerKey, Iterator, Value,
    },
    USER_META_SIZE,
};

const BATCH_FILE_FORMAT: u16 = 1;
const BATCH_FILE_MAGIC: u32 = 2785588940;
const U32_SIZE: usize = std::mem::size_of::<u32>();

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TxnFileId {
    pub shard_id: u64,
    pub shard_ver: u64,
    pub start_ts: u64,
}

impl TxnFileId {
    pub fn new(shard_id: u64, shard_ver: u64, start_ts: u64) -> Self {
        Self {
            shard_id,
            shard_ver,
            start_ts,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TxnChunkId {
    pub start_ts: u64,
    pub chunk_id: u32,
}

impl TxnChunkId {
    pub fn new(start_ts: u64, chunk_id: u32) -> Self {
        Self { start_ts, chunk_id }
    }
}

impl Display for TxnChunkId {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}_{:08x}.txn", self.start_ts, self.chunk_id)
    }
}

#[derive(Clone)]
pub struct TxnCtx {
    user_meta: Bytes,
    lock_val_prefix: Bytes,
    version: u64,
    shard_ver: u64,
}

impl TxnCtx {
    pub fn new(user_meta: Bytes, lock_val_prefix: Bytes, version: u64, shard_ver: u64) -> Self {
        Self {
            user_meta,
            lock_val_prefix,
            version,
            shard_ver,
        }
    }

    pub fn is_lock(&self) -> bool {
        !self.lock_val_prefix.is_empty()
    }
}

#[derive(Clone)]
pub struct TxnFile {
    inner: Arc<TxnFileInner>,
}

impl TxnFile {
    pub fn new(id: TxnFileId, chunks_data: Vec<(u32, Bytes)>, txn_ctx: TxnCtx) -> Self {
        let mut chunks = Vec::with_capacity(chunks_data.len());
        for (chunk_id, chunk_data) in chunks_data {
            let txn_file_chunk_id = TxnChunkId::new(id.start_ts, chunk_id);
            let chunk = TxnChunk::new(txn_file_chunk_id, chunk_data, txn_ctx.clone());
            chunks.push(chunk);
        }
        Self {
            inner: Arc::new(TxnFileInner::new(id, chunks, txn_ctx)),
        }
    }

    pub fn get_value(&self, key: InnerKey<'_>, outer_val_owner: &mut Vec<u8>) -> Value {
        for chunk in &self.chunks {
            let val = chunk.get_value(key, outer_val_owner);
            if val.is_valid() {
                return val;
            }
        }
        Value::new()
    }

    pub fn key_hash_exists(&self, key_hash: u64) -> bool {
        for chunk in &self.chunks {
            if chunk.hash_index.exists(key_hash) {
                return true;
            }
        }
        false
    }

    pub fn get_lock_val_prefix(&self) -> &[u8] {
        self.txn_ctx.lock_val_prefix.chunk()
    }
}

impl Deref for TxnFile {
    type Target = TxnFileInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub struct TxnFileInner {
    id: TxnFileId,
    txn_ctx: TxnCtx,
    chunks: Vec<TxnChunk>,
    size: usize,
}

impl TxnFileInner {
    fn new(id: TxnFileId, chunks: Vec<TxnChunk>, txn_ctx: TxnCtx) -> Self {
        let size = chunks.iter().map(|chunk| chunk.size()).sum();
        Self {
            id,
            chunks,
            txn_ctx,
            size,
        }
    }

    pub fn version(&self) -> u64 {
        self.txn_ctx.version
    }

    pub fn shard_ver(&self) -> u64 {
        self.txn_ctx.shard_ver
    }

    pub(crate) fn smallest(&self) -> InnerKey<'_> {
        self.chunks[0].index.smallest()
    }

    pub(crate) fn biggest(&self) -> InnerKey<'_> {
        self.chunks.last().unwrap().index.biggest()
    }

    pub(crate) fn start_ts(&self) -> u64 {
        self.id.start_ts
    }

    pub(crate) fn id(&self) -> TxnFileId {
        self.id
    }

    pub fn chunk_ids(&self) -> Vec<u32> {
        self.chunks.iter().map(|chunk| chunk.id.chunk_id).collect()
    }

    pub fn size(&self) -> usize {
        self.size
    }
}

#[derive(Clone)]
pub struct TxnChunk {
    inner: Arc<TxnChunkInner>,
}

impl TxnChunk {
    pub fn new(id: TxnChunkId, data: Bytes, txn_ctx: TxnCtx) -> Self {
        Self {
            inner: Arc::new(TxnChunkInner::new(id, data, txn_ctx)),
        }
    }

    pub fn get_value(&self, key: InnerKey<'_>, outer_val_owner: &mut Vec<u8>) -> Value {
        if key < self.index.smallest() || key > self.index.biggest() {
            return Value::new();
        }
        let key_hash = farmhash::fingerprint64(key.as_ref());
        if let Some(key_addr) = self.hash_index.get_entry(key_hash) {
            let mut iter = TxnChunkIterator::new(self.clone(), false);
            iter.locate_key(key_addr);
            if iter.key() != key {
                // There may be hash conflict.
                iter.seek(key);
            }
            if iter.valid() && iter.key() == key {
                return encode_val_to_outer_val_owner(iter.value(), outer_val_owner);
            }
        }
        Value::new()
    }
}

impl Deref for TxnChunk {
    type Target = TxnChunkInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub struct TxnChunkInner {
    id: TxnChunkId,
    keys: Bytes,
    vals: Bytes,
    index: TxnChunkIndex,
    hash_index: TxnChunkHashIndex,
    properties: Bytes,
    txn_ctx: TxnCtx,
}

#[derive(Clone)]
struct TxnChunkIndex {
    block_offs: Bytes,
    key_offs: Bytes,
    keys: Bytes,
    num_blocks: usize,
}

impl TxnChunkIndex {
    fn new(mut idx_data: Bytes) -> Self {
        let num_blocks = idx_data.get_u32_le() as usize;
        let block_offs = idx_data.slice(..(num_blocks + 1) * U32_SIZE);
        idx_data.advance((num_blocks + 1) * U32_SIZE);
        let key_offs = idx_data.slice(..(num_blocks + 1) * U32_SIZE);
        idx_data.advance((num_blocks + 1) * U32_SIZE);
        Self {
            block_offs,
            key_offs,
            keys: idx_data,
            num_blocks,
        }
    }

    fn get_block_key_off(&self, i: usize) -> usize {
        (&self.key_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    fn block_key(&self, i: usize) -> &[u8] {
        let start_off = self.get_block_key_off(i);
        let end_off = self.get_block_key_off(i + 1);
        &self.keys[start_off..end_off]
    }

    fn seek_block(&self, key: &[u8]) -> usize {
        search(self.num_blocks, |i| self.block_key(i) > key)
    }

    fn get_block_off(&self, i: usize) -> usize {
        (&self.block_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    pub fn smallest(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.block_key(0))
    }

    pub fn biggest(&self) -> InnerKey<'_> {
        let off = self.get_block_key_off(self.num_blocks);
        InnerKey::from_inner_buf(&self.keys[off..])
    }
}

impl TxnChunkInner {
    pub fn new(id: TxnChunkId, data: Bytes, txn_ctx: TxnCtx) -> Self {
        let footer = Self::load_footer(&data);
        let keys = data.slice(..footer.values_offset as usize);
        let vals = data.slice(footer.values_offset as usize..footer.index_offset as usize);
        let idx_data = data.slice(footer.index_offset as usize..footer.hash_index_offset as usize);
        let hash_idx_data =
            data.slice(footer.hash_index_offset as usize..footer.properties_offset as usize);
        let properties =
            data.slice(footer.properties_offset as usize..data.len() - TXN_FILE_CHUNK_FOOTER_SIZE);
        let index = TxnChunkIndex::new(idx_data);
        let hash_index = TxnChunkHashIndex::new(hash_idx_data);
        Self {
            id,
            keys,
            vals,
            index,
            hash_index,
            properties,
            txn_ctx,
        }
    }

    fn load_footer(data: &[u8]) -> TxnChunkFooter {
        let mut footer = TxnChunkFooter::default();
        let footer_off = data.len() - TXN_FILE_CHUNK_FOOTER_SIZE;
        let footer_buf = &data[footer_off..];
        footer.unmarshal(footer_buf);
        assert_eq!(footer.magic, BATCH_FILE_MAGIC);
        assert_eq!(footer.format_version, BATCH_FILE_FORMAT);
        footer
    }

    pub fn id(&self) -> TxnChunkId {
        self.id
    }

    pub fn properties(&self) -> &[u8] {
        &self.properties
    }

    pub fn size(&self) -> usize {
        self.keys.len() + self.vals.len()
    }
}

pub struct TxnFileIterator {
    file: TxnFile,
    reverse: bool,
    chunk_iter: Option<TxnChunkIterator>,
    chunk_idx: usize,
}

impl TxnFileIterator {
    pub fn new(file: TxnFile, reverse: bool) -> Self {
        Self {
            file,
            reverse,
            chunk_iter: None,
            chunk_idx: 0,
        }
    }
}

impl Iterator for TxnFileIterator {
    fn next(&mut self) {
        if !self.valid() {
            return;
        }
        let chunk_iter = self.chunk_iter.as_mut().unwrap();
        chunk_iter.next();
        if !chunk_iter.valid() {
            if self.reverse {
                if self.chunk_idx == 0 {
                    self.chunk_iter = None;
                    return;
                }
                self.chunk_idx -= 1;
            } else {
                if self.chunk_idx == self.file.chunks.len() - 1 {
                    self.chunk_iter = None;
                    return;
                }
                self.chunk_idx += 1;
            }
            let mut new_chunk_iter =
                TxnChunkIterator::new(self.file.chunks[self.chunk_idx].clone(), self.reverse);
            new_chunk_iter.rewind();
            self.chunk_iter = Some(new_chunk_iter);
        }
    }

    fn next_version(&mut self) -> bool {
        false
    }

    fn rewind(&mut self) {
        let chunk = if self.reverse {
            self.chunk_idx = self.file.chunks.len() - 1;
            self.file.chunks.last().unwrap().clone()
        } else {
            self.chunk_idx = 0;
            self.file.chunks.first().unwrap().clone()
        };
        let mut chunk_iter = TxnChunkIterator::new(chunk, self.reverse);
        chunk_iter.rewind();
        self.chunk_iter = Some(chunk_iter);
    }

    fn seek(&mut self, key: InnerKey<'_>) {
        for (i, chunk) in self.file.chunks.iter().enumerate() {
            if key <= chunk.index.biggest() {
                self.chunk_idx = i;
                let mut chunk_iter = TxnChunkIterator::new(chunk.clone(), self.reverse);
                chunk_iter.seek(key);
                self.chunk_iter = Some(chunk_iter);
                return;
            }
        }
        // key is greater than last chunk biggest.
        if self.reverse {
            self.rewind()
        } else {
            self.chunk_iter = None;
        }
    }

    fn key(&self) -> InnerKey<'_> {
        self.chunk_iter.as_ref().unwrap().key()
    }

    fn value(&self) -> Value {
        self.chunk_iter.as_ref().unwrap().value()
    }

    fn valid(&self) -> bool {
        self.chunk_iter
            .as_ref()
            .map(|it| it.valid())
            .unwrap_or_default()
    }
}

struct TxnChunkIterator {
    chunk: TxnChunk,
    block_iter: TxnChunkBlockIterator,
    num_blocks: usize,
    block_pos: usize,
    reverse: bool,
    val_buf: Vec<u8>,
}

impl TxnChunkIterator {
    fn new(chunk: TxnChunk, reverse: bool) -> Self {
        let num_blocks = chunk.index.num_blocks;
        let val_buf = if chunk.txn_ctx.is_lock() {
            chunk.txn_ctx.lock_val_prefix.to_vec()
        } else {
            chunk.txn_ctx.user_meta.to_vec()
        };
        Self {
            chunk,
            block_iter: TxnChunkBlockIterator::default(),
            num_blocks,
            block_pos: 0,
            reverse,
            val_buf,
        }
    }

    fn seek_inner(&mut self, key: &[u8]) {
        self.block_pos = self.chunk.index.seek_block(key).saturating_sub(1);
        self.load_block();
        self.block_iter.seek(key);
    }

    fn load_block(&mut self) {
        let block_start_off = self.chunk.index.get_block_off(self.block_pos);
        let block_end_off = self.chunk.index.get_block_off(self.block_pos + 1);
        let block = self.chunk.keys.slice(block_start_off..block_end_off);
        self.block_iter.set_block(block);
    }

    fn next_inner(&mut self) {
        self.block_iter.next();
        if self.valid() {
            return;
        }
        if self.block_pos + 1 < self.num_blocks {
            self.block_pos += 1;
            self.load_block();
            self.block_iter.set_idx(0);
        }
    }

    fn prev_inner(&mut self) {
        self.block_iter.prev();
        if self.valid() {
            return;
        }
        if self.block_pos > 0 {
            self.block_pos -= 1;
            self.load_block();
            self.block_iter.set_idx(self.block_iter.num_keys as i32 - 1);
        }
    }

    fn sync_val(&mut self) {
        if !self.valid() {
            return;
        }
        let val = self.block_iter.get_val(&self.chunk.vals);
        if self.chunk.txn_ctx.is_lock() {
            self.val_buf
                .truncate(self.chunk.txn_ctx.lock_val_prefix.len());
            self.val_buf.push(txn_types::SHORT_VALUE_PREFIX);
            self.val_buf.encode_var_u64(val.len() as u64).unwrap();
            self.val_buf.extend_from_slice(val);
        } else {
            self.val_buf.truncate(USER_META_SIZE);
            self.val_buf.extend_from_slice(val);
        }
    }

    fn locate_key(&mut self, key_addr: KeyAddr) {
        self.block_pos = key_addr.block_idx as usize;
        self.load_block();
        self.block_iter.set_idx(key_addr.key_idx as i32);
        self.sync_val();
    }
}

impl Iterator for TxnChunkIterator {
    fn next(&mut self) {
        if self.reverse {
            self.prev_inner();
        } else {
            self.next_inner();
        }
        self.sync_val();
    }

    fn next_version(&mut self) -> bool {
        false
    }

    fn rewind(&mut self) {
        if self.reverse {
            self.block_pos = self.num_blocks - 1;
            self.load_block();
            self.block_iter.set_idx(self.block_iter.num_keys as i32 - 1);
        } else {
            self.block_pos = 0;
            self.load_block();
            self.block_iter.set_idx(0);
        }
        self.sync_val();
    }

    fn seek(&mut self, key: InnerKey<'_>) {
        if self.reverse {
            if self.chunk.index.biggest() < key {
                self.rewind();
                return;
            }
            if key < self.chunk.index.smallest() {
                self.block_iter.eof = true;
                return;
            }
        } else {
            if key < self.chunk.index.smallest() {
                self.rewind();
                return;
            }
            if self.chunk.index.biggest() < key {
                self.block_iter.eof = true;
                return;
            }
        }
        self.seek_inner(key.deref());
        if self.reverse && self.key() > key {
            self.prev_inner();
        }
        self.sync_val();
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.block_iter.key_buf)
    }

    fn value(&self) -> Value {
        Value::new_with_meta_version(
            0,
            self.chunk.txn_ctx.version,
            self.chunk.txn_ctx.user_meta.len() as u8,
            &self.val_buf,
        )
    }

    fn valid(&self) -> bool {
        self.block_iter.num_keys > 0 && !self.block_iter.eof
    }
}

#[derive(Default)]
struct TxnChunkBlockIterator {
    num_keys: usize,
    key_buf: Vec<u8>,
    common_prefix_len: usize,
    key_offs: Bytes,
    val_offs: Bytes,
    keys: Bytes,
    key_idx: i32,
    eof: bool,
}

impl TxnChunkBlockIterator {
    fn set_block(&mut self, mut block: Bytes) {
        self.num_keys = block.get_u32_le() as usize;
        let common_prefix_len = block.get_u16_le() as usize;
        self.key_buf.truncate(0);
        self.key_buf.extend_from_slice(&block[..common_prefix_len]);
        self.common_prefix_len = common_prefix_len;
        block.advance(common_prefix_len);
        self.key_offs = block.slice(..(self.num_keys + 1) * U32_SIZE);
        block.advance(self.key_offs.len());
        self.val_offs = block.slice(..(self.num_keys + 1) * U32_SIZE);
        block.advance(self.val_offs.len());
        self.keys = block;
    }

    fn seek(&mut self, key: &[u8]) {
        let common_prefix = &self.key_buf[..self.common_prefix_len];
        if key.len() <= common_prefix.len() {
            if key <= common_prefix {
                self.set_idx(0);
            } else {
                self.set_idx(self.num_keys as i32);
            }
            return;
        }
        use std::cmp::Ordering::*;
        match &key[..common_prefix.len()].cmp(common_prefix) {
            Less => {
                self.set_idx(0);
                return;
            }
            Greater => {
                self.set_idx(self.num_keys as i32);
                return;
            }
            Equal => {}
        };
        let diff_key = &key[common_prefix.len()..];
        let found_idx = search(self.num_keys, |i| {
            let diff_key_start = self.get_key_off(i);
            let diff_key_end = self.get_key_off(i + 1);
            &self.keys[diff_key_start..diff_key_end] >= diff_key
        });
        self.set_idx(found_idx as i32);
    }

    fn set_idx(&mut self, i: i32) {
        self.key_idx = i;
        self.eof = self.key_idx < 0 || self.key_idx >= self.num_keys as i32;
        if !self.eof {
            let diff_key_start = self.get_key_off(self.key_idx as usize);
            let diff_key_end = self.get_key_off(self.key_idx as usize + 1);
            self.key_buf.truncate(self.common_prefix_len);
            self.key_buf
                .extend_from_slice(&self.keys[diff_key_start..diff_key_end]);
        }
    }

    fn get_key_off(&self, i: usize) -> usize {
        (&self.key_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    fn get_val_off(&self, i: usize) -> usize {
        (&self.val_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    fn get_val<'a>(&'a self, values: &'a [u8]) -> &[u8] {
        let start = self.get_val_off(self.key_idx as usize);
        let end = self.get_val_off(self.key_idx as usize + 1);
        &values[start..end]
    }

    fn next(&mut self) {
        self.set_idx(self.key_idx + 1);
    }

    fn prev(&mut self) {
        self.set_idx(self.key_idx - 1);
    }
}

#[derive(Default)]
pub struct TxnChunkBuilder {
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    block: TxnChunkBlockBuffer,
    block_keys: EntrySlice,
    block_offsets: Vec<u32>,
    idx_buf: Vec<u8>,
    target_block_entries: usize,
    properties: Vec<u8>,
    biggest_key: Vec<u8>,
    hash_idx_builder: HashIndexBuilder,
}

impl TxnChunkBuilder {
    pub fn new(target_block_entries: usize) -> Self {
        let mut builder = Self::default();
        builder.target_block_entries = target_block_entries;
        builder
    }

    pub fn add_entry(&mut self, key: &[u8], val: &[u8]) {
        let key_hash = farmhash::fingerprint64(key);
        let block_idx = self.block_offsets.len() as u16;
        let key_idx = self.block.tmp_keys.length() as u16;
        self.hash_idx_builder
            .add_key_hash(key_hash, KeyAddr::new(block_idx, key_idx));
        self.block.tmp_keys.append(key);
        self.block.tmp_vals.append(val);
        if self.block.tmp_keys.length() == self.target_block_entries {
            self.finish_block();
        }
    }

    pub fn set_properties(&mut self, meta: Vec<u8>) {
        self.properties = meta;
    }

    fn finish_block(&mut self) {
        self.block_keys.append(self.block.tmp_keys.get_entry(0));
        self.block_offsets.push(self.key_buf.len() as u32);
        let common_prefix_len = self.block.common_prefix_len();
        let num_entries = self.block.tmp_keys.length();
        self.key_buf.put_u32_le(num_entries as u32);
        self.key_buf.put_u16_le(common_prefix_len as u16);
        let common_prefix = &self.block.tmp_keys.get_entry(0)[..common_prefix_len];
        self.key_buf.extend_from_slice(common_prefix);
        let mut key_offset = 0u32;
        for i in 0..num_entries {
            self.key_buf.put_u32_le(key_offset);
            let key = self.block.tmp_keys.get_entry(i);
            key_offset += (key.len() - common_prefix_len) as u32;
        }
        self.key_buf.put_u32_le(key_offset);
        for i in 0..num_entries {
            self.key_buf.put_u32_le(self.val_buf.len() as u32);
            let val = self.block.tmp_vals.get_entry(i);
            self.val_buf.extend_from_slice(val);
        }
        self.key_buf.put_u32_le(self.val_buf.len() as u32);
        for i in 0..num_entries {
            let key = self.block.tmp_keys.get_entry(i);
            self.key_buf.extend_from_slice(&key[common_prefix_len..]);
        }
        self.biggest_key.truncate(0);
        self.biggest_key
            .extend_from_slice(self.block.tmp_keys.get_last());
        self.block.reset();
    }

    fn build_index(&mut self) {
        let num_blocks = self.block_keys.length();
        self.idx_buf.put_u32_le(num_blocks as u32);
        for i in 0..num_blocks {
            let block_offset = self.block_offsets[i];
            self.idx_buf.put_u32_le(block_offset);
        }
        self.idx_buf.put_u32_le(self.key_buf.len() as u32);
        let mut offset = 0u32;
        for i in 0..num_blocks {
            self.idx_buf.put_u32_le(offset);
            let block_key = self.block_keys.get_entry(i);
            offset += block_key.len() as u32;
        }
        self.idx_buf.put_u32_le(offset);
        for i in 0..num_blocks {
            let block_key = self.block_keys.get_entry(i);
            self.idx_buf.extend_from_slice(block_key)
        }
        self.idx_buf.extend_from_slice(&self.biggest_key);
    }

    pub fn finish(&mut self, data_buf: &mut Vec<u8>) {
        if self.block.length() > 0 {
            self.finish_block();
        }
        self.build_index();
        let (bucket_buf, entry_buf) = self.hash_idx_builder.build();
        let hash_index_len = bucket_buf.len() + entry_buf.len();
        let size = self.key_buf.len()
            + self.val_buf.len()
            + self.idx_buf.len()
            + hash_index_len
            + self.properties.len()
            + TXN_FILE_CHUNK_FOOTER_SIZE;
        data_buf.reserve(size);
        data_buf.extend_from_slice(&self.key_buf);
        data_buf.extend_from_slice(&self.val_buf);
        data_buf.extend_from_slice(&self.idx_buf);
        data_buf.extend_from_slice(&bucket_buf);
        data_buf.extend_from_slice(&entry_buf);
        data_buf.extend_from_slice(&self.properties);
        let values_offset = self.key_buf.len() as u32;
        let index_offset = values_offset + self.val_buf.len() as u32;
        let hash_index_offset = index_offset + self.idx_buf.len() as u32;
        let properties_offset = hash_index_offset + hash_index_len as u32;
        let footer = TxnChunkFooter {
            values_offset,
            index_offset,
            hash_index_offset,
            properties_offset,
            reserved: 0,
            format_version: BATCH_FILE_FORMAT,
            magic: BATCH_FILE_MAGIC,
        };
        data_buf.extend_from_slice(footer.marshal());
    }
}

#[derive(Default)]
struct TxnChunkBlockBuffer {
    tmp_keys: EntrySlice,
    tmp_vals: EntrySlice,
}

impl TxnChunkBlockBuffer {
    fn length(&self) -> usize {
        self.tmp_keys.length()
    }

    fn common_prefix_len(&self) -> usize {
        let first_key = self.tmp_keys.get_entry(0);
        let last_key = self.tmp_keys.get_last();
        key_diff_idx(first_key, last_key)
    }

    fn reset(&mut self) {
        self.tmp_keys.reset();
        self.tmp_vals.reset();
    }
}

pub const TXN_FILE_CHUNK_FOOTER_SIZE: usize = std::mem::size_of::<TxnChunkFooter>();

#[repr(C)]
#[derive(Default, Clone, Copy, Debug)]
struct TxnChunkFooter {
    values_offset: u32,
    index_offset: u32,
    hash_index_offset: u32,
    properties_offset: u32,
    reserved: u16,
    format_version: u16,
    magic: u32,
}

impl TxnChunkFooter {
    pub fn marshal(&self) -> &[u8] {
        let footer_ptr = self as *const TxnChunkFooter as *const u8;
        unsafe { std::slice::from_raw_parts(footer_ptr, TXN_FILE_CHUNK_FOOTER_SIZE) }
    }

    pub fn unmarshal(&mut self, data: &[u8]) {
        let footer_ptr = data.as_ptr() as *const TxnChunkFooter;
        *self = unsafe { *footer_ptr };
    }
}

pub(crate) struct TxnChunkHashIndex {
    data: Bytes,
    num_buckets: usize,
    entries_base_off: usize,
}

impl TxnChunkHashIndex {
    pub(crate) fn new(data: Bytes) -> Self {
        let num_buckets = data.chunk().get_u32_le() as usize;
        let entries_base_off = 4 + num_buckets * 4 + 4;
        Self {
            data,
            num_buckets,
            entries_base_off,
        }
    }

    pub(crate) fn get_entry(&self, key_hash: u64) -> Option<KeyAddr> {
        let bucket_idx = (key_hash & (self.num_buckets as u64 - 1)) as usize;
        let bucket_entry_start_off =
            self.entries_base_off + (&self.data[4 + bucket_idx * 4..]).get_u32_le() as usize;
        let bucket_entry_end_off =
            self.entries_base_off + (&self.data[8 + bucket_idx * 4..]).get_u32_le() as usize;
        let mut entry_buf = &self.data[bucket_entry_start_off..bucket_entry_end_off];
        while !entry_buf.is_empty() {
            let entry_key_hash = entry_buf.get_u64_le();
            let block_idx = entry_buf.get_u16_le();
            let key_idx = entry_buf.get_u16_le();
            if entry_key_hash == key_hash {
                return Some(KeyAddr { block_idx, key_idx });
            }
        }
        None
    }

    pub(crate) fn exists(&self, key_hash: u64) -> bool {
        self.get_entry(key_hash).is_some()
    }
}

#[derive(Default)]
pub struct HashIndexBuilder {
    key_hashes: Vec<(u64, KeyAddr)>,
}

#[derive(Clone, Copy)]
pub struct KeyAddr {
    pub block_idx: u16,
    pub key_idx: u16,
}

impl KeyAddr {
    pub fn new(block_idx: u16, key_idx: u16) -> Self {
        Self { block_idx, key_idx }
    }
}

impl HashIndexBuilder {
    pub(crate) fn add_key_hash(&mut self, key_hash: u64, key_addr: KeyAddr) {
        self.key_hashes.push((key_hash, key_addr))
    }

    pub(crate) fn build(&mut self) -> (Vec<u8>, Vec<u8>) {
        let num_buckets = (self.key_hashes.len().next_power_of_two() / 4).max(2);
        let bucket_mask = (num_buckets - 1) as u64;
        self.key_hashes.sort_by(|&(hash_a, _), &(hash_b, _)| {
            (hash_a & bucket_mask).cmp(&(hash_b & bucket_mask))
        });
        let mut bucket_buf = Vec::with_capacity(4 + num_buckets * 4 + 4);
        bucket_buf.put_u32_le(num_buckets as u32);
        bucket_buf.put_u32_le(0u32);
        let mut entry_buf = Vec::with_capacity(self.key_hashes.len() * 12);
        let mut current_bucket = 0;
        for &(key_hash, key_addr) in &self.key_hashes {
            let bucket_num = (key_hash & bucket_mask) as usize;
            while bucket_num > current_bucket {
                bucket_buf.put_u32_le(entry_buf.len() as u32);
                current_bucket += 1;
            }
            entry_buf.put_u64_le(key_hash);
            entry_buf.put_u16_le(key_addr.block_idx);
            entry_buf.put_u16_le(key_addr.key_idx);
        }
        while current_bucket < num_buckets {
            bucket_buf.put_u32_le(entry_buf.len() as u32);
            current_bucket += 1;
        }
        (bucket_buf, entry_buf)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Deref;

    use crate::{
        table::{
            sstable::{get_test_key, get_test_value},
            txn_file::{TxnChunkBuilder, TxnCtx, TxnFile, TxnFileId, TxnFileIterator},
            InnerKey,
        },
        Iterator, UserMeta,
    };

    #[test]
    fn test_batch_file() {
        let mut batch_builder = TxnChunkBuilder::new(10);
        for i in 0..100 {
            let key = get_test_key("batch", i);
            let val = get_test_value(i);
            batch_builder.add_entry(key.as_bytes(), val.as_bytes());
        }
        let mut chunk_1 = vec![];
        batch_builder.finish(&mut chunk_1);

        let mut batch_builder = TxnChunkBuilder::new(10);
        for i in 100..200 {
            let key = get_test_key("batch", i);
            let val = get_test_value(i);
            batch_builder.add_entry(key.as_bytes(), val.as_bytes());
        }
        let mut chunk_2 = vec![];
        batch_builder.finish(&mut chunk_2);

        let txn_ctx = TxnCtx {
            user_meta: UserMeta::new(3, 5).to_array().to_vec().into(),
            lock_val_prefix: Default::default(),
            version: 1,
            shard_ver: 1,
        };
        let id = TxnFileId::new(1, 1, 1);
        let batch_file = TxnFile::new(id, vec![(1, chunk_1.into()), (2, chunk_2.into())], txn_ctx);
        assert_eq!(
            batch_file.smallest().deref(),
            get_test_key("batch", 0).as_bytes()
        );
        assert_eq!(
            batch_file.biggest().deref(),
            get_test_key("batch", 199).as_bytes()
        );
        for i in 0..200 {
            let key = get_test_key("batch", i);
            let inner_key = InnerKey::from_inner_buf(key.as_bytes());
            let mut outer_buf = vec![];
            let val = batch_file.get_value(inner_key, &mut outer_buf);
            assert!(val.is_valid());
            let test_val = get_test_value(i);
            assert_eq!(val.get_value(), test_val.as_bytes());
        }
        let mut iter = TxnFileIterator::new(batch_file.clone(), false);
        iter.rewind();
        let mut i = 0;
        while iter.valid() {
            let key = iter.key();
            let val = iter.value();
            assert_eq!(get_test_key("batch", i).as_bytes(), key.deref());
            assert_eq!(get_test_value(i).as_bytes(), val.get_value());
            iter.next();
            i += 1;
        }
        assert_eq!(i, 200);
        for i in 0..200 {
            let key = get_test_key("batch", i);
            iter.seek(InnerKey::from_inner_buf(key.as_bytes()));
            assert!(iter.valid());
            assert_eq!(key.as_bytes(), iter.key().deref());
        }
        iter.seek(InnerKey::from_inner_buf(b"a"));
        assert!(iter.valid());
        assert_eq!(get_test_key("batch", 0).as_bytes(), iter.key().deref());
        assert_eq!(get_test_value(0).as_bytes(), iter.value().get_value());

        iter.seek(InnerKey::from_inner_buf(b"c"));
        assert!(!iter.valid());

        iter = TxnFileIterator::new(batch_file, true);
        iter.rewind();
        i = 199;
        while iter.valid() {
            let key = iter.key();
            let val = iter.value();
            assert_eq!(get_test_key("batch", i).as_bytes(), key.deref());
            assert_eq!(get_test_value(i).as_bytes(), val.get_value());
            iter.next();
            i = i.saturating_sub(1);
        }
        assert_eq!(i, 0);
        for i in 0..200 {
            let key = get_test_key("batch", i);
            iter.seek(InnerKey::from_inner_buf(key.as_bytes()));
            assert!(iter.valid());
            assert_eq!(key.as_bytes(), iter.key().deref());
        }
        iter.seek(InnerKey::from_inner_buf(b"a"));
        assert!(!iter.valid());

        iter.seek(InnerKey::from_inner_buf(b"c"));
        assert!(iter.valid());
        assert_eq!(get_test_key("batch", 199).as_bytes(), iter.key().deref());
        assert_eq!(get_test_value(199).as_bytes(), iter.value().get_value());
    }
}
