// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    cmp::Ordering,
    convert::TryFrom,
    fmt,
    fmt::{Debug, Display, Formatter},
    iter::Iterator as StdIterator,
    mem::size_of,
    ops::{Add, Deref},
    path::PathBuf,
    ptr, result, slice,
    sync::{atomic, atomic::AtomicU64},
};

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, BufMut};
use log_wrappers::Value as LogValue;
use thiserror::Error;
use tidb_query_common::storage::RowValue;

use super::blobtable::BlobRef;
use crate::{GLOBAL_SHARD_END_KEY, dfs};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SchemaOutOfDateInfo {
    pub schema_ver: i64,
    pub table_id: i64,
    pub column_id: i64,
    pub detail: String,
}

impl Display for SchemaOutOfDateInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "schema_ver:{} tbl:{} col:{} {}",
            self.schema_ver, self.table_id, self.column_id, self.detail
        )
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Row {
    pub key: Vec<u8>,
    pub user_meta: crate::UserMeta,
    pub value: Vec<u8>,
}

// Do nothing extra but just to make `maybe_async` works.
#[macro_export]
macro_rules! next {
    ($expr:expr) => {{ $expr.next() }};
    ($expr:expr, $args:expr) => {{ $expr.next_with_stats($args) }};
}

#[macro_export]
macro_rules! next_async {
    ($expr:expr) => {{
        if $expr.is_next_sync() {
            $expr.next()
        } else {
            $expr.next_async().await
        }
    }};
    ($expr:expr, $args:expr) => {{
        if $expr.is_next_sync() {
            $expr.next_with_stats($args)
        } else {
            $expr.next_with_stats_async($args).await
        }
    }};
}

// Do nothing extra but just to make `maybe_async` works.
#[macro_export]
macro_rules! next_version {
    ($expr:expr) => {{ $expr.next_version() }};
    ($expr:expr, $args:expr) => {{ $expr.next_version_with_stats($args) }};
}

#[macro_export]
macro_rules! next_version_async {
    ($expr:expr) => {{
        if $expr.is_next_version_sync() {
            $expr.next_version()
        } else {
            $expr.next_version_async().await
        }
    }};
    ($expr:expr, $args:expr) => {{
        if $expr.is_next_version_sync() {
            $expr.next_version_with_stats($args)
        } else {
            $expr.next_version_with_stats_async($args).await
        }
    }};
}

// Inline async `next_all_version`: the boxed trait method allocates on every
// step.
#[macro_export]
macro_rules! next_all_version_async {
    ($expr:expr) => {{
        if !$crate::next_version_async!($expr) {
            $crate::next_async!($expr);
        }
    }};
}

/// A leaf iterator's positioned key and version, without moving its cursor.
#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceCursor {
    /// Table-layer inner key held by this source.
    pub key: Vec<u8>,
    /// MVCC version currently held by this source, before outer filtering.
    pub version: u64,
}

/// A positioned entry whose payload owns its backing independently of the
/// iterator. User metadata is borrowed until the iterator moves.
pub struct RowValueEntry<'a> {
    pub value: RowValue,
    pub meta: u8,
    pub version: u64,
    pub user_meta: &'a [u8],
}

#[maybe_async::async_trait]
pub trait Iterator: Send {
    // next returns the next entry with different key on the latest version.
    // If old version is needed, call next_version.
    // TODO: add `async`. The method without `async` is a special case that generate
    // stub default implementation as `unimplemented!()`.
    #[maybe_async]
    fn next(&mut self);

    // The same as `next`, but also record read statistics data automatically.
    #[maybe_async]
    fn next_with_stats(&mut self, stats: &mut IterStats) {
        self.next().await;
        if self.valid() {
            stats.record_kv(self.key().len(), self.value_len());
        }
    }

    /// `is_next_sync` indicates that sync version of `next` can be used.
    fn is_next_sync(&self) -> bool {
        // TODO: remove default implementation.
        true
    }

    // next_version set the current entry to an older version.
    // The iterator must be valid to call this method.
    // It returns true if there is an older version, returns false if there is no
    // older version. The iterator is still valid and on the same key.
    #[maybe_async]
    fn next_version(&mut self) -> bool;

    // The same as `next_version`, but also record read statistics data
    // automatically.
    #[maybe_async]
    fn next_version_with_stats(&mut self, stats: &mut IterStats) -> bool {
        let res = self.next_version().await;
        if res && self.valid() {
            stats.record_kv(self.key().len(), self.value_len());
        }
        res
    }

    /// `is_next_version_sync` indicates that sync version of `next_version` can
    /// be used.
    fn is_next_version_sync(&self) -> bool {
        // TODO: remove default implementation.
        true
    }

    fn rewind(&mut self);
    async fn rewind_async(&mut self) {
        self.rewind();
    }

    fn seek(&mut self, key: InnerKey<'_>);
    async fn seek_async(&mut self, key: InnerKey<'_>) {
        self.seek(key);
    }

    fn is_cf_sync(&self, _cf: usize) -> bool {
        true
    }

    fn key(&self) -> InnerKey<'_>;

    fn value(&self) -> Value;

    /// Returns an owned field-addressable row when the current entry supports
    /// it. Callers fall back to `value()` for byte values. Requires a valid
    /// position; requesting metadata alone must not call this method.
    /// `projected_column_count` excludes integer handles and virtual fields.
    /// Implementations may keep full physical rows on the byte path.
    fn row_value(&self, _projected_column_count: usize) -> Option<RowValueEntry<'_>> {
        None
    }

    /// Returns the current entry's version. The iterator must be valid.
    ///
    /// Encoded-row iterators and forwarding adapters override this so version
    /// filtering does not materialize the value payload.
    fn version(&self) -> u64 {
        self.value().version
    }

    /// Returns the current entry's metadata flags without requiring its
    /// payload. The iterator must be valid.
    fn meta(&self) -> u8 {
        self.value().meta
    }

    /// Returns the exact logical payload length, excluding user metadata and
    /// the encoded Value header. The iterator must be valid.
    ///
    /// Split rows read persisted length metadata without parsing their fields.
    fn value_len(&self) -> usize {
        self.value().value_len()
    }

    fn valid(&self) -> bool;

    /// Collects leaf cursor states, including EOF, for scanner assertions.
    #[cfg(any(test, feature = "testexport"))]
    fn collect_source_cursors(&self, cursors: &mut Vec<Option<SourceCursor>>) {
        cursors.push(self.valid().then(|| SourceCursor {
            key: self.key().to_vec(),
            version: self.version(),
        }));
    }

    #[maybe_async]
    async fn seek_to_version(&mut self, version: u64, stats: &mut IterStats) -> bool {
        if version >= self.version() {
            return true;
        }
        while next_version!(self, stats).await {
            if version >= self.version() {
                return true;
            }
        }
        false
    }

    #[maybe_async]
    async fn next_all_version(&mut self) {
        if !next_version!(self).await {
            next!(self).await
        }
    }

    // NOTE: `rewind_and_dump` has side effect. Use with Caution.
    #[cfg(debug_assertions)]
    fn rewind_and_dump(&mut self) -> Vec<(String, Vec<DumpKv>)> {
        use bytes::Bytes;
        let mut kvs = vec![];
        self.rewind();
        while self.valid() {
            let key = OwnedInnerKey::from(self.key());
            let v = self.value();
            let value = if v.is_deleted() {
                None
            } else {
                Some(Bytes::copy_from_slice(v.get_value()))
            };
            kvs.push(DumpKv {
                key,
                ver: v.version,
                value,
            });
            self.next_all_version();
        }
        vec![(self.tag(), kvs)]
    }

    #[cfg(not(debug_assertions))]
    fn rewind_and_dump(&self) {}

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        String::new()
    }
}

/// `IterStats` contains internal read-operation statistics.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct IterStats {
    /// Total MVCC key-value pairs visited.
    pub keys: usize,
    /// Total bytes of visited key-value pairs.
    pub total_size: usize,
}

impl IterStats {
    #[inline]
    pub fn add(&mut self, other: &Self) {
        self.keys += other.keys;
        self.total_size += other.total_size;
    }

    #[inline]
    pub fn record_kv(&mut self, key_len: usize, value_len: usize) {
        self.keys += 1;
        self.total_size += key_len + value_len;
    }
}

pub const NO_COMPRESSION: u8 = 0;
pub const LZ4_COMPRESSION: u8 = 1;
pub const ZSTD_COMPRESSION: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[derive(Default)]
pub enum ChecksumType {
    None,
    #[default]
    Crc32c,
    Crc32,
}

impl ChecksumType {
    pub fn value(&self) -> u8 {
        match self {
            ChecksumType::None => 0,
            ChecksumType::Crc32c => 1,
            ChecksumType::Crc32 => 2,
        }
    }

    pub fn checksum(&self, data: &[u8]) -> u32 {
        match self {
            ChecksumType::None => 0,
            ChecksumType::Crc32c => crc32c::crc32c(data),
            ChecksumType::Crc32 => crc32fast::hash(data),
        }
    }

    pub fn append(&self, checksum: u32, data: &[u8]) -> u32 {
        match self {
            ChecksumType::None => 0,
            ChecksumType::Crc32c => crc32c::crc32c_append(checksum, data),
            ChecksumType::Crc32 => {
                let mut hasher = crc32fast::Hasher::new_with_initial(checksum);
                hasher.update(data);
                hasher.finalize()
            }
        }
    }
}

impl TryFrom<u8> for ChecksumType {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(ChecksumType::None),
            1 => Ok(ChecksumType::Crc32c),
            2 => Ok(ChecksumType::Crc32),
            _ => Err(Error::Other(format!("unknown checksum type {value}"))),
        }
    }
}

pub const BIT_DELETE: u8 = 1;
pub const BIT_HAS_OLD_VERSION: u8 = 2;
pub const BIT_BLOB_REF: u8 = 4;

pub fn is_deleted(meta: u8) -> bool {
    meta & BIT_DELETE > 0
}

pub fn is_blob_ref(meta: u8) -> bool {
    meta & BIT_BLOB_REF > 0
}

pub fn is_old_version(meta: u8) -> bool {
    meta & BIT_HAS_OLD_VERSION > 0
}

/// [ meta: u8, user_meta_len: u8]
pub const VALUE_VERSION_OFF: usize = 2;

// Size in bytes of the version field.
pub const VALUE_VERSION_LEN: usize = std::mem::size_of::<u64>();

pub struct Version(pub u64);

impl Version {
    pub fn serialize(buf: &mut [u8], version: u64) -> usize {
        LittleEndian::write_u64(buf, version);
        size_of::<u64>()
    }

    pub fn deserialize(buf: &[u8]) -> u64 {
        LittleEndian::read_u64(buf)
    }
}

unsafe impl Send for Value {}

// Value is a short life struct used to pass value across iterators.
// It is valid until iterator call next or next_version.
// As long as the value is never escaped, there will be no dangling pointer.
//
// The Value format is as follows:
// | meta   | user_meta_len | version |      user_meta      |     value       |
// | 1 byte |    1 byte     | 8 bytes | user_meta_len bytes | value_len bytes |
#[derive(Debug, Copy, Clone)]
pub struct Value {
    /// Points to start of user_meta at offset VALUE_VERSION_OFF +
    /// serialized(version).
    ptr: *const u8,
    /// Bit flags representing the state of the value.
    ///
    /// Each bit in the `meta` field indicates a specific property:
    /// - Bit 1 (BIT_DELETE): Value has been marked for deletion.
    /// - Bit 2 (BIT_HAS_OLD_VERSION): Value has an old version available.
    /// - Bit 3 (BIT_BLOB_REF): Value is a reference to a blob.
    pub meta: u8,
    /// User defined opaque meta data,
    user_meta_len: u8,
    /// Length of the **value** part (does not include user_meta)
    len: u32,
    /// The row version
    pub version: u64,

    /// Optional value backing when value bytes are not contiguous with
    /// `user_meta`.
    ///
    /// For an unresolved BlobRef this points to its serialized bytes. It may
    /// also point to an ordinary value reconstructed in a decoder-owned
    /// buffer; `meta` remains the only source of truth for BlobRef semantics.
    separated_value_ptr: *const u8,
}

impl Value {
    pub(crate) fn new() -> Self {
        Self {
            ptr: ptr::null(),
            meta: Default::default(),
            user_meta_len: Default::default(),
            len: Default::default(),
            version: Default::default(),
            separated_value_ptr: ptr::null(),
        }
    }

    #[cfg(test)]
    pub fn new_with_version(data: &[u8], version: u64) -> Self {
        let len = data.len() as u32;
        let ptr = data.as_ptr();

        Value {
            ptr,
            meta: 0,
            user_meta_len: 0,
            len,
            version,
            separated_value_ptr: ptr::null(),
        }
    }

    fn encode_preamble(buf: &mut [u8], meta: u8, version: u64, user_meta: &[u8]) -> usize {
        buf[0] = meta;
        buf[1] = user_meta.len() as u8;
        let mut offset = VALUE_VERSION_OFF;
        offset += Version::serialize(&mut buf[offset..], version);
        if !user_meta.is_empty() {
            buf[offset..offset + user_meta.len()].copy_from_slice(user_meta);
        }
        offset + user_meta.len()
    }

    /// Resizes `dst` for one canonical encoded value, writes its preamble, and
    /// returns the payload region for the caller to fill.
    pub(super) fn prepare_encoded_value<'a>(
        dst: &'a mut Vec<u8>,
        meta: u8,
        version: u64,
        user_meta: &[u8],
        value_len: usize,
    ) -> &'a mut [u8] {
        assert!(user_meta.len() <= u8::MAX as usize);
        assert!(value_len <= u32::MAX as usize);
        let encoded_len = VALUE_VERSION_OFF
            .checked_add(VALUE_VERSION_LEN)
            .and_then(|len| len.checked_add(user_meta.len()))
            .and_then(|len| len.checked_add(value_len))
            .expect("encoded Value length must fit usize");
        dst.resize(encoded_len, 0);
        let value_offset = Self::encode_preamble(dst, meta, version, user_meta);
        &mut dst[value_offset..]
    }

    pub fn encode_buf(meta: u8, user_meta: &[u8], version: u64, val: &[u8]) -> Vec<u8> {
        assert!(!is_blob_ref(meta));
        let mut buf = vec![0; VALUE_VERSION_OFF + VALUE_VERSION_LEN + user_meta.len() + val.len()];
        let offset = Self::encode_preamble(&mut buf, meta, version, user_meta);
        let buf_slice = buf.as_mut_slice();
        buf_slice[offset..offset + val.len()].copy_from_slice(val);
        buf
    }

    /// Encode the contents in buf.
    pub(crate) fn encode(&self, buf: &mut [u8]) {
        let offset = Self::encode_preamble(buf, self.meta, self.version, self.user_meta());
        if self.is_value_empty() {
            return;
        }
        debug_assert!(!self.ptr.is_null(),);
        // SAFETY: len > 0 and ptr is non-null; destination buffer is sized by caller.
        unsafe {
            let value_ptr = if self.separated_value_ptr.is_null() {
                self.ptr.add(self.user_meta_len())
            } else {
                self.separated_value_ptr
            };
            ptr::copy(value_ptr, buf[offset..].as_mut_ptr(), self.value_len());
        }
    }

    pub fn encode_with_blob_ref(&self, buf: &mut [u8], blob_ref: BlobRef) {
        assert!(self.is_blob_ref());
        let offset = Self::encode_preamble(buf, self.meta, self.version, self.user_meta());
        blob_ref.serialize(&mut buf[offset..offset + size_of::<BlobRef>()]);
    }

    pub fn decode(buf: &[u8]) -> Self {
        let meta = buf[0];
        let user_meta_len = buf[1];
        let mut offset = VALUE_VERSION_OFF;
        let version = Version::deserialize(&buf[offset..]);
        offset += VALUE_VERSION_LEN;
        Self {
            ptr: buf[offset..].as_ptr(),
            meta,
            user_meta_len,
            len: (buf.len() - offset - user_meta_len as usize) as u32,
            version,
            separated_value_ptr: ptr::null(),
        }
    }

    pub(crate) fn decode_with_separate_value(preamble: &[u8], value: &[u8]) -> Self {
        let mut decoded = Self::decode(preamble);
        decoded.len = value.len() as u32;
        decoded.separated_value_ptr = value.as_ptr();
        decoded
    }

    pub(crate) fn new_with_meta_version(
        meta: u8,
        version: u64,
        user_meta_len: u8,
        buf: &[u8],
    ) -> Self {
        assert!(buf.len() >= user_meta_len as usize);
        Self {
            ptr: buf.as_ptr(),
            meta,
            user_meta_len,
            len: buf.len() as u32 - user_meta_len as u32,
            version,
            separated_value_ptr: ptr::null(),
        }
    }

    /// Creates a value whose user metadata and value bytes live in separate
    /// backing slices. This is used by block decoders that keep the two
    /// regions in independent arenas.
    pub(super) fn new_with_separate_value(
        meta: u8,
        version: u64,
        user_meta: &[u8],
        value: &[u8],
    ) -> Self {
        assert!(user_meta.len() <= u8::MAX as usize);
        assert!(value.len() <= u32::MAX as usize);
        let user_meta_len = user_meta.len() as u8;
        let value_len = value.len() as u32;
        Self {
            ptr: user_meta.as_ptr(),
            meta,
            user_meta_len,
            len: value_len,
            version,
            separated_value_ptr: if value.is_empty() {
                ptr::null()
            } else {
                value.as_ptr()
            },
        }
    }

    pub(crate) fn new_tombstone(version: u64) -> Self {
        static EMPTY_BUF: &[u8] = &[];
        Self {
            ptr: EMPTY_BUF.as_ptr(),
            meta: BIT_DELETE,
            user_meta_len: 0,
            len: 0,
            version,
            separated_value_ptr: ptr::null(),
        }
    }

    #[inline(always)]
    pub fn set_blob_ref(&mut self) {
        assert!(!self.is_blob_ref());
        self.meta |= BIT_BLOB_REF;
    }

    #[inline(always)]
    pub(crate) fn is_empty(&self) -> bool {
        self.meta == 0 && self.ptr.is_null()
    }

    #[inline(always)]
    pub(crate) fn is_valid(&self) -> bool {
        !self.is_empty()
    }

    #[inline(always)]
    pub fn is_deleted(&self) -> bool {
        is_deleted(self.meta)
    }

    #[inline(always)]
    pub(crate) fn is_blob_ref(&self) -> bool {
        is_blob_ref(self.meta)
    }

    #[inline(always)]
    pub fn value_len(&self) -> usize {
        self.len as usize
    }

    #[inline(always)]
    pub fn user_meta_len(&self) -> usize {
        self.user_meta_len as usize
    }

    #[inline(always)]
    pub fn user_meta(&self) -> &[u8] {
        // We check with user_meta_len() instead of is_value_empty(), because there are
        // cases (e.g., pessimistic lock kvs) where user_meta is non-empty
        // but value itself is empty.
        if self.user_meta_len() == 0 {
            return &[];
        }
        // From https://doc.rust-lang.org/std/slice/fn.from_raw_parts.html, it is an undefined
        // behavior that the first parameter of slice::from_raw_parts is a null ptr, we
        // use a debug_assert! to make this case testable. Without it, the code might
        // passes the test because undefine behavior deos not always causing an
        // error.
        debug_assert!(!self.ptr.is_null());
        // SAFETY: len > 0 and ptr is non-null and points to user_meta start.
        unsafe { slice::from_raw_parts::<u8>(self.ptr, self.user_meta_len()) }
    }

    #[inline(always)]
    pub fn is_value_empty(&self) -> bool {
        self.value_len() == 0
    }

    #[inline(always)]
    pub fn get_value(&self) -> &[u8] {
        if self.is_value_empty() {
            return &[];
        }
        unsafe {
            if self.separated_value_ptr.is_null() {
                slice::from_raw_parts::<u8>(self.ptr.add(self.user_meta_len()), self.value_len())
            } else {
                slice::from_raw_parts::<u8>(self.separated_value_ptr, self.value_len())
            }
        }
    }

    #[inline(always)]
    fn encoded_size_of_preamble(&self) -> usize {
        VALUE_VERSION_OFF + size_of::<u64>() + self.user_meta_len()
    }

    #[inline(always)]
    pub fn encoded_size(&self) -> usize {
        self.encoded_size_of_preamble() + self.value_len()
    }

    #[inline(always)]
    pub fn encoded_size_with_blob_ref(&self) -> usize {
        self.encoded_size_of_preamble() + size_of::<BlobRef>()
    }

    pub fn get_blob_ref(&self) -> BlobRef {
        assert!(self.is_blob_ref());
        BlobRef::deserialize(self.get_value())
    }

    #[inline(always)]
    pub fn get_version(buf: &[u8]) -> u64 {
        Version::deserialize(buf)
    }

    pub fn fill_in_blob(&mut self, blob: &[u8]) {
        assert!(self.is_blob_ref());
        self.separated_value_ptr = blob.as_ptr();
        self.len = blob.len() as u32;
        self.meta &= !BIT_BLOB_REF;
    }
}

pub struct EmptyIterator;

impl Iterator for EmptyIterator {
    fn next(&mut self) {}

    fn next_version(&mut self) -> bool {
        false
    }

    fn rewind(&mut self) {}

    fn seek(&mut self, _: InnerKey<'_>) {}

    fn key(&self) -> InnerKey<'_> {
        InnerKey { key: &[] }
    }

    fn value(&self) -> Value {
        Value::new()
    }

    fn valid(&self) -> bool {
        false
    }
}

#[derive(Debug, Error, Clone)]
pub enum Error {
    #[error("Key not found")]
    NotFound,
    #[error("Invalid checksum {0}")]
    InvalidChecksum(String),
    #[error("Invalid filename")]
    InvalidFileName,
    #[error("Invalid file size")]
    InvalidFileSize,
    #[error("Invalid magic number")]
    InvalidMagicNumber,
    #[error("IO error: {0}")]
    Io(String),
    #[error("EOF")]
    Eof,
    #[error("Schema out of date: {0}")]
    SchemaOutOfDate(SchemaOutOfDateInfo),
    #[error("Need encryption key for txn chunk {chunk_id}, encryption version {encryption_ver}")]
    NeedEncryptionKey { chunk_id: u64, encryption_ver: u32 },
    #[error("Encryption key unavailable: {0}")]
    EncryptionKeyUnavailable(String),
    #[error("memory limit exceeded for {0} bytes")]
    MemoryLimitExceeded(u64),
    #[error("IA manager error: {0}")]
    IaMgr(String),
    #[error("compaction input streaming error: {0}")]
    CompactionStreaming(String),
    #[error("Deadline is exceeded: {0}")]
    DeadlineExceeded(String),
    #[error("Corrupted meta pack: {0}")]
    CorruptedMetaPack(String),
    #[error("out of order, previous: {:?}, current: {:?}", .0, .1)]
    OutOfOrder(Vec<u8>, Vec<u8>),
    #[error("old-version block too large: predicted {size} bytes exceeds limit {limit} bytes")]
    OldVersionBlockTooLarge { size: usize, limit: usize },
    #[error("current-version block too large: predicted {size} bytes exceeds limit {limit} bytes")]
    CurrentVersionBlockTooLarge { size: usize, limit: usize },
    #[error("lz4 compress bound failed for input {input_size} bytes")]
    Lz4CompressBoundFailed { input_size: usize },
    #[error("lz4 compression failed for input {input_size} bytes")]
    Lz4CompressionFailed { input_size: usize },
    #[error("zstd compress bound failed for input {input_size} bytes: {reason}")]
    ZstdCompressBoundFailed { input_size: usize, reason: String },
    #[error("zstd compression failed for input {input_size} bytes: {reason}")]
    ZstdCompressionFailed { input_size: usize, reason: String },
    #[error("{0}")]
    Other(String),
}

impl From<dfs::Error> for Error {
    #[inline]
    fn from(e: dfs::Error) -> Error {
        Error::Io(e.to_string())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for Error {
    fn from(e: Box<dyn std::error::Error + Send + Sync>) -> Error {
        Error::Other(e.to_string())
    }
}

pub type Result<T> = result::Result<T, Error>;

/// Simple rewrite of golang sort.Search
/// Return i, f(x) == false when x in [0, i), f(x) == true when x in [i, n)
pub fn search<F>(n: usize, mut f: F) -> usize
where
    F: FnMut(usize) -> bool,
{
    let mut i = 0;
    let mut j = n;
    while i < j {
        let h = (i + j) / 2;
        if !f(h) {
            i = h + 1;
        } else {
            j = h;
        }
    }
    i
}

/// Simple rewrite of golang sort.Search
/// Return i, f(x) == false when x in [0, i), f(x) == true when x in [i, n)
pub fn try_search<E>(
    n: usize,
    f: impl Fn(usize) -> std::result::Result<bool, E>,
) -> std::result::Result<usize, E> {
    let mut i = 0;
    let mut j = n;
    while i < j {
        let h = (i + j) / 2;
        if !f(h)? {
            i = h + 1;
        } else {
            j = h;
        }
    }
    Ok(i)
}

pub(crate) fn parse_prop_data(mut prop_data: &[u8]) -> (&[u8], &[u8], &[u8]) {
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

#[derive(Clone, Copy, Default, Debug)]
pub struct LocalAddr {
    pub start: usize,
    pub end: usize,
}

impl LocalAddr {
    pub fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }

    pub fn get(self, buf: &[u8]) -> &[u8] {
        &buf[self.start..self.end]
    }

    pub fn len(self) -> usize {
        self.end - self.start
    }

    pub fn is_empty(self) -> bool {
        self.len() == 0
    }
}

pub fn new_merge_iterator<'a>(
    mut iters: Vec<Box<dyn Iterator + 'a>>,
    reverse: bool,
) -> Box<dyn Iterator + 'a> {
    match iters.len() {
        0 => Box::new(EmptyIterator {}),
        1 => iters.pop().unwrap(),
        2 => {
            let second_iter: Box<dyn Iterator + 'a> = iters.pop().unwrap();
            let first_iter: Box<dyn Iterator + 'a> = iters.pop().unwrap();
            let first: Box<super::MergeIteratorChild<'a>> =
                Box::new(super::MergeIteratorChild::new(first_iter));
            let second = Box::new(super::MergeIteratorChild::new(second_iter));
            let merge_iter = super::MergeIterator::new(first, second, reverse);
            Box::new(merge_iter)
        }
        _ => {
            let mid = iters.len() / 2;
            let mut second = vec![];
            for _ in 0..mid {
                second.push(iters.pop().unwrap())
            }
            second.reverse();
            let first_it = new_merge_iterator(iters, reverse);
            let second_it = new_merge_iterator(second, reverse);
            new_merge_iterator(vec![first_it, second_it], reverse)
        }
    }
}

#[cfg(test)]
pub async fn new_merge_iterator_async<'a>(
    iters: Vec<Box<dyn Iterator + 'a>>,
    reverse: bool,
) -> Box<dyn Iterator + 'a> {
    use crate::table::AsyncMergeIterator;
    Box::new(AsyncMergeIterator::new(iters, reverse, false))
}

/// Used with caution. The `end_key` must be the EXCLUSIVE end key of a range.
fn is_keyspace_end_key(end_key: &[u8]) -> bool {
    end_key.len() == KEYSPACE_PREFIX_LEN && ApiV2::is_txn_key(end_key)
}

#[derive(Clone, Copy, PartialOrd, PartialEq, Ord, Eq, Hash, Default)]
pub struct InnerKey<'a> {
    key: &'a [u8],
}

impl Debug for InnerKey<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", &LogValue::key(self.key))
    }
}

impl<'a> InnerKey<'a> {
    /// Borrows bytes whose keyspace prefix has already been removed.
    /// The inner key itself may start with a valid API V2 prefix.
    pub(crate) fn from_normalized(key: &'a [u8]) -> Self {
        Self { key }
    }

    pub fn from_inner_buf(key: &'a [u8]) -> Self {
        Self { key }.trim_keyspace()
    }

    pub fn from_outer_key<'b: 'a>(outer_key: &'b [u8]) -> Self {
        Self { key: outer_key }.trim_keyspace()
    }

    /// NOTE: The `outer_end_key` must be the EXCLUSIVE end key of a range.
    pub fn from_outer_end_key<'b: 'a>(outer_end_key: &'b [u8]) -> Self {
        if outer_end_key.is_empty() || is_keyspace_end_key(outer_end_key) {
            Self {
                key: GLOBAL_SHARD_END_KEY,
            }
        } else {
            Self::from_outer_key(outer_end_key)
        }
    }

    fn trim_keyspace(&self) -> Self {
        if ApiV2::is_txn_key(self.key) {
            Self {
                key: &self.key[KEYSPACE_PREFIX_LEN..],
            }
        } else {
            *self
        }
    }

    pub fn slice(&self, start: usize, end: usize) -> Self {
        Self {
            key: &self.key[start..end],
        }
    }
}

impl Deref for InnerKey<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.key
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OwnedInnerKey {
    inner: bytes::Bytes,
}

impl Debug for OwnedInnerKey {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", &LogValue::key(&self.inner))
    }
}

impl OwnedInnerKey {
    /// Takes ownership of normalized inner bytes without stripping a second
    /// keyspace prefix.
    pub(crate) fn from_normalized(inner: bytes::Bytes) -> Self {
        Self { inner }
    }

    pub fn new(mut inner: bytes::Bytes) -> Self {
        if ApiV2::is_txn_key(inner.chunk()) {
            inner = inner.slice(KEYSPACE_PREFIX_LEN..);
        }
        Self { inner }
    }

    /// NOTE: The `inner_end_key` must be the EXCLUSIVE end key of a range.
    pub fn new_end_key(inner_end_key: bytes::Bytes) -> Self {
        if inner_end_key.is_empty() || is_keyspace_end_key(&inner_end_key) {
            Self {
                inner: bytes::Bytes::copy_from_slice(GLOBAL_SHARD_END_KEY),
            }
        } else {
            Self::new(inner_end_key)
        }
    }

    /// Borrows the normalized inner key without stripping another keyspace
    /// prefix.
    pub fn as_ref(&self) -> InnerKey<'_> {
        InnerKey::from_normalized(&self.inner)
    }

    pub fn into_inner(self) -> bytes::Bytes {
        self.inner
    }

    pub fn to_vec(&self) -> Vec<u8> {
        self.inner.to_vec()
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl From<InnerKey<'_>> for OwnedInnerKey {
    fn from(key: InnerKey<'_>) -> Self {
        OwnedInnerKey {
            inner: bytes::Bytes::copy_from_slice(key.deref()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DataBound<'a> {
    pub lower_bound: InnerKey<'a>,
    pub upper_bound: InnerKey<'a>,
    pub upper_inclusive: bool,
}

impl<'a> DataBound<'a> {
    pub fn new(
        lower_bound: InnerKey<'a>,
        upper_bound: InnerKey<'a>,
        upper_inclusive: bool,
    ) -> Self {
        Self {
            lower_bound,
            upper_bound,
            upper_inclusive,
        }
    }

    /// Whether the key overlaps the range of data bound.
    ///
    /// ```rust
    /// use kvengine::table::{DataBound, InnerKey};
    /// let k00 = b"k00";
    /// let k10 = b"k10";
    /// let k15 = b"k15";
    /// let k20 = b"k20";
    /// let k30 = b"k30";
    /// let data_bound = DataBound::new(
    ///     InnerKey::from_inner_buf(k10.as_slice()),
    ///     InnerKey::from_inner_buf(k20.as_slice()),
    ///     false,
    /// );
    /// for k in &[k10, k15] {
    ///     assert!(data_bound.overlap_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    /// for k in &[k00, k20, k30] {
    ///     assert!(!data_bound.overlap_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    /// ```
    pub fn overlap_key(&self, key: InnerKey<'_>) -> bool {
        self.lower_bound <= key && !self.less_than_key(key)
    }

    /// Whether the key overlaps, but not equal to the lower and upper bound.
    ///
    /// ```rust
    /// use kvengine::table::{DataBound, InnerKey};
    /// let k00 = b"k00";
    /// let k10 = b"k10";
    /// let k15 = b"k15";
    /// let k20 = b"k20";
    /// let k30 = b"k30";
    /// let data_bound = DataBound::new(
    ///     InnerKey::from_inner_buf(k10.as_slice()),
    ///     InnerKey::from_inner_buf(k20.as_slice()),
    ///     false,
    /// );
    /// assert!(data_bound.exclusive_overlap_key(InnerKey::from_inner_buf(k15.as_slice())));
    /// for k in &[k00, k10, k20, k30] {
    ///     assert!(!data_bound.exclusive_overlap_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    /// ```
    pub fn exclusive_overlap_key(&self, key: InnerKey<'_>) -> bool {
        self.lower_bound < key && !self.less_or_equal_key(key)
    }

    pub fn overlap_bound(&self, bound: DataBound<'_>) -> bool {
        !self.less_than_key(bound.lower_bound) && !bound.less_than_key(self.lower_bound)
    }

    pub fn contains_bound(&self, other: DataBound<'_>) -> bool {
        self.lower_bound <= other.lower_bound
            && match other.upper_bound.cmp(&self.upper_bound) {
                Ordering::Less => true,
                Ordering::Equal => !other.upper_inclusive || self.upper_inclusive,
                Ordering::Greater => false,
            }
    }

    /// Whether the range is less than the key.
    ///
    /// ```rust
    /// use kvengine::table::{DataBound, InnerKey};
    /// let k00 = b"k00";
    /// let k10 = b"k10";
    /// let k15 = b"k15";
    /// let k20 = b"k20";
    /// let k30 = b"k30";
    /// let data_bound = DataBound::new(
    ///     InnerKey::from_inner_buf(k10.as_slice()),
    ///     InnerKey::from_inner_buf(k20.as_slice()),
    ///     false,
    /// );
    /// for k in &[k20, k30] {
    ///     assert!(data_bound.less_than_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    /// for k in &[k00, k10, k15] {
    ///     assert!(!data_bound.less_than_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    ///
    /// let data_bound = DataBound::new(
    ///     InnerKey::from_inner_buf(k10.as_slice()),
    ///     InnerKey::from_inner_buf(k20.as_slice()),
    ///     true,
    /// );
    /// assert!(!data_bound.less_than_key(InnerKey::from_inner_buf(k20.as_slice())));
    /// ```
    pub fn less_than_key(&self, key: InnerKey<'_>) -> bool {
        match self.upper_bound.cmp(&key) {
            Ordering::Less => true,
            Ordering::Equal => !self.upper_inclusive,
            Ordering::Greater => false,
        }
    }

    /// Whether the range is less than the key, or (upper bound) equal to the
    /// key.
    ///
    /// ```rust
    /// use kvengine::table::{DataBound, InnerKey};
    /// let k00 = b"k00";
    /// let k10 = b"k10";
    /// let k15 = b"k15";
    /// let k20 = b"k20";
    /// let k30 = b"k30";
    /// let data_bound = DataBound::new(
    ///     InnerKey::from_inner_buf(k10.as_slice()),
    ///     InnerKey::from_inner_buf(k20.as_slice()),
    ///     true,
    /// );
    /// for k in &[k20, k30] {
    ///     assert!(data_bound.less_or_equal_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    /// for k in &[k00, k10, k15] {
    ///     assert!(!data_bound.less_or_equal_key(InnerKey::from_inner_buf(k.as_slice())));
    /// }
    /// ```
    pub fn less_or_equal_key(&self, key: InnerKey<'_>) -> bool {
        match self.upper_bound.cmp(&key) {
            Ordering::Less | Ordering::Equal => true,
            Ordering::Greater => false,
        }
    }

    /// Find for the first one of `data_sets` that overlaps with self.
    ///
    /// Pass `is_sorted` to `None` if it's not sure whether `tables` is sorted
    /// or not.
    ///
    /// Caller should ensure that `data_sets` should have no overlapped bounds.
    pub fn find_overlap<T: BoundedDataSet>(
        &self,
        data_sets: &[T],
        is_sorted: bool,
    ) -> Option<usize> {
        if is_sorted {
            let (left, right) = self.get_overlap_data_sets(data_sets);
            (left < right).then_some(left)
        } else {
            for (i, table) in data_sets.iter().enumerate() {
                if self.overlap_bound(table.data_bound()) {
                    return Some(i);
                }
            }
            None
        }
    }

    pub fn get_overlap_data_sets<T: BoundedDataSet>(&self, data_sets: &[T]) -> (usize, usize) {
        let left = search(data_sets.len(), |i| {
            !data_sets[i].data_bound().less_than_key(self.lower_bound)
        });
        let right = search(data_sets.len(), |i| {
            self.less_than_key(data_sets[i].lower_bound())
        });
        (left, right)
    }
}

/// `RangedDataSet` is used to get the bound of the data set.
pub trait BoundedDataSet: Sized {
    fn data_bound(&self) -> DataBound<'_>;

    fn lower_bound(&self) -> InnerKey<'_> {
        self.data_bound().lower_bound
    }

    fn overlap_bound(&self, bound: DataBound<'_>) -> bool {
        self.data_bound().overlap_bound(bound)
    }

    fn contains_bound(&self, bound: DataBound<'_>) -> bool {
        self.data_bound().contains_bound(bound)
    }
}

impl BoundedDataSet for kvenginepb::TableCreate {
    fn data_bound(&self) -> DataBound<'_> {
        DataBound::new(
            InnerKey::from_inner_buf(self.get_smallest()),
            InnerKey::from_inner_buf(self.get_biggest()),
            true,
        )
    }
}

impl BoundedDataSet for kvenginepb::BlobCreate {
    fn data_bound(&self) -> DataBound<'_> {
        DataBound::new(
            InnerKey::from_inner_buf(self.get_smallest()),
            InnerKey::from_inner_buf(self.get_biggest()),
            true,
        )
    }
}

impl BoundedDataSet for kvenginepb::VectorIndexFile {
    fn data_bound(&self) -> DataBound<'_> {
        DataBound::new(
            InnerKey::from_inner_buf(self.get_smallest()),
            InnerKey::from_inner_buf(self.get_biggest()),
            true,
        )
    }
}

pub fn encode_val_to_outer_val_owner(v: Value, outer_val_owner: &mut Vec<u8>) -> Value {
    outer_val_owner.resize(v.encoded_size(), 0);
    v.encode(outer_val_owner.as_mut_slice());
    Value::decode(outer_val_owner)
}

pub fn add_property(buf: &mut Vec<u8>, key: &[u8], val: &[u8]) {
    buf.put_u16_le(key.len() as u16);
    buf.extend_from_slice(key);
    buf.put_u32_le(val.len() as u32);
    buf.extend_from_slice(val);
}

#[cfg(debug_assertions)]
pub struct DumpKv {
    pub key: OwnedInnerKey,
    pub ver: u64,
    pub value: Option<bytes::Bytes>,
}

#[cfg(debug_assertions)]
impl std::fmt::Debug for DumpKv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}:{}:{:?}", self.key, self.ver, self.value)
    }
}

/// SnapVersion is calculated from (base_version + write_sequence), it is used
/// as the version of L0 table, columnar table and vector index file.
#[derive(
    Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash,
)]
#[repr(transparent)]
pub struct SnapVersion(u64);

impl From<u64> for SnapVersion {
    fn from(v: u64) -> Self {
        SnapVersion(v)
    }
}

impl SnapVersion {
    pub const fn zero() -> SnapVersion {
        SnapVersion(0)
    }

    pub const fn new(base_version: u64, data_sequence: u64) -> SnapVersion {
        SnapVersion(base_version + data_sequence)
    }

    pub fn into_inner(self) -> u64 {
        self.0
    }

    pub fn is_zero(self) -> bool {
        self.0 == 0
    }

    pub fn is_not_zero(self) -> bool {
        self.0 != 0
    }
}

impl Add<u64> for SnapVersion {
    type Output = SnapVersion;

    fn add(self, rhs: u64) -> Self::Output {
        SnapVersion(self.0 + rhs)
    }
}

impl Add<SnapVersion> for SnapVersion {
    type Output = SnapVersion;

    fn add(self, rhs: SnapVersion) -> Self::Output {
        SnapVersion(self.0 + rhs.0)
    }
}

impl Display for SnapVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl slog::Value for SnapVersion {
    fn serialize(
        &self,
        record: &slog::Record<'_>,
        key: slog::Key,
        serializer: &mut dyn slog::Serializer,
    ) -> slog::Result {
        slog::Value::serialize(&self.0, record, key, serializer)
    }
}

#[derive(Default)]
pub(crate) struct AtomicSnapVersion(AtomicU64);

impl AtomicSnapVersion {
    pub fn new(v: SnapVersion) -> Self {
        Self(AtomicU64::new(v.0))
    }

    pub fn load(&self) -> SnapVersion {
        self.0.load(atomic::Ordering::Acquire).into()
    }

    pub fn store(&self, v: SnapVersion) {
        self.0.store(v.into_inner(), atomic::Ordering::Release);
    }

    pub fn compare_exchange(&self, current: SnapVersion, new: SnapVersion) -> bool {
        self.0
            .compare_exchange(
                current.into_inner(),
                new.into_inner(),
                atomic::Ordering::SeqCst,
                atomic::Ordering::SeqCst,
            )
            .is_ok()
    }
}

/// get_local_dir returns the local dir for the given file id.
pub fn get_local_dir(dirs: &[PathBuf], file_id: u64) -> &PathBuf {
    let idx = farmhash::fingerprint64(&file_id.to_le_bytes()) as usize;
    &dirs[idx % dirs.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_next_version_with_stats_records_only_on_advance() {
        struct DummyIter {
            key: Vec<u8>,
            versions: Vec<u64>,
            idx: usize,
        }

        impl Iterator for DummyIter {
            fn next(&mut self) {}

            fn next_version(&mut self) -> bool {
                if self.idx + 1 < self.versions.len() {
                    self.idx += 1;
                    true
                } else {
                    false
                }
            }

            fn rewind(&mut self) {}

            fn seek(&mut self, _: InnerKey<'_>) {}

            fn key(&self) -> InnerKey<'_> {
                InnerKey::from_inner_buf(&self.key)
            }

            fn value(&self) -> Value {
                Value::new_with_version(b"v", self.versions[self.idx])
            }

            fn valid(&self) -> bool {
                true
            }
        }

        let mut iter = DummyIter {
            key: b"k".to_vec(),
            versions: vec![10, 5],
            idx: 0,
        };
        let mut stats = IterStats::default();

        assert!(iter.next_version_with_stats(&mut stats));
        let stats_after_advance = stats;

        assert!(!iter.next_version_with_stats(&mut stats));
        assert_eq!(stats, stats_after_advance);
    }

    #[test]
    fn test_value_encode_after_fill_in_blob() {
        let version = 42;
        let user_meta = b"user_meta";
        let meta = BIT_BLOB_REF;

        let dummy_blob_ref = [0xABu8; size_of::<BlobRef>()];
        let mut buf =
            vec![0; VALUE_VERSION_OFF + VALUE_VERSION_LEN + user_meta.len() + dummy_blob_ref.len()];
        let offset = Value::encode_preamble(&mut buf, meta, version, user_meta);
        buf[offset..offset + dummy_blob_ref.len()].copy_from_slice(&dummy_blob_ref);

        let mut val = Value::decode(&buf);
        assert!(val.is_blob_ref());

        let blob = b"this_is_a_blob_value_longer_than_blob_ref";
        val.fill_in_blob(blob);

        let mut encoded = vec![0; val.encoded_size()];
        val.encode(&mut encoded);

        let decoded = Value::decode(&encoded);
        assert_eq!(decoded.version, version);
        assert_eq!(decoded.user_meta(), user_meta);
        assert!(!decoded.is_blob_ref());
        assert_eq!(decoded.get_value(), blob);
    }

    #[test]
    fn test_value_new() {
        let value = Value::new(); // Create a new Value instance

        // Assert the fields
        assert_eq!(value.meta, 0); // Meta should be default (0)
        assert_eq!(value.user_meta_len, 0); // User metadata length should be 0
        assert_eq!(value.len, 0); // Length should be 0
        assert_eq!(value.version, 0); // Version should be default (0)
        assert!(value.ptr.is_null()); // Pointer should be null
        assert!(value.separated_value_ptr.is_null());
        assert!(value.is_empty()); // Value should be empty
    }

    #[test]
    fn test_value_new_with_version() {
        let value = Value::new_with_version(b"test_value", 100);
        assert_eq!(value.version, 100);
        assert_eq!(value.value_len(), 10); // Length of "test_value"
        assert!(!value.is_empty());
    }

    #[test]
    fn test_value_new_with_meta_and_version() {
        let user_meta = b"meta_data";
        let meta = BIT_DELETE; // Example meta flag
        let value = Value::new_with_meta_version(meta, 100, user_meta.len() as u8, user_meta);

        // Assert the fields
        assert_eq!(value.version, 100);
        assert_eq!(value.user_meta_len, user_meta.len() as u8); // Length of user_meta
        assert_eq!(value.meta, meta); // Check the meta field
        assert_eq!(value.value_len(), 0); // Length of value should be 0 since we didn't set it
        assert!(!value.is_empty());
    }

    #[test]
    fn test_value_new_tombstone() {
        let version = 100; // Example version
        let value = Value::new_tombstone(version); // Create a new tombstone Value instance

        // Assert the fields
        assert_eq!(value.meta, BIT_DELETE); // Meta should indicate deletion
        assert_eq!(value.user_meta_len, 0); // User metadata length should be 0
        assert_eq!(value.len, 0); // Length should be 0
        assert_eq!(value.version, version); // Version should be the one provided
        assert!(value.separated_value_ptr.is_null());
    }

    #[test]
    fn test_value_is_deleted() {
        let mut value = Value::new_with_version(b"", 100);
        value.meta |= BIT_DELETE; // Mark as deleted
        assert!(value.is_deleted());
    }

    #[test]
    fn test_value_is_blob_ref() {
        let mut value = Value::new_with_version(b"", 100);
        value.set_blob_ref(); // Set as blob reference
        assert!(value.is_blob_ref());
    }

    #[test]
    fn test_value_encoded_size() {
        let user_meta = b"user_meta"; // Example user metadata
        let data = b"test_value"; // Actual value

        // Create a combined data buffer that includes user_meta and data
        let combined_data = [&user_meta[..], &data[..]].concat();

        // Create a Value instance with user metadata
        let value = Value::new_with_meta_version(
            1,                        // Meta (set to 1 to indicate some state)
            100,                      // Version
            user_meta.len() as u8,    // Length of user metadata
            combined_data.as_slice(), // Combined data
        );

        // Calculate the expected encoded size
        let expected_size = 1 + 1 + VALUE_VERSION_LEN + user_meta.len() + data.len(); // Meta + user_meta_len + version + user_meta + value

        // Assert the encoded size
        assert_eq!(value.encoded_size(), expected_size); // Check the encoded size
    }

    #[test]
    fn test_encode_buf() {
        let meta: u8 = 1; // Example meta value
        let user_meta = b"user_meta"; // Example user metadata
        let version: u64 = 100; // Example version
        let value = b"test_value"; // Actual value

        // Call the encode_buf function
        let encoded = Value::encode_buf(meta, user_meta, version, value);

        // Calculate the expected size
        let expected_size = 1 + 1 + VALUE_VERSION_LEN + user_meta.len() + value.len(); // Meta + user_meta_len + version + user_meta + value

        // Assert the encoded size
        assert_eq!(encoded.len(), expected_size);

        // Verify the encoded data
        assert_eq!(encoded[0], meta); // Check meta
        assert_eq!(encoded[1], user_meta.len() as u8); // Check user metadata length

        let version_from_encoded = LittleEndian::read_u64(
            &encoded[VALUE_VERSION_OFF..VALUE_VERSION_OFF + VALUE_VERSION_LEN],
        );
        assert_eq!(version_from_encoded, version); // Check version

        // Check user metadata
        assert_eq!(
            &encoded[VALUE_VERSION_OFF + VALUE_VERSION_LEN
                ..VALUE_VERSION_OFF + VALUE_VERSION_LEN + user_meta.len()],
            user_meta
        );

        // Check value data
        assert_eq!(
            &encoded[VALUE_VERSION_OFF + VALUE_VERSION_LEN + user_meta.len()..],
            value
        );
    }

    #[test]
    fn test_value_encode() {
        let user_meta = b"user_meta"; // Example user metadata
        let data = b"test_value";
        let combined_data = [&user_meta[..], &data[..]].concat();
        let value = Value::new_with_meta_version(
            1,                     // Meta
            100,                   // Version
            user_meta.len() as u8, // Length of user metadata
            combined_data.as_slice(),
        );

        let mut buf = vec![0; value.encoded_size()];
        value.encode(&mut buf);

        // Verify the encoded data
        assert_eq!(buf[0], 1); // Meta
        assert_eq!(buf[1], user_meta.len() as u8); // User metadata length
        let version =
            LittleEndian::read_u64(&buf[VALUE_VERSION_OFF..VALUE_VERSION_OFF + VALUE_VERSION_LEN]);
        assert_eq!(version, 100); // Compare the extracted version with 100
        assert_eq!(
            &buf[VALUE_VERSION_OFF + VALUE_VERSION_LEN
                ..VALUE_VERSION_OFF + VALUE_VERSION_LEN + user_meta.len()],
            user_meta
        ); // User metadata
        assert_eq!(
            &buf[VALUE_VERSION_OFF + VALUE_VERSION_LEN + user_meta.len()..],
            b"test_value"
        ); // Value data
    }

    #[test]
    fn test_value_decode() {
        let user_meta = b"user_meta"; // Example user metadata
        let data = b"test_value"; // Actual value

        // Create a buffer with enough space for meta, user_meta_len, version, and value
        let mut buf = vec![0; 29];
        buf[0] = 1; // Meta
        buf[1] = user_meta.len() as u8; // User meta length
        LittleEndian::write_u64(&mut buf[VALUE_VERSION_OFF..], 100); // Version
        let user_meta_start = VALUE_VERSION_OFF + VALUE_VERSION_LEN;
        buf[user_meta_start..user_meta_start + user_meta.len()].copy_from_slice(user_meta); // User metadata
        let value_start = user_meta_start + user_meta.len();
        buf[value_start..value_start + data.len()].copy_from_slice(data); // Value data

        // Decode the value from the buffer
        let value = Value::decode(&buf);

        // Assert the fields
        assert_eq!(value.meta, 1); // Check the meta field
        assert_eq!(value.user_meta_len, user_meta.len() as u8); // Length of user_meta
        assert_eq!(value.version, 100);
        assert_eq!(value.user_meta(), user_meta); // Check user metadata
        assert_eq!(value.get_value(), data); // Check the actual value
    }

    #[test]
    fn test_value_encode_with_blob_ref() {
        let mut value = Value::new_with_version(b"test_value", 100);
        value.set_blob_ref(); // Set as blob reference
        let mut buf = vec![0; value.encoded_size_with_blob_ref()];
        value.encode_with_blob_ref(
            &mut buf,
            BlobRef {
                fid: 42,
                offset: 100,
                len: 100,
                original_len: 100,
            },
        );

        // Verify the encoded data
        assert_eq!(buf[0], 4); // Meta with blob ref
        assert_eq!(buf[1], 0); // User meta length
        let version =
            LittleEndian::read_u64(&buf[VALUE_VERSION_OFF..VALUE_VERSION_OFF + VALUE_VERSION_LEN]);
        assert_eq!(version, 100); // Compare the extracted version with 100
        // Check blob reference data
        let blob_ref = BlobRef::deserialize(&buf[VALUE_VERSION_OFF + VALUE_VERSION_LEN..]);
        assert_eq!(blob_ref.fid, 42);
        assert_eq!(blob_ref.offset, 100);
        assert_eq!(blob_ref.len, 100);
        assert_eq!(blob_ref.original_len, 100);
    }

    #[test]
    fn test_value_get_blob_ref() {
        let mut value = Value::new_with_version(b"", 100);
        value.set_blob_ref(); // Set as blob reference
        let buf = vec![0; 100];
        value.fill_in_blob(&buf);
        assert!(!value.is_blob_ref());
    }

    #[test]
    fn test_get_version() {
        // Prepare a buffer with a known version
        let version_value: u64 = 12345;
        let mut buf = vec![0; VALUE_VERSION_LEN];
        LittleEndian::write_u64(&mut buf, version_value); // Write the version into the buffer

        // Call the get_version function
        let version = Value::get_version(&buf);

        // Assert that the retrieved version matches the expected value
        assert_eq!(version, version_value);
    }

    #[test]
    fn test_data_bound_overlap() {
        let cases = vec![
            (
                (1, 2), // t1,
                (3, 4), // t2
                false,  // expected is_overlapping
            ),
            ((0, 0), (0, 0), true),
            ((0, 0), (0, 5), true),
            ((0, 0), (5, 5), false),
            ((0, 10), (0, 0), true),
            ((0, 10), (0, 5), true),
            ((0, 10), (5, 5), true),
            ((0, 10), (5, 10), true),
            ((0, 10), (5, 20), true),
            ((0, 10), (10, 20), true),
            ((0, 10), (20, 20), false),
            ((10, 10), (20, 20), false),
        ];

        for (idx, (t1, t2, expected)) in cases.into_iter().enumerate() {
            let t1 = make_table(t1);
            let t2 = make_table(t2);
            assert_eq!(
                t1.data_bound().overlap_bound(t2.data_bound()),
                expected,
                "case {}",
                idx
            );
            assert_eq!(
                t2.data_bound().overlap_bound(t1.data_bound()),
                expected,
                "case {}",
                idx
            );
        }
    }

    #[test]
    fn test_data_bound_search_overlap() {
        let sorted_tables = vec![(1, 1), (2, 5), (10, 10), (20, 30)]
            .into_iter()
            .map(make_table)
            .collect::<Vec<_>>();
        let unsorted_tables = vec![(10, 10), (1, 1), (2, 5), (20, 30)]
            .into_iter()
            .map(make_table)
            .collect::<Vec<_>>();
        let cases = vec![
            (
                (0, 0), // t,
                None,   // expect_sorted
                None,   // expect_unsorted
            ),
            ((0, 1), Some(0), Some(1)),
            ((0, 10), Some(0), Some(0)),
            ((1, 1), Some(0), Some(1)),
            ((1, 2), Some(0), Some(1)),
            ((1, 10), Some(0), Some(0)),
            ((2, 2), Some(1), Some(2)),
            ((2, 5), Some(1), Some(2)),
            ((2, 10), Some(1), Some(0)),
            ((5, 5), Some(1), Some(2)),
            ((5, 6), Some(1), Some(2)), // overlap with previous one
            ((5, 10), Some(1), Some(0)),
            ((6, 6), None, None),
            ((6, 10), Some(2), Some(0)), // overlap with next one
            ((10, 10), Some(2), Some(0)),
            ((11, 11), None, None),
            ((11, 20), Some(3), Some(3)),
            ((20, 40), Some(3), Some(3)),
            ((40, 40), None, None),
        ];

        for (idx, (t, expect_sorted, expect_unsorted)) in cases.into_iter().enumerate() {
            let t = make_table(t);
            assert_eq!(
                t.data_bound().find_overlap(&sorted_tables, true),
                expect_sorted,
                "case {}",
                idx
            );
            assert_eq!(
                t.data_bound().find_overlap(&unsorted_tables, false),
                expect_unsorted,
                "case {}",
                idx
            );
        }
    }

    #[test]
    fn test_data_bound_exclusive_overlap_key() {
        let start = make_key(10);
        let end = make_key(20);
        let range_inc = DataBound::new(start.as_ref(), end.as_ref(), true);
        let range_exc = DataBound::new(start.as_ref(), end.as_ref(), false);

        let cases = vec![
            (0, false), // (key, expected)
            (10, false),
            (11, true),
            (19, true),
            (20, false),
            (21, false),
        ];

        for (idx, (key, expected)) in cases.into_iter().enumerate() {
            let key = make_key(key);
            for range in &[range_inc, range_exc] {
                assert_eq!(
                    range.exclusive_overlap_key(key.as_ref()),
                    expected,
                    "case {}",
                    idx
                );
            }
        }
    }

    fn make_table(t: (usize, usize)) -> kvenginepb::TableCreate {
        let mut table = kvenginepb::TableCreate::default();
        table.set_smallest(format!("{:04}", t.0).into_bytes());
        table.set_biggest(format!("{:04}", t.1).into_bytes());
        table
    }

    fn make_key(i: usize) -> OwnedInnerKey {
        OwnedInnerKey::new(format!("{:04}", i).into_bytes().into())
    }

    #[test]
    fn test_inner_key() {
        let buf = vec![128, 0, 255];
        let inner_key = InnerKey::from_inner_buf(&buf);
        assert_eq!(format!("{:?}", inner_key), "8000FF".to_string());

        let keyspace_end_key = vec![0x78, 0, 0, 2];
        let inner_key = InnerKey::from_outer_end_key(&keyspace_end_key);
        assert_eq!(GLOBAL_SHARD_END_KEY, inner_key.deref());

        let owned_inner_key = OwnedInnerKey::new_end_key(bytes::Bytes::from(keyspace_end_key));
        assert_eq!(GLOBAL_SHARD_END_KEY, owned_inner_key.as_ref().deref());
    }

    #[test]
    fn test_encode_ptr_cases() {
        // Case 1: ptr is tombstone case, value_len == 0
        let tombstone = Value::new_tombstone(123);
        assert_eq!(tombstone.value_len(), 0);
        let mut buf = vec![0; tombstone.encoded_size()];
        tombstone.encode(&mut buf);
        // Only preamble should be written: meta, user_meta_len=0, version
        assert_eq!(buf[0], BIT_DELETE);
        assert_eq!(buf[1], 0);
        let ver =
            LittleEndian::read_u64(&buf[VALUE_VERSION_OFF..VALUE_VERSION_OFF + VALUE_VERSION_LEN]);
        assert_eq!(ver, 123);

        // Case 2: ptr is non-null, value_len > 0 → encode copies value bytes
        let user_meta = b"m"; // 1 byte user meta
        let val = b"abc";
        let combined = [&user_meta[..], &val[..]].concat();
        let v = Value::new_with_meta_version(0, 7, user_meta.len() as u8, combined.as_slice());
        assert!(!v.ptr.is_null());
        assert_eq!(v.value_len(), val.len());
        let mut buf = vec![0; v.encoded_size()];
        v.encode(&mut buf);
        // Compare with reference encoding
        let expected = Value::encode_buf(0, user_meta, 7, val);
        assert_eq!(buf, expected);

        // Case 3: ptr is non-null, value_len == 0 → only preamble is written
        let only_meta = b"meta";
        let v = Value::new_with_meta_version(0, 9, only_meta.len() as u8, only_meta);
        assert!(!v.ptr.is_null());
        assert_eq!(v.value_len(), 0);
        let mut buf = vec![0; v.encoded_size()];
        v.encode(&mut buf);
        assert_eq!(
            buf.len(),
            VALUE_VERSION_OFF + VALUE_VERSION_LEN + only_meta.len()
        );

        // Case 4: ptr is null (Value::new()) → only preamble is written
        let v = Value::new();
        assert!(v.ptr.is_null());
        assert_eq!(v.value_len(), 0);
        assert_eq!(v.user_meta_len, 0);
        assert_eq!(v.version, 0);
        let mut buf = vec![0; v.encoded_size()];
        v.encode(&mut buf);
        // Only preamble should be written: meta=0, user_meta_len=0, version=0
        assert_eq!(buf[0], 0); // meta should be 0 (no flags set)
        assert_eq!(buf[1], 0); // user_meta_len should be 0
        let ver =
            LittleEndian::read_u64(&buf[VALUE_VERSION_OFF..VALUE_VERSION_OFF + VALUE_VERSION_LEN]);
        assert_eq!(ver, 0); // version should be 0
    }

    #[test]
    fn test_user_meta_ptr_cases() {
        // Test case 1: user_meta_len is 0, ptr is null
        let value = Value::new();
        assert_eq!(value.user_meta_len(), 0);
        // This should return an empty slice, not panic
        let user_meta = value.user_meta();
        assert_eq!(user_meta.len(), 0);
        assert_eq!(user_meta, &[] as &[u8]);

        // Test case 2: user_meta_len is 0, but ptr points to valid memory
        let data = b"some_data";
        let value = Value {
            ptr: data.as_ptr(),
            meta: 0,
            user_meta_len: 0, // Length is 0
            len: 0,
            version: 1,
            separated_value_ptr: std::ptr::null(),
        };
        assert_eq!(value.user_meta_len(), 0);
        let user_meta = value.user_meta();
        assert_eq!(user_meta.len(), 0);
        assert_eq!(user_meta, &[] as &[u8]);

        // Test case 3: user_meta_len is 0, ptr is tombstone case
        let value = Value::new_tombstone(100);
        assert_eq!(value.user_meta_len(), 0);
        let user_meta = value.user_meta();
        assert_eq!(user_meta.len(), 0);
        assert_eq!(user_meta, &[] as &[u8]);
    }
}
