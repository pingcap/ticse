// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io, ptr, result, slice, convert::TryInto, mem::size_of};

#[cfg(any(version_encoding ="varint", external_link_encoding = "varint"))]
use bincode::{Options, DefaultOptions};
use serde::{Serialize, Deserialize};
use bytes::Bytes;
use thiserror::Error;

#[cfg(not(all(version_encoding = "varint", external_link_encoding = "varint")))]
use byteorder::{ByteOrder, LittleEndian};

use crate::dfs;

pub trait Iterator: Send {
    // next returns the next entry with different key on the latest version.
    // If old version is needed, call next_version.
    fn next(&mut self);

    // next_version set the current entry to an older version.
    // The iterator must be valid to call this method.
    // It returns true if there is an older version, returns false if there is no older version.
    // The iterator is still valid and on the same key.
    fn next_version(&mut self) -> bool;

    fn rewind(&mut self);

    fn seek(&mut self, key: &[u8]);

    fn key(&self) -> &[u8];

    fn value(&self) -> Value;

    fn valid(&self) -> bool;

    fn seek_to_version(&mut self, version: u64) -> bool {
        if version >= self.value().version {
            return true;
        }
        while self.next_version() {
            if version >= self.value().version {
                return true;
            }
        }
        false
    }

    fn next_all_version(&mut self) {
        if !self.next_version() {
            self.next()
        }
    }
}


pub const BIT_DELETE: u8 = 1;
pub const BIT_HAS_OLD_VERSION: u8 = 2;
pub const BIT_EXTERNAL_LINK: u8 = 4;

/// This is an in-memory flag only, should not be persisted.
pub const BIT_EXTERNAL_DATA_LOADED: u8 = 8;

pub fn is_deleted(meta: u8) -> bool {
    meta & BIT_DELETE > 0
}

pub fn is_external_link(meta: u8) -> bool {
    meta & BIT_EXTERNAL_LINK > 0
}

pub fn is_external_data_loaded(meta: u8) -> bool {
    meta & BIT_EXTERNAL_DATA_LOADED > 0
}

pub fn is_old_version(meta: u8) -> bool {
    meta & BIT_HAS_OLD_VERSION > 0
}

/// [ meta: u8, user_meta_len: u8]
pub const VALUE_VERSION_OFF: usize = 2;

#[inline(always)]
pub fn is_version_varint_encoding() -> bool {
    if cfg!(version_encoding = "varint") {
        true
    } else {
        false
    }
}

#[inline(always)]
pub fn is_external_link_varint_encoding() -> bool {
    if cfg!(external_link_encoding = "varint") {
        true
    } else {
        false
    }
}

/// Disk format is: [VAR_PTR_OFF + version: (varint) u64 + [user_meta_len + data]]
/// Where data is:
/// If extrernal link is set in meta:
///     [serialized ExternalLink in (varint) little endian format]
/// else
///     [data as is]

/// Link to data when the value is stored externally.
#[derive(Default, Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ExternalLink {
    /// ID of file where the data is stored.
    pub(crate) fid: u64,
    /// Absolute offset within the file. Apparently SST max size is <= 4GB.
    pub(crate) offset: u32,
    /// Original value length + user_meta_len.
    pub(crate) len: u32,
}

#[derive(Default, Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct Version(pub u64);

impl Version {
    #[cfg(version_encoding = "varint")]
    pub fn serialize(buf: &mut [u8], version: u64) -> usize {
        serialize(&mut buf[offset..], self.version)
    }

    #[cfg(not(version_encoding = "varint"))]
    pub fn serialize(buf: &mut [u8], version: u64) -> usize {
        LittleEndian::write_u64(buf, version);
        size_of::<u64>()
    }

    #[cfg(version_encoding = "varint")]
    pub fn deserialize(buf: &[u8]) -> (u64, usize) {
        let (version, len) = deserialize::<Version>(buf);
        (version.0, len)
    } 

    #[cfg(not(version_encoding = "varint"))]
    pub fn deserialize(buf: &[u8]) -> (u64, usize) {
        (LittleEndian::read_u64(buf), size_of::<u64>())
    }

    /// Storage size reqiured to serialize the data.
    #[cfg(version_encoding = "varint")]
    fn serialized_size(version: u64) -> usize {
        serialized_size(version)
    }

    #[inline(always)]
    #[cfg(not(varint_encoding = "varint"))]
    fn serialized_size(_version: u64) -> usize {
        size_of::<u64>()
    }
}

#[cfg(any(version_encoding ="varint", external_link_encoding = "varint"))]
fn bincode_config() -> DefaultOptions {
    let options = DefaultOptions::new();
    options.with_little_endian().with_varint_encoding();
    options
}

#[cfg(any(version_encoding ="varint", external_link_encoding = "varint"))]
pub fn deserialize<T>(buf: &[u8]) -> (T, usize)
    where T: serde::de::DeserializeOwned
 {
    let mut cursor = buf;
    let v = bincode_config().deserialize_from(&mut cursor).unwrap();
    (v, buf.to_owned().len() - cursor.to_owned().len())
}

#[cfg(any(version_encoding ="varint", external_link_encoding = "varint"))]
pub fn serialize<T: Serialize>(buf: &mut [u8], v: T) -> usize {
    let len = buf.len();
    let mut cursor: &mut [u8] = buf.as_mut();
    bincode_config().serialize_into(&mut cursor, &v).unwrap();
    len - cursor.to_owned().len()
}

#[cfg(any(version_encoding ="varint", external_link_encoding = "varint"))]
pub fn serialized_size<T: Serialize>(v: T) -> usize {
    bincode_config().serialized_size(&v).unwrap() as usize
}

impl ExternalLink {
    pub(crate) fn new() -> Self {
        Default::default()
    }

    /// Return the number of bytes deserialized.
    #[cfg(external_link_encoding = "varint")]
    pub(crate) fn deserialize(&mut self, buf: &[u8]) -> u8 {
        let len;
        (*self, len) =  deserialize(buf);
        len.try_into().unwrap()
    }

    #[cfg(not(external_link_encoding = "varint"))]
    pub(crate) fn deserialize(&mut self, buf: &[u8]) -> u8 {
        let mut offset: usize  = 0;
        self.fid = LittleEndian::read_u64(&buf[offset..]);
        offset += size_of::<u64>();
        self.offset = LittleEndian::read_u32(&buf[offset..]);
        offset += size_of::<u32>();
        self.len = LittleEndian::read_u32(&buf[offset..]);
        size_of::<Self>().try_into().unwrap()
    }

    /// Return the number of bytes serialized
    #[cfg(external_link_encoding = "varint")]
    pub(crate) fn serialize(&self, buf: &mut [u8]) -> u8 {
        serialize(buf, self).try_into().unwrap()
    }

    #[cfg(not(external_link_encoding = "varint"))]
    pub(crate) fn serialize(&self, buf: &mut [u8]) -> u8 {
        let mut offset: usize  = 0;
        LittleEndian::write_u64(&mut buf[offset..], self.fid);
        offset += size_of::<u64>();
        LittleEndian::write_u32(&mut buf[offset..], self.offset);
        offset += size_of::<u32>();
        LittleEndian::write_u32(&mut buf[offset..], self.len);
        size_of::<Self>().try_into().unwrap()
    }

    /// Storage size reqiured to serialize the data.
    #[cfg(external_link_encoding = "varint")]
    fn serialized_size(&self) -> usize {
        serialized_size(self)
    }

    #[inline(always)]
    #[cfg(not(external_link_encoding = "varint"))]
    fn serialized_size(&self) -> usize {
        size_of::<Self>()
    }
}

unsafe impl Send for Value {}

// Value is a short life struct used to pass value across iterators.
// It is valid until iterator call next or next_version.
// As long as the value is never escaped, there will be no dangling pointer.
#[derive(Debug, Clone)]
pub struct Value {
    /// Points to start of user_meta_len at offset VALUE_VERSION_OFF + serialized_len(version).
    ptr: *const u8,
    /// Bit flags
    pub meta: u8,
    /// User defined opaque meta data,
    user_meta_len: u8,
    /// External link encoded len.
    #[cfg(external_link_encoding = "varint")]
    external_link_len: u8,
    /// Stores the length of the data and its exterrnal location when
    /// is_external_link(meta) is true.
    external_link: ExternalLink,
    /// Data fetched using external_link.
    /// FIXME: Avoid this copy
    bytes: Bytes,
    // The row version
    pub version: u64,
}

impl Value {
    pub(crate) fn new() -> Self {
        Self {
            ptr: ptr::null(),
            meta: Default::default(),
            user_meta_len: Default::default(),
            #[cfg(external_link_encoding = "varint")]
            external_link_len: Default::default(),
            external_link: Default::default(),
            bytes: Default::default(),
            version: Default::default(),
        }
    }

    /// Encode the contents of Value in buf. If value is an external link
    /// then we encode the contents of the external data link otherwise we
    /// encode the value data.
    pub(crate) fn encode(&self, buf: &mut [u8]) {
        // We should never write this bit flag to persistent store.
        let meta = self.meta & !BIT_EXTERNAL_DATA_LOADED;
        buf[0] = meta;
        buf[1] = self.user_meta_len;
        let mut offset = VALUE_VERSION_OFF;
        offset += Version::serialize(&mut buf[offset..], self.version);
        unsafe {
            if self.user_meta_len > 0 {
                ptr::copy(
                    self.ptr,
                    buf[offset..].as_mut_ptr(),
                    self.user_meta_len as usize,
                )
            }
            offset += self.user_meta_len();
            if self.is_external_link()  {
                self.external_link.serialize(&mut buf[offset..]);
            } else {
                ptr::copy(
                    self.ptr.add(self.user_meta_len()),
                    buf[offset..].as_mut_ptr(),
                    self.value_len(),
                );
            }
        }
    }

    pub fn encode_buf(meta: u8, user_meta: &[u8], version: u64, val: &[u8]) -> Vec<u8> {
        assert!(!is_external_link(meta));
        assert!(!is_external_data_loaded(meta));
        let version_len = Value::get_encoded_version_len(version);
        let mut buf = Vec::with_capacity(VALUE_VERSION_OFF + version_len + user_meta.len() + val.len());
        buf.resize(buf.capacity(), 0);
        let buf_slice = buf.as_mut_slice();
        buf_slice[0] = meta;
        buf_slice[1] = user_meta.len() as u8;
        let mut offset = VALUE_VERSION_OFF;
        offset += Version::serialize(&mut buf_slice[offset..], version);
        buf_slice[offset..offset + user_meta.len()].copy_from_slice(user_meta);
        offset += user_meta.len();
        buf_slice[offset..offset + val.len()].copy_from_slice(val);
        buf
    }

    pub fn decode(buf: &[u8]) -> Self {
        let meta = buf[0];
        assert!(!is_external_data_loaded(meta));
        let user_meta_len = buf[1];
        let mut offset = VALUE_VERSION_OFF;
        let (version, len) = Version::deserialize(&buf[offset..]);
        offset += len;
        let mut external_link = ExternalLink::new();
        let _external_link_len = if is_external_link(meta) {
            external_link.deserialize(&buf[offset + user_meta_len as usize..])
        } else {
            external_link.len = (buf.len() - offset) as u32;
            0
        };
        Self {
            ptr: buf[offset..].as_ptr(),
            meta,
            user_meta_len,
            #[cfg(external_link_encoding = "varint")]
            external_link_len: _external_link_len as u8,
            external_link: external_link,
            bytes: Default::default(),
            version: version,
        }
    }

    pub fn set_value(&mut self, blob: &Bytes) {
        assert!(self.is_external_link());
        if !self.is_external_data_loaded() {
            assert!(blob.len() == self.external_link.len as usize);
            self.bytes = blob.clone();
            self.ptr = blob.as_ptr();
            self.meta |= BIT_EXTERNAL_DATA_LOADED;
        }
    }

    pub(crate) fn new_with_meta_version(
        meta: u8,
        version: u64,
        user_meta_len: u8,
        buf: &[u8],
    ) -> Self {
        assert!(!is_external_data_loaded(meta));
        let mut external_link: ExternalLink = Default::default();
        let _external_link_len  = if is_external_link(meta) {
            external_link.deserialize(&buf[user_meta_len as usize..])
        } else {
            external_link.len = buf.len() as u32;
            0u8
        };
        Self {
            ptr: buf.as_ptr(),
            meta: meta,
            user_meta_len: user_meta_len,
            #[cfg(external_link_encoding = "varint")]
            external_link_len: _external_link_len,
            external_link: external_link,
            bytes: Default::default(),
            version: version,
        }
    }

    pub(crate) fn new_tombstone(version: u64) -> Self {
        Self {
            ptr: ptr::null(),
            meta: BIT_DELETE,
            #[cfg(external_link_encoding = "varint")]
            external_link_len: 0,
            user_meta_len: 0,
            external_link: Default::default(),
            bytes: Default::default(),
            version,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.meta == 0 && self.ptr.is_null()
    }

    pub(crate) fn is_valid(&self) -> bool {
        !self.is_empty()
    }

    #[inline(always)]
    pub(crate) fn is_deleted(&self) -> bool {
        is_deleted(self.meta)
    }

    #[inline(always)]
    pub(crate) fn is_external_link(&self) -> bool {
        is_external_link(self.meta)
    }

    #[inline(always)]
    pub(crate) fn is_external_data_loaded(&self) -> bool {
        is_external_data_loaded(self.meta)
    }

    /// This will always return the data length, even if the data
    /// has not been loaded from blob storage.
    pub fn value_len(&self) -> usize {
        if self.external_link.len as usize >= self.user_meta_len() {
            self.external_link.len as usize - self.user_meta_len()
        } else {
            assert!(self.external_link.len == 0);
            0usize
        }
    }

    #[inline(always)]
    pub fn get_encoded_version_len(version: u64) -> usize {
        Version::serialized_size(version)
    }

    /// If the data is stored externally then this will return the serialized
    /// external link len.
    #[cfg(not(external_link_encoding = "varint"))]
    pub fn link_len(&self) -> usize {
        assert!(self.is_external_link());
        size_of::<ExternalLink>()
    }

    #[cfg(external_link_encoding = "varint")]
    pub fn link_len(&self) -> usize {
        assert!(self.is_external_link());
        self.external_link_len as usize
    }

    pub fn user_meta_len(&self) -> usize {
        self.user_meta_len as usize
    }

    #[inline(always)]
    pub fn user_meta(&self) -> &[u8] {
        unsafe { slice::from_raw_parts::<u8>(self.ptr, self.user_meta_len()) }
    }

    #[inline(always)]
    pub fn is_value_empty(&self) -> bool {
        self.value_len() == 0
    }

    /// Return the value corresponding to the state
    ///  1. No external link then return value data.
    ///  2. External link but external data not loaded then return external link data.
    ///  3. External link and external data loaded then return value data.
    #[inline(always)]
    pub fn get_value(&self) -> &[u8] {
        let len = if self.is_external_link() && !self.is_external_data_loaded() {
            self.link_len()
        } else {
            self.value_len()
        };
        unsafe {
            slice::from_raw_parts::<u8>(
                self.ptr.add(self.user_meta_len()),
                len)
        }
    }

    /// The data that is stored in blob storage.
    #[inline(always)]
    pub fn get_blob(&self) -> &[u8] {
        unsafe {
            slice::from_raw_parts::<u8>(self.ptr, self.blob_size())
        }
    }

    /// Length of the blob data that is stored in blob storage.
    pub fn blob_size(&self) -> usize {
        assert!(self.external_link.len as usize == self.user_meta_len() + self.value_len());
        self.external_link.len as usize
    }

    /// Serialised length of the instance.
    pub fn encoded_size(&self) -> usize {
        let version_len = Value::get_encoded_version_len(self.version);
        let len = VALUE_VERSION_OFF + version_len + self.user_meta_len();
        if self.is_external_link() {
            len + self.link_len()
        } else {
            len + self.value_len()
        }
    }

    #[inline(always)]
    #[cfg(not(external_link_encoding = "varint"))]
    fn set_external_link_len(&mut self, _len: usize) { }

    #[inline(always)]
    #[cfg(external_link_encoding = "varint")]
    fn set_external_link_len(&mut self, len: usize) {
        self.external_link_len = len as u8;
    }

    pub fn set_external_link(&mut self, external_link: &ExternalLink) {
        assert!(!self.is_external_link());
        self.meta |= BIT_EXTERNAL_LINK;
        self.meta &= !BIT_EXTERNAL_DATA_LOADED;
        self.external_link = *external_link;
        self.set_external_link_len(self.external_link.serialized_size());
    }

    pub fn get_external_link(&self) -> ExternalLink {
        assert!(self.is_external_link());
        self.external_link
    }

    pub fn get_encoded_version(version: u64) -> Vec<u8> {
        // FIXME: Get rid of this buffer allocation. Write directly into the passed in buffer.
        let mut buf = Vec::<u8>::with_capacity(Value::get_encoded_version_len(version));
        buf.resize(buf.capacity(), 0);
        let mut slice = buf.as_mut_slice();
        Version::serialize(&mut slice, version);
        buf
    }

    #[inline(always)]
    pub fn get_version(buf: &[u8]) -> (u64, usize) {
        Version::deserialize(buf)
    }
}

pub struct EmptyIterator;

impl Iterator for EmptyIterator {
    fn next(&mut self) {}

    fn next_version(&mut self) -> bool {
        false
    }

    fn rewind(&mut self) {}

    fn seek(&mut self, _: &[u8]) {}

    fn key(&self) -> &[u8] {
        &[]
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
    EOF,
    #[error("{0}")]
    Other(String),
}

impl From<io::Error> for Error {
    #[inline]
    fn from(e: io::Error) -> Error {
        Error::Io(e.to_string())
    }
}

impl From<dfs::Error> for Error {
    #[inline]
    fn from(e: dfs::Error) -> Error {
        Error::Io(e.to_string())
    }
}

pub type Result<T> = result::Result<T, Error>;

/// simple rewrite of golang sort.Search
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

#[derive(Clone, Copy, Default)]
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
        (self.end - self.start) as usize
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
                Box::new(super::MergeIteratorChild::new(true, first_iter));
            let second = Box::new(super::MergeIteratorChild::new(false, second_iter));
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
