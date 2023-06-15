use std::mem::size_of;

use byteorder::{ByteOrder, LittleEndian};

// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.
pub mod blobtable;
pub mod builder;

#[derive(Default, Clone, Copy, Debug, PartialEq, PartialOrd)]
pub struct BlobRef {
    /// ID of file where the data is stored.
    pub(crate) fid: u64,
    /// Absolute offset within the file. Apparently SST max size is <= 4GB.
    pub(crate) offset: builder::BlobOffset,
    /// Original value length.
    pub(crate) original_len: builder::ValueLength,
    /// Compressed value length.
    pub(crate) len: builder::ValueLength,
}

impl BlobRef {
    pub fn deserialize(&mut self, buf: &[u8]) {
        let mut offset: usize = 0;
        self.fid = LittleEndian::read_u64(&buf[offset..]);
        offset += size_of::<u64>();
        self.offset = LittleEndian::read_u32(&buf[offset..]);
        offset += size_of::<builder::BlobOffset>();
        self.original_len = LittleEndian::read_u32(&buf[offset..]);
        offset += size_of::<builder::ValueLength>();
        self.len = LittleEndian::read_u32(&buf[offset..]);
    }

    pub fn serialize(&self, buf: &mut [u8]) {
        let mut offset: usize = 0;
        LittleEndian::write_u64(&mut buf[offset..], self.fid);
        offset += size_of::<u64>();
        LittleEndian::write_u32(&mut buf[offset..], self.offset);
        offset += size_of::<builder::BlobOffset>();
        LittleEndian::write_u32(&mut buf[offset..], self.original_len);
        offset += size_of::<builder::ValueLength>();
        LittleEndian::write_u32(&mut buf[offset..], self.len);
    }
}
