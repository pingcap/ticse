// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

pub mod blobtable;
pub mod builder;

use std::{
    collections::{HashMap, HashSet},
    mem::size_of,
};

use byteorder::{ByteOrder, LittleEndian};

use self::blobtable::BlobTable;
use super::{Error, Result};

/// Physical blob tables and the reference IDs encoded in their SSTs.
#[derive(Clone, Default)]
pub struct BlobTables {
    /// Tables indexed by physical file ID, as used by DFS, caches, and GC.
    pub files: HashMap<u64, BlobTable>,
    /// Non-identity mappings from SST reference IDs to physical file IDs.
    pub id_map: HashMap<u64, u64>,
}

impl BlobTables {
    /// Finds a physical table without changing the reference used for
    /// decryption.
    pub fn get_by_ref(&self, blob_ref: &BlobRef) -> Option<&BlobTable> {
        let file_id = self.id_map.get(&blob_ref.fid).unwrap_or(&blob_ref.fid);
        self.files.get(file_id)
    }

    /// Removes mappings whose physical files are no longer retained.
    pub fn retain_id_map(&mut self) {
        let files = &self.files;
        self.id_map.retain(|_, id| files.contains_key(id));
    }
}

impl From<HashMap<u64, BlobTable>> for BlobTables {
    fn from(files: HashMap<u64, BlobTable>) -> Self {
        Self {
            files,
            id_map: HashMap::new(),
        }
    }
}

/// Checks that every reference has one physical target, including identity IDs.
pub fn validate_blob_id_map(
    id_map: &HashMap<u64, u64>,
    file_ids: impl IntoIterator<Item = u64>,
) -> Result<()> {
    if id_map.is_empty() {
        return Ok(());
    }
    let file_ids: HashSet<_> = file_ids.into_iter().collect();
    let mapped_ids: HashSet<_> = id_map.values().copied().collect();
    for (&reference_id, &physical_id) in id_map {
        if !file_ids.contains(&physical_id) {
            return Err(Error::Other(format!(
                "blob reference {reference_id} maps to missing file {physical_id}"
            )));
        }
        if reference_id != physical_id
            && file_ids.contains(&reference_id)
            && !mapped_ids.contains(&reference_id)
        {
            return Err(Error::Other(format!(
                "blob reference {reference_id} conflicts with an identity-mapped file"
            )));
        }
    }
    Ok(())
}

/// Combines mappings, rejecting different physical targets for one reference
/// ID.
pub fn merge_blob_id_maps(
    target: &mut HashMap<u64, u64>,
    source: &HashMap<u64, u64>,
) -> Result<()> {
    for (&reference_id, &physical_id) in source {
        if let Some(&existing) = target.get(&reference_id) {
            if existing != physical_id {
                return Err(Error::Other(format!(
                    "blob reference {reference_id} maps to both {existing} and {physical_id}"
                )));
            }
        } else {
            target.insert(reference_id, physical_id);
        }
    }
    Ok(())
}

/// Checks explicit and identity references before combining two shard views.
pub fn check_blob_id_map_merge(
    target_map: &HashMap<u64, u64>,
    target_files: impl IntoIterator<Item = u64>,
    source_map: &HashMap<u64, u64>,
    source_files: impl IntoIterator<Item = u64>,
) -> Result<()> {
    if target_map.is_empty() && source_map.is_empty() {
        return Ok(());
    }
    let mut references = HashMap::new();
    merge_blob_references(&mut references, target_map, target_files)?;
    merge_blob_references(&mut references, source_map, source_files)
}

fn merge_blob_references(
    references: &mut HashMap<u64, u64>,
    id_map: &HashMap<u64, u64>,
    files: impl IntoIterator<Item = u64>,
) -> Result<()> {
    merge_blob_id_maps(references, id_map)?;
    let mapped_files: HashSet<_> = id_map.values().copied().collect();
    for id in files {
        if mapped_files.contains(&id) {
            continue;
        }
        if let Some(&physical_id) = references.get(&id) {
            if physical_id != id {
                return Err(Error::Other(format!(
                    "blob reference {id} conflicts with an identity-mapped file"
                )));
            }
        } else {
            references.insert(id, id);
        }
    }
    Ok(())
}

#[test]
fn test_blob_id_map_rejects_missing_and_ambiguous_files() {
    let id_map = HashMap::from([(100, 900)]);
    validate_blob_id_map(&id_map, [900]).unwrap();
    validate_blob_id_map(&id_map, [100]).unwrap_err();
    validate_blob_id_map(&id_map, [100, 900]).unwrap_err();

    // Physical file 100 is safe when its references use a different ID.
    let id_map = HashMap::from([(100, 900), (200, 100)]);
    validate_blob_id_map(&id_map, [100, 900]).unwrap();
    let mut merged = id_map;
    merge_blob_id_maps(&mut merged, &HashMap::from([(100, 901)])).unwrap_err();
    check_blob_id_map_merge(&merged, [100, 900], &HashMap::new(), [100]).unwrap_err();
}

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub struct BlobRef {
    /// ID of file where the data is stored.
    pub(crate) fid: u64,
    /// Absolute offset within the file. Apparently SST max size is <= 4GB.
    pub(crate) offset: builder::BlobOffset,
    /// Compressed value length.
    pub(crate) len: builder::ValueLength,
    /// Original value length.
    pub(crate) original_len: builder::ValueLength,
}

impl BlobRef {
    pub(crate) fn new(
        fid: u64,
        offset: builder::BlobOffset,
        len: builder::ValueLength,
        original_len: builder::ValueLength,
    ) -> Self {
        Self {
            fid,
            offset,
            original_len,
            len,
        }
    }

    /// Reads the four encoded fields of a blob reference; writers may pad the
    /// record.
    pub(crate) fn try_deserialize(buf: &[u8]) -> crate::table::Result<Self> {
        let len = size_of::<u64>()
            + size_of::<builder::BlobOffset>()
            + 2 * size_of::<builder::ValueLength>();
        if buf.len() < len {
            return Err(crate::table::Error::InvalidFileSize);
        }
        Ok(Self::deserialize(buf))
    }

    pub(crate) fn deserialize(buf: &[u8]) -> Self {
        let mut offset: usize = 0;
        let fid = LittleEndian::read_u64(&buf[offset..]);
        offset += size_of::<u64>();
        let file_offset = LittleEndian::read_u32(&buf[offset..]);
        offset += size_of::<builder::BlobOffset>();
        let len = LittleEndian::read_u32(&buf[offset..]);
        offset += size_of::<builder::ValueLength>();
        let original_len = LittleEndian::read_u32(&buf[offset..]);
        Self {
            fid,
            offset: file_offset,
            len,
            original_len,
        }
    }

    pub(crate) fn serialize(&self, buf: &mut [u8]) {
        let mut offset: usize = 0;
        LittleEndian::write_u64(&mut buf[offset..], self.fid);
        offset += size_of::<u64>();
        LittleEndian::write_u32(&mut buf[offset..], self.offset);
        offset += size_of::<builder::BlobOffset>();
        LittleEndian::write_u32(&mut buf[offset..], self.len);
        offset += size_of::<builder::ValueLength>();
        LittleEndian::write_u32(&mut buf[offset..], self.original_len);
    }
}

#[test]
fn test_blob_ref_creation() {
    let blob_ref = BlobRef::new(42, 1000, 500, 1000);

    assert_eq!(blob_ref.fid, 42);
    assert_eq!(blob_ref.offset, 1000);
    assert_eq!(blob_ref.len, 500);
    assert_eq!(blob_ref.original_len, 1000);
}

#[test]
fn test_blob_ref_serialization() {
    let blob_ref = BlobRef::new(0xDEADBEEF, 0x1234, 0x5678, 0x9ABC);

    // Buffer size should be exactly what we need for serialization
    let buf_size = size_of::<u64>()
        + size_of::<builder::BlobOffset>()
        + size_of::<builder::ValueLength>()
        + size_of::<builder::ValueLength>();
    assert_eq!(buf_size, 20); // 8 + 4 + 4 + 4 but u32 is often padded to 4 bytes

    let mut buf = vec![0u8; buf_size];
    blob_ref.serialize(&mut buf);

    // Verify serialized data
    assert_eq!(LittleEndian::read_u64(&buf[0..]), 0xDEADBEEF);
    assert_eq!(LittleEndian::read_u32(&buf[8..]), 0x1234);
    assert_eq!(LittleEndian::read_u32(&buf[12..]), 0x5678);
    assert_eq!(LittleEndian::read_u32(&buf[16..]), 0x9ABC);
}

#[test]
fn test_blob_ref_deserialization() {
    // Prepare serialized data
    let mut buf = vec![0u8; 20]; // A bit more space than needed

    LittleEndian::write_u64(&mut buf[0..], 0xCAFEBABE);
    LittleEndian::write_u32(&mut buf[8..], 0x4321);
    LittleEndian::write_u32(&mut buf[12..], 0x8765);
    LittleEndian::write_u32(&mut buf[16..], 0xFEDC);

    let blob_ref = BlobRef::deserialize(&buf);

    assert_eq!(blob_ref.fid, 0xCAFEBABE);
    assert_eq!(blob_ref.offset, 0x4321);
    assert_eq!(blob_ref.len, 0x8765);
    assert_eq!(blob_ref.original_len, 0xFEDC);
}

#[test]
fn test_blob_ref_roundtrip() {
    // Test with various values including boundary cases
    let test_cases = vec![
        BlobRef::new(0, 0, 0, 0),                                 // All zeros
        BlobRef::new(u64::MAX, 0, 0, 0),                          // Max file ID
        BlobRef::new(0, u32::MAX, 0, 0),                          // Max offset
        BlobRef::new(0, 0, u32::MAX, 0),                          // Max compressed length
        BlobRef::new(0, 0, 0, u32::MAX),                          // Max original length
        BlobRef::new(0x1A2B3C4D5E6F7890, 0x2345, 0x6789, 0xABCD), // Random values
    ];

    for original in test_cases {
        let mut buf = vec![0u8; 20]; // Buffer for serialization
        original.serialize(&mut buf);

        let deserialized = BlobRef::deserialize(&buf);
        assert_eq!(deserialized.fid, original.fid);
        assert_eq!(deserialized.offset, original.offset);
        assert_eq!(deserialized.len, original.len);
        assert_eq!(deserialized.original_len, original.original_len);
    }
}

#[test]
fn test_blob_ref_debug_display() {
    let blob_ref = BlobRef::new(42, 1000, 500, 1000);
    let debug_str = format!("{:?}", blob_ref);

    // Verify the debug output contains all fields
    assert!(debug_str.contains("42"));
    assert!(debug_str.contains("1000"));
    assert!(debug_str.contains("500"));
}

#[test]
fn test_blob_ref_comparison() {
    let ref1 = BlobRef::new(1, 100, 50, 200);
    let ref2 = BlobRef::new(1, 100, 50, 200);
    let ref3 = BlobRef::new(2, 100, 50, 200);
    let ref4 = BlobRef::new(1, 101, 50, 200);

    // Test equality
    assert_eq!(ref1, ref2);

    // Test inequality
    assert_ne!(ref1, ref3);
    assert_ne!(ref1, ref4);

    // Test partial ordering
    assert!(ref1 < ref3);
    assert!(ref1 < ref4);
    assert!(ref3 > ref1);
}
