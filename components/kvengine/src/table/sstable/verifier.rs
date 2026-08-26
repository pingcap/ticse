// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Fallible, bounded verification for regular CSE SST files.
//!
//! The normal [`super::SsTable`] reader is intentionally optimized for trusted
//! engine files and lazy reads. This module instead treats every byte as
//! untrusted and validates the complete physical file before returning any
//! derived metadata.

use std::{cmp::Ordering, convert::TryFrom, ffi::CStr, mem::size_of, ops::Range};

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use thiserror::Error;
use xorf::{BinaryFuse8, Filter};

use super::builder::{
    AUX_INDEX_BINARY_FUSE8, BLOCK_ADDR_SIZE, BLOCK_FORMAT_V1, FOOTER_SIZE, INDEX_FORMAT_V1,
    MAGIC_NUMBER, MAGIC_NUMBER_SPLIT_L0, PROP_KEY_BIGGEST, PROP_KEY_ENCRYPTION_VER,
    PROP_KEY_ENTRIES, PROP_KEY_IN_USE_TOTAL_BLOB_SIZE, PROP_KEY_KV_SIZE, PROP_KEY_MAX_LOCK_TS,
    PROP_KEY_MAX_TS, PROP_KEY_OLD_ENTRIES, PROP_KEY_SMALLEST, PROP_KEY_SNAP_VERSION,
    PROP_KEY_TOMBS, TABLE_FORMAT_V1,
};
use crate::{
    USER_META_FORMAT_V1, USER_META_SIZE,
    table::{
        BIT_BLOB_REF, BIT_DELETE, BIT_HAS_OLD_VERSION, ChecksumType, LZ4_COMPRESSION,
        NO_COMPRESSION, ZSTD_COMPRESSION, file::File, table as table_api,
    },
};

const FOOTER_SECTION: &str = "footer";
const PROPERTIES_SECTION: &str = "properties";
const INDEX_SECTION: &str = "index";
const OLD_INDEX_SECTION: &str = "old_index";
const FILTER_SECTION: &str = "filter";
const DATA_SECTION: &str = "data";
const OLD_DATA_SECTION: &str = "old_data";

const CHECKSUM_LEN: usize = size_of::<u32>();
const BINARY_FUSE_HEADER_LEN: usize = size_of::<u64>() + size_of::<u32>() * 3;
const SUPPORTED_VALUE_META_MASK: u8 = BIT_DELETE | BIT_HAS_OLD_VERSION | BIT_BLOB_REF;

/// A typed failure returned while checking a regular CSE SST.
#[derive(Debug, Error)]
pub(crate) enum RegularSstVerifyError {
    /// Reading the stable file failed.
    #[error("SST verification I/O failed: {0}")]
    Io(#[from] table_api::Error),
    /// The trusted verifier configuration is internally inconsistent.
    #[error("invalid SST verifier options: {0}")]
    InvalidOptions(String),
    /// The file uses a capability outside the selected regular-SST profile.
    #[error("unsupported SST {feature}: {value}")]
    Unsupported { feature: &'static str, value: u64 },
    /// A trusted resource limit would be exceeded.
    #[error("SST {resource} {actual} exceeds limit {limit}")]
    LimitExceeded {
        resource: &'static str,
        actual: u64,
        limit: u64,
    },
    /// A bounded allocation could not be satisfied by the process.
    #[error("could not allocate {bytes} bytes for SST {resource}: {reason}")]
    ResourceExhausted {
        resource: &'static str,
        bytes: usize,
        reason: String,
    },
    /// A physical section is malformed or internally inconsistent.
    #[error("corrupt SST {section}: {reason}")]
    Corruption {
        section: &'static str,
        reason: String,
    },
    /// Embedded physical identity does not match the expected file.
    #[error("SST identity mismatch for {field}: expected {expected}, got {actual}")]
    IdentityMismatch {
        field: &'static str,
        expected: u64,
        actual: u64,
    },
    /// Derived metadata does not match the properties section.
    #[error("SST metadata mismatch for {field}: expected {expected}, got {actual}")]
    MetadataMismatch {
        field: &'static str,
        expected: String,
        actual: String,
    },
}

/// Trusted capabilities accepted by the regular-SST verifier.
///
/// Fields are private so a caller cannot bypass capability validation.
#[derive(Debug)]
pub(crate) struct RegularSstVerifyOptions {
    expected_file_id: u64,
    allowed_table_formats: Vec<u16>,
    allowed_checksum_types: Vec<ChecksumType>,
    allowed_compression_types: Vec<u8>,
}

impl RegularSstVerifyOptions {
    /// Creates a checked capability profile for one expected physical file ID.
    pub(crate) fn new(
        expected_file_id: u64,
        allowed_table_formats: &[u16],
        allowed_checksum_types: &[ChecksumType],
        allowed_compression_types: &[u8],
    ) -> Result<Self, RegularSstVerifyError> {
        if expected_file_id == 0 {
            return Err(RegularSstVerifyError::InvalidOptions(
                "expected file ID must be non-zero".to_owned(),
            ));
        }
        if allowed_table_formats.is_empty() {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed table formats must not be empty".to_owned(),
            ));
        }
        if allowed_checksum_types.is_empty() {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed checksum types must not be empty".to_owned(),
            ));
        }
        if allowed_compression_types.is_empty() {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed compression types must not be empty".to_owned(),
            ));
        }
        if has_duplicates(allowed_table_formats) {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed table formats contain duplicates".to_owned(),
            ));
        }
        if has_duplicates(allowed_checksum_types) {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed checksum types contain duplicates".to_owned(),
            ));
        }
        if has_duplicates(allowed_compression_types) {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed compression types contain duplicates".to_owned(),
            ));
        }
        if allowed_table_formats
            .iter()
            .any(|format| *format != TABLE_FORMAT_V1)
        {
            return Err(RegularSstVerifyError::InvalidOptions(
                "only regular table format V1 can be verified".to_owned(),
            ));
        }
        if allowed_compression_types.iter().any(|compression| {
            !matches!(
                *compression,
                NO_COMPRESSION | LZ4_COMPRESSION | ZSTD_COMPRESSION
            )
        }) {
            return Err(RegularSstVerifyError::InvalidOptions(
                "allowed compression types contain an unknown value".to_owned(),
            ));
        }

        Ok(Self {
            expected_file_id,
            allowed_table_formats: allowed_table_formats.to_vec(),
            allowed_checksum_types: allowed_checksum_types.to_vec(),
            allowed_compression_types: allowed_compression_types.to_vec(),
        })
    }
}

/// Trusted allocation limits applied before reading or decoding file content.
#[derive(Debug)]
pub(crate) struct RegularSstVerifyLimits {
    max_file_bytes: u64,
    max_decoded_block_bytes: usize,
}

impl RegularSstVerifyLimits {
    /// Creates non-zero hard limits for one verification.
    pub(crate) fn new(
        max_file_bytes: u64,
        max_decoded_block_bytes: usize,
    ) -> Result<Self, RegularSstVerifyError> {
        if max_file_bytes == 0 {
            return Err(RegularSstVerifyError::InvalidOptions(
                "maximum file size must be non-zero".to_owned(),
            ));
        }
        if max_decoded_block_bytes == 0 {
            return Err(RegularSstVerifyError::InvalidOptions(
                "maximum decoded block size must be non-zero".to_owned(),
            ));
        }
        Ok(Self {
            max_file_bytes,
            max_decoded_block_bytes,
        })
    }
}

/// Metadata derived from a complete, successful physical-file verification.
///
/// The type is deliberately not constructible outside this module.
#[derive(Debug)]
pub(crate) struct VerifiedSstMetadata {
    file_id: u64,
    file_size: u64,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    meta_offset: u32,
    max_ts: u64,
    entries: u32,
    old_entries: u32,
    tombs: u32,
    kv_size: u64,
}

impl VerifiedSstMetadata {
    pub(crate) fn file_id(&self) -> u64 {
        self.file_id
    }

    pub(crate) fn file_size(&self) -> u64 {
        self.file_size
    }

    pub(crate) fn smallest(&self) -> &[u8] {
        &self.smallest
    }

    pub(crate) fn biggest(&self) -> &[u8] {
        &self.biggest
    }

    pub(crate) fn meta_offset(&self) -> u32 {
        self.meta_offset
    }

    pub(crate) fn max_ts(&self) -> u64 {
        self.max_ts
    }

    pub(crate) fn entries(&self) -> u32 {
        self.entries
    }

    pub(crate) fn old_entries(&self) -> u32 {
        self.old_entries
    }

    pub(crate) fn tombs(&self) -> u32 {
        self.tombs
    }

    pub(crate) fn kv_size(&self) -> u64 {
        self.kv_size
    }
}

/// Fully verifies one regular CSE SST and derives its trusted metadata.
///
/// This function reads only through `file`; it never opens a path, repairs
/// content, or deletes a corrupt local file. Production callers must provide a
/// stable artifact whose [`File`] implementation owns a private descriptor
/// cache, rather than an engine-shared handle for the same file ID.
pub(crate) fn verify_regular_sst(
    file: &dyn File,
    options: &RegularSstVerifyOptions,
    limits: &RegularSstVerifyLimits,
) -> Result<VerifiedSstMetadata, RegularSstVerifyError> {
    if file.id() != options.expected_file_id {
        return Err(RegularSstVerifyError::IdentityMismatch {
            field: "file_id",
            expected: options.expected_file_id,
            actual: file.id(),
        });
    }

    let file_size = file.size();
    if file_size > limits.max_file_bytes {
        return Err(RegularSstVerifyError::LimitExceeded {
            resource: "file size",
            actual: file_size,
            limit: limits.max_file_bytes,
        });
    }
    if file_size > u32::MAX as u64 {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "file size above the regular V1 address space",
            value: file_size,
        });
    }
    let file_size_usize =
        usize::try_from(file_size).map_err(|_| RegularSstVerifyError::LimitExceeded {
            resource: "addressable file size",
            actual: file_size,
            limit: usize::MAX as u64,
        })?;

    let footer = parse_footer(file, file_size_usize, options)?;
    let properties = parse_properties(file, &footer)?;
    let current_index = parse_index(
        file,
        footer.current_index.clone(),
        footer.current_data.clone(),
        INDEX_SECTION,
        footer.checksum_type,
        options.expected_file_id,
        false,
    )?;
    let old_index = parse_index(
        file,
        footer.old_index.clone(),
        footer.old_data.clone(),
        OLD_INDEX_SECTION,
        footer.checksum_type,
        options.expected_file_id,
        true,
    )?;
    let filter = parse_filter(file, footer.filter.clone(), footer.checksum_type)?;

    let scan = scan_entries(
        file,
        &current_index,
        &old_index,
        filter.as_ref(),
        footer.checksum_type,
        footer.compression_type,
        limits.max_decoded_block_bytes,
    )?;
    reconcile_properties(&properties, &scan)?;

    Ok(VerifiedSstMetadata {
        file_id: options.expected_file_id,
        file_size,
        smallest: scan.smallest,
        biggest: scan.biggest,
        meta_offset: footer.current_index.start as u32,
        max_ts: scan.max_ts,
        entries: scan.entries,
        old_entries: scan.old_entries,
        tombs: scan.tombs,
        kv_size: scan.kv_size,
    })
}

fn has_duplicates<T: PartialEq>(values: &[T]) -> bool {
    values
        .iter()
        .enumerate()
        .any(|(index, value)| values[..index].contains(value))
}

fn corruption(section: &'static str, reason: impl Into<String>) -> RegularSstVerifyError {
    RegularSstVerifyError::Corruption {
        section,
        reason: reason.into(),
    }
}

fn try_vec_with_capacity<T>(
    capacity: usize,
    resource: &'static str,
) -> Result<Vec<T>, RegularSstVerifyError> {
    let mut values = Vec::new();
    values.try_reserve_exact(capacity).map_err(|error| {
        RegularSstVerifyError::ResourceExhausted {
            resource,
            bytes: capacity.saturating_mul(size_of::<T>()),
            reason: error.to_string(),
        }
    })?;
    Ok(values)
}

fn try_copy_bytes(bytes: &[u8], resource: &'static str) -> Result<Vec<u8>, RegularSstVerifyError> {
    let mut copy = try_vec_with_capacity(bytes.len(), resource)?;
    copy.extend_from_slice(bytes);
    Ok(copy)
}

fn try_zeroed_bytes(len: usize, resource: &'static str) -> Result<Vec<u8>, RegularSstVerifyError> {
    let mut bytes = try_vec_with_capacity(len, resource)?;
    bytes.resize(len, 0);
    Ok(bytes)
}

fn summarize_bytes(bytes: &[u8]) -> String {
    const PREFIX_LEN: usize = 32;
    let prefix = &bytes[..bytes.len().min(PREFIX_LEN)];
    format!("{} bytes, prefix {prefix:?}", bytes.len())
}

fn read_exact(
    file: &dyn File,
    range: Range<usize>,
    section: &'static str,
) -> Result<Bytes, RegularSstVerifyError> {
    if range.start > range.end || range.end as u64 > file.size() {
        return Err(corruption(
            section,
            format!(
                "read range {:?} is outside file size {}",
                range,
                file.size()
            ),
        ));
    }
    let len = range.end - range.start;
    let data = file.read(range.start as u64, len)?;
    if data.len() != len {
        return Err(corruption(
            section,
            format!("short read: expected {len} bytes, got {}", data.len()),
        ));
    }
    Ok(data)
}

fn verify_checksum(
    data: &[u8],
    checksum_type: ChecksumType,
    section: &'static str,
) -> Result<(), RegularSstVerifyError> {
    let Some(checksum_bytes) = data.get(..CHECKSUM_LEN) else {
        return Err(corruption(section, "section is shorter than its checksum"));
    };
    let expected = LittleEndian::read_u32(checksum_bytes);
    let actual = checksum_type.checksum(&data[CHECKSUM_LEN..]);
    if actual != expected {
        return Err(corruption(
            section,
            format!("checksum mismatch: expected {expected}, got {actual}"),
        ));
    }
    Ok(())
}

struct CheckedCursor<'a> {
    data: &'a [u8],
    position: usize,
    section: &'static str,
}

impl<'a> CheckedCursor<'a> {
    fn new(data: &'a [u8], section: &'static str) -> Self {
        Self {
            data,
            position: 0,
            section,
        }
    }

    fn position(&self) -> usize {
        self.position
    }

    fn remaining(&self) -> usize {
        self.data.len() - self.position
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], RegularSstVerifyError> {
        let end = self
            .position
            .checked_add(len)
            .ok_or_else(|| corruption(self.section, "cursor offset overflow"))?;
        let bytes = self.data.get(self.position..end).ok_or_else(|| {
            corruption(
                self.section,
                format!(
                    "truncated field: need {len} bytes with {} remaining",
                    self.remaining()
                ),
            )
        })?;
        self.position = end;
        Ok(bytes)
    }

    fn read_u8(&mut self) -> Result<u8, RegularSstVerifyError> {
        Ok(self.take(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, RegularSstVerifyError> {
        Ok(LittleEndian::read_u16(self.take(size_of::<u16>())?))
    }

    fn read_u32(&mut self) -> Result<u32, RegularSstVerifyError> {
        Ok(LittleEndian::read_u32(self.take(size_of::<u32>())?))
    }

    fn read_u64(&mut self) -> Result<u64, RegularSstVerifyError> {
        Ok(LittleEndian::read_u64(self.take(size_of::<u64>())?))
    }

    fn finish(self) -> Result<(), RegularSstVerifyError> {
        if self.remaining() != 0 {
            return Err(corruption(
                self.section,
                format!("{} trailing bytes", self.remaining()),
            ));
        }
        Ok(())
    }
}

struct ParsedFooter {
    current_data: Range<usize>,
    old_data: Range<usize>,
    current_index: Range<usize>,
    old_index: Range<usize>,
    filter: Range<usize>,
    properties: Range<usize>,
    compression_type: u8,
    checksum_type: ChecksumType,
}

fn parse_footer(
    file: &dyn File,
    file_size: usize,
    options: &RegularSstVerifyOptions,
) -> Result<ParsedFooter, RegularSstVerifyError> {
    let footer_start = file_size
        .checked_sub(FOOTER_SIZE)
        .ok_or_else(|| corruption(FOOTER_SECTION, "file is shorter than the footer"))?;
    let footer_data = read_exact(file, footer_start..file_size, FOOTER_SECTION)?;
    if footer_data.len() != FOOTER_SIZE {
        return Err(corruption(FOOTER_SECTION, "unexpected footer size"));
    }
    let mut cursor = CheckedCursor::new(&footer_data, FOOTER_SECTION);
    let old_data_offset = cursor.read_u32()? as usize;
    let index_offset = cursor.read_u32()? as usize;
    let old_index_offset = cursor.read_u32()? as usize;
    let filter_offset = cursor.read_u32()? as usize;
    let properties_offset = cursor.read_u32()? as usize;
    let compression_type = cursor.read_u8()?;
    let checksum_raw = cursor.read_u8()?;
    let table_format = cursor.read_u16()?;
    let magic = cursor.read_u32()?;
    cursor.finish()?;

    if magic == MAGIC_NUMBER_SPLIT_L0 {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "split-L0 table magic",
            value: magic as u64,
        });
    }
    if magic != MAGIC_NUMBER {
        return Err(corruption(
            FOOTER_SECTION,
            format!("invalid regular table magic {magic}"),
        ));
    }
    if !options.allowed_table_formats.contains(&table_format) {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "table format",
            value: table_format as u64,
        });
    }
    let checksum_type = match checksum_raw {
        0 => ChecksumType::None,
        1 => ChecksumType::Crc32c,
        2 => ChecksumType::Crc32,
        value => {
            return Err(RegularSstVerifyError::Unsupported {
                feature: "checksum type",
                value: value as u64,
            });
        }
    };
    if !options.allowed_checksum_types.contains(&checksum_type) {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "checksum type",
            value: checksum_raw as u64,
        });
    }
    if !options
        .allowed_compression_types
        .contains(&compression_type)
    {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "compression type",
            value: compression_type as u64,
        });
    }

    let ordered = old_data_offset > 0
        && old_data_offset <= index_offset
        && index_offset < old_index_offset
        && old_index_offset < filter_offset
        && filter_offset <= properties_offset
        && properties_offset < footer_start;
    if !ordered {
        return Err(corruption(
            FOOTER_SECTION,
            format!(
                "invalid section offsets: data={old_data_offset}, old_data_end={index_offset}, index_end={old_index_offset}, old_index_end={filter_offset}, filter_end={properties_offset}, properties_end={footer_start}"
            ),
        ));
    }
    if footer_start - properties_offset < CHECKSUM_LEN {
        return Err(corruption(
            FOOTER_SECTION,
            "properties section is shorter than its checksum",
        ));
    }

    Ok(ParsedFooter {
        current_data: 0..old_data_offset,
        old_data: old_data_offset..index_offset,
        current_index: index_offset..old_index_offset,
        old_index: old_index_offset..filter_offset,
        filter: filter_offset..properties_offset,
        properties: properties_offset..footer_start,
        compression_type,
        checksum_type,
    })
}

struct ParsedProperties {
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    max_ts: u64,
    entries: u32,
    old_entries: u32,
    tombs: u32,
    kv_size: u64,
    in_use_total_blob_size: u64,
}

fn parse_properties(
    file: &dyn File,
    footer: &ParsedFooter,
) -> Result<ParsedProperties, RegularSstVerifyError> {
    let data = read_exact(file, footer.properties.clone(), PROPERTIES_SECTION)?;
    verify_checksum(&data, footer.checksum_type, PROPERTIES_SECTION)?;
    let mut cursor = CheckedCursor::new(&data[CHECKSUM_LEN..], PROPERTIES_SECTION);

    let mut smallest = None;
    let mut biggest = None;
    let mut max_ts = None;
    let mut entries = None;
    let mut old_entries = None;
    let mut tombs = None;
    let mut kv_size = None;
    let mut in_use_total_blob_size = None;

    while cursor.remaining() != 0 {
        let key_len = cursor.read_u16()? as usize;
        let key = cursor.take(key_len)?;
        let value_len = cursor.read_u32()? as usize;
        let value = cursor.take(value_len)?;

        if key == PROP_KEY_SMALLEST {
            set_once(
                &mut smallest,
                try_copy_bytes(value, "smallest property")?,
                "smallest",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_BIGGEST {
            set_once(
                &mut biggest,
                try_copy_bytes(value, "biggest property")?,
                "biggest",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_MAX_TS {
            set_once(
                &mut max_ts,
                parse_scalar_u64(value, "max_ts")?,
                "max_ts",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_ENTRIES {
            set_once(
                &mut entries,
                parse_scalar_u32(value, "entries")?,
                "entries",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_OLD_ENTRIES {
            set_once(
                &mut old_entries,
                parse_scalar_u32(value, "old_entries")?,
                "old_entries",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_TOMBS {
            set_once(
                &mut tombs,
                parse_scalar_u32(value, "tombs")?,
                "tombs",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_KV_SIZE {
            set_once(
                &mut kv_size,
                parse_scalar_u64(value, "kv_size")?,
                "kv_size",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_IN_USE_TOTAL_BLOB_SIZE {
            set_once(
                &mut in_use_total_blob_size,
                parse_scalar_u64(value, "in_use_total_blob_size")?,
                "in_use_total_blob_size",
                PROPERTIES_SECTION,
            )?;
        } else if key == PROP_KEY_MAX_LOCK_TS {
            let value = parse_scalar_u64(value, "max_lock_ts")?;
            return Err(RegularSstVerifyError::Unsupported {
                feature: "max_lock_ts property in a WRITE SST",
                value,
            });
        } else if key == PROP_KEY_ENCRYPTION_VER {
            let value = parse_scalar_u32(value, "encryption_ver")?;
            return Err(RegularSstVerifyError::Unsupported {
                feature: "encrypted regular SST",
                value: value as u64,
            });
        } else if key == PROP_KEY_SNAP_VERSION {
            let value = parse_scalar_u64(value, "l0_ver")?;
            return Err(RegularSstVerifyError::Unsupported {
                feature: "split-L0 snapshot version",
                value,
            });
        } else {
            return Err(corruption(
                PROPERTIES_SECTION,
                format!("unknown property key {}", summarize_bytes(key)),
            ));
        }
    }

    Ok(ParsedProperties {
        smallest: required_property(smallest, "smallest")?,
        biggest: required_property(biggest, "biggest")?,
        max_ts: required_property(max_ts, "max_ts")?,
        entries: required_property(entries, "entries")?,
        old_entries: required_property(old_entries, "old_entries")?,
        tombs: required_property(tombs, "tombs")?,
        kv_size: required_property(kv_size, "kv_size")?,
        in_use_total_blob_size: required_property(
            in_use_total_blob_size,
            "in_use_total_blob_size",
        )?,
    })
}

fn set_once<T>(
    slot: &mut Option<T>,
    value: T,
    name: &'static str,
    section: &'static str,
) -> Result<(), RegularSstVerifyError> {
    if slot.replace(value).is_some() {
        return Err(corruption(section, format!("duplicate {name} property")));
    }
    Ok(())
}

fn required_property<T>(value: Option<T>, name: &'static str) -> Result<T, RegularSstVerifyError> {
    value.ok_or_else(|| corruption(PROPERTIES_SECTION, format!("missing {name} property")))
}

fn parse_scalar_u32(value: &[u8], name: &'static str) -> Result<u32, RegularSstVerifyError> {
    if value.len() != size_of::<u32>() {
        return Err(corruption(
            PROPERTIES_SECTION,
            format!("{name} must contain exactly 4 bytes"),
        ));
    }
    Ok(LittleEndian::read_u32(value))
}

fn parse_scalar_u64(value: &[u8], name: &'static str) -> Result<u64, RegularSstVerifyError> {
    if value.len() != size_of::<u64>() {
        return Err(corruption(
            PROPERTIES_SECTION,
            format!("{name} must contain exactly 8 bytes"),
        ));
    }
    Ok(LittleEndian::read_u64(value))
}

#[derive(Debug)]
struct ParsedBlockAddress {
    curr_off: usize,
}

#[derive(Debug)]
struct IndexedBlock {
    key_suffix: Range<usize>,
    address: ParsedBlockAddress,
}

#[derive(Debug)]
struct ParsedIndex {
    blocks: Vec<IndexedBlock>,
    common_prefix: Bytes,
    block_key_suffixes: Bytes,
    data_range: Range<usize>,
    data_section: &'static str,
}

impl ParsedIndex {
    fn block_first_key_matches(&self, block_index: usize, key: &[u8]) -> bool {
        let Some(block) = self.blocks.get(block_index) else {
            return false;
        };
        let Some(suffix) = self.block_key_suffixes.get(block.key_suffix.clone()) else {
            return false;
        };
        let Some(expected_len) = self.common_prefix.len().checked_add(suffix.len()) else {
            return false;
        };
        key.len() == expected_len
            && key.get(..self.common_prefix.len()) == Some(self.common_prefix.as_ref())
            && key.get(self.common_prefix.len()..) == Some(suffix)
    }
}

fn parse_index(
    file: &dyn File,
    index_range: Range<usize>,
    data_range: Range<usize>,
    index_section: &'static str,
    checksum_type: ChecksumType,
    expected_file_id: u64,
    allow_empty: bool,
) -> Result<ParsedIndex, RegularSstVerifyError> {
    let data = read_exact(file, index_range, index_section)?;
    verify_checksum(&data, checksum_type, index_section)?;
    let mut cursor = CheckedCursor::new(&data[CHECKSUM_LEN..], index_section);
    let format = cursor.read_u32()?;
    if format != INDEX_FORMAT_V1 {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "index format",
            value: format as u64,
        });
    }
    let num_blocks = cursor.read_u32()? as usize;
    if !allow_empty && num_blocks == 0 {
        return Err(corruption(index_section, "current index has no blocks"));
    }

    let offsets_len = num_blocks
        .checked_mul(size_of::<u32>())
        .ok_or_else(|| corruption(index_section, "block-key offset size overflow"))?;
    let addresses_len = num_blocks
        .checked_mul(BLOCK_ADDR_SIZE)
        .ok_or_else(|| corruption(index_section, "block-address size overflow"))?;
    let fixed_tail = offsets_len
        .checked_add(addresses_len)
        .and_then(|len| len.checked_add(size_of::<u16>() + size_of::<u32>()))
        .ok_or_else(|| corruption(index_section, "index header size overflow"))?;
    if fixed_tail > cursor.remaining() {
        return Err(corruption(
            index_section,
            "declared block count exceeds the index section",
        ));
    }

    let mut key_offsets = try_vec_with_capacity(num_blocks, "index key offsets")?;
    for _ in 0..num_blocks {
        key_offsets.push(cursor.read_u32()? as usize);
    }

    let mut addresses = try_vec_with_capacity(num_blocks, "index block addresses")?;
    for _ in 0..num_blocks {
        let origin_fid = cursor.read_u64()?;
        let origin_off = cursor.read_u32()? as usize;
        let curr_off = cursor.read_u32()? as usize;
        if origin_fid != expected_file_id {
            return Err(RegularSstVerifyError::IdentityMismatch {
                field: "origin_fid",
                expected: expected_file_id,
                actual: origin_fid,
            });
        }
        if origin_off != curr_off {
            return Err(RegularSstVerifyError::IdentityMismatch {
                field: "origin_off",
                expected: curr_off as u64,
                actual: origin_off as u64,
            });
        }
        addresses.push(ParsedBlockAddress { curr_off });
    }

    let common_prefix_len = cursor.read_u16()? as usize;
    let common_prefix_start = CHECKSUM_LEN + cursor.position();
    cursor.take(common_prefix_len)?;
    let common_prefix_end = CHECKSUM_LEN + cursor.position();
    let block_keys_len = cursor.read_u32()? as usize;
    let block_keys_start = CHECKSUM_LEN + cursor.position();
    cursor.take(block_keys_len)?;
    let block_keys_end = CHECKSUM_LEN + cursor.position();
    cursor.finish()?;
    let common_prefix = data.slice(common_prefix_start..common_prefix_end);
    let block_key_suffixes = data.slice(block_keys_start..block_keys_end);

    if num_blocks == 0 {
        if common_prefix_len != 0 || block_keys_len != 0 {
            return Err(corruption(
                index_section,
                "empty index contains block-key data",
            ));
        }
        if !data_range.is_empty() {
            return Err(corruption(
                index_section,
                "empty index does not cover its non-empty data section",
            ));
        }
        return Ok(ParsedIndex {
            blocks: Vec::new(),
            common_prefix,
            block_key_suffixes,
            data_range,
            data_section: if index_section == INDEX_SECTION {
                DATA_SECTION
            } else {
                OLD_DATA_SECTION
            },
        });
    }

    if data_range.is_empty() {
        return Err(corruption(
            index_section,
            "non-empty index refers to an empty data section",
        ));
    }
    if key_offsets.first().copied() != Some(0) {
        return Err(corruption(
            index_section,
            "first block-key suffix offset is not zero",
        ));
    }

    let mut blocks: Vec<IndexedBlock> = try_vec_with_capacity(num_blocks, "indexed blocks")?;
    for index in 0..num_blocks {
        let start = key_offsets[index];
        let end = if index + 1 < num_blocks {
            key_offsets[index + 1]
        } else {
            block_key_suffixes.len()
        };
        let suffix = block_key_suffixes.get(start..end).ok_or_else(|| {
            corruption(
                index_section,
                format!("invalid block-key suffix range {start}..{end}"),
            )
        })?;
        if let Some(previous) = blocks.last() {
            let previous_suffix = block_key_suffixes
                .get(previous.key_suffix.clone())
                .ok_or_else(|| corruption(index_section, "invalid previous block-key range"))?;
            if previous_suffix >= suffix {
                return Err(corruption(
                    index_section,
                    "block first keys are not strictly increasing",
                ));
            }
        }
        blocks.push(IndexedBlock {
            key_suffix: start..end,
            address: ParsedBlockAddress {
                curr_off: addresses[index].curr_off,
            },
        });
    }

    validate_block_addresses(&blocks, &data_range, index_section)?;
    Ok(ParsedIndex {
        blocks,
        common_prefix,
        block_key_suffixes,
        data_range,
        data_section: if index_section == INDEX_SECTION {
            DATA_SECTION
        } else {
            OLD_DATA_SECTION
        },
    })
}

fn validate_block_addresses(
    blocks: &[IndexedBlock],
    data_range: &Range<usize>,
    section: &'static str,
) -> Result<(), RegularSstVerifyError> {
    if blocks.first().map(|block| block.address.curr_off) != Some(data_range.start) {
        return Err(corruption(
            section,
            format!(
                "first block does not start at data offset {}",
                data_range.start
            ),
        ));
    }
    for (index, block) in blocks.iter().enumerate() {
        let start = block.address.curr_off;
        let end = blocks
            .get(index + 1)
            .map_or(data_range.end, |next| next.address.curr_off);
        if start < data_range.start || start >= end || end > data_range.end {
            return Err(corruption(
                section,
                format!("invalid block range {start}..{end} in {data_range:?}"),
            ));
        }
        if end - start <= CHECKSUM_LEN {
            return Err(corruption(section, "data block has no checksum payload"));
        }
    }
    Ok(())
}

fn parse_filter(
    file: &dyn File,
    range: Range<usize>,
    checksum_type: ChecksumType,
) -> Result<Option<BinaryFuse8>, RegularSstVerifyError> {
    if range.is_empty() {
        return Ok(None);
    }
    let data = read_exact(file, range, FILTER_SECTION)?;
    verify_checksum(&data, checksum_type, FILTER_SECTION)?;
    let mut cursor = CheckedCursor::new(&data[CHECKSUM_LEN..], FILTER_SECTION);
    let filter_type = cursor.read_u32()?;
    if filter_type != AUX_INDEX_BINARY_FUSE8 {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "auxiliary index type",
            value: filter_type as u64,
        });
    }
    let payload_len = cursor.read_u32()? as usize;
    let payload_start = CHECKSUM_LEN + cursor.position();
    cursor.take(payload_len)?;
    let payload_end = CHECKSUM_LEN + cursor.position();
    cursor.finish()?;
    let payload = data.slice(payload_start..payload_end);
    validate_binary_fuse_geometry(&payload)?;
    BinaryFuse8::try_from_bytes(&payload)
        .map(Some)
        .map_err(|reason| corruption(FILTER_SECTION, reason))
}

fn validate_binary_fuse_geometry(payload: &[u8]) -> Result<(), RegularSstVerifyError> {
    if payload.len() < BINARY_FUSE_HEADER_LEN {
        return Err(corruption(
            FILTER_SECTION,
            "BinaryFuse8 payload is shorter than its header",
        ));
    }
    let segment_length = LittleEndian::read_u32(&payload[8..12]);
    let segment_length_mask = LittleEndian::read_u32(&payload[12..16]);
    let segment_count_length = LittleEndian::read_u32(&payload[16..20]);
    if segment_length < 4 || !segment_length.is_power_of_two() || segment_length > 262_144 {
        return Err(corruption(
            FILTER_SECTION,
            format!("invalid BinaryFuse8 segment length {segment_length}"),
        ));
    }
    if segment_length_mask != segment_length - 1 {
        return Err(corruption(
            FILTER_SECTION,
            "BinaryFuse8 segment mask does not match its segment length",
        ));
    }
    if segment_count_length == 0 || segment_count_length % segment_length != 0 {
        return Err(corruption(
            FILTER_SECTION,
            "invalid BinaryFuse8 segment-count length",
        ));
    }
    let expected_fingerprints = segment_count_length
        .checked_add(
            segment_length
                .checked_mul(2)
                .ok_or_else(|| corruption(FILTER_SECTION, "filter geometry overflow"))?,
        )
        .ok_or_else(|| corruption(FILTER_SECTION, "filter geometry overflow"))?
        as usize;
    let actual_fingerprints = payload.len() - BINARY_FUSE_HEADER_LEN;
    if actual_fingerprints != expected_fingerprints {
        return Err(corruption(
            FILTER_SECTION,
            format!(
                "BinaryFuse8 has {actual_fingerprints} fingerprints, expected {expected_fingerprints}"
            ),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntrySet {
    Current,
    Old,
}

struct ParsedBlock {
    data: Vec<u8>,
    entry_offsets: Vec<usize>,
    common_prefix: Range<usize>,
    entries_start: usize,
}

impl ParsedBlock {
    fn parse(data: Vec<u8>, section: &'static str) -> Result<Self, RegularSstVerifyError> {
        let mut cursor = CheckedCursor::new(&data, section);
        let format = cursor.read_u32()?;
        if format != BLOCK_FORMAT_V1 {
            return Err(RegularSstVerifyError::Unsupported {
                feature: "data block format",
                value: format as u64,
            });
        }
        let num_entries = cursor.read_u32()? as usize;
        if num_entries == 0 {
            return Err(corruption(section, "data block has no entries"));
        }
        let offsets_len = num_entries
            .checked_mul(size_of::<u32>())
            .ok_or_else(|| corruption(section, "entry-offset size overflow"))?;
        if offsets_len
            .checked_add(size_of::<u16>())
            .is_none_or(|minimum| minimum > cursor.remaining())
        {
            return Err(corruption(
                section,
                "declared entry count exceeds the decoded block",
            ));
        }
        let mut entry_offsets = try_vec_with_capacity(num_entries, "block entry offsets")?;
        for _ in 0..num_entries {
            entry_offsets.push(cursor.read_u32()? as usize);
        }
        let common_prefix_len = cursor.read_u16()? as usize;
        let common_prefix_start = cursor.position();
        cursor.take(common_prefix_len)?;
        let entries_start = cursor.position();
        let entries_len = data.len() - entries_start;
        if entry_offsets.first().copied() != Some(0) {
            return Err(corruption(section, "first entry offset is not zero"));
        }
        let mut previous = None;
        for offset in &entry_offsets {
            if *offset >= entries_len {
                return Err(corruption(
                    section,
                    format!("entry offset {offset} is outside {entries_len} entry bytes"),
                ));
            }
            if previous.is_some_and(|previous| previous >= *offset) {
                return Err(corruption(
                    section,
                    "entry offsets are not strictly increasing",
                ));
            }
            previous = Some(*offset);
        }
        Ok(Self {
            data,
            entry_offsets,
            common_prefix: common_prefix_start..entries_start,
            entries_start,
        })
    }

    fn entry_count(&self) -> usize {
        self.entry_offsets.len()
    }

    fn parse_entry(
        &self,
        index: usize,
        section: &'static str,
    ) -> Result<ParsedEntry, RegularSstVerifyError> {
        let relative_start = self.entry_offsets[index];
        let relative_end = self
            .entry_offsets
            .get(index + 1)
            .copied()
            .unwrap_or(self.data.len() - self.entries_start);
        let start = self
            .entries_start
            .checked_add(relative_start)
            .ok_or_else(|| corruption(section, "entry start overflow"))?;
        let end = self
            .entries_start
            .checked_add(relative_end)
            .ok_or_else(|| corruption(section, "entry end overflow"))?;
        let entry = self
            .data
            .get(start..end)
            .ok_or_else(|| corruption(section, "entry range is outside the decoded block"))?;
        let mut cursor = CheckedCursor::new(entry, section);
        let suffix_len = cursor.read_u16()? as usize;
        let suffix = cursor.take(suffix_len)?;
        let meta = cursor.read_u8()?;
        if meta & !SUPPORTED_VALUE_META_MASK != 0 {
            return Err(RegularSstVerifyError::Unsupported {
                feature: "reserved value metadata bits",
                value: (meta & !SUPPORTED_VALUE_META_MASK) as u64,
            });
        }
        if meta & BIT_BLOB_REF != 0 {
            return Err(RegularSstVerifyError::Unsupported {
                feature: "blob reference in inline restore SST",
                value: 1,
            });
        }
        let version = cursor.read_u64()?;
        let first_old_version = if meta & BIT_HAS_OLD_VERSION != 0 {
            Some(cursor.read_u64()?)
        } else {
            None
        };
        let user_meta_len = cursor.read_u8()? as usize;
        let user_meta = cursor.take(user_meta_len)?;
        validate_write_user_meta(user_meta, version, section)?;
        let value_len = cursor.remaining();
        if meta & BIT_DELETE != 0 && value_len != 0 {
            return Err(corruption(
                section,
                "delete-marked entry contains a non-empty value",
            ));
        }

        let common_prefix = &self.data[self.common_prefix.clone()];
        let key_len = common_prefix
            .len()
            .checked_add(suffix.len())
            .ok_or_else(|| corruption(section, "entry key length overflow"))?;
        let mut key = try_vec_with_capacity(key_len, "decoded entry key")?;
        key.extend_from_slice(common_prefix);
        key.extend_from_slice(suffix);
        Ok(ParsedEntry {
            key,
            version,
            first_old_version,
            user_meta_len,
            value_len,
        })
    }
}

fn validate_write_user_meta(
    user_meta: &[u8],
    version: u64,
    section: &'static str,
) -> Result<(), RegularSstVerifyError> {
    if user_meta.len() != USER_META_SIZE {
        return Err(corruption(
            section,
            format!(
                "WRITE user metadata has {} bytes, expected {USER_META_SIZE}",
                user_meta.len()
            ),
        ));
    }
    if user_meta[0] != USER_META_FORMAT_V1 {
        return Err(RegularSstVerifyError::Unsupported {
            feature: "WRITE user metadata format",
            value: user_meta[0] as u64,
        });
    }
    let commit_ts = LittleEndian::read_u64(&user_meta[9..]);
    if commit_ts != version {
        return Err(corruption(
            section,
            format!(
                "WRITE user metadata commit_ts {commit_ts} does not match value version {version}"
            ),
        ));
    }
    Ok(())
}

struct ParsedEntry {
    key: Vec<u8>,
    version: u64,
    first_old_version: Option<u64>,
    user_meta_len: usize,
    value_len: usize,
}

struct BlockStream<'a> {
    file: &'a dyn File,
    index: &'a ParsedIndex,
    entry_set: EntrySet,
    checksum_type: ChecksumType,
    compression_type: u8,
    max_decoded_block_bytes: usize,
    block_position: usize,
    entry_position: usize,
    block: Option<ParsedBlock>,
    previous_key: Option<Vec<u8>>,
}

impl<'a> BlockStream<'a> {
    fn new(
        file: &'a dyn File,
        index: &'a ParsedIndex,
        entry_set: EntrySet,
        checksum_type: ChecksumType,
        compression_type: u8,
        max_decoded_block_bytes: usize,
    ) -> Self {
        Self {
            file,
            index,
            entry_set,
            checksum_type,
            compression_type,
            max_decoded_block_bytes,
            block_position: 0,
            entry_position: 0,
            block: None,
            previous_key: None,
        }
    }

    fn next_entry(&mut self) -> Result<Option<ParsedEntry>, RegularSstVerifyError> {
        if self.block.is_none() {
            if self.block_position == self.index.blocks.len() {
                return Ok(None);
            }
            let start = self.index.blocks[self.block_position].address.curr_off;
            let end = self
                .index
                .blocks
                .get(self.block_position + 1)
                .map_or(self.index.data_range.end, |next| next.address.curr_off);
            let decoded = read_decoded_block(
                self.file,
                start..end,
                self.index.data_section,
                self.checksum_type,
                self.compression_type,
                self.max_decoded_block_bytes,
            )?;
            self.block = Some(ParsedBlock::parse(decoded, self.index.data_section)?);
            self.entry_position = 0;
        }

        let block = self
            .block
            .as_ref()
            .ok_or_else(|| corruption(self.index.data_section, "missing decoded block state"))?;
        let entry_count = block.entry_count();
        let entry = block.parse_entry(self.entry_position, self.index.data_section)?;
        if self.entry_position == 0
            && !self
                .index
                .block_first_key_matches(self.block_position, &entry.key)
        {
            return Err(corruption(
                self.index.data_section,
                format!(
                    "block {} first key does not match its index",
                    self.block_position
                ),
            ));
        }
        if let Some(previous_key) = self.previous_key.as_deref() {
            let ordering = entry.key.as_slice().cmp(previous_key);
            let valid = match self.entry_set {
                EntrySet::Current => ordering == Ordering::Greater,
                EntrySet::Old => {
                    ordering != Ordering::Less
                        && !(self.entry_position == 0 && ordering == Ordering::Equal)
                }
            };
            if !valid {
                return Err(corruption(
                    self.index.data_section,
                    "entry keys violate table ordering",
                ));
            }
        }
        match self.entry_set {
            EntrySet::Current if entry.first_old_version == Some(0) => {
                return Err(corruption(
                    self.index.data_section,
                    "current entry has a zero old-version marker",
                ));
            }
            EntrySet::Old if entry.first_old_version.is_some() => {
                return Err(corruption(
                    self.index.data_section,
                    "old entry recursively advertises older versions",
                ));
            }
            _ => {}
        }
        if entry.version == 0 {
            return Err(corruption(
                self.index.data_section,
                "entry has a zero MVCC version",
            ));
        }
        self.previous_key = Some(try_copy_bytes(&entry.key, "previous decoded key")?);

        self.entry_position += 1;
        if self.entry_position == entry_count {
            self.block_position += 1;
            self.entry_position = 0;
            self.block = None;
        }
        Ok(Some(entry))
    }
}

fn read_decoded_block(
    file: &dyn File,
    range: Range<usize>,
    section: &'static str,
    checksum_type: ChecksumType,
    compression_type: u8,
    max_decoded_block_bytes: usize,
) -> Result<Vec<u8>, RegularSstVerifyError> {
    let data = read_exact(file, range, section)?;
    verify_checksum(&data, checksum_type, section)?;
    let content = &data[CHECKSUM_LEN..];
    match compression_type {
        NO_COMPRESSION => {
            enforce_decoded_limit(content.len(), max_decoded_block_bytes)?;
            try_copy_bytes(content, "decoded block")
        }
        LZ4_COMPRESSION => decompress_lz4(content, max_decoded_block_bytes, section),
        ZSTD_COMPRESSION => decompress_zstd(content, max_decoded_block_bytes, section),
        value => Err(RegularSstVerifyError::Unsupported {
            feature: "compression type",
            value: value as u64,
        }),
    }
}

fn enforce_decoded_limit(
    size: usize,
    max_decoded_block_bytes: usize,
) -> Result<(), RegularSstVerifyError> {
    if size > max_decoded_block_bytes {
        return Err(RegularSstVerifyError::LimitExceeded {
            resource: "decoded_block_bytes",
            actual: size as u64,
            limit: max_decoded_block_bytes as u64,
        });
    }
    Ok(())
}

fn decompress_lz4(
    content: &[u8],
    max_decoded_block_bytes: usize,
    section: &'static str,
) -> Result<Vec<u8>, RegularSstVerifyError> {
    let Some(length_bytes) = content.get(..size_of::<u32>()) else {
        return Err(corruption(
            section,
            "LZ4 block is missing its decoded length",
        ));
    };
    let decoded_len = LittleEndian::read_u32(length_bytes) as usize;
    enforce_decoded_limit(decoded_len, max_decoded_block_bytes)?;
    let decoded_len_i32 =
        i32::try_from(decoded_len).map_err(|_| RegularSstVerifyError::LimitExceeded {
            resource: "decoded_block_bytes",
            actual: decoded_len as u64,
            limit: i32::MAX as u64,
        })?;
    let compressed = &content[size_of::<u32>()..];
    if compressed.len() > i32::MAX as usize {
        return Err(RegularSstVerifyError::LimitExceeded {
            resource: "encoded_lz4_block_bytes",
            actual: compressed.len() as u64,
            limit: i32::MAX as u64,
        });
    }
    let mut decoded = try_zeroed_bytes(decoded_len, "decoded LZ4 block")?;
    let actual_len =
        lz4::block::decompress_to_buffer(compressed, Some(decoded_len_i32), &mut decoded)
            .map_err(|error| corruption(section, format!("invalid LZ4 block: {error}")))?;
    if actual_len != decoded_len {
        return Err(corruption(
            section,
            format!("LZ4 decoded length mismatch: expected {decoded_len}, got {actual_len}"),
        ));
    }
    Ok(decoded)
}

fn decompress_zstd(
    content: &[u8],
    max_decoded_block_bytes: usize,
    section: &'static str,
) -> Result<Vec<u8>, RegularSstVerifyError> {
    if content.is_empty() {
        return Err(corruption(section, "empty Zstd frame"));
    }
    let frame_size = unsafe {
        zstd_sys::ZSTD_findFrameCompressedSize(
            content.as_ptr() as *const libc::c_void,
            content.len(),
        )
    };
    if unsafe { zstd_sys::ZSTD_isError(frame_size) } != 0 {
        return Err(corruption(
            section,
            format!("invalid Zstd frame: {}", zstd_error_name(frame_size)),
        ));
    }
    if frame_size != content.len() {
        return Err(corruption(
            section,
            format!(
                "Zstd block contains trailing or additional frames: first frame is {frame_size} bytes, block has {}",
                content.len()
            ),
        ));
    }

    let decoded_len = unsafe {
        zstd_sys::ZSTD_getFrameContentSize(content.as_ptr() as *const libc::c_void, content.len())
    };
    if decoded_len == zstd_sys::ZSTD_CONTENTSIZE_ERROR as u64 {
        return Err(corruption(section, "invalid Zstd frame content size"));
    }
    if decoded_len == zstd_sys::ZSTD_CONTENTSIZE_UNKNOWN as u64 {
        return Err(corruption(section, "Zstd frame omits its decoded size"));
    }
    let decoded_len_usize =
        usize::try_from(decoded_len).map_err(|_| RegularSstVerifyError::LimitExceeded {
            resource: "decoded_block_bytes",
            actual: decoded_len,
            limit: usize::MAX as u64,
        })?;
    enforce_decoded_limit(decoded_len_usize, max_decoded_block_bytes)?;

    let mut decoded = try_zeroed_bytes(decoded_len_usize, "decoded Zstd block")?;
    let actual_len = unsafe {
        zstd_sys::ZSTD_decompress(
            decoded.as_mut_ptr() as *mut libc::c_void,
            decoded.len(),
            content.as_ptr() as *const libc::c_void,
            content.len(),
        )
    };
    if unsafe { zstd_sys::ZSTD_isError(actual_len) } != 0 {
        return Err(corruption(
            section,
            format!(
                "failed to decode Zstd block: {}",
                zstd_error_name(actual_len)
            ),
        ));
    }
    if actual_len != decoded_len_usize {
        return Err(corruption(
            section,
            format!("Zstd decoded length mismatch: expected {decoded_len_usize}, got {actual_len}"),
        ));
    }
    Ok(decoded)
}

fn zstd_error_name(code: usize) -> String {
    let name = unsafe { zstd_sys::ZSTD_getErrorName(code) };
    if name.is_null() {
        return "unknown Zstd error".to_owned();
    }
    unsafe { CStr::from_ptr(name) }
        .to_string_lossy()
        .into_owned()
}

struct ScanStats {
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    max_ts: u64,
    entries: u32,
    old_entries: u32,
    tombs: u32,
    kv_size: u64,
}

fn scan_entries(
    file: &dyn File,
    current_index: &ParsedIndex,
    old_index: &ParsedIndex,
    filter: Option<&BinaryFuse8>,
    checksum_type: ChecksumType,
    compression_type: u8,
    max_decoded_block_bytes: usize,
) -> Result<ScanStats, RegularSstVerifyError> {
    let mut current = BlockStream::new(
        file,
        current_index,
        EntrySet::Current,
        checksum_type,
        compression_type,
        max_decoded_block_bytes,
    );
    let mut old = BlockStream::new(
        file,
        old_index,
        EntrySet::Old,
        checksum_type,
        compression_type,
        max_decoded_block_bytes,
    );
    let mut next_old = old.next_entry()?;

    let mut smallest = None;
    let mut biggest = Vec::new();
    let mut max_ts = 0;
    let mut entries = 0u32;
    let mut old_entries = 0u32;
    let mut tombs = 0u32;
    let mut kv_size = 0u64;

    while let Some(entry) = current.next_entry()? {
        if let Some(filter) = filter {
            let hash = farmhash::fingerprint64(&entry.key);
            if !filter.contains(&hash) {
                return Err(corruption(
                    FILTER_SECTION,
                    "BinaryFuse8 has a false negative for a current key",
                ));
            }
        }
        if smallest.is_none() {
            smallest = Some(try_copy_bytes(&entry.key, "derived smallest key")?);
        }
        biggest = try_copy_bytes(&entry.key, "derived biggest key")?;
        max_ts = max_ts.max(entry.version);
        entries = entries
            .checked_add(1)
            .ok_or_else(|| corruption(DATA_SECTION, "current entry count overflow"))?;
        if entry.value_len == 0 {
            tombs = tombs
                .checked_add(1)
                .ok_or_else(|| corruption(DATA_SECTION, "tombstone count overflow"))?;
        }
        let entry_kv_size = entry
            .key
            .len()
            .checked_add(entry.user_meta_len)
            .and_then(|size| size.checked_add(entry.value_len))
            .ok_or_else(|| corruption(DATA_SECTION, "entry KV size overflow"))?;
        kv_size = kv_size
            .checked_add(entry_kv_size as u64)
            .ok_or_else(|| corruption(DATA_SECTION, "table KV size overflow"))?;

        match next_old
            .as_ref()
            .map(|old| old.key.as_slice().cmp(&entry.key))
        {
            Some(Ordering::Less) => {
                return Err(corruption(
                    OLD_DATA_SECTION,
                    "old entry has no matching current key",
                ));
            }
            Some(Ordering::Equal) => {
                let marker = entry.first_old_version.ok_or_else(|| {
                    corruption(
                        DATA_SECTION,
                        "current entry does not advertise its old entries",
                    )
                })?;
                if next_old.as_ref().map(|old| old.version) != Some(marker) {
                    return Err(corruption(
                        OLD_DATA_SECTION,
                        "current old-version marker does not match the first old entry",
                    ));
                }
                let mut previous_version = entry.version;
                loop {
                    let old_entry = next_old.take().ok_or_else(|| {
                        corruption(OLD_DATA_SECTION, "matching old entry disappeared")
                    })?;
                    if old_entry.version >= previous_version {
                        return Err(corruption(
                            OLD_DATA_SECTION,
                            format!(
                                "versions for one key are not strictly descending: {} then {}",
                                previous_version, old_entry.version
                            ),
                        ));
                    }
                    previous_version = old_entry.version;
                    old_entries = old_entries
                        .checked_add(1)
                        .ok_or_else(|| corruption(OLD_DATA_SECTION, "old entry count overflow"))?;
                    next_old = old.next_entry()?;
                    if next_old
                        .as_ref()
                        .is_none_or(|next| next.key != old_entry.key)
                    {
                        break;
                    }
                }
            }
            Some(Ordering::Greater) | None => {
                if entry.first_old_version.is_some() {
                    return Err(corruption(
                        DATA_SECTION,
                        "current entry advertises missing old entries",
                    ));
                }
            }
        }
    }
    if next_old.is_some() {
        return Err(corruption(
            OLD_DATA_SECTION,
            "old data remains after the current-key scan",
        ));
    }

    Ok(ScanStats {
        smallest: smallest.ok_or_else(|| corruption(DATA_SECTION, "SST has no current entries"))?,
        biggest,
        max_ts,
        entries,
        old_entries,
        tombs,
        kv_size,
    })
}

fn reconcile_properties(
    properties: &ParsedProperties,
    scan: &ScanStats,
) -> Result<(), RegularSstVerifyError> {
    compare_bytes_metadata("smallest", &properties.smallest, &scan.smallest)?;
    compare_bytes_metadata("biggest", &properties.biggest, &scan.biggest)?;
    compare_metadata("max_ts", properties.max_ts, scan.max_ts)?;
    compare_metadata("entries", properties.entries, scan.entries)?;
    compare_metadata("old_entries", properties.old_entries, scan.old_entries)?;
    compare_metadata("tombs", properties.tombs, scan.tombs)?;
    compare_metadata("kv_size", properties.kv_size, scan.kv_size)?;
    compare_metadata(
        "in_use_total_blob_size",
        properties.in_use_total_blob_size,
        0u64,
    )?;
    Ok(())
}

fn compare_bytes_metadata(
    field: &'static str,
    expected: &[u8],
    actual: &[u8],
) -> Result<(), RegularSstVerifyError> {
    if expected != actual {
        return Err(RegularSstVerifyError::MetadataMismatch {
            field,
            expected: summarize_bytes(expected),
            actual: summarize_bytes(actual),
        });
    }
    Ok(())
}

fn compare_metadata<T: std::fmt::Debug + PartialEq>(
    field: &'static str,
    expected: T,
    actual: T,
) -> Result<(), RegularSstVerifyError> {
    if expected != actual {
        return Err(RegularSstVerifyError::MetadataMismatch {
            field,
            expected: format!("{expected:?}"),
            actual: format!("{actual:?}"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
