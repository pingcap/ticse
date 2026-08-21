// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use bytes::{BufMut, Bytes};
use cloud_encryption::EncryptionKey;

use crate::{
    NUM_CFS, Result,
    table::{
        self, ChecksumType, DataBound, InnerKey, SnapVersion, ZSTD_COMPRESSION,
        sstable::MAGIC_NUMBER,
    },
};

/// Explicit format inputs for building CSE SSTs from a legacy restore entry
/// stream.
pub struct LegacyIngestFileBuildOptions {
    block_size: usize,
    max_table_size: usize,
    compression_level: i32,
    checksum_type: ChecksumType,
    encryption_key: Option<EncryptionKey>,
}

impl LegacyIngestFileBuildOptions {
    /// Creates build options without reading a live [`crate::Engine`].
    pub fn new(
        block_size: usize,
        max_table_size: usize,
        compression_level: i32,
        checksum_type: ChecksumType,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self {
            block_size,
            max_table_size,
            compression_level,
            checksum_type,
            encryption_key,
        }
    }
}

/// Physical CSE file layout selected by the caller for one completed SST range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CseSstKind {
    /// A WRITE_CF-only L0 file with the supplied shard snapshot version.
    L0 { snap_version: SnapVersion },
    /// A regular WRITE_CF SST installed at the supplied L1+ level.
    Table { level: u32 },
}

/// One completed CSE file emitted by [`build_legacy_ingest_files`].
pub struct BuiltCseSst {
    /// Target-cluster file identity used to encode and publish this file.
    pub id: u64,
    /// Complete physical file bytes, including the L0 footer when applicable.
    pub data: Bytes,
    /// Inclusive smallest inner key in this file.
    pub smallest: Vec<u8>,
    /// Inclusive biggest inner key in this file.
    pub biggest: Vec<u8>,
    /// SST metadata offset used by regular table descriptors.
    pub meta_offset: u32,
    /// Physical layout and target level selected for this file.
    pub kind: CseSstKind,
}

/// Builds CSE files from a sorted, single-version legacy restore entry stream.
///
/// File identity, target layout, and output ownership are supplied by callbacks
/// so this format boundary does not depend on a live CSE engine or a particular
/// DFS publisher. Each completed file is emitted before the next file is built.
pub fn build_legacy_ingest_files<AllocateFileId, SelectFileKind, EmitFile>(
    entries: &mut dyn table::Iterator,
    options: &LegacyIngestFileBuildOptions,
    mut allocate_file_id: AllocateFileId,
    mut select_file_kind: SelectFileKind,
    mut emit_file: EmitFile,
) -> Result<()>
where
    AllocateFileId: FnMut() -> Result<u64>,
    SelectFileKind: FnMut(DataBound<'_>) -> CseSstKind,
    EmitFile: FnMut(BuiltCseSst) -> Result<()>,
{
    let mut builder = table::sstable::Builder::new(
        0,
        options.block_size,
        ZSTD_COMPRESSION,
        options.compression_level,
        options.checksum_type,
        options.encryption_key.clone(),
    );

    // A size cut is safe because the legacy restore source contains one
    // visible version per key. File-level GC compaction relies on one key not
    // spanning two same-level output files.
    #[cfg(debug_assertions)]
    let mut prev_file_biggest: Option<Vec<u8>> = None;
    entries.rewind();
    while entries.valid() {
        let id = allocate_file_id()?;
        builder.reset(id);
        while entries.valid() {
            builder.add(entries.key(), &entries.value(), None)?;
            entries.next();
            if builder.estimated_size() > options.max_table_size || !entries.valid() {
                info!("builder estimated_size {}", builder.estimated_size());
                let mut data = Vec::with_capacity(builder.estimated_size());
                let result = builder.finish(0, &mut data)?;
                #[cfg(debug_assertions)]
                {
                    debug_assert!(
                        prev_file_biggest.as_deref() != Some(result.smallest.as_slice()),
                        "a user key's versions must not span two output SSTs"
                    );
                    prev_file_biggest = Some(result.biggest.clone());
                }
                let kind = select_file_kind(DataBound::new(
                    InnerKey::from_inner_buf(&result.smallest),
                    InnerKey::from_inner_buf(&result.biggest),
                    true,
                ));
                if let CseSstKind::L0 { snap_version } = kind {
                    let mut offsets = vec![data.len() as u32; NUM_CFS];
                    offsets[0] = 0;
                    for offset in offsets {
                        data.put_u32_le(offset);
                    }
                    data.put_u64_le(snap_version.into_inner());
                    data.put_u32_le(NUM_CFS as u32);
                    data.put_u32_le(MAGIC_NUMBER);
                }
                emit_file(BuiltCseSst {
                    id,
                    data: data.into(),
                    smallest: result.smallest,
                    biggest: result.biggest,
                    meta_offset: result.meta_offset,
                    kind,
                })?;
                break;
            }
        }
    }
    Ok(())
}
