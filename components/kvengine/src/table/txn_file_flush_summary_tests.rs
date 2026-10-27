// Copyright 2026 PingCAP, Inc.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cloud_encryption::ToEncryptionState;

use super::*;
use crate::{
    GLOBAL_SHARD_END_KEY,
    flush_debt::NormalFlushDebt,
    table::{SnapVersion, file::InMemFile, memtable::CfTable},
    tests::generate_encryption_key,
};

fn build_bytes(
    id: u64,
    format: u16,
    encryption_key: Option<EncryptionKey>,
) -> (Vec<u8>, Vec<Vec<u8>>) {
    let mut builder = TxnChunkBuilder::new(id, 256, encryption_key, format);
    let mut keys = Vec::new();
    let ops = [OP_PUT, OP_DELETE, OP_LOCK, OP_INSERT, OP_CHECK_NOT_EXIST];
    let actions = [
        PessimisticAction::SkipCheck,
        PessimisticAction::DoCheck,
        PessimisticAction::DoConstraintCheck,
    ];
    for row in 0..17 {
        let key = format!("shared-{}-{row:04}", "p".repeat(80)).into_bytes();
        builder.add_entry(
            InnerKey::from_inner_buf(&key),
            ops[row % ops.len()],
            actions[row % actions.len()],
            &[b'v'; 32],
        );
        keys.push(key);
    }
    let mut data = Vec::new();
    builder.finish(&mut data);
    (data, keys)
}

fn file(chunks: Vec<TxnChunk>) -> TxnFile {
    TxnFile::new(
        TxnFileId::new(1, 1, 10),
        chunks,
        TxnCtx::new(
            Bytes::new(),
            Bytes::new(),
            10,
            InnerKey::from_inner_buf(b""),
            InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY),
        ),
    )
    .unwrap()
}

fn chunk(data: Vec<u8>, id: u64) -> TxnChunk {
    TxnChunk::new(
        Arc::new(InMemFile::new(id, data.into())),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

#[test]
fn test_txn_flush_summary_counts_full_keys_all_operations_and_cached_range_views() {
    for format in [TXN_FILE_FORMAT_V1, TXN_FILE_FORMAT_V2] {
        let (data, keys) = build_bytes(1, format, None);
        let chunk = chunk(data.clone(), 1);
        assert!(chunk.index.num_blocks > 1);
        let txn = file(vec![chunk.clone()]);
        assert_eq!(txn.flush_summary().unwrap(), None);
        let summary = txn.prepare_flush_summary().unwrap();
        assert_eq!(summary.rows(), keys.len() as u64);
        assert_eq!(
            summary.full_inner_key_bytes(),
            keys.iter().map(|key| key.len() as u64).sum::<u64>()
        );
        assert_eq!(txn.clone().flush_summary().unwrap(), Some(summary));
        let range_view = TxnFile::new(
            txn.id(),
            vec![chunk],
            TxnCtx::new(
                Bytes::new(),
                Bytes::new(),
                11,
                InnerKey::from_inner_buf(&keys[4]),
                InnerKey::from_inner_buf(&keys[7]),
            ),
        )
        .unwrap();
        // Cache whole chunks, including ignored ops and out-of-range keys;
        // filtering/deduplication can only reduce real flush output.
        assert_eq!(range_view.flush_summary().unwrap(), Some(summary));
        assert_eq!(
            file(vec![self::chunk(data, 1)]).flush_summary().unwrap(),
            None
        );
    }
    let empty = file(vec![]);
    assert_eq!(empty.flush_summary().unwrap(), None);
    assert_eq!(
        empty.prepare_flush_summary().unwrap(),
        TxnFileFlushSummary::default()
    );
    assert_eq!(
        empty.flush_summary().unwrap(),
        Some(TxnFileFlushSummary::default())
    );
}

struct ControlledFile {
    inner: InMemFile,
    reject_reads: AtomicBool,
    reads: AtomicUsize,
    local: bool,
}

#[async_trait::async_trait]
impl File for ControlledFile {
    fn id(&self) -> u64 {
        self.inner.id()
    }

    fn size(&self) -> u64 {
        self.inner.size()
    }

    fn is_sync(&self) -> bool {
        self.local
    }

    fn read(&self, offset: u64, length: usize) -> Result<Bytes> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.reject_reads.load(Ordering::Relaxed) {
            return Err(Error::Io("injected txn-file read failure".to_owned()));
        }
        self.inner.read(offset, length)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        buf.copy_from_slice(&self.read(offset, buf.len())?);
        Ok(())
    }

    fn mmap(&self) -> Result<crate::table::file::MmapData> {
        self.inner.mmap()
    }

    fn mmap2(&self) -> Result<Bytes> {
        self.inner.mmap2()
    }

    async fn mmap_range(
        &self,
        offset: u64,
        length: usize,
    ) -> Result<(Bytes, crate::table::file::FileMmapGuard)> {
        self.inner.mmap_range(offset, length).await
    }

    fn storage_class(&self) -> schema::schema::StorageClass {
        self.inner.storage_class()
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

#[test]
fn test_txn_flush_summary_failed_io_is_retryable_and_cache_lookup_never_reads() {
    let (data, _) = build_bytes(2, TXN_FILE_FORMAT_V2, None);
    let controlled = Arc::new(ControlledFile {
        inner: InMemFile::new(2, data.into()),
        reject_reads: AtomicBool::new(false),
        reads: AtomicUsize::new(0),
        local: true,
    });
    let chunk = TxnChunk::new(
        controlled.clone(),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let txn = file(vec![chunk.clone()]);
    let memtable = CfTable::new().add_write_cf_txn_files(std::slice::from_ref(&txn));
    memtable.set_snap_version(SnapVersion::from(8));
    memtable.seal();
    controlled.reject_reads.store(true, Ordering::Relaxed);
    let reads = controlled.reads.load(Ordering::Relaxed);
    assert_eq!(txn.flush_summary().unwrap(), None);
    NormalFlushDebt::capture_immutable(&memtable).unwrap_err();
    assert_eq!(controlled.reads.load(Ordering::Relaxed), reads);
    txn.prepare_flush_summary().unwrap_err();
    assert!(chunk.flush_summary.get().is_none());
    assert_eq!(txn.flush_summary().unwrap(), None);
    controlled.reject_reads.store(false, Ordering::Relaxed);
    let summary = txn.prepare_flush_summary().unwrap();
    controlled.reject_reads.store(true, Ordering::Relaxed);
    let reads = controlled.reads.load(Ordering::Relaxed);
    assert_eq!(txn.flush_summary().unwrap(), Some(summary));
    assert_eq!(txn.prepare_flush_summary().unwrap(), summary);
    let debt = NormalFlushDebt::capture_immutable(&memtable).unwrap();
    assert_eq!(debt.l0_files, summary.rows() + 1);
    assert_eq!(controlled.reads.load(Ordering::Relaxed), reads);
}

fn damage_block(mut data: Vec<u8>, original: &TxnChunk, mutate: impl FnOnce(&mut [u8])) -> Vec<u8> {
    // Corrupt the last block so a successful first block cannot publish a
    // partial chunk summary. Recompute CRC to test the structural parser.
    let pos = original.index.num_blocks - 1;
    let start = original.index.get_block_off(pos);
    let end = original.index.get_block_off(pos + 1);
    mutate(&mut data[start..end - 4]);
    let checksum =
        ChecksumType::from(original.footer.checksum_type).checksum(&data[start..end - 4]);
    data[end - 4..end].copy_from_slice(&checksum.to_le_bytes());
    data
}

#[test]
fn test_txn_flush_summary_rejects_malformed_blocks_without_publishing_partial_bounds() {
    let (data, _) = build_bytes(3, TXN_FILE_FORMAT_V2, None);
    let original = chunk(data.clone(), 3);
    let mutations: &[fn(&mut [u8])] = &[
        |block| block[..4].copy_from_slice(&u32::MAX.to_le_bytes()),
        |block| block[4..6].copy_from_slice(&u16::MAX.to_le_bytes()),
        |block| block[6..10].copy_from_slice(&1u32.to_le_bytes()),
        |block| {
            let rows = read_offset(block, 0).unwrap();
            let data_start = 6 + (rows + 1) * 4;
            block[data_start..data_start + 2].copy_from_slice(&u16::MAX.to_le_bytes());
        },
        |block| {
            let rows = read_offset(block, 0).unwrap();
            let data_start = 6 + (rows + 1) * 4;
            let suffix = read_u16(block, data_start).unwrap();
            block[data_start + 2 + suffix] = 255;
        },
        |block| {
            let rows = read_offset(block, 0).unwrap();
            let data_start = 6 + (rows + 1) * 4;
            let suffix = read_u16(block, data_start).unwrap();
            block[data_start + 3 + suffix] = 255;
        },
    ];
    for mutate in mutations {
        let damaged = chunk(damage_block(data.clone(), &original, mutate), 3);
        let txn = file(vec![damaged.clone()]);
        txn.prepare_flush_summary().unwrap_err();
        assert!(damaged.flush_summary.get().is_none());
        assert_eq!(txn.flush_summary().unwrap(), None);
    }
    let mut bad_crc = data.clone();
    bad_crc[10] ^= 1;
    let txn = file(vec![chunk(bad_crc, 3)]);
    txn.prepare_flush_summary().unwrap_err();
    assert_eq!(txn.flush_summary().unwrap(), None);
    let mut unknown_checksum = chunk(data, 3);
    Arc::get_mut(&mut unknown_checksum.inner)
        .unwrap()
        .footer
        .checksum_type = 255;
    file(vec![unknown_checksum])
        .prepare_flush_summary()
        .unwrap_err();
}

#[test]
fn test_txn_flush_summary_requires_ready_encryption_key_and_checked_aggregation() {
    let encryption_key = generate_encryption_key();
    let (data, keys) = build_bytes(4, TXN_FILE_FORMAT_V2, Some(encryption_key.clone()));
    let mut chunk = TxnChunk::new(
        Arc::new(InMemFile::new(4, data.into())),
        BlockCache::None,
        Some(&encryption_key).to_encryption_state(),
    )
    .unwrap();
    let inner = Arc::get_mut(&mut chunk.inner).unwrap();
    let ready = inner.encryption_state.clone();
    inner.encryption_state = EncryptionState::Invalid {
        keyspace_id: None,
        err: "test key unavailable".to_owned(),
    };
    // A missing key is not a zero-row summary and may be retried once ready.
    chunk.prepare_flush_summary().unwrap_err();
    assert!(chunk.flush_summary.get().is_none());
    Arc::get_mut(&mut chunk.inner).unwrap().encryption_state = ready;
    let summary = file(vec![chunk]).prepare_flush_summary().unwrap();
    assert_eq!(summary.rows(), keys.len() as u64);
    TxnFileFlushSummary {
        rows: u64::MAX,
        full_inner_key_bytes: 0,
    }
    .checked_add(TxnFileFlushSummary {
        rows: 1,
        full_inner_key_bytes: 0,
    })
    .unwrap_err();
    TxnFileFlushSummary {
        rows: 0,
        full_inner_key_bytes: u64::MAX,
    }
    .checked_add(TxnFileFlushSummary {
        rows: 0,
        full_inner_key_bytes: 1,
    })
    .unwrap_err();
}

#[test]
fn test_txn_flush_summary_refuses_nonlocal_content_without_reading() {
    let (data, _) = build_bytes(5, TXN_FILE_FORMAT_V2, None);
    let controlled = Arc::new(ControlledFile {
        inner: InMemFile::new(5, data.into()),
        reject_reads: AtomicBool::new(false),
        reads: AtomicUsize::new(0),
        local: false,
    });
    let chunk = TxnChunk::new(
        controlled.clone(),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let txn = file(vec![chunk]);
    let reads = controlled.reads.load(Ordering::Relaxed);
    txn.prepare_flush_summary().unwrap_err();
    assert_eq!(txn.flush_summary().unwrap(), None);
    assert_eq!(controlled.reads.load(Ordering::Relaxed), reads);
}

#[test]
fn test_txn_flush_summary_rejects_invalid_index_and_file_aggregation_overflow() {
    let (data, _) = build_bytes(6, TXN_FILE_FORMAT_V2, None);
    let mut malformed = chunk(data.clone(), 6);
    Arc::get_mut(&mut malformed.inner).unwrap().index.block_offs = Bytes::from_static(&[0]);
    let txn = file(vec![]);
    // Constructing a TxnFile itself uses the existing index, so exercise the
    // new scanner directly after an already-constructed chunk is damaged.
    malformed.prepare_flush_summary().unwrap_err();
    assert!(malformed.flush_summary.get().is_none());
    assert_eq!(txn.flush_summary().unwrap(), None);

    let huge = chunk(data.clone(), 6);
    huge.flush_summary
        .set(TxnFileFlushSummary {
            rows: u64::MAX,
            full_inner_key_bytes: 1,
        })
        .unwrap();
    let ordinary = chunk(data, 6);
    ordinary.prepare_flush_summary().unwrap();
    let txn = file(vec![huge, ordinary]);
    txn.prepare_flush_summary().unwrap_err();
    txn.flush_summary().unwrap_err();
    assert!(txn.inner.flush_summary.get().is_none());
}
