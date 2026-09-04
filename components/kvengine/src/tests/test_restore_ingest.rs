// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fs, path::Path, sync::Arc};

use bytes::Bytes;
use cloud_encryption::EncryptionState;

use crate::{
    EngineCore, KvEngineConfig, PrepareOpts, WRITE_CF, WRITE_CF_BOTTOM_LEVEL,
    dfs::{self, Dfs, FileType, InMemFs},
    legacy_ingest::{LegacyIngestFileBuildOptions, LegacyIngestTableStream},
    limiter::DfsLoadLimiter,
    options::Options as EngineOptions,
    table::{
        self, ChecksumType, InnerKey, Value, ZSTD_COMPRESSION,
        file::InMemFile,
        sstable::{BlockCache, MAGIC_NUMBER, SsTable, TABLE_FORMAT_V1},
    },
};

const FILE_ID: u64 = 0x1020_3040;
const SHARD_ID: u64 = 1;
const SHARD_VER: u64 = 1;
const ENTRY_COUNT: usize = 64;

struct CharacterizationEntry {
    key: Vec<u8>,
    value: Vec<u8>,
    version: u64,
}

struct CharacterizationEntries {
    entries: Vec<CharacterizationEntry>,
    index: usize,
}

impl CharacterizationEntries {
    fn new() -> Self {
        let entries = (0..ENTRY_COUNT)
            .map(|index| CharacterizationEntry {
                key: format!("restore/key-{index:03}").into_bytes(),
                value: format!("restore-value-{index:03}").into_bytes(),
                version: 100 + index as u64,
            })
            .collect();
        Self { entries, index: 0 }
    }
}

impl table::Iterator for CharacterizationEntries {
    fn next(&mut self) {
        self.index += 1;
    }

    fn next_version(&mut self) -> bool {
        false
    }

    fn rewind(&mut self) {
        self.index = 0;
    }

    fn seek(&mut self, _key: InnerKey<'_>) {
        unreachable!("the legacy ingest builder does not seek its input")
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.entries[self.index].key)
    }

    fn value(&self) -> Value {
        let entry = &self.entries[self.index];
        Value::new_with_version(&entry.value, entry.version)
    }

    fn valid(&self) -> bool {
        self.index < self.entries.len()
    }
}

fn new_prepare_engine(fs: Arc<dyn Dfs>, local_dir: &Path) -> EngineCore {
    let mut options = EngineOptions::default();
    options.local_dirs = vec![local_dir.to_path_buf()];
    let config = KvEngineConfig::default();
    let dfs_load_limiter = DfsLoadLimiter::new(&config, &options);
    EngineCore::new_for_test(fs, dfs_load_limiter, Arc::new(options))
}

#[test]
fn test_characterize_regular_cse_sst_and_prepare_local_hit() {
    let mut entries = CharacterizationEntries::new();
    let expected_smallest = entries.entries.first().unwrap().key.clone();
    let expected_biggest = entries.entries.last().unwrap().key.clone();
    let expected_max_ts = entries.entries.last().unwrap().version;
    let expected_kv_size = entries
        .entries
        .iter()
        .map(|entry| entry.key.len() + entry.value.len())
        .sum::<usize>() as u64;
    let expected_rows = entries
        .entries
        .iter()
        .map(|entry| (entry.key.clone(), entry.value.clone(), entry.version))
        .collect::<Vec<_>>();

    let build_options =
        LegacyIngestFileBuildOptions::new(128, 1024 * 1024, 1, ChecksumType::Crc32c, None);
    let built = {
        let mut stream = LegacyIngestTableStream::new(&mut entries, &build_options);
        let built = stream.build_next(FILE_ID).unwrap();
        assert!(!stream.has_next());
        built
    };

    assert_eq!(built.id, FILE_ID);
    assert_eq!(built.smallest, expected_smallest);
    assert_eq!(built.biggest, expected_biggest);
    assert_eq!(built.max_ts, expected_max_ts);

    let table = SsTable::new(
        Arc::new(InMemFile::new(FILE_ID, Bytes::from(built.data.clone()))),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let footer = table.footer();

    assert_eq!(table.id(), FILE_ID);
    assert_eq!(table.size(), built.data.len() as u64);
    assert_eq!(table.smallest().to_vec(), expected_smallest);
    assert_eq!(table.biggest().to_vec(), expected_biggest);
    assert_eq!(table.meta_offset(), built.meta_offset);
    assert_eq!(table.max_ts, expected_max_ts);
    assert_eq!(table.entries, ENTRY_COUNT as u32);
    assert_eq!(table.old_entries, 0);
    assert_eq!(table.tombs, 0);
    assert_eq!(table.kv_size, expected_kv_size);
    assert_eq!(table.total_blob_size(), 0);
    assert_eq!(table.encryption_ver(), 0);
    assert!(table.snap_version.is_zero());
    assert_eq!(table.compression_type(), ZSTD_COMPRESSION);

    assert_eq!(footer.magic, MAGIC_NUMBER);
    assert_eq!(footer.table_format_version, TABLE_FORMAT_V1);
    assert_eq!(footer.compression_type, ZSTD_COMPRESSION);
    assert_eq!(footer.checksum_type, ChecksumType::Crc32c.value());
    assert!(footer.data_len() > 0);
    assert_eq!(footer.old_data_len(), 0);
    assert!(footer.index_len() > 0);
    assert!(footer.old_index_len() > 0);
    assert!(footer.aux_index_len() > 0);
    assert!(footer.properties_len(table.size() as usize) > 0);
    assert!(table.load_index(false).num_blocks() > 1);
    assert_eq!(table.load_old_index(false).num_blocks(), 0);

    let mut table_iter = table.new_iterator(false, false);
    table::Iterator::rewind(&mut *table_iter);
    let mut actual_rows = Vec::new();
    while table::Iterator::valid(&*table_iter) {
        let value = table::Iterator::value(&*table_iter);
        actual_rows.push((
            table::Iterator::key(&*table_iter).to_vec(),
            value.get_value().to_vec(),
            value.version,
        ));
        table::Iterator::next(&mut *table_iter);
    }
    assert_eq!(actual_rows, expected_rows);

    let table_create = table.to_table_create(WRITE_CF, WRITE_CF_BOTTOM_LEVEL as usize);
    assert_eq!(table_create.get_id(), FILE_ID);
    assert_eq!(table_create.get_cf(), WRITE_CF as i32);
    assert_eq!(table_create.get_level(), WRITE_CF_BOTTOM_LEVEL);
    assert_eq!(table_create.get_smallest(), expected_smallest.as_slice());
    assert_eq!(table_create.get_biggest(), expected_biggest.as_slice());
    assert_eq!(table_create.get_meta_offset(), built.meta_offset);

    let mut ingest_files = kvenginepb::IngestFiles::new();
    ingest_files.set_max_ts(expected_max_ts);
    ingest_files.mut_table_creates().push(table_create);
    let mut change_set = kvenginepb::ChangeSet::new();
    change_set.set_shard_id(SHARD_ID);
    change_set.set_shard_ver(SHARD_VER);
    change_set.set_ingest_files(ingest_files);

    let remote_fs = Arc::new(InMemFs::new());
    let dfs_options = dfs::Options::default()
        .with_type(FileType::Sst)
        .with_shard(SHARD_ID, SHARD_VER);
    assert!(
        !remote_fs
            .get_runtime()
            .block_on(remote_fs.exists(FILE_ID, dfs_options))
            .unwrap()
    );

    let local_dir = tempfile::tempdir().unwrap();
    let local_engine = new_prepare_engine(remote_fs.clone(), local_dir.path());
    let local_path = local_engine.local_sst_file_path(FILE_ID);
    fs::write(&local_path, &built.data).unwrap();

    let local_prepared = local_engine
        .prepare_change_set(change_set.clone(), PrepareOpts::default())
        .unwrap();
    let local_table = local_prepared.ln_tables.get(&FILE_ID).unwrap();
    assert_eq!(
        local_table.file().path().as_deref(),
        Some(local_path.as_path())
    );
    assert_eq!(local_table.footer(), footer);
    assert_eq!(local_table.smallest().to_vec(), expected_smallest);
    assert_eq!(local_table.biggest().to_vec(), expected_biggest);
    assert_eq!(local_table.meta_offset(), built.meta_offset);
    assert_eq!(local_table.max_ts, expected_max_ts);

    remote_fs
        .get_runtime()
        .block_on(remote_fs.create(FILE_ID, Bytes::from(built.data.clone()), dfs_options))
        .unwrap();

    let follower_dir = tempfile::tempdir().unwrap();
    let follower_engine = new_prepare_engine(remote_fs, follower_dir.path());
    let follower_path = follower_engine.local_sst_file_path(FILE_ID);
    assert!(!follower_path.exists());

    let follower_prepared = follower_engine
        .prepare_change_set(change_set, PrepareOpts::default())
        .unwrap();
    let follower_table = follower_prepared.ln_tables.get(&FILE_ID).unwrap();
    assert_eq!(
        follower_table.file().path().as_deref(),
        Some(follower_path.as_path())
    );
    assert_eq!(fs::read(&follower_path).unwrap(), built.data);
    assert_eq!(follower_table.footer(), footer);
    assert_eq!(follower_table.smallest().to_vec(), expected_smallest);
    assert_eq!(follower_table.biggest().to_vec(), expected_biggest);
    assert_eq!(follower_table.meta_offset(), built.meta_offset);
    assert_eq!(follower_table.max_ts, expected_max_ts);
}
