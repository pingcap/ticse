// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Measures the RfEngine snapshot-baseline work shared by batch pack.
//!
//! `independent` models one ordinary pack initialization per keyspace, while
//! `batch` restores the same selected snapshot rlogs into one shared baseline.
//! WAL replay is intentionally outside this microbenchmark; in production it
//! is another whole-store pass that batch pack also performs only once.
//!
//! Fixture rlogs are produced by RfEngine compaction, wrapped in the production
//! v2/LZ4 snapshot layout, and reopened successfully before measurement. This
//! benchmark isolates the shared baseline and does not estimate end-to-end pack
//! speedup; per-keyspace KVEngine, lock resolution, flush, and manifest work is
//! deliberately excluded.

use std::{
    fs, thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, SamplingMode, Throughput};
use protobuf::Message;
use raft::eraftpb::{Entry, EntryType};
use rfengine::{
    CompressionType, MIN_EPOCH_ROTATE_LEN, RfEngine, RfEngineConfig, WriteBatch, compress_lz4,
    lightweight_restore,
};
use rfenginepb::{
    ChangeSet, KeySpaceBackupMeta, PeerMeta, RaftLogBackupFile, RaftLogFile, StoreBackupMeta,
    StoreRaftLogBackupMeta,
};
use tempfile::TempDir;
use tikv_util::config::ReadableSize;

const RLOG_BYTES_PER_KEYSPACE: usize = 4 * 1024;
const STORE_ID: u64 = 1;
const COMPACTION_TIMEOUT: Duration = Duration::from_secs(30);

struct SnapshotPeer {
    keyspace_id: u32,
    peer_id: u64,
    region_id: u64,
    entry: Entry,
    rlog: Bytes,
}

struct SnapshotFixture {
    keyspace_ids: Vec<u32>,
    snap_epoch: u32,
    snap_meta: Bytes,
    snap_rlog: Bytes,
    peers: Vec<SnapshotPeer>,
}

impl SnapshotFixture {
    fn new(keyspace_count: usize) -> Self {
        let (peers, snap_epoch) = Self::build_compacted_rlogs(keyspace_count);
        let keyspace_ids = peers
            .iter()
            .map(|peer| peer.keyspace_id)
            .collect::<Vec<_>>();

        let mut manifest = ChangeSet::default();
        manifest.set_epoch_id(snap_epoch);
        let mut rlog_data = Vec::new();
        let mut rlog_meta = StoreRaftLogBackupMeta::default();
        rlog_meta.mut_header().set_version(2);
        rlog_meta
            .mut_header()
            .set_compression_type(CompressionType::Lz4Compression.to());

        for peer in &peers {
            let mut compressed = Vec::new();
            compress_lz4(&peer.rlog, &mut compressed).unwrap();
            let start_off = rlog_data.len() as u64;
            rlog_data.extend_from_slice(&compressed);

            let mut backup_file = RaftLogBackupFile::default();
            backup_file.set_peer_id(peer.peer_id);
            backup_file.set_first_index(peer.entry.index);
            backup_file.set_last_index(peer.entry.index);
            backup_file.set_start_off(start_off);
            backup_file.set_end_off(rlog_data.len() as u64);

            let mut keyspace_meta = KeySpaceBackupMeta::default();
            keyspace_meta.set_keyspace_id(peer.keyspace_id);
            keyspace_meta.mut_files().push(backup_file);
            rlog_meta
                .mut_raft_logs()
                .insert(peer.keyspace_id, keyspace_meta);

            let mut rlog_file = RaftLogFile::default();
            rlog_file.set_first_index(peer.entry.index);
            rlog_file.set_last_index(peer.entry.index);
            rlog_file.set_last_term(peer.entry.term as u32);
            rlog_file.set_epoch_id(snap_epoch);
            let mut peer_meta = PeerMeta::default();
            peer_meta.set_peer_id(peer.peer_id);
            peer_meta.set_region_id(peer.region_id);
            peer_meta.set_keyspace_id(peer.keyspace_id);
            peer_meta.mut_files().push(rlog_file);
            manifest.mut_peers().push(peer_meta);
        }

        let mut store_meta = StoreBackupMeta::default();
        store_meta.set_manifest(manifest);
        store_meta.set_raft_meta_start_off(rlog_data.len() as u64);
        rlog_data.extend(rlog_meta.write_to_bytes().unwrap());

        let fixture = Self {
            keyspace_ids,
            snap_epoch,
            snap_meta: Bytes::from(store_meta.write_to_bytes().unwrap()),
            snap_rlog: Bytes::from(rlog_data),
            peers,
        };
        fixture.validate();
        fixture
    }

    fn build_compacted_rlogs(keyspace_count: usize) -> (Vec<SnapshotPeer>, u32) {
        let source = TempDir::new().unwrap();
        let mut config = RfEngineConfig::default();
        config.target_file_size = ReadableSize::kb(16);
        config.batch_compression_threshold = ReadableSize::gb(1);
        config.cli_mode = true;
        let engine = RfEngine::open(source.path(), &config, None, None).unwrap();

        let mut peers = Vec::with_capacity(keyspace_count);
        let mut batch = WriteBatch::new();
        for keyspace_id in 1..=keyspace_count as u32 {
            let peer_id = 1_000_000 + keyspace_id as u64;
            let region_id = 2_000_000 + keyspace_id as u64;
            let entry = make_entry(1, keyspace_id as u64, RLOG_BYTES_PER_KEYSPACE);
            batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
            peers.push(SnapshotPeer {
                keyspace_id,
                peer_id,
                region_id,
                entry,
                rlog: Bytes::new(),
            });
        }
        engine.write(batch).unwrap();
        let rlog_epoch = engine.get_epoch_offset().0;

        // Rotate the epoch containing the fixture data so production compaction
        // materializes the peer-local rlog files. The dummy peer is omitted
        // from the snapshot.
        let mut dummy_index = 0;
        while engine.get_epoch_offset().0 == rlog_epoch {
            dummy_index += 1;
            let mut batch = WriteBatch::new();
            batch.append_raft_log(
                9_000_000,
                9_000_000,
                0,
                &make_entry(dummy_index, dummy_index, 32 * 1024),
            );
            engine.write(batch).unwrap();
        }

        let wait_start = Instant::now();
        while engine.pending_compaction_wals() != 0 {
            assert!(
                wait_start.elapsed() < COMPACTION_TIMEOUT,
                "timed out waiting for fixture rlog compaction"
            );
            thread::sleep(Duration::from_millis(10));
        }
        engine.stop_worker(false);

        for peer in &mut peers {
            let path = source.path().join(format!(
                "{:016x}_{:016x}_{:016x}.rlog",
                peer.peer_id, peer.entry.index, peer.entry.index
            ));
            peer.rlog = Bytes::from(fs::read(&path).unwrap_or_else(|err| {
                panic!("failed to read compacted rlog {}: {err}", path.display())
            }));
        }
        (peers, rlog_epoch)
    }

    fn validate(&self) {
        let open_restored = |path: &std::path::Path| {
            let mut config = RfEngineConfig::default();
            config.disable_compaction = true;
            config.cli_mode = true;
            RfEngine::open(path, &config, None, None).unwrap()
        };

        let single_root = TempDir::new().unwrap();
        let selected = self.keyspace_ids[0];
        lightweight_restore(
            STORE_ID,
            Some(vec![selected]),
            single_root.path(),
            self.snap_epoch,
            self.snap_meta.clone(),
            self.snap_rlog.clone(),
            MIN_EPOCH_ROTATE_LEN,
        )
        .unwrap();

        let restored = open_restored(single_root.path());
        assert_eq!(
            restored.get_raft_entry(self.peers[0].peer_id, self.peers[0].entry.index),
            Some(self.peers[0].entry.clone())
        );
        if self.peers.len() > 1 {
            let unselected = self.peers.last().unwrap();
            assert!(
                restored
                    .get_raft_entry(unselected.peer_id, unselected.entry.index)
                    .is_none()
            );
        }
        restored.stop_worker(false);
        drop(restored);

        // Validate the multi-ID path being benchmarked so an incomplete batch
        // restore cannot appear faster by silently omitting selected entries.
        let batch_root = TempDir::new().unwrap();
        self.restore_batch(&batch_root);
        let restored = open_restored(&batch_root.path().join("batch"));
        for peer in &self.peers {
            assert_eq!(
                restored.get_raft_entry(peer.peer_id, peer.entry.index),
                Some(peer.entry.clone())
            );
        }
        restored.stop_worker(false);
    }

    fn restore_independently(&self, root: &TempDir) {
        for &keyspace_id in &self.keyspace_ids {
            lightweight_restore(
                STORE_ID,
                Some(vec![keyspace_id]),
                &root.path().join(keyspace_id.to_string()),
                self.snap_epoch,
                self.snap_meta.clone(),
                self.snap_rlog.clone(),
                MIN_EPOCH_ROTATE_LEN,
            )
            .unwrap();
        }
    }

    fn restore_batch(&self, root: &TempDir) {
        lightweight_restore(
            STORE_ID,
            Some(self.keyspace_ids.clone()),
            &root.path().join("batch"),
            self.snap_epoch,
            self.snap_meta.clone(),
            self.snap_rlog.clone(),
            MIN_EPOCH_ROTATE_LEN,
        )
        .unwrap();
    }
}

fn make_entry(index: u64, seed: u64, payload_len: usize) -> Entry {
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut payload = Vec::with_capacity(payload_len);
    for _ in 0..payload_len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        payload.push(state as u8);
    }

    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_index(index);
    entry.set_term(1);
    entry.set_data(payload.into());
    entry
}

fn bench_restore(
    bencher: &mut criterion::Bencher<'_>,
    fixture: &SnapshotFixture,
    restore: fn(&SnapshotFixture, &TempDir),
) {
    bencher.iter_custom(|iterations| {
        let mut measured = Duration::ZERO;
        for _ in 0..iterations {
            let root = TempDir::new().unwrap();
            let start = Instant::now();
            restore(fixture, &root);
            measured += start.elapsed();
            drop(root);
        }
        measured
    });
}

fn main() {
    let mut criterion = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3))
        .configure_from_args();
    let mut group = criterion.benchmark_group("batch_pack_rfengine_snapshot_baseline");
    group.sampling_mode(SamplingMode::Flat);

    for keyspace_count in [1, 16, 256, 1024] {
        let fixture = SnapshotFixture::new(keyspace_count);
        group.throughput(Throughput::Elements(keyspace_count as u64));
        group.bench_with_input(
            BenchmarkId::new("independent", keyspace_count),
            &fixture,
            |bencher, fixture| {
                bench_restore(bencher, fixture, SnapshotFixture::restore_independently)
            },
        );
        group.bench_with_input(
            BenchmarkId::new("batch", keyspace_count),
            &fixture,
            |bencher, fixture| bench_restore(bencher, fixture, SnapshotFixture::restore_batch),
        );
    }
    group.finish();
    criterion.final_summary();
}
