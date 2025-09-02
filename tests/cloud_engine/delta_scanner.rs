// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    ops::Deref,
    time::Duration,
};

use kvengine::table::InnerKey;
use kvproto::kvrpcpb::Assertion;
use rand::{rngs::StdRng, Rng, SeedableRng};
use test_cloud_server::{
    client::{ClusterClient, TxnMutations},
    util::Mutation,
    ServerCluster,
};
use tikv::storage::txn::{CloudDeltaScanner, TxnEntry, TxnEntryScanner};
use tikv_util::config::ReadableSize;
use txn_types::{Key, Lock};

use crate::{alloc_node_id_vec, i_to_key, i_to_val};

fn wait_region_ready(cluster: &ServerCluster, _node_id: u16, region_id: u64) {
    // Force flush the region's memtable and wait until it's empty so snapshot reads
    // are stable.
    let _ = cluster.flush_memtable(region_id);
    let ok = cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(5));
    assert!(ok, "memtable not flushed for region {}", region_id);
}

const THAT_MAGIC_KEYSPACE_ID: u32 = u32::from_be_bytes(*b"\x00key");

#[derive(Default, Clone, PartialEq, Eq)]
struct EntryAgg {
    commit_vals: Vec<Vec<u8>>,
    prewrite_vals: Vec<Vec<u8>>,
}

impl std::fmt::Debug for EntryAgg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntryAgg")
            .field("commit_vals", &self.commit_vals.len())
            .field("prewrite_vals", &self.prewrite_vals.len())
            .finish()
    }
}

fn normalize_key(raw: &[u8]) -> Vec<u8> {
    // Compare on InnerKey to be robust with/without inner key offset.
    InnerKey::from_outer_key(raw).deref().to_vec()
}

fn raw_key_for_entry(entry: &TxnEntry) -> Vec<u8> {
    match entry {
        TxnEntry::Commit { .. } => entry.to_key().unwrap().into_raw().unwrap(),
        TxnEntry::Prewrite {
            lock: (raw_key, _), ..
        } => raw_key.clone(),
    }
}

fn add_entry(agg: &mut HashMap<Vec<u8>, EntryAgg>, entry: &TxnEntry) {
    let raw = raw_key_for_entry(entry);
    let key = normalize_key(&raw);
    let e = agg.entry(key).or_default();
    match entry {
        TxnEntry::Commit { .. } => {
            let (_k, v) = entry.clone().into_kvpair().unwrap();
            e.commit_vals.push(v);
        }
        TxnEntry::Prewrite {
            lock: (_raw_k, lock_bytes),
            default: (_k, v),
            ..
        } => {
            // Prefer short_value carried in the lock; fall back to the default CF payload.
            let l = Lock::parse(lock_bytes).expect("parse lock bytes");
            if let Some(sv) = l.short_value {
                e.prewrite_vals.push(sv);
            } else {
                e.prewrite_vals.push(v.clone());
            }
        }
    }
}

fn sort_agg_map(m: &mut HashMap<Vec<u8>, EntryAgg>) {
    for (_k, v) in m.iter_mut() {
        v.commit_vals.sort_unstable();
        v.prewrite_vals.sort_unstable();
    }
}

// Use rand crate with a deterministic seed for test randomization.

/// A thin wrapper over the cluster client that records the expected EntryAggs
/// while inserting key-values (commits) and issuing prewrites (uncommitted).
struct RecordingClient {
    inner: ClusterClient,
    expected: HashMap<Vec<u8>, EntryAgg>,
}

impl RecordingClient {
    fn new(inner: ClusterClient) -> Self {
        Self {
            inner,
            expected: HashMap::new(),
        }
    }

    /// Insert one committed key-value (equivalent to inner.put_kv with a single
    /// item) and record it into expected.commit_vals.
    fn put_commit(&mut self, key: Vec<u8>, val: Vec<u8>) {
        // Execute
        self.inner.put_kv(0..1, |_| key.clone(), |_| val.clone());
        // Record
        let k = normalize_key(&key);
        let e = self.expected.entry(k).or_default();
        e.commit_vals.push(val);
    }

    /// Prewrite a single Put mutation and record the value into
    /// expected.prewrite_vals.
    fn prewrite_put(&mut self, key: Vec<u8>, val: Vec<u8>) {
        let start_ts = self.inner.get_ts();
        let muts = vec![Mutation {
            key: key.clone().into(),
            value: val.clone().into(),
            op: kvproto::kvrpcpb::Op::Put,
            assertion: Assertion::None,
        }];
        self.inner
            .kv_prewrite_with_retry(
                key.clone().into(),
                None,
                TxnMutations::from_normal(muts),
                start_ts,
            )
            .expect("prewrite");
        // Record
        let k = normalize_key(&key);
        let e = self.expected.entry(k).or_default();
        e.prewrite_vals.push(val);
    }
}

impl std::ops::Deref for RecordingClient {
    type Target = ClusterClient;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl std::ops::DerefMut for RecordingClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

#[test]
fn delta_scanner_multi_versions_same_key() {
    test_util::init_log_for_test();
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf| {
        conf.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);
    });
    let client = cluster.new_client();
    let mut client = RecordingClient::new(client);
    let node_id = cluster.get_nodes()[0];

    // Pick one key and write multiple committed versions
    let k = i_to_key(100);
    for i in 0..3usize {
        let val = i_to_val(i + 1);
        client.put_commit(k.clone(), val);
    }

    let region_id = client.get_region_id(b"xkey");

    wait_region_ready(&cluster, node_id, region_id);

    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    // Scan only the target key range
    let mut upper_raw = k.clone();
    tidb_query_common::util::convert_to_prefix_next(&mut upper_raw);
    let lower = Key::from_raw(&k);
    let upper = Key::from_raw(&upper_raw);

    // Scan delta from 0 to include all versions
    let mut scanner = CloudDeltaScanner::new(snap, 0, Some(lower.clone()), Some(upper));
    scanner.init().unwrap();

    let mut actual: HashMap<Vec<u8>, EntryAgg> = HashMap::new();
    while let Some(entry) = scanner.next_entry().unwrap() {
        add_entry(&mut actual, &entry);
    }
    sort_agg_map(&mut actual);

    let _expected_raw = lower.into_raw().unwrap();
    let mut expected: HashMap<Vec<u8>, EntryAgg> = client.expected.clone();
    sort_agg_map(&mut expected);

    assert_eq!(expected, actual);
}

#[test]
fn delta_scanner_versions_and_lock_on_same_key() {
    test_util::init_log_for_test();
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf| {
        conf.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);
    });
    let client = cluster.new_client();
    let mut client = RecordingClient::new(client);
    let node_id = cluster.get_nodes()[0];

    let k = i_to_key(200);

    // Write two committed versions
    for i in 0..2usize {
        let val = i_to_val(i + 1);
        client.put_commit(k.clone(), val);
    }

    // Create an uncommitted prewrite (lock) on the same key
    client.prewrite_put(k.clone(), i_to_val(99));

    let region_id = client.get_region_id(b"xkey");
    wait_region_ready(&cluster, node_id, region_id);

    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    // Scan only the target key range
    let mut upper_raw = k.clone();
    tidb_query_common::util::convert_to_prefix_next(&mut upper_raw);
    let lower = Key::from_raw(&k);
    let upper = Key::from_raw(&upper_raw);

    let mut scanner = CloudDeltaScanner::new(snap, 0, Some(lower.clone()), Some(upper));
    scanner.init().unwrap();

    let mut actual: HashMap<Vec<u8>, EntryAgg> = HashMap::new();
    while let Some(entry) = scanner.next_entry().unwrap() {
        add_entry(&mut actual, &entry);
    }
    sort_agg_map(&mut actual);

    let _expected_raw = lower.into_raw().unwrap();
    let mut expected: HashMap<Vec<u8>, EntryAgg> = client.expected.clone();
    sort_agg_map(&mut expected);

    assert_eq!(expected, actual);
}

#[test]
fn delta_scanner_mixed_keys_committed_and_uncommitted() {
    test_util::init_log_for_test();
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf| {
        conf.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);
    });
    let client = cluster.new_client();
    let mut client = RecordingClient::new(client);
    let node_id = cluster.get_nodes()[0];

    client.split_keyspace(THAT_MAGIC_KEYSPACE_ID);

    let k1 = i_to_key(300);
    let k2 = i_to_key(301);
    let k3 = i_to_key(302);

    // k1: committed
    client.put_commit(k1.clone(), i_to_val(1));

    // k2: prewrite but not commit
    client.prewrite_put(k2.clone(), i_to_val(2));

    // k3: two committed versions
    client.put_commit(k3.clone(), i_to_val(30));
    client.put_commit(k3.clone(), i_to_val(31));

    let region_id = client.get_region_id(b"xkey");
    wait_region_ready(&cluster, node_id, region_id);

    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    // Scan only the k1..k3 range
    let mut upper_raw = k3.clone();
    tidb_query_common::util::convert_to_prefix_next(&mut upper_raw);
    let lower = Key::from_raw(&k1);
    let upper = Key::from_raw(&upper_raw);

    let mut scanner = CloudDeltaScanner::new(snap, 0, Some(lower), Some(upper));
    scanner.init().unwrap();

    let mut actual: HashMap<Vec<u8>, EntryAgg> = HashMap::new();
    while let Some(entry) = scanner.next_entry().unwrap() {
        add_entry(&mut actual, &entry);
    }
    sort_agg_map(&mut actual);

    let mut expected: HashMap<Vec<u8>, EntryAgg> = client.expected.clone();
    sort_agg_map(&mut expected);

    assert_eq!(expected, actual);
}

#[test]
fn delta_scanner_filtered_by_start_ts() {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf| {
        conf.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);
    });
    let client = cluster.new_client();
    let mut client = RecordingClient::new(client);
    let node_id = cluster.get_nodes()[0];

    let k = i_to_key(400);

    // Pre-barrier commits
    client.put_commit(k.clone(), i_to_val(1));
    client.put_commit(k.clone(), i_to_val(2));

    // Establish a barrier timestamp; entries before this should be filtered out.
    let barrier_ts = client.get_ts();

    // Post-barrier commit and a lock (prewrite)
    client.put_commit(k.clone(), i_to_val(3));
    client.prewrite_put(k.clone(), i_to_val(99));

    let region_id = client.get_region_id(b"xkey");
    wait_region_ready(&cluster, node_id, region_id);

    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();

    // Scan only the target key
    let mut upper_raw = k.clone();
    tidb_query_common::util::convert_to_prefix_next(&mut upper_raw);
    let lower = Key::from_raw(&k);
    let upper = Key::from_raw(&upper_raw);

    // Use from_ts == barrier_ts to filter out the first two commits.
    let mut scanner = CloudDeltaScanner::new(
        snap,
        barrier_ts.into_inner(),
        Some(lower.clone()),
        Some(upper),
    );
    scanner.init().unwrap();

    let mut actual: HashMap<Vec<u8>, EntryAgg> = HashMap::new();
    while let Some(entry) = scanner.next_entry().unwrap() {
        add_entry(&mut actual, &entry);
    }
    sort_agg_map(&mut actual);

    // Expected contains only the post-barrier writes: commit=3 and prewrite=99.
    let mut expected: HashMap<Vec<u8>, EntryAgg> = HashMap::new();
    let key_norm = normalize_key(&lower.into_raw().unwrap());
    let e = expected.entry(key_norm).or_default();
    e.commit_vals.push(i_to_val(3));
    e.prewrite_vals.push(i_to_val(99));
    sort_agg_map(&mut expected);

    assert_eq!(expected, actual);
}

fn randomized_writes_and_verify(key_space: usize) {
    // Separate helper so we can run multiple sizes in a single test.
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf| {
        conf.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);
    });
    let client = cluster.new_client();
    let mut client = RecordingClient::new(client);
    let node_id = cluster.get_nodes()[0];

    // Plan: perform ~1000 writes: 80% commits first, then 20% prewrites to avoid
    // conflicts from writing after placing locks.
    let total_writes = 1000usize;
    let commits = total_writes * 4 / 5; // 800
    let prewrites = total_writes - commits; // 200

    let seed: u64 = rand::random();
    println!("randomized_writes_and_verify({}, seed={})", key_space, seed);
    let mut rng = StdRng::seed_from_u64(seed);

    // Track keys used to compute scan bounds and avoid duplicate prewrite locks.
    let mut touched_keys: Vec<Vec<u8>> = Vec::with_capacity(total_writes);
    let mut prewrite_keys: HashSet<Vec<u8>> = HashSet::new();

    // First, commits.
    for i in 0..commits {
        let idx = rng.gen_range(0..key_space);
        let k = i_to_key(10_000 + idx); // offset to avoid overlap with other tests
        let v = i_to_val(10_000 + i);
        touched_keys.push(k.clone());
        client.put_commit(k, v);
    }

    // Then, prewrites on distinct keys to avoid lock conflicts.
    // Don't write too prewrite keys.
    let mut created = 0usize;
    while created < prewrites && prewrite_keys.len() < (key_space / 3 * 2) {
        let idx = rng.gen_range(0..key_space);
        let k = i_to_key(10_000 + idx);
        if prewrite_keys.insert(k.clone()) {
            let v = i_to_val(90_000 + created);
            touched_keys.push(k.clone());
            client.prewrite_put(k, v);
            created += 1;
        }
    }

    // Compute scan bounds over the touched keys.
    let mut min_key = None::<Vec<u8>>;
    let mut max_key = None::<Vec<u8>>;
    for k in &touched_keys {
        if min_key.as_ref().map_or(true, |mk| k < mk) {
            min_key = Some(k.clone());
        }
        if max_key.as_ref().map_or(true, |mk| k > mk) {
            max_key = Some(k.clone());
        }
    }
    let min_key = min_key.expect("at least one key touched");
    let mut upper_raw = max_key.expect("at least one key touched");
    tidb_query_common::util::convert_to_prefix_next(&mut upper_raw);

    let region_id = client.get_region_id(b"xkey");
    wait_region_ready(&cluster, node_id, region_id);

    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();

    let lower = Key::from_raw(&min_key);
    let upper = Key::from_raw(&upper_raw);
    let mut scanner = CloudDeltaScanner::new(snap, 0, Some(lower), Some(upper));
    scanner.init().unwrap();

    let mut actual: HashMap<Vec<u8>, EntryAgg> = HashMap::new();
    while let Some(entry) = scanner.next_entry().unwrap() {
        add_entry(&mut actual, &entry);
    }
    sort_agg_map(&mut actual);

    let mut expected: HashMap<Vec<u8>, EntryAgg> = client.expected.clone();
    sort_agg_map(&mut expected);

    assert_eq!(expected, actual);
}

#[test]
fn delta_scanner_randomized_writes_10() {
    randomized_writes_and_verify(10);
}

#[test]
fn delta_scanner_randomized_writes_1000() {
    randomized_writes_and_verify(1000);
}

#[test]
fn delta_scanner_randomized_writes_100000() {
    randomized_writes_and_verify(100000);
}
