// Copyright 2022 PingCAP, Inc.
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

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    str::FromStr,
};

use api_version::ApiV2;
use bytes::{Buf, BufMut, BytesMut};
use clap::Args;
use kvproto::{
    metapb,
    metapb::PeerRole,
    raft_serverpb::{PeerState, RegionLocalState, StoreIdent},
};
use protobuf::Message;
use rfengine::{
    REGION_META_KEY_BYTE, RfEngine, STORE_IDENT_KEY, WriteBatch, raft_state_key, region_state_key,
};
use rfstore::store::{
    RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM, TERM_KEY, load_raft_engine_meta,
    peer_storage::{collect_prefix_regions, load_region_state},
    write_engine_meta_bytes,
};
use tikv_util::{
    codec::{bytes::decode_bytes, number::NumberEncoder},
    info,
};
#[derive(Args)]
pub struct UnsafeRecoverArgs {
    /// The main path of the raft engine.
    #[clap(long)]
    pub path: PathBuf,

    /// The sync wal dir of the raft engine.
    /// This must be set if `wal_sync_dir` is set in TiKV: the newest raft logs
    /// can be only there.
    #[clap(
        long,
        required_unless_present = "skip-wal-sync-dir",
        forbid_empty_values = true
    )]
    pub wal_sync_dir: Option<String>,

    /// Confirm that `wal_sync_dir` is not set in TiKV.
    #[clap(long, conflicts_with = "wal-sync-dir")]
    pub skip_wal_sync_dir: bool,

    /// The secondary wal dir of the raft engine.
    /// This must be set if `wal_secondary_dir` is set in TiKV: the newest raft
    /// logs can be only there.
    #[clap(
        long,
        required_unless_present = "skip-wal-secondary-dir",
        forbid_empty_values = true
    )]
    pub wal_secondary_dir: Option<String>,

    /// Confirm that `wal_secondary_dir` is not set in TiKV.
    #[clap(long, conflicts_with = "wal-secondary-dir")]
    pub skip_wal_secondary_dir: bool,

    /// Filter the region id to operate.
    #[clap(long)]
    pub region: Option<u64>,

    /// Filter the keyspace id regions to operate.
    #[clap(long)]
    pub keyspace: Option<u32>,

    /// Filter the table id regions to operate.
    #[clap(long)]
    pub table: Option<u64>,

    /// Destroy the target regions on the store.
    #[clap(long)]
    pub destroy: bool,

    /// create empty regions on the store.
    #[clap(long)]
    pub create_empty: Option<String>,

    /// Update the regions by removing the peers on the stores.
    /// Multiple stores are separated by ",".
    #[clap(long)]
    pub remove_stores: Option<String>,

    /// Commit the change.
    #[clap(long)]
    pub commit: bool,

    /// Operate on all regions.
    #[clap(long)]
    pub all: bool,
}

pub(crate) fn execute_unsafe_recover(args: UnsafeRecoverArgs) {
    let rf = open_raft_engine(&args).unwrap();
    if let Some(create_empty) = args.create_empty {
        create_empty_regions(&rf, create_empty, args.commit);
        return;
    }
    let target_regions = if let Some(region_id) = args.region {
        let region_to_peers = rf.get_region_peer_map();
        let &peer_id = region_to_peers.get(&region_id).unwrap();
        let cs = load_raft_engine_meta(&rf, peer_id).unwrap();
        let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(cs.get_snapshot().get_outer_start())
            .unwrap_or_default();
        vec![(peer_id, region_id, cs.shard_ver, keyspace_id)]
    } else if let Some(keyspace_id) = args.keyspace {
        let mut keyspace = keyspace_id.to_be_bytes();
        keyspace[0] = b'x';
        let mut prefix = keyspace.to_vec();
        if let Some(table_id) = args.table {
            prefix.put_u8(b't');
            prefix.encode_i64(table_id as i64).unwrap();
        }
        collect_prefix_regions(&rf, &prefix).unwrap()
    } else if let Some(table_id) = args.table {
        let mut prefix = vec![b't'];
        prefix.encode_i64(table_id as i64).unwrap();
        collect_prefix_regions(&rf, &prefix).unwrap()
    } else if args.all {
        collect_prefix_regions(&rf, &[]).unwrap()
    } else {
        panic!("no filter specified");
    };
    let mut wb = WriteBatch::new();
    if let Some(failed_stores_str) = args.remove_stores {
        let failed_stores: HashSet<u64> = parse_stores(&failed_stores_str);
        for (peer_id, region_id, region_version, keyspace_id) in target_regions {
            let mut region_local_state = load_region_state(&rf, peer_id, region_version).unwrap();
            let region = region_local_state.mut_region();
            let old_region = region.clone();
            region.mut_region_epoch().conf_ver += 1;
            let mut new_peers = region.get_peers().to_vec();
            new_peers.retain(|peer| !failed_stores.contains(&peer.store_id));
            region.set_peers(new_peers.into());
            let region_state_val = region_local_state.write_to_bytes().unwrap();
            let region_state_key = region_state_key(region_version);
            wb.set_state(
                peer_id,
                region_id,
                keyspace_id,
                &region_state_key,
                &region_state_val,
            );
            info!(
                "update region from {:?} to {:?}",
                old_region,
                region_local_state.get_region(),
            );
        }
    } else if args.destroy {
        for (peer_id, region_id, region_version, keyspace_id) in target_regions {
            rf.iterate_peer_states(peer_id, false, |k, _| {
                wb.set_state(peer_id, region_id, keyspace_id, k, &[]);
                true
            });
            let mut region_local_state = load_region_state(&rf, peer_id, region_version).unwrap();
            region_local_state.state = PeerState::Tombstone;
            let region_state_val = region_local_state.write_to_bytes().unwrap();
            let region_state_key = region_state_key(region_version);
            wb.set_state(
                peer_id,
                region_id,
                keyspace_id,
                &region_state_key,
                &region_state_val,
            );
            wb.truncate_raft_log(peer_id, region_id, keyspace_id, u64::MAX);
            info!("destroy region {:?}", region_local_state);
        }
    } else {
        for (peer_id, _, region_version, _) in target_regions {
            let region_local_state = load_region_state(&rf, peer_id, region_version).unwrap();
            info!("region: {:?}", region_local_state.get_region());
        }
    }
    if args.commit {
        info!("commit changes");
        rf.write(wb).unwrap();
        info!("done")
    }
}

// Opens the raft engine with the number of WAL files and the WAL directories
// that the store uses. With others, the newest raft logs can be missed, and the
// changes would be based on an old state. With a directory of another store,
// the engine would copy the raft logs of one store over those of the other,
// even without `--commit`.
fn open_raft_engine(args: &UnsafeRecoverArgs) -> rfengine::Result<RfEngine> {
    let wal_sync_dir = args.wal_sync_dir.as_deref();
    let wal_secondary_dir = args.wal_secondary_dir.as_deref();
    let mut cfg = rfengine::RfEngineConfig::default();
    cfg.lightweight_backup = false;
    cfg.epoch_rotate_len = rfengine::existing_wal_file_count(
        &args.path,
        wal_sync_dir.map(Path::new),
        wal_secondary_dir.map(Path::new),
    )?;
    rfengine::load::check_wal_dirs_of_one_store(
        &args.path,
        wal_sync_dir.map(Path::new),
        wal_secondary_dir.map(Path::new),
        cfg.epoch_rotate_len,
    )?;
    cfg.wal_sync_dir = wal_sync_dir.unwrap_or_default().to_owned();
    cfg.wal_secondary_dir = wal_secondary_dir.unwrap_or_default().to_owned();
    RfEngine::open(&args.path, &cfg, None, None)
}

fn parse_stores(stores_str: &str) -> HashSet<u64> {
    stores_str
        .split(',')
        .map(|x| u64::from_str(x).unwrap())
        .collect()
}

fn create_empty_regions(rf: &RfEngine, empty_region_file: String, commit: bool) {
    let mut store_ident = StoreIdent::new();
    let data = rf.get_state(0, STORE_IDENT_KEY).unwrap_or_default();
    store_ident.merge_from_bytes(data.chunk()).unwrap();
    let region_map = rf.get_region_peer_map();
    let mut wb = WriteBatch::new();
    let data = std::fs::read(empty_region_file.as_str()).unwrap();
    let empty_regions: Vec<EmptyRegion> = serde_json::from_slice(&data).unwrap();
    for empty_region in &empty_regions {
        let peer_id = empty_region.peer_id;
        let region_id = empty_region.region_id;
        if rf
            .get_last_state_with_prefix(peer_id, &[REGION_META_KEY_BYTE])
            .is_some()
        {
            panic!("peer conflict peer_id: {}", peer_id);
        }
        if let Some(&old_peer_id) = region_map.get(&region_id) {
            panic!("region conflict {}, on peer {}", region_id, old_peer_id);
        }
        // reference rfstore::RaftState::marshal
        let raft_state_key = raft_state_key(empty_region.epoch_ver);
        let mut raft_state_val = BytesMut::with_capacity(40);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_TERM);
        raft_state_val.put_u64_le(0);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_INDEX);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_INDEX);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_INDEX);
        wb.set_state(
            peer_id,
            region_id,
            empty_region.keyspace_id,
            raft_state_key.chunk(),
            raft_state_val.chunk(),
        );
        let region_state_key = region_state_key(empty_region.epoch_ver);
        let region = empty_region.to_region(store_ident.store_id);
        info!("create region {:?}", &region);
        let mut region_local_state = RegionLocalState::new();
        region_local_state.set_region(region);
        let region_state_val = region_local_state.write_to_bytes().unwrap();
        wb.set_state(
            peer_id,
            region_id,
            empty_region.keyspace_id,
            region_state_key.chunk(),
            &region_state_val,
        );
        let engine_meta = empty_region.to_engine_meta();
        info!("create engine meta {:?}", &engine_meta);
        let engine_meta_data = engine_meta.write_to_bytes().unwrap();
        write_engine_meta_bytes(
            &mut wb,
            peer_id,
            region_id,
            empty_region.keyspace_id,
            &engine_meta_data,
        );
    }
    if commit {
        rf.write(wb).unwrap();
    }
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
struct EmptyRegion {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub keyspace_id: u32,
    pub start_key: String,
    pub end_key: String,
    pub epoch_ver: u64,
    pub epoch_conf_ver: u64,
}

impl EmptyRegion {
    fn to_region(&self, store_id: u64) -> metapb::Region {
        let mut region = metapb::Region::new();
        region.set_id(self.region_id);
        let epoch = region.mut_region_epoch();
        epoch.set_version(self.epoch_ver);
        epoch.set_conf_ver(self.epoch_conf_ver);
        region.set_start_key(Self::encoded_key(self.start_key.as_bytes()));
        region.set_end_key(Self::encoded_key(self.end_key.as_bytes()));
        let mut peer = metapb::Peer::new();
        peer.set_id(self.peer_id);
        peer.set_store_id(store_id);
        peer.set_role(PeerRole::Voter);
        region.mut_peers().push(peer);
        region
    }

    fn to_engine_meta(&self) -> kvenginepb::ChangeSet {
        let mut cs = kvenginepb::ChangeSet::new();
        cs.set_shard_id(self.region_id);
        cs.set_shard_ver(self.epoch_ver);
        cs.set_sequence(RAFT_INIT_LOG_INDEX);
        let snap = cs.mut_snapshot();
        snap.set_outer_start(Self::raw_key(self.start_key.as_bytes()));
        snap.set_outer_end(Self::raw_key(self.end_key.as_bytes()));
        snap.set_data_sequence(RAFT_INIT_LOG_INDEX);
        let props = snap.mut_properties();
        props.set_shard_id(self.region_id);
        props.mut_keys().push(TERM_KEY.to_string());
        props
            .mut_values()
            .push(RAFT_INIT_LOG_TERM.to_le_bytes().to_vec());
        cs
    }

    fn encoded_key(str_key: &[u8]) -> Vec<u8> {
        hex::decode(str_key).unwrap()
    }

    fn raw_key(str_key: &[u8]) -> Vec<u8> {
        let encoded_key = Self::encoded_key(str_key);
        let mut slice = encoded_key.as_slice();
        decode_bytes(&mut slice, false).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use clap::Parser;

    use super::*;

    const PEER_ID: u64 = 2;
    const REGION_ID: u64 = 1;

    #[derive(Parser)]
    struct Cmd {
        #[clap(flatten)]
        args: UnsafeRecoverArgs,
    }

    fn parse(dir: &Path, more: &[&str]) -> Result<UnsafeRecoverArgs, clap::Error> {
        let mut args = vec!["unsafe-recover", "--path", dir.to_str().unwrap()];
        args.extend_from_slice(more);
        Cmd::try_parse_from(args).map(|cmd| cmd.args)
    }

    fn write_state(rf: &RfEngine, val: &[u8]) {
        let mut wb = WriteBatch::new();
        wb.set_state(PEER_ID, REGION_ID, 0, b"key", val);
        rf.write(wb).unwrap();
    }

    fn assert_refused(args: &UnsafeRecoverArgs, expected: &str) {
        match open_raft_engine(args) {
            Err(rfengine::Error::Open(msg)) => assert!(msg.contains(expected), "{}", msg),
            Err(e) => panic!("unexpected error {:?}", e),
            Ok(_) => panic!("the raft engine is opened"),
        }
    }

    #[test]
    fn test_open_store_with_more_wal_files() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let dir = tmp_dir.path();
        let sync_dir = dir.join("wal-sync");
        let sync_arg = sync_dir.to_str().unwrap();
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.target_file_size = tikv_util::config::ReadableSize::kb(128);
        cfg.wal_sync_dir = sync_arg.to_owned();
        cfg.epoch_rotate_len = 8;
        let rf = RfEngine::open(dir, &cfg, None, None).unwrap();
        write_state(&rf, b"val");
        drop(rf);

        let args = parse(
            dir,
            &["--wal-sync-dir", sync_arg, "--skip-wal-secondary-dir"],
        )
        .unwrap();
        let rf = open_raft_engine(&args).unwrap();
        assert_eq!(rf.get_state(PEER_ID, b"key").unwrap().chunk(), b"val");
        drop(rf);

        // The epoch in 4.wal is written by a newer version.
        let mut newer = fs::read(sync_dir.join("1.wal")).unwrap()[..4096].to_vec();
        newer[8..16].copy_from_slice(&3u64.to_le_bytes());
        let wal_4 = sync_dir.join("4.wal");
        let old = fs::read(&wal_4).unwrap();
        fs::write(&wal_4, &newer).unwrap();
        assert_refused(&args, wal_4.to_str().unwrap());
        fs::write(&wal_4, old).unwrap();

        // The directories do not belong together, or a file is lost.
        fs::remove_file(sync_dir.join("7.wal")).unwrap();
        assert_refused(&args, sync_arg);
        fs::write(sync_dir.join("7.wal"), b"").unwrap();
        fs::remove_file(dir.join("4.wal")).unwrap();
        assert_refused(&args, "0.wal to 3.wal");
    }

    #[test]
    fn test_open_store_with_newer_secondary_wal() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let dir = tmp_dir.path();
        let sync_dir = dir.join("wal-sync");
        let secondary_dir = dir.join("wal-secondary");
        let sync_arg = sync_dir.to_str().unwrap();
        let secondary_arg = secondary_dir.to_str().unwrap();
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.target_file_size = tikv_util::config::ReadableSize::kb(128);
        cfg.batch_compression_threshold = tikv_util::config::ReadableSize::mb(1);
        cfg.wal_sync_dir = sync_arg.to_owned();
        cfg.wal_secondary_dir = secondary_arg.to_owned();
        let rf = RfEngine::open(dir, &cfg, None, None).unwrap();
        write_state(&rf, b"old");
        drop(rf);
        let old_wals: Vec<_> = (0..cfg.epoch_rotate_len)
            .map(|i| fs::read(sync_dir.join(format!("{}.wal", i))).unwrap())
            .collect();
        let rf = RfEngine::open(dir, &cfg, None, None).unwrap();
        write_state(&rf, &[b'x'; 100 * 1024]);
        write_state(&rf, &[b'y'; 100 * 1024]);
        write_state(&rf, b"new");
        drop(rf);
        let is_written = |path: PathBuf| fs::read(path).unwrap().iter().any(|b| *b != 0);
        assert!(is_written(secondary_dir.join("2.wal")));
        // Only the secondary directory has the epochs after the first.
        for (i, wal) in old_wals.iter().enumerate() {
            fs::write(sync_dir.join(format!("{}.wal", i)), wal).unwrap();
        }
        assert!(!is_written(sync_dir.join("2.wal")));

        // The operator must say whether there is a secondary directory.
        let Err(e) = parse(dir, &["--wal-sync-dir", sync_arg]) else {
            panic!("the secondary directory is not asked for");
        };
        assert_eq!(e.kind(), clap::ErrorKind::MissingRequiredArgument);
        // A wrong directory.
        let empty_dir = dir.join("empty");
        fs::create_dir(&empty_dir).unwrap();
        let empty_arg = empty_dir.to_str().unwrap();
        let wal_args = ["--wal-sync-dir", sync_arg, "--wal-secondary-dir"];
        let args = parse(dir, &[&wal_args[..], &[empty_arg]].concat()).unwrap();
        assert_refused(&args, empty_arg);

        let args = parse(dir, &[&wal_args[..], &[secondary_arg]].concat()).unwrap();
        let rf = open_raft_engine(&args).unwrap();
        assert_eq!(rf.get_state(PEER_ID, b"key").unwrap().chunk(), b"new");
    }

    // `None` for a file that does not exist.
    fn read_wals(dir: &Path) -> Vec<Option<Vec<u8>>> {
        (0..4)
            .map(|i| fs::read(dir.join(format!("{}.wal", i))).ok())
            .collect()
    }

    // A store with the directories `wal-sync` and `wal-secondary`, and data up to
    // the epoch.
    fn create_store(dir: &Path, name: &[u8], epoch: u8) {
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.target_file_size = tikv_util::config::ReadableSize::kb(128);
        cfg.batch_compression_threshold = tikv_util::config::ReadableSize::mb(1);
        cfg.wal_sync_dir = dir.join("wal-sync").to_str().unwrap().to_owned();
        cfg.wal_secondary_dir = dir.join("wal-secondary").to_str().unwrap().to_owned();
        let rf = RfEngine::open(dir, &cfg, None, None).unwrap();
        write_state(&rf, name);
        for i in 1..=epoch {
            write_state(&rf, &[i; 100 * 1024]);
        }
        write_state(&rf, name);
    }

    #[test]
    fn test_refuse_wal_dir_of_another_store() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let store = tmp_dir.path().join("store");
        let other = tmp_dir.path().join("other");
        create_store(&store, b"store", 1);
        create_store(&other, b"other", 2);
        // The other store is ahead.
        assert!(!store.join("wal-secondary/2.wal").exists());
        assert!(other.join("wal-secondary/2.wal").exists());
        let path = |dir: &Path, name: &str| dir.join(name).to_str().unwrap().to_owned();
        let (sync, secondary) = (path(&store, "wal-sync"), path(&store, "wal-secondary"));
        let (other_sync, other_secondary) =
            (path(&other, "wal-sync"), path(&other, "wal-secondary"));
        let open_args = |sync: &str, secondary: &str| {
            let args = ["--wal-sync-dir", sync, "--wal-secondary-dir", secondary];
            parse(&store, &args).unwrap()
        };
        let dirs = [
            &store,
            &store.join("wal-sync"),
            &store.join("wal-secondary"),
        ];
        let other_dirs = [&other.join("wal-sync"), &other.join("wal-secondary")];
        let read_all = || -> Vec<_> {
            let dirs = dirs.iter().chain(&other_dirs);
            dirs.map(|dir| read_wals(dir)).collect()
        };
        let before = read_all();

        for (sync, secondary, refused) in [
            (&sync, &other_secondary, &other_secondary),
            (&other_sync, &secondary, &other_sync),
            (&other_sync, &other_secondary, &other_sync),
        ] {
            assert_refused(&open_args(sync, secondary), refused);
        }
        assert_refused(&open_args(&sync, &sync), "are the same directory");
        assert!(before == read_all());

        let rf = open_raft_engine(&open_args(&sync, &secondary)).unwrap();
        assert_eq!(rf.get_state(PEER_ID, b"key").unwrap().chunk(), b"store");
    }

    #[test]
    fn test_refuse_empty_wal_dir_args() {
        let dir = Path::new("/raft");
        let assert_error = |args: &[&str], kind| match parse(dir, args) {
            Err(e) => assert_eq!(e.kind(), kind, "{:?}", args),
            Ok(_) => panic!("{:?} are accepted", args),
        };
        let (sync, secondary) = ("--wal-sync-dir", "--wal-secondary-dir");
        let (skip_sync, skip_secondary) = ("--skip-wal-sync-dir", "--skip-wal-secondary-dir");
        for args in [[sync, "", secondary, "/b"], [sync, "/a", secondary, ""]] {
            assert_error(&args, clap::ErrorKind::EmptyValue);
        }
        assert_error(&[skip_secondary], clap::ErrorKind::MissingRequiredArgument);
        assert_error(&[skip_sync], clap::ErrorKind::MissingRequiredArgument);
        assert_error(
            &[sync, "/a", skip_sync, skip_secondary],
            clap::ErrorKind::ArgumentConflict,
        );
        let args = parse(dir, &[skip_sync, skip_secondary]).unwrap();
        assert!(args.wal_sync_dir.is_none() && args.wal_secondary_dir.is_none());
    }
}
