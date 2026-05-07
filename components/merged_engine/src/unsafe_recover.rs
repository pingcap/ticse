// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;

#[derive(Clone, Copy, Debug)]
struct UnsafeRecoverDestroyTask {
    region_id: u64,
    keyspace_id: Option<u32>,
}

impl MergedEngine {
    /// Validates that every requested region can be cleared immediately.
    ///
    /// The request must be dependency-closed over the current local replay
    /// state. Dependents that are already tombstoned are ignored.
    pub fn unsafe_recover_check_clear_regions(&self, requested_regions: &[u64]) -> Result<()> {
        if requested_regions.is_empty() {
            return Ok(());
        }

        let requested_set: HashSet<u64> = requested_regions.iter().copied().collect();
        for &region_id in requested_regions {
            let mut missing_dependents = Vec::new();
            self.raft.with_dependents(region_id, |dependents| {
                missing_dependents.extend(
                    dependents
                        .iter()
                        .copied()
                        .filter(|dependent_id| !requested_set.contains(dependent_id))
                        .filter(|dependent_id| {
                            self.raft.get_truncated_index(*dependent_id) != Some(TRUNCATE_ALL_INDEX)
                        }),
                );
            });
            if !missing_dependents.is_empty() {
                missing_dependents.sort_unstable();
                return Err(Error::Other(box_err!(
                    "region {} still has dependent regions outside request: {:?}",
                    region_id,
                    missing_dependents
                )));
            }
        }
        Ok(())
    }

    /// Clears the requested local replay regions and returns every region that
    /// was actually destroyed by the call.
    ///
    /// Requested regions are destroyed synchronously. Additional delayed
    /// tombstone parents may also be destroyed once their last dependent edge
    /// is removed.
    pub fn unsafe_recover_execute_clear_regions(
        &mut self,
        requested_regions: &[u64],
    ) -> Result<Vec<u64>> {
        if requested_regions.is_empty() {
            return Ok(Vec::new());
        }

        let mut pending = Vec::with_capacity(requested_regions.len());
        pending.extend(requested_regions.iter().copied().map(|region_id| {
            UnsafeRecoverDestroyTask {
                region_id,
                keyspace_id: None,
            }
        }));

        let mut destroyed_regions = Vec::with_capacity(requested_regions.len());
        let mut raft_wb = WriteBatch::new();
        let mut next = 0;

        // Intentionally destroy requested regions one by one in the caller-visible
        // order instead of reordering them dependents-first. An interrupted
        // admin clear is rare, and restart can rebuild the dependency edges
        // from replay/bootstrap state before apply resumes.
        while let Some(task) = pending.get(next).copied() {
            next += 1;
            let keyspace_id =
                self.unsafe_recover_take_destroy_keyspace_id(task.region_id, task.keyspace_id)?;
            let parent_id = self.unsafe_recover_parent_id(task.region_id);
            if let Some(parent_id) = parent_id {
                let remaining = self.raft.remove_dependent(parent_id, task.region_id);
                if remaining == 0 {
                    if let Some(parent_keyspace_id) = self.delay_destroy_regions.remove(&parent_id)
                    {
                        info!(
                            "unsafe_recover_execute_clear_regions: destroy delayed parent";
                            "parent_region" => parent_id,
                            "cleared_child_region" => task.region_id,
                        );
                        pending.push(UnsafeRecoverDestroyTask {
                            region_id: parent_id,
                            keyspace_id: Some(parent_keyspace_id),
                        });
                    }
                }
            }

            // Mirror the logic in `destroy_regions` for removing all state and metadata for
            // the region, except clear the region progress in additional.
            self.raft
                .iterate_peer_states(task.region_id, false, |k, _| {
                    raft_wb.set_state_bytes(
                        task.region_id,
                        task.region_id,
                        keyspace_id,
                        k.clone(),
                        Bytes::new(),
                    );
                    true
                });
            raft_wb.truncate_raft_log(
                task.region_id,
                task.region_id,
                keyspace_id,
                TRUNCATE_ALL_INDEX,
            );
            self.remove_shard(task.region_id);
            if let Some(preprocessor) = self.preprocessors.get(&task.region_id) {
                Self::notify_region_change(
                    &self.cop_host,
                    preprocessor.region(),
                    RegionChangeEvent::Destroy,
                );
                self.preprocessors.remove(&task.region_id);
            }
            self.clear_cached_bootstrap(task.region_id);
            self.pending_merge_states.remove(&task.region_id);
            if self.region_progresses.remove(&task.region_id).is_none() {
                warn!(
                    "unsafe recover clear region {} has no region progress",
                    task.region_id
                )
            }

            self.updated_regions.remove(&task.region_id);
            destroyed_regions.push(task.region_id);
        }

        self.manifest
            .update_region_progresses(&self.region_progresses);
        if !raft_wb.is_empty() {
            self.raft.write(raft_wb).expect("raft write");
        }
        self.manifest.persist().expect("persist manifest");
        Ok(destroyed_regions)
    }

    fn unsafe_recover_parent_id(&mut self, region_id: u64) -> Option<u64> {
        self.preprocessors
            .get_mut(&region_id)
            .and_then(|preprocessor| preprocessor.mut_shard_meta())
            .and_then(|meta| meta.parent.as_deref().map(|parent| parent.id))
    }

    fn unsafe_recover_take_destroy_keyspace_id(
        &mut self,
        region_id: u64,
        keyspace_id_hint: Option<u32>,
    ) -> Result<u32> {
        if let Some(keyspace_id) = keyspace_id_hint {
            return Ok(keyspace_id);
        }
        if let Some(keyspace_id) = self.delay_destroy_regions.remove(&region_id) {
            return Ok(keyspace_id);
        }
        self.region_progresses
            .get(&region_id)
            .map(|progress| progress.keyspace_id)
            .ok_or_else(|| {
                Error::Other(box_err!(
                    "unsafe recover clear region {} missing keyspace id",
                    region_id
                ))
            })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cloud_encryption::{EncryptionKeyManager, MasterKey};
    use kvengine::{
        GLOBAL_SHARD_END_KEY,
        dfs::{DFSConfig, new_dfs_from_config},
    };
    use kvenginepb::{ChangeSet, Snapshot, TxnFileRef};
    use kvproto::{
        metapb,
        raft_cmdpb::RaftCmdRequest,
        raft_serverpb::{PeerState, RegionLocalState},
    };
    use protobuf::Message;
    use rfengine::raft_state_key;
    use rfstore::store::{
        CustomBuilder, ProposalContext, RAFT_INIT_LOG_INDEX, state::RaftState, write_engine_meta,
        write_peer_state,
    };
    use security::{GetSecurityManager, SecurityConfig};
    use tempfile::TempDir;
    use tikv_util::codec::bytes::encode_bytes;
    use txn_types::LockType;

    use super::*;

    const MERGED_STORE_ID: u64 = 1024;

    #[derive(Clone, Copy)]
    struct RegionSpec {
        region_id: u64,
        region_ver: u64,
        keyspace_id: u32,
        state: PeerState,
        parent_id: Option<u64>,
    }

    struct TestEngineEnv {
        _dir: TempDir,
        engine: MergedEngine,
    }

    #[derive(Clone, Default)]
    struct RegionSeed {
        region_id: u64,
        shard_meta_sequence: Option<u64>,
        parent_shard_meta_sequence: Option<u64>,
        raft_state: Option<RaftState>,
        raft_entries: Vec<eraftpb::Entry>,
    }

    struct DummyPdClient;

    impl GetSecurityManager for DummyPdClient {}

    impl PdClient for DummyPdClient {}

    fn region_outer_start(keyspace_id: u32, region_id: u64) -> Vec<u8> {
        let mut start = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        start.extend_from_slice(&region_id.to_be_bytes());
        start
    }

    fn region_outer_end(keyspace_id: u32, region_id: u64) -> Vec<u8> {
        let mut end = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        end.extend_from_slice(&region_id.saturating_add(1).to_be_bytes());
        end
    }

    fn new_region_state(spec: RegionSpec) -> RegionLocalState {
        let mut region = metapb::Region::default();
        region.set_id(spec.region_id);
        region.set_start_key(encode_bytes(&region_outer_start(
            spec.keyspace_id,
            spec.region_id,
        )));
        region.set_end_key(encode_bytes(&region_outer_end(
            spec.keyspace_id,
            spec.region_id,
        )));
        region.mut_region_epoch().set_version(spec.region_ver);
        region.mut_region_epoch().set_conf_ver(1);
        let mut peer = metapb::Peer::default();
        peer.set_id(spec.region_id);
        peer.set_store_id(MERGED_STORE_ID);
        region.set_peers(vec![peer].into());

        let mut state = RegionLocalState::default();
        state.set_region(region);
        state.set_state(spec.state);
        state
    }

    fn new_shard_meta(region_id: u64, region_ver: u64, keyspace_id: u32) -> ShardMeta {
        let mut snap = Snapshot::default();
        snap.set_outer_start(region_outer_start(keyspace_id, region_id));
        snap.set_outer_end(region_outer_end(keyspace_id, region_id));

        let mut cs = ChangeSet::default();
        cs.set_shard_id(region_id);
        cs.set_shard_ver(region_ver);
        cs.set_sequence(RAFT_INIT_LOG_INDEX);
        cs.set_snapshot(snap);
        let mut meta = ShardMeta::new(MERGED_STORE_ID, &cs);
        meta.seq = RAFT_INIT_LOG_INDEX;
        meta.data_sequence = RAFT_INIT_LOG_INDEX;
        meta
    }

    fn new_raft_state(peer_id: u64) -> RaftState {
        new_raft_state_with_progress(
            peer_id,
            RAFT_INIT_LOG_INDEX,
            RAFT_INIT_LOG_INDEX,
            RAFT_INIT_LOG_INDEX,
        )
    }

    fn new_raft_state_with_progress(
        peer_id: u64,
        commit: u64,
        last_index: u64,
        last_preprocessed_index: u64,
    ) -> RaftState {
        let mut raft_state = RaftState::default();
        let mut hs = eraftpb::HardState::default();
        hs.set_term(7);
        hs.set_vote(peer_id);
        hs.set_commit(commit);
        raft_state.set_hard_state(&hs);
        raft_state.set_last_index(last_index);
        raft_state.set_last_preprocessed_index(last_preprocessed_index);
        raft_state
    }

    fn encode_raft_state(raft_state: &RaftState) -> Vec<u8> {
        let mut buf = Vec::with_capacity(40);
        let hs = raft_state.get_hard_state();
        buf.extend_from_slice(&raft_state.get_term().to_le_bytes());
        buf.extend_from_slice(&hs.get_vote().to_le_bytes());
        buf.extend_from_slice(&raft_state.get_commit().to_le_bytes());
        buf.extend_from_slice(&raft_state.get_last_index().to_le_bytes());
        buf.extend_from_slice(&raft_state.get_last_preprocessed_index().to_le_bytes());
        buf
    }

    fn open_test_engine(
        specs: &[RegionSpec],
        dependents: &[(u64, u64)],
        keyspaces: &[u32],
    ) -> TestEngineEnv {
        open_test_engine_with_seed(specs, dependents, keyspaces, &[])
    }

    fn open_test_engine_with_seed(
        specs: &[RegionSpec],
        dependents: &[(u64, u64)],
        keyspaces: &[u32],
        seeds: &[RegionSeed],
    ) -> TestEngineEnv {
        let dir = tempfile::Builder::new()
            .prefix("merged_engine_unsafe_recover_")
            .tempdir()
            .unwrap();
        let merged_dir = dir.path().join("merged");
        let manifest_dir = dir.path().join("manifest");
        let raft = RfEngine::open(
            merged_dir.as_path(),
            &rfengine::RfEngineConfig::default(),
            None,
            None,
        )
        .unwrap();
        raft.set_engine_id(MERGED_STORE_ID);

        for spec in specs {
            let region_state = new_region_state(*spec);
            let mut shard_meta = new_shard_meta(spec.region_id, spec.region_ver, spec.keyspace_id);
            if let Some(parent_id) = spec.parent_id {
                shard_meta.parent = Some(Box::new(new_shard_meta(parent_id, 1, spec.keyspace_id)));
            }
            let seed = seeds.iter().find(|seed| seed.region_id == spec.region_id);
            if let Some(sequence) = seed.and_then(|seed| seed.shard_meta_sequence) {
                shard_meta.seq = sequence;
                shard_meta.data_sequence = sequence;
            }
            if let Some(sequence) = seed.and_then(|seed| seed.parent_shard_meta_sequence)
                && let Some(parent) = shard_meta.parent.as_mut()
            {
                parent.seq = sequence;
                parent.data_sequence = sequence;
            }
            let raft_state = seed
                .and_then(|seed| seed.raft_state)
                .unwrap_or_else(|| new_raft_state(spec.region_id));

            let mut wb = WriteBatch::new();
            write_peer_state(
                &mut wb,
                spec.region_id,
                region_state.get_region(),
                spec.state,
                None,
            );
            write_engine_meta(&mut wb, spec.region_id, &shard_meta);
            wb.set_state(
                spec.region_id,
                spec.region_id,
                spec.keyspace_id,
                &raft_state_key(spec.region_ver),
                &encode_raft_state(&raft_state),
            );
            if let Some(seed) = seed {
                for entry in &seed.raft_entries {
                    wb.append_raft_log(spec.region_id, spec.region_id, spec.keyspace_id, entry);
                }
            }
            raft.write(wb).unwrap();
        }
        for &(parent_id, dependent_id) in dependents {
            raft.add_dependent(parent_id, dependent_id);
        }
        drop(raft);

        let mut manifest = Manifest::open(&manifest_dir).unwrap();
        manifest.update_store_progress(1, 1, 0);
        manifest.update_synced_target_ts(TimeStamp::new(1));
        for &keyspace_id in keyspaces {
            manifest.set_keyspace_states(keyspace_id, Bytes::new());
        }
        manifest.persist().unwrap();

        let ctx = MergedEngineContext {
            pd: Arc::new(DummyPdClient),
            fs: new_dfs_from_config(DFSConfig::default()),
            local_dir: dir.path().to_path_buf(),
            master_key: MasterKey::new(&[1u8; 32]),
            config: MergedEngineConfig {
                merged_store_id: MERGED_STORE_ID,
                force_ia: false,
                ..Default::default()
            },
            security_config: Arc::new(SecurityConfig::default()),
            encryption_key_manager: Arc::new(EncryptionKeyManager::new()),
            force_stop: Default::default(),
        };
        let engine = MergedEngine::new(ctx, None, MergedEngineInitOpts::default()).unwrap();
        TestEngineEnv { _dir: dir, engine }
    }

    fn build_preprocess_entry(cmd: &RaftCmdRequest) -> eraftpb::Entry {
        let mut entry = eraftpb::Entry::default();
        entry.set_entry_type(eraftpb::EntryType::EntryNormal);
        entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
        entry.set_data(cmd.write_to_bytes().unwrap().into());
        entry
    }

    fn build_switch_memtable_entry(log_index: u64) -> eraftpb::Entry {
        let mut builder = CustomBuilder::new();
        builder.set_switch_mem_table(128);
        let mut cmd = RaftCmdRequest::default();
        cmd.set_custom_request(builder.build());

        let mut entry = build_preprocess_entry(&cmd);
        entry.set_index(log_index);
        entry.set_term(1);
        entry
    }

    fn build_txn_file_ref_entry(
        log_index: u64,
        shard_ver: u64,
        start_ts: u64,
        lock_val_prefix: Vec<u8>,
        user_meta: Vec<u8>,
    ) -> eraftpb::Entry {
        let mut txn_file_ref = TxnFileRef::new();
        txn_file_ref.set_start_ts(start_ts);
        txn_file_ref.set_shard_ver(shard_ver);
        txn_file_ref.set_chunk_ids(vec![log_index]);
        txn_file_ref.set_inner_lower_bound(vec![]);
        txn_file_ref.set_inner_upper_bound(GLOBAL_SHARD_END_KEY.to_vec());
        if !lock_val_prefix.is_empty() {
            txn_file_ref.set_lock_val_prefix(lock_val_prefix);
        }
        if !user_meta.is_empty() {
            txn_file_ref.set_user_meta(user_meta);
        }

        let mut builder = CustomBuilder::new();
        builder.set_txn_file(&txn_file_ref);
        let mut cmd = RaftCmdRequest::default();
        cmd.set_custom_request(builder.build());

        let mut entry = build_preprocess_entry(&cmd);
        entry.set_index(log_index);
        entry.set_term(1);
        entry
    }

    fn make_lock_prefix(primary: Vec<u8>, start_ts: u64) -> Vec<u8> {
        let mut lock = txn_types::Lock::new(
            LockType::Put,
            primary,
            start_ts.into(),
            3_000,
            None,
            0.into(),
            100,
            (start_ts + 1).into(),
        );
        lock.is_txn_file = true;
        lock.to_bytes()
    }

    fn insert_uncommitted_entry(engine: &mut MergedEngine, region_id: u64, log_index: u64) {
        let mut entry = eraftpb::Entry::default();
        entry.set_index(log_index);
        entry.set_term(1);
        engine
            .region_progresses
            .get_mut(&region_id)
            .unwrap()
            .entries
            .insert(
                log_index,
                RaftLogOpWithCounter::from(RaftLogOp::new(&entry)),
            );
        engine
            .manifest
            .update_region_progresses(&engine.region_progresses);
    }

    #[test]
    fn test_unsafe_recover_check_clear_regions_rejects_external_dependent() {
        let mut env = open_test_engine(
            &[
                RegionSpec {
                    region_id: 10,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: None,
                },
                RegionSpec {
                    region_id: 11,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: Some(10),
                },
            ],
            &[(10, 11)],
            &[],
        );
        insert_uncommitted_entry(&mut env.engine, 10, 20);
        env.engine.updated_regions.insert(10);

        let err = env
            .engine
            .unsafe_recover_check_clear_regions(&[10])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("dependent regions outside request")
        );
        assert!(env.engine.raft.has_dependents(10));
        assert!(env.engine.updated_regions.contains(&10));
        assert_eq!(
            env.engine.region_progresses.get(&10).unwrap().entries.len(),
            1
        );
        assert_eq!(
            env.engine
                .manifest
                .uncommitted_entries
                .get_region_entries(10)
                .unwrap()
                .len(),
            1,
        );
    }

    #[test]
    fn test_unsafe_recover_check_clear_regions_accepts_dependency_closed_request() {
        let env = open_test_engine(
            &[
                RegionSpec {
                    region_id: 20,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: None,
                },
                RegionSpec {
                    region_id: 21,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: Some(20),
                },
            ],
            &[(20, 21)],
            &[],
        );
        env.engine
            .unsafe_recover_check_clear_regions(&[20, 21])
            .unwrap();
    }

    #[test]
    fn test_unsafe_recover_execute_clear_regions_removes_parent_dependency_edge() {
        let mut env = open_test_engine(
            &[
                RegionSpec {
                    region_id: 30,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: None,
                },
                RegionSpec {
                    region_id: 31,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: Some(30),
                },
            ],
            &[(30, 31)],
            &[],
        );

        let destroyed = env
            .engine
            .unsafe_recover_execute_clear_regions(&[31])
            .unwrap();
        assert_eq!(destroyed, vec![31]);
        assert!(!env.engine.raft.has_dependents(30));
        assert_eq!(
            env.engine.raft.get_truncated_index(31),
            Some(TRUNCATE_ALL_INDEX),
        );
    }

    #[test]
    fn test_unsafe_recover_execute_clear_regions_destroys_delayed_parent_only() {
        let mut env = open_test_engine(
            &[
                RegionSpec {
                    region_id: 40,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Tombstone,
                    parent_id: None,
                },
                RegionSpec {
                    region_id: 41,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: Some(40),
                },
                RegionSpec {
                    region_id: 42,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: Some(43),
                },
                RegionSpec {
                    region_id: 43,
                    region_ver: 1,
                    keyspace_id: 1,
                    state: PeerState::Normal,
                    parent_id: None,
                },
            ],
            &[(40, 41), (43, 42)],
            &[],
        );

        assert!(env.engine.delay_destroy_regions.contains_key(&40));
        assert!(!env.engine.delay_destroy_regions.contains_key(&43));

        let destroyed = env
            .engine
            .unsafe_recover_execute_clear_regions(&[41, 42])
            .unwrap();
        assert_eq!(destroyed, vec![41, 42, 40]);
        assert_eq!(
            env.engine.raft.get_truncated_index(40),
            Some(TRUNCATE_ALL_INDEX),
        );
        assert_eq!(
            env.engine.raft.get_truncated_index(42),
            Some(TRUNCATE_ALL_INDEX),
        );
        assert_ne!(
            env.engine.raft.get_truncated_index(43),
            Some(TRUNCATE_ALL_INDEX),
        );
    }

    #[test]
    fn test_unsafe_recover_execute_clear_regions_removes_replay_state_and_manifest() {
        let mut env = open_test_engine(
            &[RegionSpec {
                region_id: 50,
                region_ver: 1,
                keyspace_id: 1,
                state: PeerState::Normal,
                parent_id: None,
            }],
            &[],
            &[],
        );
        insert_uncommitted_entry(&mut env.engine, 50, 60);
        env.engine.updated_regions.insert(50);
        {
            let progress = env.engine.region_progresses.get_mut(&50).unwrap();
            progress.synced_index = 55;
            progress.commit_index = 57;
            progress.last_index = 60;
            progress.safe_target_ts = TimeStamp::new(77);
            progress.pending_targets.push_back(RegionProgressTarget {
                ts: TimeStamp::new(77),
                log_idx: 60,
            });
        }

        let destroyed = env
            .engine
            .unsafe_recover_execute_clear_regions(&[50])
            .unwrap();
        assert_eq!(destroyed, vec![50]);
        assert!(!env.engine.updated_regions.contains(&50));
        assert!(!env.engine.merged_bootstrap_exists(50));

        assert!(!env.engine.region_progresses.contains_key(&50));
        assert!(
            env.engine
                .manifest
                .uncommitted_entries
                .get_region_entries(50)
                .is_none()
        );
    }

    #[test]
    fn test_startup_recover_txn_file_locks_without_parent() {
        let region_id = 70;
        let region_ver = 1;
        let start_ts = 700;
        let log_index = RAFT_INIT_LOG_INDEX + 1;
        let expected_lock = make_lock_prefix(b"startup-primary".to_vec(), start_ts);
        let env = open_test_engine_with_seed(
            &[RegionSpec {
                region_id,
                region_ver,
                keyspace_id: 1,
                state: PeerState::Normal,
                parent_id: None,
            }],
            &[],
            &[],
            &[RegionSeed {
                region_id,
                shard_meta_sequence: Some(RAFT_INIT_LOG_INDEX),
                parent_shard_meta_sequence: None,
                raft_state: Some(new_raft_state_with_progress(
                    region_id, log_index, log_index, log_index,
                )),
                raft_entries: vec![build_txn_file_ref_entry(
                    log_index,
                    region_ver,
                    start_ts,
                    expected_lock.clone(),
                    vec![],
                )],
            }],
        );

        let locks = env
            .engine
            .preprocessors
            .get(&region_id)
            .unwrap()
            .shard_meta()
            .unwrap()
            .txn_file_locks();
        assert_eq!(locks.len(), 1);
        assert_eq!(locks.seq(), log_index);
        assert_eq!(
            locks.get_locks().get(&start_ts).unwrap().as_ref(),
            expected_lock.as_slice()
        );
    }

    #[test]
    fn test_startup_recover_txn_file_locks_with_parent() {
        let region_id = 81;
        let parent_log_index = RAFT_INIT_LOG_INDEX + 1;
        let child_data_sequence = RAFT_INIT_LOG_INDEX + 2;
        let child_log_index = RAFT_INIT_LOG_INDEX + 3;
        let child_start_ts = 810;
        let expected_child_lock = make_lock_prefix(b"child-primary".to_vec(), child_start_ts);
        let env = open_test_engine_with_seed(
            &[RegionSpec {
                region_id,
                region_ver: 1,
                keyspace_id: 1,
                state: PeerState::Normal,
                parent_id: Some(region_id),
            }],
            &[],
            &[],
            &[RegionSeed {
                region_id,
                shard_meta_sequence: Some(child_data_sequence),
                parent_shard_meta_sequence: Some(RAFT_INIT_LOG_INDEX),
                raft_state: Some(new_raft_state_with_progress(
                    region_id,
                    child_log_index,
                    child_log_index,
                    child_log_index,
                )),
                raft_entries: vec![
                    build_switch_memtable_entry(parent_log_index),
                    build_switch_memtable_entry(child_data_sequence),
                    build_txn_file_ref_entry(
                        child_log_index,
                        1,
                        child_start_ts,
                        expected_child_lock.clone(),
                        vec![],
                    ),
                ],
            }],
        );

        let locks = env
            .engine
            .preprocessors
            .get(&region_id)
            .unwrap()
            .shard_meta()
            .unwrap()
            .txn_file_locks();
        assert_eq!(locks.len(), 1);
        assert_eq!(locks.seq(), child_log_index);
        assert_eq!(
            locks.get_locks().get(&child_start_ts).unwrap().as_ref(),
            expected_child_lock.as_slice()
        );
        let lock_info = locks
            .get_lock_infos_by_start_tss(b"target-key", [child_start_ts])
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(lock_info.get_primary_lock(), b"child-primary");
        assert!(lock_info.get_is_txn_file());
        assert_eq!(
            env.engine
                .get_region_progress(region_id)
                .unwrap()
                .data_persisted_log_index(),
            parent_log_index
        );
    }
}
