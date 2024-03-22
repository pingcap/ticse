// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::atomic::Ordering, time::Duration};

use rand::Rng;
use test_cloud_server::{
    client::{ClusterClient, CommitAction, MutateOptions, TxnWriteMethod},
    keyspace,
    keyspace::ClusterKeyspaceClient,
};
use tikv_util::{info, time::Instant};

use crate::{generate_random_string, i_to_key, DEFAULT_INNER_KEY_OFFSET, TXN_FILE_WRITE_COUNTER};

pub(crate) const TXN_FILE_MAX_CHUNK_SIZE: usize = 1024;

pub(crate) fn spawn_txn_file_write(
    idx: usize,
    mut client: ClusterClient,
    mut ks_client: ClusterKeyspaceClient,
    timeout: Duration,
) -> std::thread::JoinHandle<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    std::thread::spawn(move || {
        let _enter = rt.enter(); // For tikv worker client.

        // Make sure each write thread don't conflict with others.
        let begin = idx * 2000;
        let end = begin + 2000 - 10;
        let start_time = Instant::now();
        while start_time.saturating_elapsed() < timeout {
            let random = || {
                let mut rng = rand::thread_rng();
                let keyspace_id = ks_client
                    .keyspace_manager()
                    .get_zipf_random_keyspace(&mut rng);
                let table_id = ks_client
                    .keyspace_manager()
                    .get_random_available_table(keyspace_id, &mut rng);
                let i = rng.gen_range(begin..end);
                // let put_kv = rng.gen_ratio(2, 3);
                let put_kv = true;
                (keyspace_id, table_id, i, put_kv)
            };
            let (keyspace_id, table_id, i, put_kv) = random();
            let table_id = match table_id {
                Some(table_id) => table_id,
                None => continue,
            };

            {
                let lock = ks_client.keyspace_manager().get_keyspace_lock(keyspace_id);
                // TODO: use shared lock after correctness is confirmed.
                let _guard = rt.block_on(lock.mutex_lock());
                let ver = client.get_ts().into_inner();
                info!(
                    "[{}] thread txn file write on keyspace {}, ver {}",
                    idx, keyspace_id, ver
                );

                let gen_key = |i| keyspace::make_key(keyspace_id, table_id, &i_to_key(i));
                let ref_store = ks_client
                    .keyspace_manager()
                    .ref_stores()
                    .get_keyspace_ref_store(keyspace_id);
                if put_kv {
                    client
                        .try_put_kv(
                            i..(i + 10),
                            gen_key,
                            generate_random_string(format!("txnf-{}-", ver)),
                            MutateOptions {
                                commit_action: CommitAction::AsyncCommitSecondaryKeys(
                                    Duration::ZERO,
                                ),
                                write_method: TxnWriteMethod::FileBased {
                                    inner_key_off: DEFAULT_INNER_KEY_OFFSET,
                                },
                                ref_store: Some(ref_store),
                            },
                        )
                        .unwrap();
                } else {
                    client
                        .try_del_kv(
                            i..(i + 10),
                            gen_key,
                            MutateOptions {
                                commit_action: CommitAction::AsyncCommitSecondaryKeys(
                                    Duration::ZERO,
                                ),
                                write_method: TxnWriteMethod::FileBased {
                                    inner_key_off: DEFAULT_INNER_KEY_OFFSET,
                                },
                                ref_store: Some(ref_store),
                            },
                        )
                        .unwrap();
                };

                rt.block_on(ks_client.verify_keyspace_and_skip_destroyed_ranges(keyspace_id))
                    .unwrap_or_else(|err| {
                        panic!(
                            "verify_keyspace_with_ref_store (after txn-file-write): {:?}",
                            err
                        )
                    });
            }
            TXN_FILE_WRITE_COUNTER.fetch_add(10, Ordering::SeqCst);
        }
        info!("txn file write thread {} exit", idx);
    })
}
