// Copyright 2026 PingCAP, Inc.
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
    ops::Range,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use clara_fts::test_util::{PlainFtsQueryInfo, make_unscored_query};
use kvengine::table::{
    fts::{
        IntPk,
        test_util::{SchemaBuilder, encode_row_value_v2},
    },
    schema_file::Schema,
};
use kvenginepb::fts::FullTextIndexDef;
use rand::prelude::*;
use test_cloud_server::{
    ServerCluster,
    keyspace::{ClusterKeyspaceClient, make_row_key},
    must_wait, must_wait_result,
    table::TableMeta,
};
use tidb_query_datatype::{FieldTypeTp, codec::row::v2::RowSlice};
use tikv_client::TimestampExt;
use tikv_util::{info, time::Instant};
use tokio::{runtime::Runtime, sync::Mutex, task::JoinHandle};

use crate::{
    FTS_QUERY_COUNTER, gen_row_key_suffix, install_schemas, must_split_region_for_keyspace,
};

const INDEX_ID: i64 = 1;
const TEXT_COLUMN_ID: i64 = 2;
const ROW_COUNT: usize = 128;
const TERMS: &[&str] = &["alpha", "beta", "gamma", "delta", "omega"];

/// A small table with a single writer, checked against the committed RefStore.
pub struct FtsWorkload {
    keyspace_id: u32,
    schema: Schema,
    client: Mutex<ClusterKeyspaceClient>,
}

impl FtsWorkload {
    /// Flush the initial rows and require a searchable on-disk index.
    pub fn prepare(cluster: &ServerCluster, runtime: &Runtime, enable_cmek: bool) -> Arc<Self> {
        // Reserve the ID without adding it to the random restore/drop candidates.
        let keyspace_id = cluster.keyspace_manager().new_keyspace_id(1);
        let pd = cluster.get_pd_client();
        runtime.block_on(must_split_region_for_keyspace(
            &pd,
            keyspace_id,
            enable_cmek,
        ));
        let table_id = TableMeta::new(keyspace_id, true, true, Default::default()).id();
        let schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(TEXT_COLUMN_ID, FieldTypeTp::String)
            .fts_index(FullTextIndexDef {
                index_id: INDEX_ID,
                col_id: TEXT_COLUMN_ID,
                parser_type: "STANDARD_V1".to_owned(),
                ..Default::default()
            })
            .schema();
        let mut workload = Self {
            keyspace_id,
            schema,
            client: Mutex::new(runtime.block_on(cluster.new_keyspace_client())),
        };
        runtime.block_on(workload.put(0..ROW_COUNT));
        // Finish secondary commits before flushing the initial batch.
        runtime
            .block_on(workload.client.get_mut().verify_keyspace(keyspace_id))
            .unwrap();
        let key = workload.row_key(0);
        let shard_id = cluster.get_latest_shard_by_key(&key).unwrap().id;
        cluster.flush_memtable(shard_id).unwrap();
        assert!(cluster.wait_for_memtable_flushed(shard_id, Duration::from_secs(30)));

        // Empty whole-keyspace shards clear analytical metadata. Install the
        // schema only after seeding the table so the index backfills these rows.
        let fs = cluster.get_dfs().unwrap();
        fs.get_runtime().block_on(install_schemas(
            &pd,
            fs.as_ref(),
            keyspace_id,
            vec![workload.schema.clone()],
        ));

        must_wait(
            || {
                cluster.get_latest_shard(shard_id).is_some_and(|shard| {
                    shard.fts_index_ready(table_id, INDEX_ID)
                        && !shard.get_all_fts_files().is_empty()
                })
            },
            30,
            || format!("FTS index not built for keyspace {keyspace_id}, table {table_id}"),
        );
        runtime.block_on(workload.verify(cluster));
        Arc::new(workload)
    }

    fn row_key(&self, handle: usize) -> Vec<u8> {
        make_row_key(
            self.keyspace_id,
            self.schema.table_id,
            &gen_row_key_suffix(handle),
        )
    }

    async fn put(&self, range: Range<usize>) {
        self.client
            .lock()
            .await
            .keyspace_put_kv(
                self.keyspace_id,
                self.schema.table_id,
                range,
                gen_row_key_suffix,
                |_| {
                    let mut rng = thread_rng();
                    let text = format!(
                        "{} {} {}",
                        TERMS.choose(&mut rng).unwrap(),
                        TERMS.choose(&mut rng).unwrap(),
                        rng.gen::<u32>()
                    );
                    encode_row_value_v2(&self.schema, |row| row(text))
                },
            )
            .await
            .unwrap();
    }

    /// Overwrite, delete and reinsert documents while stores are restarting.
    pub fn spawn_writer(self: &Arc<Self>, timeout: Duration) -> JoinHandle<()> {
        let workload = self.clone();
        tokio::spawn(async move {
            let start = Instant::now();
            while start.saturating_elapsed() < timeout {
                let first = thread_rng().gen_range(0..=ROW_COUNT - 12);
                workload.put(first..first + 12).await;
                let first = thread_rng().gen_range(0..=ROW_COUNT - 4);
                workload
                    .client
                    .lock()
                    .await
                    .keyspace_del_kv(
                        workload.keyspace_id,
                        workload.schema.table_id,
                        first..first + 4,
                        gen_row_key_suffix,
                    )
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    }

    /// Check the complete, unranked result including duplicate and stale hits.
    pub async fn verify(&self, cluster: &ServerCluster) {
        // The transaction client commits secondary keys asynchronously. Resolve
        // their locks with a scan before reading the engine directly, keeping the
        // writer paused until the timestamp and reference agree.
        let (read_ts, reference) = {
            let mut client = self.client.lock().await;
            client.verify_keyspace(self.keyspace_id).await.unwrap();
            let read_ts = client.current_timestamp().await.unwrap().version();
            (
                read_ts,
                client
                    .keyspace_manager()
                    .ref_stores()
                    .dump(self.keyspace_id),
            )
        };
        let term = *TERMS.choose(&mut thread_rng()).unwrap();
        let mut expected = Vec::new();
        for handle in 0..ROW_COUNT {
            let Some(value) = &reference[&self.row_key(handle)] else {
                continue;
            };
            let row = RowSlice::from_bytes(value).unwrap();
            let text = std::str::from_utf8(row.get(TEXT_COLUMN_ID).unwrap().unwrap()).unwrap();
            if text.split_ascii_whitespace().any(|word| word == term) {
                expected.push((handle as i64, text.to_owned()));
            }
        }

        let actual = self.query(cluster, term, read_ts).await;
        assert_eq!(actual, expected, "FTS term {term}, read_ts {read_ts}");
        FTS_QUERY_COUNTER.fetch_add(1, Ordering::Relaxed);
        info!("verified FTS workload"; "term" => term, "read_ts" => read_ts, "hits" => actual.len());
    }

    async fn query(&self, cluster: &ServerCluster, term: &str, read_ts: u64) -> Vec<(i64, String)> {
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: term.to_owned(),
            top_k: 0,
            column_id: TEXT_COLUMN_ID,
            index_id: INDEX_ID,
            ..Default::default()
        });
        let mut actual = Vec::new();
        let mut start = 0;
        while start < ROW_COUNT {
            // Re-resolve the shard after peer moves, splits and restarts.
            let key = self.row_key(start);
            let snap = must_wait_result(
                || {
                    cluster
                        .get_latest_snap(&key)
                        .filter(|snap| snap.key_is_in_range(&key))
                        .ok_or(())
                },
                10,
                || format!("no shard for FTS handle {start}"),
            );
            let end = (start + 1..ROW_COUNT)
                .find(|&i| !snap.key_is_in_range(&self.row_key(i)))
                .unwrap_or(ROW_COUNT);
            let mut reader = snap
                .new_fts_reader(
                    &tokio::runtime::Handle::current(),
                    self.schema.table_id,
                    query.info(),
                    self.schema.clone(),
                    read_ts,
                    None,
                    None,
                )
                .unwrap();
            reader
                .set_int_handle_range(start as i64, Some(end as i64))
                .await
                .unwrap();
            let block = reader.read_all().await;
            let texts = block.get_column(TEXT_COLUMN_ID);
            for i in 0..block.length() {
                let handle = block.get_handle_buf().get_int_handle_value(i);
                let text = std::str::from_utf8(texts.get_not_null_value(i)).unwrap();
                actual.push((handle, text.to_owned()));
            }
            start = end;
        }
        actual.sort_unstable();
        actual
    }
}
