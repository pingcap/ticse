// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.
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

use std::sync::Arc;

use cloud_encryption::EncryptionState;
use rand::Rng;

use crate::table::{
    ChecksumType, InnerKey, NO_COMPRESSION, Value, file,
    sstable::{BlockCache, BlockCacheType, Builder, SsTable},
};

pub(crate) static TEST_ID_ALLOC: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

pub(crate) fn get_test_value(n: usize) -> String {
    format!("{}", n)
}

pub(crate) fn generate_key_values(prefix: &str, n: usize) -> Vec<(String, String)> {
    assert!(n <= 10000);
    let mut results = Vec::with_capacity(n);
    for i in 0..n {
        let k = get_test_key(prefix, i);
        let v = get_test_value(i);
        results.push((k, v));
    }
    results
}

#[maybe_async::both]
pub(crate) async fn build_test_table_with_kvs(kvs: &Vec<(String, String)>) -> SsTable {
    let sst_fid = TEST_ID_ALLOC.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    let mut sst_builder = new_table_builder_for_test(sst_fid);
    let meta = 0u8;

    for (k, v) in kvs {
        let value_buf = Value::encode_buf(meta, &[0], 0, v.as_bytes());
        let value = &mut Value::decode(value_buf.as_slice());
        sst_builder
            .add(InnerKey::from_inner_buf(k.as_bytes()), value, None)
            .unwrap();
    }

    let mut buf = Vec::with_capacity(sst_builder.estimated_size());
    sst_builder.finish(0, &mut buf).unwrap();
    let sst_file = file::InMemFile::new(sst_fid, buf.into()).await;

    SsTable::new(
        Arc::new(sst_file),
        new_test_cache(),
        EncryptionState::Disabled,
    )
    .unwrap()
}

pub(crate) fn new_table_builder_for_test(sst_fid: u64) -> Builder {
    Builder::new(
        sst_fid,
        4096,
        NO_COMPRESSION,
        0,
        ChecksumType::default(),
        None,
    )
}

#[maybe_async::both]
pub(crate) async fn build_test_table_with_prefix(
    prefix: &str,
    n: usize,
) -> (SsTable, Vec<(String, String)>) {
    let kvs = generate_key_values(prefix, n);
    (build_test_table_with_kvs(&kvs).await, kvs)
}

pub(crate) fn new_test_cache() -> BlockCache {
    BlockCache::new(BlockCacheType::Quick, 1024, 16)
}

pub(crate) fn get_test_key(prefix: &str, i: usize) -> String {
    format!("{}{:04}", prefix, i)
}

#[maybe_async::both]
pub(crate) async fn create_sst_table(prefix: &str, n: usize) -> (SsTable, Vec<(String, String)>) {
    let kvs = generate_key_values(prefix, n);
    (build_test_table_with_kvs(&kvs).await, kvs)
}

// `kvs` must be sorted by key.
#[maybe_async::both]
pub(crate) async fn create_multi_version_sst(kvs: &[(String, String)]) -> (SsTable, usize) {
    let sst_fid = TEST_ID_ALLOC.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    let mut sst_builder = new_table_builder_for_test(sst_fid);
    let mut all_cnt = kvs.len();
    let meta = 0u8;
    for (k, v) in kvs {
        let val_buf = Value::encode_buf(meta, &[0], 9, v.as_bytes());
        sst_builder
            .add(
                InnerKey::from_inner_buf(k.as_bytes()),
                &Value::decode(val_buf.as_slice()),
                None,
            )
            .unwrap();
        let mut r = rand::thread_rng();
        for i in (1..=8).rev() {
            // A lower probability than 1/8 to generate more entries with no old version.
            if r.gen_ratio(1, 10) {
                let val_str = format!("{}_{}", v, i);
                let val_buf = Value::encode_buf(meta, &[0], i, val_str.as_bytes());
                sst_builder
                    .add(
                        InnerKey::from_inner_buf(k.as_bytes()),
                        &Value::decode(val_buf.as_slice()),
                        None,
                    )
                    .unwrap();
                all_cnt += 1;
            }
        }
    }
    let mut sst_buf = Vec::with_capacity(sst_builder.estimated_size());
    sst_builder.finish(0, &mut sst_buf).unwrap();
    let sst_file = Arc::new(file::InMemFile::new(sst_fid, sst_buf.into()).await);
    (
        SsTable::new(sst_file, new_test_cache(), EncryptionState::Disabled).unwrap(),
        all_cnt,
    )
}
