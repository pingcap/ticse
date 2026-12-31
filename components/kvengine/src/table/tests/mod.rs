// Copyright 2024 PingCAP, Inc.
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

mod test_blob;
mod test_merge_iter;
mod test_metadata;

use std::{cmp::Ordering::*, iter::Iterator as _, ops::Deref, sync::Arc};

use bytes::{Buf, Bytes};
use proptest::{prelude::*, test_runner::TestCaseResult};
use rand::Rng;

use super::table::*;
use crate::{
    table::{self, file},
    tests::ReadMode,
};

// Corrupt only the first data block so opening the file still succeeds.
pub(super) fn check_corrupt_read(
    test: &str,
    source: &dyn file::File,
    read: impl FnOnce(Arc<dyn file::File>),
) {
    const DIR: &str = "TIKV_TEST_CORRUPT_FILE_DIR";
    if let Ok(dir) = std::env::var(DIR) {
        let path = std::path::Path::new(&dir).join("table");
        let file = Arc::new(file::LocalFile::open(source.id(), path).unwrap());
        tikv_util::set_panic_hook(false, &dir);
        tikv_util::set_current_region_thread_local(42);
        let _ = tikv_util::catch_cop_panic(std::panic::AssertUnwindSafe(|| read(file)));
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table");
    let mut bytes = source.mmap2().unwrap().to_vec();
    bytes[0] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg(test)
        .env(DIR, dir.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(!path.exists());
    assert!(tikv_util::panic_region_file_path(dir.path(), 42).exists());
    assert!(!tikv_util::panic_mark_file_exists(dir.path()));
}

#[derive(Debug)]
struct SimpleIterator {
    keys: Vec<Bytes>,
    vals: Vec<Vec<u8>>,
    // Indicate whether the value at the position can be retrieved by sync methods.
    vals_is_sync: Vec<bool>,
    idx: i32,
    reversed: bool,

    latest_offsets: Vec<usize>,
    ver_idx: usize,
}

impl SimpleIterator {
    fn new(keys: Vec<&'static str>, vals: Vec<&'static str>, reversed: bool, version: u64) -> Self {
        Self::new_inner(keys, vals, reversed, version, true)
    }

    fn new_inner(
        keys: Vec<&'static str>,
        vals: Vec<&'static str>,
        reversed: bool,
        version: u64,
        is_sync: bool,
    ) -> Self {
        let length = keys.len();
        let mut ks: Vec<Bytes> = vec![];
        let mut vs = vec![];
        let mut syncs = vec![];
        let mut latest_off = vec![];
        for i in 0..length {
            ks.push(Bytes::from(keys[i]));
            let val = Value::encode_buf(0, &[], version, vals[i].as_bytes());
            vs.push(val);
            syncs.push(is_sync);
            latest_off.push(i);
        }
        Self {
            keys: ks,
            vals: vs,
            vals_is_sync: syncs,
            idx: 0,
            reversed,
            latest_offsets: latest_off,
            ver_idx: 0,
        }
    }

    fn new_multi_version(max_ver: u64, min_ver: u64, reversed: bool) -> Self {
        let mut last_offs = vec![];
        let mut keys = vec![];
        let mut vals = vec![];

        let mut rng = rand::thread_rng();
        for i in 0..100 {
            last_offs.push(keys.len());
            let key = Bytes::from(format!("key{:03}", i));
            for j in (min_ver..max_ver).rev() {
                keys.push(key.clone());
                let val = Value::encode_buf(0, &[], j, key.chunk());
                vals.push(val);
                if rng.gen_range(0..4) == 0 {
                    break;
                }
            }
        }
        Self {
            vals_is_sync: vec![true; keys.len()],
            keys,
            vals,
            idx: 0,
            reversed,
            latest_offsets: last_offs,
            ver_idx: 0,
        }
    }

    /// kvs should be sorted by key ascending and version descending.
    fn from_kvs(kvs: Vec<(Bytes, Vec<u8>, bool)>, reversed: bool) -> Self {
        let mut keys = Vec::with_capacity(kvs.len());
        let mut vals = Vec::with_capacity(kvs.len());
        let mut syncs = Vec::with_capacity(kvs.len());
        let mut latest_offsets = Vec::with_capacity(kvs.len());
        let mut prev_key = None;
        for (key, value, is_sync) in kvs {
            let same_key = prev_key.as_ref().is_some_and(|x| x == &key);
            if !same_key {
                latest_offsets.push(keys.len());
                prev_key = Some(key.clone());
            }
            keys.push(key);
            vals.push(value);
            syncs.push(is_sync);
        }

        Self {
            keys,
            vals,
            vals_is_sync: syncs,
            idx: 0,
            reversed,
            latest_offsets,
            ver_idx: 0,
        }
    }

    fn entry_idx(&self) -> usize {
        self.entry_idx_inner(self.idx, self.ver_idx).unwrap()
    }

    fn entry_idx_inner(&self, idx: i32, ver_idx: usize) -> Option<usize> {
        if idx < 0 || idx >= self.latest_offsets.len() as i32 {
            return None;
        }

        let entry_idx = self.latest_offsets[idx as usize] + ver_idx;

        let next_entry_off = if idx + 1 < self.latest_offsets.len() as i32 {
            self.latest_offsets[idx as usize + 1]
        } else {
            self.keys.len()
        };

        (entry_idx < next_entry_off).then_some(entry_idx)
    }

    fn next_inner(&mut self) {
        if !self.reversed {
            self.idx += 1;
        } else {
            self.idx -= 1;
        }
        self.ver_idx = 0;
    }

    fn next_version_inner(&mut self) -> bool {
        let mut next_entry_off = self.keys.len();
        if self.idx + 1 < self.latest_offsets.len() as i32 {
            next_entry_off = self.latest_offsets[self.idx as usize + 1];
        }
        if self.entry_idx() + 1 < next_entry_off {
            self.ver_idx += 1;
            return true;
        }
        false
    }

    fn read_entry(&self, index: usize) -> Result<()> {
        use std::sync::{Arc, LazyLock};

        use crate::table::file::{File, InMemFile};

        static FILE: LazyLock<Arc<dyn File>> =
            LazyLock::new(|| Arc::new(InMemFile::new_async_only(1, Bytes::from_static(&[0; 256]))));
        if !self.vals_is_sync[index] {
            file::read(&FILE, (index % 256) as u64, 1)?;
        }
        Ok(())
    }
}

impl Iterator for SimpleIterator {
    fn next(&mut self) -> crate::table::Result<()> {
        let next = if self.reversed {
            self.idx - 1
        } else {
            self.idx + 1
        };
        if let Some(index) = self.entry_idx_inner(next, 0) {
            self.read_entry(index)?;
        }
        self.next_inner();
        Ok(())
    }

    fn next_version(&mut self) -> crate::table::Result<bool> {
        if let Some(index) = self.entry_idx_inner(self.idx, self.ver_idx + 1) {
            self.read_entry(index)?;
        }
        Ok(self.next_version_inner())
    }

    fn rewind(&mut self) -> crate::table::Result<()> {
        if !self.reversed {
            self.idx = 0;
            self.ver_idx = 0;
        } else {
            self.idx = self.latest_offsets.len() as i32 - 1;
            self.ver_idx = 0;
        }
        Ok(())
    }

    fn seek(&mut self, key: InnerKey<'_>) -> crate::table::Result<()> {
        self.idx = search(self.latest_offsets.len(), |idx| {
            self.keys[self.latest_offsets[idx]].chunk().cmp(key.deref()) != Less
        }) as i32;
        self.ver_idx = 0;
        if self.reversed && (!self.valid() || self.key().cmp(&key) != Equal) {
            self.idx -= 1;
        }
        Ok(())
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.keys[self.entry_idx()].as_ref())
    }

    fn value(&self) -> Value {
        let buf = self.vals[self.entry_idx()].as_slice();
        Value::decode(buf)
    }

    fn valid(&self) -> bool {
        self.idx >= 0 && self.idx < self.latest_offsets.len() as i32
    }
}

fn get_all(it: &mut dyn Iterator) -> (Vec<Bytes>, Vec<Bytes>) {
    let mut keys = vec![];
    let mut vals = vec![];
    while it.valid() {
        let key_b = Bytes::copy_from_slice(it.key().deref());
        keys.push(key_b);
        vals.push(Bytes::copy_from_slice(it.value().get_value()));
        it.next().unwrap();
    }
    (keys, vals)
}

async fn collect_entries(
    it: &mut dyn Iterator,
    all_versions: bool,
) -> (Vec<Bytes>, Vec<Bytes>, Vec<u64>) {
    let mut keys = vec![];
    let mut vals = vec![];
    let mut vers = vec![];
    while it.valid() {
        let key_b = Bytes::copy_from_slice(it.key().deref());
        keys.push(key_b);
        let val = it.value();
        vals.push(Bytes::copy_from_slice(val.get_value()));
        vers.push(val.version);
        if all_versions {
            table::next_all_version_async(it).await.unwrap();
        } else {
            table::with_not_ready_retry(|| it.next()).await.unwrap();
        }
    }
    (keys, vals, vers)
}

fn i_to_key(i: usize) -> String {
    format!("{i:04}")
}

fn i_to_val(i: usize, ver: u64) -> String {
    format!("{i:04}-{ver:04}")
}

#[derive(Debug)]
struct ArbSimpleIterators {
    iters: Vec<SimpleIterator>,
    ref_iter: SimpleIterator,
    max_key: usize,
}

/// Generate arbitrary simple iterators.
///
/// - The number of iterators is in `[2, max_iters_count]`.
/// - The range of keys is `[1, max_key]`.
/// - The number of versions (distinct key & version) is in `[1,
///   max_versions_count]`.
fn arb_simple_iterators(
    max_iters_count: usize,
    max_key: usize,
    max_versions_count: usize,
    reverse: bool,
    random_sync: bool,
) -> impl Strategy<Value = ArbSimpleIterators> {
    (2..=max_iters_count, 1..=max_versions_count)
        .prop_flat_map(move |(iters_count, versions_count)| {
            (
                Just(iters_count),
                Just(max_key),
                prop::collection::vec(1..=max_key, versions_count), // keys
                prop::collection::vec(0..iters_count, versions_count), // keys_pos
                prop::collection::vec(
                    if random_sync {
                        any::<bool>().boxed()
                    } else {
                        Just(true).boxed()
                    },
                    versions_count,
                ), // syncs
            )
        })
        .prop_map(move |(iters_count, max_key, keys, keys_pos, syncs)| {
            // keys_pos: indicates that the key is in which iterator.

            let versions_count = keys.len();

            let mut iters_kvs = Vec::with_capacity(iters_count);
            let mut all_kvs = Vec::with_capacity(versions_count);
            for _ in 0..iters_count {
                iters_kvs.push(vec![]);
            }

            // Generate kvs for all iterators.
            for (idx, (k, (pos, is_sync))) in keys
                .into_iter()
                .zip(keys_pos.into_iter().zip(syncs.into_iter()))
                .enumerate()
            {
                let ver = (versions_count - idx) as u64;
                let key = i_to_key(k);
                let val = i_to_val(k, ver);
                let value = Value::encode_buf(0, &[], ver, val.as_bytes());
                iters_kvs[pos].push((Bytes::from(key), value, is_sync))
            }

            let mut iters: Vec<SimpleIterator> = Vec::with_capacity(iters_count);
            for mut iter_kvs in iters_kvs {
                // Must be stable sort.
                iter_kvs.sort_by(|a, b| a.0.cmp(&b.0));
                all_kvs.extend_from_slice(&iter_kvs);

                let iter = SimpleIterator::from_kvs(iter_kvs, reverse);
                iters.push(iter);
            }

            // Gather all kvs to generate one `SimpleIterator` as reference iterator.
            // Must be stable sort to keep order of versions.
            all_kvs.sort_by(|a, b| {
                a.0.cmp(&b.0).then_with(|| {
                    let val_a = Value::decode(&a.1);
                    let val_b = Value::decode(&b.1);
                    val_b.version.cmp(&val_a.version)
                })
            });
            let ref_iter = SimpleIterator::from_kvs(all_kvs, reverse);

            ArbSimpleIterators {
                iters,
                ref_iter,
                max_key,
            }
        })
}

fn verify_kv(it: &dyn Iterator, ref_it: &SimpleIterator) -> TestCaseResult {
    prop_assert_eq!(it.key(), ref_it.key());

    let val = it.value();
    let ref_val = ref_it.value();
    prop_assert_eq!(val.get_value(), ref_val.get_value());
    prop_assert_eq!(val.version, ref_val.version);
    Ok(())
}

async fn verify_iter_core(
    it: &mut dyn Iterator,
    ref_it: &mut SimpleIterator,
    check_versions: bool,
    mode: ReadMode,
) -> TestCaseResult {
    while it.valid() {
        prop_assert!(ref_it.valid());
        verify_kv(it, ref_it)?;

        if check_versions {
            while mode.read(|| it.next_version()).await.unwrap() {
                let ok = mode.read(|| ref_it.next_version()).await.unwrap();
                prop_assert!(ok);
                verify_kv(it, ref_it)?;
            }
            let ok = mode.read(|| ref_it.next_version()).await.unwrap();
            prop_assert!(!ok);
        }

        mode.read(|| it.next()).await.unwrap();
        mode.read(|| ref_it.next()).await.unwrap();
    }
    prop_assert!(!ref_it.valid());
    Ok(())
}

async fn init_iter(
    it: &mut dyn Iterator,
    ref_iter: &mut SimpleIterator,
    seek_key: Option<InnerKey<'_>>,
    mode: ReadMode,
) {
    if let Some(key) = seek_key {
        mode.read(|| it.seek(key)).await.unwrap();
        ref_iter.seek(key).unwrap();
    } else {
        mode.read(|| it.rewind()).await.unwrap();
        ref_iter.rewind().unwrap();
    }
}

async fn verify_iter(
    it: &mut dyn Iterator,
    ref_iter: &mut SimpleIterator,
    seek_key: Option<InnerKey<'_>>,
    mode: ReadMode,
) -> TestCaseResult {
    for check_version in [false, true] {
        init_iter(it, ref_iter, seek_key, mode).await;
        verify_iter_core(it, ref_iter, check_version, mode).await?;
    }
    Ok(())
}

#[test]
fn test_simple_iterator() {
    let keys = vec!["1", "2", "3"];
    let vals = vec!["v1", "v2", "v3"];
    let mut it = Box::new(SimpleIterator::new(keys.clone(), vals.clone(), false, 1));
    it.rewind().unwrap();
    let (n_keys, n_vals) = get_all(it.as_mut());
    for i in 0..keys.len() {
        assert_eq!(keys[i].as_bytes(), n_keys[i]);
        assert_eq!(vals[i].as_bytes(), n_vals[i]);
    }
}

#[tokio::test]
async fn test_simple_iterator_async() {
    let cases = [(1, 100), (2, 200), (2, 100), (3, 100)];
    let kvs: Vec<_> = cases
        .iter()
        .map(|&(i, ver)| {
            let val = Value::encode_buf(0, &[], ver, i_to_val(i, ver).as_bytes());
            (
                Bytes::from(i_to_key(i)),
                val,
                false, // is_sync
            )
        })
        .collect();

    {
        let mut it = Box::new(SimpleIterator::from_kvs(kvs.clone(), false));

        table::with_not_ready_retry(|| it.rewind()).await.unwrap();
        let (n_keys, n_vals, _) = collect_entries(it.as_mut(), false).await;
        assert_eq!(
            n_keys,
            [1, 2, 3]
                .map(|i| Bytes::from(i_to_key(i)))
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            n_vals,
            [(1, 100), (2, 200), (3, 100)]
                .map(|(i, ver)| Bytes::from(i_to_val(i, ver)))
                .iter()
                .collect::<Vec<_>>()
        );

        table::with_not_ready_retry(|| it.rewind()).await.unwrap();
        let (n_keys, n_vals, n_vers) = collect_entries(it.as_mut(), true).await;
        assert_eq!(
            n_keys,
            [1, 2, 2, 3]
                .map(|i| Bytes::from(i_to_key(i)))
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            n_vals,
            [(1, 100), (2, 200), (2, 100), (3, 100)]
                .map(|(i, ver)| Bytes::from(i_to_val(i, ver)))
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(n_vers, vec![100, 200, 100, 100]);
    }

    // Reversed:
    {
        let mut it = Box::new(SimpleIterator::from_kvs(kvs, true));

        table::with_not_ready_retry(|| it.rewind()).await.unwrap();
        let (n_keys, n_vals, _) = collect_entries(it.as_mut(), false).await;
        assert_eq!(
            n_keys,
            [3, 2, 1]
                .map(|i| Bytes::from(i_to_key(i)))
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            n_vals,
            [(3, 100), (2, 200), (1, 100)]
                .map(|(i, ver)| Bytes::from(i_to_val(i, ver)))
                .iter()
                .collect::<Vec<_>>()
        );

        table::with_not_ready_retry(|| it.rewind()).await.unwrap();
        let (n_keys, n_vals, _) = collect_entries(it.as_mut(), true).await;
        assert_eq!(
            n_keys,
            [3, 2, 2, 1]
                .map(|i| Bytes::from(i_to_key(i)))
                .iter()
                .collect::<Vec<_>>()
        );
        assert_eq!(
            n_vals,
            [(3, 100), (2, 200), (2, 100), (1, 100)]
                .map(|(i, ver)| Bytes::from(i_to_val(i, ver)))
                .iter()
                .collect::<Vec<_>>()
        );
    }
}
