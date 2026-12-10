// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::fmt;

use crate::{
    LevelHandler,
    table::{
        InnerKey, Iterator, Value, search,
        sstable::{SsTable, TableIterator},
    },
};

// ConcatIterator concatenates the sequences defined by several iterators.  (It
// only works with TableIterators, probably just because it's faster to not be
// so generic.)
pub(crate) struct ConcatIterator {
    // Should always use `set_idx` to set `idx` & `iter`.
    idx: i32,
    iter: Option<Box<TableIterator>>,

    level: LevelHandler,
    reversed: bool,
    fill_cache: bool,
    is_tables_sync: bool,
}

impl fmt::Debug for ConcatIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConcatIterator")
            .field("idx", &self.idx)
            .field("iter", &self.iter)
            .field("reversed", &self.reversed)
            .finish()
    }
}

impl ConcatIterator {
    pub(crate) fn new(level: LevelHandler, reversed: bool, fill_cache: bool) -> Self {
        ConcatIterator {
            is_tables_sync: level.tables.iter().all(|table| table.is_sync()),
            idx: -1,
            iter: None,
            level,
            reversed,
            fill_cache,
        }
    }

    pub(crate) fn new_with_tables(tables: Vec<SsTable>, reversed: bool, fill_cache: bool) -> Self {
        let level = LevelHandler::new(1, tables);
        ConcatIterator {
            is_tables_sync: level.tables.iter().all(|table| table.is_sync()),
            idx: -1,
            iter: None,
            level,
            reversed,
            fill_cache,
        }
    }

    fn get_table(&self, idx: usize) -> &SsTable {
        &self.level.tables[idx]
    }

    fn num_tables(&self) -> usize {
        self.level.tables.len()
    }

    // Install the new child and its index together. The caller then positions
    // it with seek or rewind, which may suspend on an IA cache miss.
    fn set_idx(&mut self, idx: i32) {
        if self.idx == idx {
            return;
        }
        self.iter = self
            .level
            .tables
            .get(idx as usize)
            .map(|table| table.new_iterator(self.reversed, self.fill_cache));
        self.idx = idx;
    }
}

#[maybe_async::async_trait]
impl Iterator for ConcatIterator {
    fn next(&mut self) -> crate::table::Result<()> {
        let Some(iter) = &mut self.iter else {
            return Ok(());
        };
        iter.next()?;
        if iter.valid() {
            return Ok(());
        }
        loop {
            let idx = if self.reversed {
                self.idx - 1
            } else {
                self.idx + 1
            };
            let Some(table) = self.level.tables.get(idx as usize) else {
                self.set_idx(idx);
                return Ok(());
            };
            // Publish the new child only after rewind succeeds. A streamed
            // reader can retry this transition without seeking backwards.
            let mut child = table.new_iterator(self.reversed, self.fill_cache);
            child.rewind()?;
            let valid = child.valid();
            self.iter = Some(child);
            self.idx = idx;
            if valid {
                return Ok(());
            }
        }
    }

    fn next_version(&mut self) -> crate::table::Result<bool> {
        self.iter.as_mut().unwrap().next_version()
    }

    fn rewind(&mut self) -> crate::table::Result<()> {
        if self.num_tables() == 0 {
            return Ok(());
        }
        if !self.reversed {
            self.set_idx(0);
        } else {
            self.set_idx(self.num_tables() as i32 - 1);
        }
        self.iter.as_mut().unwrap().rewind()?;
        Ok(())
    }

    fn seek(&mut self, key: InnerKey<'_>) -> crate::table::Result<()> {
        use std::cmp::Ordering::*;
        let idx = if !self.reversed {
            search(self.num_tables(), |idx| {
                self.get_table(idx).biggest().cmp(&key) != Less
            }) as i32
        } else {
            let n = self.num_tables();
            let ridx = search(n, |idx| {
                self.get_table(n - 1 - idx).smallest().cmp(&key) != Greater
            }) as i32;
            n as i32 - 1 - ridx
        };
        self.set_idx(idx);
        if let Some(iter) = self.iter.as_mut() {
            iter.seek(key)?;
        }
        Ok(())
    }

    async fn next_async(&mut self) -> crate::table::Result<()> {
        crate::table::with_not_ready_retry(|| self.next()).await
    }

    async fn next_version_async(&mut self) -> crate::table::Result<bool> {
        crate::table::with_not_ready_retry(|| self.next_version()).await
    }

    async fn rewind_async(&mut self) -> crate::table::Result<()> {
        crate::table::with_not_ready_retry(|| self.rewind()).await
    }

    async fn seek_async(&mut self, key: InnerKey<'_>) -> crate::table::Result<()> {
        crate::table::with_not_ready_retry(|| self.seek(key)).await
    }

    fn is_next_sync(&self) -> bool {
        self.is_tables_sync
            || self
                .iter
                .as_ref()
                .is_none_or(|iter| iter.has_next_key_in_block())
    }

    fn is_next_version_sync(&self) -> bool {
        self.is_tables_sync
            || self
                .iter
                .as_ref()
                .is_none_or(|iter| iter.is_next_version_sync())
    }

    fn key(&self) -> InnerKey<'_> {
        self.iter.as_ref().unwrap().key()
    }

    fn value(&self) -> Value {
        self.iter.as_ref().unwrap().value()
    }

    fn version(&self) -> u64 {
        self.iter.as_ref().unwrap().version()
    }

    fn meta(&self) -> u8 {
        self.iter.as_ref().unwrap().meta()
    }

    fn value_len(&self) -> usize {
        self.iter.as_ref().unwrap().value_len()
    }

    fn valid(&self) -> bool {
        match &self.iter {
            Some(x) => x.valid(),
            None => false,
        }
    }

    #[cfg(debug_assertions)]
    fn rewind_and_dump(&mut self) -> Vec<(String, Vec<crate::table::DumpKv>)> {
        let mut kvs = vec![];
        for idx in 0..self.num_tables() {
            self.set_idx(idx as i32);
            kvs.extend(self.iter.as_mut().unwrap().rewind_and_dump());
        }
        kvs
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        "concat".to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::{iter::Iterator as StdIterator, ops::Deref};

    use futures::executor::block_on;
    use proptest::{prelude::*, test_runner::TestCaseResult};
    use rstest::rstest;

    use crate::{
        concat_iterator::ConcatIterator,
        table::{
            self, InnerKey, Iterator,
            sstable::{SsTable, test_util::*},
        },
        tests::ReadMode,
    };

    #[tokio::test]
    async fn test_async_concat_fills_cold_file_after_local_file() {
        let (local, _) = create_sst_table("a", 1, ReadMode::Sync);
        let (cold, _) = create_sst_table("b", 1, ReadMode::Async);
        let mut iter = ConcatIterator::new_with_tables(vec![local, cold], false, false);
        iter.rewind_async().await.unwrap();
        assert_eq!(iter.key().deref(), b"a0000");
        assert!(!iter.is_next_sync());

        crate::next_async!(iter).unwrap();
        assert_eq!(iter.key().deref(), b"b0000");
    }

    #[test]
    fn test_concat_iterator_one_table() {
        let t = build_test_table_with_kvs(&[
            ("k1".to_string(), "a1".to_string()),
            ("k2".to_string(), "a2".to_string()),
        ]);
        let tables = vec![t];
        let mut it = ConcatIterator::new_with_tables(tables, false, true);
        it.rewind().unwrap();
        assert_eq!(it.valid(), true);
        assert_eq!(it.key().deref(), "k1".as_bytes());
        let v = it.value();
        assert_eq!(v.get_value(), "a1".as_bytes());
    }

    #[test]
    fn test_concat_iterator() {
        let (t1, _) = create_sst_table("keya", 10000, ReadMode::Sync);
        let (t2, _) = create_sst_table("keyb", 10000, ReadMode::Sync);
        let (t3, _) = create_sst_table("keyc", 10000, ReadMode::Sync);
        let tables = vec![t1, t2, t3];
        {
            let mut it = ConcatIterator::new_with_tables(tables.clone(), false, true);
            it.rewind().unwrap();
            assert_eq!(it.valid(), true);
            let mut cnt = 0;
            while it.valid() {
                let v = it.value();
                assert_eq!(v.get_value(), get_test_value(cnt % 10000).as_bytes());
                cnt += 1;
                it.next().unwrap();
            }
            assert_eq!(cnt, 30000);
            it.seek(InnerKey::from_inner_buf("a".as_bytes())).unwrap();
            assert_eq!(it.key().deref(), "keya0000".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(0).as_bytes());

            it.seek(InnerKey::from_inner_buf("keyb".as_bytes()))
                .unwrap();
            assert_eq!(it.key().deref(), "keyb0000".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(0).as_bytes());

            it.seek(InnerKey::from_inner_buf("keyb9999b".as_bytes()))
                .unwrap();
            assert_eq!(it.key().deref(), "keyc0000".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(0).as_bytes());

            it.seek(InnerKey::from_inner_buf("keyd".as_bytes()))
                .unwrap();
            assert_eq!(it.valid(), false);

            it.seek(InnerKey::from_inner_buf("keyb9999b".as_bytes()))
                .unwrap();
            assert_eq!(it.key().deref(), "keyc0000".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(0).as_bytes());
        }
        {
            let mut it = ConcatIterator::new_with_tables(tables, true, true);
            it.rewind().unwrap();
            assert_eq!(it.valid(), true);
            let mut cnt = 0;
            while it.valid() {
                let v = it.value();
                assert_eq!(
                    v.get_value(),
                    get_test_value(10000 - (cnt % 10000) - 1).as_bytes()
                );
                cnt += 1;
                it.next().unwrap();
            }
            assert_eq!(cnt, 30000);

            it.seek(InnerKey::from_inner_buf("a".as_bytes())).unwrap();
            assert_eq!(it.valid(), false);

            it.seek(InnerKey::from_inner_buf("keyb".as_bytes()))
                .unwrap();
            assert_eq!(it.key().deref(), "keya9999".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(9999).as_bytes());

            it.seek(InnerKey::from_inner_buf("keyb9999b".as_bytes()))
                .unwrap();
            assert_eq!(it.key().deref(), "keyb9999".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(9999).as_bytes());

            it.seek(InnerKey::from_inner_buf("keyd".as_bytes()))
                .unwrap();
            assert_eq!(it.key().deref(), "keyc9999".as_bytes());
            assert_eq!(it.value().get_value(), get_test_value(9999).as_bytes());
        }
    }

    /// Generate maximum `max_vecs` number of vectors, each with maximum
    /// `max_kvs` number of key-values.
    ///
    /// Given there are 10 kvs totally, the generated keys will be like:
    /// `xkey0001`, `xkey0003`, ... `xkey0019`
    fn arb_kvs_vec(
        max_vecs: usize,
        max_kvs: usize,
    ) -> impl Strategy<Value = Vec<Vec<(String, String)>>> {
        prop::collection::vec(1..=max_kvs, 1..max_vecs).prop_map(move |rows| {
            let mut kvs_vec = Vec::with_capacity(rows.len());
            let mut i = 1;
            for row in rows {
                let mut kvs = Vec::with_capacity(row);
                for _ in 0..row {
                    let key = get_test_key("xkey", i);
                    let val = get_test_value(i);
                    kvs.push((key, val));
                    i += 2;
                }
                kvs_vec.push(kvs);
            }
            kvs_vec
        })
    }

    /// Generate maximum `max_tables` number of SsTables, each with maximum
    /// `max_rows` number of rows.
    fn arb_sstables(
        max_tables: usize,
        max_rows: usize,
        cold: bool,
    ) -> impl Strategy<
        Value = (
            Vec<SsTable>,
            Vec<usize>, // vers_cnt
            Vec<(String, String)>,
        ),
    > {
        arb_kvs_vec(max_tables, max_rows).prop_map(move |kvs_vec| {
            let mut total_kvs = Vec::with_capacity(kvs_vec.iter().map(|x| x.len()).sum());
            let mut tables = Vec::with_capacity(kvs_vec.len());
            let mut vers_cnt = Vec::with_capacity(kvs_vec.len());
            for kvs in kvs_vec {
                let mode = if cold {
                    ReadMode::Async
                } else {
                    ReadMode::Sync
                };
                let (t, ver_cnt) = create_multi_version_sst(&kvs, mode);
                tables.push(t);
                vers_cnt.push(ver_cnt);
                total_kvs.extend(kvs);
            }
            (tables, vers_cnt, total_kvs)
        })
    }

    #[rstest]
    fn test_concat_iterator_arb(
        #[values(false, true)] reverse: bool,
        #[values(false, true)] cold: bool,
    ) {
        proptest!(|((tables, vers_cnt, total_kvs) in arb_sstables(5, 10, cold), seek_keys in prop::collection::vec(0usize..=100, 20))| {
            block_on(test_concat_iterator_arb_impl(tables, vers_cnt, total_kvs, reverse, seek_keys))?;
        })
    }

    async fn test_concat_iterator_arb_impl(
        tables: Vec<SsTable>,
        vers_cnt: Vec<usize>,
        total_kvs: Vec<(String, String)>,
        reverse: bool,
        seek_keys: Vec<usize>,
    ) -> TestCaseResult {
        let mut it = ConcatIterator::new_with_tables(tables.clone(), reverse, true);
        let total_vers = vers_cnt.iter().sum::<usize>();

        let first_pos = if !reverse { 0 } else { total_kvs.len() };

        table::with_not_ready_retry(|| it.rewind()).await.unwrap();
        verify_next(&mut it, first_pos, &total_kvs, reverse).await?;

        table::with_not_ready_retry(|| it.rewind()).await.unwrap();
        verify_next_version(&mut it, first_pos, &total_kvs, reverse, Some(total_vers)).await?;

        for seek_only in [false, true] {
            for &i in &seek_keys {
                let key = get_test_key("xkey", i);
                table::with_not_ready_retry(|| it.seek(InnerKey::from_inner_buf(key.as_bytes())))
                    .await
                    .unwrap();

                let ref_pos = match total_kvs.binary_search_by(|(k, _)| k.cmp(&key)) {
                    Ok(pos) => {
                        if !reverse {
                            pos
                        } else {
                            pos + 1
                        }
                    }
                    Err(pos) => pos,
                };

                if seek_only {
                    // For https://github.com/tidbcloud/cloud-storage-engine/pull/1956. Which only happens without `next`.
                    verify_valid(&it, ref_pos, &total_kvs, reverse)?;
                } else {
                    verify_next(&mut it, ref_pos, &total_kvs, reverse).await?;

                    table::with_not_ready_retry(|| {
                        it.seek(InnerKey::from_inner_buf(key.as_bytes()))
                    })
                    .await
                    .unwrap();
                    verify_next_version(&mut it, ref_pos, &total_kvs, reverse, None).await?;
                }
            }
        }
        Ok(())
    }

    // NOTE: the `ref_pos` is exclusive for reverse iterator, to avoid to handle
    // negative `ref_pos`.
    async fn verify_next(
        it: &mut ConcatIterator,
        ref_pos: usize,
        total_kvs: &[(String, String)],
        reverse: bool,
    ) -> TestCaseResult {
        let rng: Box<dyn StdIterator<Item = usize>> = if !reverse {
            Box::new(ref_pos..total_kvs.len()) as _
        } else {
            Box::new((0..ref_pos).rev()) as _
        };
        for pos in rng {
            let (ref_key, ref_val) = &total_kvs[pos];
            let k = it.key();
            let v = it.value();

            prop_assert!(it.valid());
            prop_assert_eq!(k, InnerKey::from_inner_buf(ref_key.as_bytes()));
            prop_assert_eq!(v.get_value(), ref_val.as_bytes());

            table::with_not_ready_retry(|| it.next()).await.unwrap();
        }
        prop_assert!(!it.valid(), "{:?}", it);
        Ok(())
    }

    // NOTE: the `ref_pos` is exclusive for reverse iterator, to avoid to handle
    // negative `ref_pos`.
    async fn verify_next_version(
        it: &mut ConcatIterator,
        ref_pos: usize,
        total_kvs: &[(String, String)],
        reverse: bool,
        expect_total_vers: Option<usize>,
    ) -> TestCaseResult {
        let rng: Box<dyn StdIterator<Item = usize>> = if !reverse {
            Box::new(ref_pos..total_kvs.len()) as _
        } else {
            Box::new((0..ref_pos).rev()) as _
        };
        let mut total_vers = 0;
        for pos in rng {
            let (ref_key, ref_val) = &total_kvs[pos];
            let k = it.key();
            let v = it.value();

            prop_assert!(it.valid());
            prop_assert_eq!(k, InnerKey::from_inner_buf(ref_key.as_bytes()));
            prop_assert_eq!(v.get_value(), ref_val.as_bytes());
            total_vers += 1;

            while table::with_not_ready_retry(|| it.next_version())
                .await
                .unwrap()
            {
                let k = it.key();
                let v = it.value();

                prop_assert_eq!(k, InnerKey::from_inner_buf(ref_key.as_bytes()));
                let ver = v.version;
                let expect_val = format!("{}_{}", ref_val, ver);
                prop_assert_eq!(v.get_value(), expect_val.as_bytes());
                total_vers += 1;
            }

            table::with_not_ready_retry(|| it.next()).await.unwrap();
        }
        prop_assert!(!it.valid(), "{:?}", it);

        if let Some(expect_total_vers) = expect_total_vers {
            prop_assert_eq!(expect_total_vers, total_vers);
        }

        Ok(())
    }

    // The `ref_pos` is exclusive for reverse iterator.
    fn verify_valid(
        it: &ConcatIterator,
        ref_pos: usize,
        total_kvs: &[(String, String)],
        reverse: bool,
    ) -> TestCaseResult {
        let expect_valid = if !reverse {
            ref_pos < total_kvs.len()
        } else {
            ref_pos > 0
        };
        prop_assert_eq!(it.valid(), expect_valid);
        Ok(())
    }
}
