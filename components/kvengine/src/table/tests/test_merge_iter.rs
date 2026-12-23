// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{iter::Iterator as _, ops::Deref};

use bytes::{Buf, Bytes};
use futures::executor::block_on;
use proptest::prelude::*;
use rand::prelude::*;
use rstest::rstest;

use super::{
    ArbSimpleIterators, SimpleIterator, arb_simple_iterators, get_all, i_to_key, verify_iter,
};
use crate::{
    table::{self, *},
    tests::ReadMode,
};

#[test]
fn test_merge_single() {
    let keys = vec!["1", "2", "3"];
    let vals = vec!["v1", "v2", "v3"];
    let it = SimpleIterator::new(keys.clone(), vals.clone(), false, 1);
    let mut merge_it = new_merge_iterator(vec![Box::new(it)], false);
    merge_it.rewind().unwrap();
    let (n_keys, n_vals) = get_all(merge_it.as_mut());
    for i in 0..keys.len() {
        assert_eq!(keys[i].as_bytes(), n_keys[i]);
        assert_eq!(vals[i].as_bytes(), n_vals[i]);
    }
}

#[test]
fn test_merge_single_reversed() {
    let keys = vec!["1", "2", "3"];
    let vals = vec!["v1", "v2", "v3"];
    let it = SimpleIterator::new(keys.clone(), vals.clone(), true, 1);
    let mut merge_it = new_merge_iterator(vec![Box::new(it)], true);
    merge_it.rewind().unwrap();
    let (n_keys, n_vals) = get_all(merge_it.as_mut());
    for i in 0..keys.len() {
        let reverse_idx = keys.len() - 1 - i;
        assert_eq!(keys[reverse_idx].as_bytes(), n_keys[i]);
        assert_eq!(vals[reverse_idx].as_bytes(), n_vals[i]);
    }
}

#[test]
fn test_merge_more() {
    let it1 = Box::new(SimpleIterator::new(
        vec!["1", "3", "7"],
        vec!["a1", "a3", "a7"],
        false,
        10,
    ));
    let it2 = Box::new(SimpleIterator::new(
        vec!["2", "3", "5"],
        vec!["b2", "b3", "b5"],
        false,
        9,
    ));
    let it3 = Box::new(SimpleIterator::new(vec!["1"], vec!["c1"], false, 8));
    let it4 = Box::new(SimpleIterator::new(
        vec!["1", "7", "9"],
        vec!["d1", "d7", "d9"],
        false,
        7,
    ));
    let mut merge_it = new_merge_iterator(vec![it1, it2, it3, it4], false);
    let expected_keys = ["1", "2", "3", "5", "7", "9"];
    let expected_vals = ["a1", "b2", "a3", "b5", "a7", "d9"];
    merge_it.rewind().unwrap();
    let (keys, vals) = get_all(merge_it.as_mut());
    for i in 0..expected_keys.len() {
        assert_eq!(expected_keys[i].as_bytes(), keys[i]);
        assert_eq!(expected_vals[i].as_bytes(), vals[i]);
    }
}

#[test]
fn test_merge_iterator_nested() {
    let first = Box::new(SimpleIterator::new(
        vec!["1", "3"],
        vec!["v1", "v3"],
        false,
        1,
    ));
    let second = Box::new(SimpleIterator::new(vec!["2"], vec!["old"], false, 1));
    let third = Box::new(SimpleIterator::new(
        vec!["2", "4"],
        vec!["v2", "v4"],
        false,
        2,
    ));
    let inner = new_merge_iterator(vec![first, second], false);
    let mut outer = new_merge_iterator(vec![inner, third], false);
    outer.rewind().unwrap();
    let (keys, vals) = get_all(outer.as_mut());
    assert_eq!(keys, ["1", "2", "3", "4"]);
    assert_eq!(vals, ["v1", "v2", "v3", "v4"]);
}

fn merge_iterator_for_seek(reversed: bool) -> Box<dyn Iterator> {
    let it1 = Box::new(SimpleIterator::new(
        vec!["1", "3", "7"],
        vec!["a1", "a3", "a7"],
        reversed,
        9,
    ));
    let it2 = Box::new(SimpleIterator::new(
        vec!["2", "3", "5"],
        vec!["b2", "b3", "b5"],
        reversed,
        8,
    ));
    let it3 = Box::new(SimpleIterator::new(vec!["1"], vec!["c1"], reversed, 7));
    let it4 = Box::new(SimpleIterator::new(
        vec!["1", "7", "9"],
        vec!["d1", "d7", "d9"],
        reversed,
        6,
    ));
    new_merge_iterator(vec![it1, it2, it3, it4], reversed)
}

#[test]
fn test_merge_iterator_seek() {
    let mut merge_it = merge_iterator_for_seek(false);
    merge_it
        .seek(InnerKey::from_inner_buf("4".as_bytes()))
        .unwrap();
    let (keys, vals) = get_all(merge_it.as_mut());
    let expected_keys = ["5", "7", "9"];
    let expected_vals = ["b5", "a7", "d9"];
    for i in 0..expected_keys.len() {
        assert_eq!(expected_keys[i].as_bytes(), keys[i]);
        assert_eq!(expected_vals[i].as_bytes(), vals[i]);
    }
}

#[test]
fn test_merge_iterator_seek_reversed() {
    let mut merge_it = merge_iterator_for_seek(true);
    merge_it
        .seek(InnerKey::from_inner_buf("5".as_bytes()))
        .unwrap();
    let (keys, vals) = get_all(merge_it.as_mut());
    let expected_keys = ["5", "3", "2", "1"];
    let expected_vals = ["b5", "a3", "b2", "a1"];
    for i in 0..expected_keys.len() {
        assert_eq!(expected_keys[i].as_bytes(), keys[i]);
        assert_eq!(expected_vals[i].as_bytes(), vals[i]);
    }
}

#[test]
fn test_merge_iterator_seek_invalid() {
    let mut merge_it = merge_iterator_for_seek(false);
    merge_it
        .seek(InnerKey::from_inner_buf("f".as_bytes()))
        .unwrap();
    assert!(!merge_it.valid());
}

#[test]
fn test_merge_iterator_seek_invalid_reversed() {
    let mut merge_it = merge_iterator_for_seek(true);
    merge_it
        .seek(InnerKey::from_inner_buf("0".as_bytes()))
        .unwrap();
    assert!(!merge_it.valid());
}

#[test]
fn merge_iterator_duplicated() {
    let it1 = Box::new(SimpleIterator::new(
        vec!["0", "1", "2"],
        vec!["0", "1", "2"],
        false,
        9,
    ));
    let it2 = Box::new(SimpleIterator::new(vec!["1"], vec!["1"], false, 8));
    let it3 = Box::new(SimpleIterator::new(vec!["2"], vec!["2"], false, 7));
    let mut merge_it = new_merge_iterator(vec![it1, it2, it3], false);
    merge_it.rewind().unwrap();
    let mut cnt = 0;
    while merge_it.valid() {
        assert_eq!(cnt + 48, merge_it.key()[0] as i32);
        cnt += 1;
        merge_it.next().unwrap();
    }
    assert_eq!(cnt, 3);
}

#[test]
fn test_multi_version_merge_iterator() {
    let mut rnd = rand::thread_rng();
    for &reversed in &[false, true] {
        let it1 = Box::new(SimpleIterator::new_multi_version(100, 90, reversed));
        let it2 = Box::new(SimpleIterator::new_multi_version(90, 80, reversed));
        let it3 = Box::new(SimpleIterator::new_multi_version(80, 70, reversed));
        let it4 = Box::new(SimpleIterator::new_multi_version(70, 60, reversed));
        let mut it = new_merge_iterator(vec![it1, it2, it3, it4], reversed);
        it.rewind().unwrap();
        let mut cur_key = Bytes::copy_from_slice(it.key().deref());
        for _ in 1..100 {
            it.next().unwrap();
            assert_eq!(it.valid(), true);
            assert_ne!(cur_key.chunk(), it.key().deref());
            cur_key = Bytes::copy_from_slice(it.key().deref());
            let cur_ver = it.value().version;
            while it.next_version().unwrap() {
                assert_eq!(it.value().version < cur_ver, true);
            }
        }
        for _ in 0..100 {
            let key = Bytes::from(format!("key{:03}", rnd.gen_range::<u8, _>(0..100)));
            it.seek(InnerKey::from_inner_buf(&key)).unwrap();
            assert_eq!(it.valid(), true);
            assert_eq!(it.key().deref(), key.chunk());
            let mut cur_ver = it.value().version;
            while it.next_version().unwrap() {
                assert_eq!(it.value().version < cur_ver, true);
                cur_ver = it.value().version;
            }
            assert_eq!(cur_ver <= 70, true);
        }
    }
}

#[rstest]
#[case::local(ReadMode::Sync)]
#[case::with_cache_misses(ReadMode::Async)]
fn test_multi_version_merge_iterator_rnd(
    #[case] mode: ReadMode,
    #[values(false, true)] reverse: bool,
) {
    proptest!(|(arb in arb_simple_iterators(10, 20, 50, reverse, mode == ReadMode::Async))| {
        let ArbSimpleIterators {
            iters,
            mut ref_iter,
            max_key,
        } = arb;
        let iters = iters.into_iter().map(|it| Box::new(it) as Box<dyn Iterator>).collect();
        let mut merge_it = new_merge_iterator(iters, reverse);
        block_on(verify_iter(merge_it.as_mut(), &mut ref_iter, None, mode))?;

        let mut rng = thread_rng();
        for i in (0..=max_key).choose_multiple(&mut rng, max_key / 2) {
            let key = OwnedInnerKey::new(Bytes::from(i_to_key(i)));
            block_on(verify_iter(merge_it.as_mut(), &mut ref_iter, Some(key.as_ref()), mode))?;
        }
    });
}

#[tokio::test]
async fn test_cache_fill_completes_each_merge_child_once() {
    for first_cold in [false, true] {
        let children: Vec<Box<dyn Iterator>> = vec![
            Box::new(SimpleIterator::new_inner(
                vec!["a", "b", "d"],
                vec!["1"; 3],
                false,
                10,
                !first_cold,
            )),
            Box::new(SimpleIterator::new_inner(
                vec!["a", "c", "e"],
                vec!["2"; 3],
                false,
                5,
                first_cold,
            )),
        ];
        let mut cursor = new_merge_iterator(children, false);
        cursor.rewind().unwrap();
        // Both children start on "a". Exercise a miss before and after the
        // other child advances; neither successor may be skipped.
        let mut attempts = 0;
        table::with_not_ready_retry(|| {
            attempts += 1;
            cursor.next()
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
        for key in ["b", "c", "d", "e"] {
            assert_eq!(cursor.key().deref(), key.as_bytes());
            table::with_not_ready_retry(|| cursor.next()).await.unwrap();
        }
        assert!(!cursor.valid());
    }
}

#[tokio::test]
async fn test_heap_merge_recovers_after_tail_replacement_and_cache_miss() {
    fn interrupted_heap() -> Box<dyn Iterator> {
        let child = |keys: Vec<&'static str>, version, cached| {
            Box::new(SimpleIterator::new_inner(
                keys.clone(),
                keys,
                false,
                version,
                cached,
            )) as Box<dyn Iterator>
        };
        // These children are already in heap order. Child 3 exhausts on "a"
        // and is replaced by child 4. Child 1 then misses on its next key.
        let mut heap = new_merge_iterator(
            vec![
                child(vec!["a", "d"], 50, true),
                child(vec!["a", "b"], 40, false),
                child(vec!["b", "e"], 20, true),
                child(vec!["a"], 30, true),
                child(vec!["c", "f"], 10, true),
            ],
            false,
        );
        heap.rewind().unwrap();
        let result = heap.next();
        assert!(matches!(result, Err(Error::NotReady(_))));
        let mut cursors = Vec::new();
        heap.collect_source_cursors(&mut cursors);
        assert_eq!(cursors[3].as_ref().unwrap().key, b"c");
        assert!(cursors[4].is_none());
        heap
    }

    async fn assert_remaining(mut heap: Box<dyn Iterator>, entries: &[(&str, u64)]) {
        for &(key, version) in entries {
            assert!(heap.valid());
            assert_eq!(
                (heap.key().as_ref(), heap.version()),
                (key.as_bytes(), version)
            );
            table::next_all_version_async(heap.as_mut()).await.unwrap();
        }
        assert!(!heap.valid());
    }

    let entries = [
        ("a", 50),
        ("a", 40),
        ("a", 30),
        ("b", 40),
        ("b", 20),
        ("c", 10),
        ("d", 50),
        ("e", 20),
        ("f", 10),
    ];
    let mut heap = interrupted_heap();
    table::with_not_ready_retry(|| heap.next()).await.unwrap();
    assert_remaining(heap, &entries[3..]).await;

    let mut heap = interrupted_heap();
    heap.rewind().unwrap();
    assert_remaining(heap, &entries).await;

    let mut heap = interrupted_heap();
    heap.seek(InnerKey::from_inner_buf(b"c")).unwrap();
    assert_remaining(heap, &entries[5..]).await;
}

#[test]
fn test_sync_heap_merge_duplicate_version_without_history() {
    let first = Box::new(SimpleIterator::new(
        vec!["a", "b"],
        vec!["first", "next"],
        false,
        50,
    ));
    let second = Box::new(SimpleIterator::new(vec!["a"], vec!["second"], false, 50));
    let mut merge = new_merge_iterator(vec![first, second], false);
    merge.rewind().unwrap();

    assert_eq!(
        (merge.key().as_ref(), merge.version()),
        (b"a".as_slice(), 50)
    );
    let selected = merge.value().get_value().to_vec();
    assert!(!merge.next_version().unwrap());
    assert_eq!(
        (merge.key().as_ref(), merge.version()),
        (b"a".as_slice(), 50)
    );
    assert_eq!(merge.value().get_value(), selected);

    merge.next().unwrap();
    assert_eq!(
        (merge.key().as_ref(), merge.version()),
        (b"b".as_slice(), 50)
    );
    merge.next().unwrap();
    assert!(!merge.valid());
}

#[rstest]
#[case::forward(false, "b", ReadMode::Sync)]
#[case::reverse(true, "0", ReadMode::Sync)]
#[case::cold_history(false, "b", ReadMode::Async)]
#[tokio::test]
async fn test_heap_merge_preserves_history_from_duplicate_versions(
    #[case] reverse: bool,
    #[case] next_key: &'static str,
    #[case] mode: ReadMode,
) {
    let mut children: Vec<Box<dyn Iterator>> = vec![];
    for versions in [&[50, 30][..], &[50, 40], &[50, 20], &[50, 30, 10]] {
        let entries = versions
            .iter()
            .map(|&version| {
                (
                    Bytes::from_static(b"a"),
                    Value::encode_buf(0, &[], version, b"value"),
                    mode == ReadMode::Sync || version != 20,
                )
            })
            .collect();
        children.push(Box::new(SimpleIterator::from_kvs(entries, reverse)));
    }
    children.push(Box::new(SimpleIterator::new(
        vec![next_key],
        vec!["value"],
        reverse,
        50,
    )));
    let mut merge = new_merge_iterator(children, reverse);
    merge.rewind().unwrap();

    assert_eq!(merge.version(), 50);
    if mode == ReadMode::Async {
        // The tied child with version 20 misses after other copies advanced.
        assert!(matches!(merge.next_version(), Err(Error::NotReady(_))));
        assert!(merge.valid());
        assert_eq!(merge.key().deref(), b"a");
        assert_eq!(merge.version(), 50);
        assert_eq!(merge.value().get_value(), b"value");
    }
    for version in [40, 30, 20, 10] {
        assert!(mode.read(|| merge.next_version()).await.unwrap());
        assert_eq!(
            (merge.key().as_ref(), merge.version()),
            (b"a".as_slice(), version)
        );
    }
    assert!(!merge.next_version().unwrap());
    assert_eq!(
        (merge.key().as_ref(), merge.version()),
        (b"a".as_slice(), 10)
    );

    merge.next().unwrap();
    assert_eq!(
        (merge.key().as_ref(), merge.version()),
        (next_key.as_bytes(), 50)
    );
    merge.next().unwrap();
    assert!(!merge.valid());
}
