// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::{Ordering, Reverse},
    collections::BinaryHeap,
    mem,
};

use crate::check_point_storage::FileMeta;

#[derive(Eq, PartialEq, Debug)]
struct RangesGroup {
    ranges: Vec<FileMeta>,
    first_key: Vec<u8>,
    last_key: Vec<u8>,
}

#[derive(Clone, Eq, PartialEq)]
struct HeapElem {
    key: Vec<u8>,
    file_meta: FileMeta,
}

impl Ord for HeapElem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

impl PartialOrd for HeapElem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[allow(dead_code)]
struct RangesSplitter {
    ranges_heap: BinaryHeap<Reverse<HeapElem>>,
    active_ranges_heap: BinaryHeap<Reverse<HeapElem>>,
    ranges_group_size: usize,
    cur_group_size: usize,
    last_first_key: Vec<u8>,
}

#[allow(dead_code)]
impl RangesSplitter {
    fn new(file_metas: Vec<FileMeta>, ranges_group_size: usize) -> RangesSplitter {
        Self {
            ranges_heap: BinaryHeap::from(
                file_metas
                    .into_iter()
                    .map(|file_meta| {
                        Reverse(HeapElem {
                            key: file_meta.first_key.clone(),
                            file_meta,
                        })
                    })
                    .collect::<Vec<_>>(),
            ),
            active_ranges_heap: BinaryHeap::default(),
            ranges_group_size,
            cur_group_size: 0,
            last_first_key: vec![],
        }
    }

    fn split_one_ranges_group(&mut self) -> RangesGroup {
        while let Some(heap_elem) = self.ranges_heap.pop() {
            let file_meta = heap_elem.0.file_meta;
            let last_first_key = heap_elem.0.key;
            self.cur_group_size += file_meta.kv_size;
            self.active_ranges_heap.push(Reverse(HeapElem {
                key: file_meta.last_key.clone(),
                file_meta,
            }));

            if self.cur_group_size > self.ranges_group_size {
                let ranges: Vec<FileMeta> = self
                    .active_ranges_heap
                    .clone()
                    .into_vec()
                    .into_iter()
                    .map(|heap_elem| heap_elem.0.file_meta)
                    .collect();
                while let Some(heap_elem) = self.active_ranges_heap.peek() {
                    if heap_elem.0.key < last_first_key {
                        self.active_ranges_heap.pop().unwrap();
                        continue;
                    }
                    break;
                }
                let first_key = mem::take(&mut self.last_first_key);
                self.last_first_key = last_first_key.clone();
                self.cur_group_size = 0;
                return RangesGroup {
                    ranges,
                    first_key,
                    last_key: last_first_key,
                };
            }
        }
        let ranges: Vec<FileMeta> = self
            .active_ranges_heap
            .drain()
            .map(|heap_elem| heap_elem.0.file_meta)
            .collect();
        RangesGroup {
            ranges,
            first_key: mem::take(&mut self.last_first_key),
            last_key: vec![],
        }
    }

    fn is_empty(&self) -> bool {
        self.ranges_heap.is_empty() && self.active_ranges_heap.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, path::PathBuf};

    use proptest::prelude::*;
    use rand::prelude::*;
    use tidb_query_datatype::codec::table;

    use super::*;
    use crate::check_point_storage::FileMeta;

    prop_compose! {
        fn arb_file_metas(min_file_meta_num: usize, max_file_meta_num: usize)
            (file_meta_num in min_file_meta_num..=max_file_meta_num)
            -> Vec<FileMeta> {
                let mut file_metas = Vec::with_capacity(file_meta_num);
                for i in 0..file_meta_num {
                    let mut first_key = get_random_key();
                    let mut last_key = get_random_key();
                    if first_key > last_key {
                        mem::swap(&mut first_key, &mut last_key);
                    }
                    file_metas.push(
                        FileMeta {
                            file_path: PathBuf::from(format!("path{}", i)),
                            kv_count: 10,
                            kv_size: 200,
                            first_key,
                            last_key,
                        }
                    );
                }
                file_metas
        }
    }

    #[test]
    fn test_range_splitter() {
        proptest!(|(
            file_metas in arb_file_metas(1, 1000)
        )| {
            let mut rng = thread_rng();
            let group_num: usize = rng.gen_range(4..16);
            let ranges_group_size = file_metas.len() * 200 / group_num;
            let mut groups = Vec::with_capacity(group_num);
            let mut splitter = RangesSplitter::new(file_metas.clone(), ranges_group_size);

            while !splitter.is_empty() {
                groups.push(splitter.split_one_ranges_group());
            }

            prop_assert!(groups.len() <= group_num, "groups: {:?}", groups);
            let mut prev_last_key = vec![];
            let mut all_file_metas = HashSet::new();
            for group in &groups {
                if !group.first_key.is_empty() && !group.last_key.is_empty() {
                    prop_assert!(group.first_key <= group.last_key);
                }

                prop_assert_eq!(group.first_key.as_slice(), prev_last_key.as_slice());
                prev_last_key = group.last_key.clone();

                let mut group_file_metas = HashSet::new();
                for file_meta in &group.ranges {
                    if !group.first_key.is_empty() {
                        prop_assert!(file_meta.last_key > group.first_key);
                    }
                    if !group.last_key.is_empty() {
                        prop_assert!(file_meta.first_key <= group.last_key);
                    }

                    all_file_metas.insert(file_meta.file_path.to_str().unwrap().to_string());
                    group_file_metas.insert(file_meta.file_path.to_str().unwrap().to_string());
                }
                prop_assert_eq!(group_file_metas.len(), group.ranges.len());

                let mut should_in_group = HashSet::new();
                for file_meta in &file_metas {
                    if (!group.last_key.is_empty() && file_meta.first_key > group.last_key) ||
                        (!group.first_key.is_empty() && file_meta.last_key <= group.first_key) {
                            continue;
                    }
                    should_in_group.insert(file_meta.file_path.to_str().unwrap().to_string());
                }
                prop_assert_eq!(should_in_group.len(), group.ranges.len(), "group: {:?}", group);
            }
            prop_assert_eq!(all_file_metas.len(), file_metas.len());
            prop_assert!(prev_last_key.is_empty());
        });
    }

    fn get_random_key() -> Vec<u8> {
        let mut rng = thread_rng();
        let i: i64 = rng.gen();
        table::encode_row_key(1, i)
    }
}
