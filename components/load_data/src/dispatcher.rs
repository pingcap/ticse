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
        while let Some(heap_elem) = self.ranges_heap.peek() {
            let file_meta = &heap_elem.0.file_meta;

            if self.cur_group_size != 0
                && self.cur_group_size + file_meta.kv_size > self.ranges_group_size
            {
                let last_first_key = file_meta.first_key.clone();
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

            let heap_elem = self.ranges_heap.pop().unwrap();
            let file_meta = heap_elem.0.file_meta;
            self.cur_group_size += file_meta.kv_size;
            self.active_ranges_heap.push(Reverse(HeapElem {
                key: file_meta.last_key.clone(),
                file_meta,
            }));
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
    use std::path::PathBuf;

    use super::*;
    use crate::check_point_storage::FileMeta;

    #[test]
    fn test_range_splitter() {
        // case 1: no overlap
        let file_metas = vec![
            // a, b, c
            FileMeta {
                file_path: PathBuf::from("path1"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'a'],
                last_key: vec![b'c'],
            },
            // d, e, f
            FileMeta {
                file_path: PathBuf::from("path2"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'd'],
                last_key: vec![b'f'],
            },
            // g, h, i
            FileMeta {
                file_path: PathBuf::from("path3"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'g'],
                last_key: vec![b'i'],
            },
            // j, k, l
            FileMeta {
                file_path: PathBuf::from("path4"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'j'],
                last_key: vec![b'l'],
            },
        ];

        let expected_groups = vec![
            RangesGroup {
                ranges: vec![
                    FileMeta {
                        file_path: PathBuf::from("path1"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'a'],
                        last_key: vec![b'c'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path2"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'd'],
                        last_key: vec![b'f'],
                    },
                ],
                first_key: vec![],
                last_key: vec![b'g'],
            },
            RangesGroup {
                ranges: vec![
                    FileMeta {
                        file_path: PathBuf::from("path3"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'g'],
                        last_key: vec![b'i'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path4"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'j'],
                        last_key: vec![b'l'],
                    },
                ],
                first_key: vec![b'g'],
                last_key: vec![],
            },
        ];
        verify(file_metas, 200, expected_groups);

        // case 2: overlap between each file
        let file_metas = vec![
            // a, b, c, d
            FileMeta {
                file_path: PathBuf::from("path1"),
                kv_count: 4,
                kv_size: 100,
                first_key: vec![b'a'],
                last_key: vec![b'd'],
            },
            // c, d, e, f
            FileMeta {
                file_path: PathBuf::from("path2"),
                kv_count: 4,
                kv_size: 100,
                first_key: vec![b'c'],
                last_key: vec![b'f'],
            },
            // e, f, g, h,
            FileMeta {
                file_path: PathBuf::from("path3"),
                kv_count: 4,
                kv_size: 100,
                first_key: vec![b'e'],
                last_key: vec![b'h'],
            },
            // g, h, i, j
            FileMeta {
                file_path: PathBuf::from("path4"),
                kv_count: 4,
                kv_size: 100,
                first_key: vec![b'g'],
                last_key: vec![b'j'],
            },
        ];

        let expected_groups = vec![
            RangesGroup {
                ranges: vec![
                    FileMeta {
                        file_path: PathBuf::from("path1"),
                        kv_count: 4,
                        kv_size: 100,
                        first_key: vec![b'a'],
                        last_key: vec![b'd'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path2"),
                        kv_count: 4,
                        kv_size: 100,
                        first_key: vec![b'c'],
                        last_key: vec![b'f'],
                    },
                ],
                first_key: vec![],
                last_key: vec![b'e'],
            },
            RangesGroup {
                ranges: vec![
                    FileMeta {
                        file_path: PathBuf::from("path2"),
                        kv_count: 4,
                        kv_size: 100,
                        first_key: vec![b'c'],
                        last_key: vec![b'f'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path3"),
                        kv_count: 4,
                        kv_size: 100,
                        first_key: vec![b'e'],
                        last_key: vec![b'h'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path4"),
                        kv_count: 4,
                        kv_size: 100,
                        first_key: vec![b'g'],
                        last_key: vec![b'j'],
                    },
                ],
                first_key: vec![b'e'],
                last_key: vec![],
            },
        ];
        verify(file_metas, 200, expected_groups);

        // case 3: the first file overlaps with the second and third files
        let file_metas = vec![
            // a, d, h
            FileMeta {
                file_path: PathBuf::from("path1"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'a'],
                last_key: vec![b'h'],
            },
            // d, e, f
            FileMeta {
                file_path: PathBuf::from("path2"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'd'],
                last_key: vec![b'f'],
            },
            // g, h, i
            FileMeta {
                file_path: PathBuf::from("path3"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'g'],
                last_key: vec![b'i'],
            },
            // j, k, l
            FileMeta {
                file_path: PathBuf::from("path4"),
                kv_count: 3,
                kv_size: 100,
                first_key: vec![b'j'],
                last_key: vec![b'l'],
            },
        ];

        let expected_groups = vec![
            RangesGroup {
                ranges: vec![
                    FileMeta {
                        file_path: PathBuf::from("path2"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'd'],
                        last_key: vec![b'f'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path1"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'a'],
                        last_key: vec![b'h'],
                    },
                ],
                first_key: vec![],
                last_key: vec![b'g'],
            },
            RangesGroup {
                ranges: vec![
                    FileMeta {
                        file_path: PathBuf::from("path1"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'a'],
                        last_key: vec![b'h'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path3"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'g'],
                        last_key: vec![b'i'],
                    },
                    FileMeta {
                        file_path: PathBuf::from("path4"),
                        kv_count: 3,
                        kv_size: 100,
                        first_key: vec![b'j'],
                        last_key: vec![b'l'],
                    },
                ],
                first_key: vec![b'g'],
                last_key: vec![],
            },
        ];
        verify(file_metas, 200, expected_groups);
    }

    fn verify(
        file_metas: Vec<FileMeta>,
        ranges_group_size: usize,
        expected_groups: Vec<RangesGroup>,
    ) {
        let mut splitter = RangesSplitter::new(file_metas, ranges_group_size);
        for expected_group in expected_groups {
            let group = splitter.split_one_ranges_group();
            assert_eq!(expected_group, group);
        }
        assert!(splitter.is_empty());
    }
}
