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

use crate::table::{InnerKey, IterStats, Iterator, RowValueEntry, Value, new_merge_iterator};

/// A source whose keys and metadata are readable, but whose payload must never
/// be requested by navigation, version filtering, or byte accounting.
struct MetadataOnlyIterator {
    key_index: usize,
    version_index: usize,
    versions: [u64; 2],
    fail_seek: bool,
}

impl Iterator for MetadataOnlyIterator {
    fn next(&mut self) -> crate::table::Result<()> {
        self.key_index += 1;
        self.version_index = 0;
        Ok(())
    }

    fn next_version(&mut self) -> crate::table::Result<bool> {
        Ok(if self.version_index == 0 {
            self.version_index = 1;
            true
        } else {
            false
        })
    }

    fn rewind(&mut self) -> crate::table::Result<()> {
        self.key_index = 0;
        self.version_index = 0;
        Ok(())
    }

    fn seek(&mut self, key: InnerKey<'_>) -> crate::table::Result<()> {
        if self.fail_seek {
            return Err(crate::table::Error::Io("child seek".into()));
        }
        self.key_index = if key <= InnerKey::from_inner_buf(b"a") {
            0
        } else if key <= InnerKey::from_inner_buf(b"b") {
            1
        } else {
            2
        };
        self.version_index = 0;
        Ok(())
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(if self.key_index == 0 { b"a" } else { b"b" })
    }

    fn value(&self) -> Value {
        panic!("metadata-only iteration requested a payload")
    }

    fn row_value(&self, _projected_column_count: usize) -> Option<RowValueEntry<'_>> {
        Some(RowValueEntry {
            value: vec![self.version() as u8; 7].into(),
            meta: self.meta(),
            version: self.version(),
            user_meta: b"meta",
        })
    }

    fn version(&self) -> u64 {
        self.versions[self.version_index]
    }

    fn meta(&self) -> u8 {
        0
    }

    fn value_len(&self) -> usize {
        7
    }

    fn valid(&self) -> bool {
        self.key_index < 2
    }
}

#[test]
fn test_merge_metadata_filter_and_stats_do_not_read_payload() {
    for sources in [2, 4] {
        let children = (0..sources)
            .map(|index| {
                Box::new(MetadataOnlyIterator {
                    key_index: 0,
                    version_index: 0,
                    fail_seek: false,
                    versions: [100 - index as u64 * 10, 50 - index as u64 * 10],
                }) as Box<dyn Iterator>
            })
            .collect();
        let mut iter = new_merge_iterator(children, false);
        iter.seek(InnerKey::from_inner_buf(b"a")).unwrap();
        assert_eq!(iter.version(), 100);
        assert_eq!(iter.meta(), 0);
        assert_eq!(iter.value_len(), 7);

        let retained = iter.row_value(0).unwrap();
        assert_eq!(retained.version, 100);
        assert_eq!(retained.user_meta, b"meta");
        let retained_value = retained.value;

        let mut stats = IterStats::default();
        let found = iter.seek_to_version(55, &mut stats).unwrap();
        assert!(found);
        assert_eq!(iter.version(), 50);
        let older = iter.row_value(0).unwrap();
        assert_eq!(older.version, 50);
        assert_eq!(older.value.as_bytes(), &[50; 7]);
        assert_eq!(retained_value.as_bytes(), &[100; 7]);
        assert_eq!(stats.keys, sources);
        assert_eq!(stats.total_size, sources * 8);

        // Exhausting history keeps the last entry valid, even when the heap
        // no longer has a version marker for that source.
        while iter.next_version_with_stats(&mut stats).unwrap() {}
        assert!(iter.valid());
        assert_eq!(iter.version(), 50 - (sources as u64 - 1) * 10);
        assert_eq!(iter.meta(), 0);
        assert_eq!(iter.value_len(), 7);

        iter.next_with_stats(&mut stats).unwrap();
        assert_eq!(iter.key(), InnerKey::from_inner_buf(b"b"));
        assert_eq!(iter.version(), 100);
        let found = iter.seek_to_version(0, &mut stats).unwrap();
        assert!(!found);
        assert_eq!(stats.total_size, stats.keys * 8);

        iter.next_with_stats(&mut stats).unwrap();
        assert!(!iter.valid());
        iter.rewind().unwrap();
        assert_eq!(iter.key(), InnerKey::from_inner_buf(b"a"));
        assert_eq!(iter.version(), 100);
    }
}

#[test]
fn test_merge_returns_child_seek_error() {
    let children = [false, true]
        .iter()
        .map(|&fail_seek| {
            Box::new(MetadataOnlyIterator {
                key_index: 0,
                version_index: 0,
                versions: [2, 1],
                fail_seek,
            }) as Box<dyn Iterator>
        })
        .collect();
    let mut iter = new_merge_iterator(children, false);
    let result = iter.seek(InnerKey::from_inner_buf(b"a"));
    assert!(matches!(result, Err(crate::table::Error::Io(message)) if message == "child seek"));
}
