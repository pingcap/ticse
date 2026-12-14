// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{fmt, iter::Iterator as _};

use crate::{next, next_async, next_version, next_version_async, table::*};

struct HeapNode<'a> {
    valid: bool,
    iter: Box<dyn Iterator + 'a>,
    ver: Option<u64>,
    is_next_sync: bool,
}

impl fmt::Debug for HeapNode<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("HeapNode");
        de.field("valid", &self.valid)
            .field("ver", &self.ver)
            .field("is_next_sync", &self.is_next_sync);
        if self.valid {
            de.field("key", &self.iter.key());
        }
        de.finish()
    }
}

impl<'a> HeapNode<'a> {
    fn new(iter: Box<dyn Iterator + 'a>) -> Self {
        HeapNode {
            valid: false,
            iter,
            ver: None,
            is_next_sync: false,
        }
    }

    fn reset(&mut self) {
        self.valid = self.iter.valid();
        if self.valid {
            self.ver = Some(self.iter.version());
            self.is_next_sync = self.iter.is_next_sync();
        }
    }

    #[maybe_async::both]
    #[inline]
    async fn next(&mut self) -> crate::table::Result<()> {
        self.iter.next().await?;
        self.reset();
        Ok(())
    }

    // To make `HeapNode` be able to use with `next!`.
    #[inline]
    fn is_next_sync(&self) -> bool {
        self.is_next_sync
    }

    #[maybe_async::both]
    #[inline]
    async fn next_version(&mut self) -> crate::table::Result<bool> {
        let ok = self.iter.next_version().await?;
        self.ver = ok.then(|| self.iter.version());
        Ok(ok)
    }

    #[inline]
    fn is_next_version_sync(&self) -> bool {
        self.iter.is_next_version_sync()
    }
}

/// Merges sorted children by key and descending MVCC version using a heap.
#[derive(Debug)]
pub struct AsyncMergeIterator<'a> {
    heap: Vec<HeapNode<'a>>,
    len: usize,
    reverse: bool,
    is_always_sync: bool,
    matching_children: Vec<usize>,
}

impl<'a> AsyncMergeIterator<'a> {
    /// `is_always_sync`: Set `true` when all `iters` are ALWAYS sync.
    pub fn new(iters: Vec<Box<dyn Iterator + 'a>>, reverse: bool, is_always_sync: bool) -> Self {
        Self {
            heap: iters.into_iter().map(HeapNode::new).collect(),
            len: 0,
            reverse,
            is_always_sync,
            matching_children: Vec::new(),
        }
    }

    fn down(&mut self, i0: usize) -> bool {
        let n = self.len;
        let mut i = i0;
        loop {
            let left = 2 * i + 1;
            if left >= n {
                break;
            }
            let right = left + 1;
            let j = if right < n && self.less(right, left) {
                right
            } else {
                left
            };
            if !self.less(j, i) {
                break;
            }
            self.heap.swap(i, j);
            i = j;
        }
        i > i0
    }

    fn less(&self, m: usize, n: usize) -> bool {
        debug_assert!(m < self.len && n < self.len);
        let m = &self.heap[m];
        let n = &self.heap[n];
        debug_assert!(m.valid && n.valid);

        let mut cmp = m.iter.key().cmp(&n.iter.key());
        if cmp.is_eq() {
            return match (m.ver, n.ver) {
                (Some(m_ver), Some(n_ver)) => {
                    debug_assert!(
                        self.is_always_sync || m_ver != n_ver,
                        "ver is equal: {:?}",
                        self
                    );
                    m_ver > n_ver
                }
                (None, None) => false, // To make `down()` break loop earlier.
                (Some(_), None) => true,
                (None, Some(_)) => false,
            };
        }
        if self.reverse {
            cmp = cmp.reverse()
        }
        cmp.is_lt()
    }

    fn skip_duplicate_versions(&mut self, version: u64) -> crate::table::Result<()> {
        // A descendant can tie the root's key and version only if its parent
        // also ties. Sifting each advanced child exposes any remaining copies
        // in that subtree without moving the root.
        for child in 1..self.len.min(3) {
            while self.heap[child].ver == Some(version)
                && self.heap[child].iter.key() == self.heap[0].iter.key()
            {
                self.heap[child].next_version()?;
                self.down(child);
            }
        }
        Ok(())
    }

    // Used after all heap nodes are reset.
    fn init_heap(&mut self) {
        self.len = self.heap.len();
        let mut i = 0;
        while i < self.len {
            if self.heap[i].valid {
                i += 1;
            } else {
                self.remove(i, false);
            }
        }
        for i in (0..self.len / 2).rev() {
            self.down(i);
        }
    }

    fn remove(&mut self, i: usize, fix_heap: bool) {
        debug_assert!(i < self.len);
        self.len -= 1;
        if i < self.len {
            self.heap.swap(i, self.len);
            if fix_heap {
                self.down(i);
            }
        }
    }
}

#[maybe_async::async_trait]
impl Iterator for AsyncMergeIterator<'_> {
    #[maybe_async]
    async fn next(&mut self) -> crate::table::Result<()> {
        if self.len == 0 {
            return Ok(());
        }

        // Descendants can share the root key only if their parent does.
        // Visit matching subtrees breadth-first to collect indices in order.
        self.matching_children.clear();
        let key = self.heap[0].iter.key();
        self.matching_children.push(0);
        let mut pos = 0;
        while pos < self.matching_children.len() {
            let left = self.matching_children[pos] * 2 + 1;
            for child in left..(left + 2).min(self.len) {
                if self.heap[child].iter.key() == key {
                    self.matching_children.push(child);
                }
            }
            pos += 1;
        }

        // Process the larger indices first. Moving entries down or replacing
        // them with the tail leaves the smaller pending indices intact.
        while let Some(i) = self.matching_children.pop() {
            next!(self.heap[i]).await?;
            if self.heap[i].valid {
                self.down(i);
            } else {
                self.remove(i, true);
            }
        }
        Ok(())
    }

    fn is_next_sync(&self) -> bool {
        if self.is_always_sync || self.len == 0 {
            return true;
        }

        if !self.heap[0].is_next_sync() {
            return false;
        }
        let key = self.key();
        self.heap[1..self.len]
            .iter()
            .all(|n| n.is_next_sync() || n.iter.key() != key)
    }

    #[maybe_async]
    async fn next_version(&mut self) -> crate::table::Result<bool> {
        if self.len == 0 {
            return Ok(false);
        }
        let Some(version) = self.heap[0].ver else {
            return Ok(false);
        };
        if self.is_always_sync {
            self.skip_duplicate_versions(version)?;
        }

        next_version!(self.heap[0]).await?;
        self.down(0);
        Ok(self.heap[0].ver.is_some())
    }

    fn is_next_version_sync(&self) -> bool {
        self.is_always_sync || self.len == 0 || self.heap[0].is_next_version_sync()
    }

    #[maybe_async]
    async fn rewind(&mut self) -> crate::table::Result<()> {
        for n in self.heap.iter_mut() {
            #[allow(clippy::if_same_then_else)]
            if self.is_always_sync {
                n.iter.rewind()?;
            } else {
                n.iter.rewind().await?;
            }
            n.reset()
        }
        self.init_heap();
        Ok(())
    }

    #[maybe_async]
    async fn seek(&mut self, key: InnerKey<'_>) -> crate::table::Result<()> {
        for n in self.heap.iter_mut() {
            #[allow(clippy::if_same_then_else)]
            if self.is_always_sync {
                n.iter.seek(key)?;
            } else {
                n.iter.seek(key).await?;
            }
            n.reset();
        }
        self.init_heap();
        Ok(())
    }

    fn key(&self) -> InnerKey<'_> {
        self.heap[0].iter.key()
    }

    fn value(&self) -> Value {
        self.heap[0].iter.value()
    }

    fn version(&self) -> u64 {
        // Exhausting older versions clears the heap's version marker but leaves
        // the child positioned on its last valid entry.
        self.heap[0].iter.version()
    }

    fn meta(&self) -> u8 {
        self.heap[0].iter.meta()
    }

    fn value_len(&self) -> usize {
        self.heap[0].iter.value_len()
    }

    fn valid(&self) -> bool {
        self.len > 0
    }

    #[cfg(any(test, feature = "testexport"))]
    fn collect_source_cursors(&self, cursors: &mut Vec<Option<SourceCursor>>) {
        for node in &self.heap {
            node.iter.collect_source_cursors(cursors);
        }
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        "merge".to_string()
    }
}
