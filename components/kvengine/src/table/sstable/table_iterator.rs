// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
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

use std::{fmt, sync::Arc};

use bytes::{Buf, BytesMut};

use super::{SsTable, block_iterator::SstBlockIterator};
use crate::table::{
    InnerKey, Iterator,
    sstable::Index,
    table::{self, Value},
};

#[derive(PartialEq, Debug)]
enum IterState {
    NewVersion,
    OldVersion,
    OldVersionDone,
}

/// Iterates one SST using a statically selected data-block iterator.
///
/// `BlockIter` decodes both current and old-version data blocks. The two
/// sections keep independent indexes and cursors, but one SST never mixes data
/// block formats. The concrete type remains known throughout navigation, so
/// block-local operations do not perform runtime format dispatch.
pub(super) struct TableIterator<BlockIter: SstBlockIterator> {
    t: SsTable,
    idx: Arc<Index>,
    old_idx: Option<Arc<Index>>,
    b_pos: i32,
    current: Option<BlockIter>,
    old_b_pos: i32,
    old: Option<BlockIter>,
    old_position_valid: bool,
    reversed: bool,
    fill_cache: bool,
    err: Option<table::Error>,
    key_buf: BytesMut,
    iter_state: IterState,
    block_buf: Vec<u8>,
    decryption_buf: Vec<u8>,
}

impl<BlockIter: SstBlockIterator> fmt::Debug for TableIterator<BlockIter> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableIterator")
            .field("t", &self.t)
            .field("b_pos", &self.b_pos)
            .field("current_loaded", &self.current.is_some())
            .field("old_b_pos", &self.old_b_pos)
            .field("old_loaded", &self.old.is_some())
            .field("old_position_valid", &self.old_position_valid)
            .field(
                "old_error",
                &self.old.as_ref().and_then(|old| old.error().as_ref()),
            )
            .field("reversed", &self.reversed)
            .field("err", &self.err)
            .field("key_buf", &self.key_buf)
            .field("iter_state", &self.iter_state)
            .field("is_sync", &self.t.is_sync())
            .finish()
    }
}

impl<BlockIter: SstBlockIterator> TableIterator<BlockIter> {
    /// Creates an iterator after [`SsTable`] selects the persisted decoder.
    pub(super) fn new(t: SsTable, reversed: bool, fill_cache: bool) -> Self {
        assert_eq!(
            t.data_block_format(),
            BlockIter::FORMAT,
            "SST data-block format does not match its table iterator"
        );
        let idx = t.load_index(fill_cache);
        Self {
            t,
            idx,
            old_idx: None,
            b_pos: 0,
            current: None,
            old_b_pos: 0,
            old: None,
            old_position_valid: false,
            reversed,
            fill_cache,
            err: None,
            key_buf: BytesMut::new(),
            iter_state: IterState::NewVersion,
            block_buf: vec![],
            decryption_buf: vec![],
        }
    }

    fn reset(&mut self) {
        self.err = None;
        self.iter_state = IterState::NewVersion;
        self.old_position_valid = false;
    }

    fn current(&self) -> &BlockIter {
        self.current
            .as_ref()
            .expect("current block must be loaded before access")
    }

    fn current_mut(&mut self) -> &mut BlockIter {
        self.current
            .as_mut()
            .expect("current block must be loaded before access")
    }

    fn old(&self) -> &BlockIter {
        self.old
            .as_ref()
            .expect("old-version block must be loaded before access")
    }

    fn old_mut(&mut self) -> &mut BlockIter {
        self.old
            .as_mut()
            .expect("old-version block must be loaded before access")
    }

    pub(super) fn value_version(&self) -> u64 {
        if self.iter_state == IterState::NewVersion {
            self.current().value_version()
        } else {
            self.old().value_version()
        }
    }

    pub(super) fn encode_value_into(&mut self, dst: &mut Vec<u8>) {
        if self.iter_state == IterState::NewVersion {
            self.current_mut().encode_value_into(dst);
        } else {
            self.old_mut().encode_value_into(dst);
        }
    }

    /// Positions at `key` for an exact lookup without reconstructing the key.
    ///
    /// An exact lookup only needs the block whose smallest key is at or before
    /// `key`. A miss at the end of that block cannot be present in the next
    /// block, whose smallest key is strictly greater than `key`.
    #[maybe_async::both]
    pub(super) async fn seek_for_point_get(&mut self, key: InnerKey<'_>) -> bool {
        self.reset();
        let block = self.idx.seek_block(key).saturating_sub(1);
        if !self.set_block_for_seek(block).await {
            return false;
        }
        self.current_mut().seek(key);
        self.sync_block_iterator_error() && self.current().key_equals(key)
    }

    /// Reconstructs the current key only when old-version navigation needs it.
    pub(super) fn materialize_key_for_old_versions(&mut self) {
        self.current
            .as_ref()
            .expect("current block must be loaded before key materialization")
            .copy_key_into(&mut self.key_buf);
    }

    #[maybe_async::both]
    async fn load_current_block(&mut self) -> BlockIter {
        let result = self
            .t
            .load_current_data_block(
                &self.idx,
                self.b_pos as usize,
                &mut self.block_buf,
                &mut self.decryption_buf,
                self.fill_cache,
            )
            .await
            .and_then(BlockIter::attach);
        result.unwrap_or_else(|err| {
            panic!(
                "failed to load block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                self.b_pos
            )
        })
    }

    #[maybe_async::both]
    async fn set_block(&mut self, b_pos: i32) -> bool {
        self.b_pos = b_pos;
        // Panic on a block-load I/O error instead of swallowing it: the iterator
        // stack above has no error channel, so returning would read as EOF and
        // silently truncate the scan into a partial result set. A panic fails the
        // request so it retries on another replica.
        let current = self.load_current_block().await;
        self.current = Some(current);
        true
    }

    #[maybe_async::both]
    async fn set_block_for_seek(&mut self, b_pos: usize) -> bool {
        let b_pos = b_pos as i32;
        if self.current.is_some() && self.b_pos == b_pos {
            return true;
        }
        self.set_block(b_pos).await
    }

    #[maybe_async::both]
    async fn set_old_block(&mut self, b_pos: i32) -> bool {
        self.old_b_pos = b_pos;
        let old_block = self.get_old_idx();
        match self
            .t
            .load_old_data_block(
                &old_block,
                self.old_b_pos as usize,
                &mut self.block_buf,
                &mut self.decryption_buf,
                self.fill_cache,
            )
            .await
            .and_then(BlockIter::attach)
        {
            Ok(old) => {
                self.old = Some(old);
                self.old_position_valid = false;
                true
            }
            Err(err) => {
                self.err = Some(err);
                self.old = None;
                self.old_position_valid = false;
                false
            }
        }
    }

    #[maybe_async::both]
    async fn seek_to_first(&mut self) {
        self.reset();
        let num_blocks = self.idx.num_blocks();
        if num_blocks == 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if !self.set_block(0).await {
            return;
        }
        self.current_mut().seek_to_first();
        self.sync_block_iterator();
    }

    #[maybe_async::both]
    async fn seek_to_last(&mut self) {
        self.reset();
        let num_blocks = self.idx.num_blocks();
        if num_blocks == 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if !self.set_block(num_blocks as i32 - 1).await {
            return;
        }
        self.current_mut().seek_to_last();
        self.sync_block_iterator();
    }

    #[maybe_async::both]
    async fn seek_in_block(&mut self, b_pos: usize, key: InnerKey<'_>) {
        if !self.set_block_for_seek(b_pos).await {
            return;
        }
        self.current_mut().seek(key);
        self.sync_block_iterator();
    }

    #[maybe_async::both]
    async fn seek_from_first(&mut self, b_pos: usize, key: InnerKey<'_>) {
        if !self.set_block_for_seek(b_pos).await {
            return;
        }
        self.current_mut().seek_to_first();
        self.sync_block_iterator();
        if self.err.is_some() {
            return;
        }
        if self.key() >= key {
            return;
        }
        self.current_mut().seek(key);
        self.sync_block_iterator();
    }

    #[maybe_async::both]
    async fn seek_inner(&mut self, key: InnerKey<'_>) {
        self.reset();
        let idx = self.idx.seek_block(key);
        if idx == 0 {
            // The smallest key in our table is already strictly > key. We can return that.
            // This is like a SeekToFirst.
            self.seek_from_first(0, key).await;
            return;
        }

        // block[idx].smallest is > key.
        // Since idx>0, we know block[idx-1].smallest is <= key.
        // There are two cases.
        // 1) Everything in block[idx-1] is strictly < key. In this case, we should go
        // to the first    element of block[idx].
        // 2) Some element in block[idx-1] is >= key. We should go to that element.
        self.seek_in_block(idx - 1, key).await;
        if matches!(self.err.as_ref(), Some(table::Error::Eof)) {
            // Case 1. Need to visit block[idx].
            if idx == self.idx.num_blocks() {
                // If idx == len(itr.t.blockEndOffsets), then input key is greater than ANY
                // element of table. There's nothing we can do. Valid() should
                // return false as we seek to end of table.
                return;
            }
            self.err = None;
            // Since block[idx].smallest is > key. This is essentially a
            // block[idx].SeekToFirst.
            self.seek_from_first(idx, key).await;
        }
        // Case 2: No need to do anything. We already did the seek in
        // block[idx-1].
    }

    #[maybe_async::both]
    async fn seek_for_prev(&mut self, key: InnerKey<'_>) {
        // TODO: Optimize this. We shouldn't have to take a Prev step.
        self.seek_inner(key).await;
        if self
            .err
            .as_ref()
            .is_some_and(|err| !matches!(err, table::Error::Eof))
        {
            return;
        }
        if self.key() != key {
            self.prev_inner().await;
        }
    }

    #[maybe_async::both(Recursion)]
    async fn next_inner(&mut self) {
        self.err = None;
        self.iter_state = IterState::NewVersion;
        if self.b_pos >= self.idx.num_blocks() as i32 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if self.current.is_none() {
            if !self.set_block(self.b_pos).await {
                return;
            }
            self.current_mut().seek_to_first();
            self.sync_block_iterator();
            return;
        }
        self.current_mut().next();
        self.sync_block_iterator();
        if matches!(self.err.as_ref(), Some(table::Error::Eof)) {
            self.b_pos += 1;
            self.current = None;
            self.next_inner().await;
        }
    }

    fn is_next_sync_inner(&self) -> bool {
        self.current.as_ref().is_some_and(BlockIter::has_next)
    }

    #[maybe_async::both(Recursion)]
    async fn prev_inner(&mut self) {
        self.err = None;
        self.iter_state = IterState::NewVersion;
        if self.b_pos < 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if self.current.is_none() {
            if !self.set_block(self.b_pos).await {
                return;
            }
            self.current_mut().seek_to_last();
            self.sync_block_iterator();
            return;
        }

        self.current_mut().prev();
        self.sync_block_iterator();
        if matches!(self.err.as_ref(), Some(table::Error::Eof)) {
            self.b_pos -= 1;
            self.current = None;
            self.prev_inner().await;
        }
    }

    fn is_prev_sync_inner(&self) -> bool {
        self.current.as_ref().is_some_and(BlockIter::has_prev)
    }

    fn sync_block_iterator(&mut self) {
        if self.sync_block_iterator_error() {
            self.current
                .as_ref()
                .expect("current block must be loaded before synchronization")
                .copy_key_into(&mut self.key_buf);
        }
    }

    fn sync_block_iterator_error(&mut self) -> bool {
        let error = self
            .current
            .as_ref()
            .expect("current block must be loaded before synchronization")
            .error()
            .clone();
        match error {
            None => {
                self.err = None;
                true
            }
            Some(table::Error::Eof) => {
                self.err = Some(table::Error::Eof);
                false
            }
            Some(err) => {
                // The public table::Iterator navigation API has no Result
                // channel. Returning invalid here would let point gets and
                // merge iterators misread decoder corruption as a miss or EOF.
                panic!(
                    "failed to navigate block: {:?}, file: {}, block: {:?}",
                    err,
                    self.t.id(),
                    self.b_pos
                );
            }
        }
    }

    fn same_old_key(&self) -> bool {
        self.old_position_valid && self.old().key_equals(self.key())
    }

    fn get_old_idx(&mut self) -> Arc<Index> {
        if self.old_idx.is_none() {
            let old_idx = self.t.load_old_index(self.fill_cache);
            self.old_idx = Some(old_idx);
        }
        self.old_idx.as_ref().unwrap().clone()
    }

    #[maybe_async::both]
    async fn seek_old_block(&mut self, first_old_version: u64) -> Option<table::Error> {
        assert!(self.iter_state == IterState::NewVersion);
        let old_idx = self.get_old_idx();
        let mut old_b_pos = old_idx.seek_block(self.key()) as i32 - 1;
        if old_b_pos == -1 {
            old_b_pos = 0;
        }
        if (self.old.is_none() || old_b_pos != self.old_b_pos)
            && !self.set_old_block(old_b_pos).await
        {
            return self.err.clone();
        }
        let key = InnerKey::from_inner_buf(self.key_buf.chunk());
        self.old
            .as_mut()
            .expect("old-version block must be loaded before seek")
            .seek(key);
        if let Some(err) = self.old().error().clone() {
            self.old_position_valid = false;
            return Some(err);
        }
        self.old_position_valid = true;
        assert_eq!(first_old_version, self.old().value_version());
        self.iter_state = IterState::OldVersion;
        None
    }
}

#[maybe_async::async_trait]
impl<BlockIter: SstBlockIterator> table::Iterator for TableIterator<BlockIter> {
    #[maybe_async]
    async fn next(&mut self) {
        if !self.reversed {
            self.next_inner().await;
        } else {
            self.prev_inner().await;
        }
    }

    // Note: when `is_next_sync` is true, the next `next()` must be valid (i.e.,
    // `valid()` returns true). Correctness of `ConcatIterator.is_next_sync`
    // depends on this.
    fn is_next_sync(&self) -> bool {
        if self.t.is_sync() {
            return true;
        }
        if !self.reversed {
            self.is_next_sync_inner()
        } else {
            self.is_prev_sync_inner()
        }
    }

    #[maybe_async]
    async fn next_version(&mut self) -> bool {
        if self.iter_state == IterState::OldVersionDone {
            return false;
        }
        if self.current.is_none() {
            return false;
        }

        if self.iter_state == IterState::NewVersion {
            let Some(first_old_version) = self.current().first_old_version() else {
                return false;
            };
            if self.same_old_key() {
                // If it's the first time call, and the key is the same,
                // the old version key must be iterated by a previous key, we should not call
                // next.
                assert_eq!(first_old_version, self.old().value_version(), "{:?}", self);
                if let Some(err) = self.old().error().clone() {
                    self.old_position_valid = false;
                    panic!(
                        "failed to navigate old-version block: {:?}, file: {}, block: {:?}",
                        err,
                        self.t.id(),
                        self.old_b_pos
                    );
                }
                self.old_position_valid = true;
                self.iter_state = IterState::OldVersion;
                return true;
            }

            self.err = self.seek_old_block(first_old_version).await;
            // Same fail-stop rule as set_block, for the old-version block. A
            // load_old_block error reaches here as self.err, and this assert
            // panics on it instead of continuing. The old-version path has no
            // error channel either, so continuing would silently drop the older
            // version and return a wrong result.
            let old_version = self
                .old
                .as_ref()
                .filter(|_| self.old_position_valid)
                .map(BlockIter::value_version);
            let old_error = self.old.as_ref().and_then(|old| old.error().as_ref());
            assert!(
                self.err.is_none(),
                "failed to seek old-version block: err={:?}, table_id={}, key={:?}, b_pos={}, old_b_pos={}, current.first_old_version={}, old.version={:?}, old.error={:?}",
                self.err,
                self.t.id(),
                self.key(),
                self.b_pos,
                self.old_b_pos,
                first_old_version,
                old_version,
                old_error,
            );
            return true;
        }

        assert!(self.same_old_key(), "{:?}", self);
        // Keep the last old version positioned when there is no next entry.
        // `Iterator::next_version` promises that returning false leaves the
        // iterator valid and on the same key.
        if !self.old().has_next() {
            self.iter_state = IterState::OldVersionDone;
            return false;
        }
        self.old_mut().next();
        let old_error = self.old().error().clone();
        if let Some(err) = old_error {
            self.old_position_valid = false;
            panic!(
                "failed to navigate old-version block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                self.old_b_pos
            );
        }
        self.old_position_valid = true;
        if self.same_old_key() {
            return true;
        }

        // The probe reached the next key in this block. Restore the previous
        // position before reporting that the current key has no more versions.
        self.old_mut().prev();
        if let Some(err) = self.old().error().clone() {
            self.old_position_valid = false;
            panic!(
                "failed to restore old-version block position: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                self.old_b_pos
            );
        }
        self.old_position_valid = true;
        assert!(self.same_old_key(), "{:?}", self);
        self.iter_state = IterState::OldVersionDone;
        false
    }

    fn is_next_version_sync(&self) -> bool {
        if self.t.is_sync() || self.iter_state == IterState::OldVersionDone {
            return true;
        }
        let Some(current) = self.current.as_ref() else {
            return true;
        };
        self.same_old_key() || !current.has_old_version()
    }

    #[maybe_async]
    async fn rewind(&mut self) {
        if !self.reversed {
            self.seek_to_first().await;
        } else {
            self.seek_to_last().await;
        }
    }

    #[maybe_async]
    async fn seek(&mut self, key: InnerKey<'_>) {
        if !self.reversed {
            self.seek_inner(key).await;
        } else {
            self.seek_for_prev(key).await;
        }
    }

    fn is_cf_sync(&self, cf: usize) -> bool {
        self.t.is_cf_sync(cf)
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.key_buf.chunk())
    }

    fn value(&self) -> Value {
        if self.iter_state == IterState::NewVersion {
            self.current
                .as_ref()
                .map_or_else(Value::new, BlockIter::value)
        } else {
            self.old().value()
        }
    }

    fn row_value(&self, projected_column_count: usize) -> Option<table::RowValueEntry<'_>> {
        if self.iter_state == IterState::NewVersion {
            self.current().row_value(projected_column_count)
        } else {
            self.old().row_value(projected_column_count)
        }
    }

    fn version(&self) -> u64 {
        self.value_version()
    }

    fn meta(&self) -> u8 {
        if self.iter_state == IterState::NewVersion {
            self.current().value_meta()
        } else {
            self.old().value_meta()
        }
    }

    fn value_len(&self) -> usize {
        if self.iter_state == IterState::NewVersion {
            self.current().value_len()
        } else {
            self.old().value_len()
        }
    }

    fn valid(&self) -> bool {
        self.err.is_none()
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        format!("sst:{:?}", self.t.id())
    }
}
