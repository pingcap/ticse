// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.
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

use super::{BlockIterator, DataBlockSection, Index, SsTable};
use crate::table::{
    InnerKey, Iterator,
    file::FillOrigin,
    table::{self, Value},
};

#[derive(PartialEq, Debug)]
enum IterState {
    NewVersion,
    OldVersion,
    OldVersioDone,
}

/// Navigates an SST and its MVCC history using independent block cursors.
pub struct TableIterator {
    t: SsTable,
    idx: Arc<Index>,
    old_idx: Option<Arc<Index>>,
    b_pos: i32,
    bi: BlockIterator,
    old_b_pos: i32,
    old_bi: BlockIterator,
    reversed: bool,
    fill_cache: bool,
    err: Option<table::Error>,
    key_buf: BytesMut,
    iter_state: IterState,
    block_buf: Vec<u8>,
    decryption_buf: Vec<u8>,
}

impl fmt::Debug for TableIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableIterator")
            .field("t", &self.t)
            .field("b_pos", &self.b_pos)
            .field("bi", &self.bi)
            .field("old_b_pos", &self.old_b_pos)
            .field("old_bi", &self.old_bi)
            .field("reversed", &self.reversed)
            .field("err", &self.err)
            .field("key_buf", &self.key_buf)
            .field("iter_state", &self.iter_state)
            .field("is_sync", &self.t.is_sync())
            .finish()
    }
}

impl TableIterator {
    /// Creates a cursor with the requested scan direction and cache policy.
    pub fn new(t: SsTable, reversed: bool, fill_cache: bool) -> Self {
        let idx = t.try_load_index(fill_cache).expect("load index");
        Self {
            t,
            idx,
            old_idx: None,
            b_pos: 0,
            bi: BlockIterator::default(),
            old_b_pos: 0,
            old_bi: BlockIterator::default(),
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
        self.old_bi.reset_current_entry();
    }

    fn selected_block(&self) -> &BlockIterator {
        if self.iter_state == IterState::NewVersion {
            &self.bi
        } else {
            &self.old_bi
        }
    }

    /// Returns the current navigation error, including end of table.
    pub fn error(&self) -> &Option<table::Error> {
        &self.err
    }

    fn set_block(&mut self, b_pos: i32) -> bool {
        let block = self
            .t
            .load_data_block(
                DataBlockSection::Current,
                &self.idx,
                b_pos as usize,
                &mut self.block_buf,
                &mut self.decryption_buf,
                self.fill_cache,
            )
            .and_then(|block| self.bi.set_block(block));
        match block {
            Ok(()) => self.b_pos = b_pos,
            Err(err @ table::Error::NotReady(_)) => {
                self.err = Some(err);
                return false;
            }
            Err(err) => panic!(
                "failed to load block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                b_pos
            ),
        }
        true
    }

    fn set_block_for_seek(&mut self, b_pos: usize) -> bool {
        let b_pos = b_pos as i32;
        if self.bi.is_loaded() && self.b_pos == b_pos {
            return true;
        }
        self.set_block(b_pos)
    }

    fn set_old_block(&mut self, idx: &Index, b_pos: i32) -> table::Result<()> {
        self.old_b_pos = b_pos;
        self.t
            .load_data_block(
                DataBlockSection::Old,
                idx,
                b_pos as usize,
                &mut self.block_buf,
                &mut self.decryption_buf,
                self.fill_cache,
            )
            .and_then(|block| self.old_bi.set_block(block))
            .inspect_err(|_| {
                self.old_bi.clear();
                self.old_bi.reset_current_entry();
            })
    }

    fn seek_to_first(&mut self) {
        self.reset();
        let num_blocks = self.idx.num_blocks();
        if num_blocks == 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if !self.set_block(0) {
            return;
        }
        self.bi.seek_to_first();
        self.sync_block_iterator();
    }

    fn seek_to_last(&mut self) {
        self.reset();
        let num_blocks = self.idx.num_blocks();
        if num_blocks == 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if !self.set_block(num_blocks as i32 - 1) {
            return;
        }
        self.bi.seek_to_last();
        self.sync_block_iterator();
    }

    fn seek_in_block(&mut self, b_pos: usize, key: InnerKey<'_>) {
        if !self.set_block_for_seek(b_pos) {
            return;
        }
        self.bi.seek(key);
        self.sync_block_iterator();
    }

    fn seek_from_offset(&mut self, b_pos: usize, offset: usize, key: InnerKey<'_>) {
        if !self.set_block_for_seek(b_pos) {
            return;
        }
        self.bi.set_idx(offset as i32);
        self.sync_block_iterator();
        if self.key() >= key {
            return;
        }
        self.bi.seek(key);
        self.sync_block_iterator();
    }

    fn seek_inner(&mut self, key: InnerKey<'_>) {
        self.reset();
        let idx = self.idx.seek_block(key);
        if idx == 0 {
            // The smallest key in our table is already strictly > key. We can return that.
            // This is like a SeekToFirst.
            self.seek_from_offset(0, 0, key);
            return;
        }

        // block[idx].smallest is > key.
        // Since idx>0, we know block[idx-1].smallest is <= key.
        // There are two cases.
        // 1) Everything in block[idx-1] is strictly < key. In this case, we should go
        // to the first    element of block[idx].
        // 2) Some element in block[idx-1] is >= key. We should go to that element.
        self.seek_in_block(idx - 1, key);
        if matches!(self.err, Some(table::Error::Eof)) {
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
            self.seek_from_offset(idx, 0, key);
        }
        // Case 2: No need to do anything. We already did the seek in
        // block[idx-1].
    }

    fn seek_for_prev(&mut self, key: InnerKey<'_>) {
        // TODO: Optimize this. We shouldn't have to take a Prev step.
        self.seek_inner(key);
        if !matches!(self.err, Some(table::Error::NotReady(_))) && self.key() != key {
            self.prev_inner();
        }
    }

    fn next_inner(&mut self) {
        self.err = None;
        self.iter_state = IterState::NewVersion;
        if self.b_pos >= self.idx.num_blocks() as i32 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if !self.bi.is_loaded() {
            if !self.set_block(self.b_pos) {
                return;
            }
            self.bi.seek_to_first();
            self.sync_block_iterator();
            return;
        }
        self.bi.next();
        self.sync_block_iterator();
        if self.err.is_some() {
            self.b_pos += 1;
            self.bi.clear();
            self.next_inner();
        }
    }

    fn prev_inner(&mut self) {
        self.err = None;
        self.iter_state = IterState::NewVersion;
        if self.b_pos < 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        if !self.bi.is_loaded() {
            if !self.set_block(self.b_pos) {
                return;
            }
            self.bi.seek_to_last();
            self.sync_block_iterator();
            return;
        }

        self.bi.prev();
        self.sync_block_iterator();
        if self.err.is_some() {
            self.b_pos -= 1;
            self.bi.clear();
            self.prev_inner();
        }
    }

    fn sync_block_iterator(&mut self) {
        if self.bi.error().is_none() {
            self.bi.copy_key_into(&mut self.key_buf);
        } else {
            self.err = self.bi.error().clone();
        }
    }

    fn same_old_key(&self) -> bool {
        if self.old_bi.version() == 0 {
            // Return false when old block is not initialized.
            // When there is only one entry in old block, the common prefix will be equal to
            // the key of the entry. Without this check, the function will return true
            // before other fields are corectly set.
            // See https://github.com/tidbcloud/cloud-storage-engine/issues/2062.
            return false;
        }

        self.old_bi.key_equals(self.key())
    }

    fn can_reuse_next_old_key(&self) -> bool {
        !self.reversed
            && self.iter_state == IterState::NewVersion
            && self.old_bi.version() != 0
            && self.old_bi.next_key_equals(self.key())
    }

    fn get_old_idx(&mut self) -> Arc<Index> {
        if self.old_idx.is_none() {
            let old_idx = self
                .t
                .try_load_old_index(self.fill_cache)
                .expect("load old index");
            self.old_idx = Some(old_idx);
        }
        self.old_idx.as_ref().unwrap().clone()
    }

    fn seek_old_block(&mut self) -> table::Result<()> {
        assert!(self.iter_state == IterState::NewVersion);
        let old_idx = self.get_old_idx();
        let mut old_b_pos = old_idx.seek_block(self.key()) as i32 - 1;
        if old_b_pos == -1 {
            old_b_pos = 0;
        }
        if !self.old_bi.is_loaded() || old_b_pos != self.old_b_pos {
            self.set_old_block(&old_idx, old_b_pos)?;
        }
        self.old_bi
            .seek(InnerKey::from_inner_buf(self.key_buf.chunk()));
        assert!(self.old_bi.error().is_none());
        assert!(self.bi.old_version() == self.old_bi.version());
        self.iter_state = IterState::OldVersion;
        Ok(())
    }

    /// Reports whether advancing to the next key can stay in the loaded block.
    pub(crate) fn has_next_key_in_block(&self) -> bool {
        if self.reversed {
            self.bi.has_prev()
        } else {
            self.bi.has_next()
        }
    }

    // EOF is ordinary navigation. Only an IA suspension is replayable.
    fn check_current_block_miss(&self) -> table::Result<()> {
        if let Some(table::Error::NotReady(not_ready)) = &self.err {
            return Err(table::Error::NotReady(
                not_ready.with_origin(FillOrigin::CurrentSstBlock),
            ));
        }
        Ok(())
    }

    /// Changes the direction used by subsequent navigation calls.
    pub fn set_reversed(&mut self, reversed: bool) {
        self.reversed = reversed;
    }
}

#[maybe_async::async_trait]
impl table::Iterator for TableIterator {
    fn next(&mut self) -> table::Result<()> {
        if !self.reversed {
            self.next_inner();
        } else {
            self.prev_inner();
        }
        self.check_current_block_miss()
    }

    fn next_version(&mut self) -> table::Result<bool> {
        if self.bi.old_version() == 0 {
            return Ok(false);
        }
        if self.iter_state == IterState::OldVersioDone {
            return Ok(false);
        }
        let mut same_old_key = self.same_old_key();
        if !same_old_key && self.can_reuse_next_old_key() {
            // Exhausted history retains its last entry. Reuse the successor
            // for the next key before falling back to an index seek.
            self.old_bi.next();
            same_old_key = true;
        }
        if same_old_key {
            if self.iter_state == IterState::NewVersion {
                // Revisiting a key may leave the old cursor on a later version.
                // All history for this key is in the loaded block.
                if self.old_bi.version() != self.bi.old_version() {
                    self.old_bi
                        .seek(InnerKey::from_inner_buf(self.key_buf.chunk()));
                }
                assert_eq!(self.bi.old_version(), self.old_bi.version(), "{:?}", self);
            } else {
                // Check the successor before advancing so exhaustion retains
                // the last value without decoding and restoring another entry.
                if !self.old_bi.next_key_equals(self.key()) {
                    self.iter_state = IterState::OldVersioDone;
                    return Ok(false);
                }
                self.old_bi.next();
            }
            self.iter_state = IterState::OldVersion;
            return Ok(true);
        }
        match self.seek_old_block() {
            Ok(()) => {
                self.err = None;
                Ok(true)
            }
            Err(table::Error::NotReady(not_ready)) => {
                let err = table::Error::NotReady(not_ready.with_origin(FillOrigin::OldSstBlock));
                self.err = Some(err.clone());
                Err(err)
            }
            Err(err) => panic!(
                "failed to seek old-version block: err={:?}, table_id={}, key={:?}, b_pos={}, old_b_pos={}, bi.old_ver={}, old_bi.ver={}, old_bi.err={:?}",
                err,
                self.t.id(),
                self.key(),
                self.b_pos,
                self.old_b_pos,
                self.bi.old_version(),
                self.old_bi.version(),
                self.old_bi.error(),
            ),
        }
    }

    fn rewind(&mut self) -> table::Result<()> {
        if !self.reversed {
            self.seek_to_first();
        } else {
            self.seek_to_last();
        }
        self.check_current_block_miss()
    }

    fn seek(&mut self, key: InnerKey<'_>) -> table::Result<()> {
        if !self.reversed {
            self.seek_inner(key);
        } else {
            self.seek_for_prev(key);
        }
        self.check_current_block_miss()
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

    async fn seek_async(&mut self, key: InnerKey<'_>) -> table::Result<()> {
        crate::table::with_not_ready_retry(|| self.seek(key)).await
    }

    fn is_next_sync(&self) -> bool {
        self.t.is_sync() || self.has_next_key_in_block()
    }

    fn is_next_version_sync(&self) -> bool {
        if self.t.is_sync() {
            return true;
        }
        self.bi.old_version() == 0
            || self.iter_state == IterState::OldVersioDone
            || self.same_old_key()
            || self.can_reuse_next_old_key()
    }

    fn is_cf_sync(&self, cf: usize) -> bool {
        self.t.is_cf_sync(cf)
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.key_buf.chunk())
    }

    fn value(&self) -> Value {
        self.selected_block().value()
    }

    fn version(&self) -> u64 {
        self.selected_block().version()
    }

    fn meta(&self) -> u8 {
        self.selected_block().meta()
    }

    fn value_len(&self) -> usize {
        self.selected_block().value_len()
    }

    fn valid(&self) -> bool {
        self.err.is_none()
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        format!("sst:{:?}", self.t.id())
    }
}
