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

use super::{BlockIterator, DataBlockSection, Index, SsTable, sstable::expect_or_not_ready};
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
    // Loaded by the first move, which can return `NotReady`.
    idx: Option<Arc<Index>>,
    old_idx: Option<Arc<Index>>,
    b_pos: i32,
    bi: BlockIterator,
    old_b_pos: i32,
    old_bi: BlockIterator,
    reversed: bool,
    fill_cache: bool,
    valid: bool,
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
            .field("valid", &self.valid)
            .field("key_buf", &self.key_buf)
            .field("iter_state", &self.iter_state)
            .field("is_sync", &self.t.is_sync())
            .finish()
    }
}

impl TableIterator {
    /// Creates a cursor with the requested scan direction and cache policy.
    pub fn new(t: SsTable, reversed: bool, fill_cache: bool) -> Self {
        Self::with_index(t, None, reversed, fill_cache)
    }

    pub(super) fn with_index(
        t: SsTable,
        idx: Option<Arc<Index>>,
        reversed: bool,
        fill_cache: bool,
    ) -> Self {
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
            valid: false,
            key_buf: BytesMut::new(),
            iter_state: IterState::NewVersion,
            block_buf: vec![],
            decryption_buf: vec![],
        }
    }

    fn reset(&mut self) {
        self.valid = false;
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

    fn set_block(&mut self, b_pos: i32) -> table::Result<()> {
        let block = self
            .t
            .load_data_block(
                DataBlockSection::Current,
                self.idx.as_ref().unwrap(),
                b_pos as usize,
                &mut self.block_buf,
                &mut self.decryption_buf,
                self.fill_cache,
            )
            .and_then(|block| self.bi.set_block(block));
        match block {
            Ok(()) => {
                self.b_pos = b_pos;
                Ok(())
            }
            Err(table::Error::NotReady(not_ready)) => Err(table::Error::NotReady(
                not_ready.with_origin(FillOrigin::CurrentSstBlock),
            )),
            Err(err) => storage_panic!(
                "failed to load block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                b_pos
            ),
        }
    }

    fn set_block_for_seek(&mut self, b_pos: usize) -> table::Result<()> {
        let b_pos = b_pos as i32;
        if self.bi.is_loaded() && self.b_pos == b_pos {
            return Ok(());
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

    // Rewind and block transitions enter a block from the same direction.
    fn enter_block(&mut self, b_pos: i32) -> table::Result<()> {
        if b_pos < 0 || b_pos as usize >= self.load_idx()?.num_blocks() {
            return Ok(());
        }
        self.set_block(b_pos)?;
        if self.reversed {
            self.bi.seek_to_last();
        } else {
            self.bi.seek_to_first();
        }
        self.sync_block_iterator();
        Ok(())
    }

    fn sync_block_iterator(&mut self) {
        self.valid = self.bi.valid();
        if self.valid {
            self.bi.copy_key_into(&mut self.key_buf);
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

    fn load_idx(&mut self) -> table::Result<&Index> {
        if self.idx.is_none() {
            let idx = expect_or_not_ready(self.t.try_load_index(self.fill_cache), "load index")?;
            self.idx = Some(idx);
        }
        Ok(self.idx.as_ref().unwrap())
    }

    fn get_old_idx(&mut self) -> table::Result<Arc<Index>> {
        if let Some(old_idx) = &self.old_idx {
            return Ok(old_idx.clone());
        }
        let old_idx =
            expect_or_not_ready(self.t.try_load_old_index(self.fill_cache), "load old index")?;
        self.old_idx = Some(old_idx.clone());
        Ok(old_idx)
    }

    fn seek_old_block(&mut self) -> table::Result<()> {
        assert!(self.iter_state == IterState::NewVersion);
        let old_idx = self.get_old_idx()?;
        let mut old_b_pos = old_idx.seek_block(self.key()) as i32 - 1;
        if old_b_pos == -1 {
            old_b_pos = 0;
        }
        if !self.old_bi.is_loaded() || old_b_pos != self.old_b_pos {
            self.set_old_block(&old_idx, old_b_pos)?;
        }
        self.seek_old_entry();
        self.iter_state = IterState::OldVersion;
        Ok(())
    }

    fn seek_old_entry(&mut self) {
        self.old_bi
            .seek(InnerKey::from_inner_buf(self.key_buf.chunk()));
        if !self.old_bi.valid() || self.bi.old_version() != self.old_bi.version() {
            storage_panic!(
                "inconsistent old-version block {} in SST {}",
                self.old_b_pos,
                self.t.id()
            );
        }
    }

    /// Changes the direction used by subsequent navigation calls.
    pub fn set_reversed(&mut self, reversed: bool) {
        self.reversed = reversed;
    }
}

impl table::Iterator for TableIterator {
    fn next(&mut self) -> table::Result<()> {
        self.iter_state = IterState::NewVersion;
        if self.bi.is_loaded() {
            if self.reversed {
                self.bi.prev();
            } else {
                self.bi.next();
            }
            self.sync_block_iterator();
            if self.valid {
                return Ok(());
            }
            // Save the destination before loading it. On NotReady the block
            // stays unloaded, so retrying next does not advance a second time.
            self.b_pos += if self.reversed { -1 } else { 1 };
            self.bi.clear();
        }
        self.enter_block(self.b_pos)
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
                    self.seek_old_entry();
                }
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
            Ok(()) => Ok(true),
            // Only the history cursor was touched. Keep the current entry
            // readable so a version search can resume from it.
            Err(table::Error::NotReady(not_ready)) => Err(table::Error::NotReady(
                not_ready.with_origin(FillOrigin::OldSstBlock),
            )),
            Err(err) => storage_panic!(
                "failed to seek old-version block: err={:?}, table_id={}, key={:?}, b_pos={}, old_b_pos={}, bi.old_ver={}, old_bi.ver={}, old_bi.valid={}",
                err,
                self.t.id(),
                self.key(),
                self.b_pos,
                self.old_b_pos,
                self.bi.old_version(),
                self.old_bi.version(),
                self.old_bi.valid(),
            ),
        }
    }

    fn rewind(&mut self) -> table::Result<()> {
        self.reset();
        let first = if self.reversed {
            self.load_idx()?.num_blocks() as i32 - 1
        } else {
            0
        };
        self.enter_block(first)
    }

    fn seek(&mut self, key: InnerKey<'_>) -> table::Result<()> {
        self.reset();
        // The index gives the first block starting strictly after the target.
        // Check its predecessor first, then handle a gap between blocks.
        let index = self.load_idx()?;
        let (idx, num_blocks) = (index.seek_block(key), index.num_blocks());
        if idx > 0 {
            self.set_block_for_seek(idx - 1)?;
            self.bi.seek(key);
            self.sync_block_iterator();
        }
        if !self.valid && idx < num_blocks {
            self.set_block_for_seek(idx)?;
            self.bi.seek_to_first();
            self.sync_block_iterator();
        }
        // A reverse seek past the last key steps back from the end of its block.
        if self.reversed && (!self.valid || self.key() != key) {
            self.next()?;
        }
        Ok(())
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
        self.valid
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        format!("sst:{:?}", self.t.id())
    }
}
