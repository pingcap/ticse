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

use super::{DataBlockSection, Index, SsTable, block_iterator::SstBlockIterator};
use crate::table::{
    InnerKey, Iterator,
    file::FillOrigin,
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
    valid: bool,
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
            .field("valid", &self.valid)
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
        let idx = t.try_load_index(fill_cache).expect("load index");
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

    fn selected_block(&self) -> &BlockIter {
        if self.iter_state == IterState::NewVersion {
            self.current()
        } else {
            self.old()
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
    pub(super) fn seek_for_point_get(&mut self, key: InnerKey<'_>) -> table::Result<bool> {
        self.reset();
        if self.idx.num_blocks() == 0 {
            return Ok(false);
        }
        let block = self.idx.seek_block(key).saturating_sub(1);
        self.set_block_for_seek(block)?;
        self.current_mut().seek(key);
        self.valid = self.current_entry_valid();
        Ok(self.valid && self.current().key_equals(key))
    }

    /// Reconstructs the current key only when old-version navigation needs it.
    pub(super) fn materialize_key_for_old_versions(&mut self) {
        self.current
            .as_ref()
            .expect("current block must be loaded before key materialization")
            .copy_key_into(&mut self.key_buf);
    }

    fn set_block(&mut self, b_pos: i32) -> table::Result<()> {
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
            .and_then(|block| BlockIter::attach(block, self.t.keyspace_id));
        match block {
            Ok(current) => {
                self.b_pos = b_pos;
                self.current = Some(current);
                Ok(())
            }
            Err(table::Error::NotReady(not_ready)) => Err(table::Error::NotReady(
                not_ready.with_origin(FillOrigin::CurrentSstBlock),
            )),
            Err(err) => panic!(
                "failed to load block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                b_pos
            ),
        }
    }

    fn set_block_for_seek(&mut self, b_pos: usize) -> table::Result<()> {
        let b_pos = b_pos as i32;
        if self.current.is_some() && self.b_pos == b_pos {
            return Ok(());
        }
        self.set_block(b_pos)
    }

    fn set_old_block(&mut self, idx: &Index, b_pos: i32) -> table::Result<()> {
        self.old_position_valid = false;
        let block = self.t.load_data_block(
            DataBlockSection::Old,
            idx,
            b_pos as usize,
            &mut self.block_buf,
            &mut self.decryption_buf,
            self.fill_cache,
        )?;
        self.old = Some(BlockIter::attach(block, self.t.keyspace_id)?);
        self.old_b_pos = b_pos;
        Ok(())
    }

    fn enter_block(&mut self, b_pos: i32) -> table::Result<()> {
        if b_pos < 0 || b_pos as usize >= self.idx.num_blocks() {
            return Ok(());
        }
        self.set_block(b_pos)?;
        if self.reversed {
            self.current_mut().seek_to_last();
        } else {
            self.current_mut().seek_to_first();
        }
        self.sync_block_iterator();
        Ok(())
    }

    fn sync_block_iterator(&mut self) {
        self.valid = self.current_entry_valid();
        if self.valid {
            self.materialize_key_for_old_versions();
        }
    }

    fn current_entry_valid(&self) -> bool {
        match self.current().error() {
            None => true,
            Some(table::Error::Eof) => false,
            Some(err) => panic!(
                "failed to navigate block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                self.b_pos
            ),
        }
    }

    /// A forward scan can reuse the successor of the last history entry
    /// when the next key's history starts in the same block.
    fn can_reuse_next_old_key(&self) -> bool {
        !self.reversed
            && self.iter_state == IterState::NewVersion
            && self.old_position_valid
            && self.old().next_key_equals(self.key())
    }

    fn advance_old(&mut self) {
        self.old_mut().next();
        if let Some(err) = self.old().error().clone() {
            self.old_position_valid = false;
            panic!(
                "failed to navigate old-version block: {:?}, file: {}, block: {:?}",
                err,
                self.t.id(),
                self.old_b_pos
            );
        }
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

    fn seek_old_block(&mut self, first_old_version: u64) -> table::Result<()> {
        let old_idx = self.get_old_idx();
        let old_b_pos = old_idx.seek_block(self.key()).saturating_sub(1) as i32;
        if self.old.is_none() || old_b_pos != self.old_b_pos {
            self.set_old_block(&old_idx, old_b_pos)?;
        }
        let key = InnerKey::from_normalized(self.key_buf.chunk());
        let old = self.old.as_mut().expect("old block loaded");
        old.seek(key);
        if let Some(err) = old.error() {
            return Err(err.clone());
        }
        assert_eq!(first_old_version, old.value_version());
        self.old_position_valid = true;
        self.iter_state = IterState::OldVersion;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn set_reversed(&mut self, reversed: bool) {
        self.reversed = reversed;
    }
}

impl<BlockIter: SstBlockIterator> table::Iterator for TableIterator<BlockIter> {
    fn next(&mut self) -> table::Result<()> {
        self.iter_state = IterState::NewVersion;
        if self.current.is_some() {
            if self.reversed {
                self.current_mut().prev();
            } else {
                self.current_mut().next();
            }
            self.sync_block_iterator();
            if self.valid {
                return Ok(());
            }
            // Save the destination before loading it. On NotReady the block
            // stays unloaded, so retrying next does not advance a second time.
            self.b_pos += if self.reversed { -1 } else { 1 };
            self.current = None;
        }
        self.enter_block(self.b_pos)
    }

    fn next_version(&mut self) -> table::Result<bool> {
        if !self.valid || self.iter_state == IterState::OldVersionDone {
            return Ok(false);
        }
        if self.iter_state == IterState::NewVersion {
            let Some(first_old_version) = self.current().first_old_version() else {
                return Ok(false);
            };
            if self.can_reuse_next_old_key() {
                self.advance_old();
                assert_eq!(first_old_version, self.old().value_version(), "{:?}", self);
                self.iter_state = IterState::OldVersion;
                return Ok(true);
            }

            // History may need a cold block. Leave the current entry readable
            // until the old cursor has been positioned successfully.
            return match self.seek_old_block(first_old_version) {
                Ok(()) => Ok(true),
                Err(table::Error::NotReady(not_ready)) => Err(table::Error::NotReady(
                    not_ready.with_origin(FillOrigin::OldSstBlock),
                )),
                Err(err) => panic!(
                    "failed to seek old-version block: err={:?}, table_id={}, key={:?}, b_pos={}, old_b_pos={}",
                    err,
                    self.t.id(),
                    self.key(),
                    self.b_pos,
                    self.old_b_pos,
                ),
            };
        }

        // Probe the next key without invalidating the last readable value.
        if !self.old().next_key_equals(self.key()) {
            self.iter_state = IterState::OldVersionDone;
            return Ok(false);
        }
        self.advance_old();
        Ok(true)
    }

    fn rewind(&mut self) -> table::Result<()> {
        self.reset();
        let first = if self.reversed {
            self.idx.num_blocks() as i32 - 1
        } else {
            0
        };
        self.enter_block(first)
    }

    fn seek(&mut self, key: InnerKey<'_>) -> table::Result<()> {
        self.reset();
        // The index gives the first block starting strictly after the target.
        // Check its predecessor first, then handle a gap between blocks.
        let idx = self.idx.seek_block(key);
        if idx > 0 {
            self.set_block_for_seek(idx - 1)?;
            self.current_mut().seek(key);
            self.sync_block_iterator();
        }
        if !self.valid && idx < self.idx.num_blocks() {
            self.set_block_for_seek(idx)?;
            self.current_mut().seek_to_first();
            self.sync_block_iterator();
        }
        // A reverse seek past the last key steps back from the end of its block.
        if self.reversed && (!self.valid || self.key() != key) {
            self.next()?;
        }
        Ok(())
    }

    fn key(&self) -> InnerKey<'_> {
        InnerKey::from_normalized(self.key_buf.chunk())
    }

    fn value(&self) -> Value {
        self.selected_block().value()
    }

    fn row_value(&self, projected_column_count: usize) -> Option<table::RowValueEntry<'_>> {
        self.selected_block().row_value(projected_column_count)
    }

    fn version(&self) -> u64 {
        self.selected_block().value_version()
    }

    fn meta(&self) -> u8 {
        self.selected_block().value_meta()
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
