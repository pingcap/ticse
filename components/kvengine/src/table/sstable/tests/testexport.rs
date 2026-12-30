// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use super::SsTable;
use crate::table::sstable::BlockFormat;

impl SsTable {
    /// Returns the persisted data-block format for integration tests.
    pub fn data_block_format_for_test(&self) -> BlockFormat {
        self.core.data_block_format()
    }
}
