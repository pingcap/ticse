// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::atomic::Ordering;

use crate::DROP_TABLE_COUNTER;

pub(crate) fn check_drop_table() {
    let counter = DROP_TABLE_COUNTER.load(Ordering::SeqCst);
    assert!(counter > 3, "too few drop table: {}", counter);
}
