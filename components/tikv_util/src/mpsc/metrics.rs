// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref MPSC_PENDING_MSG_COUNT: IntGaugeVec = register_int_gauge_vec!(
        "tikv_mpsc_pending_msgs",
        "Pending messages in tikv_util::mpsc channels by channel name",
        &["name"]
    )
    .unwrap();
}
