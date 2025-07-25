// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use kvproto::cdcpb::{ChangeDataRequest, Event};
use cdc::ConnId;
use resolved_ts::Resolver;
use txn_types::TimeStamp;

/// information about a ChangeDataRequest.
pub(crate) struct RequestInfo {
    conn_id: ConnId,
    region_version: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    resolved_ts: TimeStamp,
    initialized: bool,
    pending_events: Vec<Event>,
}

impl RequestInfo {
    fn in_range(&self, key: &[u8]) -> bool {
        key >= self.start_key.as_slice() && key < self.end_key.as_slice()
    }
}

#[derive(Default)]
pub(crate) struct RegionRequests {
    keyspace_id: u32,
    requests: HashMap<u64, RequestInfo>,
}

impl RegionRequests {
    fn add(&mut self, request: &ChangeDataRequest, conn_id: ConnId) {
        let request_id = request.get_request_id();
        let region_version = request.get_region_epoch().get_version();
        let (start_key, end_key) = crate::worker::build_request_range(request);
        let request_info = RequestInfo {
            conn_id,
            region_version,
            start_key,
            end_key,
            resolved_ts: TimeStamp::zero(),
            initialized: false,
            pending_events: vec![],
        };
        self.requests.insert(request_id, request_info);
    }
}

enum RegionResolver {
    Resolver(Resolver),
    Pending()
}

/// A CDC delegate of a region.
pub(crate) struct RegionDelegate {
    requests: RegionRequests,
}
